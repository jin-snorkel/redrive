import type { ExtensionAPI, ExtensionContext } from '@oh-my-pi/pi-coding-agent';
import { chmodSync, mkdirSync, readFileSync, rmSync } from 'node:fs';
import { createServer, type Server } from 'node:net';
import { homedir } from 'node:os';
import { join } from 'node:path';

const promptPath = join(homedir(), 'bin/redrive-src/deeper-prompt.txt');

type Request = { session: string; turn: string; choices: string[] };
function current(ctx: ExtensionContext, request: Pick<Request, 'session' | 'turn'>) {
  if (!ctx.isIdle() || ctx.hasPendingMessages() || ctx.sessionManager.getSessionId() !== request.session) return false;
  const last = ctx.sessionManager.getBranch().findLast(entry => entry.type === 'message');
  return last?.type === 'message' && last.id === request.turn && last.message.role === 'assistant' && last.message.stopReason === 'stop';
}

export default function redriveContinuation(pi: ExtensionAPI) {
  const dir = join(homedir(), 'Library/Caches/redrive/continuations');
  const path = join(dir, `${process.pid}.v2.sock`);
  let server: Server | undefined;
  let active: AbortController | undefined;
  let context: ExtensionContext;
  let submitting = false;
  let acceptedTurn: string | undefined;
  async function submit(request: Pick<Request, 'session' | 'turn'> & {body:string}) {
    const key = `${request.session}:${request.turn}`;
    if (submitting || acceptedTurn === key || !current(context, request)) {
      return {error:'Session busy or turn changed. Nothing sent.'};
    }
    if (typeof request.body !== 'string' || !request.body.trim() || context.ui.getEditorText()) {
      return {error:'Empty reply or an unsent draft in OMP. Nothing sent.'};
    }
    submitting = true;
    active?.abort();
    try {
      // followUp acknowledges enqueue rather than waiting for the entire model turn.
      await pi.sendUserMessage(request.body, {deliverAs:'followUp', attribution:'agent'});
      acceptedTurn = key;
      return {accepted:true};
    } catch {
      return {error:'OMP did not confirm delivery. Check the session before retrying.'};
    } finally { submitting = false; }
  }
  async function generate(request: Request) {
    const ctx = context;
    if (active || !current(ctx, request)) return { state: 'busy' };
    if (!ctx.runEphemeralTurn || !request.choices?.every(s => typeof s === 'string')) return { state: 'error' };
    const job = active = new AbortController();
    const usage = { input_tokens: 0, cached_input_tokens: 0, output_tokens: 0 };
    let metered = false;
    try {
      const instruction = readFileSync(promptPath, 'utf8').trim();
      if (!instruction) return {state:'error'};
      // Keep the session's tool definitions and provider settings in the prefix.
      // Ephemeral turns never execute tool calls or append to the main transcript.
      const result = await ctx.runEphemeralTurn({
        promptText: `${instruction}\n\nSuggested replies: ${JSON.stringify(request.choices)}`,
        minimizeEffort: true,
        signal: AbortSignal.any([job.signal, AbortSignal.timeout(45000)]),
        onUsage: ({usage: u}) => {
          metered = true;
          usage.input_tokens += u.input + u.cacheRead + u.cacheWrite;
          usage.cached_input_tokens += u.cacheRead;
          usage.output_tokens += u.output;
        },
      });
      const text = result.replyText.trim();
      const counts = metered ? usage : undefined;
      if (job.signal.aborted || !current(ctx, request) || /^skip$/i.test(text)) return {state:'skip', usage:counts};
      if (result.assistantMessage.stopReason !== 'stop' || !text || text.length > 4096) return {state:'error', usage:counts};
      return {state:'ready', text, usage:counts};
    } catch {
      return {state:'error', usage:metered ? usage : undefined};
    } finally { active = undefined; }
  }
  function start(ctx: ExtensionContext) {
    if (ctx.agent.kind !== 'main' || !ctx.hasUI) return;
    context = ctx;
    if (server) return;
    mkdirSync(dir, {recursive:true, mode:0o700});
    chmodSync(dir, 0o700);
    rmSync(path, {force:true});
    server = createServer(socket => {
      socket.on('error', () => socket.destroy());
      socket.setTimeout(50000, () => socket.destroy());
      socket.setEncoding('utf8');
      let line = '';
      socket.on('data', chunk => {
        line += chunk;
        if (line.length > 16384) return socket.destroy();
        if (!line.includes('\n')) return;
        socket.pause();
        try {
          const request = JSON.parse(line);
          const result = request.op === 'send' ? submit(request) : generate(request);
          result.then(reply => socket.end(JSON.stringify(reply) + '\n'), () => socket.destroy());
        } catch { socket.destroy(); }
      });
    });
    server.on('error', () => { ctx.ui.notify('Redrive could not open its local connection', 'warning'); });
    server.listen(path).unref();
  }
  pi.on('session_start', (_, ctx) => start(ctx));
  pi.on('session_switch', (_, ctx) => { active?.abort(); start(ctx); });
  pi.on('agent_start', (_, ctx) => { active?.abort(); if (ctx.agent.kind === 'main') context = ctx; });
  pi.on('session_tree', () => { active?.abort(); });
  pi.on('session_branch', () => { active?.abort(); });
  pi.on('session_shutdown', () => {
    active?.abort();
    if (server) { server.close(); server = undefined; rmSync(path, {force:true}); }
  });
}
