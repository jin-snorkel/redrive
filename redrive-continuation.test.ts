import { expect, test } from 'bun:test';
import { createConnection } from 'node:net';
import { homedir } from 'node:os';
import install from './redrive-continuation';

test('local generation requires a current idle turn and preserves the main request prefix', async () => {
  const hooks = new Map();
  // This fixture exercises only the extension event-registration interface.
  const sent: unknown[] = [];
  const api = {
    on: (name:string, handler:unknown) => hooks.set(name,handler),
    sendUserMessage: async (...args:unknown[]) => { sent.push(args); },
  } as unknown as Parameters<typeof install>[0];
  install(api);
  let calls = 0;
  let idle = true;
  let draft = '';
  const ctx = {
    agent:{kind:'main'}, hasUI:true, isIdle:()=>idle, hasPendingMessages:()=>false,
    ui:{getEditorText:()=>draft},
    sessionManager:{getSessionId:()=> 'sid', getBranch:()=>[{type:'message',id:'turn',message:{role:'assistant',stopReason:'stop'}}]},
    runEphemeralTurn:async (options:{tools?:false; history?:unknown; minimizeEffort:boolean; promptText:string; onUsage:(event:unknown)=>void}) => {
      calls++;
      expect(options.tools).toBeUndefined();
      expect(options.history).toBeUndefined();
      expect(options.minimizeEffort).toBe(true);
      expect(options.promptText).toContain('profile CSV');
      options.onUsage({usage:{input:10,cacheRead:1000,cacheWrite:20,output:40}});
      return {replyText:'Measure latency and fix the bottleneck.',assistantMessage:{stopReason:'stop'}};
    },
  };
  const request = async (turn:string, body?:string) => {
    const socket = createConnection(`${homedir()}/Library/Caches/redrive/continuations/${process.pid}.v2.sock`);
    let data = '';
    const payload = body === undefined ? {choices:['profile CSV']} : {op:'send',body};
    socket.on('connect',()=>socket.write(JSON.stringify({session:'sid', turn, ...payload})+'\n'));
    for await (const chunk of socket) data+=chunk;
    return JSON.parse(data);
  };
  hooks.get('session_start')({},ctx);
  try {
    expect((await request('stale')).state).toBe('busy');
    idle=false;
    expect((await request('turn')).state).toBe('busy');
    idle=true;
    expect(await request('turn')).toEqual({state:'ready',text:'Measure latency and fix the bottleneck.',usage:{input_tokens:1030,cached_input_tokens:1000,output_tokens:40}});
    expect(calls).toBe(1);
    expect((await request('stale','old')).error).toBeTruthy();
    idle=false;
    expect((await request('turn','busy')).error).toBeTruthy();
    idle=true;
    draft='unfinished';
    expect((await request('turn','draft')).error).toBeTruthy();
    draft='';
    expect(await request('turn','approved\nreply')).toEqual({accepted:true});
    expect((await request('turn','duplicate')).error).toBeTruthy();
    expect(sent).toEqual([['approved\nreply',{deliverAs:'followUp',attribution:'agent'}]]);
  } finally { hooks.get('session_shutdown')(); }
});
