use anyhow::{Context, Result, anyhow, bail};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    env, fs,
    io::{BufRead, BufReader, Write},
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

fn home() -> Result<PathBuf> {
    Ok(PathBuf::from(env::var_os("HOME").context("HOME is not set")?).join(".omp"))
}

fn database(path: &Path) -> Result<Connection> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .with_context(|| format!("open read-only database {}", path.display()))?;
    db.busy_timeout(Duration::from_millis(500))?;
    Ok(db)
}

fn send_frame(sock: &mut UnixStream, frame: &Value) -> Result<()> {
    serde_json::to_writer(&mut *sock, frame)?;
    sock.write_all(b"\n")?;
    Ok(())
}

fn next_frame(reader: &mut BufReader<UnixStream>) -> Result<Value> {
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 {
        bail!("OMP disconnected")
    }
    serde_json::from_str(&line).context("invalid OMP frame")
}

fn roster(home: &Path) -> Result<(Value, BufReader<UnixStream>)> {
    let daemon = home.join("run/daemon");
    let db = database(&daemon.join("daemon.db"))?;
    let unit: Option<String> = db
        .query_row("SELECT id FROM units WHERE kind='agents'", [], |r| r.get(0))
        .optional()?;
    let unit = unit.ok_or_else(|| anyhow!("No live OMP mesh"))?;
    let mut sock = UnixStream::connect(daemon.join("daemon.sock"))?;
    sock.set_read_timeout(Some(Duration::from_secs(3)))?;
    sock.set_write_timeout(Some(Duration::from_secs(3)))?;
    let mut reader = BufReader::new(sock.try_clone()?);
    let token = fs::read_to_string(daemon.join("token"))?;
    send_frame(
        &mut sock,
        &json!({"v":1,"token":token.trim(),"client":{"pid":std::process::id(),"build":"redrive","exe":[env::current_exe()?.to_string_lossy()]}}),
    )?;
    let hello = next_frame(&mut reader)?;
    if hello.pointer("/caps/agents").and_then(Value::as_i64) != Some(3) {
        bail!("Unsupported OMP mesh version")
    }
    send_frame(
        &mut sock,
        &json!({"id":"redrive","op":"attach","unit":unit}),
    )?;
    if !next_frame(&mut reader)?
        .get("ok")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        bail!("OMP refused attachment")
    }
    let roster = next_frame(&mut reader)?;
    if roster.get("t").and_then(Value::as_str) != Some("roster") {
        bail!("Missing OMP roster")
    }
    Ok((roster, reader))
}

fn latest(path: &Path) -> Result<Option<(String, String, Value, Option<u64>)>> {
    use std::os::unix::fs::FileExt;
    let file = fs::File::open(path)?;
    let mut end = file.metadata()?.len();
    // Only the tail matters. Never load an entire tool-heavy session on each refresh.
    let mut block = [0u8; 16384];
    let mut suffix = Vec::new();
    let mut uncached = 0;
    let mut metered = false;
    while end > 0 {
        let n = end.min(block.len() as u64) as usize;
        end -= n as u64;
        file.read_exact_at(&mut block[..n], end)?;
        let mut lines = block[..n].rsplit(|b| *b == b'\n').peekable();
        while let Some(part) = lines.next() {
            if lines.peek().is_none() && end > 0 {
                suffix.extend(part.iter().rev());
                break;
            }
            let line = if suffix.is_empty() {
                part
            } else {
                suffix.extend(part.iter().rev());
                suffix.reverse();
                &suffix[..]
            };
            if line.is_empty() {
                continue;
            }
            let entry: Value = serde_json::from_slice(line)?;
            suffix.clear();
            if entry.get("type").and_then(Value::as_str) == Some("model_usage") {
                if entry.get("purpose").and_then(Value::as_str) == Some("composer-prediction") {
                    let usage = entry.get("usage").unwrap_or(&Value::Null);
                    metered |=
                        usage["input"].as_u64().is_some() || usage["cacheWrite"].as_u64().is_some();
                    uncached += usage["input"].as_u64().unwrap_or_default()
                        + usage["cacheWrite"].as_u64().unwrap_or_default();
                }
                continue;
            }
            if entry.get("type").and_then(Value::as_str) == Some("session_info") {
                continue;
            }
            match entry["customType"].as_str() {
                Some(
                    "todo_hud_state" | "session_activation" | "session_exit" | "eval-state-context"
                    | "date-cwd-reminder",
                ) => continue,
                _ => {}
            }
            let msg = entry.get("message").unwrap_or(&Value::Null);
            if msg.get("role").and_then(Value::as_str) == Some("assistant")
                && msg.get("stopReason").and_then(Value::as_str) == Some("stop")
            {
                let id = entry
                    .get("id")
                    .and_then(Value::as_str)
                    .context("assistant entry missing id")?
                    .to_owned();
                let summary = msg
                    .get("content")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter(|c| c.get("type").and_then(Value::as_str) == Some("text"))
                    .filter_map(|c| c.get("text").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("\n\n");
                return Ok(Some((
                    id,
                    summary,
                    entry["timestamp"].clone(),
                    metered.then_some(uncached),
                )));
            }
            return Ok(None);
        }
    }
    Ok(None)
}

fn session(db: &Connection, peer: &Value) -> Result<Value> {
    let pid = peer["pid"].as_i64().context("peer missing pid")?;
    let title = peer["title"]
        .as_str()
        .filter(|s| !s.is_empty())
        .or_else(|| Path::new(peer["cwd"].as_str()?).file_name()?.to_str())
        .unwrap_or("/");
    let mut row =
        json!({"pid":pid,"title":title,"session":peer["sessionId"],"status":"No transcript"});
    let path = match peer.get("sessionFile").and_then(Value::as_str) {
        Some(x) if !x.is_empty() => x,
        _ => return Ok(row),
    };
    if let Ok(modified) = fs::metadata(path).and_then(|m| m.modified())
        && let Ok(age) = modified.duration_since(std::time::UNIX_EPOCH)
    {
        row["activityAt"] = json!(age.as_secs());
    }
    let sid = match peer.get("sessionId").and_then(Value::as_str) {
        Some(x) if !x.is_empty() => x,
        _ => return Ok(row),
    };
    if !matches!(
        peer.get("status").and_then(Value::as_str),
        Some("running" | "idle")
    ) {
        row["status"] = peer["status"].clone();
        return Ok(row);
    }
    let (turn, summary, replied_at, uncached_tokens) = match latest(Path::new(path)) {
        Ok(Some(last)) => last,
        Ok(None) => {
            row["status"] = json!("No finished reply");
            return Ok(row);
        }
        Err(_) => {
            row["status"] = json!("Transcript unavailable");
            return Ok(row);
        }
    };
    row["summary"] = Value::String(summary);
    row["repliedAt"] = replied_at;
    if let Some(tokens) = uncached_tokens {
        row["uncachedTokens"] = json!(tokens);
    }

    let mut stmt = db.prepare("SELECT id,text,offer_id FROM composer_prediction_offers LEFT JOIN composer_prediction_accepts ON offer_id=id WHERE session_id=?1 AND turn_id=?2 AND session_path=?3 ORDER BY id")?;
    let rows = stmt
        .query_map(params![sid, turn, path], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<i64>>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.is_empty() || rows.iter().any(|r| r.2.is_some()) {
        row["status"] = json!(if rows.is_empty() {
            "No suggestion"
        } else {
            "Accepted"
        });
        return Ok(row);
    }
    row["id"] = json!(format!("{pid}:{sid}:{turn}"));
    row["rank"] = json!(rows[0].0);
    row["choices"] = Value::Array(rows.into_iter().map(|r| Value::String(r.1)).collect());
    row.as_object_mut().unwrap().remove("status");
    Ok(row)
}

fn deliver(
    peers: &[Value],
    db: &Connection,
    request: &Value,
    mesh: &mut BufReader<UnixStream>,
) -> Result<()> {
    let id = request
        .get("id")
        .and_then(Value::as_str)
        .context("request missing id")?;
    let pid = request
        .get("pid")
        .and_then(Value::as_i64)
        .context("request missing pid")?;
    let body = request
        .get("body")
        .and_then(Value::as_str)
        .context("request missing body")?
        .trim();
    let peer = peers
        .iter()
        .find(|p| p["pid"] == pid)
        .context("Session closed. Nothing sent.")?;
    let row = session(db, peer)?;
    if row["id"] != id || body.is_empty() {
        bail!("Turn changed or reply empty. Nothing sent.")
    }
    let (_, turn) = id.rsplit_once(':').context("Invalid offer ID")?;
    let path = crate::generate::socket(pid.try_into()?)?;
    // Only fall back before writing anything. A missing reply is not a rejection.
    let mut sock = match UnixStream::connect(path) {
        Ok(sock) => sock,
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
            ) =>
        {
            return send_peer(mesh, pid, body);
        }
        Err(e) => return Err(e.into()),
    };
    sock.set_read_timeout(Some(Duration::from_secs(10)))?;
    sock.set_write_timeout(Some(Duration::from_secs(2)))?;
    submit(&mut sock, &row["session"], turn, body)
}

fn send_peer(mesh: &mut BufReader<UnixStream>, pid: i64, body: &str) -> Result<()> {
    // The daemon publishes state to the recipient before forwarding the message.
    send_frame(
        mesh.get_mut(),
        &json!({"t":"state","state":{
            "project":"redrive:panel","sessionFile":null,"sessionId":format!("redrive-{}",std::process::id()),
            "cwd":"/","status":"idle","agents":[],"title":"Redrive"
        }}),
    )?;
    let key = "redrive-send";
    send_frame(
        mesh.get_mut(),
        &json!({"t":"send","id":key,"toPid":pid,"to":"Main","from":"Main","body":body}),
    )?;
    let deadline = Instant::now() + Duration::from_secs(12);
    let unconfirmed = "Delivery unconfirmed. Check OMP before retrying.";
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            bail!("{unconfirmed}");
        }
        mesh.get_ref().set_read_timeout(Some(remaining))?;
        let frame = next_frame(mesh).context(unconfirmed)?;
        if frame["t"] != "receipt" || frame["id"] != key {
            continue;
        }
        let receipt = &frame["receipt"];
        if matches!(
            receipt["outcome"].as_str(),
            Some("injected" | "woken" | "revived")
        ) {
            return Ok(());
        }
        bail!("{}", receipt["error"].as_str().unwrap_or(unconfirmed));
    }
}

fn submit(sock: &mut UnixStream, session: &Value, turn: &str, body: &str) -> Result<()> {
    send_frame(
        sock,
        &json!({"op":"send","session":session,"turn":turn,"body":body}),
    )?;
    let mut reader = BufReader::new(sock.try_clone()?);
    let reply =
        next_frame(&mut reader).context("Delivery unconfirmed. Check OMP before retrying.")?;
    if reply["accepted"] != true {
        bail!(
            "{}",
            reply["error"]
                .as_str()
                .unwrap_or("Delivery unconfirmed. Check OMP before retrying.")
        );
    }
    Ok(())
}

fn add_recap(db: &Connection, item: &mut Value) -> Result<()> {
    let Some(sid) = item["session"].as_str() else {
        return Ok(());
    };
    let recap = db.prepare_cached(
        "SELECT recap,created_at FROM session_recaps WHERE session_id=?1 AND trim(recap)<>'' ORDER BY created_at DESC,id DESC LIMIT 1"
    )?.query_row([sid], |row| Ok((row.get::<_,String>(0)?,row.get::<_,i64>(1)?))).optional()?;
    if let Some((text, time)) = recap {
        item["recap"] = Value::String(text);
        item["recapAt"] = json!(time);
    }
    Ok(())
}

pub fn handle(request: Value) -> Result<Value> {
    let root = home()?;
    let history = database(&root.join("agent/history.db"))?;
    let (roster, mut mesh) = roster(&root)?;
    let peers = roster["peers"].as_array().context("Missing OMP roster")?;
    if request.get("type").and_then(Value::as_str) == Some("send") {
        let id = request
            .get("id")
            .and_then(Value::as_str)
            .context("request missing id")?
            .to_owned();
        deliver(peers, &history, &request, &mut mesh)?;
        Ok(json!({"sent":id}))
    } else {
        let mut rows = Vec::new();
        let mut waiting = Vec::new();
        for peer in peers {
            let mut item = session(&history, peer)?;
            add_recap(&history, &mut item)?;
            if item.get("id").is_some() {
                item["hasExtension"] = json!(
                    crate::generate::socket(peer["pid"].as_u64().context("Invalid PID")?)?.exists()
                );
                rows.push(item);
            } else {
                waiting.push(item);
            }
        }
        waiting.sort_by_key(|row| row["pid"].as_i64());
        rows.sort_by(|a, b| {
            b.get("rank")
                .and_then(Value::as_i64)
                .cmp(&a.get("rank").and_then(Value::as_i64))
        });
        for row in &mut rows {
            if let Some(obj) = row.as_object_mut() {
                obj.remove("rank");
            }
        }
        Ok(json!({"items":rows,"waiting":waiting,"total":peers.len()}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixStream;
    fn fixture() -> (Connection, PathBuf, Value) {
        let path = env::temp_dir().join(format!(
            "redrive-{}-{:?}.jsonl",
            std::process::id(),
            std::thread::current().id()
        ));
        fs::write(&path, r#"{"id":"turn","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"hello"}]}}"#).unwrap();
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE composer_prediction_offers(id INTEGER,text TEXT,session_id TEXT,turn_id TEXT,session_path TEXT); CREATE TABLE composer_prediction_accepts(offer_id INTEGER);").unwrap();
        db.execute(
            "INSERT INTO composer_prediction_offers VALUES (1,'reply','sid','turn',?1)",
            [path.to_str().unwrap()],
        )
        .unwrap();
        let peer = json!({"pid":7,"sessionFile":path,"sessionId":"sid","status":"running","cwd":"/tmp/work","title":"Work"});
        (db, path, peer)
    }
    #[test]
    fn newest_recap_is_session_specific_and_preserves_reply() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE session_recaps(id INTEGER PRIMARY KEY,session_id TEXT,recap TEXT,created_at INTEGER);
            INSERT INTO session_recaps VALUES (1,'s','old',1),(2,'s','latest',1),(3,'other','wrong',2);").unwrap();
        let mut row = json!({"session":"s","summary":"full reply"});
        add_recap(&db, &mut row).unwrap();
        assert_eq!(row["recap"], "latest");
        assert_eq!(row["summary"], "full reply");
        let mut missing = json!({"session":"empty"});
        add_recap(&db, &mut missing).unwrap();
        assert!(missing.get("recap").is_none());
    }
    #[test]
    fn reads_only_composer_usage_for_latest_turn() {
        let path = env::temp_dir().join(format!("redrive-usage-{}.jsonl", std::process::id()));
        fs::write(&path, concat!(
            "{\"type\":\"model_usage\",\"purpose\":\"composer-prediction\",\"usage\":{\"input\":1200,\"cacheWrite\":20}}\n",
            "{\"id\":\"old\",\"message\":{\"role\":\"assistant\",\"stopReason\":\"stop\",\"content\":[]}}\n",
            "{\"type\":\"model_usage\",\"purpose\":\"recap\",\"usage\":{\"input\":4000,\"cacheWrite\":500}}\n",
            "{\"id\":\"new\",\"message\":{\"role\":\"assistant\",\"stopReason\":\"stop\",\"content\":[]}}\n",
            "{\"type\":\"model_usage\",\"purpose\":\"composer-prediction\",\"usage\":{\"input\":700,\"cacheWrite\":200}}\n"
        )).unwrap();
        let latest = latest(&path).unwrap().unwrap();
        assert_eq!(latest.0, "new");
        assert_eq!(latest.3, Some(900));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn keeps_full_reply_when_prediction_is_unavailable() {
        let (db, path, peer) = fixture();
        let message = "long reply\n".repeat(2000);
        fs::write(&path, json!({"id":"new","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":message}]}}).to_string()).unwrap();
        let row = session(&db, &peer).unwrap();
        assert_eq!(row["summary"], message);
        assert_eq!(row["status"], "No suggestion");
        assert!(row.get("id").is_none());
        fs::remove_file(path).unwrap();
    }
    #[test]
    fn restores_unused_prediction_across_restart_but_not_a_new_prompt() {
        let (db, path, peer) = fixture();
        let mut log = fs::OpenOptions::new().append(true).open(&path).unwrap();
        writeln!(
            log,
            "\n{}",
            json!({"type":"custom","customType":"session_exit"})
        )
        .unwrap();
        writeln!(
            log,
            "{}",
            json!({"type":"custom","customType":"session_activation"})
        )
        .unwrap();
        writeln!(
            log,
            "{}",
            json!({"type":"custom_message","customType":"date-cwd-reminder"})
        )
        .unwrap();
        assert_eq!(session(&db, &peer).unwrap()["choices"], json!(["reply"]));
        writeln!(
            log,
            "{}",
            json!({"type":"message","message":{"role":"user"}})
        )
        .unwrap();
        assert!(session(&db, &peer).unwrap().get("choices").is_none());
        fs::remove_file(path).unwrap();
    }
    #[test]
    fn rejects_stale_and_accepted_offers() {
        let (db, path, peer) = fixture();
        let mut request = json!({"id":"7:sid:old","pid":7,"body":"answer"});
        let peers = [peer];
        let (local, _remote) = UnixStream::pair().unwrap();
        let mut mesh = BufReader::new(local);
        assert!(
            deliver(&peers, &db, &request, &mut mesh)
                .unwrap_err()
                .to_string()
                .contains("Turn changed")
        );
        request["id"] = json!("7:sid:turn");
        db.execute("INSERT INTO composer_prediction_accepts VALUES (1)", [])
            .unwrap();
        assert!(
            deliver(&peers, &db, &request, &mut mesh)
                .unwrap_err()
                .to_string()
                .contains("Turn changed")
        );
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn existing_session_receives_named_peer_once() {
        for outcome in ["injected", "woken", "revived", "failed", "disconnect"] {
            let (db, path, mut peer) = fixture();
            let pid = 4294967295_u64;
            peer["pid"] = json!(pid);
            let (local, remote) = UnixStream::pair().unwrap();
            let receiver = std::thread::spawn(move || {
                let mut reader = BufReader::new(remote);
                let state = next_frame(&mut reader).unwrap();
                assert_eq!(state["state"]["title"], "Redrive");
                let send = next_frame(&mut reader).unwrap();
                assert_eq!(send["toPid"], pid);
                assert_eq!(send["to"], "Main");
                assert_eq!(send["body"], "edited reply");
                if outcome != "disconnect" {
                    send_frame(reader.get_mut(), &json!({"t":"peer"})).unwrap();
                    send_frame(
                        reader.get_mut(),
                        &json!({"t":"receipt","id":send["id"],"receipt":{"outcome":outcome}}),
                    )
                    .unwrap();
                }
            });
            let result = deliver(
                &[peer],
                &db,
                &json!({"id":format!("{pid}:sid:turn"),"pid":pid,"body":"edited reply"}),
                &mut BufReader::new(local),
            );
            receiver.join().unwrap();
            assert_eq!(result.is_ok(), !matches!(outcome, "failed" | "disconnect"));
            fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn one_shot_requires_explicit_acceptance() {
        for response in [
            Some(json!({"accepted":true})),
            Some(json!({"error":"Busy"})),
            None,
        ] {
            let (mut client, remote) = UnixStream::pair().unwrap();
            let accepted = response.as_ref().is_some_and(|r| r["accepted"] == true);
            let server = std::thread::spawn(move || {
                let mut reader = BufReader::new(remote);
                let frame = next_frame(&mut reader).unwrap();
                assert_eq!(
                    frame,
                    json!({"op":"send","session":"sid","turn":"turn","body":"edited\\nmessage"})
                );
                if let Some(reply) = response {
                    send_frame(reader.get_mut(), &reply).unwrap();
                }
            });
            let result = submit(&mut client, &json!("sid"), "turn", "edited\\nmessage");
            server.join().unwrap();
            assert_eq!(result.is_ok(), accepted);
        }
    }
}
