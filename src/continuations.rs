use crate::generate;
use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::{fs, os::unix::fs::DirBuilderExt, sync::mpsc, thread};

// Only the active offer on each refresh can start a job. Never queue a backlog
// of prompts which may already be stale when the previous generation ends.
pub struct Continuations {
    db: Connection,
    worker: mpsc::Sender<(String, Value)>,
    results: mpsc::Receiver<(String, Result<Value>)>,
    busy: bool,
    requested: std::collections::HashSet<String>,
}

impl Continuations {
    fn database() -> Result<Connection> {
        let dir = generate::directory()?;
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir)?;
        Ok(Connection::open(dir.join("offers.db"))?)
    }

    pub fn open() -> Result<Self> {
        Self::new(Self::database()?, generate::generate)
    }

    pub fn usage() -> Result<Value> {
        let db = Self::database()?;
        Self::initialize(&db)?;
        let mut stmt = db.prepare("SELECT state,usage FROM drafts")?;
        let mut rows = stmt.query([])?;
        let (mut calls, mut missing, mut input, mut cached, mut output) = (0, 0, 0, 0, 0);
        while let Some(row) = rows.next()? {
            if let Some(raw) = row.get::<_, Option<String>>(1)? {
                let usage: Value = serde_json::from_str(&raw)?;
                calls += 1;
                input += usage["input_tokens"].as_u64().unwrap_or_default();
                cached += usage["cached_input_tokens"].as_u64().unwrap_or_default();
                output += usage["output_tokens"].as_u64().unwrap_or_default();
            } else if row.get::<_, String>(0)? == "ready" {
                missing += 1;
            }
        }
        Ok(
            json!({"measured_calls":calls,"unmetered_drafts":missing,"input_tokens":input,
            "cached_input_tokens":cached,"output_tokens":output,"total_tokens":input+output}),
        )
    }

    fn initialize(db: &Connection) -> Result<()> {
        db.execute_batch("CREATE TABLE IF NOT EXISTS drafts (
            turn TEXT PRIMARY KEY, state TEXT NOT NULL, body TEXT, created INTEGER DEFAULT (strftime('%s','now'))
        ); DELETE FROM drafts WHERE created < strftime('%s','now') - 2592000;
        UPDATE drafts SET state='error' WHERE state='pending' AND created < strftime('%s','now') - 180;")?;
        if !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('drafts') WHERE name='usage')",
            [],
            |row| row.get::<_, bool>(0),
        )? {
            db.execute_batch("ALTER TABLE drafts ADD COLUMN usage TEXT")?;
        }
        Ok(())
    }

    fn new(db: Connection, run: fn(&Value) -> Result<Value>) -> Result<Self> {
        Self::initialize(&db)?;
        let (worker, jobs) = mpsc::channel::<(String, Value)>();
        let (out, results) = mpsc::channel();
        thread::spawn(move || {
            for (id, context) in jobs {
                if out.send((id, run(&context))).is_err() {
                    break;
                }
            }
        });
        Ok(Self {
            db,
            worker,
            results,
            busy: false,
            requested: Default::default(),
        })
    }

    pub fn update(&mut self, items: &mut [Value], deepen: Option<&str>) -> Result<()> {
        self.requested
            .retain(|id| items.iter().any(|item| item["id"] == id.as_str()));
        let mut deferred = None;
        if let Ok((key, result)) = self.results.try_recv() {
            self.busy = false;
            let result = result.unwrap_or_else(|_| json!({"state":"error"}));
            if result["state"] == "busy" {
                self.db.execute(
                    "DELETE FROM drafts WHERE turn=?1 AND state='pending'",
                    [&key],
                )?;
                deferred = Some(key);
            } else {
                self.db.execute(
                    "UPDATE drafts SET state=?2,body=?3,usage=?4 WHERE turn=?1",
                    params![
                        key,
                        result["state"].as_str(),
                        result["text"].as_str(),
                        result
                            .get("usage")
                            .filter(|u| u.is_object())
                            .map(Value::to_string)
                    ],
                )?;
            }
        }
        for item in items {
            let (_, identity) = item["id"]
                .as_str()
                .and_then(|id| id.split_once(':'))
                .context("Invalid offer ID")?;
            let (_, turn) = identity.split_once(':').context("Invalid turn ID")?;
            let key = format!("omp:{identity}");
            let turn = turn.to_owned();
            let cached = self
                .db
                .query_row("SELECT state,body FROM drafts WHERE turn=?1", [&key], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
                })
                .optional()?;
            if let Some((state, body)) = cached {
                item["state"] = json!(state);
                if let Some(body) = body {
                    item["continuation"] = json!(body);
                }
            } else {
                if item["hasExtension"] != true {
                    item["state"] = json!("reload");
                    continue;
                }
                let id = item["id"].as_str().unwrap();
                if deepen == Some(id) {
                    self.requested.insert(id.to_owned());
                }
                if !self.requested.contains(id)
                    && item["uncachedTokens"]
                        .as_u64()
                        .is_some_and(|tokens| tokens >= 900)
                {
                    item["state"] = json!("manual");
                    continue;
                }
                if !self.requested.contains(id)
                    && !self.db.query_row(
                        "SELECT coalesce(julianday(?1) > julianday('now', '-5 minutes'), 0)",
                        [item["repliedAt"].as_str()],
                        |r| r.get::<_, bool>(0),
                    )?
                {
                    item["state"] = json!("manual");
                    continue;
                }
                item["state"] = json!("pending");
                if !self.busy
                    && deferred.as_ref() != Some(&key)
                    && self.db.execute(
                        "INSERT OR IGNORE INTO drafts(turn,state) VALUES (?1,'pending')",
                        [&key],
                    )? == 1
                {
                    let context = json!({"pid":item["pid"],"session":item["session"],"turn":turn,"choices":item["choices"]});
                    self.worker
                        .send((key, context))
                        .map_err(|_| anyhow::anyhow!("Generation worker stopped"))?;
                    self.requested.remove(item["id"].as_str().unwrap());
                    self.busy = true;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn older_replies_wait_for_an_explicit_request() {
        let mut queue = Continuations::new(Connection::open_in_memory().unwrap(), |_| {
            Ok(json!({"state":"skip"}))
        })
        .unwrap();
        let recent: String = queue
            .db
            .query_row("SELECT datetime('now','-4 minutes')", [], |r| r.get(0))
            .unwrap();
        let old: String = queue
            .db
            .query_row("SELECT datetime('now','-300 seconds')", [], |r| r.get(0))
            .unwrap();
        let mut items = [
            json!({"id":"8:sid:old","hasExtension":true,"repliedAt":old}),
            json!({"id":"9:sid:new","hasExtension":true,"repliedAt":recent}),
        ];
        queue.update(&mut items, None).unwrap();
        assert_eq!(items[0]["state"], "manual");
        assert_eq!(items[1]["state"], "pending");
        let mut manual = Continuations::new(Connection::open_in_memory().unwrap(), |_| {
            Ok(json!({"state":"skip"}))
        })
        .unwrap();
        manual.update(&mut items[..1], Some("8:sid:old")).unwrap();
        assert_eq!(
            manual
                .db
                .query_row("SELECT turn FROM drafts", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "omp:sid:old"
        );
    }

    #[test]
    fn expensive_replies_require_manual_deepen_but_allow_override() {
        let mut queue = Continuations::new(Connection::open_in_memory().unwrap(), |_| {
            Ok(json!({"state":"skip"}))
        })
        .unwrap();
        let replied_at: String = queue
            .db
            .query_row("SELECT datetime('now')", [], |r| r.get(0))
            .unwrap();
        let mut items = [
            json!({"id":"8:sid:exp","hasExtension":true,"repliedAt":replied_at,"uncachedTokens":900}),
            json!({"id":"8:sid:cheap","hasExtension":true,"repliedAt":replied_at,"uncachedTokens":899}),
            json!({"id":"8:sid:unknown","hasExtension":true,"repliedAt":replied_at}),
        ];
        queue.update(&mut items, None).unwrap();
        assert_eq!(items[0]["state"], "manual");
        assert_eq!(items[1]["state"], "pending");
        assert_eq!(items[2]["state"], "pending");

        let mut manual = Continuations::new(Connection::open_in_memory().unwrap(), |_| {
            Ok(json!({"state":"skip"}))
        })
        .unwrap();
        manual.update(&mut items[..1], Some("8:sid:exp")).unwrap();
        assert_eq!(items[0]["state"], "pending");
        assert_eq!(
            manual
                .db
                .query_row("SELECT turn FROM drafts", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "omp:sid:exp"
        );
    }

    #[test]
    fn only_use_matching_session_turn_cache() {
        let mut queue = Continuations::new(Connection::open_in_memory().unwrap(), |_| {
            panic!("no extension")
        })
        .unwrap();
        queue.db.execute("INSERT INTO drafts(turn,state,body) VALUES ('omp:sid:turn','ready','New milestone'),('sid:old','ready','Standalone draft')", []).unwrap();
        let mut items = [
            json!({"id":"8:sid:turn","pid":8}),
            json!({"id":"8:sid:old","pid":8}),
        ];
        queue.update(&mut items, None).unwrap();
        assert_eq!(items[0]["continuation"], "New milestone");
        assert_eq!(items[1]["state"], "reload");
        assert!(items[1].get("continuation").is_none());
    }
}
