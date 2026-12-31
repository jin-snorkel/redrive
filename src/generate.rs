use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    env,
    io::{BufRead, BufReader, Write},
    os::unix::net::UnixStream,
    path::PathBuf,
    time::Duration,
};

pub fn directory() -> Result<PathBuf> {
    Ok(
        PathBuf::from(env::var_os("HOME").context("HOME is not set")?)
            .join("Library/Caches/redrive/continuations"),
    )
}

pub fn socket(pid: u64) -> Result<PathBuf> {
    Ok(directory()?.join(format!("{pid}.v2.sock")))
}

pub fn generate(context: &Value) -> Result<Value> {
    let path = socket(context["pid"].as_u64().context("Missing session PID")?)?;
    let mut stream = UnixStream::connect(path)?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    stream.set_read_timeout(Some(Duration::from_secs(50)))?;
    let request =
        json!({"session":context["session"],"turn":context["turn"],"choices":context["choices"]});
    writeln!(stream, "{request}")?;
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line)?;
    let result: Value = serde_json::from_str(&line)?;
    ensure!(
        matches!(
            result["state"].as_str(),
            Some("busy" | "ready" | "skip" | "error")
        ),
        "Invalid generation state"
    );
    Ok(result)
}
