#[cfg(target_os = "macos")]
include!("panel.rs");

mod continuations;
mod generate;
mod mesh;

#[cfg(target_os = "linux")]
fn main() -> anyhow::Result<()> {
    worker()
}

fn worker() -> anyhow::Result<()> {
    use serde_json::{Value, json};
    use std::io::{self, BufRead, Write};
    let mut queue = continuations::Continuations::open();
    for line in io::stdin().lock().lines() {
        let mut request: Value = serde_json::from_str(&line?)?;
        let kind = request["type"].clone();
        let deepen = (kind == "deepen").then(|| request["id"].take());
        let result = match kind.as_str() {
            Some("usage") => continuations::Continuations::usage(),
            Some("list") => mesh::handle(request),
            _ => mesh::handle(request).map(|mut response| {
                if let Some(items) = response.get_mut("items").and_then(Value::as_array_mut) {
                    let updated = queue.as_mut().is_ok_and(|q| {
                        q.update(items, deepen.as_ref().and_then(Value::as_str))
                            .is_ok()
                    });
                    if !updated {
                        for item in items {
                            item["state"] = json!("error");
                        }
                    }
                }
                response
            }),
        };
        let response =
            result.unwrap_or_else(|e| json!({"error":format!("{e:#}"),"requestType":kind}));
        writeln!(io::stdout(), "{response}")?;
    }
    Ok(())
}
