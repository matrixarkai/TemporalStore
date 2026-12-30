// SPDX-License-Identifier: Apache-2.0
//! The runtime as a process: the first input line configures storage, and every later
//! line is one command that produces exactly one reply line.
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use temporal_service_local::Runtime;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    /// Directory that keeps the shard across restarts. Absent means temporary.
    data_dir: Option<PathBuf>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut lines = io::stdin().lock().lines();
    let config: Config = serde_json::from_str(&lines.next().ok_or("missing config")??)?;
    let temporary = match config.data_dir {
        Some(_) => None,
        None => Some(tempfile::tempdir()?),
    };
    let root = match (&config.data_dir, &temporary) {
        (Some(path), _) => path.clone(),
        (None, Some(dir)) => dir.path().to_path_buf(),
        (None, None) => return Err("no data directory".into()),
    };
    let mut output = io::stdout().lock();
    let mut runtime = match Runtime::open(&root) {
        Ok(runtime) => runtime,
        Err(message) => {
            writeln!(output, "{}", json!({ "error": message }))?;
            return Ok(());
        }
    };
    writeln!(output, "{}", json!({"ready": true}))?;
    output.flush()?;
    for line in lines {
        let reply = serde_json::from_str::<Value>(&line?)
            .map_err(|error| ("invalid", error.to_string()))
            .and_then(|command| runtime.handle(command).map_err(|f| (f.code, f.message)))
            .unwrap_or_else(|(code, message)| json!({"error": message, "code": code}));
        writeln!(output, "{reply}")?;
        output.flush()?;
    }
    Ok(())
}
