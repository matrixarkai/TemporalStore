// SPDX-License-Identifier: Apache-2.0
//! One stdin session owns one temporary shard. Only this loop writes to it.
mod window;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::io::{self, BufRead, Write};
use temporalstore_rust::{Command, CommandResponse, ExecuteRequest, TemporalEngine};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    service: String,
    tenants: HashSet<String>,
    initial: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Op {
    Reserve(i64),
    Put(i64),
    Increment(i64),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    tenant: String,
    path: String,
    key: String,
    request_id: String,
    ops: Vec<Op>,
    event: Option<String>,
}

#[derive(Serialize, Deserialize, Clone)]
struct Receipt {
    status: u16,
    value: i64,
    event: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct Record {
    value: i64,
    receipts: BTreeMap<String, Receipt>,
}

struct Runtime {
    engine: TemporalEngine,
    config: Config,
}

impl Runtime {
    fn execute(&self, command: Command) -> Result<CommandResponse, String> {
        let result = self.engine.execute(ExecuteRequest {
            shard_id: 1,
            command,
        });
        if !result.status.ok {
            return Err(format!("engine error: {:?}", result.status));
        }
        Ok(result.response)
    }

    fn call(&mut self, req: Request) -> Result<Value, String> {
        if !self.config.tenants.contains(&req.tenant) {
            return Err("unknown tenant".into());
        }
        if req.key.trim().is_empty() || req.request_id.trim().is_empty() || req.ops.is_empty() {
            return Err("missing key, request ID or operations".into());
        }
        // Tuple encoding keeps separators in customer IDs unambiguous.
        let key = json!([self.config.service, req.tenant, req.key]).to_string();
        let token = json!([req.path, req.request_id]).to_string();
        let mut record: Record = match self.execute(Command::StringGet { key: key.clone() })? {
            CommandResponse::Bytes { value: Some(bytes) } => {
                serde_json::from_slice(&bytes).map_err(|e| e.to_string())?
            }
            CommandResponse::Bytes { value: None } => Record {
                value: self.config.initial,
                receipts: BTreeMap::new(),
            },
            _ => return Err("unexpected StringGet response".into()),
        };
        if let Some(receipt) = record.receipts.get(&token) {
            return Ok(json!({"receipt":receipt, "duplicate":true}));
        }

        let mut value = record.value;
        let mut status = 200;
        for op in req.ops {
            match op {
                Op::Reserve(n) if n <= 0 => return Err("expected a positive quantity".into()),
                Op::Reserve(n) if n > value => {
                    status = 409;
                    break;
                }
                Op::Reserve(n) => value -= n,
                Op::Put(n) => value = n,
                Op::Increment(n) => value = value.checked_add(n).ok_or("integer overflow")?,
            }
        }
        if status == 200 {
            record.value = value;
        }
        let receipt = Receipt {
            status,
            value: record.value,
            event: if status == 200 { req.event } else { None },
        };
        record.receipts.insert(token, receipt.clone());
        // One write publishes both the new state and the replay result.
        let value = serde_json::to_vec(&record).map_err(|e| e.to_string())?;
        self.execute(Command::StringSet { key, value })?;
        Ok(json!({"receipt": receipt, "duplicate":false}))
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Message {
    Kv(Request),
    Window(window::Query),
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut lines = io::stdin().lock().lines();
    let config: Config = serde_json::from_str(&lines.next().ok_or("missing config")??)?;
    let dir = tempfile::tempdir()?;
    let engine = TemporalEngine::with_local_dirs(
        8 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let mut runtime = Runtime { engine, config };
    let mut output = io::stdout().lock();
    writeln!(output, "{}", json!({"ready":true}))?;
    output.flush()?;
    for line in lines {
        let reply = serde_json::from_str::<Message>(&line?)
            .map_err(|e| e.to_string())
            .and_then(|request| match request {
                Message::Kv(req) => runtime.call(req),
                Message::Window(req) => runtime.window(req),
            })
            .unwrap_or_else(|error| json!({"error":error}));
        writeln!(output, "{reply}")?;
        output.flush()?;
    }
    Ok(())
}
