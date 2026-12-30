// SPDX-License-Identifier: Apache-2.0
//! One TemporalStore shard and the service state kept on it.
//!
//! A `Runtime` is the only writer of its data directory. It can be linked into a
//! server, or run as the `temporal-service-local` process.
mod record;
mod window;

use serde::Deserialize;
use serde_json::Value;
use std::path::Path;
use temporalstore_rust::{Command, CommandResponse, ExecuteRequest, TemporalEngine};

#[derive(Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
enum Message {
    Apply(record::Apply),
    Get(record::Get),
    Ack(record::Ack),
    Append(window::Append),
    Rank(window::Rank),
}

/// An error the caller can act on. `code` is stable; `message` is for people.
#[derive(Debug)]
pub struct Failure {
    pub code: &'static str,
    pub message: String,
}

impl Failure {
    fn invalid(message: impl Into<String>) -> Self {
        Failure { code: "invalid", message: message.into() }
    }

    fn internal(message: impl Into<String>) -> Self {
        Failure { code: "internal", message: message.into() }
    }
}

pub struct Runtime {
    engine: TemporalEngine,
    /// Held for the life of the runtime: two writers would lose updates.
    _lock: std::fs::File,
}

impl Runtime {
    pub fn open(root: &Path) -> Result<Self, String> {
        std::fs::create_dir_all(root).map_err(|error| error.to_string())?;
        let lock = std::fs::File::create(root.join("LOCK")).map_err(|error| error.to_string())?;
        if lock.try_lock().is_err() {
            return Err("data directory is in use by another runtime".into());
        }
        let engine = TemporalEngine::with_local_dirs(
            8 << 20,
            root.join("cache"),
            root.join("blocks"),
            root.join("indexes"),
        );
        engine.load_shard(1);
        Ok(Runtime { engine, _lock: lock })
    }

    fn execute(&self, command: Command) -> Result<CommandResponse, Failure> {
        let result = self.engine.execute(ExecuteRequest { shard_id: 1, command });
        if !result.status.ok {
            return Err(Failure::internal(format!("engine error: {:?}", result.status)));
        }
        Ok(result.response)
    }

    /// Run one command given as JSON with a `cmd` field.
    pub fn handle(&mut self, command: Value) -> Result<Value, Failure> {
        let message: Message =
            serde_json::from_value(command).map_err(|error| Failure::invalid(error.to_string()))?;
        match message {
            Message::Apply(request) => self.apply(request),
            Message::Get(request) => self.get(request),
            Message::Ack(request) => self.ack(request),
            Message::Append(request) => self.append(request),
            Message::Rank(request) => self.rank(request),
        }
    }
}
