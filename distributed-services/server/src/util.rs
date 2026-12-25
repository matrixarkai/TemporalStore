// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};

/// A refusal with the HTTP status, stable code and message the caller receives.
#[derive(Debug, Clone)]
pub struct Fail {
    pub status: u16,
    pub code: &'static str,
    pub message: String,
}

impl Fail {
    pub fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        Fail { status, code, message: message.into() }
    }
    pub fn invalid(message: impl Into<String>) -> Self {
        Fail::new(400, "invalid_request", message)
    }
    pub fn missing(message: impl Into<String>) -> Self {
        Fail::new(404, "not_found", message)
    }
    pub fn body(&self) -> Value {
        json!({"error": {"code": self.code, "message": self.message}})
    }
}

impl From<rusqlite::Error> for Fail {
    fn from(error: rusqlite::Error) -> Self {
        eprintln!("metadata: {error}");
        Fail::new(500, "internal", "request failed")
    }
}

pub fn now() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0.0, |d| d.as_secs_f64())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn sha256(text: &str) -> [u8; 32] {
    Sha256::digest(text.as_bytes()).into()
}

pub fn sha256_hex(text: &str) -> String {
    hex(&sha256(text))
}

pub fn random_hex(bytes: usize) -> String {
    let mut buffer = vec![0u8; bytes];
    getrandom::getrandom(&mut buffer).expect("the system random source is unavailable");
    hex(&buffer)
}

/// JSON with object keys sorted at every level, whatever map type serde_json was built with.
pub fn sorted_json(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let entries: Vec<String> =
                keys.iter().map(|k| format!("{}:{}", json!(k), sorted_json(&map[k.as_str()]))).collect();
            format!("{{{}}}", entries.join(","))
        }
        Value::Array(items) => format!("[{}]", items.iter().map(sorted_json).collect::<Vec<_>>().join(",")),
        other => other.to_string(),
    }
}

/// Compare secrets without an early exit on the first differing byte.
pub fn same_secret(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Stands in for a customer's key or request ID where the reader should not see it.
pub fn mask(value: &Value) -> Value {
    value.as_str().map_or(Value::Null, |text| json!(format!("id_{}", &sha256_hex(text)[..10])))
}
