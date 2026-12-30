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

/// JSON exactly as the Python server writes it before hashing: keys sorted, non-ASCII
/// escaped, and with `spaced` the default `, ` and `: ` separators. Retries are matched by
/// these hashes, so they must not change when a data directory moves between servers.
pub fn python_json(value: &Value, spaced: bool) -> String {
    let (comma, colon) = if spaced { (", ", ": ") } else { (",", ":") };
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let entries: Vec<String> = keys
                .iter()
                .map(|k| format!("{}{colon}{}", quoted(k), python_json(&map[k.as_str()], spaced)))
                .collect();
            format!("{{{}}}", entries.join(comma))
        }
        Value::Array(items) => {
            let items: Vec<String> = items.iter().map(|i| python_json(i, spaced)).collect();
            format!("[{}]", items.join(comma))
        }
        Value::String(text) => quoted(text),
        other => other.to_string(),
    }
}

fn quoted(text: &str) -> String {
    let mut result = String::new();
    for c in json!(text).to_string().chars() {
        if c.is_ascii() && c != '\u{7f}' {
            result.push(c);
        } else {
            for unit in c.encode_utf16(&mut [0; 2]) {
                result.push_str(&format!("\\u{unit:04x}"));
            }
        }
    }
    result
}

/// Compare secrets without an early exit on the first differing byte.
pub fn same_secret(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Stands in for a customer's key or request ID where the reader should not see it.
pub fn mask(value: &Value) -> Value {
    value.as_str().map_or(Value::Null, |text| json!(format!("id_{}", &sha256_hex(text)[..10])))
}
