// SPDX-License-Identifier: Apache-2.0
//! Service definitions: the versioned contract between Studio, the gateway and the runtime.
use crate::util::{python_json, sha256_hex, Fail};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;

const MAX_INT: i64 = 1_000_000_000;

fn require(condition: bool, message: impl Into<String>) -> Result<(), Fail> {
    if condition {
        Ok(())
    } else {
        Err(Fail::invalid(message))
    }
}

/// `[a-z][a-z0-9-]{0,29}`: service, tenant, event and token names.
pub fn is_name(text: &str) -> bool {
    word(text, '-')
}

fn is_ident(text: &str) -> bool {
    word(text, '_')
}

pub fn is_path(text: &str) -> bool {
    text.strip_prefix('/').is_some_and(is_name)
}

fn word(text: &str, joiner: char) -> bool {
    text.len() <= 30
        && text.starts_with(|c: char| c.is_ascii_lowercase())
        && text.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == joiner)
}

pub fn integer(value: &Value, low: i64, high: i64, what: &str) -> Result<i64, Fail> {
    value
        .as_i64()
        .filter(|n| (low..=high).contains(n))
        .ok_or_else(|| Fail::invalid(format!("{what} must be an integer from {low} to {high}")))
}

fn optional(object: &Map<String, Value>, field: &str, default: i64, low: i64, high: i64, what: &str) -> Result<i64, Fail> {
    match object.get(field) {
        None => Ok(default),
        Some(value) => integer(value, low, high, what),
    }
}

fn fields<'a>(value: &'a Value, required: &[&str], allowed: &[&str], what: &str) -> Result<&'a Map<String, Value>, Fail> {
    let object = value.as_object().ok_or_else(|| Fail::invalid(format!("{what} must be an object")))?;
    let missing: Vec<&str> = required.iter().copied().filter(|k| !object.contains_key(*k)).collect();
    require(missing.is_empty(), format!("{what} is missing {}", missing.join(", ")))?;
    let unknown: Vec<&str> = object
        .keys()
        .map(String::as_str)
        .filter(|k| !required.contains(k) && !allowed.contains(k))
        .collect();
    require(unknown.is_empty(), format!("{what} has unknown fields: {}", unknown.join(", ")))?;
    Ok(object)
}

fn named<'a>(value: &'a Value, matches: fn(&str) -> bool, what: &str) -> Result<&'a str, Fail> {
    value
        .as_str()
        .filter(|s| matches(s))
        .ok_or_else(|| Fail::invalid(format!("invalid {what}: {value}")))
}

/// Control, format, separator and private-use characters: they can hide or reorder what
/// a person reads. Close to Python's `str.isprintable`, without a Unicode table.
fn unprintable(c: char) -> bool {
    c.is_control()
        || (c.is_whitespace() && c != ' ')
        || matches!(c, '\u{ad}' | '\u{600}'..='\u{605}' | '\u{61c}' | '\u{6dd}' | '\u{70f}' | '\u{180e}'
            | '\u{200b}'..='\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2060}'..='\u{206f}' | '\u{feff}'
            | '\u{fff9}'..='\u{fffb}' | '\u{e000}'..='\u{f8ff}' | '\u{e0000}'..='\u{10ffff}')
}

/// Customer-supplied identifiers: non-empty, bounded, printable.
pub fn check_text<'a>(value: Option<&'a Value>, what: &str) -> Result<&'a str, Fail> {
    value
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty() && s.chars().count() <= 128 && !s.chars().any(unprintable))
        .ok_or_else(|| Fail::invalid(format!("{what} must be 1 to 128 printable characters")))
}

/// Return a normalized copy of a definition, or say why it is wrong.
pub fn validate(definition: &Value) -> Result<Value, Fail> {
    require(definition.is_object(), "definition must be an object")?;
    let kind = definition.get("kind").map_or(Some("record"), Value::as_str);
    if kind == Some("ranking") {
        let object = fields(definition, &["name", "kind"], &["window_seconds", "top_k", "score"], "definition")?;
        let score = object.get("score").map_or(Some("wilson"), Value::as_str);
        let score = score.filter(|s| ["wilson", "ratio"].contains(s));
        let score = score.ok_or_else(|| Fail::invalid("score must be one of wilson, ratio"))?;
        return Ok(json!({
            "name": named(&object["name"], is_name, "service name")?,
            "kind": "ranking",
            "window_seconds": optional(object, "window_seconds", 60, 1, 2_592_000, "window_seconds")?,
            "top_k": optional(object, "top_k", 3, 1, 100, "top_k")?,
            "score": score,
        }));
    }
    require(kind == Some("record"), "kind must be record or ranking")?;
    let object = fields(definition, &["name", "routes"], &["kind", "initial", "dedup"], "definition")?;
    let empty = json!({});
    let dedup = fields(object.get("dedup").unwrap_or(&empty), &[], &["max", "ttl_seconds"], "dedup")?;
    let routes = object["routes"].as_array().filter(|r| (1..=16).contains(&r.len()));
    let routes = routes.ok_or_else(|| Fail::invalid("routes must list 1 to 16 routes"))?;
    let mut seen = BTreeSet::new();
    let mut result = Vec::new();
    for route in routes {
        let route = fields(route, &["path", "key", "ops"], &["args", "emit"], "route")?;
        let path = named(&route["path"], is_path, "route path")?;
        require(seen.insert(path), format!("duplicate route {path}"))?;
        let key = named(&route["key"], is_ident, "key name")?;
        require(!["request_id", "tenant"].contains(&key), format!("{key} is reserved"))?;
        let args = route.get("args").unwrap_or(&empty);
        let args = args.as_object().filter(|a| a.len() <= 8);
        let args = args.ok_or_else(|| Fail::invalid("args must be an object with at most 8 entries"))?;
        let mut clean_args = Map::new();
        for (name, rule) in args {
            require(is_ident(name), format!("invalid argument name: {name:?}"))?;
            require(!["request_id", "tenant", key].contains(&name.as_str()), format!("argument {name} is reserved"))?;
            let rule = fields(rule, &[], &["min", "max", "default"], &format!("argument {name}"))?;
            let low = optional(rule, "min", 1, 0, MAX_INT, &format!("{name}.min"))?;
            let high = optional(rule, "max", 1_000_000, low, MAX_INT, &format!("{name}.max"))?;
            let mut clean = json!({"min": low, "max": high});
            if let Some(value) = rule.get("default") {
                clean["default"] = json!(integer(value, low, high, &format!("{name}.default"))?);
            }
            clean_args.insert(name.clone(), clean);
        }
        let ops = route["ops"].as_array().filter(|o| (1..=8).contains(&o.len()));
        let ops = ops.ok_or_else(|| Fail::invalid("ops must list 1 to 8 operations"))?;
        let mut clean_ops = Vec::new();
        for op in ops {
            let name = op.get("op").and_then(Value::as_str);
            let name = name.filter(|n| ["reserve", "increment", "put", "limit"].contains(n));
            let name = name.ok_or_else(|| Fail::invalid("op must be one of reserve, increment, put, limit"))?;
            let extra: &[&str] = if name == "limit" { &["max", "window_seconds"] } else { &[] };
            let required: Vec<&str> = ["op", "amount"].iter().chain(extra).copied().collect();
            let op = fields(op, &required, &[], "operation")?;
            let amount = &op["amount"];
            let amount = if amount.is_object() {
                let reference = fields(amount, &["arg"], &[], "amount")?;
                let known = reference["arg"].as_str().is_some_and(|a| clean_args.contains_key(a));
                require(known, format!("unknown argument {}", reference["arg"]))?;
                json!({"arg": reference["arg"]})
            } else {
                json!(integer(amount, if name == "put" { 0 } else { 1 }, MAX_INT, "amount")?)
            };
            let mut clean = json!({"op": name, "amount": amount});
            if name == "limit" {
                clean["max"] = json!(integer(&op["max"], 1, MAX_INT, "limit.max")?);
                clean["window_seconds"] = json!(integer(&op["window_seconds"], 1, 2_592_000, "limit.window_seconds")?);
            }
            clean_ops.push(clean);
        }
        let emit = match route.get("emit") {
            None | Some(Value::Null) => Value::Null,
            Some(name) => json!(named(name, is_name, "event name")?),
        };
        result.push(json!({"path": path, "key": key, "args": clean_args, "ops": clean_ops, "emit": emit}));
    }
    Ok(json!({
        "name": named(&object["name"], is_name, "service name")?,
        "kind": "record",
        "initial": optional(object, "initial", 0, 0, MAX_INT, "initial")?,
        "dedup": {
            "max": optional(dedup, "max", 200, 1, 1000, "dedup.max")?,
            "ttl_seconds": optional(dedup, "ttl_seconds", 86_400, 1, 2_592_000, "dedup.ttl_seconds")?,
        },
        "routes": result,
    }))
}

pub struct Plan {
    pub key: String,
    pub request_id: String,
    pub ops: Vec<Value>,
    pub fingerprint: String,
}

/// Turn a request body into a key, a request ID, operations and a fingerprint.
///
/// The fingerprint covers what the caller sent, not the definition, so a retry that
/// straddles a compatible deployment still replays its original receipt.
pub fn plan(route: &Value, body: &Value) -> Result<Plan, Fail> {
    let body = body.as_object().ok_or_else(|| Fail::invalid("body must be a JSON object"))?;
    let key_name = route["key"].as_str().unwrap_or_default();
    let args = route["args"].as_object().cloned().unwrap_or_default();
    let unknown: Vec<&str> = body
        .keys()
        .map(String::as_str)
        .filter(|k| *k != key_name && *k != "request_id" && !args.contains_key(*k))
        .collect();
    require(unknown.is_empty(), format!("unknown fields: {}", unknown.join(", ")))?;
    let key = check_text(body.get(key_name), key_name)?.to_string();
    let request_id = check_text(body.get("request_id"), "request_id")?.to_string();
    let mut values = Map::new();
    for (name, rule) in &args {
        let value = body.get(name).or_else(|| rule.get("default")).filter(|v| !v.is_null());
        let value = value.ok_or_else(|| Fail::invalid(format!("{name} is required")))?;
        let low = rule["min"].as_i64().unwrap_or(0);
        let high = rule["max"].as_i64().unwrap_or(0);
        values.insert(name.clone(), json!(integer(value, low, high, name)?));
    }
    let mut ops = Vec::new();
    for op in route["ops"].as_array().into_iter().flatten() {
        let amount = match op["amount"].get("arg").and_then(Value::as_str) {
            Some(arg) => values[arg].clone(),
            None => op["amount"].clone(),
        };
        let mut clean = json!({"op": op["op"], "amount": amount});
        if op["op"] == "limit" {
            clean["max"] = op["max"].clone();
            clean["window_ms"] = json!(op["window_seconds"].as_i64().unwrap_or(0) * 1000);
        }
        ops.push(clean);
    }
    let sent: Map<String, Value> =
        body.iter().filter(|(k, _)| *k != "request_id").map(|(k, v)| (k.clone(), v.clone())).collect();
    let fingerprint = sha256_hex(&python_json(&json!([route["path"], sent]), false));
    Ok(Plan { key, request_id, ops, fingerprint })
}
