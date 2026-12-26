// SPDX-License-Identifier: Apache-2.0
//! What a deployment would change, whether a link can work, and services as graphs.
use crate::definition::check_text;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const BREAKING: &str = "breaking";
pub const REFUSED: &str = "refused";
const ORDER: [&str; 4] = ["compatible", "behavior_change", BREAKING, REFUSED];

pub type Definitions = BTreeMap<String, Value>;

fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

fn list(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}

fn object(value: &Value) -> Map<String, Value> {
    value.as_object().cloned().unwrap_or_default()
}

fn routes(definition: &Value) -> BTreeMap<&str, &Value> {
    list(&definition["routes"]).iter().map(|r| (text(&r["path"]), r)).collect()
}

fn note(changes: &mut Vec<Value>, level: &str, message: String) {
    changes.push(json!({"level": level, "text": message}));
}

/// Compare two normalized definitions. `old` is None for a new service.
pub fn compare(old: Option<&Value>, new: &Value) -> Value {
    let mut changes = Vec::new();
    match old {
        None => note(&mut changes, ORDER[0], "new service".into()),
        Some(old) if old["kind"] != new["kind"] => {
            note(&mut changes, REFUSED, "the service kind changes, which changes how data is stored".into());
        }
        Some(old) if new["kind"] == "ranking" => {
            for field in ["window_seconds", "top_k", "score"] {
                if old[field] != new[field] {
                    note(&mut changes, ORDER[1], format!("{field}: {} to {}", old[field], new[field]));
                }
            }
        }
        Some(old) => {
            if old["initial"] != new["initial"] {
                let message = format!("initial value for new keys: {} to {}", old["initial"], new["initial"]);
                note(&mut changes, ORDER[1], message);
            }
            if old["dedup"] != new["dedup"] {
                let message = "receipt retention changes; a late retry may apply twice if it shrinks";
                note(&mut changes, ORDER[1], message.into());
            }
            compare_routes(old, new, &mut changes);
        }
    }
    let rank = |c: &Value| ORDER.iter().position(|l| *l == text(&c["level"])).unwrap_or(0);
    let verdict = ORDER[changes.iter().map(rank).max().unwrap_or(0)];
    json!({"verdict": verdict, "changes": changes})
}

fn compare_routes(old: &Value, new: &Value, changes: &mut Vec<Value>) {
    let (before, after) = (routes(old), routes(new));
    for path in before.keys().filter(|p| !after.contains_key(*p)) {
        note(changes, BREAKING, format!("route {path} is removed"));
    }
    for (path, b) in &after {
        let Some(a) = before.get(path) else {
            note(changes, ORDER[0], format!("route {path} is added"));
            continue;
        };
        if a["key"] != b["key"] {
            let message = format!("{path}: the key changes from {} to {}, which changes where data lives",
                                  text(&a["key"]), text(&b["key"]));
            note(changes, REFUSED, message);
        }
        let (old_args, new_args) = (object(&a["args"]), object(&b["args"]));
        for name in old_args.keys().filter(|n| !new_args.contains_key(*n)) {
            note(changes, BREAKING, format!("{path}: argument {name} is removed"));
        }
        for (name, rule) in &new_args {
            let required = rule.get("default").is_none();
            let Some(previous) = old_args.get(name) else {
                let level = if required { BREAKING } else { ORDER[0] };
                let tail = if required { " and required" } else { "" };
                note(changes, level, format!("{path}: argument {name} is added{tail}"));
                continue;
            };
            let range = |r: &Value| (r["min"].as_i64().unwrap_or(0), r["max"].as_i64().unwrap_or(0));
            let ((old_min, old_max), (new_min, new_max)) = (range(previous), range(rule));
            if new_min > old_min || new_max < old_max {
                note(changes, BREAKING, format!("{path}: argument {name} accepts a narrower range"));
            } else if (new_min, new_max) != (old_min, old_max) {
                note(changes, ORDER[0], format!("{path}: argument {name} accepts a wider range"));
            }
            if previous.get("default").is_some() && required {
                note(changes, BREAKING, format!("{path}: argument {name} is now required"));
            } else if previous.get("default") != rule.get("default") {
                note(changes, ORDER[1], format!("{path}: default of {name} changes"));
            }
        }
        if a["ops"] != b["ops"] {
            note(changes, ORDER[1], format!("{path}: operations change"));
        }
        if a["emit"] != b["emit"] {
            note(changes, ORDER[1], format!("{path}: emitted event changes from {} to {}", a["emit"], b["emit"]));
        }
    }
}

/// Why this link cannot work against these definitions, if it cannot. Each field of
/// `mapping` fills the target request: "$key" is the source record's key.
pub fn check_link(link: &Value, services: &Definitions) -> Option<String> {
    let (source_name, target_name) = (text(&link["source"]), text(&link["target"]));
    let (Some(source), Some(target)) = (services.get(source_name), services.get(target_name)) else {
        return Some("both services must be deployed".into());
    };
    if source["kind"] != "record" || target["kind"] != "record" {
        return Some("only record services can be linked".into());
    }
    if !list(&source["routes"]).iter().any(|r| r["emit"] == link["event"]) {
        return Some(format!("{source_name} does not emit {}", text(&link["event"])));
    }
    let Some(route) = list(&target["routes"]).iter().find(|r| r["path"] == link["route"]) else {
        return Some(format!("{target_name} has no route {}", text(&link["route"])));
    };
    let Some(mapping) = link["mapping"].as_object() else {
        return Some("mapping must be an object".into());
    };
    let key_name = text(&route["key"]);
    let args = object(&route["args"]);
    let unknown: Vec<&str> =
        mapping.keys().map(String::as_str).filter(|k| *k != key_name && !args.contains_key(*k)).collect();
    if !unknown.is_empty() {
        return Some(format!("mapping has fields the route does not take: {}", unknown.join(", ")));
    }
    let key = mapping.get(key_name);
    if key.and_then(Value::as_str) != Some("$key") {
        if let Err(problem) = check_text(key, key_name) {
            return Some(problem.message);
        }
    }
    let value_of = |name: &str| mapping.get(name).or_else(|| args[name].get("default")).and_then(Value::as_i64);
    for (name, rule) in &args {
        let (low, high) = (rule["min"].as_i64().unwrap_or(0), rule["max"].as_i64().unwrap_or(0));
        if !value_of(name).is_some_and(|v| (low..=high).contains(&v)) {
            return Some(format!("mapping needs {name} as an integer from {low} to {high}"));
        }
    }
    for op in list(&route["ops"]).iter().filter(|op| op["op"] == "limit") {
        let amount = match op["amount"].get("arg").and_then(Value::as_str) {
            Some(arg) => value_of(arg),
            None => op["amount"].as_i64(),
        };
        let max = op["max"].as_i64().unwrap_or(0);
        if let Some(amount) = amount.filter(|a| *a > max) {
            return Some(format!("each delivery would ask for {amount}, above the route limit of {max}"));
        }
    }
    None
}

/// Events must not be able to travel in a circle.
pub fn has_cycle(links: &[Value]) -> bool {
    fn visit<'a>(name: &'a str, next: &BTreeMap<&'a str, Vec<&'a str>>, active: &mut BTreeSet<&'a str>,
                 done: &mut BTreeSet<&'a str>) -> bool {
        if active.contains(name) {
            return true;
        }
        if !done.insert(name) {
            return false;
        }
        active.insert(name);
        let found = next.get(name).into_iter().flatten().any(|n| visit(n, next, active, done));
        active.remove(name);
        found
    }
    let mut next: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for link in links {
        next.entry(text(&link["source"])).or_default().push(text(&link["target"]));
    }
    let (mut active, mut done) = (BTreeSet::new(), BTreeSet::new());
    next.keys().any(|name| visit(name, &next, &mut active, &mut done))
}

/// Every deployed service as a block with its ports, and the links between them.
pub fn platform_graph(services: &[Value], links: &[Value]) -> Value {
    let blocks: Vec<Value> = services
        .iter()
        .map(|service| {
            let definition = &service["definition"];
            let routes: Vec<Value> = if definition["kind"] == "ranking" {
                vec![json!({"path": "/observe", "emit": null}), json!({"path": "/rank", "emit": null})]
            } else {
                list(&definition["routes"])
                    .iter()
                    .map(|r| json!({"path": r["path"], "emit": r["emit"], "key": r["key"], "args": r["args"]}))
                    .collect()
            };
            let events: BTreeSet<&str> = routes.iter().filter_map(|r| r["emit"].as_str()).collect();
            json!({"id": service["name"], "kind": definition["kind"], "version": service["version"],
                   "routes": routes, "events": events})
        })
        .collect();
    let links: Vec<Value> = links
        .iter()
        .map(|l| json!({"id": l["id"], "source": l["source"], "event": l["event"], "target": l["target"],
                        "route": l["route"], "mapping": l["mapping"]}))
        .collect();
    json!({"blocks": blocks, "links": links})
}

/// One service as nodes and edges. Every edge is declared by the definition.
pub fn graph(definition: &Value) -> Value {
    let name = text(&definition["name"]);
    let mut nodes = vec![json!({"id": "caller", "type": "caller", "label": "tenant API key"})];
    let mut edges = Vec::new();
    let mut node = |id: String, kind: &str, label: String| {
        if !nodes.iter().any(|n| n["id"] == id.as_str()) {
            nodes.push(json!({"id": id, "type": kind, "label": label}));
        }
        id
    };
    let mut edge = |from: &str, to: &str, label: String| edges.push(json!({"from": from, "to": to, "label": label}));
    if definition["kind"] == "ranking" {
        let state = node(format!("state:{name}"), "window", format!("{} s window", definition["window_seconds"]));
        let ranked = format!("top {} by {}", definition["top_k"], text(&definition["score"]));
        for (path, label) in [("/observe", "append".to_string()), ("/rank", ranked)] {
            let route = node(format!("route:{path}"), "route", format!("POST {path}"));
            edge("caller", &route, "calls".into());
            edge(&route, &state, label);
        }
    } else {
        for item in list(&definition["routes"]) {
            let path = text(&item["path"]);
            let route = node(format!("route:{path}"), "route", format!("POST {path}"));
            let state = node(format!("state:{name}"), "state", format!("{name} by tenant and key"));
            edge("caller", &route, "calls".into());
            let operations: Vec<String> = list(&item["ops"])
                .iter()
                .map(|op| {
                    let amount = op["amount"].get("arg").and_then(Value::as_str).map(String::from);
                    format!("{} {}", text(&op["op"]), amount.unwrap_or_else(|| op["amount"].to_string()))
                })
                .collect();
            edge(&route, &state, operations.join(", "));
            if let Some(emitted) = item["emit"].as_str() {
                let event = node(format!("event:{emitted}"), "event", emitted.into());
                edge(&state, &event, "emits".into());
            }
        }
    }
    json!({"service": name, "nodes": nodes, "edges": edges})
}

/// OpenAPI 3.1 description of one service.
pub fn describe(definition: &Value, version: &Value, server_url: &str) -> Value {
    let name = text(&definition["name"]);
    let identifier = json!({"type": "string", "minLength": 1, "maxLength": 128});
    let whole = |low: i64| json!({"type": "integer", "minimum": low});
    let operation = |summary: String, properties: &Map<String, Value>, required: &[String], extra: &[(&str, &str)]| {
        let mut responses = Map::new();
        let common = [("401", "Missing or revoked API key"), ("429", "Tenant rate limit or route limit reached")];
        for (code, message) in common.iter().chain(extra) {
            responses.insert((*code).into(), json!({ "description": message }));
        }
        json!({"post": {"summary": summary, "security": [{"apiKey": []}],
            "requestBody": {"required": true, "content": {"application/json": {"schema": {
                "type": "object", "additionalProperties": false,
                "properties": properties, "required": required}}}},
            "responses": responses}})
    };
    let mut paths = Map::new();
    if definition["kind"] == "ranking" {
        let entity: Vec<String> = ["user", "channel", "kind"].map(String::from).into();
        let mut rank = Map::new();
        for field in &entity {
            rank.insert(field.clone(), whole(0));
        }
        let mut observe = rank.clone();
        observe.insert("request_id".into(), identifier.clone());
        for (field, low) in [("item", 0), ("impressions", 1), ("clicks", 0), ("timestamp_ms", 0)] {
            observe.insert(field.into(), whole(low));
        }
        let mut required = entity.clone();
        required.extend(["request_id", "item", "impressions", "clicks"].map(String::from));
        paths.insert(format!("/v1/{name}/observe"),
                     operation("Add impressions and clicks for one item".into(), &observe, &required,
                               &[("200", "Recorded")]));
        paths.insert(format!("/v1/{name}/rank"),
                     operation("Rank items over the trailing window".into(), &rank, &entity, &[("200", "Ranking")]));
    } else {
        for route in list(&definition["routes"]) {
            let key = text(&route["key"]);
            let mut properties = Map::new();
            properties.insert(key.into(), identifier.clone());
            properties.insert("request_id".into(), identifier.clone());
            let mut required = vec![key.to_string(), "request_id".to_string()];
            for (arg, rule) in object(&route["args"]) {
                let mut schema = json!({"type": "integer", "minimum": rule["min"], "maximum": rule["max"]});
                match rule.get("default") {
                    Some(default) => schema["default"] = default.clone(),
                    None => required.push(arg.clone()),
                }
                properties.insert(arg, schema);
            }
            let summary: Vec<&str> = list(&route["ops"]).iter().map(|op| text(&op["op"])).collect();
            paths.insert(format!("/v1/{name}{}", text(&route["path"])),
                         operation(summary.join(", "), &properties, &required, &[
                             ("200", "Applied, or replayed from an earlier request with this request_id"),
                             ("409", "Insufficient value; nothing changed"),
                             ("422", "request_id was already used with a different body"),
                         ]));
        }
    }
    json!({"openapi": "3.1.0", "info": {"title": name, "version": version.to_string()},
           "servers": [{"url": server_url}],
           "components": {"securitySchemes": {"apiKey": {"type": "http", "scheme": "bearer"}}},
           "paths": paths})
}
