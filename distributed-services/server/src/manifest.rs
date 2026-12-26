// SPDX-License-Identifier: Apache-2.0
//! Block manifests: what a module is, what it connects to and how it is started. The built-in
//! ones are in blocks.json; an operator adds others as files in the TSSTUDIO_BLOCKS directory.
//! Manifest text ends up in a shell script, so every field has a narrow alphabet.
use serde_json::Value;
use std::path::Path;
use std::sync::OnceLock;

const BUILT_IN: &str = include_str!("blocks.json");
static CATALOG: OnceLock<Vec<Value>> = OnceLock::new();

const FIELDS: &[&str] = &["block", "title", "kind", "provides", "requires", "accepts", "runnable", "note",
    "license", "binary", "image", "port", "container_port", "health", "metrics", "env", "gives",
    "min_members", "max_instances", "protocol", "routes", "events", "tenancy", "guarantees",
    "schema", "settings"];
/// Filled in when the launch script is written. {member} and {peers} only make sense in `gives`.
pub const PLACEHOLDERS: &[&str] = &["{port}", "{grpc_port}", "{index}", "{member}", "{peers}", "{dir}", "{secret}"];

/// Both port lists are always present in the catalog, so readers need not check for them.
fn complete(mut manifest: Value) -> Value {
    for key in ["requires", "accepts"] {
        if manifest[key].is_null() {
            manifest[key] = Value::Array(Vec::new());
        }
    }
    manifest
}

fn built_in() -> Vec<Value> {
    let found: Vec<Value> = serde_json::from_str(BUILT_IN).expect("blocks.json is valid");
    found.into_iter().map(complete).collect()
}

pub fn catalog() -> &'static [Value] {
    CATALOG.get_or_init(built_in)
}

/// Read the operator's manifests. Call once, before the first request.
pub fn load(directory: &Path) -> Result<(), String> {
    let mut paths: Vec<_> = std::fs::read_dir(directory)
        .map_err(|e| format!("{}: {e}", directory.display()))?
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.extension().is_some_and(|extension| extension == "json"))
        .collect();
    paths.sort();
    let mut all = built_in();
    for path in paths {
        let fail = |why: String| format!("{}: {why}", path.display());
        let text = std::fs::read_to_string(&path).map_err(|e| fail(e.to_string()))?;
        let found: Value = serde_json::from_str(&text).map_err(|e| fail(e.to_string()))?;
        check(&found).map_err(&fail)?;
        if all.iter().any(|other| other["block"] == found["block"]) {
            return Err(fail(format!("there is already a block named {}", found["block"])));
        }
        all.push(complete(found));
    }
    CATALOG.set(all).map_err(|_| "the block catalog was already loaded".to_string())
}

fn only(text: &str, extra: &str) -> bool {
    !text.is_empty() && text.chars().all(|c| c.is_ascii_alphanumeric() || extra.contains(c))
}

fn lower(text: &str) -> bool {
    text.len() <= 32 && text.starts_with(|c: char| c.is_ascii_lowercase())
        && text.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

fn plain_path(text: &str) -> bool {
    text.starts_with('/') && only(text, "/_-")
}

pub fn check(manifest: &Value) -> Result<(), String> {
    let fields = manifest.as_object().ok_or("a manifest is one JSON object")?;
    if let Some(unknown) = fields.keys().find(|key| !FIELDS.contains(&key.as_str())) {
        return Err(format!("unknown field {unknown}"));
    }
    let text = |key: &str| manifest[key].as_str().unwrap_or_default();
    let require = |ok: bool, what: &str| if ok { Ok(()) } else { Err(format!("invalid or missing {what}")) };
    require(lower(text("block")), "block")?;
    require(only(text("title"), " ._-") && text("title").len() <= 40, "title")?;
    require(["process", "option", "external"].contains(&text("kind")), "kind")?;
    require(lower(text("provides")), "provides")?;
    require(manifest["runnable"].is_boolean(), "runnable")?;
    require(text("note").len() <= 200, "note")?;
    for key in ["requires", "accepts"] {
        let ok = fields.get(key).is_none_or(|list| {
            list.as_array().is_some_and(|list| list.iter().all(|v| v.as_str().is_some_and(lower)))
        });
        require(ok, key)?;
    }
    for key in ["env", "gives"] {
        let Some(vars) = fields.get(key) else { continue };
        let vars = vars.as_object().ok_or(format!("{key} is an object"))?;
        for (name, value) in vars {
            require(variable(name), name)?;
            let mut rest = value.as_str().ok_or(format!("{name} is a string"))?.to_string();
            for placeholder in PLACEHOLDERS {
                rest = rest.replace(placeholder, "");
            }
            require(rest.is_empty() || only(&rest, "_.:/=,+-"), name)?;
        }
    }
    for key in ["health", "metrics"] {
        let ok = fields.get(key).is_none_or(|_| plain_path(text(key)) || (key == "health" && text(key) == "tcp"));
        require(ok, key)?;
    }
    for key in ["min_members", "max_instances"] {
        require(fields.get(key).is_none_or(|v| v.as_u64().is_some_and(|n| (1..=32).contains(&n))), key)?;
    }
    check_contract(fields)?;
    require(fields.get("schema").is_none_or(|v| v.as_u64() == Some(1)), "schema")?;
    check_settings(fields)?;
    if manifest["runnable"] == true && text("kind") != "option" {
        let port = |key: &str, highest: u64| manifest[key].as_u64().is_some_and(|p| (1024..=highest).contains(&p));
        // The gRPC port is this one plus 10000.
        require(port("port", 55_000), "port")?;
        if text("kind") == "process" {
            require(only(text("binary"), "_-"), "binary")?;
            require(!text("health").is_empty(), "health")?;
        } else {
            let image = text("image");
            require(image.starts_with(|c: char| c.is_ascii_alphanumeric()) && only(image, "./_:-"), "image")?;
            require(port("container_port", 65_535), "container_port")?;
        }
    }
    Ok(())
}

fn variable(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_uppercase())
        && name.chars().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

/// The text a setting's variable takes for this value, if the value fits the declaration.
pub fn setting_text(setting: &Value, value: &Value) -> Result<String, String> {
    match setting["type"].as_str() {
        Some("integer") => {
            let n = value.as_u64().ok_or("takes a whole number")?;
            let low = setting["min"].as_u64().unwrap_or(0);
            let high = setting["max"].as_u64().unwrap_or(u64::MAX);
            if n < low || n > high {
                return Err(format!("is from {low} to {high}"));
            }
            Ok(n.to_string())
        }
        Some("boolean") => value.as_bool().map(|b| b.to_string()).ok_or_else(|| "takes true or false".into()),
        Some("string") => value.as_str().filter(|v| v.len() <= 200 && only(v, "_.:/=,+-")).map(str::to_string)
            .ok_or_else(|| "takes letters, digits and _.:/=,+- only".into()),
        _ => Err("has an unknown type".into()),
    }
}

/// Settings are what a node on the graph may change. Each has a default, so none has to be written.
fn check_settings(fields: &serde_json::Map<String, Value>) -> Result<(), String> {
    let Some(found) = fields.get("settings") else { return Ok(()) };
    let list = found.as_array().filter(|list| list.len() <= 32).ok_or("invalid settings")?;
    let mut seen = Vec::new();
    for item in list {
        let ok = item.as_object().is_some_and(|item| {
            item.keys().all(|k| ["name", "env", "type", "default", "min", "max", "about"].contains(&k.as_str()))
                && item.get("about").is_none_or(|v| v.as_str().is_some_and(|v| v.len() <= 120))
                && ["min", "max"].iter().all(|k| item.get(*k).is_none_or(Value::is_u64))
        });
        let name = item["name"].as_str().unwrap_or_default();
        if !ok || !lower(name) || seen.contains(&name) || !item["env"].as_str().is_some_and(variable) {
            return Err("invalid settings".into());
        }
        seen.push(name);
        setting_text(item, &item["default"]).map_err(|why| format!("the default of {name} {why}"))?;
    }
    Ok(())
}

/// What a block says about itself to the blocks around it. Declared by its author: Studio shows
/// it and does not enforce it.
fn check_contract(fields: &serde_json::Map<String, Value>) -> Result<(), String> {
    let one_of = |value: &Value, allowed: &[&str]| value.as_str().is_some_and(|v| allowed.contains(&v));
    if fields.get("protocol").is_some_and(|v| !one_of(v, &["http", "grpc", "resp", "kafka", "tcp"])) {
        return Err("invalid protocol".into());
    }
    if fields.get("tenancy").is_some_and(|v| !one_of(v, &["none", "namespace", "tenant"])) {
        return Err("invalid tenancy".into());
    }
    if let Some(found) = fields.get("guarantees") {
        let ok = found.as_object().is_some_and(|found| found.iter().all(|(key, value)| match key.as_str() {
            "durability" => one_of(value, &["none", "disk", "replicated"]),
            "ordering" => one_of(value, &["none", "per-key", "per-partition"]),
            _ => false,
        }));
        if !ok {
            return Err("invalid guarantees".into());
        }
    }
    for (key, allowed) in [("routes", &["name", "method", "path", "about"][..]), ("events", &["name", "about"][..])] {
        let Some(found) = fields.get(key) else { continue };
        let ok = found.as_array().is_some_and(|list| list.len() <= 32 && list.iter().all(|item| {
            item.as_object().is_some_and(|item| {
                item.keys().all(|k| allowed.contains(&k.as_str()))
                    && item.get("name").and_then(Value::as_str).is_some_and(lower)
                    && item.get("about").is_none_or(|v| v.as_str().is_some_and(|v| v.len() <= 120))
                    && (key == "events"
                        || (item.get("method").is_some_and(|v| one_of(v, &["GET", "POST", "PUT", "DELETE"]))
                            && item.get("path").and_then(Value::as_str).is_some_and(plain_path)))
            })
        }));
        if !ok {
            return Err(format!("invalid {key}"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn built_in_manifests_pass_the_same_checks_as_added_ones() {
        for manifest in built_in() {
            check(&manifest).unwrap_or_else(|why| panic!("{}: {why}", manifest["block"]));
        }
    }

    #[test]
    fn the_published_schema_names_the_same_fields() {
        let schema: Value = serde_json::from_str(include_str!("../../block.schema.json")).unwrap();
        let mut named: Vec<&str> = schema["properties"].as_object().unwrap().keys().map(String::as_str).collect();
        let mut known = FIELDS.to_vec();
        named.sort_unstable();
        known.sort_unstable();
        assert_eq!(named, known);
    }

    #[test]
    fn a_contract_field_outside_the_schema_is_refused() {
        let good = json!({"block": "orders", "title": "Orders", "kind": "external", "provides": "orders",
                          "runnable": false, "protocol": "http", "tenancy": "tenant",
                          "guarantees": {"durability": "disk"}, "events": [{"name": "placed"}],
                          "routes": [{"name": "place", "method": "POST", "path": "/orders"}]});
        check(&good).unwrap();
        for (key, value) in [("protocol", json!("smtp")), ("tenancy", json!("yes")),
                             ("guarantees", json!({"delivery": "exactly-once"})),
                             ("events", json!([{"name": "Placed"}])),
                             ("routes", json!([{"name": "place", "method": "POST", "path": "orders"}]))] {
            let mut bad = good.clone();
            bad[key] = value.clone();
            assert!(check(&bad).is_err(), "{key} {value} was accepted");
        }
    }

    #[test]
    fn a_setting_must_fit_its_declaration() {
        let number = json!({"name": "wait-ms", "env": "WAIT_MS", "type": "integer", "default": 5, "min": 1, "max": 9});
        assert_eq!(setting_text(&number, &json!(9)).unwrap(), "9");
        assert!(setting_text(&number, &json!(10)).is_err());
        assert!(setting_text(&number, &json!("9")).is_err());
        let word = json!({"name": "upstream", "env": "UPSTREAM", "type": "string", "default": "127.0.0.1:1"});
        assert!(setting_text(&word, &json!("a;id")).is_err());
        assert!(setting_text(&word, &json!("$HOME")).is_err());
    }

    #[test]
    fn text_that_a_shell_would_run_is_refused() {
        let good = json!({"block": "valkey", "title": "Valkey", "kind": "external", "provides": "redis",
                          "image": "valkey/valkey:8", "port": 6379, "container_port": 6379, "runnable": true});
        check(&good).unwrap();
        for (key, value) in [("image", json!("x; rm -rf /")), ("image", json!("--privileged")),
                             ("env", json!({"A": "$(id)"})), ("env", json!({"A": "a b"})),
                             ("env", json!({"A B": "1"})), ("health", json!("/x\"y")),
                             ("block", json!("a b")), ("volumes", json!(["/:/host"]))] {
            let mut bad = good.clone();
            bad[key] = value.clone();
            assert!(check(&bad).is_err(), "{key} {value} was accepted");
        }
    }
}
