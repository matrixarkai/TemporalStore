// SPDX-License-Identifier: Apache-2.0
//! Block manifests: what a module is, what it connects to and how it is started. The built-in
//! ones are in blocks.json; an operator adds others as files in the TSSTUDIO_BLOCKS directory.
//! schema.rs turns every version of the format into the one form checked and used here.
//! Manifest text ends up in a shell script, so every field has a narrow alphabet.
use crate::schema;
use serde_json::Value;
use std::path::Path;
use std::sync::OnceLock;

const BUILT_IN: &str = include_str!("blocks.json");
static CATALOG: OnceLock<Vec<Value>> = OnceLock::new();

const FIELDS: &[&str] = &["block", "title", "kind", "provides", "requires", "accepts", "runnable", "note",
    "license", "binary", "image", "port", "container_port", "health", "metrics", "env", "gives",
    "min_members", "max_instances", "protocol", "routes", "events", "tenancy", "guarantees",
    "schema", "settings", "version", "labels", "args", "binds", "quorum", "holds", "for_users",
    "keys", "fields", "load", "policy"];
/// Filled in when the launch script is written. {member}, {peers} and {endpoints} only make sense in
/// `gives` and `for_users`.
pub const PLACEHOLDERS: &[&str] = &["{port}", "{grpc_port}", "{index}", "{member}", "{peers}", "{dir}", "{secret}",
    "{host}", "{endpoints}"];

/// The port lists are always lists in the catalog, so readers need not check which form was written.
fn complete(mut manifest: Value) -> Value {
    for key in ["requires", "accepts"] {
        if manifest[key].is_null() {
            manifest[key] = Value::Array(Vec::new());
        }
    }
    if manifest["provides"].is_string() {
        manifest["provides"] = Value::Array(vec![manifest["provides"].take()]);
    }
    manifest
}

fn built_in() -> Vec<Value> {
    let found = schema::read_all(BUILT_IN).expect("blocks.json is valid");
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
        let found = schema::read(&text).map_err(&fail)?;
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

/// Text for a variable or an argument: placeholders and characters no shell would act on.
fn template(value: &Value) -> bool {
    let Some(value) = value.as_str() else { return false };
    let mut rest = value.to_string();
    for placeholder in PLACEHOLDERS {
        rest = rest.replace(placeholder, "");
    }
    !value.is_empty() && value.len() <= 200 && (rest.is_empty() || only(&rest, "_.:/=,+-"))
}

fn plain_path(text: &str) -> bool {
    text.starts_with('/') && only(text, "/_-")
}

pub fn check(manifest: &Value) -> Result<(), String> {
    let fields = manifest.as_object().ok_or("a manifest is one JSON object")?;
    // Fields starting x- are the author's own. Studio keeps them and never acts on them.
    let extension = |key: &str| key.strip_prefix("x-").is_some_and(lower);
    if let Some(unknown) = fields.keys().find(|key| !FIELDS.contains(&key.as_str()) && !extension(key)) {
        return Err(format!("unknown field {unknown}"));
    }
    let text = |key: &str| manifest[key].as_str().unwrap_or_default();
    let require = |ok: bool, what: &str| if ok { Ok(()) } else { Err(format!("invalid or missing {what}")) };
    require(lower(text("block")), "block")?;
    require(only(text("title"), " ._-") && text("title").len() <= 40, "title")?;
    require(["process", "option", "external", "data"].contains(&text("kind")), "kind")?;
    let data = text("kind") == "data";
    let provides = match &manifest["provides"] {
        Value::Array(list) => (1..=8).contains(&list.len()) && list.iter().all(|v| v.as_str().is_some_and(lower)),
        one => one.as_str().is_some_and(lower),
    };
    require(provides || data, "provides")?;
    check_data(fields, data)?;
    require(manifest["runnable"].is_boolean(), "runnable")?;
    require(text("note").len() <= 200, "note")?;
    for key in ["requires", "accepts", "holds"] {
        let ok = fields.get(key).is_none_or(|list| {
            list.as_array().is_some_and(|list| list.iter().all(|v| v.as_str().is_some_and(lower)))
        });
        require(ok, key)?;
    }
    if fields.contains_key("for_users") && text("kind") != "option" {
        return Err("invalid for_users".into());
    }
    for key in ["env", "gives", "for_users"] {
        let Some(vars) = fields.get(key) else { continue };
        let vars = vars.as_object().ok_or(format!("{key} is an object"))?;
        for (name, value) in vars {
            require(variable(name), name)?;
            require(value == "" || template(value), name)?;
        }
    }
    check_launch(fields, &text)?;
    for key in ["health", "metrics"] {
        let ok = fields.get(key).is_none_or(|_| plain_path(text(key)) || (key == "health" && text(key) == "tcp"));
        require(ok, key)?;
    }
    for key in ["min_members", "max_instances"] {
        require(fields.get(key).is_none_or(|v| v.as_u64().is_some_and(|n| (1..=32).contains(&n))), key)?;
    }
    check_contract(fields)?;
    require(fields.get("quorum").is_none_or(Value::is_boolean), "quorum")?;
    require(fields.get("schema").is_none_or(|v| matches!(v.as_u64(), Some(1 | 2))), "schema")?;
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

/// How a key finds its unit, what is kept on each unit, and the policy a graph may change.
fn check_data(fields: &serde_json::Map<String, Value>, data: bool) -> Result<(), String> {
    const LINES: [&str; 4] = ["keys", "fields", "load", "policy"];
    if !data {
        return match LINES.iter().find(|line| fields.contains_key(**line)) {
            Some(line) => Err(format!("invalid {line}: only a data block has it")),
            None => Ok(()),
        };
    }
    let one_of = |value: &Value, allowed: &[&str]| value.as_str().is_some_and(|v| allowed.contains(&v));
    if !fields.get("keys").is_some_and(|v| one_of(v, &["hash-range", "hash-slot", "listed"])) {
        return Err("invalid or missing keys".into());
    }
    for line in ["fields", "load"] {
        let ok = fields.get(line).is_none_or(|v| v.as_object().is_some_and(|v| v.len() <= 16 && v.iter()
            .all(|(name, kind)| lower(name) && one_of(kind, &["string", "integer", "boolean", "size", "duration"]))));
        if !ok {
            return Err(format!("invalid {line}"));
        }
    }
    let ok = fields.get("policy").is_none_or(|v| v.as_object().is_some_and(|v| v.len() <= 32 && v.iter()
        .all(|(name, value)| lower(name) && (value.is_u64() || value.is_boolean()
            || value.as_str().is_some_and(|v| v.len() <= 40 && only(v, "_.-"))))));
    if !ok {
        return Err("invalid settings".into());
    }
    Ok(())
}

/// Arguments, the addresses a block asks to be given, and descriptions of the block itself.
fn check_launch<'a>(fields: &'a serde_json::Map<String, Value>, text: &dyn Fn(&str) -> &'a str) -> Result<(), String> {
    let fail = |what: &str| Err(format!("invalid {what}"));
    if let Some(args) = fields.get("args") {
        let ok = args.as_array().is_some_and(|list| list.len() <= 32 && list.iter().all(template));
        if !ok || text("kind") == "option" {
            return fail("args");
        }
    }
    if let Some(binds) = fields.get("binds") {
        let wanted = |capability: &str| ["requires", "accepts"].iter().any(|key| {
            fields.get(*key).and_then(Value::as_array).is_some_and(|l| l.iter().any(|v| v == capability))
        });
        let ok = binds.as_object().is_some_and(|binds| binds.iter().all(|(capability, vars)| {
            wanted(capability) && vars.as_object().is_some_and(|vars| {
                vars.iter().all(|(name, value)| variable(name) && template(value))
            })
        }));
        if !ok || text("kind") == "option" {
            return fail("binds");
        }
    }
    if let Some(version) = fields.get("version") {
        if !version.as_str().is_some_and(|v| v.len() <= 20 && only(v, ".+-")) {
            return fail("version");
        }
    }
    if let Some(labels) = fields.get("labels") {
        let ok = labels.as_object().is_some_and(|labels| labels.len() <= 16
            && labels.iter().all(|(key, v)| lower(key) && v.as_str().is_some_and(|v| v.len() <= 120)));
        if !ok {
            return fail("labels");
        }
    }
    Ok(())
}

fn variable(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_uppercase())
        && name.chars().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

/// A whole number with one of the given unit suffixes, in the smallest unit.
fn with_unit(value: &str, units: &[(&str, u64)]) -> Option<u64> {
    let digits = value.find(|c: char| !c.is_ascii_digit())?;
    let (number, unit) = value.split_at(digits);
    let factor = units.iter().find(|(name, _)| *name == unit)?.1;
    number.parse::<u64>().ok()?.checked_mul(factor)
}

/// The text a setting takes for this value, if the value fits the declaration. A secret is given
/// as the name of a variable on the machine that launches, so its value is never stored.
pub fn setting_text(setting: &Value, value: &Value) -> Result<String, String> {
    let within = |n: u64| {
        let low = setting["min"].as_u64().unwrap_or(0);
        let high = setting["max"].as_u64().unwrap_or(u64::MAX);
        if n < low || n > high { Err(format!("is from {low} to {high}")) } else { Ok(n.to_string()) }
    };
    if setting["secret"] == true {
        return value.as_str().filter(|name| variable(name)).map(|name| format!("${{{name}:?set {name}}}"))
            .ok_or_else(|| "takes the name of an environment variable, not the secret itself".into());
    }
    match setting["type"].as_str() {
        Some("integer") => within(value.as_u64().ok_or("takes a whole number")?),
        Some("boolean") => value.as_bool().map(|b| b.to_string()).ok_or_else(|| "takes true or false".into()),
        Some("string") => {
            if let Some(values) = setting["values"].as_array() {
                if !values.contains(value) {
                    let names: Vec<&str> = values.iter().filter_map(Value::as_str).collect();
                    return Err(format!("is one of {}", names.join(", ")));
                }
            }
            value.as_str().filter(|v| v.len() <= 200 && only(v, "_.:/=,+-")).map(str::to_string)
                .ok_or_else(|| "takes letters, digits and _.:/=,+- only".into())
        }
        // Written in the unit the service reads: milliseconds unless the manifest says seconds.
        Some("duration") => {
            let scale = if setting["unit"] == "s" { 1000 } else { 1 };
            let number = value.as_u64().or_else(|| {
                let millis = with_unit(value.as_str()?, &[("ms", 1), ("s", 1000), ("m", 60_000), ("h", 3_600_000)])?;
                (millis % scale == 0).then_some(millis / scale)
            });
            within(number.ok_or("takes a time such as 200ms, 30s, 5m or 1h")?)
        }
        Some("size") => {
            let number = value.as_u64()
                .or_else(|| with_unit(value.as_str()?, &[("KiB", 1 << 10), ("MiB", 1 << 20), ("GiB", 1 << 30)]));
            within(number.ok_or("takes bytes, or a size such as 256MiB or 4GiB")?)
        }
        _ => Err("has an unknown type".into()),
    }
}

const SETTING_FIELDS: &[&str] = &["name", "env", "arg", "type", "default", "min", "max", "about", "values",
    "unit", "required", "secret", "advanced", "deprecated"];

/// Settings are what a node on the graph may change.
fn check_settings(fields: &serde_json::Map<String, Value>) -> Result<(), String> {
    let Some(found) = fields.get("settings") else { return Ok(()) };
    let list = found.as_array().filter(|list| list.len() <= 32).ok_or("invalid settings")?;
    let option = fields.get("kind").is_some_and(|kind| kind == "option");
    let mut seen = Vec::new();
    for item in list {
        let ok = item.as_object().is_some_and(|item| {
            item.keys().all(|k| SETTING_FIELDS.contains(&k.as_str()))
                && ["about", "deprecated"].iter()
                    .all(|k| item.get(*k).is_none_or(|v| v.as_str().is_some_and(|v| v.len() <= 120)))
                && ["min", "max"].iter().all(|k| item.get(*k).is_none_or(Value::is_u64))
                && ["required", "secret", "advanced"].iter().all(|k| item.get(*k).is_none_or(Value::is_boolean))
                && item.get("values").is_none_or(|v| item["type"] == "string" && v.as_array().is_some_and(|v| {
                    (1..=16).contains(&v.len()) && v.iter().all(|v| v.as_str().is_some_and(|v| only(v, "_.-")))
                }))
                && item.get("unit").is_none_or(|v| item["type"] == "duration" && (v == "ms" || v == "s"))
        });
        let name = item["name"].as_str().unwrap_or_default();
        // A setting goes to a variable or to an argument. An option has no command of its own.
        let target = match (item.get("env"), item.get("arg")) {
            (Some(env), None) => env.as_str().is_some_and(variable),
            (None, Some(arg)) => !option && arg.as_str().is_some_and(|a| a.starts_with('-') && only(a, "-_")),
            _ => false,
        };
        if !ok || !target || !lower(name) || seen.contains(&name) {
            return Err("invalid settings".into());
        }
        seen.push(name);
        let secret = item["secret"] == true;
        if secret && (item["type"] != "string" || item.get("default").is_some()) {
            return Err(format!("{name} is secret: it is a string with no default"));
        }
        match item.get("default") {
            Some(default) => {
                setting_text(item, default).map_err(|why| format!("the default of {name} {why}"))?;
            }
            None if secret || item["required"] == true => {}
            None => return Err(format!("{name} needs a default, or required")),
        }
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
        let published: Value = serde_json::from_str(include_str!("../../block.schema.json")).unwrap();
        let mut named: Vec<&str> = published["properties"].as_object().unwrap().keys().map(String::as_str).collect();
        let mut known = schema::top_lines();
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
    fn units_choices_and_secrets_are_read_as_declared() {
        let time = json!({"type": "duration", "max": 600_000});
        assert_eq!(setting_text(&time, &json!("30s")).unwrap(), "30000");
        assert_eq!(setting_text(&time, &json!(250)).unwrap(), "250");
        assert!(setting_text(&time, &json!("1h")).is_err());
        assert!(setting_text(&json!({"type": "duration", "unit": "s"}), &json!("500ms")).is_err());
        assert_eq!(setting_text(&json!({"type": "size"}), &json!("256MiB")).unwrap(), "268435456");
        let choice = json!({"type": "string", "values": ["noeviction", "allkeys-lru"]});
        assert!(setting_text(&choice, &json!("random")).is_err());
        let secret = json!({"type": "string", "secret": true});
        assert_eq!(setting_text(&secret, &json!("REDIS_PASSWORD")).unwrap(), "${REDIS_PASSWORD:?set REDIS_PASSWORD}");
        assert!(setting_text(&secret, &json!("hunter2")).is_err());
        assert!(setting_text(&secret, &json!("A}$(id)")).is_err());
    }

    #[test]
    fn an_author_can_add_their_own_fields_and_arguments() {
        let good = json!({"schema": 2, "block": "worker", "title": "Worker", "kind": "external",
                          "provides": ["jobs", "metrics"], "requires": ["redis"], "runnable": false,
                          "x-team": {"owner": "search"}, "labels": {"tier": "batch"}, "version": "1.2.0",
                          "args": ["--port", "{port}"], "binds": {"redis": {"QUEUE_URL": "redis://{host}:{port}"}}});
        check(&good).unwrap();
        for (key, value) in [("args", json!(["a b"])), ("args", json!(["$(id)"])),
                             ("binds", json!({"kafka": {"A": "1"}})), ("binds", json!({"redis": {"A": "`id`"}})),
                             ("team", json!("search")), ("x-Bad Name", json!(1))] {
            let mut bad = good.clone();
            bad[key] = value.clone();
            assert!(check(&bad).is_err(), "{key} {value} was accepted");
        }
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
