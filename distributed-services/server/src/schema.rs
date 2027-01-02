// SPDX-License-Identifier: Apache-2.0
//! How a block manifest is written, in every version, and the one internal form it becomes. The
//! rest of Studio reads only the internal form, so a change to the format is a change to this file
//! and to block.schema.json. Values are checked after translation, in manifest.rs.
use serde::de::{Deserialize, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};
use std::fmt;

/// Lines of a version 3 manifest that mean the same in the internal form.
const SAME: &[&str] = &["block", "title", "provides", "requires", "accepts", "holds", "gives", "binds",
    "version", "license", "note", "for_users"];
/// Lines of version 3 that are translated.
const TRANSLATED: &[&str] = &["schema", "kind", "planned", "settings"];
/// Lines only a data block has.
const DATA: &[&str] = &["keys", "fields", "load"];
/// Groups of version 3 and what each may hold. The internal form has these at the top level, so a
/// new line in a group is added here and nowhere else in this file.
const GROUPS: &[(&str, &[&str])] = &[
    ("run", &["binary", "image", "port", "container_port", "protocol", "health", "metrics", "routes",
              "events", "env", "args"]),
    ("limits", &["min_members", "max_instances", "quorum"]),
    ("traits", &["tenancy", "guarantees", "labels"]),
];

/// Every line a version 3 manifest may have at the top.
#[cfg(test)]
pub fn top_lines() -> Vec<&'static str> {
    SAME.iter().chain(TRANSLATED).chain(DATA).copied().chain(GROUPS.iter().map(|(group, _)| *group)).collect()
}

/// One manifest, from its text.
pub fn read(text: &str) -> Result<Value, String> {
    let found: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let order: SettingOrder = serde_json::from_str(text).unwrap_or_default();
    translate(found, &order.0)
}

/// A list of manifests, from its text.
pub fn read_all(text: &str) -> Result<Vec<Value>, String> {
    let found: Vec<Value> = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let order: Vec<SettingOrder> = serde_json::from_str(text).unwrap_or_default();
    found.into_iter().enumerate()
        .map(|(i, manifest)| translate(manifest, order.get(i).map_or(&[][..], |o| &o.0)))
        .collect()
}

/// Pick the translator for the version the manifest says it is written in.
fn translate(found: Value, order: &[String]) -> Result<Value, String> {
    match found["schema"].clone() {
        Value::Null => from_flat(found),
        version => match version.as_u64() {
            Some(1 | 2) => from_flat(found),
            Some(3) => from_grouped(found, order),
            _ => Err("invalid or missing schema".into()),
        },
    }
}

/// Versions 1 and 2 are flat, which is the internal form. Lines added later are not theirs.
fn from_flat(found: Value) -> Result<Value, String> {
    match ["holds", "planned", "for_users", "keys", "fields", "load", "policy"].into_iter().find(|line| !found[*line].is_null()) {
        Some(line) => Err(format!("unknown field {line}: it needs \"schema\": 3")),
        None => Ok(found),
    }
}

/// Version 3: kind is service or module, settings are named, and what starts a block is in `run`.
fn from_grouped(found: Value, order: &[String]) -> Result<Value, String> {
    let Value::Object(mut written) = found else { return Err("a manifest is one JSON object".into()) };
    let mut flat = Map::new();
    written.remove("schema");
    for (group, allowed) in GROUPS {
        let Some(held) = written.remove(*group) else { continue };
        let Value::Object(held) = held else { return Err(format!("{group} is an object")) };
        for (line, value) in held {
            if !allowed.contains(&line.as_str()) {
                return Err(format!("unknown field {group}.{line}"));
            }
            flat.insert(line, value);
        }
    }
    if written.get("kind").is_some_and(|kind| kind == "data") {
        return from_data(written, flat);
    }
    let settings = match written.remove("settings") {
        None => Vec::new(),
        Some(Value::Object(named)) => as_list(named, order)?,
        Some(_) => return Err("settings is an object of name to declaration".into()),
    };
    let planned = match written.remove("planned") {
        None => false,
        Some(value) => value.as_bool().ok_or("invalid planned")?,
    };
    let kind = written.remove("kind").unwrap_or_default();
    let (kind, startable) = match kind.as_str() {
        // A service with a program of its own is a process here; with an image or neither, external.
        Some("service") => {
            let kind = if flat.contains_key("binary") { "process" } else { "external" };
            (kind, flat.contains_key("binary") || flat.contains_key("image"))
        }
        // A module is started with its host, if it has something to hand it.
        Some("module") => {
            if let Some(line) = GROUPS[0].1.iter().copied().find(|line| flat.contains_key(*line)) {
                return Err(format!("a module has no run of its own: {line}"));
            }
            ("option", written.contains_key("gives") || !settings.is_empty())
        }
        _ => return Err("invalid or missing kind".into()),
    };
    for (line, value) in written {
        // Lines starting x- are the author's own, in every version.
        if !SAME.contains(&line.as_str()) && !line.starts_with("x-") {
            return Err(format!("unknown field {line}"));
        }
        flat.insert(line, value);
    }
    flat.insert("kind".into(), kind.into());
    flat.insert("runnable".into(), (startable && !planned).into());
    if !settings.is_empty() {
        flat.insert("settings".into(), settings.into());
    }
    Ok(Value::Object(flat))
}

/// A data block is placed, never started: its settings are policy values, not variables of a program.
fn from_data(mut written: Map<String, Value>, mut flat: Map<String, Value>) -> Result<Value, String> {
    if let Some(line) = flat.keys().next() {
        return Err(format!("data is not started: {line} is not one of its lines"));
    }
    written.remove("kind");
    let policy = written.remove("settings").unwrap_or_else(|| Value::Object(Map::new()));
    for (line, value) in written {
        let allowed = ["block", "title", "requires", "accepts", "version", "license", "note"].contains(&line.as_str());
        if !allowed && !DATA.contains(&line.as_str()) && !line.starts_with("x-") {
            return Err(format!("unknown field {line}"));
        }
        flat.insert(line, value);
    }
    flat.insert("kind".into(), "data".into());
    flat.insert("provides".into(), Value::Array(Vec::new()));
    flat.insert("runnable".into(), false.into());
    flat.insert("policy".into(), policy);
    Ok(Value::Object(flat))
}

/// Named settings as a list, in the order they were written.
fn as_list(mut named: Map<String, Value>, order: &[String]) -> Result<Vec<Value>, String> {
    let mut names: Vec<String> = order.iter().filter(|name| named.contains_key(*name)).cloned().collect();
    names.extend(named.keys().filter(|name| !order.contains(name)).cloned().collect::<Vec<_>>());
    names.dedup();
    names.into_iter().filter_map(|name| named.remove(&name).map(|declared| (name, declared)))
        .map(|(name, declared)| {
            let Value::Object(mut declared) = declared else {
                return Err(format!("setting {name} needs its declaration: type, and env or arg"));
            };
            if declared.contains_key("name") {
                return Err("invalid settings".into());
            }
            declared.insert("name".into(), name.into());
            Ok(Value::Object(declared))
        })
        .collect()
}

/// The names under `settings`, in written order, which a JSON map does not keep.
#[derive(Default)]
struct SettingOrder(Vec<String>);

struct Names(Vec<String>);

impl<'de> Deserialize<'de> for SettingOrder {
    fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        struct Manifest;
        impl<'de> Visitor<'de> for Manifest {
            type Value = SettingOrder;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a manifest")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<SettingOrder, M::Error> {
                let mut order = SettingOrder::default();
                while let Some(line) = map.next_key::<String>()? {
                    if line == "settings" {
                        order.0 = map.next_value::<Names>()?.0;
                    } else {
                        map.next_value::<IgnoredAny>()?;
                    }
                }
                Ok(order)
            }
        }
        from.deserialize_map(Manifest)
    }
}

impl<'de> Deserialize<'de> for Names {
    fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        struct Keys;
        impl<'de> Visitor<'de> for Keys {
            type Value = Names;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("settings")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Names, M::Error> {
                let mut names = Vec::new();
                while let Some(name) = map.next_key::<String>()? {
                    map.next_value::<IgnoredAny>()?;
                    names.push(name);
                }
                Ok(Names(names))
            }
            /// Older versions write a list, which keeps its own order.
            fn visit_seq<S: SeqAccess<'de>>(self, mut list: S) -> Result<Names, S::Error> {
                while list.next_element::<IgnoredAny>()?.is_some() {}
                Ok(Names(Vec::new()))
            }
        }
        from.deserialize_any(Keys)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The same sixteen blocks written in both formats.
    const FLAT: &str = include_str!("testdata/blocks-v2.json");
    const GROUPED: &str = include_str!("testdata/blocks-v3.json");

    #[test]
    fn both_formats_translate_to_the_same_blocks() {
        let now = read_all(GROUPED).unwrap();
        let before = read_all(FLAT).unwrap();
        assert_eq!(now.len(), before.len());
        for (mut now, mut before) in now.into_iter().zip(before) {
            let name = before["block"].clone();
            // The version number is not part of the internal form, and one port may be written alone.
            for manifest in [&mut now, &mut before] {
                manifest.as_object_mut().unwrap().remove("schema");
                if manifest["provides"].is_string() {
                    manifest["provides"] = json!([manifest["provides"].take()]);
                }
                for list in ["requires", "accepts"] {
                    if manifest[list].is_null() {
                        manifest[list] = json!([]);
                    }
                }
            }
            assert_eq!(now, before, "{name}");
        }
    }

    #[test]
    fn a_data_block_says_how_it_is_keyed_and_is_never_started() {
        let good = json!({"schema": 3, "block": "d", "title": "D", "kind": "data", "keys": "hash-slot",
                          "load": {"bytes": "size"}, "settings": {"max-down": 1}});
        let found = read(&good.to_string()).unwrap();
        assert_eq!((found["runnable"].as_bool(), found["policy"]["max-down"].as_u64()), (Some(false), Some(1)));
        crate::manifest::check(&found).unwrap();
        for (line, value) in [("keys", json!("round-robin")), ("keys", Value::Null), ("fields", json!({"a": "blob"})),
                              ("settings", json!({"max-down": {"env": "A"}})), ("run", json!({"port": 2000})),
                              ("provides", json!(["x"]))] {
            let mut bad = good.clone();
            bad[line] = value.clone();
            let refused = read(&bad.to_string()).and_then(|found| crate::manifest::check(&found));
            assert!(refused.is_err(), "{line} {value} was accepted");
        }
    }

    #[test]
    fn settings_keep_the_order_they_were_written_in() {
        let text = r#"{"schema": 3, "block": "a", "kind": "module", "settings":
            {"zeta": {"env": "Z", "type": "integer", "default": 1}, "alpha": {"env": "A", "type": "integer", "default": 2}}}"#;
        let found = read(text).unwrap();
        assert_eq!(found["settings"][0]["name"], "zeta");
        assert_eq!(found["settings"][1]["name"], "alpha");
    }

    #[test]
    fn a_line_in_the_wrong_place_or_version_is_refused() {
        let good = json!({"schema": 3, "block": "a", "title": "A", "kind": "service", "provides": ["a"],
                          "x-team": "search", "run": {"image": "a:1", "port": 2000, "container_port": 2000}});
        let found = read(&good.to_string()).unwrap();
        assert_eq!((found["kind"].as_str(), found["runnable"].as_bool()), (Some("external"), Some(true)));
        crate::manifest::check(&found).unwrap();
        for (line, value) in [("image", json!("a:1")), ("runnable", json!(true)), ("kind", json!("data")),
                              ("kind", json!("process")), ("run", json!({"volumes": []})), ("settings", json!([])),
                              ("settings", json!({"wait": 5})), ("schema", json!(4))] {
            let mut bad = good.clone();
            bad[line] = value.clone();
            assert!(read(&bad.to_string()).is_err(), "{line} {value} was accepted");
        }
        let module = json!({"schema": 3, "block": "m", "kind": "module", "run": {"port": 2000}});
        assert!(read(&module.to_string()).is_err());
        assert!(read(r#"{"schema": 2, "block": "a", "holds": ["b"]}"#).is_err());
    }
}
