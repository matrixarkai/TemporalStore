// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SLICE OF SOME BUCKETS, FOLDED ONTO AN OLDER IMAGE, IS THE NEWER IMAGE.
//!
//! `bucket_dump_slice::slice_of` restricts a shard state to some routing buckets and `fold_slice`
//! replaces those buckets of an older state with the slice. Two guards:
//!
//!   * `a_slice_of_the_changed_buckets_folds_an_older_image_into_the_newer_one` is the
//!     differential. A real engine builds image A with every model kind across many buckets, then
//!     changes only keys routed into a chosen bucket set -- updates, new keys and deletes, one
//!     bucket emptied of every key written to it -- giving B. Folding `slice_of(B)` onto A must
//!     give B, compared field by field over the canonical form of every serialized field.
//!   * `every_serialized_field_is_named_by_the_slice` reads `ShardState` from source and fails
//!     when a serialized field is not handled by both `slice_of` and `fold_slice`, so a field
//!     added later cannot be left out of a delta in silence.
//!
//! rust-internal: checks this crate's own image transforms, no product behaviour

#![allow(clippy::all)]

use std::collections::BTreeSet;

use crate::control::LoadShardRequest;
use crate::engine::bucket_dump_slice::{fold_slice, slice_of};
use crate::engine::hashing::block_routing_bucket;
use crate::engine::state::ShardState;
use crate::engine::{decode_index_bytes, encode_index_bytes, TemporalEngine};
use crate::types::{
    Command, ContextEvent, ContextNode, ControlStateFamily, ControlStateSelectionType,
    ExecuteRequest, FeaturePoint,
};

const START: u32 = 0;
const END: u32 = 63;

fn route(key: &str) -> u32 {
    block_routing_bucket(key, START, END)
}

fn open() -> (tempfile::TempDir, TemporalEngine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    assert!(engine
        .load_shard_with(LoadShardRequest {
            shard_id: 1,
            table_name: "delta".into(),
            shard_uri: "local://delta/1".into(),
            start_routing_bucket: START,
            end_routing_bucket: END,
            readonly: false,
            load_version: 1,
            local_node_id: Some(1),
        })
        .status
        .ok);
    (dir, engine)
}

fn run(engine: &TemporalEngine, command: Command) {
    let label = format!("{command:?}");
    let result = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(result.status.ok, "{label}: {:?}", result.status);
}

fn node(hash: u64) -> Box<ContextNode> {
    Box::new(
        serde_json::from_value(serde_json::json!({
            "node_hash": hash, "canonical_name": format!("node-{hash}"), "l0": "a short summary"
        }))
        .expect("node"),
    )
}

fn event(id: u64, at: u64) -> Box<ContextEvent> {
    Box::new(
        serde_json::from_value(serde_json::json!({
            "event_id_hash": id, "event_time_ms": at, "text": format!("event {id}")
        }))
        .expect("event"),
    )
}

/// One key per model kind. A key set is either a numbered stem spread over the shard, or one key
/// per kind found to route into a chosen bucket.
const KINDS: [&str; 13] = [
    "str", "ttl", "hash", "set", "zset", "list", "counter", "dedup", "feature", "distinct",
    "selection", "seen", "quota",
];

type Keys = std::collections::BTreeMap<&'static str, String>;

fn spread(stem: &str) -> Keys {
    KINDS.iter().map(|kind| (*kind, format!("{stem}:{kind}"))).collect()
}

/// One key per kind, each routed into `bucket`, so writing them touches that bucket's objects only.
fn placed_in(bucket: u32, tag: &str) -> Keys {
    KINDS
        .iter()
        .map(|kind| {
            let key = (0..100_000)
                .map(|index| format!("{tag}-{index}:{kind}"))
                .find(|key| route(key) == bucket)
                .unwrap_or_else(|| panic!("no {kind} key of tag {tag} routes into {bucket}"));
            (*kind, key)
        })
        .collect()
}

/// Every write the images are built from: one command per model kind.
fn writes(keys: &Keys, round: u64) -> Vec<Command> {
    let key = |kind: &str| keys[kind].clone();
    let value = format!("{}-v{round}", key("str")).into_bytes();
    vec![
        Command::StringSet { key: key("str"), value: value.clone() },
        Command::StringSetEx { key: key("ttl"), value: value.clone(), ttl_ms: 3_600_000 },
        Command::HashSet { key: key("hash"), field: format!("f{round}"), value: value.clone() },
        Command::SetAdd { key: key("set"), member: value.clone() },
        Command::ZSetAdd { key: key("zset"), member: value.clone(), score: round as f64 },
        Command::ListPush { key: key("list"), member: value.clone(), left: round % 2 == 0 },
        Command::ControlStateIncrement { key: key("counter"), timestamp_ms: 1_000 + round, amount: 3 },
        Command::ControlStateSetAndGetWithOptions {
            family: ControlStateFamily::Counter,
            key: key("dedup"),
            timestamp_ms: 1_000 + round,
            amount: 1,
            start_ms: 0,
            end_ms: 1_000_000,
            aggregator: "sum".into(),
            precision_ms: None,
            ttl_ms: None,
            uuid: Some(format!("uuid-{round}")),
        },
        Command::FeatureAppend {
            key: key("feature"),
            points: vec![FeaturePoint { timestamp_ms: 1_000 + round, value: round.to_le_bytes().to_vec() }],
        },
        Command::ControlStateChangeAdd {
            key: key("distinct"),
            timestamp_ms: 1_000 + round,
            value: value.clone(),
            precision_ms: None,
            ttl_ms: None,
        },
        Command::ControlStateSelectionSet {
            key: key("selection"),
            value: value.clone(),
            occur_time_ms: 1_000 + round,
            ttl_ms: 3_600_000,
            selection_type: ControlStateSelectionType::Last,
        },
        Command::SeenCheck { key: key("seen"), member: value.clone(), window_ms: 3_600_000 },
        Command::BucketTake { key: key("quota"), tokens: 1.0, capacity: 100.0, refill_per_sec: 0.0 },
    ]
}

/// Every serialized field of a decoded image, in a canonical form: JSON objects are ordered maps,
/// so two images holding the same contents agree here whatever order the hash maps inside them iterate in.
fn canonical(image: &[u8]) -> serde_json::Map<String, serde_json::Value> {
    let state = decode_index_bytes(image).expect("image decodes");
    match serde_json::to_value(&state).expect("state serializes") {
        serde_json::Value::Object(fields) => fields,
        other => panic!("a state did not serialize to an object: {other}"),
    }
}

fn image_of(engine: &TemporalEngine) -> Vec<u8> {
    engine.shards.with_state(1, |state| encode_index_bytes(state.expect("shard loaded")))
}

/// The buckets whose serialized bucket-map node differs between two canonical images.
fn changed_nodes(
    a: &serde_json::Map<String, serde_json::Value>,
    b: &serde_json::Map<String, serde_json::Value>,
) -> BTreeSet<u32> {
    let nodes = |image: &serde_json::Map<String, serde_json::Value>| {
        image["slot_index"]["bucket_map"].as_object().cloned().unwrap_or_default()
    };
    let (a, b) = (nodes(a), nodes(b));
    a.keys()
        .chain(b.keys())
        .filter(|bucket| a.get(*bucket) != b.get(*bucket))
        .map(|bucket| bucket.parse().expect("a bucket key is a number"))
        .collect()
}

/// Every difference between two canonical images, one line each, to depth two.
fn differences(
    got: &serde_json::Map<String, serde_json::Value>,
    want: &serde_json::Map<String, serde_json::Value>,
) -> Vec<String> {
    let mut found = Vec::new();
    let names: BTreeSet<&String> = got.keys().chain(want.keys()).collect();
    for name in names {
        let (g, w) = (got.get(name), want.get(name));
        if g == w {
            continue;
        }
        match (g, w) {
            (Some(serde_json::Value::Object(g)), Some(serde_json::Value::Object(w))) => {
                let inner: BTreeSet<&String> = g.keys().chain(w.keys()).collect();
                for key in inner {
                    if g.get(key) != w.get(key) {
                        let show = |v: Option<&serde_json::Value>| {
                            let text = v.map(|v| v.to_string()).unwrap_or_else(|| "<absent>".into());
                            text.chars().take(300).collect::<String>()
                        };
                        found.push(format!(
                            "{name}.{key}: folded {} | newer {}",
                            show(g.get(key)),
                            show(w.get(key))
                        ));
                    }
                }
            }
            _ => found.push(format!("{name}: folded {g:?} | newer {w:?}")),
        }
    }
    found
}

#[test]
fn a_slice_of_the_changed_buckets_folds_an_older_image_into_the_newer_one() {
    let (_dir, engine) = open();

    // IMAGE A: every kind, across many buckets, plus context nodes and events.
    for index in 0..160u64 {
        for command in writes(&spread(&format!("k{index}")), 1) {
            run(&engine, command);
        }
    }
    for node_hash in 1..=24u64 {
        run(&engine, Command::ContextUpsertNode { tenant_hash: 7, node: node(node_hash) });
        run(
            &engine,
            Command::ContextWriteEvent {
                tenant_hash: 7,
                node_hash,
                event: event(node_hash, 10_000 + node_hash),
                first_write_only: false,
                cold_storage: false,
            },
        );
    }
    // Keys placed in the chosen buckets, so the emptied bucket is known to hold every kind.
    let target: BTreeSet<u32> = BTreeSet::from([5, 17, 33, 60]);
    let emptied = 17u32;
    let placed: Vec<(u32, Keys)> =
        target.iter().map(|bucket| (*bucket, placed_in(*bucket, &format!("placed{bucket}")))).collect();
    for (_, keys) in &placed {
        for command in writes(keys, 1) {
            run(&engine, command);
        }
    }
    let image_a = image_of(&engine);
    let canonical_a = canonical(&image_a);
    let occupied: BTreeSet<u32> = canonical_a["slot_index"]["bucket_map"]
        .as_object()
        .unwrap()
        .keys()
        .map(|bucket| bucket.parse().unwrap())
        .collect();
    assert!(occupied.len() > 40, "image A spans only {} buckets", occupied.len());

    // IMAGE B: change only keys routed into the target buckets.
    for (bucket, keys) in &placed {
        if *bucket == emptied {
            continue;
        }
        // Updates of every kind.
        for command in writes(keys, 2) {
            run(&engine, command);
        }
        // A brand-new object of every kind.
        for command in writes(&placed_in(*bucket, &format!("fresh{bucket}")), 1) {
            run(&engine, command);
        }
    }
    // Every key ever written into the emptied bucket, deleted.
    let mut doomed: Vec<String> = Vec::new();
    for index in 0..160u64 {
        doomed.extend(spread(&format!("k{index}")).into_values());
    }
    doomed.extend(placed.iter().find(|(bucket, _)| *bucket == emptied).unwrap().1.values().cloned());
    doomed.retain(|key| route(key) == emptied);
    assert!(doomed.len() >= 13, "the emptied bucket holds only {} keys", doomed.len());
    for key in &doomed {
        run(&engine, Command::CommonDelete { key: key.clone() });
    }
    let image_b = image_of(&engine);
    let canonical_b = canonical(&image_b);

    // THE SELECTION: the target buckets, plus any node a write in them restated elsewhere. A write
    // whose internal key carries a prefix lands where that key routes, and a real delta dumps the
    // buckets that went dirty.
    let restated = changed_nodes(&canonical_a, &canonical_b);
    let selected: BTreeSet<u32> = target.union(&restated).copied().collect();
    println!("target {target:?}, nodes changed {restated:?}, selected {selected:?}");
    assert!(
        selected.len() < occupied.len() / 2,
        "the selection {selected:?} covers most of the shard, so this is not a delta"
    );
    // The emptied bucket really lost its strings and containers.
    let strings_left: Vec<String> = engine.shards.with_state(1, |state| {
        let state = state.unwrap();
        doomed
            .iter()
            .filter(|key| {
                state.string_address(key).is_some()
                    || state.bucket_index.hashes.contains_key(key)
                    || state.bucket_index.sets.contains_key(key)
                    || state.bucket_index.zsets.contains_key(key)
                    || state.bucket_index.lists.contains_key(key)
            })
            .cloned()
            .collect()
    });
    assert!(strings_left.is_empty(), "deletes did not take: {strings_left:?}");

    // SLICE B under the shard guard, so the owner index of the live shard is what names blocks.
    let slice: ShardState =
        engine.shards.with_state(1, |state| slice_of(state.unwrap(), &selected, route));
    let mut folded = decode_index_bytes(&image_a).expect("image A decodes");
    fold_slice(&mut folded, slice, &selected, route);
    let image_folded = encode_index_bytes(&folded);
    println!(
        "image A {} bytes, image B {} bytes, folded {} bytes, folded bytes equal B: {}",
        image_a.len(),
        image_b.len(),
        image_folded.len(),
        image_folded == image_b
    );

    let got = canonical(&image_folded);
    let found = differences(&got, &canonical_b);
    for line in found.iter().take(40) {
        println!("DIFFERS {line}");
    }
    assert!(
        found.is_empty(),
        "folding the slice onto image A did not give image B: {} fields differ, first: {}",
        found.len(),
        found.first().unwrap()
    );
    // The comparison is not vacuous: A and B differ, and in more than one field.
    let a_to_b = differences(&canonical_a, &canonical_b);
    assert!(a_to_b.len() > 3, "image A and image B barely differ: {a_to_b:?}");
    let fields: BTreeSet<&str> =
        a_to_b.iter().map(|line| line.split('.').next().unwrap().split(':').next().unwrap()).collect();
    println!("fields A and B differ in: {fields:?}");
}

/// The serialized fields of `ShardState`, read from its declaration: every field not carrying a
/// bare `#[serde(skip)]` among the attributes above it. Comment lines are ignored, so prose that
/// mentions the attribute cannot arm it.
fn serialized_fields(source: &str) -> Vec<String> {
    let body = source
        .split_once("pub(super) struct ShardState {")
        .expect("ShardState is declared")
        .1
        .split_once("\n}")
        .expect("ShardState's body ends")
        .0;
    let mut fields = Vec::new();
    let mut skipped = false;
    for line in body.lines() {
        if !line.starts_with("    ") || line.starts_with("        ") {
            continue;
        }
        let line = line.trim();
        if line.starts_with("//") || line.is_empty() {
            continue;
        }
        if line.starts_with('#') {
            if line == "#[serde(skip)]" {
                skipped = true;
            }
            continue;
        }
        let Some((head, _)) = line.split_once(':') else { continue };
        let name = head.split_whitespace().last().expect("a field has a name").to_string();
        if !skipped {
            fields.push(name);
        }
        skipped = false;
    }
    fields
}

/// The serialized fields `slice_source` does not handle in both directions: assigned on the slice
/// (`out.<field> =`) and folded into the base (`base.<field>`). Comment lines are ignored.
fn unhandled_fields(fields: &[String], slice_source: &str) -> Vec<String> {
    let code: String = slice_source
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");
    fields
        .iter()
        .filter(|field| {
            !code.contains(&format!("out.{field} =")) || !code.contains(&format!("base.{field}"))
        })
        .cloned()
        .collect()
}

#[test]
fn every_serialized_field_is_named_by_the_slice() {
    let state_source = include_str!("../engine_storage_state.rs");
    let slice_source = include_str!("../bucket_dump_slice.rs");
    let fields = serialized_fields(state_source);
    println!("serialized ShardState fields ({}): {fields:?}", fields.len());

    // CONTROLS ON THE READER: it finds known serialized fields, drops known skipped ones, and
    // sees a field whose type wraps onto the next line.
    for known in ["index_format_version", "seen", "bucket_index", "control_state_changes", "source_owner_range"] {
        assert!(fields.iter().any(|f| f == known), "the reader missed serialized field {known}");
    }
    for skipped in ["live_user_bytes", "expiry_by_deadline", "rollups", "shard_id", "blockless_owners"] {
        assert!(!fields.iter().any(|f| f == skipped), "the reader took skipped field {skipped}");
    }
    // CONTROL ON THE MATCHER: a slice source with one field's handling removed, or only mentioned
    // in a comment, is reported.
    let planted = slice_source.replace("out.seen =", "// out.seen =");
    assert_ne!(planted, slice_source, "the plant did not change the source");
    assert_eq!(unhandled_fields(&fields, &planted), vec!["seen".to_string()]);

    assert_eq!(
        unhandled_fields(&fields, slice_source),
        Vec::<String>::new(),
        "a serialized ShardState field is not carried by the bucket slice. Decide whether it is \
         per-object or global, and handle it in both `slice_of` and `fold_slice`."
    );
}
