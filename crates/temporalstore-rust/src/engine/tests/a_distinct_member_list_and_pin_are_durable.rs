// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A DISTINCT WRITE CAN NAME SEVERAL MEMBERS AT ONCE, AND A KEY CAN BE PINNED AGAINST THE SKETCH.
//!
//! `ControlStateChangeAdd` took one member per call. `values` lets a caller name several in one
//! call, each landing exactly as if it had been its own write. `dont_upgrade` pins a key's
//! distinct series to the exact member-list representation forever, instead of letting it convert
//! to a fixed-size sketch past `DISTINCT_SKETCH_THRESHOLD`; a pinned key is capped instead, at
//! `DISTINCT_DONT_UPGRADE_CAP`, past which a write simply stops admitting new members. A query's
//! `with_detail` returns the window's members alongside the count, but only while every bucket the
//! window touches is still exact -- once any of them has been folded into a sketch the members are
//! gone and `detail_available` says so.
#![allow(clippy::all)]
use super::*;

use crate::engine::hll::{DISTINCT_DONT_UPGRADE_CAP, DISTINCT_SKETCH_THRESHOLD};
use crate::types::CommandResponse;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        1 << 22,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    engine
}

fn run(engine: &TemporalEngine, command: Command) -> CommandResponse {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(response.status.ok, "{:?}", response.status);
    response.response
}

fn add(engine: &TemporalEngine, key: &str, at: u64, values: Vec<Vec<u8>>, dont_upgrade: Option<bool>) {
    run(
        engine,
        Command::ControlStateChangeAdd {
            key: key.to_string(),
            timestamp_ms: at,
            value: Vec::new(),
            precision_ms: None,
            ttl_ms: None,
            uuid: None,
            values,
            dont_upgrade,
        },
    );
}

fn count(engine: &TemporalEngine, key: &str) -> i64 {
    match run(
        engine,
        Command::ControlStateQuery {
            key: key.to_string(),
            start_ms: 0,
            end_ms: u64::MAX,
            aggregator: "change".to_string(),
            precision_ms: None,
            with_detail: false,
        },
    ) {
        CommandResponse::Integer { value } => value,
        other => panic!("expected Integer, got {other:?}"),
    }
}

fn detail(engine: &TemporalEngine, key: &str) -> (i64, bool, Vec<Vec<u8>>) {
    match run(
        engine,
        Command::ControlStateQuery {
            key: key.to_string(),
            start_ms: 0,
            end_ms: u64::MAX,
            aggregator: "change".to_string(),
            precision_ms: None,
            with_detail: true,
        },
    ) {
        CommandResponse::DistinctDetail { count, members, detail_available } => {
            (count, detail_available, members)
        }
        other => panic!("expected DistinctDetail, got {other:?}"),
    }
}

#[test]
fn several_members_named_in_one_write_land_as_separate_members() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    add(
        &engine,
        "multi",
        1_000,
        vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()],
        None,
    );
    assert_eq!(count(&engine, "multi"), 3);
    let (detail_count, available, mut members) = detail(&engine, "multi");
    assert_eq!(detail_count, 3);
    assert!(available);
    members.sort();
    assert_eq!(members, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
}

#[test]
fn an_empty_values_list_falls_back_to_the_single_value_field() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    run(
        &engine,
        Command::ControlStateChangeAdd {
            key: "single".to_string(),
            timestamp_ms: 1_000,
            value: b"only".to_vec(),
            precision_ms: None,
            ttl_ms: None,
            uuid: None,
            values: Vec::new(),
            dont_upgrade: None,
        },
    );
    assert_eq!(count(&engine, "single"), 1);
}

#[test]
fn dont_upgrade_pins_a_key_against_the_sketch_conversion() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let mut extend_config = std::collections::BTreeMap::new();
    extend_config.insert("control_distinct_sketch".to_string(), "on".to_string());
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: crate::control::Config { version: 2, extend_config, ..Default::default() },
            })
            .ok
    );
    // First write pins the key; every member after it, including ones in this same call, must
    // not convert even though the gate is on and the count passes the threshold.
    add(&engine, "pinned", 1_000, vec![b"seed".to_vec()], Some(true));
    for index in 0..(DISTINCT_SKETCH_THRESHOLD + 500) {
        add(&engine, "pinned", 1_000, vec![format!("m{index:08}").into_bytes()], None);
    }
    let total = DISTINCT_SKETCH_THRESHOLD + 501;
    assert_eq!(count(&engine, "pinned"), total as i64);
    let (_, available, members) = detail(&engine, "pinned");
    assert!(available, "a pinned key must never lose its members to a sketch");
    assert_eq!(members.len(), total);

    // An unpinned key over the same gate and threshold DOES convert, by contrast.
    for index in 0..(DISTINCT_SKETCH_THRESHOLD + 500) {
        add(&engine, "unpinned", 1_000, vec![format!("m{index:08}").into_bytes()], None);
    }
    let (_, unpinned_available, unpinned_members) = detail(&engine, "unpinned");
    assert!(!unpinned_available, "an unpinned key past the threshold must have converted");
    assert!(unpinned_members.is_empty());
}

#[test]
fn a_pinned_key_stops_admitting_past_the_hard_cap() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    add(&engine, "capped", 1_000, vec![b"seed".to_vec()], Some(true));
    // Seed the series directly to one below the cap, rather than driving `DISTINCT_DONT_UPGRADE_CAP`
    // writes through `execute` -- the cap's enforcement, not its reach, is under test here.
    engine.shards.with_state_mut(1, |state| {
        let shard = state.expect("shard 1 is loaded");
        let series = shard.control_state_changes.get_mut("capped").expect("the seed write landed");
        let bucket = series.get_mut(&1_000).expect("the seed write's bucket");
        if let crate::engine::hll::DistinctBucket::Exact(set) = bucket {
            // `seed` plus this many fillers leaves the series at CAP - 1, one short of the cap.
            for index in 0..(DISTINCT_DONT_UPGRADE_CAP - 2) {
                set.insert(format!("filler-{index}").into_bytes());
            }
        } else {
            panic!("a pinned key's bucket must still be Exact");
        }
    });
    assert_eq!(count(&engine, "capped"), (DISTINCT_DONT_UPGRADE_CAP - 1) as i64);
    // This write lands: the series is one below the cap, so it is admitted right up to it.
    add(&engine, "capped", 1_000, vec![b"last-admitted".to_vec()], None);
    assert_eq!(count(&engine, "capped"), DISTINCT_DONT_UPGRADE_CAP as i64);
    // This one does not: the call still succeeds, but the member is not admitted -- the series is
    // already at the cap.
    add(&engine, "capped", 1_000, vec![b"never-admitted".to_vec()], None);
    assert_eq!(
        count(&engine, "capped"),
        DISTINCT_DONT_UPGRADE_CAP as i64,
        "a write past the cap must not grow the series"
    );
    let (_, available, members) = detail(&engine, "capped");
    assert!(available);
    assert!(!members.iter().any(|m| m == b"never-admitted"));
}

/// Both the member list and the pin survive a reopen, and the pin still blocks the sketch
/// conversion after the reload -- a pin restored as a plain bool with the conversion gate re-read
/// fresh would otherwise re-enable it silently.
#[test]
fn members_and_the_pin_both_survive_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        let mut extend_config = std::collections::BTreeMap::new();
        extend_config.insert("control_distinct_sketch".to_string(), "on".to_string());
        assert!(
            engine
                .set_config(crate::control::SetConfigRequest {
                    shard_id: 1,
                    config: crate::control::Config { version: 2, extend_config, ..Default::default() },
                })
                .ok
        );
        add(&engine, "reopen-multi", 1_000, vec![b"x".to_vec(), b"y".to_vec()], None);
        add(&engine, "reopen-pinned", 2_000, vec![b"seed".to_vec()], Some(true));
    }
    for round in 0..2 {
        let engine = open(dir.path());
        let mut extend_config = std::collections::BTreeMap::new();
        extend_config.insert("control_distinct_sketch".to_string(), "on".to_string());
        assert!(
            engine
                .set_config(crate::control::SetConfigRequest {
                    shard_id: 1,
                    config: crate::control::Config { version: 2, extend_config, ..Default::default() },
                })
                .ok
        );
        assert_eq!(count(&engine, "reopen-multi"), 2, "round {round}");
        // Drive the pinned key past the threshold after each reopen; it must still never convert.
        for index in 0..(DISTINCT_SKETCH_THRESHOLD + 10) {
            add(&engine, "reopen-pinned", 2_000, vec![format!("r{round}-{index}").into_bytes()], None);
        }
        let (_, available, _) = detail(&engine, "reopen-pinned");
        assert!(available, "the pin must survive reopen {round}");
    }
}

/// Encoded-command-size, not a directory-size delta: a multi-member write's wire cost grows with
/// the members it carries and nothing else, so adding a member costs the member and not the
/// series it lands in.
#[test]
fn a_multi_member_writes_encoded_size_grows_with_its_own_members_only() {
    fn encoded_len(values: Vec<Vec<u8>>) -> usize {
        let command = Command::ControlStateChangeAdd {
            key: "k".to_string(),
            timestamp_ms: 12,
            value: Vec::new(),
            precision_ms: None,
            ttl_ms: None,
            uuid: None,
            values,
            dont_upgrade: None,
        };
        let proto = crate::shared_store::command_to_sdk_proto(&command).expect("must encode");
        prost::Message::encoded_len(&proto)
    }

    let one = encoded_len(vec![b"member-0000".to_vec()]);
    let two = encoded_len(vec![b"member-0000".to_vec(), b"member-0001".to_vec()]);
    let ten = encoded_len((0..10).map(|i| format!("member-{i:04}").into_bytes()).collect());
    // Each extra same-length member adds a fixed per-member cost: a tag+len byte or two, plus the
    // member's own bytes. Linear, not merely larger, and the same marginal cost from one member to
    // two as from two to ten.
    let marginal_first = two - one;
    let marginal_rest = (ten - two) as f64 / 8.0;
    assert!(marginal_first > 0, "a second member must cost something: {one} -> {two}");
    assert!(
        (marginal_rest - marginal_first as f64).abs() <= 1.0,
        "marginal cost per member should be flat: first {marginal_first}, average of the rest {marginal_rest:.2}"
    );
}

#[test]
fn the_values_and_dont_upgrade_fields_are_protobuf_and_come_back_field_for_field() {
    for (values, dont_upgrade) in [
        (Vec::<Vec<u8>>::new(), None),
        (vec![b"a".to_vec()], Some(true)),
        (vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()], Some(false)),
    ] {
        let command = Command::ControlStateChangeAdd {
            key: "k".to_string(),
            timestamp_ms: 12,
            value: b"v".to_vec(),
            precision_ms: None,
            ttl_ms: Some(0),
            uuid: None,
            values,
            dont_upgrade,
        };
        let proto = crate::shared_store::command_to_sdk_proto(&command).expect("must have a protobuf encoding");
        assert_eq!(crate::sdk::sdk_command_to_types(proto).unwrap(), command);
    }
    for with_detail in [false, true] {
        let command = Command::ControlStateQuery {
            key: "k".to_string(),
            start_ms: 0,
            end_ms: 100,
            aggregator: "change".to_string(),
            precision_ms: Some(60_000),
            with_detail,
        };
        let proto = crate::shared_store::command_to_sdk_proto(&command).expect("must have a protobuf encoding");
        assert_eq!(crate::sdk::sdk_command_to_types(proto).unwrap(), command);
    }
}
