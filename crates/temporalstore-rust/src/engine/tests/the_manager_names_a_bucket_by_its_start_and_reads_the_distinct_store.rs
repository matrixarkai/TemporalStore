// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE CONTROL-STATE MANAGER NAMES A BUCKET BY ITS START, AND READS THE STORE A DISTINCT WRITE FILLS.
//!
//! Two defects, each driven here so a test fails on the unfixed code and passes on the fix:
//!
//!   * A precision-tagged bucket is stored under a PACKED key (precision code in the high bits, the
//!     bucket start in the low bits). `FIELD_LIST` and `ALL_DATA_VALUE` printed that packed number,
//!     and `QUERY` looked a field up by it, so a bucket written with a precision was listed as an
//!     instant in the year 10889 and could not be asked for by its own start.
//!   * With `is_distinct` the manager read the counter-family series keyed `...:cpc:`, which a
//!     distinct write never fills -- members go to the change store -- so every distinct question
//!     answered "empty" for a key that held members.
//!
//! A bucket's field is its start in milliseconds when it is untagged (byte for byte what it was),
//! and `<code>:<start>` when it carries a precision code, so two precisions that cut a bucket at
//! the same instant stay two fields. The same names go in and come out of `QUERY`.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;
const KEY: &str = "mgr-key";
const T: u64 = 1_700_000_040_123;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "manager-names".to_string(),
        shard_uri: "local://manager-names/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard: {:?}", response.status);
    engine
}

fn run(engine: &TemporalEngine, command: Command) -> CommandResponse {
    let response = engine.execute(ExecuteRequest { shard_id: SHARD, command });
    assert!(response.status.ok, "{:?}", response.status);
    response.response
}

fn manager(
    engine: &TemporalEngine,
    op: &str,
    fields: &[&str],
    start: &str,
    end: &str,
    distinct: bool,
) -> Vec<(String, String)> {
    match run(
        engine,
        Command::ControlStateManager {
            key: KEY.to_string(),
            op_type: Some(op.to_string()),
            field_list: fields.iter().map(|f| (f.to_string(), String::new())).collect(),
            start_offset: start.to_string(),
            end_offset: end.to_string(),
            is_distinct: distinct,
        },
    ) {
        CommandResponse::HashEntries { entries } => entries
            .into_iter()
            .map(|(name, value)| (name, String::from_utf8(value).unwrap()))
            .collect(),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn a_tagged_counter_bucket_is_listed_and_asked_for_by_its_start() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    // The manager reads the counter FAMILY. Minute precision: code 30, bucket start T cut to the
    // minute.
    run(
        &engine,
        Command::ControlStateSetAndGetWithOptions {
            family: crate::types::ControlStateFamily::Counter,
            key: KEY.to_string(),
            timestamp_ms: T,
            amount: 5,
            start_ms: 0,
            end_ms: u64::MAX,
            aggregator: "sum".to_string(),
            precision_ms: Some(60_000),
            ttl_ms: None,
            uuid: None,
        },
    );
    // An untagged write, to prove its name is unchanged.
    run(
        &engine,
        Command::ControlStateSet {
            family: crate::types::ControlStateFamily::Counter,
            key: KEY.to_string(),
            timestamp_ms: 1_700_000_099_999,
            amount: 2,
        },
    );

    let all = manager(&engine, "7", &[], "", "", false);
    assert!(all.contains(&("30:1700000040000".to_string(), "5".to_string())), "{all:?}");
    assert!(all.contains(&("1700000099999".to_string(), "2".to_string())), "{all:?}");
    assert_eq!(all.len(), 2, "{all:?}");

    let queried = manager(&engine, "2", &["30:1700000040000", "1700000099999", "30:1700000000000"], "", "", false);
    assert_eq!(
        queried,
        vec![
            ("30:1700000040000".to_string(), "5".to_string()),
            ("1700000099999".to_string(), "2".to_string())
        ],
        "a field is asked for by the name it is listed under; a bucket never written is absent"
    );

    // FIELD_LIST bounds are on the bucket start, whatever the precision.
    let listed = manager(&engine, "5", &[], "1700000040000", "1700000040000", false);
    assert_eq!(listed, vec![("key_list".to_string(), "30:1700000040000".to_string())]);
    assert_eq!(manager(&engine, "6", &[], "", "", false), vec![("size".to_string(), "2".to_string())]);
}

#[test]
fn a_distinct_key_is_listed_from_the_store_its_members_are_written_to() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for member in ["alpha", "beta", "gamma"] {
        run(
            &engine,
            Command::ControlStateChangeAdd {
                values: Vec::new(), dont_upgrade: None,
                key: KEY.to_string(),
                timestamp_ms: T,
                value: member.as_bytes().to_vec(),
                precision_ms: Some(60_000),
                ttl_ms: None,
                uuid: None,
            },
        );
    }
    // A minute write is filed at the minute AND one coarser level (hour): two buckets, three members each.
    let all = manager(&engine, "7", &[], "", "", true);
    assert_eq!(all.len(), 2, "{all:?}");
    assert!(all.iter().all(|(_, count)| count == "3"), "{all:?}");
    assert!(all.iter().any(|(name, _)| name.starts_with("30:")), "{all:?}");
    assert!(all.iter().any(|(name, _)| name.starts_with("50:")), "{all:?}");
    assert_eq!(manager(&engine, "6", &[], "", "", true), vec![("size".to_string(), "2".to_string())]);
    // The counter family for the same key holds nothing: the two stores are not the same.
    assert!(manager(&engine, "7", &[], "", "", false).is_empty());
}
