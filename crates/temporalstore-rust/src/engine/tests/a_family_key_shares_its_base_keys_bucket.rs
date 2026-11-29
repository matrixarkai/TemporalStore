// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A KEY'S CONTROL-STATE FAMILIES LIVE IN THE KEY'S OWN BUCKET, SO A DELETE AND A RE-CREATION
//! AFTER THE BUCKET'S DUMP COME BACK AS WRITTEN.
//!
//! A delete acts on the key and its three families together. Routed on their full spelling, the
//! families sat in other buckets, and one log record changed several buckets. Here the families
//! route with the key: the dump of the key's bucket captures its counter too. After a delete
//! removes both and the counter is re-created, a reopen serves the re-created counter and no
//! string.
#![allow(clippy::all)]
use super::*;

use crate::types::CommandResponse;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "family-route".to_string(),
        shard_uri: "local://family-route/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

fn run(engine: &TemporalEngine, command: Command) -> CommandResponse {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(response.status.ok, "{:?}", response.status);
    response.response
}

fn counter(engine: &TemporalEngine, key: &str) -> Vec<(u64, i64)> {
    match run(engine, Command::ControlStateDetail {
        key: key.to_string(), start_ms: 0, end_ms: u64::MAX, count: None,
    }) {
        CommandResponse::FeaturePoints { points } => points
            .into_iter()
            .map(|point| (point.timestamp_ms, String::from_utf8(point.value).unwrap().parse::<i64>().unwrap()))
            .collect(),
        other => panic!("unexpected counter response {other:?}"),
    }
}

fn string(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    match run(engine, Command::StringGet { key: key.to_string() }) {
        CommandResponse::Bytes { value } => value,
        other => panic!("unexpected string response {other:?}"),
    }
}

#[test]
fn a_counter_re_created_after_its_keys_dump_and_delete_reads_back() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let key = "family-route-key";
    run(&engine, Command::StringSet { key: key.to_string(), value: b"string-value".to_vec() });
    run(&engine, Command::ControlStateIncrement { key: key.to_string(), timestamp_ms: 1_000, amount: 5 });
    let bucket = engine.routing_bucket_for_key(1, key);
    // The families route with the key, so the key's bucket holds all of them.
    for touched in crate::engine::associated_record_keys(key) {
        assert_eq!(engine.routing_bucket_for_key(1, &touched), bucket, "{touched}");
    }

    // A dump of the key's bucket alone, then a delete of the key and everything associated with it,
    // then the counter re-created.
    engine.create_bucket_dump_manifest_and_clear(1, [bucket], true).expect("dump the key's bucket");
    run(&engine, Command::CommonDelete { key: key.to_string() });
    run(&engine, Command::ControlStateIncrement { key: key.to_string(), timestamp_ms: 2_000, amount: 7 });
    engine.cache().invalidate_shard(1).unwrap();
    assert_eq!(string(&engine, key), None, "the delete did not remove the string");
    assert_eq!(counter(&engine, key), vec![(2_000, 7)], "live counter after the delete and re-creation");

    engine.flush_shard_index(1);
    drop(engine);
    let reopened = open(dir.path());
    assert_eq!(string(&reopened, key), None, "the string came back after the reopen");
    assert_eq!(counter(&reopened, key), vec![(2_000, 7)], "the re-created counter did not survive the reopen");
}
