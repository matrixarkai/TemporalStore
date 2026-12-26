// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A KEY'S SAMPLE TAILS GO WHEN THE KEY DOES, AND A SHARD THAT NEVER HELD ONE IS NOT TOUCHED.
//!
//! The tails of a key's samples live in their own side-table domain, beside the retry ring. Nothing
//! writes a tail yet, so this installs one directly and checks the two rules the domain carries from
//! the start:
//!
//!   * a delete, whichever command makes it, takes the key's tails with the key, so a key written
//!     again afterwards starts with none. Tails of a deleted key surviving would fold into the next
//!     sample filed under the same name;
//!   * a write that never uses a tail leaves the domain absent, so the stored image is the bytes it
//!     always was.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use super::the_window_reduce_bytes_are_counted_per_operation::{header, stored_key};
use crate::engine::cell_set::{self, Cell, Member};
use crate::engine::sample_tail::{plan_tail_write, TailPlan};

const STAMP: u64 = 100;

fn request(member: u64) -> Vec<u8> {
    cell_set::encode_value(&header(), &[Cell { member: Member::U64(member), labels: vec![0], lanes: vec![1, 1] }])
        .expect("a one-cell request encodes")
}

fn engine_in(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(1 << 20, dir.join("cache"), dir.join("blocks"), dir.join("indexes"));
    let loaded = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 0,
        end_routing_bucket: u32::MAX,
        readonly: false,
        table_name: String::new(),
    });
    assert!(loaded.status.ok, "{:?}", loaded.status);
    engine
}

fn merge(engine: &TemporalEngine, key: &str, member: u64) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::FeatureAppendWithPolicy {
            key: key.to_string(),
            points: vec![FeaturePoint { timestamp_ms: STAMP, value: request(member) }],
            policy: FeatureWritePolicy::MergeReduce,
            retry_token: None,
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
}

fn stored(engine: &TemporalEngine, key: &str) -> Vec<u8> {
    match engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::FeatureQuery { key: key.to_string(), start_ms: 0, end_ms: u64::MAX, count: Some(10) },
        })
        .response
    {
        CommandResponse::FeaturePoints { points } => points.into_iter().next().expect("a stored sample").value,
        other => panic!("expected FeaturePoints, got {other:?}"),
    }
}

fn holds_tails(engine: &TemporalEngine, key: &str) -> bool {
    engine.shards.with_state(1, |state| state.expect("shard 1 is loaded").sample_tails(key).is_some())
}

fn table_exists(engine: &TemporalEngine) -> bool {
    engine.shards.with_state(1, |state| {
        state.expect("shard 1 is loaded").side_tables.contains_key(&crate::engine::state::SideTable::SampleTails)
    })
}

/// Files one real tail write for `key` at `STAMP`, as the write path will.
fn install_tail(engine: &TemporalEngine, key: &str) {
    let base = stored(engine, key);
    let write = match plan_tail_write(&base, None, &request(2)).expect("the request plans") {
        TailPlan::Tail { write, .. } => write,
        other => panic!("a request under the stored header rides as a tail write, got {other:?}"),
    };
    engine.shards.with_state_mut(1, |state| {
        let shard = state.expect("shard 1 is loaded");
        shard.sample_tails_for_write(key).tail_or_start(STAMP, write.base_cells).expect("room for a tail").push(&write);
    });
}

#[test]
fn a_write_that_uses_no_tail_leaves_the_domain_absent() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path());
    // No write uses a tail only while tails are off.
    crate::engine::sample_tail::set_tails_enabled(false);
    merge(&engine, &stored_key(1), 1);
    merge(&engine, &stored_key(1), 2);
    assert!(!holds_tails(&engine, &stored_key(1)));
    assert!(!table_exists(&engine), "a shard that never held a tail must not carry the table");
}

#[test]
fn a_feature_delete_takes_the_keys_tails_with_it() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path());
    merge(&engine, &stored_key(1), 1);
    merge(&engine, &stored_key(2), 1);
    install_tail(&engine, &stored_key(1));
    install_tail(&engine, &stored_key(2));
    assert!(holds_tails(&engine, &stored_key(1)) && holds_tails(&engine, &stored_key(2)));

    let deleted = engine.execute(ExecuteRequest { shard_id: 1, command: Command::FeatureDelete { key: stored_key(1) } });
    assert!(deleted.status.ok);
    assert!(!holds_tails(&engine, &stored_key(1)), "the deleted key kept its tails");
    assert!(holds_tails(&engine, &stored_key(2)), "a delete took another key's tails");
    assert!(table_exists(&engine), "the table went while another key still held tails");

    let deleted = engine.execute(ExecuteRequest { shard_id: 1, command: Command::FeatureDelete { key: stored_key(2) } });
    assert!(deleted.status.ok);
    assert!(!table_exists(&engine), "the last tails went and the table stayed");
}

#[test]
fn a_common_delete_takes_the_keys_tails_with_it() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path());
    merge(&engine, &stored_key(1), 1);
    install_tail(&engine, &stored_key(1));
    assert!(holds_tails(&engine, &stored_key(1)));
    let deleted = engine.execute(ExecuteRequest { shard_id: 1, command: Command::CommonDelete { key: stored_key(1) } });
    assert!(deleted.status.ok);
    assert!(!holds_tails(&engine, &stored_key(1)), "a delete through the common door left the key's tails");
    assert!(!table_exists(&engine));
}

#[test]
fn a_key_written_again_after_its_delete_starts_with_no_tail() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path());
    merge(&engine, &stored_key(1), 1);
    install_tail(&engine, &stored_key(1));
    assert!(engine
        .execute(ExecuteRequest { shard_id: 1, command: Command::FeatureDelete { key: stored_key(1) } })
        .status
        .ok);
    merge(&engine, &stored_key(1), 9);
    assert!(!holds_tails(&engine, &stored_key(1)), "a key written again inherited the tails of the one deleted");
}
