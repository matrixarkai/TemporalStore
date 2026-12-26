// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SHARD REOPENED FROM ITS LOG (NO DUMP, NO UNLOAD) AFTER A ROLLUP, A REMOVAL OR A KEY DELETE.
//!
//! Each case writes cell samples with merge appends, runs one command that replaces or removes
//! samples, writes a little more, drops the engine and loads the shard again from the same
//! directory. The load must say ok.
//!
//! THE CONTROL: the same writes with no rollup, removal or delete load fine, so a failure of the
//! other cases is the command and not the drop and reopen.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use super::the_window_reduce_bytes_are_counted_per_operation::{header, open, stored_key};
use crate::control::LoadShardRequest;
use crate::engine::cell_set::{self, Cell, Member};
use crate::types::{CellMemberFilter, CellMemberId, WindowReduceRemoveSpec, WindowReduceRollupSpec};

fn value_of(cells: &[(u64, i64)]) -> Vec<u8> {
    let cells: Vec<Cell> = cells
        .iter()
        .map(|(member, hits)| Cell { member: Member::U64(*member), labels: vec![0], lanes: vec![*hits, *hits] })
        .collect();
    cell_set::encode_value(&header(), &cells).expect("the request encodes")
}

fn merge(key: &str, stamp: u64, cells: &[(u64, i64)]) -> Command {
    Command::FeatureAppendWithPolicy {
        key: key.to_string(),
        points: vec![FeaturePoint { timestamp_ms: stamp, value: value_of(cells) }],
        policy: FeatureWritePolicy::MergeReduce,
        retry_token: None,
    }
}

fn run(engine: &TemporalEngine, command: Command) {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(response.status.ok, "a command was refused: {} {}", response.status.code, response.status.message);
}

fn rollup(key: &str) -> Command {
    Command::WindowReduceRollup {
        key: key.to_string(),
        spec: WindowReduceRollupSpec {
            older_than_ms: 300,
            bucket_ms: 1000,
            cap: None,
            anchor: Default::default(),
            coarser_tiers: Vec::new(),
            truncate: None,
        },
    }
}

fn removal(key: &str) -> Command {
    Command::WindowReduceRemove {
        key: key.to_string(),
        spec: WindowReduceRemoveSpec {
            start_ms: None,
            end_ms: None,
            members: CellMemberFilter { include: Some(vec![CellMemberId::U64(2)]), exclude: Vec::new() },
            filters: Vec::new(),
        },
    }
}

/// Writes three samples, runs `middle` (when there is one), writes two more, drops the engine and
/// loads the shard again from its directory. Returns the load's status text, empty when it was ok.
fn reopen_after(middle: Option<fn(&str) -> Command>) -> String {
    let root = tempfile::tempdir().unwrap();
    let key = stored_key(18);
    let engine = open(root.path(), None);
    run(&engine, merge(&key, 100, &[(1, 1), (2, 2)]));
    run(&engine, merge(&key, 200, &[(2, 1), (3, 4)]));
    run(&engine, merge(&key, 300, &[(1, 5)]));
    if let Some(middle) = middle {
        run(&engine, middle(&key));
    }
    run(&engine, merge(&key, 400, &[(4, 1)]));
    run(&engine, merge(&key, 500, &[(1, 2), (5, 1)]));
    drop(engine);

    let again = TemporalEngine::with_local_dirs(
        256 * 1024 * 1024,
        root.path().join("cache"),
        root.path().join("blocks"),
        root.path().join("indexes"),
    );
    let loaded = again.load_shard_with(LoadShardRequest {
        shard_id: 1,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 0,
        end_routing_bucket: u32::MAX,
        readonly: false,
        table_name: String::new(),
    });
    if loaded.status.ok {
        String::new()
    } else {
        format!("{} {}", loaded.status.code, loaded.status.message)
    }
}

#[test]
fn control_merges_alone_reload() {
    assert_eq!("", reopen_after(None));
}

#[test]
fn a_rollup_then_a_reopen_loads() {
    assert_eq!("", reopen_after(Some(rollup)));
}

#[test]
fn a_removal_then_a_reopen_loads() {
    assert_eq!("", reopen_after(Some(removal)));
}

#[test]
fn a_key_delete_then_a_reopen_loads() {
    assert_eq!("", reopen_after(Some(|key| Command::CommonDelete { key: key.to_string() })));
}
