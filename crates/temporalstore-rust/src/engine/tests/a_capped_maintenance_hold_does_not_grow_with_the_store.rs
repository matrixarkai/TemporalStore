// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A CAPPED MAINTENANCE HOLD DOES NOT GROW WITH THE STORE.
//!
//! Each capped maintenance step takes its write hold through `with_state_mut_capped` and reports
//! the entries it visited. A hold's TIME cannot gate CI; its entry COUNT can. This file runs the
//! same pass over two store sizes, five times apart, and asserts each step's largest hold is the
//! same at both -- a step whose hold grew with the store has lost its cap.
//!
//! The store is spread over 1,024 routing buckets, so a bucket holds several keys and a round that
//! counted only buckets would grow with the store.

use super::*;
use crate::engine::shard_guard::{capped_step_report, reset_capped_steps, set_hold_probe};
use std::collections::BTreeSet;

const ROUTING_END: u32 = 1023;
const SMALL: usize = 2_000;
const LARGE: usize = 10_000;

fn engine_at(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    assert!(engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket: ROUTING_END, readonly: false,
        table_name: String::new(),
    }).status.ok);
    assert!(engine.set_config(crate::control::SetConfigRequest {
        shard_id: 1,
        config: Config { version: 2, async_storage: false, ..Config::default() },
    }).ok);
    engine
}

/// The largest per-hold entry count of each capped step over one compaction pass of `keys` strings.
fn largest_holds(keys: usize) -> std::collections::BTreeMap<&'static str, u64> {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    for chunk in (0..keys).collect::<Vec<_>>().chunks(500) {
        let commands = chunk
            .iter()
            .map(|i| Command::StringSet { key: format!("key-{i}"), value: vec![*i as u8; 64] })
            .collect();
        assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    }
    let drain: BTreeSet<u64> = engine.block_store.slab_ids().unwrap().into_iter().collect();
    engine.block_store.roll_slab_for_shard(1).unwrap();
    reset_capped_steps();
    set_hold_probe(true);
    let result = engine.compact_shard_blocks_draining_sliced(1, drain, 200);
    set_hold_probe(false);
    result.expect("the pass failed");
    capped_step_report().into_iter().map(|row| (row.step, row.entries_max)).collect()
}

#[test]
fn every_capped_compaction_hold_is_the_same_size_at_two_store_sizes() {
    let small = largest_holds(SMALL);
    let large = largest_holds(LARGE);
    for step in ["compaction_scan", "compaction_install"] {
        let s = *small.get(step).unwrap_or_else(|| panic!("{step} took no capped hold at {SMALL} keys"));
        let l = *large.get(step).unwrap_or_else(|| panic!("{step} took no capped hold at {LARGE} keys"));
        assert!(s > 0, "{step}: its largest hold visited nothing, so this measures nothing");
        // Whole buckets are taken, so a round can pass its cap by one bucket's keys: allow that
        // slack, never growth with the store.
        assert!(
            l <= s + s / 2,
            "{step}: its largest hold visited {s} entries at {SMALL} keys and {l} at {LARGE}. A capped \
             hold does not grow with the store"
        );
        println!("{step}: largest hold {s} entries at {SMALL} keys, {l} at {LARGE}");
    }
}
