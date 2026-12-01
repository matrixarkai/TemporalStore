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
use crate::engine::recovery_sweep_compact::{
    set_finish_without_image_for_test, whole_shard_finishes_on_this_thread_for_test,
};
use std::collections::BTreeSet;

/// Puts the test-build finish back to its default (records only, as in release) however the test ends.
struct FinishMode;

impl FinishMode {
    fn records_only(on: bool) -> Self {
        set_finish_without_image_for_test(on);
        FinishMode
    }
}

impl Drop for FinishMode {
    fn drop(&mut self) {
        set_finish_without_image_for_test(true);
    }
}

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

/// The largest per-hold entry count of each capped step over one compaction pass of `keys` strings,
/// and how many finishes captured or walked the whole shard under the guard. `records_only` is the
/// release build's finish and the test build's default.
fn largest_holds_with(keys: usize, records_only: bool) -> (std::collections::BTreeMap<&'static str, u64>, u64) {
    let _mode = FinishMode::records_only(records_only);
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
    let whole_before = whole_shard_finishes_on_this_thread_for_test();
    set_hold_probe(true);
    let result = engine.compact_shard_blocks_draining_sliced(1, drain, 200);
    set_hold_probe(false);
    result.expect("the pass failed");
    let whole = whole_shard_finishes_on_this_thread_for_test() - whole_before;
    (capped_step_report().into_iter().map(|row| (row.step, row.entries_max)).collect(), whole)
}

/// The release finish: records only.
fn largest_holds(keys: usize) -> std::collections::BTreeMap<&'static str, u64> {
    let (holds, whole) = largest_holds_with(keys, true);
    assert_eq!(
        whole, 0,
        "the records-only finish captured or walked the whole shard under the guard at {keys} keys"
    );
    holds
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

/// THE IMAGE FALLBACK IS A HOLD THAT GROWS WITH THE STORE, AND IS COUNTED AS ONE. When the finish
/// captures the shard's image under the guard, the hold reports the shard's object count, so the
/// guard above would catch a release finish that took it; the counter says how often it ran.
#[test]
fn a_finish_that_captures_the_whole_shard_is_counted_as_a_store_sized_hold() {
    let (image, whole) = largest_holds_with(SMALL, false);
    assert_eq!(whole, 1, "the image finish was not counted once");
    let install = *image.get("compaction_install").expect("the install took no capped hold");
    assert!(
        install >= SMALL as u64,
        "the image finish's hold reported {install} entries, under the {SMALL} keys it captured"
    );
    let records = largest_holds(SMALL);
    let capped = *records.get("compaction_install").expect("the install took no capped hold");
    assert!(
        capped < SMALL as u64,
        "the records-only finish's largest hold reported {capped} entries, the whole shard"
    );
    println!("image finish hold {install} entries, records-only {capped}, at {SMALL} keys");
}

/// LARGE VALUES HIT THE BYTE CAP BEFORE THE OBJECT CAP. 120 values of 48 KiB, about one a bucket:
/// the object cap (200) and the block cap (2,048) would take them all in one install, 5.6 MiB of
/// copying. The 1 MiB byte cap stops a round after about 22 of them -- one bucket over is allowed,
/// since a bucket is taken whole -- and every value still moves and reads back.
#[test]
fn large_values_hit_the_byte_cap_before_the_object_cap() {
    const VALUES: usize = 120;
    const VALUE_BYTES: usize = 48 * 1024;
    let _mode = FinishMode::records_only(true);
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    for chunk in (0..VALUES).collect::<Vec<_>>().chunks(20) {
        let commands = chunk
            .iter()
            .map(|i| Command::StringSet { key: format!("large-{i}"), value: vec![*i as u8; VALUE_BYTES] })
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
    let report: std::collections::BTreeMap<_, _> =
        capped_step_report().into_iter().map(|row| (row.step, (row.holds, row.entries_max))).collect();
    let (holds, largest) = *report.get("compaction_install").expect("the install took no capped hold");
    let per_round = (1024 * 1024 / VALUE_BYTES) as u64 + 1;
    assert!(largest > 0, "the install moved nothing, so this measures nothing");
    assert!(
        largest <= per_round + 2,
        "a round installed {largest} values of {VALUE_BYTES} bytes: over the 1 MiB byte cap ({per_round} plus one bucket)"
    );
    assert!(holds >= 4, "{holds} installs moved {VALUES} large values: the byte cap did not split the pass");
    for i in 0..VALUES {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: format!("large-{i}") },
        });
        match response.response {
            CommandResponse::Bytes { value: Some(bytes) } => {
                assert_eq!(bytes, vec![i as u8; VALUE_BYTES], "large-{i} read back wrong");
            }
            other => panic!("large-{i} did not read back: {other:?}"),
        }
    }
    println!("byte cap: {holds} installs, largest {largest} values (cap {per_round} values of {VALUE_BYTES} bytes)");
}

/// THE BOUNDED EVICTION AND STALE-SLAB HOLDS ARE COUNTED, AND DO NO DURABILITY IO. Releasing a
/// list of buckets, reloading one, and discarding recorded stale slabs each take one write hold
/// whose work is the list it was handed. Each goes through `with_state_mut_capped`, so its step
/// is reported with the entries it was handed; a step row exists only if that hold was taken.
#[test]
fn the_eviction_and_stale_slab_holds_are_counted_and_do_no_io() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    let commands = (0..500)
        .map(|i| Command::StringSet { key: format!("key-{i}"), value: vec![i as u8; 64] })
        .collect();
    assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    let buckets: Vec<u32> = (0..64).collect();
    let stale: Vec<u64> = vec![1_000_001, 1_000_002, 1_000_003];

    reset_capped_steps();
    crate::snapshot_probe::reset();
    set_hold_probe(true);
    let _ = engine.release_bucket_index_blocks(1, buckets.clone());
    let _ = engine.reload_released_bucket_index_blocks(1, 0);
    let _ = engine.discard_recorded_stale_ranges(stale.clone());
    set_hold_probe(false);
    let io = crate::snapshot_probe::counts().io_under_shard_guard;

    let report: std::collections::BTreeMap<_, _> =
        capped_step_report().into_iter().map(|row| (row.step, (row.holds, row.entries_max))).collect();
    for (step, entries) in [
        ("evict_release", buckets.len() as u64),
        ("evict_reload", 1),
        ("stale_slab_discard", stale.len() as u64),
    ] {
        let (holds, largest) = *report
            .get(step)
            .unwrap_or_else(|| panic!("{step} took no counted hold: {report:?}"));
        assert_eq!(holds, 1, "{step} took {holds} holds for one call");
        assert_eq!(largest, entries, "{step} reported {largest} entries, handed {entries}");
    }
    assert_eq!(io, 0, "durability IO inside a counted eviction or stale-slab hold");
}
