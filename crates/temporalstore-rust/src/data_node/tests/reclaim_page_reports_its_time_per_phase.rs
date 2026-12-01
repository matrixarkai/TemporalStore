// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A block-collection round reports where its time went, one row per sub-phase, in the same
//! per-stage timing table the loop's stages use. The rows are what an operator reads to tell a
//! collection that is slow because it walks the shard from one that is slow because it waits.
#![allow(clippy::all)]
use super::*;

#[test]
fn a_collection_round_reports_each_of_its_phases() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
    );
    let seed = StorageManagerOptions { enable_block_gc: false, ..StorageManagerOptions::default() };
    let mut written = 0usize;
    for round in 0..6 {
        // Each batch after the first seals the previous one's slab: the collection gates exclude
        // the writer's open slab, so without the rolls there is nothing sealed to collect.
        if round > 0 {
            runtime.engine().block_store().roll_slab_for_shard(1).expect("sealing the previous batch's slab");
        }
        for index in 0..400usize {
            runtime.engine().execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("phase-{:06}", (written + index) % 100),
                    value: vec![b'v'; 96],
                },
            });
        }
        written += 400;
        runtime.run_storage_manager_once(1, seed.clone());
    }
    // CONTROL: no phase row exists before a collection round has run.
    assert!(
        runtime.stats().storage_manager_stage_timing.keys().all(|name| !name.starts_with("reclaim_page.")),
        "a phase row existed before any collection ran"
    );
    runtime.run_storage_manager_once(1, StorageManagerOptions::default());
    let timing = runtime.stats().storage_manager_stage_timing;
    // The page stage invalidates only the removed slabs (after the collection), so the whole-shard
    // `cache_invalidate` row belongs to callers that ask for it and is not read here.
    // No `manifests` row: the collector reads no dump manifest.
    for phase in ["live_set", "dependency_plan", "store_gc"] {
        let row = timing
            .get(&format!("reclaim_page.{phase}"))
            .unwrap_or_else(|| panic!("no row for phase {phase}: {:?}", timing.keys().collect::<Vec<_>>()));
        assert!(row.rounds_executed >= 1, "phase {phase} never ran: {row:?}");
        assert!(row.max_us <= row.total_us, "phase {phase}: max exceeds total: {row:?}");
    }
}

/// A round that reclaims the write-ahead log inside the page stage charges that to
/// `reclaim_page.wal_reclaim`, so a long log reclaim is not read as page collection.
/// Control: no row before any round ran. Planted fault: drop the `record_gc_phase` call around
/// `reclaim_page_log` and the row is absent.
#[test]
fn a_log_reclaim_inside_the_page_stage_reports_its_own_row() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
    );
    for index in 0..200usize {
        runtime.engine().execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("log-{index:04}"), value: vec![b'v'; 64] },
        });
    }
    // The log stage dumps first in the same round, which records the frontier the slab stage
    // truncates to; with no recorded frontier the slab stage plans nothing.
    let options = StorageManagerOptions { min_undumped_wal_bytes: 1, ..StorageManagerOptions::default() };
    assert!(
        runtime.stats().storage_manager_stage_timing.get("reclaim_page.wal_reclaim").is_none(),
        "a log-reclaim row existed before any round ran"
    );
    let report = runtime.run_storage_manager_once(1, options);
    assert!(report.wal_reclaim_round.dumped, "CONTROL: the round's log stage did not dump: {:?}", report.wal_reclaim_round);
    let timing = runtime.stats().storage_manager_stage_timing;
    let row = timing
        .get("reclaim_page.wal_reclaim")
        .unwrap_or_else(|| panic!("no log-reclaim row: {:?}", timing.keys().collect::<Vec<_>>()));
    assert!(row.rounds_executed >= 1, "{row:?}");
    assert!(row.max_us <= row.total_us, "{row:?}");
}
