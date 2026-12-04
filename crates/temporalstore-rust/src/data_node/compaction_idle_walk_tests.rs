// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! AN IDLE COMPACTION TICK ON A SHARD WITH NOTHING TO MOVE READS NO DIRECTORY.
//!
//! The space-utility gate stays due while a sealed slab holds only dead blocks, and the drain-set
//! choice used to list the slab root and the trash directory on every tick to learn there was
//! nothing live to move. The live tally and the slab catalog answer that from memory. The guard
//! counts the directory walks over idle ticks: none. The plant makes the memory answer decline, and
//! the same ticks must then walk, or the counter cannot see a walk.

use super::*;
use crate::types::{Command, ExecuteRequest};

const HASHES: usize = 8;
const FIELDS: usize = 8;

fn write_round(engine: &crate::engine::TemporalEngine, round: u8) {
    for hash in 0..HASHES {
        for field in 0..FIELDS {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: format!("hash-{hash}"),
                    field: format!("f-{field}"),
                    value: vec![round; 64],
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
    }
    engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
    engine.block_store().roll_slab_for_shard(1).unwrap();
}

/// Every hash written twice, each time dumped into blocks and the slab sealed: the first slab holds
/// only superseded blocks, the second only live ones.
fn runtime_with_a_dead_slab(dir: &std::path::Path) -> DataNodeRuntime {
    let engine = crate::engine::TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    assert!(
        engine
            .load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1,
                load_version: 0,
                local_node_id: None,
                shard_uri: String::new(),
                start_routing_bucket: 0,
                end_routing_bucket: u32::MAX,
                readonly: false,
                table_name: String::new(),
            })
            .status
            .ok
    );
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: crate::control::Config { version: 2, async_storage: false, ..Default::default() },
            })
            .ok
    );
    write_round(&engine, 1);
    write_round(&engine, 2);
    DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    )
}

fn options() -> StorageManagerOptions {
    StorageManagerOptions {
        enable_block_compaction: true,
        compaction_space_utility_threshold_basis_points: 10_000,
        ..Default::default()
    }
}

/// The directory walks taken by `ticks` drain-set choices, and what the last one chose.
fn walks_over(runtime: &DataNodeRuntime, ticks: usize, planted: bool) -> (u64, Option<std::collections::BTreeSet<u64>>) {
    crate::engine::PLANT_SNAPSHOT_READS_THE_FILES.with(|plant| plant.set(planted));
    let stage = CompactionStage::new(runtime);
    let before = crate::engine::calling_thread_slab_pressure_builds();
    let mut chosen = None;
    for _ in 0..ticks {
        chosen = stage.drain_set(1, &options());
    }
    crate::engine::PLANT_SNAPSHOT_READS_THE_FILES.with(|plant| plant.set(false));
    (crate::engine::calling_thread_slab_pressure_builds() - before, chosen)
}

/// THE COST GUARD: idle ticks over a shard whose only dead slab has nothing live on it take no
/// directory walk, and choose nothing to drain.
#[test]
fn idle_ticks_with_nothing_relocatable_read_no_directory() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime_with_a_dead_slab(dir.path());
    assert!(compaction_space_utility_due(&runtime, &options()), "PRECONDITION: the gate is not due, so the walk is never reached");
    let rows = runtime
        .inner
        .engine
        .sealed_slab_live_rows_for_drain(1)
        .expect("PRECONDITION: the tally is not ready for this shard");
    assert!(rows.iter().any(|row| row.live_refs == 0), "PRECONDITION: no sealed slab shows zero live refs: {rows:?}");
    assert!(!rows.iter().any(|row| row.is_relocatable()), "PRECONDITION: a slab is relocatable: {rows:?}");
    let (walks, chosen) = walks_over(&runtime, 5, false);
    assert_eq!(walks, 0, "idle ticks listed a directory {walks} times; rows {rows:?}");
    assert_eq!(chosen, None, "a drain set was chosen with nothing relocatable");
}

/// THE OTHER HALF: the zero-live slab is skipped by the drain-set choice only. The strict rows and
/// the slab figures still decline on it, so nothing here authorizes calling it stale or destroying it.
#[test]
fn a_zero_live_slab_is_skipped_by_the_drain_set_but_is_not_authorized_as_stale() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime_with_a_dead_slab(dir.path());
    let engine = &runtime.inner.engine;
    let rows = engine.sealed_slab_live_rows_for_drain(1).expect("PRECONDITION: the tally is not ready for this shard");
    assert!(rows.iter().any(|row| row.live_refs == 0), "PRECONDITION: no sealed slab shows zero live refs: {rows:?}");
    assert!(engine.sealed_slab_live_rows(1).is_none(), "the strict rows answered for a slab the tally omits");
    assert!(
        engine.storage_slab_figures_in_memory(1).is_none(),
        "the in-memory slab figures answered for a slab the tally omits, so a stale slab could be named from the tally"
    );
}

/// PLANT: the memory answer declines, so the same ticks take the directory walk each time. Without
/// this the guard above cannot tell a counter that sees no walk from a path that takes none.
#[test]
fn with_the_memory_answer_planted_away_every_idle_tick_walks() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime_with_a_dead_slab(dir.path());
    let (walks, _) = walks_over(&runtime, 5, true);
    assert!(walks >= 5, "the planted ticks took {walks} walks, so the guard above proves nothing");
}