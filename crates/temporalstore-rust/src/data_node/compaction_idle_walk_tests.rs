// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Known full and zero-live slabs need no relocation scan; an underived tally keeps the fallback.
//!
//! The forced gate is a supported option, so fully live sealed slabs reach the candidate check
//! without inventing dead space. Their memory answer avoids directory walks. An underived live
//! tally still requires the authoritative plan, and a partially live slab must remain relocatable.

use super::*;
use crate::types::{Command, ExecuteRequest};

const HASHES: usize = 8;
const FIELDS: usize = 8;

fn write_fields(engine: &crate::engine::TemporalEngine, round: u8) {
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
}

fn write_round(engine: &crate::engine::TemporalEngine, round: u8) {
    write_fields(engine, round);
    engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
    engine.block_store().roll_slab_for_shard(1).unwrap();
}

fn engine_at(dir: &std::path::Path) -> crate::engine::TemporalEngine {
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
    engine
}

fn runtime(engine: crate::engine::TemporalEngine) -> DataNodeRuntime {
    // Name the current writer with a real live block too: an empty newly rolled writer is not
    // evidence about the sealed slabs this control is measuring.
    assert!(engine.execute(ExecuteRequest { shard_id: 1, command: Command::SetAdd {
        key: "writer-marker".into(), member: vec![0x7a; 64],
    }}).status.ok);
    DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    )
}

fn runtime_with_full_slabs(dir: &std::path::Path) -> DataNodeRuntime {
    let engine = engine_at(dir);
    for key in 0..HASHES {
        assert!(engine.execute(ExecuteRequest { shard_id: 1, command: Command::SetAdd {
            key: format!("live-set-{key}"), member: vec![0x31; 64],
        }}).status.ok);
    }
    engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
    engine.block_store().roll_slab_for_shard(1).unwrap();
    runtime(engine)
}

fn runtime_with_a_dead_slab(dir: &std::path::Path) -> DataNodeRuntime {
    let engine = engine_at(dir);
    write_round(&engine, 1);
    write_round(&engine, 2);
    runtime(engine)
}

fn runtime_with_a_partially_dead_slab(dir: &std::path::Path) -> DataNodeRuntime {
    let engine = engine_at(dir);
    write_fields(&engine, 1);
    assert!(engine.execute(ExecuteRequest { shard_id: 1, command: Command::HashSet {
        key: "hash-0".into(), field: "f-0".into(), value: vec![2; 64],
    }}).status.ok);
    engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
    engine.block_store().roll_slab_for_shard(1).unwrap();
    runtime(engine)
}

fn options() -> StorageManagerOptions {
    StorageManagerOptions {
        enable_block_compaction: true,
        compaction_space_utility_threshold_basis_points: 10_000,
        ..Default::default()
    }
}

/// The directory walks taken by `ticks` drain-set choices, and what the last one chose.
fn walks_over(runtime: &DataNodeRuntime, options: &StorageManagerOptions, ticks: usize, planted: bool) -> (u64, Option<std::collections::BTreeSet<u64>>) {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            crate::engine::PLANT_SNAPSHOT_READS_THE_FILES.with(|plant| plant.set(self.0));
        }
    }
    let _reset = Reset(crate::engine::PLANT_SNAPSHOT_READS_THE_FILES.with(|plant| plant.replace(planted)));
    let stage = CompactionStage::new(runtime);
    let before = crate::engine::calling_thread_slab_pressure_builds();
    let mut chosen = None;
    for _ in 0..ticks {
        chosen = stage.drain_set(1, options);
    }
    (crate::engine::calling_thread_slab_pressure_builds() - before, chosen)
}

/// A forced, due gate reaches the memory answer for actual, fully live sealed slabs.
#[test]
fn idle_ticks_with_nothing_relocatable_read_no_directory() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime_with_full_slabs(dir.path());
    let options = StorageManagerOptions { compaction_space_utility_threshold_basis_points: 0, ..options() };
    assert!(compaction_space_utility_due(&runtime, &options), "PRECONDITION: the gate is not due, so the walk is never reached");
    let rows = runtime.inner.engine.sealed_slab_live_rows(1).expect("PRECONDITION: every physical slab must be named");
    assert!(!rows.is_empty(), "PRECONDITION: no sealed slab was created");
    assert!(rows.iter().all(|row| row.live_refs > 0 && row.live_bytes == row.stored_record_bytes),
        "PRECONDITION: slabs must be fully live: {rows:?}");
    assert!(!rows.iter().any(|row| row.is_relocatable()), "PRECONDITION: a slab is relocatable: {rows:?}");
    let (walks, chosen) = walks_over(&runtime, &options, 5, false);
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
    assert!(compaction_space_utility_due(&runtime, &options()));
    assert!(!rows.iter().any(|row| row.is_relocatable()), "fully replaced slabs must have no live work to relocate");
    let slabs = engine.block_store().slab_ids().unwrap();
    let (walks, chosen) = walks_over(&runtime, &options(), 5, false);
    assert_eq!(walks, 0, "a known zero-live slab must not force a relocation candidate scan");
    assert_eq!(chosen, None);
    assert_eq!(engine.block_store().slab_ids().unwrap(), slabs);
}

/// PLANT: the memory answer declines, so the same ticks take the directory walk each time. Without
/// this the guard above cannot tell a counter that sees no walk from a path that takes none.
#[test]
fn with_the_memory_answer_planted_away_every_idle_tick_walks() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime_with_full_slabs(dir.path());
    let options = StorageManagerOptions { compaction_space_utility_threshold_basis_points: 0, ..options() };
    assert!(compaction_space_utility_due(&runtime, &options));
    let (walks, _) = walks_over(&runtime, &options, 5, true);
    assert!(walks >= 5, "the planted ticks took {walks} walks, so the guard above proves nothing");
}

#[test]
fn an_unnamed_dead_slab_keeps_the_authoritative_candidate_scan() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime_with_a_dead_slab(dir.path());
    assert!(compaction_space_utility_due(&runtime, &options()));
    assert!(runtime.inner.engine.forget_slab_live_tally_for_test(1));
    assert!(runtime.inner.engine.sealed_slab_live_rows_for_drain(1).is_none(),
        "PRECONDITION: the drain tally must actually be unknown, not a known zero-live row");
    assert!(runtime.inner.engine.sealed_slab_live_rows(1).is_none(),
        "absence from the live tally must not become a known dead row");
    let slabs = runtime.inner.engine.block_store().slab_ids().unwrap();
    let plan = runtime.inner.engine.storage_slab_pressure(1, false, false);
    let expected = (crate::engine::compaction_relocatable_block_refs(&plan.reclaim_candidates) > 0)
        .then(|| crate::engine::compaction_drain_block_slab_ids(&plan.reclaim_candidates));
    assert!(runtime.inner.engine.sealed_slab_live_rows_for_drain(1).is_none());
    let (walks, chosen) = walks_over(&runtime, &options(), 5, false);
    assert!(walks >= 5, "unknown slabs must reach the authoritative plan");
    assert_eq!(chosen, expected, "unknown liveness must preserve the real plan's decision");
    assert_eq!(runtime.inner.engine.block_store().slab_ids().unwrap(), slabs,
        "candidate admission must not remove a slab");
    let read = runtime.inner.engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::HashGet { key: "hash-0".into(), field: "f-0".into() },
    });
    assert!(read.status.ok);
    assert_eq!(read.response, crate::types::CommandResponse::Bytes { value: Some(vec![2; 64]) });
}

#[test]
fn a_partially_dead_slab_still_reaches_the_relocation_plan() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime_with_a_partially_dead_slab(dir.path());
    assert!(compaction_space_utility_due(&runtime, &options()));
    let rows = runtime.inner.engine.sealed_slab_live_rows(1).expect("all physical slabs must be named");
    let expected = rows.iter().filter(|row| row.is_relocatable())
        .map(|row| row.block_slab_id).collect::<std::collections::BTreeSet<_>>();
    assert!(!expected.is_empty(), "PRECONDITION: no partially dead live slab: {rows:?}");
    let (walks, chosen) = walks_over(&runtime, &options(), 1, false);
    assert!(walks > 0, "a relocatable slab must reach the real plan");
    assert_eq!(chosen, Some(expected));
}
