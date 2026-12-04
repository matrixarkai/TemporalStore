// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE WAL-RECLAIM STAGE WAITS FOR THE UNDUMPED LOG TO REACH THE BYTE GATE, AND A CAPPED DUMP DOES
//! NOT RE-ARM IT.
//!
//! The gate is bytes alone. The stage used to run for another reason as well -- a dirty-bucket
//! count trigger (since removed) shipped at one, so a single dirty bucket made every round run the dump
//! decision, two lifecycle plans and a reclaim, each a walk of every live block. A log of a few
//! kilobytes is nowhere near 128 MiB, and nothing in the round needed to look at it.
//!
//! The second half is what keeps that honest: the log's own undumped counter is zeroed by ANY dump
//! manifest, so a dump capped at a few buckets would re-arm the whole gate and leave the rest of
//! the dirty set waiting another threshold of log. The gate reads the log above the oldest
//! undumped write instead.
#![allow(clippy::all)]
use super::*;

fn seeded(dir: &std::path::Path, keys: usize) -> DataNodeRuntime {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "byte-gate".to_string(),
        shard_uri: "local://byte-gate/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    for index in 0..keys {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("gate-{index:06}"),
                value: vec![b'v'; 96],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 64,
            max_background_queue_depth: 8,
        },
    )
}

fn ran_wal_stage(report: &StorageManagerLoopReport) -> bool {
    report.executed_stages.iter().any(|stage| stage == "reclaim_wal")
}

#[test]
fn a_dirty_shard_below_the_byte_gate_does_not_run_the_wal_reclaim_stage() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded(dir.path(), 200);
    let shipped = StorageManagerOptions::default();
    let (pressure, _) = runtime.storage_manager_pressure_snapshot(1, &shipped);
    // NON-VACUITY: the shard is dirty and its log is a real, nonzero size below the gate.
    assert!(pressure.dirty_bucket_count > 0, "the fixture left nothing dirty");
    assert!(
        pressure.wal_bytes > 0 && pressure.wal_bytes < shipped.min_undumped_wal_bytes,
        "wal_bytes {} is not a byte figure below the gate",
        pressure.wal_bytes
    );
    assert_ne!(
        pressure.wal_bytes, pressure.undumped_wal_records,
        "wal_bytes is the record count again"
    );
    let report = runtime.run_storage_manager_once(1, shipped);
    assert!(
        !ran_wal_stage(&report),
        "the stage ran on a dirty shard with {} undumped bytes against a {}-byte gate",
        pressure.wal_bytes,
        StorageManagerOptions::default().min_undumped_wal_bytes
    );
    let walked = report
        .stage_spans
        .iter()
        .find(|span| span.stage == "reclaim_wal")
        .expect("every round reports the stage")
        .walk
        .live_block_entries;
    assert_eq!(walked, 0, "a stage that did not run walked the shard");
}

/// The control: the same shard with the byte gate lowered to one byte does run the stage, so the
/// test above is reading the gate and not a stage that never runs.
#[test]
fn the_same_shard_runs_the_stage_once_its_log_reaches_the_byte_gate() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded(dir.path(), 200);
    let options = StorageManagerOptions {
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };
    let report = runtime.run_storage_manager_once(1, options);
    assert!(ran_wal_stage(&report), "stages: {:?}", report.executed_stages);
}

#[test]
fn a_capped_dump_does_not_rearm_the_byte_gate() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded(dir.path(), 400);
    let options = StorageManagerOptions {
        min_undumped_wal_bytes: 20_000,
        max_dump_buckets_per_round: 10,
        // Only this stage may dump: the index reclaim and memory reclaim stages take dumps of
        // their own, which would drain the dirty set and leave nothing for the cap to leave behind.
        enable_index_gc: false,
        enable_block_compaction: false,
        enable_block_gc: false,
        enable_expire: false,
        ..StorageManagerOptions::default()
    };
    let (before, _) = runtime.storage_manager_pressure_snapshot(1, &options);
    assert!(
        before.wal_bytes >= options.min_undumped_wal_bytes,
        "the fixture's log {} is under the gate",
        before.wal_bytes
    );
    let first = runtime.run_storage_manager_once(1, options.clone());
    assert!(ran_wal_stage(&first), "the gate was crossed and the stage did not run");
    let (after, _) = runtime.storage_manager_pressure_snapshot(1, &options);
    // NON-VACUITY: ten buckets were dumped and more than ten were dirty, so some remain.
    assert!(
        after.dirty_bucket_count > 0,
        "the first round dumped every dirty bucket, so the cap was never the limit"
    );
    let second = runtime.run_storage_manager_once(1, options.clone());
    assert!(
        ran_wal_stage(&second),
        "{} dirty buckets remained after a capped dump and the byte gate stayed shut \
         (bytes now {})",
        after.dirty_bucket_count,
        after.wal_bytes
    );
}

/// A SHARD OPENED OVER A LOG THAT A PREVIOUS PROCESS LEFT UNDUMPED MUST COUNT THAT LOG.
///
/// The byte figure is built from appends in this process, so a restart read it as zero and the
/// stage then waited for a whole further gate of appends before touching the old tail.
#[test]
fn a_shard_opened_over_an_undumped_tail_runs_the_stage_in_its_first_round() {
    let dir = tempfile::tempdir().unwrap();
    {
        let runtime = seeded(dir.path(), 400);
        drop(runtime);
    }
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "byte-gate".to_string(),
        shard_uri: "local://byte-gate/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 2,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "reopen shard 1: {:?}", response.status);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 64,
            max_background_queue_depth: 8,
        },
    );
    let options = StorageManagerOptions {
        min_undumped_wal_bytes: 20_000,
        enable_index_gc: false,
        enable_block_compaction: false,
        enable_block_gc: false,
        enable_expire: false,
        ..StorageManagerOptions::default()
    };
    let (pressure, _) = runtime.storage_manager_pressure_snapshot(1, &options);
    // NON-VACUITY: the log the first process left is above the gate, and only the log can say so.
    assert!(
        pressure.wal_bytes >= options.min_undumped_wal_bytes,
        "the reopened shard counts {} undumped bytes against a {}-byte gate, so a tail the previous process left is not counted",
        pressure.wal_bytes,
        options.min_undumped_wal_bytes
    );
    let report = runtime.run_storage_manager_once(1, options);
    assert!(
        ran_wal_stage(&report),
        "the first round over an undumped tail above the gate did not run the stage"
    );
}

/// A SHARD THAT ALWAYS HAS A DIRTY BUCKET HAS NO IDLE PROBE, AND ITS LOG MUST STILL BE BOUNDED.
///
/// The byte gate publishes a dump; the page stage retires its safe log prefix. Keeping the dump
/// stage enabled while disabling page collection must not retire records through another stage.
#[test]
fn a_hot_bucket_dirtied_every_round_keeps_the_log_near_the_gate() {
    check_hot_bucket_log_collection(true, false);
}

#[test]
fn dump_only_rounds_keep_the_log_until_block_collection_is_enabled() {
    check_hot_bucket_log_collection(false, false);
}

#[test]
fn cold_inline_blocks_keep_dump_publication_and_log_collection_separate() {
    check_hot_bucket_log_collection(true, true);
}

#[test]
fn cold_inline_eviction_does_not_collect_logs_with_the_block_stage_disabled() {
    check_hot_bucket_log_collection(false, true);
}

struct SegmentSize;
impl SegmentSize {
    fn new(bytes: u64) -> Self {
        crate::wal::set_wal_segment_bytes_for_test(Some(bytes));
        Self
    }
}
impl Drop for SegmentSize {
    fn drop(&mut self) {
        crate::wal::set_wal_segment_bytes_for_test(None);
    }
}

#[test]
fn block_collection_keeps_an_active_piece_until_it_is_sealed() {
    let _segment_size = SegmentSize::new(0);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded(dir.path(), 200);
    let options = StorageManagerOptions {
        min_undumped_wal_bytes: 1,
        max_dump_buckets_per_round: 0,
        enable_index_gc: false,
        enable_block_compaction: false,
        enable_block_gc: true,
        enable_expire: false,
        enable_evict: false,
        ..StorageManagerOptions::default()
    };
    let before = runtime.inner.engine.write_ahead_log_store()
        .scan(1, 0, u64::MAX, u64::MAX).unwrap().len();
    assert_eq!(before, 200);
    assert!(runtime.inner.engine.write_ahead_log_store().sealed_wal_piece_live(1).is_empty());
    let report = runtime.run_storage_manager_once(1, options);
    assert!(report.status.ok && report.wal_reclaim_round.dumped, "{report:?}");
    assert_eq!(report.wal_reclaim_round.wal_records_removed, 0);
    let checked = report.page_log_reclaim.expect("enabled block stage checks the completed frontier");
    assert!(checked.applied, "{checked:?}");
    assert_eq!(checked.wal_records_removed, 0);
    assert_eq!(checked.wal_segments_dropped, 0);
    assert_eq!(runtime.inner.engine.write_ahead_log_store()
        .scan(1, 0, u64::MAX, u64::MAX).unwrap().len(), before);
    assert!(runtime.inner.engine.write_ahead_log_store().sealed_wal_piece_live(1).is_empty());
    drop(runtime);
    let reopened = seeded(dir.path(), 0);
    reopened.inner.engine.cache().invalidate_shard(1).unwrap();
    for index in 0..200 {
        let response = reopened.inner.engine.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: format!("gate-{index:06}") },
        });
        assert!(response.status.ok, "{response:?}");
        assert_eq!(response.response, crate::CommandResponse::Bytes { value: Some(vec![b'v'; 96]) });
    }
}

fn check_hot_bucket_log_collection(collect_blocks: bool, evict_inline: bool) {
    // The periodic block stage removes whole sealed pieces, never the active piece. Make real
    // seals within this small corpus instead of depending on encoding size reaching 256 KiB.
    let _segment_size = SegmentSize::new(8 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded(dir.path(), 200);
    assert!(!runtime.inner.engine.write_ahead_log_store().sealed_wal_piece_live(1).is_empty(),
        "the collection control requires an actual sealed WAL piece");
    let options = StorageManagerOptions {
        min_undumped_wal_bytes: 20_000,
        enable_index_gc: false,
        enable_block_compaction: false,
        enable_block_gc: collect_blocks,
        enable_expire: false,
        eviction_memory_pressure_threshold: if evict_inline { 1 } else {
            StorageManagerOptions::default().eviction_memory_pressure_threshold
        },
        index_resident_limit_bytes: if evict_inline { 0 } else {
            StorageManagerOptions::default().index_resident_limit_bytes
        },
        ..StorageManagerOptions::default()
    };
    let mut written = 200usize;
    let mut dumps = 0usize;
    let mut reported_records_rewritten = 0usize;
    let mut segments_dropped = 0usize;
    let mut released_buckets = 0usize;
    let mut last_reclaim = None;
    for round in 0..60usize {
        for index in 0..20usize {
            let response = runtime.inner.engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "the-hot-key".to_string(),
                    value: format!("v-{round}-{index}").into_bytes(),
                },
            });
            assert!(response.status.ok, "hot write: {:?}", response.status);
            written += 1;
        }
        let report = runtime.run_storage_manager_once(1, options.clone());
        assert!(report.status.ok, "round {round}: {:?}", report.status);
        if evict_inline {
            if let Some(eviction) = report.eviction.as_ref() {
                assert!(eviction.dump_manifest_ids.is_empty(),
                    "inline eviction must not publish outside the dump stage: {eviction:?}");
                assert_eq!(eviction.dropped_object_count, 0);
                released_buckets += eviction.bucket_index_buckets_released;
            }
        }
        dumps += usize::from(report.wal_reclaim_round.dumped);
        assert_eq!(report.wal_reclaim_round.wal_records_removed, 0,
                   "the dump stage must not collect physical log records");
        if let Some(reclaim) = report.page_log_reclaim.as_ref() {
            assert!(collect_blocks, "a disabled block stage collected the log");
            reported_records_rewritten += reclaim.wal_records_removed;
            segments_dropped += reclaim.wal_segments_dropped;
            last_reclaim = Some(reclaim.clone());
        }
        if !collect_blocks {
            assert!(report.page_log_reclaim.is_none());
            assert!(!report.executed_stages.iter().any(|stage| stage == "reclaim_page"));
            assert!(report.skipped_stages.iter().any(|stage| stage == "reclaim_page_disabled"));
        }
    }
    let (pressure, _) = runtime.storage_manager_pressure_snapshot(1, &options);
    // NON-VACUITY: the shard really is dirty at the end, so the idle probe was never available.
    assert!(pressure.dirty_bucket_count > 0, "the hot bucket is not dirty");
    let records = runtime
        .inner
        .engine
        .write_ahead_log_store()
        .scan(1, 0, u64::MAX, u64::MAX)
        .map(|records| records.len())
        .unwrap_or(usize::MAX);
    assert!(records <= written, "the physical scan found {records} records for {written} writes");
    let records_removed = written - records;
    assert!(reported_records_rewritten <= records_removed,
        "reported rewritten records {reported_records_rewritten} exceed actual removed records {records_removed}");
    assert!(dumps > 0, "the fixture must actually publish a dump");
    if evict_inline {
        assert!(released_buckets > 0, "the fixture never released an inline page");
    }
    if collect_blocks {
        assert!(segments_dropped > 0,
            "the enabled block stage dropped no sealed piece: last_reclaim={last_reclaim:?}");
        assert!(records_removed > 0,
            "the enabled block stage never collected records: remaining={records} written={written} \
             last_reclaim={last_reclaim:?} dumped={:?} registered_floor={:?} sealed={:?}",
            runtime.inner.engine.index_log_store().dumped_wal_sequence(1),
            runtime.inner.engine.write_ahead_log_store().block_retention_floor(1),
            runtime.inner.engine.write_ahead_log_store().sealed_wal_piece_live_values(1));
        assert!(
            records < written / 2,
            "the log holds {records} of {written} written records after 60 rounds with one hot dirty bucket"
        );
    } else {
        assert_eq!(records_removed, 0);
        assert_eq!(reported_records_rewritten, 0);
        assert_eq!(segments_dropped, 0);
        assert_eq!(records, written, "dump-only rounds must retain every physical record");
    }
    eprintln!("block_enabled={collect_blocks} inline_eviction={evict_inline} released={released_buckets} dumps={dumps} segments_dropped={segments_dropped} remaining={records} written={written}");
    if !collect_blocks {
        let dumped = runtime.inner.engine.storage_dump_wal_sequence(1);
        let plans_before = crate::engine::calling_thread_wal_reclaim_plan_builds();
        let report = runtime.run_storage_manager_once(1, StorageManagerOptions {
            enable_block_gc: true,
            enable_wal_reclaim: false,
            ..options
        });
        assert_eq!(
            crate::engine::calling_thread_wal_reclaim_plan_builds() - plans_before,
            1,
            "the page-only round must build exactly one WAL reclaim plan",
        );
        assert!(report.status.ok, "page-only round: {:?}", report.status);
        assert!(!report.wal_reclaim_round.dumped);
        assert!(!report.executed_stages.iter().any(|stage| stage == "reclaim_wal"));
        assert_eq!(runtime.inner.engine.storage_dump_wal_sequence(1), dumped,
                   "collection must use the already-published prefix");
        let reclaimed = report.page_log_reclaim.expect("the page stage must check the published log");
        assert!(reclaimed.applied && reclaimed.wal_segments_dropped > 0, "{reclaimed:?}");
        let remaining = runtime.inner.engine.write_ahead_log_store()
            .scan(1, 0, u64::MAX, u64::MAX).unwrap().len();
        assert!(remaining < records, "the block-only round removed no physical record: {reclaimed:?}");
        assert!(remaining < written / 2, "the page-only round left {remaining} of {written} records");
        eprintln!("block_only removed={} segments={} remaining={remaining}",
            records - remaining, reclaimed.wal_segments_dropped);
    }
    drop(runtime);
    let reopened = seeded(dir.path(), 0);
    reopened.inner.engine.cache().invalidate_shard(1).unwrap();
    for index in 0..=200 {
        let (key, expected) = if index == 200 {
            ("the-hot-key".to_string(), b"v-59-19".to_vec())
        } else {
            (format!("gate-{index:06}"), vec![b'v'; 96])
        };
        let response = reopened.inner.engine.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: key.clone() },
        });
        assert!(response.status.ok, "reopen read {key}: {:?}", response.status);
        assert_eq!(response.response, crate::CommandResponse::Bytes { value: Some(expected) },
                   "reopen lost {key} with block collection {collect_blocks}");
    }
}

/// A shard whose dirty buckets have all been dumped has nothing for the stage to dump, so an open
/// byte gate must not make an idle round run it again: the gate counts log above the recorded
/// frontier, and a completing dump moves the frontier past everything it captured.
///
/// PLANT: `TS_PLANT_CLEAN_SHARD_OPENS_THE_WAL_STAGE=1` opens the gate on any shard; this test must
/// then fail at its last assertion.
#[test]
fn a_fully_dumped_shard_does_not_reopen_the_wal_reclaim_stage() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded(dir.path(), 200);
    let options = StorageManagerOptions {
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };
    let mut rounds = 0;
    loop {
        let (pressure, _) = runtime.storage_manager_pressure_snapshot(1, &options);
        if pressure.dirty_bucket_count == 0 {
            break;
        }
        rounds += 1;
        assert!(rounds <= 64, "{} dirty buckets left after {rounds} rounds", pressure.dirty_bucket_count);
        let report = runtime.run_storage_manager_once(1, options.clone());
        assert!(ran_wal_stage(&report), "a dirty shard over the gate did not dump: {:?}", report.executed_stages);
    }
    assert!(rounds > 0, "the fixture was never dirty");
    // NON-VACUITY: the shard really had undumped log (it took `rounds` dumps to clear it), and
    // the gate is one byte, so any undumped byte would open it.
    assert!(options.min_undumped_wal_bytes == 1);
    let idle = runtime.run_storage_manager_once(1, options);
    assert!(
        !ran_wal_stage(&idle),
        "an idle shard with every bucket dumped re-ran the stage: {:?}",
        idle.executed_stages
    );
}
