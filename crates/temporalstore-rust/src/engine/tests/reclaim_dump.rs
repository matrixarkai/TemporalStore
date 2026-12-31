// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! What a write leaves behind for the reclaim floor to stand on.
//!
//! A dirty bucket that no dump manifest covers is allowed to hold the two logs only from its own
//! OLDEST UNDUMPED WRITE, and it has to be able to name that point in BOTH of them --
//! `first_dirty_wal_sequence` and `first_dirty_index_log_sequence`. A bucket that can name neither
//! is not treated as needing nothing; it is treated as unknown, and unknown refuses the whole
//! reclaim plan (`slot_generation_without_durable_dump`). So a write path that dirties buckets
//! without stamping the two claims stops the logs being reclaimed at all until a dump happens to
//! cover every bucket it touched -- and a dump is capped per round.

use super::*;

const RECLAIM_DUMP_SHARD: ShardId = 1;

/// Both halves of every bucket's claim, read straight off the bucket index.
///
/// Returned as two numbers per bucket and never as one total. The plan REQUIRES both halves and
/// they count in different sequences, so a state where one half is whole and the other is zero is
/// exactly the failure a combined count would report as "half full".
fn claims_by_bucket(engine: &TemporalEngine, shard_id: ShardId) -> Vec<(u32, u64, u64)> {
    engine.shards.with_state(shard_id, |shard_view| {
        let Some(shard) = shard_view else {
            return Vec::new();
        };
        let mut out = shard
            .bucket_index
            .bucket_map
            .iter()
            .filter(|(_, bucket)| bucket.dirty())
            .map(|(routing_bucket, bucket)| {
                (
                    *routing_bucket,
                    bucket.first_dirty_wal_sequence,
                    bucket.first_dirty_index_log_sequence,
                )
            })
            .collect::<Vec<_>>();
        out.sort();
        out
    })
}

fn reclaim_dump_engine(dir: &std::path::Path, name: &str) -> TemporalEngine {
    TemporalEngine::with_local_dirs(
        1 << 20,
        dir.join(format!("{name}-cache")),
        dir.join(format!("{name}-blocks")),
        dir.join(format!("{name}-indexes")),
    )
}

fn reclaim_dump_keys(count: usize) -> Vec<String> {
    (0..count).map(|index| format!("claim-{index:04}")).collect()
}

/// The two write paths, one command at a time and one batch.
fn write_one_at_a_time(engine: &TemporalEngine, keys: &[String]) {
    for key in keys {
        let response = engine.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            command: Command::StringSet {
                key: key.clone(),
                value: vec![118u8; 64],
            },
        });
        assert!(response.status.ok, "write {key} failed: {:?}", response.status);
    }
}

fn write_as_batches(engine: &TemporalEngine, keys: &[String], batch: usize) {
    for chunk in keys.chunks(batch) {
        let commands = chunk
            .iter()
            .map(|key| Command::StringSet {
                key: key.clone(),
                value: vec![118u8; 64],
            })
            .collect::<Vec<_>>();
        let response = engine.batch_execute(crate::types::BatchExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            commands,
        });
        assert!(response.status.ok, "batch write failed: {:?}", response.status);
    }
}

/// Dump every dirty bucket, so the claims clear the way a real round clears them.
fn dump_everything(engine: &TemporalEngine) {
    engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        max_dump_buckets_per_round: 0,
        ..StorageManagerCycleRequest::default()
    });
}

fn wal_record_count(engine: &TemporalEngine) -> usize {
    let (records, _truncated) = engine
        .wal_store()
        .scan_decoded(RECLAIM_DUMP_SHARD, 0, u64::MAX, u64::MAX)
        .expect("scan wal");
    records.len()
}

/// A completing dump of every bucket: it appends the bucket records and records the frontier.
fn dump_and_record(engine: &TemporalEngine) -> crate::engine::reports::BucketDumpManifest {
    engine
        .create_bucket_dump_manifest_and_clear(RECLAIM_DUMP_SHARD, Vec::<u32>::new(), true)
        .expect("a completing dump")
}

/// The log sequence the index log holds as the dumped frontier, 0 when none is recorded. A frontier
/// capped to 0 (below a log record the dump's state still names) reads back as no frontier at all,
/// so a test that needs a frontier above 0 states it as `>= 1`.
fn recorded_frontier(engine: &TemporalEngine) -> u64 {
    engine
        .index_log_store
        .dumped_wal_sequence(RECLAIM_DUMP_SHARD)
        .unwrap()
        .map_or(0, |(wal_sequence, _)| wal_sequence)
}

/// How many bucket records the shard's index log holds.
fn bucket_record_count(engine: &TemporalEngine) -> usize {
    let mut count = 0usize;
    engine
        .index_log_store
        .for_each_bucket_dump_record(RECLAIM_DUMP_SHARD, |_record| count += 1)
        .unwrap();
    count
}

fn dump_stage_ownership_case(periodic: bool, served: bool) {
    use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
    struct Mount(SharedRoots);
    impl Drop for Mount {
        fn drop(&mut self) {
            stop_shared_roots(&self.0);
        }
    }
    struct RestoreWalRolling;
    impl Drop for RestoreWalRolling {
        fn drop(&mut self) {
            crate::wal::set_wal_segment_bytes_for_test(None);
        }
    }
    crate::wal::set_wal_segment_bytes_for_test(Some(1024));
    let _rolling = RestoreWalRolling;
    let dir = tempfile::tempdir().unwrap();
    let _mount = served.then(|| {
        let roots = SharedRoots::under(
            &dir.path().join("stage-owner-indexes"),
            &dir.path().join("stage-owner-blocks"),
        );
        serve_shared_roots(&roots, crate::served_storage::tests::matrixobject(), "ownership/").unwrap();
        Mount(roots)
    });
    let engine = reclaim_dump_engine(dir.path(), "stage-owner");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        config: Config { version: 2, async_storage: true, ..Default::default() },
    }).ok);
    for version in 0..2 {
        for index in 0..64 {
            let result = engine.execute(ExecuteRequest {
                shard_id: RECLAIM_DUMP_SHARD,
                command: Command::StringSet {
                    key: format!("owner-{index:04}"),
                    value: vec![if version == 0 { 0 } else { index as u8 + 1 }; 64],
                },
            });
            assert!(result.status.ok);
        }
    }
    engine.write_ahead_log_store().flush(RECLAIM_DUMP_SHARD).unwrap();
    let wal_root = engine.write_ahead_log_store().info(RECLAIM_DUMP_SHARD).unwrap()
        .path.parent().unwrap().to_path_buf();
    let pieces = || crate::wal::wal_piece_extents_for_test(&wal_root, RECLAIM_DUMP_SHARD)
        .into_iter().map(|(path, _, _, _)| {
            let metadata = path.metadata().unwrap();
            (path, (metadata.len(), metadata.modified().unwrap()))
        }).collect::<std::collections::BTreeMap<_, _>>();
    let before_records = wal_record_count(&engine);
    let sealed = || engine.write_ahead_log_store().sealed_wal_pieces(RECLAIM_DUMP_SHARD);
    let before_sealed = sealed();
    assert!(before_sealed.len() > 1);
    let before_pieces = (!served).then(pieces);
    assert_eq!(before_records, 128);
    if let Some(files) = &before_pieces {
        assert!(files.len() > 1);
    }
    assert_eq!(engine.wal_resident_block_count(RECLAIM_DUMP_SHARD), 64);
    let runtime = crate::data_node::DataNodeRuntime::new_without_workers_with_options(
        engine.clone(), crate::data_node::DataNodeRuntimeOptions {
            worker_threads: 0, max_queue_depth: 8, max_background_queue_depth: 8,
        },
    );
    let round = |dump, pages| {
        if periodic {
            let report = runtime.run_storage_manager_once(RECLAIM_DUMP_SHARD,
                crate::data_node::StorageManagerOptions {
                    enable_prepare: false,
                    enable_wal_reclaim: dump, enable_block_gc: pages,
                    enable_expire: false, enable_evict: false,
                    enable_block_compaction: false, enable_index_gc: false,
                    enable_metrics_reap: false, min_undumped_wal_records: 0,
                    min_undumped_wal_bytes: 0, max_dump_buckets_per_round: 0,
                    ..Default::default()
                });
            assert!(report.status.ok, "{:?}", report.status);
            if dump {
                assert!(report.wal_reclaim_round.dumped);
                assert_eq!(report.wal_reclaim_round.moved_blocks, 0);
            }
            if pages && !dump {
                assert!(report.executed_stages.iter().any(|stage| stage == "reclaim_page"));
            }
        } else {
            let report = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
                shard_id: RECLAIM_DUMP_SHARD, enable_prepare: false,
                enable_wal_reclaim: dump, enable_block_reclaim: pages,
                enable_expire: false, enable_evict: false,
                enable_block_compaction: false, enable_index_gc: false,
                min_undumped_wal_records: 0, min_undumped_wal_bytes: 0,
                max_dump_buckets_per_round: 0, ..Default::default()
            });
            assert!(report.errors.is_empty(), "{:?}", report.errors);
            let dump_stage = report.stages.iter().find(|stage| stage.stage == "reclaim_wal").unwrap();
            if dump {
                assert!(dump_stage.dumped_bucket_count > 0);
            }
            assert_eq!(dump_stage.wal_records_removed, 0,
                "dump publication must not destroy log records");
            if dump && !pages {
                if let Some(reclaim) = report.wal_reclaim_report.as_ref() {
                    assert_eq!(reclaim.wal_records_removed + reclaim.wal_segments_dropped, 0);
                }
            }
            if pages && !dump {
                let page = report.stages.iter().find(|stage| stage.stage == "reclaim_page").unwrap();
                let reclaim = report.wal_reclaim_report.as_ref().unwrap();
                assert!(page.applied && !page.skipped);
                assert!(reclaim.wal_segments_dropped > 0);
                assert_eq!(page.wal_records_removed, reclaim.wal_records_removed);
            }
        }
    };
    let records_before = bucket_record_count(&engine);
    round(true, false);
    // The periodic dump publishes the strings at their log addresses.
    // Only the later collection pass may retire the superseded pieces.
    assert_eq!(engine.wal_resident_block_count(RECLAIM_DUMP_SHARD), 64);
    // Storage-manager dumps publish bucket records to the Index log.
    engine.index_log_store().commit_queued(RECLAIM_DUMP_SHARD).unwrap();
    assert!(bucket_record_count(&engine) > records_before);
    let frontier = recorded_frontier(&engine);
    assert!(frontier >= 64 && frontier <= 128, "published frontier {frontier}");
    assert_eq!(wal_record_count(&engine), before_records, "dump retired the log");
    assert_eq!(sealed(), before_sealed);
    if let Some(files) = before_pieces {
        assert_eq!(pieces(), files, "dump rewrote or removed a log piece");
    }
    let plan = engine.storage_lifecycle_plan(StorageLifecycleRequest {
        shard_id: RECLAIM_DUMP_SHARD, ..Default::default()
    });
    assert!(plan.reclaim_candidates.is_empty(), "the control must have only log garbage");
    round(false, true);
    assert!(sealed().len() < before_sealed.len());
    assert!(wal_record_count(&engine) < before_records,
        "page collection must retire the published log prefix even with dumping disabled");
    drop(runtime);
    drop(engine);
    let restored = reclaim_dump_engine(dir.path(), "stage-owner");
    restored.load_shard(RECLAIM_DUMP_SHARD);
    restored.cache().invalidate_shard(RECLAIM_DUMP_SHARD).unwrap();
    for index in 0..64 {
        let result = restored.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            command: Command::StringGet { key: format!("owner-{index:04}") },
        });
        assert!(result.status.ok);
        assert_eq!(result.response, CommandResponse::Bytes { value: Some(vec![index as u8 + 1; 64]) });
    }
}

#[test]
fn dump_stage_does_not_retire_logs_in_operator_cycle() {
    dump_stage_ownership_case(false, false);
}

#[test]
fn dump_stage_does_not_retire_logs_in_periodic_loop() {
    dump_stage_ownership_case(true, false);
}

#[test]
fn matrixobject_periodic_dump_keeps_strings_until_page_collection() {
    dump_stage_ownership_case(true, true);
}

#[test]
fn older_checkpoint_publications_do_not_replace_newer_images() {
    for kind in ["flush", "catalog"] {
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(reclaim_dump_engine(dir.path(), kind));
        engine.load_shard(RECLAIM_DUMP_SHARD);
        assert!(engine.set_config(crate::control::SetConfigRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            config: crate::control::Config {
                version: 2,
                async_storage: false,
                ..crate::control::Config::default()
            },
        }).ok);
        write_one_at_a_time(&engine, &["early".to_string()]);
        let writer = std::sync::Arc::clone(&engine);
        engine.block_store.with_after_next_sync_for_test(
            move || {
                write_one_at_a_time(&writer, &["late".to_string()]);
                assert!(writer.dump_index_catalog(RECLAIM_DUMP_SHARD));
            },
            || match kind {
                "flush" => engine.flush_shard_index(RECLAIM_DUMP_SHARD),
                "catalog" => { assert!(!engine.dump_index_catalog(RECLAIM_DUMP_SHARD)); }
                _ => unreachable!(),
            },
        );
        let bytes = std::fs::read(engine.index_path(RECLAIM_DUMP_SHARD)).unwrap();
        let durable = crate::engine::decode_index_bytes(&bytes).unwrap();
        assert_eq!(durable.applied_wal_sequence,
            Some(engine.write_ahead_log_store().stats(RECLAIM_DUMP_SHARD).last_sequence), "{kind}");
        assert!(durable.string_address("late").is_some(), "{kind} replaced the newer image");
        drop(engine);
        let indexes = dir.path().join(format!("{kind}-indexes"));
        // Retain the index log that owns the published checkpoint. No WAL
        // replay may repair an older image that won the publication race.
        let wal = indexes.join("wals");
        if wal.exists() {
            std::fs::remove_dir_all(wal).unwrap();
        }
        let restored = TemporalEngine::with_local_dirs(
            1 << 20,
            dir.path().join(format!("{kind}-restart-cache")),
            dir.path().join(format!("{kind}-blocks")),
            &indexes,
        );
        restored.load_shard(RECLAIM_DUMP_SHARD);
        assert_eq!(wal_record_count(&restored), 0);
        for key in ["early", "late"] {
            let response = restored.execute(ExecuteRequest {
                shard_id: RECLAIM_DUMP_SHARD,
                command: Command::StringGet { key: key.to_string() },
            });
            assert!(response.status.ok);
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![118; 64]) });
        }
    }
}

#[test]
fn a_superseded_manifest_capture_is_not_published() {
    let dir = tempfile::tempdir().unwrap();
    let engine = std::sync::Arc::new(reclaim_dump_engine(dir.path(), "superseded"));
    engine.load_shard(RECLAIM_DUMP_SHARD);
    write_one_at_a_time(&engine, &["early".to_string()]);
    let writer = std::sync::Arc::clone(&engine);
    let result = engine.block_store.with_after_next_sync_for_test(
        move || {
            write_one_at_a_time(&writer, &["late".to_string()]);
            assert!(writer.dump_index_catalog(RECLAIM_DUMP_SHARD));
        },
        || engine.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, []),
    );
    assert!(result.is_err());
    assert!(crate::engine::bucket_dump_io::list_bucket_dump_manifests_at(
        &engine.index_dir, RECLAIM_DUMP_SHARD).unwrap().is_empty());
}

#[test]
fn compaction_at_the_same_wal_sequence_supersedes_an_older_capture() {
    let dir = tempfile::tempdir().unwrap();
    let engine = std::sync::Arc::new(reclaim_dump_engine(dir.path(), "relocated"));
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(crate::control::SetConfigRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        config: crate::control::Config {
            version: 2, async_storage: false, ..crate::control::Config::default()
        },
    }).ok);
    write_one_at_a_time(&engine, &["early".to_string()]);
    let before = engine.string_block_address(RECLAIM_DUMP_SHARD, "early").unwrap();
    let sequence = engine.write_ahead_log_store().stats(RECLAIM_DUMP_SHARD).last_sequence;
    let compactor = std::sync::Arc::clone(&engine);
    engine.block_store.with_after_next_sync_for_test(
        move || { compactor.compact_shard_blocks(RECLAIM_DUMP_SHARD).unwrap(); },
        || engine.flush_shard_index(RECLAIM_DUMP_SHARD),
    );
    let after = engine.string_block_address(RECLAIM_DUMP_SHARD, "early").unwrap();
    assert_ne!(before, after);
    assert_eq!(engine.write_ahead_log_store().stats(RECLAIM_DUMP_SHARD).last_sequence, sequence);
    let durable = crate::engine::decode_index_bytes(
        &std::fs::read(engine.index_path(RECLAIM_DUMP_SHARD)).unwrap()).unwrap();
    assert_eq!(durable.string_address("early"), Some(after));
}

#[test]
fn unload_forgets_publication_state_and_refuses_old_captures() {
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "generations");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    let (_, older) = engine.capture_shard_checkpoint(RECLAIM_DUMP_SHARD).unwrap();
    assert_eq!(engine.checkpoint_publications.tracked_shards_for_test(), 1);
    engine.unload_shard(RECLAIM_DUMP_SHARD);
    assert_eq!(engine.checkpoint_publications.tracked_shards_for_test(), 0);
    engine.load_shard(RECLAIM_DUMP_SHARD);
    let (_, newer) = engine.capture_shard_checkpoint(RECLAIM_DUMP_SHARD).unwrap();
    assert!(engine.checkpoint_publications.publish(&older, || Ok(())).unwrap().is_none());
    assert!(engine.checkpoint_publications.publish(&newer, || Ok(())).unwrap().is_some());
}

#[test]
fn a_failed_flush_keeps_the_live_checkpoint_anchor() {
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "failed-flush");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(crate::control::SetConfigRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        config: crate::control::Config {
            version: 2,
            async_storage: true,
            ..crate::control::Config::default()
        },
    }).ok);
    write_one_at_a_time(&engine, &reclaim_dump_keys(1));
    let before = engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| state.unwrap().applied_wal_sequence);
    let index_path = engine.index_path(RECLAIM_DUMP_SHARD);
    if index_path.is_file() {
        std::fs::remove_file(&index_path).unwrap();
    }
    std::fs::create_dir_all(&index_path).unwrap();
    engine.flush_shard_index(RECLAIM_DUMP_SHARD);
    assert!(index_path.is_dir());
    assert_eq!(engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| state.unwrap().applied_wal_sequence), before);
}

#[test]
fn checkpoint_capture_precedes_the_storage_barrier() {
    for (kind, async_storage) in [
        ("manifest", false), ("flush", false), ("catalog", false),
        ("manifest", true), ("flush", true), ("catalog", true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(reclaim_dump_engine(dir.path(), kind));
        engine.load_shard(RECLAIM_DUMP_SHARD);
        assert!(engine.set_config(crate::control::SetConfigRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            config: crate::control::Config {
                version: 2,
                async_storage,
                ..crate::control::Config::default()
            },
        }).ok);
        let write = |engine: &TemporalEngine, key: &str| {
            let result = engine.execute(ExecuteRequest {
                shard_id: RECLAIM_DUMP_SHARD,
                command: Command::StringSet { key: key.to_string(), value: key.as_bytes().to_vec() },
            });
            assert!(result.status.ok, "{:?}", result.status);
        };
        write(&engine, "early");
        let captured_sequence = engine.write_ahead_log_store().stats(RECLAIM_DUMP_SHARD).last_sequence;
        assert_eq!(engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| state.unwrap().applied_wal_sequence), Some(captured_sequence));
        let writer = std::sync::Arc::clone(&engine);
        let injected = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let did_inject = std::sync::Arc::clone(&injected);
        let bytes = engine.block_store.with_after_next_sync_for_test(
            move || {
                write(&writer, "late");
                did_inject.store(true, std::sync::atomic::Ordering::Relaxed);
            },
            || match kind {
                "manifest" => engine.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, [])
                    .unwrap().index_bytes,
                "flush" => {
                    engine.flush_shard_index(RECLAIM_DUMP_SHARD);
                    std::fs::read(engine.index_path(RECLAIM_DUMP_SHARD)).unwrap()
                }
                "catalog" => {
                    assert!(engine.dump_index_catalog(RECLAIM_DUMP_SHARD));
                    std::fs::read(engine.index_path(RECLAIM_DUMP_SHARD)).unwrap()
                }
                _ => unreachable!(),
            },
        );
        assert!(injected.load(std::sync::atomic::Ordering::Relaxed));
        let live_sequence = engine.write_ahead_log_store().stats(RECLAIM_DUMP_SHARD).last_sequence;
        assert!(live_sequence > captured_sequence);
        let captured = crate::engine::decode_index_bytes(&bytes).unwrap();
        assert_eq!(captured.applied_wal_sequence, Some(captured_sequence), "{kind}");
        assert!(captured.string_address("early").is_some());
        assert!(captured.string_address("late").is_none(), "{kind} captured a write after its data sync");
        assert!(engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| state.unwrap().string_address("late").is_some()));
        assert_eq!(engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| state.unwrap().applied_wal_sequence),
            Some(live_sequence), "{kind} must not roll back a concurrent writer's anchor");
        drop(engine);
        let restored = reclaim_dump_engine(dir.path(), kind);
        restored.load_shard(RECLAIM_DUMP_SHARD);
        for key in ["early", "late"] {
            let result = restored.execute(ExecuteRequest {
                shard_id: RECLAIM_DUMP_SHARD,
                command: Command::StringGet { key: key.to_string() },
            });
            assert!(result.status.ok);
            assert_eq!(result.response, CommandResponse::Bytes { value: Some(key.as_bytes().to_vec()) }, "{kind}");
        }
    }
}

#[test]
fn resident_materialization_does_not_replace_a_newer_write() {
    resident_materialization_race(false);
}

#[test]
fn bounded_materialization_owns_only_the_selected_resident_strings() {
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "selected-capture");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        config: Config { version: 2, async_storage: true, ..Default::default() },
    }).ok);
    let keys = (0..128).map(|index| format!("selected-{index:04}-{}", "k".repeat(256)))
        .collect::<Vec<_>>();
    write_one_at_a_time(&engine, &keys);
    assert_eq!(engine.wal_resident_block_count(RECLAIM_DUMP_SHARD), keys.len());
    let selected = keys.iter().take(3).map(|key| stable_block_object_id(
        RECLAIM_DUMP_SHARD, "string", key,
    )).collect::<std::collections::HashSet<_>>();
    let calls = std::cell::Cell::new(0);
    let owner = engine.shards.handle(RECLAIM_DUMP_SHARD).unwrap();
    let capture = engine.capture_resident_string_blocks(
        RECLAIM_DUMP_SHARD, |object_id| {
            assert_eq!(
                owner.try_write_loaded_for_test().ok(),
                Some(true),
                "key selection must run outside the shard read guard",
            );
            calls.set(calls.get() + 1);
            selected.contains(&object_id)
        },
    ).unwrap();
    let captured = &capture.addresses;
    assert_eq!(calls.get(), keys.len(), "selection still inspects every resident candidate");
    assert_eq!(captured.len(), selected.len(), "unselected keys must not become owned rows");
    let captured_keys = captured.iter().map(|(key, address, object_id)| {
        assert!(crate::wal_record::is_wal_resident(address.block_slab_id()));
        assert_eq!(*object_id, stable_block_object_id(RECLAIM_DUMP_SHARD, "string", key));
        assert!(selected.contains(object_id));
        key.to_string()
    }).collect::<std::collections::BTreeSet<_>>();
    assert_eq!(captured_keys, keys.iter().take(3).cloned().collect());
    {
        engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
            let shard = state.expect("capture owner is loaded");
            assert_eq!((capture.start, capture.end), shard.routing_range());
            for (key, address, _) in captured {
                assert_eq!(shard.string_address(key).as_ref(), Some(address));
                let (original_key, _) = shard.strings().get_key_value(key.as_ref()).unwrap();
                assert!(std::sync::Arc::ptr_eq(original_key, key), "capture must share the original key");
            }
        });
    }
    assert!(engine.capture_resident_string_blocks(RECLAIM_DUMP_SHARD, |_| false)
        .unwrap().addresses.is_empty());
    assert!(engine.capture_resident_string_blocks(u64::MAX, |_| true).is_none());
    assert_eq!(engine.materialize_resident_blocks_with_before_publish(
        RECLAIM_DUMP_SHARD, |object_id| selected.contains(&object_id), |_| {},
    ), selected.len());
    let remaining = engine.capture_resident_string_blocks(RECLAIM_DUMP_SHARD, |_| true).unwrap().addresses;
    assert_eq!(remaining.len(), keys.len() - selected.len());
    assert!(remaining.iter().all(|(key, _, _)| !captured_keys.contains(key.as_ref())));
    assert_eq!(engine.materialize_synthetic_blocks(RECLAIM_DUMP_SHARD), remaining.len());
    assert!(engine.capture_resident_string_blocks(RECLAIM_DUMP_SHARD, |_| true).unwrap().addresses.is_empty());
    for key in &keys {
        let response = engine.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD, command: Command::StringGet { key: key.clone() },
        });
        assert!(response.status.ok);
        assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![118u8; 64]) });
    }
}

#[test]
fn resident_materialization_does_not_resurrect_a_deleted_key() {
    resident_materialization_race(true);
}

fn resident_materialization_race(delete: bool) {
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "materialize-race");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(crate::control::SetConfigRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        config: crate::control::Config {
            version: 2,
            async_storage: true,
            ..crate::control::Config::default()
        },
    }).ok);
    let write = |value: &[u8]| {
        assert!(engine.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            command: Command::StringSet { key: "contended".into(), value: value.to_vec() },
        }).status.ok);
    };
    write(b"old");
    let mut injected = false;
    let mut registrations_after_mutation = 0;
    let moved = engine.materialize_resident_blocks_with_before_publish(
        RECLAIM_DUMP_SHARD, |_| true, |key| {
            assert_eq!(key, "contended");
            if delete {
                assert!(engine.execute(ExecuteRequest {
                    shard_id: RECLAIM_DUMP_SHARD,
                    command: Command::StringDelete { key: key.into() },
                }).status.ok);
            } else {
                write(b"new");
            }
            registrations_after_mutation = engine.registration_count_for_test(RECLAIM_DUMP_SHARD);
            injected = true;
        },
    );
    assert!(injected);
    assert_eq!(moved, 0, "a superseded copy must not be published");
    let remaining = usize::from(!delete);
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), registrations_after_mutation);
    let check = |engine: &TemporalEngine| {
        engine.cache.invalidate_shard(RECLAIM_DUMP_SHARD).unwrap();
        let result = engine.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            command: Command::StringGet { key: "contended".into() },
        });
        assert!(result.status.ok);
        assert_eq!(result.response, CommandResponse::Bytes {
            value: (!delete).then(|| b"new".to_vec()),
        });
    };
    check(&engine);
    assert_eq!(engine.materialize_oldest_resident_blocks(RECLAIM_DUMP_SHARD, 0), remaining);
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD),
        if delete { registrations_after_mutation } else { 0 });
    check(&engine);
    // Both mutations use asynchronous storage. Wait for the accepted
    // overwrite or deletion to reach the WAL before reopening its directory.
    engine.write_ahead_log_store().flush(RECLAIM_DUMP_SHARD).unwrap();
    let (records, truncated) = engine.write_ahead_log_store()
        .scan_decoded(RECLAIM_DUMP_SHARD, 0, u64::MAX, u64::MAX).unwrap();
    assert!(!truncated);
    assert_eq!(records.len(), 2, "both mutations must be durable before reopen");
    drop(engine);
    let restored = reclaim_dump_engine(dir.path(), "materialize-race");
    restored.load_shard(RECLAIM_DUMP_SHARD);
    check(&restored);
}

#[test]
fn durable_dump_retires_deleted_objects_but_keeps_live_frames_and_tombstones() {
    checkpoint_retirement_corpus(32, false);
}

#[test]
#[ignore = "large checkpoint retirement measurement"]
fn durable_dump_registration_retirement_at_scale() {
    checkpoint_retirement_corpus(20_000, true);
}

fn checkpoint_retirement_corpus(deleted: usize, batched: bool) {
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "retire-deleted");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        config: Config { version: 2, async_storage: true, ..Config::default() },
    }).ok);
    let keys = reclaim_dump_keys(deleted);
    if batched {
        write_as_batches(&engine, &keys, 512);
    } else {
        write_one_at_a_time(&engine, &keys);
    }
    for command in [
        Command::HashSet { key: "deleted-hash".into(), field: "a".into(), value: b"a".to_vec() },
        Command::HashSet { key: "deleted-hash".into(), field: "b".into(), value: b"b".to_vec() },
        Command::SetAdd { key: "deleted-set".into(), member: b"a".to_vec() },
    ] {
        assert!(engine.execute(ExecuteRequest { shard_id: RECLAIM_DUMP_SHARD, command }).status.ok);
    }
    let unreferenced = engine.registration_count_for_test(RECLAIM_DUMP_SHARD);
    let keepers = vec![
        Command::StringSet { key: "live-string".into(), value: b"retained".to_vec() },
        Command::HashSet { key: "live-hash".into(), field: "field".into(), value: b"value".to_vec() },
        Command::SetAdd { key: "removed-member".into(), member: b"member".to_vec() },
        Command::SetRemove { key: "removed-member".into(), member: b"member".to_vec() },
    ];
    assert!(engine.batch_execute(crate::types::BatchExecuteRequest {
        shard_id: RECLAIM_DUMP_SHARD, commands: keepers,
    }).status.ok);
    let before = engine.registration_count_for_test(RECLAIM_DUMP_SHARD);
    let old_manifest = engine.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, []).unwrap();
    // Capture alone does not store a manifest. Retain the old image for the prune control.
    engine.store_bucket_dump_manifest(&old_manifest).unwrap();
    let deletes = keys.iter().map(|key| Command::StringDelete { key: key.clone() })
        .chain([Command::CommonDelete { key: "deleted-hash".into() },
            Command::CommonDelete { key: "deleted-set".into() }]).collect::<Vec<_>>();
    if batched {
        for commands in deletes.chunks(512) {
            assert!(engine.batch_execute(crate::types::BatchExecuteRequest {
                shard_id: RECLAIM_DUMP_SHARD, commands: commands.to_vec(),
            }).status.ok);
        }
    } else {
        for command in deletes {
            assert!(engine.execute(ExecuteRequest { shard_id: RECLAIM_DUMP_SHARD, command }).status.ok);
        }
    }
    // The previous durable image still names these frames until the new dump publishes.
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), before);
    let slab_bytes = engine.block_store.stats().bytes_written;
    let manifest = engine.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, []).unwrap();
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), before - unreferenced);
    assert_eq!(engine.wal_resident_block_count(RECLAIM_DUMP_SHARD), before - unreferenced);
    let snapshot = decode_index_bytes(&manifest.index_bytes).unwrap();
    assert_eq!(snapshot.wal_resident_blocks.len(), before - unreferenced);
    engine.store_bucket_dump_manifest(&manifest).unwrap();
    assert_eq!(engine.block_store.stats().bytes_written, slab_bytes,
        "capturing and storing an export must not materialize its WAL-backed values");
    let completed = dump_and_record(&engine);
    assert!(completed.index_bytes.is_empty(), "a completing dump emits bucket records");
    let completed_blocks = engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        crate::engine::storage_bucket_internals::collect_live_block_entries(
            state.expect("the dumped shard is still loaded"),
        )
    });
    assert!(bucket_record_count(&engine) > 0, "the fixture did not publish bucket records");
    assert!(recorded_frontier(&engine) > 0, "the fixture did not record a reclaimable WAL frontier");
    let slab_delta = engine.block_store.stats().bytes_written - slab_bytes;
    let physical_span = |address: &ElementEntry| {
        (address.block_slab_id(), address.offset(), address.length())
    };
    let existing_spans: std::collections::BTreeSet<_> =
        crate::engine::storage_bucket_internals::collect_live_block_entries(&snapshot)
            .into_iter()
            .filter(|entry| !crate::wal_record::is_wal_resident(entry.address.block_slab_id()))
            .map(|entry| physical_span(&entry.address))
            .collect();
    assert!(completed_blocks.iter().any(|entry| entry.object_key.as_ref() == "live-string"
        && crate::wal_record::is_wal_resident(entry.address.block_slab_id())));
    let moved_spans: std::collections::BTreeSet<_> = completed_blocks.iter().filter_map(|entry| {
        let span = physical_span(&entry.address);
        if crate::wal_record::is_wal_resident(span.0) || existing_spans.contains(&span) {
            return None;
        }
        assert!(matches!(entry.object_key.as_ref(), "live-hash" | "removed-member"),
            "the completing dump wrote an unexpected slab frame for {}", entry.object_key);
        Some(span)
    }).collect();
    assert!(!moved_spans.is_empty(), "the completing dump must materialize its live container");
    assert_eq!(slab_delta, moved_spans.iter().map(|span| span.2).sum::<u64>(),
        "slab writes must account only for container frames the completed image names");
    let plan = engine.storage_wal_reclaim_plan(RECLAIM_DUMP_SHARD, [], []);
    assert!(plan.safe_to_reclaim, "{:?}", plan.blocker_reasons);
    let guarded = engine.apply_storage_wal_reclaim(plan);
    assert!(guarded.applied, "{:?}", guarded.plan.blocker_reasons);
    assert_eq!(engine.write_ahead_log_store().block_retention_floor(RECLAIM_DUMP_SHARD), Some(1));
    let pruned = engine.apply_bucket_dump_manifest_prune(RECLAIM_DUMP_SHARD);
    assert!(pruned.removed_manifest_ids.contains(&old_manifest.manifest_id), "{:?}", pruned.plan);
    let plan = engine.storage_wal_reclaim_plan(RECLAIM_DUMP_SHARD, [], []);
    assert!(plan.safe_to_reclaim, "{:?}", plan.blocker_reasons);
    let reclaimed = engine.apply_storage_wal_reclaim(plan);
    assert!(reclaimed.applied, "{:?}", reclaimed.plan.blocker_reasons);
    assert_eq!(engine.write_ahead_log_store().block_retention_floor(RECLAIM_DUMP_SHARD),
        snapshot.wal_resident_blocks.values().map(|placement| placement.sequence).min());
    if batched { assert!(reclaimed.wal_records_removed > 0); }
    let check = |engine: &TemporalEngine| {
        engine.cache.invalidate_shard(RECLAIM_DUMP_SHARD).unwrap();
        for (command, expected) in [
            (Command::StringGet { key: "live-string".into() },
                CommandResponse::Bytes { value: Some(b"retained".to_vec()) }),
            (Command::HashGet { key: "live-hash".into(), field: "field".into() },
                CommandResponse::Bytes { value: Some(b"value".to_vec()) }),
            (Command::SetMembers { key: "removed-member".into() },
                CommandResponse::Members { members: Vec::new() }),
        ] {
            let result = engine.execute(ExecuteRequest { shard_id: RECLAIM_DUMP_SHARD, command });
            assert!(result.status.ok);
            assert_eq!(result.response, expected);
        }
        for key in &keys {
            let result = engine.execute(ExecuteRequest {
                shard_id: RECLAIM_DUMP_SHARD, command: Command::StringGet { key: key.clone() },
            });
            assert!(result.status.ok);
            assert_eq!(result.response, CommandResponse::Bytes { value: None });
        }
    };
    check(&engine);
    drop(engine);
    let restored = reclaim_dump_engine(dir.path(), "retire-deleted");
    restored.load_shard(RECLAIM_DUMP_SHARD);
    assert_eq!(restored.registration_count_for_test(RECLAIM_DUMP_SHARD), before - unreferenced);
    check(&restored);
    eprintln!("checkpoint_retirement deleted={deleted} before={before} retained={} index_bytes={} slab_delta={} wal_records_removed={} wal_bytes_removed={}",
        before - unreferenced, manifest.index_bytes.len(), slab_delta, reclaimed.wal_records_removed,
        reclaimed.wal_bytes_before.saturating_sub(reclaimed.wal_bytes_after));
}

#[test]
fn retained_manifest_wal_dependencies_are_decoded_once_per_allocation() {
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "dependency-memo");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        config: Config { version: 2, async_storage: true, ..Default::default() },
    }).ok);
    write_one_at_a_time(&engine, &["live".into()]);
    // A dump writes no manifest file, so the retained-manifest reads this test guards see nothing
    // until a manifest is stored from elsewhere: store the dump's value and read it back.
    let dumped = engine.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, []).unwrap();
    assert!(
        engine.list_bucket_dump_manifests(RECLAIM_DUMP_SHARD).is_empty(),
        "CONTROL: a dump left a manifest file, so the store below proves nothing"
    );
    engine.store_bucket_dump_manifest(&dumped).unwrap();
    let published = bucket_dump_io::list_bucket_dump_manifests_shared_at(
        &engine.index_dir, RECLAIM_DUMP_SHARD,
    ).unwrap().pop().expect("the stored manifest must be listed");
    assert_eq!(published.manifest_id, dumped.manifest_id);
    let snapshot = decode_index_bytes(&published.index_bytes).unwrap();
    let expected = snapshot.wal_resident_blocks.values().map(|placement| placement.sequence).min();
    assert!(expected.is_some(), "the fixture must retain a live WAL dependency");
    // Nothing primes a stored manifest's allocation (a dump publishes no file whose facts could be
    // remembered), so the first read of the listed allocation is the cold one: it decodes once and
    // a second read of the same allocation decodes nothing.
    let mut cold_reads = 0;
    let from_listing = bucket_dump_io::manifest_wal_floor_memoised(&published, || {
        cold_reads += 1;
        let snapshot = decode_index_bytes(&published.index_bytes).map_err(|_| ())?;
        Ok(snapshot.wal_resident_blocks.values().map(|placement| placement.sequence).min())
    });
    assert_eq!(from_listing, Ok(expected));
    assert_eq!(cold_reads, 1, "the first read of an allocation must decode its image once");
    assert_eq!(bucket_dump_io::manifest_wal_floor_memoised(&published, || {
        panic!("a second read of one allocation decoded its image again")
    }), Ok(expected));
    // An independent allocation exercises the cold path again.
    let manifest = std::sync::Arc::new((*published).clone());
    let calls = std::cell::Cell::new(0);
    let mut compute = || {
        calls.set(calls.get() + 1);
        let snapshot = decode_index_bytes(&manifest.index_bytes).map_err(|_| ())?;
        Ok(snapshot.wal_resident_blocks.values().map(|placement| placement.sequence).min())
    };
    let first = bucket_dump_io::manifest_wal_floor_memoised(&manifest, &mut compute);
    assert_eq!(first, Ok(expected));
    assert_eq!(calls.get(), 1);
    assert_eq!(bucket_dump_io::manifest_wal_floor_memoised(&manifest, &mut compute), first);
    assert_eq!(calls.get(), 1, "an unchanged allocation must reuse its dependency");
    let replacement = std::sync::Arc::new((*manifest).clone());
    assert_eq!(bucket_dump_io::manifest_wal_floor_memoised(&replacement, &mut compute), first);
    assert_eq!(calls.get(), 2);
}

#[test]
fn dump_registration_retirement_keeps_concurrent_writes_and_refused_publications() {
    for mutation in ["same-key", "other-key", "supersede"] {
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(reclaim_dump_engine(dir.path(), mutation));
        engine.load_shard(RECLAIM_DUMP_SHARD);
        assert!(engine.set_config(SetConfigRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        write_one_at_a_time(&engine, &["gone".into()]);
        engine.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, []).unwrap();
        assert!(engine.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD, command: Command::StringDelete { key: "gone".into() },
        }).status.ok);
        let writer = std::sync::Arc::clone(&engine);
        let result = engine.block_store.with_after_next_sync_for_test(move || {
            if mutation == "supersede" {
                assert!(writer.dump_index_catalog(RECLAIM_DUMP_SHARD));
            } else {
                let key = if mutation == "same-key" { "gone" } else { "other" };
                assert!(writer.execute(ExecuteRequest {
                    shard_id: RECLAIM_DUMP_SHARD,
                    command: Command::StringSet { key: key.into(), value: b"new".to_vec() },
                }).status.ok);
            }
        }, || engine.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, []));
        assert_eq!(result.is_err(), mutation == "supersede");
        // A successful newer catalog has already retired the deleted value's fallback.
        // Writes during the barrier still keep every registration until a quiet retry.
        let expected_before_retry = match mutation {
            "other-key" => 2,
            "supersede" => 0,
            _ => 1,
        };
        assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), expected_before_retry);
        assert_eq!(engine.wal_resident_block_count(RECLAIM_DUMP_SHARD), expected_before_retry);
        engine.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, []).unwrap();
        assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), usize::from(mutation != "supersede"));
        drop(engine);
        let restored = reclaim_dump_engine(dir.path(), mutation);
        restored.load_shard(RECLAIM_DUMP_SHARD);
        for key in ["gone", "other"] {
            let expected = match (mutation, key) {
                ("same-key", "gone") | ("other-key", "other") => Some(b"new".to_vec()),
                _ => None,
            };
            let response = restored.execute(ExecuteRequest {
                shard_id: RECLAIM_DUMP_SHARD, command: Command::StringGet { key: key.into() },
            });
            assert!(response.status.ok);
            assert_eq!(response.response, CommandResponse::Bytes { value: expected });
        }
    }
}

#[test]
fn dump_registration_retirement_keeps_frames_in_released_buckets() {
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "retire-released");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        config: Config { version: 2, async_storage: true, ..Config::default() },
    }).ok);
    write_one_at_a_time(&engine, &["released-live".into(), "gone".into()]);
    dump_and_record(&engine);
    let records_after_first = bucket_record_count(&engine);
    assert!(records_after_first > 0, "the first dump wrote no bucket record");
    let bucket = engine.routing_bucket_for_key(RECLAIM_DUMP_SHARD, "released-live");
    engine.shards.with_state_mut(RECLAIM_DUMP_SHARD, |shard_view| {
        let shard = shard_view.unwrap();
        let released = storage_bucket_internals::release_bucket_blocks(shard, &[bucket]);
        assert_eq!(released.released_buckets, vec![bucket]);
    });
    assert!(engine.execute(ExecuteRequest {
        shard_id: RECLAIM_DUMP_SHARD, command: Command::StringDelete { key: "gone".into() },
    }).status.ok);
    assert!(engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        state.unwrap().bucket_index.released_buckets.contains(&bucket)
    }));
    // CONTROL: both registrations exist before the dump that retires one of them.
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), 2);
    dump_and_record(&engine);
    assert!(bucket_record_count(&engine) > records_after_first, "the second dump wrote no bucket record");
    // The deleted key's frame is retired; the live key's frame, in the released bucket, is kept.
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), 1);
    assert_eq!(engine.wal_resident_block_count(RECLAIM_DUMP_SHARD), 1);
    drop(engine);
    let restored = reclaim_dump_engine(dir.path(), "retire-released");
    restored.load_shard(RECLAIM_DUMP_SHARD);
    // The recorded frontier stops below the live key's frame, so the log records above it replay and
    // register their frames again, the deleted key's included, until a dump retires that one:
    // one or two registrations after the reopen, never none.
    let after_reopen = restored.registration_count_for_test(RECLAIM_DUMP_SHARD);
    assert!((1..=2).contains(&after_reopen), "registrations after the reopen: {after_reopen}");
    let response = restored.execute(ExecuteRequest {
        shard_id: RECLAIM_DUMP_SHARD, command: Command::StringGet { key: "released-live".into() },
    });
    assert!(response.status.ok);
    assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![118; 64]) });
    // A dump of the reopened shard retires what the replay registered again and keeps the live frame.
    dump_and_record(&restored);
    assert_eq!(restored.registration_count_for_test(RECLAIM_DUMP_SHARD), 1);
    let response = restored.execute(ExecuteRequest {
        shard_id: RECLAIM_DUMP_SHARD, command: Command::StringGet { key: "released-live".into() },
    });
    assert!(response.status.ok);
    assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![118; 64]) });
}

#[test]
fn failed_dump_publication_keeps_registration_retirements_pending() {
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "retire-failure");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        config: Config { version: 2, async_storage: true, ..Config::default() },
    }).ok);
    write_one_at_a_time(&engine, &["gone".into()]);
    assert!(engine.execute(ExecuteRequest {
        shard_id: RECLAIM_DUMP_SHARD, command: Command::StringDelete { key: "gone".into() },
    }).status.ok);
    // CONTROL: the deleted key's frame is registered before any dump.
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), 1);
    // The append of the dump's bucket records fails, as an I/O error would: the dump is not durable.
    use crate::engine::bucket_dump_manifest_methods as dump_methods;
    dump_methods::DUMP_RECORD_APPEND_FAILS_FOR_TEST.with(|cell| cell.set(true));
    let failed = engine.create_bucket_dump_manifest_and_clear(RECLAIM_DUMP_SHARD, Vec::<u32>::new(), true);
    dump_methods::DUMP_RECORD_APPEND_FAILS_FOR_TEST.with(|cell| cell.set(false));
    assert!(failed.is_err(), "CONTROL: the injected append failure did not fail the dump");
    assert_eq!(bucket_record_count(&engine), 0, "a failed dump left a bucket record");
    assert_eq!(recorded_frontier(&engine), 0, "a failed dump recorded a frontier");
    // Neither registration map is allowed to retire before publication succeeds.
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), 1);
    assert_eq!(engine.wal_resident_block_count(RECLAIM_DUMP_SHARD), 1);
    // The retry publishes, and only then is the retirement due.
    dump_and_record(&engine);
    assert!(bucket_record_count(&engine) > 0, "the retry wrote no bucket record");
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), 0);
    assert_eq!(engine.wal_resident_block_count(RECLAIM_DUMP_SHARD), 0);
    drop(engine);

    let reopened = reclaim_dump_engine(dir.path(), "retire-failure");
    reopened.load_shard(RECLAIM_DUMP_SHARD);
    reopened.cache().invalidate_shard(RECLAIM_DUMP_SHARD).unwrap();
    let deleted = reopened.execute(ExecuteRequest {
        shard_id: RECLAIM_DUMP_SHARD, command: Command::StringGet { key: "gone".into() },
    });
    assert!(deleted.status.ok, "{deleted:?}");
    assert_eq!(deleted.response, CommandResponse::Bytes { value: None });
}

#[test]
fn a_partial_dump_keeps_released_bucket_slabs_and_restores_without_the_source_log() {
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "released-slab");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        config: Config { version: 2, async_storage: true, ..Config::default() },
    }).ok);
    write_one_at_a_time(&engine, &["released-live".into()]);
    assert_eq!(engine.materialize_synthetic_blocks(RECLAIM_DUMP_SHARD), 1);
    // The value move writes through the SHARD'S OWN block writer, so the slab to roll is that
    // writer's. The store-wide `prepare_next_slab_with_target` rolls the legacy writer, which this
    // shard never wrote, and so declined: both values then landed on one slab and the test lost the
    // released-slab case it exists for.
    assert!(engine.block_store.prepare_next_slab_for_shard(RECLAIM_DUMP_SHARD, 1).unwrap().is_some(),
        "the shard's own writer did not roll after its first value was written");
    write_one_at_a_time(&engine, &["still-resident".into()]);
    assert_eq!(engine.materialize_synthetic_blocks(RECLAIM_DUMP_SHARD), 1);
    let released_bucket = engine.routing_bucket_for_key(RECLAIM_DUMP_SHARD, "released-live");
    let resident_bucket = engine.routing_bucket_for_key(RECLAIM_DUMP_SHARD, "still-resident");
    assert_ne!(released_bucket, resident_bucket);
    let released_slab = engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        state.unwrap().string_address("released-live").unwrap().block_slab_id()
    });
    let resident_slab = engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        state.unwrap().string_address("still-resident").unwrap().block_slab_id()
    });
    assert_ne!(released_slab, resident_slab);
    let first = engine.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, []).unwrap();
    engine.clear_dumped_bucket_dirty_state(RECLAIM_DUMP_SHARD, &first);
    engine.shards.with_state_mut(RECLAIM_DUMP_SHARD, |shard_view| {
        let released = storage_bucket_internals::release_bucket_blocks(
            shard_view.unwrap(), &[released_bucket],
        );
        assert_eq!(released.released_blocks, 1);
        assert_eq!(released.released_buckets, vec![released_bucket]);
    });
    std::thread::sleep(std::time::Duration::from_millis(2));
    let exported = decode_index_bytes(&engine.export_index_bytes(RECLAIM_DUMP_SHARD).unwrap()).unwrap();
    assert_eq!(collect_live_block_entries(&exported).len(), 2,
        "served-index export must also carry released block indexes");
    let manifest = engine.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, [resident_bucket]).unwrap();
    assert_eq!(manifest.bucket_ids, vec![resident_bucket]);
    assert!(manifest.block_slab_ids.contains(&released_slab),
        "the complete dump image must retain the released bucket's slab");
    assert!(manifest.block_slab_ids.contains(&resident_slab));
    engine.validate_bucket_dump_manifest(&manifest).unwrap();
    assert!(engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        state.unwrap().bucket_index.released_buckets.contains(&released_bucket)
    }),
        "checkpoint capture must not reload the live shard");

    // Only the slabs and this manifest reach the destination, not the source WAL or cache.
    let restored = TemporalEngine::with_local_dirs(
        1 << 20, dir.path().join("restore-cache"), dir.path().join("restore-blocks"),
        dir.path().join("restore-indexes"),
    );
    engine.transfer_fixture_slabs_to(&restored);
    drop(engine);
    restored.load_shard(RECLAIM_DUMP_SHARD);
    assert_eq!(restored.wal_store.stats_without_rescan(RECLAIM_DUMP_SHARD).last_sequence, 0);
    restored.install_bucket_dump_manifest(&manifest).unwrap();
    for key in ["released-live", "still-resident"] {
        let response = restored.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD, command: Command::StringGet { key: key.into() },
        });
        assert!(response.status.ok);
        assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![118; 64]) });
    }
}

#[test]
fn checkpoint_capture_restores_released_indexes_in_one_model_pass() {
    checkpoint_released_bucket_scan_case(2_000);
}

#[test]
#[ignore = "large checkpoint capture guard"]
fn checkpoint_capture_restores_released_indexes_at_scale() {
    checkpoint_released_bucket_scan_case(100_000);
}

fn checkpoint_released_bucket_scan_case(count: usize) {
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "release-scan");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        config: Config { version: 2, async_storage: true, ..Config::default() },
    }).ok);
    let keys = reclaim_dump_keys(count);
    write_as_batches(&engine, &keys, 500);
    let manifest = engine.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, []).unwrap();
    engine.clear_dumped_bucket_dirty_state(RECLAIM_DUMP_SHARD, &manifest);
    engine.shards.with_state_mut(RECLAIM_DUMP_SHARD, |shard_view| {
        let shard = shard_view.unwrap();
        let buckets = shard.bucket_index.bucket_map.keys().copied().take(64).collect::<Vec<_>>();
        assert_eq!(buckets.len(), 64);
        let outcome = storage_bucket_internals::release_bucket_blocks(shard, &buckets);
        assert_eq!(outcome.released_buckets.len(), 64, "{outcome:?}");
    });
    storage_bucket_internals::reset_model_map_addresses_visited();
    let (snapshot, _) = engine.capture_shard_checkpoint(RECLAIM_DUMP_SHARD).unwrap();
    let visited = storage_bucket_internals::model_map_addresses_visited();
    assert_eq!(visited, count as u64, "capture must inspect the model maps once, not per bucket");
    assert!(snapshot.bucket_index.released_buckets.is_empty());
    let decoded = decode_index_bytes(&serialize_index(&snapshot)).unwrap();
    assert_eq!(collect_live_block_entries(&decoded).len(), count);
    assert_eq!(engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        state.unwrap().bucket_index.released_buckets.len()
    }), 64);
    eprintln!("checkpoint objects={count} released_buckets=64 model_addresses_visited={visited}");
}

#[test]
fn slab_backed_dumps_do_not_pin_obsolete_wal_placements() {
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "retire-slab-backed");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        config: Config { version: 2, async_storage: true, ..Config::default() },
    }).ok);
    write_one_at_a_time(&engine, &["live".into()]);
    let reserved_time = now_ms().checked_add(60_000).unwrap();
    engine.checkpoint_publications.capture(RECLAIM_DUMP_SHARD)
        .allocate_dump_time_ms(reserved_time, 0).unwrap();
    let first = engine.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, []).unwrap();
    assert!(first.created_unix_ms > reserved_time, "the writer must honor earlier timestamp reservations");
    let placement = engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        state.unwrap().wal_resident_blocks.iter().map(|(key, placement)| (*key, placement.clone())).next().unwrap()
    });
    assert_eq!(engine.materialize_synthetic_blocks(RECLAIM_DUMP_SHARD), 1);
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), 0);
    // Older complete images can carry placement metadata after all frames moved to slabs.
    engine.shards.with_state_mut(RECLAIM_DUMP_SHARD, |state| {
        state.unwrap().wal_resident_blocks.insert(placement.0, placement.1);
    });
    // CONTROL: the stale placement is in the state the dump captures.
    assert_eq!(
        engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| state.unwrap().wal_resident_blocks.len()),
        1,
        "the stale placement is not in the state"
    );
    // The completing dump of a state whose only value is slab-backed: its record names the slab, and
    // the stale log placement left in the state must not hold the recorded frontier back.
    let latest = dump_and_record(&engine);
    assert!(latest.created_unix_ms > first.created_unix_ms, "distinct dumps must get distinct times");
    assert!(bucket_record_count(&engine) > 0, "the dump wrote no bucket record");
    // A frontier capped below the stale placement would read back as 0 (no frontier) or as the
    // sequence before it; with no log-resident block named it is the dump's own position.
    let frontier = recorded_frontier(&engine);
    assert!(
        frontier >= placement.1.sequence,
        "the stale placement at {} holds the recorded frontier at {frontier}", placement.1.sequence
    );
    let guarded = engine.apply_storage_wal_reclaim(engine.storage_wal_reclaim_plan(RECLAIM_DUMP_SHARD, [], []));
    assert!(guarded.applied, "{:?}", guarded.plan.blocker_reasons);
    assert_eq!(
        engine.write_ahead_log_store().block_retention_floor(RECLAIM_DUMP_SHARD),
        None,
        "a slab-backed value pinned the log by an obsolete placement"
    );
    drop(engine);
    let restored = reclaim_dump_engine(dir.path(), "retire-slab-backed");
    restored.load_shard(RECLAIM_DUMP_SHARD);
    let response = restored.execute(ExecuteRequest {
        shard_id: RECLAIM_DUMP_SHARD, command: Command::StringGet { key: "live".into() },
    });
    assert!(response.status.ok);
    assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![118; 64]) });
}

#[test]
fn cache_eviction_does_not_create_unindexed_slab_copies() {
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "no-copy");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(crate::control::SetConfigRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        config: crate::control::Config {
            version: 2,
            async_storage: true,
            ..crate::control::Config::default()
        },
    }).ok);
    let keys = reclaim_dump_keys(64);
    write_one_at_a_time(&engine, &keys);
    assert_eq!(engine.materialize_oldest_resident_blocks(RECLAIM_DUMP_SHARD, 32), 32);
    let bytes_before = engine.block_store.stats().bytes_written;
    assert!(bytes_before > 0);
    let buckets = engine.bucket_storage_summaries(RECLAIM_DUMP_SHARD);
    let mut removed = 0;
    for bucket in buckets {
        removed += engine.cache.invalidate_slot(RECLAIM_DUMP_SHARD, bucket.routing_bucket)
            .unwrap().memory_entries_removed;
    }
    assert!(removed >= keys.len());
    assert_eq!(engine.block_store.stats().bytes_written, bytes_before);
    let check = |engine: &TemporalEngine| {
        for key in &keys {
            let result = engine.execute(ExecuteRequest {
                shard_id: RECLAIM_DUMP_SHARD,
                command: Command::StringGet { key: key.clone() },
            });
            assert!(result.status.ok);
            assert_eq!(result.response, CommandResponse::Bytes { value: Some(vec![118; 64]) });
        }
    };
    check(&engine);
    let mut durable_bytes = bytes_before;
    for round in 0..2 {
        // A dump preserves active WAL addresses. Relocation is a separate pass.
        assert_eq!(engine.materialize_oldest_resident_blocks(RECLAIM_DUMP_SHARD, 0), if round == 0 { 32 } else { 0 });
        let report = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            max_dump_buckets_per_round: 0,
            ..StorageManagerCycleRequest::default()
        });
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert!(report.plan.reclaim_candidates.is_empty());
        assert!(report.stages.iter().all(|stage| stage.rewritten_block_refs == 0));
        assert_eq!(engine.wal_resident_block_count(RECLAIM_DUMP_SHARD), 0);
        let materialised = report.stages.iter()
            .map(|stage| stage.wal_resident_blocks_materialised).max().unwrap();
        assert_eq!(materialised, 0);
        if round == 0 {
            assert_eq!(engine.block_store.stats().bytes_written, bytes_before * 2);
            durable_bytes = engine.block_store.stats().bytes_written;
        } else {
            assert_eq!(engine.block_store.stats().bytes_written, durable_bytes);
        }
    }
    drop(engine);
    let restored = reclaim_dump_engine(dir.path(), "no-copy");
    restored.load_shard(RECLAIM_DUMP_SHARD);
    check(&restored);
}

#[test]
fn anonymous_async_blocks_have_real_storage_addresses() {
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "anonymous");
    let value = b"anonymous block";
    let address = append_value(&engine.cache.for_shard(1), &engine.block_store, RECLAIM_DUMP_SHARD,
        value, None, None, Some(0), true).unwrap();
    assert!(!crate::wal_record::is_wal_resident(address.block_slab_id()));
    engine.cache.invalidate_shard(RECLAIM_DUMP_SHARD).unwrap();
    assert_eq!(engine.block_store.read(&address).unwrap(), value);
}

#[test]
fn manifest_install_keeps_index_only_state_without_the_source_wal() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("shared-blocks");
    let source = TemporalEngine::with_local_dirs(
        1 << 20, dir.path().join("source-cache"), &blocks, dir.path().join("source-index"),
    );
    source.load_shard(RECLAIM_DUMP_SHARD);
    for command in [
        Command::StringSet { key: "anchor".to_string(), value: b"anchor-value".to_vec() },
        Command::SeenCheck { key: "seen-only".to_string(), member: b"member".to_vec(), window_ms: 600_000 },
        Command::BucketTake { key: "quota-only".to_string(), tokens: 2.0, capacity: 2.0, refill_per_sec: 0.0 },
        Command::CommonExpire { key: "seen-only".to_string(), ttl_ms: 600_000 },
    ] {
        let result = source.execute(ExecuteRequest { shard_id: RECLAIM_DUMP_SHARD, command });
        assert!(result.status.ok, "source write: {:?}", result.status);
    }
    let peek = Command::BucketPeek {
        key: "quota-only".to_string(), tokens: 1.0, capacity: 2.0, refill_per_sec: 0.0,
    };
    let expected_quota = source.execute(ExecuteRequest {
        shard_id: RECLAIM_DUMP_SHARD, command: peek.clone(),
    });
    assert!(expected_quota.status.ok);
    match &expected_quota.response {
        CommandResponse::Members { members } => {
            assert_eq!(members.first().map(Vec::as_slice), Some(b"0".as_slice()),
                "the source quota must be exhausted, not a fresh full bucket");
        }
        other => panic!("unexpected quota response: {other:?}"),
    }
    let expected_deadline = source.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        state.unwrap().expires_at_ms().get("seen-only").copied().expect("the seen set has a deadline")
    });
    source.flush_shard_index(RECLAIM_DUMP_SHARD);
    let selected = source.bucket_storage_summaries(RECLAIM_DUMP_SHARD)[0].routing_bucket;
    let manifest = source.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, [selected]).unwrap();
    assert_eq!(manifest.bucket_ids, vec![selected]);
    assert!(manifest.wal_sequence > 0);

    let target_indexes = dir.path().join("target-index");
    let target = TemporalEngine::with_local_dirs(
        1 << 20, dir.path().join("target-cache"), dir.path().join("target-blocks"), &target_indexes,
    );
    source.transfer_fixture_slabs_to(&target);
    target.load_shard(RECLAIM_DUMP_SHARD);
    assert_eq!(target.write_ahead_log_store().stats(RECLAIM_DUMP_SHARD).last_sequence, 0);
    target.install_bucket_dump_manifest(&manifest).unwrap();
    let check = |engine: &TemporalEngine| {
        let seen = engine.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            command: Command::SeenCard { key: "seen-only".to_string() },
        });
        assert!(seen.status.ok);
        assert_eq!(seen.response, CommandResponse::Integer { value: 1 });
        let quota = engine.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD, command: peek.clone(),
        });
        assert!(quota.status.ok);
        assert_eq!(quota.response, expected_quota.response);
        assert_eq!(engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
            state.unwrap().expires_at_ms().get("seen-only").copied()
        }), Some(expected_deadline));
        assert_eq!(engine.write_ahead_log_store().stats(RECLAIM_DUMP_SHARD).last_sequence, 0);
    };
    check(&target);
    drop(target);
    let restarted = TemporalEngine::with_local_dirs(
        1 << 20, dir.path().join("restart-cache"), dir.path().join("target-blocks"), &target_indexes,
    );
    restarted.load_shard(RECLAIM_DUMP_SHARD);
    check(&restarted);
}

#[test]
fn object_runtime_report_builds_one_identity_map_for_all_buckets() {
    let dir = tempfile::tempdir().unwrap();
    for count in [32, 128] {
        let engine = reclaim_dump_engine(dir.path(), &format!("identity-{count}"));
        engine.load_shard(RECLAIM_DUMP_SHARD);
        write_one_at_a_time(&engine, &reclaim_dump_keys(count));
        engine.shards.with_state(RECLAIM_DUMP_SHARD, |shard_view| {
            let shard = shard_view.unwrap();
            assert!(shard.bucket_index.bucket_map.len() > 16);
            let (report, builds) = crate::engine::state::measure_block_identity_builds_for_test(|| {
                crate::engine::object_manager::runtime_report(shard)
            });
            assert_eq!(report.live_object_count, count);
            assert_eq!(report.live_block_ref_count, count);
            assert_eq!(builds, 1, "{count} objects must share one identity map");
        })
    }
}

#[test]
fn physical_index_report_identity_builds_do_not_scale_with_buckets() {
    let dir = tempfile::tempdir().unwrap();
    for count in [32, 128] {
        let engine = reclaim_dump_engine(dir.path(), &format!("physical-{count}"));
        engine.load_shard(RECLAIM_DUMP_SHARD);
        write_one_at_a_time(&engine, &reclaim_dump_keys(count));
        engine.shards.with_state(RECLAIM_DUMP_SHARD, |shard_view| {
            let shard = shard_view.unwrap();
            assert!(shard.bucket_index.bucket_map.len() > 16);
            let (report, builds) = crate::engine::state::measure_block_identity_builds_for_test(|| {
                crate::engine::storage_reporting::storage_physical_index_report(
                    RECLAIM_DUMP_SHARD, shard, Vec::new(),
                )
            });
            assert_eq!(report.block_index_count, count);
            assert_eq!(report.bucket_count, shard.bucket_index.bucket_map.len());
            assert_eq!(report.missing_object_id_count, 0);
            assert!(builds <= 2, "{count} objects required {builds} identity builds");
        })
    }
}

#[test]
fn compacted_hash_elements_release_their_wal_positions_before_restart() {
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "retire");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        config: Config { version: 2, async_storage: true, ..Config::default() },
    }).ok);
    for index in 0..16 {
        assert!(engine.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            command: Command::HashSet {
                key: "many-fields".to_string(),
                field: format!("field-{index}"),
                value: vec![index as u8; 64],
            },
        }).status.ok);
    }
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), 16);
    assert_eq!(engine.wal_resident_block_count(RECLAIM_DUMP_SHARD), 16);
    engine.compact_shard_blocks(RECLAIM_DUMP_SHARD).unwrap();
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), 0);
    assert_eq!(engine.wal_resident_block_count(RECLAIM_DUMP_SHARD), 0);
    engine.flush_shard_index(RECLAIM_DUMP_SHARD);
    drop(engine);
    let restarted = reclaim_dump_engine(dir.path(), "retire");
    restarted.load_shard(RECLAIM_DUMP_SHARD);
    assert_eq!(restarted.wal_resident_block_count(RECLAIM_DUMP_SHARD), 0);
    for index in 0..16 {
        let response = restarted.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            command: Command::HashGet {
                key: "many-fields".to_string(), field: format!("field-{index}"),
            },
        });
        assert!(response.status.ok);
        assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![index as u8; 64]) });
    }
}

#[test]
/// Was `a_hash_dump_keeps_wal_blocks_needed_by_restore`: a dump used to leave log-carried hash
/// fields in their log records and hold the floor for them. The dump now moves every log-resident
/// block of its buckets into a slab first, so nothing is held, and the restore reads the blocks.
fn a_hash_dump_moves_its_log_resident_fields_and_restores_from_blocks() {
    const KEYS: usize = 48;
    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    let indexes = dir.path().join("indexes");
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache-a"),
        &blocks,
        &indexes,
    );
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine
        .set_config(SetConfigRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            config: Config {
                version: 2,
                async_storage: true,
                ..Config::default()
            },
        })
        .ok);
    for index in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            command: Command::HashSet {
                key: format!("hash-{index:04}"),
                field: "f".to_string(),
                value: format!("value-{index:04}").into_bytes(),
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), KEYS);
    let report = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        max_dump_buckets_per_round: 0,
        enable_prepare: false,
        enable_evict: false,
        enable_expire: false,
        enable_block_reclaim: true,
        enable_block_compaction: false,
        enable_index_gc: false,
        ..StorageManagerCycleRequest::default()
    });
    assert!(report.lifecycle_report.as_ref().and_then(|stage| stage.dump_manifest.as_ref()).is_some());
    // The dump moved every field out of the log, so no registration and no floor remain.
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), 0,
        "reclaim report: {:?}", report.wal_reclaim_report);
    assert_eq!(engine.wal_store().block_retention_floor(RECLAIM_DUMP_SHARD), None,
        "reclaim report: {:?}", report.wal_reclaim_report);
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: RECLAIM_DUMP_SHARD,
                command: Command::HashGet {
                    key: "hash-0000".to_string(),
                    field: "f".to_string(),
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"value-0000".to_vec()),
        },
        "the live shard lost its first hash before restart"
    );
    drop(engine);

    let restarted = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache-b"),
        &blocks,
        &indexes,
    );
    let load = restarted.load_shard_with(LoadShardRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 0,
        end_routing_bucket: u32::MAX,
        readonly: false,
        table_name: String::new(),
    });
    assert!(load.status.ok, "restart refused: {:?}", load.status);
    for index in 0..KEYS {
        assert_eq!(
            restarted
                .execute(ExecuteRequest {
                    shard_id: RECLAIM_DUMP_SHARD,
                    command: Command::HashGet {
                        key: format!("hash-{index:04}"),
                        field: "f".to_string(),
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(format!("value-{index:04}").into_bytes()),
            },
            "hash-{index:04} was lost after reclaim and restart"
        );
    }
}

#[test]
fn a_live_only_string_dump_materializes_before_capturing_the_index() {
    let dir = tempfile::tempdir().unwrap();
    let keys = reclaim_dump_keys(64);
    for batch in [1, 8] {
        let name = format!("live-only-{batch}");
        let engine = reclaim_dump_engine(dir.path(), &name);
        engine.load_shard(RECLAIM_DUMP_SHARD);
        assert!(
            engine
                .set_config(SetConfigRequest {
                    shard_id: RECLAIM_DUMP_SHARD,
                    config: Config {
                        version: 2,
                        async_storage: true,
                        ..Config::default()
                    },
                })
                .ok
        );
        write_as_batches(&engine, &keys, batch);
        assert_eq!(
            engine.registration_count_for_test(RECLAIM_DUMP_SHARD),
            keys.len()
        );
        let records_before = wal_record_count(&engine);
        assert!(
            !crate::engine::block_in_wal::registered_record_span_has_holes(
                &engine.block_store,
                RECLAIM_DUMP_SHARD,
                &engine.wal_store,
            )
        );
        assert_eq!(records_before, keys.len() / batch);
        let block_bytes_before = engine.block_store.stats().bytes_written;
        // A dump preserves active WAL addresses. Relocation is a separate pass.
        assert_eq!(engine.materialize_oldest_resident_blocks(RECLAIM_DUMP_SHARD, 0), keys.len());
        let report = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            max_dump_buckets_per_round: 0,
            enable_prepare: false,
            enable_evict: false,
            enable_expire: false,
            enable_block_reclaim: false,
            enable_block_compaction: false,
            enable_index_gc: false,
            ..StorageManagerCycleRequest::default()
        });
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert!(report
            .lifecycle_report
            .as_ref()
            .and_then(|stage| stage.dump_manifest.as_ref())
            .is_some());
        assert_eq!(
            report
                .stages
                .iter()
                .map(|stage| stage.wal_resident_blocks_materialised)
                .max(),
            Some(0)
        );
        assert!(engine.block_store.stats().bytes_written > block_bytes_before);
        assert_eq!(wal_record_count(&engine), records_before, "dump-only work must retain the log");
        assert!(!report.wal_reclaim_report.as_ref().unwrap().applied);
        assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), 0);
        assert!(engine.storage_wal_reclaim_plan(RECLAIM_DUMP_SHARD, [], [])
            .missing_bucket_generations.is_empty());
        drop(engine);
        let restored = TemporalEngine::with_local_dirs(
            1 << 20,
            dir.path().join(format!("restart-{batch}")),
            dir.path().join(format!("{name}-blocks")),
            dir.path().join(format!("{name}-indexes")),
        );
        restored.load_shard(RECLAIM_DUMP_SHARD);
        for key in &keys {
            assert_eq!(
                restored
                    .execute(ExecuteRequest {
                        shard_id: RECLAIM_DUMP_SHARD,
                        command: Command::StringGet { key: key.clone() },
                    })
                    .response,
                CommandResponse::Bytes {
                    value: Some(vec![118; 64]),
                }
            );
        }
    }
}

fn fresh_string_dump_case(periodic: bool, cap: usize, dry_run: bool) {
    const KEYS: usize = 48;
    let dir = tempfile::tempdir().unwrap();
    let engine = reclaim_dump_engine(dir.path(), "fresh");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(
        engine
            .set_config(SetConfigRequest {
                shard_id: RECLAIM_DUMP_SHARD,
                config: Config {
                    version: 2,
                    async_storage: true,
                    ..Config::default()
                },
            })
            .ok
    );
    for start in (0..KEYS).step_by(8) {
        assert!(
            engine
                .batch_execute(crate::types::BatchExecuteRequest {
                    shard_id: RECLAIM_DUMP_SHARD,
                    commands: (start..start + 8)
                        .map(|index| Command::StringSet {
                            key: format!("fresh-{index:04}"),
                            value: format!("payload-{index:04}").into_bytes(),
                        })
                        .collect(),
                })
                .status
                .ok
        );
    }
    assert_eq!(engine.wal_resident_block_count(RECLAIM_DUMP_SHARD), KEYS);
    assert!(
        !crate::engine::block_in_wal::registered_record_span_has_holes(
            &engine.block_store,
            RECLAIM_DUMP_SHARD,
            &engine.wal_store,
        )
    );
    let before_bytes = engine.block_store.stats().bytes_written;
    let before_records = wal_record_count(&engine);
    let expected = if dry_run {
        0
    } else if cap == 0 {
        KEYS
    } else {
        cap.min(KEYS)
    };
    if !dry_run {
        assert_eq!(engine.materialize_periodic_resident_blocks(RECLAIM_DUMP_SHARD, cap), expected);
    }
    if periodic {
        assert!(!dry_run);
        let runtime = crate::data_node::DataNodeRuntime::new_without_workers_with_options(
            engine.clone(),
            crate::data_node::DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 8,
                max_background_queue_depth: 8,
            },
        );
        runtime.run_storage_manager_once(
            RECLAIM_DUMP_SHARD,
            crate::data_node::StorageManagerOptions {
                min_undumped_wal_records: 0,
                min_undumped_wal_bytes: 0,
                max_dump_buckets_per_round: cap,
                enable_prepare: false,
                enable_evict: false,
                enable_expire: false,
                enable_block_gc: false,
                enable_block_compaction: false,
                enable_index_gc: false,
                enable_metrics_reap: false,
                ..crate::data_node::StorageManagerOptions::default()
            },
        );
    } else {
        let report = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            min_undumped_wal_records: 0,
            min_undumped_wal_bytes: 0,
            max_dump_buckets_per_round: cap,
            enable_prepare: false,
            enable_evict: false,
            enable_expire: false,
            enable_block_reclaim: false,
            enable_block_compaction: false,
            enable_index_gc: false,
            dry_run,
            ..StorageManagerCycleRequest::default()
        });
        assert!(report.errors.is_empty(), "{:?}", report.errors);
    }
    let resident = engine.wal_resident_block_count(RECLAIM_DUMP_SHARD);
    assert_eq!(KEYS - resident, expected, "a dump must not move additional live values");
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), resident);
    if dry_run {
        assert_eq!(engine.block_store.stats().bytes_written, before_bytes);
        assert_eq!(wal_record_count(&engine), before_records);
    } else {
        assert!(engine.block_store.stats().bytes_written > before_bytes);
        if cap == 0 {
            let plan = engine.storage_wal_reclaim_plan(RECLAIM_DUMP_SHARD, Vec::new(), Vec::new());
            assert!(plan.missing_bucket_generations.is_empty(), "{plan:?}");
            assert!(plan.safe_to_reclaim, "{plan:?}");
            assert_eq!(wal_record_count(&engine), before_records,
                "page collection is disabled in this dump-only fixture");
        }
    }
    // No explicit index flush: the maintenance dump itself must be restartable.
    drop(engine);
    let restored = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("fresh-restart-cache"),
        dir.path().join("fresh-blocks"),
        dir.path().join("fresh-indexes"),
    );
    restored.load_shard(RECLAIM_DUMP_SHARD);
    for index in 0..KEYS {
        let response = restored.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            command: Command::StringGet {
                key: format!("fresh-{index:04}"),
            },
        });
        assert!(response.status.ok, "{:?}", response.status);
        assert_eq!(
            response.response,
            CommandResponse::Bytes {
                value: Some(format!("payload-{index:04}").into_bytes()),
            }
        );
    }
}

#[test]
fn fresh_string_dump_progress_is_bounded_in_both_entry_points() {
    for periodic in [false, true] {
        for cap in [3, 0] {
            fresh_string_dump_case(periodic, cap, false);
        }
    }
}

#[test]
fn fresh_string_dump_dry_run_does_not_relocate_or_reclaim() {
    fresh_string_dump_case(false, 0, true);
}

#[test]
fn an_async_string_dump_reclaims_without_losing_restore() {
    const KEYS: usize = 24;
    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    let indexes = dir.path().join("indexes");
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache-a"),
        &blocks,
        &indexes,
    );
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine
        .set_config(SetConfigRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            config: Config {
                version: 2,
                async_storage: true,
                ..Config::default()
            },
        })
        .ok);
    for index in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            command: Command::StringSet {
                key: format!("string-{index:04}"),
                value: format!("value-{index:04}").into_bytes(),
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    // Supersede a record inside the live span so relocation can recover stale WAL space.
    for value in [b"temporary".to_vec(), format!("value-{:04}", KEYS / 2).into_bytes()] {
        assert!(engine.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            command: Command::StringSet { key: format!("string-{:04}", KEYS / 2), value },
        }).status.ok);
    }
    // A dump preserves active WAL addresses. Relocation is a separate pass.
    assert_eq!(engine.materialize_oldest_resident_blocks(RECLAIM_DUMP_SHARD, 0), KEYS);
    let report = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        max_dump_buckets_per_round: 0,
        enable_prepare: false,
        enable_evict: false,
        enable_expire: false,
        enable_block_reclaim: true,
        enable_block_compaction: false,
        enable_index_gc: false,
        ..StorageManagerCycleRequest::default()
    });
    assert!(report.lifecycle_report.as_ref().and_then(|stage| stage.dump_manifest.as_ref()).is_some());
    assert!(report.stages.iter().all(|stage| stage.wal_resident_blocks_materialised == 0));
    assert!(
        report
            .wal_reclaim_report
            .as_ref()
            .is_some_and(|stage| stage.wal_records_removed > 0),
        "reclaim report: {:?}",
        report.wal_reclaim_report
    );
    drop(engine);

    let restarted = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache-b"),
        &blocks,
        &indexes,
    );
    restarted.load_shard(RECLAIM_DUMP_SHARD);
    for index in 0..KEYS {
        assert_eq!(
            restarted
                .execute(ExecuteRequest {
                    shard_id: RECLAIM_DUMP_SHARD,
                    command: Command::StringGet {
                        key: format!("string-{index:04}"),
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(format!("value-{index:04}").into_bytes()),
            },
            "string-{index:04} was lost after reclaim and restart"
        );
    }
}

#[test]
fn container_blocks_remain_readable_after_dump_and_restart() {
    const KEYS: usize = 12;
    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    let indexes = dir.path().join("indexes");
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache-a"),
        &blocks,
        &indexes,
    );
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine
        .set_config(SetConfigRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            config: Config {
                version: 2,
                async_storage: true,
                ..Config::default()
            },
        })
        .ok);
    for index in 0..KEYS {
        let member = format!("member-{index:04}").into_bytes();
        for command in [
            Command::SetAdd {
                key: format!("set-{index:04}"),
                member: member.clone(),
            },
            Command::ListPush {
                key: format!("list-{index:04}"),
                member: member.clone(),
                left: false,
            },
            Command::ZSetAdd {
                key: format!("zset-{index:04}"),
                member: member.clone(),
                score: index as f64,
            },
        ] {
            let response = engine.execute(ExecuteRequest {
                shard_id: RECLAIM_DUMP_SHARD,
                command,
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
    }
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), KEYS * 3);
    let report = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        max_dump_buckets_per_round: 0,
        enable_prepare: false,
        enable_evict: false,
        enable_expire: false,
        enable_block_reclaim: true,
        enable_block_compaction: false,
        enable_index_gc: false,
        ..StorageManagerCycleRequest::default()
    });
    assert!(report.lifecycle_report.as_ref().and_then(|stage| stage.dump_manifest.as_ref()).is_some());
    // The dump moved every container element out of the log: nothing registered, no floor held.
    // The restart below reads them from their blocks.
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), 0);
    assert_eq!(engine.wal_store().block_retention_floor(RECLAIM_DUMP_SHARD), None);
    drop(engine);

    let restarted = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache-b"),
        &blocks,
        &indexes,
    );
    restarted.load_shard(RECLAIM_DUMP_SHARD);
    for index in 0..KEYS {
        let member = format!("member-{index:04}").into_bytes();
        for (command, expected) in [
            (
                Command::SetMembers {
                    key: format!("set-{index:04}"),
                },
                CommandResponse::Members {
                    members: vec![member.clone()],
                },
            ),
            (
                Command::ListRange {
                    key: format!("list-{index:04}"),
                    start: 0,
                    stop: -1,
                },
                CommandResponse::Members {
                    members: vec![member.clone()],
                },
            ),
            (
                Command::ZSetScore {
                    key: format!("zset-{index:04}"),
                    member,
                },
                CommandResponse::Bytes {
                    value: Some(index.to_string().into_bytes()),
                },
            ),
        ] {
            let got = restarted
                .execute(ExecuteRequest {
                    shard_id: RECLAIM_DUMP_SHARD,
                    command,
                })
                .response;
            assert_eq!(got, expected, "container {index} changed after restart");
        }
    }
}

#[test]
fn a_container_tombstone_retains_its_wal_record_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    let indexes = dir.path().join("indexes");
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache-a"),
        &blocks,
        &indexes,
    );
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine
        .set_config(SetConfigRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            config: Config {
                version: 2,
                async_storage: true,
                ..Config::default()
            },
        })
        .ok);
    for command in [
        Command::SetAdd {
            key: "removed-set".to_string(),
            member: b"former-member".to_vec(),
        },
        Command::SetRemove {
            key: "removed-set".to_string(),
            member: b"former-member".to_vec(),
        },
    ] {
        let response = engine.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            command,
        });
        assert!(response.status.ok, "write failed: {:?}", response.status);
    }
    for (key, member) in [("live-set", b"survivor-a".as_slice()), ("other-set", b"survivor-b".as_slice())] {
        assert!(engine.execute(ExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            command: Command::SetAdd { key: key.into(), member: member.to_vec() },
        }).status.ok);
    }
    let object_id = stable_block_object_id(RECLAIM_DUMP_SHARD, "set", "removed-set");
    let element_name = crate::engine::execute_on_shard::set_element_name(b"former-member");
    let folded = block_in_wal::wal_resident_key(object_id, Some(&element_name));
    let tombstone_address = |engine: &TemporalEngine| {
        engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
            let entries = collect_live_block_entries(state.unwrap());
            let matching: Vec<_> = entries.iter().filter(|entry| {
                entry.kind.as_str() == "set" && entry.object_key.as_ref() == "removed-set" && entry.deleted
            }).collect();
            assert_eq!(matching.len(), 1, "the actual removed member must retain one indexed tombstone");
            matching[0].address.clone()
        })
    };
    let address = tombstone_address(&engine);
    assert!(crate::wal_record::is_wal_resident(address.block_slab_id()));
    let placement = engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        *state.unwrap().wal_resident_blocks.get(&folded).expect("tombstone WAL locator")
    });
    assert_eq!(placement.sequence, 2);
    let assert_tombstone_frame = |engine: &TemporalEngine| {
        let frame = engine.wal_store().read_frame_at_log_id(RECLAIM_DUMP_SHARD, placement.log_id)
            .expect("read exact tombstone record").expect("WAL2 must remain physically readable");
        let record = crate::wal::decode_wal_line(&frame).expect("decode exact tombstone record");
        assert_eq!(record.sequence, 2);
        assert!(record.outcomes.iter().any(|item| {
            item.kind == "set" && item.object_id == object_id && item.deleted
                && item.resolved_address().as_ref() == Some(&address)
        }), "WAL2 must attest the indexed tombstone's identity and address");
        let blocks: Vec<_> = record.staged_blocks.iter().filter(|block| {
            block.object_id == object_id && block.element_name.as_deref() == Some(element_name.as_str())
        }).collect();
        assert_eq!(blocks.len(), 1);
        assert_eq!(container_blocks::select_container_element(&blocks[0].bytes, &element_name),
            container_blocks::ContainerElementRead::Removed);
        match container_blocks::decode_container_block(&blocks[0].bytes) {
            container_blocks::ContainerBlockDecode::Framed { items, .. } => {
                assert_eq!(items.len(), 1);
                assert!(items[0].deleted);
            }
            other => panic!("tombstone must be a framed removal: {other:?}"),
        }
        blocks[0].bytes.clone()
    };
    let assert_wal_tombstone = |engine: &TemporalEngine, phase: &str| {
        eprintln!("checking virtual tombstone: {phase}");
        assert_eq!(tombstone_address(engine), address);
        assert_eq!(engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
            state.unwrap().wal_resident_blocks.get(&folded).copied()
        }), Some(placement));
        assert_eq!(block_in_wal::min_registered_sequence(
            &engine.block_store, RECLAIM_DUMP_SHARD, &engine.wal_store,
        ), Some(2));
        let bytes = assert_tombstone_frame(engine);
        assert_eq!(block_in_wal::read_block_at(&engine.block_store, RECLAIM_DUMP_SHARD,
            object_id, Some(&element_name), &address), Some(bytes));
    };
    let assert_recorded_tombstone = |engine: &TemporalEngine| {
        let mut recorded = 0;
        engine.index_log_store.for_each_bucket_dump_record(RECLAIM_DUMP_SHARD, |record| {
            for item in &record.items {
                if item.model_id == "set" && item.object_key.as_ref() == "removed-set" && item.deleted {
                    assert_eq!(item.entry.as_ref(), Some(&address));
                    assert_eq!(item.object_id, object_id);
                    assert_eq!(record.dumped_wal_sequence, 4);
                    assert_eq!(record.applied_wal_sequence, None);
                    assert!(record.key_states.iter().any(|state| state["key"] == "removed-set"));
                    recorded += 1;
                }
            }
        }).unwrap();
        assert_eq!(recorded, 1, "the actual durable bucket record must carry the exact deletion");
        assert_tombstone_frame(engine);
    };
    let assert_contents = |engine: &TemporalEngine| {
        for (key, members) in [
            ("removed-set", Vec::new()),
            ("live-set", vec![b"survivor-a".to_vec()]),
            ("other-set", vec![b"survivor-b".to_vec()]),
        ] {
            let result = engine.execute(ExecuteRequest {
                shard_id: RECLAIM_DUMP_SHARD, command: Command::SetMembers { key: key.into() },
            });
            assert!(result.status.ok, "read {key}: {:?}", result.status);
            assert_eq!(result.response, CommandResponse::Members { members }, "{key}");
        }
    };
    assert_wal_tombstone(&engine, "after the accepted removal");
    assert_contents(&engine);
    // The installed GC floor is not the registration query. With no durable predecessor,
    // normal reclaim must refuse rather than invent a frontier for the fixture.
    assert_eq!(engine.wal_store().block_retention_floor(RECLAIM_DUMP_SHARD), None);
    let before_coverage = engine.storage_wal_reclaim_plan(RECLAIM_DUMP_SHARD, [], []);
    assert!(!before_coverage.safe_to_reclaim, "{before_coverage:?}");
    let refused = engine.apply_storage_wal_reclaim(before_coverage);
    assert!(!refused.applied);
    assert_wal_tombstone(&engine, "after refused uncovered reclaim");
    assert_eq!(engine.wal_store().block_retention_floor(RECLAIM_DUMP_SHARD), None);

    // This is a local WAL-backed recovery checkpoint, not a portable slab-only image.
    // Direct capture does not run the String-only materializer.
    let manifest = engine.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, []).unwrap();
    // The dump no longer writes a manifest file, so the checkpoint is read from the manifest the
    // call returned, not listed back from a durable path.
    let persisted = manifest.clone();
    assert!(!persisted.checksum.is_empty());
    assert_eq!(bucket_dump_io::bucket_dump_manifest_checksum(&persisted).unwrap(), persisted.checksum);
    let image = installable_image(&persisted).unwrap();
    assert_eq!(sha256_hex_bytes(image), persisted.index_sha256);
    let snapshot = decode_index_bytes(image).unwrap();
    assert_eq!(snapshot.wal_resident_blocks.get(&folded), Some(&placement));
    assert!(collect_live_block_entries(&snapshot).iter().any(|entry| {
        entry.kind.as_str() == "set" && entry.object_key.as_ref() == "removed-set"
            && entry.deleted && entry.address == address
    }));
    assert_eq!(storage_lifecycle_methods::wal_floor_of_index_image(&snapshot), Some(2));
    assert_eq!(snapshot.applied_wal_sequence, Some(manifest.wal_sequence));
    assert_eq!(manifest.wal_sequence, 4);
    // An exported capture is not durable Dump coverage. Leave the pending work intact;
    // this first restart must recover the deletion from its original WAL record.
    assert_wal_tombstone(&engine, "after export without dirty clear");
    drop(engine);

    let restarted = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024, dir.path().join("cache-b"), &blocks, &indexes,
    );
    let load = restarted.load_shard_with(LoadShardRequest {
        shard_id: RECLAIM_DUMP_SHARD, load_version: 0, local_node_id: None,
        shard_uri: String::new(), start_routing_bucket: 0, end_routing_bucket: u32::MAX,
        readonly: false, table_name: String::new(),
    });
    assert!(load.status.ok, "checkpoint reopen: {:?}", load.status);
    // Before any completing Dump, recovery must retain the original virtual tombstone.
    let declined_before = crate::engine::execute_on_shard::set_listings_declined_without_map_row();
    assert_wal_tombstone(&restarted, "after WAL-only restart");
    assert_contents(&restarted);
    let uncovered = restarted.storage_wal_reclaim_plan(RECLAIM_DUMP_SHARD, [], []);
    assert!(!uncovered.safe_to_reclaim, "an export must not authorize reclaim after restart: {uncovered:?}");
    assert!(!restarted.apply_storage_wal_reclaim(uncovered).applied);
    assert_wal_tombstone(&restarted, "after refused uncovered reclaim on restart");
    assert_eq!(bucket_record_count(&restarted), 0);
    let completed = dump_and_record(&restarted);
    assert_eq!(completed.wal_sequence, 4);
    assert!(completed.index_bytes.is_empty(), "a completing Dump records buckets, not an exported base");
    assert!(recorded_frontier(&restarted) > 0 && recorded_frontier(&restarted) < placement.sequence);
    assert_recorded_tombstone(&restarted);
    assert_wal_tombstone(&restarted, "after completing Dump");
    let plan = restarted.storage_wal_reclaim_plan(RECLAIM_DUMP_SHARD, [], []);
    assert!(plan.safe_to_reclaim, "{plan:?}");
    let reclaimed = restarted.apply_storage_wal_reclaim(plan);
    assert!(reclaimed.applied, "{reclaimed:?}");
    assert!(reclaimed.wal_records_removed > 0, "the superseded SetAdd must actually be reclaimed: {reclaimed:?}");
    assert_eq!(restarted.wal_store().block_retention_floor(RECLAIM_DUMP_SHARD), Some(2));
    assert_wal_tombstone(&restarted, "after productive reclaim");
    assert_contents(&restarted);
    let request = StorageManagerCycleRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        max_dump_buckets_per_round: 0,
        enable_prepare: false,
        enable_evict: false,
        enable_expire: false,
        enable_block_reclaim: true,
        enable_block_compaction: false,
        enable_index_gc: false,
        ..StorageManagerCycleRequest::default()
    };
    let cycle = restarted.run_storage_manager_cycle(request);
    let cycle_reclaim = cycle.wal_reclaim_report.as_ref().expect("normal cycle must report its reclaim outcome");
    assert!(cycle_reclaim.applied || (cycle_reclaim.plan.blocker_reasons.len() == 1
        && cycle_reclaim.plan.blocker_reasons[0] == "page_collection_has_no_published_log_work"),
        "{cycle_reclaim:?}");
    assert_eq!(restarted.wal_store().block_retention_floor(RECLAIM_DUMP_SHARD), Some(2));
    assert_wal_tombstone(&restarted, "after the normal maintenance cycle");
    assert_contents(&restarted);
    drop(restarted);
    let reopened = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024, dir.path().join("cache-c"), &blocks, &indexes,
    );
    let load = reopened.load_shard_with(LoadShardRequest {
        shard_id: RECLAIM_DUMP_SHARD, load_version: 0, local_node_id: None,
        shard_uri: String::new(), start_routing_bucket: 0, end_routing_bucket: u32::MAX,
        readonly: false, table_name: String::new(),
    });
    assert!(load.status.ok, "post-reclaim reopen: {:?}", load.status);
    // A deleted Index item removes its entry during recovery. Its durable record and
    // original source frame, rather than a reconstructed live-view entry, remain the proof.
    assert_recorded_tombstone(&reopened);
    assert_contents(&reopened);
    let declined = crate::engine::execute_on_shard::set_listings_declined_without_map_row() - declined_before;
    assert!(declined > 0,
        "no restarted listing of the removed set was counted as a declined fold answered empty");
    let metrics = reopened.prometheus_metrics();
    assert!(metrics.lines().any(|line|
        line.starts_with("temporalstore_set_listing_declined_without_map_row_total ")),
        "the counter is not exported");
}

#[test]
fn a_durable_manifest_reopens_clean_without_losing_models_deletions_or_ttl() {
    durable_manifest_clean_prefix_case(false);
}

#[test]
fn a_durable_manifest_is_cleaned_before_its_real_wal_suffix_is_replayed() {
    durable_manifest_clean_prefix_case(true);
}

fn durable_manifest_clean_prefix_case(with_tail: bool) {
    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    let indexes = dir.path().join("indexes");
    let open = |cache: &str| TemporalEngine::with_local_dirs(
        64 * 1024 * 1024, dir.path().join(cache), &blocks, &indexes,
    );
    let load = |engine: &TemporalEngine| {
        let result = engine.load_shard_with(LoadShardRequest {
            shard_id: RECLAIM_DUMP_SHARD, load_version: 0, local_node_id: None,
            shard_uri: String::new(), start_routing_bucket: 0, end_routing_bucket: u32::MAX,
            readonly: false, table_name: String::new(),
        });
        assert!(result.status.ok, "{:?}", result.status);
    };
    let write = |engine: &TemporalEngine, commands: Vec<Command>| {
        for command in commands {
            let result = engine.execute(ExecuteRequest { shard_id: RECLAIM_DUMP_SHARD, command });
            assert!(result.status.ok, "{:?}", result.status);
        }
    };
    let read = |engine: &TemporalEngine| {
        [
            Command::StringGet { key: "image-string".into() },
            Command::StringGet { key: "image-deleted".into() },
            Command::HashGet { key: "image-hash".into(), field: "field".into() },
            Command::HashGet { key: "image-hash".into(), field: "tail".into() },
            Command::SetMembers { key: "image-set".into() },
            Command::SetMembers { key: "image-removed".into() },
            Command::ListRange { key: "image-list".into(), start: 0, stop: -1 },
            Command::ZSetScore { key: "image-zset".into(), member: b"member".to_vec() },
            Command::FeatureQuery { key: "image-feature".into(), start_ms: 0, end_ms: 10, count: Some(16) },
            Command::ControlStateFamilyQuery { family: crate::types::ControlStateFamily::Counter,
                key: "image-control".into(), start_ms: 0, end_ms: 10, aggregator: "sum".into() },
        ].into_iter().map(|command| {
            let result = engine.execute(ExecuteRequest { shard_id: RECLAIM_DUMP_SHARD, command });
            assert!(result.status.ok, "{:?}", result.status);
            result.response
        }).collect::<Vec<_>>()
    };
    let engine = open("prefix-cache");
    load(&engine);
    assert!(engine.set_config(SetConfigRequest { shard_id: RECLAIM_DUMP_SHARD,
        config: Config { version: 2, async_storage: true, ..Config::default() },
    }).ok);
    write(&engine, vec![
        Command::StringSet { key: "image-string".into(), value: b"prefix".to_vec() },
        Command::CommonExpire { key: "image-string".into(), ttl_ms: 3_600_000 },
        Command::StringSet { key: "image-deleted".into(), value: b"gone".to_vec() },
        Command::CommonDelete { key: "image-deleted".into() },
        Command::HashSet { key: "image-hash".into(), field: "field".into(), value: b"value".to_vec() },
        Command::SetAdd { key: "image-set".into(), member: b"member".to_vec() },
        Command::SetAdd { key: "image-removed".into(), member: b"gone".to_vec() },
        Command::SetRemove { key: "image-removed".into(), member: b"gone".to_vec() },
        Command::ListPush { key: "image-list".into(), member: b"item".to_vec(), left: false },
        Command::ZSetAdd { key: "image-zset".into(), member: b"member".to_vec(), score: 7.0 },
        Command::FeatureAppend { key: "image-feature".into(),
            points: vec![crate::types::FeaturePoint { timestamp_ms: 1, value: b"point".to_vec() }] },
        Command::ControlStateSet { family: crate::types::ControlStateFamily::Counter,
            key: "image-control".into(), timestamp_ms: 1, amount: 9 },
    ]);
    let prefix = read(&engine);
    assert_eq!(prefix[0], CommandResponse::Bytes { value: Some(b"prefix".to_vec()) });
    assert_eq!(prefix[1], CommandResponse::Bytes { value: None });
    assert_eq!(prefix[5], CommandResponse::Members { members: Vec::new() });
    let string_bucket = engine.routing_bucket_for_key(RECLAIM_DUMP_SHARD, "image-string");
    // CONTROL: the prefix left work undumped, and no frontier was recorded before the dump.
    assert!(engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| !state.unwrap().dirty_objects.is_empty()));
    assert_eq!(recorded_frontier(&engine), 0, "CONTROL: a frontier was recorded before any dump");
    // A completing dump: it appends the bucket records and records the frontier a reopen starts from.
    let manifest = dump_and_record(&engine);
    assert!(bucket_record_count(&engine) > 0, "the dump wrote no bucket record");
    let frontier = recorded_frontier(&engine);
    assert!(frontier <= manifest.wal_sequence, "the frontier {frontier} is past the dump's own position");
    // The log-resident locations the served state holds once the dump has retired what it retires:
    // what a reopen has to find again.
    let image_locations = engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        state.unwrap().wal_resident_blocks.clone()
    });
    assert!(!image_locations.is_empty());
    assert!(engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        state.unwrap().bucket_index.bucket_map.values().any(|bucket| !bucket.tombstone_elements.is_empty())
    }));
    if with_tail {
        write(&engine, vec![
            Command::StringSet { key: "image-string".into(), value: b"tail".to_vec() },
            Command::CommonExpire { key: "image-string".into(), ttl_ms: 7_200_000 },
            Command::HashSet { key: "image-hash".into(), field: "tail".into(), value: b"later".to_vec() },
            Command::SetRemove { key: "image-set".into(), member: b"member".to_vec() },
            Command::CommonDelete { key: "image-list".into() },
            Command::FeatureAppend { key: "image-feature".into(),
                points: vec![crate::types::FeaturePoint { timestamp_ms: 2, value: b"later-point".to_vec() }] },
            Command::ControlStateSet { family: crate::types::ControlStateFamily::Counter,
                key: "image-control".into(), timestamp_ms: 2, amount: 4 },
        ]);
    }
    let expected = read(&engine);
    let deadlines = engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        state.unwrap().expires_at_ms().clone()
    });
    assert!(!deadlines.is_empty());
    let last_sequence = engine.wal_store().stats_without_rescan(RECLAIM_DUMP_SHARD).last_sequence;
    assert_eq!(last_sequence > manifest.wal_sequence, with_tail);
    let (records, truncated) = engine.wal_store().scan_decoded(RECLAIM_DUMP_SHARD, 0, u64::MAX, 1 << 20).unwrap();
    assert!(!truncated);
    // THE REPLAY STARTS AT THE RECORDED FRONTIER and notes a claim for every key a record above it
    // names, whether or not a bucket record already holds that record's outcome. A bucket's first
    // claim is therefore its earliest log record above the frontier, which the dump caps below the
    // oldest log-resident value, not necessarily the earliest record after the dump.
    let mut replay_claims = std::collections::BTreeMap::<u32, u64>::new();
    for (_, record) in records.iter().filter(|(_, record)| record.sequence > frontier) {
        assert!(!record.outcomes.is_empty(), "this actual producer must exercise recorded-outcome replay");
        for item in &record.outcomes {
            let id = engine.routing_bucket_for_key(RECLAIM_DUMP_SHARD, &item.object_key);
            replay_claims.entry(id).or_insert(record.sequence);
        }
    }
    assert_eq!(replay_claims.is_empty(), frontier >= last_sequence);
    if with_tail {
        let control_key = control_state_family_key(crate::types::ControlStateFamily::Counter, "image-control");
        for key in ["image-string", "image-hash", "image-set", "image-list", "image-feature", control_key.as_str()] {
            let sequence = replay_claims.get(&engine.routing_bucket_for_key(RECLAIM_DUMP_SHARD, key))
                .expect("every actual tail writer must have a recorded claim");
            assert!(*sequence > frontier && *sequence <= last_sequence);
        }
        let string_records: Vec<u64> = records.iter().map(|(_, record)| record)
            .filter(|record| record.sequence > frontier
                && record.outcomes.iter().any(|item| item.object_key == "image-string"))
            .map(|record| record.sequence).collect();
        assert!(string_records.len() >= 2, "the real String write and TTL update must both be present");
        assert_eq!(replay_claims[&string_bucket], string_records[0]);
        assert!(string_records[0] < *string_records.last().unwrap());
    }
    assert!(!engine.index_path(RECLAIM_DUMP_SHARD).exists(),
        "this fresh async case must reopen from bucket records and the log, not from a base image");
    drop(engine);
    let restored = open("restore-cache");
    load(&restored);
    assert_eq!(read(&restored), expected);
    let image_string_bucket = restored.routing_bucket_for_key(RECLAIM_DUMP_SHARD, "image-string");
    restored.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        let shard = state.unwrap();
        assert_eq!(shard.expires_at_ms(), &deadlines);
        assert_eq!(shard.applied_wal_sequence, Some(last_sequence));
        if with_tail {
            assert!(shard.bucket_index.bucket_map.get(&image_string_bucket).unwrap().dirty(),
                "post-dump dirt must not be cleared after replay");
        }
        for (id, sequence) in &replay_claims {
            let node = shard.bucket_index.bucket_map.get(id).unwrap();
            assert!(node.dirty());
            assert!(shard.dirty_objects.has_bucket(*id));
            assert_eq!(node.first_dirty_wal_sequence, *sequence,
                "replay must preserve the earliest log record above the recorded frontier, including repeated TTL writes");
            assert_eq!(node.first_dirty_index_log_sequence, 0,
                "these async records never produced an IndexLog receipt");
        }
        assert_eq!(shard.dirty_objects.is_empty(), replay_claims.is_empty());
        // Every bucket no replayed record names reopens clean: its dump record is the whole state.
        assert!(shard.bucket_index.bucket_map.iter()
            .filter(|(id, _)| !replay_claims.contains_key(*id))
            .all(|(_, bucket)| {
                !bucket.dirty() && bucket.first_dirty_wal_sequence == 0
                    && bucket.first_dirty_index_log_sequence == 0
                    && bucket.block_index.values().all(|block| !block.dirty())
            }));
        if !with_tail {
            for (folded, placement) in &image_locations {
                assert_eq!(shard.wal_resident_blocks.get(folded), Some(placement),
                    "the reopen lost a log-resident location the dump held");
            }
            // A clean restore may discard already published tombstones. The
            // deletion must survive a second restart after collecting the WAL.
            assert!(shard.strings().get("image-deleted").is_none());

        }
    });
    if !with_tail {
        // The previous process published the frontier, but the new owner
        // has no local generation receipts. Re-establish coverage before GC.
        let cold = restored.storage_wal_reclaim_plan(RECLAIM_DUMP_SHARD, [], []);
        assert_eq!(cold.durable_bucket_generation_frontier_wal_sequence, last_sequence);
        assert!(!cold.safe_to_reclaim && !cold.missing_bucket_generations.is_empty());
        assert_eq!(dump_and_record(&restored).wal_sequence, last_sequence);
        let plan = restored.storage_wal_reclaim_plan(RECLAIM_DUMP_SHARD, [], []);
        assert!(plan.safe_to_reclaim, "{plan:?}");
        let report = restored.apply_storage_wal_reclaim(plan);
        assert!(report.applied, "{report:?}");
        assert_eq!(read(&restored), expected);
    } else {
        restored.shards.with_state_mut(RECLAIM_DUMP_SHARD, |state| {
            let shard = state.unwrap();
            let release = storage_bucket_internals::release_bucket_blocks_preserving_inline_pages(shard, &[image_string_bucket]);
            assert_eq!(release.released_buckets, vec![image_string_bucket]);
            assert!(release.released_blocks > 0);
            assert_eq!(shard.strings().get("image-string").unwrap().record.retained_page_state(), (true, false),
                "real replay dirt must survive; image normalization must not run after replay");
        });
        let cycle = restored.run_storage_manager_cycle(StorageManagerCycleRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            min_undumped_wal_records: 0, min_undumped_wal_bytes: 0,
            max_dump_buckets_per_round: 0,
            enable_prepare: false, enable_evict: false, enable_expire: false,
            enable_block_reclaim: true, enable_block_compaction: false, enable_index_gc: false,
            ..StorageManagerCycleRequest::default()
        });
        let published = cycle.lifecycle_report.as_ref().and_then(|stage| stage.dump_manifest.as_ref())
            .expect("replayed pending work must publish actual durable coverage");
        assert_eq!(published.wal_sequence, last_sequence);
        assert!(cycle.wal_reclaim_report.as_ref().expect("reclaim report").applied, "{cycle:?}");
        assert_eq!(read(&restored), expected);
        restored.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
            assert_eq!(state.unwrap().expires_at_ms(), &deadlines);
        });
    }
    let restored = if with_tail {
        restored
    } else {
        drop(restored);
        let after_reclaim = open("post-reclaim-cache");
        load(&after_reclaim);
        assert_eq!(read(&after_reclaim), expected);
        after_reclaim.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
            assert_eq!(state.unwrap().expires_at_ms(), &deadlines);
        });
        after_reclaim
    };
    // A new live write must earn its claims from its own actual WAL/index append.
    assert!(restored.set_config(SetConfigRequest { shard_id: RECLAIM_DUMP_SHARD,
        config: Config { version: 3, async_storage: false, ..Config::default() },
    }).ok);
    write(&restored, vec![Command::SetAdd { key: "post-reopen-write".into(), member: b"new".to_vec() }]);
    let post_reopen_bucket = restored.routing_bucket_for_key(RECLAIM_DUMP_SHARD, "post-reopen-write");
    restored.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        let node = state.unwrap().bucket_index.bucket_map.get(&post_reopen_bucket).unwrap();
        assert!(node.dirty());
        assert!(node.first_dirty_wal_sequence > manifest.wal_sequence);
        assert!(node.first_dirty_index_log_sequence > 0);
    });
}

#[test]
fn installing_a_durable_image_cleans_its_prefix_before_replaying_current_tail() {
    installing_image_cleans_prefix_before_current_tail(false);
}

#[test]
fn installing_a_wal_backed_image_cleans_its_prefix_before_replaying_current_tail() {
    installing_image_cleans_prefix_before_current_tail(true);
}

fn installing_image_cleans_prefix_before_current_tail(wal_backed: bool) {
    let _placement = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    let indexes = dir.path().join("indexes");
    let open = |cache: &str| TemporalEngine::with_local_dirs(
        64 * 1024 * 1024, dir.path().join(cache), &blocks, &indexes,
    );
    let engine = open("install-cache");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine.set_config(SetConfigRequest { shard_id: RECLAIM_DUMP_SHARD,
        config: Config { version: 2, async_storage: false, ..Config::default() },
    }).ok);
    for command in [
        Command::SetAdd { key: "install-prefix".into(), member: b"kept".to_vec() },
        Command::SetAdd { key: "install-removed".into(), member: b"gone".to_vec() },
        Command::SetRemove { key: "install-removed".into(), member: b"gone".to_vec() },
    ] {
        assert!(engine.execute(ExecuteRequest { shard_id: RECLAIM_DUMP_SHARD, command }).status.ok);
    }
    if wal_backed {
        assert!(engine.set_config(SetConfigRequest { shard_id: RECLAIM_DUMP_SHARD,
            config: Config { version: 3, async_storage: true, ..Config::default() },
        }).ok);
    }
    let request = ExecuteRequest { shard_id: RECLAIM_DUMP_SHARD,
        command: Command::StringSet { key: "install-inline".into(), value: b"kept-inline".to_vec() },
    };
    let stored = if wal_backed { engine.execute(request) } else { engine.execute_durable(request) };
    assert!(stored.status.ok, "{:?}", stored.status);
    if wal_backed {
        engine.write_ahead_log_store().flush(RECLAIM_DUMP_SHARD).unwrap();
    }
    engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        let address = state.unwrap().strings().get("install-inline").unwrap().address();
        assert_eq!(crate::wal_record::is_wal_resident(address.block_slab_id()), wal_backed,
            "each cohort must establish its actual physical or WAL-backed placement");
    });
    let inline_bucket = engine.routing_bucket_for_key(RECLAIM_DUMP_SHARD, "install-inline");
    engine.shards.with_state_mut(RECLAIM_DUMP_SHARD, |state| {
        let shard = state.unwrap();
        let release = storage_bucket_internals::release_bucket_blocks_preserving_inline_pages(shard, &[inline_bucket]);
        assert_eq!(release.released_buckets, vec![inline_bucket]);
        assert_eq!(shard.strings().get("install-inline").unwrap().record.retained_page_state(), (true, false));
    });
    let manifest = engine.create_bucket_dump_manifest(RECLAIM_DUMP_SHARD, []).unwrap();
    assert_eq!(decode_index_bytes(installable_image(&manifest).unwrap()).unwrap()
        .strings().get("install-inline").unwrap().record.retained_page_state(), (true, false));
    engine.validate_bucket_dump_manifest(&manifest).unwrap();
    let expected_lifecycle = if wal_backed { 2 } else { 3 };
    assert_eq!(manifest.version, if wal_backed { 4 } else { 3 });
    assert_eq!(manifest.wal_frames.is_empty(), !wal_backed);
    if !wal_backed {
        assert!(manifest.block_slab_ids.iter().all(|slab| !crate::wal_record::is_wal_resident(*slab)));
    }
    assert_eq!(manifest.object_lifecycle.live_object_ids, expected_lifecycle);
    assert_eq!(manifest.object_lifecycle.live_block_refs, expected_lifecycle);
    let restored = decode_index_bytes(installable_image(&manifest).unwrap()).unwrap();
    assert!(restored.bucket_index.bucket_map.values()
        .any(|bucket| !bucket.tombstone_elements.is_empty()));
    let mut tampered = manifest.clone();
    tampered.object_lifecycle.live_object_ids += 1;
    tampered.object_lifecycle.live_block_refs += 1;
    tampered.dump_generation_id = bucket_dump_generation_id(&tampered);
    tampered.checksum = bucket_dump_manifest_checksum(&tampered).unwrap();
    assert_eq!(engine.validate_bucket_dump_manifest(&tampered).unwrap_err().code,
        "slot_dump_object_lifecycle_mismatch");
    assert!(engine.set_config(SetConfigRequest { shard_id: RECLAIM_DUMP_SHARD,
        config: Config { version: 4, async_storage: true, ..Config::default() },
    }).ok);
    assert!(engine.execute(ExecuteRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        command: Command::SetAdd { key: "install-tail".into(), member: b"later".to_vec() },
    }).status.ok);
    let tail_sequence = engine.wal_store().stats_without_rescan(RECLAIM_DUMP_SHARD).last_sequence;
    assert!(tail_sequence > manifest.wal_sequence);
    let prefix_bucket = engine.routing_bucket_for_key(RECLAIM_DUMP_SHARD, "install-prefix");
    let tail_bucket = engine.routing_bucket_for_key(RECLAIM_DUMP_SHARD, "install-tail");
    assert_ne!(prefix_bucket, tail_bucket);
    engine.install_bucket_dump_manifest(&manifest).unwrap();
    engine.shards.with_state(RECLAIM_DUMP_SHARD, |state| {
        let shard = state.unwrap();
        assert_eq!(shard.strings().get("install-inline").unwrap().record.retained_page_state(), (false, false));
        assert!(!shard.bucket_index.bucket_map.get(&prefix_bucket).unwrap().dirty());
        assert!(shard.bucket_index.bucket_map.get(&tail_bucket).unwrap().dirty(),
            "installation must not clear the actual suffix after replay");
        assert_eq!(shard.bucket_index.bucket_map.get(&tail_bucket).unwrap().first_dirty_wal_sequence, tail_sequence);
        assert_eq!(shard.bucket_index.bucket_map.get(&tail_bucket).unwrap().first_dirty_index_log_sequence, 0);
        assert!(shard.dirty_objects.has_bucket(tail_bucket));
        assert!(shard.bucket_index.bucket_map.values().any(|bucket| !bucket.tombstone_elements.is_empty()));
    });
    let check = |engine: &TemporalEngine| {
        let inline = engine.execute(ExecuteRequest { shard_id: RECLAIM_DUMP_SHARD,
            command: Command::StringGet { key: "install-inline".into() } });
        assert!(inline.status.ok);
        assert_eq!(inline.response, CommandResponse::Bytes { value: Some(b"kept-inline".to_vec()) });
        for (key, members) in [
            ("install-prefix", vec![b"kept".to_vec()]),
            ("install-removed", Vec::new()),
            ("install-tail", vec![b"later".to_vec()]),
        ] {
            let result = engine.execute(ExecuteRequest { shard_id: RECLAIM_DUMP_SHARD,
                command: Command::SetMembers { key: key.into() },
            });
            assert!(result.status.ok);
            assert_eq!(result.response, CommandResponse::Members { members });
        }
    };
    check(&engine);
    drop(engine);
    let reopened = open("install-reopen-cache");
    let load = reopened.load_shard_with(LoadShardRequest {
        shard_id: RECLAIM_DUMP_SHARD, load_version: 0, local_node_id: None,
        shard_uri: String::new(), start_routing_bucket: 0, end_routing_bucket: u32::MAX,
        readonly: false, table_name: String::new(),
    });
    assert!(load.status.ok, "{:?}", load.status);
    check(&reopened);
}

#[test]
fn batched_tombstones_rehydrate_from_one_wal_record() {
    const MEMBERS: usize = 64;
    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    let indexes = dir.path().join("indexes");
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache-a"),
        &blocks,
        &indexes,
    );
    engine.load_shard(RECLAIM_DUMP_SHARD);
    assert!(engine
        .set_config(SetConfigRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            config: Config {
                version: 2,
                async_storage: true,
                ..Config::default()
            },
        })
        .ok);
    for remove in [false, true] {
        let commands = (0..MEMBERS)
            .map(|index| {
                let key = format!("removed-set-{index}");
                let member = format!("member-{index}").into_bytes();
                if remove {
                    Command::SetRemove { key, member }
                } else {
                    Command::SetAdd { key, member }
                }
            })
            .collect();
        let response = engine.batch_execute(crate::types::BatchExecuteRequest {
            shard_id: RECLAIM_DUMP_SHARD,
            commands,
        });
        assert!(response.status.ok, "batch write failed: {:?}", response.status);
    }
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), MEMBERS);
    engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        max_dump_buckets_per_round: 0,
        enable_prepare: false,
        enable_evict: false,
        enable_expire: false,
        enable_block_reclaim: false,
        enable_block_compaction: false,
        enable_index_gc: false,
        ..StorageManagerCycleRequest::default()
    });
    assert_eq!(engine.registration_count_for_test(RECLAIM_DUMP_SHARD), MEMBERS);
    drop(engine);

    let restarted = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache-b"),
        &blocks,
        &indexes,
    );
    let before = restarted.wal_store().stats(RECLAIM_DUMP_SHARD).bytes_read;
    let load = restarted.load_shard_with(LoadShardRequest {
        shard_id: RECLAIM_DUMP_SHARD,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 0,
        end_routing_bucket: u32::MAX,
        readonly: false,
        table_name: String::new(),
    });
    assert!(load.status.ok, "restart refused: {:?}", load.status);
    let bytes_read = restarted.wal_store().stats(RECLAIM_DUMP_SHARD).bytes_read - before;
    assert_eq!(restarted.registration_count_for_test(RECLAIM_DUMP_SHARD), MEMBERS);
    assert!(
        bytes_read < 1 << 20,
        "rehydrating {MEMBERS} tombstones read {bytes_read} WAL bytes"
    );
    for index in 0..MEMBERS {
        assert_eq!(
            restarted
                .execute(ExecuteRequest {
                    shard_id: RECLAIM_DUMP_SHARD,
                    command: Command::SetMembers {
                        key: format!("removed-set-{index}"),
                    },
                })
                .response,
            CommandResponse::Members { members: Vec::new() }
        );
    }
}

/// A bucket dirtied by a BATCH write can name its oldest undumped write, as one dirtied by a
/// single-command write already could.
///
/// The single-command path stamps both halves of the claim (engine.rs, after the WAL append and
/// after the index-log delta). The batch path marks the same buckets dirty through the same
/// `mark_object_dirty` and appends to both logs, and stamped neither -- so every bucket it
/// dirtied reported "no claim recorded", which the reclaim plan reads as unknown and refuses on.
///
/// The single-command arm is the CONTROL: it proves the fixture can produce claims at all, so a
/// zero on the batch arm is the path and not the fixture.
#[test]
fn a_bucket_dirtied_by_a_batch_write_can_name_its_oldest_undumped_write() {
    const KEYS: usize = 64;
    const BATCH: usize = 8;

    let dir = tempfile::tempdir().unwrap();
    let keys = reclaim_dump_keys(KEYS);

    let one_at_a_time = reclaim_dump_engine(dir.path(), "single");
    one_at_a_time.load_shard(RECLAIM_DUMP_SHARD);
    write_one_at_a_time(&one_at_a_time, &keys);

    let batched = reclaim_dump_engine(dir.path(), "batch");
    batched.load_shard(RECLAIM_DUMP_SHARD);
    write_as_batches(&batched, &keys, BATCH);

    let single_claims = claims_by_bucket(&one_at_a_time, RECLAIM_DUMP_SHARD);
    let batch_claims = claims_by_bucket(&batched, RECLAIM_DUMP_SHARD);

    // DENOMINATORS FIRST. Without dirty buckets on both sides every count below is 0 == 0.
    assert!(
        !single_claims.is_empty(),
        "the control wrote {KEYS} keys and dirtied no bucket, so it proves nothing"
    );
    assert!(
        !batch_claims.is_empty(),
        "the batch arm wrote {KEYS} keys and dirtied no bucket, so it proves nothing"
    );
    assert_eq!(
        single_claims
            .iter()
            .map(|(bucket, _, _)| *bucket)
            .collect::<Vec<_>>(),
        batch_claims
            .iter()
            .map(|(bucket, _, _)| *bucket)
            .collect::<Vec<_>>(),
        "the two arms dirtied different buckets, so they are not comparable"
    );

    // THE CONTROL, both halves separately.
    let single_wal = single_claims
        .iter()
        .filter(|(_, wal, _)| *wal > 0)
        .count();
    let single_index_log = single_claims
        .iter()
        .filter(|(_, _, index_log)| *index_log > 0)
        .count();
    assert_eq!(
        single_wal,
        single_claims.len(),
        "the single-command control left a dirty bucket with no WAL claim: {single_claims:?}"
    );
    assert_eq!(
        single_index_log,
        single_claims.len(),
        "the single-command control left a dirty bucket with no index-log claim: \
         {single_claims:?}"
    );

    // THE SUBJECT, the same two halves, never added together.
    let batch_wal = batch_claims.iter().filter(|(_, wal, _)| *wal > 0).count();
    let batch_index_log = batch_claims
        .iter()
        .filter(|(_, _, index_log)| *index_log > 0)
        .count();
    assert_eq!(
        batch_wal,
        batch_claims.len(),
        "{} of {} batch-dirtied buckets could not name their oldest undumped write in the WAL, so \
         the reclaim plan reads them as unknown and refuses: {batch_claims:?}",
        batch_claims.len() - batch_wal,
        batch_claims.len()
    );
    assert_eq!(
        batch_index_log,
        batch_claims.len(),
        "{} of {} batch-dirtied buckets could not name their oldest undumped write in the index \
         log: {batch_claims:?}",
        batch_claims.len() - batch_index_log,
        batch_claims.len()
    );

    // A CLAIM MUST NOT OVERSTATE. `retain_from = claim - 1 + 1`, so a claim ABOVE the bucket's
    // oldest undumped write frees records that bucket still needs. Every claim must sit at or
    // below the first sequence the arm ever wrote, and no batch bucket may claim a point later
    // than the control's own bucket does.
    let batch_oldest = batch_claims
        .iter()
        .map(|(_, wal, _)| *wal)
        .min()
        .expect("a claim");
    assert_eq!(
        batch_oldest, 1,
        "the oldest batch claim is {batch_oldest}, not the shard's first record; a claim above a \
         bucket's oldest undumped write frees records it still needs"
    );
}

/// The consequence: a shard written in batches can have its logs reclaimed.
///
/// A bucket falls back on its own claims exactly when no dump manifest covers it, and on any real
/// shard a capped dump leaves buckets there every round. With no claims to fall back on every one
/// of them lands in `missing_bucket_generations`, `safe_to_reclaim` is false, the WAL frees
/// nothing and index-log GC is skipped for "durable WAL/index frontier not safe".
///
/// The fixture reaches that state the way a running shard does: write, let a cycle dump and clear
/// the claims, then write again. The second write is what the surviving floor has to stand on.
/// The single-command arm runs the IDENTICAL sequence and is the control -- it is what says the
/// numbers below come from the write path rather than from the fixture.
#[test]
fn a_batch_written_shard_reclaims_the_way_a_single_command_one_does() {
    const KEYS: usize = 64;
    const BATCH: usize = 8;

    let dir = tempfile::tempdir().unwrap();
    let keys = reclaim_dump_keys(KEYS);
    let more = (0..KEYS)
        .map(|index| format!("second-{index:04}"))
        .collect::<Vec<_>>();

    let one_at_a_time = reclaim_dump_engine(dir.path(), "single");
    one_at_a_time.load_shard(RECLAIM_DUMP_SHARD);
    write_one_at_a_time(&one_at_a_time, &keys);
    dump_everything(&one_at_a_time);
    write_one_at_a_time(&one_at_a_time, &more);

    let batched = reclaim_dump_engine(dir.path(), "batch");
    batched.load_shard(RECLAIM_DUMP_SHARD);
    write_as_batches(&batched, &keys, BATCH);
    dump_everything(&batched);
    write_as_batches(&batched, &more, BATCH);

    let single_plan =
        one_at_a_time.storage_wal_reclaim_plan(RECLAIM_DUMP_SHARD, Vec::new(), Vec::new());
    let batch_plan = batched.storage_wal_reclaim_plan(RECLAIM_DUMP_SHARD, Vec::new(), Vec::new());

    // DENOMINATORS FIRST.
    //
    // A plan over a shard with no buckets, or one with nothing left in the log, would satisfy
    // every assertion below without the reclaim having anything to do.
    assert!(
        single_plan.covered_bucket_count + single_plan.uncovered_bucket_count > 0,
        "the control plan saw no buckets at all, so it proves nothing: {single_plan:?}"
    );
    assert!(
        batch_plan.covered_bucket_count + batch_plan.uncovered_bucket_count > 0,
        "the batch plan saw no buckets at all, so it proves nothing: {batch_plan:?}"
    );
    let single_records_before = wal_record_count(&one_at_a_time);
    let batch_records_before = wal_record_count(&batched);
    assert!(
        single_records_before > 0 && batch_records_before > 0,
        "one of the two arms holds no WAL records, so a reclaim freeing nothing would pass \
         vacuously (control {single_records_before}, batch {batch_records_before})"
    );
    // The second write must have left dirty buckets, or there is nothing for a claim to anchor.
    let batch_dirty = claims_by_bucket(&batched, RECLAIM_DUMP_SHARD);
    assert!(
        !batch_dirty.is_empty(),
        "the second batch dirtied no bucket, so the claim branch is never reached"
    );

    // THE CONTROL: the single-command arm anchors and reclaims.
    assert!(
        single_plan.missing_bucket_generations.is_empty(),
        "the single-command control could not anchor its own buckets: {:?}",
        single_plan.missing_bucket_generations
    );
    assert!(
        single_plan.safe_to_reclaim,
        "the single-command control refuses its own reclaim, so it cannot be a control \
         (blockers {:?})",
        single_plan.blocker_reasons
    );

    // THE SUBJECT.
    assert!(
        batch_plan.missing_bucket_generations.is_empty(),
        "{} of {} buckets on the batch-written shard cannot be anchored, so the whole reclaim is \
         refused: {:?}",
        batch_plan.missing_bucket_generations.len(),
        batch_plan.covered_bucket_count + batch_plan.uncovered_bucket_count,
        batch_plan.missing_bucket_generations
    );
    assert!(
        batch_plan.safe_to_reclaim,
        "the batch-written shard refuses reclaim while the identically-written single-command \
         shard allows it (blockers {:?})",
        batch_plan.blocker_reasons
    );

    // Both halves of the frontier, separately: a plan that anchored one log and not the other
    // would read as safe on a combined view and free nothing.
    assert!(
        batch_plan.retain_from_wal_sequence > 0,
        "the batch plan named no WAL retain point: {batch_plan:?}"
    );
    assert!(
        batch_plan.retain_from_index_log_sequence > 0,
        "the batch plan named no index-log retain point: {batch_plan:?}"
    );

    // And it actually frees, on both arms, counted separately.
    let single_removed = one_at_a_time
        .apply_storage_wal_reclaim(single_plan)
        .wal_records_removed;
    let batch_removed = batched.apply_storage_wal_reclaim(batch_plan).wal_records_removed;
    assert!(
        single_removed > 0,
        "the control reclaim freed nothing out of {single_records_before} records"
    );
    assert!(
        batch_removed > 0,
        "the batch-written shard freed {batch_removed} of {batch_records_before} WAL records \
         while the control freed {single_removed} of {single_records_before}"
    );
}

/// The same claim, at corpus scale.
///
/// #1623's healthy small column did not generalise, so this asks the question again at a size
/// where the dirty set is far larger than a round's dump cap -- which is the state the claim
/// branch exists for. `TS_RECLAIM_DUMP_SCALE` raises the corpus without editing the test; the
/// default is the size this runs at on every gate.
#[test]
fn a_batch_written_corpus_anchors_every_bucket_it_dirties() {
    let keys_count = std::env::var("TS_RECLAIM_DUMP_SCALE")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(8_000);
    const BATCH: usize = 500;

    let dir = tempfile::tempdir().unwrap();
    let keys = reclaim_dump_keys(keys_count);
    let engine = reclaim_dump_engine(dir.path(), "scale");
    engine.load_shard(RECLAIM_DUMP_SHARD);
    write_as_batches(&engine, &keys, BATCH);

    let claims = claims_by_bucket(&engine, RECLAIM_DUMP_SHARD);
    // DENOMINATOR: the corpus has to dirty more buckets than one round may dump, or the claim
    // branch is never the thing being tested.
    assert!(
        claims.len() > 64,
        "{keys_count} keys dirtied only {} buckets, which a single uncapped round would dump \
         whole -- the claim branch is never reached",
        claims.len()
    );

    // The two halves, counted apart.
    let missing_wal = claims.iter().filter(|(_, wal, _)| *wal == 0).count();
    let missing_index_log = claims
        .iter()
        .filter(|(_, _, index_log)| *index_log == 0)
        .count();
    assert_eq!(
        0, missing_wal,
        "{missing_wal} of {} dirty buckets at {keys_count} records hold no WAL claim",
        claims.len()
    );
    assert_eq!(
        0, missing_index_log,
        "{missing_index_log} of {} dirty buckets at {keys_count} records hold no index-log claim",
        claims.len()
    );

    // No claim may sit above the bucket's oldest undumped write. Every key was written once, in
    // ascending batches, so the oldest claim is the shard's first record.
    let oldest = claims.iter().map(|(_, wal, _)| *wal).min().expect("a claim");
    assert_eq!(
        1, oldest,
        "the oldest claim at {keys_count} records is {oldest}, not the shard's first record"
    );
    println!(
        "reclaim_dump scale: keys={keys_count} dirty_buckets={} wal_claims={} index_log_claims={}",
        claims.len(),
        claims.len() - missing_wal,
        claims.len() - missing_index_log
    );
}
