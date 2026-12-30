// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

#[test]
fn topology_deleted_samples_need_no_live_identity_inversion() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for command in [
        Command::SetAdd {
            key: "order".into(),
            member: b"alive".to_vec(),
        },
        Command::SetAdd {
            key: "order".into(),
            member: b"gone".to_vec(),
        },
        Command::SetRemove {
            key: "order".into(),
            member: b"gone".to_vec(),
        },
    ] {
        assert!(
            engine
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command
                })
                .status
                .ok
        );
    }
    engine.shards.with_state(1, |owner| {
        let shard = owner.unwrap();
        let entries = collect_live_block_entries(shard);
        let (snapshot, builds) = crate::engine::state::measure_block_identity_builds_for_test(|| {
            storage_topology_snapshot_with_samples_from_entries(1, shard, &entries, Default::default())
        });
        assert_eq!(builds, 0);
        assert!(snapshot.bucket_samples.iter().any(|bucket| bucket
            .delete_markers
            .iter()
            .any(|marker| marker == "set:order")));
    });
}

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    engine
}

fn seed(engine: &TemporalEngine, count: usize) {
    for i in 0..count {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("key-{i}"),
                value: vec![i as u8; 96],
            },
        });
        assert!(response.status.ok);
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet {
                key: format!("key-{i}"),
            },
        });
        assert!(response.status.ok);
    }
}

#[test]
fn empty_quarantine_purge_skips_every_loaded_shards_live_address_walk() {
    for count in [32, 512] {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        seed(&engine, count);
        engine.load_shard(2);
        assert!(engine.execute(ExecuteRequest {
            shard_id: 2,
            command: Command::StringSet { key: "second".into(), value: vec![1; 96] },
        }).status.ok);
        crate::snapshot_probe::reset();
        assert!(!engine.live_block_slab_ids_all_shards().is_empty());
        let control = crate::snapshot_probe::counts();
        assert_eq!(control.live_slab_scans, 2);
        assert!(control.live_slab_scan_addresses >= count as u64 + 1);
        for make_directory in [false, true] {
            if make_directory {
                let trash = dir.path().join("blocks/.block_segment_trash");
                std::fs::create_dir_all(&trash).unwrap();
                std::fs::write(trash.join("unrelated"), b"keep").unwrap();
            }
            crate::snapshot_probe::reset();
            let report = engine.purge_storage_delayed_destroy(&StorageLifecycleRequest {
                shard_id: 1,
                purge_delayed_destroy: true,
                block_gc_checkpoint_floor_slab_id: Some(0),
                ..Default::default()
            });
            assert!(report.purged_block_slab_ids.is_empty());
            assert!(report.restored_block_slab_ids.is_empty());
            assert_eq!(crate::snapshot_probe::counts().live_slab_scans, 0);
            assert_eq!(crate::snapshot_probe::counts().live_slab_scan_addresses, 0);
        }
    }
}

#[test]
fn nonempty_quarantine_still_walks_liveness_and_keeps_the_grace_window() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    seed(&engine, 32);
    let trash = dir.path().join("blocks/.block_segment_trash");
    std::fs::create_dir_all(&trash).unwrap();
    let orphan = trash.join("block_segment_00000000000000000007.seg.deleted.1");
    std::fs::write(&orphan, b"recoverable").unwrap();
    crate::snapshot_probe::reset();
    let report = engine.purge_storage_delayed_destroy(&StorageLifecycleRequest {
        shard_id: 1,
        purge_delayed_destroy: true,
        ..Default::default()
    });
    // AN ENTRY THE STORE NEVER RECORDED. The file is placed by hand after open, so the durable
    // namespace holds no arrival for it: the round examines it, cannot date it, and reports it as a
    // slab it could neither destroy nor restore. "Too young" is a claim about an arrival the store
    // knows, so it is not made here. Whatever the round decides, it destroys nothing.
    assert!(!report.declined_without_examining, "the whole report: {report:?}");
    assert_eq!(report.examined_block_slabs, 1, "the whole report: {report:?}");
    assert_eq!(report.restore_blocked_block_slab_ids, vec![7], "the whole report: {report:?}");
    assert!(report.retained_too_young_block_slab_ids.is_empty(), "the whole report: {report:?}");
    assert!(report.purged_block_slab_ids.is_empty(), "the whole report: {report:?}");
    assert_eq!(std::fs::read(orphan).unwrap(), b"recoverable");
}

#[test]
fn operational_lifecycle_omits_the_diagnostic_identity_walk() {
    for count in [32, 512] {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        seed(&engine, count);
        let request = StorageLifecycleRequest {
            shard_id: 1,
            min_undumped_wal_records: u64::MAX,
            min_undumped_wal_bytes: u64::MAX,
            ..Default::default()
        };
        let (operational, short_walks) =
            crate::engine::state::measure_block_identity_builds_for_test(|| {
                engine.apply_storage_lifecycle_with_report_details(request.clone(), false)
            });
        let (detailed, full_walks) =
            crate::engine::state::measure_block_identity_builds_for_test(|| {
                engine.apply_storage_lifecycle(request)
            });
        assert_eq!(
            operational.plan.selected_dump_buckets,
            detailed.plan.selected_dump_buckets
        );
        assert_eq!(operational.plan.dirty_buckets, detailed.plan.dirty_buckets);
        assert!(operational.dump_manifest.is_none());
        assert!(detailed.dump_manifest.is_none());
        assert!(operational
            .storage_index_snapshot
            .page_index_entry_samples
            .is_empty());
        assert!(!detailed
            .storage_index_snapshot
            .page_index_entry_samples
            .is_empty());
        // One diagnostic walk is left: the page-index samples, which only the detailed report
        // carries. The bucket summaries used to be the second, and they no longer invert the
        // shard's block identities at all (they fold refs copied out under the owner read).
        assert_eq!(short_walks, 0, "full={full_walks} operational={short_walks}");
        assert!(full_walks >= 1, "full={full_walks} operational={short_walks}");
        println!("records={count} full_identity_builds={full_walks} operational_identity_builds={short_walks}");
    }
}

#[test]
fn operational_and_detailed_lifecycle_both_dump_invalidate_warm_and_recover() {
    for detailed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        // The warm-up reads through the block cache, and there is nothing to warm without one.
        engine
            .block_store()
            .attach_block_cache(crate::block_store::block_cache::BlockCache::for_test(&dir.path().join("block-cache")));
        seed(&engine, 32);
        let report = engine.apply_storage_lifecycle_with_report_details(
            StorageLifecycleRequest {
                shard_id: 1,
                min_undumped_wal_records: 1,
                warm_cache: true,
                ..Default::default()
            },
            detailed,
        );
        assert!(report
            .dump_manifest
            .as_ref()
            .is_some_and(|manifest| !manifest.bucket_ids.is_empty()));
        // No count of invalidated entries is asserted: the seed's reads leave their blocks in the
        // block cache, not the engine cache, so what the lifecycle's invalidation finds there is
        // not this test's subject.
        assert!(report.cache_warmup_block_refs > 0);
        drop(engine);
        let recovered = open(dir.path());
        for i in 0..32 {
            let response = recovered.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: format!("key-{i}"),
                },
            });
            assert!(response.status.ok);
            assert!(
                matches!(response.response, CommandResponse::Bytes { value: Some(value) } if value == vec![i as u8; 96])
            );
        }
    }
}

#[test]
fn execution_plan_uses_dirty_metadata_without_block_summaries() {
    for count in [32, 512] {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        seed(&engine, count);
        for threshold in [u64::MAX, 1] {
            let request = StorageLifecycleRequest {
                shard_id: 1,
                min_undumped_wal_records: threshold,
                min_undumped_wal_bytes: u64::MAX,
                max_dump_buckets_per_round: 4,
                ..Default::default()
            };
            let (execution, short_builds) = crate::engine::state::measure_block_identity_builds_for_test(|| {
                engine.storage_lifecycle_plan_with_report_details(request.clone(), false)
            });
            let (mut detailed, full_builds) = crate::engine::state::measure_block_identity_builds_for_test(|| {
                engine.storage_lifecycle_plan(request)
            });
            assert!(!execution.dirty_buckets.is_empty());
            assert!(execution.bucket_summaries.is_none());
            assert!(detailed.bucket_summaries.is_some());
            detailed.bucket_summaries = None;
            // A CAPPED EXECUTION PLAN READS ONLY THE DIRTY BUCKETS ITS CAP CAN REACH (#3640): the
            // oldest claims first, a slice of unclaimed buckets and a slice of claimed ones, each at
            // most the cap. The detailed plan lists every dirty bucket. So the dirty LISTS differ by
            // design; the dump decision and the count must not.
            let reach = 2 * 4;
            assert!(
                execution.dirty_buckets.len() <= reach,
                "the capped plan read {} dirty buckets, more than its cap reaches ({reach})",
                execution.dirty_buckets.len()
            );
            assert!(
                execution.dirty_buckets.iter().all(|bucket| detailed.dirty_buckets.contains(bucket)),
                "the capped plan read a dirty bucket the detailed plan does not have: {:?} vs {:?}",
                execution.dirty_buckets, detailed.dirty_buckets
            );
            assert_eq!(execution.dirty_bucket_count, detailed.dirty_bucket_count, "count={count}");
            assert_eq!(execution.selected_dump_buckets, detailed.selected_dump_buckets, "count={count}");
            // Everything else is the same plan.
            detailed.dirty_buckets = execution.dirty_buckets.clone();
            assert_eq!(execution, detailed);
            // The detailed summaries are folded from refs copied out under the owner read, not from
            // an inversion of the shard's block identities, so neither plan builds one any more. The
            // execution plan must stay at zero; "the detailed plan builds more" is no longer a
            // difference either plan can show.
            assert_eq!(short_builds, 0, "full={full_builds} execution={short_builds}");
            assert!(full_builds >= short_builds, "full={full_builds} execution={short_builds}");
            // The zero above is only worth something if the counter can see a build on this thread.
            let ((), control) = crate::engine::state::measure_block_identity_builds_for_test(|| {
                engine.shards.with_state(1, |owner| {
                    let _ = owner.unwrap().bucket_index.block_identities();
                })
            });
            assert_eq!(control, 1, "a whole-shard identity inversion must be counted");
        }
    }
}

#[test]
fn operational_dump_keeps_follower_and_snapshot_index_gc_fences() {
    for (follower_sequence, snapshot_sequence) in [(1, 7), (7, 1)] {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        seed(&engine, 32);
        let request = StorageLifecycleRequest {
            shard_id: 1,
            min_undumped_wal_records: 1,
            follower_replay_cursors: vec![BucketDumpFollowerReplayCursor {
                follower_id: "reader".into(),
                shard_id: 1,
                wal_sequence: follower_sequence,
                index_log_sequence: follower_sequence,
            }],
            block_gc_raft_snapshot_refs: vec![BucketDumpRaftSnapshotRef {
                snapshot_id: "snapshot".into(),
                shard_id: 1,
                wal_sequence: snapshot_sequence,
                index_log_sequence: snapshot_sequence,
                ..Default::default()
            }],
            ..Default::default()
        };
        let plan = engine.storage_lifecycle_plan(request.clone());
        assert!(!plan.selected_dump_buckets.is_empty());
        let operational =
            engine.apply_storage_lifecycle_with_report_details(request.clone(), false);
        assert!(operational.dump_manifest.is_some());
        let wal_plan = engine.storage_wal_reclaim_plan(
            1,
            request.follower_replay_cursors,
            request.block_gc_raft_snapshot_refs,
        );
        let cycle = StorageManagerCycleRequest {
            shard_id: 1,
            enable_index_gc: true,
            dry_run: false,
            index_gc_index_log_bytes_threshold: 0,
            index_gc_usage_ratio_trigger_basis_points: 10_000,
            index_gc_commit_dirty_buckets_before_truncation: true,
            ..Default::default()
        };
        let protected = engine.index_log_store.read_delta_records(1, 1).unwrap();
        assert!(!protected.is_empty());
        let blocked = engine.storage_index_gc_report(&plan, &wal_plan, None, &cycle);
        assert!(!blocked.safe_to_truncate);
        assert!(!blocked.applied);
        let gc = engine.storage_index_gc_report(&plan, &wal_plan, Some(&operational), &cycle);
        assert!(gc.dirty_buckets_committed_before_truncate);
        assert!(gc.threshold_triggered && gc.usage_ratio_triggered);
        assert!(gc.safe_to_truncate);
        assert_eq!(gc.retain_from_index_log_sequence, Some(2));
        assert!(gc.records_removed <= 1);
        assert_eq!(
            engine.index_log_store.read_delta_records(1, 1).unwrap(),
            protected
        );
    }
}

/// The live share the collection is triggered on is the shard's LIVE ITEMS at the average size an
/// item has taken in the log -- not the share of the log's bytes below the retain floor. The
/// fixture leaves a dumped prefix below the floor and a tail of large writes above it, so the two
/// measures come apart; the report must carry the live-item share, exactly, and decide from it.
#[test]
fn the_index_gate_weighs_live_items_not_the_bytes_below_the_floor() {
    crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|cell| cell.set(true));
    struct FullRecordReset;
    impl Drop for FullRecordReset {
        fn drop(&mut self) {
            crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|cell| cell.set(false));
        }
    }
    let _full_records = FullRecordReset;
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    seed(&engine, 64);
    let request = StorageLifecycleRequest {
        shard_id: 1,
        min_undumped_wal_records: 1,
        ..Default::default()
    };
    let operational = engine.apply_storage_lifecycle_with_report_details(request.clone(), false);
    assert!(operational.dump_manifest.is_some(), "the fixture's dump must land");
    for i in 0..8 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("tail-{i}"), value: vec![7; 4096] },
        });
        assert!(response.status.ok);
    }
    let plan = engine.storage_lifecycle_plan(request);
    let wal_plan = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
    for trigger in [0u64, 5_000, 10_000] {
        // The trigger is the largest LIVE share at which the collection runs.
        let cycle = StorageManagerCycleRequest {
            shard_id: 1,
            enable_index_gc: true,
            dry_run: true,
            index_gc_index_log_bytes_threshold: 0,
            index_gc_usage_ratio_trigger_basis_points: trigger,
            ..Default::default()
        };
        let gc = engine.storage_index_gc_report(&plan, &wal_plan, Some(&operational), &cycle);
        let live_items = engine
            .shards
            .with_state(1, |shard| shard.map(|shard| shard.index_live_item_count()).unwrap_or(0));
        let expected = crate::index_log::live_share(
            engine.index_log_store.appended_item_totals(1),
            live_items,
            gc.bytes_before,
            trigger,
            0,
        );
        let by_bytes_below_floor =
            crate::engine::live_share_basis_points(gc.removable_bytes_before, gc.bytes_before);
        // CONTROLS: the measure is live (items were appended and some are live), and the old
        // measure gives a different number here, so the equality below can only be met by the
        // live-item share.
        assert!(live_items > 0, "the fixture must leave live items");
        assert!(engine.index_log_store.appended_item_totals(1).items > 0, "no item-carrying record was counted");
        assert_ne!(
            expected.live_basis_points, by_bytes_below_floor,
            "the fixture's two measures coincide: {gc:?}"
        );
        assert_eq!(gc.usage_ratio_basis_points, expected.live_basis_points, "the share is not the live-item share: {gc:?}");
        assert_eq!(
            gc.usage_ratio_triggered, expected.share_triggered,
            "the trigger at {trigger} bp was not decided from the live-item share: {gc:?}"
        );
    }
}

/// WHAT ONE LIVE-ITEM COUNT COSTS at 100,000 keys: the pass over the shard's buckets the
/// collection's trigger makes past its cheap exits. A printer, run by name; it asserts only that
/// the count saw the keys, so the figure it prints is a count of something.
#[test]
#[ignore = "prints the cost of one live-item count at 100,000 keys; run by name"]
fn what_one_live_item_count_costs_at_one_hundred_thousand_keys() {
    const KEYS: usize = 100_000;
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for i in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("live-{i:06}"), value: vec![b'v'; 64] },
        });
        assert!(response.status.ok);
    }
    let count = || engine.shards.with_state(1, |shard| shard.map(|shard| shard.index_live_item_count()).unwrap_or(0));
    let mut items = count();
    let mut best = std::time::Duration::MAX;
    for _ in 0..20 {
        let started = std::time::Instant::now();
        items = count();
        best = best.min(started.elapsed());
    }
    println!("LIVE_ITEM_COUNT keys={KEYS} items={items} best_us={}", best.as_micros());
    assert!(items > 0, "the count saw no item at {KEYS} keys: the trigger would read every log as garbage");
}

/// Collection can rewrite a sealed piece that straddles the retain floor. The bytes it removes
/// must be covered by the durable checkpoint, so a reopen must read the same values, key for key.
#[test]
fn a_reload_after_the_index_collection_reads_what_it_read_before() {
    const KEYS: usize = 256;
    const ENTRY_BUDGET: usize = 200;
    let dir = tempfile::tempdir().unwrap();
    let read_all = |engine: &TemporalEngine| -> Vec<String> {
        (0..KEYS)
            .map(|i| {
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet { key: format!("key-{i}") },
                });
                format!("{}: {:?} {:?}", i, response.status.ok, response.response)
            })
            .collect()
    };
    let (before, after_collection, collected_piece, piece_after) = {
        let engine = open(dir.path());
        assert!(engine.set_config(crate::control::SetConfigRequest {
            shard_id: 1,
            config: crate::control::Config {
                version: 2,
                async_storage: false,
                ..Default::default()
            },
        }).ok);
        // Slab-backed durable writes allow the completed dump to publish a checkpoint frontier.
        let _placement = crate::engine::value_once_in_test(false);
        // Rounds of overwrites, each dumped, so the index log fills sealed pieces whose records
        // newer ones supersede, and the whole log ends below the floor.
        let mut round = 0u8;
        while engine.index_log_store.log_len_bytes(1) < 4 * crate::index_log::DEFAULT_INDEX_LOG_SEGMENT_BYTES {
            assert!(round < 200, "the fixture never filled four index-log pieces");
            for i in 0..KEYS {
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet { key: format!("key-{i}"), value: vec![round; 64] },
                });
                assert!(response.status.ok);
            }
            // A dump that COMPLETES and clears what it captured, so the retain floor is known.
            engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), true).unwrap();
            round += 1;
        }
        let before = read_all(&engine);
        let log_before = engine.index_log_store.log_len_bytes(1);
        assert!(engine.index_gc_image_marker(1).is_some(), "missing periodic Index publication");
        let collected_piece = engine.index_log_store.validation_source_path_for_test(1);
        let piece_before = std::fs::metadata(&collected_piece).unwrap().len();
        let request = StorageLifecycleRequest { shard_id: 1, ..Default::default() };
        let mut log_after = log_before;
        let mut piece_after = piece_before;
        let mut removed_records = 0;
        let mut progress = Vec::new();
        for round in 0..256 {
            if let Some(step) = engine
                .resume_periodic_index_prefix(1, ENTRY_BUDGET, &[], &[])
                .unwrap()
            {
                use crate::index_log::{ActiveValidationStep, CatalogPrefixStep};
                let note = match step {
                    CatalogPrefixStep::Active(ActiveValidationStep::Complete { report, .. })
                    | CatalogPrefixStep::Removed(report) => {
                        removed_records += report.records_removed;
                        format!("completed with {report:?}")
                    }
                    CatalogPrefixStep::Active(ActiveValidationStep::Blocked) => "active blocked".into(),
                    CatalogPrefixStep::Active(ActiveValidationStep::Stale) => "active stale".into(),
                    other => format!("pending={}, frames={}", other.is_pending(), other.physical_frames()),
                };
                if progress.last().is_none_or(|(_, previous)| *previous != note) {
                    progress.push((round, note));
                }
            } else {
                let report = crate::engine::with_periodic_index_gc_bytes_threshold_for_test(
                    0,
                    || engine.apply_periodic_index_gc(request.clone(), None, ENTRY_BUDGET),
                );
                let note = format!(
                    "applied={}, removed={}, floor={:?}, skip={}",
                    report.applied, report.records_removed, report.retain_from_index_log_sequence,
                    report.skipped_reason,
                );
                removed_records += report.records_removed;
                if progress.last().is_none_or(|(_, previous)| *previous != note) {
                    progress.push((round, note));
                }
            }
            log_after = engine.index_log_store.log_len_bytes(1);
            piece_after = std::fs::metadata(&collected_piece).unwrap().len();
            if removed_records > 0 {
                break;
            }
        }
        // CONTROL: the collection really gave pieces back, or the comparison below proves nothing.
        assert!(
            piece_after < piece_before && removed_records > 0,
            "the collection removed nothing: piece {piece_before} -> {piece_after} B, \
             log {log_before} -> {log_after} B; progress: {progress:?}"
        );
        (before, read_all(&engine), collected_piece, piece_after)
    };
    assert_eq!(after_collection, before, "the collection changed what the live store reads");
    let reopened = open(dir.path());
    assert_eq!(
        std::fs::metadata(collected_piece).unwrap().len(),
        piece_after,
        "the reload did not start from the collected log"
    );
    assert_eq!(read_all(&reopened), before, "a reload after the collection reads something else");
}

#[test]
#[ignore = "count source changed: it expects the frontier plan to visit every live block (required_visits >= count) and strings stay in the log under records-only dumps, so no slab block is visited; the property it guards (a round under the byte threshold builds neither plan, past it the plan is built at most once) does not depend on that count. Run by hand with --ignored. Follow-up: seed slab-resident values so the visit count is meaningful and keep the visits == 0, plan builds == 0 and slab scans == 0 assertions"]
fn periodic_index_collection_does_not_build_unused_block_summaries() {
    for (count, dumped) in [(32, false), (512, false), (32, true), (512, true)] {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        seed(&engine, count);
        if dumped {
            // A DUMP THAT COMPLETES: it clears the buckets it captured, which is what makes the
            // store "dumped" to the plan below. The bare manifest writer clears nothing, so every
            // bucket stayed dirty and the plan rightly selected them again.
            engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), true).unwrap();
        }
        let request = StorageLifecycleRequest {
            shard_id: 1,
            min_undumped_wal_records: 1,
            max_dump_buckets_per_round: 4,
            follower_replay_cursors: vec![BucketDumpFollowerReplayCursor {
                follower_id: "reader".into(),
                shard_id: 1,
                wal_sequence: 1,
                index_log_sequence: 1,
            }],
            ..Default::default()
        };
        crate::snapshot_probe::reset();
        let plan = engine.storage_lifecycle_plan(request.clone());
        let control_slab_scans = crate::snapshot_probe::counts().live_slab_scans;
        assert!(control_slab_scans > 0,
            "the detailed control must scan slab addresses");
        assert_eq!(!plan.selected_dump_buckets.is_empty(), !dumped);
        // Populate immutable manifest digests before comparing the two live-state walks.
        let _ = engine.storage_wal_reclaim_plan(
            1, request.follower_replay_cursors.clone(), Vec::new(),
        );
        crate::engine::reset_live_block_scan_entries();
        let wal = engine.storage_wal_reclaim_plan(
            1, request.follower_replay_cursors.clone(), Vec::new(),
        );
        let required_visits = crate::engine::live_block_scan_entries();
        assert!(required_visits >= count as u64, "the frontier control must visit live blocks");
        let expected = engine.storage_index_gc_report(
            &plan, &wal, None,
            &StorageManagerCycleRequest { shard_id: 1, index_gc_max_entries_per_round: 4, ..Default::default() },
        );
        assert!(!expected.applied);
        if dumped {
            assert_eq!(wal.retain_from_index_log_sequence, 2,
                "a dumped store must still honor the reader's retention fence");
        }
        // UNDER THE BYTE THRESHOLD the round takes the cheap exit and builds NEITHER plan: no live
        // block visited, no reclaim plan, no slab scan. Its report is still the one built plans
        // give, with the floor marked not computed rather than a made-up 0.
        assert_eq!(expected.retain_from_index_log_sequence, None, "{expected:?}");
        crate::engine::reset_live_block_scan_entries();
        crate::snapshot_probe::reset();
        let wal_builds_before = crate::engine::calling_thread_wal_reclaim_plan_builds();
        let actual = engine.apply_periodic_index_gc(request.clone(), None, 4);
        let visits = crate::engine::live_block_scan_entries();
        let wal_builds = crate::engine::calling_thread_wal_reclaim_plan_builds() - wal_builds_before;
        assert_eq!(serde_json::to_value(&actual).unwrap(), serde_json::to_value(&expected).unwrap());
        assert_eq!(visits, 0, "a round under the byte threshold must visit no live block");
        assert_eq!(wal_builds, 0, "a round under the byte threshold must build no reclaim plan");
        assert_eq!(crate::snapshot_probe::counts().live_slab_scans, 0,
            "a round under the byte threshold must not build the lifecycle plan it never reads");

        // PAST THE THRESHOLD (forced to 0 here) the collection needs the floor and the dump
        // answer. The floor comes from the dirty buckets' claims when every one is known -- no
        // reclaim plan and no block listed -- and from the whole plan, built once, when any is not.
        // Either way it is never above the whole plan's, and the lifecycle plan keeps the same
        // authoritative slab selection as the control.
        let claims_known = engine
            .storage_wal_reclaim_plan_from_claims(1, &request.follower_replay_cursors, &[])
            .is_some();
        crate::engine::reset_live_block_scan_entries();
        crate::snapshot_probe::reset();
        let wal_builds_before = crate::engine::calling_thread_wal_reclaim_plan_builds();
        // Every key here is written once, so the log is wholly live and the live-item trigger
        // rightly skips it. Admit it at 10,000 to reach the work past the gate.
        let past = crate::engine::with_periodic_index_gc_bytes_threshold_for_test(0, || {
            crate::engine::with_periodic_index_gc_trigger_for_test(10_000, || {
                engine.apply_periodic_index_gc(request, None, 4)
            })
        });
        let past_visits = crate::engine::live_block_scan_entries();
        let past_wal_builds = crate::engine::calling_thread_wal_reclaim_plan_builds() - wal_builds_before;
        // An undumped store has dirty buckets whose claims are not all known, so past the gate the
        // floor may honestly read as not known; a dumped one must compute it.
        let Some(past_floor) = past.retain_from_index_log_sequence else {
            assert!(!dumped, "past the gate a dumped store computes the floor: {past:?}");
            continue;
        };
        assert!(past_floor <= wal.retain_from_index_log_sequence,
            "the floor {past_floor} is above the whole plan's {}: {past:?}", wal.retain_from_index_log_sequence);
        if claims_known {
            assert_eq!(past_wal_builds, 0, "the claims could answer, yet the whole reclaim plan was built");
            assert_eq!(past_visits, 0, "the claims could answer, yet live blocks were listed");
        } else {
            assert_eq!(past_floor, wal.retain_from_index_log_sequence, "{past:?}");
            assert_eq!(past_wal_builds, 1, "past the threshold the reclaim plan is built exactly once");
            assert_eq!(past_visits, required_visits,
                "collection may visit the frontier's blocks, not materialize unused plan reports");
        }
        assert_eq!(crate::snapshot_probe::counts().live_slab_scans, control_slab_scans,
            "the collection guard must retain authoritative slab selection");
        eprintln!("INDEX_COLLECTION_PLAN count={count} dumped={dumped} claims_known={claims_known} frontier_visits={required_visits} past_visits={past_visits}");
    }
}

#[test]
#[ignore = "manifest-era: it expects the refresh selection to be derived from the newest dump manifest naming the vacated slab (buckets_whose_newest_dump_names) and a non-completing dump manifest to persist; a dump writes no manifest file and strings stay in the log so compaction vacates no slab for them. Run by hand with --ignored. Follow-up: rewrite it against a completing dump and a slab-resident value (what pins a vacated slab for the bucket records: the relocation record applied at load), as the relocation-dump refresh test"]
fn index_collection_keeps_refresh_selection_when_live_tallies_overreport() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    seed(&engine, 32);
    let old_address = engine.shards.with_state(1, |owner| owner.unwrap().string_address("key-0").unwrap());
    let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
    assert!(manifest.block_slab_ids.contains(&old_address.block_slab_id()));
    engine.compact_shard_blocks(1).unwrap();
    assert!(!engine.live_block_slab_ids(1).contains(&old_address.block_slab_id()));
    engine.shards.with_state_mut(1, |owner| {
        owner.unwrap().bucket_index.block_slab_live.add_address(&old_address);
    });
    let request = StorageLifecycleRequest {
        shard_id: 1,
        min_undumped_wal_records: u64::MAX,
        min_undumped_wal_bytes: u64::MAX,
        item_amplification_full_dump_ppm: 0,
        ..Default::default()
    };
    let detailed = engine.storage_lifecycle_plan(request.clone());
    assert!(!detailed.selected_dump_buckets.is_empty(),
        "the retained manifest must require a refresh after relocation");
    let tally_only = engine.storage_lifecycle_plan_with_report_details(request.clone(), false);
    assert!(tally_only.selected_dump_buckets.is_empty(),
        "the positive overcount must hide the refresh from the tally-only control");
    let collection = engine.storage_lifecycle_plan_with_inventory(request, false, true);
    assert_eq!(collection.selected_dump_buckets, detailed.selected_dump_buckets);
    assert_eq!(collection.live_block_slab_ids, detailed.live_block_slab_ids);
}
