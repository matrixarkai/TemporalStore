// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

fn engine_at(root: &std::path::Path, cache: &str) -> TemporalEngine {
    engine_with_cache(root, cache, 64 * 1024)
}

fn engine_with_cache(root: &std::path::Path, cache: &str, cache_bytes: usize) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs_block_store_options_and_disk_cache(
        cache_bytes,
        root.join(cache),
        root.join("blocks"),
        root.join("indexes"),
        crate::block_store::BlockStoreOptions::default(),
        false,
    );
    engine.load_shard(1);
    assert!(
        engine
            .set_config(SetConfigRequest {
                shard_id: 1,
                config: Config {
                    version: 2,
                    async_storage: true,
                    ..Config::default()
                },
            })
            .ok
    );
    engine
}

fn sweep(engine: &TemporalEngine, load_cold_buckets: bool) -> ShardExpirySweepReport {
    engine
        .sweep_expired_records_with_request(ShardExpirySweepRequest {
            shard_id: 1,
            max_hot_buckets_per_round: 8,
            max_cold_buckets_per_round: 8,
            load_cold_buckets,
            ..ShardExpirySweepRequest::default()
        })
        .unwrap()
}

fn live_value(index: usize) -> Vec<u8> {
    let mut value = vec![b'v'; 16];
    value[..8].copy_from_slice(&(index as u64).to_le_bytes());
    value
}

fn directory_bytes(root: &std::path::Path) -> u64 {
    std::fs::read_dir(root)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let metadata = entry.metadata().unwrap();
            if metadata.is_dir() {
                directory_bytes(&entry.path())
            } else {
                metadata.len()
            }
        })
        .sum()
}

fn seed(engine: &TemporalEngine, commands: Vec<Command>) {
    for chunk in commands.chunks(1000) {
        let response = engine.batch_execute(crate::types::BatchExecuteRequest {
            shard_id: 1,
            commands: chunk.to_vec(),
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
}

fn mixed_expiry_scale(live_counts: &[usize], cache_bytes: usize) {
    const COLD: usize = 32;
    const HOT: usize = 4;
    let mut baseline_bytes = None;
    for &live in live_counts {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_with_cache(dir.path(), "cache-a", cache_bytes);
        seed(
            &engine,
            (0..live)
                .map(|index| Command::StringSet {
                    key: format!("live-{index:08}"),
                    value: live_value(index),
                })
                .collect(),
        );
        let cold_keys: Vec<_> = (0..COLD)
            .map(|index| format!("cold-due-{index:08}"))
            .collect();
        let cold_buckets: BTreeSet<_> = cold_keys
            .iter()
            .map(|key| engine.routing_bucket_for_key(1, key))
            .collect();
        let hot_keys: Vec<_> = (0..)
            .map(|index| format!("hot-due-{index:08}"))
            .filter(|key| !cold_buckets.contains(&engine.routing_bucket_for_key(1, key)))
            .take(HOT)
            .collect();
        seed(
            &engine,
            cold_keys
                .iter()
                .chain(&hot_keys)
                .map(|key| Command::StringSetEx {
                    key: key.clone(),
                    value: vec![b'd'; 16],
                    ttl_ms: 1,
                })
                .collect(),
        );
        let dump = engine.create_bucket_dump_manifest(1, []).unwrap();
        engine.clear_dumped_bucket_dirty_state(1, &dump);
        drop(dump);
        if cache_bytes >= 128 * 1024 * 1024 {
            for index in 0..live {
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: format!("live-{index:08}"),
                    },
                });
                assert!(response.status.ok);
                assert_eq!(
                    response.response,
                    CommandResponse::Bytes {
                        value: Some(live_value(index))
                    }
                );
            }
        }
        let released_blocks = engine.shards.with_state_mut(1, |shard| {
            let shard = shard.unwrap();
            let buckets: Vec<_> = cold_buckets.iter().copied().collect();
            let result = storage_bucket_internals::release_bucket_blocks(shard, &buckets);
            assert_eq!(result.released_buckets, buckets);
            result.released_blocks
        });
        let cache_entries = engine
            .cache
            .item_count_for_tier(matrixcache::CacheTier::Memory);
        let cache_memory_bytes = engine.cache.stats().memory_bytes;
        if cache_bytes >= 128 * 1024 * 1024 {
            assert!(
                cache_entries >= live,
                "resident cache has {cache_entries} entries for {live} live values"
            );
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
        engine.wal_store.flush(1).unwrap();
        let before_files = directory_bytes(dir.path());
        let before_wal_bytes = engine.wal_store.info(1).unwrap().length_bytes;
        let before_encoded_bytes = engine.wal_store.raw_stats(1).bytes_written;
        let before_sequence = engine.wal_store.cached_last_sequence(1);
        let before_index = engine.index_log_store.stats(1).bytes_written;
        let before_reads = engine.block_store.stats().bytes_read;
        storage_bucket_internals::reset_model_map_addresses_visited();
        CACHE_SWEEP_COUNTS.reset();
        CACHE_SWEEP_COUNTS.set_armed(false);
        let phases = &recovery_sweep_compact::EXPIRY_GUARD_NANOS;
        phases.reset();
        let started = std::time::Instant::now();
        let hot_started = std::time::Instant::now();
        let blocked = sweep(&engine, false);
        let hot_stage_ns = hot_started.elapsed().as_nanos();
        assert_eq!(blocked.expired_records_removed, HOT);
        assert_eq!(blocked.hot_buckets_scanned, HOT);
        assert_eq!(blocked.cold_buckets_scanned, 8);
        assert_eq!(blocked.skipped_records, 8);
        assert_eq!(blocked.loaded_for_expire, 0);
        engine.shards.with_state(1, |shard| {
            let shard = shard.unwrap();
            for key in &cold_keys {
                assert!(shard.strings().contains_key(key.as_str()));
            }
            for key in &hot_keys {
                assert!(!shard.strings().contains_key(key.as_str()));
            }
        });
        let mut cold_stage_ns = 0;
        for _ in 0..COLD / 8 {
            let cold_started = std::time::Instant::now();
            let report = sweep(&engine, true);
            cold_stage_ns += cold_started.elapsed().as_nanos();
            assert_eq!(report.expired_records_removed, 8);
            assert_eq!(report.hot_buckets_scanned, 0);
            assert_eq!(report.cold_buckets_scanned, 8);
            assert_eq!(report.loaded_for_expire, 0);
        }
        let elapsed_us = started.elapsed().as_micros();
        let barrier = std::time::Instant::now();
        engine.wal_store.flush(1).unwrap();
        let barrier_us = barrier.elapsed().as_micros();
        let file_delta = directory_bytes(dir.path()) as i64 - before_files as i64;
        let wal_bytes = engine.wal_store.info(1).unwrap().length_bytes - before_wal_bytes;
        let wal_encoded_bytes = engine.wal_store.raw_stats(1).bytes_written - before_encoded_bytes;
        let (hold_ns, select_ns, delete_ns, invalidate_ns, wal_ns, checkpoint_ns) = phases.read();
        let (_, _, listings, _, cache_rows) = CACHE_SWEEP_COUNTS.read_batched();
        assert_eq!(storage_bucket_internals::model_map_addresses_visited(), 0);
        assert_eq!(engine.block_store.stats().bytes_read, before_reads);
        assert_eq!(
            engine.wal_store.cached_last_sequence(1) - before_sequence,
            (1 + COLD / 8) as u64
        );
        let start = engine.wal_store.log_id_after_sequence(1, before_sequence).unwrap();
        let (records, truncated) = engine.wal_store.scan_decoded(1, start, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        let mut removal_count = 0;
        let removals = records.iter().filter(|(_, record)| record.sequence > before_sequence)
            .flat_map(|(_, record)| record.outcomes.iter()).map(|item| {
                assert!(item.kind == "record" && item.deleted && item.meta);
                removal_count += 1;
                item.object_key.clone()
            }).collect::<std::collections::BTreeSet<_>>();
        assert_eq!(removal_count, COLD + HOT);
        assert_eq!(removals, cold_keys.iter().chain(&hot_keys).cloned().collect());
        let index_bytes = engine.index_log_store.stats(1).bytes_written - before_index;
        assert!(index_bytes > 0);
        let baseline = *baseline_bytes.get_or_insert(index_bytes);
        assert!(
            index_bytes <= baseline + 4096,
            "expiry delta grew with live population: {index_bytes} versus {baseline}"
        );
        engine.shards.with_state(1, |shard| {
            let shard = shard.unwrap();
            assert_eq!(shard.strings().len(), live);
            assert!(shard.expires_at_ms().is_empty());
        });
        eprintln!("EXPIRY_RESIDENCY live={live} expired={} cold={COLD} hot={HOT} index_bytes={index_bytes} wal_file_length_delta={wal_bytes} wal_encoded_bytes={wal_encoded_bytes} file_delta={file_delta} model_visits=0 payload_reads=0 elapsed_us={elapsed_us} hot_stage_ns={hot_stage_ns} cold_stage_ns={cold_stage_ns} barrier_us={barrier_us} rounds=5 cache_capacity={cache_bytes} cache_entries={cache_entries} cache_memory_bytes={cache_memory_bytes} released_blocks={released_blocks}", COLD + HOT);
        eprintln!("EXPIRY_PHASE live={live} hold_us={} select_us={} delete_us={} invalidate_us={} wal_us={} checkpoint_us={} cache_listings={listings} cache_keys_copied={cache_rows}", hold_ns / 1000, select_ns / 1000, delete_ns / 1000, invalidate_ns / 1000, wal_ns / 1000, checkpoint_ns / 1000);
        engine.wal_store.flush(1).unwrap();
        drop(engine);
        let restored = engine_with_cache(dir.path(), "cache-b", cache_bytes);
        restored.shards.with_state(1, |shard| {
            let shard = shard.unwrap();
            assert_eq!(shard.strings().len(), live);
            assert!(shard.expires_at_ms().is_empty());
            for key in &cold_keys {
                assert!(!shard.strings().contains_key(key.as_str()));
            }
            for key in &hot_keys {
                assert!(!shard.strings().contains_key(key.as_str()));
            }
        });
        if live > 0 {
            for index in 0..live {
                if cache_bytes < 128 * 1024 * 1024
                    && index != 0
                    && index != live / 2
                    && index != live - 1
                {
                    continue;
                }
                let response = restored.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: format!("live-{index:08}"),
                    },
                });
                assert!(response.status.ok);
                assert_eq!(
                    response.response,
                    CommandResponse::Bytes {
                        value: Some(live_value(index))
                    }
                );
            }
            eprintln!(
                "EXPIRY_RESTORE live={live} verified={} cache_capacity={cache_bytes}",
                if cache_bytes >= 128 * 1024 * 1024 {
                    live
                } else {
                    3
                }
            );
        }
    }
}

#[test]
fn mixed_hot_and_cold_expiry_keeps_due_work_independent_of_live_population() {
    mixed_expiry_scale(&[0, 2000, 20_000], 64 * 1024);
}

#[test]
#[ignore = "release-scale maintenance validation"]
fn mixed_hot_and_cold_expiry_at_a_hundred_thousand_live_objects() {
    mixed_expiry_scale(&[0, 100_000], 64 * 1024);
}

#[test]
#[ignore = "large resident-cache expiry measurement"]
fn mixed_hot_and_cold_expiry_with_a_large_resident_cache() {
    mixed_expiry_scale(&[0, 100_000], 128 * 1024 * 1024);
}

#[test]
fn bounded_due_window_resumes_after_selection_and_wraps_to_new_earlier_deadlines() {
    use std::cell::Cell;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    engine.shards.with_state_mut(1, |shard| {
        let shard = shard.unwrap();
        for index in 0..16 {
            set_expiry(shard, format!("cold-{index:02}"), 2);
        }
        set_expiry(shard, "hot-first".into(), 3);
        set_expiry(shard, "hot-second".into(), 4);
        set_expiry(shard, "hot-future".into(), 6);

        let visits = Cell::new(0);
        let keep = |key: &str| {
            visits.set(visits.get() + 1);
            key.starts_with("hot-")
        };

        let (selected, cursor) = due_window_after(shard, 5, 1, 1, None, keep);
        assert!(selected.is_empty());
        assert_eq!(visits.replace(0), 16);
        assert_eq!(cursor.as_ref().map(|(ttl, key)| (*ttl, key.as_ref())),
            Some((2, "cold-15")));

        let (selected, cursor) = due_window_after(shard, 5, 1, 1, cursor.as_ref(), keep);
        assert_eq!(selected, vec![("hot-first".to_owned(), 3)]);
        assert_eq!(visits.replace(0), 1);
        assert_eq!(cursor.as_ref().map(|(ttl, key)| (*ttl, key.as_ref())),
            Some((3, "hot-first")));

        assert!(clear_expiry(shard, "hot-first"));
        set_expiry(shard, "hot-earlier".into(), 1);
        let (selected, cursor) = due_window_after(shard, 5, 1, 1, cursor.as_ref(), keep);
        assert_eq!(selected, vec![("hot-second".to_owned(), 4)]);
        assert_eq!(visits.replace(0), 1);
        assert!(cursor.is_none());

        assert!(clear_expiry(shard, "hot-second"));
        let (selected, _) = due_window_after(shard, 5, 1, 1, cursor.as_ref(), keep);
        assert_eq!(selected, vec![("hot-earlier".to_owned(), 1)]);
        assert_eq!(visits.get(), 1);
    });
}

#[test]
fn bounded_expiry_resumes_past_a_released_prefix_when_cold_expiry_is_disabled() {
    assert_bounded_expiry_crosses_residency_prefix(false);
}

#[test]
fn bounded_expiry_resumes_past_a_resident_prefix_when_hot_expiry_is_disabled() {
    assert_bounded_expiry_crosses_residency_prefix(true);
}

#[test]
fn scheduled_cold_expiry_does_not_borrow_the_hot_scan_budget() {
    assert_bounded_expiry_crosses_residency_prefix_with_hot_limit(true, 100);
}

fn assert_bounded_expiry_crosses_residency_prefix(cold_target: bool) {
    assert_bounded_expiry_crosses_residency_prefix_with_hot_limit(
        cold_target, usize::from(!cold_target),
    );
}

fn assert_bounded_expiry_crosses_residency_prefix_with_hot_limit(
    cold_target: bool,
    hot_limit: usize,
) {
    const PREFIX: usize = 1_025;
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "cache");
    let hot = "late-due";
    let hot_bucket = engine.routing_bucket_for_key(1, hot);
    let cold: Vec<_> = (0..)
        .map(|index| format!("cold-{index:04}"))
        .filter(|key| engine.routing_bucket_for_key(1, key) != hot_bucket)
        .take(PREFIX)
        .collect();
    seed(&engine, cold.iter().map(String::as_str).chain([hot]).map(|key| {
        Command::StringSet { key: key.to_owned(), value: vec![b'v'; 1024] }
    }).collect());
    let dump = engine.create_bucket_dump_manifest(1, []).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &dump);
    let mut buckets: Vec<_> = cold.iter().map(|key| engine.routing_bucket_for_key(1, key)).collect();
    buckets.sort_unstable();
    buckets.dedup();
    {
        engine.shards.with_state_mut(1, |shard| {
            let shard = shard.unwrap();
            let to_release = if cold_target { &[hot_bucket][..] } else { &buckets };
            let released = storage_bucket_internals::release_bucket_blocks(shard, to_release);
            assert_eq!(released.released_buckets.len(), to_release.len());
            for key in &cold {
                set_expiry(shard, key.clone(), 1);
                assert_eq!(recovery_sweep_compact::expiry_record_is_hot(shard, key), cold_target);
            }
            set_expiry(shard, hot.to_owned(), 2);
            assert_eq!(recovery_sweep_compact::expiry_record_is_hot(shard, hot), !cold_target);
        });
    }
    let request = ShardExpirySweepRequest {
        shard_id: 1,
        max_hot_buckets_per_round: hot_limit,
        max_cold_buckets_per_round: if hot_limit > 1 { 5 } else { 1 },
        load_cold_buckets: cold_target,
        ..Default::default()
    };
    let before = engine.block_store.stats().bytes_read;
    if hot_limit > 1 {
        let wal_before = engine.write_ahead_log_store().cached_last_sequence(1);
        let disabled = engine.sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
            max_hot_buckets_per_round: 0, max_cold_buckets_per_round: 0, ..request.clone()
        }).unwrap();
        assert_eq!((disabled.hot_buckets_scanned, disabled.cold_buckets_scanned,
            disabled.scanned_records, disabled.expired_records_removed), (0, 0, 0, 0));
        assert_eq!(engine.write_ahead_log_store().cached_last_sequence(1), wal_before);
    }
    let first = engine.sweep_expired_records_for_maintenance(request.clone()).unwrap();
    if hot_limit > 1 {
        engine.shards.with_state(1, |state| {
            let shard = state.unwrap();
            let [hot_cursor, cold_cursor] = &shard.expiry_scan_positions;
            // The resident pass filled its 100-selection limit. The cold pass
            // saw no cold keys and stopped at its independent 1,024-entry cap.
            assert_eq!(hot_cursor.as_ref().map(|(at, key)| (*at, key.as_ref())),
                Some((1, cold[99].as_str())));
            assert_eq!(cold_cursor.as_ref().map(|(at, key)| (*at, key.as_ref())),
                Some((1, cold[1023].as_str())));
        });
    }
    assert_eq!(first.cold_buckets_scanned, usize::from(!cold_target));
    let first_removed = if cold_target { hot_limit } else { 0 };
    assert_eq!(first.expired_records_removed, first_removed);
    // Replace a key from the committed hot prefix through the ordinary TTL writer.
    let renewed = if hot_limit > 1 {
        let key = &cold[0];
        engine.shards.with_state(1, |state| {
            assert!(!state.unwrap().strings().contains_key(key.as_str()));
        });
        assert!(engine.execute_durable(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSetEx {
                key: key.clone(), value: b"renewed".to_vec(), ttl_ms: 3_600_000,
            },
        }).status.ok);
        Some(engine.shards.with_state(1, |state| {
            state.unwrap().expires_at_ms()[key.as_str()]
        }))
    } else {
        None
    };
    let second = engine.sweep_expired_records_for_maintenance(request).unwrap();
    assert_eq!(second.cold_buckets_scanned, 1);
    let second_hot_removed = if cold_target { hot_limit } else { 0 };
    assert_eq!(second.expired_records_removed, second_hot_removed + 1);
    assert_eq!(engine.block_store.stats().bytes_read, before);
    let retained = PREFIX - first_removed - second_hot_removed + usize::from(renewed.is_some());
    let assert_survivors = |engine: &TemporalEngine| engine.shards.with_state(1, |shard| {
        let shard = shard.unwrap();
        assert!(!shard.strings().contains_key(hot));
        if let Some(deadline) = renewed {
            assert_eq!(shard.expires_at_ms()[cold[0].as_str()], deadline);
        }
        assert_eq!(cold.iter().filter(|key| shard.strings().contains_key(key.as_str())).count(), retained);
    });
    assert_survivors(&engine);
    if hot_limit > 1 {
        engine.write_ahead_log_store().flush(1).unwrap();
        drop(engine);
        let reopened = engine_at(dir.path(), "cache-reopened");
        assert_survivors(&reopened);
    }
}

#[test]
fn released_objects_use_the_cold_expiry_policy_without_payload_reload() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "cache-a");
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSetEx {
                    key: "cold-due".to_string(),
                    value: vec![b'v'; 1024],
                    ttl_ms: 1,
                },
            })
            .status
            .ok
    );
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "live".to_string(),
                    value: b"live-value".to_vec(),
                },
            })
            .status
            .ok
    );
    let dump = engine.create_bucket_dump_manifest(1, []).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &dump);
    let bucket = engine.routing_bucket_for_key(1, "cold-due");
    engine.shards.with_state_mut(1, |shard| {
        let shard = shard.unwrap();
        let released = storage_bucket_internals::release_bucket_blocks(shard, &[bucket]);
        assert_eq!(released.released_buckets, vec![bucket]);
        assert!(shard.strings().contains_key("cold-due"));
    });
    std::thread::sleep(std::time::Duration::from_millis(5));
    let request = reports::StorageManagerCycleRequest {
        shard_id: 1,
        enable_prepare: false,
        enable_wal_reclaim: false,
        enable_evict: false,
        enable_block_reclaim: false,
        enable_block_compaction: false,
        enable_index_gc: false,
        ..reports::StorageManagerCycleRequest::default()
    };
    assert!(request.load_cold_buckets_for_expire);
    let mut blocked_request = request.clone();
    blocked_request.load_cold_buckets_for_expire = false;
    let blocked_cycle = engine.run_storage_manager_cycle(blocked_request);
    assert!(blocked_cycle.completed, "{:?}", blocked_cycle.errors);
    let blocked = blocked_cycle.expiry_report.unwrap();
    assert_eq!(
        blocked.expired_records_removed, 0,
        "released metadata must not be classified as a hot object: {blocked:?}"
    );
    assert_eq!(blocked.hot_buckets_scanned, 0);
    assert_eq!(blocked.cold_buckets_scanned, 1);
    assert_eq!(blocked.skipped_records, 1);
    engine.shards.with_state(1, |shard| {
        let shard = shard.unwrap();
        assert!(shard.strings().contains_key("cold-due"));
        assert!(shard.bucket_index.released_buckets.contains(&bucket));
    });
    let bytes_read = engine.block_store.stats().bytes_read;
    let allowed_cycle = engine.run_storage_manager_cycle(request);
    assert!(allowed_cycle.completed, "{:?}", allowed_cycle.errors);
    let allowed = allowed_cycle.expiry_report.unwrap();
    assert_eq!(allowed.expired_records_removed, 1);
    assert_eq!(allowed.hot_buckets_scanned, 0);
    assert_eq!(allowed.cold_buckets_scanned, 1);
    assert_eq!(
        allowed.loaded_for_expire, 0,
        "retained locators allow a metadata-only delete"
    );
    assert_eq!(engine.block_store.stats().bytes_read, bytes_read);
    engine.shards.with_state(1, |shard| {
        let shard = shard.unwrap();
        assert!(!shard.strings().contains_key("cold-due"));
        assert!(!shard.expires_at_ms().contains_key("cold-due"));
    });
    engine.create_bucket_dump_manifest(1, []).unwrap();
    drop(engine);
    let restored = engine_at(dir.path(), "cache-b");
    assert!(!restored.shards.with_state(1, |shard| {
        shard.unwrap()
            .strings()
            .contains_key("cold-due")
    }));
    let response = restored.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet {
            key: "live".to_string(),
        },
    });
    assert_eq!(
        response.response,
        CommandResponse::Bytes {
            value: Some(b"live-value".to_vec())
        }
    );
}

#[test]
fn periodic_cold_expiry_defaults_match_between_typed_and_serialized_requests() {
    assert!(reports::StorageManagerCycleRequest::default().load_cold_buckets_for_expire);
    let omitted: reports::StorageManagerCycleRequest =
        serde_json::from_value(serde_json::json!({ "shard_id": 1 })).unwrap();
    assert!(omitted.load_cold_buckets_for_expire);
    let disabled: reports::StorageManagerCycleRequest = serde_json::from_value(
        serde_json::json!({ "shard_id": 1, "load_cold_buckets_for_expire": false }),
    )
    .unwrap();
    assert!(!disabled.load_cold_buckets_for_expire);
}

fn mixed_budget_fixture(root: &std::path::Path) -> TemporalEngine {
    let engine = engine_at(root, "cache-budget");
    for key in ["hot-budget-due", "cold-budget-due"] {
        assert!(engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringSetEx { key: key.into(), value: vec![7; 16], ttl_ms: 1 },
        }).status.ok);
    }
    let hot = engine.routing_bucket_for_key(1, "hot-budget-due");
    let cold = engine.routing_bucket_for_key(1, "cold-budget-due");
    assert_ne!(hot, cold);
    engine.shards.with_state_mut(1, |shard| {
        let shard = shard.unwrap();
        let released = storage_bucket_internals::release_bucket_blocks_preserving_inline_pages(
            shard, &[cold],
        );
        assert_eq!(released.released_buckets, vec![cold]);
    });
    engine.write_ahead_log_store().flush(1).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(10));
    engine
}

#[test]
fn expiry_residency_uses_only_exact_records_without_family_key_builds() {
    for (cold_base, cold_family) in [(false, false), (true, false), (false, true), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_at(dir.path(), "residency-cache");
        let base = "residency-base";
        let family = control_state_family_key(ControlStateFamily::Counter, base);
        seed(&engine, [base, family.as_str()].into_iter().map(|key| Command::StringSet {
            key: key.to_owned(), value: b"present".to_vec(),
        }).collect());
        let base_bucket = engine.routing_bucket_for_key(1, base);
        let family_bucket = engine.routing_bucket_for_key(1, &family);
        assert_ne!(base_bucket, family_bucket);
        engine.shards.with_state_mut(1, |shard| {
            let shard = shard.unwrap();
            for (cold, bucket) in [(cold_base, base_bucket), (cold_family, family_bucket)] {
                if cold {
                    let released = storage_bucket_internals::release_bucket_blocks_preserving_inline_pages(shard, &[bucket]);
                    assert_eq!(released.released_buckets, vec![bucket]);
                }
            }
            let before = ASSOCIATED_KEY_BUILDS_FOR_TEST.with(|count| count.get());
            assert_eq!(associated_record_keys(base).len(), 4);
            assert_eq!(ASSOCIATED_KEY_BUILDS_FOR_TEST.with(|count| count.get()), before + 1);
            let before = ASSOCIATED_KEY_BUILDS_FOR_TEST.with(|count| count.get());
            for _ in 0..1024 {
                assert_eq!(recovery_sweep_compact::expiry_record_is_hot(shard, base), !cold_base);
                assert_eq!(recovery_sweep_compact::expiry_record_is_hot(shard, &family), !cold_family);
            }
            assert_eq!(ASSOCIATED_KEY_BUILDS_FOR_TEST.with(|count| count.get()), before,
                "residency classification must not construct associated names");
            assert!(delete_record_exact(shard, base));
            assert!(record_exists_exact(shard, &family));
            assert!(!recovery_sweep_compact::expiry_record_is_hot(shard, base),
                "an absent record cannot inherit a related record's residency");
        });
    }
}

#[test]
fn hot_expiry_proceeds_while_an_independently_live_related_record_is_cold() {
    for expire_family in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_at(dir.path(), "hot-due-cache");
        let base = "hot-due-base".to_string();
        let family = control_state_family_key(ControlStateFamily::Counter, &base);
        let (due, live) = if expire_family { (&family, &base) } else { (&base, &family) };
        seed(&engine, [&base, &family].into_iter().map(|key| Command::StringSetEx {
            key: key.clone(), value: key.as_bytes().to_vec(), ttl_ms: 60_000,
        }).collect());
        seed(&engine, vec![Command::StringSetEx {
            key: due.clone(), value: due.as_bytes().to_vec(), ttl_ms: 1,
        }]);
        if !expire_family {
            seed(&engine, vec![Command::StringSetEx {
                key: live.clone(), value: live.as_bytes().to_vec(), ttl_ms: 60_000,
            }]);
        }
        let due_bucket = engine.routing_bucket_for_key(1, due);
        let live_bucket = engine.routing_bucket_for_key(1, live);
        assert_ne!(due_bucket, live_bucket);
        engine.shards.with_state_mut(1, |shard| {
            let shard = shard.unwrap();
            assert!(shard.strings().contains_key(due.as_str()));
            assert!(shard.strings().contains_key(live.as_str()));
            let released = storage_bucket_internals::release_bucket_blocks_preserving_inline_pages(shard, &[live_bucket]);
            assert_eq!(released.released_buckets, vec![live_bucket]);
            assert!(!shard.bucket_index.released_buckets.contains(&due_bucket));
        });
        engine.write_ahead_log_store().flush(1).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(10));
        let before = engine.write_ahead_log_store().cached_last_sequence(1);
        let report = engine.sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
            shard_id: 1, max_hot_buckets_per_round: 1, max_cold_buckets_per_round: 0,
            load_cold_buckets: false,
        }).unwrap();
        assert_eq!(report.expired_records_removed, 1);
        assert_eq!(report.hot_buckets_scanned, 1);
        assert_eq!(report.cold_buckets_scanned, 0);
        assert_eq!(report.loaded_for_expire, 0);
        engine.shards.with_state(1, |shard| {
            let shard = shard.unwrap();
            assert!(!shard.strings().contains_key(due.as_str()));
            assert!(shard.strings().contains_key(live.as_str()));
            assert!(shard.bucket_index.released_buckets.contains(&live_bucket));
        });
        let wal = engine.write_ahead_log_store();
        let (records, truncated) = wal.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        let deleted: Vec<_> = records.iter().filter(|(_, record)| record.sequence > before)
            .flat_map(|(_, record)| record.outcomes.iter().map(|item| item.object_key.as_str())).collect();
        assert_eq!(deleted, vec![due.as_str()]);
        wal.flush(1).unwrap();
        drop(wal);
        drop(engine);
        let restored = TemporalEngine::with_local_dirs(64 * 1024,
            dir.path().join("fresh-cache"), dir.path().join("blocks"), dir.path().join("indexes"));
        restored.load_shard(1);
        for (key, expected) in [(due, None), (live, Some(live.as_bytes().to_vec()))] {
            let response = restored.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringGet { key: key.clone() },
            });
            assert!(response.status.ok);
            assert_eq!(response.response, CommandResponse::Bytes { value: expected });
        }
    }
}

/// THE PERIODIC IN-MEMORY EXPIRE IS A BUCKET CURSOR: `limit` buckets a round, every object in
/// each in-memory bucket checked against its own deadline, and a restart after an empty scan.
///
/// Every key is due, and the keys spread over far more than `LIMIT` buckets. So round one must
/// scan exactly `LIMIT` buckets and remove exactly the due keys that route into the first
/// `LIMIT` buckets in bucket order, no more. Later rounds walk on until a scan comes back empty,
/// which resets the cursor, and by then every due key is gone. Run on the default (sync) write
/// path and on the async path, because the scan finds an object through its bucket's entries.
#[test]
fn the_periodic_in_memory_expire_walks_a_bucket_cursor_and_restarts_after_an_empty_scan() {
    const LIMIT: usize = 100;
    const KEYS: usize = 3_000;
    for async_path in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let engine = if async_path {
            engine_at(dir.path(), "cursor")
        } else {
            let engine = TemporalEngine::with_local_dirs(
                64 * 1024, dir.path().join("cursor"), dir.path().join("blocks"),
                dir.path().join("indexes"),
            );
            engine.load_shard(1);
            engine
        };
        for chunk in (0..KEYS).collect::<Vec<_>>().chunks(500) {
            let response = engine.batch_execute(crate::types::BatchExecuteRequest {
                shard_id: 1,
                commands: chunk.iter().map(|index| Command::StringSetEx {
                    key: format!("cursor-{index:06}"), value: vec![b'v'; 16], ttl_ms: 1,
                }).collect(),
            });
            assert!(response.status.ok, "seed write failed: {:?}", response.status);
        }
        std::thread::sleep(std::time::Duration::from_millis(20));

        let (buckets, first_window_keys) = engine.shards.with_state(1, |shard| {
            let shard = shard.unwrap();
            let (start, end) = shard.routing_range();
            let first: std::collections::BTreeSet<u32> =
                shard.bucket_index.bucket_map.iter().map(|(bucket, _)| *bucket).take(LIMIT).collect();
            let keys = (0..KEYS)
                .filter(|index| {
                    let key = format!("cursor-{index:06}");
                    first.contains(&crate::engine::hashing::block_routing_bucket(&key, start, end))
                })
                .count();
            (shard.bucket_index.bucket_map.len(), keys)
        });
        assert!(
            buckets > 2 * LIMIT,
            "async={async_path}: the fixture holds only {buckets} buckets; it must span several \
             rounds or a whole-shard walk passes"
        );
        assert!(first_window_keys > 0 && first_window_keys < KEYS);

        let round = || engine.sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
            shard_id: 1, max_hot_buckets_per_round: LIMIT, max_cold_buckets_per_round: 0,
            load_cold_buckets: false,
        }).unwrap();
        let first = round();
        assert_eq!(
            (first.hot_buckets_scanned, first.expired_records_removed),
            (LIMIT, first_window_keys),
            "async={async_path}: round one must scan exactly {LIMIT} buckets and remove exactly \
             the due keys in them"
        );

        let mut removed = first.expired_records_removed;
        let mut rounds = 1usize;
        loop {
            let report = round();
            rounds += 1;
            removed += report.expired_records_removed;
            if report.hot_buckets_scanned == 0 {
                break;
            }
            assert!(report.hot_buckets_scanned <= LIMIT);
            assert!(rounds <= buckets / LIMIT + 2, "async={async_path}: the cursor never reached the end");
        }
        assert_eq!(removed, KEYS, "async={async_path}: a full pass did not expire every due key");
        assert_eq!(rounds, buckets.div_ceil(LIMIT) + 1, "async={async_path}: one empty scan ends a pass");
        assert!(
            engine.shards.with_state(1, |shard| {
                crate::engine::recovery_sweep_compact::hot_expiry_bucket_cursor(shard.unwrap())
            }).is_none(),
            "async={async_path}: an empty scan must reset the cursor"
        );
    }
}

#[test]
fn maintenance_zero_expiry_budgets_leave_both_residency_classes_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let engine = mixed_budget_fixture(dir.path());
    let wal = engine.write_ahead_log_store().stats(1);
    let invalidations = engine.cache().stats().invalidations;
    let report = engine.sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
        shard_id: 1, load_cold_buckets: true, ..Default::default()
    }).unwrap();
    assert_eq!(report.expired_records_removed, 0);
    assert_eq!(report.scanned_records, 0);
    assert_eq!(report.loaded_for_expire, 0);
    assert_eq!(engine.write_ahead_log_store().stats(1).writes, wal.writes);
    assert_eq!(engine.cache().stats().invalidations, invalidations);
    engine.shards.with_state(1, |shard| {
        let shard = shard.unwrap();
        assert_eq!(shard.expires_at_ms().len(), 2);
        assert_eq!(shard.strings().len(), 2);
    });
    assert_eq!(engine.sweep_expired_records(1).unwrap().expired_records_removed, 2,
               "the explicit manual sweep must still find both due records");
}

#[test]
fn maintenance_zero_expiry_budget_disables_only_the_requested_residency_class() {
    for (hot_limit, cold_limit, removed, retained) in [
        (1, 0, "hot-budget-due", "cold-budget-due"),
        (0, 1, "cold-budget-due", "hot-budget-due"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let engine = mixed_budget_fixture(dir.path());
        let report = engine.sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
            shard_id: 1, max_hot_buckets_per_round: hot_limit,
            max_cold_buckets_per_round: cold_limit, load_cold_buckets: true,
        }).unwrap();
        assert_eq!(report.expired_records_removed, 1);
        assert_eq!(report.hot_buckets_scanned, hot_limit);
        assert_eq!(report.cold_buckets_scanned, cold_limit);
        assert_eq!(report.loaded_for_expire, 0);
        engine.shards.with_state(1, |shard| {
            let shard = shard.unwrap();
            assert!(!shard.strings().contains_key(removed));
            assert!(shard.strings().contains_key(retained));
            assert!(shard.expires_at_ms().contains_key(retained));
        });
        assert_eq!(engine.sweep_expired_records(1).unwrap().expired_records_removed, 1);
    }
}

#[test]
fn operator_cycle_zero_expiry_budgets_preserve_due_records_for_a_later_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let engine = mixed_budget_fixture(dir.path());
    let wal = engine.write_ahead_log_store().stats(1);
    let report = engine.run_storage_manager_cycle(reports::StorageManagerCycleRequest {
        shard_id: 1, enable_prepare: false, enable_wal_reclaim: false, enable_evict: false,
        enable_expire: true, enable_block_reclaim: false, enable_block_compaction: false,
        enable_index_gc: false, min_undumped_wal_records: u64::MAX,
        min_undumped_wal_bytes: u64::MAX, max_expire_hot_buckets_per_round: 0,
        max_expire_cold_buckets_per_round: 0, ..Default::default()
    });
    assert!(report.completed, "{:?}", report.errors);
    assert_eq!(report.expiry_report.unwrap().expired_records_removed, 0);
    assert_eq!(engine.write_ahead_log_store().stats(1).writes, wal.writes);
    assert_eq!(engine.sweep_expired_records(1).unwrap().expired_records_removed, 2);
}

#[test]
fn explicit_sweep_zero_expiry_limits_keep_their_unbounded_meaning() {
    let dir = tempfile::tempdir().unwrap();
    let engine = mixed_budget_fixture(dir.path());
    let report = engine.sweep_expired_records_with_request(ShardExpirySweepRequest {
        shard_id: 1, load_cold_buckets: true, ..Default::default()
    }).unwrap();
    assert_eq!(report.expired_records_removed, 2);
    assert_eq!(report.hot_buckets_scanned, 1);
    assert_eq!(report.cold_buckets_scanned, 1);
}
