// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

fn engine_at(root: &std::path::Path, cache: &str) -> TemporalEngine {
    engine_with_cache(root, cache, 64 * 1024)
}

fn engine_with_cache(root: &std::path::Path, cache: &str, cache_bytes: usize) -> TemporalEngine {
    engine_over(root, cache, cache_bytes, Some((0, 7)))
}

/// A shard spread over the whole routing range, for a test that needs far more buckets than a
/// round covers.
fn engine_wide_at(root: &std::path::Path, cache: &str) -> TemporalEngine {
    engine_over(root, cache, 64 * 1024, None)
}

fn engine_over(
    root: &std::path::Path, cache: &str, cache_bytes: usize, buckets: Option<(u32, u32)>,
) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs_block_store_options_and_disk_cache(
        cache_bytes,
        root.join(cache),
        root.join("blocks"),
        root.join("indexes"),
        crate::block_store::BlockStoreOptions::default(),
        false,
    );
    // EIGHT ROUTING BUCKETS, as these tests are written for: they pick keys that land in a chosen
    // bucket and sweep eight buckets a round. `load_shard` spreads a shard over the whole u32 range,
    // where a key lands in a chosen bucket about once in four billion tries.
    match buckets {
        Some((start, end)) => {
            let loaded = engine.load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1,
                load_version: 0,
                local_node_id: None,
                shard_uri: String::new(),
                start_routing_bucket: start,
                end_routing_bucket: end,
                readonly: false,
                table_name: String::new(),
            });
            assert!(loaded.status.ok, "load shard 1: {:?}", loaded.status);
        }
        None => {
            engine.load_shard(1);
        }
    }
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
        // The single-barrier path (the default) writes an expiry round's log and nothing else --
        // the index only picks up the deletions through the next dump. This fixture measures the
        // round's OWN index-log delta, so it needs that delta actually written.
        engine.write_expiry_index_delta_for_test();
        seed(
            &engine,
            (0..live)
                .map(|index| Command::StringSet {
                    key: format!("live-{index:08}"),
                    value: live_value(index),
                })
                .collect(),
        );
        // The shard has exactly 8 routing buckets. An open hash search for a "hot" key outside
        // whatever buckets the cold keys land in never terminates: 32 keys into 8 buckets covers
        // every one of them (confirmed: cold-due-00000000..31 hashes to all of {0..=7}), leaving
        // no bucket free. Bucket 7 is reserved for the hot keys alone, and the cold keys are
        // forced into the other 7, so releasing only those 7 leaves bucket 7 -- and the hot keys
        // in it -- resident.
        const HOT_BUCKET: u32 = 7;
        let cold_per_bucket = [5usize, 5, 5, 5, 4, 4, 4];
        let cold_keys: Vec<_> = (0u32..7)
            .zip(cold_per_bucket)
            .flat_map(|(bucket, count)| keys_in_bucket(&engine, &format!("cold-due-b{bucket}-"), bucket, count))
            .collect();
        let cold_buckets: BTreeSet<_> = (0u32..7).collect();
        let hot_keys: Vec<_> = keys_in_bucket(&engine, "hot-due", HOT_BUCKET, HOT);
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
        eprintln!("EXPIRY_PHASE live={live} hold_us={} select_us={} delete_us={} invalidate_us={} wal_us={} checkpoint_us={}", hold_ns / 1000, select_ns / 1000, delete_ns / 1000, invalidate_ns / 1000, wal_ns / 1000, checkpoint_ns / 1000);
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

/// AN EXPIRE ROUND'S DELETIONS BECOME DURABLE WITH NO LATER WRITE.
///
/// The round appends its tombstones unsynced and then commits its log without waiting
/// (`request_background_flush`). Here one due key is removed by one periodic round and nothing
/// is written afterwards. Within the loop flusher's ticks the shard's durable sequence must reach
/// the round's last record. Without the end-of-round commit nothing enrolls the shard, and the
/// tail stays unsynced until some later write's barrier.
#[test]
fn an_expire_rounds_deletions_become_durable_with_no_later_write() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
    );
    engine.load_shard(1);
    assert!(engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSetEx { key: "due".into(), value: b"v".to_vec(), ttl_ms: 1 },
    }).status.ok);
    std::thread::sleep(std::time::Duration::from_millis(20));
    let wal = engine.write_ahead_log_store();
    let before = wal.cached_last_sequence(1);

    let report = engine.sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
        shard_id: 1, max_hot_buckets_per_round: 100, max_cold_buckets_per_round: 0,
        load_cold_buckets: false,
    }).unwrap();
    assert_eq!(report.expired_records_removed, 1, "the fixture's key was not expired: {report:?}");
    let last = wal.cached_last_sequence(1);
    assert!(last > before, "the round appended no record ({before} -> {last})");

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    let mut durable = wal.durable_sequence_for_test(1);
    while durable < last && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(5));
        durable = wal.durable_sequence_for_test(1);
    }
    assert!(
        durable >= last,
        "the round's deletions (through sequence {last}) were not synced with no later write; \
         durable sequence is {durable}"
    );
}

/// A READ OF AN EXPIRED KEY ANSWERS ABSENT AND CHANGES NOTHING; THE EXPIRER REMOVES IT.
///
/// The read hides the key: the answer is the one a missing key gets, the record and its deadline
/// stay in the shard, no log record is written, no cached block is retired, and the read reports
/// no mutation. Only the periodic expirer (or a write to the key) removes it, and one round does.
#[test]
fn a_read_hides_an_expired_key_and_the_expirer_removes_it() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
    );
    engine.load_shard(1);
    assert!(engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: "hidden".into(), value: b"v".to_vec() },
    }).status.ok);
    // A deadline already in the past, written straight into the shard so no command sees it first.
    engine.shards.with_state_mut(1, |shard| {
        let shard = shard.expect("shard 1 is loaded");
        let past = crate::engine::resolve_now_ms().saturating_sub(60_000);
        crate::engine::set_expiry(shard, "hidden".to_string(), past);
    });
    let held = |engine: &TemporalEngine| {
        engine.shards.with_state(1, |shard| {
            let shard = shard.expect("shard 1 is loaded");
            (shard.strings().contains_key("hidden"), shard.expires_at_ms().contains_key("hidden"))
        })
    };
    assert_eq!(held(&engine), (true, true), "DENOMINATOR: the record and its deadline are held");

    let wal = engine.write_ahead_log_store();
    let before = wal.cached_last_sequence(1);
    let invalidations = engine.cache().stats().invalidations;

    // ---- THE READ, AT THE EXECUTOR: absent, and no mutation reported ----------------------
    let outcome = engine.shards.with_state_mut(1, |shard| {
        let shard = shard.expect("shard 1 is loaded");
        let (start, end) = shard.routing_range();
        execute_on_shard(
            &engine.cache.for_shard(1),
            &engine.block_store,
            0,
            false,
            false,
            false,
            0,
            false,
            false,
            false,
            1,
            start,
            end,
            shard,
            Command::StringGet { key: "hidden".into() },
        )
    });
    assert_eq!(outcome.response, CommandResponse::Bytes { value: None });
    assert!(!outcome.mutated, "a read of an expired key reported a mutation");

    // ---- THE READS, THROUGH THE ENGINE: the absent answers, and still nothing written -------
    let get = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet { key: "hidden".into() },
    });
    assert!(get.status.ok, "{:?}", get.status);
    assert_eq!(get.response, CommandResponse::Bytes { value: None });
    let exists = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::CommonExists { key: "hidden".into() },
    });
    assert_eq!(exists.response, CommandResponse::Integer { value: 0 });
    let ttl = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::CommonTtl { key: "hidden".into() },
    });
    assert_eq!(ttl.response, CommandResponse::Integer { value: -2 });

    assert_eq!(
        held(&engine),
        (true, true),
        "a read removed the expired key; only the expirer and a write may remove it"
    );
    assert_eq!(
        wal.cached_last_sequence(1),
        before,
        "a read of an expired key wrote a log record"
    );
    assert_eq!(
        engine.cache().stats().invalidations,
        invalidations,
        "a read of an expired key retired cached blocks"
    );

    // ---- ONE PERIODIC ROUND REMOVES IT ----------------------------------------------------
    let report = engine.sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
        shard_id: 1, max_hot_buckets_per_round: 100, max_cold_buckets_per_round: 0,
        load_cold_buckets: false,
    }).unwrap();
    assert_eq!(report.expired_records_removed, 1, "the round did not remove the key: {report:?}");
    assert_eq!(held(&engine), (false, false), "the round left the record or its deadline");
    assert!(
        wal.cached_last_sequence(1) > before,
        "the round's removal wrote no log record"
    );
}

/// ON THE SINGLE-BARRIER PATH AN EXPIRE ROUND WRITES NO INDEX RECORD, AND THE KEY STAYS GONE.
///
/// The round writes its log only. A load starts from the base image's anchor and replays the log,
/// so the deletion is re-derived from the round's WAL record even though no index record names
/// it, and an ordinary write after the round does not bring the key back. Here: a due key is
/// expired by one periodic round, an unrelated key is written after it, nothing is dumped, and
/// the engine is reopened over the same directories.
#[test]
fn an_expired_key_stays_gone_across_a_restart_with_no_index_record_and_no_dump() {
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
        );
        engine.load_shard(1);
        engine
    };
    let engine = open();
    assert!(engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSetEx { key: "due".into(), value: b"v".to_vec(), ttl_ms: 1 },
    }).status.ok);
    std::thread::sleep(std::time::Duration::from_millis(20));
    let report = engine.sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
        shard_id: 1, max_hot_buckets_per_round: 100, max_cold_buckets_per_round: 0,
        load_cold_buckets: false,
    }).unwrap();
    assert_eq!(report.expired_records_removed, 1, "{report:?}");
    assert!(engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: "after".into(), value: b"w".to_vec() },
    }).status.ok);
    engine.write_ahead_log_store().flush(1).unwrap();
    drop(engine);

    let reopened = open();
    reopened.shards.with_state(1, |shard| {
        let shard = shard.expect("shard 1 reloaded");
        assert!(!shard.strings().contains_key("due"), "the expired key came back after a restart");
        assert!(!shard.expires_at_ms().contains_key("due"), "its deadline came back after a restart");
        assert!(shard.strings().contains_key("after"), "the write after the round was lost");
    });
}

/// Keys of the form `{prefix}-{n}` that route into `bucket`, `count` of them.
fn keys_in_bucket(engine: &TemporalEngine, prefix: &str, bucket: u32, count: usize) -> Vec<String> {
    let keys: Vec<String> = (0..2_000_000)
        .map(|index| format!("{prefix}-{index:06}"))
        .filter(|key| engine.routing_bucket_for_key(1, key) == bucket)
        .take(count)
        .collect();
    assert_eq!(keys.len(), count, "found {} of {count} `{prefix}` keys that route into bucket {bucket}", keys.len());
    keys
}

/// The two keys of the mixed-budget fixture: the hot one routes into bucket 0 and the cold one into
/// bucket 1, so the in-memory cursor (ascending bucket order) meets the hot bucket first.
fn budget_keys(engine: &TemporalEngine) -> (String, String) {
    (
        keys_in_bucket(engine, "hot-budget-due", 0, 1).remove(0),
        keys_in_bucket(engine, "cold-budget-due", 1, 1).remove(0),
    )
}

/// Runs `body` on its own thread and FAILS the test, naming the last step the body reached, if it does
/// not finish within `seconds`. A test that waits on something that never happens would otherwise hang
/// the whole library run with no failure to read.
fn finish_within(seconds: u64, body: impl FnOnce(&dyn Fn(&'static str)) + Send + 'static) {
    let step = std::sync::Arc::new(std::sync::Mutex::new("start"));
    let (done, finished) = std::sync::mpsc::channel();
    let mark = std::sync::Arc::clone(&step);
    std::thread::spawn(move || {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            body(&|label| *mark.lock().unwrap() = label)
        }));
        let _ = done.send(result);
    });
    match finished.recv_timeout(std::time::Duration::from_secs(seconds)) {
        Ok(Ok(())) => {}
        Ok(Err(panic)) => std::panic::resume_unwind(panic),
        Err(_) => panic!(
            "the test did not finish within {seconds} s; the last step it reached was {:?}",
            *step.lock().unwrap()
        ),
    }
}

/// The earliest deadline of every object in `bucket`, computed WITHOUT the bucket-grouped view:
/// each written key that still holds a value contributes its deadline, or 0 when it has none.
fn oracle_min_ttl(engine: &TemporalEngine, keys: &[String]) -> u64 {
    engine.shards.with_state(1, |shard| {
        let shard = shard.unwrap();
        keys.iter()
            .filter(|key| shard.strings().contains_key(key.as_str()))
            .map(|key| shard.expires_at_ms().get(key.as_str()).copied().unwrap_or(0))
            .min()
            .unwrap_or(0)
    })
}

fn view_min_ttl(engine: &TemporalEngine, bucket: u32) -> u64 {
    engine.shards.with_state(1, |shard| {
        recovery_sweep_compact::bucket_min_ttl(shard.unwrap(), bucket)
    })
}

fn release(engine: &TemporalEngine, bucket: u32) {
    let dump = engine.create_bucket_dump_manifest(1, []).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &dump);
    engine.shards.with_state_mut(1, |shard| {
        let released = storage_bucket_internals::release_bucket_blocks(shard.unwrap(), &[bucket]);
        assert_eq!(released.released_buckets, vec![bucket], "the fixture bucket was not released");
    });
}

/// A BUCKET'S EARLIEST DEADLINE STAYS EXACT ACROSS WRITE, OVERWRITE, DELETE, RELEASE AND RELOAD.
///
/// At every step the view's answer (`bucket_min_ttl`) is compared with an oracle that never reads
/// the view: the minimum, over every key in the bucket that still holds a value, of its deadline,
/// with a key that has no deadline counting as 0.
#[test]
fn a_buckets_earliest_deadline_stays_exact_across_write_overwrite_delete_release_and_reload() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "min-ttl");
    let bucket = engine.routing_bucket_for_key(1, "anchor");
    let keys = keys_in_bucket(&engine, "same", bucket, 3);
    let (first, second, untimed) = (&keys[0], &keys[1], &keys[2]);
    let run = |command: Command| {
        assert!(engine.execute(ExecuteRequest { shard_id: 1, command }).status.ok);
    };
    let check = |step: &str| {
        let (view, oracle) = (view_min_ttl(&engine, bucket), oracle_min_ttl(&engine, &keys));
        assert_eq!(view, oracle, "after {step}: the view says {view}, the objects say {oracle}");
    };

    run(Command::StringSetEx { key: first.clone(), value: b"a".to_vec(), ttl_ms: 600_000 });
    run(Command::StringSetEx { key: second.clone(), value: b"b".to_vec(), ttl_ms: 900_000 });
    check("two timed writes");
    assert_ne!(view_min_ttl(&engine, bucket), 0);
    run(Command::CommonExpire { key: first.clone(), ttl_ms: 1_200_000 });
    check("the earliest key's deadline moved later");
    run(Command::StringSet { key: untimed.clone(), value: b"c".to_vec() });
    check("an object with no deadline joined the bucket");
    assert_eq!(view_min_ttl(&engine, bucket), 0, "one untimed object makes the earliest deadline 0");
    run(Command::StringDelete { key: untimed.clone() });
    check("the untimed object was deleted");
    run(Command::StringDelete { key: second.clone() });
    check("the earliest timed key was deleted");
    release(&engine, bucket);
    check("the bucket was released");
    engine.shards.with_state_mut(1, |shard| {
        assert!(storage_bucket_internals::reload_released_bucket(shard.unwrap(), 1, bucket));
    });
    check("the bucket was reloaded");
}

/// THE COLD EXPIRE LOADS A RELEASED BUCKET ONLY WHEN EVERY OBJECT IN IT IS TIMED AND THE EARLIEST
/// DEADLINE HAS PASSED, THEN EXPIRES EVERY DUE OBJECT IN IT.
///
/// Three released buckets: ALL DUE (two due keys) is loaded and emptied; MIXED (one due key and one
/// key with no deadline) has an earliest deadline of 0 and is not loaded, so its due key stays
/// held; FUTURE (one key due in an hour) is not loaded. The cold limit covers all three.
#[test]
fn the_cold_expire_loads_a_released_bucket_only_when_its_earliest_deadline_has_passed() {
    finish_within(180, |step| {
    let dir = tempfile::tempdir().unwrap();
    step("engine opened");
    let engine = engine_at(dir.path(), "cold-scan");
    let buckets: Vec<u32> = {
        let mut seen = Vec::new();
        for index in 0..100_000 {
            let bucket = engine.routing_bucket_for_key(1, &format!("pick-{index}"));
            if !seen.contains(&bucket) {
                seen.push(bucket);
            }
            if seen.len() == 3 {
                break;
            }
        }
        assert_eq!(seen.len(), 3, "100,000 keys routed into only {} buckets", seen.len());
        seen
    };
    step("keys picked");
    let all_due = keys_in_bucket(&engine, "all", buckets[0], 2);
    let mixed = keys_in_bucket(&engine, "mixed", buckets[1], 2);
    let future = keys_in_bucket(&engine, "future", buckets[2], 1);
    let run = |command: Command| {
        assert!(engine.execute(ExecuteRequest { shard_id: 1, command }).status.ok);
    };
    for key in &all_due {
        run(Command::StringSetEx { key: key.clone(), value: b"d".to_vec(), ttl_ms: 1 });
    }
    run(Command::StringSetEx { key: mixed[0].clone(), value: b"d".to_vec(), ttl_ms: 1 });
    run(Command::StringSet { key: mixed[1].clone(), value: b"u".to_vec() });
    run(Command::StringSetEx { key: future[0].clone(), value: b"f".to_vec(), ttl_ms: 3_600_000 });
    step("keys written");
    let dump = engine.create_bucket_dump_manifest(1, []).unwrap();
    step("dump created");
    engine.clear_dumped_bucket_dirty_state(1, &dump);
    step("dump cleared");
    engine.shards.with_state_mut(1, |shard| {
        let released = storage_bucket_internals::release_bucket_blocks(shard.unwrap(), &buckets);
        assert_eq!(released.released_buckets.len(), 3, "the fixture buckets were not released");
    });
    step("buckets released");
    std::thread::sleep(std::time::Duration::from_millis(5));
    let bucket_count = engine.shards.with_state(1, |shard| shard.unwrap().bucket_index.bucket_map.len());

    let bytes_read = engine.block_store.stats().bytes_read;
    step("cold sweep started");
    let report = engine.sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
        shard_id: 1, max_hot_buckets_per_round: 0, max_cold_buckets_per_round: 100,
        load_cold_buckets: true,
    }).unwrap();
    assert_eq!(report.cold_buckets_scanned, bucket_count.min(100));
    assert_eq!(report.loaded_for_expire, 1, "only the all-due bucket may be loaded: {report:?}");
    assert_eq!(report.expired_records_removed, 2);
    assert_eq!(engine.block_store.stats().bytes_read, bytes_read, "a load re-derives; it reads nothing");
    engine.shards.with_state(1, |shard| {
        let shard = shard.unwrap();
        assert!(all_due.iter().all(|key| !shard.strings().contains_key(key.as_str())));
        assert!(!shard.bucket_index.released_buckets.contains(&buckets[0]), "the all-due bucket was loaded");
        assert!(shard.strings().contains_key(mixed[0].as_str()), "a bucket with an untimed object was loaded");
        assert!(shard.bucket_index.released_buckets.contains(&buckets[1]));
        assert!(shard.strings().contains_key(future[0].as_str()));
        assert!(shard.bucket_index.released_buckets.contains(&buckets[2]));
    });
    });
}

#[test]
fn a_released_bucket_is_loaded_and_its_due_object_expired_by_the_cold_scan() {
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
    assert_ne!(engine.routing_bucket_for_key(1, "live"), bucket,
        "the untimed key shares the due key's bucket, which would make its earliest deadline 0");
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
    assert_eq!(blocked.cold_buckets_scanned, 0, "cold expiry was disabled, so nothing is scanned");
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
    assert_eq!(allowed.loaded_for_expire, 1, "the released bucket is loaded, then expired");
    assert_eq!(engine.block_store.stats().bytes_read, bytes_read, "a load re-derives; it reads nothing");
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
    let (hot_key, cold_key) = budget_keys(&engine);
    for key in [hot_key.as_str(), cold_key.as_str()] {
        assert!(engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringSetEx { key: key.into(), value: vec![7; 16], ttl_ms: 1 },
        }).status.ok);
    }
    let hot = engine.routing_bucket_for_key(1, &hot_key);
    let cold = engine.routing_bucket_for_key(1, &cold_key);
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
    // A family key routes with its base, so the two are one bucket: both resident or both released.
    for (cold_base, cold_family) in [(false, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_at(dir.path(), "residency-cache");
        let base = "residency-base";
        let family = control_state_family_key(ControlStateFamily::Counter, base);
        seed(&engine, [base, family.as_str()].into_iter().map(|key| Command::StringSet {
            key: key.to_owned(), value: b"present".to_vec(),
        }).collect());
        let base_bucket = engine.routing_bucket_for_key(1, base);
        let family_bucket = engine.routing_bucket_for_key(1, &family);
        assert_eq!(base_bucket, family_bucket, "a family key routes with its base");
        engine.shards.with_state_mut(1, |shard| {
            let shard = shard.unwrap();
            // base and family route to the SAME bucket (asserted above), and cold_base always
            // equals cold_family in this loop's cases, so releasing it once covers both.
            if cold_base {
                let released = storage_bucket_internals::release_bucket_blocks_preserving_inline_pages(shard, &[base_bucket]);
                assert_eq!(released.released_buckets, vec![base_bucket]);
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
fn hot_expiry_proceeds_while_an_independently_live_record_in_another_bucket_is_cold() {
    // A key and its family keys route into one bucket, so the live record that stays cold is a key
    // of its own, in the other bucket. Both orders of the two buckets are covered.
    for (due_bucket_wanted, live_bucket_wanted) in [(0u32, 1u32), (1, 0)] {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_at(dir.path(), "hot-due-cache");
        let due_key = keys_in_bucket(&engine, "hot-due", due_bucket_wanted, 1).remove(0);
        let live_key = keys_in_bucket(&engine, "hot-live", live_bucket_wanted, 1).remove(0);
        let (due, live) = (&due_key, &live_key);
        seed(&engine, [due, live].into_iter().map(|key| Command::StringSetEx {
            key: key.clone(), value: key.as_bytes().to_vec(), ttl_ms: 60_000,
        }).collect());
        seed(&engine, vec![Command::StringSetEx {
            key: due.clone(), value: due.as_bytes().to_vec(), ttl_ms: 1,
        }]);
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
        // The in-memory scan walks buckets in routing order and still counts a released one it
        // passes over, so a budget of 1 only reaches the due bucket when it happens to sort
        // first. A budget of 2 always covers both of this fixture's buckets, whichever order
        // due_bucket_wanted/live_bucket_wanted picked.
        let report = engine.sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
            shard_id: 1, max_hot_buckets_per_round: 2, max_cold_buckets_per_round: 0,
            load_cold_buckets: false,
        }).unwrap();
        assert_eq!(report.expired_records_removed, 1, "due_bucket_wanted={due_bucket_wanted} live_bucket_wanted={live_bucket_wanted} report={report:?}");
        assert_eq!(report.hot_buckets_scanned, 2, "due_bucket_wanted={due_bucket_wanted} live_bucket_wanted={live_bucket_wanted} report={report:?}");
        assert_eq!(report.cold_buckets_scanned, 0, "due_bucket_wanted={due_bucket_wanted} live_bucket_wanted={live_bucket_wanted} report={report:?}");
        assert_eq!(report.loaded_for_expire, 0, "due_bucket_wanted={due_bucket_wanted} live_bucket_wanted={live_bucket_wanted} report={report:?}");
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
        // `load_shard` spreads a shard over the whole u32 range; this store was written on the
        // 8-bucket range `engine_at` uses, so reopening must ask for that SAME range or the
        // routing-range-mismatch refusal leaves the shard unloaded (every read then fails with
        // shard_not_loaded).
        let restored = engine_with_cache(dir.path(), "fresh-cache", 64 * 1024);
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
            engine_wide_at(dir.path(), "cursor")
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
    for (hot_limit, cold_limit, hot_is_removed) in [(1, 0, true), (0, 2, false)] {
        let dir = tempfile::tempdir().unwrap();
        let engine = mixed_budget_fixture(dir.path());
        let (hot_key, cold_key) = budget_keys(&engine);
        let (removed, retained) = if hot_is_removed {
            (hot_key.as_str(), cold_key.as_str())
        } else {
            (cold_key.as_str(), hot_key.as_str())
        };
        let report = engine.sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
            shard_id: 1, max_hot_buckets_per_round: hot_limit,
            max_cold_buckets_per_round: cold_limit, load_cold_buckets: true,
        }).unwrap();
        assert_eq!(report.expired_records_removed, 1,
                   "hot_limit {hot_limit} cold_limit {cold_limit}: {report:?}");
        assert_eq!(report.hot_buckets_scanned, hot_limit, "hot_limit {hot_limit} cold_limit {cold_limit}: {report:?}");
        assert_eq!(report.cold_buckets_scanned, cold_limit, "hot_limit {hot_limit} cold_limit {cold_limit}: {report:?}");
        // The hot-only round never touches a released bucket; the cold round does, and
        // genuinely reloads it despite the fixture preserving inline pages.
        assert_eq!(report.loaded_for_expire, if hot_is_removed { 0 } else { 1 },
                   "hot_limit {hot_limit} cold_limit {cold_limit}: {report:?}");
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
