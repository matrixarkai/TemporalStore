// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

fn engine_at(root: &std::path::Path, cache: &str) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs_block_store_options_and_disk_cache(
        64 * 1024,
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

fn value(index: usize) -> Vec<u8> {
    let mut bytes = vec![b'v'; 1024];
    bytes[..8].copy_from_slice(&(index as u64).to_le_bytes());
    bytes
}

fn put(engine: &TemporalEngine, key: usize, version: usize) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: format!("key-{key:05}"),
            value: value(version),
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
}

fn get(engine: &TemporalEngine, key: usize, version: usize) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet {
            key: format!("key-{key:05}"),
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
    assert_eq!(
        response.response,
        CommandResponse::Bytes {
            value: Some(value(version))
        }
    );
}

#[test]
fn default_string_writes_bound_cache_without_slab_materialization() {
    const KEYS: usize = 8_192;
    const CACHE_BYTES: u64 = 64 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "cache-a");
    let slab_bytes = engine.block_store.stats().bytes_written;
    for index in 0..KEYS {
        put(&engine, index, index);
    }
    assert_eq!(
        engine.block_store.stats().bytes_written,
        slab_bytes,
        "needed log records must not gain duplicate slab copies because the locator index grew"
    );
    assert_eq!(engine.registration_count_for_test(1), KEYS);
    let stats = engine.cache.stats();
    assert!(stats.memory_bytes > 0);
    assert!(stats.memory_bytes <= CACHE_BYTES, "{:?}", stats);
    assert!(KEYS * value(0).len() > CACHE_BYTES as usize * 100);
    engine.cache.invalidate_shard(1).unwrap();
    assert_eq!(engine.cache.stats().memory_bytes, 0);
    for index in 0..KEYS {
        get(&engine, index, index);
    }
    assert!(engine.cache.stats().memory_bytes <= CACHE_BYTES);
    let (records, bytes) = block_in_wal::decoded_record_cache_shape_for_test();
    assert!(records > 0 && records <= 8);
    assert!(
        bytes > 0 && bytes <= 8 * 2048,
        "the decoded-record cache must not grow with the 8,192-key corpus"
    );
    let dump = engine.create_bucket_dump_manifest(1, []).unwrap();
    assert_eq!(engine.block_store.stats().bytes_written, slab_bytes);
    assert_eq!(dump.wal_sequence, KEYS as u64);
    let plan = engine.storage_wal_reclaim_plan(1, [], []);
    engine.apply_storage_wal_reclaim(plan);
    drop(engine);
    let restored = engine_at(dir.path(), "cache-b");
    for index in 0..KEYS {
        get(&restored, index, index);
    }
    assert_eq!(restored.block_store.stats().bytes_written, slab_bytes);
    assert!(restored.cache.stats().memory_bytes <= CACHE_BYTES);
}

#[test]
fn large_async_strings_keep_log_placement_until_portable_export() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "cache-large");
    let mut expected = vec![b'v'; 2 * 1024 * 1024];
    for index in 0..4u8 {
        expected[0] = index;
        assert!(
            engine
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("large-{index}"),
                        value: expected.clone(),
                    },
                })
                .status
                .ok
        );
        assert!(engine.cache.stats().memory_bytes <= 64 * 1024);
    }
    assert_eq!(engine.block_store.stats().bytes_written, 0);
    assert_eq!(engine.registration_count_for_test(1), 4);
    engine.cache.invalidate_shard(1).unwrap();
    for index in 0..4u8 {
        expected[0] = index;
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet {
                key: format!("large-{index}"),
            },
        });
        assert!(response.status.ok);
        assert_eq!(
            response.response,
            CommandResponse::Bytes {
                value: Some(expected.clone())
            }
        );
        assert!(engine.cache.stats().memory_bytes <= 64 * 1024);
    }
    assert_eq!(engine.block_store.stats().bytes_written, 0);
    drop(engine);
    let engine = engine_at(dir.path(), "cache-large-reopened");
    for index in 0..4u8 {
        expected[0] = index;
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet {
                key: format!("large-{index}"),
            },
        });
        assert!(response.status.ok);
        assert_eq!(
            response.response,
            CommandResponse::Bytes {
                value: Some(expected.clone())
            }
        );
    }
    assert_eq!(engine.block_store.stats().bytes_written, 0);
    assert_eq!(engine.materialize_synthetic_blocks(1), 4);
    assert!(engine.block_store.stats().bytes_written > 0);
    let portable = engine.create_bucket_dump_manifest(1, []).unwrap();
    let target = TemporalEngine::with_local_dirs_block_store_options_and_disk_cache(
        64 * 1024,
        dir.path().join("portable-cache"),
        dir.path().join("portable-blocks"),
        dir.path().join("portable-indexes"),
        crate::block_store::BlockStoreOptions::default(),
        false,
    );
    engine.transfer_fixture_slabs_to(&target);
    drop(engine);
    target.load_shard(1);
    assert_eq!(
        target
            .write_ahead_log_store()
            .stats_without_rescan(1)
            .last_sequence,
        0
    );
    target.install_bucket_dump_manifest(&portable).unwrap();
    for index in 0..4u8 {
        expected[0] = index;
        let response = target.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet {
                key: format!("large-{index}"),
            },
        });
        assert!(response.status.ok);
        assert_eq!(
            response.response,
            CommandResponse::Bytes {
                value: Some(expected.clone())
            }
        );
    }
}

#[test]
fn overwrites_replace_locators_and_dump_retires_deleted_objects() {
    struct ResetWalRoll;
    impl Drop for ResetWalRoll {
        fn drop(&mut self) {
            crate::wal::set_wal_segment_bytes_for_test(None);
        }
    }
    let _reset = ResetWalRoll;
    crate::wal::set_wal_segment_bytes_for_test(Some(16 * 1024));
    const KEYS: usize = 64;
    const WRITES: usize = 8_192;
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "cache");
    for version in 0..WRITES {
        put(&engine, version % KEYS, version);
    }
    assert_eq!(
        engine.registration_count_for_test(1),
        KEYS,
        "locator memory must follow live identities, not append history"
    );
    engine.cache.invalidate_shard(1).unwrap();
    for key in 0..KEYS {
        get(&engine, key, WRITES - KEYS + key);
    }
    for key in 1..KEYS {
        assert!(
            engine
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringDelete {
                        key: format!("key-{key:05}")
                    },
                })
                .status
                .ok
        );
    }
    engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    assert!(engine.list_bucket_dump_manifests(1).is_empty());
    assert_eq!(engine.registration_count_for_test(1), 1);
    assert_eq!(engine.wal_resident_block_count(1), 1);
    // Whole sealed segments can be dropped without decoding individual records.
    // Compare the retained sequence suffix rather than relying on the active-file count.
    let sequences = || {
        let (rows, truncated) = engine.write_ahead_log_store()
            .scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        rows.into_iter().map(|(_, record)| record.sequence).collect::<Vec<_>>()
    };
    let before = sequences();
    assert!(before.len() >= WRITES);
    let reclaim = engine.apply_storage_wal_reclaim(engine.storage_wal_reclaim_plan(1, [], []));
    let after = sequences();
    assert!(reclaim.applied && after.len() < before.len(), "{reclaim:?}");
    assert!(before.ends_with(&after));
    assert!(after.contains(&((WRITES - KEYS + 1) as u64)), "lost the last live write");
    engine.cache.invalidate_shard(1).unwrap();
    get(&engine, 0, WRITES - KEYS);
    assert_eq!(engine.block_store.stats().bytes_written, 0);
    drop(engine);
    let recovered = engine_at(dir.path(), "restart-cache");
    get(&recovered, 0, WRITES - KEYS);
    for key in 1..KEYS {
        let read = recovered.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: format!("key-{key:05}") },
        });
        assert!(read.status.ok);
        assert_eq!(read.response, CommandResponse::Bytes { value: None });
    }
}

#[test]
fn string_write_variants_keep_log_placement_across_the_old_size_boundary() {
    const CLOCK: u64 = 4_000_000_000_000;
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "variants-a");
    let _clock = ReplayClockGuard::enter(Some(CLOCK));
    let mut expected = Vec::new();
    for variant in 0..3 {
        for size in [8191usize, 8192, 8193, 128 * 1024] {
            let key = format!("variant-{variant}-{size}");
            let value: Vec<u8> = (0..size)
                .map(|i| (i.wrapping_mul(17) % 251) as u8)
                .collect();
            let command = match variant {
                0 => Command::StringSet {
                    key: key.clone(),
                    value: value.clone(),
                },
                1 => Command::StringSetEx {
                    key: key.clone(),
                    value: value.clone(),
                    ttl_ms: 60_000,
                },
                _ => Command::StringSetConditional {
                    key: key.clone(),
                    value: value.clone(),
                    ttl_ms: Some(60_000),
                    condition: crate::types::StringSetCondition::IfNotExists,
                    return_old: false,
                    keep_ttl: false,
                },
            };
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command,
            });
            assert!(response.status.ok, "{:?}", response.status);
            let address = engine.string_block_address(1, &key).unwrap();
            assert!(crate::wal_record::is_wal_resident(address.block_slab_id()));
            assert_eq!(address.length() as usize, size);
            expected.push((variant, key, value));
        }
    }
    assert_eq!(engine.block_store.stats().bytes_written, 0);
    assert!(engine.cache.stats().memory_bytes <= 64 * 1024);
    engine.create_bucket_dump_manifest(1, []).unwrap();
    assert_eq!(engine.block_store.stats().bytes_written, 0);
    drop(engine);

    let restored = engine_at(dir.path(), "variants-b");
    let _restored_clock = ReplayClockGuard::enter(Some(CLOCK));
    restored.cache.invalidate_shard(1).unwrap();
    for (variant, key, value) in &expected {
        let response = restored.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: key.clone() },
        });
        assert!(response.status.ok);
        assert_eq!(
            response.response,
            CommandResponse::Bytes {
                value: Some(value.clone())
            }
        );
        if *variant != 0 {
            let response = restored.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::CommonTtl { key: key.clone() },
            });
            assert_eq!(
                response.response,
                CommandResponse::Integer { value: 60_000 }
            );
        }
    }
    assert_eq!(restored.block_store.stats().bytes_written, 0);
    assert!(restored.cache.stats().memory_bytes <= 64 * 1024);

    let _expired_clock = ReplayClockGuard::enter(Some(CLOCK + 60_000));
    for (variant, key, _) in expected {
        let response = restored.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::CommonExists { key },
        });
        assert_eq!(
            response.response,
            CommandResponse::Integer {
                value: i64::from(variant == 0)
            }
        );
    }
}

#[test]
fn other_append_paths_keep_their_existing_large_frame_placement() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "placement-controls");
    let bytes = vec![b'v'; 8192];
    block_in_wal::take_staged();
    for object_id in [None, Some(42)] {
        let address = append_value(
            &engine.cache.for_shard(1),
            &engine.block_store,
            1,
            &bytes,
            object_id,
            Some("field"),
            Some(0),
            true,
        )
        .unwrap();
        assert!(!crate::wal_record::is_wal_resident(address.block_slab_id()));
    }
    let address = append_owned_value_of_object(
        &engine.cache.for_shard(1),
        &engine.block_store,
        1,
        bytes.clone(),
        43,
        0,
        true,
        execute_on_shard::PackedFrameCache::Eager,
        || 1,
    )
    .unwrap();
    assert!(!crate::wal_record::is_wal_resident(address.block_slab_id()));
    let address =
        append_string_value(&engine.cache.for_shard(1), &engine.block_store, 1, bytes, 44, 0, false).unwrap();
    assert!(!crate::wal_record::is_wal_resident(address.block_slab_id()));
    block_in_wal::take_staged();
}

#[test]
fn async_string_staging_reuses_the_owned_value() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "owned-string");
    let bytes = vec![42; 1024 * 1024];
    let payload = bytes.as_ptr();
    block_in_wal::begin_write();
    let address = append_string_value(
        &engine.cache.for_shard(1),
        &engine.block_store,
        1,
        bytes,
        44,
        0,
        true,
    )
    .unwrap();
    assert!(crate::wal_record::is_wal_resident(address.block_slab_id()));
    let staged = block_in_wal::take_staged();
    assert_eq!(staged.len(), 1);
    assert_eq!(staged[0].bytes.as_ptr(), payload);
}

#[test]
fn replicated_insert_only_strings_reload_before_and_after_materialization() {
    let _value_once = value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "raft-cache-before");
    let slab_bytes = engine.block_store.stats().bytes_written;
    let syncs = engine.write_ahead_log_store().stats(1).syncs;
    let leader_stamp = super::now_ms();
    let payloads = [("raft-key-0", 0u8), ("raft-key-1", 255u8)].map(|(key, marker)| {
        let mut bytes = vec![marker; 4_718_592];
        bytes[3] = !marker;
        (key, bytes)
    });
    let requests = payloads
        .iter()
        .enumerate()
        .map(|(index, (key, bytes))| {
            (
                ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSetConditional {
                        key: (*key).to_owned(),
                        value: bytes.clone(),
                        ttl_ms: Some(600_000),
                        condition: crate::types::StringSetCondition::IfNotExists,
                        return_old: false,
                        keep_ttl: false,
                    },
                },
                Some(leader_stamp + index as u64),
            )
        })
        .collect();

    let writes = engine.execute_raft_apply_batch_at(requests);
    assert_eq!(writes.len(), payloads.len());
    for response in writes {
        assert!(response.status.ok, "{response:?}");
        assert_eq!(response.response, CommandResponse::Integer { value: 1 });
    }
    assert!(engine.write_ahead_log_store().stats(1).syncs > syncs);
    assert_eq!(engine.block_store.stats().bytes_written, slab_bytes);
    for (key, _) in &payloads {
        let address = engine.string_block_address(1, key).unwrap();
        assert!(crate::wal_record::is_wal_resident(address.block_slab_id()));
    }
    drop(engine);

    let verify = |engine: &TemporalEngine| {
        engine.cache.invalidate_shard(1).unwrap();
        for (index, (key, bytes)) in payloads.iter().enumerate() {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: (*key).to_owned(),
                },
            });
            assert!(response.status.ok, "{response:?}");
            assert_eq!(
                response.response,
                CommandResponse::Bytes {
                    value: Some(bytes.clone())
                }
            );
            let deadline = engine.shards.with_state(1, |shard| {
                let shard = shard.expect("shard 1 is loaded");
                shard.expires_at_ms().get(*key).copied()
            });
            assert_eq!(deadline, Some(leader_stamp + index as u64 + 600_000));
        }
    };

    let restored = engine_at(dir.path(), "raft-cache-after");
    verify(&restored);
    assert_eq!(restored.materialize_synthetic_blocks(1), payloads.len());
    assert!(restored.block_store.stats().bytes_written > slab_bytes);
    drop(restored);

    let reopened = engine_at(dir.path(), "raft-cache-materialized");
    verify(&reopened);
}

/// EVERY STRING WRITE A RAFT APPLY MAKES keeps its value in the log, not only an insert.
///
/// Set, set with a deadline, an unconditional overwrite that answers the old value, an
/// only-if-present overwrite that keeps the deadline, increment and append all go through the
/// production apply entry. None of them writes a block-store byte, every key's address is
/// log-resident, and each key reads back its latest value after a reopen, and again after the
/// values are moved into blocks and the engine is reopened once more.
#[test]
fn every_replicated_string_write_keeps_its_value_in_the_log() {
    let _value_once = value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "raft-writes-before");
    let slab_bytes = engine.block_store.stats().bytes_written;
    let leader_stamp = super::now_ms();
    let commands = vec![
        Command::StringSet { key: "s-set".to_owned(), value: b"first".to_vec() },
        Command::StringSetEx { key: "s-setex".to_owned(), value: b"armed".to_vec(), ttl_ms: 600_000 },
        Command::StringSetConditional {
            key: "s-set".to_owned(),
            value: b"second".to_vec(),
            ttl_ms: None,
            condition: crate::types::StringSetCondition::Always,
            return_old: true,
            keep_ttl: false,
        },
        Command::StringSetConditional {
            key: "s-setex".to_owned(),
            value: b"kept-deadline".to_vec(),
            ttl_ms: None,
            condition: crate::types::StringSetCondition::IfExists,
            return_old: false,
            keep_ttl: true,
        },
        Command::StringIncrBy { key: "s-incr".to_owned(), increment: 41 },
        Command::StringIncrBy { key: "s-incr".to_owned(), increment: 1 },
        Command::StringAppend { key: "s-append".to_owned(), value: b"ab".to_vec() },
        Command::StringAppend { key: "s-append".to_owned(), value: b"cd".to_vec() },
    ];
    let requests = commands
        .into_iter()
        .enumerate()
        .map(|(index, command)| (ExecuteRequest { shard_id: 1, command }, Some(leader_stamp + index as u64)))
        .collect();
    for response in engine.execute_raft_apply_batch_at(requests) {
        assert!(response.status.ok, "{response:?}");
    }
    assert_eq!(
        engine.block_store.stats().bytes_written,
        slab_bytes,
        "a replicated string write wrote its value to a block instead of keeping it in the log"
    );
    let expected: [(&str, &[u8]); 4] = [
        ("s-set", b"second"),
        ("s-setex", b"kept-deadline"),
        ("s-incr", b"42"),
        ("s-append", b"abcd"),
    ];
    for (key, _) in expected {
        let address = engine.string_block_address(1, key).unwrap();
        assert!(crate::wal_record::is_wal_resident(address.block_slab_id()), "{key} is not log-resident");
    }
    drop(engine);

    let verify = |engine: &TemporalEngine| {
        engine.cache.invalidate_shard(1).unwrap();
        for (key, value) in expected {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: key.to_owned() },
            });
            assert!(response.status.ok, "{response:?}");
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(value.to_vec()) }, "{key}");
        }
        let deadline = engine.shards.with_state(1, |shard| {
            shard.expect("shard 1 is loaded").expires_at_ms().get("s-setex").copied()
        });
        assert_eq!(deadline, Some(leader_stamp + 1 + 600_000), "KEEPTTL dropped the deadline");
    };

    let restored = engine_at(dir.path(), "raft-writes-after");
    verify(&restored);
    assert_eq!(restored.materialize_synthetic_blocks(1), expected.len());
    assert!(restored.block_store.stats().bytes_written > slab_bytes);
    drop(restored);

    let reopened = engine_at(dir.path(), "raft-writes-materialized");
    verify(&reopened);
}
