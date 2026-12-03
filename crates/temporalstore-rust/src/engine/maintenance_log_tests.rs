// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

fn claim_load_request() -> LoadShardRequest {
    LoadShardRequest {
        shard_id: 1,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 0,
        end_routing_bucket: 7,
        readonly: false,
        table_name: String::new(),
    }
}

const CLAIM_VICTIM: &str = "maintenance-claim-victim";

fn clean_expiry_claim_owner(engine: &TemporalEngine) -> (u32, String) {
    assert!(engine.load_shard_with(claim_load_request()).status.ok);
    assert!(engine.execute_durable(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSetEx {
            key: CLAIM_VICTIM.into(), value: b"remove".to_vec(), ttl_ms: 60_000,
        },
    }).status.ok);
    let bucket = engine.routing_bucket_for_key(1, CLAIM_VICTIM);
    let live = (0..1024).map(|n| format!("claim-live-{n}"))
        .find(|key| engine.routing_bucket_for_key(1, key) == bucket).unwrap();
    write(engine, &live, b"keep");
    engine.create_bucket_dump_manifest_and_clear(1, [bucket], true).unwrap();
    engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        // Existing deadline control: make the real TTL record due without sleeping or reading it.
        set_expiry(shard, CLAIM_VICTIM.into(), now_ms().saturating_sub(1).max(1));
        let owner = shard.bucket_index.bucket_map.get(&bucket).unwrap();
        assert!(!owner.dirty());
        assert_eq!(owner.first_dirty_wal_sequence, 0);
        assert!(!shard.dirty_objects.has_bucket(bucket));
        assert!(shard.strings().contains_key(CLAIM_VICTIM));
    });
    (bucket, live)
}

fn sweep_claim_victim(engine: &TemporalEngine) -> Result<ShardExpirySweepReport, Status> {
    engine.sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
        shard_id: 1,
        max_hot_buckets_per_round: 8,
        max_cold_buckets_per_round: 8,
        load_cold_buckets: true,
        ..Default::default()
    })
}

fn assert_deletion_claim(engine: &TemporalEngine, bucket: u32, sequence: u64) {
    engine.shards.with_state(1, |state| {
        let shard = state.unwrap();
        let owner = shard.bucket_index.bucket_map.get(&bucket).unwrap();
        assert!(owner.dirty());
        assert_eq!(owner.first_dirty_wal_sequence, sequence);
        assert!(shard.dirty_objects.has_bucket(bucket));
        assert!(!shard.strings().contains_key(CLAIM_VICTIM));
        assert!(!shard.expires_at_ms().contains_key(CLAIM_VICTIM));
    });
}

#[test]
fn a_clean_expiry_owner_claims_its_accepted_deletion_record_and_replays_it() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "indexes");
    let (bucket, live) = clean_expiry_claim_owner(&engine);
    let before = engine.wal_store.cached_last_sequence(1);
    let before_index_claim = engine.shards.with_state(1, |state| {
        state.unwrap().bucket_index.bucket_map.get(&bucket).unwrap().first_dirty_index_log_sequence
    });
    assert_eq!(sweep_claim_victim(&engine).unwrap().expired_records_removed, 1);
    let (records, truncated) = engine.wal_store.scan_decoded(1, before, u64::MAX, u64::MAX).unwrap();
    assert!(!truncated);
    let accepted: Vec<_> = records.iter().filter(|(_, record)| record.sequence > before).collect();
    assert_eq!(accepted.len(), 1);
    let record = &accepted[0].1;
    assert_eq!(record.sequence, before + 1);
    assert!(record.command.is_none());
    assert_eq!(record.outcomes.len(), 1);
    let item = &record.outcomes[0];
    assert_eq!(item.object_key, CLAIM_VICTIM);
    assert_eq!(item.routing_bucket, bucket);
    assert!(item.deleted && item.meta && item.address.is_none());
    assert_deletion_claim(&engine, bucket, record.sequence);
    engine.shards.with_state(1, |state| {
        assert_eq!(state.unwrap().bucket_index.bucket_map.get(&bucket).unwrap()
            .first_dirty_index_log_sequence, before_index_claim);
    });
    assert_eq!(value(&engine, &live), Some(b"keep".to_vec()));
    engine.wal_store.flush(1).unwrap();
    drop(engine);

    let restored = engine_at(dir.path(), "indexes");
    assert!(restored.load_shard_with(claim_load_request()).status.ok);
    assert_eq!(value(&restored, CLAIM_VICTIM), None);
    assert_eq!(value(&restored, &live), Some(b"keep".to_vec()));
    drop(restored);

    // A distinct Index directory forces recovery from the actual local WAL, not the dump image.
    let mut wal_only = engine_at(dir.path(), "wal-only-indexes");
    wal_only.wal_store = LocalWriteAheadLogStore::new(dir.path().join("indexes/wals"));
    assert!(wal_only.load_shard_with(claim_load_request()).status.ok);
    assert_eq!(value(&wal_only, CLAIM_VICTIM), None);
    assert_eq!(value(&wal_only, &live), Some(b"keep".to_vec()));
}

#[test]
fn maintenance_deletion_preserves_unknown_and_lower_prior_claims() {
    for unknown in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_at(dir.path(), "indexes");
        let (bucket, live) = clean_expiry_claim_owner(&engine);
        write(&engine, &live, b"newer");
        let prior = engine.wal_store.cached_last_sequence(1);
        assert!(prior > 0);
        engine.shards.with_state_mut(1, |state| {
            let shard = state.unwrap();
            let mut owner = shard.bucket_index.bucket_map.get_mut(&bucket).unwrap();
            assert!(owner.dirty());
            assert_eq!(owner.first_dirty_wal_sequence, prior);
            // Deliberately model legacy unknown debt; the lower positive case is an actual write.
            if unknown { owner.first_dirty_wal_sequence = 0; }
        });
        assert_eq!(sweep_claim_victim(&engine).unwrap().expired_records_removed, 1);
        assert_eq!(engine.wal_store.cached_last_sequence(1), prior + 1);
        assert_deletion_claim(&engine, bucket, if unknown { 0 } else { prior });
        assert_eq!(value(&engine, &live), Some(b"newer".to_vec()));
    }
}

#[test]
fn a_failed_maintenance_append_mints_no_claim_and_retry_uses_the_accepted_record() {
    struct ResetAppendFailure;
    impl Drop for ResetAppendFailure {
        fn drop(&mut self) { FAIL_APPEND_AFTER.with(|slot| slot.set(None)); }
    }
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "indexes");
    let (bucket, live) = clean_expiry_claim_owner(&engine);
    let before = engine.wal_store.cached_last_sequence(1);
    let _reset = ResetAppendFailure;
    FAIL_APPEND_AFTER.with(|slot| slot.set(Some(0)));
    assert_eq!(sweep_claim_victim(&engine).unwrap_err().code, "maintenance_log_append_failed");
    assert_eq!(engine.wal_store.cached_last_sequence(1), before);
    engine.shards.with_state(1, |state| {
        let shard = state.unwrap();
        let owner = shard.bucket_index.bucket_map.get(&bucket).unwrap();
        assert!(!owner.dirty());
        assert_eq!(owner.first_dirty_wal_sequence, 0);
        assert!(!shard.dirty_objects.has_bucket(bucket));
        assert!(shard.strings().contains_key(CLAIM_VICTIM));
        assert!(shard.expires_at_ms().contains_key(CLAIM_VICTIM));
    });
    assert_eq!(value(&engine, &live), Some(b"keep".to_vec()));
    assert_eq!(sweep_claim_victim(&engine).unwrap().expired_records_removed, 1);
    assert_eq!(engine.wal_store.cached_last_sequence(1), before + 1);
    assert_deletion_claim(&engine, bucket, before + 1);
}

fn engine_at(root: &std::path::Path, indexes: &str) -> TemporalEngine {
    TemporalEngine::with_local_dirs(
        16 << 20,
        root.join("cache"),
        root.join("blocks"),
        root.join(indexes),
    )
}

fn write(engine: &TemporalEngine, key: &str, value: &[u8]) {
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: key.into(),
                    value: value.to_vec()
                },
            })
            .status
            .ok
    );
}

fn value(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet { key: key.into() },
    });
    assert!(response.status.ok);
    let CommandResponse::Bytes { value } = response.response else {
        panic!("expected bytes");
    };
    value
}

#[derive(Debug, Default)]
struct OutcomeMirror(std::sync::Mutex<Vec<Vec<crate::wal::WalOutcomeItem>>>);

impl crate::data_node::SharedWalSink for OutcomeMirror {
    fn record_write(&self, _: ShardId, _: &Command) {
        panic!("maintenance must mirror exact outcomes");
    }
    fn record_outcomes(&self, _: ShardId, outcomes: &[crate::wal::WalOutcomeItem]) {
        self.0.lock().unwrap().push(outcomes.to_vec());
    }
}

#[test]
fn expiry_keeps_independently_live_records_in_memory_and_wal_recovery() {
    for cold in [false, true] {
        for expire_family in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let engine = engine_at(dir.path(), "indexes");
            engine.load_shard(1);
            assert!(engine.set_config(SetConfigRequest { shard_id: 1,
                config: Config { version: 2, async_storage: true, ..Default::default() },
            }).ok);
            let base = "aaa-expiry".to_string();
            let family = control_state_family_key(ControlStateFamily::Counter, &base);
            for key in [&base, &family] {
                assert!(engine.execute(ExecuteRequest { shard_id: 1,
                    command: Command::StringSetEx { key: key.clone(), value: key.as_bytes().to_vec(), ttl_ms: 60_000 },
                }).status.ok);
            }
            let (due, live) = if expire_family { (&family, &base) } else { (&base, &family) };
            assert_eq!(value(&engine, live), Some(live.as_bytes().to_vec()));
            assert!(engine.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringSetEx { key: due.clone(), value: due.as_bytes().to_vec(), ttl_ms: 1 },
            }).status.ok);
            // Restore the family deadline after the base TTL outcome, which replays family-wide.
            if !expire_family {
                assert!(engine.execute(ExecuteRequest { shard_id: 1,
                    command: Command::StringSetEx { key: live.clone(), value: live.as_bytes().to_vec(), ttl_ms: 60_000 },
                }).status.ok);
            }
            engine.shards.with_state(1, |shard_state| {
                assert!(shard_state.unwrap().strings().contains_key(due.as_str()));
                assert!(shard_state.unwrap().strings().contains_key(live.as_str()));
            });
            if cold {
                let bucket = engine.routing_bucket_for_key(1, due);
                assert_ne!(bucket, engine.routing_bucket_for_key(1, live));
                engine.shards.with_state_mut(1, |shard_state| {
                    let released = storage_bucket_internals::release_bucket_blocks_preserving_inline_pages(
                        shard_state.unwrap(), &[bucket]);
                    assert_eq!(released.released_buckets, vec![bucket]);
                });
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
            let before = engine.wal_store.cached_last_sequence(1);
            let mirror = Arc::new(OutcomeMirror::default());
            engine.set_maintenance_wal_mirror(mirror.clone());
            let request = ShardExpirySweepRequest {
                shard_id: 1, max_hot_buckets_per_round: usize::from(!cold),
                max_cold_buckets_per_round: usize::from(cold), load_cold_buckets: true,
                ..Default::default()
            };
            let positions = [
                Some((0, Arc::<str>::from("before-hot"))),
                Some((0, Arc::<str>::from("before-cold"))),
            ];
            engine.shards.with_state_mut(1, |state| {
                state.unwrap().expiry_scan_positions = positions.clone();
            });
            FAIL_APPEND_AFTER.with(|remaining| remaining.set(Some(0)));
            assert!(engine.sweep_expired_records_for_maintenance(request.clone()).is_err());
            assert_eq!(engine.wal_store.cached_last_sequence(1), before);
            assert!(mirror.0.lock().unwrap().is_empty());
            engine.shards.with_state(1, |state| {
                let shard = state.unwrap();
                assert_eq!(shard.expiry_scan_positions, positions);
                assert!(shard.strings().contains_key(due.as_str()));
                assert!(shard.strings().contains_key(live.as_str()));
            });
            let report = engine.sweep_expired_records_for_maintenance(request).unwrap();
            assert_eq!(report.expired_records_removed, 1);
            engine.shards.with_state(1, |shard_state| {
                assert!(!shard_state.unwrap().strings().contains_key(due.as_str()));
                assert!(shard_state.unwrap().strings().contains_key(live.as_str()),
                    "expiring {due} must preserve independently live {live}");
            });
            let (records, truncated) = engine.wal_store.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
            assert!(!truncated);
            let deleted: Vec<_> = records.iter().filter(|(_, record)| record.sequence > before)
                .flat_map(|(_, record)| &record.outcomes).map(|item| item.object_key.clone()).collect();
            assert_eq!(deleted, vec![due.clone()]);
            let frames = mirror.0.lock().unwrap();
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].len(), 1);
            assert_eq!(frames[0][0].object_key, *due);
            let follower = TemporalEngine::with_local_dirs(16 << 20,
                dir.path().join("follower-cache"), dir.path().join("follower-blocks"), dir.path().join("follower-indexes"));
            follower.load_shard(1);
            write(&follower, due, b"due");
            write(&follower, live, live.as_bytes());
            assert_eq!(value(&follower, due), Some(b"due".to_vec()));
            assert_eq!(value(&follower, live), Some(live.as_bytes().to_vec()));
            for key in [due, live] {
                for field in ["alpha", "beta", "gamma"] {
                    assert!(follower.execute(ExecuteRequest { shard_id: 1,
                        command: Command::HashSet { key: key.clone(), field: field.into(), value: b"cached".to_vec() },
                    }).status.ok);
                    assert_eq!(follower.execute(ExecuteRequest { shard_id: 1,
                        command: Command::HashGet { key: key.clone(), field: field.into() },
                    }).response, CommandResponse::Bytes { value: Some(b"cached".to_vec()) });
                }
            }
            assert!(follower.install_shared_outcomes(1, &frames[0]));
            for (key, expected) in [(due, None), (live, Some(b"cached".to_vec()))] {
                for field in ["alpha", "beta", "gamma"] {
                    assert_eq!(follower.execute(ExecuteRequest { shard_id: 1,
                        command: Command::HashGet { key: key.clone(), field: field.into() },
                    }).response, CommandResponse::Bytes { value: expected.clone() });
                }
            }
            assert_eq!(value(&follower, due), None);
            assert_eq!(value(&follower, live), Some(live.as_bytes().to_vec()));
            drop(follower);
            engine.wal_store.flush(1).unwrap();
            drop(engine);
            let indexed = TemporalEngine::with_local_dirs(16 << 20,
                dir.path().join("indexed-cache"), dir.path().join("blocks"), dir.path().join("indexes"));
            indexed.load_shard(1);
            assert_eq!(value(&indexed, due), None);
            assert_eq!(value(&indexed, live), Some(live.as_bytes().to_vec()));
            drop(indexed);
            let mut restored = TemporalEngine::with_local_dirs(16 << 20, dir.path().join("fresh-cache"),
                dir.path().join("blocks"), dir.path().join("empty-indexes"));
            restored.wal_store = LocalWriteAheadLogStore::new(dir.path().join("indexes/wals"));
            restored.load_shard(1);
            restored.shards.with_state(1, |shard_state| {
                assert!(!shard_state.unwrap().strings().contains_key(due.as_str()));
                assert!(shard_state.unwrap().strings().contains_key(live.as_str()));
            });
            assert_eq!(value(&restored, live), Some(live.as_bytes().to_vec()));
        }
    }
}

#[test]
fn expiry_budget_counts_each_due_record_without_expanding_its_family() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "indexes");
    engine.load_shard(1);
    let base = "aaa-budget";
    let family = control_state_family_key(ControlStateFamily::Counter, base);
    write(&engine, base, b"base");
    write(&engine, &family, b"family");
    assert!(engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::CommonExpire { key: base.into(), ttl_ms: 1 },
    }).status.ok);
    std::thread::sleep(std::time::Duration::from_millis(10));
    for (first, retained) in [(true, family.as_str()), (false, "")] {
        let report = engine.sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
            shard_id: 1, max_hot_buckets_per_round: 1, load_cold_buckets: true,
            ..Default::default()
        }).unwrap();
        assert_eq!(report.expired_records_removed, 1);
        engine.shards.with_state(1, |shard_state| {
            assert!(!shard_state.unwrap().strings().contains_key(base));
            if first {
                assert!(shard_state.unwrap().strings().contains_key(retained));
            } else {
                assert!(!shard_state.unwrap().strings().contains_key(family.as_str()));
            }
        });
    }
}

#[test]
fn single_object_bucket_deletions_keep_the_key_projection_fast_path() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "indexes");
    engine.load_shard(1);
    let keys: Vec<_> = (0..32).map(|n| format!("sparse-delete-{n:04}")).collect();
    for key in &keys {
        write(&engine, key, b"remove");
    }
    engine.shards.with_state_mut(1, |shard_state| {
        let shard = shard_state.unwrap();
        assert_eq!(shard.bucket_index.bucket_map.len(), keys.len());
        let deletions = keys.iter().map(|key| MaintenanceDeletion::capture(shard, key).unwrap()).collect();
        let (result, builds) = state::measure_block_identity_builds_for_test(|| {
            engine.append_maintenance_deletions(1, shard, deletions, || {})
        });
        assert!(result.error.is_none());
        assert_eq!(result.removed_keys, keys.len());
        assert_eq!(builds, 0, "unique buckets must keep the key-local projection");
    });
    for key in &keys {
        assert_eq!(value(&engine, key), None);
    }
}

/// The dense-bucket deletion run, by handle or by naming the bucket. Returns (identity builds, owner visits, frames).
fn dense_bucket_deletions(object_local: bool) -> (usize, usize, usize) {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "indexes");
    let load = LoadShardRequest {
        shard_id: 1,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 0,
        end_routing_bucket: 7,
        readonly: false,
        table_name: String::new(),
    };
    assert!(engine.load_shard_with(load.clone()).status.ok);
    let keys: Vec<_> = (0..513).map(|n| format!("dense-delete-{n:04}")).collect();
    for key in &keys {
        write(&engine, key, b"remove");
    }
    let survivors: Vec<_> = (0..32).map(|n| format!("dense-keep-{n:04}")).collect();
    for key in &survivors {
        write(&engine, key, b"keep");
    }
    engine.flush_shard_index(1);
    let (builds, visits, appends) = engine.shards.with_state_mut(1, |shard_state| {
        let shard = shard_state.unwrap();
        shard.bucket_index.ensure_bucket_owners();
        assert_eq!(shard.bucket_index.bucket_map.len(), 8);
        let deletions = keys.iter().map(|key| MaintenanceDeletion::capture(shard, key).unwrap()).collect();
        let mut appends = 0;
        crate::engine::disable_object_local_delete_for_test(!object_local);
        let ((result, visits), builds) = state::measure_block_identity_builds_for_test(|| {
            state::measure_block_identity_visits_for_test(|| {
                engine.append_maintenance_deletions(1, shard, deletions, || appends += 1)
            })
        });
        crate::engine::disable_object_local_delete_for_test(false);
        assert!(result.error.is_none());
        assert_eq!(result.removed_keys, keys.len());
        (builds, visits, appends)
    });
    for key in &keys {
        assert_eq!(value(&engine, key), None);
    }
    for key in &survivors {
        assert_eq!(value(&engine, key), Some(b"keep".to_vec()));
    }
    engine.wal_store.flush(1).unwrap();
    drop(engine);
    let restored = engine_at(dir.path(), "indexes");
    assert!(restored.load_shard_with(load).status.ok);
    for key in &keys {
        assert_eq!(value(&restored, key), None);
    }
    for key in &survivors {
        assert_eq!(value(&restored, key), Some(b"keep".to_vec()));
    }
    (builds, visits, appends)
}

#[test]
fn dense_bucket_deletions_reuse_owner_names_across_logged_frames() {
    // The path that names the bucket: used when no object-block lookup is retained.
    let (builds, visits, appends) = dense_bucket_deletions(false);
    assert_eq!(appends, 3);
    assert_eq!(builds, 8, "each touched bucket is named once, not once per deletion");
    assert!(visits <= 513 + 32, "owner visits={visits}");
    println!("dense deletion capture, naming: buckets=8 builds={builds} visits={visits} frames={appends}");
}

#[test]
fn dense_bucket_deletions_by_handle_name_no_bucket() {
    let (builds, visits, appends) = dense_bucket_deletions(true);
    assert_eq!(appends, 3);
    assert_eq!(builds, 0, "a delete by handle names no bucket");
    assert_eq!(visits, 0, "a delete by handle visits no owner");
    println!("dense deletion capture, by handle: buckets=8 builds={builds} visits={visits} frames={appends}");
}

#[test]
fn deleting_or_expiring_an_event_series_removes_its_persisted_timeline() {
    for expire in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_at(dir.path(), "indexes");
        engine.load_shard(1);
        let event = ContextEvent {
            event_id_hash: 5,
            event_time_ms: 1000,
            ingestion_time_ms: 1000,
            kind: 9,
            event_type: 2,
            actor_hash: 77,
            status: 1,
            valid_until_ms: 0,
            confidence: 0.9,
            importance: 0.7,
            text: "event".into(),
            source_ref: "source".into(),
            related_node_hashes: vec![42],
            compact_attrs: vec![1, 2, 3],
            vector: Vec::new(),
            embedding_model_hash: 0,
        };
        assert!(
            engine
                .execute_durable(ExecuteRequest {
                    shard_id: 1,
                    command: Command::ContextWriteEvent {
                        tenant_hash: 11,
                        node_hash: 42,
                        event: Box::new(event),
                        first_write_only: true,
                        cold_storage: false
                    },
                })
                .status
                .ok
        );
        let key = "ctx:event:11:42";
        engine.shards.with_state(1, |state| {
            let state = state.expect("loaded event owner");
            assert_eq!(state.context_event_timeline.get(key).unwrap().len(), 1);
            assert!(state.context_events().contains_key(key));
        });
        if expire {
            engine.shards.with_state_mut(1, |state| {
                set_expiry(
                    state.expect("loaded event owner"),
                    key.into(),
                    now_ms().saturating_sub(1),
                );
            });
            let report = engine
                .sweep_expired_records_with_request(ShardExpirySweepRequest {
                    shard_id: 1,
                    load_cold_buckets: true,
                    max_hot_buckets_per_round: 1024,
                    max_cold_buckets_per_round: 1024,
                    ..Default::default()
                })
                .unwrap();
            assert_eq!(report.expired_records_removed, 1);
        } else {
            assert!(
                engine
                    .execute_durable(ExecuteRequest {
                        shard_id: 1,
                        command: Command::CommonDelete { key: key.into() },
                    })
                    .status
                    .ok
            );
        }
        engine.shards.with_state(1, |state| {
            let state = state.expect("loaded event owner");
            assert!(!state.context_events().contains_key(key));
            assert!(
                !state.context_event_timeline.contains_key(key),
                "a removed series must not retain its persisted timeline; expire={expire}"
            );
        });
        let manifest = engine.create_bucket_dump_manifest(1, []).unwrap();
        let image = crate::engine::decode_index_bytes(&manifest.index_bytes).unwrap();
        assert!(!image.context_event_timeline.contains_key(key));
        engine.wal_store.flush(1).unwrap();
        drop(engine);
        let restored = engine_at(dir.path(), "indexes");
        restored.load_shard(1);
        restored.shards.with_state(1, |state| {
            let state = state.expect("restored event owner");
            assert!(!state.context_events().contains_key(key));
            assert!(!state.context_event_timeline.contains_key(key));
        });
    }
}

fn deletion_round_replays(expire: bool) {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "indexes");
    engine.write_expiry_index_delta_for_test();
    engine.load_shard(1);
    assert!(
        engine
            .set_config(SetConfigRequest {
                shard_id: 1,
                config: Config {
                    version: 2,
                    async_storage: true,
                    ..Default::default()
                },
            })
            .ok
    );
    let keys = (0..513)
        .map(|i| format!("delete-frame-{i:04}"))
        .collect::<Vec<_>>();
    for key in &keys {
        write(&engine, key, b"old");
    }
    let family = control_state_family_key(ControlStateFamily::Counter, &keys[0]);
    write(&engine, &family, b"family");
    if expire {
        write(&engine, "survivor", b"keep");
        engine.shards.with_state_mut(1, |shard_state| {
            let shard = shard_state.unwrap();
            for key in &keys {
                set_expiry(shard, key.clone(), now_ms().saturating_sub(1));
            }
        });
    }
    let before = engine.wal_store.stats_without_rescan(1).last_sequence;
    if expire {
        let report = engine
            .sweep_expired_records_with_request(ShardExpirySweepRequest {
                shard_id: 1,
                max_hot_buckets_per_round: 1024,
                max_cold_buckets_per_round: 1024,
                load_cold_buckets: true,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(report.expired_records_removed, keys.len());
    } else {
        let report = engine.apply_storage_eviction(1, 0, 0, false, true);
        assert!(report.dropped_object_count >= keys.len());
        assert!(report.skipped_reason.is_empty());
    }
    let after = engine.wal_store.stats_without_rescan(1).last_sequence;
    let (records, truncated) = engine
        .wal_store
        .scan_decoded(1, 0, u64::MAX, u64::MAX)
        .unwrap();
    assert!(!truncated);
    let deletion_records = records
        .iter()
        .filter(|(_, record)| record.sequence > before)
        .collect::<Vec<_>>();
    assert_eq!(deletion_records.len(), 3);
    assert_eq!(after - before, 3);
    let mut removed = BTreeSet::new();
    for (_, record) in deletion_records {
        assert!(record.command.is_none());
        assert!(!record.outcomes.is_empty() && record.outcomes.len() <= MAX_DELETION_ITEMS);
        for item in &record.outcomes {
            assert_eq!(item.kind, "record");
            assert!(item.deleted && item.meta && item.address.is_none());
            assert_eq!(
                item.routing_bucket,
                engine.routing_bucket_for_key(1, &item.object_key)
            );
            removed.insert(item.object_key.clone());
        }
    }
    assert_eq!(
        removed,
        keys.iter().cloned().chain((!expire).then(|| family.clone())).collect()
    );
    if expire {
        let deltas = engine.index_log_store.read_delta_records(1, 0).unwrap();
        let delta = deltas.last().expect("expiry checkpoint");
        let covered: BTreeSet<String> = delta.key_states.iter()
            .map(|state| state["key"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(covered, removed, "checkpoint and WAL must name the same records");
        assert_eq!(delta.applied_wal_sequence, Some(after));
    }
    write(&engine, &keys[0], b"new");
    engine.wal_store.flush(1).unwrap();
    drop(engine);

    // Recover from the actual WAL files without any base or delta checkpoint.
    let mut restored = engine_at(dir.path(), "empty-indexes");
    restored.wal_store = LocalWriteAheadLogStore::new(dir.path().join("indexes/wals"));
    restored.load_shard(1);
    assert_eq!(value(&restored, &keys[0]), Some(b"new".to_vec()));
    for key in &keys[1..] {
        assert_eq!(value(&restored, key), None);
    }
    assert_eq!(value(&restored, &family), expire.then(|| b"family".to_vec()));
    if expire {
        assert_eq!(value(&restored, "survivor"), Some(b"keep".to_vec()));
    }
}

#[test]
fn maintenance_log_batches_expiry_results_with_bucket_ownership() {
    deletion_round_replays(true);
}

#[test]
fn maintenance_log_batches_delete_eviction_and_preserves_later_writes() {
    deletion_round_replays(false);
}

#[test]
fn maintenance_log_failure_leaves_unlogged_records_live() {
    for expire in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut engine = engine_at(dir.path(), "indexes");
        engine.load_shard(1);
        write(&engine, "victim", b"old");
        engine.flush_shard_index(1);
        let base = std::fs::read(engine.index_path(1)).unwrap();
        let blocked = dir.path().join("not-a-directory");
        std::fs::write(&blocked, b"blocked").unwrap();
        let before = engine.shards.with_state(1, |state| state.unwrap().checkpoint_wal_sequence());
        engine.wal_store = LocalWriteAheadLogStore::new(blocked);
        if expire {
            engine.shards.with_state_mut(1, |state| {
                set_expiry(state.unwrap(), "victim".to_string(), now_ms().saturating_sub(1));
            });
            let error = engine.sweep_expired_records(1).unwrap_err();
            assert_eq!(error.code, "maintenance_log_append_failed");
        } else {
            let report = engine.apply_storage_eviction(1, 0, 0, false, true);
            assert_eq!(report.skipped_reason, "maintenance_log_append_failed");
            assert_eq!(report.dropped_object_count, 0);
        }
        assert_eq!(
            engine.shards.with_state(1, |state| state.unwrap().checkpoint_wal_sequence()),
            before
        );
        assert!(engine.shards.with_state(1, |state| state.unwrap().strings().contains_key("victim")));
        let before_image = decode_index_bytes(&base).unwrap();
        let after_image =
            decode_index_bytes(&std::fs::read(engine.index_path(1)).unwrap()).unwrap();
        assert_eq!(
            after_image.applied_wal_sequence,
            before_image.applied_wal_sequence
        );
        assert_eq!(
            after_image.string_address("victim"),
            before_image.string_address("victim")
        );
        drop(engine);
        let restored = engine_at(dir.path(), "indexes");
        restored.load_shard(1);
        assert_eq!(value(&restored, "victim"), Some(b"old".to_vec()));
    }
}

#[test]
fn maintenance_log_byte_target_keeps_related_records_together() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "indexes");
    engine.load_shard(1);
    assert!(
        engine
            .set_config(SetConfigRequest {
                shard_id: 1,
                config: Config {
                    version: 2,
                    async_storage: true,
                    ..Default::default()
                },
            })
            .ok
    );
    let keys = (0..32)
        .map(|i| format!("long-{i:02}-{}", "x".repeat(16 << 10)))
        .collect::<Vec<_>>();
    for key in &keys {
        write(&engine, key, b"old");
    }
    let families = [
        ControlStateFamily::Counter,
        ControlStateFamily::Distinct,
        ControlStateFamily::Selection,
    ]
    .into_iter()
    .map(|family| control_state_family_key(family, &keys[0]))
    .collect::<Vec<_>>();
    for key in &families {
        write(&engine, key, b"family");
    }
    let before = engine.wal_store.stats_without_rescan(1).last_sequence;
    engine.shards.with_state_mut(1, |shard_state| {
        let shard = shard_state.unwrap();
        let deletions = keys
            .iter()
            .filter_map(|key| MaintenanceDeletion::capture(shard, key))
            .collect();
        let result = engine.append_maintenance_deletions(1, shard, deletions, || {});
        assert!(result.error.is_none());
        assert_eq!(result.removed_keys, keys.len());
    });
    let (records, _) = engine
        .wal_store
        .scan_decoded(1, 0, u64::MAX, u64::MAX)
        .unwrap();
    let batches = records
        .iter()
        .filter(|(_, record)| record.sequence > before)
        .collect::<Vec<_>>();
    assert_eq!(batches.len(), 3);
    assert!(batches.iter().all(|(_, record)| record
        .outcomes
        .iter()
        .map(|item| item.object_key.len() + 64)
        .sum::<usize>()
        <= TARGET_DELETION_BYTES));
    let family_frame = batches
        .iter()
        .find(|(_, record)| {
            record
                .outcomes
                .iter()
                .any(|item| item.object_key == keys[0])
        })
        .unwrap();
    for key in &families {
        assert!(family_frame
            .1
            .outcomes
            .iter()
            .any(|item| &item.object_key == key));
    }
}

#[test]
fn maintenance_log_partial_failure_applies_and_mirrors_only_complete_frames() {
    #[derive(Debug, Default)]
    struct Mirror(std::sync::Mutex<Vec<String>>);
    impl crate::data_node::SharedWalSink for Mirror {
        fn record_write(&self, _: ShardId, _: &Command) {
            panic!("expected exact outcomes");
        }
        fn record_outcomes(&self, _: ShardId, outcomes: &[crate::wal::WalOutcomeItem]) {
            self.0.lock().unwrap().extend(outcomes.iter().map(|item| item.object_key.clone()));
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "indexes");
    engine.load_shard(1);
    assert!(
        engine
            .set_config(SetConfigRequest {
                shard_id: 1,
                config: Config {
                    version: 2,
                    async_storage: true,
                    ..Default::default()
                },
            })
            .ok
    );
    let keys = (0..513)
        .map(|i| format!("partial-{i:04}"))
        .collect::<Vec<_>>();
    for key in &keys {
        write(&engine, key, b"old");
    }
    let before = engine.wal_store.stats_without_rescan(1).last_sequence;
    let mirror = std::sync::Arc::new(Mirror::default());
    engine.set_maintenance_wal_mirror(mirror.clone());
    FAIL_APPEND_AFTER.with(|remaining| remaining.set(Some(1)));
    let report = engine.apply_storage_eviction(1, 0, 0, false, true);
    assert_eq!(report.dropped_object_count, MAX_DELETION_ITEMS);
    assert_eq!(report.skipped_reason, "maintenance_log_append_failed");
    assert_eq!(
        engine.shards.with_state(1, |state| state.unwrap().checkpoint_wal_sequence()),
        Some(before + 1)
    );
    assert_eq!(*mirror.0.lock().unwrap(), keys[..MAX_DELETION_ITEMS]);
    for (index, key) in keys.iter().enumerate() {
        assert_eq!(
            value(&engine, key),
            (index >= MAX_DELETION_ITEMS).then(|| b"old".to_vec())
        );
    }
    engine.wal_store.flush(1).unwrap();
    drop(engine);
    let restored = engine_at(dir.path(), "indexes");
    restored.load_shard(1);
    for (index, key) in keys.iter().enumerate() {
        assert_eq!(
            value(&restored, key),
            (index >= MAX_DELETION_ITEMS).then(|| b"old".to_vec())
        );
    }
}

#[test]
fn maintenance_log_replay_counts_overlapping_families_once() {
    for expire in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_at(dir.path(), "indexes");
        engine.load_shard(1);
        let family = control_state_family_key(ControlStateFamily::Counter, "aaa");
        write(&engine, "aaa", b"base");
        write(&engine, &family, b"family");
        if expire {
            engine.shards.with_state_mut(1, |shard_state| {
                let shard = shard_state.unwrap();
                let due = now_ms().saturating_sub(20);
                set_expiry(shard, "aaa".to_string(), due);
                set_expiry(shard, family.clone(), due + 1);
            });
        }
        let before = engine.wal_store.stats_without_rescan(1).last_sequence;
        let _replay = WalReplayGuard::enter();
        if expire {
            let report = engine
                .sweep_expired_records_with_request(ShardExpirySweepRequest {
                    shard_id: 1,
                    load_cold_buckets: true,
                    max_hot_buckets_per_round: 100,
                    max_cold_buckets_per_round: 100,
                    ..Default::default()
                })
                .unwrap();
            assert_eq!(report.expired_records_removed, 2);
        } else {
            assert_eq!(
                engine
                    .apply_storage_eviction(1, 0, 0, false, true)
                    .dropped_object_count,
                1
            );
        }
        assert_eq!(
            engine.wal_store.stats_without_rescan(1).last_sequence,
            before
        );
        engine.shards.with_state(1, |shard_state| {
            assert!(!shard_state.unwrap().strings().contains_key("aaa"));
            assert!(!shard_state.unwrap().strings().contains_key(family.as_str()));
        });
    }
}

#[test]
fn the_default_expiry_round_retains_its_deletion_without_an_immediate_payload_write() {
    crate::wal::with_group_write_config_for_test(true, 512 * 1024, || {
        assert!(wal_single_barrier(), "this control requires default recovery, not legacy delta folding");
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_at(dir.path(), "indexes");
        engine.wal_store.disable_background_flush_for_test();
        let (bucket, live) = clean_expiry_claim_owner(&engine);
        let before = engine.wal_store.raw_stats(1);
        assert!(before.writes > 0 && before.last_sequence > 0);
        let index_claim = engine.shards.with_state(1, |state| {
            state.unwrap().bucket_index.bucket_map.get(&bucket).unwrap().first_dirty_index_log_sequence
        });
        let groups = engine.wal_store.group_write_counts().1;
        let report = sweep_claim_victim(&engine).unwrap();
        assert_eq!(report.expired_records_removed, 1);
        let admitted = engine.wal_store.raw_stats(1);
        assert_eq!(admitted.last_sequence, before.last_sequence + 1);
        assert_eq!(admitted.writes, before.writes, "the small warm expiry batch wrote its payload inline");
        assert!(admitted.last_flushed_sequence < admitted.last_sequence);
        assert_eq!(engine.wal_store.group_write_counts().1, groups + 1);
        assert_deletion_claim(&engine, bucket, admitted.last_sequence);
        engine.shards.with_state(1, |state| {
            let state = state.unwrap();
            assert_eq!(state.applied_wal_sequence, Some(admitted.last_sequence));
            assert_eq!(state.bucket_index.bucket_map.get(&bucket).unwrap().first_dirty_index_log_sequence, index_claim);
        });
        engine.wal_store.commit_barrier(1, admitted.last_sequence).unwrap();
        assert_eq!(value(&engine, &live), Some(b"keep".to_vec()));
        drop(engine);
        let restored = engine_at(dir.path(), "indexes");
        assert!(restored.load_shard_with(claim_load_request()).status.ok);
        assert_eq!(value(&restored, CLAIM_VICTIM), None);
        assert_eq!(value(&restored, &live), Some(b"keep".to_vec()));
    });
}

#[test]
fn a_real_expiry_round_keeps_its_accepted_deletion_when_threshold_and_barrier_writes_fail() {
    struct ResetTorn;
    impl Drop for ResetTorn {
        fn drop(&mut self) { crate::wal::set_torn_batch_write(-1); }
    }
    crate::wal::with_group_write_config_for_test(true, 1, || {
        let _reset = ResetTorn;
        assert!(wal_single_barrier(), "this control requires default recovery, not legacy delta folding");
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_at(dir.path(), "indexes");
        engine.wal_store.disable_background_flush_for_test();
        let (bucket, live) = clean_expiry_claim_owner(&engine);
        let before = engine.wal_store.raw_stats(1);
        assert!(before.last_sequence > 0 && before.writes > 0);
        let index_claim = engine.shards.with_state(1, |state| {
            state.unwrap().bucket_index.bucket_map.get(&bucket).unwrap().first_dirty_index_log_sequence
        });
        crate::wal::set_torn_batch_write(2);
        assert_eq!(sweep_claim_victim(&engine).unwrap().expired_records_removed, 1);
        let accepted = engine.wal_store.raw_stats(1);
        assert_eq!(accepted.last_sequence, before.last_sequence + 1);
        assert_eq!(accepted.writes, before.writes);
        assert!(accepted.last_flushed_sequence < accepted.last_sequence);
        assert_deletion_claim(&engine, bucket, accepted.last_sequence);
        crate::wal::set_torn_batch_write(2);
        assert!(engine.wal_store.commit_barrier(1, accepted.last_sequence).is_err());
        assert_deletion_claim(&engine, bucket, accepted.last_sequence);
        engine.shards.with_state(1, |state| {
            assert_eq!(state.unwrap().bucket_index.bucket_map.get(&bucket).unwrap().first_dirty_index_log_sequence, index_claim);
        });
        assert!(engine.wal_store.raw_stats(1).last_flushed_sequence < accepted.last_sequence);
        crate::wal::set_torn_batch_write(-1);
        engine.wal_store.commit_barrier(1, accepted.last_sequence).unwrap();
        assert!(engine.wal_store.durable_sequence_for_test(1) >= accepted.last_sequence);
        let (records, truncated) = engine.wal_store.scan_decoded(1, before.last_sequence, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        let deletion: Vec<_> = records.iter().filter(|(_, record)| record.sequence > before.last_sequence).collect();
        assert_eq!(deletion.len(), 1);
        assert_eq!(deletion[0].1.sequence, accepted.last_sequence);
        assert!(deletion[0].1.command.is_none());
        assert_eq!(deletion[0].1.outcomes.len(), 1);
        assert_eq!(deletion[0].1.outcomes[0].object_key, CLAIM_VICTIM);
        assert!(deletion[0].1.outcomes[0].deleted && deletion[0].1.outcomes[0].meta);
        assert_eq!(value(&engine, &live), Some(b"keep".to_vec()));
        drop(engine);
        let restored = engine_at(dir.path(), "indexes");
        assert!(restored.load_shard_with(claim_load_request()).status.ok);
        assert_eq!(value(&restored, CLAIM_VICTIM), None);
        assert_eq!(value(&restored, &live), Some(b"keep".to_vec()));
        drop(restored);
        let mut wal_only = engine_at(dir.path(), "wal-only-indexes");
        wal_only.wal_store = LocalWriteAheadLogStore::new(dir.path().join("indexes/wals"));
        assert!(wal_only.load_shard_with(claim_load_request()).status.ok);
        assert_eq!(value(&wal_only, CLAIM_VICTIM), None);
        assert_eq!(value(&wal_only, &live), Some(b"keep".to_vec()));
    });
}

#[test]
fn a_retained_expiry_deletion_cannot_publish_or_reclaim_past_a_failed_dump_barrier() {
    struct ResetTorn;
    impl Drop for ResetTorn {
        fn drop(&mut self) { crate::wal::set_torn_batch_write(-1); }
    }
    crate::wal::with_group_write_config_for_test(true, 512 * 1024, || {
        let _reset = ResetTorn;
        let _placement = crate::engine::value_once_in_test(false);
        assert!(wal_single_barrier(), "this control requires default recovery");
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_at(dir.path(), "indexes");
        engine.wal_store.disable_background_flush_for_test();
        let (bucket, live) = clean_expiry_claim_owner(&engine);
        let base_frontier = engine.index_log_store.dumped_wal_sequence(1).unwrap()
            .expect("the seed must have a durable Index frontier");
        let base_index = engine.index_log_store.read_range(1, 0, u64::MAX).unwrap();
        assert!(!base_index.is_empty());
        assert!(crate::engine::bucket_dump_io::latest_bucket_dump_manifest_shared_at(
            &engine.index_dir, 1,
        ).is_none(), "a completing dump writes bucket records, not a manifest file");
        let before = engine.wal_store.raw_stats(1);
        assert!(before.writes > 0 && before.last_sequence > 0);
        assert_eq!(base_frontier.0, before.last_sequence,
            "the physical seed must be covered before the retained deletion");
        assert_eq!(sweep_claim_victim(&engine).unwrap().expired_records_removed, 1);
        let admitted = engine.wal_store.raw_stats(1);
        assert_eq!(admitted.last_sequence, before.last_sequence + 1);
        assert_eq!(admitted.writes, before.writes);
        assert!(admitted.last_flushed_sequence < admitted.last_sequence);
        assert_deletion_claim(&engine, bucket, admitted.last_sequence);

        crate::wal::set_torn_batch_write(2);
        let error = engine.create_bucket_dump_manifest_and_clear(1, [bucket], true).unwrap_err();
        assert_eq!(error.code, "slot_dump_failed");
        assert!(error.message.contains("wal barrier failed before dump publication"), "{error:?}");
        assert_eq!(engine.index_log_store.dumped_wal_sequence(1).unwrap(), Some(base_frontier));
        assert_eq!(engine.index_log_store.read_range(1, 0, u64::MAX).unwrap(), base_index,
            "a failed WAL barrier cannot append bucket records or a new frontier");
        assert_deletion_claim(&engine, bucket, admitted.last_sequence);
        assert!(engine.wal_store.raw_stats(1).last_flushed_sequence < admitted.last_sequence);

        // Planning may retry a pending write; rearm each real durability attempt.
        crate::wal::set_torn_batch_write(2);
        let plan = engine.storage_wal_reclaim_plan(1, [], []);
        assert!(plan.retain_from_wal_sequence <= admitted.last_sequence);
        assert!(plan.durable_bucket_generation_frontier_wal_sequence < admitted.last_sequence,
            "a failed dump cannot certify the accepted deletion");
        crate::wal::set_torn_batch_write(2);
        let refused = engine.apply_storage_wal_reclaim(plan);
        assert!(!refused.applied);
        assert_eq!(refused.wal_records_removed, 0);
        assert_eq!(refused.wal_segments_dropped, 0);
        assert_deletion_claim(&engine, bucket, admitted.last_sequence);
        assert_eq!(engine.wal_store.raw_stats(1).last_sequence, admitted.last_sequence);
        assert!(engine.wal_store.raw_stats(1).last_flushed_sequence < admitted.last_sequence);
        assert_eq!(engine.index_log_store.dumped_wal_sequence(1).unwrap(), Some(base_frontier));
        assert_eq!(engine.index_log_store.read_range(1, 0, u64::MAX).unwrap(), base_index);
        assert!(crate::engine::bucket_dump_io::latest_bucket_dump_manifest_shared_at(
            &engine.index_dir, 1,
        ).is_none());

        crate::wal::set_torn_batch_write(-1);
        engine.wal_store.commit_barrier(1, admitted.last_sequence).unwrap();
        assert!(engine.wal_store.durable_sequence_for_test(1) >= admitted.last_sequence);
        assert_eq!(engine.wal_store.raw_stats(1).last_sequence, admitted.last_sequence,
            "retry must settle the original deletion, not append another one");
        let complete = engine.create_bucket_dump_manifest_and_clear(1, [bucket], true).unwrap();
        assert_eq!(complete.wal_sequence, admitted.last_sequence);
        assert!(complete.index_bytes.is_empty(), "completion carries no whole-image copy");
        let complete_frontier = engine.index_log_store.dumped_wal_sequence(1).unwrap().unwrap();
        assert_eq!(complete_frontier.0, admitted.last_sequence);
        assert!(complete_frontier.0 > base_frontier.0);
        assert_ne!(engine.index_log_store.read_range(1, 0, u64::MAX).unwrap(), base_index,
            "successful retry must record the deletion and its frontier in the Index");
        let retry_plan = engine.storage_wal_reclaim_plan(1, [], []);
        assert!(retry_plan.safe_to_reclaim, "{retry_plan:?}");
        let retry = engine.apply_storage_wal_reclaim(retry_plan);
        assert!(retry.applied, "{retry:?}");
        assert_eq!(value(&engine, CLAIM_VICTIM), None);
        assert_eq!(value(&engine, &live), Some(b"keep".to_vec()));
        drop(complete); drop(engine);
        let restored = engine_at(dir.path(), "indexes");
        assert!(restored.load_shard_with(claim_load_request()).status.ok);
        assert_eq!(value(&restored, CLAIM_VICTIM), None);
        assert_eq!(value(&restored, &live), Some(b"keep".to_vec()));
    });
}

fn wait_for_background_deletion(predicate: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !predicate() {
        assert!(std::time::Instant::now() < deadline, "background deletion did not settle");
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

fn reopen_after_background_deletion(root: &std::path::Path) -> TemporalEngine {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let restored = engine_at(root, "indexes");
        let status = restored.load_shard_with(claim_load_request()).status;
        if status.ok { return restored; }
        // The previous flusher may be finishing its last weak-handle visit.
        // Only actual WAL ownership contention can be retried here.
        assert!(status.message.contains(crate::wal::WAL_DIRECTORY_OWNED_BY_ANOTHER_PROCESS),
            "unexpected recovery refusal: {status:?}");
        assert!(std::time::Instant::now() < deadline, "old WAL ownership did not release: {status:?}");
        drop(restored);
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

fn cold_background_claim_owner(root: &std::path::Path) -> (TemporalEngine, u32, String, u64) {
    let seed = engine_at(root, "indexes");
    seed.wal_store.disable_background_flush_for_test();
    let (bucket, live) = clean_expiry_claim_owner(&seed);
    let seed_tail = seed.wal_store.stats(1).last_sequence;
    assert!(seed_tail > 0);
    assert_eq!(seed_tail, seed.wal_store.raw_stats(1).last_sequence);
    assert!(!seed.wal_store.background_flush_started_for_test());
    drop(seed);
    let engine = engine_at(root, "indexes");
    assert!(engine.load_shard_with(claim_load_request()).status.ok);
    assert!(!engine.wal_store.background_flush_started_for_test(),
        "the control requires a genuinely cold background worker");
    engine.shards.with_state(1, |state| {
        let shard = state.unwrap();
        assert!(shard.strings().contains_key(CLAIM_VICTIM));
        assert!(shard.strings().contains_key(live.as_str()));
    });
    engine.shards.with_state_mut(1, |state| {
        set_expiry(state.unwrap(), CLAIM_VICTIM.into(), now_ms().saturating_add(600_000));
    });
    // Carry the observed seed tail without populating the reopened writer's cache.
    (engine, bucket, live, seed_tail)
}

#[test]
fn an_explicit_expiry_round_dispatches_its_retained_deletion_without_a_later_client_write() {
    crate::wal::with_group_write_config_for_test(true, 512 * 1024, || {
        assert!(wal_single_barrier());
        let dir = tempfile::tempdir().unwrap();
        let (engine, bucket, live, before) = cold_background_claim_owner(dir.path());
        engine.shards.with_state_mut(1, |state| {
            set_expiry(state.unwrap(), CLAIM_VICTIM.into(), now_ms().saturating_sub(1).max(1));
        });
        let report = engine.sweep_expired_records_with_request(ShardExpirySweepRequest {
            shard_id: 1, max_hot_buckets_per_round: 8, max_cold_buckets_per_round: 8,
            load_cold_buckets: true, ..Default::default()
        }).unwrap();
        assert_eq!(report.expired_records_removed, 1);
        let accepted = engine.wal_store.raw_stats(1).last_sequence;
        assert_eq!(accepted, before + 1);
        assert_deletion_claim(&engine, bucket, accepted);
        assert!(engine.wal_store.background_flush_started_for_test());
        wait_for_background_deletion(|| engine.wal_store.durable_sequence_for_test(1) >= accepted);
        assert_eq!(engine.wal_store.raw_stats(1).last_sequence, accepted);
        drop(engine);
        let restored = reopen_after_background_deletion(dir.path());
        assert_eq!(value(&restored, CLAIM_VICTIM), None);
        assert_eq!(value(&restored, &live), Some(b"keep".to_vec()));
    });
}

#[test]
fn a_delete_drop_round_dispatches_its_retained_deletions_without_a_later_client_write() {
    crate::wal::with_group_write_config_for_test(true, 512 * 1024, || {
        assert!(wal_single_barrier());
        let dir = tempfile::tempdir().unwrap();
        let (engine, _, live, before) = cold_background_claim_owner(dir.path());
        let report = engine.apply_storage_eviction(1, 0, 0, false, true);
        assert_eq!(report.dropped_object_count, 2, "{report:?}");
        assert!(report.skipped_reason.is_empty(), "{report:?}");
        let accepted = engine.wal_store.raw_stats(1).last_sequence;
        assert_eq!(accepted, before + 1);
        engine.shards.with_state(1, |state| {
            assert!(!state.unwrap().strings().contains_key(CLAIM_VICTIM));
            assert!(!state.unwrap().strings().contains_key(live.as_str()));
        });
        assert!(engine.wal_store.background_flush_started_for_test());
        wait_for_background_deletion(|| engine.wal_store.durable_sequence_for_test(1) >= accepted);
        assert_eq!(engine.wal_store.raw_stats(1).last_sequence, accepted);
        drop(engine);
        let restored = reopen_after_background_deletion(dir.path());
        assert_eq!(value(&restored, CLAIM_VICTIM), None);
        assert_eq!(value(&restored, &live), None);
    });
}

#[test]
fn an_empty_explicit_expiry_round_dispatches_an_already_retained_tail() {
    crate::wal::with_group_write_config_for_test(true, 512 * 1024, || {
        assert!(wal_single_barrier());
        let dir = tempfile::tempdir().unwrap();
        let (engine, _, live, seed_tail) = cold_background_claim_owner(dir.path());
        let before = engine.wal_store.raw_stats(1);
        let record = engine.wal_store.append_batch_for_group_commit(1, vec![crate::wal::WalOutcomeItem {
            object_id: stable_block_object_id(1, "record", "absent-background-control"),
            routing_bucket: engine.routing_bucket_for_key(1, "absent-background-control"),
            kind: "record".into(), object_key: "absent-background-control".into(),
            element_name: None, address: None, value: None, ttl: None, deleted: true, meta: true,
        }]).unwrap();
        assert_eq!(record.sequence, seed_tail + 1);
        assert_eq!(engine.wal_store.raw_stats(1).writes, before.writes);
        assert!(!engine.wal_store.background_flush_started_for_test());
        let report = engine.sweep_expired_records_with_request(ShardExpirySweepRequest {
            shard_id: 1, max_hot_buckets_per_round: 8, max_cold_buckets_per_round: 8,
            load_cold_buckets: true, ..Default::default()
        }).unwrap();
        assert_eq!(report.expired_records_removed, 0);
        assert!(engine.wal_store.background_flush_started_for_test());
        wait_for_background_deletion(|| engine.wal_store.durable_sequence_for_test(1) >= record.sequence);
        assert_eq!(engine.wal_store.raw_stats(1).last_sequence, record.sequence);
        drop(record); drop(engine);
        let restored = reopen_after_background_deletion(dir.path());
        assert_eq!(value(&restored, CLAIM_VICTIM), Some(b"remove".to_vec()));
        assert_eq!(value(&restored, &live), Some(b"keep".to_vec()));
    });
}
