// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

fn flags(state: &ShardState) -> Vec<(u64, ElementEntry, bool, bool)> {
    let refs = state.bucket_index.block_refs_for("hash", "mixed", None).unwrap();
    let mut result: Vec<_> = refs.iter().map(|at| {
        let node = state.bucket_index.bucket_map.get(&at.routing_bucket).unwrap();
        let block = node.block_index.get(&at.block_ref_key).unwrap();
        (at.block_ref_key, block.address.clone(), block.dirty(), block.deleted())
    }).collect();
    result.sort_by_key(|entry| entry.0);
    result
}

#[test]
fn both_rebuilds_keep_a_known_clean_page_beside_a_dirty_page_of_the_same_owner() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(16 * 1024 * 1024,
        dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"));
    engine.load_shard(1);
    for (field, value) in [("dirty", vec![7; 128]), ("clean", vec![8; 256])] {
        let response = engine.execute_durable(ExecuteRequest { shard_id: 1,
            command: Command::HashSet { key: "mixed".into(), field: field.into(), value } });
        assert!(response.status.ok);
    }
    engine.shards.with_state_mut(1, |state| {
        let state = state.unwrap();
        let (start, end) = state.routing_range();
        let route = block_routing_bucket("mixed", start, end);
        let refs = state.bucket_index.block_refs_for("hash", "mixed", None)
        .unwrap()
        .iter()
        .cloned()
        .collect::<Vec<_>>();
        assert_eq!(refs.len(), 2, "two actual current physical pages are required");
        // Mixed indexed page flags are the control input, not an invented
        // publication receipt or a synthetic log claim.
        state.bucket_index.bucket_map.get_mut(&refs[1].routing_bucket).unwrap()
            .block_index.get_mut(&refs[1].block_ref_key).unwrap().set_dirty(false);
        assert!(state.dirty_objects.contains("mixed"));
        let before = flags(state);
        assert_eq!(before.iter().filter(|entry| entry.2).count(), 1);
        let node = state.bucket_index.bucket_map.get(&route).unwrap();
        let claims = (node.dirty_generation, node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence);
        assert!(claims.1 > 0 && claims.1 <= engine.wal_store.stats_without_rescan(1).last_sequence);
        try_rebuild_bucket_first_index(1, state, start, end).unwrap();
        assert_eq!(flags(state), before, "logical owner debt must not dirty its known clean page");
        let node = state.bucket_index.bucket_map.get(&route).unwrap();
        assert!(node.dirty());
        assert_eq!((node.dirty_generation, node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence), claims);
        try_rebuild_bucket_block_ownership(1, state, start, end).unwrap();
        assert_eq!(flags(state), before);
        let node = state.bucket_index.bucket_map.get(&route).unwrap();
        assert!(node.dirty());
        assert_eq!((node.dirty_generation, node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence), claims);
    });
    for (field, expected) in [("dirty", vec![7; 128]), ("clean", vec![8; 256])] {
        let read = engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::HashGet { key: "mixed".into(), field: field.into() } });
        assert!(read.status.ok);
        assert_eq!(read.response, CommandResponse::Bytes { value: Some(expected) });
    }
}

fn string_fixture() -> (tempfile::TempDir, TemporalEngine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(16 * 1024 * 1024,
        dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"));
    engine.load_shard(1);
    assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
        command: Command::StringSet { key: "current".into(), value: vec![9; 8192] },
    }).status.ok);
    (dir, engine)
}

#[test]
fn selected_clean_prefix_and_real_dirty_suffix_of_one_set_keep_distinct_page_flags() {
    check_replayed_set_suffix(false);
}

#[test]
fn matrixobject_keeps_a_clean_set_prefix_and_dirty_suffix_across_remount() {
    check_replayed_set_suffix(true);
}

fn check_replayed_set_suffix(served: bool) {
    use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
    struct Mount(SharedRoots);
    impl Drop for Mount {
        fn drop(&mut self) { stop_shared_roots(&self.0); }
    }
    let backend = served.then(crate::served_storage::tests::matrixobject);
    let mount = |indexes: &std::path::Path, blocks: &std::path::Path| served.then(|| {
        let roots = SharedRoots::under(indexes, blocks);
        serve_shared_roots(&roots, backend.as_ref().unwrap().clone(), "set-suffix/").unwrap();
        Mount(roots)
    });
    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    let indexes = dir.path().join("indexes");
    let first = mount(&indexes, &blocks);
    let engine = TemporalEngine::with_local_dirs(16 * 1024 * 1024,
        dir.path().join("cache-a"), &blocks, &indexes);
    engine.load_shard(1);
    assert!(engine.set_config(crate::control::SetConfigRequest {
        shard_id: 1,
        config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
    }).ok);
    assert!(engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::SetAdd { key: "same-owner".into(), member: b"covered".to_vec() },
    }).status.ok);
    let manifest = engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    assert_eq!(manifest.wal_sequence, 1);
    let captured = decode_index_bytes(&engine.export_index_bytes(1).unwrap()).unwrap();
    let prefix = collect_live_block_entries(&captured).into_iter().filter(|entry|
        entry.kind.as_str() == "set" && entry.object_key.as_ref() == "same-owner" && !entry.deleted)
        .collect::<Vec<_>>();
    assert_eq!(prefix.len(), 1);
    let prefix_address = prefix[0].address.clone();
    engine.flush_shard_index(1);
    assert!(engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::SetAdd { key: "same-owner".into(), member: b"suffix".to_vec() },
    }).status.ok);
    let (records, truncated) = engine.wal_store.scan_decoded(1, 0, u64::MAX, 1 << 20).unwrap();
    assert!(!truncated);
    let suffix = records.iter().filter(|(_, record)| record.sequence == 2).collect::<Vec<_>>();
    assert_eq!(suffix.len(), 1);
    let addresses = suffix[0].1.outcomes.iter().filter(|outcome|
        outcome.kind == "set" && outcome.object_key == "same-owner" && !outcome.deleted)
        .map(|outcome| outcome.resolved_address().unwrap()).collect::<Vec<_>>();
    assert_eq!(addresses.len(), 1);
    assert_ne!(prefix_address, addresses[0]);
    if served { engine.wal_store.flush(1).unwrap(); }
    drop(engine);
    drop(first);
    let fresh = tempfile::tempdir().unwrap();
    let blocks = if served { fresh.path().join("blocks") } else { blocks };
    let indexes = if served { fresh.path().join("indexes") } else { indexes };
    let _second = mount(&indexes, &blocks);
    let reopened = TemporalEngine::with_local_dirs(16 * 1024 * 1024,
        dir.path().join("cache-b"), &blocks, &indexes);
    reopened.load_shard(1);
    reopened.shards.with_state(1, |state| {
        let state = state.unwrap();
        assert_eq!(state.applied_wal_sequence, Some(2));
        assert_eq!(state.dirty_objects.iter().collect::<Vec<_>>(), ["same-owner"]);
        let refs = state.bucket_index.block_refs_for("set", "same-owner", None).unwrap();
        assert_eq!(refs.len(), 2);
        let mut clean = 0;
        let mut dirty = 0;
        for at in refs {
            let node = state.bucket_index.bucket_map.get(&at.routing_bucket).unwrap();
            let block = node.block_index.get(&at.block_ref_key).unwrap();
            if block.address == prefix_address { assert!(!block.dirty()); clean += 1; }
            if block.address == addresses[0] {
                assert!(block.dirty() && node.dirty());
                assert_eq!((node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence), (2, 0));
                dirty += 1;
            }
        }
        assert_eq!((clean, dirty), (1, 1));
    });
}

fn pending(state: &ShardState) -> Vec<(u32, bool, bool, u64, u64, u64)> {
    state.bucket_index.bucket_map.iter().map(|(id, node)| (*id, node.dirty(), node.deleted(),
        node.dirty_generation, node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence)).collect()
}

#[test]
fn both_checked_rebuilds_refuse_a_foreign_claim_without_clearing_the_old_state() {
    let (_dir, engine) = string_fixture();
    engine.shards.with_state_mut(1, |state| {
        let state = state.unwrap();
        let (start, end) = state.routing_range();
        let current = block_routing_bucket("current", start, end);
        let route = if current != start { start } else { end };
        assert_ne!(route, current);
        let address = state.string_address("current").unwrap();
        let mut node = BucketNode { routing_bucket: route, ..BucketNode::default() };
        node.set_dirty(true);
        node.dirty_generation = 7;
        let handle = node.insert_block("foreign",
            BlockIndex::new(StoredModelKind::String, address, true, false),
            &mut state.bucket_index.block_slab_live);
        state.bucket_index.bucket_map.insert(route, node);
        assert!(state.bucket_index.object_block_lookup.file(&Arc::from("string"), &Arc::from("foreign"),
            crate::engine::state::BlockLookupRef { routing_bucket: route, block_ref_key: handle }));
        state.bucket_index.object_element_name_block_refs =
            state.bucket_index.object_element_name_block_refs.map(|n| n + 1);
        let before = serialize_index(state);
        let claims = pending(state);
        let dirty_count = state.dirty_objects.len();
        assert!(try_rebuild_bucket_first_index(1, state, start, end).is_err());
        assert_eq!(serialize_index(state), before);
        assert_eq!(pending(state), claims);
        assert_eq!(state.dirty_objects.len(), dirty_count);
        assert!(try_rebuild_bucket_block_ownership(1, state, start, end).is_err());
        assert_eq!(serialize_index(state), before);
        assert_eq!(pending(state), claims);
        assert_eq!(state.dirty_objects.len(), dirty_count);
    });
    let read = engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringGet { key: "current".into() } });
    assert!(read.status.ok);
    assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![9; 8192]) });
}

fn qualified(state: &ShardState) -> rebuild_dirty_capture::QualifiedDirty {
    let mut positions = DirtyPositions::default();
    for (id, node) in &state.bucket_index.bucket_map {
        for (handle, block) in node.block_index.iter() { positions.observe(*id, *handle, block); }
    }
    positions.qualify(&state.bucket_index, &state.dirty_objects).unwrap()
}

#[test]
fn checked_page_join_refuses_a_replacement_or_foreign_logical_owner() {
    let (_dir, engine) = string_fixture();
    engine.shards.with_state(1, |state| {
        let state = state.unwrap();
        let (start, end) = state.routing_range();
        let before = serialize_index(state);
        let claims = pending(state);
        let mut entries = collect_model_live_block_entries(state);
        assert_eq!(entries.len(), 1);
        entries[0].object_key = Arc::from("foreign");
        assert!(qualified(state).apply_for_first_index(&mut entries, start, end).is_err());
        assert_eq!(serialize_index(state), before);
        assert_eq!(pending(state), claims);
    });
}

#[test]
fn checked_page_join_does_not_accept_a_matching_position_with_different_full_length() {
    let (_dir, engine) = string_fixture();
    engine.shards.with_state(1, |state| {
        let state = state.unwrap();
        let (start, end) = state.routing_range();
        let before = serialize_index(state);
        let mut entries = collect_model_live_block_entries(state);
        assert_eq!(entries.len(), 1);
        let actual = entries[0].address.clone();
        entries[0].address = ElementEntry::from_parts(actual.block_slab_id(), actual.offset(),
            actual.length().checked_add(1).unwrap(), actual.block_id(), None);
        assert_ne!(entries[0].address, actual);
        assert!(qualified(state).apply_for_first_index(&mut entries, start, end).is_err());
        assert_eq!(serialize_index(state), before);
    });
}


#[test]
fn shared_tail_checked_commit_refusal_retires_provisional_owner_and_retries() {
    use crate::data_node::{DataNodeRuntime, DataNodeRuntimeOptions};
    use crate::shared_store::{SharedStoreReplicationError, SharedStoreReplicator, SharedStoreWalEntry};
    use crate::wal::{StagedBlock, WalOutcomeItem};
    use temporalstore_snapshot::FileObjectStore;

    let root = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
    );
    let executor = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let store = Arc::new(FileObjectStore::new(root.path().join("objects")));
    let replicator = SharedStoreReplicator::new("source", store);
    let producer = TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("producer-cache"), root.path().join("producer-blocks"),
        root.path().join("producer-indexes"),
    );
    let original = producer.block_store().append(b"accepted-value").unwrap();
    executor.block_on(replicator.publish_wal_entry(SharedStoreWalEntry {
        shard_id: 1, wal_index: 1, command: None,
        outcomes: vec![WalOutcomeItem {
            kind: "string".into(), object_key: "accepted".into(), element_name: None,
            object_id: 1, routing_bucket: 1, address: Some(original), value: None,
            ttl: None, deleted: false, meta: false,
        }],
        staged_blocks: vec![StagedBlock {
            object_id: 1, element_name: None, bytes: b"accepted-value".to_vec(),
        }],
    })).unwrap();
    let runtime = DataNodeRuntime::new(engine.clone(), DataNodeRuntimeOptions::default());
    let request = LoadShardRequest {
        shard_id: 1, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket: u32::MAX,
        readonly: false, table_name: String::new(),
    };
    let query = || ExecuteRequest {
        shard_id: 1, command: Command::StringGet { key: "accepted".into() },
    };
    TemporalEngine::before_checked_file_restore_for_test(|engine, shard_id| {
        assert_eq!(shard_id, 1);
        assert!(engine.shard_is_recovering(shard_id));
        assert!(!engine.execute(ExecuteRequest {
            shard_id, command: Command::StringGet { key: "accepted".into() },
        }).status.ok);
        engine.shards.with_state_mut(shard_id, |state| {
            let state = state.unwrap();
            let address = state.string_address("accepted").expect("real staged replay applied");
            let (start, end) = state.routing_range();
            let current = block_routing_bucket("accepted", start, end);
            let route = if current != start { start } else { end };
            assert_ne!(current, route);
            assert!(!state.bucket_index.bucket_map.contains_key(&route));
            let mut node = BucketNode { routing_bucket: route, ..BucketNode::default() };
            node.set_dirty(true);
            node.insert_block("unqualified",
                BlockIndex::new(StoredModelKind::String, address, true, false),
                &mut state.bucket_index.block_slab_live);
            // Deliberately leave the dirty page without a canonical ref.
            state.bucket_index.bucket_map.insert(route, node);
        });
    });
    let replay = || {
        match executor.block_on(replicator.recover_file_wal(1, 0, &engine)) {
            Ok(report) => { assert_eq!(report.applied, 1); Ok(()) }
            Err(SharedStoreReplicationError::ApplyFailed { wal_index, status }) => {
                assert_eq!(wal_index, 1);
                assert!(engine.shard_is_recovering(1));
                assert!(!engine.execute(query()).status.ok);
                Err(status)
            }
            Err(error) => panic!("unexpected file recovery error: {error}"),
        }
    };
    assert_eq!(replicator.restored_file_frontier(1, &engine).unwrap(), None);
    let refused = runtime.load_shard_with_shared_tail(request.clone(), replay);
    assert_eq!(refused.status.code, "dirty_block_identity_unresolved");
    assert!(engine.shards.handle(1).is_none());
    assert!(!engine.execute(query()).status.ok);
    assert_eq!(replicator.restored_file_frontier(1, &engine).unwrap(), None);
    let accepted = runtime.load_shard_with_shared_tail(request, replay);
    assert!(accepted.status.ok, "{:?}", accepted.status);
    assert!(!engine.shard_is_recovering(1));
    assert_eq!(replicator.restored_file_frontier(1, &engine).unwrap(), Some(1));
    assert_eq!(engine.execute(query()).response,
        CommandResponse::Bytes { value: Some(b"accepted-value".to_vec()) });
}


#[test]
fn loaded_manifest_checked_suffix_refusal_keeps_serving_closed_and_reopens_exact() {
    let root = tempfile::tempdir().unwrap();
    let blocks = root.path().join("blocks");
    let indexes = root.path().join("indexes");
    let engine = TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("before-cache"), &blocks, &indexes,
    );
    engine.load_shard(1);
    let set = |key: &str, value: &[u8]| ExecuteRequest {
        shard_id: 1, command: Command::StringSet { key: key.into(), value: value.to_vec() },
    };
    let get = |key: &str| ExecuteRequest {
        shard_id: 1, command: Command::StringGet { key: key.into() },
    };
    assert!(engine.execute_durable(set("base", b"snapshot")).status.ok);
    let manifest = engine.create_bucket_dump_manifest(1, []).unwrap();
    assert_eq!(manifest.wal_sequence, 1);
    assert!(engine.set_config(crate::control::SetConfigRequest {
        shard_id: 1,
        config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
    }).ok);
    assert!(engine.execute(set("tail", b"suffix")).status.ok);
    assert_eq!(engine.index_log_store.stats(1).last_sequence, manifest.index_log_sequence);
    engine.wal_store.flush(1).unwrap();
    assert_eq!(engine.wal_store.stats(1).last_sequence, 2);

    TemporalEngine::before_checked_replay_rebuild_for_test(|engine, shard_id| {
        assert_eq!(shard_id, 1);
        assert!(engine.shard_is_recovering(shard_id));
        // FROM ANOTHER THREAD, AS A CLIENT WOULD. This hook runs on the replay thread, which
        // holds the replay flag that lets replayed records through the serving gate; a read made
        // here takes that bypass and is served whatever the gate does. A client thread has no
        // such flag, so it is the one that must be refused while the shard recovers.
        let refused = std::thread::scope(|scope| {
            scope
                .spawn(|| !engine.execute(ExecuteRequest {
                    shard_id, command: Command::StringGet { key: "tail".into() },
                }).status.ok)
                .join()
                .expect("client read thread")
        });
        assert!(refused, "a client read was served while the shard was recovering");
        engine.shards.with_state_mut(shard_id, |state| {
            let state = state.unwrap();
            let address = state.string_address("tail").expect("actual WAL suffix has been applied");
            let (start, end) = state.routing_range();
            let route = [start, end].into_iter()
                .find(|route| !state.bucket_index.bucket_map.contains_key(route))
                .expect("fixture has an unused filed bucket");
            let mut node = BucketNode { routing_bucket: route, ..BucketNode::default() };
            node.set_dirty(true);
            node.insert_block("orphan",
                BlockIndex::new(StoredModelKind::String, address, true, false),
                &mut state.bucket_index.block_slab_live);
            state.bucket_index.bucket_map.insert(route, node);
        });
    });
    let refused = engine.install_bucket_dump_manifest(&manifest).unwrap_err();
    assert_eq!(refused.code, "dirty_block_identity_unresolved");
    assert!(engine.shard_is_recovering(1));
    assert!(!engine.execute(get("base")).status.ok);
    assert!(!engine.execute(get("tail")).status.ok);
    // The planted orphan makes this state unencodable. Compare the refused
    // suffix and bucket claims directly without asking for a valid checkpoint.
    let refused_state = || engine.shards.with_state(1, |state| {
        let state = state.unwrap();
        let mut claims = pending(state);
        claims.sort_unstable();
        let mut blocks = Vec::new();
        for (bucket, node) in state.bucket_index.bucket_map.iter() {
            for (id, block) in node.block_index.iter() {
                blocks.push((*bucket, *id, block.address.clone(), block.dirty(), block.deleted()));
            }
        }
        blocks.sort_by_key(|entry| (entry.0, entry.1));
        (state.applied_wal_sequence, state.string_address("base"), state.string_address("tail"), claims, blocks)
    });
    let before_reload = refused_state();
    let info = engine.get_info(1).info.unwrap();
    let reloaded = engine.reload_shard_with(LoadShardRequest {
        shard_id: 1,
        load_version: info.load_version,
        local_node_id: info.local_node_id,
        shard_uri: info.shard_uri,
        start_routing_bucket: info.start_routing_bucket,
        end_routing_bucket: info.end_routing_bucket,
        readonly: info.readonly,
        table_name: info.table_name,
    });
    assert!(reloaded.status.ok);
    assert!(engine.shard_is_recovering(1), "metadata reload must not certify the refused suffix");
    assert!(!engine.execute(get("base")).status.ok);
    assert!(!engine.execute(get("tail")).status.ok);
    assert_eq!(refused_state(), before_reload);
    let durable = decode_index_bytes(&std::fs::read(engine.index_path(1)).unwrap()).unwrap();
    assert_eq!(durable.applied_wal_sequence, Some(manifest.wal_sequence));
    assert!(durable.string_address("base").is_some());
    assert!(durable.string_address("tail").is_none());

    // Reopen from durable authority. Metadata reload is not recovery of a refused suffix.
    drop(engine);
    let reopened = TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("after-cache"), &blocks, &indexes,
    );
    reopened.load_shard(1);
    assert!(!reopened.shard_is_recovering(1));
    for (key, value) in [("base", b"snapshot".as_slice()), ("tail", b"suffix".as_slice())] {
        let result = reopened.execute(get(key));
        assert!(result.status.ok);
        assert_eq!(result.response, CommandResponse::Bytes { value: Some(value.to_vec()) });
    }
    reopened.shards.with_state(1, |state| {
        assert_eq!(state.unwrap().applied_wal_sequence, Some(2));
    });
}
