// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

fn visits() -> usize {
    REGISTRATION_QUERY_VISITS.with(std::cell::Cell::get)
}

fn reset_visits() {
    REGISTRATION_QUERY_VISITS.with(|count| count.set(0));
}

#[test]
fn empty_retirement_scan_visits_each_registration_once() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = crate::block_store::BlockStore::new(dir.path().join("blocks"));
    let wal = LocalWriteAheadLogStore::new(dir.path().join("wal"));
    let retained: std::collections::HashSet<_> = (1..=10).collect();
    for object in &retained {
        register_at(&blocks, 1, *object, None, *object, *object, &wal);
    }
    reset_visits();
    assert!(unreferenced_registrations(&blocks, 1, &wal, &retained).is_empty());
    assert_eq!(visits(), retained.len());
}

#[test]
fn a_contended_logical_cell_declines_instead_of_blocking() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = crate::block_store::BlockStore::new(dir.path().join("blocks"));
    let wal = LocalWriteAheadLogStore::new(dir.path().join("wal"));
    register_at(&blocks, 1, 1, None, 10, 10, &wal);
    let retained = std::collections::HashSet::new();
    let candidates = unreferenced_registrations(&blocks, 1, &wal, &retained);
    assert_eq!(candidates.len(), 1);

    let cell = logical_cell(blocks.store_id(), 1).expect("register_at creates the cell");
    let (holder_ready_tx, holder_ready_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let holder = std::thread::spawn(move || {
        let _guard = cell.lock().unwrap();
        holder_ready_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    holder_ready_rx.recv().unwrap();

    // Contended: declines the whole chunk instead of blocking, and leaves the registration
    // exactly as it was for the caller to retry on a later dump. `registration_count` itself
    // takes the same logical-cell lock the holder thread is still holding here, so it is read
    // only after the holder releases -- the decline already fixed the count by this point, so
    // checking it before or after release proves the same thing without deadlocking on the
    // verification helper.
    assert!(!try_retire_unchanged_registrations(&blocks, 1, &candidates));

    release_tx.send(()).unwrap();
    holder.join().unwrap();
    assert_eq!(registration_count(&blocks, 1), 1);

    // Uncontended: the same chunk now retires normally.
    assert!(try_retire_unchanged_registrations(&blocks, 1, &candidates));
    assert_eq!(registration_count(&blocks, 1), 0);
}

#[test]
fn a_poisoned_logical_cell_does_not_acknowledge_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = crate::block_store::BlockStore::new(dir.path().join("blocks"));
    let wal = LocalWriteAheadLogStore::new(dir.path().join("wal"));
    register_at(&blocks, 1, 1, None, 10, 10, &wal);
    let candidates = unreferenced_registrations(&blocks, 1, &wal, &std::collections::HashSet::new());
    let [candidate] = candidates.as_slice() else { panic!("one retirement candidate required") };
    let RetirementKey::Logical(block) = &candidate.block else { panic!("logical candidate required") };

    let cell = logical_cell(blocks.store_id(), 1).expect("register_at creates the cell");
    let poisoned = cell.clone();
    assert!(std::thread::spawn(move || {
        let _guard = poisoned.lock().unwrap();
        panic!("poison the logical cell");
    }).join().is_err());

    let retired = try_retire_unchanged_registrations(&blocks, 1, &candidates);
    let unchanged = {
        let guard = cell.lock().err().expect("cell was poisoned").into_inner();
        guard.get(block).is_some_and(|current| Arc::ptr_eq(current, &candidate.location))
    };
    cell.clear_poison();
    assert!(!retired && unchanged);
    assert!(try_retire_unchanged_registrations(&blocks, 1, &candidates));
    assert_eq!(registration_count(&blocks, 1), 0);
}

#[test]
fn checkpoint_retirement_preserves_replacements_collisions_and_other_logs() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = crate::block_store::BlockStore::new(dir.path().join("blocks"));
    let wal = LocalWriteAheadLogStore::new(dir.path().join("wal"));
    let other = LocalWriteAheadLogStore::new(dir.path().join("other-wal"));
    let collision = wal_resident_key(7, Some("field"));
    for (object, name, store) in [
        (1, None, &wal), (2, None, &wal), (7, Some("field"), &wal),
        (collision, None, &wal), (9, None, &other),
    ] {
        register_at(&blocks, 1, object, name, 10, 10, store);
    }
    register_at(&blocks, 2, 2, None, 10, 10, &wal);
    let retained = std::collections::HashSet::from([1, collision]);
    let candidates = unreferenced_registrations(&blocks, 1, &wal, &retained);
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].folded_key, 2);
    register_at(&blocks, 1, 2, None, 20, 20, &wal);
    retire_unchanged_registrations(&blocks, 1, &candidates);
    assert_eq!(registration_count(&blocks, 1), 5);
    let candidates = unreferenced_registrations(&blocks, 1, &wal, &retained);
    retire_unchanged_registrations(&blocks, 1, &candidates);
    assert_eq!(registration_count(&blocks, 1), 4);
    assert_eq!(registration_count(&blocks, 2), 1);
    assert_eq!(min_registered_sequence(&blocks, 1, &other), Some(10));
}

#[test]
fn count_and_retention_queries_do_not_visit_other_namespaces() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = crate::block_store::BlockStore::new(dir.path().join("blocks"));
    let other = crate::block_store::BlockStore::new(dir.path().join("other-blocks"));
    let wal = LocalWriteAheadLogStore::new(dir.path().join("wal"));
    for object in 1..=3 {
        register_at(&blocks, 1, object, None, object, object, &wal);
    }
    for object in 0..20_000 {
        register_at(&blocks, 2, object, None, object, object + 1, &wal);
        register_at(&other, 1, object, None, object, object + 1, &wal);
    }
    reset_visits();
    for _ in 0..100 {
        assert_eq!(registration_count(&blocks, 1), 3);
        assert_eq!(registration_count(&blocks, 99), 0);
    }
    assert_eq!(visits(), 0, "counts must not walk registered blocks");
    assert_eq!(min_registered_sequence(&blocks, 1, &wal), Some(1));
    assert_eq!(visits(), 0);
    assert!(registered_record_span_has_holes(&blocks, 1, &wal));
    assert_eq!(visits(), 0, "retention queries must not walk registered blocks");
    assert_eq!(oldest_registered_objects(&blocks, 1), vec![
        (1, (1, None)), (2, (2, None)), (3, (3, None)),
    ]);
    assert_eq!(visits(), 3);
}

#[test]
fn retention_visits_only_local_records_and_keeps_log_identity_checks() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = crate::block_store::BlockStore::new(dir.path().join("blocks"));
    let wal = LocalWriteAheadLogStore::new(dir.path().join("wal"));
    let other_wal = LocalWriteAheadLogStore::new(dir.path().join("other-wal"));
    let owner = blocks.store_id();
    {
        let cell = logical_cell_or_insert(owner, 1);
        let mut entries = cell.lock().unwrap();
        for sequence in 5..=7 {
            entries.insert((sequence, None), std::sync::Arc::new((wal.clone(), sequence, sequence, 1, None, 0, None)));
        }
        entries.insert((99, None), std::sync::Arc::new((other_wal.clone(), 1, 1, 1, None, 0, None)));
    }
    reset_visits();
    assert_eq!(min_registered_sequence(&blocks, 1, &wal), Some(5));
    assert_eq!(visits(), 0);
    assert_eq!(min_registered_sequence(&blocks, 1, &other_wal), Some(1));
    assert!(!registered_record_span_has_holes(&blocks, 1, &wal));
    assert_eq!(oldest_registered_objects(&blocks, 1), vec![
        (1, (99, None)), (5, (5, None)), (6, (6, None)), (7, (7, None)),
    ]);
    assert_eq!(visits(), 4);
    deregister(&blocks, 1, 6, None);
    assert!(registered_record_span_has_holes(&blocks, 1, &wal));
    assert!(!registered_record_span_has_holes(&blocks, 2, &wal));
}

#[test]
fn replacement_and_removal_keep_other_shards_and_stores() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = crate::block_store::BlockStore::new(dir.path().join("blocks"));
    let other = crate::block_store::BlockStore::new(dir.path().join("other-blocks"));
    let wal = LocalWriteAheadLogStore::new(dir.path().join("wal"));
    for (store, shard) in [(&blocks, 1), (&blocks, 2), (&other, 1)] {
        register_at(store, shard, 42, None, 1, 1, &wal);
        register_at(store, shard, 42, Some("field"), 1, 1, &wal);
    }
    register_at(&blocks, 1, 42, None, 9, 9, &wal);
    assert_eq!(registration_count(&blocks, 1), 2);
    deregister(&blocks, 1, 42, None);
    assert_eq!(oldest_registered_objects(&blocks, 1), vec![(1, block_key(42, Some("field")))]);
    clear_shard(&blocks, 1);
    assert_eq!(registration_count(&blocks, 1), 0);
    assert_eq!(registration_count(&blocks, 2), 2);
    assert_eq!(registration_count(&other, 1), 2);
    deregister(&blocks, 2, 42, None);
    deregister(&blocks, 2, 42, Some("field"));
    assert!(!registry().lock().unwrap().has_store(blocks.store_id()));
    assert_eq!(registration_count(&other, 1), 2);
    clear_store_registrations(other.store_id());
    assert!(!registry().lock().unwrap().has_store(other.store_id()));
    deregister(&blocks, 9, 42, None);
    assert!(!registry().lock().unwrap().has_store(blocks.store_id()));
}

#[test]
fn equal_keys_in_multiple_engines_and_shards_read_their_own_frames() {
    use crate::types::{Command, ExecuteRequest};
    let dir = tempfile::tempdir().unwrap();
    let open = |name: &str| crate::engine::TemporalEngine::with_local_dirs(
        1 << 20, dir.path().join(name).join("cache"),
        dir.path().join(name).join("blocks"), dir.path().join(name).join("indexes"),
    );
    let first = open("first");
    let second = open("second");
    for (engine, prefix) in [(&first, "first"), (&second, "second")] {
        for shard in [1, 2] {
            engine.load_shard(shard);
            let value = format!("{prefix}-{shard}").into_bytes();
            assert!(engine.execute_replicated(ExecuteRequest {
                shard_id: shard,
                command: Command::StringSet { key: "same-key".to_string(), value: value.clone() },
            }.with_async_storage()).status.ok);
            let object = crate::engine::stable_block_object_id(shard, "string", "same-key");
            assert_eq!(read_block(&engine.block_store, shard, object, None), Some(value));
        }
    }
    let object = crate::engine::stable_block_object_id(1, "string", "same-key");
    clear_shard(&first.block_store, 1);
    assert_eq!(read_block(&first.block_store, 1, object, None), None);
    assert_eq!(read_block(&second.block_store, 1, object, None), Some(b"second-1".to_vec()));
    assert!(std::mem::size_of::<(usize, ShardId, BlockKey)>() > std::mem::size_of::<BlockKey>());
    #[cfg(target_pointer_width = "64")]
    assert_eq!(std::mem::size_of::<(usize, ShardId, BlockKey)>() - std::mem::size_of::<BlockKey>(), 16);
}
