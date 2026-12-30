// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::fs::{self, File};

fn collected(store: &BlockStore) {
    store.install_slab(0, b"first incarnation").unwrap();
    store.install_slab(1, b"live current").unwrap();
    assert_eq!(
        store
            .gc_slabs_before_with_live_refs_delayed_destroy(1, [1])
            .unwrap()
            .delayed_destroy_block_slab_ids,
        vec![0]
    );
}

#[test]
fn matrixobject_pin_cache_does_not_publish_a_snapshot_across_a_namespace_change() {
    use crate::served_storage as storage;
    struct Reset(std::path::PathBuf);
    impl Drop for Reset {
        fn drop(&mut self) {
            storage::stop_serving_root(&self.0);
        }
    }
    let root = tempfile::tempdir().unwrap();
    storage::serve_root_from_object_store_batched(
        root.path(), storage::tests::matrixobject(), "pin-cache/",
    ).unwrap();
    let _reset = Reset(root.path().to_owned());
    let store = BlockStore::new(root.path());
    store.install_slab(0, b"old").unwrap();
    let tally = Arc::new(());
    let old = store.compaction_pin_snapshot(&tally, std::iter::once_with(|| {
        store.install_slab(1, b"new").unwrap();
        97
    }));
    assert_eq!(*old, BTreeSet::from([0, 97]));
    let fresh = store.compaction_pin_snapshot(&tally, [97].into_iter());
    assert_eq!(*fresh, BTreeSet::from([0, 1, 97]));
    let peer = Arc::new(());
    let same = store.compaction_pin_snapshot(&peer, [97, 0, 97].into_iter());
    assert!(Arc::ptr_eq(&fresh, &same));
    let distinct = Arc::new(());
    let other = store.compaction_pin_snapshot(&distinct, [98].into_iter());
    assert!(!Arc::ptr_eq(&fresh, &other));
    for token in [&tally, &peer] {
        let held = store.compaction_pin_snapshot(token, std::iter::from_fn(|| panic!("lost active union")));
        assert!(Arc::ptr_eq(&fresh, &held));
    }
    let expired = Arc::downgrade(&other);
    let wider = store.compaction_pin_snapshot(&Arc::new(()), [97, 98].into_iter());
    assert_eq!(*wider, BTreeSet::from([0, 1, 97, 98]));
    drop(other);
    assert!(expired.upgrade().is_none());
    let rebuilt = std::cell::Cell::new(false);
    let other = store.compaction_pin_snapshot(&distinct, std::iter::once_with(|| {
        rebuilt.set(true);
        98
    }));
    assert!(rebuilt.get());
    let again = store.compaction_pin_snapshot(&distinct, std::iter::from_fn(|| panic!("missed refreshed union")));
    assert!(Arc::ptr_eq(&other, &again));
    assert_eq!(*other, BTreeSet::from([0, 1, 98]));
    let tokens: Vec<_> = (0..crate::block_store::CompactionPinCache::ALIAS_LIMIT)
        .map(|_| Arc::new(())).collect();
    let roots = store.compaction_pin_snapshot(&tokens[0], [0].into_iter());
    assert_eq!(*roots, BTreeSet::from([0, 1]));
    for (index, token) in tokens.iter().enumerate().skip(1) {
        let next = store.compaction_pin_snapshot(token, [(index % 2) as u64].into_iter());
        assert!(Arc::ptr_eq(&roots, &next));
    }
    for token in &tokens {
        let hit = store.compaction_pin_snapshot(token, std::iter::from_fn(|| panic!("rescanned shard")));
        assert!(Arc::ptr_eq(&roots, &hit));
    }
    let overflow = Arc::new(());
    let hit = store.compaction_pin_snapshot(&overflow, std::iter::empty());
    assert!(Arc::ptr_eq(&roots, &hit));
    let visited = std::cell::Cell::new(false);
    let reloaded = store.compaction_pin_snapshot(&tokens[0], std::iter::once_with(|| {
        visited.set(true);
        0
    }));
    assert!(visited.get());
    assert!(Arc::ptr_eq(&roots, &reloaded));
    store.install_slab(2, b"third").unwrap();
    let changed = store.compaction_pin_snapshot(&tokens[0], [0].into_iter());
    assert_eq!(*changed, BTreeSet::from([0, 1, 2]));
    assert_eq!(*roots, BTreeSet::from([0, 1]));
    assert_eq!(*fresh, BTreeSet::from([0, 1, 97]));
}

#[test]
fn matrixobject_trash_purge_keeps_compaction_pins_until_a_root_changes() {
    use crate::served_storage as storage;
    struct Reset(std::path::PathBuf);
    impl Drop for Reset {
        fn drop(&mut self) {
            storage::stop_serving_root(&self.0);
        }
    }
    for reused in [false, true] {
        let root = tempfile::tempdir().unwrap();
        storage::serve_root_from_object_store_batched(
            root.path(), storage::tests::matrixobject(), "pin-purge/",
        ).unwrap();
        let _reset = Reset(root.path().to_owned());
        let store = BlockStore::new(root.path());
        collected(&store);
        if reused {
            store.install_slab(0, b"replacement").unwrap();
        }
        let token = Arc::new(());
        let before = store.compaction_pin_snapshot(&token, [97].into_iter());
        let report = store.purge_delayed_destroy_slabs_older_than(0).unwrap();
        assert_eq!(report.purged_block_slab_ids, vec![0]);
        let after = store.compaction_pin_snapshot(&token,
            std::iter::from_fn(|| panic!("purge rescanned live slabs")));
        assert!(Arc::ptr_eq(&before, &after));
        assert_eq!(after.contains(&0), reused);
        if reused {
            assert_eq!(store.read_slab(0).unwrap(), b"replacement");
        }
        let old_token = store.catalog().namespace.current[&1].object().unwrap().to_owned();
        store.install_slab(1, b"changed bytes").unwrap();
        let new_token = store.catalog().namespace.current[&1].object().unwrap().to_owned();
        assert_ne!(old_token, new_token);
        let replaced = store.compaction_pin_snapshot(&token,
            std::iter::from_fn(|| panic!("replacement rescanned live slabs")));
        assert!(Arc::ptr_eq(&after, &replaced));
        assert_eq!(store.read_slab(1).unwrap(), b"changed bytes");
        assert_eq!(store.slab_read_guard(1).unwrap().durable_token(&store, 1), Some(new_token));
        store.install_slab(2, b"new root").unwrap();
        let changed = store.compaction_pin_snapshot(&token, [97].into_iter());
        assert!(!Arc::ptr_eq(&after, &changed));
        assert!(changed.contains(&2));
        assert!(!before.contains(&2));
    }
}

#[test]
fn matrixobject_private_pin_tree_extends_coverage_and_rechecks_removed_ids() {
    use crate::served_storage as storage;
    struct Reset(std::path::PathBuf);
    impl Drop for Reset {
        fn drop(&mut self) {
            storage::stop_serving_root(&self.0);
        }
    }
    let root = tempfile::tempdir().unwrap();
    storage::serve_root_from_object_store_batched(
        root.path(), storage::tests::matrixobject(), "pin-delta/",
    ).unwrap();
    let _reset = Reset(root.path().to_owned());
    let store = BlockStore::new(root.path());
    store.install_slab(0, b"initial").unwrap();
    let token = Arc::new(());
    let first = store.compaction_pin_snapshot(&token, [0].into_iter());
    let address = Arc::as_ptr(&first);
    drop(first);
    store.install_slab(1, b"live").unwrap();
    let next = store.compaction_pin_snapshot(&token,
        std::iter::from_fn(|| panic!("addition rescanned a covered tally")));
    assert_eq!(Arc::as_ptr(&next), address);
    assert_eq!(*next, BTreeSet::from([0, 1]));
    drop(next);
    let report = store.gc_slabs_before_with_live_refs_delayed_destroy(1, [1]).unwrap();
    assert_eq!(report.delayed_destroy_block_slab_ids, vec![0]);
    let bare = store.compaction_pin_snapshot(&Arc::new(()), std::iter::empty());
    assert_eq!(Arc::as_ptr(&bare), address);
    assert_eq!(*bare, BTreeSet::from([1]));
    let visited = std::cell::Cell::new(false);
    let live = store.compaction_pin_snapshot(&token, std::iter::once_with(|| {
        visited.set(true);
        0
    }));
    assert!(visited.get());
    assert_eq!(*live, BTreeSet::from([0, 1]));
    store.install_slab(2, b"another").unwrap();
    let changed = store.compaction_pin_snapshot(&token, [0].into_iter());
    assert_eq!(*changed, BTreeSet::from([0, 1, 2]));
    assert_eq!(*bare, BTreeSet::from([1]));
    assert_eq!(*live, BTreeSet::from([0, 1]));
}

#[test]
fn matrixobject_extended_pins_cannot_supply_a_replaced_root_of_equal_size() {
    use crate::served_storage as storage;
    struct Reset(std::path::PathBuf);
    impl Drop for Reset {
        fn drop(&mut self) {
            storage::stop_serving_root(&self.0);
        }
    }
    let root = tempfile::tempdir().unwrap();
    storage::serve_root_from_object_store_batched(
        root.path(), storage::tests::matrixobject(), "pin-extended/",
    ).unwrap();
    let _reset = Reset(root.path().to_owned());
    let store = BlockStore::new(root.path());
    store.install_slab(0, b"first").unwrap();
    store.install_slab(1, b"second").unwrap();
    let covered = Arc::new(());
    let token = Arc::new(());
    let roots = store.compaction_pin_snapshot(&covered, [1].into_iter());
    let address = Arc::as_ptr(&roots);
    drop(roots);
    let previous = store.compaction_pin_snapshot(&token, [97].into_iter());
    assert_eq!(*previous, BTreeSet::from([0, 1, 97]));
    store.install_slab(2, b"third").unwrap();
    let updated = store.compaction_pin_snapshot(&covered,
        std::iter::from_fn(|| panic!("addition lost covered membership")));
    assert_eq!(Arc::as_ptr(&updated), address);
    assert_eq!(*updated, BTreeSet::from([0, 1, 2]));
    drop(updated);
    let report = store.gc_slabs_before_with_live_refs_delayed_destroy(1, [1, 2]).unwrap();
    assert_eq!(report.delayed_destroy_block_slab_ids, vec![0]);
    let current = store.compaction_pin_snapshot(&token, [97].into_iter());
    assert_eq!(*current, BTreeSet::from([1, 2, 97]));
    assert_eq!(*previous, BTreeSet::from([0, 1, 97]));
    let roots = store.compaction_pin_snapshot(&covered, [1].into_iter());
    assert_eq!(Arc::as_ptr(&roots), address);
    assert_eq!(*roots, BTreeSet::from([1, 2]));
    drop(roots);
    store.install_slab(3, b"fourth").unwrap();
    let added = store.compaction_pin_snapshot(&token, [97].into_iter());
    assert_eq!(*added, BTreeSet::from([1, 2, 3, 97]));
    assert_eq!(*current, BTreeSet::from([1, 2, 97]));
}

#[test]
fn failed_new_root_publication_drops_tentative_compaction_pins() {
    for phase in ["temp_sync", "directory_sync"] {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.install_slab(1, b"survivor").unwrap();
        let mut ticket = store.slab_operation(0).unwrap();
        let plan = store.namespace_plan(0, Action::Install).unwrap();
        let batch = store
            .prepare_namespace(vec![plan], std::slice::from_mut(&mut ticket))
            .unwrap();
        drop(
            batch
                .write_candidate(&store, &ticket, b"candidate")
                .unwrap(),
        );
        batch.execute(&store, &ticket).unwrap();
        sync_names(root.path(), true, false).unwrap();
        let tally = Arc::new(());
        let earlier = store.compaction_pin_snapshot(&tally, std::iter::empty());
        let reader = store.clone();
        let token = tally.clone();
        let (send, receive) = std::sync::mpsc::channel();
        catalog_publication::PUBLICATION_HOOK.with(|slot| {
            *slot.borrow_mut() = Some(("captured", Box::new(move || {
                send.send(reader.compaction_pin_snapshot(&token, std::iter::empty())).unwrap();
            })));
        });
        catalog_publication::PUBLICATION_ERROR.with(|slot| slot.set(Some(phase)));
        let failed = batch.commit(&mut store.catalog(), std::slice::from_ref(&ticket));
        catalog_publication::PUBLICATION_ERROR.with(|slot| slot.set(None));
        assert!(failed.is_err());
        let tentative = receive.try_recv().expect("missing new-root capture");
        assert_eq!(*earlier, BTreeSet::from([1]));
        assert_eq!(*tentative, BTreeSet::from([0, 1]));
        assert!(!Arc::ptr_eq(&earlier, &tentative));
        let restored = store.compaction_pin_snapshot(&tally, std::iter::empty());
        assert!(!Arc::ptr_eq(&tentative, &restored));
        assert_eq!(*restored, *earlier);
        drop(ticket);
        assert!(store.capture_slab_read(0).is_err());
    }
}

#[test]
fn compaction_catalog_walk_tracks_only_current_root_bindings() {
    let root = tempfile::tempdir().unwrap();
    let store = BlockStore::new(root.path());
    collected(&store);
    assert_eq!(store.bound_slab_ids(), vec![1]);
    let tally = Arc::new(());
    let first = store.compaction_pin_snapshot(&tally, [97].into_iter());
    assert_eq!(*first, BTreeSet::from([1, 97]));
    let hit = store.compaction_pin_snapshot(&tally, std::iter::from_fn(|| panic!("walked live slabs")));
    assert!(Arc::ptr_eq(&first, &hit));
    store.install_slab(0, b"second incarnation").unwrap();
    assert_eq!(store.bound_slab_ids(), vec![0, 1]);
    let second = store.compaction_pin_snapshot(&tally, [97].into_iter());
    assert_eq!(*second, BTreeSet::from([0, 1, 97]));
    assert_eq!(*first, BTreeSet::from([1, 97]));
    drop(store);
    let reopened = BlockStore::new(root.path());
    assert_eq!(reopened.bound_slab_ids(), vec![0, 1]);
}

#[test]
fn restart_restores_exact_current_among_same_id_histories() {
    let root = tempfile::tempdir().unwrap();
    let second_token;
    let second_key;
    {
        let store = BlockStore::new(root.path());
        collected(&store);
        let first_token = store.catalog().namespace.history.values()
            .find(|entry| entry.id == 0).unwrap().token.clone();
        store.install_slab(0, b"second incarnation").unwrap();
        second_token = store.catalog().namespace.current[&0].object().unwrap().to_owned();
        assert_ne!(first_token, second_token);
        let guard = store.slab_read_guard(0).unwrap();
        assert_eq!(guard.durable_token(&store, 0), Some(second_token.clone()));
        assert_eq!(guard.durable_token(&store, 1), None);
        second_key = block_cache::BlockCache::durable_slab_key(&second_token, 0, 0, 0, 8);
        assert_ne!(
            second_key,
            block_cache::BlockCache::durable_slab_key(&first_token, 0, 0, 0, 8),
        );
        drop(guard);
        store
            .gc_slabs_before_with_live_refs_delayed_destroy(1, [1])
            .unwrap();
        assert_eq!(store.delayed_destroy_slab_ids().unwrap(), vec![0, 0]);
    }
    let reopened = BlockStore::new(root.path());
    let report = reopened
        .purge_delayed_destroy_slabs_checked(0, [0])
        .unwrap();
    assert_eq!(report.restored_block_slab_ids, vec![0]);
    assert_eq!(reopened.read_slab(0).unwrap(), b"second incarnation");
    assert_eq!(reopened.catalog().namespace.current[&0].object(), Some(second_token.as_str()));
    let guard = reopened.slab_read_guard(0).unwrap();
    let token = guard.durable_token(&reopened, 0).unwrap();
    assert_eq!(second_key, block_cache::BlockCache::durable_slab_key(&token, 0, 0, 0, 8));
    drop(guard);
    reopened.purge_delayed_destroy_slabs_older_than(0).unwrap();
    assert_eq!(reopened.read_slab(0).unwrap(), b"second incarnation");
    drop(reopened);
    assert_eq!(
        BlockStore::new(root.path()).read_slab(0).unwrap(),
        b"second incarnation"
    );
}

#[test]
#[cfg(unix)]
fn durable_block_cache_reads_require_a_committed_sealed_source() {
    let root = tempfile::tempdir().unwrap();
    let cache_dir = tempfile::tempdir().unwrap();
    let cache = block_cache::BlockCache::for_test(cache_dir.path());
    let store = BlockStore::new(root.path());
    let first = store.append_block_of_object_for_shard(42, b"sealed", None, None, 0).unwrap();
    assert_eq!(store.read_block_cached_durable(&cache, 42, &first).unwrap(), b"sealed");
    assert_eq!(cache.stats().lookups, 0);
    store.roll_slab_for_shard(42).unwrap();
    let active = store.append_block_of_object_for_shard(42, b"active", None, None, 1).unwrap();
    store.sync_durable().unwrap();
    let reopened = store.reopen_adopting_for_test();
    assert_eq!(reopened.read_block_cached_durable(&cache, 42, &active).unwrap(), b"active");
    assert_eq!(cache.stats().lookups, 0);
    assert_eq!(reopened.read_block_cached_durable(&cache, 42, &first).unwrap(), b"sealed");
    assert_eq!(cache.stats().fills, 1);
    let reopened = reopened.reopen_adopting_for_test();
    assert_eq!(reopened.read_block_cached_durable(&cache, 42, &first).unwrap(), b"sealed");
    assert_eq!(cache.stats().hits, 1);
    let file = std::fs::OpenOptions::new().write(true)
        .open(reopened.slab_file(first.block_slab_id())).unwrap();
    let modified = file.metadata().unwrap().modified().unwrap() + std::time::Duration::from_secs(2);
    file.set_times(std::fs::FileTimes::new().set_modified(modified)).unwrap();
    assert_eq!(reopened.read_block_cached_durable(&cache, 42, &first).unwrap(), b"sealed");
    assert_eq!(cache.stats().lookups, 3);
    assert_eq!(cache.stats().hits, 1);
}

#[test]
#[cfg(target_os = "linux")]
#[ignore = "requires a CacheLib Navy bridge with persistence symbols"]
fn navy_block_cache_factory_reopens_verified_sealed_records() {
    let root = tempfile::tempdir().unwrap();
    let cache_dir = tempfile::tempdir().unwrap();
    let library = std::env::var_os("TS_BLOCK_CACHE_CACHELIB_LIBRARY").unwrap();
    let config = block_cache::BlockCacheConfig {
        enabled: true,
        memory_bytes: 0,
        pmem_bytes: 0,
        ssd_bytes: 128 << 20,
        dir: cache_dir.path().to_path_buf(),
    };
    let open_cache = || block_cache::BlockCache::open_matrixcache_navy_recovery(
        &config, Path::new(&library), root.path(), 0,
    ).unwrap().unwrap();
    let store = BlockStore::new(root.path());
    let first = store.append_block_of_object_for_shard(42, b"sealed", None, None, 0).unwrap();
    let second = store.append_block_of_object_for_shard(42, b"second", None, None, 1).unwrap();
    store.roll_slab_for_shard(42).unwrap();
    let active = store.append_block_of_object_for_shard(42, b"active", None, None, 2).unwrap();
    store.sync_durable().unwrap();
    let store = store.reopen_adopting_for_test();
    let cache = open_cache();
    let unrelated = tempfile::tempdir().unwrap();
    assert!(!BlockStore::new(unrelated.path()).attach_block_cache(cache.clone()));
    assert!(store.attach_block_cache(cache.clone()));
    assert_eq!(store.read_block_cached(42, &active).unwrap(), b"active");
    assert_eq!(cache.stats().fills, 0);
    assert_eq!(store.read_block_cached(42, &first).unwrap(), b"sealed");
    assert_eq!(cache.stats().fills, 1);
    cache.shutdown_matrixcache_navy_recovery().unwrap();
    assert!(cache.shutdown_matrixcache_navy_recovery().is_err());
    assert_eq!(store.read_block_cached(42, &first).unwrap(), b"sealed");
    assert_eq!(cache.stats().fills, 1);
    drop(cache);

    let reopened = store.reopen_adopting_for_test();
    let cache = open_cache();
    assert!(reopened.attach_block_cache(cache.clone()));
    let before = reopened.stats();
    let mut batch = reopened.read_block_cache_batch(
        42, [Some(&first), Some(&active), None, Some(&second), Some(&second), Some(&first)].into_iter(),
    ).unwrap().into_iter();
    assert_eq!(batch.next().unwrap().unwrap().unwrap().as_ref(), b"sealed");
    assert!(batch.next().unwrap().is_none(), "the active slab uses a point read");
    assert!(batch.next().unwrap().is_none());
    let cold = batch.next().unwrap().unwrap().unwrap();
    let duplicate = batch.next().unwrap().unwrap().unwrap();
    assert_eq!(cold.as_ref(), b"second");
    assert!(std::ptr::eq(cold.as_ref(), duplicate.as_ref()));
    assert_eq!(batch.next().unwrap().unwrap().unwrap().as_ref(), b"sealed");
    assert_eq!(cache.stats().disk_hits, 2);
    assert_eq!(cache.stats().fills, 1);
    let after = reopened.stats();
    assert_eq!(after.bytes_read - before.bytes_read, second.length());
    assert_eq!(after.logical_bytes_read - before.logical_bytes_read, 24);
}

#[test]
fn productive_batches_have_constant_publications_and_syncs_and_idle_has_zero() {
    for count in [1, 17] {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        for id in 0..=count {
            store.install_slab(id, b"exact").unwrap();
        }
        counts();
        let gc = store
            .gc_slabs_before_with_live_refs_delayed_destroy(count, [count])
            .unwrap();
        assert_eq!(gc.delayed_destroy_block_slab_ids.len(), count as usize);
        let gc_io = counts();
        assert_eq!(gc_io.publications, 2);
        assert_eq!(gc_io.metadata_syncs, 2); // one Index barrier per publication
        assert_eq!(gc_io.directory_syncs, 2); // root and trash
        assert_eq!((gc_io.links, gc_io.data_syncs), (0, 0));
        let idle = store
            .gc_slabs_before_with_live_refs_delayed_destroy(count, [count])
            .unwrap();
        assert!(idle.removed_block_slab_ids.is_empty());
        assert_eq!(counts(), IoCounts::default());
        let young = store
            .purge_delayed_destroy_slabs_older_than(u64::MAX)
            .unwrap();
        assert!(young.purged_block_slab_ids.is_empty());
        assert_eq!(counts(), IoCounts::default());
        let purge = store.purge_delayed_destroy_slabs_older_than(0).unwrap();
        assert_eq!(purge.purged_block_slab_ids.len(), count as usize);
        let purge_io = counts();
        assert_eq!(purge_io.publications, 2);
        assert_eq!(purge_io.metadata_syncs, 2); // one Index barrier per publication
        assert_eq!(purge_io.directory_syncs, 2); // trash and anchors
        assert_eq!((purge_io.links, purge_io.data_syncs), (0, 0));
        assert!(store.catalog().namespace.pending.is_empty());
        assert!(store.catalog().namespace.history.is_empty());
        assert_eq!(store.catalog().namespace.current.len(), 1);
    }
}

#[test]
fn owned_reservation_cleanup_adds_only_a_fixed_number_of_batch_barriers() {
    let mut observed = Vec::new();
    for count in [1, 13] {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let mut retired = Vec::new();
        for _ in 0..count {
            retired.push(
                store
                    .append_block_of_object_for_shard(42, b"payload", None, None, 0)
                    .unwrap()
                    .block_slab_id(),
            );
            store.roll_slab_for_shard(42).unwrap();
        }
        store.sync_durable().unwrap();
        let active = store.active_block_slab_ids();
        counts();
        let collected = store
            .gc_slabs_before_with_live_refs_delayed_destroy(u64::MAX, active)
            .unwrap();
        assert_eq!(collected.delayed_destroy_block_slab_ids, retired);
        assert_eq!(counts().publications, 2);
        let purged = store.purge_delayed_destroy_slabs_older_than(0).unwrap();
        assert_eq!(purged.purged_block_slab_ids, retired);
        let io = counts();
        assert_eq!(
            (io.publications, io.metadata_syncs, io.links, io.data_syncs),
            (2, 2, 0, 0)
        );
        observed.push(io.directory_syncs);
    }
    assert_eq!(observed, vec![5, 5]);
}

#[test]
fn failed_transition_and_namespace_sync_recover_before_retry_or_reopen() {
    for phase in [
        "identity_before_rename",
        "identity_after_rename",
        "namespace_sync",
    ] {
        for retry_in_process in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let store = BlockStore::new(root.path());
            store.install_slab(0, b"exact predecessor").unwrap();
            store.install_slab(1, b"current").unwrap();
            slab_operations::ERROR.with(|slot| slot.set(Some(phase)));
            let failed = store.gc_slabs_before_with_live_refs_delayed_destroy(1, [1]);
            slab_operations::ERROR.with(|slot| slot.set(None));
            assert!(failed.is_err(), "{phase}");
            assert!(store.capture_slab_read(0).is_err());
            assert!(store.read_slab(0).is_err());
            assert!(store.catalog().namespace.pending.contains_key(&0));
            if retry_in_process {
                store.retry_namespace_debt().unwrap();
            }
            drop(store);
            let reopened = BlockStore::new(root.path());
            assert_eq!(reopened.read_slab(0).unwrap(), b"exact predecessor");
            assert!(reopened.catalog().namespace.pending.is_empty());
            reopened
                .gc_slabs_before_with_live_refs_delayed_destroy(1, [1])
                .unwrap();
            assert_eq!(
                reopened
                    .purge_delayed_destroy_slabs_checked(0, [0])
                    .unwrap()
                    .restored_block_slab_ids,
                vec![0]
            );
            assert_eq!(reopened.read_slab(0).unwrap(), b"exact predecessor");
        }
    }
}

#[test]
fn failed_replacement_never_serves_candidate_and_recovery_restores_predecessor() {
    for phase in [
        "identity_data_sync",
        "identity_before_rename",
        "identity_after_rename",
        "install_directory_sync",
    ] {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.install_slab(0, b"predecessor").unwrap();
        slab_operations::ERROR.with(|slot| slot.set(Some(phase)));
        let failed = store.install_slab(0, b"candidate bytes");
        slab_operations::ERROR.with(|slot| slot.set(None));
        assert!(failed.is_err(), "{phase}");
        assert!(store.capture_slab_read(0).is_err());
        assert!(store.read_slab(0).is_err());
        drop(store);
        let reopened = BlockStore::new(root.path());
        assert_eq!(reopened.read_slab(0).unwrap(), b"predecessor");
        reopened.install_slab(0, b"candidate bytes").unwrap();
        assert_eq!(reopened.read_slab(0).unwrap(), b"candidate bytes");
    }
}

#[test]
fn post_namespace_manifest_failures_reopen_to_a_valid_committed_binding() {
    for phase in ["temp_sync", "directory_sync"] {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.install_slab(0, b"predecessor").unwrap();
        let mut ticket = store.slab_operation(0).unwrap();
        let plan = store.namespace_plan(0, Action::Install).unwrap();
        let batch = store
            .prepare_namespace(vec![plan], std::slice::from_mut(&mut ticket))
            .unwrap();
        drop(
            batch
                .write_candidate(&store, &ticket, b"candidate")
                .unwrap(),
        );
        batch.execute(&store, &ticket).unwrap();
        sync_names(root.path(), true, false).unwrap();
        let tally = Arc::new(());
        let earlier = store.compaction_pin_snapshot(&tally, std::iter::empty());
        let reader = store.clone();
        let token = tally.clone();
        let (send, receive) = std::sync::mpsc::channel();
        catalog_publication::PUBLICATION_HOOK.with(|slot| {
            *slot.borrow_mut() = Some(("captured", Box::new(move || {
                send.send(reader.compaction_pin_snapshot(&token, std::iter::empty())).unwrap();
            })));
        });
        catalog_publication::PUBLICATION_ERROR.with(|slot| slot.set(Some(phase)));
        let failed = batch.commit(&mut store.catalog(), std::slice::from_ref(&ticket));
        catalog_publication::PUBLICATION_ERROR.with(|slot| slot.set(None));
        assert!(failed.is_err());
        let tentative = receive.try_recv().expect("missing publication capture");
        assert!(Arc::ptr_eq(&earlier, &tentative));
        let restored = store.compaction_pin_snapshot(&tally, std::iter::empty());
        assert!(Arc::ptr_eq(&tentative, &restored));
        assert_eq!(*earlier, BTreeSet::from([0]));
        assert_eq!(*restored, *earlier);
        drop(ticket);
        assert!(store.capture_slab_read(0).is_err());
        drop(store);
        let reopened = BlockStore::new(root.path());
        let expected: &[u8] = if phase == "temp_sync" {
            b"predecessor"
        } else {
            b"candidate"
        };
        assert_eq!(reopened.read_slab(0).unwrap(), expected);
        assert!(reopened.catalog().namespace.pending.is_empty());
    }
}

#[test]
fn failed_unlink_and_sync_do_not_lose_recovery_authority() {
    for phase in ["unlink", "namespace_sync"] {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        collected(&store);
        slab_operations::ERROR.with(|slot| slot.set(Some(phase)));
        let failed = store.purge_delayed_destroy_slabs_older_than(0);
        slab_operations::ERROR.with(|slot| slot.set(None));
        assert!(failed.is_err());
        drop(store);
        let reopened = BlockStore::new(root.path());
        assert_eq!(
            reopened
                .purge_delayed_destroy_slabs_checked(0, [0])
                .unwrap()
                .restored_block_slab_ids,
            vec![0]
        );
        assert_eq!(reopened.read_slab(0).unwrap(), b"first incarnation");
    }
}

#[test]
fn legacy_unique_migrates_and_legacy_ambiguous_never_guesses() {
    for count in [1, 2] {
        let root = tempfile::tempdir().unwrap();
        let trash = delayed_destroy_dir(root.path());
        fs::create_dir_all(&trash).unwrap();
        for suffix in 0..count {
            fs::write(
                trash.join(format!(
                    "block_segment_00000000000000000000.seg.deleted.{suffix}"
                )),
                format!("legacy {suffix}"),
            )
            .unwrap();
        }
        fs::write(slab_path(root.path(), 1), b"live").unwrap();
        let store = BlockStore::new(root.path());
        assert!(!marker(root.path()).exists());
        let report = store.purge_delayed_destroy_slabs_checked(0, [0]).unwrap();
        if count == 1 {
            assert_eq!(report.restored_block_slab_ids, vec![0]);
            assert_eq!(store.read_slab(0).unwrap(), b"legacy 0");
        } else {
            assert!(report.restored_block_slab_ids.is_empty());
            assert_eq!(report.restore_blocked_block_slab_ids, vec![0, 0]);
            assert!(!slab_path(root.path(), 0).exists());
        }
    }
}

#[test]
fn legacy_owned_slab_reopens_from_its_shard_directory() {
    for interrupted in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let id = 17;
        let owner = 7;
        let header = super::super::record::encode_slab_owner(id, owner);
        let old_path = slab_path_of(root.path(), None, id);
        let new_path = slab_path_of(root.path(), Some(owner), id);
        fs::write(&old_path, header).unwrap();
        fs::write(owned_writer::reservation_path(root.path(), id), header).unwrap();
        if interrupted {
            fs::create_dir_all(new_path.parent().unwrap()).unwrap();
            fs::hard_link(&old_path, &new_path).unwrap();
        }

        for _ in 0..2 {
            let store = BlockStore::new(root.path());
            // The open moves the file into its shard's directory and builds no row for it; the
            // owning shard's load adopts it from the file, which its reservation names.
            store.adopt_shard_slabs(owner, &[]).unwrap();
            assert_eq!(store.read_slab(id).unwrap(), header);
            assert!(!old_path.exists());
            assert!(new_path.is_file());
        }
    }
}

#[test]
fn missing_or_corrupt_identity_manifest_rebuilds_and_a_downgraded_one_fails_closed() {
    for corruption in [0, 1, 2] {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.install_slab(0, b"exact").unwrap();
        let descriptors = store.slab_descriptors();
        drop(store);
        slab_index::legacy(root.path());
        match corruption {
            0 => assert!(!slab_manifest_path(root.path()).exists()),
            1 => fs::write(slab_manifest_path(root.path()), b"broken frame").unwrap(),
            _ => fs::write(
                slab_manifest_path(root.path()),
                slab_manifest_wire::encode_slab_manifest(1, &descriptors),
            )
            .unwrap(),
        }
        let reopened = BlockStore::new(root.path());
        if corruption == 2 {
            // A manifest that decodes without an identity catalog is a downgrade, not a loss.
            assert!(reopened.read_slab(0).is_err());
            assert!(reopened.install_slab(0, b"different").is_err());
        } else {
            // Lost or unreadable: every incarnation is rebuilt from its anchor.
            assert_eq!(reopened.read_slab(0).unwrap(), b"exact");
            assert!(reopened.slab_descriptors().iter().any(|slab| slab.block_slab_id == 0));
            drop(reopened);
            assert_eq!(BlockStore::new(root.path()).read_slab(0).unwrap(), b"exact");
        }
        assert_eq!(fs::read(slab_path(root.path(), 0)).unwrap(), b"exact");
    }
}

fn highest_slab_id(store: &BlockStore) -> u64 {
    store.slab_descriptors().iter().map(|slab| slab.block_slab_id).max().unwrap_or_default()
}

#[test]
fn a_rebuild_binds_only_files_proven_by_an_anchor() {
    let root = tempfile::tempdir().unwrap();
    let store = BlockStore::new(root.path());
    store.install_slab(0, b"exact").unwrap();
    store.install_slab(1, b"live").unwrap();
    drop(store);
    let foreign = 5;
    fs::write(slab_path(root.path(), foreign), b"not this store's").unwrap();
    slab_index::legacy(root.path());

    let reopened = BlockStore::new(root.path());
    assert_eq!(reopened.read_slab(0).unwrap(), b"exact");
    assert_eq!(reopened.read_slab(1).unwrap(), b"live");
    assert!(reopened.read_slab(foreign).is_err());
    assert!(!reopened.slab_descriptors().iter().any(|slab| slab.block_slab_id == foreign));
    assert!(!reopened.slab_ids().unwrap().contains(&foreign));
    reopened.gc_slabs_before_with_live_refs_delayed_destroy(u64::MAX, [0, 1]).unwrap();
    let address = reopened.append_block_of_object_for_shard(3, b"after rebuild", None, None, 0).unwrap();
    assert!(address.block_slab_id() > foreign);
    assert_eq!(fs::read(slab_path(root.path(), foreign)).unwrap(), b"not this store's");
}

#[test]
fn a_slab_file_replaced_under_its_anchor_refuses_the_rebuild() {
    let root = tempfile::tempdir().unwrap();
    let store = BlockStore::new(root.path());
    store.install_slab(0, b"exact").unwrap();
    drop(store);
    slab_index::legacy(root.path());
    // A new inode under the bound name: the anchor still holds the original bytes.
    fs::remove_file(slab_path(root.path(), 0)).unwrap();
    fs::write(slab_path(root.path(), 0), b"replaced").unwrap();

    let reopened = BlockStore::new(root.path());
    assert!(reopened.read_slab(0).is_err());
    assert!(reopened.install_slab(0, b"different").is_err());
    assert_eq!(fs::read(slab_path(root.path(), 0)).unwrap(), b"replaced");
    let anchors = fs::read_dir(objects(root.path())).unwrap().count();
    assert_eq!(anchors, 1, "the anchor holding the original bytes must survive the refused open");
}

#[test]
fn an_unbound_file_at_a_slab_name_is_never_read_moved_or_reallocated() {
    let root = tempfile::tempdir().unwrap();
    let store = BlockStore::new(root.path());
    let first = store.append_block_of_object_for_shard(7, b"owned", None, None, 0).unwrap();
    store.sync_durable().unwrap();
    let planted = highest_slab_id(&store) + 1;
    let metas = store.shard_metas_for_test();
    drop(store);
    fs::write(slab_path(root.path(), planted), b"planted bytes").unwrap();

    let reopened = BlockStore::new(root.path()).adopted_for_test(&metas);
    assert_eq!(reopened.read(&first).unwrap(), b"owned");
    assert_eq!(fs::read(slab_path(root.path(), planted)).unwrap(), b"planted bytes");
    assert!(!reopened.slab_ids().unwrap().contains(&planted));
    reopened.gc_slabs_before_with_live_refs_delayed_destroy(u64::MAX, [first.block_slab_id()]).unwrap();
    reopened.purge_delayed_destroy_slabs_older_than(0).unwrap();
    assert_eq!(fs::read(slab_path(root.path(), planted)).unwrap(), b"planted bytes");
    let rolled = reopened.roll_slab_for_shard(7).unwrap().new_block_slab_id;
    assert!(rolled > planted, "the planted id {planted} must never be allocated, got {rolled}");
    let legacy = reopened.append(b"legacy write").unwrap();
    assert_ne!(legacy.block_slab_id(), planted);
    assert_eq!(fs::read(slab_path(root.path(), planted)).unwrap(), b"planted bytes");
    assert_eq!(reopened.reopen_adopting_for_test().read(&first).unwrap(), b"owned");
    assert_eq!(fs::read(slab_path(root.path(), planted)).unwrap(), b"planted bytes");
}

#[test]
fn wrong_anchor_inode_is_not_authority_even_with_same_length_and_payload() {
    let root = tempfile::tempdir().unwrap();
    let store = BlockStore::new(root.path());
    store.install_slab(0, b"same bytes").unwrap();
    drop(store);
    fs::remove_file(slab_path(root.path(), 0)).unwrap();
    fs::write(slab_path(root.path(), 0), b"same bytes").unwrap();
    let reopened = BlockStore::new(root.path());
    assert!(reopened.read_slab(0).is_err());
    assert!(reopened.capture_slab_read(0).is_err());
}

#[test]
fn lazy_binding_survives_restart_and_materialization_keeps_its_token() {
    let root = tempfile::tempdir().unwrap();
    let store = BlockStore::new(root.path());
    collected(&store);
    store
        .install_lazy_checkpoint_slabs(&[LazyCheckpointSlab {
            block_slab_id: 0,
            physical_bytes: 5,
            logical_bytes: 5,
            ..Default::default()
        }])
        .unwrap();
    let before = store.catalog().namespace.current[&0].clone();
    let Binding::Lazy { token } = before else {
        panic!("lazy binding missing");
    };
    drop(store);
    let reopened = BlockStore::new(root.path());
    let blocked = reopened
        .purge_delayed_destroy_slabs_checked(0, [0])
        .unwrap();
    assert!(blocked.restored_block_slab_ids.is_empty());
    assert!(!slab_path(root.path(), 0).exists());
    reopened.install_slab(0, b"fresh").unwrap();
    assert_eq!(
        reopened.catalog().namespace.current[&0],
        Binding::Root { token }
    );
    assert_eq!(reopened.read_slab(0).unwrap(), b"fresh");
}

#[test]
fn shared_read_fence_refuses_mutation_until_exact_reader_finishes() {
    let root = tempfile::tempdir().unwrap();
    let store = BlockStore::new(root.path());
    store.install_slab(0, b"protected").unwrap();
    let read = store.slab_read_guard(0).unwrap();
    assert!(store.try_slab_operation(0).is_none());
    assert_eq!(fs::read(slab_path(root.path(), 0)).unwrap(), b"protected");
    drop(read);
    assert!(store.try_slab_operation(0).is_some());
}

#[test]
fn failed_owned_materialization_rolls_back_its_reservation_with_the_lazy_binding() {
    let root = tempfile::tempdir().unwrap();
    let store = BlockStore::new(root.path());
    store.install_slab(1, b"current").unwrap();
    let header = super::super::record::encode_slab_owner(0, 42);
    store
        .install_lazy_checkpoint_slabs(&[LazyCheckpointSlab {
            block_slab_id: 0,
            physical_bytes: header.len() as u64,
            ..Default::default()
        }])
        .unwrap();
    let original = store.catalog().namespace.current[&0].clone();
    let mut retained = BlockStoreReadSnapshot::new(&store);
    slab_operations::ERROR.with(|slot| slot.set(Some("identity_after_rename")));
    let failed = store.stage_transferred_slab(0, &header, Some(42), &mut retained, true);
    slab_operations::ERROR.with(|slot| slot.set(None));
    let failure = failed.expect_err("the injected rename failure stops the materialization").to_string();
    assert!(failure.contains("injected slab identity_after_rename failure"), "{failure}");
    assert!(!retained.covers(0));
    drop(retained);
    drop(store);
    let reopened = BlockStore::new(root.path());
    assert_eq!(reopened.catalog().namespace.current[&0], original);
    assert!(!owned_writer::reservation_path(root.path(), 0).exists());
    assert_eq!(reopened.read_slab(1).unwrap(), b"current");
    let mut retained = BlockStoreReadSnapshot::new(&reopened);
    reopened
        .stage_transferred_slab(0, &header, Some(42), &mut retained, true)
        .unwrap();
    assert!(retained.covers(0));
    assert_eq!(
        reopened
            .read_slab_for_transfer_retained(&retained, 0)
            .unwrap()
            .0,
        header
    );
}

#[test]
fn completion_invalidates_an_empty_scan_started_after_admission() {
    use std::sync::mpsc;
    use std::time::Duration;
    let root = tempfile::tempdir().unwrap();
    let store = BlockStore::new(root.path());
    store.install_slab(0, b"retiring").unwrap();
    store.install_slab(1, b"current").unwrap();
    store
        .append_block_of_object_for_shard(42, b"peer seed", None, None, 0)
        .unwrap();
    let (entered, ready) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let collecting = store.clone();
    let gc = std::thread::spawn(move || {
        slab_operations::HOOK.with(|slot| {
            *slot.borrow_mut() = Some((
                "identity_before_transition",
                Box::new(move |id| {
                    assert_eq!(id, 0);
                    entered.send(()).unwrap();
                    resume.recv_timeout(Duration::from_secs(15)).unwrap();
                }),
            ))
        });
        collecting
            .gc_slabs_before_with_live_refs_delayed_destroy(1, [1])
            .unwrap()
    });
    ready.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(store
        .purge_delayed_destroy_slabs_older_than(0)
        .unwrap()
        .purged_block_slab_ids
        .is_empty());
    assert!(store.catalog().quarantine_known_empty);
    let peer = store.clone();
    let (done, completed) = mpsc::channel();
    let writer = std::thread::spawn(move || {
        let address = peer
            .append_block_of_object_for_shard(42, b"peer progress", None, None, 1)
            .unwrap();
        peer.sync_relocation_destinations(42, [&address]).unwrap();
        done.send(address).unwrap();
    });
    let observed = completed.recv_timeout(Duration::from_secs(5));
    release.send(()).unwrap();
    assert_eq!(gc.join().unwrap().delayed_destroy_block_slab_ids, vec![0]);
    writer.join().unwrap();
    assert!(!store.catalog().quarantine_known_empty);
    assert_eq!(
        store
            .read(&observed.expect("GC held the shared catalog during namespace I/O"))
            .unwrap(),
        b"peer progress"
    );
    assert_eq!(
        store
            .purge_delayed_destroy_slabs_older_than(0)
            .unwrap()
            .purged_block_slab_ids,
        vec![0]
    );
}

#[test]
fn legacy_root_plus_same_id_trash_is_not_a_proven_current_incarnation() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir_all(delayed_destroy_dir(root.path())).unwrap();
    fs::write(slab_path(root.path(), 0), b"unresolved root").unwrap();
    fs::write(
        delayed_destroy_dir(root.path()).join("block_segment_00000000000000000000.seg.deleted.1"),
        b"unresolved history",
    )
    .unwrap();
    let store = BlockStore::new(root.path());
    assert!(store.read_slab(0).is_err());
    assert!(store.capture_slab_read(0).is_err());
    assert!(!marker(root.path()).exists());
    assert_eq!(
        fs::read(slab_path(root.path(), 0)).unwrap(),
        b"unresolved root"
    );
}

#[test]
fn legacy_unknown_arrival_gets_a_full_window_not_an_old_payload_mtime() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir_all(delayed_destroy_dir(root.path())).unwrap();
    let path =
        delayed_destroy_dir(root.path()).join("block_segment_00000000000000000000.seg.deleted.1");
    fs::write(&path, b"legacy").unwrap();
    File::open(&path)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1))
        .unwrap();
    let before = now_unix_ms();
    let store = BlockStore::new(root.path());
    let Binding::Quarantine { arrived_ms, .. } = store.catalog().namespace.current[&0].clone()
    else {
        panic!("unique legacy path lost its binding");
    };
    assert!(arrived_ms >= before);
    let report = store
        .purge_delayed_destroy_slabs_older_than(DELAYED_DESTROY_MIN_AGE_MS)
        .unwrap();
    assert_eq!(report.retained_too_young_block_slab_ids, vec![0]);
    assert!(report.purged_block_slab_ids.is_empty());
}

#[test]
fn stale_batch_cannot_act_through_a_new_ticket_for_the_same_id() {
    for action in [Action::Install, Action::Quarantine] {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.install_slab(0, b"exact surviving bytes").unwrap();
        fs::create_dir_all(delayed_destroy_dir(root.path())).unwrap();
        let mut original = store.slab_operation(0).unwrap();
        let plan = store.namespace_plan(0, action).unwrap();
        let batch = store
            .prepare_namespace(vec![plan], std::slice::from_mut(&mut original))
            .unwrap();
        drop(original);
        let replacement = store.slab_operation(0).unwrap();
        counts();
        assert!(batch
            .write_candidate(&store, &replacement, b"forbidden candidate")
            .is_err());
        assert!(batch.execute(&store, &replacement).is_err());
        assert!(batch
            .commit(&mut store.catalog(), std::slice::from_ref(&replacement))
            .is_err());
        assert!(batch
            .cleanup(&store, std::slice::from_ref(&replacement))
            .is_err());
        assert_eq!(counts(), IoCounts::default());
        assert_eq!(
            fs::read(slab_path(root.path(), 0)).unwrap(),
            b"exact surviving bytes"
        );
        store
            .recover_namespace(std::slice::from_ref(&replacement))
            .unwrap();
        drop(replacement);
        assert_eq!(store.read_slab(0).unwrap(), b"exact surviving bytes");
    }
}

#[test]
fn reports_and_scans_refuse_busy_or_failed_identity_authority() {
    let root = tempfile::tempdir().unwrap();
    let store = BlockStore::new(root.path());
    store.install_slab(0, b"bytes").unwrap();
    let ticket = store.slab_operation(0).unwrap();
    assert!(store.slab_block_counts().is_err());
    assert!(store.slab_reports().is_err());
    assert!(store.corrupt_slab_ids().is_err());
    assert!(store.stream_backed_slab_runtime_report().is_err());
    drop(ticket);
    assert!(store.slab_block_counts().is_ok());
    let descriptors = store.slab_descriptors();
    drop(store);
    slab_index::legacy(root.path());
    // A manifest without an identity catalog (a downgrade) still fails identity recovery; a
    // missing one is rebuilt from anchors and would leave nothing to refuse.
    fs::write(
        slab_manifest_path(root.path()),
        slab_manifest_wire::encode_slab_manifest(1, &descriptors),
    )
    .unwrap();
    let failed = BlockStore::new(root.path());
    assert!(failed.slab_block_counts().is_err());
    assert!(failed.slab_reports().is_err());
    assert!(failed.corrupt_slab_ids().is_err());
    assert!(failed.stream_backed_slab_runtime_report().is_err());
}

#[test]
fn count_memo_cannot_reuse_a_same_length_same_mtime_replacement() {
    let root = tempfile::tempdir().unwrap();
    let options = BlockStoreOptions {
        compression_enabled: false,
        ..Default::default()
    };
    let store = BlockStore::with_options(root.path(), options);
    let mut pair = encode_block_record(b"a", 0, None, None, options)
        .unwrap()
        .bytes;
    pair.extend(
        encode_block_record(b"b", 1, None, None, options)
            .unwrap()
            .bytes,
    );
    let payload = vec![b'x'; pair.len() - BLOCK_RECORD_HEADER_LEN];
    let single = encode_block_record(&payload, 0, None, None, options)
        .unwrap()
        .bytes;
    assert_eq!(pair.len(), single.len());
    let stamp = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1234);
    store.install_slab(0, &pair).unwrap();
    File::open(slab_path(root.path(), 0))
        .unwrap()
        .set_modified(stamp)
        .unwrap();
    assert_eq!(store.slab_block_counts().unwrap()[0].2, 2);
    store.install_slab(0, &single).unwrap();
    File::open(slab_path(root.path(), 0))
        .unwrap()
        .set_modified(stamp)
        .unwrap();
    super::super::SLAB_COUNT_FULL_READS.with(|cell| cell.set(0));
    // The process-wide count a server exports moves with the miss too. Other tests may add to it
    // concurrently, so the check is a lower bound on the move, never an exact total.
    let exported = |name: &str| crate::durability_metrics::snapshot().get(name).copied().unwrap_or(0);
    let (reads_before, bytes_before) = (
        exported("block_store_slab_count_full_read"),
        exported("block_store_slab_count_full_read_bytes"),
    );
    assert_eq!(store.slab_block_counts().unwrap()[0].2, 1);
    assert_eq!(
        super::super::SLAB_COUNT_FULL_READS.with(|cell| cell.get()),
        1
    );
    assert!(exported("block_store_slab_count_full_read") >= reads_before + 1,
        "a census miss read the slab but the exported count did not move");
    assert!(exported("block_store_slab_count_full_read_bytes") >= bytes_before + single.len() as u64,
        "a census miss read {} bytes but the exported byte count did not move by that much", single.len());
    assert_eq!(store.slab_block_counts().unwrap()[0].2, 1);
    assert_eq!(
        super::super::SLAB_COUNT_FULL_READS.with(|cell| cell.get()),
        1
    );
}

#[test]
fn empty_open_defers_catalog_until_first_write() {
    let root = tempfile::tempdir().unwrap();
    let path = slab_manifest_path(root.path());
    drop(BlockStore::new(root.path()));
    assert!(!durable_namespace::marker(root.path()).exists());
    assert!(!path.exists());
    // Interruption before the first catalog rename.
    fs::write(path.with_extension("tmp.42"), b"torn").unwrap();
    let store = BlockStore::new(root.path());
    assert!(!path.exists());
    let address = store.append(b"first record").unwrap();
    assert!(!path.exists());
    drop(store);
    assert_eq!(BlockStore::new(root.path()).read(&address).unwrap(), b"first record");
}

#[cfg(target_os = "linux")]
#[test]
fn empty_managed_store_commits_catalog_before_binding() {
    let blocks = tempfile::tempdir().unwrap();
    let index = tempfile::tempdir().unwrap();
    let mut store = BlockStore::new(blocks.path());
    store.begin_stored_export_census(index.path(), true).unwrap();
    assert!(!slab_manifest_path(blocks.path()).exists());
    assert!(slab_index::current(blocks.path()).unwrap().is_some());
    drop(store);
    let mut reopened = BlockStore::new(blocks.path());
    reopened.begin_stored_export_census(index.path(), false).unwrap();
}
