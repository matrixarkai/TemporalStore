// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::sync::{atomic::Ordering, mpsc, Barrier};
use std::time::{Duration, Instant};

fn append(store: &BlockStore, shard: u64, bytes: &[u8]) -> ElementEntry {
    store.append_block_of_object_for_shard(shard, bytes, None, None, 0).unwrap()
}

#[test]
fn warm_prepare_and_peer_append_do_not_wait_for_a_directory_publisher() {
    let root = tempfile::tempdir().unwrap();
    let store = BlockStore::new(root.path());
    let first = append(&store, 7, b"first owner");
    let peer = append(&store, 42, b"peer before");
    store.sync_durable().unwrap();
    let outcome = std::thread::scope(|scope| {
        let held = store.owned_directory.write();
        let writes = store.owned_directory.writes.load(Ordering::Relaxed);
        let (send, receive) = mpsc::channel();
        let worker_store = &store;
        let worker = scope.spawn(move || {
            assert!(worker_store.prepare_next_slab_for_shard(7, u64::MAX).unwrap().is_none());
            let next = append(worker_store, 42, b"peer while publisher parked");
            worker_store.sync_durable().unwrap();
            send.send(next).unwrap();
        });
        let completed = receive.recv_timeout(Duration::from_secs(5));
        let extra_writes = store.owned_directory.writes.load(Ordering::Relaxed) - writes;
        drop(held);
        worker.join().unwrap();
        (completed, extra_writes)
    });
    let next = outcome.0.expect("warm operations must finish before publisher release");
    assert_eq!(outcome.1, 0);
    assert_eq!(next.block_slab_id(), peer.block_slab_id());
    drop(store);
    let reopened = BlockStore::new(root.path());
    assert_eq!(reopened.read(&first).unwrap(), b"first owner");
    assert_eq!(reopened.read(&peer).unwrap(), b"peer before");
    assert_eq!(reopened.read(&next).unwrap(), b"peer while publisher parked");
}

#[test]
fn cold_creation_still_waits_and_rechecks_the_published_admission_fence() {
    let directory = OwnedWriterDirectory::new(BTreeMap::new(), BlockStoreOptions::default(), None, BTreeMap::new());
    let (arrived, waiting) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    *directory.after_cold_miss.lock().unwrap() = Some((arrived, resume));
    let result = std::thread::scope(|scope| {
        let mut held = directory.write();
        held.recovery_error = Some("published recovery fence".into());
        let writes = directory.writes.load(Ordering::Relaxed);
        let (send, receive) = mpsc::channel();
        let directory_ref = &directory;
        let worker = scope.spawn(move || { send.send(directory_ref.get_or_insert(7)).unwrap(); });
        let reached = waiting.recv_timeout(Duration::from_secs(3));
        let _ = release.send(());
        let deadline = Instant::now() + Duration::from_secs(3);
        while directory.writes.load(Ordering::Relaxed) == writes && Instant::now() < deadline {
            std::thread::yield_now();
        }
        let attempted = directory.writes.load(Ordering::Relaxed) > writes;
        let blocked = matches!(receive.try_recv(), Err(mpsc::TryRecvError::Empty));
        drop(held);
        let result = receive.recv_timeout(Duration::from_secs(3));
        worker.join().unwrap();
        (reached, attempted, blocked, result)
    });
    result.0.unwrap();
    assert!(result.1 && result.2, "cold insertion must reach and wait for the actual publisher");
    assert!(result.3.unwrap().is_err());
    assert!(directory.read().writers.is_empty());
    assert!(directory.existing(7).is_err());
}

#[test]
fn concurrent_first_creators_publish_one_writer_and_exact_options() {
    let options = BlockStoreOptions { compression_min_bytes: 999, compression_level: 11, ..Default::default() };
    let directory = OwnedWriterDirectory::new(BTreeMap::new(), options, None, BTreeMap::new());
    let start = Barrier::new(8);
    let writers = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..8).map(|_| scope.spawn(|| {
            start.wait();
            directory.get_or_insert(7).unwrap()
        })).collect();
        workers.into_iter().map(|worker| worker.join().unwrap()).collect::<Vec<_>>()
    });
    assert_eq!(directory.read().writers.len(), 1);
    for (writer, observed) in &writers {
        assert!(Arc::ptr_eq(writer, &writers[0].0));
        assert_eq!(*observed, options);
    }
    assert!(Arc::ptr_eq(&directory.existing(7).unwrap().unwrap(), &writers[0].0));
}

#[test]
fn an_unwinding_publisher_is_poisoned_and_does_not_publish_partial_membership() {
    let directory = OwnedWriterDirectory::new(BTreeMap::new(), BlockStoreOptions::default(), None, BTreeMap::new());
    let prior = directory.get_or_insert(7).unwrap().0;
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut write = directory.write();
        write.writers.insert(99, Arc::new(OwnedWriterEntry::default()));
        panic!("interrupt directory publication");
    }));
    assert!(failed.is_err());
    let published = directory.state.load();
    assert_eq!(published.writers.len(), 1);
    assert!(Arc::ptr_eq(&published.writers[&7], &prior));
    assert!(!published.writers.contains_key(&99));
    assert!(directory.writer.is_poisoned());
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| directory.existing(7))).is_err());
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| directory.get_or_insert(99))).is_err());
}

#[test]
fn selected_writer_lock_still_blocks_its_owner_while_a_peer_appends() {
    let root = tempfile::tempdir().unwrap();
    let store = BlockStore::new(root.path());
    let first = append(&store, 7, b"selected before");
    append(&store, 42, b"peer before");
    let selected = store.owned_directory.existing(7).unwrap().unwrap();
    let outcome = std::thread::scope(|scope| {
        let held = selected.lock().unwrap();
        let (entered, attempted) = mpsc::channel();
        *store.owned_directory.next_writer_lock.lock().unwrap() = Some(entered);
        let (send, receive) = mpsc::channel();
        let worker_store = &store;
        let selected_worker = scope.spawn(move || { send.send(append(worker_store, 7, b"selected after")).unwrap(); });
        let arrived = attempted.recv_timeout(Duration::from_secs(3));
        let blocked = matches!(receive.try_recv(), Err(mpsc::TryRecvError::Empty));
        let (peer_send, peer_receive) = mpsc::channel();
        let peer_worker = scope.spawn(move || { peer_send.send(append(worker_store, 42, b"peer during hold")).unwrap(); });
        let peer = peer_receive.recv_timeout(Duration::from_secs(5));
        let still_blocked = matches!(receive.try_recv(), Err(mpsc::TryRecvError::Empty));
        drop(held);
        selected_worker.join().unwrap();
        peer_worker.join().unwrap();
        (arrived, blocked, peer, still_blocked, receive.recv())
    });
    outcome.0.unwrap();
    assert!(outcome.1 && outcome.3);
    let peer = outcome.2.expect("peer must complete before selected writer release");
    let next = outcome.4.unwrap();
    assert_eq!(next.block_slab_id(), first.block_slab_id());
    store.sync_durable().unwrap();
    drop(selected);
    drop(store);
    let reopened = BlockStore::new(root.path());
    assert_eq!(reopened.read(&first).unwrap(), b"selected before");
    assert_eq!(reopened.read(&next).unwrap(), b"selected after");
    assert_eq!(reopened.read(&peer).unwrap(), b"peer during hold");
}
