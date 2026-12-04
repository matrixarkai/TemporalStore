// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::sync::{mpsc, Barrier};
use std::time::Duration;

fn append(store: &LocalIndexLogStore, shard: ShardId, anchor: u64) -> u64 {
    store.append_delta(shard, Vec::new(), Vec::new(), Some(anchor), None, true, true).unwrap()
}

#[test]
fn existing_index_handles_and_durable_appends_do_not_wait_for_the_directory_writer() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    let first = store.handle(1);
    let peer = store.handle(2);
    append(&store, 1, 10);
    append(&store, 2, 20);
    let held = store.streams.handles.hold_writer_for_test();
    std::thread::scope(|scope| {
        let (send, receive) = mpsc::channel();
        let store = &store;
        let first = &first;
        let peer = &peer;
        let worker = scope.spawn(move || {
            assert!(Arc::ptr_eq(&store.handle(1), first));
            assert!(Arc::ptr_eq(&store.handle(2), peer));
            assert!(Arc::ptr_eq(&store.meta_slot(1), &first.meta));
            assert!(Arc::ptr_eq(&store.bucket_dump_slot(2), &peer.bucket_dumps));
            let sequence = append(store, 2, 21);
            let stats = store.aggregate_stats();
            send.send((sequence, stats.writes)).unwrap();
        });
        let completed_while_held = receive.recv_timeout(Duration::from_secs(3));
        drop(held);
        worker.join().unwrap();
        let (sequence, writes) = completed_while_held.expect("existing handles must not wait for membership writes");
        assert!(sequence > 0 && writes >= 3);
    });
    drop(first);
    drop(peer);
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    let records = reopened.read_delta_records(2, 0).unwrap();
    assert_eq!(records.last().unwrap().applied_wal_sequence, Some(21));
}

#[test]
fn racing_first_index_handle_creation_publishes_one_complete_identity() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    let start = Barrier::new(8);
    let handles = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..8).map(|_| {
            let store = &store;
            let start = &start;
            scope.spawn(move || {
                start.wait();
                store.handle(77)
            })
        }).collect();
        workers.into_iter().map(|worker| worker.join().unwrap()).collect::<Vec<_>>()
    });
    assert_eq!(store.streams.handles.read().unwrap().len(), 1);
    for handle in &handles {
        assert!(Arc::ptr_eq(handle, &handles[0]));
        assert!(Arc::ptr_eq(&handle.writer, &handles[0].writer));
        assert!(Arc::ptr_eq(&handle.meta, &handles[0].meta));
        assert!(Arc::ptr_eq(&handle.flush, &handles[0].flush));
        assert!(Arc::ptr_eq(&handle.counters, &handles[0].counters));
    }
    append(&store, 77, 17);
    let _flusher = flusher_in_test(true);
    let writer = store.stream(77);
    let inner = writer.lock().unwrap();
    assert_eq!(store.enqueue_delta(&writer, inner, 77, 2, Vec::new(), Vec::new(),
        Some(18), None, true.into(), false).unwrap(), 2);
    assert!(handles[0].flush.get().is_some());
    drop(writer);
    drop(handles);
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(reopened.read_delta_records(77, 0).unwrap().last().unwrap()
        .applied_wal_sequence, Some(18));
}

#[test]
fn a_selected_index_writer_still_serializes_its_shard_but_not_a_peer() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    let selected = store.stream(1);
    store.stream(2);
    let held = selected.lock().unwrap();
    std::thread::scope(|scope| {
        let (same_send, same_receive) = mpsc::channel();
        let (entered_send, entered_receive) = mpsc::channel();
        let (peer_send, peer_receive) = mpsc::channel();
        let store = &store;
        let same = scope.spawn(move || {
            assert!(matches!(store.stream(1).try_lock(), Err(std::sync::TryLockError::WouldBlock)));
            entered_send.send(()).unwrap();
            same_send.send(append(store, 1, 31)).unwrap();
        });
        let peer = scope.spawn(move || { peer_send.send(append(store, 2, 41)).unwrap(); });
        let peer_completed = peer_receive.recv_timeout(Duration::from_secs(3));
        let same_entered = entered_receive.recv_timeout(Duration::from_secs(3));
        let same_was_waiting = matches!(same_receive.try_recv(), Err(mpsc::TryRecvError::Empty));
        drop(held);
        same.join().unwrap();
        peer.join().unwrap();
        assert!(peer_completed.expect("the peer writer must progress independently") > 0);
        same_entered.expect("the selected worker must observe its held writer");
        assert!(same_was_waiting);
        assert!(same_receive.recv_timeout(Duration::from_secs(3)).unwrap() > 0);
    });
}
