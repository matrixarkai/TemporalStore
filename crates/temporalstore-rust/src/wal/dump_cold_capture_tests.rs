// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use std::sync::{Arc, atomic::{AtomicBool, Ordering}, mpsc};
use std::time::Duration;

const SHARD: ShardId = 31;
struct Reset;
impl Drop for Reset {
    fn drop(&mut self) {
        set_wal_segment_bytes_for_test(None);
        point_readers::BEFORE_COLD_OPEN.with(|slot| slot.borrow_mut().take());
        point_readers::BEFORE_COLD_HEADER_READ.with(|slot| slot.borrow_mut().take());
        point_readers::BEFORE_FALLBACK_ROOT_RECHECK.with(|slot| slot.borrow_mut().take());
        crate::served_storage::BEFORE_BOUND_PEER_OPEN.with(|slot| slot.borrow_mut().take());
    }
}

fn seed(store: &LocalWriteAheadLogStore) -> Vec<(WriteAheadLogRecord, u64)> {
    (0..20).map(|n| store.append_with_sync_staged(SHARD,
        Command::StringSet { key:format!("cold-{n}"),value:vec![n as u8;200] },
        false,Vec::new()).unwrap()).collect()
}

fn exact(store: &LocalWriteAheadLogStore, rows: &[(WriteAheadLogRecord,u64)], lease: &WriteAheadLogReadLease) {
    let ids: Vec<_> = rows.iter().map(|row| row.1).collect();
    let mut seen=0;
    let result=store.visit_frames_with_ends(SHARD,&ids,lease,|id,bytes,_| {
        assert_eq!(id,rows[seen].1);
        assert_eq!(decode_wal_line(&bytes).unwrap(),rows[seen].0);
        seen+=1;
        Ok::<_,()>(())
    }).unwrap();
    assert!(result);
    assert_eq!(seen,rows.len());
}

fn shared_cut_changed(store: &LocalWriteAheadLogStore, rows: &[(WriteAheadLogRecord, u64)],
    lease: &WriteAheadLogReadLease) {
    let ids: Vec<_> = rows.iter().map(|row| row.1).collect();
    let mut visited = false;
    let result = store.visit_frames_with_ends(SHARD, &ids, lease, |_, _, _| {
        visited = true;
        Ok::<_, ()>(())
    });
    assert!(matches!(result, Err(FrameVisitError::Read(WriteAheadLogError::Io(ref error)))
        if error.kind() == std::io::ErrorKind::WouldBlock));
    assert!(!visited);
}

fn during_open(store: &LocalWriteAheadLogStore, mutate: impl FnOnce(&LocalWriteAheadLogStore)+Send,
    run: impl FnOnce()) {
    let ran=Arc::new(AtomicBool::new(false));
    std::thread::scope(|scope| {
        let (start,ready)=mpsc::channel();
        let (done,finished)=mpsc::channel();
        let target=store.clone();
        let worker=scope.spawn(move || {
            if ready.recv().is_err() { return; }
            mutate(&target);
            let _=done.send(());
        });
        let signal=ran.clone();
        point_readers::BEFORE_COLD_OPEN.with(|slot| *slot.borrow_mut()=Some(Box::new(move || {
            signal.store(true,Ordering::SeqCst);
            start.send(()).unwrap();
            finished.recv_timeout(Duration::from_secs(3)).expect("same-stream work waited on a parked open");
        })));
        let _reset=Reset;
        run();
        point_readers::BEFORE_COLD_OPEN.with(|slot| slot.borrow_mut().take());
        worker.join().unwrap();
    });
    assert!(ran.load(Ordering::SeqCst),"the actual cold open was never reached");
}

struct SharedRoot {
    root: std::path::PathBuf,
    store: Arc<dyn temporalstore_snapshot::object_store::ObjectStore>,
    _dir: tempfile::TempDir,
}

impl SharedRoot {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("wal");
        let store = crate::served_storage::tests::matrixobject();
        crate::served_storage::serve_root_from_object_store(&root,
            store.clone(), "cold-header/").unwrap();
        Self { root, store, _dir: dir }
    }

    fn remount(&self) {
        crate::served_storage::serve_root_from_object_store(&self.root,
            self.store.clone(), "cold-header/").unwrap();
    }
}

impl Drop for SharedRoot {
    fn drop(&mut self) { crate::served_storage::stop_serving_root(&self.root); }
}

fn check_large_piece_recovery(root: &Path, reopen_root: impl FnOnce()) {
    const PIECE_BYTES: u64 = 8 << 20;
    struct RestoreSegmentPolicy(Option<u64>);
    impl Drop for RestoreSegmentPolicy {
        fn drop(&mut self) { set_wal_segment_bytes_for_test(self.0); }
    }
    let _policy = RestoreSegmentPolicy(SEGMENT_BYTES_OVERRIDE.with(|size| size.replace(Some(PIECE_BYTES))));
    let store = LocalWriteAheadLogStore::new(root);
    let rows: Vec<_> = (1..=10_u64).map(|id| {
        // Use reproducible nonrepeating data so compression cannot turn this
        // into a cold-open test on tiny frames that never reach the roll.
        let mut state = id;
        let value: Vec<u8> = (0..1 << 20).map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        }).collect();
        store.append_with_sync_staged(SHARD, Command::StringSet {
            key: format!("large-piece-{id}"),
            value,
        }, false, Vec::new()).unwrap()
    }).collect();
    assert_eq!(store.flush(SHARD).unwrap().last_sequence, 10);
    let pieces = store.sealed_wal_pieces(SHARD);
    let [piece] = pieces.as_slice() else { panic!("expected one productive roll, got {pieces:?}") };
    assert!(piece.bytes >= PIECE_BYTES);
    assert_eq!(piece.first_sequence, rows[0].0.sequence);
    let survivor = rows.iter().position(|(record, _)| record.sequence > piece.last_sequence).unwrap();
    assert!(survivor > 1);
    let cut = rows[survivor].0.sequence;

    let lease = store.retain_read_sequence(SHARD, rows[0].0.sequence);
    let pinned = store.gc_before_sequence_unchecked(SHARD, cut).unwrap();
    assert!(!pinned.skipped_raced);
    assert_eq!(pinned.effective_retain_from_sequence, rows[0].0.sequence);
    assert_eq!(pinned.dropped_segments, 0);
    exact(&store, &rows, &lease);
    drop(lease);

    let reclaimed = store.gc_before_sequence_unchecked(SHARD, cut).unwrap();
    assert!(!reclaimed.skipped_raced);
    assert_eq!(reclaimed.effective_retain_from_sequence, cut);
    assert_eq!(reclaimed.dropped_segments, 1);
    assert_eq!(reclaimed.dropped_segment_bytes, piece.bytes);
    assert!(store.sealed_wal_pieces(SHARD).is_empty());
    drop(store);
    reopen_root();

    let store = LocalWriteAheadLogStore::new(root);
    let lease = store.retain_read_sequence(SHARD, cut);
    exact(&store, &rows[survivor..], &lease);
    let (next, next_id) = store.append_with_sync_staged(SHARD, Command::StringSet {
        key: "large-piece-next".into(),
        value: b"after-reopen".to_vec(),
    }, false, Vec::new()).unwrap();
    assert_eq!(next.sequence, 11);
    assert!(next_id > rows.last().unwrap().1);
    assert_eq!(store.flush(SHARD).unwrap().last_sequence, next.sequence);
    exact(&store, &[(next, next_id)], &lease);
}

#[test]
fn local_eight_mib_piece_reclaim_preserves_the_leased_prefix_and_reopened_suffix() {
    let root = tempfile::tempdir().unwrap();
    check_large_piece_recovery(root.path(), || {});
}

#[test]
fn shared_eight_mib_piece_reclaim_preserves_the_leased_prefix_and_reopened_suffix() {
    let root = SharedRoot::new();
    check_large_piece_recovery(&root.root, || root.remount());
}

fn during_shared_header(store: &LocalWriteAheadLogStore,
    mutate: impl FnOnce(&LocalWriteAheadLogStore) + Send, run: impl FnOnce()) {
    let entered = Arc::new(AtomicBool::new(false));
    let progressed = Arc::new(AtomicBool::new(false));
    std::thread::scope(|scope| {
        let (start, ready) = mpsc::channel();
        let (done, finished) = mpsc::channel();
        let target = store.clone();
        let worker = scope.spawn(move || {
            if ready.recv().is_err() { return; }
            mutate(&target);
            let _ = done.send(());
        });
        let saw_header = entered.clone();
        let saw_progress = progressed.clone();
        point_readers::BEFORE_COLD_HEADER_READ.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                saw_header.store(true, Ordering::SeqCst);
                start.send(()).unwrap();
                // On the old locked path, return before asserting so a failed
                // progress check cannot poison the writer and strand the peer.
                saw_progress.store(finished.recv_timeout(Duration::from_secs(3)).is_ok(), Ordering::SeqCst);
            }));
        });
        let _reset = Reset;
        run();
        point_readers::BEFORE_COLD_HEADER_READ.with(|slot| slot.borrow_mut().take());
        worker.join().unwrap();
    });
    assert!(entered.load(Ordering::SeqCst), "actual shared header was not reached");
    assert!(progressed.load(Ordering::SeqCst), "same-stream writer waited on the shared header");
}

#[test]
fn a_shared_header_read_does_not_block_a_same_stream_append() {
    let root = SharedRoot::new();
    let _reset = Reset;
    set_wal_segment_bytes_for_test(Some(0));
    let store = LocalWriteAheadLogStore::new(&root.root);
    let rows = seed(&store);
    store.flush(SHARD).unwrap();
    let lease = store.retain_read_sequence(SHARD, rows[0].0.sequence);
    during_shared_header(&store, |target| {
        target.append(SHARD, Command::StringSet { key: "shared-peer".into(), value: vec![9;200] }).unwrap();
        target.flush(SHARD).unwrap();
    }, || exact(&store, &rows, &lease));
    drop(lease);
    drop(store);
    root.remount();
    let reopened = LocalWriteAheadLogStore::new(&root.root);
    let (all, truncated) = reopened.scan_decoded(SHARD, 0, u64::MAX, u64::MAX).unwrap();
    assert!(!truncated);
    assert_eq!(all.len(), 21);
    assert_eq!(all[..20].iter().map(|row| &row.1).collect::<Vec<_>>(),
        rows.iter().map(|row| &row.0).collect::<Vec<_>>());
}

#[test]
fn a_shared_roll_during_header_read_rechecks_the_captured_generation() {
    let root = SharedRoot::new();
    let _reset = Reset;
    set_wal_segment_bytes_for_test(Some(0));
    let store = LocalWriteAheadLogStore::new(&root.root);
    let rows = seed(&store);
    store.flush(SHARD).unwrap();
    let writer = store.shard_writer(SHARD);
    let epoch = writer.lock_inner_raw().gc_epoch_by_shard.get(&SHARD).copied().unwrap_or(0);
    let lease = store.retain_read_sequence(SHARD, rows[0].0.sequence);
    during_shared_header(&store, |target| {
        let _reset = Reset;
        set_wal_segment_bytes_for_test(Some(1));
        target.append(SHARD, Command::StringSet { key: "shared-roll".into(), value: vec![7;200] }).unwrap();
        target.flush(SHARD).unwrap();
    }, || exact(&store, &rows, &lease));
    assert!(writer.lock_inner_raw().gc_epoch_by_shard.get(&SHARD).copied().unwrap_or(0) > epoch);
    assert!(!store.sealed_wal_pieces(SHARD).is_empty());
}

#[test]
fn a_shared_header_capture_refuses_a_new_owner_at_the_same_root() {
    let root = SharedRoot::new();
    let _reset = Reset;
    set_wal_segment_bytes_for_test(Some(0));
    let store = LocalWriteAheadLogStore::new(&root.root);
    let rows = seed(&store);
    store.flush(SHARD).unwrap();
    let writer = store.shard_writer(SHARD);
    let namespace = writer.lock_inner_raw().append_lock_by_shard[&SHARD].clone();
    assert!(namespace.belongs_to_current_root(&root.root));
    let lease = store.retain_read_sequence(SHARD, rows[0].0.sequence);
    let ids: Vec<_> = rows.iter().map(|row| row.1).collect();
    during_shared_header(&store, |_| root.remount(), || {
        let mut visited = false;
        let result = store.visit_frames_with_ends(SHARD, &ids, &lease, |_, _, _| {
            visited = true;
            Ok::<_, ()>(())
        });
        assert!(matches!(result, Err(FrameVisitError::Read(WriteAheadLogError::Io(ref error)))
            if error.kind() == std::io::ErrorKind::WouldBlock));
        assert!(!visited, "a replacement root supplied accepted frames");
    });
    assert!(!namespace.belongs_to_current_root(&root.root));
    assert!(store.append_for_group_commit(SHARD,
        Command::StringSet { key: "old-buffered-owner".into(), value: vec![4;200] },
        Vec::new(), Vec::new()).is_err(), "the replaced owner accepted a buffered write");
    assert!(store.append_with_sync_staged(SHARD,
        Command::StringSet { key: "old-owner".into(), value: vec![6;200] },
        true, Vec::new()).is_err(), "the replaced owner accepted a durable write");
    drop(lease);
    drop(store);
    let reopened = LocalWriteAheadLogStore::new(&root.root);
    let (all, truncated) = reopened.scan_decoded(SHARD, 0, u64::MAX, u64::MAX).unwrap();
    assert!(!truncated);
    assert_eq!(all.iter().map(|row| &row.1).collect::<Vec<_>>(),
        rows.iter().map(|row| &row.0).collect::<Vec<_>>());
}

#[test]
fn a_shared_rewrite_during_header_read_preserves_the_leased_suffix() {
    let root = SharedRoot::new();
    let _reset = Reset;
    set_wal_segment_bytes_for_test(Some(0));
    let store = LocalWriteAheadLogStore::new(&root.root);
    let rows = seed(&store);
    store.flush(SHARD).unwrap();
    let writer = store.shard_writer(SHARD);
    let epoch = writer.lock_inner_raw().gc_epoch_by_shard.get(&SHARD).copied().unwrap_or(0);
    let retain = rows[10].0.sequence;
    let lease = store.retain_read_sequence(SHARD, retain);
    during_shared_header(&store, move |target| {
        let report = target.gc_before_sequence_unchecked(SHARD, retain).unwrap();
        assert!(report.records_removed > 0 && report.bytes_copied > 0);
    }, || exact(&store, &rows[10..], &lease));
    assert!(writer.lock_inner_raw().gc_epoch_by_shard.get(&SHARD).copied().unwrap_or(0) > epoch);
}

#[test]
fn a_shared_header_capture_does_not_extend_to_a_concurrent_append() {
    let root = SharedRoot::new();
    let _reset = Reset;
    set_wal_segment_bytes_for_test(Some(0));
    let store = LocalWriteAheadLogStore::new(&root.root);
    let rows = seed(&store);
    store.flush(SHARD).unwrap();
    let writer = store.shard_writer(SHARD);
    let cap = {
        let inner = writer.lock_inner_raw();
        let base = inner.base_by_shard[&SHARD];
        base.0 + inner.verified_len_by_shard[&SHARD] - base.1
    };
    let lease = store.retain_read_sequence(SHARD, rows[0].0.sequence);
    let ids: Vec<_> = rows.iter().map(|row| row.1).collect();
    during_shared_header(&store, |target| {
        target.append(SHARD, Command::StringSet { key: "shared-later".into(), value: vec![3;200] }).unwrap();
        target.flush(SHARD).unwrap();
    }, || {
        let (spans, count, _) = store.capture_dump_frames_without_open_hold(
            &writer, SHARD, &ids, &lease, true).unwrap();
        assert_eq!(count, ids.len());
        assert!(!spans.is_empty());
        assert!(spans.iter().all(|span| span.base + span.holds <= cap));
        let tail = spans.last().unwrap();
        assert!(tail.base + tail.file.as_ref().unwrap().metadata().unwrap().len() - tail.header_len > cap);
    });
}

#[test]
fn a_corrupt_shared_frame_is_refused_after_detached_header_capture() {
    use std::io::Write;
    let root = SharedRoot::new();
    let _reset = Reset;
    set_wal_segment_bytes_for_test(Some(0));
    let store = LocalWriteAheadLogStore::new(&root.root);
    let rows = seed(&store);
    store.flush(SHARD).unwrap();
    let writer = store.shard_writer(SHARD);
    let (path, position) = {
        let mut inner = writer.lock_inner_raw();
        let base = inner.base_by_shard[&SHARD];
        (active_wal_path(&mut inner, SHARD), base.1 + rows[0].1 - base.0 + 16)
    };
    let mut bytes = crate::served_storage::read(path.as_ref()).unwrap();
    bytes[position as usize] ^= 0x5a;
    let mut file = crate::served_storage::create(path.as_ref()).unwrap();
    file.write_all(&bytes).unwrap();
    file.sync_all().unwrap();
    assert_eq!(crate::served_storage::read(path.as_ref()).unwrap(), bytes);
    let entered = Arc::new(AtomicBool::new(false));
    let saw_header = entered.clone();
    point_readers::BEFORE_COLD_HEADER_READ.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || saw_header.store(true, Ordering::SeqCst)));
    });
    let lease = store.retain_read_sequence(SHARD, rows[0].0.sequence);
    let ids: Vec<_> = rows.iter().map(|row| row.1).collect();
    let result = store.visit_frames_with_ends(SHARD, &ids, &lease,
        |_, bytes, _| decode_wal_line(&bytes).map(|_| ()));
    assert!(entered.load(Ordering::SeqCst));
    assert!(!matches!(result, Ok(true)), "corrupt shared bytes were accepted");
}

#[test]
fn a_shared_fallback_rechecks_the_root_after_opening() {
    let root = SharedRoot::new();
    let _reset = Reset;
    set_wal_segment_bytes_for_test(Some(0));
    let store = LocalWriteAheadLogStore::new(&root.root);
    let rows = seed(&store);
    store.flush(SHARD).unwrap();
    let lease = store.retain_read_sequence(SHARD, rows[0].0.sequence);
    let entered = Arc::new(AtomicBool::new(false));
    let saw_fallback = entered.clone();
    let path = root.root.clone();
    let backend = root.store.clone();
    point_readers::BEFORE_FALLBACK_ROOT_RECHECK.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            saw_fallback.store(true, Ordering::SeqCst);
            crate::served_storage::serve_root_from_object_store(&path, backend, "cold-header/").unwrap();
        }));
    });
    during_shared_header(&store, |target| {
        let _reset = Reset;
        set_wal_segment_bytes_for_test(Some(1));
        target.append(SHARD, Command::StringSet { key: "fallback-roll".into(), value: vec![8;200] }).unwrap();
        target.flush(SHARD).unwrap();
    }, || shared_cut_changed(&store, &rows, &lease));
    assert!(entered.load(Ordering::SeqCst), "the real fallback open was not reached");
}

#[test]
fn a_shared_write_cannot_follow_a_remounted_peer_open() {
    let root = SharedRoot::new();
    let _reset = Reset;
    set_wal_segment_bytes_for_test(Some(0));
    let store = LocalWriteAheadLogStore::new(&root.root);
    let rows = seed(&store);
    store.flush(SHARD).unwrap();
    let entered = Arc::new(AtomicBool::new(false));
    let saw_open = entered.clone();
    let path = root.root.clone();
    let backend = root.store.clone();
    crate::served_storage::BEFORE_BOUND_PEER_OPEN.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            saw_open.store(true, Ordering::SeqCst);
            crate::served_storage::serve_root_from_object_store(&path, backend, "cold-header/").unwrap();
        }));
    });
    assert!(store.append_with_sync_staged(SHARD,
        Command::StringSet { key: "racing-old-owner".into(), value: vec![5;200] },
        true, Vec::new()).is_err(), "a peer open adopted the replacement writer");
    assert!(entered.load(Ordering::SeqCst), "the actual owned file open was not reached");
    drop(store);
    let reopened = LocalWriteAheadLogStore::new(&root.root);
    let (all, truncated) = reopened.scan_decoded(SHARD, 0, u64::MAX, u64::MAX).unwrap();
    assert!(!truncated);
    assert_eq!(all.iter().map(|row| &row.1).collect::<Vec<_>>(),
        rows.iter().map(|row| &row.0).collect::<Vec<_>>());
}

#[test]
fn a_same_stream_append_completes_before_a_cold_open_continues() {
    let root=tempfile::tempdir().unwrap();
    let _reset=Reset;
    set_wal_segment_bytes_for_test(Some(0));
    let store=LocalWriteAheadLogStore::new(root.path());
    let rows=seed(&store);
    store.flush(SHARD).unwrap();
    let lease=store.retain_read_sequence(SHARD,rows[0].0.sequence);
    during_open(&store,|target| {
        target.append(SHARD,Command::StringSet {key:"during".into(),value:b"new".to_vec()}).unwrap();
    },||exact(&store,&rows,&lease));
    drop(lease);
    drop(store);
    let reopened=LocalWriteAheadLogStore::new(root.path());
    let (all,truncated)=reopened.scan_decoded(SHARD,0,u64::MAX,u64::MAX).unwrap();
    assert!(!truncated);
    assert_eq!(all.len(),21);
}

#[test]
fn a_roll_during_cold_open_rechecks_the_generation_and_reads_the_old_records() {
    let root=tempfile::tempdir().unwrap();
    let _reset=Reset;
    set_wal_segment_bytes_for_test(Some(0));
    let store=LocalWriteAheadLogStore::new(root.path());
    let rows=seed(&store);
    store.flush(SHARD).unwrap();
    let writer=store.shard_writer(SHARD);
    let before=writer.lock_inner_raw().gc_epoch_by_shard.get(&SHARD).copied().unwrap_or(0);
    let lease=store.retain_read_sequence(SHARD,rows[0].0.sequence);
    during_open(&store,|target| {
        let _reset=Reset;
        set_wal_segment_bytes_for_test(Some(1));
        target.append(SHARD,Command::StringSet {key:"roll".into(),value:vec![1;200]}).unwrap();
        target.flush(SHARD).unwrap();
    },||exact(&store,&rows,&lease));
    assert!(writer.lock_inner_raw().gc_epoch_by_shard.get(&SHARD).copied().unwrap_or(0)>before);
    assert!(!store.sealed_wal_pieces(SHARD).is_empty());
}

#[test]
fn an_active_rewrite_during_cold_open_preserves_the_leased_suffix() {
    let root=tempfile::tempdir().unwrap();
    let _reset=Reset;
    set_wal_segment_bytes_for_test(Some(0));
    let store=LocalWriteAheadLogStore::new(root.path());
    let rows=seed(&store);
    store.flush(SHARD).unwrap();
    let writer=store.shard_writer(SHARD);
    let before=writer.lock_inner_raw().gc_epoch_by_shard.get(&SHARD).copied().unwrap_or(0);
    let lease=store.retain_read_sequence(SHARD,rows[10].0.sequence);
    let retain=rows[10].0.sequence;
    during_open(&store,move |target| {
        let report=target.gc_before_sequence_unchecked(SHARD,retain).unwrap();
        assert!(report.records_removed>0 && report.bytes_copied>0,"the active rewrite did no work");
    },||exact(&store,&rows[10..],&lease));
    assert!(writer.lock_inner_raw().gc_epoch_by_shard.get(&SHARD).copied().unwrap_or(0)>before);
}

#[test]
fn a_cold_capture_never_extends_to_a_concurrent_append() {
    let root=tempfile::tempdir().unwrap();
    let _reset=Reset;
    set_wal_segment_bytes_for_test(Some(0));
    let store=LocalWriteAheadLogStore::new(root.path());
    let rows=seed(&store);
    store.flush(SHARD).unwrap();
    let writer=store.shard_writer(SHARD);
    let cap={let inner=writer.lock_inner_raw();let base=inner.base_by_shard[&SHARD];base.0+inner.verified_len_by_shard[&SHARD]-base.1};
    let lease=store.retain_read_sequence(SHARD,rows[0].0.sequence);
    let ids:Vec<_>=rows.iter().map(|row|row.1).collect();
    during_open(&store,|target| {
        target.append(SHARD,Command::StringSet {key:"later".into(),value:vec![3;200]}).unwrap();
    },|| {
        let (spans,n,_)=store.capture_dump_frames_without_open_hold(&writer,SHARD,&ids,&lease,true).unwrap();
        assert_eq!(n,ids.len());
        assert!(!spans.is_empty());
        assert!(spans.iter().all(|span|span.base+span.holds<=cap));
        let tail=spans.last().unwrap();
        assert!(tail.base+tail.file.as_ref().unwrap().metadata().unwrap().len()-tail.header_len>cap);
    });
}

#[test]
fn a_corrupt_frame_is_still_refused_after_a_cold_open() {
    use std::io::{Read,Seek,Write};
    let root=tempfile::tempdir().unwrap();
    let _reset=Reset;
    set_wal_segment_bytes_for_test(Some(0));
    let store=LocalWriteAheadLogStore::new(root.path());
    let rows=seed(&store);
    store.flush(SHARD).unwrap();
    let writer=store.shard_writer(SHARD);
    let (path,position)={let mut inner=writer.lock_inner_raw();let base=inner.base_by_shard[&SHARD];(active_wal_path(&mut inner,SHARD),base.1+rows[0].1-base.0+16)};
    let mut file=std::fs::OpenOptions::new().read(true).write(true).open(path.as_ref()).unwrap();
    file.seek(SeekFrom::Start(position)).unwrap();
    let mut byte=[0];file.read_exact(&mut byte).unwrap();byte[0]^=0x5a;
    file.seek(SeekFrom::Start(position)).unwrap();file.write_all(&byte).unwrap();file.sync_all().unwrap();
    let lease=store.retain_read_sequence(SHARD,rows[0].0.sequence);
    let ids:Vec<_>=rows.iter().map(|row|row.1).collect();
    let result=store.visit_frames_with_ends(SHARD,&ids,&lease,|_,bytes,_|decode_wal_line(&bytes).map(|_|()));
    assert!(!matches!(result,Ok(true)),"corrupt carried bytes were accepted");
}

#[test]
fn a_warm_descriptor_cache_keeps_the_existing_guarded_path() {
    let root=tempfile::tempdir().unwrap();
    let _reset=Reset;
    set_wal_segment_bytes_for_test(Some(0));
    let store=LocalWriteAheadLogStore::new(root.path());
    let rows=seed(&store);
    set_wal_segment_bytes_for_test(Some(1));
    let next=store.append_with_sync_staged(SHARD,Command::StringSet {
        key:"warm-next".into(),value:vec![4;200],
    },false,Vec::new()).unwrap();
    set_wal_segment_bytes_for_test(Some(0));
    store.flush(SHARD).unwrap();
    let writer=store.shard_writer(SHARD);
    {
        let mut inner=writer.lock_inner_raw();
        let WriteAheadLogInner {root,point_readers,..}=&mut *inner;
        let source=point_readers.take(root,SHARD,rows[0].1).unwrap().unwrap();
        assert!(source.sealed);
        point_readers.put(source);
        assert!(!point_readers.readers_empty());
    }
    let ran=Arc::new(AtomicBool::new(false));
    let observed=ran.clone();
    let selected=writer.clone();
    point_readers::BEFORE_COLD_OPEN.with(|slot| *slot.borrow_mut()=Some(Box::new(move || {
        assert!(matches!(selected.inner.try_lock(),Err(std::sync::TryLockError::WouldBlock)));
        observed.store(true,Ordering::SeqCst);
    })));
    let lease=store.retain_read_sequence(SHARD,next.0.sequence);
    exact(&store,std::slice::from_ref(&next),&lease);
    assert!(ran.load(Ordering::SeqCst));
}
