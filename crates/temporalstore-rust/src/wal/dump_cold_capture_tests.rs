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
