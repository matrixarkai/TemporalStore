// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The slab backend over durable logs, checked on both stores: MatrixObject (in this process,
//! through the real gateway code over a memory cluster) and local files.

use std::path::Path;
use std::sync::Arc;

use super::plants::{
    Armed, PLANT_APPEND_ANSWERS_THE_LENGTH, PLANT_A_LOST_FENCE_IS_NOT_REPORTED, PLANT_READ_RANGE_ACCEPTS_ANY_LENGTH,
    PLANT_SYNC_WRITES_NOTHING,
};
use super::*;
use crate::durable_log::{ObjectSegments, SegmentStorage};
use crate::stream_format::{BLOCK_SIZE, FOOTER_SIZE};

const SHARD: u64 = 3;

fn matrixobject_logs() -> Arc<DurableLogs> {
    let store = crate::served_storage::tests::matrixobject();
    Arc::new(DurableLogs::new(SegmentStorage::MatrixObject(ObjectSegments::new(store, "logs/"))))
}

fn file_logs(dir: &Path) -> Arc<DurableLogs> {
    Arc::new(DurableLogs::open(&format!("file://{}", dir.display())).expect("a file root opens"))
}

/// Run `check` on each store.
fn on_both(check: impl Fn(&str, Arc<DurableLogs>)) {
    let dir = tempfile::tempdir().unwrap();
    check("matrixobject", matrixobject_logs());
    check("file", file_logs(dir.path()));
}

fn quiet() -> LogOptions {
    LogOptions { flush_interval: None, ..LogOptions::default() }
}

fn new_backend(logs: &Arc<DurableLogs>) -> DurableSlabBackend {
    DurableSlabBackend::new(Arc::clone(logs), SHARD, LogFence::default(), quiet())
}

#[test]
fn a_cold_reader_does_not_publish_its_old_view_over_a_new_slab_writer() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            *plants::READER_PUBLISH_GATE.lock().unwrap_or_else(|error| error.into_inner()) = None;
        }
    }
    struct Release(Option<mpsc::SyncSender<()>>);
    impl Release {
        fn send(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }
    impl Drop for Release {
        fn drop(&mut self) {
            self.send();
        }
    }

    on_both(|store, logs| {
        let first = {
            let seed = new_backend(&logs);
            let id = seed.append(1, b"before the reader").unwrap();
            seed.sync(1).unwrap();
            id
        };
        let backend = Arc::new(new_backend(&logs));
        let identity = Arc::as_ptr(&backend) as usize;
        let (arrived, arrival) = mpsc::sync_channel(1);
        let (release, released) = mpsc::sync_channel(1);
        let released = Mutex::new(released);
        let parked = Arc::new(AtomicBool::new(false));
        let visits = Arc::new(AtomicUsize::new(0));
        let parked_in_hook = Arc::clone(&parked);
        let visits_in_hook = Arc::clone(&visits);
        *plants::READER_PUBLISH_GATE.lock().unwrap() = Some(Arc::new(move |candidate| {
            if candidate != identity {
                return;
            }
            visits_in_hook.fetch_add(1, Ordering::SeqCst);
            parked_in_hook.store(true, Ordering::SeqCst);
            arrived.send(()).unwrap();
            released.lock().unwrap().recv_timeout(Duration::from_secs(10)).expect("explicit reader release");
            parked_in_hook.store(false, Ordering::SeqCst);
        }));
        let _reset = Reset;
        std::thread::scope(|scope| {
            let reader = scope.spawn(|| backend.records(1).unwrap());
            let mut release = Release(Some(release));
            arrival.recv_timeout(Duration::from_secs(5)).expect("the cold reader opened its storage view");
            let second = backend.append(1, b"after the reader opened").unwrap();
            backend.sync(1).unwrap();
            let peer = backend.append(2, b"peer slab progresses").unwrap();
            backend.sync(2).unwrap();
            assert!(parked.load(Ordering::SeqCst), "{store}: both writes completed before reader publication");
            release.send();
            assert_eq!(reader.join().unwrap(), vec![
                (first, b"before the reader".to_vec()),
                (second, b"after the reader opened".to_vec()),
            ], "{store}: the writer supersedes the already-open read-only view");
            let third = backend.append(1, b"after reader publication").unwrap();
            backend.sync(1).unwrap();
            assert_eq!(backend.records(1).unwrap(), vec![
                (first, b"before the reader".to_vec()),
                (second, b"after the reader opened".to_vec()),
                (third, b"after reader publication".to_vec()),
            ], "{store}: future reads never use the superseded cached view");
            assert_eq!(read(&backend, 2, peer, b"peer slab progresses".len() as u64).unwrap(), b"peer slab progresses");
        });
        assert_eq!(visits.load(Ordering::SeqCst), 1, "{store}: the actual cold reader was parked exactly once");
    });
}

#[test]
fn removing_a_cached_reader_releases_the_table_before_its_final_drop() {
    use std::sync::mpsc;
    use std::time::Duration;

    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            *plants::READER_DROP_GATE.lock().unwrap_or_else(|error| error.into_inner()) = None;
        }
    }
    struct Release(Option<mpsc::SyncSender<()>>);
    impl Release {
        fn send(&mut self) {
            if let Some(sender) = self.0.take() { let _ = sender.send(()); }
        }
    }
    impl Drop for Release {
        fn drop(&mut self) { self.send(); }
    }

    on_both(|store, logs| {
        let first = {
            let seed = new_backend(&logs);
            let id = seed.append(1, b"read-only slab").unwrap();
            seed.sync(1).unwrap();
            id
        };
        let backend = Arc::new(new_backend(&logs));
        assert_eq!(read(&backend, 1, first, 14).unwrap(), b"read-only slab");
        let retired = {
            let handles = backend.handles.lock().unwrap();
            assert!(handles.writers.is_empty());
            Arc::downgrade(handles.readers.get(&1).expect("the actual reader was cached"))
        };
        assert_eq!(retired.strong_count(), 1, "{store}: only the cache owns the reader");
        let identity = Arc::as_ptr(&backend) as usize;
        let (arrived, arrival) = mpsc::sync_channel(1);
        let (release, released) = mpsc::sync_channel(1);
        let released = Mutex::new(released);
        let retired_in_hook = retired.clone();
        let _reset = Reset;
        *plants::READER_DROP_GATE.lock().unwrap() = Some(Arc::new(move |candidate| {
            if candidate != identity { return; }
            assert_eq!(retired_in_hook.strong_count(), 1, "the detached reader is still owned");
            arrived.send(()).unwrap();
            released.lock().unwrap().recv_timeout(Duration::from_secs(10)).expect("explicit drop release");
        }));
        std::thread::scope(|scope| {
            let mut release = Release(Some(release));
            let removal = scope.spawn(|| backend.remove(1));
            arrival.recv_timeout(Duration::from_secs(5)).expect("the real reader is detached before drop");
            {
                let handles = backend.handles.try_lock().expect("reader destruction does not hold the table");
                assert!(!handles.readers.contains_key(&1));
            }
            let (done, completed) = mpsc::sync_channel(1);
            let peer_backend = &backend;
            let peer = scope.spawn(move || {
                let id = peer_backend.append(2, b"independent slab").unwrap();
                peer_backend.sync(2).unwrap();
                assert_eq!(read(peer_backend, 2, id, 16).unwrap(), b"independent slab");
                done.send(()).unwrap();
            });
            completed.recv_timeout(Duration::from_secs(5)).expect("a peer finishes before reader drop release");
            assert_eq!(retired.strong_count(), 1, "{store}: progress precedes actual reader destruction");
            release.send();
            peer.join().unwrap();
            removal.join().unwrap().unwrap();
        });
        assert!(retired.upgrade().is_none(), "{store}: the last read-only handle was destroyed");
        assert!(!backend.exists(1), "{store}: the removed slab stays absent");
        let reopened = new_backend(&logs);
        assert_eq!(reopened.records(2).unwrap().into_iter().map(|(_, bytes)| bytes).collect::<Vec<_>>(),
            vec![b"independent slab".to_vec()], "{store}: the peer survives a fresh backend");
    });
}

/// Sizes that hit the fast path, the slow path, padding and records spanning several blocks.
fn record(i: usize) -> Vec<u8> {
    let size = match i % 5 {
        0 => 1,
        1 => 100,
        2 => 5_000,
        3 => BLOCK_SIZE - FOOTER_SIZE - 3,
        _ => 3 * BLOCK_SIZE + 17,
    };
    (0..size).map(|b| (b as u8).wrapping_mul(31).wrapping_add(i as u8)).collect()
}

fn read(backend: &DurableSlabBackend, slab: u64, offset: u64, length: u64) -> io::Result<Vec<u8>> {
    let mut tally = BlockStoreReadTally::start();
    backend.read_range(slab, offset, length, &mut tally).map(CountedSlabRead::into_bytes_charged_to_the_process_only)
}

#[test]
fn a_record_reads_back_by_the_id_its_append_answered() {
    on_both(|store, logs| {
        let backend = new_backend(&logs);
        let mut written = Vec::new();
        for i in 0..10 {
            let bytes = record(i);
            written.push((backend.append(1, &bytes).unwrap(), bytes));
        }
        let ids: Vec<u64> = written.iter().map(|(id, _)| *id).collect();
        assert!(ids.windows(2).all(|pair| pair[0] < pair[1]), "{store}: ids increase: {ids:?}");
        for (id, bytes) in &written {
            assert_eq!(&read(&backend, 1, *id, bytes.len() as u64).unwrap(), bytes, "{store}: the record at {id}");
        }
        backend.sync(1).unwrap();
        for (id, bytes) in &written {
            assert_eq!(&read(&backend, 1, *id, bytes.len() as u64).unwrap(), bytes, "{store}: and after the sync");
        }
    });
}

#[test]
fn a_record_reads_back_by_the_id_its_append_answered_goes_red_under_its_plant() {
    let _plant = Armed::new(&PLANT_APPEND_ANSWERS_THE_LENGTH);
    on_both(|store, logs| {
        let backend = new_backend(&logs);
        let first = backend.append(1, b"first record").unwrap();
        let second = backend.append(1, b"second record").unwrap();
        assert!(
            read(&backend, 1, second, 13).is_err() || read(&backend, 1, first, 12).is_err(),
            "{store}: with the length answered for the id, a record cannot be found by it"
        );
    });
}

#[test]
fn a_read_is_exact_and_a_tolerant_read_is_not() {
    on_both(|store, logs| {
        let backend = new_backend(&logs);
        let id = backend.append(1, b"exactly this").unwrap();
        assert_eq!(read(&backend, 1, id, 12).unwrap(), b"exactly this", "{store}");
        assert!(read(&backend, 1, id, 11).is_err(), "{store}: an address that is short of its record is an error");
        assert!(read(&backend, 1, id, 13).is_err(), "{store}: and one that is past it");
        let mut tally = BlockStoreReadTally::start();
        let tolerant = backend.read_range_at_most(1, id, 5, &mut tally).unwrap().into_bytes_charged_to_the_process_only();
        assert_eq!(tolerant, b"exact", "{store}: the tolerant read returns what it is asked for");
        let beyond = backend.read_range_at_most(1, id + 1_000_000, 5, &mut tally).unwrap().into_bytes_charged_to_the_process_only();
        assert!(beyond.is_empty(), "{store}: and nothing past the end");
    });
}

#[test]
fn a_read_is_exact_and_a_tolerant_read_is_not_goes_red_under_its_plant() {
    let _plant = Armed::new(&PLANT_READ_RANGE_ACCEPTS_ANY_LENGTH);
    on_both(|store, logs| {
        let backend = new_backend(&logs);
        let id = backend.append(1, b"exactly this").unwrap();
        assert!(read(&backend, 1, id, 13).is_ok(), "{store}: with the plant, a record of the wrong length is accepted");
    });
}

#[test]
fn a_slab_read_whole_is_its_payloads_back_to_back_and_its_records_carry_the_ids() {
    on_both(|store, logs| {
        let backend = new_backend(&logs);
        let mut ids = Vec::new();
        let mut all = Vec::new();
        for i in 0..6 {
            let bytes = record(i);
            ids.push(backend.append(2, &bytes).unwrap());
            all.extend(bytes);
        }
        backend.sync(2).unwrap();
        let mut tally = BlockStoreReadTally::start();
        let whole = backend.read_all(2, &mut tally).unwrap().into_bytes_charged_to_the_process_only();
        assert_eq!(whole, all, "{store}");
        let records = backend.records(2).unwrap();
        assert_eq!(records.iter().map(|(id, _)| *id).collect::<Vec<_>>(), ids, "{store}: the walk that needs addresses has them");
        assert!(backend.len(2).unwrap() > all.len() as u64, "{store}: the length of the id space counts the framing");
    });
}

#[test]
fn a_slab_is_durable_at_its_sync_and_not_before() {
    on_both(|store, logs| {
        let writer = new_backend(&logs);
        writer.append(1, b"synced").unwrap();
        let reader = || new_backend(&logs).records(1).unwrap();
        assert!(reader().is_empty(), "{store}: nothing is durable before the sync");
        writer.sync(1).unwrap();
        assert_eq!(reader().len(), 1, "{store}: the sync made it durable");
    });
}

#[test]
fn a_slab_is_durable_at_its_sync_and_not_before_goes_red_under_its_plant() {
    let _plant = Armed::new(&PLANT_SYNC_WRITES_NOTHING);
    on_both(|store, logs| {
        let writer = new_backend(&logs);
        writer.append(1, b"synced").unwrap();
        writer.sync(1).unwrap();
        assert!(new_backend(&logs).records(1).unwrap().is_empty(), "{store}: a sync that writes nothing leaves a synced record out of the store");
    });
}

#[test]
fn a_slab_reopened_after_a_torn_tail_continues_at_its_last_whole_record() {
    on_both(|store, logs| {
        let ids: Vec<u64> = {
            let writer = new_backend(&logs);
            let ids = (0..5).map(|i| writer.append(1, &record(i)).unwrap()).collect();
            writer.sync(1).unwrap();
            ids
        };
        let names = ShardLogNames::new(SHARD);
        let segments = logs.storage().list(&names.slab(1)).unwrap();
        // A record whose header landed and whose payload did not.
        logs.storage().append(&format!("{}{}", names.slab(1), segments.last().unwrap()), &[0x90, 0x4e, 1, 2, 3, 4, 9, 9]).unwrap();
        let writer = new_backend(&logs);
        let after = writer.append(1, b"after the tear").unwrap();
        writer.sync(1).unwrap();
        let records = writer.records(1).unwrap();
        assert_eq!(records.iter().map(|(id, _)| *id).take(5).collect::<Vec<_>>(), ids, "{store}: the whole records are as they were");
        assert_eq!(records.last().unwrap(), &(after, b"after the tear".to_vec()), "{store}: and the next one follows them");
        assert_eq!(records.len(), 6, "{store}: the torn record is gone");
    });
}

#[test]
fn a_writer_that_lost_its_fence_is_told_so() {
    on_both(|store, logs| {
        let names = ShardLogNames::new(SHARD);
        logs.set_fence(&LogFence::default(), &names.fence(), b"owner-1").unwrap();
        let mine = LogFence { name: names.fence(), data: b"owner-1".to_vec() };
        let options = LogOptions { max_segment_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
        let old = DurableSlabBackend::new(Arc::clone(&logs), SHARD, mine.clone(), options);
        old.append(1, b"before").unwrap();
        old.sync(1).unwrap();
        // A new owner takes the fence; the old writer finds out at its next roll.
        logs.set_fence(&mine, &names.fence(), b"owner-2").unwrap();
        let mut failed = None;
        for i in 0..20 {
            if let Err(error) = old.append(1, &record(i)).and_then(|_| old.sync(1)) {
                failed = Some(error);
                break;
            }
        }
        let error = failed.unwrap_or_else(|| panic!("{store}: the old owner was never told"));
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied, "{store}: {error}");
    });
}

#[test]
fn a_writer_that_lost_its_fence_is_told_so_goes_red_under_its_plant() {
    let _plant = Armed::new(&PLANT_A_LOST_FENCE_IS_NOT_REPORTED);
    on_both(|store, logs| {
        let names = ShardLogNames::new(SHARD);
        logs.set_fence(&LogFence::default(), &names.fence(), b"owner-1").unwrap();
        let mine = LogFence { name: names.fence(), data: b"owner-1".to_vec() };
        let options = LogOptions { max_segment_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
        let old = DurableSlabBackend::new(Arc::clone(&logs), SHARD, mine.clone(), options);
        old.append(1, b"before").unwrap();
        old.sync(1).unwrap();
        logs.set_fence(&mine, &names.fence(), b"owner-2").unwrap();
        let told = (0..20).any(|i| old.append(1, &record(i)).and_then(|_| old.sync(1)).is_err());
        assert!(!told, "{store}: with the plant the old owner is never told it lost the slab");
    });
}

#[test]
fn a_slab_is_removed_listed_and_never_cut() {
    on_both(|store, logs| {
        let backend = new_backend(&logs);
        backend.append(1, b"one").unwrap();
        backend.append(2, b"two").unwrap();
        backend.sync(1).unwrap();
        backend.sync(2).unwrap();
        assert_eq!(backend.slab_ids().unwrap(), vec![1, 2], "{store}");
        assert!(backend.exists(1) && backend.exists(2) && !backend.exists(9), "{store}");
        assert_eq!(backend.truncate(1, 0).unwrap_err().kind(), io::ErrorKind::Unsupported, "{store}: a log is never cut");
        backend.remove(1).unwrap();
        assert_eq!(backend.slab_ids().unwrap(), vec![2], "{store}");
        assert!(!backend.exists(1), "{store}");
        assert_eq!(backend.len(1).unwrap_err().kind(), io::ErrorKind::NotFound, "{store}: a removed slab has no length");
        assert!(new_backend(&logs).records(1).unwrap().is_empty(), "{store}: and no log left on the store");
        assert_eq!(backend.records(2).unwrap().len(), 1, "{store}: the other slab is untouched");
    });
}

#[test]
fn a_backend_learns_the_slabs_the_manifest_names() {
    on_both(|store, logs| {
        let writer = new_backend(&logs);
        writer.append(7, b"seven").unwrap();
        writer.sync(7).unwrap();
        let other = new_backend(&logs);
        assert!(other.slab_ids().unwrap().is_empty(), "{store}: logs cannot be listed");
        other.adopt([7, 8]);
        assert_eq!(other.slab_ids().unwrap(), vec![7, 8], "{store}");
        assert_eq!(other.len(8).unwrap(), 0, "{store}: a slab the manifest names and nothing wrote is empty");
        assert!(other.len(7).unwrap() > 0, "{store}");
    });
}


/// While a read-only open of one slab is held, after the handle lock is released, does an append
/// to another slab finish?
fn an_append_finishes_during_a_cold_open_of_another_slab() -> bool {
    use std::sync::mpsc;
    let logs = matrixobject_logs();
    let backend = Arc::new(new_backend(&logs));
    backend.append(1, b"one").unwrap();
    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let entered_tx = std::sync::Mutex::new(entered_tx);
    let release_rx = std::sync::Mutex::new(release_rx);
    let gate: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        entered_tx.lock().unwrap().send(()).ok();
        let _ = release_rx.lock().unwrap().recv_timeout(std::time::Duration::from_secs(20));
    });
    *super::plants::READER_OPEN_GATE.lock().unwrap() = Some(gate);
    let cold = {
        let backend = Arc::clone(&backend);
        std::thread::spawn(move || backend.len(2))
    };
    entered_rx.recv_timeout(std::time::Duration::from_secs(5)).expect("the cold open of slab 2 began");
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let appender = {
        let backend = Arc::clone(&backend);
        std::thread::spawn(move || {
            let appended = backend.append(1, b"two");
            done_tx.send(()).ok();
            appended
        })
    };
    let finished = done_rx.recv_timeout(std::time::Duration::from_secs(5)).is_ok();
    release_tx.send(()).ok();
    *super::plants::READER_OPEN_GATE.lock().unwrap() = None;
    let _ = cold.join();
    appender.join().unwrap().unwrap();
    finished
}

#[test]
fn a_cold_read_of_one_slab_does_not_hold_up_an_append_to_another() {
    assert!(
        an_append_finishes_during_a_cold_open_of_another_slab(),
        "an append to slab 1 waited for the open of slab 2"
    );
}

#[test]
fn a_cold_read_of_one_slab_does_not_hold_up_an_append_to_another_goes_red_under_its_plant() {
    use std::sync::atomic::Ordering;
    super::plants::PLANT_OPEN_UNDER_THE_HANDLE_LOCK.store(true, Ordering::SeqCst);
    let finished = an_append_finishes_during_a_cold_open_of_another_slab();
    super::plants::PLANT_OPEN_UNDER_THE_HANDLE_LOCK.store(false, Ordering::SeqCst);
    assert!(!finished, "with the open under the handle lock, an append to another slab waits for it");
}

/// Whether a removed slab left any record on the store, on each store.
fn what_a_removal_leaves_behind() -> Vec<bool> {
    let left = std::cell::RefCell::new(Vec::new());
    on_both(|_, logs| {
        let backend = new_backend(&logs);
        backend.append(1, b"buffered, never synced").unwrap();
        backend.remove(1).unwrap();
        // A leftover the log cannot even read back (a segment whose header was cut off by the
        // writer's close) is something left behind too, so a read error counts as left.
        let left_behind = match new_backend(&logs).records(1) {
            Ok(records) => !records.is_empty(),
            Err(_) => true,
        };
        left.borrow_mut().push(left_behind);
    });
    left.into_inner()
}

#[test]
fn a_removed_slab_leaves_nothing_behind_even_if_its_writer_held_unsynced_bytes() {
    assert_eq!(what_a_removal_leaves_behind(), vec![false, false]);
}

#[test]
fn a_removed_slab_leaves_nothing_behind_even_if_its_writer_held_unsynced_bytes_goes_red_under_its_plant() {
    use std::sync::atomic::Ordering;
    super::plants::PLANT_REMOVE_DELETES_BEFORE_DROPPING_THE_WRITER.store(true, Ordering::SeqCst);
    let left = what_a_removal_leaves_behind();
    super::plants::PLANT_REMOVE_DELETES_BEFORE_DROPPING_THE_WRITER.store(false, Ordering::SeqCst);
    assert!(
        left.iter().any(|left| *left),
        "deleting before the writer is dropped lets its close write the buffered bytes back: {left:?}"
    );
}

#[test]
fn a_backend_reports_the_fence_one_of_its_writers_lost() {
    on_both(|store, logs| {
        let names = ShardLogNames::new(SHARD);
        logs.set_fence(&LogFence::default(), &names.fence(), b"owner-1").unwrap();
        let mine = LogFence { name: names.fence(), data: b"owner-1".to_vec() };
        let options = LogOptions { max_segment_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
        let old = DurableSlabBackend::new(Arc::clone(&logs), SHARD, mine.clone(), options);
        assert!(!old.any_writer_fenced(), "{store}: no writer is open, so none is fenced");
        old.append(1, b"before").unwrap();
        old.sync(1).unwrap();
        assert!(!old.any_writer_fenced(), "{store}: the fence is still ours");
        logs.set_fence(&mine, &names.fence(), b"owner-2").unwrap();
        let mut told = false;
        for i in 0..20 {
            if old.append(1, &record(i)).and_then(|_| old.sync(1)).is_err() {
                told = true;
                break;
            }
        }
        assert!(told, "{store}: DENOMINATOR: the old owner must be refused for the check below to mean anything");
        assert!(old.any_writer_fenced(), "{store}");
    });
}
