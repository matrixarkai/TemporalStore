// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Every behaviour is checked on BOTH stores: MatrixObject (in this process, through the real
//! gateway code over a memory cluster) and local files. MatrixObject is the default store a test
//! gets from [`test_logs`]; `TS_TEST_STORE=file` opts out.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use matrixobjectstore_rs::net::InProcessDoor;
use temporalstore_snapshot::object_store::{NetworkedMatrixObject, ObjectStore, DEFAULT_HTTP_BUCKET};

use super::*;
use crate::matrixobject_test_plane::{gateway_over, Shared};
use crate::stream_format::{BLOCK_SIZE, FOOTER_SIZE};

/// Logs on a MatrixObject cluster that lives in this process.
fn matrixobject_logs() -> DurableLogs {
    let cluster = Arc::new(Mutex::new(Shared::default()));
    matrixobject_logs_on(&cluster)
}

fn matrixobject_logs_on(cluster: &Arc<Mutex<Shared>>) -> DurableLogs {
    let gateway = gateway_over(cluster, DEFAULT_HTTP_BUCKET);
    let store = NetworkedMatrixObject::direct(Arc::new(InProcessDoor::new(Arc::new(gateway))), DEFAULT_HTTP_BUCKET);
    DurableLogs::new(SegmentStorage::MatrixObject(ObjectSegments::new(Arc::new(store) as Arc<dyn ObjectStore>, "logs/")))
}

fn file_logs(dir: &Path) -> DurableLogs {
    DurableLogs::open(&format!("file://{}", dir.display())).expect("a file root opens")
}

/// The store a test runs on by default: MatrixObject, unless `TS_TEST_STORE=file`.
pub(crate) fn test_logs(dir: &Path) -> DurableLogs {
    match std::env::var("TS_TEST_STORE").ok().as_deref() {
        Some("file") => file_logs(dir),
        _ => matrixobject_logs(),
    }
}

/// Run `check` on each store.
fn on_both(check: impl Fn(&str, &DurableLogs)) {
    let dir = tempfile::tempdir().unwrap();
    check("matrixobject", &matrixobject_logs());
    check("file", &file_logs(dir.path()));
}

fn quiet() -> LogOptions {
    LogOptions { flush_interval: None, ..LogOptions::default() }
}

#[test]
fn file_stream_writers_leave_the_directory_and_other_streams_free() {
    use std::sync::mpsc;
    let dir = tempfile::tempdir().unwrap();
    let files = Arc::new(FileSegments::new(dir.path()));
    let fence = LogFence::default();
    for key in ["a/segment-0000000001.dat", "b/segment-0000000001.dat"] {
        files.install(&fence, key, b"start").unwrap();
        files.append(key, b"-one").unwrap();
    }
    let (stream, slot) = files.writer_slot("a/segment-0000000001.dat").unwrap();
    assert_eq!(stream, Path::new("a"));
    std::thread::scope(|scope| {
        let held = slot.lock().unwrap();
        let (same_done, same_result) = mpsc::channel();
        let same_files = files.clone();
        let same = scope.spawn(move || {
            let result = same_files.append("a/segment-0000000001.dat", b"-two");
            same_done.send(()).unwrap();
            result
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while Arc::strong_count(&slot) != 3 && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert_eq!(Arc::strong_count(&slot), 3, "the same-stream append captured its actual slot");
        assert!(files.writer.try_lock().is_ok(), "no stream waiter retains the directory");
        let (peer_done, peer_result) = mpsc::channel();
        let peer_files = files.clone();
        let peer = scope.spawn(move || {
            let result = peer_files.append("b/segment-0000000001.dat", b"-two")
                .and_then(|_| peer_files.read("b/segment-0000000001.dat", 0, 13));
            peer_done.send(result).unwrap();
        });
        assert_eq!(peer_result.recv_timeout(Duration::from_secs(3)).unwrap().unwrap(), b"start-one-two");
        assert!(matches!(same_result.try_recv(), Err(mpsc::TryRecvError::Empty)));
        drop(held);
        same_result.recv_timeout(Duration::from_secs(3)).unwrap();
        same.join().unwrap().unwrap();
        peer.join().unwrap();
    });
    assert_eq!(files.read("a/segment-0000000001.dat", 0, 13).unwrap(), b"start-one-two");
    assert!(files.writer_slot("./a/segment-0000000002.dat").is_ok_and(|(_, same)| Arc::ptr_eq(&same, &slot)));
    let writers = files.writer.lock().unwrap();
    assert_eq!(writers.len(), 2, "one cache for each live stream, not one shared current file");
    assert!(writers.values().all(|slot| slot.lock().unwrap().current.is_some()));
    drop(writers);
    drop(slot);
    drop(files);
    let reopened = FileSegments::new(dir.path());
    for key in ["a/segment-0000000001.dat", "b/segment-0000000001.dat"] {
        assert_eq!(reopened.read(key, 0, 13).unwrap(), b"start-one-two");
    }
}

#[test]
fn file_stream_replacement_invalidates_its_cached_descriptor_and_keeps_the_peer() {
    let dir = tempfile::tempdir().unwrap();
    let files = FileSegments::new(dir.path());
    let fence = LogFence::default();
    let a = "a/segment-0000000001.dat";
    let b = "b/segment-0000000001.dat";
    files.install(&fence, a, b"old").unwrap();
    files.install(&fence, b, b"peer").unwrap();
    files.append(b, b"-one").unwrap();
    files.append(a, b"-tail").unwrap();
    files.install(&fence, a, b"new").unwrap();
    assert_eq!(files.append(a, b"-suffix").unwrap(), 10);
    assert_eq!(files.read(a, 0, 10).unwrap(), b"new-suffix");
    assert_eq!(files.read(b, 0, 8).unwrap(), b"peer-one");
    files.append(b, b"-two").unwrap();
    drop(files);
    let reopened = FileSegments::new(dir.path());
    assert_eq!(reopened.read(a, 0, 10).unwrap(), b"new-suffix");
    assert_eq!(reopened.read(b, 0, 12).unwrap(), b"peer-one-two");
}

#[test]
fn file_stream_seal_delete_and_missing_appends_do_not_leave_writer_slots() {
    let dir = tempfile::tempdir().unwrap();
    let files = FileSegments::new(dir.path());
    let fence = LogFence::default();
    let a = "a/segment-0000000001.dat";
    let b = "b/segment-0000000001.dat";
    for key in [a, b] {
        files.install(&fence, key, b"kept").unwrap();
        files.append(key, b"-one").unwrap();
    }
    let other = FileSegments::new(dir.path());
    other.seal(&fence, a).unwrap();
    assert!(files.append(a, b"forbidden through the cached descriptor").is_err());
    files.seal(&fence, a).unwrap();
    assert!(files.append(a, b"forbidden").is_err());
    assert_eq!(files.read(a, 0, 8).unwrap(), b"kept-one");
    files.delete(&fence, a).unwrap();
    assert!(files.append(a, b"not recreated").is_err());
    assert!(files.len(a).is_err());
    for missing in 0..256 {
        assert!(files.append(&format!("missing-{missing}/segment-0000000001.dat"), b"absent").is_err());
    }
    assert_eq!(files.writer.lock().unwrap().len(), 1, "only the peer stream retains a writer");
    files.append(b, b"-two").unwrap();
    assert_eq!(files.read(b, 0, 12).unwrap(), b"kept-one-two");
}

#[test]
fn file_stream_idle_cleanup_keeps_waiters_and_reaps_the_last_alias() {
    let dir = tempfile::tempdir().unwrap();
    let files = Arc::new(FileSegments::new(dir.path()));
    for round in 0..128 {
        let key = format!("missing-{round}/segment-0000000001.dat");
        let (stream, first) = files.writer_slot(&key).unwrap();
        let second = first.clone();
        let weak = Arc::downgrade(&first);
        assert_eq!(weak.strong_count(), 3);
        files.retire_idle_writer(&stream, first);
        assert_eq!(weak.strong_count(), 2, "directory plus the actual waiting operation");
        assert!(files.writer.lock().unwrap().get(&stream).is_some_and(|entry| Arc::ptr_eq(entry, &second)));
        files.retire_idle_writer(&stream, second);
        assert_eq!(weak.strong_count(), 0);
        assert!(files.writer.lock().unwrap().is_empty());
    }
    for round in 0..128 {
        let key = format!("racing-{round}/segment-0000000001.dat");
        let (stream, first) = files.writer_slot(&key).unwrap();
        let second = first.clone();
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let a = files.clone();
            let name = stream.clone();
            let start = &start;
            scope.spawn(move || { start.wait(); a.retire_idle_writer(&name, first); });
            start.wait();
            files.retire_idle_writer(&stream, second);
        });
        assert!(files.writer.lock().unwrap().is_empty(), "both completed miss operations must be reaped");
    }
}

#[test]
fn file_stream_append_retries_a_failed_installed_directory_barrier_before_writing() {
    let dir = tempfile::tempdir().unwrap();
    let files = FileSegments::new(dir.path());
    let fence = LogFence::default();
    let key = "a/segment-0000000001.dat";
    files.directory_sync_failures.store(2, std::sync::atomic::Ordering::SeqCst);
    let error = files.install(&fence, key, b"head").unwrap_err();
    assert!(matches!(error, LogError::Io { ref detail, .. } if detail == "injected stream directory sync failure"));
    assert_eq!(files.read(key, 0, 4).unwrap(), b"head", "rename really happened before the failure");
    let error = files.append(key, b"not yet").unwrap_err();
    assert!(matches!(error, LogError::Io { ref detail, .. } if detail == "injected stream directory sync failure"));
    assert_eq!(files.len(key).unwrap(), 4, "failed retry writes no payload");
    let (_, slot) = files.writer_slot(key).unwrap();
    assert!(slot.lock().unwrap().directory_dirty);
    files.append(key, b"-durable").unwrap();
    assert!(!slot.lock().unwrap().directory_dirty);
    assert_eq!(files.read(key, 0, 12).unwrap(), b"head-durable");
    drop(slot);
    drop(files);
    assert_eq!(FileSegments::new(dir.path()).read(key, 0, 12).unwrap(), b"head-durable");
}

#[test]
fn file_stream_stale_idle_cleanup_preserves_a_later_directory_barrier() {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            BEFORE_IDLE_FILE_WRITER_RETIRE.with(|cell| { cell.borrow_mut().take(); });
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let files = Arc::new(FileSegments::new(dir.path()));
    let key = "a/segment-0000000001.dat";
    let arrived = std::rc::Rc::new(std::cell::Cell::new(false));
    let hook_arrived = arrived.clone();
    let installing = files.clone();
    let _reset = Reset;
    BEFORE_IDLE_FILE_WRITER_RETIRE.with(|cell| {
        *cell.borrow_mut() = Some(Box::new(move || {
            hook_arrived.set(true);
            installing.directory_sync_failures.store(2, std::sync::atomic::Ordering::SeqCst);
            let error = installing.install(&LogFence::default(), key, b"head").unwrap_err();
            assert!(matches!(error, LogError::Io { ref detail, .. }
                if detail == "injected stream directory sync failure"));
            assert_eq!(installing.read(key, 0, 4).unwrap(), b"head");
            let (_, slot) = installing.writer_slot(key).unwrap();
            assert!(slot.lock().unwrap().directory_dirty);
        }));
    });
    // The real missing append observes idle, releases its guard, then the hook
    // performs the later failed install before this append retires its slot.
    assert!(files.append(key, b"missing before install").is_err());
    assert!(arrived.get(), "the actual idle retirement boundary was reached");
    assert_eq!(files.writer.lock().unwrap().len(), 1, "pending namespace work remains owned");
    let error = files.append(key, b"must not bypass the barrier").unwrap_err();
    assert!(matches!(error, LogError::Io { ref detail, .. }
        if detail == "injected stream directory sync failure"));
    assert_eq!(files.len(key).unwrap(), 4, "failed barrier retry writes no payload");
    assert_eq!(files.append(key, b"-durable").unwrap(), 12);
    let (_, slot) = files.writer_slot(key).unwrap();
    assert!(!slot.lock().unwrap().directory_dirty);
    drop(slot);
    drop(files);
    assert_eq!(FileSegments::new(dir.path()).read(key, 0, 12).unwrap(), b"head-durable");
}

fn payload(i: usize) -> Vec<u8> {
    // Sizes that hit the fast path, the slow path, padding and multi-block records.
    let size = match i % 5 {
        0 => 1,
        1 => 100,
        2 => 5_000,
        3 => BLOCK_SIZE - FOOTER_SIZE - 3,
        _ => 3 * BLOCK_SIZE + 17,
    };
    (0..size).map(|b| (b as u8).wrapping_mul(31).wrapping_add(i as u8)).collect()
}

fn write(log: &DurableLog, count: usize) -> Vec<(u64, Vec<u8>)> {
    let mut written = Vec::new();
    for i in 0..count {
        let bytes = payload(i);
        let id = log.append_parts(&[&bytes]).unwrap();
        written.push((id, bytes));
    }
    log.commit().unwrap();
    written
}

#[test]
fn a_sequential_scan_reuses_windows_when_a_block_crosses_segments() {
    let cluster = Arc::new(Mutex::new(Shared::default()));
    let logs = matrixobject_logs_on(&cluster);
    let options = LogOptions { max_segment_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
    let log = logs.open_log(&LogFence::default(), "scan/", options).unwrap();
    let mut written = Vec::new();
    for batch in 0..10 {
        for offset in 0..32 {
            let bytes = vec![(batch * 32 + offset) as u8; 1024];
            written.push((log.append_parts(&[&bytes]).unwrap(), bytes));
        }
        log.commit().unwrap();
    }
    let bytes = log.stats().durable_length as usize;
    let segments = log.export_tail().segments.len();
    assert!(segments > 1);
    let before_scan = cluster.lock().unwrap().range_reads;

    assert_eq!(log.records(0, u64::MAX).unwrap(), written);
    assert!(cluster.lock().unwrap().range_reads - before_scan <= bytes.div_ceil(BLOCK_SIZE) + segments - 1);
}

#[test]
fn records_written_and_committed_read_back_in_order_from_both_stores() {
    on_both(|store, logs| {
        let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let written = write(&log, 12);
        assert_eq!(log.records(0, u64::MAX).unwrap(), written, "{store}");
        let stats = log.stats();
        assert_eq!(stats.durable_length, stats.length, "{store}: commit made everything durable");
    });
}

#[test]
fn a_record_built_from_parts_is_one_record() {
    on_both(|store, logs| {
        let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let id = log.append_parts(&[b"head-", b"middle-", b"tail"]).unwrap();
        log.commit().unwrap();
        assert_eq!(log.records(0, u64::MAX).unwrap(), vec![(id, b"head-middle-tail".to_vec())], "{store}");
    });
}

#[test]
fn record_bounds_are_inclusive_at_both_ends() {
    on_both(|store, logs| {
        let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let written = write(&log, 10);
        let (from, to) = (written[3].0, written[7].0);
        assert_eq!(log.records(from, to).unwrap(), written[3..=7].to_vec(), "{store}");
        // A start inside a record begins at the next record.
        assert_eq!(log.records(from + 1, to).unwrap(), written[4..=7].to_vec(), "{store}");
    });
}

#[test]
fn nothing_is_readable_before_commit() {
    on_both(|store, logs| {
        let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        log.append_parts(&[b"pending"]).unwrap();
        assert!(log.records(0, u64::MAX).unwrap().is_empty(), "{store}");
        assert_eq!(log.stats().durable_length, 0, "{store}");
    });
}

#[test]
fn a_reopened_log_continues_after_its_last_record_in_a_new_segment() {
    on_both(|store, logs| {
        let first = {
            let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
            write(&log, 7)
        };
        let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        assert_eq!(log.records(0, u64::MAX).unwrap(), first, "{store}");
        let more = write(&log, 3);
        assert!(more[0].0 >= first.last().unwrap().0, "{store}: ids keep growing");
        let mut all = first.clone();
        all.extend(more);
        assert_eq!(log.records(0, u64::MAX).unwrap(), all, "{store}");
        let segments = logs.storage().list("a/").unwrap();
        assert_eq!(segments.len(), 2, "{store}: the reopen sealed the first segment and started a second: {segments:?}");
    });
}

#[test]
fn a_log_reopened_after_a_torn_tail_continues_at_the_last_whole_record() {
    on_both(|store, logs| {
        let written = {
            let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
            write(&log, 6)
        };
        // A record whose header landed and whose payload did not.
        let segments = logs.storage().list("a/").unwrap();
        let last = format!("a/{}", segments.last().unwrap());
        logs.storage().append(&last, &[0x90, 0x4e, 1, 2, 3, 4, 9, 9]).unwrap();
        let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        assert_eq!(log.records(0, u64::MAX).unwrap(), written, "{store}");
        let id = log.append_durable(b"after the tear").unwrap();
        let records = log.records(0, u64::MAX).unwrap();
        assert_eq!(records.last().unwrap(), &(id, b"after the tear".to_vec()), "{store}");
        assert_eq!(records.len(), written.len() + 1, "{store}");
    });
}

#[test]
fn a_full_segment_rolls_and_reads_stay_contiguous_across_segments() {
    on_both(|store, logs| {
        let options = LogOptions { max_segment_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "a/", options).unwrap();
        let mut written = Vec::new();
        for i in 0..20 {
            let bytes = payload(i);
            written.push((log.append_parts(&[&bytes]).unwrap(), bytes));
            log.commit().unwrap();
        }
        assert!(log.export_tail().segments.len() > 3, "{store}: the log rolled");
        assert_eq!(log.records(0, u64::MAX).unwrap(), written, "{store}");
        let (from, to) = (written[9].0, written[15].0);
        assert_eq!(log.records(from, to).unwrap(), written[9..=15].to_vec(), "{store}");
    });
}

#[test]
fn truncate_reclaims_only_whole_sealed_segments_past_the_gates() {
    on_both(|store, logs| {
        let options = LogOptions {
            max_segment_bytes: 2 * BLOCK_SIZE as u64,
            reclaim_min_age: Duration::ZERO,
            reclaim_min_gap: 0,
            ..quiet()
        };
        let log = logs.open_log(&LogFence::default(), "a/", options.clone()).unwrap();
        let mut written = Vec::new();
        for i in 0..30 {
            let bytes = payload(i);
            written.push((log.append_parts(&[&bytes]).unwrap(), bytes));
            log.commit().unwrap();
        }
        let before = logs.storage().list("a/").unwrap().len();
        let mark = written[25].0;
        log.truncate_before(mark).unwrap();
        // Truncation is lazy: space comes back as later segments start.
        assert_eq!(logs.storage().list("a/").unwrap().len(), before, "{store}");
        for i in 30..40 {
            let bytes = payload(i);
            written.push((log.append_parts(&[&bytes]).unwrap(), bytes));
            log.commit().unwrap();
        }
        let after = logs.storage().list("a/").unwrap().len();
        assert!(after < before, "{store}: whole segments behind the mark were deleted ({before} -> {after})");
        assert_eq!(log.stats().first_live_offset, mark, "{store}");
        // Everything from the mark on is still there.
        let tail: Vec<_> = written.iter().filter(|(id, _)| *id >= mark).cloned().collect();
        assert_eq!(log.records(mark, u64::MAX).unwrap(), tail, "{store}");

        // With the default gates (a day, 10 GiB) nothing would have gone.
        let kept = logs.open_log(&LogFence::default(), "b/", LogOptions { max_segment_bytes: 2 * BLOCK_SIZE as u64, ..quiet() }).unwrap();
        let mut last = 0;
        for i in 0..30 {
            last = kept.append_parts(&[&payload(i)]).unwrap();
            kept.commit().unwrap();
        }
        let count = logs.storage().list("b/").unwrap().len();
        kept.truncate_before(last).unwrap();
        for i in 0..10 {
            kept.append_parts(&[&payload(i)]).unwrap();
            kept.commit().unwrap();
        }
        assert!(logs.storage().list("b/").unwrap().len() > count, "{store}: the gates kept every segment");
    });
}

#[test]
fn a_stale_fence_stops_the_writer_at_its_next_metadata_step() {
    on_both(|store, logs| {
        logs.set_fence(&LogFence::default(), "shard-fence", b"owner-1").unwrap();
        let mine = LogFence { name: "shard-fence".into(), data: b"owner-1".to_vec() };
        let options = LogOptions { max_segment_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
        let log = logs.open_log(&mine, "a/", options).unwrap();
        log.append_durable(b"before").unwrap();
        // A new owner takes the fence.
        logs.set_fence(&mine, "shard-fence", b"owner-2").unwrap();
        // The next roll seals and installs under the fence and is refused; the log goes stale.
        let mut failed = None;
        for i in 0..20 {
            if let Err(error) = log.append_parts(&[&payload(i)]).and_then(|_| log.commit()) {
                failed = Some(error);
                break;
            }
        }
        assert!(matches!(failed, Some(LogError::Fenced { .. })), "{store}: {failed:?}");
        assert_eq!(log.commit(), Err(LogError::Stale), "{store}");
        assert_eq!(log.append_parts(&[b"x"]), Err(LogError::Stale), "{store}");
        // And the old owner cannot open the log any more.
        assert!(logs.open_log(&mine, "a/", quiet()).is_err(), "{store}");
    });
}

#[test]
fn a_fence_is_taken_only_from_the_bytes_it_holds() {
    on_both(|store, logs| {
        logs.set_fence(&LogFence::default(), "f", b"one").unwrap();
        let wrong = LogFence { name: "f".into(), data: b"other".to_vec() };
        assert!(matches!(logs.set_fence(&wrong, "f", b"two"), Err(LogError::Fenced { .. })), "{store}");
        let right = LogFence { name: "f".into(), data: b"one".to_vec() };
        logs.set_fence(&right, "f", b"two").unwrap();
        assert_eq!(logs.get_fence("f").unwrap(), Some(b"two".to_vec()), "{store}");
    });
}

#[test]
fn a_read_only_follower_reads_what_the_writer_made_durable() {
    on_both(|store, logs| {
        let writer = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let mut written = write(&writer, 4);
        let follower = logs
            .open_log(&LogFence::default(), "a/", LogOptions { read_only: true, ..quiet() })
            .unwrap();
        assert_eq!(follower.records(0, u64::MAX).unwrap(), written, "{store}");
        assert_eq!(follower.append_parts(&[b"no"]), Err(LogError::ReadOnly), "{store}");
        written.extend(write(&writer, 3));
        follower.import_tail(&writer.export_tail()).unwrap();
        assert_eq!(follower.records(0, u64::MAX).unwrap(), written, "{store}");
    });
}

#[test]
fn follower_tail_restore_refuses_changed_layout_without_changing_its_view() {
    on_both(|store, logs| {
        let writer = logs.open_log(&LogFence::default(), "checked/", quiet()).unwrap();
        let first = writer.append_durable(b"first").unwrap();
        let follower = logs.open_log(&LogFence::default(), "checked/",
            LogOptions { read_only: true, ..quiet() }).unwrap();
        let before = follower.export_tail();
        let second = writer.append_durable(b"second").unwrap();
        let valid = writer.export_tail();
        for changed in 0..4 {
            let mut bad = valid.clone();
            match changed {
                0 => bad.segments.last_mut().unwrap().data_start += 1,
                1 => bad.segments.last_mut().unwrap().start_offset += 1,
                2 => bad.segments.last_mut().unwrap().end_offset = bad.durable_length + 1,
                _ => bad.truncated_offset = bad.durable_length + 1,
            }
            assert!(matches!(follower.import_tail(&bad), Err(LogError::Corrupt { .. })), "{store}: {changed}");
            assert_eq!(follower.export_tail(), before, "{store}: {changed}");
            assert_eq!(follower.read_record(first).unwrap(), b"first", "{store}");
            assert!(follower.read_record(second).is_err(), "{store}");
        }
        follower.import_tail(&valid).unwrap();
        assert_eq!(follower.read_record(second).unwrap(), b"second", "{store}");
    });
}

#[test]
fn follower_tail_restore_preserves_segment_history_across_real_rolls() {
    on_both(|store, logs| {
        let options = LogOptions { max_segment_bytes: BLOCK_SIZE as u64, ..quiet() };
        let writer = logs.open_log(&LogFence::default(), "rolled/", options.clone()).unwrap();
        let first_bytes = vec![0x31; 2 * BLOCK_SIZE + 17];
        let first = writer.append_durable(&first_bytes).unwrap();
        let follower = logs.open_log(&LogFence::default(), "rolled/",
            LogOptions { read_only: true, ..options }).unwrap();
        let second_bytes = vec![0x72; 2 * BLOCK_SIZE + 19];
        let second = writer.append_durable(&second_bytes).unwrap();
        let next = writer.export_tail();
        assert!(next.segments.len() >= 2, "{store}: real rollover required");
        assert_ne!(next.segments.last().unwrap().id, follower.export_tail().segments.last().unwrap().id, "{store}");
        let before = follower.export_tail();
        let mut bad = next.clone();
        bad.segments[0].data_start += 1;
        assert!(matches!(follower.import_tail(&bad), Err(LogError::Corrupt { .. })), "{store}");
        assert_eq!(follower.export_tail(), before, "{store}");
        follower.import_tail(&next).unwrap();
        assert_eq!(follower.read_record(first).unwrap(), first_bytes, "{store}");
        assert_eq!(follower.read_record(second).unwrap(), second_bytes, "{store}");
        let third = writer.append_durable(b"third").unwrap();
        follower.import_tail(&writer.export_tail()).unwrap();
        assert_eq!(follower.read_record(third).unwrap(), b"third", "{store}");
    });
}

#[test]
fn follower_tail_restore_does_not_lower_a_durable_truncation_mark() {
    on_both(|store, logs| {
        let writer = logs.open_log(&LogFence::default(), "truncated/", quiet()).unwrap();
        writer.append_durable(b"prefix").unwrap();
        writer.truncate_before(1).unwrap();
        let bytes = vec![0x53; 2 * BLOCK_SIZE + 31];
        let retained = writer.append_durable(&bytes).unwrap();
        let durable = writer.export_tail();
        assert!(durable.truncated_offset > 0, "{store}: writer committed an actual truncation");
        let follower = logs.open_log(&LogFence::default(), "truncated/",
            LogOptions { read_only: true, ..quiet() }).unwrap();
        let before = follower.export_tail();
        assert!(before.truncated_offset > 0, "{store}: actual durable truncation required");
        assert_eq!(before.truncated_offset, durable.truncated_offset, "{store}");
        let mut bad = writer.export_tail();
        bad.truncated_offset = 0;
        assert!(matches!(follower.import_tail(&bad), Err(LogError::Corrupt { .. })), "{store}");
        assert_eq!(follower.export_tail(), before, "{store}");
        assert_eq!(follower.read_record(retained).unwrap(), bytes, "{store}");
        writer.close().unwrap();
        let reopened = logs.open_log(&LogFence::default(), "truncated/", quiet()).unwrap();
        assert_eq!(reopened.export_tail().truncated_offset, durable.truncated_offset, "{store}");
        assert_eq!(reopened.read_record(retained).unwrap(), bytes, "{store}");
        let next = reopened.append_durable(b"continued").unwrap();
        follower.import_tail(&reopened.export_tail()).unwrap();
        assert_eq!(follower.export_tail().truncated_offset, durable.truncated_offset, "{store}");
        assert_eq!(follower.read_record(retained).unwrap(), bytes, "{store}");
        assert_eq!(follower.read_record(next).unwrap(), b"continued", "{store}");
    });
}

#[test]
fn follower_tail_restore_refuses_a_checksummed_header_that_replaces_history() {
    on_both(|store, logs| {
        let options = LogOptions { max_segment_bytes: BLOCK_SIZE as u64, ..quiet() };
        let writer = logs.open_log(&LogFence::default(), "history/", options.clone()).unwrap();
        let bytes = vec![0x64; 2 * BLOCK_SIZE + 17];
        let first = writer.append_durable(&bytes).unwrap();
        writer.append_durable(&bytes).unwrap();
        let follower = logs.open_log(&LogFence::default(), "history/",
            LogOptions { read_only: true, ..options }).unwrap();
        let before = follower.export_tail();
        let last = before.segments.last().unwrap();
        let mut header = follower.inner.lock().header.clone();
        assert!(!header.data_blobs.is_empty(), "{store}: actual history required");
        header.data_blobs.push(BlobInfo {
            blob_id: last.id, start_offset: last.start_offset, blob_start_offset: last.data_start,
            blob_end_offset: last.data_start + before.durable_length - last.start_offset,
            end_offset: before.durable_length, truncated_offset: before.truncated_offset,
            ..BlobInfo::default()
        });
        header.data_blobs[0].blob_start_offset += 1;
        header.blob_id = last.id + 1;
        header.blob_name = segment_name(header.blob_id).into_bytes();
        header.start_offset = before.durable_length;
        let name = follower.inner.key(&segment_name(header.blob_id));
        let head = header_block(header.clone());
        logs.storage().install(&LogFence::default(), &name, &head).unwrap();
        // Decode the real stored header, including its valid checksum and computed header extent.
        let (decoded, data_start) = follower.inner.read_header(&name).unwrap();
        let mut segments: Vec<_> = decoded.data_blobs.iter().map(Inner::segment_from_info).collect();
        segments.push(LogSegment { id: decoded.blob_id, start_offset: decoded.start_offset,
            data_start, end_offset: before.durable_length });
        let bad = LogTail { segments, ..before.clone() };
        assert!(matches!(follower.import_tail(&bad), Err(LogError::Corrupt { .. })), "{store}");
        assert_eq!(follower.export_tail(), before, "{store}");
        assert_eq!(follower.read_record(first).unwrap(), bytes, "{store}");
    });
}

#[test]
fn the_flush_loop_makes_uncommitted_records_durable() {
    on_both(|store, logs| {
        let options = LogOptions { flush_interval: Some(Duration::from_millis(2)), ..LogOptions::default() };
        let log = logs.open_log(&LogFence::default(), "a/", options).unwrap();
        let id = log.append_parts(&[b"no commit"]).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while log.stats().durable_length == 0 {
            assert!(std::time::Instant::now() < deadline, "{store}: the loop never flushed");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(log.records(0, u64::MAX).unwrap(), vec![(id, b"no commit".to_vec())], "{store}");
    });
}

#[test]
fn deleting_a_log_removes_every_segment() {
    on_both(|store, logs| {
        let options = LogOptions { max_segment_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "a/", options).unwrap();
        for i in 0..10 {
            log.append_durable(&payload(i)).unwrap();
        }
        log.close().unwrap();
        assert!(!logs.storage().list("a/").unwrap().is_empty(), "{store}");
        logs.delete_log(&LogFence::default(), "a/").unwrap();
        assert!(logs.storage().list("a/").unwrap().is_empty(), "{store}");
    });
}

#[test]
fn shard_logs_are_named_per_family_under_one_root() {
    let names = ShardLogNames::new(7);
    assert_eq!(names.wal(), "shard-00000000000000000007-wal/");
    assert_eq!(names.index(), "shard-00000000000000000007-index/");
    assert_eq!(names.slab(42), "shard-00000000000000000007-slab42/");
    assert_eq!(names.fence(), "shard-00000000000000000007-fence");
}

// ------------------------------------------------------------------ the one default switch

fn resolve(pairs: &[(&str, &str)]) -> LogResult<String> {
    let owned: Vec<(String, String)> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
    resolve_log_root(
        move |key| owned.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone()),
        Path::new("/data"),
    )
}

#[test]
fn shared_store_mode_is_the_default_and_resolves_to_matrixobject() {
    assert_eq!(resolve(&[("TS_MATRIXOBJECT_ENDPOINT", "10.0.0.1:9000")]).unwrap(), "matrixobject://10.0.0.1:9000");
    assert_eq!(
        resolve(&[("TS_SHARED_STORE_URI", "matrixobject://gw:80/b"), ("TS_MATRIXOBJECT_ENDPOINT", "x:1")]).unwrap(),
        "matrixobject://gw:80/b"
    );
    assert_eq!(
        resolve(&[("TS_LOG_ROOT", "matrixobject://gw:80/runs"), ("TS_MATRIXOBJECT_ENDPOINT", "x:1")]).unwrap(),
        "matrixobject://gw:80/runs"
    );
}

#[test]
fn shared_store_mode_refuses_a_local_root_and_has_no_local_fallback() {
    let error = resolve(&[("TS_LOG_ROOT", "file:///runs/a"), ("TS_MATRIXOBJECT_ENDPOINT", "x:1")]).unwrap_err().to_string();
    assert!(error.contains("MatrixObject only"), "{error}");
    let error = resolve(&[]).unwrap_err().to_string();
    assert!(error.contains("TS_STORAGE_BACKEND=raft"), "{error}");
    assert!(resolve(&[("TS_LOG_ROOT", "ftp://nope")]).is_err());
}

#[test]
fn raft_mode_keeps_its_logs_in_local_files_only() {
    assert_eq!(
        resolve(&[("TS_STORAGE_BACKEND", "raft"), ("TS_MATRIXOBJECT_ENDPOINT", "x:1")]).unwrap(),
        "file:///data/local-streams"
    );
    assert_eq!(
        resolve(&[("TS_STORAGE_BACKEND", "raft"), ("TS_LOG_ROOT", "file:///runs/a")]).unwrap(),
        "file:///runs/a"
    );
    let error = resolve(&[("TS_STORAGE_BACKEND", "raft"), ("TS_LOG_ROOT", "matrixobject://gw:80")]).unwrap_err().to_string();
    assert!(error.contains("local files only"), "{error}");
}

#[test]
fn the_test_default_store_is_matrixobject() {
    if std::env::var("TS_TEST_STORE").is_ok() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let logs = test_logs(dir.path());
    let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
    log.append_durable(b"x").unwrap();
    assert!(std::fs::read_dir(dir.path()).unwrap().next().is_none(), "nothing was written to local files");
    assert!(!logs.storage().list("a/").unwrap().is_empty());
}

// ---------------------------------------------------------------------------------------------
// A record read by its id, the writer's own tail, damage that fails the open, copying a log.
// ---------------------------------------------------------------------------------------------

#[test]
fn a_record_is_read_by_the_id_its_append_returned_on_both_stores() {
    on_both(|store, logs| {
        let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let written = write(&log, 12);
        for (id, bytes) in &written {
            assert_eq!(&log.read_record(*id).unwrap(), bytes, "{store}: the record at {id}");
        }
        let (id, _) = &written[1];
        assert!(
            matches!(log.read_record(id + 1), Err(LogError::Corrupt { .. })),
            "{store}: an offset that does not start a record is refused, not read as the next one"
        );
        let end = log.stats().length;
        assert!(matches!(log.read_record(end), Err(LogError::OutOfRange { .. })), "{store}: past the end");
    });
}

#[test]
fn the_writer_reads_its_own_records_before_they_are_flushed() {
    on_both(|store, logs| {
        let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let first = payload(4); // spans several blocks
        let second = payload(1);
        let first_id = log.append_parts(&[&first]).unwrap();
        let second_id = log.append_parts(&[&second]).unwrap();
        assert_eq!(log.stats().durable_length, 0, "{store}: nothing is flushed yet");
        assert_eq!(log.read_record(first_id).unwrap(), first, "{store}");
        assert_eq!(log.read_record(second_id).unwrap(), second, "{store}");
        assert!(log.records(0, u64::MAX).unwrap().is_empty(), "{store}: records() still shows only what is durable");
        log.commit().unwrap();
        assert_eq!(log.read_record(first_id).unwrap(), first, "{store}: and the same after the flush");
    });
}

#[test]
fn a_record_that_straddles_the_durable_end_reads_whole() {
    on_both(|store, logs| {
        let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let durable = write(&log, 3);
        let big = payload(4);
        let id = log.append_parts(&[&big]).unwrap();
        assert!(id >= durable.last().unwrap().0, "{store}");
        assert_eq!(log.read_record(id).unwrap(), big, "{store}: read from the buffer");
        assert_eq!(log.read_record(durable[2].0).unwrap(), durable[2].1, "{store}: and a durable one beside it");
    });
}

/// Flip one payload byte of the last record in the newest segment of a log on local files.
fn flip_the_last_records_payload(dir: &Path, log: &DurableLog, id: u64) {
    let tail = log.export_tail();
    let segment = tail.segments.last().unwrap();
    let path = dir.join("a/").join(segment_name(segment.id));
    let mut bytes = std::fs::read(&path).unwrap();
    // A one-byte length, four CRC bytes, then the payload.
    let at = (segment.data_start + (id - segment.start_offset)) as usize + 5 + 1;
    bytes[at] ^= 0x01;
    std::fs::write(&path, bytes).unwrap();
}

fn three_small_records_then_damage(dir: &Path) -> LogResult<Arc<DurableLog>> {
    let logs = file_logs(dir);
    {
        let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        log.append_durable(b"first record").unwrap();
        log.append_durable(b"second record").unwrap();
        let id = log.append_durable(b"third record").unwrap();
        flip_the_last_records_payload(dir, &log, id);
    }
    file_logs(dir).open_log(&LogFence::default(), "a/", quiet())
}

#[test]
fn a_whole_record_that_does_not_check_fails_the_open() {
    let dir = tempfile::tempdir().unwrap();
    match three_small_records_then_damage(dir.path()) {
        Err(LogError::Corrupt { detail, .. }) => assert!(detail.contains("checksum"), "{detail}"),
        Err(other) => panic!("the wrong error: {other:?}"),
        Ok(_) => panic!("a log with a damaged record opened"),
    }
}

#[test]
fn a_whole_record_that_does_not_check_fails_the_open_goes_red_under_its_plant() {
    SILENT_END_ON_DAMAGE.with(|on| on.set(true));
    let dir = tempfile::tempdir().unwrap();
    let opened = three_small_records_then_damage(dir.path());
    SILENT_END_ON_DAMAGE.with(|on| on.set(false));
    let log = opened.expect("with the plant the damaged log opens, as it used to");
    let records = log.records(0, u64::MAX).unwrap();
    assert_eq!(records.len(), 2, "and the damaged record and what followed it are quietly gone: {records:?}");
}

#[test]
fn an_unfinished_record_at_the_tail_is_still_only_a_torn_tail() {
    // The shapes a crash leaves: a length with no checksum, a checksum with part of the payload.
    for torn in [&[0x05_u8][..], &[0x05, 1, 2][..], &[0x05, 1, 2, 3, 4, b'a', b'b'][..]] {
        on_both(|store, logs| {
            let written = {
                let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
                write(&log, 4)
            };
            let segments = logs.storage().list("a/").unwrap();
            logs.storage().append(&format!("a/{}", segments.last().unwrap()), torn).unwrap();
            let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap_or_else(|error| panic!("{store}: {error}"));
            assert_eq!(log.records(0, u64::MAX).unwrap(), written, "{store}: {torn:?}");
        });
    }
}

#[test]
fn a_log_copied_to_another_name_and_another_store_keeps_every_id() {
    let dir = tempfile::tempdir().unwrap();
    let from = matrixobject_logs();
    let to = file_logs(dir.path());
    let options = || LogOptions { max_segment_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
    let source = from.open_log(&LogFence::default(), "a/", options()).unwrap();
    let mut written = Vec::new();
    for i in 0..14 {
        let bytes = payload(i);
        written.push((source.append_parts(&[&bytes]).unwrap(), bytes));
        source.commit().unwrap();
    }
    assert!(source.export_tail().segments.len() > 3, "DENOMINATOR: the source rolled");
    let copied = from.copy_log_to("a/", &to, &LogFence::default(), "b/").unwrap();
    assert!(copied > 3 * BLOCK_SIZE as u64, "DENOMINATOR: {copied} bytes copied");
    let copy = to.open_log(&LogFence::default(), "b/", options()).unwrap();
    assert_eq!(copy.records(0, u64::MAX).unwrap(), written, "the same records at the same ids");
    for (id, bytes) in &written {
        assert_eq!(&copy.read_record(*id).unwrap(), bytes, "read by id from the copy");
    }
    let id = copy.append_durable(b"after the copy").unwrap();
    assert!(id >= written.last().unwrap().0, "a writer opened on the copy continues after the copied records");
    assert_eq!(copy.read_record(id).unwrap(), b"after the copy");
}

#[test]
fn the_slab_target_cap_keeps_the_last_record_id_in_thirty_two_bits() {
    let cap = max_slab_log_target_bytes();
    let blocks = cap.div_ceil((BLOCK_SIZE - FOOTER_SIZE) as u64);
    let last_id = (blocks + 1) * BLOCK_SIZE as u64;
    assert!(last_id <= u64::from(u32::MAX), "ids reach {last_id} at the cap {cap}");
    assert!(cap > 4_000_000_000, "DENOMINATOR: the cap is still about 4 GiB, {cap}");
    assert!(cap < 1 << 32, "and below the 4 GiB a file-shaped slab may reach");
}

/// Hold the next storage append of `log` open, outside the state lock. Returns a receiver that
/// gets one message per append that enters the hold, and the sender that releases it.
fn hold_appends(log: &DurableLog) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let entered_tx = Mutex::new(entered_tx);
    let release_rx = Mutex::new(release_rx);
    let gate: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        entered_tx.lock().unwrap().send(()).ok();
        release_rx.lock().unwrap().recv_timeout(Duration::from_secs(10))
            .expect("storage append was not released");
    });
    *log.inner.append_gate.lock().unwrap() = Some(gate);
    (entered_rx, release_tx)
}

#[test]
fn a_writer_that_only_buffers_returns_while_a_flush_is_inside_the_storage_call() {
    on_both(|store, logs| {
        let log = Arc::new(logs.open_log(&LogFence::default(), "a/", quiet()).unwrap());
        let first = log.append_parts(&[b"first"]).unwrap();
        let (entered, release) = hold_appends(&log);
        let committer = {
            let log = Arc::clone(&log);
            std::thread::spawn(move || log.commit())
        };
        entered.recv_timeout(Duration::from_secs(5)).unwrap_or_else(|_| panic!("{store}: no flush began"));
        // The flush is now inside the storage call. A writer must not wait for it.
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let writer = {
            let log = Arc::clone(&log);
            std::thread::spawn(move || done_tx.send(log.append_parts(&[b"second"])).ok())
        };
        let second = done_rx
            .recv_timeout(Duration::from_secs(3))
            .unwrap_or_else(|_| panic!("{store}: a buffering writer waited for the flush in flight"))
            .unwrap();
        writer.join().unwrap();
        release.send(()).unwrap();
        committer.join().unwrap().unwrap();
        *log.inner.append_gate.lock().unwrap() = None;
        // The flush made durable exactly what it wrote: the second record is still buffered.
        let stats = log.stats();
        assert!(stats.durable_length < stats.length, "{store}: the flush drained bytes it did not write");
        assert_eq!(log.records(0, u64::MAX).unwrap(), vec![(first, b"first".to_vec())], "{store}");
        log.commit().unwrap();
        assert_eq!(
            log.records(0, u64::MAX).unwrap(),
            vec![(first, b"first".to_vec()), (second, b"second".to_vec())],
            "{store}"
        );
    });
}

#[test]
fn a_commit_that_finds_a_flush_in_flight_rides_it_instead_of_starting_another() {
    on_both(|store, logs| {
        let log = Arc::new(logs.open_log(&LogFence::default(), "a/", quiet()).unwrap());
        log.append_parts(&[b"one"]).unwrap();
        let (entered, release) = hold_appends(&log);
        let leader = {
            let log = Arc::clone(&log);
            std::thread::spawn(move || log.commit())
        };
        entered.recv_timeout(Duration::from_secs(5)).unwrap_or_else(|_| panic!("{store}: no flush began"));
        let rider = {
            let log = Arc::clone(&log);
            std::thread::spawn(move || log.commit())
        };
        std::thread::sleep(Duration::from_millis(100));
        release.send(()).unwrap();
        leader.join().unwrap().unwrap();
        rider.join().unwrap().unwrap();
        assert!(entered.try_recv().is_err(), "{store}: the rider started a second append");
        assert_eq!(log.stats().durable_length, log.stats().length, "{store}");
    });
}

#[test]
fn a_tail_reader_sees_the_inflight_prefix_and_later_buffer_without_waiting_for_storage() {
    on_both(|store, logs| {
        let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let peer = logs.open_log(&LogFence::default(), "peer/", quiet()).unwrap();
        let bytes = vec![0x5a; 2 * BLOCK_SIZE + 17];
        let first = log.append_parts(&[&bytes]).unwrap();
        let (entered, release) = hold_appends(&log);
        std::thread::scope(|scope| {
            let leader = scope.spawn(|| log.commit());
            struct ReleaseOnDrop(std::sync::mpsc::Sender<()>);
            impl Drop for ReleaseOnDrop {
                fn drop(&mut self) {
                    let _ = self.0.send(());
                }
            }
            let release = ReleaseOnDrop(release);
            entered.recv_timeout(Duration::from_secs(5)).expect("flush entered storage");
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let reader_log = &log;
            let reader_bytes = &bytes;
            let reader_peer = &peer;
            let reader = scope.spawn(move || {
                assert_eq!(reader_log.read_record(first).unwrap(), reader_bytes.as_slice());
                let second = reader_log.append_parts(&[b"later buffered record"]).unwrap();
                assert_eq!(reader_log.read_record(second).unwrap(), b"later buffered record");
                assert_eq!(reader_log.read_record(first).unwrap(), reader_bytes.as_slice());
                assert_eq!(reader_log.stats().durable_length, 0);
                assert!(reader_log.records(0, u64::MAX).unwrap().is_empty());
                reader_peer.append_durable(b"independent stream").unwrap();
                done_tx.send(second).unwrap();
            });
            let second = done_rx.recv_timeout(Duration::from_secs(3))
                .unwrap_or_else(|_| panic!("{store}: tail reads or peer append waited for storage"));
            assert!(log.inner.lock().inflight > 0, "{store}: flush must still be parked");
            drop(release);
            leader.join().unwrap().unwrap();
            reader.join().unwrap();
            *log.inner.append_gate.lock().unwrap() = None;
            assert!(log.stats().durable_length < log.stats().length);
            log.commit().unwrap();
            log.close().unwrap();
            let reopened = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
            assert_eq!(reopened.read_record(first).unwrap(), bytes);
            assert_eq!(reopened.read_record(second).unwrap(), b"later buffered record");
            assert_eq!(reopened.records(0, u64::MAX).unwrap(),
                       vec![(first, bytes.clone()), (second, b"later buffered record".to_vec())]);
        });
    });
}

struct ReleaseStorage(std::sync::mpsc::Sender<()>);

impl Drop for ReleaseStorage {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

fn hold_roll(log: &DurableLog) -> (std::sync::mpsc::Receiver<()>, ReleaseStorage) {
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    *log.inner.roll_gate.lock().unwrap() = Some(Arc::new(move || {
        entered_tx.send(()).unwrap();
        release_rx.lock().unwrap().recv_timeout(Duration::from_secs(10))
            .expect("roll was not released");
    }));
    (entered_rx, ReleaseStorage(release_tx))
}

#[test]
fn rollover_keeps_buffering_and_tail_reads_open_until_the_successor_is_published() {
    on_both(|store, logs| {
        let options = LogOptions { max_segment_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "a/", options).unwrap();
        let first = log.append_durable(b"durable prefix").unwrap();
        let cut = log.stats().durable_length;
        let old_segment = log.export_tail().segments.last().unwrap().id;
        let bytes = vec![0x63; 2 * BLOCK_SIZE + 17];
        let second = log.append_parts(&[&bytes]).unwrap();
        let (entered, release) = hold_roll(&log);
        std::thread::scope(|scope| {
            let leader = scope.spawn(|| log.commit());
            let release = release;
            entered.recv_timeout(Duration::from_secs(5)).expect("roll began");
            *log.inner.roll_gate.lock().unwrap() = None;
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let reader_log = &log;
            let reader_bytes = &bytes;
            let reader = scope.spawn(move || {
                assert_eq!(reader_log.read_record(first).unwrap(), b"durable prefix");
                assert_eq!(reader_log.read_record(second).unwrap(), reader_bytes.as_slice());
                let third = reader_log.append_parts(&[b"buffered during roll"]).unwrap();
                assert_eq!(reader_log.read_record(third).unwrap(), b"buffered during roll");
                assert_eq!(reader_log.stats().durable_length, cut);
                done_tx.send(third).unwrap();
            });
            let third = done_rx.recv_timeout(Duration::from_secs(3))
                .unwrap_or_else(|_| panic!("{store}: roll held the state mutex"));
            {
                let state = log.inner.lock();
                assert!(state.inflight > 0);
                assert_eq!(state.header.blob_id, old_segment);
            }
            drop(release);
            leader.join().unwrap().unwrap();
            reader.join().unwrap();
            let tail = log.export_tail();
            assert_eq!(tail.segments.last().unwrap().id, old_segment + 1);
            assert_eq!(tail.segments.last().unwrap().start_offset, cut);
            assert!(log.stats().durable_length < log.stats().length);
            assert_eq!(log.records(0, u64::MAX).unwrap(),
                       vec![(first, b"durable prefix".to_vec()), (second, bytes.clone())]);
            log.commit().unwrap();
            log.close().unwrap();
            let reopened = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
            assert_eq!(reopened.records(0, u64::MAX).unwrap(), vec![
                (first, b"durable prefix".to_vec()), (second, bytes.clone()),
                (third, b"buffered during roll".to_vec()),
            ]);
        });
    });
}

#[test]
fn a_fence_lost_during_roll_releases_waiters_without_publishing_the_buffer() {
    on_both(|store, logs| {
        logs.set_fence(&LogFence::default(), "owner", b"one").unwrap();
        let mine = LogFence { name: "owner".into(), data: b"one".to_vec() };
        let options = LogOptions { max_segment_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
        let log = logs.open_log(&mine, "a/", options).unwrap();
        let first = log.append_durable(b"before takeover").unwrap();
        let before = log.stats().durable_length;
        let bytes = vec![0x37; 2 * BLOCK_SIZE + 17];
        let pending = log.append_parts(&[&bytes]).unwrap();
        let (entered, release) = hold_roll(&log);
        std::thread::scope(|scope| {
            let leader = scope.spawn(|| log.commit());
            let release = release;
            entered.recv_timeout(Duration::from_secs(5)).expect("roll began");
            let waiter = scope.spawn(|| log.commit());
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while log.inner.waiting_flushes.load(std::sync::atomic::Ordering::Acquire) == 0 {
                assert!(std::time::Instant::now() < deadline, "{store}: no committer reached the in-flight wait");
                std::thread::sleep(Duration::from_millis(1));
            }
            logs.set_fence(&mine, "owner", b"two").unwrap();
            drop(release);
            assert!(matches!(leader.join().unwrap(), Err(LogError::Fenced { .. })), "{store}");
            assert_eq!(waiter.join().unwrap(), Err(LogError::Stale));
        });
        assert_eq!(log.inner.lock().inflight, 0);
        assert_eq!(log.inner.waiting_flushes.load(std::sync::atomic::Ordering::Acquire), 0);
        assert_eq!(log.stats().durable_length, before);
        assert_eq!(log.commit(), Err(LogError::Stale));
        assert_eq!(log.append_parts(&[b"must refuse"]), Err(LogError::Stale));
        let new_owner = LogFence { name: "owner".into(), data: b"two".to_vec() };
        let reopened = logs.open_log(&new_owner, "a/", quiet()).unwrap();
        assert_eq!(reopened.records(0, u64::MAX).unwrap(), vec![(first, b"before takeover".to_vec())]);
        assert!(matches!(reopened.read_record(pending), Err(LogError::OutOfRange { .. })));
    });
}

#[test]
fn an_unwinding_storage_operation_makes_the_log_stale_instead_of_reusing_an_unknown_tail() {
    on_both(|store, logs| {
        let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let first = log.append_durable(b"known durable").unwrap();
        let cut = log.stats().durable_length;
        log.append_parts(&[b"pending"]).unwrap();
        *log.inner.append_gate.lock().unwrap() = Some(Arc::new(|| panic!("storage unwind")));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| log.commit()));
        assert!(result.is_err(), "{store}: fault did not run");
        assert_eq!(log.inner.lock().inflight, 0);
        assert_eq!(log.stats().durable_length, cut);
        assert_eq!(log.commit(), Err(LogError::Stale));
        assert_eq!(log.append_parts(&[b"must refuse"]), Err(LogError::Stale));
        log.close().unwrap();
        let reopened = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        assert_eq!(reopened.records(0, u64::MAX).unwrap(), vec![(first, b"known durable".to_vec())]);
    });
}

#[test]
fn close_fences_new_appends_before_it_waits_for_storage() {
    on_both(|store, logs| {
        let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let first = log.append_parts(&[b"accepted before close"]).unwrap();
        let accepted_end = log.stats().length;
        let (entered, release) = hold_appends(&log);
        std::thread::scope(|scope| {
            let closer = scope.spawn(|| log.close());
            let release = ReleaseStorage(release);
            entered.recv_timeout(Duration::from_secs(5)).expect("close started its flush");
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let writer_log = &log;
            let writer = scope.spawn(move || {
                assert_eq!(writer_log.append_parts(&[b"not accepted"]), Err(LogError::Closed));
                assert_eq!(writer_log.commit(), Err(LogError::Closed));
                assert_eq!(writer_log.stats().length, accepted_end);
                assert_eq!(writer_log.read_record(first).unwrap(), b"accepted before close");
                done_tx.send(()).unwrap();
            });
            done_rx.recv_timeout(Duration::from_secs(3))
                .unwrap_or_else(|_| panic!("{store}: admission waited for the close flush"));
            let other_closer = scope.spawn(|| log.close());
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while log.inner.waiting_closes.load(std::sync::atomic::Ordering::Acquire) == 0 {
                assert!(std::time::Instant::now() < deadline, "{store}: second close did not wait for the drain owner");
                std::thread::sleep(Duration::from_millis(1));
            }
            drop(release);
            closer.join().unwrap().unwrap();
            other_closer.join().unwrap().unwrap();
            writer.join().unwrap();
        });
        assert_eq!(log.inner.waiting_closes.load(std::sync::atomic::Ordering::Acquire), 0);
        assert_eq!(log.stats().durable_length, accepted_end);
        let reopened = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        assert_eq!(reopened.records(0, u64::MAX).unwrap(),
                   vec![(first, b"accepted before close".to_vec())]);
    });
}

#[test]
fn a_failed_close_keeps_admission_fenced_and_retries_on_a_new_segment() {
    on_both(|store, logs| {
        let options = LogOptions { max_segment_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "a/", options).unwrap();
        let first = log.append_durable(b"durable prefix").unwrap();
        let cut = log.stats().durable_length;
        let bytes = vec![0x29; 2 * BLOCK_SIZE + 17];
        let second = log.append_parts(&[&bytes]).unwrap();
        let error = LogError::Io { what: "append fault".into(), detail: "close retry".into() };
        *log.inner.append_failure.lock().unwrap() = Some(error.clone());
        assert_eq!(log.close(), Err(error), "{store}");
        assert!(log.inner.lock().close_state == CloseState::Retryable);
        assert_eq!(log.stats().durable_length, cut);
        assert_eq!(log.inner.lock().inflight, 0);
        assert_eq!(log.append_parts(&[b"not accepted"]), Err(LogError::Closed));
        assert_eq!(log.commit(), Err(LogError::Closed));
        let (failed_key, failed_id) = {
            let state = log.inner.lock();
            assert!(state.roll_required);
            (state.segment_key.clone(), state.header.blob_id)
        };
        // A real incomplete backend append must be abandoned, never followed by the retry bytes.
        logs.storage().append(&failed_key, &[0x05, 0x01, 0x02]).unwrap();
        *log.inner.append_failure.lock().unwrap() = None;
        log.close().unwrap();
        assert!(log.export_tail().segments.last().unwrap().id > failed_id);
        assert_eq!(log.stats().durable_length, log.stats().length);
        let reopened = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        assert_eq!(reopened.records(0, u64::MAX).unwrap(),
                   vec![(first, b"durable prefix".to_vec()), (second, bytes.clone())]);
    });
}

#[test]
fn an_unwinding_close_releases_its_drain_ownership() {
    on_both(|store, logs| {
        let log = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let first = log.append_durable(b"known durable").unwrap();
        log.append_parts(&[b"not acknowledged durable"]).unwrap();
        *log.inner.append_gate.lock().unwrap() = Some(Arc::new(|| panic!("close storage unwind")));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| log.close()));
        assert!(result.is_err(), "{store}: fault did not run");
        assert!(log.inner.lock().close_state == CloseState::Retryable);
        assert_eq!(log.inner.lock().inflight, 0);
        log.close().unwrap();
        assert_eq!(log.append_parts(&[b"must refuse"]), Err(LogError::Closed));
        let reopened = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        assert_eq!(reopened.records(0, u64::MAX).unwrap(), vec![(first, b"known durable".to_vec())]);
    });
}

#[test]
fn a_log_reports_the_fence_it_lost_without_taking_its_lock() {
    on_both(|store, logs| {
        logs.set_fence(&LogFence::default(), "shard-fence", b"owner-1").unwrap();
        let mine = LogFence { name: "shard-fence".into(), data: b"owner-1".to_vec() };
        let options = LogOptions { max_segment_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
        let log = logs.open_log(&mine, "a/", options).unwrap();
        log.append_durable(b"before").unwrap();
        assert!(!log.is_fenced(), "{store}: nothing has taken the fence yet");
        logs.set_fence(&mine, "shard-fence", b"owner-2").unwrap();
        let mut failed = None;
        for i in 0..20 {
            if let Err(error) = log.append_parts(&[&payload(i)]).and_then(|_| log.commit()) {
                failed = Some(error);
                break;
            }
        }
        assert!(matches!(failed, Some(LogError::Fenced { .. })), "{store}: {failed:?}");
        assert!(log.is_fenced(), "{store}: the first refusal sets it");
        // The answer must not wait for the state lock: hold the lock on this thread, ask from another.
        let held = log.inner.lock();
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| sender.send(log.is_fenced()).unwrap());
            assert_eq!(receiver.recv_timeout(Duration::from_secs(10)), Ok(true), "{store}");
        });
        drop(held);
        assert!(log.is_fenced(), "{store}: it never clears");
    });
}

#[test]
fn a_plain_append_failure_does_not_report_a_fence() {
    on_both(|store, logs| {
        let options = LogOptions { max_segment_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "a/", options).unwrap();
        log.append_durable(b"prefix").unwrap();
        log.append_parts(&[&vec![0x29; 2 * BLOCK_SIZE + 17]]).unwrap();
        let error = LogError::Io { what: "append fault".into(), detail: "a plain failure".into() };
        *log.inner.append_failure.lock().unwrap() = Some(error.clone());
        assert_eq!(log.close(), Err(error), "{store}");
        assert!(!log.is_fenced(), "{store}: an io failure is retried on a new segment, not a lost fence");
        *log.inner.append_failure.lock().unwrap() = None;
        log.close().unwrap();
    });
}

#[test]
fn a_read_only_log_is_never_fenced() {
    on_both(|store, logs| {
        let writer = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        writer.append_durable(b"one").unwrap();
        let reader = logs.open_log(&LogFence::default(), "a/", LogOptions { read_only: true, ..quiet() }).unwrap();
        assert!(!reader.is_fenced(), "{store}");
        assert!(!writer.is_fenced(), "{store}");
    });
}

#[test]
fn point_reads_copy_no_pending_bytes_for_durable_records_and_bound_buffered_record_copies() {
    on_both(|store, logs| {
        let options = LogOptions { flush_batch_bytes: usize::MAX, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "a/", options).unwrap();
        let durable = log.append_durable(b"durable prefix").unwrap();
        let body = vec![0x47; 32 * 1024];
        let mut ids = Vec::new();
        for _ in 0..64 {
            ids.push(log.append_parts(&[&body]).unwrap());
        }
        let tail_bytes = log.inner.lock().buffer.len();
        assert!(tail_bytes >= 2 * 1024 * 1024);
        let copied = || log.inner.tail_snapshot_bytes.load(std::sync::atomic::Ordering::Relaxed);
        let before = copied();
        assert_eq!(log.read_record(durable).unwrap(), b"durable prefix");
        assert_eq!(copied(), before, "{store}: durable read copied the pending tail");
        assert_eq!(log.read_record(ids[32]).unwrap(), body);
        let bounded = copied() - before;
        assert!(bounded > 0 && bounded <= body.len() + 2 * BLOCK_SIZE, "{store}: copied {bounded}");
        assert!(bounded < tail_bytes / 4);
        let before = copied();
        assert!(matches!(log.read_record(log.stats().length), Err(LogError::OutOfRange { .. })));
        assert_eq!(copied(), before, "{store}: rejected offset copied a tail");
        struct Reset(bool);
        impl Drop for Reset {
            fn drop(&mut self) {
                FULL_TAIL_SNAPSHOT_FOR_PLANT.with(|flag| flag.set(self.0));
            }
        }
        let reset = Reset(FULL_TAIL_SNAPSHOT_FOR_PLANT.with(|flag| flag.replace(true)));
        assert_eq!(log.read_record(ids[32]).unwrap(), body);
        drop(reset);
        assert_eq!(copied() - before, tail_bytes, "{store}: full-tail plant did not restore the allocation");
        assert!(copied() - before > body.len() + 2 * BLOCK_SIZE);
        log.commit().unwrap();
        log.close().unwrap();
        let reopened = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        for id in ids {
            assert_eq!(reopened.read_record(id).unwrap(), body);
        }
    });
}

#[test]
fn bounded_tail_snapshots_keep_block_crossings_padding_and_checksum_refusal() {
    on_both(|store, logs| {
        let options = LogOptions { flush_batch_bytes: usize::MAX, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "a/", options).unwrap();
        let mut records = Vec::new();
        for size in [0, 1, 127, 128, BLOCK_SIZE - FOOTER_SIZE - 8,
                     BLOCK_SIZE - FOOTER_SIZE - 3, BLOCK_SIZE, 3 * BLOCK_SIZE + 17] {
            let bytes = (0..size).map(|i| (i as u8).wrapping_mul(31)).collect::<Vec<_>>();
            records.push((log.append_parts(&[&bytes]).unwrap(), bytes));
        }
        for (id, expected) in &records {
            assert_eq!(&log.read_record(*id).unwrap(), expected, "{store}: record {id}");
        }
        let (id, expected) = records.last().unwrap();
        let payload_offset = {
            let state = log.inner.lock();
            let offset = (*id - state.durable.length) as usize;
            let probe = state.buffer.copy_range(offset, (state.buffer.len() - offset).min(9)).unwrap();
            let (_, after) = read_varint32(&probe, 0).unwrap();
            let mut body = offset + after + 4;
            if (state.durable.length + body as u64) % BS == BS - FS {
                body += FOOTER_SIZE;
            }
            assert_eq!(state.buffer.copy_range(body, 1).unwrap(), [expected[0]]);
            body
        };
        *log.inner.lock().buffer.byte_mut(payload_offset).unwrap() ^= 1;
        assert!(matches!(log.read_record(*id), Err(LogError::Corrupt { .. })), "{store}: corrupt payload passed");
        *log.inner.lock().buffer.byte_mut(payload_offset).unwrap() ^= 1;
        assert_eq!(&log.read_record(*id).unwrap(), expected);
        log.commit().unwrap();
        log.close().unwrap();
        let reopened = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        assert_eq!(reopened.records(0, u64::MAX).unwrap(), records);
    });
}

#[test]
fn a_bounded_snapshot_reads_records_on_both_sides_of_actual_header_padding() {
    on_both(|store, logs| {
        let options = LogOptions { flush_batch_bytes: usize::MAX, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "a/", options).unwrap();
        let prefix = vec![0x61; BLOCK_SIZE - FOOTER_SIZE - 10];
        assert_eq!(record_header(prefix.len(), stream_crc(0, &prefix)).len(), 7);
        let first = log.append_parts(&[&prefix]).unwrap();
        let padded_from = log.stats().length;
        assert_eq!(padded_from, BS - FS - 3, "{store}: exactly three data bytes must remain");
        let second = log.append_parts(&[b"x"]).unwrap();
        assert_eq!(second, BS, "{store}: the five-byte header must skip padding and the footer");
        {
            let state = log.inner.lock();
            assert_eq!(state.buffer.copy_range(padded_from as usize, 3).unwrap(), [0, 0, 0]);
        }
        assert_eq!(log.read_record(first).unwrap(), prefix);
        assert_eq!(log.read_record(second).unwrap(), b"x");
        log.commit().unwrap();
        log.close().unwrap();
        let reopened = logs.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        assert_eq!(reopened.records(0, u64::MAX).unwrap(), vec![(first, prefix.clone()), (second, b"x".to_vec())]);
    });
}

#[test]
fn stream_flushes_publish_only_the_record_delimited_prefix_in_flight() {
    on_both(|store, logs| {
        let options = LogOptions { flush_batch_bytes: usize::MAX, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "prefixes/", options.clone()).unwrap();
        let peer = logs.open_log(&LogFence::default(), "peer-prefix/", quiet()).unwrap();
        let mut expected = Vec::new();
        let mut ends = Vec::new();
        for (i, length) in [BLOCK_SIZE + 17, 2 * BLOCK_SIZE + 29, BLOCK_SIZE + 43].into_iter().enumerate() {
            let payload = vec![i as u8 + 1; length];
            let id = log.append_parts(&[&payload]).unwrap();
            expected.push((id, payload));
            ends.push(log.stats().length);
            if i == 0 { log.truncate_before(ends[0]).unwrap(); }
        }
        assert_eq!(log.inner.lock().delimiters.len(), 3, "{store}: actual framed records need three prefixes");
        let (entered, release) = hold_appends(&log);
        std::thread::scope(|scope| {
            let committer = scope.spawn(|| log.commit());
            struct Release(std::sync::mpsc::Sender<()>);
            impl Drop for Release {
                fn drop(&mut self) { for _ in 0..3 { let _ = self.0.send(()); } }
            }
            let release = Release(release);
            for i in 0..3 {
                entered.recv_timeout(Duration::from_secs(5)).expect("the next prefix reached storage");
                let prior = if i == 0 { 0 } else { ends[i - 1] };
                {
                    let state = log.inner.lock();
                    assert_eq!(state.durable.length, prior, "{store}: unwritten suffix became durable");
                    assert_eq!(state.inflight as u64, ends[i] - prior, "{store}: storage received more than the first prefix");
                    assert_eq!(state.inflight_end.length, ends[i]);
                    assert_eq!(state.inflight_end.sequence, i as u64 + 1);
                    assert_eq!(state.inflight_end.truncated, if i == 0 { 0 } else { ends[0] });
                }
                let (done, finished) = std::sync::mpsc::channel();
                let log_ref = &log;
                let peer_ref = &peer;
                let expected_ref = &expected;
                let reader = scope.spawn(move || {
                    for (id, bytes) in expected_ref { assert_eq!(&log_ref.read_record(*id).unwrap(), bytes); }
                    let id = peer_ref.append_durable(b"peer makes progress").unwrap();
                    assert_eq!(peer_ref.read_record(id).unwrap(), b"peer makes progress");
                    done.send(()).unwrap();
                });
                finished.recv_timeout(Duration::from_secs(3)).expect("reads and peer commit must finish before release");
                reader.join().unwrap();
                release.0.send(()).unwrap();
            }
            committer.join().unwrap().unwrap();
            *log.inner.append_gate.lock().unwrap() = None;
            assert!(entered.try_recv().is_err());
        });
        assert_eq!(log.stats().durable_length, *ends.last().unwrap());
        assert_eq!(log.stats().first_live_offset, ends[0]);
        assert_eq!(log.records(0, u64::MAX).unwrap(), expected);
        log.close().unwrap();
        let reopened = logs.open_log(&LogFence::default(), "prefixes/", options).unwrap();
        assert_eq!(reopened.records(0, u64::MAX).unwrap(), expected);
        assert_eq!(reopened.stats().first_live_offset, ends[0]);
    });
}

struct ReleaseStreamGate(std::sync::mpsc::Sender<()>);
impl Drop for ReleaseStreamGate {
    fn drop(&mut self) { for _ in 0..4 { let _ = self.0.send(()); } }
}

#[test]
fn a_queued_partial_prefix_keeps_its_captured_end_and_metadata() {
    on_both(|store, logs| {
        let options = LogOptions { flush_batch_bytes: 1, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "queued-partial/", options.clone()).unwrap();
        let first = b"first queued partial block".to_vec();
        let later = vec![6; BLOCK_SIZE + 37];
        let (queued_tx, queued_rx) = std::sync::mpsc::channel();
        let (dispatch_tx, dispatch_rx) = std::sync::mpsc::channel();
        let queued_tx = Mutex::new(queued_tx);
        let dispatch_rx = Mutex::new(dispatch_rx);
        *log.inner.continuation_gate.lock().unwrap() = Some(Arc::new(move || {
            queued_tx.lock().unwrap().send(()).unwrap();
            dispatch_rx.lock().unwrap().recv_timeout(Duration::from_secs(15)).expect("release partial prefix dispatch");
        }));
        let (entered, storage_tx) = hold_appends(&log);
        std::thread::scope(|scope| {
            let dispatch = ReleaseStreamGate(dispatch_tx);
            let storage = ReleaseStreamGate(storage_tx);
            let first_id = log.append_parts(&[&first]).unwrap();
            queued_rx.recv_timeout(Duration::from_secs(5)).expect("the partial prefix is reserved");
            let captured = log.inner.lock().continuation_scheduled.unwrap();
            assert!(captured.length < BLOCK_SIZE as u64);
            assert_eq!(captured.sequence, 1);
            assert_eq!(captured.truncated, 0);
            log.truncate_before(captured.length).unwrap();
            let later_id = log.append_parts(&[&later]).unwrap();
            let waiter_log = Arc::clone(&log);
            let waiter = scope.spawn(move || waiter_log.commit());
            *log.inner.continuation_gate.lock().unwrap() = None;
            dispatch.0.send(()).unwrap();
            entered.recv_timeout(Duration::from_secs(5)).expect("the captured partial prefix reached storage");
            {
                let state = log.inner.lock();
                assert_eq!(state.inflight as u64, captured.length, "{store}: later bytes changed the reserved append");
                assert_eq!(state.inflight_end.length, captured.length);
                assert_eq!(state.inflight_end.sequence, captured.sequence);
                assert_eq!(state.inflight_end.block_crc, captured.block_crc);
                assert_eq!(state.inflight_end.truncated, captured.truncated);
            }
            storage.0.send(()).unwrap();
            entered.recv_timeout(Duration::from_secs(5)).expect("the later prefix continues");
            assert_eq!(log.stats().durable_length, captured.length);
            assert_eq!(log.inner.lock().durable.sequence, 1);
            *log.inner.append_gate.lock().unwrap() = None;
            storage.0.send(()).unwrap();
            waiter.join().unwrap().unwrap();
            log.close().unwrap();
            let reopened = logs.open_log(&LogFence::default(), "queued-partial/", options).unwrap();
            assert_eq!(reopened.stats().first_live_offset, captured.length);
            assert_eq!(reopened.records(0, u64::MAX).unwrap(), vec![(first_id, first.clone()), (later_id, later.clone())]);
        });
    });
}

#[test]
fn buffering_a_ready_prefix_returns_before_its_storage_append_finishes() {
    on_both(|store, logs| {
        let options = LogOptions { flush_batch_bytes: 1, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "ready-append/", options.clone()).unwrap();
        let (entered, release) = hold_appends(&log);
        let (accepted_tx, accepted_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let release = ReleaseStreamGate(release);
            let writer_log = Arc::clone(&log);
            let writer = scope.spawn(move || {
                accepted_tx.send(writer_log.append_parts(&[b"buffered before physical completion"])).unwrap();
            });
            entered.recv_timeout(Duration::from_secs(5)).expect("the ready prefix reached storage");
            let id = accepted_rx.recv_timeout(Duration::from_secs(3))
                .expect("buffer-only append must not wait for its storage call").unwrap();
            writer.join().unwrap();
            assert_eq!(log.stats().durable_length, 0, "{store}");
            assert_eq!(log.read_record(id).unwrap(), b"buffered before physical completion");
            release.0.send(()).unwrap();
            log.commit().unwrap();
            *log.inner.append_gate.lock().unwrap() = None;
            log.close().unwrap();
            let reopened = logs.open_log(&LogFence::default(), "ready-append/", options).unwrap();
            assert_eq!(reopened.read_record(id).unwrap(), b"buffered before physical completion");
        });
    });
}

#[test]
fn a_covered_commit_returns_while_a_later_ready_prefix_continues() {
    on_both(|store, logs| {
        for (name, interval) in [("no-timer", None), ("timer", Some(Duration::from_secs(60)))] {
            let options = LogOptions { flush_interval: interval, flush_batch_bytes: 2 * BLOCK_SIZE, ..quiet() };
            let prefix = format!("captured-{name}/");
            let log = logs.open_log(&LogFence::default(), &prefix, options.clone()).unwrap();
            let peer = logs.open_log(&LogFence::default(), &format!("peer-{name}/"), quiet()).unwrap();
            let first = vec![5; BLOCK_SIZE + 17];
            let later = vec![9; 2 * BLOCK_SIZE + 31];
            let first_id = log.append_parts(&[&first]).unwrap();
            let first_end = log.stats().length;
            assert_eq!(log.stats().durable_length, 0);
            assert!(log.inner.lock().flush_size() < options.flush_batch_bytes);
            let (entered, release) = hold_appends(&log);
            let (committed_tx, committed_rx) = std::sync::mpsc::channel();
            std::thread::scope(|scope| {
                let release = ReleaseStreamGate(release);
                let original = Arc::clone(&log);
                let committer = scope.spawn(move || {
                    let result = original.commit();
                    committed_tx.send(result.clone()).unwrap();
                    result
                });
                entered.recv_timeout(Duration::from_secs(5)).expect("first prefix is in actual storage");
                let (buffered_tx, buffered_rx) = std::sync::mpsc::channel();
                let log_ref = &log;
                let peer_ref = &peer;
                let later_ref = &later;
                let writer = scope.spawn(move || {
                    let id = log_ref.append_parts(&[later_ref]).unwrap();
                    let peer_id = peer_ref.append_durable(b"independent stream").unwrap();
                    assert_eq!(peer_ref.read_record(peer_id).unwrap(), b"independent stream");
                    buffered_tx.send(id).unwrap();
                });
                let later_id = buffered_rx.recv_timeout(Duration::from_secs(3))
                    .expect("buffering and peer progress must precede first release");
                writer.join().unwrap();
                release.0.send(()).unwrap();
                entered.recv_timeout(Duration::from_secs(5))
                    .expect("the later ready prefix must continue without another commit or timer");
                committed_rx.recv_timeout(Duration::from_secs(3))
                    .expect("the original commit must not wait for later storage").unwrap();
                assert_eq!(log.stats().durable_length, first_end, "{store}/{name}");
                assert_eq!(log.inner.lock().inflight_end.sequence, 2);
                assert_eq!(log.read_record(later_id).unwrap(), later);
                release.0.send(()).unwrap();
                committer.join().unwrap().unwrap();
                log.commit().unwrap();
                assert!(entered.try_recv().is_err(), "only the two actual prefixes were appended");
                *log.inner.append_gate.lock().unwrap() = None;
                log.close().unwrap();
                let reopened = logs.open_log(&LogFence::default(), &prefix, options).unwrap();
                assert_eq!(reopened.records(0, u64::MAX).unwrap(),
                    vec![(first_id, first.clone()), (later_id, later.clone())]);
            });
        }
    });
}

#[test]
fn close_drains_a_reserved_continuation_before_its_worker_starts() {
    on_both(|store, logs| {
        let options = LogOptions { flush_batch_bytes: 2 * BLOCK_SIZE, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "queued-close/", options.clone()).unwrap();
        let first = vec![3; BLOCK_SIZE + 17];
        let later = vec![7; 2 * BLOCK_SIZE + 31];
        let first_id = log.append_parts(&[&first]).unwrap();
        let first_end = log.stats().length;
        let (entered, first_release) = hold_appends(&log);
        let (queued_tx, queued_rx) = std::sync::mpsc::channel();
        let (dispatch_tx, dispatch_rx) = std::sync::mpsc::channel();
        let queued_tx = Mutex::new(queued_tx);
        let dispatch_rx = Mutex::new(dispatch_rx);
        *log.inner.continuation_gate.lock().unwrap() = Some(Arc::new(move || {
            queued_tx.lock().unwrap().send(()).unwrap();
            dispatch_rx.lock().unwrap().recv_timeout(Duration::from_secs(15)).expect("release queued continuation");
        }));
        std::thread::scope(|scope| {
            let first_release = ReleaseStreamGate(first_release);
            let dispatch = ReleaseStreamGate(dispatch_tx);
            let original = Arc::clone(&log);
            let committer = scope.spawn(move || original.commit());
            entered.recv_timeout(Duration::from_secs(5)).unwrap();
            let later_id = log.append_parts(&[&later]).unwrap();
            first_release.0.send(()).unwrap();
            queued_rx.recv_timeout(Duration::from_secs(5)).expect("continuation is reserved before dispatch");
            committer.join().unwrap().unwrap();
            *log.inner.append_gate.lock().unwrap() = None;
            let reserved = {
                let state = log.inner.lock();
                assert!(state.continuation_scheduled.is_some());
                assert_eq!(state.inflight, 0);
                assert_eq!(state.durable.length, first_end);
                assert_eq!(state.continuation_scheduled.unwrap().truncated, 0);
                state.continuation_scheduled.unwrap()
            };
            log.truncate_before(log.stats().length).unwrap();
            let closing = Arc::clone(&log);
            let (closed_tx, closed_rx) = std::sync::mpsc::channel();
            let close = scope.spawn(move || { closed_tx.send(closing.close()).unwrap(); });
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while log.inner.waiting_flushes.load(std::sync::atomic::Ordering::Acquire) == 0
                && std::time::Instant::now() < deadline { std::thread::yield_now(); }
            assert!(log.inner.waiting_flushes.load(std::sync::atomic::Ordering::Acquire) > 0,
                "{store}: close must wait for the actual reserved continuation");
            assert!(matches!(closed_rx.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty)));
            assert_eq!(log.append_parts(&[b"refused after close"]), Err(LogError::Closed));
            assert_eq!(log.read_record(later_id).unwrap(), later);
            dispatch.0.send(()).unwrap();
            closed_rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
            close.join().unwrap();
            *log.inner.continuation_gate.lock().unwrap() = None;
            assert_eq!(log.stats().first_live_offset, log.stats().length,
                "the live statistic retains the later accepted truncation request");
            {
                let state = log.inner.lock();
                assert_eq!((state.durable.length, state.durable.sequence, state.durable.block_crc,
                    state.durable.truncated),
                    (reserved.length, reserved.sequence, reserved.block_crc, reserved.truncated),
                    "a later truncation cannot change the reserved durable prefix snapshot");
            }
            assert_eq!(log.export_tail().truncated_offset, 0);
            let reopened = logs.open_log(&LogFence::default(), "queued-close/", options).unwrap();
            assert_eq!(reopened.stats().first_live_offset, 0);
            assert_eq!(reopened.records(0, u64::MAX).unwrap(), vec![(first_id, first.clone()), (later_id, later.clone())]);
        });
    });
}

#[test]
fn an_unwinding_queued_continuation_revokes_its_reservation_and_wakes_commit() {
    on_both(|store, logs| {
        struct UnwindCleanup(Arc<DurableLog>);
        impl Drop for UnwindCleanup {
            fn drop(&mut self) {
                if std::thread::panicking() {
                    let mut state = self.0.inner.state.lock().unwrap_or_else(|error| error.into_inner());
                    state.stale = true;
                    state.continuation_scheduled = None;
                    self.0.inner.flushed.notify_all();
                }
            }
        }
        let options = LogOptions { flush_batch_bytes: 1, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "queued-unwind/", options.clone()).unwrap();
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let arrived_tx = Mutex::new(arrived_tx);
        let release_rx = Mutex::new(release_rx);
        *log.inner.continuation_gate.lock().unwrap() = Some(Arc::new(move || {
            arrived_tx.lock().unwrap().send(()).unwrap();
            release_rx.lock().unwrap().recv_timeout(Duration::from_secs(15)).expect("release queued unwind");
            panic!("injected unwind before continuation reservation transfer");
        }));
        std::thread::scope(|scope| {
            let release = ReleaseStreamGate(release_tx);
            let _cleanup = UnwindCleanup(Arc::clone(&log));
            let id = log.append_parts(&[b"accepted but not durable"]).unwrap();
            arrived_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let waiter_log = Arc::clone(&log);
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let waiter = scope.spawn(move || { done_tx.send(waiter_log.commit()).unwrap(); });
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while log.inner.waiting_flushes.load(std::sync::atomic::Ordering::Acquire) == 0
                && std::time::Instant::now() < deadline { std::thread::yield_now(); }
            assert!(log.inner.waiting_flushes.load(std::sync::atomic::Ordering::Acquire) > 0,
                "{store}: commit must actually wait on the queued reservation");
            release.0.send(()).unwrap();
            assert_eq!(done_rx.recv_timeout(Duration::from_secs(3)).unwrap(), Err(LogError::Stale));
            waiter.join().unwrap();
            assert!(log.is_fenced());
            assert!(log.inner.lock().continuation_scheduled.is_none());
            assert_eq!(log.stats().durable_length, 0);
            *log.inner.continuation_gate.lock().unwrap() = None;
            log.close().unwrap();
            let reopened = logs.open_log(&LogFence::default(), "queued-unwind/", options).unwrap();
            assert!(reopened.records(0, u64::MAX).unwrap().is_empty());
            assert!(reopened.read_record(id).is_err());
            let next = reopened.append_durable(b"healthy after queued unwind").unwrap();
            assert_eq!(reopened.read_record(next).unwrap(), b"healthy after queued unwind");
        });
    });
}

#[test]
fn a_later_continuation_unwind_preserves_the_completed_commit_and_reopen_prefix() {
    on_both(|store, logs| {
        let options = LogOptions { flush_batch_bytes: 2 * BLOCK_SIZE, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "late-unwind/", options.clone()).unwrap();
        let first = vec![2; BLOCK_SIZE + 17];
        let later = vec![8; 2 * BLOCK_SIZE + 31];
        let first_id = log.append_parts(&[&first]).unwrap();
        let first_end = log.stats().length;
        let (entered, release) = hold_appends(&log);
        std::thread::scope(|scope| {
            let release = ReleaseStreamGate(release);
            let original = Arc::clone(&log);
            let committer = scope.spawn(move || original.commit());
            entered.recv_timeout(Duration::from_secs(5)).unwrap();
            let later_id = log.append_parts(&[&later]).unwrap();
            *log.inner.append_gate.lock().unwrap() = Some(Arc::new(|| panic!("injected later continuation unwind")));
            release.0.send(()).unwrap();
            committer.join().unwrap().unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while !log.is_fenced() && std::time::Instant::now() < deadline { std::thread::yield_now(); }
            assert!(log.is_fenced(), "{store}: the failed continuation must wake and fence its stream");
            assert_eq!(log.stats().durable_length, first_end);
            assert_eq!(log.commit(), Err(LogError::Stale));
            *log.inner.append_gate.lock().unwrap() = None;
            log.close().unwrap();
            let reopened = logs.open_log(&LogFence::default(), "late-unwind/", options).unwrap();
            assert_eq!(reopened.records(0, u64::MAX).unwrap(), vec![(first_id, first.clone())]);
            assert!(reopened.read_record(later_id).is_err());
            let next = reopened.append_durable(b"recovered continuation").unwrap();
            assert_eq!(reopened.read_record(next).unwrap(), b"recovered continuation");
        });
    });
}

#[test]
fn stream_prefix_failure_does_not_publish_the_unwritten_suffix() {
    on_both(|store, logs| {
        let options = LogOptions { flush_batch_bytes: usize::MAX, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "prefix-failure/", options.clone()).unwrap();
        let first = vec![7; BLOCK_SIZE + 17];
        let first_id = log.append_parts(&[&first]).unwrap();
        let first_end = log.stats().length;
        let second = vec![9; BLOCK_SIZE + 31];
        let second_id = log.append_parts(&[&second]).unwrap();
        let entered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls = entered.clone();
        *log.inner.append_gate.lock().unwrap() = Some(Arc::new(move || {
            if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1 {
                panic!("injected second-prefix storage unwind");
            }
        }));
        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| log.commit()));
        assert!(failed.is_err(), "{store}: second physical append was not exercised");
        assert_eq!(entered.load(std::sync::atomic::Ordering::SeqCst), 2);
        *log.inner.append_gate.lock().unwrap() = None;
        assert!(log.is_fenced());
        assert_eq!(log.stats().durable_length, first_end);
        assert_eq!(log.records(0, u64::MAX).unwrap(), vec![(first_id, first.clone())]);
        log.close().unwrap();
        let reopened = logs.open_log(&LogFence::default(), "prefix-failure/", options).unwrap();
        assert_eq!(reopened.records(0, u64::MAX).unwrap(), vec![(first_id, first)]);
        assert!(reopened.read_record(second_id).is_err());
        let next = reopened.append_durable(b"after failed prefix").unwrap();
        assert!(next >= first_end);
        assert_eq!(reopened.read_record(next).unwrap(), b"after failed prefix");
    });
}

#[test]
fn stream_small_records_share_one_prefix_without_changing_their_ids() {
    on_both(|store, logs| {
        let options = LogOptions { flush_batch_bytes: usize::MAX, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "small-prefix/", options.clone()).unwrap();
        let mut expected = Vec::new();
        for value in 0..3u8 {
            let payload = vec![value; 1024];
            expected.push((log.append_parts(&[&payload]).unwrap(), payload));
        }
        assert!(log.inner.lock().delimiters.is_empty());
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = calls.clone();
        *log.inner.append_gate.lock().unwrap() = Some(Arc::new(move || {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }));
        log.commit().unwrap();
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1, "{store}");
        *log.inner.append_gate.lock().unwrap() = None;
        assert_eq!(log.records(0, u64::MAX).unwrap(), expected);
        log.close().unwrap();
        let reopened = logs.open_log(&LogFence::default(), "small-prefix/", options).unwrap();
        assert_eq!(reopened.records(0, u64::MAX).unwrap(), expected);
    });
}

#[test]
fn framed_record_chunks_reserve_exactly_their_written_header_payload_and_footers() {
    on_both(|store, logs| {
        let log = logs.open_log(&LogFence::default(), "chunk-layout/",
            LogOptions { flush_batch_bytes: usize::MAX, ..quiet() }).unwrap();
        let mut records = Vec::new();
        let mut previous_end = 0;
        for size in [0, 1, 127, 128, BLOCK_SIZE - FOOTER_SIZE - 8,
                     BLOCK_SIZE - FOOTER_SIZE - 3, BLOCK_SIZE, 3 * BLOCK_SIZE + 17] {
            let payload = vec![0x6d; size];
            records.push((log.append_parts(&[&payload]).unwrap(), payload));
            let end = log.stats().length;
            let allocations = log.inner.lock().buffer.allocations();
            assert_eq!(allocations.len(), records.len(), "{store}: one retained payload chunk per framed record");
            let (_, written, reserved) = *allocations.last().unwrap();
            assert_eq!(written as u64, end - previous_end);
            assert_eq!(reserved, written, "{store}: frame sizing added unused payload capacity");
            previous_end = end;
        }
        for (id, payload) in &records { assert_eq!(&log.read_record(*id).unwrap(), payload); }
        log.commit().unwrap();
        assert!(log.inner.lock().buffer.allocations().is_empty());
        log.close().unwrap();
        let reopened = logs.open_log(&LogFence::default(), "chunk-layout/", quiet()).unwrap();
        assert_eq!(reopened.records(0, u64::MAX).unwrap(), records);
    });
}

#[test]
fn an_append_outside_its_reserved_physical_range_never_becomes_durable() {
    on_both(|store, logs| {
        for roll in [false, true] {
            let name = if roll { "displaced-roll/" } else { "displaced-active/" };
            let options = LogOptions { max_segment_bytes: if roll { 1 } else { u64::MAX },
                flush_batch_bytes: usize::MAX, ..quiet() };
            let log = logs.open_log(&LogFence::default(), name, options.clone()).unwrap();
            let first = log.append_durable(b"accepted prefix").unwrap();
            let before = log.stats();
            let old_segment = log.inner.lock().header.blob_id;
            let second = log.append_parts(&[b"displaced payload"]).unwrap();
            let payload = b"competing payload";
            let mut competing = record_header(payload.len(), stream_crc(0, payload));
            competing.extend_from_slice(payload);
            let displaced = second + competing.len() as u64;
            let storage = Arc::clone(&log.inner.storage);
            let captured = Arc::new(Mutex::new(None));
            let written = captured.clone();
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counted = calls.clone();
            let name = name.to_string();
            *log.inner.append_gate.lock().unwrap() = Some(Arc::new(move || {
                assert_eq!(counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst), 0,
                    "a displaced append must not be retried on a successor");
                let mut keys = storage.list(&name).unwrap();
                keys.sort();
                let key = format!("{}{}", name, keys.last().unwrap());
                let end = storage.append(&key, &competing).unwrap();
                *written.lock().unwrap() = Some((key, end));
            }));
            let result = log.commit();
            assert!(matches!(result, Err(LogError::Fenced { .. })), "{store} roll={roll}: {result:?}");
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert!(log.is_fenced());
            assert_eq!(log.stats().durable_length, before.durable_length);
            {
                let state = log.inner.lock();
                assert_eq!(state.inflight, 0);
                assert!(!state.buffer.is_empty(), "failed bytes must not be consumed");
                assert_eq!(state.header.blob_id != old_segment, roll);
                let (key, competing_end) = captured.lock().unwrap().clone().unwrap();
                assert_eq!(key, state.segment_key);
                assert!(log.inner.storage.len(&key).unwrap() > competing_end);
            }
            assert_eq!(log.records(0, u64::MAX).unwrap(), vec![(first, b"accepted prefix".to_vec())]);
            assert_eq!(log.commit(), Err(LogError::Stale));
            assert_eq!(log.append_parts(&[b"must refuse"]), Err(LogError::Stale));
            *log.inner.append_gate.lock().unwrap() = None;
            log.close().unwrap();
            let name = if roll { "displaced-roll/" } else { "displaced-active/" };
            let reopened = logs.open_log(&LogFence::default(), name, options).unwrap();
            assert_eq!(reopened.read_record(first).unwrap(), b"accepted prefix");
            assert_eq!(reopened.read_record(second).unwrap(), payload);
            assert_eq!(reopened.read_record(displaced).unwrap(), b"displaced payload");
            let next = reopened.append_durable(b"after qualified reopen").unwrap();
            assert!(next > displaced);
            assert_eq!(reopened.read_record(next).unwrap(), b"after qualified reopen");
        }
    });
}

#[test]
fn rolled_append_receipts_use_the_installed_header_and_preserve_record_ids() {
    on_both(|store, logs| {
        let options = LogOptions { max_segment_bytes: 1, flush_batch_bytes: usize::MAX, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "qualified-rolls/", options.clone()).unwrap();
        let mut records = Vec::new();
        let mut previous_segment = 0;
        for length in [13, 257, BLOCK_SIZE + 19, 31] {
            let bytes = vec![length as u8; length];
            let id = log.append_durable(&bytes).unwrap();
            records.push((id, bytes));
            let state = log.inner.lock();
            assert!(state.header.blob_id > previous_segment, "{store}: the actual segment must roll");
            assert_eq!(state.segment_physical, log.inner.storage.len(&state.segment_key).unwrap());
            assert_eq!((state.durable.length, state.durable.sequence, state.durable.block_crc, state.durable.truncated),
                (state.incoming.length, state.incoming.sequence, state.incoming.block_crc, state.incoming.truncated));
            previous_segment = state.header.blob_id;
        }
        assert!(!log.is_fenced());
        assert_eq!(log.records(0, u64::MAX).unwrap(), records);
        log.close().unwrap();
        let reopened = logs.open_log(&LogFence::default(), "qualified-rolls/", options).unwrap();
        assert_eq!(reopened.records(0, u64::MAX).unwrap(), records);
    });
}

#[test]
fn displaced_append_receipts_wake_commit_waiters_and_leave_peer_streams_free() {
    on_both(|store, logs| {
        let options = LogOptions { flush_batch_bytes: usize::MAX, ..quiet() };
        let log = logs.open_log(&LogFence::default(), "displaced-waiter/", options).unwrap();
        let peer = logs.open_log(&LogFence::default(), "receipt-peer/", quiet()).unwrap();
        log.append_parts(&[b"in flight"]).unwrap();
        let (entered, release) = hold_appends(&log);
        let held = log.inner.append_gate.lock().unwrap().take().unwrap();
        let storage = Arc::clone(&log.inner.storage);
        let key = log.inner.lock().segment_key.clone();
        *log.inner.append_gate.lock().unwrap() = Some(Arc::new(move || {
            held();
            storage.append(&key, b"displace").unwrap();
        }));
        std::thread::scope(|scope| {
            let first = scope.spawn(|| log.commit());
            struct Release(std::sync::mpsc::Sender<()>);
            impl Drop for Release { fn drop(&mut self) { let _ = self.0.send(()); } }
            let release = Release(release);
            entered.recv_timeout(Duration::from_secs(5)).unwrap();
            log.append_parts(&[b"later buffered record"]).unwrap();
            let second = scope.spawn(|| log.commit());
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while log.inner.waiting_flushes.load(std::sync::atomic::Ordering::Acquire) == 0
                && std::time::Instant::now() < deadline { std::thread::yield_now(); }
            assert_eq!(log.inner.waiting_flushes.load(std::sync::atomic::Ordering::Acquire), 1, "{store}");
            let (done, finished) = std::sync::mpsc::channel();
            let peer_ref = &peer;
            let worker = scope.spawn(move || { done.send(peer_ref.append_durable(b"peer progress")).unwrap(); });
            assert!(finished.recv_timeout(Duration::from_secs(3)).unwrap().is_ok(), "{store}");
            worker.join().unwrap();
            release.0.send(()).unwrap();
            assert!(matches!(first.join().unwrap(), Err(LogError::Fenced { .. })));
            assert_eq!(second.join().unwrap(), Err(LogError::Stale));
        });
        *log.inner.append_gate.lock().unwrap() = None;
        assert!(log.is_fenced());
        assert_eq!(log.stats().durable_length, 0);
        assert_eq!(log.inner.waiting_flushes.load(std::sync::atomic::Ordering::Acquire), 0);
        assert_eq!(peer.records(0, u64::MAX).unwrap().len(), 1);
    });
}
