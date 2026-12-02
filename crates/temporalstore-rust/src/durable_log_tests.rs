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
    let gateway = gateway_over(&cluster, DEFAULT_HTTP_BUCKET);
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

/// Hold the next storage append of `log` open, outside the state lock. Returns a receiver that
/// gets one message per append that enters the hold, and the sender that releases it.
fn hold_appends(log: &DurableLog) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let entered_tx = Mutex::new(entered_tx);
    let release_rx = Mutex::new(release_rx);
    let gate: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        entered_tx.lock().unwrap().send(()).ok();
        let _ = release_rx.lock().unwrap().recv_timeout(Duration::from_secs(30));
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
