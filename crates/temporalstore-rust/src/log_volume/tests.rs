// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Every behaviour is checked on BOTH stores: MatrixObject (in this process, through the real
//! gateway code over a memory cluster) and local files. MatrixObject is the default store a test
//! gets from [`test_volume`]; `TS_TEST_STORE=file` opts out.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use matrixobjectstore_rs::net::InProcessDoor;
use temporalstore_snapshot::object_store::{NetworkedMatrixObject, ObjectStore, DEFAULT_HTTP_BUCKET};

use super::*;
use crate::matrixobject_test_plane::{gateway_over, Shared};
use crate::stream_format::{BLOCK_SIZE, FOOTER_SIZE};

/// A volume on a MatrixObject cluster that lives in this process.
fn matrixobject_volume() -> LogVolume {
    let cluster = Arc::new(Mutex::new(Shared::default()));
    let gateway = gateway_over(&cluster, DEFAULT_HTTP_BUCKET);
    let store = NetworkedMatrixObject::direct(Arc::new(InProcessDoor::new(Arc::new(gateway))), DEFAULT_HTTP_BUCKET);
    LogVolume::new(Arc::new(ObjectPieceStore::new(Arc::new(store) as Arc<dyn ObjectStore>, "logs/")))
}

fn file_volume(dir: &Path) -> LogVolume {
    LogVolume::open(&format!("file://{}", dir.display())).expect("a file root opens")
}

/// The store a test runs on by default: MatrixObject, unless `TS_TEST_STORE=file`.
pub(crate) fn test_volume(dir: &Path) -> LogVolume {
    match std::env::var("TS_TEST_STORE").ok().as_deref() {
        Some("file") => file_volume(dir),
        _ => matrixobject_volume(),
    }
}

/// Run `check` on each store.
fn on_both(check: impl Fn(&str, &LogVolume)) {
    let dir = tempfile::tempdir().unwrap();
    check("matrixobject", &matrixobject_volume());
    check("file", &file_volume(dir.path()));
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

fn write(log: &dyn DurableLog, count: usize) -> Vec<(u64, Vec<u8>)> {
    let mut written = Vec::new();
    for i in 0..count {
        let bytes = payload(i);
        let id = log.append_pieces(&[&bytes]).unwrap();
        written.push((id, bytes));
    }
    log.commit().unwrap();
    written
}

#[test]
fn records_written_and_committed_read_back_in_order_from_both_stores() {
    on_both(|store, volume| {
        let log = volume.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let written = write(log.as_ref(), 12);
        assert_eq!(log.records(0, u64::MAX).unwrap(), written, "{store}");
        let stats = log.stats();
        assert_eq!(stats.durable_length, stats.length, "{store}: commit made everything durable");
    });
}

#[test]
fn a_record_split_into_pieces_is_one_record() {
    on_both(|store, volume| {
        let log = volume.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let id = log.append_pieces(&[b"head-", b"middle-", b"tail"]).unwrap();
        log.commit().unwrap();
        assert_eq!(log.records(0, u64::MAX).unwrap(), vec![(id, b"head-middle-tail".to_vec())], "{store}");
    });
}

#[test]
fn record_bounds_are_inclusive_at_both_ends() {
    on_both(|store, volume| {
        let log = volume.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let written = write(log.as_ref(), 10);
        let (from, to) = (written[3].0, written[7].0);
        assert_eq!(log.records(from, to).unwrap(), written[3..=7].to_vec(), "{store}");
        // A start inside a record begins at the next record.
        assert_eq!(log.records(from + 1, to).unwrap(), written[4..=7].to_vec(), "{store}");
    });
}

#[test]
fn nothing_is_readable_before_commit() {
    on_both(|store, volume| {
        let log = volume.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        log.append_pieces(&[b"pending"]).unwrap();
        assert!(log.records(0, u64::MAX).unwrap().is_empty(), "{store}");
        assert_eq!(log.stats().durable_length, 0, "{store}");
    });
}

#[test]
fn a_reopened_log_continues_after_its_last_record_in_a_new_piece() {
    on_both(|store, volume| {
        let first = {
            let log = volume.open_log(&LogFence::default(), "a/", quiet()).unwrap();
            write(log.as_ref(), 7)
        };
        let log = volume.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        assert_eq!(log.records(0, u64::MAX).unwrap(), first, "{store}");
        let more = write(log.as_ref(), 3);
        assert!(more[0].0 >= first.last().unwrap().0, "{store}: ids keep growing");
        let mut all = first.clone();
        all.extend(more);
        assert_eq!(log.records(0, u64::MAX).unwrap(), all, "{store}");
        let pieces = volume.store().list("a/").unwrap();
        assert_eq!(pieces.len(), 2, "{store}: the reopen sealed the first piece and started a second: {pieces:?}");
    });
}

#[test]
fn a_log_reopened_after_a_torn_tail_continues_at_the_last_whole_record() {
    on_both(|store, volume| {
        let written = {
            let log = volume.open_log(&LogFence::default(), "a/", quiet()).unwrap();
            write(log.as_ref(), 6)
        };
        // A record whose header landed and whose payload did not.
        let pieces = volume.store().list("a/").unwrap();
        let last = format!("a/{}", pieces.last().unwrap());
        volume.store().append(&last, &[0x90, 0x4e, 1, 2, 3, 4, 9, 9]).unwrap();
        let log = volume.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        assert_eq!(log.records(0, u64::MAX).unwrap(), written, "{store}");
        let id = log.append_durable(b"after the tear").unwrap();
        let records = log.records(0, u64::MAX).unwrap();
        assert_eq!(records.last().unwrap(), &(id, b"after the tear".to_vec()), "{store}");
        assert_eq!(records.len(), written.len() + 1, "{store}");
    });
}

#[test]
fn a_full_piece_rolls_and_reads_stay_contiguous_across_pieces() {
    on_both(|store, volume| {
        let options = LogOptions { max_piece_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
        let log = volume.open_log(&LogFence::default(), "a/", options).unwrap();
        let mut written = Vec::new();
        for i in 0..20 {
            let bytes = payload(i);
            written.push((log.append_pieces(&[&bytes]).unwrap(), bytes));
            log.commit().unwrap();
        }
        assert!(log.export_tail().pieces.len() > 3, "{store}: the log rolled");
        assert_eq!(log.records(0, u64::MAX).unwrap(), written, "{store}");
        let (from, to) = (written[9].0, written[15].0);
        assert_eq!(log.records(from, to).unwrap(), written[9..=15].to_vec(), "{store}");
    });
}

#[test]
fn truncate_reclaims_only_whole_sealed_pieces_past_the_gates() {
    on_both(|store, volume| {
        let options = LogOptions {
            max_piece_bytes: 2 * BLOCK_SIZE as u64,
            reclaim_min_age: Duration::ZERO,
            reclaim_min_gap: 0,
            ..quiet()
        };
        let log = volume.open_log(&LogFence::default(), "a/", options.clone()).unwrap();
        let mut written = Vec::new();
        for i in 0..30 {
            let bytes = payload(i);
            written.push((log.append_pieces(&[&bytes]).unwrap(), bytes));
            log.commit().unwrap();
        }
        let before = volume.store().list("a/").unwrap().len();
        let mark = written[25].0;
        log.truncate_before(mark).unwrap();
        // Truncation is lazy: space comes back as later pieces start.
        assert_eq!(volume.store().list("a/").unwrap().len(), before, "{store}");
        for i in 30..40 {
            let bytes = payload(i);
            written.push((log.append_pieces(&[&bytes]).unwrap(), bytes));
            log.commit().unwrap();
        }
        let after = volume.store().list("a/").unwrap().len();
        assert!(after < before, "{store}: whole pieces behind the mark were deleted ({before} -> {after})");
        assert_eq!(log.stats().first_live_offset, mark, "{store}");
        // Everything from the mark on is still there.
        let tail: Vec<_> = written.iter().filter(|(id, _)| *id >= mark).cloned().collect();
        assert_eq!(log.records(mark, u64::MAX).unwrap(), tail, "{store}");

        // With the default gates (a day, 10 GiB) nothing would have gone.
        let kept = volume.open_log(&LogFence::default(), "b/", LogOptions { max_piece_bytes: 2 * BLOCK_SIZE as u64, ..quiet() }).unwrap();
        let mut last = 0;
        for i in 0..30 {
            last = kept.append_pieces(&[&payload(i)]).unwrap();
            kept.commit().unwrap();
        }
        let count = volume.store().list("b/").unwrap().len();
        kept.truncate_before(last).unwrap();
        for i in 0..10 {
            kept.append_pieces(&[&payload(i)]).unwrap();
            kept.commit().unwrap();
        }
        assert!(volume.store().list("b/").unwrap().len() > count, "{store}: the gates kept every piece");
    });
}

#[test]
fn a_stale_fence_stops_the_writer_at_its_next_metadata_step() {
    on_both(|store, volume| {
        volume.set_fence(&LogFence::default(), "shard-fence", b"owner-1").unwrap();
        let mine = LogFence { name: "shard-fence".into(), data: b"owner-1".to_vec() };
        let options = LogOptions { max_piece_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
        let log = volume.open_log(&mine, "a/", options).unwrap();
        log.append_durable(b"before").unwrap();
        // A new owner takes the fence.
        volume.set_fence(&mine, "shard-fence", b"owner-2").unwrap();
        // The next roll seals and installs under the fence and is refused; the log goes stale.
        let mut failed = None;
        for i in 0..20 {
            if let Err(error) = log.append_pieces(&[&payload(i)]).and_then(|_| log.commit()) {
                failed = Some(error);
                break;
            }
        }
        assert!(matches!(failed, Some(LogError::Fenced { .. })), "{store}: {failed:?}");
        assert_eq!(log.commit(), Err(LogError::Stale), "{store}");
        assert_eq!(log.append_pieces(&[b"x"]), Err(LogError::Stale), "{store}");
        // And the old owner cannot open the log any more.
        assert!(volume.open_log(&mine, "a/", quiet()).is_err(), "{store}");
    });
}

#[test]
fn a_fence_is_taken_only_from_the_bytes_it_holds() {
    on_both(|store, volume| {
        volume.set_fence(&LogFence::default(), "f", b"one").unwrap();
        let wrong = LogFence { name: "f".into(), data: b"other".to_vec() };
        assert!(matches!(volume.set_fence(&wrong, "f", b"two"), Err(LogError::Fenced { .. })), "{store}");
        let right = LogFence { name: "f".into(), data: b"one".to_vec() };
        volume.set_fence(&right, "f", b"two").unwrap();
        assert_eq!(volume.get_fence("f").unwrap(), Some(b"two".to_vec()), "{store}");
    });
}

#[test]
fn a_read_only_follower_reads_what_the_writer_made_durable() {
    on_both(|store, volume| {
        let writer = volume.open_log(&LogFence::default(), "a/", quiet()).unwrap();
        let mut written = write(writer.as_ref(), 4);
        let follower = volume
            .open_log(&LogFence::default(), "a/", LogOptions { read_only: true, ..quiet() })
            .unwrap();
        assert_eq!(follower.records(0, u64::MAX).unwrap(), written, "{store}");
        assert_eq!(follower.append_pieces(&[b"no"]), Err(LogError::ReadOnly), "{store}");
        written.extend(write(writer.as_ref(), 3));
        follower.import_tail(&writer.export_tail()).unwrap();
        assert_eq!(follower.records(0, u64::MAX).unwrap(), written, "{store}");
    });
}

#[test]
fn the_flush_loop_makes_uncommitted_records_durable() {
    on_both(|store, volume| {
        let options = LogOptions { flush_interval: Some(Duration::from_millis(2)), ..LogOptions::default() };
        let log = volume.open_log(&LogFence::default(), "a/", options).unwrap();
        let id = log.append_pieces(&[b"no commit"]).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while log.stats().durable_length == 0 {
            assert!(std::time::Instant::now() < deadline, "{store}: the loop never flushed");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(log.records(0, u64::MAX).unwrap(), vec![(id, b"no commit".to_vec())], "{store}");
    });
}

#[test]
fn deleting_a_log_removes_every_piece() {
    on_both(|store, volume| {
        let options = LogOptions { max_piece_bytes: 2 * BLOCK_SIZE as u64, ..quiet() };
        let log = volume.open_log(&LogFence::default(), "a/", options).unwrap();
        for i in 0..10 {
            log.append_durable(&payload(i)).unwrap();
        }
        log.close().unwrap();
        assert!(!volume.store().list("a/").unwrap().is_empty(), "{store}");
        volume.delete_log(&LogFence::default(), "a/").unwrap();
        assert!(volume.store().list("a/").unwrap().is_empty(), "{store}");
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
fn with_an_endpoint_configured_a_shard_resolves_to_matrixobject() {
    assert_eq!(resolve(&[("TS_MATRIXOBJECT_ENDPOINT", "10.0.0.1:9000")]).unwrap(), "matrixobject://10.0.0.1:9000");
    assert_eq!(
        resolve(&[("TS_SHARED_STORE_URI", "matrixobject://gw:80/b"), ("TS_MATRIXOBJECT_ENDPOINT", "x:1")]).unwrap(),
        "matrixobject://gw:80/b"
    );
}

#[test]
fn an_explicit_root_wins_so_a_timed_run_can_pin_local_files() {
    assert_eq!(
        resolve(&[("TS_LOG_ROOT", "file:///runs/a"), ("TS_MATRIXOBJECT_ENDPOINT", "x:1")]).unwrap(),
        "file:///runs/a"
    );
    assert!(resolve(&[("TS_LOG_ROOT", "ftp://nope")]).is_err());
}

#[test]
fn raft_forces_local_file_logs_under_the_data_dir() {
    assert_eq!(
        resolve(&[("TS_STORAGE_BACKEND", "raft"), ("TS_MATRIXOBJECT_ENDPOINT", "x:1")]).unwrap(),
        "file:///data/local-streams"
    );
}

#[test]
fn with_nothing_configured_the_error_names_the_opt_out() {
    let error = resolve(&[]).unwrap_err().to_string();
    assert!(error.contains("TS_LOG_ROOT=file://"), "{error}");
}

#[test]
fn the_test_default_store_is_matrixobject() {
    if std::env::var("TS_TEST_STORE").is_ok() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let volume = test_volume(dir.path());
    let log = volume.open_log(&LogFence::default(), "a/", quiet()).unwrap();
    log.append_durable(b"x").unwrap();
    assert!(std::fs::read_dir(dir.path()).unwrap().next().is_none(), "nothing was written to local files");
    assert!(!volume.store().list("a/").unwrap().is_empty());
}
