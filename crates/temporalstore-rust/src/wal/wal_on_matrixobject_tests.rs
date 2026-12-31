// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The write-ahead log on MatrixObject: every record one owner appended, a new owner reads back.
//!
//! The log runs unchanged over a root served from a MatrixObject cluster in this process: it
//! appends, seals pieces, reopens and drops whole sealed pieces, and nothing is written under the
//! root on disk.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use temporalstore_snapshot::object_store::ObjectStore;

use super::*;

const SHARD: ShardId = 5;
const KEYS: usize = 100;
const PREFIX: &str = "wal/";

struct Served {
    root: PathBuf,
    _dir: tempfile::TempDir,
}

impl Served {
    fn new(store: &Arc<dyn ObjectStore>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("wal");
        serve_wal_from_object_store(&root, Arc::clone(store), PREFIX).unwrap();
        Self { root, _dir: dir }
    }

    /// A new owner: the root is served again from what the store holds.
    fn reopen(&self, store: &Arc<dyn ObjectStore>) {
        stop_serving_wal(&self.root);
        serve_wal_from_object_store(&self.root, Arc::clone(store), PREFIX).unwrap();
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        stop_serving_wal(&self.root);
        set_wal_segment_bytes_for_test(None);
    }
}

fn key(index: usize) -> String {
    format!("key-{index:03}")
}

fn append(wal: &LocalWriteAheadLogStore, index: usize) -> u64 {
    wal.append_with_sync(SHARD, Command::StringSet { key: key(index), value: vec![b'v'; 256] }, true)
        .unwrap()
        .sequence
}

/// Every record the log replays after `after`, as (sequence, key), in log order.
fn replayed_from(wal: &LocalWriteAheadLogStore, after: u64) -> Vec<(u64, String)> {
    let mut from = wal.replay_start_after_sequence(SHARD, after).unwrap();
    let mut verify_tail = true;
    let mut records = Vec::new();
    loop {
        let (window, more, next) = wal.scan_decoded_window(SHARD, from, 1 << 20, verify_tail).unwrap();
        verify_tail = false;
        for (_, record) in window {
            match record.command {
                Some(Command::StringSet { key, .. }) => records.push((record.sequence, key)),
                other => panic!("record {} is not a string set: {other:?}", record.sequence),
            }
        }
        if !more {
            break;
        }
        from = next;
    }
    records
}

/// The log's pieces as the served root lists them, sealed and active.
fn pieces(root: &Path) -> usize {
    wal_segment_paths(root, SHARD).into_iter().filter(|path| crate::served_storage::exists(path)).count()
}

#[test]
fn every_record_on_matrixobject_reads_back_after_a_new_owner_reopens_the_log() {
    let store = crate::served_storage::tests::matrixobject();
    let served = Served::new(&store);
    let root = served.root.clone();
    // Small pieces, so the hundred records seal several of them.
    set_wal_segment_bytes_for_test(Some(1024));

    let mut written = Vec::new();
    {
        let wal = LocalWriteAheadLogStore::new(&root);
        for index in 0..KEYS {
            written.push((append(&wal, index), key(index)));
        }
    }
    let sealed = pieces(&root);
    assert!(sealed >= 4, "the fixture sealed too few pieces to test anything: {sealed}");
    let sequences: Vec<u64> = written.iter().map(|(sequence, _)| *sequence).collect();
    assert!(sequences.windows(2).all(|pair| pair[0] < pair[1]), "sequences did not ascend: {sequences:?}");

    served.reopen(&store);
    let wal = LocalWriteAheadLogStore::new(&root);
    assert_eq!(replayed_from(&wal, 0), written, "a new owner did not read back every record in order");

    // Drop the whole sealed pieces below the middle record, then reopen again.
    let last = written.last().unwrap().0;
    let retain = written[KEYS / 2].0;
    let anchor = DurableIndexAnchor::proven_durable_through(SHARD, last);
    let mut dropped = 0;
    loop {
        let report = wal.gc_whole_sealed_pieces_before_sequence(SHARD, retain, &anchor).unwrap();
        if report.dropped_segments == 0 {
            break;
        }
        dropped += report.dropped_segments;
    }
    assert!(dropped > 0, "no sealed piece was dropped below sequence {retain}");
    assert_eq!(pieces(&root), sealed - dropped, "the listing does not match what the passes dropped");
    drop(wal);

    served.reopen(&store);
    let wal = LocalWriteAheadLogStore::new(&root);
    let kept = replayed_from(&wal, retain - 1);
    let first_kept = kept.first().map(|(sequence, _)| *sequence).expect("records survive the trim");
    let from = written.iter().position(|(sequence, _)| *sequence == first_kept).expect("a kept record was written");
    assert!(first_kept <= retain, "a record at or above {retain} was dropped: replay starts at {first_kept}");
    assert!(from > 0, "the trim kept the first record, so it dropped nothing");
    assert_eq!(kept, written[from..], "the records kept after the trim are not exactly the written tail");

    // The log keeps appending where it left off.
    let next = append(&wal, KEYS);
    assert!(next > last, "a reopened log restarted its sequence: {next} <= {last}");
    drop(wal);

    assert!(!root.exists(), "the log wrote under its root on local disk");
}

#[test]
fn a_second_owner_seals_the_log_so_the_first_cannot_add_to_it() {
    let store = crate::served_storage::tests::matrixobject();
    let first = Served::new(&store);
    let wal = LocalWriteAheadLogStore::new(&first.root);
    let mut expected: Vec<(u64, String)> = (0..10).map(|index| (append(&wal, index), key(index))).collect();

    // Another owner serves the same prefix under its own root while the first still holds its log.
    let second_dir = tempfile::tempdir().unwrap();
    let second_root = second_dir.path().join("wal");
    serve_wal_from_object_store(&second_root, Arc::clone(&store), PREFIX).unwrap();
    let taken = LocalWriteAheadLogStore::new(&second_root);
    for index in 10..15 {
        expected.push((append(&taken, index), key(index)));
    }

    let stale = wal.append_with_sync(SHARD, Command::StringSet { key: "stale".to_string(), value: vec![b'v'; 256] }, true);
    drop(taken);
    drop(wal);
    stop_serving_wal(&second_root);

    // A third owner reads exactly what the first wrote before the takeover and what the second wrote.
    first.reopen(&store);
    let last = LocalWriteAheadLogStore::new(&first.root);
    let replayed = replayed_from(&last, 0);
    assert!(
        stale.is_err() || !replayed.iter().any(|(_, key)| key == "stale"),
        "the first owner's append after the takeover landed in a piece the directory names"
    );
    assert_eq!(replayed, expected, "a third owner did not read exactly the records both owners kept");
}

#[test]
fn projected_matrixobject_frame_reads_bound_speculation_and_keep_exact_ends() {
    let store = crate::served_storage::tests::matrixobject();
    let served = Served::new(&store);
    set_wal_segment_bytes_for_test(Some(64 << 20));
    let wal = LocalWriteAheadLogStore::new(&served.root);
    let mut ids = Vec::new();
    for index in 0..32 {
        let len = if index == 15 { 2 * WAL_BLOCK_BYTES as usize + 17 } else { 128 };
        let block = StagedBlock {
            object_id: index + 1,
            element_name: None,
            bytes: vec![index as u8; len],
        };
        ids.push(wal.append_batch_as_one_record_at(SHARD, Vec::new(), vec![block], false).unwrap().1);
    }
    wal.flush(SHARD).unwrap();
    let lease = wal.try_retain_unprotected_read_sequence(SHARD, 1).unwrap();
    for selected in [vec![0, 30], vec![14, 15, 16]] {
        let requested: Vec<_> = selected.iter().map(|&i| ids[i]).collect();
        let expected = wal.read_frames_with_ends(SHARD, &requested).unwrap();
        let mut count = 0;
        let requested_bytes = || crate::served_storage::REQUESTED_RANGE_BYTES.with(|bytes| bytes.replace(0));
        requested_bytes();
        take_frame_payload_reads_for_test();
        assert!(wal.visit_dump_frame_inputs(SHARD, &requested, &lease, true, |id, frame, end| {
            let index = selected[count];
            assert_eq!(id, ids[index]);
            assert_eq!(end, expected[count].as_ref().unwrap().1);
            let record = frame.decode().unwrap().record;
            assert_eq!(record.sequence, index as u64 + 1);
            assert_eq!(record.staged_blocks.len(), 1);
            assert_eq!(record.staged_blocks[0].object_id, index as u64 + 1);
            count += 1;
            Ok::<_, ()>(Vec::new())
        }).unwrap());
        assert_eq!(count, requested.len());
        let (calls, bytes, _) = take_frame_payload_reads_for_test();
        assert!(calls > 0);
        if selected.len() == 2 {
            let backend = requested_bytes();
            assert!((1..=1024).contains(&backend), "requested {backend} bytes from storage");
            assert!(bytes <= 1024, "two small records fetched {bytes} bytes");
        }
    }
}
