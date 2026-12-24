// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

struct OnePiece;
impl OnePiece {
    fn begin() -> Self {
        set_wal_segment_bytes_for_test(Some(64 << 20));
        Self
    }
}
impl Drop for OnePiece {
    fn drop(&mut self) { set_wal_segment_bytes_for_test(None); }
}

fn seed(store: &LocalWriteAheadLogStore, shard: ShardId, count: usize) -> Vec<u64> {
    let ids = (0..count).map(|index| {
        store.append_batch_as_one_record_at(shard, Vec::new(), vec![StagedBlock {
            object_id: index as u64 + 1, element_name: None, bytes: vec![index as u8; 128].into(),
        }], false).unwrap().1
    }).collect();
    store.flush(shard).unwrap();
    ids
}

#[test]
fn ordered_frame_visit_reuses_one_open_extent_and_keeps_exact_bytes_and_ends() {
    let _one_piece = OnePiece::begin();
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    let ids = seed(&store, 1, 1024);
    let expected: Vec<_> = store.read_frames_with_ends(1, &ids).unwrap()
        .into_iter().map(Option::unwrap).collect();
    let lease = store.try_retain_unprotected_read_sequence(1, 1).unwrap();
    let before = frame_layout_captures_for_test();
    let mut seen = Vec::new();
    assert!(store.visit_frames_with_ends(1, &ids, &lease, |_, bytes, end| {
        seen.push((bytes, end));
        Ok::<_, ()>(())
    }).unwrap());
    assert_eq!(frame_layout_captures_for_test() - before, 1);
    assert_eq!(seen, expected);
}

#[test]
fn ordered_frame_visit_refuses_foreign_shard_and_unordered_inputs_and_reports_missing_frames() {
    let _one_piece = OnePiece::begin();
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    let ids = seed(&store, 1, 4);
    seed(&store, 2, 1);
    let lease = store.try_retain_unprotected_read_sequence(1, 1).unwrap();
    let wrong_shard = store.try_retain_unprotected_read_sequence(2, 1).unwrap();
    let foreign_root = tempfile::tempdir().unwrap();
    let foreign = LocalWriteAheadLogStore::new(foreign_root.path());
    seed(&foreign, 1, 1);
    let wrong_store = foreign.try_retain_unprotected_read_sequence(1, 1).unwrap();
    let unordered = [ids[1], ids[0]];
    let duplicate = [ids[0], ids[0]];
    for (request, guard) in [(&ids[..], &wrong_shard), (&ids[..], &wrong_store),
        (&unordered[..], &lease), (&duplicate[..], &lease)] {
        let before = frame_layout_captures_for_test();
        let error = store.visit_frames_with_ends(1, request, guard, |_, _, _| -> Result<(), ()> {
            panic!("refused source reached frame callback");
        }).unwrap_err();
        assert!(matches!(error, FrameVisitError::Read(WriteAheadLogError::Io(error))
            if error.kind() == std::io::ErrorKind::InvalidInput));
        assert_eq!(frame_layout_captures_for_test(), before);
    }
    let mut visits = 0;
    assert!(!store.visit_frames_with_ends(1, &[ids[0], u64::MAX], &lease, |_, _, _| {
        visits += 1;
        Ok::<_, ()>(())
    }).unwrap());
    assert_eq!(visits, 1);
}

#[test]
fn ordered_frame_visit_preserves_callback_errors_without_reading_the_remaining_payloads() {
    let _one_piece = OnePiece::begin();
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    let ids = seed(&store, 1, 1024);
    let lease = store.try_retain_unprotected_read_sequence(1, 1).unwrap();
    let before = store.stats_without_rescan(1).reads;
    let mut visits = 0;
    let error = store.visit_frames_with_ends(1, &ids, &lease, |_, _, _| {
        visits += 1;
        if visits == 257 { Err("frame visitor refusal") } else { Ok(()) }
    }).unwrap_err();
    assert!(matches!(error, FrameVisitError::Visitor("frame visitor refusal")));
    assert_eq!(visits, 257);
    assert_eq!(store.stats_without_rescan(1).reads - before, 257);
}

#[test]
fn ordered_frame_visit_keeps_its_original_descriptor_while_the_writer_rolls() {
    let _one_piece = OnePiece::begin();
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    let ids = seed(&store, 1, 1024);
    let expected = store.read_frames_with_ends(1, &ids).unwrap();
    let lease = store.try_retain_unprotected_read_sequence(1, 1).unwrap();
    let before = frame_layout_captures_for_test();
    let mut peer = None;
    let mut peer_finished_before_resume = false;
    let mut seen = Vec::new();
    let result = store.visit_frames_with_ends(1, &ids, &lease, |_, bytes, end| {
        seen.push(Some((bytes, end)));
        if seen.len() == 257 {
            let copy = store.clone();
            let root_path = root.path().to_path_buf();
            let (send, receive) = std::sync::mpsc::channel();
            peer = Some(std::thread::spawn(move || {
                struct Reset;
                impl Drop for Reset {
                    fn drop(&mut self) { set_wal_segment_bytes_for_test(None); }
                }
                let _reset = Reset;
                set_wal_segment_bytes_for_test(Some(1));
                let value = seed(&copy, 1, 1);
                send.send((value, wal_segment_paths(&root_path, 1).len())).unwrap();
            }));
            peer_finished_before_resume = match receive.recv_timeout(std::time::Duration::from_secs(3)) {
                Ok((value, pieces)) => value.len() == 1 && pieces >= 2,
                Err(_) => false,
            };
            if !peer_finished_before_resume { return Err("writer waited for frame visitor"); }
        }
        Ok(())
    });
    if let Some(peer) = peer { peer.join().unwrap(); }
    assert!(result.unwrap());
    assert!(peer_finished_before_resume);
    assert_eq!(frame_layout_captures_for_test() - before, 1);
    assert_eq!(seen, expected);
    assert!(wal_segment_paths(root.path(), 1).len() >= 2, "the control must really roll");
}

struct SmallPieces;
impl SmallPieces {
    fn begin() -> Self {
        set_wal_segment_bytes_for_test(Some(1));
        Self
    }
}
impl Drop for SmallPieces {
    fn drop(&mut self) { set_wal_segment_bytes_for_test(None); }
}

#[test]
fn ordered_frame_visit_reads_only_selected_piece_headers_across_bounded_holds() {
    let _pieces = SmallPieces::begin();
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    let all = seed(&store, 1, 384);
    let ids = &all[128..256];
    let expected: Vec<_> = store.read_frames_with_ends(1, ids).unwrap()
        .into_iter().map(Option::unwrap).collect();
    let lease = store.try_retain_unprotected_read_sequence(1, 1).unwrap();
    let headers_before = WAL_SEGMENT_HEADER_READS.with(std::cell::Cell::get);
    let listings_before = WAL_SEGMENT_LISTINGS.with(std::cell::Cell::get);
    let holds_before = frame_layout_captures_for_test();
    let mut seen = Vec::new();
    assert!(store.visit_frames_with_ends(1, ids, &lease, |_, bytes, end| {
        seen.push((bytes, end));
        Ok::<_, ()>(())
    }).unwrap());
    assert_eq!(seen, expected);
    assert_eq!(WAL_SEGMENT_HEADER_READS.with(std::cell::Cell::get) - headers_before, ids.len() as u64);
    assert_eq!(WAL_SEGMENT_LISTINGS.with(std::cell::Cell::get) - listings_before, 1);
    assert_eq!(frame_layout_captures_for_test() - holds_before, 2);
}

#[test]
fn ordered_frame_visit_does_not_open_an_unselected_piece_header() {
    let _pieces = SmallPieces::begin();
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    let all = seed(&store, 1, 8);
    let ids = &all[4..];
    let expected: Vec<_> = store.read_frames_with_ends(1, ids).unwrap()
        .into_iter().map(Option::unwrap).collect();
    let unrelated = locate_log_id(root.path(), 1, all[0]).unwrap().unwrap().0;
    assert!(unrelated.is_file());
    {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new().write(true).open(&unrelated).unwrap();
        file.write_all(b"#tsb1 invalid\n").unwrap();
        file.sync_all().unwrap();
    }
    assert!(read_wal_base(&unrelated).is_err());
    let lease = store.try_retain_unprotected_read_sequence(1, 1).unwrap();
    let mut seen = Vec::new();
    assert!(store.visit_frames_with_ends(1, ids, &lease, |_, bytes, end| {
        seen.push((bytes, end));
        Ok::<_, ()>(())
    }).unwrap());
    assert_eq!(seen, expected);
}

#[test]
fn ordered_frame_visit_falls_back_for_a_legacy_piece_name_with_its_original_header() {
    let _pieces = SmallPieces::begin();
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    let all = seed(&store, 1, 2);
    assert_eq!(wal_segment_paths(root.path(), 1).len(), 2);
    let ids = [all[0]];
    let expected = store.read_frames_with_ends(1, &ids).unwrap();
    let old_path = locate_log_id(root.path(), 1, ids[0]).unwrap().unwrap().0;
    let alias = sealed_wal_path(root.path(), 1, u64::MAX - 1);
    assert!(old_path.is_file() && old_path != write_ahead_log_path(root.path(), 1) && !alias.exists());
    std::fs::rename(&old_path, &alias).unwrap();
    let lease = store.try_retain_unprotected_read_sequence(1, 1).unwrap();
    let mut seen = Vec::new();
    assert!(store.visit_frames_with_ends(1, &ids, &lease, |_, bytes, end| {
        seen.push(Some((bytes, end)));
        Ok::<_, ()>(())
    }).unwrap());
    assert_eq!(seen, expected);
}

#[test]
fn ordered_frame_visit_keeps_later_piece_identity_when_an_earlier_file_has_padding() {
    let _pieces = SmallPieces::begin();
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    let ids = seed(&store, 1, 4);
    let first = locate_log_id(root.path(), 1, ids[0]).unwrap().unwrap().0;
    let file = std::fs::OpenOptions::new().write(true).open(first).unwrap();
    file.set_len(file.metadata().unwrap().len() + 65536).unwrap();
    file.sync_all().unwrap();
    let expected = store.read_frames_with_ends(1, &ids).unwrap();
    let lease = store.try_retain_unprotected_read_sequence(1, 1).unwrap();
    let mut seen = Vec::new();
    assert!(store.visit_frames_with_ends(1, &ids, &lease, |_, bytes, end| {
        seen.push(Some((bytes, end)));
        Ok::<_, ()>(())
    }).unwrap());
    assert_eq!(seen, expected);
}

#[test]
fn ordered_frame_visit_keeps_the_established_cold_observer_layout_reader() {
    let _pieces = SmallPieces::begin();
    let root = tempfile::tempdir().unwrap();
    let writer = LocalWriteAheadLogStore::new(root.path());
    let all = seed(&writer, 1, 4);
    assert_eq!(wal_segment_paths(root.path(), 1).len(), 4);
    let ids = [all[2]];
    let expected = writer.read_frames_with_ends(1, &ids).unwrap();
    let observer = LocalWriteAheadLogStore::new(root.path());
    assert!(!observer.shard_writer(1).lock_inner_raw().append_lock_by_shard.contains_key(&1));
    let lease = observer.try_retain_unprotected_read_sequence(1, 1).unwrap();
    let before = WAL_SEGMENT_HEADER_READS.with(std::cell::Cell::get);
    let mut seen = Vec::new();
    assert!(observer.visit_frames_with_ends(1, &ids, &lease, |_, bytes, end| {
        seen.push(Some((bytes, end)));
        Ok::<_, ()>(())
    }).unwrap());
    assert!(WAL_SEGMENT_HEADER_READS.with(std::cell::Cell::get) - before > ids.len() as u64);
    assert_eq!(seen, expected);
}

#[test]
fn adjacent_frame_reads_reuse_one_block_buffer_for_actual_file_reads() {
    let _piece = OnePiece::begin();
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    let ids = seed(&store, 1, 1024);
    let expected: Vec<_> = store.read_frames_with_ends(1, &ids).unwrap()
        .into_iter().map(Option::unwrap).collect();
    let lease = store.try_retain_unprotected_read_sequence(1, 1).unwrap();
    take_frame_payload_reads_for_test();
    let mut seen = Vec::new();
    assert!(store.visit_frames_with_ends(1, &ids, &lease, |_, bytes, end| {
        seen.push((bytes, end));
        Ok::<_, ()>(())
    }).unwrap());
    let (calls, bytes, _) = take_frame_payload_reads_for_test();
    assert_eq!(seen, expected);
    assert!(calls > 0 && calls <= 8, "backend reads={calls} for {} frames", ids.len());
    let extent = expected.last().unwrap().1.log_id() - ids[0];
    assert!(bytes > 0 && bytes <= extent + WAL_BLOCK_BYTES);
}

#[test]
fn nearby_sparse_frames_reuse_already_prefetched_bytes() {
    let _piece = OnePiece::begin();
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    let all = seed(&store, 1, 8);
    let ids = [all[0], all[2], all[4], all[6]];
    let expected: Vec<_> = store.read_frames_with_ends(1, &ids).unwrap()
        .into_iter().map(Option::unwrap).collect();
    assert!(expected.windows(2).zip(&ids[1..]).all(|(pair, next)| pair[0].1.log_id() < *next));
    let extent = expected.last().unwrap().1.log_id() - ids[0];
    assert!(extent <= WAL_BLOCK_BYTES, "the selected frames must fit in one read");
    let lease = store.try_retain_unprotected_read_sequence(1, 1).unwrap();
    take_frame_payload_reads_for_test();
    let mut seen = Vec::new();
    assert!(store.visit_frames_with_ends(1, &ids, &lease, |id, bytes, end| {
        assert_eq!(id, ids[seen.len()]);
        seen.push((bytes, end));
        Ok::<_, ()>(())
    }).unwrap());
    let (calls, bytes, _) = take_frame_payload_reads_for_test();
    assert_eq!(seen, expected);
    assert_eq!(calls, 1, "do not fetch the same captured block again after a short gap");
    assert!(bytes >= extent && bytes <= WAL_BLOCK_BYTES);
}

#[test]
fn sparse_frame_reads_seek_without_scanning_the_gaps() {
    let _piece = OnePiece::begin();
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    let all: Vec<_> = (0..512u64).map(|index| {
        let mut state = index + 1;
        let bytes: Vec<_> = (0..2048).map(|_| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 32) as u8
        }).collect();
        store.append_batch_as_one_record_at(1, Vec::new(), vec![StagedBlock {
            object_id: index + 1, element_name: None, bytes: bytes.into(),
        }], false).unwrap().1
    }).collect();
    store.flush(1).unwrap();
    let ids = [all[0], all[256], all[511]];
    let expected: Vec<_> = store.read_frames_with_ends(1, &ids).unwrap()
        .into_iter().map(Option::unwrap).collect();
    assert!(expected.last().unwrap().1.log_id() - ids[0] > 4 * WAL_BLOCK_BYTES);
    let lease = store.try_retain_unprotected_read_sequence(1, 1).unwrap();
    take_frame_payload_reads_for_test();
    let mut seen = Vec::new();
    assert!(store.visit_frames_with_ends(1, &ids, &lease, |_, bytes, end| {
        seen.push((bytes, end));
        Ok::<_, ()>(())
    }).unwrap());
    let (calls, bytes, _) = take_frame_payload_reads_for_test();
    assert_eq!(seen, expected);
    assert!(calls > 0 && calls <= 6);
    assert!(bytes > 0 && bytes <= ids.len() as u64 * WAL_BLOCK_BYTES);
}

#[test]
fn buffered_prefetch_stays_inside_the_captured_extent_while_the_writer_grows_it() {
    let _piece = OnePiece::begin();
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    let ids = seed(&store, 1, 1024);
    let expected: Vec<_> = store.read_frames_with_ends(1, &ids).unwrap()
        .into_iter().map(Option::unwrap).collect();
    let (path, physical) = locate_log_id(root.path(), 1, *ids.last().unwrap()).unwrap().unwrap();
    let captured_end = physical + (expected.last().unwrap().1.log_id() - ids[ids.len() - 1]);
    {
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(captured_end).unwrap();
        file.sync_all().unwrap();
    }
    let lease = store.try_retain_unprotected_read_sequence(1, 1).unwrap();
    take_frame_payload_reads_for_test();
    let mut peer = None;
    let mut progressed = false;
    let mut seen = Vec::new();
    let result = store.visit_frames_with_ends(1, &ids, &lease, |_, bytes, end| {
        seen.push((bytes, end));
        if seen.len() == 1 {
            let copy = store.clone();
            let path = path.clone();
            let (send, receive) = std::sync::mpsc::channel();
            peer = Some(std::thread::spawn(move || {
                let _piece = OnePiece::begin();
                seed(&copy, 1, 1);
                send.send(std::fs::metadata(path).unwrap().len()).unwrap();
            }));
            progressed = receive.recv_timeout(std::time::Duration::from_secs(3))
                .is_ok_and(|length| length > captured_end);
            if !progressed { return Err("writer did not extend the file while its reader was active"); }
        }
        Ok(())
    });
    if let Some(peer) = peer { peer.join().unwrap(); }
    assert!(result.unwrap());
    assert!(progressed);
    let (calls, bytes, end) = take_frame_payload_reads_for_test();
    assert!(calls > 0 && bytes > 0 && end <= captured_end,
        "prefetch reached {end} past captured physical end {captured_end}");
    assert_eq!(seen, expected);
}

#[test]
fn a_truncated_captured_file_is_not_a_successful_buffered_visit() {
    let _piece = OnePiece::begin();
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    let ids = seed(&store, 1, 4);
    let (path, _) = locate_log_id(root.path(), 1, ids[0]).unwrap().unwrap();
    AFTER_LOG_FRAMES_OPENED.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
        std::fs::OpenOptions::new().write(true).open(path).unwrap().set_len(0).unwrap();
    })));
    let lease = store.try_retain_unprotected_read_sequence(1, 1).unwrap();
    let mut calls = 0;
    assert!(!store.visit_frames_with_ends(1, &ids, &lease, |_, _, _| {
        calls += 1;
        Ok::<_, ()>(())
    }).unwrap());
    assert_eq!(calls, 0);
}
