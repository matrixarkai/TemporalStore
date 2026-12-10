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
            object_id: index as u64 + 1, element_name: None, bytes: vec![index as u8; 128],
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
