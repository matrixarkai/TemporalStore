// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

struct Served(PathBuf);
impl Drop for Served {
    fn drop(&mut self) { crate::served_storage::stop_serving_root(&self.0); }
}

fn check_tail(served: bool, padding: usize) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("wal");
    let store = served.then(crate::served_storage::tests::matrixobject);
    let _served = store.as_ref().map(|store| {
        crate::served_storage::serve_root_from_object_store(&root, Arc::clone(store), "footer/").unwrap();
        Served(root.clone())
    });
    crate::served_storage::create_dir_all(&root).unwrap();
    let path = root.join("piece.bin");
    let at = block_data_end(0);
    let before = vec![0x5a; at as usize - padding];
    let mut file = crate::served_storage::open_append(&path).unwrap();
    file.write_all(&before).unwrap();
    drop(file);
    let slot = encode_block_footer(0, before.len() as u32, 64, 7, 0);
    let mut file = crate::served_storage::open_write(&path).unwrap();
    let requests = crate::served_storage::served_storage_root_counters(&root)
        .map(|counters| counters.append_requests);
    append_block_tail_footer(&mut file, at, &slot).unwrap();
    file.sync_all().unwrap();
    drop(file);
    if let Some(requests) = requests {
        assert_eq!(crate::served_storage::served_storage_root_counters(&root).unwrap()
            .append_requests - requests, 1);
    }
    let bytes = crate::served_storage::read(&path).unwrap();
    assert_eq!(bytes.len() as u64, WAL_BLOCK_BYTES);
    assert_eq!(&bytes[..before.len()], before);
    assert!(bytes[before.len()..at as usize].iter().all(|byte| *byte == 0));
    assert_eq!(&bytes[at as usize..], slot);
    assert_eq!(decode_block_footer(&bytes[at as usize..]).unwrap().last_record_sequence, 7);
    if let Some(store) = store {
        crate::served_storage::stop_serving_root(&root);
        crate::served_storage::serve_root_from_object_store(&root, store, "footer/").unwrap();
        assert_eq!(crate::served_storage::read(&path).unwrap(), bytes);
    }
}

#[test]
fn append_only_footer_keeps_the_short_zero_tail() { check_tail(true, 8); }

#[test]
fn append_only_footer_accepts_the_maximum_short_tail() {
    check_tail(true, packed_frames::HEADER_BYTES);
}

#[test]
fn append_only_footer_accepts_an_exact_data_boundary() { check_tail(true, 0); }

#[test]
fn local_footer_has_the_same_zero_tail() { check_tail(false, 8); }

#[test]
fn append_only_footer_keeps_a_delimited_frame_remainder() { check_tail(true, 4097); }

#[test]
fn local_footer_keeps_a_delimited_frame_remainder() { check_tail(false, 4097); }

#[test]
fn invalid_footer_positions_do_not_mutate_the_append_only_file() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("wal");
    let store = crate::served_storage::tests::matrixobject();
    crate::served_storage::serve_root_from_object_store(&root, store, "footer/").unwrap();
    let _served = Served(root.clone());
    crate::served_storage::create_dir_all(&root).unwrap();
    let path = root.join("piece.bin");
    let mut file = crate::served_storage::open_append(&path).unwrap();
    file.write_all(b"unchanged").unwrap();
    drop(file);
    for at in [8, 10 + WAL_BLOCK_BYTES - WAL_BLOCK_FOOTER_BYTES] {
        let mut file = crate::served_storage::open_write(&path).unwrap();
        assert!(matches!(append_block_tail_footer(&mut file, at, b"footer"),
            Err(WriteAheadLogError::Corruption(_))));
        assert_eq!(crate::served_storage::read(&path).unwrap(), b"unchanged");
    }
}

#[test]
fn served_wal_frames_survive_multiple_pieces_and_owner_reopen() {
    struct Reset;
    impl Drop for Reset { fn drop(&mut self) { set_wal_segment_bytes_for_test(None); } }
    let _reset = Reset;
    set_wal_segment_bytes_for_test(Some(128 * 1024));
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("wal");
    let store = crate::served_storage::tests::matrixobject();
    serve_wal_from_object_store(&root, Arc::clone(&store), "footer/").unwrap();
    let _served = Served(root.clone());
    let wal = LocalWriteAheadLogStore::new(&root);
    let mut expected = Vec::new();
    for index in 0..4353usize {
        let mut z = 0x9e3779b97f4a7c15u64 ^ index as u64;
        let value = (0..64).map(|_| { z ^= z << 13; z ^= z >> 7; z ^= z << 17; z as u8 }).collect();
        let (record, id) = wal.append_with_outcomes(1, Command::StringSet {
            key: format!("primary-record-{index:04}"), value,
        }, false, Vec::new(), Vec::new()).unwrap();
        expected.push((id, record));
    }
    assert!(wal.flush(1).unwrap().synced);
    assert!(wal_segment_paths(&root, 1).len() > 2);
    let verify = |wal: &LocalWriteAheadLogStore| {
        let rows = wal.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert_eq!(rows.len(), expected.len());
        for ((id, bytes), (expected_id, record)) in rows.iter().zip(&expected) {
            assert_eq!(id, expected_id);
            let decoded = decode_wal_line(bytes).unwrap();
            assert_eq!(decoded.sequence, record.sequence);
            assert_eq!(decoded.command, record.command);
            assert_eq!(wal.read_frame_at_log_id(1, *id).unwrap().unwrap(), *bytes);
        }
    };
    verify(&wal);
    drop(wal);
    stop_serving_wal(&root);
    serve_wal_from_object_store(&root, store, "footer/").unwrap();
    let wal = LocalWriteAheadLogStore::new(&root);
    verify(&wal);
    let next = wal.append_with_sync(1, Command::StringSet {
        key: "after-reopen".into(), value: b"durable".to_vec(),
    }, true).unwrap();
    assert_eq!(next.sequence, expected.len() as u64 + 1);
}
