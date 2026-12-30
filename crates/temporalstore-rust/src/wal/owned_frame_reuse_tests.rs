// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use super::super::{decode_owned_dump_wal_frame, encode_wal_payload, StagedBlock,
    WriteAheadLogRecord};
use std::io::Cursor;

fn record(seed: u64) -> WriteAheadLogRecord {
    let mut state = seed;
    let bytes = (0..1 << 20).map(|_| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state as u8
    }).collect();
    WriteAheadLogRecord {
        shard_id: 1, sequence: seed, command: None, metadata: None, outcomes: Vec::new(),
        staged_blocks: vec![StagedBlock { object_id: 42, element_name: None, bytes }],
    }
}

fn physical(record: &WriteAheadLogRecord) -> Vec<u8> {
    let payload = encode_wal_payload(record).unwrap();
    assert!(matches!(payload.first(), Some(&crate::wal_proto::BINARY_PAYLOAD_MARKER)
        | Some(&crate::wal_proto::RAW_PAYLOAD_MARKER)));
    pack(&crate::log_framing::encode_record(&payload), 64, 0, record.sequence)
}

#[test]
fn direct_projection_keeps_exact_carriers_and_refuses_corruption() {
    let source = record(37);
    let raw = physical(&source);
    let (frame, physical_bytes) = read_projected_reusing(&mut Cursor::new(&raw), Vec::new()).unwrap().unwrap();
    assert_eq!(physical_bytes, raw.len() as u64);
    assert_eq!(frame.original_bytes().as_ref(), raw);
    let logical = frame.logical();
    let decoded = super::super::decode_dump_wal_record(logical).unwrap();
    assert_eq!(decoded.sequence, source.sequence);
    assert_eq!(decoded.staged_blocks[0].bytes.as_ref(), source.staged_blocks[0].bytes);
    drop(decoded);
    let spare = frame.into_reusable_buffer();
    assert!(spare.capacity() <= MAX_REUSABLE_RECORD_BYTES);
    assert!(read_projected_reusing(&mut Cursor::new(&raw[..raw.len() - 1]), spare).unwrap().is_none());

    let mut bad_header = raw.clone();
    bad_header[5] ^= 1;
    assert!(read_projected_reusing(&mut Cursor::new(bad_header), Vec::new()).is_err());
    let mut bad_payload = raw;
    bad_payload[HEADER_BYTES + 200] ^= 1;
    let (frame, _) = read_projected_reusing(&mut Cursor::new(bad_payload), Vec::new()).unwrap().unwrap();
    assert!(super::super::decode_dump_wal_record(frame.logical()).is_err());
}

#[test]
fn decoded_owned_frame_reclaims_its_allocation_after_staged_views_are_dropped() {
    let source = record(7);
    let raw = physical(&source);
    let address = raw.as_ptr();
    let expected = raw.clone();
    let frame = decode_owned_dump_wal_frame(raw, true).unwrap();
    assert_eq!(frame.original_bytes().as_ref(), expected);
    assert_eq!(frame.record.staged_blocks[0].bytes.as_ref(), source.staged_blocks[0].bytes);
    let buffer = frame.into_reusable_buffer();
    assert!(buffer.is_empty());
    assert_eq!(buffer.as_ptr(), address);
    assert!(buffer.capacity() >= expected.len() && buffer.capacity() <= MAX_REUSABLE_RECORD_BYTES);
}

#[test]
fn a_live_staged_alias_prevents_mutating_the_old_frame_allocation() {
    let source = record(11);
    let frame = decode_owned_dump_wal_frame(physical(&source), true).unwrap();
    let alias = frame.record.staged_blocks[0].bytes.clone();
    let buffer = frame.into_reusable_buffer();
    assert!(buffer.is_empty());
    assert_eq!(buffer.capacity(), 0);
    assert_eq!(alias.as_ref(), source.staged_blocks[0].bytes);
    let next = read_reusing(&mut Cursor::new(physical(&record(13))), buffer).unwrap().unwrap();
    assert_eq!(alias.as_ref(), source.staged_blocks[0].bytes);
    assert_eq!(decode_owned_dump_wal_frame(next.bytes, true).unwrap().record.sequence, 13);
}

#[test]
fn consecutive_packed_frames_reuse_one_bounded_buffer_without_reusing_content() {
    let a = physical(&record(17));
    let b = physical(&record(19));
    let mut joined = a.clone();
    joined.extend_from_slice(&b);
    let mut reader = std::io::BufReader::with_capacity(WAL_BLOCK_BYTES as usize, Cursor::new(joined));
    let first = read_reusing(&mut reader, Vec::new()).unwrap().unwrap();
    let address = first.bytes.as_ptr();
    assert_eq!(first.bytes, a);
    let buffer = decode_owned_dump_wal_frame(first.bytes, true).unwrap().into_reusable_buffer();
    assert_eq!(buffer.as_ptr(), address);
    let second = read_reusing(&mut reader, buffer).unwrap().unwrap();
    assert_eq!(second.bytes.as_ptr(), address);
    assert_eq!(second.bytes, b);
    assert_eq!(second.physical_bytes, b.len() as u64);
    let frame = decode_owned_dump_wal_frame(second.bytes, true).unwrap();
    assert_eq!(frame.record.sequence, 19);
    let buffer = frame.into_reusable_buffer();
    assert!(read_reusing(&mut reader, buffer).unwrap().is_none());
}

#[test]
fn unpacking_for_sequence_lookup_reuses_the_logical_record_buffer() {
    let first = physical(&record(37));
    let second = physical(&record(41));
    let decoded = unpack_reusing(&mut Cursor::new(&first), Vec::new()).unwrap().unwrap();
    assert_eq!(decoded.physical_bytes, first.len() as u64);
    assert_eq!(super::super::decode_wal_sequence(&decoded.bytes).unwrap(), 37);
    let address = decoded.bytes.as_ptr();
    let reused = unpack_reusing(&mut Cursor::new(&second), decoded.bytes).unwrap().unwrap();
    assert_eq!(reused.bytes.as_ptr(), address);
    assert_eq!(reused.physical_bytes, second.len() as u64);
    assert_eq!(super::super::decode_wal_sequence(&reused.bytes).unwrap(), 41);

    let mut corrupted = second;
    corrupted[HEADER_BYTES + 200] ^= 1;
    let invalid = unpack_reusing(&mut Cursor::new(corrupted), reused.bytes).unwrap().unwrap();
    assert!(super::super::decode_wal_sequence(&invalid.bytes).is_err());
}

#[test]
fn a_corrupt_second_frame_is_refused_after_the_first_allocation_is_recycled() {
    let first = decode_owned_dump_wal_frame(physical(&record(23)), true).unwrap();
    let mut buffer = first.into_reusable_buffer();
    let good = physical(&record(29));
    for offset in [5, HEADER_BYTES + 200, HEADER_BYTES + DATA_BYTES - HEADER_BYTES - 64 + 3] {
        let mut bad = good.clone();
        bad[offset] ^= 1;
        match read_reusing(&mut Cursor::new(bad), buffer) {
            Err(_) => (),
            Ok(Some(raw)) => assert!(decode_owned_dump_wal_frame(raw.bytes, true).is_err()),
            Ok(None) => panic!("a full corrupt frame must not be mistaken for an absent frame"),
        }
        buffer = decode_owned_dump_wal_frame(physical(&record(23)), true).unwrap().into_reusable_buffer();
    }
}

#[test]
fn recycled_reader_keeps_torn_tail_and_unpacked_fallback_semantics() {
    let source = record(31);
    let raw = physical(&source);
    for end in [0, 1, HEADER_BYTES - 1, raw.len() - 1] {
        let spare = decode_owned_dump_wal_frame(raw.clone(), true).unwrap().into_reusable_buffer();
        assert!(read_reusing(&mut Cursor::new(&raw[..end]), spare).unwrap().is_none());
    }
    let spare = decode_owned_dump_wal_frame(raw, true).unwrap().into_reusable_buffer();
    let logical = crate::log_framing::encode_record(&encode_wal_payload(&source).unwrap());
    let next = read_reusing(&mut Cursor::new(&logical), spare).unwrap().unwrap();
    assert_eq!(next.bytes, logical);
    assert_eq!(decode_owned_dump_wal_frame(next.bytes, false).unwrap().record.sequence, source.sequence);
}

#[test]
fn frame_recycling_drops_oversized_capacity_and_never_clears_a_shared_slice() {
    let mut oversized = Vec::with_capacity(MAX_REUSABLE_RECORD_BYTES + 1);
    oversized.extend_from_slice(b"small body in a large allocation");
    let buffer = recycle_bytes(bytes::Bytes::from(oversized));
    assert_eq!(buffer.capacity(), 0);
    let bytes = bytes::Bytes::from(vec![7u8; 256]);
    let alias = bytes.slice(17..97);
    assert_eq!(recycle_bytes(bytes).capacity(), 0);
    assert_eq!(alias.as_ref(), &[7; 80]);
}
