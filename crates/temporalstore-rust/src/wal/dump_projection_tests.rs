// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use super::super::{decode_dump_wal_record, decode_owned_dump_wal_frame, encode_wal_payload,
    DumpFrameBytes, StagedBlock, WriteAheadLogRecord, WriteAheadLogRecordMetadata,
    WRITE_AHEAD_LOG_FORMAT_VERSION};

fn payload(length: usize) -> Vec<u8> {
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    (0..length).map(|_| {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        (state.wrapping_mul(0xd1b5_4a32_d192_ed03) >> 32) as u8
    }).collect()
}

fn packed(frame: &[u8]) -> Vec<u8> {
    pack(frame, (DATA_BYTES - HEADER_BYTES - 3) as u64, 0, 7)
}

#[test]
fn projection_reuses_the_payload_allocation_and_restores_every_transport_byte() {
    let body = payload(3 * DATA_BYTES + 127);
    for offset in [0, 1, DATA_BYTES / 2, DATA_BYTES - HEADER_BYTES - 1] {
        let raw = pack(&body, offset as u64, 0, 7);
        let expected = raw.clone();
        let allocation = raw.as_ptr();
        let projected = project_owned(raw).unwrap();
        assert_eq!(projected.logical.as_ref(), body);
        assert_eq!(projected.logical.as_ptr(), allocation,
            "the existing frame allocation must back the logical body");
        assert_eq!(projected.original_bytes().as_ref(), expected);
        let transport = projected.transport.as_ref().unwrap();
        assert!(!transport.footers.is_empty());
        assert!(transport.footers.len() * (WAL_BLOCK_FOOTER_BYTES as usize) < body.len() / 100);
    }
}

#[test]
fn an_unpacked_projection_borrows_its_original_bytes() {
    let raw = crate::log_framing::encode_record(b"ordinary-frame");
    let expected = raw.clone();
    let allocation = raw.as_ptr();
    let projected = project_owned(raw).unwrap();
    assert_eq!(projected.logical.as_ptr(), allocation);
    assert!(matches!(projected.original_bytes(), std::borrow::Cow::Borrowed(_)));
    assert_eq!(projected.original_bytes().as_ref(), expected);
}

#[test]
fn unpacked_frame_visits_reuse_the_supplied_allocation_and_keep_exact_bytes() {
    let payload = b"ordinary-frame";
    for raw in [crate::log_framing::encode_record(payload), crate::log_framing::encode_line(payload)] {
        assert_ne!(raw[0], MAGIC);
        let mut spare = Vec::with_capacity(4096);
        spare.extend_from_slice(b"stale data");
        let pointer = spare.as_ptr();
        let mut reader = std::io::Cursor::new(&raw);
        let frame = read_reusing(&mut reader, spare).unwrap().unwrap();
        assert_eq!(frame.bytes, raw);
        assert_eq!(frame.bytes.as_ptr(), pointer);
        assert_eq!(frame.physical_bytes, frame.bytes.len() as u64);
        let mut reader = std::io::Cursor::new(&raw);
        let (projected, bytes) = read_projected_reusing(&mut reader, frame.bytes).unwrap().unwrap();
        assert_eq!(projected.logical.as_ptr(), pointer);
        assert_eq!(projected.original_bytes().as_ref(), raw);
        assert_eq!(bytes, raw.len() as u64);
        assert_eq!(crate::log_framing::decode_line(&projected.logical()).unwrap(), payload);
        let mut torn = std::io::Cursor::new(&raw[..raw.len() - 1]);
        assert!(read_reusing(&mut torn, projected.into_reusable_buffer()).unwrap().is_none());
    }
}

#[test]
fn projection_refuses_changed_transport_headers_and_footers() {
    let original = packed(&payload(2 * DATA_BYTES + 71));
    for at in [1, 9, 13, HEADER_BYTES + 3, HEADER_BYTES + 3 + 7] {
        let mut raw = original.clone();
        raw[at] ^= 0x40;
        assert!(project_owned(raw).is_err(), "changed transport byte {at} was accepted");
    }
}

#[test]
fn projection_refuses_truncated_and_extra_transport_bytes() {
    let original = packed(&payload(2 * DATA_BYTES + 71));
    for end in [1, HEADER_BYTES - 1, HEADER_BYTES, HEADER_BYTES + 2,
        HEADER_BYTES + 3, HEADER_BYTES + 3 + WAL_BLOCK_FOOTER_BYTES as usize - 1,
        original.len() - 1]
    {
        assert!(project_owned(original[..end].to_vec()).is_err(), "truncation at {end}");
    }
    let mut extended = original;
    extended.push(0);
    assert!(project_owned(extended).is_err());
}

fn record(atomic: bool) -> WriteAheadLogRecord {
    WriteAheadLogRecord {
        shard_id: 1,
        sequence: 2,
        command: None,
        metadata: Some(WriteAheadLogRecordMetadata {
            version: WRITE_AHEAD_LOG_FORMAT_VERSION,
            timestamp_ms: 1_800_000_000_123,
            batch_id: atomic.then_some(9),
            batch_size: atomic.then_some(2),
            batch_index: atomic.then_some(2),
        }),
        outcomes: Vec::new(),
        staged_blocks: vec![StagedBlock {
            object_id: 42,
            element_name: Some("field".into()),
            bytes: payload(1 << 20).into(),
        }],
    }
}

#[test]
fn binding_decode_keeps_staged_bytes_in_the_projected_frame() {
    for atomic in [false, true] {
        let source = record(atomic);
        let payload = encode_wal_payload(&source).unwrap();
        assert!(matches!(payload.first(), Some(&crate::wal_proto::BINARY_PAYLOAD_MARKER)
            | Some(&crate::wal_proto::RAW_PAYLOAD_MARKER)), "the fixture must not hide a decompression allocation");
        let raw = packed(&crate::log_framing::encode_record(&payload));
        let prior = decode_dump_wal_record(bytes::Bytes::from(raw.clone())).unwrap();
        let frame = decode_owned_dump_wal_frame(raw.clone(), true).unwrap();
        let DumpFrameBytes::Projected(projected) = &frame.bytes else { panic!("expected owned projection") };
        assert_eq!(frame.record.shard_id, prior.shard_id);
        assert_eq!(frame.record.sequence, prior.sequence);
        assert_eq!(frame.record.metadata, prior.metadata);
        assert_eq!(frame.record.command, prior.command);
        assert_eq!(frame.record.outcomes, prior.outcomes);
        assert_eq!(frame.record.staged_blocks.len(), 1);
        let block = &frame.record.staged_blocks[0];
        assert_eq!(block.object_id, 42);
        assert_eq!(block.element_name.as_deref(), Some("field"));
        assert_eq!(block.bytes.as_ref(), source.staged_blocks[0].bytes);
        let start = projected.logical.as_ptr() as usize;
        let at = block.bytes.as_ptr() as usize;
        assert!(at >= start && at + block.bytes.len() <= start + projected.logical.len(),
            "staged data must borrow the frame, not a second payload allocation");
        assert_eq!(frame.original_bytes().as_ref(), raw,
            "atomic comparison must retain the original physical carrier");
        let export = decode_owned_dump_wal_frame(raw.clone(), false).unwrap();
        assert!(matches!(&export.bytes, DumpFrameBytes::Original(_)));
        assert!(matches!(export.original_bytes(), std::borrow::Cow::Borrowed(_)));
        assert_eq!(export.original_bytes().as_ref(), raw);
    }
}

#[test]
fn binding_projection_still_rejects_an_inner_checksum_failure() {
    let encoded = encode_wal_payload(&record(false)).unwrap();
    let mut logical = crate::log_framing::encode_record(&encoded);
    let last = logical.len() - 1;
    logical[last] ^= 1;
    let raw = packed(&logical);
    assert!(decode_dump_wal_record(bytes::Bytes::from(raw.clone())).is_err());
    assert!(decode_owned_dump_wal_frame(raw, true).is_err());
}

#[test]
fn projection_refuses_a_second_transport_envelope() {
    let encoded = encode_wal_payload(&record(false)).unwrap();
    let logical = crate::log_framing::encode_record(&encoded);
    let once = packed(&logical);
    assert!(decode_owned_dump_wal_frame(once.clone(), true).is_ok());
    let nested = packed(&once);
    assert!(decode_dump_wal_record(bytes::Bytes::from(nested.clone())).is_err());
    assert!(decode_owned_dump_wal_frame(nested.clone(), true).is_err());
    assert!(decode_owned_dump_wal_frame(nested, false).is_err());
}
