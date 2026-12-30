// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::io::Cursor;

fn frame() -> Vec<u8> {
    let mut z = 0x9e3779b97f4a7c15u64;
    let bytes = (0..1 << 20).map(|_| {
        z ^= z << 13; z ^= z >> 7; z ^= z << 17; z as u8
    }).collect::<Vec<_>>();
    crate::log_framing::encode_line(&bytes)
}

fn transport(frame: &[u8]) -> Vec<u8> { pack(frame, 64, 0, 19) }

#[test]
fn transport_reader_reserves_headers_and_footers() {
    let frame = frame();
    let raw = transport(&frame);
    assert!(raw.len() > frame.len());
    let record = read(&mut Cursor::new(&raw)).unwrap().unwrap();
    assert_eq!(record.bytes, raw);
    assert_eq!(record.physical_bytes, raw.len() as u64);
    assert_eq!(record.bytes.capacity(), raw.len());
}

#[test]
fn logical_reader_keeps_the_logical_reservation() {
    let frame = frame();
    let raw = transport(&frame);
    let record = unpack(&mut Cursor::new(&raw)).unwrap().unwrap();
    assert_eq!(record.bytes, frame);
    assert_eq!(record.physical_bytes, raw.len() as u64);
    assert_eq!(record.bytes.capacity(), frame.len());
    assert_eq!(crate::log_framing::decode_line(&record.bytes).unwrap().len(), 1 << 20);
}

#[test]
fn initial_reservation_keeps_the_existing_untrusted_length_bound() {
    for keep in [false, true] {
        assert_eq!(initial_capacity(u32::MAX as u64, 1, keep),
            crate::log_framing::MAX_RESERVED_RECORD_BYTES);
    }
    let first = DATA_BYTES - HEADER_BYTES - 64;
    let length = 1 << 20;
    let raw = pack(&vec![7; length], 64, 0, 19);
    assert_eq!(initial_capacity(length as u64, first, true),
        raw.len().min(crate::log_framing::MAX_RESERVED_RECORD_BYTES));
    assert_eq!(initial_capacity(length as u64, first, false),
        length.min(crate::log_framing::MAX_RESERVED_RECORD_BYTES));
}

#[test]
fn reserved_transport_still_refuses_corrupt_and_incomplete_frames() {
    let frame = frame();
    let raw = transport(&frame);
    for end in [0, 1, HEADER_BYTES - 1, raw.len() - 1] {
        assert!(read(&mut Cursor::new(&raw[..end])).unwrap().is_none());
    }
    let mut corrupted = raw.clone();
    let first = DATA_BYTES - HEADER_BYTES - 64;
    corrupted[HEADER_BYTES + first + 3] ^= 1;
    assert!(read(&mut Cursor::new(&corrupted)).is_err());
    let mut corrupted = raw;
    corrupted[5] ^= 1;
    assert!(read(&mut Cursor::new(corrupted)).is_err());
}

#[test]
fn growth_stops_at_the_complete_large_frame_size() {
    let raw = pack(&vec![7; 9 << 20], 64, 0, 19);
    let record = read(&mut Cursor::new(&raw)).unwrap().unwrap();
    assert_eq!(record.bytes, raw);
    assert_eq!(record.bytes.capacity(), raw.len());
}

#[test]
fn growth_requires_observed_chunks_and_refuses_invalid_layouts() {
    let mut bytes = Vec::with_capacity(16);
    bytes.extend_from_slice(&[1; 12]);
    reserve_chunk(&mut bytes, 5, 23).unwrap();
    assert_eq!(bytes.capacity(), 23);
    assert_eq!(bytes, [1; 12]);
    let capacity = bytes.capacity();
    assert!(reserve_chunk(&mut bytes, 12, 23).is_err());
    assert_eq!(bytes.capacity(), capacity);
    assert_eq!(bytes, [1; 12]);
}

#[test]
fn geometric_growth_can_include_the_final_slot_without_another_reserve() {
    let capacity = 4 * DATA_BYTES;
    for tail in [DATA_BYTES, DATA_BYTES + 1] {
        let mut bytes = Vec::with_capacity(capacity);
        bytes.resize(capacity, 7);
        let total = 2 * capacity + tail;
        reserve_chunk(&mut bytes, 1, total as u64).unwrap();
        if tail == DATA_BYTES {
            let address = bytes.as_ptr();
            assert_eq!(bytes.capacity(), total);
            bytes.resize(2 * capacity, 8);
            reserve_chunk(&mut bytes, tail, total as u64).unwrap();
            assert_eq!(bytes.as_ptr(), address);
        } else {
            assert_eq!(bytes.capacity(), 2 * capacity);
        }
    }
}
