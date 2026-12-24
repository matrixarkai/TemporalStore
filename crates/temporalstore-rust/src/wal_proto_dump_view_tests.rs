// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

fn message(count: usize, size: usize) -> v1::EngineWalRecord {
    v1::EngineWalRecord {
        shard_id: 7,
        sequence: 19,
        items: (0..count).map(|index| v1::EngineWalItem {
            kind_name: Some("hash".into()),
            object_key: Some(format!("key-{index}")),
            object_id: Some(index as u64 + 1),
            routing_bucket: Some(index as u32 + 7),
            element_name: (count > 1).then(|| format!("field-{index}")),
            block: Some(v1::WalBlockAddress {
                block_slab_id: crate::engine::HOT_BLOCK_SLAB_ID,
                offset: index as u64 + 1,
                ..Default::default()
            }),
            ..Default::default()
        }).collect(),
        staged_blocks: (0..count).map(|index| v1::WalStagedBlock {
            object_id: Some(index as u64 + 1),
            element_name: (count > 1).then(|| format!("field-{index}")),
            block: (0..size).map(|at| (at.wrapping_mul(37) + index) as u8).collect(),
            ..Default::default()
        }).collect(),
        ..Default::default()
    }
}

fn payloads(message: &v1::EngineWalRecord) -> Vec<Vec<u8>> {
    let raw = message.encode_to_vec();
    let compressed = zstd::bulk::compress(&raw, 1).unwrap();
    [
        (RAW_PAYLOAD_MARKER, raw.clone()),
        (BINARY_PAYLOAD_MARKER, escape_newlines(&raw)),
        (COMPRESSED_RAW_PAYLOAD_MARKER, compressed.clone()),
        (COMPRESSED_ESCAPED_PAYLOAD_MARKER, escape_newlines(&compressed)),
    ].into_iter().map(|(marker, body)| {
        let mut payload = vec![marker];
        payload.extend(body);
        payload
    }).collect()
}

fn assert_same(frame: Vec<u8>) {
    let expected = crate::wal::decode_wal_line(&frame);
    let actual = crate::wal::decode_dump_wal_record(Bytes::from(frame));
    assert_eq!(expected.is_ok(), actual.is_ok());
    if let (Ok(expected), Ok(actual)) = (expected, actual) {
        assert_eq!(actual.shard_id, expected.shard_id);
        assert_eq!(actual.sequence, expected.sequence);
        assert_eq!(actual.command, expected.command);
        assert_eq!(actual.metadata, expected.metadata);
        assert_eq!(actual.outcomes, expected.outcomes);
        assert_eq!(actual.staged_blocks.len(), expected.staged_blocks.len());
        for (actual, expected) in actual.staged_blocks.iter().zip(&expected.staged_blocks) {
            assert_eq!(actual.object_id, expected.object_id);
            assert_eq!(actual.element_name, expected.element_name);
            assert_eq!(actual.bytes.as_ref(), expected.bytes.as_slice());
        }
    }
}

#[test]
fn dump_view_matches_replay_for_all_payload_encodings() {
    for count in [0, 1, 4] {
        for payload in payloads(&message(count, 257)) {
            let frame = crate::log_framing::encode_line(&payload);
            assert!(crate::wal::decode_wal_line(&frame).is_ok());
            assert_same(frame);
        }
    }
}

#[test]
fn dump_view_raw_blocks_keep_the_original_frame_allocation() {
    let frame = crate::log_framing::encode_line(&payloads(&message(1, 1 << 20))[0]);
    let start = frame.as_ptr() as usize;
    let end = start + frame.len();
    let record = crate::wal::decode_dump_wal_record(Bytes::from(frame)).unwrap();
    let block = &record.staged_blocks[0].bytes;
    let pointer = block.as_ptr() as usize;
    assert_eq!(block.len(), 1 << 20);
    assert!(pointer >= start && pointer + block.len() <= end);
    assert_eq!(block[12345], 12345usize.wrapping_mul(37) as u8);
}

#[test]
fn dump_view_restores_omitted_command_keys_and_block_identities() {
    let mut message = message(1, 64);
    message.items[0].kind_name = Some("string".into());
    message.command = Some(v1::WalCommand { kind: Some(
        crate::raft::wal_proto::command_to_proto(&crate::types::Command::StringSet {
            key: "command-key".into(), value: message.staged_blocks[0].block.clone(),
        }).unwrap(),
    ) });
    message.items[0].object_key = None;
    message.items[0].object_id = None;
    message.staged_blocks[0].object_id = None;
    for payload in payloads(&message) {
        let frame = crate::log_framing::encode_line(&payload);
        let actual = crate::wal::decode_dump_wal_record(Bytes::from(frame.clone())).unwrap();
        assert_eq!(actual.outcomes[0].object_key, "command-key");
        assert_ne!(actual.outcomes[0].object_id, 0);
        assert_eq!(actual.staged_blocks[0].object_id, actual.outcomes[0].object_id);
        assert_same(frame);
    }
}

#[test]
fn dump_view_preserves_commands_and_atomic_metadata() {
    let mut message = message(2, 64);
    message.metadata = Some(v1::EngineWalMetadata {
        version: 3, timestamp_ms: 1710000000123, batch_id: Some(99),
        batch_size: Some(4), batch_index: Some(4), ..Default::default()
    });
    message.command = Some(v1::WalCommand { kind: Some(
        crate::raft::wal_proto::command_to_proto(&crate::types::Command::StringSet {
            key: "carrier".into(), value: vec![11; 32],
        }).unwrap(),
    ) });
    for payload in payloads(&message) {
        let frame = crate::log_framing::encode_line(&payload);
        let actual = crate::wal::decode_dump_wal_record(Bytes::from(frame.clone())).unwrap();
        let metadata = actual.metadata.unwrap();
        assert_eq!((metadata.batch_id, metadata.batch_size, metadata.batch_index), (Some(99), Some(4), Some(4)));
        assert!(actual.command.is_some());
        assert_same(frame);
    }
}

#[test]
fn dump_view_keeps_command_errors_and_complete_message_validation() {
    let mut invalid = message(1, 64);
    invalid.command = Some(v1::WalCommand { kind: Some(v1::wal_command::Kind::SdkCommand(vec![0xff])) });
    for payload in payloads(&invalid) {
        let frame = crate::log_framing::encode_line(&payload);
        assert!(crate::wal::decode_wal_line(&frame).is_err());
        assert_same(frame);
    }
    let raw = message(1, 64).encode_to_vec();
    for end in 0..raw.len() {
        let mut payload = vec![RAW_PAYLOAD_MARKER];
        payload.extend_from_slice(&raw[..end]);
        assert_same(crate::log_framing::encode_line(&payload));
    }
    let mut payload = vec![RAW_PAYLOAD_MARKER];
    payload.extend(raw);
    payload.extend([0x2a, 0xff]);
    let frame = crate::log_framing::encode_line(&payload);
    assert!(crate::wal::decode_wal_line(&frame).is_err());
    assert_same(frame);
}

#[test]
fn dump_view_keeps_frame_integrity_and_unknown_encoding_refusal() {
    for payload in payloads(&message(1, 257)) {
        let frame = crate::log_framing::encode_line(&payload);
        let mut changed = frame.clone();
        let at = changed.len() / 2;
        changed[at] ^= 1;
        assert!(crate::wal::decode_wal_line(&changed).is_err());
        assert_same(changed);
        assert_same(frame[..frame.len() - 1].to_vec());
    }
    let frame = crate::log_framing::encode_line(&[0xff, 1, 2, 3]);
    assert!(crate::wal::decode_wal_line(&frame).is_err());
    assert_same(frame);
}

#[cfg(feature = "alloc-probe")]
#[test]
fn dump_view_does_not_allocate_a_second_staged_payload() {
    let frame = Bytes::from(crate::log_framing::encode_line(&payloads(&message(4, 1 << 18))[0]));
    let probe = crate::alloc_probe::ThreadAllocationProbe::start();
    let owned = crate::wal::decode_wal_line(&frame).unwrap();
    let (_, owned_bytes) = probe.stop_with_bytes();
    let probe = crate::alloc_probe::ThreadAllocationProbe::start();
    let view = crate::wal::decode_dump_wal_record(frame.clone()).unwrap();
    let (_, view_bytes) = probe.stop_with_bytes();
    let payload_bytes: usize = owned.staged_blocks.iter().map(|block| block.bytes.len()).sum();
    assert_eq!(payload_bytes, 1 << 20);
    assert_eq!(view.staged_blocks.len(), 4);
    for (actual, expected) in view.staged_blocks.iter().zip(&owned.staged_blocks) {
        assert_eq!(actual.bytes.as_ref(), expected.bytes.as_slice());
    }
    assert!(owned_bytes >= payload_bytes as u64);
    assert!(view_bytes + ((payload_bytes / 2) as u64) < owned_bytes,
        "owned={owned_bytes} view={view_bytes} payload={payload_bytes}");
}
