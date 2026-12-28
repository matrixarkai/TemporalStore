// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE INDEX LOG HAS ONE CODEC FAMILY, AND IT IS PROTOBUF.
//!
//! A record is a container byte (codec in the high nibble, shape in the low) and then one protobuf
//! message, optionally zstd-compressed. Codecs 1 and 2 -- positional MessagePack, plain and
//! compressed -- are gone, and a payload under either is REFUSED BY NAME rather than read as
//! something else. These guards hold the four claims that make that safe:
//!
//! 1. a delta record and an anchor round-trip through the one payload encoder, and the buffer
//!    encoder agrees with the allocating one;
//! 2. the head reader answers for BOTH shapes and refuses a body that is not this schema's;
//! 3. a retired codec, a document, an empty payload and a wrong shape are each refused;
//! 4. nothing in this log's production code names the retired encoding.

use crate::index_log::{
    decode_index_payload, encode_index_payload, encode_index_payload_into, IndexAnchorRecord,
    IndexDeltaRecord, IndexItem, IndexItemKind, IndexRecordHead,
};

const CODEC_PROTOBUF: u8 = 3;
const CODEC_PROTOBUF_ZSTD: u8 = 4;
const SHAPE_DELTA: u8 = 1;
const SHAPE_ANCHOR: u8 = 2;

fn a_delta_record(sequence: u64) -> IndexDeltaRecord {
    IndexDeltaRecord {
        shard_id: 7,
        sequence,
        items: vec![IndexItem {
            kind: IndexItemKind::Block,
            routing_bucket: 11,
            block_ref_key: "4096".to_string(),
            object_key: std::sync::Arc::from("user:42"),
            model_id: "hash".to_string(),
            object_id: 9,
            entry: None,
            deleted: true,
        }],
        meta: None,
        applied_wal_sequence: Some(sequence + 100),
        upsert: true.into(),
        key_states: vec![serde_json::json!({"key": "user:42", "expires_at_ms": 99u64})],
        shared_object_key: Some("user:42".to_string()),
        relocated_from: Vec::new(),
        relocated_elements: Vec::new(),
    }
}

fn an_anchor(sequence: u64) -> IndexAnchorRecord {
    IndexAnchorRecord {
        shard_id: 7,
        sequence,
        index_sha256: (0u8..32).map(|byte| byte.wrapping_mul(37)).collect(),
        index_len: 123_456,
    }
}

fn container(payload: &[u8]) -> (u8, u8) {
    (payload[0] >> 4, payload[0] & 0x0f)
}

/// CLAIM 1.
#[test]
fn a_delta_record_and_an_anchor_round_trip_and_the_two_encoders_agree() {
    let record = a_delta_record(5);
    let payload = encode_index_payload(&record).expect("encode");
    assert_eq!(container(&payload), (CODEC_PROTOBUF, SHAPE_DELTA));
    let back: IndexDeltaRecord = decode_index_payload(&payload).expect("decode");
    assert_eq!(back, record, "a delta record did not round-trip");

    let mut reused = vec![0xAA; 64];
    encode_index_payload_into(&record, &mut reused).expect("encode into");
    assert_eq!(reused, payload, "the buffer encoder and the allocating one disagree");

    let anchor = an_anchor(6);
    let payload = encode_index_payload(&anchor).expect("encode");
    assert_eq!(container(&payload), (CODEC_PROTOBUF, SHAPE_ANCHOR));
    let back: IndexAnchorRecord = decode_index_payload(&payload).expect("decode");
    assert_eq!(back, anchor, "an anchor did not round-trip");
}

/// CLAIM 1, the compressed codec: the same message, squeezed, reads back the same record.
#[test]
fn a_compressed_payload_reads_back_the_same_record() {
    let record = a_delta_record(8);
    let plain = encode_index_payload(&record).expect("encode");
    let squeezed = zstd::stream::encode_all(&plain[1..], 3).expect("compress");
    let mut payload = vec![(CODEC_PROTOBUF_ZSTD << 4) | SHAPE_DELTA];
    payload.extend_from_slice(&squeezed);
    let back: IndexDeltaRecord = decode_index_payload(&payload).expect("decode");
    assert_eq!(back, record);

    let mut cut = payload.clone();
    cut.truncate(cut.len() / 2);
    assert!(
        decode_index_payload::<IndexDeltaRecord>(&cut).is_err(),
        "a cut compressed payload was read"
    );
}

/// CLAIM 2.
#[test]
fn the_head_reader_answers_for_both_shapes_and_refuses_a_foreign_body() {
    let delta = encode_index_payload(&a_delta_record(5)).unwrap();
    let head: IndexRecordHead = decode_index_payload(&delta).expect("a delta record's head");
    assert_eq!(
        (head.shard_id, head.sequence, head.applied_wal_sequence),
        (7, 5, Some(105))
    );

    let anchor = encode_index_payload(&an_anchor(6)).unwrap();
    let head: IndexRecordHead = decode_index_payload(&anchor).expect("an anchor's head");
    assert_eq!((head.shard_id, head.sequence, head.applied_wal_sequence), (7, 6, None));

    // A body of nothing is a message of all defaults. It must not read as shard 0, sequence 0.
    let empty = vec![(CODEC_PROTOBUF << 4) | SHAPE_DELTA];
    assert!(decode_index_payload::<IndexRecordHead>(&empty).is_err(), "an empty body was a head");
    assert!(decode_index_payload::<IndexDeltaRecord>(&empty).is_err(), "an empty body was a record");
}

/// CLAIM 3.
#[test]
fn a_retired_codec_a_document_and_a_wrong_shape_are_each_refused() {
    let body = encode_index_payload(&a_delta_record(5)).unwrap()[1..].to_vec();
    for (codec, name) in [(1u8, "positional msgpack"), (2u8, "compressed positional msgpack"), (7u8, "a document")] {
        let mut payload = vec![(codec << 4) | SHAPE_DELTA];
        payload.extend_from_slice(&body);
        let error = decode_index_payload::<IndexDeltaRecord>(&payload).expect_err(name);
        assert!(
            error.to_string().contains("unknown index-log payload codec"),
            "{name} was refused, but not as an unknown codec: {error}"
        );
    }
    // JSON text starts with `{` (0x7B), which is codec 7 under shape 11.
    assert!(decode_index_payload::<IndexDeltaRecord>(br#"{"s":1,"q":2}"#).is_err());
    assert!(decode_index_payload::<IndexDeltaRecord>(&[]).is_err(), "an empty payload was read");

    let anchor = encode_index_payload(&an_anchor(6)).unwrap();
    assert!(
        decode_index_payload::<IndexDeltaRecord>(&anchor).is_err(),
        "an anchor was read as a delta record"
    );
    let delta = encode_index_payload(&a_delta_record(5)).unwrap();
    assert!(
        decode_index_payload::<IndexAnchorRecord>(&delta).is_err(),
        "a delta record was read as an anchor"
    );
}

/// CLAIM 5: the two newer record fields -- the keyed apply mode and the relocation lists -- and the
/// bucket-dump shape take the wire, so no record this log writes needs a retired codec.
#[test]
fn keyed_snapshots_relocations_and_bucket_dumps_round_trip() {
    use crate::index_log::{BucketDumpRecord, IndexDeltaApplyMode};

    let mut keyed = a_delta_record(9);
    keyed.upsert = IndexDeltaApplyMode::keyed_snapshots(vec!["b".into(), "a".into()]).unwrap();
    let payload = encode_index_payload(&keyed).expect("encode a keyed record");
    let back: IndexDeltaRecord = decode_index_payload(&payload).expect("decode a keyed record");
    assert_eq!(back, keyed, "a keyed record did not round-trip");
    assert_eq!(back.upsert.replacement_keys().unwrap(), &["a".to_string(), "b".to_string()]);

    let mut relocation = a_delta_record(10);
    relocation.relocated_from = vec![relocation.items[0].clone()];
    relocation.relocated_elements = vec!["f0".to_string()];
    let payload = encode_index_payload(&relocation).expect("encode a relocation");
    let back: IndexDeltaRecord = decode_index_payload(&payload).expect("decode a relocation");
    assert_eq!(back, relocation, "a relocation record did not round-trip");

    let dump = BucketDumpRecord::<serde_json::Value> {
        durable_slab_cut: None,
        shard_id: 7,
        sequence: 11,
        routing_bucket: 63,
        dumped_wal_sequence: 4_000,
        applied_wal_sequence: None,
        items: a_delta_record(1).items,
        key_states: a_delta_record(1).key_states,
    };
    let payload = encode_index_payload(&dump).expect("encode a bucket dump");
    assert_eq!(container(&payload), (CODEC_PROTOBUF, 3));
    let back: BucketDumpRecord = decode_index_payload(&payload).expect("decode a bucket dump");
    assert_eq!(back, dump, "a bucket dump did not round-trip");
    let head: IndexRecordHead = decode_index_payload(&payload).expect("a bucket dump's head");
    assert_eq!((head.shard_id, head.sequence, head.applied_wal_sequence), (7, 11, None));
    assert!(
        decode_index_payload::<IndexDeltaRecord>(&payload).is_err(),
        "a bucket dump was read as a delta record"
    );
}

/// CLAIM 4: the log's production code does not name the retired encoding, and its record types no
/// longer derive a serializer that could write one.
#[test]
fn the_logs_production_code_names_no_retired_encoding() {
    let source = include_str!("../../index_log.rs");
    let production = source
        .split("\n#[cfg(test)]\nmod ")
        .next()
        .expect("the file has a production region");
    let code: String = production
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");
    for banned in ["rmp_serde", "INDEX_LOG_CODEC_MSGPACK", "with_struct_map"] {
        assert!(
            !code.contains(banned),
            "the index log's production code names `{banned}` again"
        );
    }
    assert!(
        !code.contains("derive(Debug, Clone, PartialEq, Serialize, Deserialize)\npub struct IndexDeltaRecord"),
        "the delta record derives a serializer again"
    );
}
