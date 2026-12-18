// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::WalResidentBlock;
use std::collections::BTreeMap;

thread_local! {
    static EXPERIMENTAL_WRITER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(in crate::engine) fn with_writer<R>(action: impl FnOnce() -> R) -> R {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            EXPERIMENTAL_WRITER.with(|flag| flag.set(self.0));
        }
    }
    let _restore = Restore(EXPERIMENTAL_WRITER.with(|flag| flag.replace(true)));
    action()
}

pub(super) fn serialize<S>(placements: &BTreeMap<u64, WalResidentBlock>, serializer: S)
    -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    if !serializer.is_human_readable() && EXPERIMENTAL_WRITER.with(std::cell::Cell::get) {
        serializer.serialize_bytes(&encode(placements))
    } else {
        serde::Serialize::serialize(placements, serializer)
    }
}

pub(in crate::engine) fn decode_measured_image(bytes: &[u8]) -> Option<BTreeMap<u64, WalResidentBlock>> {
    struct Columns(Vec<u8>);
    impl<'de> serde::Deserialize<'de> for Columns {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct ByteVisitor;
            impl serde::de::Visitor<'_> for ByteVisitor {
                type Value = Columns;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("a binary placement column fixture")
                }
                fn visit_bytes<E: serde::de::Error>(self, value: &[u8]) -> Result<Columns, E> {
                    Ok(Columns(value.to_vec()))
                }
                fn visit_byte_buf<E: serde::de::Error>(self, value: Vec<u8>) -> Result<Columns, E> {
                    Ok(Columns(value))
                }
            }
            deserializer.deserialize_bytes(ByteVisitor)
        }
    }
    #[derive(serde::Deserialize)]
    struct SelectedField {
        wal_resident_blocks: Columns,
    }
    use crate::engine::{INDEX_CODEC_ZSTD_MSGPACK, INDEX_CONTAINER_MAGIC, SHARD_INDEX_FORMAT_VERSION};
    let (codec, bytes) = bytes.strip_prefix(INDEX_CONTAINER_MAGIC)?.split_first()?;
    if *codec != INDEX_CODEC_ZSTD_MSGPACK {
        return None;
    }
    let payload = bytes.strip_prefix(&SHARD_INDEX_FORMAT_VERSION.to_be_bytes())?;
    let plain = zstd::stream::decode_all(payload).ok()?;
    let selected: SelectedField = rmp_serde::from_slice(&plain).ok()?;
    decode(&selected.wal_resident_blocks.0)
}

fn push_varint(bytes: &mut Vec<u8>, mut value: u128) {
    while value >= 128 {
        bytes.push((value & 127) as u8 | 128);
        value >>= 7;
    }
    bytes.push(value as u8);
}

fn read_varint(bytes: &mut &[u8], max: u128) -> Option<u128> {
    let mut value = 0;
    for shift in (0..70).step_by(7) {
        let (&byte, tail) = bytes.split_first()?;
        *bytes = tail;
        value |= u128::from(byte & 127) << shift;
        if byte < 128 {
            return (value <= max && (shift == 0 || byte != 0)).then_some(value);
        }
    }
    None
}

pub(in crate::engine) fn encode(placements: &BTreeMap<u64, WalResidentBlock>) -> Vec<u8> {
    let mut rows: Vec<_> = placements.iter()
        .map(|(&key, row)| (row.sequence, row.log_id, key))
        .collect();
    rows.sort_unstable();
    let mut out = Vec::new();
    push_varint(&mut out, rows.len() as u128);
    for &(_, _, key) in &rows {
        out.extend_from_slice(&key.to_le_bytes());
    }
    let mut previous = 0;
    for &(sequence, _, _) in &rows {
        push_varint(&mut out, u128::from(sequence - previous));
        previous = sequence;
    }
    previous = 0;
    for (_, log_id, _) in rows {
        let delta = u128::from(log_id.abs_diff(previous)) * 2 + u128::from(log_id < previous);
        push_varint(&mut out, delta);
        previous = log_id;
    }
    out
}

pub(in crate::engine) fn decode(mut bytes: &[u8]) -> Option<BTreeMap<u64, WalResidentBlock>> {
    let count = usize::try_from(read_varint(&mut bytes, usize::MAX as u128)?).ok()?;
    if count > bytes.len() / 10 {
        return None;
    }
    let (keys, tail) = bytes.split_at(count * 8);
    bytes = tail;
    let mut sequences = Vec::with_capacity(count);
    let mut sequence = 0u64;
    for _ in 0..count {
        sequence += read_varint(&mut bytes, u128::from(u64::MAX - sequence))? as u64;
        sequences.push(sequence);
    }
    let (mut previous, mut log_id) = (None, 0u64);
    let mut placements = BTreeMap::new();
    for (key, sequence) in keys.chunks_exact(8).zip(sequences) {
        let key = u64::from_le_bytes(key.try_into().ok()?);
        let delta = read_varint(&mut bytes, u128::from(u64::MAX) * 2 + 1)?;
        let magnitude = (delta >> 1) as u64;
        log_id = if delta & 1 == 0 {
            log_id.checked_add(magnitude)?
        } else {
            if magnitude == 0 {
                return None;
            }
            log_id.checked_sub(magnitude)?
        };
        let current = (sequence, log_id, key);
        if previous.is_some_and(|previous| previous >= current)
            || placements.insert(key, WalResidentBlock { log_id, sequence }).is_some()
        {
            return None;
        }
        previous = Some(current);
    }
    bytes.is_empty().then_some(placements)
}

#[test]
fn experimental_placement_columns_keep_full_coordinates_and_refuse_malformed_data() {
    let placements = BTreeMap::from([
        (0, WalResidentBlock { log_id: u64::MAX, sequence: 0 }),
        (1, WalResidentBlock { log_id: 0, sequence: u64::MAX }),
        (2, WalResidentBlock { log_id: 0, sequence: u64::MAX }),
        (u64::MAX, WalResidentBlock { log_id: u64::MAX, sequence: u64::MAX }),
    ]);
    let mut encoded = encode(&placements);
    assert_eq!(decode(&encoded), Some(placements));
    assert_eq!(decode(&[0]), Some(BTreeMap::new()));
    for end in 0..encoded.len() {
        assert!(decode(&encoded[..end]).is_none(), "incomplete prefix {end} accepted");
    }
    encoded.push(0);
    assert!(decode(&encoded).is_none(), "trailing byte accepted");
    assert!(decode(&[128, 0]).is_none(), "overlong row count accepted");
    let mut duplicate = encode(&BTreeMap::from([
        (1, WalResidentBlock { log_id: 1, sequence: 1 }),
        (2, WalResidentBlock { log_id: 2, sequence: 2 }),
    ]));
    duplicate[9..17].copy_from_slice(&1u64.to_le_bytes());
    assert!(decode(&duplicate).is_none(), "duplicate folded key accepted");
}
