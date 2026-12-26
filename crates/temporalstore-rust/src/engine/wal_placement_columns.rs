// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::state::WalResidentBlock;
use std::collections::BTreeMap;

pub(super) fn split_payload(bytes: &[u8]) -> Result<(&[u8], &[u8]), &'static str> {
    let (length, payload) = bytes.split_at_checked(4).ok_or("missing WAL placement column length")?;
    let length = u32::from_be_bytes(length.try_into().expect("four-byte length")) as usize;
    let (columns, image) = payload.split_at_checked(length).ok_or("truncated WAL placement columns")?;
    if image.is_empty() {
        return Err("missing shard image after WAL placement columns");
    }
    Ok((columns, image))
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

pub(super) fn decode(mut bytes: &[u8]) -> Option<BTreeMap<u64, WalResidentBlock>> {
    let count = usize::try_from(read_varint(&mut bytes, usize::MAX as u128)?).ok()?;
    // A row needs an eight-byte key and at least one byte in each coordinate column.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{decode_index_bytes, encode_index_bytes, ShardState, INDEX_BINARY_VERSION_BYTES,
        INDEX_CODEC_WAL_PLACEMENT_COLUMNS, INDEX_CODEC_ZSTD_DOCUMENT, INDEX_CONTAINER_MAGIC,
        INDEX_WAL_PLACEMENT_COLUMNS_VERSION, SHARD_INDEX_FORMAT_VERSION};

    const ROWS: [u8; 21] = [2, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 7, 1, 20, 3];

    fn as_fixture(state: &ShardState, columns: &[u8]) -> Vec<u8> {
        let normal = encode_index_bytes(state);
        let at = INDEX_CONTAINER_MAGIC.len();
        assert_eq!(normal[at], INDEX_CODEC_ZSTD_DOCUMENT);
        assert_eq!(&normal[at + 1..at + 1 + INDEX_BINARY_VERSION_BYTES],
            &SHARD_INDEX_FORMAT_VERSION.to_be_bytes());
        let image = zstd::stream::decode_all(&normal[at + 1 + INDEX_BINARY_VERSION_BYTES..]).unwrap();
        let mut payload = Vec::from((columns.len() as u32).to_be_bytes());
        payload.extend_from_slice(columns);
        payload.extend(image);
        let mut fixture = INDEX_CONTAINER_MAGIC.to_vec();
        fixture.push(INDEX_CODEC_WAL_PLACEMENT_COLUMNS);
        fixture.extend_from_slice(&INDEX_WAL_PLACEMENT_COLUMNS_VERSION.to_be_bytes());
        fixture.extend(zstd::stream::encode_all(payload.as_slice(), 1).unwrap());
        fixture
    }

    fn encode_fixture_columns(placements: &BTreeMap<u64, WalResidentBlock>) -> Vec<u8> {
        fn push(bytes: &mut Vec<u8>, mut value: u128) {
            while value >= 128 {
                bytes.push((value & 127) as u8 | 128);
                value >>= 7;
            }
            bytes.push(value as u8);
        }
        let mut rows: Vec<_> = placements.iter()
            .map(|(&key, placement)| (placement.sequence, placement.log_id, key)).collect();
        rows.sort_unstable();
        let mut bytes = Vec::new();
        push(&mut bytes, rows.len() as u128);
        for &(_, _, key) in &rows {
            bytes.extend_from_slice(&key.to_le_bytes());
        }
        let (mut previous_sequence, mut previous_id) = (0, 0);
        for &(sequence, _, _) in &rows {
            push(&mut bytes, u128::from(sequence - previous_sequence));
            previous_sequence = sequence;
        }
        for (_, id, _) in rows {
            push(&mut bytes, 2 * u128::from(id.abs_diff(previous_id)) + u128::from(id < previous_id));
            previous_id = id;
        }
        bytes
    }

    #[test]
    fn placement_column_manifest_installs_real_carriers_and_reopens() {
        use crate::control::{Config, SetConfigRequest};
        use crate::engine::{TemporalEngine, installable_image, sha256_hex_bytes};
        use crate::engine::bucket_dump_io::{bucket_dump_generation_id, bucket_dump_manifest_checksum};
        use crate::types::{Command, CommandResponse, ExecuteRequest};

        let dir = tempfile::tempdir().unwrap();
        let open = |cache: &str| TemporalEngine::with_local_dirs(
            16 << 20, dir.path().join(cache), dir.path().join("blocks"), dir.path().join("indexes"),
        );
        let engine = open("writer-cache");
        engine.write_ahead_log_store().disable_background_flush_for_test();
        engine.load_shard(1);
        assert!(engine.set_config(SetConfigRequest { shard_id: 1,
            config: Config { version: 2, async_storage: true, ..Default::default() },
        }).ok);
        let pairs = [("column-amber", b"one".as_slice()), ("column-indigo", b"two".as_slice())];
        for (key, value) in pairs {
            assert!(engine.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: key.into(), value: value.to_vec() },
            }).status.ok);
        }
        engine.write_ahead_log_store().flush(1).unwrap();
        let manifest = engine.create_bucket_dump_manifest(1, []).unwrap();
        assert_eq!(manifest.version, 4);
        assert_eq!(manifest.wal_frames.len(), 2);
        let mut detached = decode_index_bytes(installable_image(&manifest).unwrap()).unwrap();
        let placements = std::mem::take(&mut detached.wal_resident_blocks);
        assert_eq!(placements.len(), pairs.len());
        let columns = encode_fixture_columns(&placements);
        assert_eq!(decode(&columns).as_ref(), Some(&placements));
        let fixture = as_fixture(&detached, &columns);
        let mut manifest = crate::engine::reports::BucketDumpManifest {
            index_sha256: sha256_hex_bytes(&fixture),
            index_bytes: fixture,
            ..manifest
        };
        manifest.dump_generation_id = bucket_dump_generation_id(&manifest);
        manifest.checksum = bucket_dump_manifest_checksum(&manifest).unwrap();
        assert_eq!(decode_index_bytes(installable_image(&manifest).unwrap()).unwrap().wal_resident_blocks,
            placements);
        engine.validate_bucket_dump_manifest(&manifest).unwrap();
        engine.install_bucket_dump_manifest(&manifest).unwrap();
        let read_all = |engine: &TemporalEngine| {
            for (key, value) in pairs {
                let got = engine.execute(ExecuteRequest { shard_id: 1,
                    command: Command::StringGet { key: key.into() },
                });
                assert!(got.status.ok);
                assert_eq!(got.response, CommandResponse::Bytes { value: Some(value.to_vec()) });
            }
        };
        read_all(&engine);
        drop(engine);
        let reopened = open("reopened-cache");
        reopened.load_shard(1);
        read_all(&reopened);
    }

    #[test]
    fn placement_column_reader_accepts_only_the_explicit_codec_and_one_map() {
        let mut state = ShardState::default();
        state.applied_wal_sequence = Some(8);
        state.source_owner_range = Some((50, 75));
        let fixture = as_fixture(&state, &ROWS);
        let mut decoded = decode_index_bytes(&fixture).expect("explicit column version reads");
        assert_eq!(decoded.wal_resident_blocks, decode(&ROWS).unwrap());
        assert_eq!(decoded.applied_wal_sequence, state.applied_wal_sequence);
        assert_eq!(decoded.source_owner_range, state.source_owner_range);
        let ordinary = encode_index_bytes(&decoded);
        assert_eq!(ordinary[INDEX_CONTAINER_MAGIC.len()], INDEX_CODEC_ZSTD_DOCUMENT);
        assert_eq!(decode_index_bytes(&ordinary).unwrap().wal_resident_blocks, decoded.wal_resident_blocks);

        let mut wrong_codec = fixture.clone();
        wrong_codec[INDEX_CONTAINER_MAGIC.len()] = INDEX_CODEC_ZSTD_DOCUMENT;
        assert!(decode_index_bytes(&wrong_codec).is_err());
        let mut wrong_version = fixture;
        let at = INDEX_CONTAINER_MAGIC.len() + 1;
        wrong_version[at..at + INDEX_BINARY_VERSION_BYTES]
            .copy_from_slice(&SHARD_INDEX_FORMAT_VERSION.to_be_bytes());
        assert!(decode_index_bytes(&wrong_version).is_err());
        assert!(decode_index_bytes(&as_fixture(&decoded, &ROWS)).unwrap_err().contains("both legacy"));
        decoded.wal_resident_blocks.clear();
        assert!(decode_index_bytes(&as_fixture(&decoded, &ROWS[..ROWS.len() - 1])).is_err());
    }

    #[test]
    fn column_payload_bounds_and_exact_locators() {
        let columns = ROWS;
        let expected = BTreeMap::from([
            (1, WalResidentBlock { log_id: 10, sequence: 7 }),
            (2, WalResidentBlock { log_id: 9, sequence: 8 }),
        ]);
        assert_eq!(decode(&columns), Some(expected));
        for end in 0..columns.len() {
            assert!(decode(&columns[..end]).is_none());
        }
        let mut duplicate = columns;
        duplicate[9] = 1;
        assert!(decode(&duplicate).is_none());
        let mut raw = Vec::from((columns.len() as u32).to_be_bytes());
        raw.extend(columns);
        assert!(split_payload(&raw).is_err(), "a shard image is mandatory");
        raw.extend_from_slice(b"body");
        assert_eq!(split_payload(&raw), Ok((columns.as_slice(), b"body".as_slice())));
        raw[0] = 255;
        assert!(split_payload(&raw).is_err(), "length cannot exceed the decompressed payload");
    }
}
