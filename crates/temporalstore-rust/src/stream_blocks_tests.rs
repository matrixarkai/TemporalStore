// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

fn payload(seed: usize, len: usize) -> Vec<u8> {
    (0..len).map(|i| ((seed * 31 + i * 7) % 251) as u8).collect()
}

struct Built {
    bytes: Vec<u8>,
    records: Vec<(u64, Vec<u8>)>,
    end: u64,
}

fn build(sizes: &[usize]) -> Built {
    let mut writer = BlockWriter::new(0, 7);
    let mut records = Vec::new();
    for (index, &len) in sizes.iter().enumerate() {
        let data = payload(index + 1, len);
        let id = writer.append(&data);
        records.push((id, data));
    }
    let end = writer.offset();
    Built { bytes: writer.take(), records, end }
}

/// The logical offset just past the last byte of the record at `id` with `payload_len` bytes.
fn after_last_byte(id: u64, payload_len: usize) -> u64 {
    let header = prost::encoding::encoded_len_varint(payload_len as u64) + 4;
    let mut position = id as usize;
    let mut left = header + payload_len;
    while left > 0 {
        if position % BLOCK_SIZE == DATA_SIZE {
            position += FOOTER_SIZE;
        }
        let data_end = (position / BLOCK_SIZE) * BLOCK_SIZE + DATA_SIZE;
        let take = left.min(data_end - position);
        position += take;
        left -= take;
    }
    position as u64
}

const MIXED: [usize; 8] = [1, 100, 5_000, DATA_SIZE - 9, DATA_SIZE, 300_000, 2, 70_000];

#[test]
fn records_of_every_shape_read_back_with_their_logical_offsets_as_ids() {
    let built = build(&MIXED);
    let scanned = scan(&built.bytes).expect("a stream just written scans");
    assert_eq!(scanned.records, built.records, "every record, with the id the writer gave it");
    assert_eq!(scanned.end, built.end, "the scan ends where the writer's offset is");
    let ids: Vec<u64> = built.records.iter().map(|(id, _)| *id).collect();
    assert!(ids.windows(2).all(|pair| pair[0] < pair[1]), "ids increase: {ids:?}");
    assert!(built.bytes.len() > 4 * BLOCK_SIZE, "DENOMINATOR: the stream spans several blocks, {} bytes", built.bytes.len());
    for (id, data) in &built.records {
        assert_eq!(read_record(&built.bytes, *id).unwrap().as_deref(), Some(&data[..]), "read_record at {id}");
    }
}

#[test]
fn a_header_that_cannot_fit_before_the_footer_moves_the_record_to_the_next_block() {
    // The first record fills the block to `room` bytes short of its footer; the second's header is
    // five bytes. With 1..=4 bytes left it cannot fit and pads; with 5 it fits.
    for room in 1..=5usize {
        let first = DATA_SIZE - room - 7;
        let built = build(&[first, 100]);
        let second = built.records[1].0;
        if room < 5 {
            assert_eq!(second, BLOCK_SIZE as u64, "room {room}: the record starts the next block");
        } else {
            assert_eq!(second, (DATA_SIZE - room) as u64, "room {room}: the header fits, the payload spills over");
        }
        let scanned = scan(&built.bytes).unwrap();
        assert_eq!(scanned.records, built.records, "room {room}");
    }
}

#[test]
fn a_torn_tail_at_any_cut_leaves_exactly_the_whole_records_and_no_error() {
    let sizes = [300, 70_000, 200, 140_000, 50];
    let built = build(&sizes);
    let mut cuts: Vec<usize> = (0..built.bytes.len()).step_by(997).collect();
    for block in 1..=built.bytes.len() / BLOCK_SIZE {
        let boundary = block * BLOCK_SIZE;
        cuts.extend((boundary.saturating_sub(FOOTER_SIZE + 3)..=boundary + 3).filter(|cut| *cut <= built.bytes.len()));
    }
    for (id, data) in &built.records {
        let end = after_last_byte(*id, data.len()) as usize;
        cuts.extend([end - 1, end, end + 1].into_iter().filter(|cut| *cut <= built.bytes.len()));
    }
    assert!(cuts.len() > 400, "DENOMINATOR: {} cuts", cuts.len());
    for cut in cuts {
        let scanned = scan(&built.bytes[..cut]).unwrap_or_else(|error| panic!("cut {cut}: {error:?}"));
        let whole = built
            .records
            .iter()
            .filter(|(id, data)| after_last_byte(*id, data.len()) as usize <= cut)
            .count();
        assert_eq!(scanned.records.len(), whole, "cut {cut}");
        assert_eq!(scanned.records[..], built.records[..whole], "cut {cut}");
    }
}

#[test]
fn a_flipped_payload_byte_is_data_loss_in_the_open_block_and_a_bad_footer_in_a_complete_one() {
    let built = build(&[100, 200_000, 300]);
    let (second, third) = (built.records[1].0 as usize, built.records[2].0);
    assert!(built.bytes.len() > BLOCK_SIZE && built.bytes.len() < 2 * BLOCK_SIZE, "DENOMINATOR: block 0 is complete, block 1 is open");
    let mut open = built.bytes.clone();
    open[third as usize + 5 + 10] ^= 0x01;
    assert_eq!(scan(&open), Err(StreamError::DataLoss { id: third }), "the third record sits in the open block");
    let mut spanning = built.bytes.clone();
    spanning[BLOCK_SIZE + 50] ^= 0x01;
    assert_eq!(scan(&spanning), Err(StreamError::DataLoss { id: second as u64 }), "the second record's tail is in the open block");
    let mut complete = built.bytes.clone();
    complete[second + 20] ^= 0x01;
    assert!(
        matches!(scan(&complete), Err(StreamError::BadFooter { block: 0, .. })),
        "a flipped byte in a complete block no longer matches its footer: {:?}",
        scan(&complete)
    );
}

#[test]
fn a_damaged_footer_is_refused() {
    let built = build(&[100, 200_000, 300]);
    for at in [BLOCK_SIZE - 1, BLOCK_SIZE - 5, BLOCK_SIZE - 9, BLOCK_SIZE - 20, DATA_SIZE + 100] {
        let mut damaged = built.bytes.clone();
        damaged[at] ^= 0x40;
        assert!(
            matches!(scan(&damaged), Err(StreamError::BadFooter { block: 0, .. })),
            "a flipped byte at {at} in block 0's footer: {:?}",
            scan(&damaged)
        );
    }
}

#[test]
fn a_footer_names_its_block_and_the_record_that_spans_it() {
    let built = build(&[100, 200_000, 300]);
    let footer = decode_footer(&built.bytes[..BLOCK_SIZE], 0).unwrap();
    let second = built.records[1].0;
    assert_eq!(footer.block_number, 0);
    assert_eq!(footer.block_end, BLOCK_SIZE as u64);
    assert_eq!(footer.client_token, 7);
    assert_eq!(footer.last_record_offset, second, "the last record to start in block 0");
    assert_eq!(footer.last_record_sequence, 2);
    let header = prost::encoding::encoded_len_varint(200_000) as u64 + 4;
    let put_in_block_zero = DATA_SIZE as u64 - second;
    assert_eq!(footer.last_record_left_size, header + 200_000 - put_in_block_zero, "what is still to come after the footer");
}

#[test]
fn handing_out_bytes_between_appends_changes_nothing_a_reader_sees() {
    let sizes = [300, 70_000, 200, 140_000, 50, 90_000];
    let whole = build(&sizes);
    let mut writer = BlockWriter::new(0, 7);
    let mut bytes = Vec::new();
    let mut ids = Vec::new();
    for (index, &len) in sizes.iter().enumerate() {
        ids.push(writer.append(&payload(index + 1, len)));
        bytes.extend(writer.take());
    }
    assert_eq!(ids, whole.records.iter().map(|(id, _)| *id).collect::<Vec<_>>(), "the same ids");
    assert_eq!(bytes.len(), whole.bytes.len(), "the same length");
    let scanned = scan(&bytes).expect("every footer checks, though blocks were handed out part-filled");
    assert_eq!(scanned.records, whole.records);
}

#[test]
fn a_stored_crc_of_zero_is_not_checked_and_any_other_mismatch_is_data_loss() {
    let built = build(&[40]);
    let id = built.records[0].0 as usize;
    let crc_at = id + 1; // a one-byte length, then the four CRC bytes
    let mut zero = built.bytes.clone();
    zero[crc_at..crc_at + 4].copy_from_slice(&[0, 0, 0, 0]);
    zero[crc_at + 4 + 3] ^= 0x01;
    let scanned = scan(&zero).expect("a stored CRC of 0 means the record is not checked");
    assert_eq!(scanned.records.len(), 1, "the record comes back as it is");
    assert_ne!(scanned.records[0].1, built.records[0].1, "damaged, and not noticed");
    let mut wrong = built.bytes.clone();
    wrong[crc_at] ^= 0x01;
    assert_eq!(scan(&wrong), Err(StreamError::DataLoss { id: id as u64 }), "a non-zero CRC that does not match fails");
    assert_eq!(read_record(&wrong, id as u64), Err(StreamError::DataLoss { id: id as u64 }));
    assert_eq!(read_record(&zero, id as u64).unwrap().map(|data| data.len()), Some(40));
}

#[test]
fn a_read_of_a_known_size_refuses_a_header_that_declares_another() {
    let built = build(&[40, 200_000]);
    for (id, data) in &built.records {
        assert_eq!(read_record_exact(&built.bytes, *id, data.len()).unwrap().as_deref(), Some(&data[..]));
        assert_eq!(read_record_exact(&built.bytes, *id, data.len() + 1), Err(StreamError::DataLoss { id: *id }));
        assert_eq!(read_record_exact(&built.bytes, *id, data.len() - 1), Err(StreamError::DataLoss { id: *id }));
    }
}

#[test]
fn a_seek_starts_one_block_early_and_returns_the_first_record_at_or_after_the_offset() {
    let sizes = [300, 70_000, 200, 140_000, 50, 90_000, 400, 130_000];
    let built = build(&sizes);
    assert!(built.bytes.len() > 4 * BLOCK_SIZE, "DENOMINATOR: several blocks");
    for (index, (id, _)) in built.records.iter().enumerate() {
        let from_id = scan_from(&built.bytes, *id).unwrap();
        assert_eq!(from_id.records[..], built.records[index..], "a seek to record {index}'s own offset");
        let after = scan_from(&built.bytes, id + 1).unwrap();
        assert_eq!(after.records[..], built.records[index + 1..], "a seek one byte past record {index}");
    }
    let beyond = scan_from(&built.bytes, built.end + 3 * BLOCK_SIZE as u64).unwrap();
    assert!(beyond.records.is_empty(), "a seek past the end finds nothing");
    for block in 1..=built.bytes.len() / BLOCK_SIZE {
        let start = (block * BLOCK_SIZE) as u64;
        let expect: Vec<_> = built.records.iter().filter(|(id, _)| *id >= start).cloned().collect();
        assert_eq!(scan_from(&built.bytes, start).unwrap().records, expect, "a seek to the start of block {block}");
    }
}

#[test]
fn a_range_includes_both_of_its_ends() {
    let built = build(&[300, 70_000, 200, 140_000, 50]);
    let (first, last) = (built.records[1].0, built.records[3].0);
    let got = scan_range(&built.bytes, first, last).unwrap();
    assert_eq!(got[..], built.records[1..=3], "a record at either end is in");
    let inside = scan_range(&built.bytes, first + 1, last - 1).unwrap();
    assert_eq!(inside[..], built.records[2..=2], "one past the first and one before the last leave only the middle");
}

#[test]
fn a_record_that_ends_exactly_at_the_end_of_a_blocks_data_is_followed_by_the_next_block() {
    // A three-byte length makes a seven-byte header, so this record fills block 0's data exactly.
    let first = DATA_SIZE - 7;
    let built = build(&[first, 100, 5]);
    let ids: Vec<u64> = built.records.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids[0], 0);
    assert_eq!(ids[1], BLOCK_SIZE as u64, "the next record starts after the footer, not inside it");
    assert_eq!(after_last_byte(0, first), DATA_SIZE as u64, "DENOMINATOR: the first record ends exactly where the data does");
    assert_eq!(scan(&built.bytes).unwrap().records, built.records, "the same ids and bytes");
    // Cut at the end of the data (footer not written), inside the footer, and at the end of the block.
    for cut in [DATA_SIZE, DATA_SIZE + 1, DATA_SIZE + FOOTER_SIZE - 1, BLOCK_SIZE] {
        let scanned = scan(&built.bytes[..cut]).unwrap_or_else(|error| panic!("cut {cut}: {error:?}"));
        assert_eq!(scanned.records[..], built.records[..1], "cut {cut}: the record that ended the data is whole");
    }
    let tail = scan_from(&built.bytes, BLOCK_SIZE as u64).unwrap();
    assert_eq!(tail.records[..], built.records[1..], "a seek to the start of block 1 finds the next records");
}
