// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Records in blocks: the on-disk shape every stream of ours moves onto, one stream at a time.
//!
//! A stream is a sequence of 128 KiB blocks. A block holds record bytes and ends in a 128-byte
//! footer. A record is a varint length, the CRC32C of its payload as four little-endian bytes,
//! then the payload. A record may span blocks, with a footer between its fragments. Its header is
//! never split: when the header cannot fit before the footer, the rest of the block is zero-padded
//! and the record starts in the next one. A record's payload is never empty, so a zero first byte
//! where a record should start is padding.
//!
//! A record's id is the LOGICAL byte offset of its header: footers and padding count, so ids are
//! positions in one unbroken byte stream and a block is `id / BLOCK_SIZE`.
//!
//! The footer is a protobuf message, zero-padded in front and ended by an 8-byte trailer (the
//! message size and its CRC32C, both little-endian). It records the block's number and end, a CRC32C
//! over the block's record bytes, the last record that starts in the block with how many of its
//! bytes are still to come, the writer's token and the truncation mark.
//!
//! A stored CRC of 0 means "not checked": a record carrying it is returned as it is, and a mismatch
//! is DataLoss only when the stored CRC is not 0.
//!
//! SEEKING to an offset starts one block early: the earlier block's footer says how much of a
//! record that began there is still to come, and those bytes are skipped, so the first record
//! returned is the first one at or after the offset. Both bounds of a range are inclusive.
//!
//! LOADING: a complete block must carry a footer that checks. Reading records forward, bytes that
//! end before a record does leave that record out (a torn tail is not an error and is never
//! rewritten); a complete record whose CRC does not match is an error.
#![allow(dead_code)] // each stream starts using this as it moves onto it

use prost::Message;

pub(crate) const BLOCK_SIZE: usize = 128 << 10;
pub(crate) const FOOTER_SIZE: usize = 128;
pub(crate) const DATA_SIZE: usize = BLOCK_SIZE - FOOTER_SIZE;
const TRAILER_SIZE: usize = 8;
const MAGIC: u32 = 0x3142_5354; // "TSB1"
const VERSION: u32 = 1;
/// "No record starts in this block" in the footer's last-record offset.
const NO_RECORD: u64 = u64::MAX;

#[derive(Clone, Debug, PartialEq, Message)]
#[allow(clippy::derive_partial_eq_without_eq)]
struct BlockFooter {
    #[prost(fixed32, tag = "1")]
    magic: u32,
    #[prost(fixed32, tag = "2")]
    version: u32,
    #[prost(fixed64, tag = "3")]
    timestamp_ms: u64,
    /// CRC32C over the block's record bytes (everything before the footer).
    #[prost(fixed32, tag = "4")]
    block_crc: u32,
    #[prost(fixed64, tag = "5")]
    block_number: u64,
    /// Logical offset just past this block, footer included.
    #[prost(fixed64, tag = "6")]
    block_end: u64,
    /// Logical offset of the last record whose header starts in this block, or `NO_RECORD`.
    #[prost(fixed64, tag = "7")]
    last_record_offset: u64,
    /// Bytes still to come, after this block's end, of the record in progress at its end (header
    /// and payload; 0 when none is): a seek skips them. Set even when that record began in an
    /// earlier block.
    #[prost(fixed64, tag = "8")]
    last_record_left_size: u64,
    #[prost(fixed64, tag = "9")]
    last_record_sequence: u64,
    #[prost(fixed64, tag = "10")]
    client_token: u64,
    #[prost(fixed64, tag = "11")]
    truncated_offset: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum StreamError {
    /// A complete block whose footer does not check, or does not agree with its place.
    BadFooter { block: u64, why: &'static str },
    /// A complete record whose payload does not match its CRC32C.
    DataLoss { id: u64 },
}

/// Builds the bytes of a stream. Appends are buffered in `bytes`; `take` hands out what has been
/// built so far, including a partly filled last block, which has no footer until it fills.
pub(crate) struct BlockWriter {
    /// Logical offset of the first byte this writer produces (a multiple of BLOCK_SIZE).
    base: u64,
    token: u64,
    truncated_offset: u64,
    sequence: u64,
    bytes: Vec<u8>,
    /// Record bytes in the current block so far.
    in_block: usize,
    crc: u32,
    /// The last record starting in the current block, if any: (offset, sequence).
    last_start: Option<(u64, u64)>,
    /// Bytes of the record being written that have not been put yet.
    record_left: u64,
}

impl BlockWriter {
    pub(crate) fn new(base: u64, token: u64) -> Self {
        assert_eq!(base % BLOCK_SIZE as u64, 0, "a stream starts on a block");
        Self {
            base,
            token,
            truncated_offset: 0,
            sequence: 0,
            bytes: Vec::new(),
            in_block: 0,
            crc: 0,
            last_start: None,
            record_left: 0,
        }
    }

    /// Logical offset of the next byte to be written.
    pub(crate) fn offset(&self) -> u64 {
        self.base + self.bytes.len() as u64
    }

    pub(crate) fn set_truncated_offset(&mut self, offset: u64) {
        self.truncated_offset = offset;
    }

    /// Append one record and answer its id. The payload must not be empty.
    pub(crate) fn append(&mut self, payload: &[u8]) -> u64 {
        assert!(!payload.is_empty(), "a record is never empty");
        let mut header = Vec::with_capacity(9);
        prost::encoding::encode_varint(payload.len() as u64, &mut header);
        header.extend_from_slice(&crate::checksum::crc32c(payload).to_le_bytes());
        if DATA_SIZE - self.in_block < header.len() {
            self.pad_and_seal();
        }
        let id = self.offset();
        self.sequence += 1;
        self.last_start = Some((id, self.sequence));
        self.record_left = (header.len() + payload.len()) as u64;
        self.put(&header);
        self.put(payload);
        id
    }

    /// Hand out everything built so far.
    pub(crate) fn take(&mut self) -> Vec<u8> {
        self.base += self.bytes.len() as u64;
        std::mem::take(&mut self.bytes)
    }

    fn pad_and_seal(&mut self) {
        let pad = DATA_SIZE - self.in_block;
        self.bytes.resize(self.bytes.len() + pad, 0);
        self.crc = crc32c::crc32c_append(self.crc, &vec![0u8; pad]);
        self.in_block = DATA_SIZE;
        self.seal();
    }

    fn put(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let room = DATA_SIZE - self.in_block;
            let n = room.min(data.len());
            self.bytes.extend_from_slice(&data[..n]);
            self.crc = crc32c::crc32c_append(self.crc, &data[..n]);
            self.in_block += n;
            self.record_left -= n as u64;
            data = &data[n..];
            if self.in_block == DATA_SIZE {
                self.seal();
            }
        }
    }

    /// Write the footer of the full block and start the next.
    fn seal(&mut self) {
        debug_assert_eq!(self.in_block, DATA_SIZE);
        // From the logical offset, not from `bytes`: `take` may have handed out part of this block.
        let block_start = self.offset() - DATA_SIZE as u64;
        let footer = BlockFooter {
            magic: MAGIC,
            version: VERSION,
            timestamp_ms: now_ms(),
            block_crc: self.crc,
            block_number: block_start / BLOCK_SIZE as u64,
            block_end: block_start + BLOCK_SIZE as u64,
            last_record_offset: self.last_start.map_or(NO_RECORD, |(offset, _)| offset),
            last_record_left_size: self.record_left,
            last_record_sequence: self.last_start.map_or(0, |(_, sequence)| sequence),
            client_token: self.token,
            truncated_offset: self.truncated_offset,
        };
        let message = footer.encode_to_vec();
        debug_assert!(message.len() + TRAILER_SIZE <= FOOTER_SIZE);
        let pad = FOOTER_SIZE - TRAILER_SIZE - message.len();
        self.bytes.resize(self.bytes.len() + pad, 0);
        self.bytes.extend_from_slice(&message);
        self.bytes.extend_from_slice(&(message.len() as u32).to_le_bytes());
        self.bytes.extend_from_slice(&crate::checksum::crc32c(&message).to_le_bytes());
        self.in_block = 0;
        self.crc = 0;
        self.last_start = None;
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

/// What reading a stream's bytes forward found.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Scan {
    /// Every whole record: its id and a copy of its payload (a payload that spans blocks is not
    /// contiguous in the bytes).
    pub(crate) records: Vec<(u64, Vec<u8>)>,
    /// Logical offset just past the last whole record (past its block's footer when that record
    /// ended the block's data): where the next record may start. The bytes beyond it, if any, are
    /// a torn tail and are left where they are.
    pub(crate) end: u64,
}

fn decode_footer(block: &[u8], number: u64) -> Result<BlockFooter, StreamError> {
    let bad = |why| StreamError::BadFooter { block: number, why };
    let footer = &block[DATA_SIZE..];
    let size = u32::from_le_bytes(footer[FOOTER_SIZE - 8..FOOTER_SIZE - 4].try_into().expect("four bytes")) as usize;
    let crc = u32::from_le_bytes(footer[FOOTER_SIZE - 4..].try_into().expect("four bytes"));
    if size == 0 || size + TRAILER_SIZE > FOOTER_SIZE {
        return Err(bad("the footer's message size is out of range"));
    }
    let message = &footer[FOOTER_SIZE - TRAILER_SIZE - size..FOOTER_SIZE - TRAILER_SIZE];
    if crate::checksum::crc32c(message) != crc {
        return Err(bad("the footer's own CRC does not match"));
    }
    let decoded = BlockFooter::decode(message).map_err(|_| bad("the footer does not decode"))?;
    if decoded.magic != MAGIC || decoded.version != VERSION {
        return Err(bad("the footer's magic or version is wrong"));
    }
    if decoded.block_number != number || decoded.block_end != (number + 1) * BLOCK_SIZE as u64 {
        return Err(bad("the footer is for another place"));
    }
    if decoded.block_crc != crate::checksum::crc32c(&block[..DATA_SIZE]) {
        return Err(bad("the block's CRC does not match its bytes"));
    }
    Ok(decoded)
}

/// Read a stream from its first byte (offset 0, a block boundary) to the end of `bytes`.
pub(crate) fn scan(bytes: &[u8]) -> Result<Scan, StreamError> {
    scan_from(bytes, 0)
}

/// Logical offset `n` data bytes after `from`, stepping over footers.
fn advance(mut from: usize, mut n: usize) -> usize {
    while n > 0 {
        if from % BLOCK_SIZE == DATA_SIZE {
            from += FOOTER_SIZE;
        }
        let data_end = (from / BLOCK_SIZE) * BLOCK_SIZE + DATA_SIZE;
        let step = n.min(data_end - from);
        from += step;
        n -= step;
    }
    from
}

/// Read the records at or after `start`, to the end of `bytes`. Reading begins one block before
/// `start`'s block, whose footer says how much of a spanning record is still to come there.
pub(crate) fn scan_from(bytes: &[u8], start: u64) -> Result<Scan, StreamError> {
    let start = start as usize;
    let first_block = (start / BLOCK_SIZE).saturating_sub(1);
    // Every complete block from there must carry a footer that checks, whatever the records say.
    let complete = bytes.len() / BLOCK_SIZE;
    for number in first_block..complete {
        decode_footer(&bytes[number * BLOCK_SIZE..(number + 1) * BLOCK_SIZE], number as u64)?;
    }
    let mut records = Vec::new();
    let mut at = 0usize; // logical offset of the next record
    if start / BLOCK_SIZE > 0 {
        let before = start / BLOCK_SIZE - 1;
        if before >= complete {
            return Ok(Scan { records, end: bytes.len() as u64 }); // `start` is past what there is
        }
        let footer = decode_footer(&bytes[before * BLOCK_SIZE..(before + 1) * BLOCK_SIZE], before as u64)?;
        at = advance((before + 1) * BLOCK_SIZE, footer.last_record_left_size as usize);
    }
    let mut end = at as u64;
    loop {
        if at % BLOCK_SIZE == DATA_SIZE {
            at += FOOTER_SIZE; // a block that filled exactly: the footer comes first
        }
        if at >= bytes.len() {
            break;
        }
        if bytes[at] == 0 {
            // Padding to the end of the block.
            at = (at / BLOCK_SIZE + 1) * BLOCK_SIZE;
            end = at as u64;
            continue;
        }
        let block_data_end = (at / BLOCK_SIZE) * BLOCK_SIZE + DATA_SIZE;
        let header_room = &bytes[at..bytes.len().min(block_data_end)];
        let mut cursor: &[u8] = header_room;
        let Ok(length) = prost::encoding::decode_varint(&mut cursor) else {
            break; // torn inside the length
        };
        let varint_len = header_room.len() - cursor.len();
        if cursor.len() < 4 {
            break; // torn inside the checksum
        }
        let expected = u32::from_le_bytes(cursor[..4].try_into().expect("four bytes"));
        let header_len = varint_len + 4;
        let Some(payload) = gather(bytes, at + header_len, length as usize) else {
            break; // torn inside the payload
        };
        if expected != 0 && crate::checksum::crc32c(&payload.0) != expected {
            return Err(StreamError::DataLoss { id: at as u64 });
        }
        if at >= start {
            records.push((at as u64, payload.0));
        }
        at = payload.1;
        end = at as u64;
    }
    Ok(Scan { records, end })
}

/// `length` payload bytes starting at logical offset `from`, skipping footers, and the logical
/// offset just past them. `None` when the bytes end first. A payload that ends exactly where a
/// block's records end is followed by that block's footer, which the offset steps over.
fn gather(bytes: &[u8], mut from: usize, length: usize) -> Option<(Vec<u8>, usize)> {
    // Not `with_capacity(length)`: the length is a number read off a file, and a corrupt one must
    // end as a torn tail, not as an allocation.
    let mut out = Vec::new();
    while out.len() < length {
        if from % BLOCK_SIZE == DATA_SIZE {
            from += FOOTER_SIZE;
        }
        let block_data_end = (from / BLOCK_SIZE) * BLOCK_SIZE + DATA_SIZE;
        let take = (length - out.len()).min(block_data_end - from);
        let stop = from + take;
        if stop > bytes.len() {
            return None;
        }
        out.extend_from_slice(&bytes[from..stop]);
        from = stop;
    }
    if from % BLOCK_SIZE == DATA_SIZE {
        from += FOOTER_SIZE;
    }
    Some((out, from))
}

/// The payload of the record whose header starts at logical offset `id`. `None` when the bytes end
/// before it does; an error when its CRC does not match.
pub(crate) fn read_record(bytes: &[u8], id: u64) -> Result<Option<Vec<u8>>, StreamError> {
    let at = id as usize;
    if at >= bytes.len() {
        return Ok(None);
    }
    let block_data_end = (at / BLOCK_SIZE) * BLOCK_SIZE + DATA_SIZE;
    let header_room = &bytes[at..bytes.len().min(block_data_end)];
    let mut cursor: &[u8] = header_room;
    let Ok(length) = prost::encoding::decode_varint(&mut cursor) else {
        return Ok(None);
    };
    let varint_len = header_room.len() - cursor.len();
    if cursor.len() < 4 {
        return Ok(None);
    }
    let expected = u32::from_le_bytes(cursor[..4].try_into().expect("four bytes"));
    let Some((payload, _)) = gather(bytes, at + varint_len + 4, length as usize) else {
        return Ok(None);
    };
    if expected != 0 && crate::checksum::crc32c(&payload) != expected {
        return Err(StreamError::DataLoss { id });
    }
    Ok(Some(payload))
}

/// As `read_record`, for a caller that knows the record's exact size: a header that declares any
/// other length is DataLoss.
pub(crate) fn read_record_exact(bytes: &[u8], id: u64, size: usize) -> Result<Option<Vec<u8>>, StreamError> {
    match read_record(bytes, id)? {
        Some(payload) if payload.len() != size => Err(StreamError::DataLoss { id }),
        other => Ok(other),
    }
}

/// The records whose ids lie in `start..=end`: both bounds are inclusive.
pub(crate) fn scan_range(bytes: &[u8], start: u64, end: u64) -> Result<Vec<(u64, Vec<u8>)>, StreamError> {
    let mut scanned = scan_from(bytes, start)?.records;
    scanned.retain(|(id, _)| *id <= end);
    Ok(scanned)
}

#[cfg(test)]
#[path = "stream_blocks_tests.rs"]
mod tests;
