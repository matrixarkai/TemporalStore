// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Independently compressed carried blocks in an otherwise unchanged protobuf stream.
//! The directory is a Zstd skippable frame. Existing streaming readers skip it and
//! concatenate the following frames into exactly the original record bytes.

use super::*;
use std::collections::VecDeque;
use std::io::{self, Read, Seek, SeekFrom};
use std::sync::Arc;

const SKIP_MAGIC: u32 = 0x184d2a5e;
const INDEX_MAGIC: &[u8; 4] = b"TSIX";
const PACKED_INDEX_MAGIC: &[u8; 4] = b"TSI2";
const GROUP_BYTES: usize = 4096;
const MAX_DIRECTORY_BYTES: usize = 512 * 1024;
const CACHE_BYTES: usize = 4 * 1024 * 1024;
// A full 16 MiB KV upload also carries protobuf command and block metadata.
const MAX_PACKED_DECODED_BYTES: usize = MAX_REUSED_INFLATE_BYTES + 64 * 1024;

#[derive(Clone, PartialEq, Message)]
struct Frame {
    #[prost(uint32, tag = "1")]
    encoded: u32,
    #[prost(uint32, tag = "2")]
    decoded: u32,
    #[prost(fixed32, tag = "3")]
    checksum: u32,
    #[prost(uint32, tag = "4")]
    packed_value_bytes: u32,
}

#[derive(Clone, PartialEq, Message)]
struct Block {
    #[prost(uint32, tag = "1")]
    frame: u32,
    #[prost(uint32, tag = "2")]
    start: u32,
    #[prost(uint32, tag = "3")]
    length: u32,
}

#[derive(Clone, PartialEq, Message)]
struct Directory {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(uint64, tag = "2")]
    shard: u64,
    #[prost(uint64, tag = "3")]
    sequence: u64,
    #[prost(message, repeated, tag = "4")]
    frames: Vec<Frame>,
    #[prost(message, repeated, tag = "5")]
    blocks: Vec<Block>,
}

fn enabled() -> bool {
    !matches!(
        std::env::var("TS_WAL_INDEXED_BLOCKS")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "0" | "false" | "no" | "off"
    )
}

pub(super) fn eligible(record: &WriteAheadLogRecord, length: usize) -> bool {
    record.staged_blocks.len() >= 8
        && length >= 64 * 1024
        && length <= MAX_REUSED_INFLATE_BYTES
        && enabled()
}

fn compress_frame(
    bytes: &[u8],
    output: &mut Vec<u8>,
    frames: &mut Vec<Frame>,
) -> Result<(), String> {
    RECORD_COMPRESSOR.with(|cell| {
        let mut slot = cell.borrow_mut();
        if slot.is_none() {
            *slot =
                Some(zstd::bulk::Compressor::new(COMPRESSION_LEVEL).map_err(|e| e.to_string())?);
        }
        let start = output.len();
        let bound = zstd::zstd_safe::compress_bound(bytes.len());
        output.reserve(bound);
        // The prefix is already initialized. Zstd extends the vector only over
        // the bytes it writes after the cursor.
        let mut destination = std::io::Cursor::new(&mut *output);
        destination.set_position(start as u64);
        let length = slot
            .as_mut()
            .unwrap()
            .compress_to_buffer(bytes, &mut destination)
            .map_err(|e| e.to_string())?;
        frames.push(Frame {
            encoded: length as u32,
            decoded: bytes.len() as u32,
            checksum: crate::checksum::crc32c(&output[start..]),
            packed_value_bytes: 0,
        });
        Ok(())
    })
}

fn encode_parallel_large_blocks(
    blocks: &[StagedBlock],
    output: &mut Vec<u8>,
    directory: &mut Directory,
) -> Result<bool, String> {
    use std::sync::{atomic::Ordering, Mutex, OnceLock};

    static ENABLED: OnceLock<bool> = OnceLock::new();
    static ENCODER: Mutex<()> = Mutex::new(());
    const WORKERS: usize = 4;

    if !crate::env_flag::startup_value(&ENABLED, || {
        crate::env_flag::env_bool("TS_WAL_INDEXED_PARALLEL_COMPRESSION", false)
    }) || !stream_parallel_compression_enabled()
        || ACTIVE_CACHE_UPLOADS.load(Ordering::Relaxed) != 1
        || blocks.iter().any(|block| block.bytes.len() < 256 * 1024)
        || blocks.iter().map(|block| block.bytes.len()).sum::<usize>() < 8 * 1024 * 1024
    {
        return Ok(false);
    }
    let Ok(_one_encoder) = ENCODER.try_lock() else {
        return Ok(false);
    };

    // A large block occupies its own frame in the existing serial layout.
    // Reserve disjoint slots, then compact the exact frame lengths in order.
    let decoded = blocks
        .iter()
        .map(|block| {
            crate::raft::wal_proto::len_delimited_len(6, staged_block_body_len(block, None))
        })
        .collect::<Vec<_>>();
    let mut lengths = vec![0; blocks.len()];
    let bounds = decoded
        .iter()
        .copied()
        .map(zstd::zstd_safe::compress_bound)
        .collect::<Vec<_>>();
    let start = output.len();
    output.resize(start + bounds.iter().sum::<usize>(), 0);
    let group = blocks.len().div_ceil(WORKERS);
    let done = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(WORKERS);
        let mut unused_output = &mut output[start..];
        for ((blocks, bounds), lengths) in blocks
            .chunks(group)
            .zip(bounds.chunks(group))
            .zip(lengths.chunks_mut(group))
        {
            let (mut buf, rest) = unused_output.split_at_mut(bounds.iter().sum());
            unused_output = rest;
            let handle = std::thread::Builder::new()
                .name("wal-indexed-compress".into())
                .spawn_scoped(scope, move || -> Result<(), String> {
                    let mut compressor = zstd::bulk::Compressor::new(COMPRESSION_LEVEL)
                        .map_err(|error| error.to_string())?;
                    let mut scratch = Vec::new();
                    for ((block, &bound), length) in blocks.iter().zip(bounds).zip(lengths) {
                        let (slot, rest) = buf.split_at_mut(bound);
                        buf = rest;
                        scratch.clear();
                        crate::raft::wal_proto::put_staged_block(6, block, None, &mut scratch);
                        *length = compressor
                            .compress_to_buffer(&scratch, slot)
                            .map_err(|error| error.to_string())?;
                    }
                    Ok(())
                });
            match handle {
                Ok(handle) => handles.push(handle),
                Err(_) => return Ok(false),
            }
        }
        for worker in handles {
            worker
                .join()
                .map_err(|_| "indexed WAL compressor panicked".to_owned())??;
        }
        Ok::<_, String>(true)
    })?;
    if !done {
        output.truncate(start);
        return Ok(false);
    }

    let mut cursor = start;
    let mut slot = start;
    for (((block, &decoded), encoded), bound) in
        blocks.iter().zip(&decoded).zip(lengths).zip(bounds)
    {
        output.copy_within(slot..slot + encoded, cursor);
        let body = staged_block_body_len(block, None);
        directory.blocks.push(Block {
            frame: directory.frames.len() as u32,
            start: (decoded - body) as u32,
            length: body as u32,
        });
        directory.frames.push(Frame {
            encoded: encoded as u32,
            decoded: decoded as u32,
            checksum: crate::checksum::crc32c(&output[cursor..cursor + encoded]),
            packed_value_bytes: 0,
        });
        cursor += encoded;
        slot += bound;
    }
    output.truncate(cursor);
    crate::durability_metrics::record_scan("wal_indexed_parallel_compression", 1);
    Ok(true)
}

pub(super) fn encode(
    record: &WriteAheadLogRecord,
    parts: &RecordParts<'_>,
    out: &mut Vec<u8>,
    frame_headroom: usize,
) -> Result<usize, String> {
    ENCODE_SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        scratch.clear();
        let result = (|| {
            let mut directory = Directory {
                version: 1,
                shard: record.shard_id,
                sequence: record.sequence,
                frames: Vec::new(),
                blocks: Vec::with_capacity(record.staged_blocks.len()),
            };
            let reserved = if frame_headroom == 0 {
                0
            } else {
                // Frame and Block each have three small-numbered fields. Include the
                // two bytes for the enclosing repeated message tag and length.
                const FRAME_ENTRY_BOUND: usize = 2 + 6 + 6 + 5;
                const BLOCK_ENTRY_BOUND: usize = 2 + 6 + 6 + 6;
                let blocks = record.staged_blocks.len();
                let directory_bound = directory.encoded_len() + INDEX_MAGIC.len()
                    + (blocks + 1) * FRAME_ENTRY_BOUND + blocks * BLOCK_ENTRY_BOUND;
                frame_headroom + 8 + directory_bound.min(MAX_DIRECTORY_BYTES)
            };
            out.resize(reserved, 0);
            parts.put_header(record, &mut scratch)?;
            compress_frame(&scratch, out, &mut directory.frames)?;
            scratch.clear();
            let parallel = frame_headroom != 0
                && encode_parallel_large_blocks(&record.staged_blocks, out, &mut directory)?;
            if !parallel {
                for block in &record.staged_blocks {
                    let body = staged_block_body_len(block, None);
                    let encoded = crate::raft::wal_proto::len_delimited_len(6, body);
                    if !scratch.is_empty() && scratch.len() + encoded > GROUP_BYTES {
                        compress_frame(&scratch, out, &mut directory.frames)?;
                        scratch.clear();
                    }
                    let start = scratch.len() + encoded - body;
                    directory.blocks.push(Block {
                        frame: directory.frames.len() as u32,
                        start: start as u32,
                        length: body as u32,
                    });
                    crate::raft::wal_proto::put_staged_block(6, block, None, &mut scratch);
                }
                if !scratch.is_empty() {
                    compress_frame(&scratch, out, &mut directory.frames)?;
                }
            }
            let size = directory.encoded_len() + INDEX_MAGIC.len();
            if size > MAX_DIRECTORY_BYTES {
                // Unusual records retain the existing writer rather than growing an unbounded directory.
                out.clear();
                scratch.clear();
                parts.put(record, &mut scratch)?;
                if !compress_payload_into(&scratch, out) {
                    // This path must stay Zstd under the caller's compressed marker.
                    out.clear();
                    compress_frame(&scratch, out, &mut Vec::new())?;
                }
                return Ok(0);
            }
            let prefix = size + 8;
            let start = if reserved != 0 {
                reserved - prefix
            } else {
                let length = out.len();
                out.resize(length + prefix, 0);
                out.copy_within(0..length, prefix);
                0
            };
            write_directory(&mut out[start..start + prefix], &directory, size)?;
            Ok(start)
        })();
        scratch.clear();
        if scratch.capacity() > MAX_ENCODE_SCRATCH_BYTES {
            *scratch = Vec::new();
        }
        result
    })
}

fn write_directory(out: &mut [u8], directory: &Directory, size: usize) -> Result<(), String> {
    out[..4].copy_from_slice(&SKIP_MAGIC.to_le_bytes());
    out[4..8].copy_from_slice(&(size as u32).to_le_bytes());
    let magic = if directory.version == 2 { PACKED_INDEX_MAGIC } else { INDEX_MAGIC };
    out[8..12].copy_from_slice(magic);
    directory.encode(&mut &mut out[12..]).map_err(|error| error.to_string())
}

pub(super) fn encode_packed(
    record: &WriteAheadLogRecord,
    parts: &RecordParts<'_>,
    out: &mut Vec<u8>,
) -> Result<Option<usize>, String> {
    static FULL_BATCH: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    let limit = if crate::env_flag::startup_value(&FULL_BATCH, || {
        crate::env_flag::env_bool("TS_WAL_PACKED_BF16_FULL_BATCH", false)
    }) {
        MAX_PACKED_DECODED_BYTES
    } else {
        MAX_REUSED_INFLATE_BYTES
    };
    if parts.len > limit || record.staged_blocks.len() < 2 {
        return Ok(None);
    }
    static SAMPLED_RESERVE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    let sampled_reserve = parts.len >= 8 * 1024 * 1024
        && crate::env_flag::startup_value(&SAMPLED_RESERVE, || {
            crate::env_flag::env_bool("TS_WAL_PACKED_BF16_SAMPLED_RESERVE", false)
        });
    let mut total_value_bytes = 0;
    let mut estimated_value_bytes = 0;
    let mut largest_row_headroom = 0;
    let Some(bases) = record.staged_blocks.iter().map(|block| {
        if block.element_name.is_some() {
            return None;
        }
        let (base, estimated) = super::bf16::sample_base(&block.bytes)?;
        if sampled_reserve {
            let bytes = block.bytes.len();
            total_value_bytes += bytes;
            estimated_value_bytes += estimated;
            largest_row_headroom = largest_row_headroom.max(bytes + bytes / 4 - estimated);
        }
        Some(base)
    }).collect::<Option<Vec<_>>>() else {
        return Ok(None);
    };
    // Keep one row's worst-case slack. If samples underestimate the record,
    // the encoder's per-row reserve still handles growth safely.
    let reserve = if sampled_reserve {
        parts.len - total_value_bytes + estimated_value_bytes
            + largest_row_headroom + total_value_bytes / 64
    } else {
        parts.len + parts.len / 4
    };
    encode_packed_values(record, parts, out, bases, reserve)
}

fn encode_packed_values(
    record: &WriteAheadLogRecord,
    parts: &RecordParts<'_>,
    out: &mut Vec<u8>,
    bases: Vec<u8>,
    reserve: usize,
) -> Result<Option<usize>, String> {
    let blocks = record.staged_blocks.len();
    // The directory protobuf has at most 25 bytes of scalar fields, plus up
    // to 25 bytes per frame and 20 per block including their message envelopes.
    let directory_headroom = 64 + blocks * 48;
    let frames_at = crate::log_framing::MAX_BINARY_HEADER_BYTES + 1 + directory_headroom;
    // A cold buffer otherwise grows once per few blocks and can move the
    // packed prefix each time. The worst-case packed value is five bytes
    // per pair of words. Keep the existing per-block capacity check for
    // the encoded header and for outliers.
    if parts.len >= 8 * 1024 * 1024 {
        let capacity = frames_at + reserve;
        if out.capacity() < capacity {
            out.reserve_exact(capacity - out.len());
        }
    }
    out.resize(frames_at, 0);
    let mut directory = Directory {
        version: 2,
        shard: record.shard_id,
        sequence: record.sequence,
        frames: Vec::with_capacity(record.staged_blocks.len() + 1),
        blocks: Vec::with_capacity(record.staged_blocks.len()),
    };
    ENCODE_SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        scratch.clear();
        parts.put_header(record, &mut scratch)?;
        compress_frame(&scratch, out, &mut directory.frames)?;
        scratch.clear();
        Ok::<_, String>(())
    })?;
    let worst_case = parts.len + parts.len / 4;
    for (block, base) in record.staged_blocks.iter().zip(bases) {
        let body = staged_block_body_len(block, None);
        let start = out.len();
        if reserve < worst_case {
            // Include the base byte, outer tag, body length and worst-case escapes.
            let row_limit = body + prost::encoding::encoded_len_varint(body as u64)
                + 2 + block.bytes.len() / 4;
            if out.capacity() - start < row_limit {
                let capacity = (frames_at + worst_case).max(start + row_limit);
                out.reserve_exact(capacity - start);
            }
        }
        out.push(base);
        crate::raft::wal_proto::put_staged_block_prefix(6, block, None, out);
        let prefix = out.len() - start - 1;
        super::bf16::encode(&block.bytes, base, out);
        let encoded = out.len() - start;
        let decoded = prefix + block.bytes.len();
        directory.blocks.push(Block {
            frame: directory.frames.len() as u32,
            start: (decoded - body) as u32,
            length: body as u32,
        });
        directory.frames.push(Frame {
            encoded: encoded as u32,
            decoded: decoded as u32,
            checksum: crate::checksum::crc32c(&out[start..]),
            packed_value_bytes: block.bytes.len() as u32,
        });
    }
    let size = directory.encoded_len() + INDEX_MAGIC.len();
    if size > MAX_DIRECTORY_BYTES || size + 8 > directory_headroom {
        out.clear();
        return Ok(None);
    }
    let body_at = frames_at - size - 8;
    write_directory(&mut out[body_at..frames_at], &directory, size)?;
    out[body_at - 1] = COMPRESSED_RAW_PAYLOAD_MARKER;
    let mut checksum = crate::checksum::crc32c(&out[body_at - 1..frames_at]);
    for frame in &directory.frames {
        checksum = crate::checksum::crc32c_combine(
            checksum,
            frame.checksum,
            frame.encoded as usize,
        );
    }
    let start = crate::log_framing::frame_binary_body_with_headroom_and_checksum(
        COMPRESSED_RAW_PAYLOAD_MARKER,
        out,
        body_at,
        checksum,
    );
    Ok(Some(start))
}

fn decode_frame(frame: &Frame, compressed: &[u8], out: &mut Vec<u8>) -> Result<(), String> {
    let before = out.len();
    if frame.packed_value_bytes == 0 {
        let decoder = zstd::stream::read::Decoder::with_buffer(compressed)
            .map_err(|error| error.to_string())?;
        std::io::copy(&mut decoder.take(u64::from(frame.decoded) + 1), out)
            .map_err(|error| error.to_string())?;
    } else {
        let values = frame.packed_value_bytes as usize;
        let prefix = (frame.decoded as usize).checked_sub(values).ok_or("invalid packed WAL prefix")?;
        let (&base, body) = compressed.split_first().ok_or("missing packed WAL base")?;
        let (prefix, packed) = body.split_at_checked(prefix).ok_or("short packed WAL prefix")?;
        out.extend_from_slice(prefix);
        super::bf16::decode(packed, values, base, out).ok_or("invalid packed WAL values")?;
    }
    if out.len() - before != frame.decoded as usize {
        return Err("indexed WAL decoded length mismatch".into());
    }
    Ok(())
}

pub(super) fn decode_packed_record(bytes: &[u8]) -> Option<Result<Vec<u8>, String>> {
    if bytes.get(8..12) != Some(PACKED_INDEX_MAGIC.as_slice()) {
        return None;
    }
    Some((|| {
        let directory = parse(bytes).ok_or("invalid packed WAL directory")?;
        let total: u64 = directory.frames.iter().map(|frame| u64::from(frame.decoded)).sum();
        if total > MAX_PACKED_DECODED_BYTES as u64 {
            return Err("packed WAL decoded size is out of bounds".into());
        }
        let size = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        let mut remaining = bytes.get(8 + size..).ok_or("short packed WAL directory")?;
        let mut out = Vec::with_capacity(total as usize);
        for frame in &directory.frames {
            let (data, tail) = remaining.split_at_checked(frame.encoded as usize)
                .ok_or("short packed WAL data")?;
            if data.is_empty() || crate::checksum::crc32c(data) != frame.checksum {
                return Err("packed WAL checksum mismatch".into());
            }
            decode_frame(frame, data, &mut out)?;
            remaining = tail;
        }
        if !remaining.is_empty() {
            return Err("trailing packed WAL bytes".into());
        }
        Ok(out)
    })())
}

fn parse(bytes: &[u8]) -> Option<Directory> {
    if bytes.len() < 12 || bytes[..4] != SKIP_MAGIC.to_le_bytes() {
        return None;
    }
    let magic = &bytes[8..12];
    let size = u32::from_le_bytes(bytes[4..8].try_into().ok()?) as usize;
    if !(4..=MAX_DIRECTORY_BYTES).contains(&size) {
        return None;
    }
    let directory = Directory::decode(bytes.get(12..8 + size)?).ok()?;
    match directory.version {
        1 if magic == INDEX_MAGIC && directory.frames.iter().all(|frame| frame.packed_value_bytes == 0) => Some(directory),
        2 if magic == PACKED_INDEX_MAGIC && directory.frames.first().is_some_and(|frame| frame.packed_value_bytes == 0)
            && directory.frames.iter().skip(1).all(|frame| frame.packed_value_bytes != 0) => Some(directory),
        _ => None,
    }
}

pub(super) fn inflated_len(bytes: &[u8]) -> Option<u64> {
    let directory = parse(bytes)?;
    directory
        .frames
        .iter()
        .try_fold(0u64, |sum, frame| sum.checked_add(u64::from(frame.decoded)))
}

#[derive(Debug)]
struct Validated {
    directory: Directory,
    offsets: Vec<u64>,
    weight: usize,
}

#[derive(Debug)]
struct Cached {
    shard: u64,
    log_id: u64,
    payload_len: u64,
    checksum: u32,
    value: Arc<Validated>,
}

/// Directory metadata only; payload buffers are never retained here.
#[derive(Debug, Default)]
pub(crate) struct Cache {
    state: std::sync::Mutex<CacheState>,
}

#[derive(Debug, Default)]
struct CacheState {
    entries: VecDeque<Cached>,
    bytes: usize,
}

impl Cache {
    fn get(&self, shard: u64, log_id: u64, payload_len: u64, checksum: u32) -> Option<Arc<Validated>> {
        self.state.lock().expect("indexed directory cache poisoned")
            .get(shard, log_id, payload_len, checksum)
    }

    fn insert(&self, shard: u64, log_id: u64, payload_len: u64, checksum: u32, value: Arc<Validated>) {
        self.state.lock().expect("indexed directory cache poisoned")
            .insert(shard, log_id, payload_len, checksum, value);
    }
}

impl CacheState {
    fn get(
        &mut self,
        shard: u64,
        log_id: u64,
        payload_len: u64,
        checksum: u32,
    ) -> Option<Arc<Validated>> {
        let index = self.entries.iter().position(|entry| {
            entry.shard == shard
                && entry.log_id == log_id
                && entry.payload_len == payload_len
                && entry.checksum == checksum
        })?;
        let entry = self.entries.remove(index)?;
        let value = Arc::clone(&entry.value);
        self.entries.push_back(entry);
        Some(value)
    }

    fn insert(
        &mut self,
        shard: u64,
        log_id: u64,
        payload_len: u64,
        checksum: u32,
        value: Arc<Validated>,
    ) {
        if value.weight > CACHE_BYTES {
            return;
        }
        if self.entries.iter().any(|entry| entry.shard == shard && entry.log_id == log_id
            && entry.payload_len == payload_len && entry.checksum == checksum)
        {
            return;
        }
        if self.entries.len() >= 4096 {
            if let Some(old) = self.entries.pop_front() {
                self.bytes -= old.value.weight;
            }
        }
        self.entries.reserve(1);
        while self.bytes + value.weight + self.entries.capacity() * std::mem::size_of::<Cached>()
            > CACHE_BYTES
        {
            let Some(old) = self.entries.pop_front() else {
                break;
            };
            self.bytes -= old.value.weight;
        }
        if self.bytes + value.weight + self.entries.capacity() * std::mem::size_of::<Cached>()
            > CACHE_BYTES
        {
            return;
        }
        self.bytes += value.weight;
        self.entries.push_back(Cached {
            shard,
            log_id,
            payload_len,
            checksum,
            value,
        });
    }
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn read_exact_at<R: Read + Seek>(
    file: &mut R,
    offset: u64,
    bytes: &mut [u8],
    read_bytes: &mut u64,
) -> io::Result<()> {
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(bytes)?;
    *read_bytes += bytes.len() as u64;
    Ok(())
}

/// Returns None only for an older encoding. A recognized corrupt index is an error.
pub(crate) fn read<R: Read + Seek>(
    file: &mut R,
    physical: u64,
    cache: &Cache,
    shard: u64,
    log_id: u64,
    sequence: u64,
    index: usize,
    object_id: u64,
    element_name: Option<&str>,
    read_bytes: &mut u64,
) -> io::Result<Option<Vec<u8>>> {
    let mut prefix = [0u8; 32];
    file.seek(SeekFrom::Start(physical))?;
    let mut count = 0;
    while count < prefix.len() {
        let length = file.read(&mut prefix[count..])?;
        if length == 0 {
            break;
        }
        count += length;
    }
    *read_bytes += count as u64;
    if count == 0 || prefix[0] != crate::log_framing::FRAME_MAGIC_V3 {
        return Ok(None);
    }
    let mut cursor = &prefix[1..count];
    let payload_len = prost::encoding::decode_varint(&mut cursor)
        .map_err(|_| invalid("invalid indexed WAL length"))?;
    let header_len = count - cursor.len() + 4;
    if cursor.len() < 4 {
        return Err(invalid("short indexed WAL header"));
    }
    let checksum = u32::from_le_bytes(cursor[..4].try_into().unwrap());
    if count < header_len + 9
        || prefix[header_len] != COMPRESSED_RAW_PAYLOAD_MARKER
        || prefix[header_len + 1..header_len + 5] != SKIP_MAGIC.to_le_bytes()
    {
        return Ok(None);
    }
    let value = match cache.get(shard, log_id, payload_len, checksum) {
        Some(value) => value,
        None => {
            let size =
                u32::from_le_bytes(prefix[header_len + 5..header_len + 9].try_into().unwrap())
                    as usize;
            if !(4..=MAX_DIRECTORY_BYTES).contains(&size) || (size as u64 + 9) > payload_len {
                return Err(invalid("invalid indexed WAL directory size"));
            }
            let mut encoded = vec![0u8; size + 9];
            encoded[..9].copy_from_slice(&prefix[header_len..header_len + 9]);
            read_exact_at(
                file,
                physical + header_len as u64 + 9,
                &mut encoded[9..],
                read_bytes,
            )?;
            let Some(directory) = parse(&encoded[1..]) else {
                // An unknown application/version remains a normal Zstd stream for older readers.
                if &encoded[9..13] != INDEX_MAGIC && &encoded[9..13] != PACKED_INDEX_MAGIC {
                    return Ok(None);
                }
                let decoded = Directory::decode(&encoded[13..])
                    .map_err(|_| invalid("invalid indexed WAL directory"))?;
                let known_version = if &encoded[9..13] == PACKED_INDEX_MAGIC {
                    decoded.version == 2
                } else {
                    decoded.version == 1
                };
                if !known_version {
                    return Ok(None);
                }
                return Err(invalid("invalid indexed WAL directory"));
            };
            if directory.shard != shard
                || directory.sequence != sequence
                || directory.frames.len() < 2
                || directory.blocks.len() < if directory.version == 2 { 2 } else { 8 }
            {
                return Err(invalid("indexed WAL identity mismatch"));
            }
            let mut offsets = Vec::with_capacity(directory.frames.len());
            let mut end = encoded.len() as u64;
            let mut inflated = 0u64;
            let mut combined = crate::checksum::crc32c(&encoded);
            for frame in &directory.frames {
                if frame.encoded == 0 {
                    return Err(invalid("empty indexed WAL frame"));
                }
                offsets.push(end);
                end = end
                    .checked_add(u64::from(frame.encoded))
                    .ok_or_else(|| invalid("indexed WAL length overflow"))?;
                inflated += u64::from(frame.decoded);
                combined = crate::checksum::crc32c_combine(
                    combined,
                    frame.checksum,
                    frame.encoded as usize,
                );
            }
            let decoded_limit = if directory.version == 2 {
                MAX_PACKED_DECODED_BYTES
            } else {
                MAX_REUSED_INFLATE_BYTES
            };
            if end != payload_len
                || inflated > decoded_limit as u64
                || combined != checksum
            {
                return Err(invalid("indexed WAL checksum or length mismatch"));
            }
            for block in &directory.blocks {
                let frame = directory
                    .frames
                    .get(block.frame as usize)
                    .ok_or_else(|| invalid("invalid indexed WAL frame number"))?;
                if block.frame == 0
                    || u64::from(block.start) + u64::from(block.length) > u64::from(frame.decoded)
                {
                    return Err(invalid("invalid indexed WAL block bounds"));
                }
            }
            let weight = std::mem::size_of::<Validated>()
                + 2 * std::mem::size_of::<usize>()
                + directory.frames.capacity() * std::mem::size_of::<Frame>()
                + directory.blocks.capacity() * std::mem::size_of::<Block>()
                + offsets.capacity() * std::mem::size_of::<u64>();
            let value = Arc::new(Validated {
                directory,
                offsets,
                weight,
            });
            cache.insert(shard, log_id, payload_len, checksum, Arc::clone(&value));
            value
        }
    };
    if value.directory.shard != shard || value.directory.sequence != sequence {
        return Err(invalid("cached indexed WAL identity mismatch"));
    }
    let block = value
        .directory
        .blocks
        .get(index)
        .ok_or_else(|| invalid("invalid indexed WAL block number"))?;
    let frame = &value.directory.frames[block.frame as usize];
    let mut compressed = vec![0u8; frame.encoded as usize];
    let offset = physical
        .checked_add(header_len as u64)
        .and_then(|p| p.checked_add(value.offsets[block.frame as usize]))
        .ok_or_else(|| invalid("indexed WAL offset overflow"))?;
    read_exact_at(file, offset, &mut compressed, read_bytes)?;
    if crate::checksum::crc32c(&compressed) != frame.checksum {
        return Err(invalid("indexed WAL data checksum mismatch"));
    }
    let inflated = if frame.packed_value_bytes == 0 {
        let inflated = decompress_payload(&compressed).map_err(|e| invalid(&e))?;
        if inflated.len() != frame.decoded as usize {
            return Err(invalid("indexed WAL decoded length mismatch"));
        }
        inflated
    } else {
        let mut inflated = Vec::with_capacity(frame.decoded as usize);
        decode_frame(frame, &compressed, &mut inflated).map_err(|e| invalid(&e))?;
        inflated
    };
    let start = block.start as usize;
    let decoded = v1::WalStagedBlock::decode(&inflated[start..start + block.length as usize])
        .map_err(|_| invalid("invalid indexed WAL block"))?;
    if decoded.object_id != Some(object_id)
        || (decoded.element_name.is_some() && decoded.element_name.as_deref() != element_name)
    {
        return Err(invalid("indexed WAL block identity mismatch"));
    }
    Ok(Some(decoded.block))
}

#[cfg(test)]
#[path = "wal_indexed_tests.rs"]
mod tests;
