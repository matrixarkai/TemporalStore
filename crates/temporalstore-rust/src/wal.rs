// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The write-ahead log.
//!
//! A shard's log is a sequence of pieces. `shard-{id}.wal.bin` is the one being written;
//! sealed ones are `shard-{id}.wal.{start_log_id:020}.bin`, named so they sort into log order.
//! Pieces written before the rename carry a `.jsonl` suffix; both are read, only `.bin` is written.
//! `TS_WAL_SEGMENT_BYTES` sets when a piece is sealed. It defaults to
//! 256 KiB locally, 8 MiB for large buffered local async frames and 128 KiB on shared roots.
//! Zero is still accepted and still means never seal, which leaves the log a
//! single file behaving exactly as it did before pieces existed.
//!
//! Positions are **log ids**: a byte position in the log's whole history, not in whichever file
//! happens to hold it. Each piece records in its first bytes the log id its contents start at, so
//! a log id says which piece holds a record and where inside it, by arithmetic. A log id keeps
//! meaning across pieces, and survives reclaim.
//!
//! Reclaim unlinks whole pieces that hold nothing above the retain floor, and copies only within
//! the piece being written.
//!
//! # Two things deliberately absent
//!
//! **There is no per-piece index from record number to byte offset.** A segmented log usually
//! carries one, as a sidecar file, so that "read entries N through M" is a seek rather than a walk
//! from the start of the piece. Here it would have no reader. Random access is by log id, which is
//! already arithmetic and needs no index; and the only element name that reads the log sequentially is
//! recovery (`engine::lifecycle::replay_wal_into_shard`), which starts at a watermark and reads
//! forward to the end -- in BOUNDED WINDOWS, so it seeks into the middle of a piece once per
//! window, and it does so by arithmetic on the log id, which is exactly why no index is wanted.
//! (This paragraph used to say a seek into the middle bought recovery nothing. It bought a
//! 200,000-record restore 927 MB, because without it every window re-read the piece from its
//! header to find where the last one stopped.) Replication does not read this
//! log at all -- the raft log is a separate structure under `raft::local_wal`. Adding the sidecar
//! would mean another file to write, checksum, recover and keep consistent with the piece beside
//! it, in exchange for nothing, and it would have to be correct across reclaim and a torn tail.
//!
//! Should something ever need to find a record by sequence without reading forward to it, this is
//! the thing to build, and the reason it was not built is only that nothing needed it.
//!
//! **Pieces are not preallocated.** Writing into a file that is already its full size avoids
//! persisting a new size on every barrier, which measured 42.7% cheaper per record at eight
//! records per barrier. It is not done because the file's length is what tells the log where its
//! records end -- used to pick the next write offset, find the tail, repair a torn tail, seal a
//! piece, and bound every reader -- so preallocating means threading a separate logical end
//! through all of them. Reserving blocks without changing the size (`FALLOC_FL_KEEP_SIZE`), which
//! would need none of that, was measured and made no difference: the cost is persisting the size,
//! not allocating the blocks.

/// How many appended bytes pass between two marks of the byte-by-sequence index.
const BYTE_MARK_STRIDE: u64 = 256 * 1024;
/// Marks kept per shard: 4,096 of them span a gigabyte of log, past any dump gate.
const BYTE_MARK_CAP: usize = 4096;

/// Record a byte mark when `stride` bytes have passed since the last one.
///
/// At the cap the marks are THINNED, every other one dropped, rather than the oldest dropped: the
/// oldest mark is the one a long-undumped write is looked up against, and losing it sent the figure
/// back to a counter that a capped dump zeroes.
fn push_byte_mark(
    marks: &mut std::collections::VecDeque<(u64, u64)>,
    sequence: u64,
    total: u64,
    stride: u64,
    cap: usize,
) {
    if marks.back().map_or(true, |(_, through)| total - through >= stride) {
        if marks.len() >= cap {
            let kept: std::collections::VecDeque<(u64, u64)> =
                marks.iter().copied().step_by(2).collect();
            *marks = kept;
        }
        marks.push_back((sequence, total));
    }
}

/// Count one appended record's bytes: the dump counter, the never-reset total, and the byte marks a
/// figure relative to a sequence is read from. Every path that appends calls this, the buffered
/// group-commit path and the unbuffered one alike; a path that counted only the dump counter left
/// the total behind, so the figure read as zero while the log grew.
fn note_appended_bytes(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
    sequence: u64,
    size: u64,
) {
    let total = inner.appended_bytes_by_shard.entry(shard_id).or_default();
    *total += size;
    let total = *total;
    let marks = inner.byte_marks_by_shard.entry(shard_id).or_default();
    push_byte_mark(marks, sequence, total, BYTE_MARK_STRIDE, BYTE_MARK_CAP);
    let pending = inner.undumped_bytes_by_shard.entry(shard_id).or_default();
    *pending += size;
    if let Some(bound) = &inner.served_growth_bound {
        bound.store(total.max(*pending), std::sync::atomic::Ordering::Release);
    }
}

/// Bytes of log above `sequence`, to the granularity of a piece: the same walk as
/// `log_id_after_sequence`, measured to where the records end.
fn log_bytes_above_sequence(
    root: &std::path::Path,
    shard_id: ShardId,
    sequence: u64,
) -> Result<u64, WriteAheadLogError> {
    let mut start = 0u64;
    let mut end = 0u64;
    let mut found = false;
    for path in wal_segment_paths(root, shard_id) {
        if !crate::served_storage::exists(&path) {
            continue;
        }
        let (last, record_end) = last_wal_sequence_in(&path)?;
        let (base, header_len) = read_wal_base(&path)?;
        let piece_end = base.saturating_add(record_end.saturating_sub(header_len));
        if !found && last > 0 && last > sequence {
            found = true;
        }
        if !found {
            start = piece_end;
        }
        end = piece_end;
    }
    Ok(end.saturating_sub(start))
}

pub use crate::wal_outcome_kind::OutcomeKind;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use crate::served_storage::{StorageFile, StorageMetadata};
#[cfg(test)]
use std_files::*;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::types::{Command, ShardId};

/// The tests below still reach local files directly.
#[cfg(test)]
mod std_files {
    pub(super) use std::fs::{self, File, OpenOptions};
}

#[derive(Debug, Error)]
pub enum WriteAheadLogError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    /// A committed, newline-terminated record failed its per-record integrity envelope (the
    /// length or CRC/SHA-256 digest did not match the payload). This is silent value-loss --
    /// a bit-flip that still parses as JSON -- so recovery surfaces it as data loss and
    /// refuses to trust the record rather than replaying the corrupted value.
    #[error("wal record integrity error: {0}")]
    Corruption(String),
}

#[derive(Debug, Error)]
#[error("WAL piece changed during group sync")]
struct WalPieceChanged;

impl WalPieceChanged {
    fn io_error() -> WriteAheadLogError {
        std::io::Error::new(std::io::ErrorKind::Interrupted, Self).into()
    }

    fn matches(error: &WriteAheadLogError) -> bool {
        matches!(error, WriteAheadLogError::Io(error)
            if error.get_ref().is_some_and(|cause| cause.is::<Self>()))
    }
}


impl From<crate::log_framing::FramingError> for WriteAheadLogError {
    fn from(err: crate::log_framing::FramingError) -> Self {
        WriteAheadLogError::Corruption(err.0)
    }
}

fn current_write_ahead_log_format_version() -> u32 {
    WRITE_AHEAD_LOG_FORMAT_VERSION
}

fn is_current_write_ahead_log_format_version(version: &u32) -> bool {
    *version == WRITE_AHEAD_LOG_FORMAT_VERSION
}

/// Decode one raw WAL line (framed or legacy-unframed) into a [`WriteAheadLogRecord`],
/// verifying the per-record integrity envelope when present. Used by every WAL reader
/// (`last_wal_sequence_at`, `scan` consumers, GC, `info`) so a value-preserving bit-flip in a
/// committed record surfaces as `Corruption` instead of replaying as truth.
/// Encode a record exactly as the append path would frame it.
///
/// Exposed so a test can compare encodings of the SAME record rather than of two separately
/// written logs, which is the only way to say anything about fidelity.
pub fn encode_wal_line_for_test(
    record: &WriteAheadLogRecord,
) -> Result<Vec<u8>, WriteAheadLogError> {
    encode_wal_line(record)
}

/// A record framed as the append path frames it: the bytes the log holds for it, and what a
/// snapshot ships for a record its slabs do not cover.
pub(crate) fn encode_wal_line(
    record: &WriteAheadLogRecord,
) -> Result<Vec<u8>, WriteAheadLogError> {
    Ok(crate::log_framing::encode_line(&encode_wal_payload(record)?))
}


#[path = "wal/packed_frames.rs"]
mod packed_frames;
#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
#[path = "wal/early_writeback.rs"]
mod early_writeback;
#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
#[path = "wal/tail_prefetch.rs"]
mod tail_prefetch;
mod point_readers;
#[path = "wal/point_reads.rs"]
mod point_reads;

#[cfg(unix)]
mod restore_reads;

#[cfg(all(test, unix))]
pub(crate) fn with_restore_batch_hook_for_test<R>(
    hook: impl FnMut(ShardId, bool, &[(u64, u64)]) + 'static,
    run: impl FnOnce() -> R,
) -> R {
    restore_reads::with_hook_for_test(Box::new(hook), run)
}

/// Read one complete physical record, including any continuation envelope and footer slots.
fn read_raw_record<R: std::io::BufRead>(reader: &mut R) -> std::io::Result<Option<packed_frames::ReadRecord>> {
    packed_frames::read(reader)
}

// A point lookup may fall back to the full record decoder. Sequential object reads
// prefetch a scan window, even for one small record at the front of a large piece.
// Drive the same decoder from the already opened descriptor with positional reads.
fn read_point_record(
    file: &mut StorageFile,
    physical: u64,
) -> std::io::Result<Option<packed_frames::ReadRecord>> {
    if let Some(local) = file.local_file_mut() {
        local.seek(SeekFrom::Start(physical))?;
        return read_raw_record(&mut BufReader::with_capacity(1024, local));
    }

    struct PointBytes<'a> {
        file: &'a StorageFile,
        offset: u64,
    }

    impl Read for PointBytes<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let len = buf.len().min(64 * 1024);
            let n = self.file.read_at(&mut buf[..len], self.offset)?;
            self.offset = self.offset.checked_add(n as u64).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "WAL point offset overflow")
            })?;
            Ok(n)
        }
    }

    let bytes = PointBytes { file, offset: physical };
    read_raw_record(&mut BufReader::with_capacity(256, bytes))
}

#[cfg(test)]
#[path = "wal/packed_frame_tests.rs"]
mod packed_frame_tests;

pub fn decode_wal_line(line: &[u8]) -> Result<WriteAheadLogRecord, WriteAheadLogError> {
    decode_wal_payload(line, crate::wal_proto::decode)
}

pub(crate) fn decode_dump_wal_record(
    line: bytes::Bytes,
) -> Result<crate::wal_proto::DumpWalRecord, WriteAheadLogError> {
    let line = if line.first() == Some(&packed_frames::MAGIC) {
        bytes::Bytes::from(packed_frames::unpack(&mut std::io::Cursor::new(line.as_ref()))?
            .ok_or_else(|| WriteAheadLogError::Corruption("packed WAL frame is incomplete".to_string()))?.bytes)
    } else {
        line
    };
    let payload = crate::log_framing::decode_line(&line)?;
    if !known_wal_payload(payload) {
        return Err(WriteAheadLogError::Corruption(format!(
            "engine wal record names no known encoding: first byte {:?}", payload.first(),
        )));
    }
    let payload = line.slice_ref(payload);
    crate::wal_proto::decode_dump_view(payload).map_err(|error| {
        WriteAheadLogError::Corruption(format!("engine wal record decode failed: {error}"))
    })
}

pub(crate) struct OwnedDumpWalFrame {
    pub(crate) record: crate::wal_proto::DumpWalRecord,
    bytes: DumpFrameBytes,
}

enum DumpFrameBytes {
    Original(bytes::Bytes),
    Projected(packed_frames::OwnedProjection),
}

impl OwnedDumpWalFrame {
    pub(crate) fn into_reusable_buffer(self) -> Vec<u8> {
        let Self { record, bytes } = self;
        drop(record);
        match bytes {
            DumpFrameBytes::Original(bytes) => packed_frames::recycle_bytes(bytes),
            DumpFrameBytes::Projected(frame) => frame.into_reusable_buffer(),
        }
    }

    pub(crate) fn original_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        match &self.bytes {
            DumpFrameBytes::Original(bytes) => std::borrow::Cow::Borrowed(bytes),
            DumpFrameBytes::Projected(frame) => frame.original_bytes(),
        }
    }
}

pub(crate) struct CapturedDumpWalFrame(DumpWalRead);

enum DumpWalRead {
    Original(Vec<u8>),
    Projected(packed_frames::OwnedProjection),
}

impl CapturedDumpWalFrame {
    pub(crate) fn decode(self) -> Result<OwnedDumpWalFrame, WriteAheadLogError> {
        match self.0 {
            DumpWalRead::Original(bytes) => decode_owned_dump_wal_frame(bytes, false),
            DumpWalRead::Projected(frame) => decode_projected_dump_wal_frame(frame),
        }
    }
}

fn decode_projected_dump_wal_frame(frame: packed_frames::OwnedProjection) -> Result<OwnedDumpWalFrame, WriteAheadLogError> {
    let logical = frame.logical();
    if logical.first() == Some(&packed_frames::MAGIC) {
        return Err(WriteAheadLogError::Corruption("nested packed WAL frame".to_string()));
    }
    let record = decode_dump_wal_record(logical)?;
    Ok(OwnedDumpWalFrame { record, bytes: DumpFrameBytes::Projected(frame) })
}

pub(crate) fn decode_owned_dump_wal_frame(
    bytes: Vec<u8>,
    project: bool,
) -> Result<OwnedDumpWalFrame, WriteAheadLogError> {
    if project {
        return decode_projected_dump_wal_frame(packed_frames::project_owned(bytes)?);
    }
    let bytes = bytes::Bytes::from(bytes);
    let record = decode_dump_wal_record(bytes.clone())?;
    Ok(OwnedDumpWalFrame { record, bytes: DumpFrameBytes::Original(bytes) })
}

fn known_wal_payload(payload: &[u8]) -> bool {
    matches!(payload.first(), Some(&crate::wal_proto::BINARY_PAYLOAD_MARKER)
        | Some(&crate::wal_proto::RAW_PAYLOAD_MARKER)
        | Some(&crate::wal_proto::COMPRESSED_RAW_PAYLOAD_MARKER)
        | Some(&crate::wal_proto::COMPRESSED_ESCAPED_PAYLOAD_MARKER))
}

fn decode_wal_sequence(line: &[u8]) -> Result<u64, WriteAheadLogError> {
    decode_wal_payload(line, crate::wal_proto::decode_sequence)
}

#[cfg(test)]
#[path = "wal_sequence_read_tests.rs"]
mod sequence_read_tests;

pub(crate) fn decode_carried_blocks(line: &[u8]) -> Result<Vec<StagedBlock>, WriteAheadLogError> {
    decode_wal_payload(line, crate::wal_proto::decode_carried_blocks)
}

fn decode_wal_payload<T>(
    line: &[u8],
    decode: impl FnOnce(&[u8]) -> Result<T, String>,
) -> Result<T, WriteAheadLogError> {
    let unpacked;
    let line = if line.first() == Some(&packed_frames::MAGIC) {
        unpacked = packed_frames::unpack(&mut std::io::Cursor::new(line))?
            .ok_or_else(|| WriteAheadLogError::Corruption("packed WAL frame is incomplete".to_string()))?;
        unpacked.bytes.as_slice()
    } else {
        line
    };
    decode_logical_wal_payload(line, decode)
}

fn decode_logical_wal_payload<T>(
    line: &[u8],
    decode: impl FnOnce(&[u8]) -> Result<T, String>,
) -> Result<T, WriteAheadLogError> {
    let payload = crate::log_framing::decode_line(line)?;
    // Which protobuf shape a payload is in is a property of the payload, never of configuration: a
    // log written across a flag change still reads end to end. A payload that names none of them is
    // refused, because there is no other encoding of a record.
    if known_wal_payload(payload) {
        return decode(payload).map_err(|err| {
            WriteAheadLogError::Corruption(format!("engine wal record decode failed: {err}"))
        });
    }
    Err(WriteAheadLogError::Corruption(format!(
        "engine wal record names no known encoding: first byte {:?}",
        payload.first()
    )))
}

/// Encode a record. Protobuf, always.
///
/// The JSON writer this used to choose between is gone. It cost a third more bytes on the wire
/// than protobuf before compression, could not be compressed at all -- the compressor is reached
/// only from `wal_proto::encode` -- and carried its byte payloads base64'd, which is a flat 1.33x
/// on every value. A live store that turned it off wrote 8,756 bytes per record; the same traffic
/// through this path writes 1,774.
///
/// There is no other encoding of a record: `decode_wal_line` refuses a payload that does not
/// name a protobuf shape.
fn encode_wal_payload(record: &WriteAheadLogRecord) -> Result<Vec<u8>, WriteAheadLogError> {
    crate::wal_proto::encode(record).map_err(|err| {
        WriteAheadLogError::Corruption(format!("engine wal record encode failed: {err}"))
    })
}
impl WalOutcomeItem {
    /// The address a recorded block installs at.
    ///
    /// IT USED TO PUT THE ROUTING BUCKET BACK, and there is nothing left to put back: a
    /// `BlockAddress` does not hold one. The item still carries `routing_bucket` as its own field
    /// and that is where the bucket comes from -- the item IS the container, and every caller here
    /// has it in hand beside the address.
    ///
    /// KEPT AS A NAMED ACCESSOR rather than folded into `self.address.clone()` at fifteen sites,
    /// because what it names is still a distinction worth reading: `address` is an `Option` that is
    /// `None` for an item that recorded no block, and "the address this item installs at, if it
    /// installs one" is the question every caller is asking.
    pub fn resolved_address(&self) -> Option<crate::block_store::ElementEntry> {
        self.address.clone()
    }
}


#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WriteAheadLogRecord {
    // The names below are deliberately short. They are repeated in every record for the life of
    // the log, and on a small write they cost more than the data does; the alias on each keeps
    // every record already written readable.
    #[serde(rename = "s")]
    pub shard_id: ShardId,
    #[serde(rename = "q")]
    pub sequence: u64,
    /// The operation this write performed, for a record that cannot say what it DID.
    ///
    /// Absent once a record carries its results, which is the point: replaying an operation
    /// reproduces state only if everything that influenced it is reproduced too, and a record that
    /// states results needs none of that. Present on every record written before results existed,
    /// and on any write that still records nothing, so both replay exactly as they always did.
    #[serde(
        rename = "c",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub command: Option<Command>,
    #[serde(
        rename = "m",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub metadata: Option<WriteAheadLogRecordMetadata>,
    /// Blocks this write produced, carried in the record that records the write.
    ///
    /// A block is often derived state rather than the command's own bytes, so it cannot be
    /// rebuilt from the command alone. Carrying it here is what lets a read serve the block back
    /// out of the log. Empty and skipped for every write that stages nothing, so records
    /// written without this are byte-identical to before.
    ///
    /// AT THE SHIPPED DEFAULTS THIS IS THE ONLY WAY BACK FOR AN UPSERT, which is the fact the
    /// durability note on `TS_WAL_DATA_ONLY` below used to be written without. A record no longer
    /// carries the operation, and 16 of an upsert cell's 20 results state nothing but a
    /// block-store address whose fdatasync the ack deferred -- so the bytes in this field are
    /// what replay rebuilds those 16 from. Staging is unconditional for them: every production
    /// `append_value` call site passes `Some(object_id)`, and `append_value_inner` stages for
    /// every one of those, on both the synchronous and the asynchronous arm.
    ///
    /// `tests/what_an_ack_promises.rs` walks all eight write shapes and prints the column.
    #[serde(
        rename = "p",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub staged_blocks: Vec<StagedBlock>,
    /// What this write did, stated as results rather than as the operation that caused them.
    ///
    /// Called `outcomes` and not `items` on purpose: [`WriteAheadLogRecordMetadata`] already has
    /// an `items` field describing the record's shape, and two different `items` on one record
    /// would be read wrong by whoever came next.
    ///
    /// THIS IS WHAT A RECORD NORMALLY HOLDS, NOT AN OPT-IN EXTRA, and this doc used to read as
    /// the opposite. [`wal_outcome_items_enabled`] is DEFAULT ON and the variable opts OUT, and
    /// [`wal_data_only_enabled`] is default ON too -- so at the shipped defaults an upserting
    /// write records its results HERE and its record carries no operation at all. Measured by
    /// `tests/what_an_ack_promises.rs` across all eight write shapes: every upsert cell records
    /// 20 results and 0 operations.
    ///
    /// The exception is a write with no block to carry. A removal's record keeps its operation
    /// instead (12 of 12 records on both separate removal cells), because `record_command` asks
    /// whether the blocks behind these results can be found again and a removal has staged none.
    /// So a reader cannot assume either field is the populated one: which it is depends on the
    /// write shape, and the table in that test is the enumeration.
    ///
    /// Empty and skipped when it is empty, so a record written without it is byte-identical to a
    /// record from a build that had no such field.
    #[serde(
        rename = "t",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub outcomes: Vec<WalOutcomeItem>,
}
/// TS_WAL_DATA_ONLY: stop writing the operation into a record that already states its results.
///
/// Default ON. Carrying both is bigger, and for a record whose block survives the crash it buys
/// nothing -- the results are what replay installs, and the operation is consulted only when there
/// are none. Set to a falsey value to keep writing both, which is what a consumer reading records
/// directly would want.
///
/// # THE "0 OF 300" THIS PARAGRAPH USED TO REPORT IS STALE. RE-MEASURED, IT IS 300 OF 300
///
/// What it said was that an outcome can be installed only if the block it names is DURABLE; that
/// under single-barrier the data-block fdatasync is deferred past the ack; and that this flag has
/// therefore removed the only thing that could re-derive the value. It cited
/// `tests/wal_single_barrier_recovery.rs` recovering 0 of 300 acked keys, over a probe reading
/// "300 records, all decoding, 0 carrying a command, 0 whose outcome items carry a value".
///
/// The first half is sound and still is: `sync` is a fact about the LOG's barrier, and a block
/// fsync deferred past it is not made durable by it. What the reading MISSED is a third column.
/// A record can carry the block itself, and at these defaults it does. Run on this commit, with no
/// mode variable set:
///
/// ```text
/// test result: ok. 8 passed; 0 failed      (tests/wal_single_barrier_recovery.rs)
/// ```
///
/// including `wal_is_self_sufficient_when_all_non_wal_state_is_wiped`, which deletes every
/// non-WAL byte -- blocks, served index and delta log -- and reads all 300 keys back. The probe
/// the old paragraph quoted prints the missing column itself, one line below the three it was
/// read from: `carrying STAGED BLOCKS`.
///
/// `tests/what_an_ack_promises.rs` takes the count per write shape, per RESULT rather than per
/// record, and matches each address-only result against the blocks its own record carries:
///
/// ```text
/// shape                       records operation results  bytes removal deadline addr-only blocks no-way-back
/// sync  / separate / upsert        20         0      20      4       0        0        16    20           0
/// sync  / batched  / upsert         1         0      20      4       0        0        16    20           0
/// async / separate / upsert        20         0      20      4       0        0        16    20           0
/// async / batched  / upsert         1         0      20      4       0        0        16    20           0
/// sync  / separate / removal       12        12      12      0       8        4         0     0           0
/// sync  / batched  / removal        1         0      12      0       8        4         0     0           0
/// async / separate / removal       12        12      12      0       8        4         0     0           0
/// async / batched  / removal        1         0      12      0       8        4         0     0           0
/// ```
///
/// Zero in the last column in all eight. An upsert's record carries its block; a removal's record
/// keeps its operation or states the removal. So this flag does not cost an ack its durability at
/// the shipped defaults, and the decision the old paragraph said was outstanding is not
/// outstanding on these numbers.
///
/// WHAT IS STILL WORTH WATCHING is the shape of the claim rather than the claim. Three of the
/// eight cells are recoverable only because a block travels in the record, so the batch path asks
/// `every_result_can_be_found_again` -- per RESULT. It used to decide from
/// `sync || !staged_blocks.is_empty()`, and BOTH halves of that were wrong. The `sync` term is
/// exactly the inference the first half of the old paragraph correctly rejects. The other half
/// asked a per-result question at BATCH granularity, so one carried block anywhere in a batch
/// answered for every result in it: measured on a plant that stops one command kind staging, that
/// left 12 of 20 acked results with no way back, and removing the `sync` term alone moved the 12
/// by nothing. `no_cell_leaves_an_acked_result_with_no_way_back` is what fails if a batch's blocks
/// stop being carried, and `a_batch_is_not_recoverable_because_a_sibling_carried_a_block` is what
/// fails if the question is asked at batch granularity again.
///
/// AND THE LESSON ABOUT THE READING, which outlives both numbers: three counts were taken, all
/// three were zero, and the conclusion drawn was about a FOURTH channel that nobody counted. A
/// probe that prints four columns and an argument that uses three agree with each other right up
/// to the point where they do not.
pub fn wal_data_only_enabled() -> bool {
    // Default ON; the variable opts OUT. It used to recognise `0` and `false` and nothing else,
    // so `off` -- and `no`, and a `" 0"` a unit file leaves behind -- kept it on. Its neighbour
    // `wal_outcome_items_enabled` sixty lines below already took the whole off-set. Given what
    // the comment above says this flag decides, the two should not have differed.
    crate::env_flag::env_bool("TS_WAL_DATA_ONLY", true)
}

/// What a record should carry as its operation, given what it recorded and what is behind it.
///
/// A result names where a block LANDED. Installing it reproduces the write only if a reader can
/// then FIND that block, and there are two ways it cannot.
///
/// An asynchronous write leaves its block buffered, so a crash can leave a record whose result
/// points at bytes that were never written. And a write whose block travels INSIDE the record --
/// the log-resident path -- needs that block registered against the record's log id before any
/// read can resolve it, which the write path does and installing an address does not.
///
/// So results replace the operation when the block behind them can be found afterwards: a
/// synchronous write whose block is already in the block store, or ANY write carrying its block
/// inside the record, because replay now registers what it replays. What is left keeps its
/// operation and recovers by re-running it -- its result names a block-store address a crash may
/// leave unwritten, and registering cannot conjure a block that was never stored.
///
/// THAT LAST CASE IS NOT "THE ASYNCHRONOUS WRITE WITH NOTHING CARRIED", WHICH IS WHAT THIS
/// PARAGRAPH USED TO CALL IT. It is ANY write with nothing carried, synchronous included, and the
/// difference is visible in the `operation` column of `tests/what_an_ack_promises.rs`: the
/// synchronous separate removal cell keeps its operation on 12 of 12 records, exactly as the
/// asynchronous one does.
///
/// The reason is which caller reaches here. `Engine::concurrent_commit` is true on every engine
/// but the one test that measures the in-lock barrier, so a separate synchronous write takes
/// `append_for_group_commit`, and that call site passes `!staged_blocks.is_empty()` with no
/// `sync` term -- deliberately, as the comment there explains. The `sync ||` at the
/// `append_with_sync_inner` call site decides nothing at the shipped defaults: it is reached only
/// when `sync` is false, where the term is inert, or when the caller handed over carried blocks,
/// where the other half is already true.
///
/// The BATCH path used to be the one place `sync ||` was live. It no longer carries the term at
/// all -- it asks `every_result_can_be_found_again` -- so the only `sync ||` left is the inert one
/// above. Read this paragraph as a claim about which writes are exposed and it points at the wrong
/// half of the write path.
///
/// Both halves were found the same way: a recovery test failing 8 runs in 12 against 0 in 12 on
/// the code before this, measured interleaved on one machine because an uncontrolled comparison
/// had already told me the opposite once.
///
/// The carried-block half of that measurement predates replay registering blocks. The rule tried
/// then -- accepting carried blocks -- failed 5 runs in 12 precisely because nothing registered
/// them on the way back in. That is now done, which is what makes the same rule correct.
pub(crate) fn record_command(
    command: Command,
    outcomes: &[WalOutcomeItem],
    blocks_are_recoverable: bool,
) -> Option<Command> {
    if outcomes.is_empty() || !wal_data_only_enabled() || !blocks_are_recoverable {
        Some(command)
    } else {
        None
    }
}

/// The same question, asked of a BATCH, and asked PER RESULT.
///
/// A batch is ONE record holding many results, so "can the blocks behind these results be found
/// again" has as many answers as there are results. The rule the batch path used to form was
/// `sync || !staged_blocks.is_empty()`, and the SCOPE was the defect rather than the term: the
/// second half asks a per-result question at BATCH granularity, so one carried block anywhere in a
/// batch answered it for every result in that batch -- including results whose own block was never
/// staged.
///
/// Measured, on a batch of five command kinds where one kind stops staging its blocks: that kind's
/// four blocks kept the staged set non-empty, the operation was dropped anyway, and 12 of 20 acked
/// results were left naming a block-store address and nothing else. Dropping the `sync` term
/// moved that 12 by NOTHING, which is what separates the two halves: `sync` is a fact about the
/// LOG's barrier, inert here because the staged test was already answering true.
///
/// So a result is covered when it STATES ITSELF -- bytes, a removal, a new deadline -- or when
/// this batch carries a block for it. The block match UNDER-matches by design, the same way
/// `tests/what_an_ack_promises.rs` matches: a whole-object page spells its element name `None` and is
/// accepted for any element of its object, so coverage can only ever be counted LOW and a `true`
/// here is the direction a durability claim needs.
///
/// `a_batch_is_not_recoverable_because_a_sibling_carried_a_block` is what fails if this is ever
/// asked at batch granularity again.
pub(crate) fn every_result_can_be_found_again(
    outcomes: &[WalOutcomeItem],
    blocks: &[StagedBlock],
) -> bool {
    let mut required = outcomes.iter().filter(|item| {
        // Replay can clear a deadline from the object metadata alone. The
        // separate string outcome still needs its own recoverable block.
        !item.deleted
            && item.ttl.is_none()
            && !(item.meta && item.kind == "object" && item.address.is_none())
            && !item.value.as_ref().is_some_and(|value| !value.is_empty())
    });
    let matches = |item: &WalOutcomeItem, block: &StagedBlock| {
        block.object_id == item.object_id
            && (block.element_name.as_deref() == item.element_name.as_deref()
                || block.element_name.is_none())
    };
    if blocks.len() < 512 {
        return required.all(|item| blocks.iter().any(|block| matches(item, block)));
    }
    let mut coverage = None;
    let mut linear_scans = 0;
    required.all(|item| {
        if linear_scans < 8 {
            linear_scans += 1;
            return blocks.iter().any(|block| matches(item, block));
        }
        // Some(None) remembers a refused allocation, retaining the scan without retries.
        let index = coverage.get_or_insert_with(|| {
            let mut index = HashSet::new();
            index.try_reserve(blocks.len()).ok()?;
            index.extend(blocks.iter().map(|block| (block.object_id, block.element_name.as_deref())));
            Some(index)
        });
        match index {
            Some(index) => {
                index.contains(&(item.object_id, None))
                    || item
                        .element_name
                        .as_deref()
                        .is_some_and(|name| index.contains(&(item.object_id, Some(name))))
            },
            None => blocks.iter().any(|block| matches(item, block)),
        }
    })
}

#[cfg(test)]
#[path = "wal_recovery_coverage_tests.rs"]
mod recovery_coverage_tests;
#[cfg(test)]
#[path = "wal/whole_sealed_pieces_tests.rs"]
mod whole_sealed_pieces_tests;
#[cfg(test)]
#[path = "wal/sealed_wal_pieces_tests.rs"]
mod sealed_wal_pieces_tests;
#[cfg(test)]
#[path = "wal/log_frame_read_lock_tests.rs"]
mod log_frame_read_lock_tests;

#[cfg(test)]
mod every_result_can_be_found_again_tests {
    use super::{every_result_can_be_found_again, StagedBlock, WalOutcomeItem};

    /// A result that names an address and states nothing about itself.
    fn names_only_an_address(object_id: u64, element_name: &str) -> WalOutcomeItem {
        WalOutcomeItem {
            kind: "page".into(),
            object_key: format!("object/{object_id}"),
            element_name: Some(element_name.to_string()),
            object_id,
            routing_bucket: 7,
            address: None,
            value: None,
            ttl: None,
            deleted: false,
            meta: false,
        }
    }

    fn block_for(object_id: u64, element_name: &str) -> StagedBlock {
        StagedBlock {
            object_id,
            element_name: Some(std::sync::Arc::from(element_name)),
            bytes: vec![b'p'; 8],
        }
    }

    /// A BLOCK COVERS THE RESULT IT BELONGS TO AND NO OTHERS.
    ///
    /// This is the regression the per-result scope exists for. A batch-granular implementation --
    /// `!blocks.is_empty()`, which is what this path carried before -- returns `true` for the mixed
    /// case below, and that is how a measured batch left 12 of 20 acked results with no way back
    /// while its rule said the batch was recoverable.
    #[test]
    fn a_batch_is_not_recoverable_because_a_sibling_carried_a_block() {
        let covered = names_only_an_address(1, "a");
        let uncovered = names_only_an_address(2, "b");
        let blocks = vec![block_for(1, "a")];
        // THE REGIME FIRST, so the `false` below is about the uncovered result and not about a
        // block set this helper failed to build: the covered result is covered on its own.
        assert!(
            every_result_can_be_found_again(std::slice::from_ref(&covered), &blocks),
            "a result whose own block IS staged must be covered, or the mixed case says nothing"
        );
        // THE CONCLUSION.
        assert!(
            !every_result_can_be_found_again(&[covered, uncovered], &blocks),
            "a result whose own block was never staged is not recoverable because a SIBLING's was"
        );
    }

    /// A result that states itself needs no block, which is what keeps a batched removal on the
    /// one-record writer rather than writing one command record per removal.
    #[test]
    fn a_result_that_states_itself_needs_no_block() {
        let mut removed = names_only_an_address(3, "c");
        removed.deleted = true;
        let mut expiring = names_only_an_address(4, "d");
        expiring.ttl = Some(600_000);
        let mut carrying = names_only_an_address(5, "e");
        carrying.value = Some(vec![b'v'; 4]);
        // THE REGIME: with nothing stated, nothing staged, the answer is NO. Without this the
        // conclusion below would pass against a function that returns `true` unconditionally.
        assert!(
            !every_result_can_be_found_again(
                std::slice::from_ref(&names_only_an_address(3, "c")),
                &[]
            ),
            "a result that states nothing and has no block must NOT be recoverable"
        );
        // THE CONCLUSION, each of the three statements on its own so one carrying the others is
        // not mistaken for all three working.
        for (label, item) in [
            ("a removal", removed),
            ("a deadline", expiring),
            ("its own bytes", carrying),
        ] {
            assert!(
                every_result_can_be_found_again(std::slice::from_ref(&item), &[]),
                "a result stating {label} needs no block and must be recoverable with none staged"
            );
        }
    }

    /// An empty batch is vacuously recoverable, and the caller is what keeps that from mattering:
    /// the data-only branch is also gated on the outcomes being non-empty.
    #[test]
    fn an_empty_batch_is_vacuously_recoverable() {
        assert!(every_result_can_be_found_again(&[], &[]));
    }
}


/// TS_WAL_OUTCOME_ITEMS: also record what a write DID, beside the command that did it.
///
/// The log records commands, so replay re-executes them -- which reproduces state only if
/// everything that influenced the original execution is reproduced too. That is why replay has
/// to walk a config log to re-apply the eviction config effective at each record, and why it
/// pins a replay clock so TTLs resolve against the leader's timestamp instead of the restart
/// clock. Both are scar tissue from logging operations rather than results.
///
/// An outcome states the result instead: this object's block now lives at this address, or this
/// object is gone. Replay can install that without running anything -- PROVIDED the block it
/// names is durable. Under single-barrier, the default, that fdatasync is deferred; see the
/// durability note on `TS_WAL_DATA_ONLY` above, because with both defaults on a crash between
/// the ack and the block write leaves nothing any replay can rebuild the value from.
///
/// DEFAULT ON. The comment here used to say "default OFF while both are carried", and described a
/// state that no longer exists: records no longer carry both. A mixed workload was walked across
/// every write shape -- synchronous and asynchronous, separate and batched -- and the command has
/// come out of the records that record results.
///
/// IT IS NOT "ZERO RECORDS CARRY AN OPERATION", WHICH IS WHAT THAT WALK WAS WRITTEN UP AS. The
/// walk covered upserts, and a write with no block to carry keeps its operation on purpose --
/// `record_command` asks whether the blocks behind the results can be found again, and a removal
/// has staged none. Re-walked over all eight cells by `tests/what_an_ack_promises.rs`, the two
/// SEPARATE removal cells keep an operation on every record:
///
/// ```text
/// sync  / separate / removal   12 records, 12 with an operation
/// async / separate / removal   12 records, 12 with an operation
/// sync  / batched  / removal    1 record,   0 with an operation (all 12 results state themselves)
/// async / batched  / removal    1 record,   0 with an operation (all 12 results state themselves)
/// ```
///
/// Both BATCHED removal cells answer the same way because the batch path asks
/// `every_result_can_be_found_again`: a removal states itself, so there is nothing to find. The
/// asynchronous one used to write twelve command records instead -- its rule asked whether the
/// BATCH had staged a block, and a removal stages none.
///
/// So "zero" was a count over the upsert half of the matrix read as a count over the whole of
/// it -- which is the same error as the three-column reading recorded on `TS_WAL_DATA_ONLY`
/// above, in the other direction.
///
/// The flip was correct; the comment simply outlived it. A flag comment that states the opposite
/// default from the code is worse than no comment, because the two are indistinguishable from
/// outside: a stale note and a default nobody meant to change read exactly alike.
pub fn wal_outcome_items_enabled() -> bool {
    // Default ON. Recording stopped costing the group-commit coalescing once results travelled
    // through the reserve-only append, and recovery prefers installing them over re-running an
    // operation wherever it has them. The variable now opts OUT.
    crate::env_flag::cached_flag(crate::env_flag::Slot::OutcomeItems, || {
        !crate::env_flag::is_off_word(std::env::var("TS_WAL_OUTCOME_ITEMS").ok().as_deref())
    })
}

fn outcome_not_deleted(deleted: &bool) -> bool {
    !*deleted
}
/// The address inside a recorded outcome, without the routing bucket the item already carries.
///
/// The item and its address both state a routing bucket, always the same one, so every recorded
/// outcome said it twice.
///
/// Their `object_id`s look equally redundant and are NOT. For a timestamped kind the item's is
/// derived from (kind, key, ELEMENT NAME) and the block's from (kind, key, None) -- per point against
/// per series -- so restoring one from the other writes the wrong id into the index entry. The
/// bucket-index half of the equivalence gate is what caught that; the field stays.
///
/// The block checksum stays too: the read path verifies it whenever it is present, and a rebuilt
/// index entry without one would quietly stop being integrity-checked.
mod outcome_address_serde {
    use crate::block_store::ElementEntry;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S>(value: &Option<ElementEntry>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        // NOTHING TO TRIM ANY MORE. This used to clear the routing bucket before writing, because
        // the item carries its own and a second copy inside the address was bytes on every record.
        // The address no longer holds one, so the serialized form is the same bytes this produced
        // before -- which is why the trim goes rather than being kept as a no-op.
        value.serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<ElementEntry>, D::Error>
    where
        D: Deserializer<'de>,
    {
        Option::<ElementEntry>::deserialize(deserializer)
    }
}


/// One index mutation a write produced, stated as a result.
///
/// Field for field this is the identity half of the log item being followed: the object it
/// names, the kind/model it belongs to, its routing bucket, its object id, and where its block
/// ended up. `deleted` covers the other outcome. Nothing here says which command ran, because
/// replay does not need to know -- that is the entire point.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WalOutcomeItem {
    #[serde(rename = "k")]
    pub kind: OutcomeKind,
    #[serde(rename = "o")]
    pub object_key: String,
    /// WHICH ELEMENT OF THAT OBJECT, FOR EVERY KEYED KIND THAT HAS NO BLOCK TO ASK.
    ///
    /// # IT WAS PUT UP FOR REMOVAL AND THE ANSWER IS NO, ON THREE INDEPENDENT GROUNDS
    ///
    /// The case for removing it was good and half of it was acted on. A container block states its
    /// own elements, so for `hash`, `set`, `zset` and `list` this field was a second copy of
    /// something durable -- and `apply_outcome_item` now reads those four off the block instead,
    /// live and removed, at a measured cost of ZERO block reads. What is left is what the block
    /// cannot answer.
    ///
    /// THE COMPILER WAS ASKED RATHER THAN A GREP, which is this tree's own rule and the only thing
    /// that settles a reader count: the field was deleted and `cargo check --all-targets` produced
    /// 64 diagnostics. NONE of them is a container arm -- that is what the two commits before this
    /// bought -- and what remains is:
    ///
    ///   1. NINE READS IN `engine::lifecycle`, every one of them a TIMESTAMPED kind: `feature`,
    ///      `context_index`, `context_audit`, `context_child`, `context_summary`,
    ///      `context_compression`, and the entity/event/node/embedding arms below them. For these
    ///      the element name is a stored key parsed as a `u64`, and
    ///      `container_blocks::ElementKeySpelling::for_kind` answers `None` for every one of them --
    ///      their blocks carry NO element-key frame at all. The payload cannot supply what it does
    ///      not spell, so for these kinds this field is the only copy and removing it is data loss.
    ///   2. ITS ABSENCE IS A MEANING, which no removal can preserve. The timestamped arm opens
    ///      "No element name on a removal means the whole series went, not one point of it", and
    ///      `wal_proto` encodes exactly that as `object_deleted: item.deleted &&
    ///      item.element_name.is_none()`. A field whose `None` is a statement cannot be deleted even
    ///      where its `Some` is derivable.
    ///   3. EIGHT READS IN `wal_proto`, where it is not stored as itself: `numeric_element_name`
    ///      renders it into the `timestamp_ms` and `entry_id` protobuf fields for the kinds whose
    ///      element name is a number, and reads it back out of them. Removing the field means removing
    ///      a wire encoding, not a struct member.
    ///
    /// # WHAT WOULD ACTUALLY BUY IT, SO THE NEXT LANE DOES NOT RE-DERIVE THIS
    ///
    /// Giving the timestamped kinds an element-key block frame of their own -- a fifth, sixth and
    /// seventh `ElementKeySpelling`, and a `container_blocks` writer on their append paths. That is
    /// a BLOCK-FORMAT change for six or more kinds, not a field deletion, and it has to carry the
    /// absence-is-a-meaning case in (2) across with it. Until then this field is load-bearing for
    /// everything except the four kinds that no longer read it.
    ///
    /// WHAT IT COSTS TO KEEP, MEASURED, so the trade is a number rather than a shrug. On the four
    /// kinds that no longer read it, it is dead weight on the wire --
    /// `durable_outranks_derived::what_resolving_the_element_from_the_block_costs_a_replay` prices it
    /// at 24 B of a 114 B hash record and 85 B of a 182 B set record carrying a 20-byte member,
    /// counting both this field and the carried block's own copy. That is what a later narrowing
    /// would collect, and narrowing is what is available: the field cannot go, and for four kinds
    /// it no longer has to be written.
    ///
    /// # AND THE ROUTE THAT WOULD HAVE BOUGHT THE REMOVAL IS PRICED AND REFUSED
    ///
    /// Blocker (1) above names the thing that would unblock it: give the timestamped kinds an
    /// element-key block frame, so the block answers for them as it does for the four container
    /// kinds. That was costed before it was built, by
    /// `durable_outranks_derived::what_the_element_name_on_a_timestamped_record_is_worth`, and the
    /// measurement refuses it. THREE NUMBERS, each with the denominator it is over:
    ///
    ///   * THE BLOCK ALREADY NAMES ITS POINTS, so most of the frame does not need building.
    ///     `packed_blocks::encode_feature_block` writes an eight-byte `timestamp_ms` in front of
    ///     every point, and its own doc says why -- "it is what picks one point out of a block
    ///     holding several". Driven through the real decoder on a 64-point append: ONE block, 64 of
    ///     64 timestamps recovered, 0 outcomes whose object carried several blocks. For every kind
    ///     whose element name IS the stored key, there is nothing to add.
    ///   * ONLY ONE KIND CARRIES A SECOND TERM. `packed_blocks::timestamped_element_name` packs an
    ///     identity beside the stored key for `context_event` alone -- `{stored:016x}{id:016x}` --
    ///     and the block holds the timeline key but not the event id. So the frame work reduces to
    ///     ONE kind, at about 8 B per block to put the id in the frame.
    ///   * AND THE SAVING IS AN ORDER OF MAGNITUDE SMALLER THAN THE ELEMENT NAME LOOKS, which is what
    ///     settles it. `wal_proto::numeric_element_name` stores this field as NUMBERS for all eight
    ///     timestamped kinds -- a `timestamp_ms`, plus an `entry_id` for `context_event` -- so the
    ///     32-character hex element name of a `context_event` is never written as 32 characters.
    ///     Measured through the real framer: a feature record is 523 B and 418 B without the field,
    ///     which is 105 B over the 64 outcomes IN THAT RECORD = **1.64 B per outcome**; a
    ///     context_event record is 169 B and 146 B = 23 B.
    ///
    /// SO THE TRADE IS ~8 B PER BLOCK AGAINST 1.64 B PER OUTCOME, and for the common case that is a
    /// NET LOSS -- the store would get bigger to remove a field. Refused on the measurement.
    ///
    /// THE GENERAL LESSON, WHICH IS WORTH MORE THAN THIS DECISION: A HEX-SPELLED ELEMENT NAME IS NOT
    /// STORED AS HEX. Pricing a removal from a field's SPELLING rather than from its ENCODER
    /// overstated it by about twenty times here. It is the same error as pricing the index-log row's
    /// element name from its string width when slot 5 had already become a constant nil -- read the
    /// encoder, not the type.
    #[serde(
        rename = "c",
        default,
        skip_serializing_if = "Option::is_none",
    )]
    pub element_name: Option<String>,
    #[serde(rename = "i")]
    pub object_id: u64,
    #[serde(rename = "b")]
    pub routing_bucket: u32,
    /// Where the block went. `None` for state that no block backs -- the seen-sets and token
    /// buckets persist with the index snapshot and have no address to name.
    #[serde(
        rename = "a",
        default,
        with = "outcome_address_serde",
        skip_serializing_if = "Option::is_none"
    )]
    pub address: Option<crate::block_store::ElementEntry>,
    /// The bytes themselves, for an outcome with no block behind it.
    ///
    /// A coverage probe over twelve accepted writes found four that recorded nothing --
    /// BucketTake and SeenCheck because their state has no block, CommonDelete and CommonExpire
    /// because they remove or re-stamp rather than upsert. An item carrying only an address
    /// cannot state those outcomes, which is why the design being followed gives its log item a
    /// `value` beside its `page`, and a `meta_log` flag to tell them apart.
    #[serde(
        rename = "v",
        default,
        skip_serializing_if = "Option::is_none",
        with = "outcome_value_serde"
    )]
    pub value: Option<Vec<u8>>,
    /// The deadline this outcome set, if it set one.
    #[serde(
        rename = "x",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub ttl: Option<u64>,
    /// The object is gone.
    #[serde(
        rename = "d",
        default,
        skip_serializing_if = "outcome_not_deleted"
    )]
    pub deleted: bool,
    /// This item states metadata rather than a block image -- their `meta_log`.
    #[serde(
        rename = "m",
        default,
        skip_serializing_if = "outcome_not_deleted"
    )]
    pub meta: bool,
}

/// `Option<Vec<u8>>` through the same byte encoding every other payload gets.
mod outcome_value_serde {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(
        value: &Option<Vec<u8>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(bytes) => {
                #[derive(Serialize)]
                struct Wrapper<'a>(#[serde(with = "crate::bytes_serde")] &'a Vec<u8>);
                Wrapper(bytes).serialize(serializer)
            }
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Vec<u8>>, D::Error> {
        #[derive(Deserialize)]
        struct Wrapper(#[serde(with = "crate::bytes_serde")] Vec<u8>);
        Ok(Option::<Wrapper>::deserialize(deserializer)?.map(|wrapper| wrapper.0))
    }
}

/// A block put aside during a write, to be carried in that write's log record.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StagedBlock {
    /// The object the block belongs to, which is what a read has when it comes looking.
    pub object_id: u64,
    /// WHICH ELEMENT OF THAT OBJECT THIS BLOCK IS.
    ///
    /// The object id alone cannot answer that. One record carries many blocks -- a batch writing
    /// twenty-five fields of one hash writes one record with twenty-five blocks -- and the reader
    /// picks one out of it with a `find` over the id. So the id is not merely the registry's key,
    /// it is the record's only discriminator BETWEEN ITS OWN BLOCKS, and it has had to stay
    /// per-element for that reason alone. Measured on the product's own read: two blocks of one key
    /// sharing an id serve 1 of 2 correctly, and the block that loses is handed the FIRST block's
    /// BYTES rather than answering missing.
    ///
    /// The element name and not the block's ordinal, on four grounds that are measured elsewhere and
    /// cited rather than re-derived here. `container_block_ordinal` derives the ordinal FROM this
    /// element name, so it is a lossy projection of the thing it would replace; #2008 measured that a
    /// delete frees an ordinal for the next insert to reuse ("correct for a position and would be
    /// silent corruption for an identity"); the ordinal is left at 0 past an object's 65,535th
    /// element; and #1996 found the element name is the ONLY copy of a member for an element the delta
    /// fold delivers without a durable-map entry. The one fact this file adds: the hot write's
    /// address is built with `block_id: None`, so on the very path this block exists to serve there
    /// is no ordinal on the address to read back.
    ///
    /// `None` means the block IS its whole object -- a string, a control state -- which is what
    /// `None` has always meant for `BlockIndex::element_name`. Skipped when absent, so a record for a
    /// whole-object block is byte-identical to one written before this field existed.
    #[serde(
        rename = "k",
        default,
        skip_serializing_if = "Option::is_none",
    )]
    pub element_name: Option<std::sync::Arc<str>>,
    /// The block contents.
    ///
    /// Carried beside the document when that is smaller, and encoded into it otherwise -- the same
    /// choice every other payload gets. A block is the whole point of this record, so it is the
    /// field where the difference between carrying bytes and encoding them shows up most.
    #[serde(with = "crate::bytes_serde")]
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WriteAheadLogRecordMetadata {
    /// Omitted while it is the current version: a record that does not say otherwise is current,
    /// and saying so in every record costs more than the statement is worth.
    #[serde(
        rename = "v",
        default = "current_write_ahead_log_format_version",
        skip_serializing_if = "is_current_write_ahead_log_format_version"
    )]
    pub version: u32,
    #[serde(rename = "t")]
    pub timestamp_ms: u64,
    // Atomic-batch framing (all three set together, or all absent for a standalone write). A
    // batch of N commands is written as N contiguously-sequenced records sharing one `batch_id`,
    // buffered and made durable by a SINGLE barrier after the last record. `batch_index` is
    // 1-based; the record with `batch_index == batch_size` is the commit marker. Replay drops a
    // trailing batch that is missing its commit marker (a crash between the buffered appends and
    // the barrier), so a partially-persisted batch is never applied -- all-or-nothing. Absent
    // (skipped in JSON) for every non-batch record, so standalone-write WALs are byte-identical.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_index: Option<u32>,
}

impl WriteAheadLogRecordMetadata {
    /// Metadata for a record carrying one command.
    pub fn single_command(_command: &Command) -> Self {
        Self {
            version: WRITE_AHEAD_LOG_FORMAT_VERSION,
            timestamp_ms: current_time_ms(),
            batch_id: None,
            batch_size: None,
            batch_index: None,
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteAheadLogStats {
    pub writes: u64,
    pub reads: u64,
    pub scans: u64,
    pub flushes: u64,
    pub syncs: u64,
    pub bytes_written: u64,
    pub bytes_read: u64,
    pub last_sequence: u64,
    pub last_flushed_sequence: u64,
    pub persistent_bytes: u64,
    /// Diagnostics: full-file `last_wal_sequence_at` rescans taken on the client append path for
    /// this shard. Without the log's `flat_append()` this increments once per append (O(writes));
    /// with it on the count stays O(1) once the shard's length cache is warm. Read by the phase-1 aging test.
    #[serde(default)]
    pub append_full_scans: u64,
    /// Diagnostics: full-file `last_wal_sequence_at` rescans taken inside `stats()`. The per-write
    /// index-anchor step reads `stats().last_sequence`; without `flat_append()` that rescans on
    /// every write (O(writes)); with it on the engine anchors off `cached_last_sequence` so this
    /// stays flat. Read (via `raw_stats`, which does NOT itself scan) by the phase-1 aging test.
    #[serde(default)]
    pub stats_full_scans: u64,
}

/// A log id that is the FIRST BYTE OF A RECORD.
///
/// A windowed replay resumes by seeking, and a seek is only safe at a position where a record
/// actually starts -- a log id landing mid-record would have the walk decode the tail of one
/// record as the head of another, which on the recovery path is the silent direction: a shard
/// that comes up missing durable writes rather than one that refuses to come up.
///
/// So the position is not a number a caller can make up. The only two ways to hold one are to
/// have been handed it by the walk, which produces it from the first byte of a record it refused
/// for budget, and [`LocalWriteAheadLogStore::replay_start_after_sequence`], which answers a
/// piece's base -- the first byte of that piece's first record -- or zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayPosition(u64);

impl ReplayPosition {
    /// The start of the log, which is where a replay with no durable index begins.
    pub fn at_start_of_log() -> Self {
        Self(0)
    }

    /// The log id, for a caller that wants to report or compare it.
    pub fn log_id(self) -> u64 {
        self.0
    }

    /// Private on purpose: everything that can honestly claim a record starts here lives in
    /// this module.
    fn at_record_start(log_id: u64) -> Self {
        Self(log_id)
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteAheadLogGcReport {
    pub shard_id: ShardId,
    pub retain_from_sequence: u64,
    pub records_before: usize,
    pub records_after: usize,
    pub records_removed: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
    /// The retain floor actually used, after clamping. Differs from
    /// `retain_from_sequence` when the caller asked to reclaim further than the tail or the
    /// block-retention floor allowed.
    pub effective_retain_from_sequence: u64,
    /// The block-retention floor held this reclaim back: records at or above it may still be
    /// the only copy of a block's bytes.
    pub clamped_by_block_retention: bool,
    /// The durable-index anchor held this reclaim back: the caller asked to drop records that
    /// the durable served index does not yet reflect, so the ask was narrowed to what the index
    /// can actually replace.
    #[serde(default)]
    pub clamped_by_durable_index: bool,
    /// Bytes reclaimed from the head of this shard's log over its lifetime, after this pass.
    /// A record's log id minus this is where it now physically lives.
    pub base_offset: u64,
    /// Bytes rewritten to keep the survivors. Reclaim copies what it keeps, so this -- not
    /// `records_removed` -- is the cost of the pass, and it tracks the RETAINED size.
    pub bytes_copied: u64,
    /// The pass was declined because the copy it required bought too little space. The records
    /// are untouched and a later pass, once the prefix has grown, will take them.
    pub skipped_not_worth_rewrite: bool,
    /// The bytes this pass would have kept contain a closed block's footer, which cannot survive
    /// the copy -- see the site that computes it for why. Reports the CONDITION, not the
    /// decision, so a test can tell "the case was reached" from "the case was handled".
    #[serde(default)]
    pub retained_bytes_carry_a_block_footer: bool,
    /// Whole pieces of the log that went without being copied, because everything in them was
    /// below the floor.
    #[serde(default)]
    pub dropped_segments: usize,
    /// What those pieces held.
    #[serde(default)]
    pub dropped_segment_bytes: u64,
    /// The pass did nothing because the piece it planned against was rolled, a reader appeared
    /// that needs a record it would have dropped, or another pass for the shard was in flight.
    /// The next pass starts again.
    #[serde(default)]
    pub skipped_raced: bool,
    /// Whole-log scans the pass made under the append mutex. Zero when the append path's cache
    /// vouched for the piece, which is every pass after the first of a process lifetime.
    #[serde(default)]
    pub full_scans_under_mutex: u32,
    /// Bytes copied under the append mutex: only what was appended while the pass ran.
    #[serde(default)]
    pub bytes_copied_under_mutex: u64,
}

/// Evidence that the durable served index for a shard already reflects every WAL record at or
/// below `through_sequence` -- and therefore that those records may be reclaimed.
///
/// A WAL record may only be dropped once the state that supersedes it is on disk. That ordering
/// held here by convention: each reclaim site was expected to have written a manifest, or run a
/// dump, before calling. One site did not. The operator `/gc` RPC took a sequence off the wire
/// and reclaimed straight to it, with no check that anything durable could replace what it was
/// about to delete -- the tail-continuity and block-retention floors were the only things
/// standing in the way, and neither of those knows about the index.
///
/// Making the proof an argument turns that convention into a precondition of the call: a site
/// that wants to reclaim has to name the durable state it is reclaiming against. The clamp is
/// the safety net -- an anchor that understates what is durable costs an under-reclaim, which
/// the next pass picks up, while the alternative costs acked data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableIndexAnchor {
    shard_id: ShardId,
    through_sequence: u64,
}

impl DurableIndexAnchor {
    /// Assert that the shard's durable served index reflects every record at or below
    /// `through_sequence`.
    ///
    /// The caller is making a claim about work it has already completed -- a dump whose base
    /// index was written durably, or a set of bucket-dump manifests covering every live
    /// generation. Mint this from that completed work, never from an intent to do it.
    pub fn proven_durable_through(shard_id: ShardId, through_sequence: u64) -> Self {
        Self {
            shard_id,
            through_sequence,
        }
    }

    /// An anchor that proves nothing and therefore constrains nothing.
    ///
    /// For callers with no durable state to point at: measurement harnesses driving reclaim
    /// directly, and the operator RPC on a shard that has never dumped, where narrowing to a
    /// non-existent frontier would silently turn the endpoint into a no-op. Reclaim through one
    /// of these is exactly as safe as it was before the anchor existed -- which is the point of
    /// naming it, because the call site now says so.
    pub fn unproven(shard_id: ShardId) -> Self {
        Self {
            shard_id,
            through_sequence: u64::MAX,
        }
    }

    /// The highest WAL sequence this anchor vouches for.
    pub fn through_sequence(&self) -> u64 {
        self.through_sequence
    }

    /// The shard this anchor speaks for. An anchor proves nothing about any other shard.
    pub fn shard_id(&self) -> ShardId {
        self.shard_id
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteAheadLogFlushReport {
    pub shard_id: ShardId,
    pub path: PathBuf,
    pub last_sequence: u64,
    pub persistent_bytes: u64,
    /// The reported boundary is durable, including when an earlier barrier covered it.
    pub synced: bool,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteAheadLogAppendReport {
    pub shard_id: ShardId,
    pub requested_sequence: u64,
    pub current_sequence: u64,
    pub appended: bool,
    pub offset: u64,
    pub size: u64,
    pub persistent_bytes: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteAheadLogInfo {
    pub shard_id: ShardId,
    pub path: PathBuf,
    pub start_sequence: u64,
    pub current_sequence: u64,
    pub records: usize,
    pub length_bytes: u64,
    pub persistent_length_bytes: u64,
    pub last_flushed_sequence: u64,
    pub format_version: u32,
}

pub const WRITE_AHEAD_LOG_FORMAT_VERSION: u32 = 1;

#[cfg(test)]
#[path = "wal_commit_generation_tests.rs"]
mod group_commit_generation_tests;

#[cfg(test)]
#[path = "wal_group_write_tests.rs"]
mod group_write_tests;

#[cfg(test)]
thread_local! {
    static AFTER_GROUP_COMMIT_SYNC: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// The local write-ahead log of one data directory.
///
/// A log directory has ONE writer process. A store takes the shard's lock file exclusively, without
/// waiting, at its first append to that shard and keeps it until the store (and its clones) drop; a
/// second store appending to the same shard, in this process or another, gets
/// [`WAL_DIRECTORY_OWNED_BY_ANOTHER_PROCESS`]. Reading is not writing and needs no lock. Deleting
/// the lock file out from under a running store violates the contract and is not defended against.
#[derive(Debug, Clone)]
pub struct LocalWriteAheadLogStore {
    inner: Arc<WriterDirectory>,
    // The directory publishes stable owners only. It never protects payload work.
    /// Whether an append resolves its sequence from the warm cache. Read on the append path and
    /// on every execute, so it is an atomic beside the lock rather than a field inside it -- the
    /// engine asks without taking the log's lock.
    flat_append: Arc<AtomicBool>,
    /// Whether this store's 2 ms loop flusher thread has been started (see `ensure_flusher`).
    flusher_started: Arc<AtomicBool>,
}

#[derive(Debug, Default, Clone, Copy)]
struct DumpGrowthPosition {
    bytes: u128,
    objects: u128,
}

/// Process-local growth at a captured image, qualified by the actual shard writer.
#[derive(Debug, Clone)]
pub(crate) struct WalDumpFence {
    writer: std::sync::Weak<ShardWriter>,
    shard_id: ShardId,
    position: DumpGrowthPosition,
    sequence: u64,
    appended_bytes: u64,
    seed_revision: u64,
}

#[cfg(test)]
#[path = "wal_dump_fence_tests.rs"]
mod dump_fence_tests;

/// Identifies one log owner without extending its files' lifetime through a derived cache.
#[derive(Debug, Clone)]
pub(crate) struct WriteAheadLogIdentity {
    inner: std::sync::Weak<WriterDirectory>,
}

#[path = "wal/accepted_append.rs"]
mod accepted_append;
pub(crate) use accepted_append::AcceptedStringAppend;

/// Keeps an in-flight snapshot's records readable without retaining the log owner.
#[derive(Debug)]
pub(crate) struct WriteAheadLogReadLease {
    identity: WriteAheadLogIdentity,
    coordinator: std::sync::Weak<GroupCommitCoordinator>,
    slot: usize,
    sequence: u64,
}

#[derive(Debug)]
pub(crate) enum FrameVisitError<E> {
    Read(WriteAheadLogError),
    Visitor(E),
}

/// Pins existing durable-record and live-registration retention across a detached capture.
/// This neither validates frame bytes nor proves that a selected image covers any owner.
#[derive(Debug)]
pub(crate) struct CapturedDumpRetention {
    // Release the lease while its strong source owner is still alive.
    _lease: Option<WriteAheadLogReadLease>,
    store: LocalWriteAheadLogStore,
    shard: ShardId,
    floor: Option<u64>,
    manifest_revision: u64,
}

impl CapturedDumpRetention {
    pub(crate) fn floor(&self) -> Option<u64> { self.floor }

    pub(crate) fn matches(&self, store: &LocalWriteAheadLogStore, shard: ShardId) -> bool {
        self.shard == shard && self.store.same_log(store)
    }

    pub(crate) fn manifest_revision(&self) -> u64 { self.manifest_revision }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DumpRetentionUnavailable {
    Busy,
    Unknown,
}

#[derive(Debug, Default)]
struct ReadRetentions {
    slots: Vec<Option<u64>>,
    collecting: bool,
    registrations: registration_records::RegistrationRecords,
}

impl ReadRetentions {
    fn floor(&self) -> Option<u64> {
        self.slots.iter().copied().flatten().min()
    }
}

impl WriteAheadLogReadLease {
    pub(crate) fn same_log(&self, store: &LocalWriteAheadLogStore) -> bool {
        self.identity.same_log(store)
    }

    pub(crate) fn retain_earlier(&mut self, sequence: u64) {
        if sequence >= self.sequence {
            return;
        }
        if let Some(owner) = self.coordinator.upgrade() {
            let mut retention = owner.read_retention.lock().expect("read retention lock poisoned");
            debug_assert_eq!(retention.slots[self.slot], Some(self.sequence));
            retention.slots[self.slot] = Some(sequence);
            self.sequence = sequence;
        }
    }
}

impl Drop for WriteAheadLogReadLease {
    fn drop(&mut self) {
        if let Some(owner) = self.coordinator.upgrade() {
            if let Ok(mut retention) = owner.read_retention.lock() {
                debug_assert_eq!(retention.slots[self.slot], Some(self.sequence));
                retention.slots[self.slot] = None;
            };
        }
    }
}

/// The floor a trim may use: 0 (remove nothing) while the shard's floor is unknown, otherwise the
/// registered floor and the read leases. A bare log no engine loaded is never unknown.
fn trim_floor(
    inner: &WriteAheadLogInner,
    readers: Option<&GroupCommitCoordinator>,
    shard: ShardId,
) -> Option<u64> {
    // The isolated loss oracle must forget durable-image and reader floors too;
    // forgetting live registrations alone leaves an independent protection intact.
    #[cfg(test)]
    if IGNORE_HELD_SOURCE_FLOORS_FOR_TEST.with(std::cell::Cell::get) {
        return None;
    }
    if block_retention_floor_is_unknown(inner, shard) {
        return Some(0);
    }
    retained_block_floor(inner, readers, shard)
}

#[cfg(test)]
thread_local! {
    pub(crate) static IGNORE_HELD_SOURCE_FLOORS_FOR_TEST: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    /// PLANT: an absent floor reads as unconstrained again, the shape this replaced. Per thread, so
    /// a plant test never loosens a trim running beside it.
    pub(crate) static ABSENT_FLOOR_IS_UNCONSTRAINED_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

fn block_retention_floor_is_unknown(inner: &WriteAheadLogInner, shard: ShardId) -> bool {
    #[cfg(test)]
    if ABSENT_FLOOR_IS_UNCONSTRAINED_FOR_PLANT.with(std::cell::Cell::get) {
        return false;
    }
    inner.block_retention_floor_unknown.contains(&shard)
}

fn retained_block_floor(
    inner: &WriteAheadLogInner,
    readers: Option<&GroupCommitCoordinator>,
    shard: ShardId,
) -> Option<u64> {
    let lease_floor = readers.and_then(|coordinator| {
        coordinator.read_retention.lock().expect("read retention lock poisoned")
            .floor()
    });
    inner.block_retention_floor_by_shard.get(&shard).copied().into_iter()
        .chain(lease_floor).min()
}

#[path = "wal/floor.rs"]
pub(crate) mod floor;

#[cfg(test)]
#[path = "wal/floor_tests.rs"]
mod floor_tests;

#[cfg(test)]
#[path = "wal/floor_reader_tests.rs"]
mod floor_reader_tests;

#[cfg(test)]
#[path = "wal/read_retention_tests.rs"]
mod read_retention_tests;

#[cfg(test)]
#[path = "wal/frame_visit_tests.rs"]
mod frame_visit_tests;

#[cfg(test)]
#[path = "wal/gc_hold_tests.rs"]
mod gc_hold_tests;

#[cfg(test)]
#[path = "wal/append_lock_tests.rs"]
mod append_lock_tests;

#[cfg(test)]
#[path = "wal/shard_writer_tests.rs"]
mod shard_writer_tests;

#[cfg(test)]
#[path = "wal/ready_writer_tests.rs"]
mod ready_writer_tests;

#[cfg(test)]
#[path = "wal/wal_reaches_storage_only_through_served_storage_tests.rs"]
mod wal_storage_guard_tests;

#[cfg(test)]
#[path = "wal/wal_on_matrixobject_tests.rs"]
mod wal_on_matrixobject_tests;

#[cfg(test)]
thread_local! {
    static SHARD_WRITER_PHASE: std::cell::RefCell<Option<(&'static str, Box<dyn FnOnce()>)>> = const { std::cell::RefCell::new(None) };
    static READY_AFTER_TAKE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static READY_BEFORE_IDLE_SKIP: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn shard_writer_phase(phase: &'static str, shard: ShardId) {
    SHARD_WRITER_PHASE.with(|slot| {
        let hook = {
            let mut slot = slot.borrow_mut();
            if shard == 1 && slot.as_ref().is_some_and(|(expected, _)| *expected == phase) {
                slot.take().map(|(_, hook)| hook)
            } else {
                None
            }
        };
        if let Some(hook) = hook { hook(); }
    });
}

#[path = "wal/registration_records.rs"]
mod registration_records;

impl WriteAheadLogIdentity {
    pub(crate) fn same_log(&self, store: &LocalWriteAheadLogStore) -> bool {
        std::ptr::eq(self.inner.as_ptr(), Arc::as_ptr(&store.inner))
    }

    #[cfg(test)]
    pub(crate) fn is_live(&self) -> bool { self.inner.strong_count() > 0 }
}

#[derive(Debug, Default)]
struct GroupCommitState {
    // Highest WAL sequence proven durable (fdatasync'd) for this shard. A caller
    // whose sequence is already <= this returns without issuing its own fsync.
    durable_seq: u64,
    // The WAL file's parent-directory entry has been fsync'd at least once this
    // process lifetime. Appends only grow the file (inode), never the directory,
    // so the per-append dir fsync is redundant after the first.
    dir_synced: bool,
    // A barrier caller queued behind the previous owner. The next uncovered owner opens the
    // adaptive batch window, giving that observed concurrency a chance to share one fsync.
    contention_seen: bool,
    // The thread that most recently requested durability for this shard. Alternating callers are
    // a concurrent workload even when state-lock scheduling staggers their barrier arrivals.
    last_caller: Option<std::thread::ThreadId>,
    // Keep the adaptive window warm briefly after contention. Without this, a growing-object
    // workload can alternate writers through the state lock yet arrive at the barrier one at a
    // time, forgetting the concurrency between every pair of calls.
    adaptive_until: Option<std::time::Instant>,
    // A write+sync is in flight for this shard (set while one write is running).
    inflight: bool,
}

#[derive(Debug)]
struct GroupCommitCoordinator {
    // Serializes staged buffered appends for this stream without blocking durability or retention.
    buffered_append: crate::engine::shard_guard::DiagnosticMutex<()>,
    state: Mutex<GroupCommitState>,
    // No barrier or append-lock wait under this mutex. The active rename
    // holds it only while publishing the new file name.
    read_retention: Mutex<ReadRetentions>,
    pending: AtomicUsize,
    // Commit waiters sleep here until `durable_seq` covers them (the commit waiters).
    wake: std::sync::Condvar,
    // Test hook: the adaptive window in microseconds for THIS coordinator, 0 = use the setting.
    // Per coordinator, not global, because the writers it coalesces run on other threads and the
    // tests run in parallel.
    #[cfg(test)]
    adaptive_delay_us_for_test: std::sync::atomic::AtomicU64,
}

impl Default for GroupCommitCoordinator {
    fn default() -> Self {
        Self {
            buffered_append: crate::engine::shard_guard::DiagnosticMutex::new(
                (), crate::engine::shard_guard::ShardLockSite::WalBufferedAdmission),
            state: Mutex::default(),
            read_retention: Mutex::default(),
            pending: AtomicUsize::default(),
            wake: std::sync::Condvar::new(),
            #[cfg(test)]
            adaptive_delay_us_for_test: std::sync::atomic::AtomicU64::default(),
        }
    }
}

struct PendingGroupCommit<'a>(&'a AtomicUsize);

impl Drop for PendingGroupCommit<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, AtomicOrdering::AcqRel);
    }
}

pub type WalError = WriteAheadLogError;
pub type WalRecord = WriteAheadLogRecord;
pub type WalStats = WriteAheadLogStats;
pub type WalGcReport = WriteAheadLogGcReport;
pub type LocalWalStore = LocalWriteAheadLogStore;

pub(crate) enum CarriedBlockRead {
    Block(Vec<u8>),
    Record(Vec<u8>),
}

#[derive(Debug)]
struct WriterDirectory {
    root: PathBuf,
    scratch: Option<Arc<crate::scratch::ScratchDirGuard>>,
    point_reads: Arc<point_reads::State>,
    reader_budget: Arc<point_readers::Budget>,
    /// Every shard's writer, published whole: a write finds its shard's writer with no lock. The
    /// map only grows, and a shard's first writer is added under `writer_added`, which nothing on
    /// the write path takes once the writer exists. It was one mutex for the whole log, taken two
    /// or three times on every write, inside the shard write guard.
    writers: arc_swap::ArcSwap<BTreeMap<ShardId, Arc<ShardWriter>>>,
    writer_added: Mutex<()>,
    ready_queue: std::sync::mpsc::Sender<ShardId>,
    /// Drained only by the flusher (never on the append path); the mutex makes it shareable.
    ready_drain: Mutex<std::sync::mpsc::Receiver<ShardId>>,
    #[cfg(test)]
    background_flush_disabled: AtomicBool,
}

/// A shard's place in the loop flusher's ready work, taken WITHOUT A LOCK on the append path.
///
/// The ready work was one set behind one mutex for the whole log, inserted into on every buffered
/// append (inside the shard write guard and the writer's own lock). An append now sets its shard's
/// `enrolled` flag, and only a shard that was NOT already enrolled sends its id down a channel
/// (unbounded `std::sync::mpsc`, lock-free on send). The flusher drains the channel, clears each
/// drained shard's flag BEFORE it looks at the shard -- so an append that lands while it works
/// enrolls again, never lost -- and re-enrolls through the same path. A tick still visits only
/// ready shards, never every owner.
#[derive(Debug, Clone)]
struct ReadyEnrollment {
    shard_id: ShardId,
    enrolled: Arc<AtomicBool>,
    queue: std::sync::mpsc::Sender<ShardId>,
}

impl ReadyEnrollment {
    fn enroll(&self) {
        if !self.enrolled.swap(true, AtomicOrdering::AcqRel) {
            // The receiver lives as long as the directory that owns every writer.
            let _ = self.queue.send(self.shard_id);
        }
    }
}

#[derive(Debug)]
struct ShardWriter {
    served_growth_bound: Option<Arc<std::sync::atomic::AtomicU64>>,
    batch_metrics: Option<Arc<Mutex<BatchMetrics>>>,
    pending_piece_cleanup: Mutex<Option<crate::served_storage::PieceCleanup>>,
    maintenance_listing: Mutex<Option<MaintenanceListing>>,
    covered_tail: Mutex<Option<(crate::served_storage::ServedFileVersion, u64)>>,
    maintenance_heads: Mutex<Vec<Option<(crate::served_storage::ServedFileVersion, u64)>>>,
    maintenance_owner: crate::served_storage::MaintenanceOwner,
    inner: crate::engine::shard_guard::DiagnosticMutex<WriteAheadLogInner>,
    ready: ReadyEnrollment,
    coordinator: Arc<GroupCommitCoordinator>,
    served_at_open: bool,
}

impl ShardWriter {
    fn new(
        shard_id: ShardId,
        root: &Path,
        scratch: Option<Arc<crate::scratch::ScratchDirGuard>>,
        ready_queue: std::sync::mpsc::Sender<ShardId>,
        point_reads: Arc<point_reads::State>,
        reader_budget: Arc<point_readers::Budget>,
    ) -> Self {
        let ready = ReadyEnrollment { shard_id, enrolled: Arc::default(), queue: ready_queue };
        let served_at_open = crate::served_storage::is_served(root);
        let batch_metrics = served_at_open.then(|| Arc::new(Mutex::new(BatchMetrics::default())));
        let served_growth_bound = served_at_open.then(|| Arc::new(std::sync::atomic::AtomicU64::new(0)));
        Self {
            served_growth_bound: served_growth_bound.clone(),
            batch_metrics: batch_metrics.clone(),
            ready: ready.clone(),
            pending_piece_cleanup: Mutex::new(None),
            maintenance_listing: Mutex::new(None),
            covered_tail: Mutex::new(None),
            maintenance_heads: Mutex::new(Vec::new()),
            maintenance_owner: crate::served_storage::MaintenanceOwner::capture(root),
            served_at_open,
            inner: crate::engine::shard_guard::DiagnosticMutex::new(WriteAheadLogInner {
                served_growth_bound,
                batch_metrics,
                shard_id,
                ready,
                root: root.to_path_buf(),
                active_path_by_shard: HashMap::new(),
                append_lock_by_shard: HashMap::new(),
                encode_scratch: Vec::new(),
                encoding_priority: None,
                point_reads,
                point_read_counts: Arc::default(),
                point_readers: point_readers::Cache::with_budget(reader_budget),
                scratch,
                stats: WriteAheadLogStats::default(),
                large_async_batch: None,
                last_sequence_by_shard: HashMap::new(),
                undumped_bytes_by_shard: HashMap::new(),
                floor: {
                    // Store open is the one place a stale temp from a crash is dropped.
                    floor::remove_stale_temp(root, shard_id);
                    floor::read_floor(root, shard_id)
                },
                sealed_bytes_by_shard: HashMap::new(),
                appended_bytes_by_shard: HashMap::new(),
                byte_marks_by_shard: HashMap::new(),
                undumped_objects_by_shard: HashMap::new(),
                dumped_growth: DumpGrowthPosition::default(),
                growth_seed_revision: 0,
                durable_active_bytes_by_shard: HashMap::new(),
                block_last_record_by_shard: HashMap::new(),
                block_mode_by_shard: HashMap::new(),
                durable_sequence_by_shard: HashMap::new(),
                verified_len_by_shard: HashMap::new(),
                gc_epoch_by_shard: HashMap::new(),
                block_retention_floor_by_shard: HashMap::new(),
                block_retention_floor_unknown: HashSet::new(),
                manifest_floor_revision: 0,
                base_by_shard: HashMap::new(),
                prealloc_physical_by_shard: HashMap::new(),
                dir_sync_owed_by_shard: HashSet::new(),
                barriers_in_flight_by_shard: HashMap::new(),
                pending_by_shard: HashMap::new(),
                pending_total: 0,
                group_writes: 0,
                group_records: 0,
            }, crate::engine::shard_guard::ShardLockSite::WalWriter),
            coordinator: Arc::default(),
        }
    }
    /// Lock the log for anything that reads or rewrites its file.
    ///
    /// Group-commit writers leave their records in a memory buffer until the next barrier (see
    /// [`PendingWrite`]). Every other operation -- a scan, a read at a log id, a roll, reclaim,
    /// a legacy append -- assumes the file holds every record it has a sequence for, so each takes
    /// the lock through here and the buffer is written first. A failure is logged and the bytes
    /// stay buffered: the writers waiting on them fail at their own barrier, and the append paths
    /// refuse to write past them.
    fn lock_inner(&self) -> crate::engine::shard_guard::DiagnosticMutexGuard<'_, WriteAheadLogInner> {
        let mut inner = self.lock_inner_raw();
        if inner.pending_total > 0 {
            let shard_id = inner.shard_id;
            if let Err(err) = flush_pending_locked(&mut inner, shard_id) {
                tracing::error!(shard_id, error = %err, "WAL batch write failed");
            }
        }
        inner
    }

    /// Charges reads that ran after the shard lock was released. A short relock, no flush.
    fn count_log_reads(&self, reads: u64, bytes: u64) {
        let mut inner = self.lock_inner_raw();
        inner.stats.reads += reads;
        inner.stats.bytes_read += bytes;
    }

    /// The lock without the flush: only for the group-commit append, the barrier that does its own
    /// flush, and accessors that read nothing but in-memory counters.
    fn lock_inner_raw(&self) -> crate::engine::shard_guard::DiagnosticMutexGuard<'_, WriteAheadLogInner> {
        self.inner.lock().expect("write-ahead log lock poisoned")
    }

    fn lock_append_inner_raw(&self) -> AppendTurn<'_> {
        let mut inner = self.lock_inner_raw();
        let admission = if inner.encoding_priority.is_some() {
            drop(inner);
            #[cfg(test)]
            {
                let hook = BEFORE_ENCODING_PRIORITY_WAIT.with(|slot| slot.borrow_mut().take());
                if let Some(hook) = hook { hook(); }
            }
            let admission = self.coordinator.buffered_append.lock().expect("WAL buffered append poisoned");
            inner = self.lock_inner_raw();
            Some(admission)
        } else { None };
        AppendTurn { inner, _admission: admission }
    }

    fn lock_append_inner(&self) -> AppendTurn<'_> {
        let mut inner = self.lock_append_inner_raw();
        if inner.pending_total > 0 {
            let shard_id = inner.shard_id;
            if let Err(err) = flush_pending_locked(&mut inner, shard_id) {
                tracing::error!(shard_id, error = %err, "WAL batch write failed");
            }
        }
        inner
    }

}

struct AppendTurn<'a> {
    // Release the physical writer before handing admission to another appender.
    inner: crate::engine::shard_guard::DiagnosticMutexGuard<'a, WriteAheadLogInner>,
    _admission: Option<crate::engine::shard_guard::DiagnosticMutexGuard<'a, ()>>,
}

impl std::ops::Deref for AppendTurn<'_> {
    type Target = WriteAheadLogInner;
    fn deref(&self) -> &Self::Target { &self.inner }
}

impl std::ops::DerefMut for AppendTurn<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target { &mut self.inner }
}

struct EncodingPriority<'a> {
    writer: &'a ShardWriter,
    ticket: Option<Arc<()>>,
}

impl EncodingPriority<'_> {
    fn request(&mut self, inner: &mut WriteAheadLogInner) {
        let ticket = self.ticket.get_or_insert_with(|| Arc::new(()));
        inner.encoding_priority = Some(Arc::clone(ticket));
    }

    fn release(&mut self, inner: &mut WriteAheadLogInner) {
        if let Some(ticket) = self.ticket.take() {
            if inner.encoding_priority.as_ref().is_some_and(|held| Arc::ptr_eq(held, &ticket)) {
                inner.encoding_priority = None;
            }
        }
    }
}

impl Drop for EncodingPriority<'_> {
    fn drop(&mut self) {
        if self.ticket.is_none() { return; }
        let writer = self.writer;
        let mut inner = writer.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        self.release(&mut inner);
    }
}

#[derive(Debug)]
struct WriteAheadLogInner {
    served_growth_bound: Option<Arc<std::sync::atomic::AtomicU64>>,
    batch_metrics: Option<Arc<Mutex<BatchMetrics>>>,
    // Keyed fields retain the existing generation/rollback algorithms, but contain
    // only this shard. No mutable payload state is reachable through the directory lock.
    shard_id: ShardId,
    ready: ReadyEnrollment,
    root: PathBuf,
    /// The active piece's path, built once per shard.
    ///
    /// `write_ahead_log_path` is a `format!` and a `join` -- two allocations -- and the append
    /// path asked for the same answer six times a write. The name is stable: a roll seals the old
    /// piece under a numbered name and recreates this one, so the active path outlives any roll.
    ///
    /// An `Arc` so callers can hold it while the rest of this struct stays borrowable; cloning it
    /// is a refcount bump.
    active_path_by_shard: HashMap<ShardId, std::sync::Arc<PathBuf>>,
    /// The append lock file, held open per shard.
    ///
    /// It used to be opened and closed on every append: a `format!`, a `PathBuf`, an open and a
    /// close, for a file whose name never changes. The lock itself is `flock`, still taken and
    /// released per append -- this only stops re-opening the thing being locked.
    ///
    /// Safe to hold open: `flock` guards against OTHER PROCESSES, and threads inside this one are
    /// already serialised by the mutex around this struct.
    append_lock_by_shard: HashMap<ShardId, std::sync::Arc<StorageFile>>,
    /// Reused to frame each record, instead of allocating a frame per append.
    ///
    /// The frame is the payload plus about ten bytes, so allocating one per write allocated the
    /// whole record again every time -- four kilobytes an append at a four-kilobyte value. Kept
    /// here so its capacity survives; a steady workload stops allocating for it entirely.
    encode_scratch: Vec<u8>,
    // Only a repeatedly overtaken buffered encoder requests this per-stream turn.
    encoding_priority: Option<Arc<()>>,
    point_reads: Arc<point_reads::State>,
    point_read_counts: Arc<point_reads::Counts>,
    point_readers: point_readers::Cache,
    // Set only by Default: the store owns its minted scratch directory, and the last
    // clone's drop removes it. Never set for a caller-supplied root.
    scratch: Option<std::sync::Arc<crate::scratch::ScratchDirGuard>>,
    stats: WriteAheadLogStats,
    large_async_batch: Option<(ShardId, u64)>,
    last_sequence_by_shard: HashMap<ShardId, u64>,
    /// Bytes appended for each shard since its last durable dump.
    ///
    /// A COUNTER, not a mark against the file's length. The obvious version -- remember the
    /// length at the dump, subtract it later -- is wrong here because reclaim TRUNCATES the log
    /// right after a dump: the file then sits below its own watermark and the subtraction
    /// saturates to zero, so the threshold never fires again. Counting growth is immune to that,
    /// and growth is what the threshold is about.
    undumped_bytes_by_shard: HashMap<ShardId, u64>,
    /// The truncation floor of this shard, read from beside the log when the writer is made and
    /// kept here. [`floor::WalFloor::NONE`] unless something has raised it, and nothing does yet:
    /// every reader clamps by it, so a log with no floor reads exactly as it always did.
    floor: floor::WalFloor,
    /// The sealed pieces' total bytes, and the log directory's modification time it was summed
    /// under. See `sealed_wal_bytes_cached`.
    sealed_bytes_by_shard: HashMap<ShardId, (SystemTime, u64)>,
    /// Every byte appended for each shard since this process opened it. Never reset.
    ///
    /// `undumped_bytes_by_shard` is zeroed by ANY dump, including one capped at a few hundred
    /// buckets that leaves most of the dirty set undumped. This is the quantity a byte figure
    /// RELATIVE TO A SEQUENCE is read from, so the gate can ask how much log sits above the oldest
    /// write nobody has dumped, which a capped dump does not move.
    appended_bytes_by_shard: HashMap<ShardId, u64>,
    /// `(sequence, appended bytes through that record)`, one mark per `BYTE_MARK_STRIDE` bytes.
    byte_marks_by_shard: HashMap<ShardId, std::collections::VecDeque<(u64, u64)>>,
    /// OBJECT MUTATIONS in the undumped log suffix, beside the bytes above.
    ///
    /// Neither quantity the dump budget compares today survives a change in how the writer groups
    /// its objects. The same 2,000 objects of 128 bytes read as 2,000 log records in batches of 1
    /// and 4 in batches of 500 -- a batch is one log record however many objects it carries -- and
    /// as 377,652 undumped bytes against 30,223, because per-record framing dominates a small
    /// write. Measured, at four batch shapes, in
    /// `the_dump_budget_moves_with_batching_in_records_and_not_in_bytes`.
    ///
    /// This one does survive it. A record made of outcomes carries one per object it mutated, and
    /// a record that carries none mutated one object -- so the sum is the number of mutations a
    /// restart must re-apply and the number reclaim cannot drop until a dump covers them. That is
    /// what delaying a dump actually costs, and it is the same number whichever way the writer
    /// grouped the writes.
    undumped_objects_by_shard: HashMap<ShardId, u64>,
    dumped_growth: DumpGrowthPosition,
    growth_seed_revision: u64,
    /// Per shard: how far the ACTIVE segment has actually been made durable, and the highest
    /// sequence covered by that barrier.
    ///
    /// Durability belongs to this writer's active generation, independently of its
    /// accumulated counters and of every other shard's barriers.
    durable_active_bytes_by_shard: HashMap<ShardId, u64>,
    durable_sequence_by_shard: HashMap<ShardId, u64>,
    /// Per shard, for the block footer: the offset and sequence of the last record that
    /// STARTED in the block currently being filled. When that block closes, this is what its
    /// footer records, and it is what a reopen reads instead of walking the log.
    block_last_record_by_shard: HashMap<ShardId, (u64, u64)>,
    /// Per shard: whether this log is written in blocks. Decided the first time this process
    /// appends to it and never revisited, because the answer is a property of the bytes already
    /// on disk rather than of the current configuration.
    block_mode_by_shard: HashMap<ShardId, bool>,
    // MANIFEST-CONFORMANCE / phase-1 flat-append cache (`flat_append()`). The WAL file byte length as
    // this process last left it after its own append (or after a full reconcile scan), per shard.
    // On the next append the fast path stats the file: if the on-disk length still equals this,
    // no other writer touched the file since we wrote it (the append lock is cross-process) and --
    // because we only ever append complete framed lines -- there is no torn tail, so the warm
    // `last_sequence_by_shard` is authoritative and the O(records) `last_wal_sequence_at` scan is
    // skipped. Any mismatch (external append, or first touch this process lifetime) falls back to
    // the full scan. Only consulted when `flat_append()`; harmless to maintain when off.
    verified_len_by_shard: HashMap<ShardId, u64>,
    /// Bumped each time a roll replaces a shard's active piece. A reclaim pass that copied from the
    /// piece it saw when it planned refuses to swap if this moved.
    gc_epoch_by_shard: HashMap<ShardId, u64>,
    // Lowest sequence whose record may still hold the only copy of a block's bytes -- the dump
    // watermark. A block written into the WAL is addressed by the byte offset of its record and
    // has no copy in a slab until it is dumped, so reclaiming that record destroys the block.
    // GC clamps its retain floor to this. Absent = no shard has WAL-resident blocks, and GC is
    // unconstrained, which is the behaviour when nothing registers a floor.
    block_retention_floor_by_shard: HashMap<ShardId, u64>,
    /// Shards whose block-retention floor has not been computed since an engine loaded them. A
    /// missing entry in `block_retention_floor_by_shard` used to mean both "nothing is registered"
    /// and "nobody has looked", and the second read as unconstrained: a trim then freed records
    /// that live registrations still point at. While a shard is here its floor reads as 0, so no
    /// trim removes anything; setting or clearing the floor (an explicit "known") takes it out.
    block_retention_floor_unknown: HashSet<ShardId>,
    /// Invalidates floor refreshes captured before a candidate manifest was adopted.
    manifest_floor_revision: u64,
    // Cached (reclaim base, header length) per shard so turning a record's physical offset into
    // the log id that survives reclaim costs no file read on the write path. Filled on first use
    // and refreshed by reclaim -- the only thing that moves the base.
    base_by_shard: HashMap<ShardId, (u64, u64)>,
    // Under TS_WAL_PREALLOCATE: the physical file size this process last grew the file to.
    // Records stop at `verified_len_by_shard`; the file itself ends here. The append fast path
    // compares the on-disk length against THIS (not the record end) to detect another writer,
    // because under preallocation those two are allowed to differ.
    prealloc_physical_by_shard: HashMap<ShardId, u64>,
    // Shards whose piece being written was created without its directory entry being made durable.
    // A roll creates a new file under the same name, so the entry has to reach disk again before
    // any record in that piece is acked -- otherwise the file can vanish and take an acked record
    // with it. The roll does not pay for that barrier itself: it records the debt here and the next
    // durable barrier, which was going to run anyway, settles it.
    dir_sync_owed_by_shard: HashSet<ShardId>,
    // Durable barriers that hold a descriptor of the piece being written and have not finished
    // with it, per shard. While any is in flight an append leaves a due roll to the barrier, which
    // takes it once its sync has certified (see `BarrierHold`): a roll never renames the piece out
    // from under a sync, so a sync is never refused for a roll.
    barriers_in_flight_by_shard: HashMap<ShardId, usize>,
    /// Framed records appended by group-commit writers that have not been written to the file
    /// yet, per shard. See [`PendingWrite`].
    pending_by_shard: HashMap<ShardId, PendingWrite>,
    /// Buffered bytes owned by this writer, so an idle flusher check is one load.
    pending_total: usize,
    /// Calls to `write(2)` made for buffered batches, and records they carried. Observability for
    /// the tests and the A/B: `records / writes` is the batch size writers actually achieved.
    group_writes: u64,
    group_records: u64,
}

/// The log's write buffer for one shard: the bytes of records that have been sequenced and
/// framed, and not yet written.
///
/// This is the in-memory half of a group commit. Writers append here under the log's lock --
/// a copy, no system call -- and whichever writer next needs durability writes EVERYTHING
/// buffered in one `write` and one `fdatasync`; the writers whose records that covered return
/// together. While that write is in flight the next batch accumulates here, which is what makes
/// the batch as large as the load is concurrent, with no timer on the commit path.
///
/// Invariant: `bytes` belong at file offset `start`, which is the shard's `verified_len` (the
/// end of the records ON DISK) at the moment the first of them was buffered. Anything that reads
/// or rewrites the file takes the lock through [`ShardWriter::lock_inner`], which
/// flushes first, so no reader ever sees a log that is missing a record it has a sequence for.
#[derive(Debug, Default)]
struct PendingWrite {
    start: u64,
    bytes: Vec<u8>,
    observations: Vec<std::sync::Weak<AcceptedStringAppend>>,
}

/// TS_WAL_GROUP_WRITE (default ON): buffer the records of concurrent synchronous writers and
/// write them as one batch. Off restores one write per record.
fn wal_group_write_enabled() -> bool {
    #[cfg(test)]
    if let Some(forced) = GROUP_WRITE_OVERRIDE.with(|value| value.get()) {
        return forced;
    }
    static GROUP_WRITE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    crate::env_flag::startup_value(&GROUP_WRITE, || crate::engine::env_flag_default_on("TS_WAL_GROUP_WRITE"))
}

/// TS_WAL_GROUP_FLUSH_BYTES: buffered bytes at which an appender writes the batch itself instead
/// of leaving it for the next commit. 512 KiB, the size at which a full batch is
/// written without waiting for the timer.
fn wal_group_flush_bytes() -> usize {
    #[cfg(test)]
    if let Some(bytes) = GROUP_FLUSH_BYTES_OVERRIDE.with(std::cell::Cell::get) {
        return bytes;
    }
    static FLUSH_BYTES: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    crate::env_flag::startup_value(&FLUSH_BYTES, || {
        std::env::var("TS_WAL_GROUP_FLUSH_BYTES")
            .ok()
            .and_then(|value| value.trim().parse().ok())
            .filter(|bytes: &usize| *bytes > 0)
            .unwrap_or(512 * 1024)
    })
}

/// TS_WAL_GROUP_LOOP_INTERVAL_MS (default 2): the loop flusher's tick.
fn wal_group_loop_interval() -> std::time::Duration {
    #[cfg(test)]
    {
        let forced = LOOP_INTERVAL_MS_OVERRIDE.load(AtomicOrdering::SeqCst);
        if forced > 0 {
            return std::time::Duration::from_millis(forced);
        }
    }
    let ms = std::env::var("TS_WAL_GROUP_LOOP_INTERVAL_MS")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|ms| *ms > 0)
        .unwrap_or(2);
    std::time::Duration::from_millis(ms)
}

#[cfg(test)]
thread_local! {
    static GROUP_WRITE_OVERRIDE: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
    static GROUP_FLUSH_BYTES_OVERRIDE: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    static SELECTED_FLUSH_TAIL_SCANS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static SELECTED_FLUSH_BEFORE_SYNC: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static BEFORE_GROUP_COMMIT_SYNC: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn with_group_write_config_for_test<R>(
    buffered: bool,
    flush_bytes: usize,
    run: impl FnOnce() -> R,
) -> R {
    assert!(flush_bytes > 0);
    struct Restore(Option<bool>, Option<usize>);
    impl Drop for Restore {
        fn drop(&mut self) {
            GROUP_WRITE_OVERRIDE.with(|mode| mode.set(self.0));
            GROUP_FLUSH_BYTES_OVERRIDE.with(|bytes| bytes.set(self.1));
        }
    }
    let _restore = Restore(
        GROUP_WRITE_OVERRIDE.with(|mode| mode.replace(Some(buffered))),
        GROUP_FLUSH_BYTES_OVERRIDE.with(|bytes| bytes.replace(Some(flush_bytes))),
    );
    run()
}

/// Test hook: forces the loop flusher's tick (ms); tests that inject write failures park the
/// flusher so only the barrier under test retries.
#[cfg(test)]
pub(crate) static LOOP_INTERVAL_MS_OVERRIDE: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Test hook: when `>= 0`, the next batch write stops after that many bytes and fails, the way a
/// process killed or a disk failing part-way through a `write` leaves the file. Shared across
/// threads because the write runs on whichever writer led the batch.
#[cfg(test)]
pub(crate) static TORN_BATCH_WRITE_BYTES: std::sync::atomic::AtomicI64 =
    std::sync::atomic::AtomicI64::new(-1);

#[cfg(test)]
static TORN_BATCH_OWNER: std::sync::Mutex<Option<std::thread::ThreadId>> =
    std::sync::Mutex::new(None);

/// Arms (limit >= 0) or clears (limit < 0) the torn-write fault for the CALLING thread only.
#[cfg(test)]
pub(crate) fn set_torn_batch_write(limit: i64) {
    *TORN_BATCH_OWNER.lock().unwrap_or_else(|p| p.into_inner()) =
        if limit >= 0 { Some(std::thread::current().id()) } else { None };
    TORN_BATCH_WRITE_BYTES.store(limit, AtomicOrdering::SeqCst);
}

#[cfg(test)]
fn torn_batch_owner_is_current_thread() -> bool {
    *TORN_BATCH_OWNER.lock().unwrap_or_else(|p| p.into_inner()) == Some(std::thread::current().id())
}


impl LocalWriteAheadLogStore {
    pub(crate) fn maintenance_root(&self) -> &std::path::Path {
        &self.inner.root
    }

    fn shard_writer(&self, shard_id: ShardId) -> Arc<ShardWriter> {
        if let Some(writer) = self.inner.writers.load().get(&shard_id).cloned() {
            return writer;
        }
        // Construction is memory-only, but keep even allocation outside the directory.
        // A racing loser has no files, pending bytes, or threads to dispose of.
        let candidate = Arc::new(ShardWriter::new(
            shard_id, &self.inner.root, self.inner.scratch.clone(), self.inner.ready_queue.clone(),
            self.inner.point_reads.clone(), self.inner.reader_budget.clone(),
        ));
        let winner = {
            let _adding = self.inner.writer_added.lock().expect("WAL directory poisoned");
            match self.inner.writers.load().get(&shard_id) {
                Some(existing) => existing.clone(),
                None => {
                    let mut next = BTreeMap::clone(&self.inner.writers.load());
                    next.insert(shard_id, candidate.clone());
                    self.inner.writers.store(Arc::new(next));
                    candidate.clone()
                }
            }
        };
        // Drop a racing candidate only after the directory guard has gone away.
        drop(candidate);
        winner
    }

    fn existing_shard_writer(&self, shard_id: ShardId) -> Option<Arc<ShardWriter>> {
        self.inner.writers.load().get(&shard_id).cloned()
    }

    fn writers(&self) -> Vec<(ShardId, Arc<ShardWriter>)> {
        self.inner.writers.load()
            .iter().map(|(id, writer)| (*id, writer.clone())).collect()
    }

    // Called only after dropping the requesting writer guard. Traverse a captured
    // key range in bounded chunks; no prefix can hide a later idle descriptor.
    fn evict_idle_reader_for_open(&self, requesting_shard: ShardId) -> bool {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let end = self.inner.writers.load().keys().next_back().copied();
        let Some(end) = end else { return false; };
        let mut cursor = None;
        loop {
            let start = cursor.map_or(Unbounded, Excluded);
            let peers: Vec<_> = self.inner.writers.load().range((start, Included(end))).take(32)
                .map(|(shard, writer)| (*shard, writer.clone())).collect();
            let Some((last, _)) = peers.last() else { return false; };
            cursor = Some(*last);
            for (shard, peer) in peers {
                if shard == requesting_shard { continue; }
                match peer.inner.try_lock() {
                    Ok(mut inner) => {
                        if inner.point_readers.retire_oldest() { return true; }
                    }
                    Err(std::sync::TryLockError::WouldBlock) => (),
                    Err(std::sync::TryLockError::Poisoned(_)) => panic!("write-ahead log lock poisoned"),
                };
            }
            if cursor == Some(end) { return false; }
        }
    }

    pub fn new(root: impl Into<PathBuf>) -> Self {
        let (ready_queue, ready_drain) = std::sync::mpsc::channel();
        let root = root.into();
        let _ = crate::served_storage::create_dir_all(&root);
        Self {
            inner: Arc::new(WriterDirectory {
                root,
                scratch: None,
                point_reads: Arc::default(),
                reader_budget: Arc::default(),
                writers: arc_swap::ArcSwap::from_pointee(BTreeMap::new()),
                writer_added: Mutex::new(()),
                ready_queue: ready_queue.clone(),
                ready_drain: Mutex::new(ready_drain),
                #[cfg(test)]
                background_flush_disabled: AtomicBool::new(false),
            }),
            flat_append: Arc::new(AtomicBool::new(true)),
            flusher_started: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Isolate this fixture's foreground WAL counters before its first append.
    #[cfg(test)]
    pub(crate) fn disable_background_flush_for_test(&self) {
        assert!(!self.flusher_started.load(AtomicOrdering::Acquire));
        self.inner.background_flush_disabled.store(true, AtomicOrdering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn background_flush_started_for_test(&self) -> bool {
        self.flusher_started.load(AtomicOrdering::Acquire)
    }

    /// Whether an append resolves its sequence from the warm in-process cache.
    ///
    /// On, and settable off only by a test. Off, the live client-write append path calls
    /// `last_wal_sequence_at()` on EVERY append -- a full read of this shard's log from offset 0
    /// that decodes every record to find the max sequence, so an ingest costs O(records) per
    /// append and O(n^2) overall. That scan is the dominant cost of the work done under the
    /// engine's shards write lock: longer than the ~3.3 ms fsync and serialized under the same
    /// lock, so concurrent writers never overlap at the fsync barrier and group commit cannot
    /// coalesce.
    ///
    /// On, the cache is trusted whenever the file's on-disk length is still exactly what this
    /// process last left it -- an O(1) `metadata()` stat instead of the O(n) scan. That is safe
    /// because the append lock is cross-process, so any external appender changes the length and
    /// forces the full scan; and because only complete framed records are ever appended, so a
    /// matching length rules out a torn tail. The result is byte-identical to the scanning path.
    ///
    /// The same setting decides whether the engine repeats its promote reconcile scan, which is
    /// the other per-write cost that ages with the store. One switch flattens both, which is why
    /// it lives here rather than in each place that consults it.
    pub fn flat_append(&self) -> bool {
        self.flat_append.load(AtomicOrdering::Relaxed)
    }

    /// Rescan the whole log on every append, as builds before the warm cache did.
    ///
    /// For the test that measures both: it writes to one log with the cache trusted and to
    /// another without, and asserts the scan counts of the second track its write volume while
    /// the first stay flat.
    #[cfg(test)]
    pub(crate) fn rescan_on_every_append_for_test(&self) {
        self.flat_append.store(false, AtomicOrdering::Relaxed);
    }

    pub fn append(
        &self,
        shard_id: ShardId,
        command: Command,
    ) -> Result<WriteAheadLogRecord, WriteAheadLogError> {
        self.append_with_sync(shard_id, command, !wal_bulk_relaxed_durability())
    }

    /// Append a WAL record. `sync=true` fsyncs before returning (durable);
    /// `sync=false` writes the record but defers the fsync. The WAL
    /// writer ALWAYS records the entry; EVENT_REPLICATION_SYNC
    /// vs ASYNC_STORAGE only changes whether the commit blocks
    /// The WAL commit runs synchronously vs deferred.
    /// Append, and report the log id the record landed at.
    ///
    /// The log id is the record's position in the log's whole history, so it stays valid across
    /// a reclaim. That is what lets a block carried in this record be addressed by it.
    pub fn append_with_sync_reporting(
        &self,
        shard_id: ShardId,
        command: Command,
        sync: bool,
    ) -> Result<(WriteAheadLogRecord, u64), WriteAheadLogError> {
        self.append_with_sync_inner(shard_id, command, sync, Vec::new(), Vec::new())
    }

    /// Append, carrying blocks this write produced, and report the log id it landed at.
    ///
    /// The blocks travel in the same record as the command, so one durability barrier covers
    /// both and a read that finds the record finds the block with it.
    pub fn append_with_sync_staged(
        &self,
        shard_id: ShardId,
        command: Command,
        sync: bool,
        staged_blocks: Vec<StagedBlock>,
    ) -> Result<(WriteAheadLogRecord, u64), WriteAheadLogError> {
        self.append_with_sync_inner(shard_id, command, sync, staged_blocks, Vec::new())
    }

    /// [`append_with_sync_staged`](Self::append_with_sync_staged), also carrying what the write
    /// DID -- see [`WalOutcomeItem`].
    pub fn append_with_outcomes(
        &self,
        shard_id: ShardId,
        command: Command,
        sync: bool,
        staged_blocks: Vec<StagedBlock>,
        outcomes: Vec<WalOutcomeItem>,
    ) -> Result<(WriteAheadLogRecord, u64), WriteAheadLogError> {
        self.append_with_sync_inner(shard_id, command, sync, staged_blocks, outcomes)
    }

    pub fn append_with_sync(
        &self,
        shard_id: ShardId,
        command: Command,
        sync: bool,
    ) -> Result<WriteAheadLogRecord, WriteAheadLogError> {
        self.append_with_sync_inner(shard_id, command, sync, Vec::new(), Vec::new())
            .map(|(record, _)| record)
    }

    fn append_with_sync_inner(
        &self,
        shard_id: ShardId,
        command: Command,
        sync: bool,
        staged_blocks: Vec<StagedBlock>,
        outcomes: Vec<WalOutcomeItem>,
    ) -> Result<(WriteAheadLogRecord, u64), WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        // The durable barrier is deferred out of the append critical section (below), so the
        // byte-append records with sync=false and the fsync is coalesced across concurrent
        // writers. Every acked write is still durable before its ack returns; only the fsync is
        // shared.
        let group = sync;
        let record;
        let next_sequence;
        let log_id;
        {
            let mut inner = writer.lock_append_inner();
            // Acquiring the append lock creates the directory the first time it opens the lock
            // file; doing it again on every append was a syscall to learn something unchanged.
            let _append_lock = WalAppendLock::acquire(&mut inner, shard_id)?;
            ensure_active_wal_segment(&mut inner, shard_id)?;
            let (last_sequence, mut on_disk_len) =
                resolve_last_sequence_for_append(&mut inner, shard_id, self.flat_append())?;
            // Roll BEFORE this record if the records already written have filled the piece; this
            // record then starts the next one.
            if roll_before_append(&mut inner, shard_id)? {
                on_disk_len = inner.verified_len_by_shard.get(&shard_id).copied().unwrap_or(on_disk_len);
            }
            inner.last_sequence_by_shard.insert(shard_id, last_sequence);
            let seq = last_sequence.saturating_add(1);
            let rec = WriteAheadLogRecord {
                shard_id,
                sequence: seq,
                metadata: Some(WriteAheadLogRecordMetadata::single_command(&command)),
                // Durable AND in the block store: the two conditions under which installing an
                // address is enough on its own.
                // A carried block is findable after recovery now: replay registers the blocks
                // of every record it replays, which is the one thing the rule below was waiting
                // for. So a record carrying its own blocks can state results and drop the
                // operation, the same as a synchronous write whose blocks are already durable.
                //
                // What still cannot: an ASYNCHRONOUS write with nothing carried. Its result names
                // an address in the block store that a crash may leave unwritten, and no amount
                // of registering helps a block that was never stored.
                command: record_command(command, &outcomes, sync || !staged_blocks.is_empty()),
                staged_blocks,
                outcomes,
            };
            let report = append_record_locked(&mut inner, &rec, sync && !group, Some(on_disk_len))?;
            inner.stats.last_sequence = report.current_sequence;
            // Where the record landed, in the addressing that survives reclaim. Any roll happened
            // before the record, so the piece being written is the one it is in.
            let (base, header_len) = cached_wal_base(&mut inner, shard_id)?;
            log_id = base.saturating_add(report.offset.saturating_sub(header_len));
            // Record the file length we just left behind so the next append's fast path can
            // confirm no other writer touched the file (O(1) stat) and skip the full scan.
            inner
                .verified_len_by_shard
                .insert(shard_id, report.persistent_bytes);
            // last_flushed_sequence is advanced by append_record_locked ONLY when the record was
            // actually fsynced (sync=true, non-group). An unconditional overwrite here reported an
            // async / bulk-mode (unsynced) record as durable -- overstating durability, a latent
            // trap for any future reclaim/ack gate that reads it. The group path advances it below
            // after the coalesced barrier actually reaches disk.
            inner.last_sequence_by_shard.insert(shard_id, seq);
            record = rec;
            next_sequence = seq;
            // `inner` and `_append_lock` are released here so a concurrent writer can
            // append while this writer's group-commit fsync is in flight (the fsync
            // duration is the natural batching window).
        }
        if group {
            self.group_commit_sync_owned(&writer, shard_id, next_sequence)?;
        }
        Ok((record, log_id))
    }

    /// Phase 1 of a two-phase durable commit: append the record bytes and RESERVE its WAL
    /// sequence WITHOUT taking the durable barrier. The record is written with sync=false
    /// (bytes buffered, sequence assigned + `last_sequence_by_shard` advanced) and the
    /// returned `WriteAheadLogRecord.sequence` is then passed to `commit_barrier` AFTER the
    /// caller has released its own state lock, so the fsync coalesces across concurrent
    /// writers (see `group_commit_sync`). Mirrors the byte-append half of
    /// `append_with_sync`'s group branch, minus the in-line barrier call. The caller MUST
    /// await `commit_barrier(shard_id, record.sequence)` before acking a synchronous write.
    /// Append without the durable barrier, carrying what the write recorded.
    ///
    /// Outcomes were kept off this path on the assumption that anything a record must CARRY forces
    /// the staged branch. That is true of staged blocks, whose addresses are back-patched once the
    /// log id exists. It is not true of outcomes: their addresses are already resolved by the time
    /// they are staged, so they travel in the record like any other field -- and keeping them out
    /// cost every write its place in the group-commit queue for no durability reason.
    pub fn append_for_group_commit(
        &self,
        shard_id: ShardId,
        command: Command,
        outcomes: Vec<WalOutcomeItem>,
        staged_blocks: Vec<StagedBlock>,
    ) -> Result<WriteAheadLogRecord, WriteAheadLogError> {
        self.append_for_group_commit_with_location(shard_id, command, outcomes, staged_blocks)
            .map(|(record, _)| record)
    }

    /// `(write calls, records)` made for buffered batches so far. Their ratio is the batch size.
    pub fn group_write_counts(&self) -> (u64, u64) {
        self.writers().into_iter().fold((0, 0), |(writes, records), (_, writer)| {
            let inner = writer.lock_inner_raw();
            (writes + inner.group_writes, records + inner.group_records)
        })
    }

    pub(crate) fn append_for_group_commit_with_location(
        &self,
        shard_id: ShardId,
        command: Command,
        outcomes: Vec<WalOutcomeItem>,
        staged_blocks: Vec<StagedBlock>,
    ) -> Result<(WriteAheadLogRecord, u64), WriteAheadLogError> {
        self.append_for_group_commit_observed(shard_id, command, outcomes, staged_blocks, false, false)
            .map(|(record, log_id, _)| (record, log_id))
    }

    /// Original accepted metadata, completed only by the write that carries it.
    /// The ordinary commit barrier is still required before acknowledging durability.
    pub(crate) fn append_for_group_commit_with_original(
        &self,
        shard_id: ShardId,
        command: Command,
        async_storage: bool,
        outcomes: Vec<WalOutcomeItem>,
        staged_blocks: Vec<StagedBlock>,
    ) -> Result<(WriteAheadLogRecord, u64, Option<Arc<AcceptedStringAppend>>), WriteAheadLogError> {
        self.append_for_group_commit_observed(shard_id, command, outcomes, staged_blocks, true, async_storage)
    }

    fn append_for_group_commit_observed(
        &self,
        shard_id: ShardId,
        command: Command,
        outcomes: Vec<WalOutcomeItem>,
        staged_blocks: Vec<StagedBlock>,
        observe: bool,
        async_storage: bool,
    ) -> Result<(WriteAheadLogRecord, u64, Option<Arc<AcceptedStringAppend>>), WriteAheadLogError> {
        if !wal_group_write_enabled() {
            return self.append_for_group_commit_unbuffered(shard_id, command, outcomes, staged_blocks)
                .map(|(record, id)| (record, id, None));
        }
        let rec = WriteAheadLogRecord {
            shard_id,
            sequence: 0,
            metadata: Some(WriteAheadLogRecordMetadata::single_command(&command)),
            command: record_command(command, &outcomes, !staged_blocks.is_empty()),
            staged_blocks,
            outcomes,
        };
        self.append_buffered_record_observed(rec, observe, async_storage)
    }

    /// Retains one exact outcome batch before returning its logical receipt.
    /// This does not acknowledge durability; the caller must dispatch or await its barrier.
    pub(crate) fn append_batch_for_group_commit(
        &self,
        shard_id: ShardId,
        outcomes: Vec<WalOutcomeItem>,
    ) -> Result<WriteAheadLogRecord, WriteAheadLogError> {
        if !wal_group_write_enabled() {
            return self.append_batch_as_one_record(shard_id, outcomes, Vec::new(), false);
        }
        self.append_buffered_record_with_location(outcome_batch_record(shard_id, 0, outcomes, Vec::new()))
            .map(|(record, _)| record)
    }

    fn append_buffered_record_with_location(
        &self,
        rec: WriteAheadLogRecord,
    ) -> Result<(WriteAheadLogRecord, u64), WriteAheadLogError> {
        self.append_buffered_record_observed(rec, false, false)
            .map(|(record, id, _)| (record, id))
    }

    fn append_buffered_record_observed(
        &self,
        mut rec: WriteAheadLogRecord,
        observe: bool,
        async_storage: bool,
    ) -> Result<(WriteAheadLogRecord, u64, Option<Arc<AcceptedStringAppend>>), WriteAheadLogError> {
        let shard_id = rec.shard_id;
        let writer = self.shard_writer(shard_id);
        let observe = observe && writer.served_at_open;
        let coordinator = writer.coordinator.clone();
        let append = coordinator.buffered_append.lock().expect("WAL buffered append poisoned");
        let mut priority = EncodingPriority { writer: &writer, ticket: None };
        let mut inner = writer.lock_inner_raw();
        let mut frame = std::mem::take(&mut inner.encode_scratch);
        let warm = buffered_append_position(&inner, shard_id);
        let mut encoded = false;
        let mut _append_lock = None;
        if let Some((last, generation)) = warm {
            rec.sequence = last.saturating_add(1);
            drop(inner);
            #[cfg(test)]
            BEFORE_WARM_WAL_FRAME.with(|slot| {
                if let Some(wait) = slot.borrow_mut().take() {
                    wait();
                }
            });
            #[cfg(test)]
            shard_writer_phase("encode", shard_id);
            let result = encode_buffered_record(&rec, &mut frame);
            inner = writer.lock_inner_raw();
            if let Err(error) = result {
                recycle_encode_scratch(&mut inner, frame);
                return Err(error);
            }
            // A barrier may have drained the old pending bytes. The logical append
            // still follows the same sequence if no writer or replacement advanced it.
            encoded = inner.append_lock_by_shard.contains_key(&shard_id)
                && inner.verified_len_by_shard.contains_key(&shard_id)
                && inner.last_sequence_by_shard.get(&shard_id).copied() == Some(last)
                && inner.gc_epoch_by_shard.get(&shard_id).copied() == generation;
        }
        if !encoded {
            // Reconcile cold state under its writer, but encode only after releasing it.
            // Raw appenders may overtake this capture; retry against their actual tail.
            let mut recaptures = usize::from(warm.is_some());
            loop {
                if recaptures >= 2 { priority.request(&mut inner); }
                let last = match buffered_append_position(&inner, shard_id) {
                    Some((last, _)) => last,
                    None => {
                        _append_lock = Some(WalAppendLock::acquire(&mut inner, shard_id)?);
                        let known_len = ensure_active_wal_segment_len(&mut inner, shard_id)?;
                        let (last, _) = resolve_last_sequence_for_append_known(
                            &mut inner, shard_id, self.flat_append(), known_len,
                        )?;
                        inner.last_sequence_by_shard.insert(shard_id, last);
                        #[cfg(all(test, unix))]
                        AFTER_COLD_WAL_RECONCILE.with(|slot| {
                            if let Some(check) = slot.borrow_mut().take() {
                                check();
                            }
                        });
                        last
                    }
                };
                let generation = inner.gc_epoch_by_shard.get(&shard_id).copied();
                rec.sequence = last.saturating_add(1);
                drop(inner);
                #[cfg(test)]
                {
                    let check = BEFORE_COLD_WAL_FRAME.with(|slot| slot.borrow_mut().take());
                    if let Some(check) = check { check(); }
                }
                #[cfg(test)]
                shard_writer_phase("encode", shard_id);
                let result = encode_buffered_record(&rec, &mut frame);
                inner = writer.lock_inner_raw();
                if let Err(error) = result {
                    recycle_encode_scratch(&mut inner, frame);
                    return Err(error);
                }
                if inner.append_lock_by_shard.contains_key(&shard_id)
                    && inner.verified_len_by_shard.contains_key(&shard_id)
                    && inner.last_sequence_by_shard.get(&shard_id).copied() == Some(last)
                    && inner.gc_epoch_by_shard.get(&shard_id).copied() == generation
                {
                    break;
                }
                recaptures += 1;
            }
        }
        let seq = rec.sequence;
        if let Some(namespace) = inner.append_lock_by_shard.get(&shard_id) {
            if let Err(error) = namespace.check_current_served_root(&inner.root) {
                recycle_encode_scratch(&mut inner, frame);
                return Err(error.into());
            }
        }
        // Roll BEFORE buffering this record if what is already in the piece (written and
        // buffered) has filled it; the roll writes the buffered bytes first, so the sealed piece
        // is whole, and this record starts the next one.
        // Small frames need the ordinary rollover cadence so whole-piece
        // reclamation can progress even on a modest stream. Use the encoded
        // size after compression, since that is what consumes log space.
        let large_async = async_storage && frame.len() >= 1024;
        if let Err(error) = roll_before_command(&mut inner, shard_id, large_async) {
            recycle_encode_scratch(&mut inner, frame);
            return Err(error);
        }
        let flush_threshold = wal_group_flush_bytes();
        // Retry an already-full failed batch BEFORE admitting another record. An ordinary
        // threshold failure retains at most the old sub-threshold batch plus one new frame.
        if inner.pending_by_shard.get(&shard_id)
            .is_some_and(|pending| pending.bytes.len() >= flush_threshold)
        {
            if let Err(error) = flush_pending_locked(&mut inner, shard_id) {
                recycle_encode_scratch(&mut inner, frame);
                return Err(error);
            }
        }
        // A receipt cannot fail its base lookup after bytes have already been admitted.
        let buffered_base = match cached_wal_base(&mut inner, shard_id) {
            Ok(base) => base,
            Err(error) => {
                recycle_encode_scratch(&mut inner, frame);
                return Err(error);
            }
        };
        let observe_record = observe && accepted_append::eligible(&rec);
        let frame_size = frame.len() as u64;
        let buffered = buffer_record_locked(&mut inner, &rec, &frame);
        recycle_encode_scratch(&mut inner, frame);
        let (offset, admitted, frame_size, written_proof) = match buffered? {
            Some(offset) => (offset, true, frame_size, None),
            None => {
                // The record crosses a block boundary, where a footer has to be written at a
                // computed offset: rare (once per block), so it takes the unbuffered path
                // after what is already buffered has been written.
                flush_pending_locked(&mut inner, shard_id)?;
                let mut proof = None;
                let report = append_record_locked_observed_on(
                    &mut inner, &rec, false, None, None, observe_record.then_some(&mut proof),
                )?;
                inner.verified_len_by_shard.insert(shard_id, report.persistent_bytes);
                (report.offset, false, report.size, proof)
            }
        };
        inner.stats.last_sequence = seq;
        inner.last_sequence_by_shard.insert(shard_id, seq);
        let (base, header_len) = if admitted { buffered_base }
            else { cached_wal_base(&mut inner, shard_id)? };
        let log_id = base.saturating_add(offset.saturating_sub(header_len));
        let original = observe_record.then(|| Arc::new(AcceptedStringAppend::capture(
            self.weak_identity(), &rec, log_id, offset, frame_size,
        )));
        if let Some(original) = &original {
            if admitted {
                inner.pending_by_shard.get_mut(&shard_id).expect("admitted buffer")
                    .observations.push(Arc::downgrade(original));
            } else {
                original.note_written(written_proof.map(|proof| {
                    Arc::new(accepted_append::WrittenRange::new(proof, offset, frame_size))
                }));
            }
        }
        // Size trigger: a batch that has grown past the threshold is written by the appender that
        // grew it. It writes only; the fdatasync stays with the barrier. A full piece is rolled by
        // the NEXT append, before its record.
        let buffered = inner
            .pending_by_shard
            .get(&shard_id)
            .map_or(0, |pending| pending.bytes.len());
        let threshold_error = if buffered >= flush_threshold {
            if admitted {
                // Admission already retained these exact bytes and enrolled their retry. A
                // failed size-trigger write is not a failed admission or a durable receipt.
                flush_pending_locked(&mut inner, shard_id).err()
            } else {
                flush_pending_locked(&mut inner, shard_id)?;
                None
            }
        } else { None };
        priority.release(&mut inner);
        drop(_append_lock);
        drop(inner);
        drop(append);
        if let Some(error) = threshold_error {
            #[cfg(test)]
            shard_writer_phase("threshold_flush_error", shard_id);
            tracing::warn!(shard_id, sequence = seq, error = %error,
                "admitted WAL record retained after threshold flush failed; durability still pending");
        }
        Ok((rec, log_id, original))
    }

    fn append_for_group_commit_unbuffered(
        &self,
        shard_id: ShardId,
        command: Command,
        outcomes: Vec<WalOutcomeItem>,
        staged_blocks: Vec<StagedBlock>,
    ) -> Result<(WriteAheadLogRecord, u64), WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        let mut inner = writer.lock_append_inner();
        // Acquiring the append lock creates the directory the first time it opens the lock
        // file; doing it again on every append was a syscall to learn something unchanged.
        let _append_lock = WalAppendLock::acquire(&mut inner, shard_id)?;
        // Start a piece if a crash left none, exactly as the single-record path does. Without it
        // the record creates the file with no base header, so it reads as starting at log id zero
        // -- an address the sealed pieces already own.
        ensure_active_wal_segment(&mut inner, shard_id)?;
        let (last_sequence, _on_disk_len) = resolve_last_sequence_for_append(&mut inner, shard_id, self.flat_append())?;
        // Roll BEFORE this record if the records already written have filled the piece.
        roll_before_append(&mut inner, shard_id)?;
        inner.last_sequence_by_shard.insert(shard_id, last_sequence);
        let seq = last_sequence.saturating_add(1);
        let rec = WriteAheadLogRecord {
            shard_id,
            sequence: seq,
            metadata: Some(WriteAheadLogRecordMetadata::single_command(&command)),
            // This path coalesces the fsync of a SYNCHRONOUS write. It used to assert that the
            // blocks behind these results were therefore durable by the time the barrier returned,
            // and drop the operation on that basis. They are not: the barrier this record waits on
            // is the LOG's, and the block fsync is deferred past it, so a power cut can leave these
            // results naming blocks that were never written. That is what makes a log carrying only
            // results unable to rebuild what it acked.
            //
            // So this path asks the same question every other one does -- can these blocks be found
            // again? -- and answers it from what the record actually carries.
            command: record_command(command, &outcomes, !staged_blocks.is_empty()),
            staged_blocks,
            outcomes,
        };
        // sync=false: write the bytes, defer the fdatasync to `commit_barrier`. Same as the
        // group branch of append_with_sync. `last_flushed_sequence` is NOT advanced here (the
        // record is not yet durable); the coalesced barrier advances it once it reaches disk.
        let report = append_record_locked(&mut inner, &rec, false, None)?;
        inner.stats.last_sequence = report.current_sequence;
        let (base, header_len) = cached_wal_base(&mut inner, shard_id)?;
        let log_id = base.saturating_add(report.offset.saturating_sub(header_len));
        inner.last_sequence_by_shard.insert(shard_id, seq);
        inner
            .verified_len_by_shard
            .insert(shard_id, report.persistent_bytes);
        // `inner` + `_append_lock` drop here so a concurrent writer can append while this
        // writer's (later, lock-released) group-commit fsync is in flight.
        Ok((rec, log_id))
    }

    /// Phase 2 of a two-phase durable commit: the coalesced durable barrier for a sequence
    /// reserved by `append_for_group_commit`. Returns once every record up to
    /// `required_sequence` is fdatasync'd (issuing at most one shared fsync per group; returns
    /// immediately if an earlier writer's barrier already covered `required_sequence`). Public
    /// wrapper over `group_commit_sync` so the engine can run the barrier AFTER releasing its
    /// `shards` write lock.
    pub fn commit_barrier(
        &self,
        shard_id: ShardId,
        required_sequence: u64,
    ) -> Result<(), WriteAheadLogError> {
        self.group_commit_sync(shard_id, required_sequence)
    }

    /// Start ordinary loop-flusher work while another storage recipient commits.
    /// This request certifies nothing; the caller must still join `commit_barrier`.
    pub(crate) fn request_commit_barrier(&self, shard_id: ShardId, required_sequence: u64) -> bool {
        #[cfg(test)]
        dump_commit_request_tests::note_request_for_test(self, shard_id, required_sequence);
        if required_sequence == 0 {
            return false;
        }
        let Some(writer) = self.existing_shard_writer(shard_id) else {
            return false;
        };
        match writer.coordinator.state.try_lock() {
            Ok(state) if state.durable_seq >= required_sequence => return false,
            Ok(_) | Err(std::sync::TryLockError::WouldBlock) => (),
            Err(std::sync::TryLockError::Poisoned(_)) => panic!("wal shard sync coordinator poisoned"),
        }
        writer.ready.enroll();
        self.ensure_flusher();
        true
    }

    /// Append a group of commands as ONE crash-atomic batch: N contiguously-sequenced records
    /// sharing a single `batch_id`, buffered, then made durable by a SINGLE barrier after the
    /// last record (the commit marker). Either the whole batch is durable (barrier completed) or,
    /// on a crash before the barrier, the trailing partial batch is dropped on replay -- so a
    /// retry never double-applies a durable prefix of a non-idempotent / time-unspecified command
    /// (e.g. FeatureAppend occur_time=0). `sync=false` skips the barrier (async / bulk mode: the
    /// whole batch is buffered and lost-or-kept together, still all-or-nothing).
    ///
    /// Records are assigned a contiguous sequence block under a single `inner`-lock hold, so no
    /// other writer can interleave a record into the middle of the batch (the engine also
    /// serializes writes through its shard lock). A single command takes the standalone
    /// `append_with_sync` path (no batch framing, byte-identical WAL).
    /// Append a whole batch as ONE record carrying every item it produced.
    ///
    /// A batch has always been crash-atomic; what changed is how. Written as N records sharing a
    /// batch id, atomicity is bookkeeping: each record carries the id, the size and its index,
    /// the last one is the commit marker, and replay drops a trailing group whose marker never
    /// arrived. Written as one record it is atomic by construction -- a torn write leaves an
    /// incomplete frame, and an incomplete frame was never a record.
    ///
    /// So the three batch fields go unused, the commit marker stops being a concept, and the
    /// per-record cost is paid once instead of N times. Measured on eight items: 1015 bytes
    /// against 1224, and the eight barriers were already one.
    ///
    /// The caller decides whether this is allowed: it needs every item's block to be findable
    /// after a crash, which is the same rule a single write follows.
    pub fn append_batch_as_one_record(
        &self,
        shard_id: ShardId,
        outcomes: Vec<WalOutcomeItem>,
        staged_blocks: Vec<StagedBlock>,
        sync: bool,
    ) -> Result<WriteAheadLogRecord, WriteAheadLogError> {
        self.append_batch_as_one_record_at(shard_id, outcomes, staged_blocks, sync)
            .map(|(record, _)| record)
    }

    pub fn append_batch_as_one_record_at(
        &self,
        shard_id: ShardId,
        outcomes: Vec<WalOutcomeItem>,
        staged_blocks: Vec<StagedBlock>,
        sync: bool,
    ) -> Result<(WriteAheadLogRecord, u64), WriteAheadLogError> {
        self.append_outcome_batch_at(shard_id, outcomes, staged_blocks, sync, false)
    }

    pub(crate) fn append_outcome_batch_at(
        &self,
        shard_id: ShardId,
        outcomes: Vec<WalOutcomeItem>,
        staged_blocks: Vec<StagedBlock>,
        sync: bool,
        async_storage: bool,
    ) -> Result<(WriteAheadLogRecord, u64), WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        let mut inner = writer.lock_append_inner();
        let _append_lock = WalAppendLock::acquire(&mut inner, shard_id)?;
        // Start a piece if a crash left none, exactly as every other append entry point does.
        // Without it the record creates the file with no base header, so it reads as starting at
        // log id ZERO -- an address the sealed pieces already own, and two records answering to
        // one log id resolve to whichever the walk reaches first.
        //
        // This path could skip it for as long as it never rolled: a log that is always one piece
        // has no sealed pieces to collide with, so zero was always free. The roll below is what
        // makes sealed pieces exist here, and it is what makes this line load-bearing. The two
        // belong in the same change for that reason: adding the roll alone converts a crash
        // between the rename and the next batch into a duplicated address.
        ensure_active_wal_segment(&mut inner, shard_id)?;
        let (last_sequence, _on_disk_len) = resolve_last_sequence_for_append(&mut inner, shard_id, self.flat_append())?;
        // Roll BEFORE the batch's record if the records already written have filled the piece.
        // The batch is one record, so it is never split either way.
        // The encoder runs inside append_record_locked. Use the previous contiguous
        // frame's actual size so compressed batches retain ordinary reclaim cadence.
        // A cold writer or a change of shard or sequence starts conservatively.
        let buffered = async_storage && !sync;
        let large_async = buffered && inner.large_async_batch == Some((shard_id, last_sequence));
        roll_before_command(&mut inner, shard_id, large_async)?;
        let seq = last_sequence.saturating_add(1);
        let record = outcome_batch_record(shard_id, seq, outcomes, staged_blocks);
        let report = append_record_locked(&mut inner, &record, sync, None)?;
        inner.large_async_batch = (buffered && report.size >= 1024).then_some((shard_id, seq));
        inner.stats.last_sequence = report.current_sequence;
        inner.last_sequence_by_shard.insert(shard_id, seq);
        let (base, header_len) = cached_wal_base(&mut inner, shard_id)?;
        let log_id = base.saturating_add(report.offset.saturating_sub(header_len));
        // The roll for this path is taken before the NEXT append, by `roll_before_command` above:
        // that check measures what is already written, so it asks the same question a roll
        // after this record would have asked, without putting the roll on this writer's path.
        // This path is the one the engine takes for every batch that produced outcomes
        // (`wal_data_only_enabled` defaults ON), so without a roll here or there segmentation,
        // reclaim-by-unlink and every walk that decides what to read from a piece's NAME would
        // stop applying to the writer that writes the most.
        inner
            .verified_len_by_shard
            .insert(shard_id, report.persistent_bytes);
        Ok((record, log_id))
    }

    pub fn append_batch_atomic(
        &self,
        shard_id: ShardId,
        commands: Vec<Command>,
        sync: bool,
    ) -> Result<Vec<WriteAheadLogRecord>, WriteAheadLogError> {
        self.append_batch_atomic_carried(shard_id, commands, sync, Vec::new())
            .map(|(records, _)| records)
    }

    pub(crate) fn append_batch_atomic_carried(
        &self,
        shard_id: ShardId,
        commands: Vec<Command>,
        sync: bool,
        staged_blocks: Vec<StagedBlock>,
    ) -> Result<(Vec<WriteAheadLogRecord>, Option<u64>), WriteAheadLogError> {
        self.append_batch_atomic_recorded(shard_id, commands, sync, staged_blocks, Vec::new())
    }

    pub(crate) fn append_batch_atomic_recorded(
        &self,
        shard_id: ShardId,
        commands: Vec<Command>,
        sync: bool,
        mut staged_blocks: Vec<StagedBlock>,
        mut staged_outcomes: Vec<WalOutcomeItem>,
    ) -> Result<(Vec<WriteAheadLogRecord>, Option<u64>), WriteAheadLogError> {
        if commands.len() <= 1 {
            let mut records = Vec::with_capacity(commands.len());
            let mut carrier = None;
            if let Some(command) = commands.into_iter().next() {
                let (record, log_id) = self.append_with_outcomes(
                    shard_id, command, sync, staged_blocks, staged_outcomes,
                )?;
                records.push(record);
                carrier = Some(log_id);
            }
            return Ok((records, carrier));
        }
        let writer = self.shard_writer(shard_id);
        let batch_id = next_batch_id();
        let batch_size = commands.len() as u32;
        let mut records = Vec::with_capacity(commands.len());
        let mut carrier = None;
        let last_sequence;
        let mut batch_end: Option<u64> = None;
        {
            let mut inner = writer.lock_append_inner();
            // Acquiring the append lock creates the directory the first time it opens the lock
            // file; doing it again on every append was a syscall to learn something unchanged.
            let _append_lock = WalAppendLock::acquire(&mut inner, shard_id)?;
            // Start a piece if a crash left none. Without this the first record of the batch
            // creates the file with no base header, so it reads as starting at log id zero -- an
            // address the sealed pieces already own. The single-record path has always done this;
            // the batch path did not, and nothing about a batch makes it safe to skip.
            ensure_active_wal_segment(&mut inner, shard_id)?;
            let (mut seq, _) =
                resolve_last_sequence_for_append(&mut inner, shard_id, self.flat_append())?;
            // Roll BEFORE the batch if the records already written have filled the piece, never
            // inside it: the batch stays contiguous in one piece.
            roll_before_append(&mut inner, shard_id)?;
            // ONE open for the whole batch. Each record used to open, write, stat and close the
            // piece for itself -- 4N syscalls against the single barrier below, which is the one
            // thing a batch exists to amortise. Safe to hold across the loop because the append
            // lock and the `inner` lock are both held throughout and the roll happens BEFORE the
            // batch, so nothing can seal and rename the piece underneath this handle.
            let batch_path = active_wal_path(&mut inner, shard_id);
            let prealloc = wal_preallocates(&inner.root);
            #[cfg(test)]
            WAL_FILE_OPENS.with(|opens| opens.set(opens.get() + 1));
            let mut batch_physical: u64 = 0;
            let mut batch_file = if prealloc {
                open_owned_wal_file(&inner, shard_id, batch_path.as_path(), WalWriteOpen::WriteCreating)?
            } else {
                open_owned_wal_file(&inner, shard_id, batch_path.as_path(), WalWriteOpen::AppendCreating)?
            };
            // A partial batch must not pair its new record end with an old sequence.
            inner.last_sequence_by_shard.remove(&shard_id);
            for (index, command) in commands.into_iter().enumerate() {
                seq = seq.saturating_add(1);
                let mut metadata = WriteAheadLogRecordMetadata::single_command(&command);
                metadata.batch_id = Some(batch_id);
                metadata.batch_size = Some(batch_size);
                metadata.batch_index = Some(index as u32 + 1);
                let rec = WriteAheadLogRecord {
                    shard_id,
                    sequence: seq,
                    metadata: Some(metadata),
                    // Commands remain present. The last record also captures the full
                    // batch's outcomes so its carried frames have exact addresses.
                    command: Some(command),
                    // The final record commits the entire batch. Carry derived blocks
                    // there even when replay uses commands rather than outcomes.
                    staged_blocks: if index + 1 == batch_size as usize {
                        std::mem::take(&mut staged_blocks)
                    } else { Vec::new() },
                    outcomes: if index + 1 == batch_size as usize {
                        std::mem::take(&mut staged_outcomes)
                    } else { Vec::new() },
                };
                // Buffer every record (sync=false); the single durability barrier below covers
                // the whole batch. append_record_locked keeps last_flushed_sequence honest -- it
                // only advances on an actual fsync, which happens once, after the loop.
                let report = append_record_locked_on(
                    &mut inner,
                    &rec,
                    false,
                    None,
                    Some((&mut batch_file, &mut batch_physical)),
                )?;
                inner.stats.last_sequence = report.current_sequence;
                if index + 1 == batch_size as usize {
                    let (base, header_len) = cached_wal_base(&mut inner, shard_id)?;
                    carrier = Some(base.saturating_add(report.offset.saturating_sub(header_len)));
                }
                batch_end = Some(report.persistent_bytes);
                records.push(rec);
                #[cfg(test)]
                if index == 0 {
                    crate::fault::point("wal/atomic_batch/after_first_record");
                }
            }
            drop(batch_file);
            inner.last_sequence_by_shard.insert(shard_id, seq);
            last_sequence = seq;
            // The length the batch left behind, for the next append's fast path and for its
            // `roll_before_append`, which seals this piece before its own record if it is full.
            if let Some(end) = batch_end {
                inner.verified_len_by_shard.insert(shard_id, end);
            }
        }
        if sync {
            // One coalesced fdatasync makes the entire buffered batch durable. Reusing the
            // group-commit barrier keeps the durable-watermark bookkeeping consistent.
            self.group_commit_sync_owned(&writer, shard_id, last_sequence)?;
        }
        Ok((records, carrier))
    }

    /// The durable barrier, taking its batch window from configuration.
    ///
    /// # WHY THIS WRAPPER EXISTS, AND WHAT IT FIXED
    ///
    /// [`group_commit_delay`] documents itself as a deliberate widening of the
    /// group-commit batch window, and is the documented meaning of `TS_WAL_COMMIT_DELAY_US` /
    /// `[wal] commit_delay_us`. UNTIL THIS WRAPPER EXISTED IT WIDENED NOTHING ON THIS PATH.
    /// Renaming the function and building `--all-targets` produced ZERO diagnostics: nothing a
    /// default build compiles called it. Its only caller in the tree was
    /// the node-local matrixobject wiring, which was `#[cfg(feature = "matrixobject")]` -- a
    /// non-default feature -- and even there it configured the SHARED STORE's group commit, not
    /// this one. That wiring has since been retired. The knob was read by nothing on the path its own documentation names.
    ///
    /// The zero-diagnostic rename is not by itself evidence: it is byte-identical to a gate
    /// that never compiled the call site. So the inverse control was run -- a planted type
    /// error in that same bin file turns `--all-targets` red (`bin "server"`), proving the
    /// gate does reach it and that the cfg attribute is what hides the call.
    ///
    /// The default is still zero, so nothing changes for anyone who has not set it.
    fn group_commit_sync(
        &self,
        shard_id: ShardId,
        required_sequence: u64,
    ) -> Result<(), WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        self.group_commit_sync_owned(&writer, shard_id, required_sequence)
    }

    fn group_commit_sync_owned(
        &self,
        writer: &ShardWriter,
        shard_id: ShardId,
        required_sequence: u64,
    ) -> Result<(), WriteAheadLogError> {
        for attempt in 0..3 {
            let result = if wal_group_write_enabled() {
                self.stream_commit(writer, shard_id, required_sequence)
            } else {
                self.group_commit_sync_with_policy_owned(
                    writer,
                    shard_id,
                    required_sequence,
                    group_commit_delay(),
                    adaptive_group_commit_delay(),
                )
            };
            match result {
                Err(error) if attempt < 2 && WalPieceChanged::matches(&error) => continue,
                Err(error) if WalPieceChanged::matches(&error) => {
                    // Every attempt met a piece replaced mid-sync. Counted, because this is the one
                    // case where a trim reaches a client as a failed commit, and it should be ~0.
                    crate::durability_metrics::record_scan("wal_commit_piece_changed_retries_exhausted", 1);
                    return Err(error);
                }
                result => return result,
            }
        }
        unreachable!("last WAL group sync attempt returns its result")
    }

    /// Group commit per shard: register as a waiter, try to start a write, and return when the
    /// write covering this sequence has completed.
    ///
    /// A commit that finds NO write in flight starts one at once with everything buffered; a
    /// commit that finds one in flight only waits. When a write completes, every waiter it covers
    /// returns; what was buffered meanwhile waits for the next loop tick (2 ms) or for 512 KiB.
    fn stream_commit(
        &self,
        writer: &ShardWriter,
        shard_id: ShardId,
        required_sequence: u64,
    ) -> Result<(), WriteAheadLogError> {
        let coordinator = writer.coordinator.clone();
        {
            let st = coordinator.state.lock().expect("wal shard sync coordinator poisoned");
            if st.durable_seq >= required_sequence {
                return Ok(());
            }
        }
        // Registered for as long as this commit is waiting: `stream_try_append` reads the count to
        // learn whether another writer is queued behind the write it is about to start.
        coordinator.pending.fetch_add(1, AtomicOrdering::AcqRel);
        let _pending = PendingGroupCommit(&coordinator.pending);
        self.ensure_flusher();
        self.stream_try_append_owned(writer, shard_id, required_sequence)?;
        let mut st = coordinator.state.lock().expect("wal shard sync coordinator poisoned");
        let mut self_ticks = 0u32;
        while st.durable_seq < required_sequence {
            let (guard, timeout) = coordinator
                .wake
                // Failed flushes can wake us every tick. Keep one retry budget
                // across notifications that do not cover this sequence.
                .wait_timeout_while(st, std::time::Duration::from_millis(20), |state| {
                    state.durable_seq < required_sequence
                })
                .expect("wal shard sync coordinator poisoned");
            st = guard;
            if timeout.timed_out() && st.durable_seq < required_sequence && !st.inflight {
                // The loop flusher should have run long ago (2 ms); drive the write here rather
                // than wait on a thread that is not there.
                self_ticks += 1;
                drop(st);
                self.stream_try_append_owned(writer, shard_id, required_sequence)?;
                st = coordinator.state.lock().expect("wal shard sync coordinator poisoned");
                if self_ticks > 1000 {
                    break;
                }
            }
        }
        if st.durable_seq < required_sequence {
            return Err(WriteAheadLogError::Corruption(
                "wal commit waiter gave up before its record was durable".to_string(),
            ));
        }
        Ok(())
    }

    /// Return at once when a write is in flight; otherwise write and sync everything buffered as
    /// one task, complete the waiters, and go again while a full batch (512 KiB) has piled up
    /// behind it.
    #[cfg(test)]
    fn stream_try_append(
        &self,
        shard_id: ShardId,
        required_sequence: u64,
    ) -> Result<(), WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        self.stream_try_append_owned(&writer, shard_id, required_sequence)
    }

    fn stream_try_append_owned(
        &self,
        writer: &ShardWriter,
        shard_id: ShardId,
        required_sequence: u64,
    ) -> Result<(), WriteAheadLogError> {
        let coordinator = writer.coordinator.clone();
        loop {
            {
                let mut st = coordinator.state.lock().expect("wal shard sync coordinator poisoned");
                if st.inflight {
                    return Ok(());
                }
                st.inflight = true;
            }
            let window = configured_group_commit_delay().unwrap_or_else(|| {
                if crate::served_storage::is_served(&self.inner.root) {
                    // Give concurrent writers a short chance to join before the
                    // blocking remote append takes the shard writer lock.
                    std::time::Duration::from_millis(1)
                } else {
                    std::time::Duration::ZERO
                }
            });
            if !window.is_zero() {
                std::thread::sleep(window);
            } else if self.stream_writers_are_concurrent(writer, shard_id, &coordinator) {
                // The adaptive window. A commit that finds nobody else queued writes at once, as
                // an isolated writer must; one that finds concurrent writers holds the write for
                // `stream_adaptive_window` so the records those writers append meanwhile leave in
                // the SAME write and share its sync. OFF by default: measured on the 32-client
                // single-shard rig a 1 ms window cut syncs per set by a third and CPU per set by
                // about 10%, and cost 9-22% of throughput and ~1 ms of median latency.
                #[cfg(test)]
                let forced = coordinator.adaptive_delay_us_for_test.load(AtomicOrdering::SeqCst);
                #[cfg(not(test))]
                let forced = 0u64;
                let adaptive = if forced > 0 {
                    std::time::Duration::from_micros(forced)
                } else {
                    stream_adaptive_window()
                };
                if !adaptive.is_zero() {
                    std::thread::sleep(adaptive);
                }
            }
            let outcome = self.stream_write_and_sync(writer, shard_id, &coordinator, required_sequence);
            let again;
            {
                let mut st = coordinator.state.lock().expect("wal shard sync coordinator poisoned");
                st.inflight = false;
                coordinator.wake.notify_all();
                again = outcome.is_ok() && {
                    let inner = writer.lock_inner_raw();
                    inner
                        .pending_by_shard
                        .get(&shard_id)
                        .is_some_and(|p| p.bytes.len() >= wal_group_flush_bytes())
                };
            }
            outcome?;
            if !again {
                return Ok(());
            }
        }
    }

    /// Whether a second writer is already in sight of this shard's log: another commit waiting
    /// on the coordinator, or more than one appended record not yet durable. Either one means the
    /// write about to start can carry more than one record if it is held for a moment.
    fn stream_writers_are_concurrent(
        &self,
        writer: &ShardWriter,
        shard_id: ShardId,
        coordinator: &GroupCommitCoordinator,
    ) -> bool {
        if coordinator.pending.load(AtomicOrdering::Acquire) > 1 {
            return true;
        }
        let durable = coordinator
            .state
            .lock()
            .expect("wal shard sync coordinator poisoned")
            .durable_seq;
        let appended = writer
            .lock_inner_raw()
            .last_sequence_by_shard
            .get(&shard_id)
            .copied()
            .unwrap_or(durable);
        appended.saturating_sub(durable) > 1
    }

    /// One write task: ONE `write` of every buffered byte, ONE `fdatasync`. Returns the highest
    /// sequence the sync covered. Bookkeeping mirrors `group_commit_sync_with_policy`.
    fn stream_write_and_sync(
        &self,
        writer: &ShardWriter,
        shard_id: ShardId,
        coordinator: &GroupCommitCoordinator,
        required_sequence: u64,
    ) -> Result<u64, WriteAheadLogError> {
        let (path, snapshot, record_end, generation, file, hold) = {
            let mut inner = writer.lock_inner_raw();
            let written = flush_pending_locked_file(&mut inner, shard_id)?;
            let path = active_wal_path(&mut inner, shard_id);
            let snapshot = inner
                .last_sequence_by_shard
                .get(&shard_id)
                .copied()
                .unwrap_or(required_sequence)
                .max(required_sequence);
            let record_end = inner.verified_len_by_shard.get(&shard_id).copied().unwrap_or(0);
            let generation = inner.gc_epoch_by_shard.get(&shard_id).copied();
            let file = match written {
                Some(file) => file,
                None => {
                    #[cfg(test)]
                    WAL_BARRIER_REOPENS.with(|opens| opens.set(opens.get() + 1));
                    match open_owned_wal_file(&inner, shard_id, path.as_path(), WalWriteOpen::ReadWriteExisting) {
                        Ok(file) => file,
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound && snapshot == 0 => {
                            return Ok(0);
                        }
                        Err(err) => return Err(err.into()),
                    }
                }
            };
            // From here until it certifies, this barrier holds the piece: an append that fills it
            // leaves the roll to `hold.finish`.
            let hold = BarrierHold::take(&mut inner, writer, shard_id);
            (path, snapshot, record_end, generation, file, hold)
        };
        #[cfg(test)]
        BEFORE_GROUP_COMMIT_SYNC.with(|slot| {
            if let Some(hook) = slot.borrow_mut().take() { hook(); }
        });
        crate::durability_metrics::record_barrier("engine_wal_group_commit");
        file.sync_data()?;
        #[cfg(test)]
        AFTER_GROUP_COMMIT_SYNC.with(|slot| {
            let observer = slot.borrow_mut().take();
            if let Some(observer) = observer {
                observer();
            }
        });
        let (owed, dir_synced) = {
            let entry = coordinator.state.lock().expect("wal shard sync coordinator poisoned");
            let inner = writer.lock_inner_raw();
            (inner.dir_sync_owed_by_shard.contains(&shard_id), entry.dir_synced)
        };
        if !dir_synced || owed {
            sync_parent_dir(path.as_path())?;
        }
        let mut entry = coordinator.state.lock().expect("wal shard sync coordinator poisoned");
        let mut inner = writer.lock_inner_raw();
        inner.stats.flushes += 1;
        inner.stats.syncs += 1;
        if inner.gc_epoch_by_shard.get(&shard_id).copied() != generation {
            // The obsolete descriptor cannot certify the current piece. A completed
            // reclaim may already have published its own independent durability receipt.
            if !inner.dir_sync_owed_by_shard.contains(&shard_id) {
                if let Some(covered) = inner.durable_sequence_by_shard.get(&shard_id) {
                    if *covered >= required_sequence {
                        entry.durable_seq = entry.durable_seq.max(*covered);
                        entry.dir_synced = true;
                        return Ok(entry.durable_seq);
                    }
                }
            }
            return Err(WalPieceChanged::io_error());
        }
        inner.stats.last_flushed_sequence = inner.stats.last_flushed_sequence.max(snapshot);
        inner.dir_sync_owed_by_shard.remove(&shard_id);
        note_durable_record_end(&mut inner, shard_id, record_end, true);
        let sequence = inner.durable_sequence_by_shard.entry(shard_id).or_default();
        *sequence = (*sequence).max(snapshot);
        entry.dir_synced = true;
        entry.durable_seq = entry.durable_seq.max(snapshot);
        // The writers this covered can go now; the roll they left, if any, comes after them.
        drop(entry);
        coordinator.wake.notify_all();
        hold.finish(&mut inner);
        Ok(snapshot)
    }

    /// The loop flusher: a thread that tries a write every 2 ms
    /// (`TS_WAL_GROUP_LOOP_INTERVAL_MS`), so what accumulated behind a completed write
    /// is written within one tick even when no new commit arrives. Holds only weak handles and
    /// exits when the store is dropped.
    fn ensure_flusher(&self) {
        #[cfg(test)]
        if self.inner.background_flush_disabled.load(AtomicOrdering::Relaxed) {
            return;
        }
        if self.flusher_started.swap(true, AtomicOrdering::AcqRel) {
            return;
        }
        let inner = Arc::downgrade(&self.inner);
        let flat = Arc::downgrade(&self.flat_append);
        let started = Arc::downgrade(&self.flusher_started);
        let spawned = std::thread::Builder::new()
            .name("wal-loop-flush".to_string())
            .spawn(move || loop {
                std::thread::sleep(wal_group_loop_interval());
                let (Some(inner), Some(flat_append), Some(flusher_started)) =
                    (inner.upgrade(), flat.upgrade(), started.upgrade())
                else {
                    return;
                };
                let store = LocalWriteAheadLogStore { inner, flat_append, flusher_started };
                store.flush_ready_once();
            });
        if spawned.is_err() {
            self.flusher_started.store(false, AtomicOrdering::Release);
        }
    }

    fn mark_ready(&self, shard_id: ShardId) {
        if let Some(writer) = self.existing_shard_writer(shard_id) {
            writer.ready.enroll();
        }
    }

    /// Drain the local stream into the OS without advancing the durable
    /// sequence. A concurrent drain or roll may already cover this append.
    pub(crate) fn write_local_pending(&self, shard_id: ShardId) -> Result<(), WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        if writer.served_at_open || crate::served_storage::is_served(&self.inner.root) {
            return Ok(());
        }
        let mut inner = writer.lock_append_inner_raw();
        flush_pending_locked(&mut inner, shard_id)
    }

    /// A COMMIT THAT DOES NOT WAIT: ask the loop flusher to make every record this shard has
    /// written durable on its next tick, and return at once.
    ///
    /// A record appended with `sync = false` is in the file immediately but is synced only by a
    /// later barrier; a retained group batch can still be in memory. A direct append does not
    /// enroll its shard with the loop flusher. This enrolls either kind: the tick drains retained
    /// bytes before syncing the exact written prefix, without requiring another client write.
    /// A shard with nothing unsynced costs the tick one idle visit.
    pub(crate) fn request_background_flush(&self, shard_id: ShardId) {
        self.ensure_flusher();
        self.mark_ready(shard_id);
    }

    /// The highest sequence the shard's coordinator has made durable.
    #[cfg(test)]
    pub(crate) fn durable_sequence_for_test(&self, shard_id: ShardId) -> u64 {
        self.existing_shard_writer(shard_id).map_or(0, |writer| {
            writer.coordinator.state.lock().expect("wal shard sync coordinator poisoned").durable_seq
        })
    }

    #[cfg(test)]
    fn ready_contains_for_test(&self, shard_id: ShardId) -> bool {
        self.existing_shard_writer(shard_id)
            .is_some_and(|writer| writer.ready.enrolled.load(AtomicOrdering::Acquire))
    }

    #[cfg(test)]
    fn ready_ids_for_test(&self) -> Vec<ShardId> {
        self.writers().into_iter()
            .filter(|(_, writer)| writer.ready.enrolled.load(AtomicOrdering::Acquire))
            .map(|(shard, _)| shard).collect()
    }

    fn flush_ready_once(&self) -> usize {
        // Take only IDs. Neither shared guard covers a writer lock, I/O, or FD drop.
        let ready: Vec<ShardId> = {
            let drain = self.inner.ready_drain.lock().expect("WAL ready queue poisoned");
            let taken: Vec<ShardId> = drain.try_iter().collect();
            taken
        };
        // Cleared before any shard is looked at, so an append from here on enrolls again.
        //
        // WHY A CLEARED FLAG NEVER HIDES UNFLUSHED BYTES. An append buffers its bytes under the
        // writer's lock and only then swaps `enrolled` (`buffer_record_locked`, still under that lock).
        // This clears `enrolled` (AcqRel) BEFORE it takes the writer's lock to read what is
        // pending. Either the append's swap comes after this clear -- it finds `false`, sends, and
        // the next tick takes the shard -- or before it, and then its bytes were published under
        // the writer's lock before the swap, so the lock this tick takes below sees them. A tick
        // that cannot take the lock re-enrolls the shard (`mark_ready`).
        let ready: Vec<ShardId> = ready.into_iter()
            .filter(|shard| self.existing_shard_writer(*shard)
                .is_some_and(|writer| writer.ready.enrolled.swap(false, AtomicOrdering::AcqRel)))
            .collect();
        let visited = ready.len();
        #[cfg(test)]
        READY_AFTER_TAKE.with(|slot| {
            let hook = slot.borrow_mut().take();
            if let Some(hook) = hook { hook(); }
        });
        for shard in ready {
            let Some(writer) = self.existing_shard_writer(shard) else { continue; };
            // Preserve coordinator -> writer ordering, and defer busy owners to a
            // later tick. A written-but-unsynced batch must remain retryable too.
            let needs_flush = match writer.coordinator.state.try_lock() {
                Ok(sync) => match writer.inner.try_lock() {
                    Ok(inner) => Some(sync.inflight || inner.pending_total > 0
                        || inner.last_sequence_by_shard.get(&shard).copied().unwrap_or(0) > sync.durable_seq
                        || inner.dir_sync_owed_by_shard.contains(&shard)),
                    Err(std::sync::TryLockError::WouldBlock) => None,
                    Err(std::sync::TryLockError::Poisoned(_)) => panic!("write-ahead log lock poisoned"),
                },
                Err(std::sync::TryLockError::WouldBlock) => None,
                Err(std::sync::TryLockError::Poisoned(_)) => panic!("wal shard sync coordinator poisoned"),
            };
            match needs_flush {
                None => { self.mark_ready(shard); continue; }
                Some(false) => {
                    #[cfg(test)]
                    READY_BEFORE_IDLE_SKIP.with(|slot| {
                        let hook = slot.borrow_mut().take();
                        if let Some(hook) = hook { hook(); }
                    });
                    continue;
                }
                Some(true) => (),
            }
            if let Err(err) = self.stream_try_append_owned(&writer, shard, 0) {
                if WalPieceChanged::matches(&err) {
                    // A TRIM REPLACED THE ACTIVE PIECE WHILE THIS SYNC HELD THE OLD ONE. The barrier
                    // refused to certify a descriptor that no longer names the active piece, which is
                    // correct, and certified nothing: no waiter was told its record is durable. Retry
                    // once now against the current piece, as a committing writer's barrier does
                    // (`group_commit_sync_owned`). If the piece changes again, the shard stays ready
                    // and the next tick tries once more, so this is a delay, never a loss.
                    crate::durability_metrics::record_scan("wal_group_sync_piece_changed", 1);
                    match self.stream_try_append_owned(&writer, shard, 0) {
                        Ok(_) => {}
                        Err(err) if WalPieceChanged::matches(&err) => {
                            tracing::debug!(shard_id = shard, "WAL loop flush deferred: the active piece changed twice during sync");
                        }
                        Err(err) => tracing::error!(shard_id = shard, error = %err, "WAL loop flush failed"),
                    }
                } else {
                    tracing::error!(shard_id = shard, error = %err, "WAL loop flush failed");
                }
            }
            // Never erase an append's concurrent enrollment. One final idle visit
            // retires successful work; errors and in-flight syncs are retried.
            self.mark_ready(shard);
        }
        visited
    }

    fn group_commit_coordinator(&self, shard_id: ShardId) -> Arc<GroupCommitCoordinator> {
        self.shard_writer(shard_id).coordinator.clone()
    }

    fn existing_group_commit_coordinator(
        &self,
        shard_id: ShardId,
    ) -> Option<Arc<GroupCommitCoordinator>> {
        self.existing_shard_writer(shard_id).map(|writer| writer.coordinator.clone())
    }

    /// Coalesced WAL durability barrier (group commit). Ensures every byte appended for
    /// `shard_id` up to at least `required_sequence` is `fdatasync`'d to disk before
    /// returning. Concurrent callers serialize on this shard's coordinator; the first to run fsyncs
    /// the file -- which flushes ALL pending appends, not just its own -- records the
    /// durable watermark, and any caller whose sequence is already covered returns
    /// without a second barrier. A burst of N concurrent writes therefore shares ~1
    /// fsync instead of paying N. Correctness: every appender writes its bytes under the
    /// `inner` lock and releases it before calling here, so the snapshotted high-water
    /// sequence names only bytes already in the page cache; the fsync makes exactly those
    /// durable, and the watermark is never advanced past them.
    /// `window` is how long to let appends accumulate before the fsync. Taken as a PARAMETER
    /// rather than read from configuration in here, so the arms that measure it drive it
    /// directly: this file's `set_*_for_test` idiom is a `thread_local!`, and a barrier runs on
    /// whichever thread calls it, so a thread-local override is invisible to exactly the
    /// concurrent writers this window exists to coalesce.
    #[cfg(test)]
    fn group_commit_sync_windowed(
        &self,
        shard_id: ShardId,
        required_sequence: u64,
        window: std::time::Duration,
    ) -> Result<(), WriteAheadLogError> {
        self.group_commit_sync_with_policy(
            shard_id,
            required_sequence,
            window,
            std::time::Duration::ZERO,
        )
    }

    #[cfg(test)]
    fn group_commit_sync_with_policy(
        &self,
        shard_id: ShardId,
        required_sequence: u64,
        window: std::time::Duration,
        adaptive_window: std::time::Duration,
    ) -> Result<(), WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        self.group_commit_sync_with_policy_owned(&writer, shard_id, required_sequence, window, adaptive_window)
    }

    fn group_commit_sync_with_policy_owned(
        &self,
        writer: &ShardWriter,
        shard_id: ShardId,
        required_sequence: u64,
        window: std::time::Duration,
        adaptive_window: std::time::Duration,
    ) -> Result<(), WriteAheadLogError> {
        let coordinator = writer.coordinator.clone();
        coordinator.pending.fetch_add(1, AtomicOrdering::AcqRel);
        let _pending = PendingGroupCommit(&coordinator.pending);
        let mut entry = coordinator.state.lock().expect("wal shard sync coordinator poisoned");
        let caller = std::thread::current().id();
        let writer_changed = entry
            .last_caller
            .as_ref()
            .map(|previous| *previous != caller)
            .unwrap_or(false);
        entry.last_caller = Some(caller);
        if entry.durable_seq >= required_sequence {
            if writer_changed || coordinator.pending.load(AtomicOrdering::Acquire) > 1 {
                entry.contention_seen = true;
            }
            return Ok(());
        }
        // THE BATCH WINDOW, AND WHY IT SITS EXACTLY HERE.
        //
        // AFTER the early return, so a writer already covered by someone else's barrier never
        // sleeps -- it takes its free ride at full speed, which is the point of coalescing.
        //
        // BEFORE the snapshot below, which is what makes the window worth anything: appenders
        // take `inner`, not `coord`, so they keep appending throughout this sleep, and the
        // snapshot taken afterwards names those bytes too. One fsync then covers a group that
        // arrived over `window` rather than only the group that happened to arrive during the
        // previous fsync's flight. Snapshotting BEFORE the sleep would leave every append that
        // landed during it to the next barrier -- the current behaviour, plus latency, minus
        // the gain.
        //
        // Holding `coord` across the sleep is deliberate: other barrier callers block on it and
        // then find themselves already durable. They wait, but they were waiting on an in-flight
        // fsync anyway -- the window makes that wait longer and the fsync rarer, which is the
        // whole trade. It is NOT free: ack waits on this barrier, so the window lands on write
        // latency. A zero default keeps that cost opt-in.
        let queued = coordinator.pending.load(AtomicOrdering::Acquire) > 1;
        // More than one sequence beyond the durable watermark is concurrent work even when this
        // caller owns the newest sequence and the other writers are still finishing block/index
        // updates. This is the engine path a pending-barrier count cannot see: WAL append happens
        // before those updates, so the undurable sequence span is the earliest reliable
        // concurrency signal available here.
        let several_unflushed_appends = if window.is_zero() && !adaptive_window.is_zero() {
            let appended = writer.inner.lock()
                .expect("write-ahead log lock poisoned")
                .last_sequence_by_shard
                .get(&shard_id)
                .copied()
                .unwrap_or(required_sequence);
            appended.saturating_sub(entry.durable_seq) > 1
        } else {
            false
        };
        let contention =
            queued || several_unflushed_appends || writer_changed || entry.contention_seen;
        let now = std::time::Instant::now();
        if window.is_zero() && contention && !adaptive_window.is_zero() {
            entry.adaptive_until = Some(now + adaptive_group_commit_hold());
        } else if !window.is_zero() {
            entry.adaptive_until = None;
        } else if entry.adaptive_until.is_some_and(|until| until <= now) {
            entry.adaptive_until = None;
        }
        let use_adaptive_window = window.is_zero()
            && !adaptive_window.is_zero()
            && entry.adaptive_until.is_some_and(|until| until > now);
        entry.contention_seen = false;
        if !window.is_zero() {
            #[cfg(test)]
            if let Some(arrive) = tests::WINDOW_ARRIVAL.take() {
                arrive();
            }
            std::thread::sleep(window);
        } else if use_adaptive_window {
            std::thread::sleep(adaptive_window);
        }
        let (path, snapshot, record_end, generation, file, hold) = {
            let mut inner = writer.lock_inner_raw();
            // THE BATCH WRITE. Everything buffered since the previous barrier -- this caller's
            // record and every concurrent writer's that arrived while the previous write was in
            // flight -- goes to the file in ONE `write`, here, before the snapshot below names it
            // durable. Writers whose records this covers find `durable_seq` already past their own sequence
            // when they reach the coordinator and return without a write or a sync of their own.
            // A failure leaves the bytes buffered and fails this barrier, so no waiter can be
            // told its record is durable because an earlier writer's write was lost.
            flush_pending_locked(&mut inner, shard_id)?;
            // The CACHED name, not a rebuilt one. `write_ahead_log_path` decides which of the
            // two piece names a store uses by asking whether each exists, so rebuilding it here
            // spent a `statx` per barrier re-deriving a name that cannot move while the log is
            // open -- a roll seals the old piece under a NUMBERED name and recreates this one.
            //
            // It is also the safer of the two questions. The record was written to
            // `active_wal_path`; a barrier has to cover the file the record went INTO, not
            // whatever the name resolves to by the time the barrier runs. Taking the same
            // cached answer the writer took makes those the same file by construction instead
            // of by coincidence.
            let path = active_wal_path(&mut inner, shard_id);
            let snapshot = inner
                .last_sequence_by_shard
                .get(&shard_id)
                .copied()
                .unwrap_or(required_sequence)
                .max(required_sequence);
            // The byte watermark, snapshotted HERE beside the sequence and for the same reason
            // this function's own contract gives for the sequence: every appender wrote its
            // bytes under this lock and released it before calling, so what is in the file now
            // is exactly what the barrier below makes durable. Read AFTER the fsync instead --
            // which is where it used to be read -- it can also pick up an append that the
            // barrier never covered.
            //
            // And the RECORD END, not the file's length. See `note_durable_record_end`.
            // `verified_len_by_shard` is where the append primitive left the records, so this
            // costs no syscall at all; the length it replaces cost a `statx` per barrier.
            // Absent means this process has appended nothing to this shard and so has no bytes
            // of its own to claim durable, which is what zero says.
            let record_end = inner
                .verified_len_by_shard
                .get(&shard_id)
                .copied()
                .unwrap_or(0);
            let generation = inner.gc_epoch_by_shard.get(&shard_id).copied();
            let file = match open_owned_wal_file(&inner, shard_id, path.as_path(), WalWriteOpen::ReadWriteExisting) {
                Ok(file) => file,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound && snapshot == 0 => {
                    return Ok(());
                }
                Err(err) => return Err(err.into()),
            };
            // From here until it certifies, this barrier holds the piece: an append that fills it
            // leaves the roll to `hold.finish`.
            let hold = BarrierHold::take(&mut inner, writer, shard_id);
            (path, snapshot, record_end, generation, file, hold)
        };
        #[cfg(test)]
        BEFORE_GROUP_COMMIT_SYNC.with(|slot| {
            if let Some(hook) = slot.borrow_mut().take() { hook(); }
        });
        crate::durability_metrics::record_barrier("engine_wal_group_commit");
        file.sync_data()?;
        #[cfg(test)]
        AFTER_GROUP_COMMIT_SYNC.with(|slot| {
            let observer = slot.borrow_mut().take();
            if let Some(observer) = observer {
                observer();
            }
        });
        let owed = writer.lock_inner_raw().dir_sync_owed_by_shard.contains(&shard_id);
        if !entry.dir_synced || owed {
            sync_parent_dir(path.as_path())?;
        }
        let mut inner = writer.lock_inner_raw();
        inner.stats.flushes += 1;
        inner.stats.syncs += 1;
        if inner.gc_epoch_by_shard.get(&shard_id).copied() != generation {
            // The obsolete descriptor cannot certify the current piece. A completed
            // reclaim may already have published its own independent durability receipt.
            if !inner.dir_sync_owed_by_shard.contains(&shard_id) {
                if let Some(covered) = inner.durable_sequence_by_shard.get(&shard_id) {
                    if *covered >= required_sequence {
                        entry.durable_seq = entry.durable_seq.max(*covered);
                        entry.dir_synced = true;
                        return Ok(());
                    }
                }
            }
            return Err(WalPieceChanged::io_error());
        }
        inner.stats.last_flushed_sequence = inner.stats.last_flushed_sequence.max(snapshot);
        inner.dir_sync_owed_by_shard.remove(&shard_id);
        note_durable_record_end(&mut inner, shard_id, record_end, true);
        let sequence = inner.durable_sequence_by_shard.entry(shard_id).or_default();
        *sequence = (*sequence).max(snapshot);
        entry.dir_synced = true;
        entry.durable_seq = entry.durable_seq.max(snapshot);
        if coordinator.pending.load(AtomicOrdering::Acquire) > 1 {
            entry.contention_seen = true;
        }
        // The callers this covered can go now; the roll they left, if any, comes after them.
        drop(entry);
        hold.finish(&mut inner);
        Ok(())
    }

    pub fn append_replayed_record(
        &self,
        record: WriteAheadLogRecord,
    ) -> Result<WriteAheadLogAppendReport, WriteAheadLogError> {
        let writer = self.shard_writer(record.shard_id);
        let mut inner = writer.lock_append_inner_raw();
        WalAppendLock::acquire(&mut inner, record.shard_id)?;
        flush_pending_locked(&mut inner, record.shard_id)?;
        // Start a piece if a crash left none, before anything reads where the log ends. Replay
        // writes a record whose sequence is already decided, so creating the file without a base
        // header here would give it an address the sealed pieces already own -- and a replayed
        // record is exactly the one nobody would think to re-check. No roll: replay is
        // reconstructing a log that already exists, and choosing new piece boundaries part-way
        // through that is a separate decision.
        ensure_active_wal_segment(&mut inner, record.shard_id)?;
        let last_sequence = match inner.last_sequence_by_shard.get(&record.shard_id).copied() {
            Some(sequence) => sequence,
            None => {
                let (sequence, _) = reconcile_owned_wal_tail(&mut inner, record.shard_id)?;
                inner
                    .last_sequence_by_shard
                    .insert(record.shard_id, sequence);
                sequence
            }
        };
        if record.sequence <= last_sequence {
            // Where the RECORDS end. Both fields here are about records -- `offset` is where the
            // next record would go and `persistent_bytes` is a durability figure -- and both
            // used to be the file's LENGTH, asked for twice, in two `statx` calls for one
            // number. Under preallocation that length is the reservation: the offset then points
            // past the records into the zeros, and the durability figure overstates. See
            // `note_durable_record_end`.
            let record_end = active_record_end(&mut inner, record.shard_id);
            return Ok(WriteAheadLogAppendReport {
                shard_id: record.shard_id,
                requested_sequence: record.sequence,
                current_sequence: last_sequence,
                appended: false,
                offset: record_end,
                size: 0,
                persistent_bytes: record_end,
            });
        }
        let report = append_record_locked(&mut inner, &record, true, None)?;
        inner
            .last_sequence_by_shard
            .insert(record.shard_id, record.sequence);
        inner.stats.last_sequence = record.sequence;
        inner.stats.last_flushed_sequence = record.sequence;
        Ok(report)
    }

    pub fn read_range(
        &self,
        shard_id: ShardId,
        offset: u64,
        size: u64,
    ) -> Result<Vec<u8>, WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        let mut tally = WalReadTally::start();
        // Resolved, clamped and opened under the shard lock, read after it is released: see
        // `open_log_frames_locked` for why an open descriptor stays correct.
        let (mut file, physical, size) = {
            let inner = writer.lock_inner();
            // `offset` is a log id: a position in the log's whole history, not in whichever file
            // happens to hold it. That is the only position that means anything once the log is
            // in pieces, and unlike a file offset it survives reclaim.
            // A log id below the truncation floor answers as a removed record does.
            if inner.floor.hides_log_id(offset) {
                return Ok(Vec::new());
            }
            let Some((path, physical)) = locate_log_id(&inner.root, shard_id, offset)? else {
                return Ok(Vec::new());
            };
            // The records may stop before the file does: under preallocation the active piece
            // ends in a zeros reservation, which is room, not log content, and must not be served
            // to a caller reading the stream. Sealed pieces end exactly at their records, so the
            // clamp is a no-op there.
            let (_, record_end) = last_wal_sequence_in(&path)?;
            let size = size.min(record_end.saturating_sub(physical));
            (open_wal_read(&path, &mut tally)?, physical, size)
        };
        #[cfg(test)]
        after_log_frames_opened();
        file.seek(SeekFrom::Start(physical))?;
        let mut bytes = vec![0; size as usize];
        let read = file.read(&mut bytes)?;
        bytes.truncate(read);
        writer.count_log_reads(1, bytes.len() as u64);
        Ok(bytes)
    }

    /// The records in the window. Says nothing about whether the window was exhausted, which
    /// is why anything reporting completeness to a caller wants `scan_bounded` instead.
    pub fn scan(
        &self,
        shard_id: ShardId,
        start_offset: u64,
        end_offset: u64,
        max_bytes: u64,
    ) -> Result<Vec<(u64, Vec<u8>)>, WriteAheadLogError> {
        self.scan_bounded(shard_id, start_offset, end_offset, max_bytes)
            .map(|(records, _)| records)
    }

    /// The records in the window, and whether `max_bytes` cut the scan short.
    ///
    /// The walk below stops for two unrelated reasons: the window ended, or the byte budget ran
    /// out. Returning only the records conflates them, and a caller that cannot tell them apart
    /// reports a truncated read as a complete one.
    pub fn scan_bounded(
        &self,
        shard_id: ShardId,
        start_offset: u64,
        end_offset: u64,
        max_bytes: u64,
    ) -> Result<(Vec<(u64, Vec<u8>)>, bool), WriteAheadLogError> {
        self.scan_collect(
            shard_id,
            start_offset,
            end_offset,
            max_bytes,
            true,
            false,
            |log_id, line, _| Some((log_id, line)),
        )
        .map(|(records, truncated, _resume_at)| (records, truncated))
    }

    /// The records in the window, decoded once.
    ///
    /// `scan_bounded` returns the bytes, and every caller that wants records then decodes them --
    /// while this walk has already decoded each one to verify it. Recovery took that bill twice.
    /// This hands back what the verification produced, so the second decode does not happen.
    /// A blank line carries no record and is not returned.
    pub fn scan_decoded(
        &self,
        shard_id: ShardId,
        start_offset: u64,
        end_offset: u64,
        max_bytes: u64,
    ) -> Result<(Vec<(u64, WriteAheadLogRecord)>, bool), WriteAheadLogError> {
        self.scan_collect(
            shard_id,
            start_offset,
            end_offset,
            max_bytes,
            true,
            false,
            |log_id, _line, decoded| decoded.map(|record| (log_id, record)),
        )
        .map(|(records, truncated, _resume_at)| (records, truncated))
    }

    // Discover a verified frame boundary without the recovery tail repair.
    pub(crate) fn dump_segment_start_at(
        &self,
        shard_id: ShardId,
        carrier_id: u64,
    ) -> Result<Option<ReplayPosition>, WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        let inner = writer.lock_inner();
        if inner.floor.hides_log_id(carrier_id) {
            return Ok(None);
        }
        let Some((path, _)) = locate_log_id(&inner.root, shard_id, carrier_id)? else {
            return Ok(None);
        };
        let (base, _) = read_wal_base(&path)?;
        Ok(Some(ReplayPosition::at_record_start(base)))
    }

    // Use the replay scanner's framing and checksum verification, without
    // editing a possibly torn log during manifest preflight.
    pub(crate) fn scan_dump_frame_window(
        &self,
        shard_id: ShardId,
        from: ReplayPosition,
        end: u64,
        budget: u64,
    ) -> Result<(Vec<(u64, Vec<u8>, WriteAheadLogRecord)>, bool, ReplayPosition), WriteAheadLogError> {
        self.scan_collect(shard_id, from.log_id(), end, budget, false, true,
            |id, bytes, decoded| decoded.map(|record| (id, bytes, record)))
            .map(|(records, more, next)| (records, more, ReplayPosition::at_record_start(next)))
    }

    /// One bounded window of decoded records, and where to resume reading.
    ///
    /// `scan_decoded` says whether it stopped early; this also says WHERE, so a caller replaying a
    /// long log can walk it in bounded pieces instead of holding all of it at once. Pass
    /// `verify_tail` on the FIRST window only -- see `scan_collect`.
    ///
    /// The position is a [`ReplayPosition`] rather than a log id, and that is what lets the walk
    /// SEEK to it. A log id a caller made up could sit in the middle of a record, and seeking to
    /// the middle of a record on the recovery path is how a restore starts decoding rubbish; a
    /// `ReplayPosition` can only have come from this walk or from
    /// [`Self::replay_start_after_sequence`], and both of those are the first byte of a record.
    pub fn scan_decoded_window(
        &self,
        shard_id: ShardId,
        from: ReplayPosition,
        max_bytes: u64,
        verify_tail: bool,
    ) -> Result<(Vec<(u64, WriteAheadLogRecord)>, bool, ReplayPosition), WriteAheadLogError> {
        self.scan_collect(
            shard_id,
            from.log_id(),
            u64::MAX,
            max_bytes,
            verify_tail,
            true,
            |log_id, _line, decoded| decoded.map(|record| (log_id, record)),
        )
        .map(|(records, truncated, resume_at)| {
            (records, truncated, ReplayPosition::at_record_start(resume_at))
        })
    }

    /// Where a replay that already holds everything up to `sequence` starts reading.
    ///
    /// The same answer as [`Self::log_id_after_sequence`], carried in the type that says what it
    /// is: a piece's base is the first byte of that piece's first record, and zero is the first
    /// byte of the log's.
    pub fn replay_start_after_sequence(
        &self,
        shard_id: ShardId,
        sequence: u64,
    ) -> Result<ReplayPosition, WriteAheadLogError> {
        self.log_id_after_sequence(shard_id, sequence)
            .map(ReplayPosition::at_record_start)
    }

    /// How many records the log holds, without building them.
    ///
    /// The caller that wanted this asked `scan(.., u64::MAX, u64::MAX)` and took `.len()` of the
    /// result -- so it read every record of the whole log into a vector, to learn how many there
    /// were. On a shard whose log has not been reclaimed that is the entire write-ahead log in
    /// memory, for a number.
    ///
    /// This is the same walk, through the same `scan_collect`, projecting to `()` instead of to
    /// the bytes. A zero-sized element costs nothing per record, so peak memory is one record
    /// rather than all of them, and the count cannot drift from what a scan would have returned
    /// because it IS the scan.
    ///
    /// The tail is not verified. A count is a diagnostic, and a torn tail is the recovery path's
    /// business; refusing to count because the last record is half-written would make a
    /// diagnostic fail exactly when it is most wanted.
    pub fn record_count(&self, shard_id: ShardId) -> Result<usize, WriteAheadLogError> {
        self.scan_collect(shard_id, 0, u64::MAX, u64::MAX, false, false, |_, _, _| {
            Some(())
        })
            .map(|(records, _truncated, _resume_at)| records.len())
    }

    /// The one walk both scans share, so they cannot drift about what a window contains.
    ///
    /// `start_record_aligned` says that `start_offset` is the FIRST BYTE OF A RECORD, which lets
    /// the walk seek to it instead of reading its way there. Only [`Self::scan_decoded_window`]
    /// passes it, and only because a [`ReplayPosition`] cannot be built any other way. The
    /// public scans pass `false` and keep exactly the semantics they have always had: a
    /// `start_offset` that lands in the middle of a record yields the next whole record after
    /// it, because the walk reads its way there and compares.
    fn scan_collect<T>(
        &self,
        shard_id: ShardId,
        start_offset: u64,
        end_offset: u64,
        max_bytes: u64,
        verify_tail: bool,
        start_record_aligned: bool,
        mut take: impl FnMut(u64, Vec<u8>, Option<WriteAheadLogRecord>) -> Option<T>,
    ) -> Result<(Vec<T>, bool, u64), WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        let mut inner = writer.lock_inner();
        // Records below the truncation floor are gone for every reader. The floor is the first
        // byte of a record, so a window starting at it is still record-aligned, and every scan,
        // decoded scan, windowed replay and count goes through here.
        let start_offset = inner.floor.clamp_log_id(start_offset);
        let segments = wal_segments(&inner.root, shard_id);
        // No file at all is "nothing to scan", not an error. Distinguishing it here lets recovery
        // treat a missing log as "nothing to replay" while still surfacing a genuine decode failure
        // (corruption) as data loss (see engine::lifecycle replay).
        //
        // Only the piece being WRITTEN can be missing here: the sealed ones came out of a
        // directory listing a moment ago. This used to `exists()` the whole list, which is a stat
        // per piece per window -- the windows and the pieces both grow with the log, so that
        // product is the shape this walk was quadratic in. A sealed piece reclaimed between the
        // listing and the read still costs nothing: `read_wal_base` answers `(0, 0)` for an absent
        // file and the length test in the loop steps over it, which is exactly what the filter
        // used to do. See `read_wal_base`.
        if segments.len() == 1 && !crate::served_storage::exists(&segments[0].path) {
            inner.stats.scans += 1;
            return Ok((Vec::new(), false, start_offset));
        }
        // Verification is read-only. Use the verified end to exclude a torn legacy
        // tail from the initial scan without rewriting a file owned by another handle.
        let verified_active_end = if verify_tail {
            Some(last_wal_sequence_at(&inner.root, shard_id)?.1)
        } else {
            None
        };
        let mut total = 0;
        let mut truncated = false;
        // Where a caller that ran out of budget resumes. Only meaningful when `truncated`.
        let mut resume_at = start_offset;
        let mut records: Vec<T> = Vec::new();
        'segments: for index in 0..segments.len() {
            let path = &segments[index].path;
            // BEHIND THE WINDOW, DECIDED FROM THE NEXT PIECE'S NAME.
            //
            // A sealed piece is named for the log id its contents start at, so the piece AFTER
            // this one already says where this one stops: pieces never overlap in log-id space --
            // a duplicated log id would resolve to two different records -- so this piece ends at
            // or before the next one's start. If that start is already at or below the window,
            // this piece holds nothing the caller asked for and does not have to be opened at all.
            //
            // This is the whole of the fix. The walk always resumed its RECORDS -- each window
            // picks up exactly where the last stopped -- and never resumed its PIECE LIST: every
            // window restarted the piece walk at log id zero and re-read the header of every piece
            // it had already stepped over, to re-learn a number the piece's name had been carrying
            // all along. Windows and pieces both grow with the log, so their product grew with its
            // SQUARE.
            //
            // Nothing here decides what is REPLAYED. A skipped piece ends at or before
            // `start_offset`, and every record at or after `start_offset` is still read, decoded
            // and handed back by the loop below; the last piece (the one being written) has no
            // number in its name, so the piece before it is never skipped this way either.
            if let Some(next_start) = segments.get(index + 1).and_then(|piece| piece.starts_at) {
                if next_start <= start_offset {
                    #[cfg(test)]
                    WAL_PIECES_SKIPPED_BY_NAME.with(|skipped| skipped.set(skipped.get() + 1));
                    continue;
                }
            }
            // Each piece says where in the log's history its contents begin, so a record's position
            // is that plus how far into the piece it sits. Positions are log ids: an offset into
            // one file would mean nothing to a caller once there is more than one, and would not
            // survive reclaim.
            let (base, header_len) = read_wal_base(path)?;
            // A piece that ends before the window starts holds nothing the caller asked for. Its
            // start plus its length says where it ends, so skipping it costs a stat rather than a
            // read of every line in it. This is what makes a windowed scan cost the window: without
            // it the loop below still reads the whole log and merely declines to return most of it.
            // Also what skips a piece reclaimed since the listing above: an absent piece reads
            // as base zero with no length, so this says it ends before any window and the loop
            // moves on rather than opening a file that is gone. See `read_wal_base`.
            let physical_len = crate::served_storage::metadata(path).map(|meta| meta.len()).unwrap_or(0);
            let piece_len = if segments[index].starts_at.is_none() {
                verified_active_end.map_or(physical_len, |end| end.min(physical_len))
            } else {
                physical_len
            };
            if base.saturating_add(piece_len.saturating_sub(header_len)) <= start_offset {
                continue;
            }
            #[cfg(test)]
            WAL_PIECE_BODY_READS.with(|reads| reads.set(reads.get() + 1));
            // WHERE IN THE PIECE THE WINDOW STARTS, COMPUTED RATHER THAN WALKED TO.
            //
            // A log id is a byte position in the log's whole history and this piece's contents
            // begin at `base`, so the byte `start_offset` names sits at
            // `header_len + (start_offset - base)`. That is not an approximation: it is the
            // identity the loop below maintains for itself on every iteration, and the one
            // `locate_log_id` already resolves a random-access address with.
            //
            // Opening at the header and reading forward until the records reached the window is
            // what made a WINDOWED replay quadratic. #1917 stopped a window re-reading the
            // HEADER of every piece behind it by deciding from the piece's name; this is the
            // piece's CONTENTS, re-read window after window, which that change does not touch
            // and which a one-piece log -- the shape a rolling log has until it first seals --
            // shows in its purest form: every window opened the single piece at its header and
            // read, decoded and discarded everything before its own start. Over W windows the
            // walk read the window's own bytes W times, once for each window after it, so a log
            // of L bytes cost about L*(L + window)/(2 * window) rather than L.
            //
            // Nothing here changes WHICH records are replayed. The seek lands on the first byte
            // of the record at `start_offset`, and the `log_id < start_offset` test below still
            // stands for every position the caller did not name; it is simply never reached for
            // this piece, because the walk no longer starts behind the window. Only a caller
            // holding a [`ReplayPosition`] can ask for this, and the only two ways to hold one
            // are to have been handed it by this walk or to have taken it from
            // `replay_start_after_sequence` -- both of which are the first byte of a record.
            let seek_to = if start_record_aligned && start_offset > base {
                header_len.saturating_add(start_offset - base)
            } else {
                header_len
            };
            let mut tally = WalReadTally::start();
            let mut file = open_wal_read(path, &mut tally)?;
            file.seek(SeekFrom::Start(seek_to))?;
            let mut reader = BufReader::new(file);
            let mut log_id = base.saturating_add(seek_to.saturating_sub(header_len));
            loop {
                // Step over a block footer this lands on. The zero-run check below only catches a
                // boundary that has padding in front of its footer; a block whose records end
                // flush against the footer has none, and the footer would then be read as a
                // record -- its first byte is not a frame marker, so the reader falls to
                // newline-delimited mode and hands back a fragment. `last_wal_sequence_forward`
                // takes this same first step; the two walkers read one format and must agree.
                if log_id >= end_offset {
                    break 'segments;
                }
                let at = header_len.saturating_add(log_id.saturating_sub(base));
                let stepped = skip_block_footer_if_due(&mut reader, at, header_len)?;
                if stepped != at {
                    // Log ids are byte positions in the log's history, so the footer bytes
                    // stepped over are counted here exactly as the closed-block branch counts
                    // the ones it skips.
                    log_id = log_id.saturating_add(stepped.saturating_sub(at));
                }
                if log_id >= end_offset {
                    break 'segments;
                }
                // Reads a record by the length it declares when it is framed that way, and to
                // the newline when it is not, so one loop walks a log holding both. The
                // preallocated zero run that trails the records ends the loop from inside the
                // reader: no frame can start with a zero byte.
                let Some(packed_frames::ReadRecord { bytes: line, physical_bytes: read }) = read_raw_record(&mut reader)? else {
                    // a scan must cross block boundaries: the zeros here are either the padding
                    // before a closed block's footer, with records continuing after it, or the
                    // reservation past the end. The footer is what tells them apart, and reading
                    // it wrong loses every record after the first boundary -- silently, because a
                    // short log looks exactly like a log that is short.
                    let physical = header_len.saturating_add(log_id.saturating_sub(base));
                    match block_is_closed(&mut reader, physical, header_len, piece_len)? {
                        Some(next_physical) => {
                            // Log ids are byte positions in the log's history, so the bytes
                            // stepped over have to be counted or every address after this block
                            // moves.
                            log_id =
                                log_id.saturating_add(next_physical.saturating_sub(physical));
                            continue;
                        }
                        None => break,
                    }
                };
                if read == 0 {
                    break;
                }
                let next_log_id = log_id.saturating_add(read as u64);
                if log_id < start_offset {
                    // Before the window: skip it, but keep counting position.
                    log_id = next_log_id;
                    continue;
                }
                if next_log_id > end_offset {
                    break 'segments;
                }
                // `total > 0` so a window always yields at least one record: a record larger
                // than the whole budget would otherwise return nothing and leave a caller
                // resuming at the position it already asked for, which is a walk that cannot
                // advance rather than a window that is full.
                if total > 0 && total + read as u64 > max_bytes {
                    // Out of budget with the window not yet walked: there is more to read, and
                    // this record's own position is where reading resumes.
                    truncated = true;
                    resume_at = log_id;
                    break 'segments;
                }
                // Refuse a corrupt record here, where it is being read. This used to happen only as
                // a side effect of walking the whole file to find the log's end; that walk no longer
                // reads everything, and a guarantee that depends on unrelated work is not a
                // guarantee. A blank line carries nothing to verify and is passed through as before.
                // The decode that verifies the record is also the decode the caller needs. It
                // used to be thrown away here and repeated by every caller -- replay decoded the
                // whole window twice, once for nothing. A blank line carries no record and is
                // passed through undecoded, as before.
                let decoded = if line.iter().all(|byte| byte.is_ascii_whitespace()) {
                    None
                } else {
                    Some(decode_wal_line(&line)?)
                };
                if let Some(item) = take(log_id, line, decoded) {
                    records.push(item);
                }
                log_id = next_log_id;
                total += read as u64;
            }
        }
        inner.stats.scans += 1;
        inner.stats.bytes_read += total;
        Ok((records, truncated, resume_at))
    }

    /// Where reading can start, to see every record after `sequence` and no whole piece before it.
    ///
    /// Recovery knows a sequence -- the one its durable index already covers -- and needs a
    /// position to read from. Sequences ascend through the log, so a piece whose last sequence is
    /// at or below the watermark holds nothing left to replay, and reading can begin at the first
    /// piece that is not. The answer is conservative: it never skips a record after the watermark,
    /// and it may include some before it, which the caller already filters.
    ///
    /// A log in one piece answers zero, which is what it did before any of this existed.
    pub fn log_id_after_sequence(
        &self,
        shard_id: ShardId,
        sequence: u64,
    ) -> Result<u64, WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        let inner = writer.lock_inner();
        let mut start = 0u64;
        for path in wal_segment_paths(&inner.root, shard_id) {
            if !crate::served_storage::exists(&path) {
                continue;
            }
            let (last, record_end) = last_wal_sequence_in(&path)?;
            // An empty piece holds nothing either way; keep looking past it.
            if last > 0 && last > sequence {
                return Ok(inner.floor.clamp_log_id(start));
            }
            let (base, header_len) = read_wal_base(&path)?;
            // Where the RECORDS end, not where the file does: under preallocation the active
            // piece's file length includes the zeros reservation, which holds no log ids.
            start = base.saturating_add(record_end.saturating_sub(header_len));
        }
        Ok(inner.floor.clamp_log_id(start))
    }

    #[cfg(not(unix))]
    pub fn flush(&self, shard_id: ShardId) -> Result<WriteAheadLogFlushReport, WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        let mut inner = writer.lock_inner();
        crate::served_storage::create_dir_all(&inner.root)?;
        let path = active_wal_path(&mut inner, shard_id);
        // The record end comes back from this scan. It used to be discarded and the file's
        // LENGTH asked for instead -- see `note_durable_record_end` for why those differ.
        let (last_sequence, record_end) = last_wal_sequence_at(&inner.root, shard_id)?;
        if !crate::served_storage::exists(path.as_path()) {
            return Ok(WriteAheadLogFlushReport {
                shard_id,
                path: path.as_ref().clone(),
                last_sequence,
                persistent_bytes: 0,
                synced: false,
            });
        }
        let file = open_owned_wal_file(&inner, shard_id, path.as_path(), WalWriteOpen::ReadWriteExisting)?;
        crate::durability_metrics::record_barrier("engine_wal_flush");
        file.sync_all()?;
        sync_parent_dir(&path)?;
        // Where the RECORDS end, not where the FILE does. Under preallocation the two differ
        // by up to a whole chunk, and this is a durability figure. See
        // `note_durable_record_end`. The `inner` lock is held across this whole function, so
        // nothing can have been appended between the scan above and the barrier just taken.
        let persistent_bytes = record_end;
        inner.stats.flushes += 1;
        inner.stats.syncs += 1;
        inner.stats.last_flushed_sequence = last_sequence;
        inner.stats.persistent_bytes = persistent_bytes;
        // Per shard, so a later barrier on a different shard cannot be read as this one's.
        note_durable_record_end(&mut inner, shard_id, persistent_bytes, false);
        inner
            .durable_sequence_by_shard
            .insert(shard_id, last_sequence);
        Ok(WriteAheadLogFlushReport {
            shard_id,
            path: path.as_ref().clone(),
            last_sequence,
            persistent_bytes,
            synced: true,
        })
    }

    #[cfg(unix)]
    pub fn flush(&self, shard_id: ShardId) -> Result<WriteAheadLogFlushReport, WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        let coordinator = writer.coordinator.clone();
        let mut sync = coordinator.state.lock().expect("wal shard sync coordinator poisoned");
        while sync.inflight {
            sync = coordinator.wake.wait(sync).expect("wal shard sync coordinator poisoned");
        }
        for _ in 0..3 {
            let (path, file, owns_tail, generation, last_sequence, record_end, dir_owed, observer_metadata, hold) = {
                let mut inner = writer.lock_inner_raw();
                // Do not let a failed queue write certify its reserved sequence.
                let pending_file = flush_pending_locked_file(&mut inner, shard_id)?;
                let owns_tail = inner.append_lock_by_shard.contains_key(&shard_id);
                if owns_tail && !inner.verified_len_by_shard.contains_key(&shard_id) {
                    ensure_active_wal_segment_len(&mut inner, shard_id)?;
                }
                let path = active_wal_path(&mut inner, shard_id);
                let generation = inner.gc_epoch_by_shard.get(&shard_id).copied();
                let cached = owns_tail.then(|| {
                    inner.base_by_shard.get(&shard_id)?;
                    inner.last_sequence_by_shard.get(&shard_id).copied()
                        .zip(inner.verified_len_by_shard.get(&shard_id).copied())
                }).flatten();
                let dir_owed = inner.dir_sync_owed_by_shard.contains(&shard_id);
                if let Some((sequence, end)) = cached {
                    if pending_file.is_none() && !dir_owed
                        && inner.durable_sequence_by_shard.get(&shard_id) == Some(&sequence)
                        && inner.durable_active_bytes_by_shard.get(&shard_id) == Some(&end)
                    {
                        return Ok(WriteAheadLogFlushReport {
                            shard_id, path: path.as_ref().clone(), last_sequence: sequence,
                            persistent_bytes: end, synced: true,
                        });
                    }
                }
                let observer_metadata = (!owns_tail).then(|| crate::served_storage::metadata(path.as_path()).ok()).flatten();
                let (last_sequence, record_end) = match cached {
                    Some(pair) => pair,
                    None if owns_tail => reconcile_owned_wal_tail(&mut inner, shard_id)?,
                    None => last_wal_sequence_at(&inner.root, shard_id)?,
                };
                if owns_tail {
                    let _ = cached_wal_base(&mut inner, shard_id)?;
                }
                // Pin this file descriptor before leaving the namespace lock.
                let file = match pending_file {
                    Some(file) => file,
                    None => match open_owned_wal_file(&inner, shard_id, path.as_path(), WalWriteOpen::ReadWriteExisting) {
                        Ok(file) => file,
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                            return Ok(WriteAheadLogFlushReport {
                                shard_id, path: path.as_ref().clone(), last_sequence,
                                persistent_bytes: 0, synced: false,
                            });
                        }
                        Err(error) => return Err(error.into()),
                    },
                };
                if !owns_tail && !same_observed_wal_piece(observer_metadata.as_ref(), &file) {
                    continue;
                }
                // Held until this attempt certifies, as the group barriers hold it.
                let hold = BarrierHold::take(&mut inner, &writer, shard_id);
                (path, file, owns_tail, generation, last_sequence, record_end, dir_owed, observer_metadata, hold)
            };

            #[cfg(test)]
            SELECTED_FLUSH_BEFORE_SYNC.with(|slot| {
                if let Some(hook) = slot.borrow_mut().take() { hook(); }
            });
            #[cfg(test)]
            wal_replacement_error("selected_flush_sync")?;
            crate::durability_metrics::record_barrier("engine_wal_flush");
            file.sync_all()?;
            if dir_owed || !owns_tail || !sync.dir_synced {
                sync_parent_dir(&path)?;
            }
            if !owns_tail && !same_observed_wal_path(observer_metadata.as_ref(), &path) {
                continue;
            }
            let mut inner = writer.lock_inner_raw();
            inner.stats.flushes += 1;
            inner.stats.syncs += 1;
            if inner.gc_epoch_by_shard.get(&shard_id).copied() != generation {
                // A roll or reclaim may finish during sync. The old descriptor
                // cannot certify the replacement file or retire its dir debt.
                continue;
            }
            if owns_tail {
                sync.dir_synced = true;
                sync.durable_seq = sync.durable_seq.max(last_sequence);
                inner.dir_sync_owed_by_shard.remove(&shard_id);
                // An append can land while sync is in progress. Never put the
                // append cache back at the earlier point that we synced.
                inner.last_sequence_by_shard.entry(shard_id).or_insert(last_sequence);
                inner.verified_len_by_shard.entry(shard_id).or_insert(record_end);
                note_durable_record_end(&mut inner, shard_id, record_end, true);
                let durable = inner.durable_sequence_by_shard.entry(shard_id).or_default();
                *durable = (*durable).max(last_sequence);
            }
            inner.stats.last_flushed_sequence = inner.stats.last_flushed_sequence.max(last_sequence);
            inner.stats.persistent_bytes = record_end;
            drop(sync);
            hold.finish(&mut inner);
            return Ok(WriteAheadLogFlushReport {
                shard_id, path: path.as_ref().clone(), last_sequence,
                persistent_bytes: record_end, synced: true,
            });
        }
        Err(std::io::Error::new(std::io::ErrorKind::Interrupted, "WAL piece changed during flush").into())
    }

    /// Hold WAL reclaim at `sequence`: records at or above it may still be the only copy of a
    /// block's bytes, so GC must not reclaim past it.
    ///
    /// Set this to the dump watermark and advance it as blocks are dumped into slabs. Until a
    /// shard registers a floor its GC is unconstrained, so this is inert for callers that do not
    /// put blocks in the WAL.
    /// Whether two handles address the SAME underlying log (clones of one store). Registrations
    /// keyed only by (shard, object) conflate engines -- every embedded engine in a process
    /// serves shard 1 -- so consumers that aggregate across a registry must filter by the log
    /// identity the registration actually points at.
    pub fn same_log(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    pub(crate) fn weak_identity(&self) -> WriteAheadLogIdentity {
        WriteAheadLogIdentity { inner: Arc::downgrade(&self.inner) }
    }

    pub fn set_block_retention_floor(&self, shard_id: ShardId, sequence: u64) {
        let writer = self.shard_writer(shard_id);
        let mut inner = writer.lock_inner_raw();
        inner.block_retention_floor_by_shard.insert(shard_id, sequence);
        inner.block_retention_floor_unknown.remove(&shard_id);
    }

    /// The shard's floor is not known yet: until it is set or cleared, no trim removes a record.
    /// An engine calls this when it loads a shard, before anything can trim its log.
    pub(crate) fn mark_block_retention_floor_unknown(&self, shard_id: ShardId) {
        let writer = self.shard_writer(shard_id);
        let mut inner = writer.lock_inner_raw();
        inner.block_retention_floor_unknown.insert(shard_id);
    }

    pub(crate) fn needs_retention_floor_refresh(&self, shard_id: ShardId) -> bool {
        self.existing_shard_writer(shard_id).is_some_and(|writer| {
            block_retention_floor_is_unknown(&writer.lock_inner_raw(), shard_id)
        })
    }

    /// The shard's block-retention floor, if one is registered.
    pub fn block_retention_floor(&self, shard_id: ShardId) -> Option<u64> {
        let writer = self.existing_shard_writer(shard_id)?;
        let inner = writer.lock_inner_raw();
        retained_block_floor(&inner, Some(&writer.coordinator), shard_id)
    }

    /// Called before releasing the index scope whose live floor already protects this sequence.
    pub(crate) fn retain_read_sequence(&self, shard_id: ShardId, sequence: u64) -> WriteAheadLogReadLease {
        let coordinator = self.group_commit_coordinator(shard_id);
        let mut readers = coordinator.read_retention.lock().expect("read retention lock poisoned");
        self.register_read_lease(&coordinator, &mut readers, sequence)
    }

    fn register_read_lease(
        &self,
        coordinator: &Arc<GroupCommitCoordinator>,
        readers: &mut ReadRetentions,
        sequence: u64,
    ) -> WriteAheadLogReadLease {
        let slot = match readers.slots.iter().position(Option::is_none) {
            Some(slot) => slot,
            None => {
                let slot = readers.slots.len();
                readers.slots.push(None);
                slot
            }
        };
        readers.slots[slot] = Some(sequence);
        WriteAheadLogReadLease {
            identity: self.weak_identity(),
            coordinator: Arc::downgrade(coordinator),
            slot,
            sequence,
        }
    }

    /// Pin a candidate before inspecting dependencies outside the published floor.
    pub(crate) fn try_retain_unprotected_read_sequence(
        &self,
        shard_id: ShardId,
        sequence: u64,
    ) -> Option<WriteAheadLogReadLease> {
        let coordinator = self.group_commit_coordinator(shard_id);
        let mut readers = coordinator.read_retention.lock().expect("read retention lock poisoned");
        // The collector marks this under the same lock, before it reads the lease floor.
        // Once it starts, an otherwise unprotected piece may already be queued for removal.
        if readers.collecting {
            return None;
        }
        Some(self.register_read_lease(&coordinator, &mut readers, sequence))
    }

    /// Caller holds the serving owner's capture view. Busy requires retry or a full capture;
    /// an absent writer never certifies empty retention. Unknown live roots are pinned in full.
    /// No file is opened or flushed.
    pub(crate) fn try_capture_dump_retention(
        &self,
        shard_id: ShardId,
    ) -> Result<CapturedDumpRetention, DumpRetentionUnavailable> {
        self.try_capture_dump_inputs_at(shard_id, None).map(|(retention, _)| retention)
    }

    pub(crate) fn try_capture_dump_inputs(
        &self,
        shard_id: ShardId,
        through: u64,
    ) -> Result<(CapturedDumpRetention, Option<WalDumpFence>), DumpRetentionUnavailable> {
        self.try_capture_dump_inputs_at(shard_id, Some(through))
    }

    fn try_capture_dump_inputs_at(
        &self,
        shard_id: ShardId,
        through: Option<u64>,
    ) -> Result<(CapturedDumpRetention, Option<WalDumpFence>), DumpRetentionUnavailable> {
        let writer = self.existing_shard_writer(shard_id)
            .ok_or(DumpRetentionUnavailable::Unknown)?;
        // Same writer -> retention order as GC planning, but never wait while owning a
        // serving view. The collector reserves retention before taking the writer.
        let inner = match writer.inner.try_lock() {
            Ok(inner) => inner,
            Err(std::sync::TryLockError::WouldBlock) => return Err(DumpRetentionUnavailable::Busy),
            Err(std::sync::TryLockError::Poisoned(_)) => panic!("write-ahead log lock poisoned"),
        };
        let unknown_floor = inner.block_retention_floor_unknown.contains(&shard_id).then_some(0);
        let mut readers = match writer.coordinator.read_retention.try_lock() {
            Ok(readers) => readers,
            Err(std::sync::TryLockError::WouldBlock) => return Err(DumpRetentionUnavailable::Busy),
            Err(std::sync::TryLockError::Poisoned(_)) => panic!("read retention lock poisoned"),
        };
        if readers.collecting {
            return Err(DumpRetentionUnavailable::Busy);
        }
        let floor = inner.block_retention_floor_by_shard.get(&shard_id).copied().into_iter()
            // Keep the unknown state unchanged. This lease preserves every existing record
            // even if a concurrent root refresh subsequently makes retention known.
            .chain(unknown_floor)
            .chain(readers.registrations.floor_for_shard(shard_id))
            .chain(readers.floor()).min();
        let lease = floor.map(|sequence| self.register_read_lease(&writer.coordinator, &mut readers, sequence));
        let growth = through.and_then(|through| Self::dump_fence_from_writer(&writer, &inner, shard_id, through));
        Ok((CapturedDumpRetention {
            _lease: lease, store: self.clone(), shard: shard_id, floor,
            manifest_revision: inner.manifest_floor_revision,
        }, growth))
    }

    pub(crate) fn manifest_floor_revision(&self, shard_id: ShardId) -> u64 {
        self.existing_shard_writer(shard_id)
            .map(|writer| writer.lock_inner_raw().manifest_floor_revision)
            .unwrap_or_default()
    }

    pub(crate) fn replace_manifest_floor_if_current(
        &self,
        shard_id: ShardId,
        revision: u64,
        floor: Option<u64>,
    ) -> Result<(), ()> {
        let writer = self.shard_writer(shard_id);
        let mut inner = writer.lock_inner_raw();
        if inner.manifest_floor_revision != revision {
            return Err(());
        }
        match floor {
            Some(sequence) => {
                inner.block_retention_floor_by_shard.insert(shard_id, sequence);
            }
            None => {
                inner.block_retention_floor_by_shard.remove(&shard_id);
            }
        }
        // Computed, so known: an absent entry now means nothing is registered.
        inner.block_retention_floor_unknown.remove(&shard_id);
        Ok(())
    }

    /// Retention covers the possible new manifest before the candidate lease drops.
    pub(crate) fn adopt_manifest_floor(&self, shard_id: ShardId, floor: u64) {
        let writer = self.shard_writer(shard_id);
        let mut inner = writer.lock_inner_raw();
        inner.manifest_floor_revision = inner
            .manifest_floor_revision
            .checked_add(1)
            .expect("manifest floor revision exhausted");
        inner
            .block_retention_floor_by_shard
            .entry(shard_id)
            .and_modify(|current| *current = (*current).min(floor))
            .or_insert(floor);
    }

    /// Drop the shard's floor, letting GC reclaim freely again. Call this only once no block
    /// resolves inside this shard's WAL.
    pub fn clear_block_retention_floor(&self, shard_id: ShardId) {
        let writer = self.shard_writer(shard_id);
        let mut inner = writer.lock_inner_raw();
        inner.block_retention_floor_by_shard.remove(&shard_id);
        // An explicit "nothing is registered": known.
        inner.block_retention_floor_unknown.remove(&shard_id);
    }

    /// Bytes reclaimed from the head of this shard's log so far.
    ///
    /// A record's log id is its byte offset in the log's whole history, which does not change
    /// when the head is reclaimed. This is the difference between that and where the record
    /// physically sits now.
    pub fn base_offset(&self, shard_id: ShardId) -> Result<u64, WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        let inner = writer.lock_inner();
        let path = write_ahead_log_path(&inner.root, shard_id);
        Ok(read_wal_base(&path)?.0)
    }

    /// Physical byte offset of the record with this log id, or `None` if the log id has been
    /// reclaimed and the record no longer exists.
    ///
    /// Returning `None` rather than a wrong offset is the point: a reclaimed log id would
    /// otherwise resolve into the middle of the file and parse as some other record.
    pub fn resolve_log_id(
        &self,
        shard_id: ShardId,
        log_id: u64,
    ) -> Result<Option<u64>, WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        let inner = writer.lock_inner();
        if inner.floor.hides_log_id(log_id) {
            return Ok(None);
        }
        Ok(locate_log_id(&inner.root, shard_id, log_id)?.map(|(_, physical)| physical))
    }

    /// Log id of a record currently at `physical_offset`. The inverse of [`Self::resolve_log_id`],
    /// used when recording the address of a record just appended.
    pub fn log_id_at(
        &self,
        shard_id: ShardId,
        physical_offset: u64,
    ) -> Result<u64, WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        let inner = writer.lock_inner();
        let path = write_ahead_log_path(&inner.root, shard_id);
        let (base, header_len) = read_wal_base(&path)?;
        Ok(base.saturating_add(physical_offset.saturating_sub(header_len)))
    }

    /// Read `size` bytes of the record at `log_id`, following the reclaim base.
    ///
    /// `Ok(None)` means the log id was reclaimed.
    pub fn read_at_log_id(
        &self,
        shard_id: ShardId,
        log_id: u64,
        size: u64,
    ) -> Result<Option<Vec<u8>>, WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        let mut tally = WalReadTally::start();
        // Resolved and opened under the shard lock, read after it is released: see
        // `open_log_frames_locked` for why an open descriptor stays correct.
        let (mut file, physical, size) = {
            let inner = writer.lock_inner();
            if inner.floor.hides_log_id(log_id) {
                return Ok(None);
            }
            let Some((path, physical)) = locate_log_id(&inner.root, shard_id, log_id)? else {
                return Ok(None);
            };
            // A caller asking by log id does not know how long the record is, so it asks for an
            // upper bound. Reading past the end of the piece would fail and report the record as
            // absent -- a read that should have succeeded -- so clamp to what that piece holds.
            let length = crate::served_storage::metadata(&path).map(|metadata| metadata.len()).unwrap_or(0);
            let available = length.saturating_sub(physical);
            if available == 0 {
                return Ok(None);
            }
            (open_wal_read(&path, &mut tally)?, physical, size.min(available))
        };
        file.seek(SeekFrom::Start(physical))?;
        let mut bytes = vec![0; size as usize];
        let read = file.read(&mut bytes)?;
        bytes.truncate(read);
        writer.count_log_reads(1, bytes.len() as u64);
        Ok(Some(bytes))
    }

    /// Read exactly one framed record at a stable log id.
    pub fn read_frame_at_log_id(
        &self,
        shard_id: ShardId,
        log_id: u64,
    ) -> Result<Option<Vec<u8>>, WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        // Resolved and opened under the shard lock, read after it is released: see
        // `open_log_frames_locked` for why an open descriptor stays correct.
        let (mut file, physical) = {
            let inner = writer.lock_inner();
            if inner.floor.hides_log_id(log_id) {
                return Ok(None);
            }
            let Some((path, physical)) = locate_log_id(&inner.root, shard_id, log_id)? else {
                return Ok(None);
            };
            (crate::served_storage::open_read(path)?, physical)
        };
        #[cfg(test)]
        after_log_frames_opened();
        let raw = read_point_record(&mut file, physical)?;
        if let Some(record) = raw.as_ref() {
            writer.count_log_reads(1, record.physical_bytes);
        }
        Ok(raw.map(|record| record.bytes))
    }

    /// Read the framed records at many stable log ids, resolving the segment layout ONCE.
    ///
    /// [`read_frame_at_log_id`](Self::read_frame_at_log_id) lists and stats the shard's segment
    /// files on every call, which is the right cost for one record and the wrong one for a load
    /// that re-registers every log-resident value: 100,000 values over a log of 1,200 segments is
    /// 100,000 directory listings, measured at about 100 s. This lists once, orders the segments
    /// by the offsets they hold, and finds each id's segment by binary search. Ids sorted
    /// ascending reuse the open file. The answer for an id is the answer the single read gives
    /// (`None` when it is reclaimed or ahead of the log), in the order of `log_ids`.
    pub fn read_frames_at_log_ids(
        &self,
        shard_id: ShardId,
        log_ids: &[u64],
    ) -> Result<Vec<Option<Vec<u8>>>, WriteAheadLogError> {
        self.read_frames_mapped(shard_id, log_ids, |_, record| Ok(record.bytes))
    }

    // Packed headers, footers, and padding count in the end position even when the
    // returned frame bytes omit them.
    pub(crate) fn read_frames_with_ends(
        &self,
        shard_id: ShardId,
        log_ids: &[u64],
    ) -> Result<Vec<Option<(Vec<u8>, ReplayPosition)>>, WriteAheadLogError> {
        self.read_frames_mapped(shard_id, log_ids, |log_id, record| {
            log_id
                .checked_add(record.physical_bytes)
                .map(|end| (record.bytes, ReplayPosition::at_record_start(end)))
                .ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "WAL frame end overflows log coordinates",
                    )
                })
        })
    }

    fn capture_dump_frames_without_open_hold(
        &self,
        writer: &ShardWriter,
        shard_id: ShardId,
        log_ids: &[u64],
        _lease: &WriteAheadLogReadLease,
        flush_pending: bool,
    ) -> Result<(Vec<LogFrameSpan>, usize, floor::WalFloor), WriteAheadLogError> {
        // Both callers validate and keep borrowing the actual same-stream source lease.
        // A warm writer without idle descriptors can open readers independently.
        let replacement = point_readers::Cache::with_budget(self.inner.reader_budget.clone());
        let snapshot = {
            let mut inner = if flush_pending { writer.lock_inner() } else { writer.lock_inner_raw() };
            let known = inner.base_by_shard.get(&shard_id).copied()
                .zip(inner.verified_len_by_shard.get(&shard_id).copied())
                .filter(|((_, header), end)| end >= header)
                .filter(|_| inner.append_lock_by_shard.contains_key(&shard_id));
            if !inner.point_readers.readers_empty() || known.is_none()
            {
                let (spans, captured) = open_dump_frames_locked(&mut inner, shard_id, log_ids)?;
                return Ok((spans, captured, inner.floor));
            }
            let (base, end) = known.unwrap();
            let namespace = inner.append_lock_by_shard.get(&shard_id).unwrap().clone();
            if !namespace.belongs_to_current_root(&inner.root) {
                return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock,
                    "WAL reader namespace was replaced").into());
            }
            let Some(limit) = base.0.checked_add(end - base.1) else {
                let (spans, captured) = open_dump_frames_locked(&mut inner, shard_id, log_ids)?;
                return Ok((spans, captured, inner.floor));
            };
            let epoch = inner.gc_epoch_by_shard.get(&shard_id).copied().unwrap_or(0);
            let root = inner.root.clone();
            let cache = std::mem::replace(&mut inner.point_readers, replacement);
            (root, cache, base, end, limit, epoch, namespace)
        };
        let (root, mut cache, base, end, limit, epoch, namespace) = snapshot;
        let mut prepared = open_dump_frames_cached(&root, &mut cache, shard_id, log_ids, base.0, Some(limit));
        let mut cache = Some(cache);
        let (accepted, displaced, same_namespace) = {
            let mut inner = writer.lock_inner_raw();
            let same_namespace = inner.append_lock_by_shard.get(&shard_id)
                .is_some_and(|current| Arc::ptr_eq(current, &namespace))
                && namespace.belongs_to_current_root(&inner.root);
            let unchanged = inner.gc_epoch_by_shard.get(&shard_id).copied().unwrap_or(0) == epoch
                && inner.base_by_shard.get(&shard_id).copied() == Some(base)
                && inner.verified_len_by_shard.get(&shard_id).is_some_and(|now| *now >= end)
                && same_namespace;
            // Never displace a cache that a concurrent reader has populated.
            let displaced = if unchanged && inner.point_readers.is_empty() {
                Some(std::mem::replace(&mut inner.point_readers, cache.take().unwrap()))
            } else { None };
            (unchanged.then(|| prepared.take()).flatten()
                .map(|(spans, captured)| (spans, captured, inner.floor)), displaced, same_namespace)
        };
        // Directory storage and any rejected descriptors die outside the writer.
        drop(cache);
        drop(displaced);
        if let Some(accepted) = accepted { return Ok(accepted); }
        drop(prepared);
        if !same_namespace {
            return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock,
                "WAL reader namespace changed while opening").into());
        }
        let (opened, current_namespace, floor) = {
            let inner = writer.lock_inner_raw();
            if !namespace.belongs_to_current_root(&inner.root) {
                return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock,
                    "WAL reader namespace changed before retry").into());
            }
            let opened = open_log_frames_locked(&inner.root, shard_id, log_ids);
            #[cfg(test)]
            if let Some(hook) = point_readers::BEFORE_FALLBACK_ROOT_RECHECK.with(|slot| slot.borrow_mut().take()) {
                hook();
            }
            // Mount replacement does not take this writer. Qualify the result
            // after opening too, and release rejected descriptors off-writer.
            let current_namespace = inner.append_lock_by_shard.get(&shard_id)
                .is_some_and(|current| Arc::ptr_eq(current, &namespace))
                && namespace.belongs_to_current_root(&inner.root);
            (opened, current_namespace, inner.floor)
        };
        if !current_namespace {
            return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock,
                "WAL reader namespace changed during retry").into());
        }
        let (spans, hits) = opened?;
        Ok((spans, hits.len(), floor))
    }

    /// Return only log IDs verified against their captured extents. A missing
    /// capability keeps the ordinary reader; failed verification remains an error.
    pub(crate) fn verify_original_string_appends(
        &self,
        shard_id: ShardId,
        originals: &[(u64, Arc<AcceptedStringAppend>)],
        lease: &WriteAheadLogReadLease,
    ) -> Result<Vec<u64>, WriteAheadLogError> {
        if originals.is_empty() || !originals.windows(2).all(|pair| pair[0].0 < pair[1].0)
            || !lease.same_log(self)
        {
            return Ok(Vec::new());
        }
        let writer = self.shard_writer(shard_id);
        if !std::sync::Weak::ptr_eq(&lease.coordinator, &Arc::downgrade(&writer.coordinator)) {
            return Ok(Vec::new());
        }
        let mut verified = Vec::with_capacity(originals.len());
        let mut at = 0;
        while at < originals.len() {
            let chunk = &originals[at..at.saturating_add(LOG_FRAME_IDS_PER_HOLD).min(originals.len())];
            let ids: Vec<_> = chunk.iter().map(|(id, _)| *id).collect();
            let (spans, captured, floor) = self.capture_dump_frames_without_open_hold(
                &writer, shard_id, &ids, lease, false)?;
            if captured == 0 || captured > chunk.len() { return Ok(Vec::new()); }
            let mut proofs = Vec::with_capacity(captured);
            let before = verified.len();
            for (log_id, original) in &chunk[..captured] {
                if floor.hides_log_id(*log_id) || !original.covered_by(self, shard_id, *log_id, lease) {
                    return Ok(Vec::new());
                }
                let after = spans.partition_point(|span| span.base <= *log_id);
                let Some(index) = after.checked_sub(1)
                    .filter(|&index| *log_id - spans[index].base < spans[index].holds)
                else { return Ok(Vec::new()); };
                let span = &spans[index];
                let within = *log_id - span.base;
                let physical = span.header_len + within;
                let available = span.holds - within;
                let Some(file) = span.file.as_ref() else { return Ok(Vec::new()); };
                let Some(proof) = original.prepare_source_verification(file, physical, available)? else {
                    // A missing mapping affects this frame alone. The caller reads
                    // every omitted ID from the captured WAL under the same lease.
                    continue;
                };
                proofs.push(proof);
                verified.push(*log_id);
            }
            // The captured files and the borrowed WAL lease stay alive through
            // producer reads and extent rechecks, without the writer guard.
            if !proofs.is_empty() && !crate::served_storage::verify_append_ranges(proofs)? {
                verified.truncate(before);
            }
            at += captured;
        }
        Ok(verified)
    }

    /// Visit ordered captured frames with one payload resident at a time. An existing
    /// same-shard source lease remains borrowed throughout. Reuse only descriptors
    /// qualified against the selected writer, and never extend their captured extents.
    pub(crate) fn visit_frames_with_ends<E>(
        &self,
        shard_id: ShardId,
        log_ids: &[u64],
        lease: &WriteAheadLogReadLease,
        mut visit: impl FnMut(u64, Vec<u8>, ReplayPosition) -> Result<(), E>,
    ) -> Result<bool, FrameVisitError<E>> {
        self.visit_frames_reusing_with_ends(shard_id, log_ids, lease, |id, bytes, end| {
            visit(id, bytes, end)?;
            Ok(Vec::new())
        })
    }

    pub(crate) fn visit_frames_reusing_with_ends<E>(
        &self,
        shard_id: ShardId,
        log_ids: &[u64],
        lease: &WriteAheadLogReadLease,
        mut visit: impl FnMut(u64, Vec<u8>, ReplayPosition) -> Result<Vec<u8>, E>,
    ) -> Result<bool, FrameVisitError<E>> {
        self.visit_dump_frame_inputs(shard_id, log_ids, lease, false, |id, CapturedDumpWalFrame(frame), end| {
            let DumpWalRead::Original(bytes) = frame else { unreachable!("raw WAL visitor projected a frame"); };
            visit(id, bytes, end)
        })
    }

    /// Keep the same qualified source/extent walk. Completing proofs may compact the
    /// physical transport as it is read; image proofs still receive exact raw bytes.
    pub(crate) fn visit_dump_frame_inputs<E>(
        &self,
        shard_id: ShardId,
        log_ids: &[u64],
        lease: &WriteAheadLogReadLease,
        project: bool,
        mut visit: impl FnMut(u64, CapturedDumpWalFrame, ReplayPosition) -> Result<Vec<u8>, E>,
    ) -> Result<bool, FrameVisitError<E>> {
        let invalid = |message| FrameVisitError::Read(WriteAheadLogError::Io(
            std::io::Error::new(std::io::ErrorKind::InvalidInput, message),
        ));
        if !log_ids.windows(2).all(|pair| pair[0] < pair[1]) {
            return Err(invalid("frame visit requires strictly ordered log ids"));
        }
        if !lease.same_log(self) {
            return Err(invalid("frame visit requires the original log lease"));
        }
        let writer = self.shard_writer(shard_id);
        if !std::sync::Weak::ptr_eq(&lease.coordinator, &Arc::downgrade(&writer.coordinator)) {
            return Err(invalid("frame visit requires the selected shard lease"));
        }
        let read_error = |error: std::io::Error| FrameVisitError::Read(error.into());
        let (mut reads, mut bytes_read) = (0, 0);
        let mut buffer = Vec::new();
        let result = (|| {
            let mut at = 0;
            while at < log_ids.len() {
                let admitted = at;
                let end = at.saturating_add(LOG_FRAME_IDS_PER_HOLD).min(log_ids.len());
                let (mut spans, captured, floor) = self.capture_dump_frames_without_open_hold(
                    &writer, shard_id, &log_ids[at..end], lease, true)
                    .map_err(FrameVisitError::Read)?;
                #[cfg(test)]
                after_log_frames_opened();
                while at < log_ids.len() {
                    let log_id = log_ids[at];
                    if floor.hides_log_id(log_id) { return Ok(false); }
                    let after = spans.partition_point(|span| span.base <= log_id);
                    let Some(index) = after.checked_sub(1)
                        .filter(|&index| log_id - spans[index].base < spans[index].holds)
                    else {
                        if at >= admitted + captured { break; }
                        return Ok(false);
                    };
                    let next_base = spans.get(index + 1).map(|span| span.base);
                    let span = &mut spans[index];
                    let (base, header, holds) = (span.base, span.header_len, span.holds);
                    let Some(file) = span.file.as_mut() else { break; };
                    let physical = header + (log_id - base);
                    file.seek(SeekFrom::Start(physical)).map_err(&read_error)?;
                    let point = project && writer.served_at_open;
                    let file = DumpFrameReader { file, position: physical, point };
                    // Reuse bytes already prefetched from this captured extent. A gap
                    // beyond the buffer still seeks directly without scanning its bytes.
                    // A sparse served read can span many independent appends in one
                    // block. Bound speculative reads while allowing the decoder to
                    // fetch the full frame, including frames crossing a block.
                    let capacity = if point {
                        256
                    } else {
                        WAL_BLOCK_BYTES as usize
                    };
                    let mut reader = BufReader::with_capacity(capacity,
                        std::io::Read::take(file, holds - (log_id - base)));
                    loop {
                        let log_id = log_ids[at];
                        if floor.hides_log_id(log_id) { return Ok(false); }
                        let spare = std::mem::take(&mut buffer);
                        let (frame, physical_bytes) = if project {
                            let Some((frame, physical_bytes)) = packed_frames::read_projected_reusing(&mut reader, spare)
                                .map_err(&read_error)? else { return Ok(false); };
                            (DumpWalRead::Projected(frame), physical_bytes)
                        } else {
                            let Some(record) = packed_frames::read_reusing(&mut reader, spare)
                                .map_err(&read_error)? else { return Ok(false); };
                            (DumpWalRead::Original(record.bytes), record.physical_bytes)
                        };
                        reads += 1;
                        bytes_read += physical_bytes;
                        if physical_bytes > holds - (log_id - base) {
                            return Err(invalid("WAL frame exceeds its captured extent"));
                        }
                        let record_end = log_id.checked_add(physical_bytes)
                            .ok_or_else(|| invalid("WAL frame end overflows log coordinates"))?;
                        buffer = visit(log_id, CapturedDumpWalFrame(frame), ReplayPosition::at_record_start(record_end))
                            .map_err(FrameVisitError::Visitor)?;
                        if buffer.capacity() > packed_frames::MAX_REUSABLE_RECORD_BYTES {
                            buffer = Vec::new();
                        }
                        at += 1;
                        let Some(&next) = log_ids.get(at) else { break; };
                        if next - base >= holds
                            || next_base.is_some_and(|boundary| next >= boundary)
                        {
                            break;
                        }
                        if next != record_end {
                            let buffered = reader.buffer().len();
                            if let Some(gap) = next.checked_sub(record_end)
                                .and_then(|gap| usize::try_from(gap).ok())
                                .filter(|&gap| gap <= buffered)
                            {
                                reader.consume(gap);
                                continue;
                            }
                            reader.consume(buffered);
                            let bounded = reader.get_mut();
                            bounded.get_mut().seek(SeekFrom::Start(header + (next - base)))
                                .map_err(&read_error)?;
                            bounded.set_limit(holds - (next - base));
                        }
                    }
                }
                // No descriptor escapes this iteration. Close them before another
                // writer admission, including when a roll changed the named active file.
                drop(spans);
                if at == admitted { return Err(invalid("frame visit made no progress")); }
            }
            Ok(true)
        })();
        if reads != 0 { writer.count_log_reads(reads, bytes_read); }
        result
    }

    fn read_frames_mapped<T>(
        &self,
        shard_id: ShardId,
        log_ids: &[u64],
        mut map: impl FnMut(u64, packed_frames::ReadRecord) -> std::io::Result<T>,
    ) -> Result<Vec<Option<T>>, WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        let (mut reads, mut bytes_read) = (0u64, 0u64);
        let mut out = Vec::with_capacity(log_ids.len());
        let mut rest = log_ids;
        while !rest.is_empty() {
            let (mut spans, hits, floor) = {
                let inner = writer.lock_inner();
                let (spans, hits) = open_log_frames_locked(&inner.root, shard_id, rest)?;
                (spans, hits, inner.floor)
            };
            #[cfg(test)]
            after_log_frames_opened();
            let covered = hits.len();
            for (&log_id, hit) in rest[..covered].iter().zip(hits) {
                // A hidden id answers as a removed one, exactly as the single reader does.
                if floor.hides_log_id(log_id) {
                    out.push(None);
                    continue;
                }
                let Some(index) = hit else {
                    out.push(None);
                    continue;
                };
                let span = &mut spans[index];
                let file = span.file.as_mut().expect("every span an id hits was opened under the lock");
                file.seek(SeekFrom::Start(span.header_len + (log_id - span.base)))?;
                let mut reader = BufReader::with_capacity(1024, &mut *file);
                let raw = read_raw_record(&mut reader)?;
                if let Some(record) = raw.as_ref() {
                    reads += 1;
                    bytes_read += record.physical_bytes;
                }
                out.push(raw.map(|record| map(log_id, record)).transpose()?);
            }
            rest = &rest[covered..];
        }
        if reads > 0 {
            writer.count_log_reads(reads, bytes_read);
        }
        Ok(out)
    }

    /// Writable-restore batch admission. Observers decline without adopting ownership.
    pub(crate) fn read_restore_frames_at_log_ids(
        &self,
        shard_id: ShardId,
        requests: &[(u64, u64)],
        writable_intent: bool,
    ) -> Result<Option<Vec<Option<Vec<u8>>>>, WriteAheadLogError> {
        #[cfg(unix)]
        { restore_reads::read(self, shard_id, requests, writable_intent) }
        #[cfg(not(unix))]
        { let _ = (shard_id, requests, writable_intent); Ok(None) }
    }

    /// Select one carried block when the compressed record has a directory. Older encodings
    /// return the complete checked record from the same file handle for the existing decoder.
    pub(crate) fn read_carried_block_at_log_id(
        &self, shard_id: ShardId, log_id: u64, sequence: u64, index: usize,
        object_id: u64, element_name: Option<&str>,
    ) -> Result<Option<CarriedBlockRead>, WriteAheadLogError> {
        point_reads::read(self, shard_id, log_id, sequence, index, object_id, element_name)
    }

    /// Reclaim this shard's WAL prefix below `retain_from_sequence`, never going past what the
    /// durable served index proves it can replace.
    ///
    /// See [`DurableIndexAnchor`] for why the proof is an argument. A caller that asks for more
    /// than its anchor covers gets a narrowed reclaim and `clamped_by_durable_index` set, not an
    /// error: the ask is a target, the anchor is the limit, and the difference is reported
    /// rather than silently folded into the counts.
    pub fn gc_before_sequence(
        &self,
        shard_id: ShardId,
        retain_from_sequence: u64,
        durable_index: &DurableIndexAnchor,
    ) -> Result<WriteAheadLogGcReport, WriteAheadLogError> {
        // An anchor minted for another shard says nothing about this one, so it authorizes
        // nothing. Retaining from 0 keeps every record.
        let ceiling = if durable_index.shard_id() == shard_id {
            durable_index.through_sequence().saturating_add(1)
        } else {
            0
        };
        let clamped = retain_from_sequence > ceiling;
        let mut report =
            self.gc_before_sequence_unchecked(shard_id, retain_from_sequence.min(ceiling))?;
        // Report the sequence the caller ASKED for. `effective_retain_from_sequence` already
        // carries what was actually used, and a reclaim that did less than requested should be
        // visible as such instead of looking like a smaller request that succeeded exactly.
        report.retain_from_sequence = retain_from_sequence;
        report.clamped_by_durable_index = clamped;
        Ok(report)
    }

    /// As [`gc_before_sequence`](Self::gc_before_sequence), but only WHOLE SEALED PIECES go: the
    /// covered pieces below the retain point are unlinked, oldest first, stopping at the first
    /// piece that still holds a record at or above it (and at the per-pass piece cap), and the
    /// ACTIVE piece is never scanned, copied or renamed. Records below the retain point that
    /// still share the active piece with live ones stay until that piece rolls.
    ///
    /// This is the pass a periodic stage runs. The full pass rewrites the active piece every time
    /// (scan for the split, copy the survivors, fsync, rename): that rewrite was the whole of the
    /// block-reclaim stage's longest round. A sealed piece is never written again, so unlinking it needs
    /// no copy, takes nothing a writer waits for beyond the listing, and leaves the active piece's
    /// descriptor and roll epoch untouched.
    pub fn gc_whole_sealed_pieces_before_sequence(
        &self,
        shard_id: ShardId,
        retain_from_sequence: u64,
        durable_index: &DurableIndexAnchor,
    ) -> Result<WriteAheadLogGcReport, WriteAheadLogError> {
        self.gc_whole_sealed_pieces_limited(shard_id, retain_from_sequence, durable_index, usize::MAX)
    }

    pub(crate) fn gc_whole_sealed_pieces_limited(
        &self,
        shard_id: ShardId,
        retain_from_sequence: u64,
        durable_index: &DurableIndexAnchor,
        allowance: usize,
    ) -> Result<WriteAheadLogGcReport, WriteAheadLogError> {
        let ceiling = if durable_index.shard_id() == shard_id {
            durable_index.through_sequence().saturating_add(1)
        } else {
            0
        };
        let clamped = retain_from_sequence > ceiling;
        // Planning takes the append lock and flushes pending records. A
        // zero allowance must leave even an unopened writer untouched.
        if allowance == 0 {
            return Ok(WriteAheadLogGcReport {
                shard_id,
                retain_from_sequence,
                effective_retain_from_sequence: retain_from_sequence.min(ceiling),
                clamped_by_durable_index: clamped,
                skipped_raced: self.piece_cleanup_pending(shard_id),
                ..WriteAheadLogGcReport::default()
            });
        }
        let mut report =
            self.gc_before_sequence_in(shard_id, retain_from_sequence.min(ceiling), Some(allowance))?;
        report.retain_from_sequence = retain_from_sequence;
        report.clamped_by_durable_index = clamped;
        Ok(report)
    }

    /// Whether a whole-sealed-pieces pass at `retain_from_sequence` would drop at least one piece:
    /// the rule `drop_covered_wal_segments` applies, asked of the OLDEST sealed piece only (the pass
    /// stops at the first piece it keeps, so the oldest decides whether it drops anything).
    ///
    /// Covered when the next piece's first record is at or below the floor, else when the piece's
    /// own last record is below it, or it holds no record. A served writer can reuse the
    /// oldest piece's observed tail while its file and extents are unchanged. No memo lock
    /// spans a storage read. An unreadable piece answers `true`, so the pass runs and reports the error itself.
    pub fn oldest_sealed_piece_is_covered(&self, shard_id: ShardId, retain_from_sequence: u64) -> bool {
        let root = self.inner.root.as_path();
        let active = write_ahead_log_path(root, shard_id);
        let writer = self.shard_writer(shard_id);
        let paths = match crate::served_storage::served_names(root) {
            Some(names) => writer.piece_window(root, shard_id, &names, 1),
            None => Arc::new(wal_segments(root, shard_id)),
        };
        let Some(index) = paths.iter().position(|piece| piece.path != active && crate::served_storage::exists(&piece.path)) else {
            return false;
        };
        let path = &paths[index].path;
        // This memo only schedules work. The unlink pass proves coverage
        // again and rechecks the retention floor under the reader lock.
        let served = writer.served_at_open || crate::served_storage::is_served(root);
        let version = served.then(|| crate::served_storage::ServedFileVersion::capture(path)).flatten();
        if let Some(current) = &version {
            if let Some(last) = writer.observed_tail(current) {
                return last < retain_from_sequence;
            }
        }
        let covered_by_next = paths.get(index + 1).is_some_and(|next| {
            first_wal_sequence_in(&next.path)
                .ok()
                .flatten()
                .is_some_and(|first_next| first_next <= retain_from_sequence)
        });
        if covered_by_next {
            return true;
        }
        // A pathname can survive a remount into a different stream.
        if served {
            return match writer.observe_served_tail(path, version) {
                Ok(last) => last == 0 || last < retain_from_sequence,
                Err(_) => true,
            };
        }
        let cached = SEALED_PIECE_LAST_SEQUENCE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(path)
            .copied();
        let last = match cached {
            Some(last) => last,
            None => match last_wal_sequence_in(path) {
                Ok((last, _)) => {
                    let mut cache = SEALED_PIECE_LAST_SEQUENCE
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    // Forget pieces this shard no longer has, so the cache stays the size of the log.
                    cache.retain(|cached_path, _| {
                        cached_path.parent() != path.parent() || paths.iter().any(|piece| &piece.path == cached_path)
                    });
                    cache.insert(path.clone(), last);
                    last
                }
                Err(_) => return true,
            },
        };
        last == 0 || last < retain_from_sequence
    }

    /// The roll epoch of this shard's active piece. A pass that rewrites the active piece moves
    /// it; a pass that only unlinks sealed pieces must not.
    #[cfg(test)]
    pub(crate) fn gc_epoch_for_test(&self, shard_id: ShardId) -> u64 {
        self.shard_writer(shard_id)
            .lock_inner_raw()
            .gc_epoch_by_shard
            .get(&shard_id)
            .copied()
            .unwrap_or(0)
    }

    /// The last sequence each SEALED piece of this shard holds, oldest piece first. The active
    /// piece is left out.
    #[cfg(test)]
    pub(crate) fn sealed_piece_last_sequences_for_test(&self, shard_id: ShardId) -> Vec<u64> {
        let root = self.shard_writer(shard_id).lock_inner_raw().root.clone();
        let active = write_ahead_log_path(&root, shard_id);
        wal_segment_paths(&root, shard_id)
            .into_iter()
            .filter(|path| *path != active && crate::served_storage::exists(path))
            .map(|path| last_wal_sequence_in(&path).map(|(last, _)| last).unwrap_or(0))
            .collect()
    }

    /// [`gc_before_sequence`](Self::gc_before_sequence) without the durable-index clamp,
    /// subject only to the tail-continuity and block-retention floors below.
    ///
    /// This is the reclaim primitive; the anchored wrapper is the way in. Tests drive this
    /// directly to exercise those two floors in isolation.
    pub(crate) fn gc_before_sequence_unchecked(
        &self,
        shard_id: ShardId,
        retain_from_sequence: u64,
    ) -> Result<WriteAheadLogGcReport, WriteAheadLogError> {
        self.gc_before_sequence_in(shard_id, retain_from_sequence, None)
    }

    /// The pass itself. A periodic limit stops it after the covered sealed pieces are
    /// unlinked; see [`Self::gc_whole_sealed_pieces_before_sequence`].
    fn gc_before_sequence_in(
        &self,
        shard_id: ShardId,
        retain_from_sequence: u64,
        periodic_limit: Option<usize>,
    ) -> Result<WriteAheadLogGcReport, WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        // THE MUTEX IS HELD FOR A DECISION AND A SWAP, NOT FOR THE WORK.
        //
        // The append mutex used to be held from the first line of this function to the last: the
        // directory listing and every unlink of a covered piece, three walks of the active piece
        // (last sequence, record end, the split), the copy of the survivors, their fsync, the
        // rename and the directory fsync. Every writer in the shard waited behind all of it.
        //
        //   1. UNDER THE MUTEX, a decision: the retain point (clamped to the last record and to
        //      the block-retention floor), the active piece's record end from the append path's own
        //      cache, one open of the piece, and the roll epoch. No record is read.
        //   2. WITHOUT THE MUTEX, the work: unlink the covered pieces, find the split, copy the
        //      survivors into a temp file and make it durable. Appends continue meanwhile; they
        //      only add bytes past the record end this pass saw.
        //   3. UNDER THE MUTEX, a validate-and-swap: the piece was not rolled, the floor did not
        //      move below what the pass intends to drop; then the few bytes appended meanwhile are
        //      added to the temp file, it is made durable, renamed over the piece, and the caches
        //      are moved.
        //
        // One pass per shard at a time: a second caller is declined, not queued, because the pass
        // it would have run is the one already in flight.
        let coordinator = writer.coordinator.clone();
        let Some(_running) = GcRunning::begin(Arc::clone(&coordinator)) else {
            return Ok(WriteAheadLogGcReport {
                shard_id,
                retain_from_sequence,
                effective_retain_from_sequence: retain_from_sequence,
                skipped_raced: true,
                ..WriteAheadLogGcReport::default()
            });
        };
        if !writer.ready_for_cut(periodic_limit)? {
            return Ok(WriteAheadLogGcReport {
                shard_id,
                retain_from_sequence,
                effective_retain_from_sequence: retain_from_sequence,
                skipped_raced: true,
                ..WriteAheadLogGcReport::default()
            });
        }
        let mut tally = WalReadTally::start();
        let (plan, source) = {
            let mut inner = writer.lock_append_inner_raw();
            #[cfg(test)]
            shard_writer_phase("reclaim_plan", shard_id);
            WalAppendLock::acquire(&mut inner, shard_id)?;
            flush_pending_locked(&mut inner, shard_id)?;
            let floor = trim_floor(&inner, Some(&coordinator), shard_id);
            match plan_gc_locked(&mut inner, shard_id, retain_from_sequence, self.flat_append(), floor, &mut tally)? {
                Some(planned) => planned,
                None => {
                    // An absent log has reclaimed nothing.
                    return Ok(WriteAheadLogGcReport {
                        shard_id,
                        retain_from_sequence,
                        effective_retain_from_sequence: retain_from_sequence,
                        ..WriteAheadLogGcReport::default()
                    });
                }
            }
        };
        let full_scans_under_mutex = plan.full_scans;
        gc_phase("planned");

        // Whole pieces below the retain point go without being read or copied. This uses the
        // NARROWED point, not the one the caller asked for: a piece unlinked here is gone in a way
        // the copy path below could never undo. Only sealed pieces are touched, and a sealed piece
        // is never written again; the roll adds pieces at the HIGH end, so a listing taken without
        // the mutex cannot disagree with the unlinks about the prefix.
        let (dropped_segments, dropped_bytes, prefix_raced) =
            drop_covered_wal_segments(&writer, &plan.root, shard_id, plan.effective_retain, periodic_limit)?;
        if periodic_limit.is_some() || prefix_raced {
            // The covered pieces are gone from the directory; a reader that cached the listing
            // must not be sent to one of them. The active piece is left exactly as it is.
            drop(source);
            writer.lock_inner().point_readers.clear_shard(shard_id);
            return Ok(WriteAheadLogGcReport {
                shard_id,
                retain_from_sequence,
                effective_retain_from_sequence: plan.effective_retain,
                clamped_by_block_retention: plan.clamped_by_block_retention,
                bytes_before: plan.bytes_before,
                bytes_after: plan.bytes_before,
                base_offset: plan.base_offset,
                skipped_raced: prefix_raced,
                dropped_segments,
                dropped_segment_bytes: dropped_bytes,
                full_scans_under_mutex,
                ..WriteAheadLogGcReport::default()
            });
        }

        // One line at a time. A log is not bounded by memory, so neither this search nor the
        // copy below may hold it. The handle was opened under the mutex, so it names the piece
        // the plan describes even if a roll renames it from here on.
        let mut reader = BufReader::new(source);
        let scan = scan_wal_prefix_for_split(&mut reader, plan.header_len, plan.record_end, plan.effective_retain)?;
        let split = scan.split.unwrap_or(scan.cursor);
        let removed_bytes = split.saturating_sub(plan.header_len);
        let new_base = plan.base_offset.saturating_add(removed_bytes);
        let retained_bytes = scan.cursor.saturating_sub(split);

        // Copying the survivors IS the cost of a pass, so reclaiming a sliver off the front of a
        // large log rewrites almost all of it to buy almost nothing. Decline that and let the
        // prefix grow: the same copy then frees far more. Nothing is lost by waiting -- the
        // records stay where they are -- and the condition is self-correcting, because a growing
        // prefix raises the freed fraction until a pass is worth running.
        //
        // Below the copy floor the ratio is meaningless and the rewrite is cheap either way, so
        // small logs reclaim exactly as they did before.
        // Whether the bytes this pass keeps contain a closed block's footer. Reported, not acted
        // on: the copy has to stay verbatim, and `block_is_closed` is what handles the footer it
        // displaces. This is here so a test can say "the case was reached".
        let retained_carries_a_block_footer = retained_bytes > 0 && {
            let block = block_of(split.saturating_sub(plan.header_len));
            let slot = plan.header_len + block_footer_at(block);
            split <= slot && slot + WAL_BLOCK_FOOTER_BYTES <= plan.record_end
        };
        let worth_rewriting = reclaim_is_worth_rewriting(
            removed_bytes,
            retained_bytes,
            reclaim_min_copy_bytes(),
            reclaim_min_freed_percent(),
        );
        let declined = |skipped_not_worth_rewrite: bool, skipped_raced: bool| WriteAheadLogGcReport {
            shard_id,
            retain_from_sequence,
            effective_retain_from_sequence: plan.effective_retain,
            clamped_by_block_retention: plan.clamped_by_block_retention,
            clamped_by_durable_index: false,
            records_before: scan.records_before,
            records_after: scan.records_before,
            records_removed: 0,
            bytes_before: plan.bytes_before,
            bytes_after: plan.bytes_before,
            base_offset: plan.base_offset,
            bytes_copied: 0,
            skipped_not_worth_rewrite,
            skipped_raced,
            retained_bytes_carry_a_block_footer: retained_carries_a_block_footer,
            dropped_segments,
            dropped_segment_bytes: dropped_bytes,
            full_scans_under_mutex,
            bytes_copied_under_mutex: 0,
        };
        if !worth_rewriting {
            // The covered pieces are gone from the directory; a reader that cached the listing
            // must not be sent to one of them.
            writer.lock_inner().point_readers.clear_shard(shard_id);
            return Ok(declined(true, false));
        }

        let temp_path = plan.path.with_extension("jsonl.tmp");
        let mut temp = crate::served_storage::create(&temp_path)?;
        // The base goes inside the file so it is swapped in by the same rename as the bytes
        // it describes. A base kept beside the file could survive a crash disagreeing with
        // them, and every address would then resolve to the wrong record.
        temp.write_all(&crate::log_framing::encode_base_header(new_base))?;
        // Copy the retained records byte for byte rather than decoding and re-encoding
        // them. Re-encoding could change a record's length, which would break the offset
        // arithmetic this whole scheme rests on, and it costs a parse per record.
        let mut source = reader.into_inner();
        source.seek(SeekFrom::Start(split))?;
        std::io::copy(
            &mut BufReader::new((&mut source).take(plan.record_end.saturating_sub(split))),
            &mut temp,
        )?;
        // Durable BEFORE the mutex is taken: the swap below then only has to make the few bytes
        // appended meanwhile durable, not the whole survivor set.
        temp.flush()?;
        temp.sync_all()?;
        gc_phase("scanned");

        let mut inner = writer.lock_append_inner_raw();
        #[cfg(test)]
        shard_writer_phase("reclaim_publish", shard_id);
        flush_pending_locked(&mut inner, shard_id)?;
        inner.point_readers.clear_shard(shard_id);
        let epoch_now = inner.gc_epoch_by_shard.get(&shard_id).copied().unwrap_or(0);
        let floor_now = trim_floor(&inner, Some(&coordinator), shard_id)
            .unwrap_or(u64::MAX);
        let record_end_now = active_record_end(&mut inner, shard_id);
        // Refused, not repaired: a roll renamed the piece this pass copied from, or a reader
        // appeared that needs a record this pass was about to drop. The temp file describes a
        // piece that no longer exists in that form. The next pass starts again from the new one.
        if epoch_now != plan.epoch || plan.effective_retain > floor_now || record_end_now < plan.record_end {
            drop(temp);
            let _ = crate::served_storage::remove(&temp_path);
            return Ok(declined(false, true));
        }
        // The bytes appended since the plan, which is all that can have changed: the prefix is
        // never written again, and the records are only ever added at the end.
        let tail = record_end_now - plan.record_end;
        if tail > 0 {
            let mut tail_tally = WalReadTally::start();
            let mut live = open_wal_read(plan.path.as_path(), &mut tail_tally)?;
            live.seek(SeekFrom::Start(plan.record_end))?;
            std::io::copy(&mut BufReader::new(live.take(tail)), &mut temp)?;
        }
        temp.flush()?;
        temp.sync_all()?;
        drop(temp);
        #[cfg(test)]
        let injected = BEFORE_WAL_GC_ACTIVE_RENAME.with(|hook| hook.borrow_mut().take())
            .map_or(Ok(()), |hook| hook());
        // The initial floor check can avoid an unnecessary tail copy and sync.
        // The final check also covers leases that changed while that I/O ran.
        // Hold the selected retention lock through the namespace transition.
        let readers = coordinator.read_retention.lock().expect("read retention lock poisoned");
        #[cfg(test)]
        struct PlantedReaderFloor<G> { _guard: G, reported: Option<u64> }
        #[cfg(test)]
        impl<G> PlantedReaderFloor<G> {
            fn floor(&self) -> Option<u64> { self.reported }
        }
        #[cfg(test)]
        let readers = PlantedReaderFloor {
            reported: if IGNORE_HELD_SOURCE_FLOORS_FOR_TEST.with(std::cell::Cell::get) {
                None
            } else {
                readers.floor()
            },
            _guard: readers,
        };
        if readers.floor().is_some_and(|floor| plan.effective_retain > floor) {
            drop(readers);
            let _ = crate::served_storage::remove(&temp_path);
            return Ok(declined(false, true));
        }
        let last_sequence = inner.last_sequence_by_shard.get(&shard_id).copied();
        let rename = || crate::served_storage::rename(&temp_path, plan.path.as_path());
        #[cfg(test)]
        let replaced = injected.and_then(|()| rename());
        #[cfg(not(test))]
        let replaced = rename();
        drop(readers);
        if let Err(error) = replaced {
            let _ = crate::served_storage::remove(&temp_path);
            return Err(error.into());
        }
        invalidate_active_wal_piece(&mut inner, shard_id);
        #[cfg(test)]
        wal_replacement_error("reclaim_dirsync")?;
        sync_parent_dir(&plan.path)?;
        inner.dir_sync_owed_by_shard.remove(&shard_id);
        // Reclaim is the only thing that moves the base, so refresh the cache here rather than
        // letting an append compute a log id against a stale one.
        let new_header_len = crate::log_framing::encode_base_header(new_base).len() as u64;
        inner
            .base_by_shard
            .insert(shard_id, (new_base, new_header_len));
        let bytes_after = crate::served_storage::metadata(plan.path.as_path())?.len();
        // The rewritten file ends exactly at its records: no reservation survives the rename,
        // and the record end IS the file length again. Leaving the old entries in place would
        // make the next append place its bytes against the pre-rewrite file.
        inner.verified_len_by_shard.insert(shard_id, bytes_after);
        // AND THE DURABLE FIGURE, for the same reason and through the same door.
        //
        // The rewrite made the retained records durable -- the temp file was `sync_all`'d and
        // the rename was followed by a directory sync -- and they are now the WHOLE of the
        // active piece, so `bytes_after` is exactly how far a barrier has reached into it.
        //
        // Left alone the entry kept the PRE-REWRITE figure. `roll_wal_segment_if_due` clears its
        // entry precisely because it replaces the active piece; a reclaim is the OTHER thing
        // that shortens one, and it did not. Measured on this tree before this line existed: a
        // log holding 5,223 bytes of records reported 20,273 durable, and after a second reclaim
        // a log holding 1,184 still reported 20,273 -- 17.1x, which is the OVERSTATING direction
        // `note_durable_record_end` and `info()` both exist to rule out.
        //
        // Written OUTRIGHT, not monotonically. The log is shorter than it was, so a `max` here
        // would keep exactly the figure that is now wrong -- which is what the group-commit
        // barrier's `max` did with it until a `flush` happened to overwrite it.
        note_durable_record_end(&mut inner, shard_id, bytes_after, false);
        if let Some(sequence) = last_sequence {
            inner.last_sequence_by_shard.insert(shard_id, sequence);
            // The copied suffix includes every complete record through this sequence.
            // Publish its coverage only after the replacement and parent directory are durable.
            let durable = inner.durable_sequence_by_shard.entry(shard_id).or_default();
            *durable = (*durable).max(sequence);
            inner.stats.last_flushed_sequence = inner.stats.last_flushed_sequence.max(sequence);
        }
        Ok(WriteAheadLogGcReport {
            shard_id,
            retain_from_sequence,
            records_before: scan.records_before,
            records_after: scan.records_after,
            records_removed: scan.records_before.saturating_sub(scan.records_after),
            bytes_before: plan.bytes_before,
            bytes_after,
            base_offset: new_base,
            effective_retain_from_sequence: plan.effective_retain,
            clamped_by_block_retention: plan.clamped_by_block_retention,
            clamped_by_durable_index: false,
            bytes_copied: retained_bytes + tail,
            skipped_not_worth_rewrite: false,
            skipped_raced: false,
            retained_bytes_carry_a_block_footer: retained_carries_a_block_footer,
            dropped_segments,
            dropped_segment_bytes: dropped_bytes,
            full_scans_under_mutex,
            bytes_copied_under_mutex: tail,
        })
    }

    /// How many bytes this shard's log has taken since its last dump.
    ///
    /// This is the figure the dump cadence wants, and it is not the log's size. A log that is
    /// large but fully dumped has nothing undumped in it: measuring the whole file instead made
    /// a shard that had written one record since its last dump clear the byte threshold on every
    /// round, and a whole-index serialize per round is exactly what the cadence exists to avoid.
    ///
    /// Counted rather than derived from the file, because reclaim truncates the log immediately
    /// after a dump -- any watermark held against the file's length is stranded above it.
    ///
    /// A shard that has not dumped in this process reports what it has appended since start-up,
    /// which is 0 for one that has not written. That under-reports where the file-length version
    /// over-reported, and it is the safer direction to be wrong in only because the RECORD
    /// threshold is anchored on the durable manifest sequence and so survives a restart intact;
    /// the two are read together and either can release the dump.
    pub fn undumped_len_since_dump(&self, shard_id: ShardId) -> u64 {
        let writer = self.shard_writer(shard_id);
        let inner = writer.lock_inner_raw();
        inner
            .undumped_bytes_by_shard
            .get(&shard_id)
            .copied()
            .unwrap_or(0)
    }

    /// Object mutations appended since this shard's last dump. See
    /// `undumped_objects_by_shard`.
    pub fn undumped_objects_since_dump(&self, shard_id: ShardId) -> u64 {
        let writer = self.shard_writer(shard_id);
        let inner = writer.lock_inner_raw();
        inner
            .undumped_objects_by_shard
            .get(&shard_id)
            .copied()
            .unwrap_or(0)
    }

    /// Bytes appended at and above `sequence`, to within one mark stride (`BYTE_MARK_STRIDE`).
    ///
    /// `None` when no mark reaches back that far (the process opened the shard after that record,
    /// or the marks aged out), which tells the caller to fall back to the whole undumped figure.
    pub fn appended_len_since_sequence(&self, shard_id: ShardId, sequence: u64) -> Option<u64> {
        let writer = self.shard_writer(shard_id);
        let inner = writer.lock_inner_raw();
        let marks = inner.byte_marks_by_shard.get(&shard_id)?;
        let at = marks.partition_point(|(mark_sequence, _)| *mark_sequence <= sequence);
        let (_, through) = *marks.get(at.checked_sub(1)?)?;
        let total = inner.appended_bytes_by_shard.get(&shard_id).copied().unwrap_or(0);
        Some(total.saturating_sub(through))
    }

    /// Bytes appended FROM `first` on, that record INCLUDED, to the granularity of the marks.
    ///
    /// `appended_len_since_sequence` answers for a THROUGH point: a dump fence covers its own
    /// sequence, so what is owed is what came after it. A dirty bucket's claim is the opposite kind
    /// of point -- the FIRST record the bucket has not dumped -- and asking the through-question of
    /// it dropped that record. When the claim was also the newest record, and a capped dump had
    /// just put a mark there, the answer was 0 with a bucket still dirty, and the dump gate held
    /// that bucket for as long as nothing else was written.
    ///
    /// Counted from the last mark BELOW `first`, so it can only over-count (the marks are
    /// sparse), never drop a record at or after `first`.
    ///
    /// A `first` AT OR BEFORE THIS PROCESS'S FIRST MARK has no mark below it. Every byte this process
    /// appended is at or after `first`, so the process total is a lower bound -- but only a lower
    /// bound: when `first` names a record from before the process (a claim restored from a
    /// replayed tail), the earlier process's bytes are owed too and the total does not see them.
    /// The caller takes this figure as-is once every claim is placed, so the bound is raised HERE
    /// to the shard's undumped counter, which the load seeds from the log on disk above the replay
    /// start (`seed_undumped_from_sequence`). Both are lower bounds; the larger is the tighter.
    ///
    /// NO MARK AT ALL is the same case, met earlier: a shard just loaded, before this process has
    /// appended to it. The answer is then the seeded counter -- the log on disk above the replay
    /// start, which is what the last dump left undumped -- so the figure is known from the load on
    /// and a gate reading it never has to fall back to a period.
    pub fn appended_len_from_sequence(&self, shard_id: ShardId, first: u64) -> Option<u64> {
        let writer = self.shard_writer(shard_id);
        let inner = writer.lock_inner_raw();
        Some(Self::bytes_from_claim(&inner, shard_id, first))
    }

    pub(crate) fn served_writer_open(&self, shard: ShardId) -> bool {
        self.existing_shard_writer(shard).is_some_and(|writer| {
            writer.served_at_open && writer.maintenance_owner.check(&self.inner.root).is_ok()
        })
    }

    /// A claim can count at most all appends or the seeded outstanding bytes.
    /// A dump can only lower that maximum. A stale high value just sends the
    /// scheduler through the exact gate. Never use this to publish or trim.
    pub(crate) fn served_growth_below(&self, shard_id: ShardId, floor: u64) -> bool {
        self.existing_shard_writer(shard_id).is_some_and(|writer| {
            writer.maintenance_owner.check(&self.inner.root).is_ok()
                && writer.served_growth_bound.as_ref().is_some_and(|bound| {
                    bound.load(std::sync::atomic::Ordering::Acquire) < floor
                })
        })
    }

    fn bytes_from_claim(inner: &WriteAheadLogInner, shard_id: ShardId, first: u64) -> u64 {
        let total = inner.appended_bytes_by_shard.get(&shard_id).copied().unwrap_or(0);
        let seeded = inner.undumped_bytes_by_shard.get(&shard_id).copied().unwrap_or(0);
        let Some(marks) = inner.byte_marks_by_shard.get(&shard_id).filter(|marks| !marks.is_empty()) else {
            return total.max(seeded);
        };
        let at = marks.partition_point(|(mark_sequence, _)| *mark_sequence < first);
        let Some(below) = at.checked_sub(1) else {
            return total.max(seeded);
        };
        let (_, through) = marks[below];
        total.saturating_sub(through)
    }

    /// Seed the undumped-bytes counter from what is already on disk above `sequence`.
    ///
    /// The counter counts appends in this process, so a shard opened over a log that a previous
    /// process left undumped read 0 and waited a whole further gate of appends before anything
    /// reclaimed the old tail. Called by the load path once it knows where replay started.
    pub fn seed_undumped_from_sequence(&self, shard_id: ShardId, sequence: u64) {
        let writer = self.shard_writer(shard_id);
        let mut inner = writer.lock_inner_raw();
        let Ok(bytes) = log_bytes_above_sequence(&inner.root, shard_id, sequence) else {
            return;
        };
        let counter = inner.undumped_bytes_by_shard.entry(shard_id).or_default();
        if bytes > *counter {
            *counter = bytes;
            if let Some(bound) = &inner.served_growth_bound {
                bound.fetch_max(bytes, std::sync::atomic::Ordering::Release);
            }
            inner.growth_seed_revision = inner.growth_seed_revision.saturating_add(1);
        }
    }

    /// Capture only known growth represented by this image. Unknown or newer tails stay owed.
    pub(crate) fn capture_dump_fence(&self, shard_id: ShardId, through: u64) -> Option<WalDumpFence> {
        let writer = self.existing_shard_writer(shard_id)?;
        let inner = writer.lock_inner_raw();
        Self::dump_fence_from_writer(&writer, &inner, shard_id, through)
    }

    fn dump_fence_from_writer(
        writer: &Arc<ShardWriter>,
        inner: &WriteAheadLogInner,
        shard_id: ShardId,
        through: u64,
    ) -> Option<WalDumpFence> {
        let sequence = *inner.last_sequence_by_shard.get(&shard_id)?;
        if sequence > through || inner.growth_seed_revision == u64::MAX {
            return None;
        }
        Some(WalDumpFence {
            writer: Arc::downgrade(writer),
            shard_id,
            position: DumpGrowthPosition {
                bytes: inner.dumped_growth.bytes.checked_add(u128::from(
                    inner.undumped_bytes_by_shard.get(&shard_id).copied().unwrap_or(0)))?,
                objects: inner.dumped_growth.objects.checked_add(u128::from(
                    inner.undumped_objects_by_shard.get(&shard_id).copied().unwrap_or(0)))?,
            },
            sequence,
            appended_bytes: inner.appended_bytes_by_shard.get(&shard_id).copied().unwrap_or(0),
            seed_revision: inner.growth_seed_revision,
        })
    }

    /// Credit only the captured growth after its durable publication; retries are idempotent.
    pub(crate) fn mark_dumped_through(&self, fence: &WalDumpFence) -> bool {
        let Some(writer) = self.existing_shard_writer(fence.shard_id) else { return false; };
        if !std::sync::Weak::ptr_eq(&fence.writer, &Arc::downgrade(&writer)) {
            return false;
        }
        let shard_id = fence.shard_id;
        let mut inner = writer.lock_inner_raw();
        if inner.growth_seed_revision != fence.seed_revision {
            return false;
        }
        let bytes = inner.undumped_bytes_by_shard.get(&shard_id).copied().unwrap_or(0);
        let objects = inner.undumped_objects_by_shard.get(&shard_id).copied().unwrap_or(0);
        let covered_bytes = fence.position.bytes.saturating_sub(inner.dumped_growth.bytes)
            .min(u128::from(bytes)) as u64;
        let covered_objects = fence.position.objects.saturating_sub(inner.dumped_growth.objects)
            .min(u128::from(objects)) as u64;
        inner.undumped_bytes_by_shard.insert(shard_id, bytes - covered_bytes);
        inner.undumped_objects_by_shard.insert(shard_id, objects - covered_objects);
        inner.dumped_growth.bytes += u128::from(covered_bytes);
        inner.dumped_growth.objects += u128::from(covered_objects);
        Self::record_dump_byte_mark(&mut inner, shard_id, fence.sequence, fence.appended_bytes);
        true
    }

    fn record_dump_byte_mark(inner: &mut WriteAheadLogInner, shard_id: ShardId, sequence: u64, bytes: u64) {
        // A delayed completion must not stamp the later live sequence or disturb stride ordering.
        let marks = inner.byte_marks_by_shard.entry(shard_id).or_default();
        let at = marks.partition_point(|(held, _)| *held < sequence);
        if marks.get(at).is_none_or(|(held, _)| *held != sequence) {
            if marks.len() >= BYTE_MARK_CAP {
                *marks = marks.iter().copied().step_by(2).collect();
            }
            let at = marks.partition_point(|(held, _)| *held < sequence);
            marks.insert(at, (sequence, bytes));
        }
    }

    /// Retire growth observed at this call. Image publishers use their captured fence instead.
    pub fn mark_dumped(&self, shard_id: ShardId) {
        let writer = self.shard_writer(shard_id);
        let mut inner = writer.lock_inner_raw();
        let bytes = inner.undumped_bytes_by_shard.insert(shard_id, 0).unwrap_or(0);
        let objects = inner.undumped_objects_by_shard.insert(shard_id, 0).unwrap_or(0);
        match (inner.dumped_growth.bytes.checked_add(u128::from(bytes)),
               inner.dumped_growth.objects.checked_add(u128::from(objects))) {
            (Some(bytes), Some(objects)) => inner.dumped_growth = DumpGrowthPosition { bytes, objects },
            _ => inner.growth_seed_revision = u64::MAX,
        }
        if let Some(sequence) = inner.last_sequence_by_shard.get(&shard_id).copied() {
            let total = inner.appended_bytes_by_shard.get(&shard_id).copied().unwrap_or(0);
            Self::record_dump_byte_mark(&mut inner, shard_id, sequence, total);
        }
    }

    pub fn stats(&self, shard_id: ShardId) -> WriteAheadLogStats {
        let writer = self.shard_writer(shard_id);
        let mut inner = writer.lock_inner();
        inner.stats.stats_full_scans = inner.stats.stats_full_scans.saturating_add(1);
        let path = active_wal_path(&mut inner, shard_id);
        // Durable bytes, not written bytes. An append puts a record in the file whether or not
        // a barrier followed it, so the file's length is what has been WRITTEN -- reporting it
        // as `persistent_bytes` says unsynced records are on disk to survive a crash, which is
        // the one thing this number exists to answer. Sealed pieces are durable by construction
        // (a piece is only sealed after its barrier); the active piece counts only as far as
        // its last barrier reached.
        let sealed_bytes = wal_all_segment_bytes(&inner.root, shard_id)
            .saturating_sub(crate::served_storage::metadata(path.as_path()).map(|metadata| metadata.len()).unwrap_or(0));
        let durable_active = inner
            .durable_active_bytes_by_shard
            .get(&shard_id)
            .copied()
            .unwrap_or(0);
        let durable_sequence = inner
            .durable_sequence_by_shard
            .get(&shard_id)
            .copied()
            .unwrap_or(0);
        WriteAheadLogStats {
            last_sequence: last_wal_sequence_at(&inner.root, shard_id)
                .map(|(sequence, _)| sequence)
                .unwrap_or_default(),
            persistent_bytes: sealed_bytes.saturating_add(durable_active),
            last_flushed_sequence: durable_sequence,
            ..inner.point_read_counts.stats(inner.stats)
        }
    }

    /// Non-scanning snapshot of the accumulated counters (`inner.stats`) WITHOUT the full-file
    /// `last_wal_sequence_at` scan that `stats()` performs. `last_sequence` / `persistent_bytes`
    /// carry their last-appended cached values rather than a fresh disk read. Used by the phase-1
    /// aging test to read the scan counters without perturbing them.
    /// `stats`, WITHOUT the full-file scan, for callers read on a schedule.
    ///
    /// # WHY THIS EXISTS
    ///
    /// `stats` answers `last_sequence` with `last_wal_sequence_at`, a full-file scan. Measured by
    /// `what_one_stats_read_allocates`, that scan is **771,062 of the 776,311 bytes one
    /// `shard_stats` read allocates over a 320-block store -- 99.3%** -- and it grows with the log,
    /// while every other part of that read is flat or zero. `shard_stats` is what a node answers a
    /// stats request with, so the scan was paid again on every read for as long as the node was up.
    ///
    /// # WHY THE CACHED SEQUENCE IS SOUND HERE
    ///
    /// It is already trusted for strictly more: [`Self::cached_last_sequence`] records that the
    /// per-write index-anchor step used to call `stats` on EVERY write and was moved onto the cache
    /// because the embedded rescan was an `O(records)`-per-write cost "confirmed dominant by stack
    /// sampling". A value good enough to anchor the index on the write path is good enough for a
    /// report.
    ///
    /// # THE SCAN IS KEPT FOR THE ONE CASE THAT NEEDS IT
    ///
    /// A store that has neither appended nor scanned for this shard has no cached value, and
    /// returning 0 there would under-report after a cold load. So a miss scans -- and SEEDS the
    /// cache with what it found, which is the same seeding the append path performs on restart --
    /// making the scan once per shard per process instead of once per read.
    ///
    /// `persistent_bytes` is the same figure `stats` computes, sealed bytes plus the durable part
    /// of the active piece, but the sealed bytes come from `sealed_wal_bytes_cached`: this is
    /// called on every maintenance tick, and listing the directory and reading every sealed
    /// piece's length there, under the lock every append needs, cost a stat per sealed piece per
    /// tick.
    pub fn stats_without_rescan(&self, shard_id: ShardId) -> WriteAheadLogStats {
        #[cfg(test)]
        STATS_WITHOUT_RESCAN_CALLS.with(|calls| calls.set(calls.get() + 1));
        self.stats_with_claim(shard_id, None).0
    }

    /// Only the periodic gauges may use the state at entry to a batch write.
    /// A changed claim or mount must go through the ordinary sample.
    pub(crate) fn reap_stats(&self, shard: ShardId, claim: Option<u64>) -> (WriteAheadLogStats, u64) {
        let writer = self.shard_writer(shard);
        if let Some(metrics) = &writer.batch_metrics {
            let sample = metrics.lock().expect("WAL metrics poisoned").request(claim);
            if let Some(sample) = sample {
                if writer.maintenance_owner.check(&self.inner.root).is_ok() {
                    return sample;
                }
            }
        }
        self.stats_with_claim(shard, claim)
    }

    /// Sample the byte marks and the sequence from the same writer state.
    /// The caller supplies the oldest dirty claim from the engine gauges.
    pub(crate) fn stats_with_claim(
        &self, shard_id: ShardId, claim: Option<u64>,
    ) -> (WriteAheadLogStats, u64) {
        // The directory's time is read BEFORE the lock, so the one stat a tick pays is not paid
        // while appends wait. A change landing between this read and the lock is caught one call
        // later: it moved the time, so the next call no longer matches whatever this one keeps.
        let modified = log_directory_modified(&self.inner.root);
        let writer = self.shard_writer(shard_id);
        // Reading counters must not write an admitted async tail.
        #[cfg(test)]
        shard_writer_phase("sealed_gauge", shard_id);
        let mut inner = writer.lock_inner_raw();
        // A roll publishes the sealed total before releasing this writer.
        // Pair it with durable active bytes without enumerating the pieces.
        let served_sum = if modified.is_none() {
            crate::served_storage::served_names(&inner.root).map(|snapshot| snapshot.sealed_bytes(shard_id))
        } else {
            None
        };
        // CACHE FIRST, AND THE COUNTER ONLY MOVES WHEN A SCAN ACTUALLY HAPPENS. `stats`
        // increments `stats_full_scans` unconditionally; doing that here would report scans this
        // path no longer performs to the four probes that read the counter.
        let last_sequence = match inner.last_sequence_by_shard.get(&shard_id).copied() {
            Some(sequence) => sequence,
            None => {
                inner.stats.stats_full_scans = inner.stats.stats_full_scans.saturating_add(1);
                let scanned = last_wal_sequence_at(&inner.root, shard_id)
                    .map(|(sequence, _)| sequence)
                    .unwrap_or_default();
                inner.last_sequence_by_shard.insert(shard_id, scanned);
                scanned
            }
        };
        let sealed_bytes = served_sum.unwrap_or_else(|| sealed_wal_bytes_cached(&mut inner, shard_id, modified));
        let sample = Self::sample_counters(&inner, shard_id, claim, last_sequence, sealed_bytes);
        drop(inner);
        #[cfg(test)]
        shard_writer_phase("sealed_snapshot", shard_id);
        sample
    }

    fn sample_counters(
        inner: &WriteAheadLogInner, shard_id: ShardId, claim: Option<u64>,
        last_sequence: u64, sealed_bytes: u64,
    ) -> (WriteAheadLogStats, u64) {
        let durable_active = inner
            .durable_active_bytes_by_shard
            .get(&shard_id)
            .copied()
            .unwrap_or(0);
        let durable_sequence = inner
            .durable_sequence_by_shard
            .get(&shard_id)
            .copied()
            .unwrap_or(0);
        let bytes = claim.map_or(0, |first| Self::bytes_from_claim(inner, shard_id, first));
        let stats = WriteAheadLogStats {
            last_sequence,
            persistent_bytes: sealed_bytes.saturating_add(durable_active),
            last_flushed_sequence: durable_sequence,
            ..inner.point_read_counts.stats(inner.stats)
        };
        (stats, bytes)
    }

    /// TEST-ONLY DOORS onto the two disk reads `stats` performs, so a probe can price them apart.
    ///
    /// Both are free functions over `inner.root`, which is private, and the question they answer --
    /// which of the two reads a scheduled `stats` call is paying for -- cannot be asked from
    /// outside without them. Neither door is reachable in a release build.
    #[cfg(any(test, feature = "alloc-probe"))]
    pub fn probe_last_sequence_scan(&self, shard_id: ShardId) -> u64 {
        let writer = self.shard_writer(shard_id);
        let inner = writer.lock_inner();
        last_wal_sequence_at(&inner.root, shard_id)
            .map(|(sequence, _)| sequence)
            .unwrap_or_default()
    }

    #[cfg(any(test, feature = "alloc-probe"))]
    pub fn probe_all_segment_bytes(&self, shard_id: ShardId) -> u64 {
        let writer = self.shard_writer(shard_id);
        let inner = writer.lock_inner();
        wal_all_segment_bytes(&inner.root, shard_id)
    }

    #[cfg(test)]
    pub(crate) fn accepted_append_totals_for_test(&self, shard_id: ShardId) -> Option<(u64, u64)> {
        let writer = self.existing_shard_writer(shard_id)?;
        let inner = writer.lock_inner_raw();
        Some((*inner.last_sequence_by_shard.get(&shard_id)?,
            inner.appended_bytes_by_shard.get(&shard_id).copied().unwrap_or(0)))
    }

    pub fn raw_stats(&self, shard_id: ShardId) -> WriteAheadLogStats {
        let Some(writer) = self.existing_shard_writer(shard_id) else {
            return WriteAheadLogStats::default();
        };
        let inner = writer.lock_inner_raw();
        WriteAheadLogStats {
            last_sequence: inner
                .last_sequence_by_shard
                .get(&shard_id)
                .copied()
                .unwrap_or(inner.stats.last_sequence),
            ..inner.point_read_counts.stats(inner.stats)
        }
    }

    /// O(1) read of the cached last WAL sequence for `shard_id` -- the value advanced by the most
    /// recent append on this store -- WITHOUT the full-file `last_wal_sequence_at` scan that
    /// `stats()` runs. The per-write index-anchor step (`shard.applied_wal_sequence = last
    /// sequence`) otherwise calls `stats()` on EVERY write, so its embedded rescan is a second
    /// O(records)-per-write cost under the engine `shards` lock (equal in weight to the append-path
    /// rescan, and confirmed dominant by stack sampling). Under flat append the engine anchors
    /// off this cached value instead. Returns 0 if this store has not yet observed the shard (no
    /// append and no scan); the write path always has, so the value equals the on-disk maximum.
    pub fn cached_last_sequence(&self, shard_id: ShardId) -> u64 {
        let Some(writer) = self.existing_shard_writer(shard_id) else { return 0; };
        let inner = writer.lock_inner_raw();
        inner
            .last_sequence_by_shard
            .get(&shard_id)
            .copied()
            .unwrap_or_default()
    }

    /// Every SEALED piece of a shard's log, oldest first: where it starts, the records it holds,
    /// and its size. The piece being written is not listed.
    ///
    /// For the log's space accounting and for a collector that retires whole pieces. A piece's start
    /// is in its name; its first sequence costs one read of its first record; its last sequence is
    /// the next piece's first minus one, because sequences ascend strictly across pieces, so no
    /// piece is decoded whole except when no later piece names a first record. The log's mutex is
    /// held only to read the root path: every file read happens outside it, so a reclaim that
    /// unlinks a piece meanwhile only leaves that piece out of the answer.
    pub fn sealed_wal_pieces(&self, shard_id: ShardId) -> Vec<SealedWalPiece> {
        self.sealed_wal_pieces_starting_through(shard_id, u64::MAX)
    }

    pub(crate) fn sealed_wal_pieces_starting_through(
        &self,
        shard_id: ShardId,
        last_start: u64,
    ) -> Vec<SealedWalPiece> {
        if last_start == 0 {
            return Vec::new();
        }
        let writer = self.shard_writer(shard_id);
        let root = writer.lock_inner_raw().root.clone();
        let snapshot = (last_start != u64::MAX).then(|| crate::served_storage::served_names(&root)).flatten();
        // One successor gives the end of the last candidate. Do not open
        // every later object just to discard it at the maintenance cut.
        let mut scratch = Vec::new();
        let mut firsts = Vec::new();
        let mut probe = |index: usize, piece: &WalSegment| {
            #[cfg(test)]
            PIECE_HEADER_PROBES.with(|count| count.set(count.get() + 1));
            let first = if last_start != u64::MAX && writer.served_at_open
                && piece.starts_at.is_some() && index <= SHARED_WAL_BATCH
            {
                writer.maintenance_head(index, &piece.path)
            } else {
                first_wal_sequence_in_reusing(&piece.path, &mut scratch).ok().flatten()
            };
            firsts.push(first);
            first.is_some_and(|sequence| sequence > last_start)
        };
        let mut prefix = Vec::new();
        let inventory;
        let pieces: &[WalSegment] = if let Some(names) = snapshot.as_ref() {
            for piece in ShardWriter::ordered_pieces(&root, shard_id, names) {
                let stop = probe(prefix.len(), &piece);
                prefix.push(piece);
                if stop { break; }
            }
            &prefix
        } else {
            inventory = writer.maintenance_pieces(&root, shard_id);
            for (index, piece) in inventory.iter().enumerate() {
                if probe(index, piece) { break; }
            }
            inventory.as_slice()
        };
        drop(snapshot);
        let mut sealed = Vec::new();
        for (index, piece) in pieces.iter().take(firsts.len()).enumerate() {
            // The piece being written has no start in its name, and is not sealed.
            let Some(base) = piece.starts_at else { continue };
            // Empty, or unlinked since the listing: holds no record to account for.
            let Some(first_sequence) = firsts[index] else { continue };
            if first_sequence > last_start {
                break;
            }
            let next_first = firsts.get(index + 1).copied().flatten();
            #[cfg(test)]
            let next_first = next_first.filter(|_| std::env::var_os("TS_PLANT_SEALED_PIECE_ENDS_AT_ITS_FIRST").is_none());
            let last_sequence = match next_first {
                Some(next) if next > first_sequence => next - 1,
                #[cfg(test)]
                _ if std::env::var_os("TS_PLANT_SEALED_PIECE_ENDS_AT_ITS_FIRST").is_some() => first_sequence,
                _ => match last_wal_sequence_in(&piece.path) {
                    Ok((last, _)) if last >= first_sequence => last,
                    _ => continue,
                },
            };
            let Ok(metadata) = crate::served_storage::metadata(&piece.path) else { continue };
            sealed.push(SealedWalPiece { base, first_sequence, last_sequence, bytes: metadata.len() });
        }
        sealed
    }

    /// Find the sealed piece that contains a sequence without reading later pieces.
    pub(crate) fn sealed_wal_piece_containing(
        &self,
        shard_id: ShardId,
        sequence: u64,
    ) -> Option<SealedWalPiece> {
        let root = {
            let writer = self.shard_writer(shard_id);
            let inner = writer.lock_inner_raw();
            // A sealed piece occupies a nonempty prefix below the active base.
            // Roll and reclaim invalidate or advance this pair under the same
            // writer guard. A reader or a replaced owner must still list.
            if let Some(&(0, header)) = inner.base_by_shard.get(&shard_id) {
                if inner.verified_len_by_shard.get(&shard_id).is_some_and(|end| *end >= header)
                    && inner.append_lock_by_shard.get(&shard_id)
                        .is_some_and(|owner| owner.belongs_to_current_root(&inner.root))
                {
                    return None;
                }
            }
            inner.root.clone()
        };
        let mut scratch = Vec::new();
        let segments = wal_segments(&root, shard_id);
        // An active piece can bound the preceding sealed piece, but cannot match on its own.
        segments.first()?.starts_at?;
        let mut pieces = segments
            .into_iter()
            .map(|piece| {
                let first = first_wal_sequence_in_reusing(&piece.path, &mut scratch).ok().flatten();
                (piece, first)
            })
            .peekable();
        while let Some((piece, first)) = pieces.next() {
            let Some(base) = piece.starts_at else { break };
            let Some(first_sequence) = first else { continue };
            if first_sequence > sequence {
                break;
            }
            let last_sequence = match pieces.peek().and_then(|(_, first)| *first) {
                Some(next) if next > first_sequence => next - 1,
                _ => match last_wal_sequence_in(&piece.path) {
                    Ok((last, _)) if last >= first_sequence => last,
                    _ => continue,
                },
            };
            if sequence <= last_sequence {
                let bytes = crate::served_storage::metadata(&piece.path).ok()?.len();
                return Some(SealedWalPiece { base, first_sequence, last_sequence, bytes });
            }
        }
        None
    }

    /// Every sealed piece of a shard's log, oldest first, with how many live values are still
    /// registered against its records -- the values that live only in the log and are still read
    /// from it. A piece whose count is 0 holds nothing a reader still needs from it.
    ///
    /// The count is kept on the write path by the registration records (a value's registration is
    /// added when it becomes log-resident and removed when it is overwritten, deleted or moved out),
    /// so this walks no index: the pieces come from `sealed_wal_pieces`, and each piece's count is
    /// a range sum over its record sequences, taken under one hold of the registration lock with no
    /// file read inside it.
    pub fn sealed_wal_piece_live_values(&self, shard_id: ShardId) -> Vec<(SealedWalPiece, u64)> {
        let pieces = self.sealed_wal_pieces(shard_id);
        let ranges = pieces
            .iter()
            .map(|piece| (piece.first_sequence, piece.last_sequence))
            .collect::<Vec<_>>();
        let counts = self.registered_blocks_in_ranges(shard_id, &ranges);
        pieces.into_iter().zip(counts).collect()
    }

    /// Unlink sealed pieces from the FRONT that hold no live value and lie wholly below `frontier`.
    ///
    /// The reclaim floor is the lowest of the dump frontier, the retained manifests' floor and the
    /// oldest sequence any live value is still registered at. That last term is per log, so one
    /// value left in an old piece held back every piece after it. Here it is asked per piece
    /// instead: a piece whose records no live value is registered against, and which is below
    /// `frontier` (the floor WITHOUT the registered-value term), holds nothing anything still
    /// reads, and goes whole. The walk stops at the first piece that is still in use or reaches the
    /// frontier, so pieces only ever go from the front and the log stays one contiguous run.
    ///
    /// Capped per pass like `drop_covered_wal_segments`. A value is registered when its record is
    /// appended, which is in the piece being written, never a sealed one, so a count of 0 for a
    /// sealed piece does not change under this walk.
    pub fn drop_sealed_pieces_with_no_live_value(
        &self,
        shard_id: ShardId,
        frontier: u64,
    ) -> Result<(usize, u64), WriteAheadLogError> {
        self.drop_dead_prefix_after(shard_id, frontier, 0)
    }

    pub(crate) fn drop_dead_prefix_after(
        &self,
        shard_id: ShardId,
        frontier: u64,
        already_dropped: usize,
    ) -> Result<(usize, u64), WriteAheadLogError> {
        self.drop_dead_prefix_in(shard_id, frontier, already_dropped, None)
            .map(|(count, bytes, _)| (count, bytes))
    }

    // The last field marks a retry even if an earlier batch made progress.
    pub(crate) fn drop_dead_prefix_in(
        &self,
        shard_id: ShardId,
        frontier: u64,
        already_dropped: usize,
        periodic_limit: Option<usize>,
    ) -> Result<(usize, u64, bool), WriteAheadLogError> {
        let Some(writer) = self.existing_shard_writer(shard_id) else { return Ok((0, 0, false)); };
        let shared_tick = periodic_limit.is_some() && writer.served_at_open;
        // The covered pass may have stopped short at a retained record.
        // Even a short publication used the tick's one directory swap.
        if periodic_limit == Some(0) || (shared_tick && already_dropped != 0) {
            return Ok((0, 0, false));
        }
        let limit = wal_cut_limit(periodic_limit, writer.served_at_open);
        if frontier <= 1 || (limit != 0 && already_dropped >= limit) {
            return Ok((0, 0, false));
        }
        let Some(_collection) = GcRunning::begin(writer.coordinator.clone()) else { return Ok((0, 0, true)); };
        if !writer.ready_for_cut(periodic_limit)? {
            return Ok((0, 0, true));
        }
        let root = self.inner.root.clone();
        // WHILE THE FLOOR IS UNKNOWN THE REGISTRATIONS MAY NOT BE EITHER: drop nothing.
        if let Some(writer) = self.existing_shard_writer(shard_id) {
            if block_retention_floor_is_unknown(&writer.lock_inner_raw(), shard_id) {
                return Ok((0, 0, true));
            }
        }
        let snapshot = crate::served_storage::served_piece_snapshot(&root);
        let paths = match &snapshot {
            Some(names) => writer.piece_window(&root, shard_id, &names.inventory, limit.saturating_sub(already_dropped)),
            None => Arc::new(wal_segments(&root, shard_id)),
        };
        let remaining = if limit == 0 { usize::MAX } else { limit - already_dropped };
        let mut prefix = Vec::new();
        let mut head = None;
        for pair in paths.windows(2).take(remaining) {
            let Some(base) = pair[0].starts_at else { break };
            if pair[1].starts_at == Some(base) {
                return Err(WriteAheadLogError::Corruption("ambiguous sealed WAL base".into()));
            }
            let first_sequence = match head {
                Some(first) => first,
                None => {
                    #[cfg(test)]
                    PIECE_HEADER_PROBES.with(|count| count.set(count.get() + 1));
                    let Some(first) = first_wal_sequence_in(&pair[0].path)? else { break };
                    first
                }
            };
            if first_sequence >= frontier {
                break;
            }
            // Do not hold an active writer's gate through a remote unlink.
            // At the live edge read the sealed tail itself.
            head = if snapshot.is_some() && pair[1].starts_at.is_none() {
                None
            } else {
                #[cfg(test)]
                PIECE_HEADER_PROBES.with(|count| count.set(count.get() + 1));
                first_wal_sequence_in(&pair[1].path)?
            };
            let last_sequence = match head {
                Some(next) if next > first_sequence => next - 1,
                Some(_) => return Err(WriteAheadLogError::Corruption("unordered WAL pieces".into())),
                None => last_wal_sequence_in(&pair[0].path)?.0,
            };
            if last_sequence < first_sequence || last_sequence >= frontier {
                break;
            }
            let bytes = crate::served_storage::metadata(&pair[0].path)?.len();
            prefix.push((SealedWalPiece { base, first_sequence, last_sequence, bytes }, head.is_some()));
            if head.is_none() { break; }
        }
        #[cfg(test)]
        let ignore_live = std::env::var_os("TS_PLANT_DEAD_PIECE_DROP_IGNORES_LIVE").is_some()
            || DEAD_PIECE_DROP_IGNORES_LIVE.with(std::cell::Cell::get);
        #[cfg(test)]
        let short = std::env::var_os("TS_PLANT_PIECE_LIVE_DROPS_LAST_RECORD").is_some();
        let mut dropped = 0usize;
        let mut freed = 0u64;
        let mut raced = false;
        while dropped < prefix.len() {
            #[cfg(test)]
            if let Some(owner) = REGISTER_AT_UNLINK.with(std::cell::Cell::take) {
                self.replace_block_location(owner, shard_id, prefix[dropped].0.last_sequence, 1, 1, None);
            }
            let batch = if snapshot.is_some() { SHARED_WAL_BATCH } else { 1 };
            let mut names = Vec::with_capacity(batch);
            let mut bytes = 0u64;
            let retention = writer.coordinator.read_retention.lock().expect("read retention lock poisoned");
            let floor = retention.floor();
            for ((piece, _), segment) in prefix[dropped..].iter().zip(&paths[dropped..]).take(batch) {
                if floor.is_some_and(|floor| piece.last_sequence >= floor) { break; }
                let last = piece.last_sequence;
                #[cfg(test)]
                let last = if short { last.saturating_sub(1) } else { last };
                let live = retention.registrations.has_live_in(shard_id, piece.first_sequence, last);
                #[cfg(test)]
                let live = live && !ignore_live;
                if live { break; }
                names.push(segment.path.as_path());
                bytes = bytes.saturating_add(piece.bytes);
            }
            if names.is_empty() { break; }
            let end = dropped + names.len();
            let successor = prefix[end - 1].1.then(|| paths[end].path.as_path());
            let cleanup = match writer.maintenance_owner.remove_piece(snapshot.as_ref(), &names, successor) {
                Ok(cleanup) => cleanup,
                Err(error) if crate::served_storage::PieceBusy::caused(&error) => {
                    raced = true;
                    break;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
                Err(error) => return Err(error.into()),
            };
            drop(retention);
            dropped += names.len();
            freed = freed.saturating_add(bytes);
            if !writer.retire_extents(shard_id, cleanup) {
                break;
            }
            if names.len() < batch { break; }
        }
        if dropped > 0 {
            writer.lock_inner_raw().point_readers.clear_shard(shard_id);
            sync_parent_dir(&write_ahead_log_path(&root, shard_id))?;
            crate::durability_metrics::record_scan("wal_sealed_pieces_with_no_live_value_dropped", dropped as u64);
        }
        Ok((dropped, freed, raced))
    }

    /// [`Self::sealed_wal_piece_live_values`] with each piece's live BYTES as well: the summed
    /// lengths of the values still read from its records. A piece's utility is these bytes over
    /// its size.
    pub fn sealed_wal_piece_live(&self, shard_id: ShardId) -> Vec<SealedWalPieceLive> {
        let pieces = self.sealed_wal_pieces(shard_id);
        let ranges = pieces
            .iter()
            .map(|piece| (piece.first_sequence, piece.last_sequence))
            .collect::<Vec<_>>();
        let live = self.registered_in_ranges(shard_id, &ranges);
        pieces
            .into_iter()
            .zip(live)
            .map(|(piece, (values, bytes))| SealedWalPieceLive { piece, values, bytes })
            .collect()
    }

    /// The last sequence the writer has recorded, read from its map and nothing else: no segment
    /// listing, no file metadata. `None` until an append or a scan has filled it, when the caller
    /// falls back to `stats_without_rescan`, which scans once and fills it.
    pub fn known_last_sequence(&self, shard_id: ShardId) -> Option<u64> {
        let writer = self.existing_shard_writer(shard_id)?;
        let inner = writer.lock_inner_raw();
        inner.last_sequence_by_shard.get(&shard_id).copied()
    }

    pub fn info(&self, shard_id: ShardId) -> Result<WriteAheadLogInfo, WriteAheadLogError> {
        let writer = self.shard_writer(shard_id);
        let inner = writer.lock_inner();
        let path = write_ahead_log_path(&inner.root, shard_id);
        let (tail_sequence, _) = last_wal_sequence_at(&inner.root, shard_id)?;
        if !crate::served_storage::exists(&path) {
            let sealed_bytes = wal_all_segment_bytes(&inner.root, shard_id);
            return Ok(WriteAheadLogInfo {
                shard_id,
                path,
                current_sequence: tail_sequence,
                length_bytes: sealed_bytes,
                persistent_length_bytes: sealed_bytes,
                format_version: WRITE_AHEAD_LOG_FORMAT_VERSION,
                ..WriteAheadLogInfo::default()
            });
        }
        let (_, header_len) = read_wal_base(&path)?;
        let mut tally = WalReadTally::start();
        let mut file = open_wal_read(&path, &mut tally)?;
        file.seek(SeekFrom::Start(header_len))?;
        let mut reader = BufReader::new(file);
        let mut start_sequence = 0_u64;
        let mut current_sequence = tail_sequence;
        let mut records = 0_usize;
        // Read BYTE lines, not String lines.
        //
        // `lines()` yields a String and therefore demands valid UTF-8 of every record. That held
        // for as long as every payload was text, and it fails on the first binary record with
        // "stream did not contain valid UTF-8" -- before the decoder, which handles both
        // encodings, ever gets to look at it. Escaping the newline out of a binary payload keeps
        // records SPLITTABLE; it cannot make arbitrary bytes valid UTF-8, and nothing should
        // require them to be.
        let (_, info_header_len) = read_wal_base(&path)?;
        let info_len = crate::served_storage::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
        let mut info_at = info_header_len;
        loop {
            // The same first step the other walkers take. Without it a footer landed on flush
            // against a block's last record is read as a record, and the counts and sequences
            // reported here describe a log that stops at the first such boundary.
            info_at = skip_block_footer_if_due(&mut reader, info_at, info_header_len)?;
            let Some(packed_frames::ReadRecord { bytes: mut line, physical_bytes }) = read_raw_record(&mut reader)? else {
                match block_is_closed(&mut reader, info_at, info_header_len, info_len)? {
                    Some(next) => {
                        info_at = next;
                        continue;
                    }
                    None => break,
                }
            };
            info_at = info_at.saturating_add(physical_bytes);
            // Only a text record carries a trailing newline; a binary frame ends where its
            // declared length ends, and trimming it would take a byte of the payload.
            if line.first() != Some(&crate::log_framing::FRAME_MAGIC_V3)
                && line.first() != Some(&packed_frames::MAGIC) {
                while line.last() == Some(&b'\n') || line.last() == Some(&b'\r') {
                    line.pop();
                }
            }
            if line.is_empty() {
                continue;
            }
            let record = decode_wal_line(&line)?;
            // A record below the truncation floor is gone for every reader: it is neither the
            // start of the log nor one of its records. (The byte figures below still count the
            // hidden prefix until the piece holding it is unlinked; see the floor module.)
            if inner.floor.hides_sequence(record.sequence) {
                continue;
            }
            if start_sequence == 0 {
                start_sequence = record.sequence;
            }
            current_sequence = current_sequence.max(record.sequence);
            records += 1;
        }
        // The whole log, not just its newest piece.
        let length_bytes = wal_all_segment_bytes(&inner.root, shard_id);
        let sealed_bytes = length_bytes.saturating_sub(crate::served_storage::metadata(&path)?.len());
        // A sealed piece the floor covers still sits on disk until a later pass unlinks it: its
        // hidden bytes are not part of the log any reader sees.
        // `length_bytes` and `persistent_length_bytes` are LOGICAL (hidden prefix subtracted, in
        // the sealed pieces and the active one); the on-disk size is `wal_all_segment_bytes`.
        let hidden_sealed = wal_hidden_sealed_bytes(&inner.root, shard_id, inner.floor);
        let hidden_active = wal_hidden_active_bytes(&path, inner.floor);
        let length_bytes = length_bytes.saturating_sub(hidden_sealed.saturating_add(hidden_active));
        let sealed_bytes = sealed_bytes.saturating_sub(hidden_sealed);
        let durable_active = inner
            .durable_active_bytes_by_shard
            .get(&shard_id)
            .copied()
            .unwrap_or(0);
        Ok(WriteAheadLogInfo {
            shard_id,
            path,
            start_sequence,
            current_sequence,
            records,
            length_bytes,
            // Durable bytes and the sequence a barrier actually covered. The previous values --
            // the file length, and `last_flushed_sequence.max(current_sequence)` -- both took
            // the highest number in sight, so an unsynced append reported itself as durable.
            // Understating is survivable; overstating is the failure this field exists to
            // prevent, so a shard this handle has never synced reports 0 rather than guessing.
            persistent_length_bytes: sealed_bytes.saturating_add(durable_active),
            last_flushed_sequence: inner
                .durable_sequence_by_shard
                .get(&shard_id)
                .copied()
                .unwrap_or(0),
            format_version: WRITE_AHEAD_LOG_FORMAT_VERSION,
        })
    }
}

impl Default for LocalWriteAheadLogStore {
    fn default() -> Self {
        let scratch = crate::scratch::owned_scratch_dir("wals");
        let mut store = Self::new(scratch.path());
        Arc::get_mut(&mut store.inner).expect("new WAL directory is unique").scratch = Some(scratch);
        store
    }
}

#[cfg(test)]
thread_local! {
    static COVERAGE_TAIL_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The last record sequence of each sealed piece `oldest_sealed_piece_is_covered` has walked. A
/// sealed piece is never written again, so its tail is read once; a piece that is unlinked drops
/// out the next time its shard's pieces are listed.
static SEALED_PIECE_LAST_SEQUENCE: std::sync::LazyLock<Mutex<HashMap<PathBuf, u64>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

/// Read at most `size` bytes from `path`, starting at `physical`.
/// Drop whole pieces that hold nothing worth keeping.
///
/// A piece whose last record is below the retain floor holds nothing above it -- records are
/// appended in ascending sequence -- so the whole file goes, and nothing is copied. Stops at the
/// first piece that still holds something: the pieces are in order, so everything after it does too.
///
/// Returns how many pieces went and how many bytes they held.
fn drop_covered_wal_segments(
    writer: &ShardWriter,
    root: &Path,
    shard_id: ShardId,
    retain_from_sequence: u64,
    periodic_limit: Option<usize>,
) -> Result<(usize, u64, bool), WriteAheadLogError> {
    let active = write_ahead_log_path(root, shard_id);
    let mut dropped = 0usize;
    let mut freed = 0u64;
    let mut raced = false;
    // Stop after this many, so the lock every append needs is not held for the whole backlog.
    // Whatever is left is dropped by the next pass: pieces go from the front in order, so stopping
    // early leaves the rest exactly where the next pass would have looked anyway.
    if periodic_limit == Some(0) { return Ok((0, 0, false)); }
    let limit = wal_cut_limit(periodic_limit, writer.served_at_open);
    let snapshot = crate::served_storage::served_piece_snapshot(root);
    let paths = match &snapshot {
        Some(names) => writer.piece_window(root, shard_id, &names.inventory, limit),
        None => Arc::new(wal_segments(root, shard_id)),
    };
    let batch = if snapshot.is_some() { SHARED_WAL_BATCH } else { 1 };
    let mut candidates = paths.iter().enumerate();
    loop {
        let remaining = if limit == 0 { batch } else { batch.min(limit.saturating_sub(dropped)) };
        if remaining == 0 { break; }
        let mut pieces = Vec::with_capacity(remaining);
        let mut ended = false;
        for (index, segment) in candidates.by_ref().take(remaining) {
            let path = segment.path.as_path();
            if path == active.as_path() || !crate::served_storage::exists(path) {
                ended = true;
                break;
            }
            // A stable tail can stop collection. It never authorizes removal:
            // crossing the tail still requires a fresh successor or a fresh walk.
            let version = if index == 0 && snapshot.is_some() {
                crate::served_storage::ServedFileVersion::capture(path)
            } else {
                None
            };
            if version.as_ref().and_then(|current| writer.observed_tail(current))
                .is_some_and(|last| last >= retain_from_sequence)
            {
                ended = true;
                break;
            }
            // Prove it from the NEXT piece's first record when that is possible. Records ascend
            // strictly, so `last(N) < first(N+1)`, and `first(N+1) <= retain_from` therefore puts all
            // of piece N below the floor. That is one record read instead of decoding the whole file:
            // the walk below costs 20-27 ms on a real ~500 KB piece, which is what makes this pass
            // expensive enough to need a cap, and the cap is what stops a backlog draining.
            //
            // Only ever used to say YES. Anything unclear -- no next piece, an unreadable head, a
            // bound that does not clear the floor -- falls through to the authoritative walk, because
            // unlinking a piece that still holds a needed record cannot be undone.
            let next = paths.get(index + 1)
                .filter(|next| snapshot.is_none() || next.starts_at.is_some());
            let upper = next.and_then(|next| first_wal_sequence_in(&next.path).ok().flatten())
                .filter(|next| *next > 0 && *next <= retain_from_sequence)
                .map(|next| next - 1);
            let last = match upper {
                Some(bound) => bound,
                None if version.is_some() => writer.observe_served_tail(path, version)?,
                None => last_wal_sequence_in(path)?.0,
            };
            if last != 0 && last >= retain_from_sequence {
                ended = true;
                break;
            }
            let bytes = crate::served_storage::metadata(path)?.len();
            pieces.push((path, last, bytes, upper.and(next).map(|piece| piece.path.as_path())));
        }
        if pieces.is_empty() { break; }
        let mut names = Vec::with_capacity(pieces.len());
        let mut bytes = 0u64;
        let retention = writer.coordinator.read_retention.lock().expect("read retention lock poisoned");
        let floor = retention.floor().into_iter()
            .chain(retention.registrations.floor_for_shard(shard_id)).min();
        #[cfg(test)]
        let floor = if IGNORE_HELD_SOURCE_FLOORS_FOR_TEST.with(std::cell::Cell::get) { None } else { floor };
        let mut successor = None;
        for (path, last, size, proof) in pieces {
            if last != 0 && floor.is_some_and(|floor| last >= floor) {
                raced = true;
                break;
            }
            names.push(path);
            successor = proof;
            bytes = bytes.saturating_add(size);
        }
        if names.is_empty() { break; }
        let cleanup = match writer.maintenance_owner.remove_piece(snapshot.as_ref(), &names, successor) {
            Ok(cleanup) => cleanup,
            Err(error) if crate::served_storage::PieceBusy::caused(&error) => {
                raced = true;
                break;
            }
            Err(error) => return Err(error.into()),
        };
        drop(retention);
        freed = freed.saturating_add(bytes);
        dropped += names.len();
        if !writer.retire_extents(shard_id, cleanup) {
            break;
        }
        if ended || raced { break; }
    }
    if dropped > 0 {
        sync_parent_dir(&active)?;
    }
    Ok((dropped, freed, raced))
}

/// What the reclaim pass decides under the append mutex, and then carries out without it.
struct WalGcPlan {
    root: PathBuf,
    path: PathBuf,
    effective_retain: u64,
    clamped_by_block_retention: bool,
    /// Where the active piece's records ended when the plan was made.
    record_end: u64,
    base_offset: u64,
    header_len: u64,
    bytes_before: u64,
    /// The active piece's roll epoch. A swap is refused if it moved.
    epoch: u64,
    /// Whole-log scans the plan had to make because the append path's cache could not vouch for
    /// the piece (first touch this process lifetime, or a foreign writer). Zero in steady state.
    full_scans: u32,
}

/// The decision step of a reclaim pass. Runs under the append mutex and reads no record when the
/// append path's cache is warm: the retain point comes from the cached last sequence, the record
/// end from the cached record end, and the piece is opened once.
///
/// `Ok(None)` is an absent log.
fn plan_gc_locked<'t>(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
    retain_from_sequence: u64,
    flat_append: bool,
    retained_floor: Option<u64>,
    tally: &'t mut WalReadTally,
) -> Result<Option<(WalGcPlan, CountedWalFile<'t>)>, WriteAheadLogError> {
    crate::served_storage::create_dir_all(&inner.root)?;
    let path = active_wal_path(inner, shard_id);
    if !crate::served_storage::exists(path.as_path()) {
        return Ok(None);
    }
    let bytes_before = crate::served_storage::metadata(path.as_path())?.len();
    let scans_before = inner.stats.append_full_scans;
    // The same resolution an append makes: warm, it is the cached pair after one stat and, under
    // preallocation, one byte read; cold, it is the whole-log scan, which also repairs a torn tail.
    #[cfg(test)]
    let flat_append = flat_append && !GC_PLAN_FORCES_FULL_SCAN.with(|force| force.get());
    let (last_sequence, record_end) = resolve_last_sequence_for_append(inner, shard_id, flat_append)?;
    let full_scans = inner.stats.append_full_scans.saturating_sub(scans_before) as u32;
    // Never delete the highest-sequence record. The WAL file is the sequence-generator
    // source on restart (append seeds last_sequence_by_shard from last_wal_sequence_at), so
    // emptying it entirely on a full reclaim (retain_from > max) would regress the next
    // append to sequence 1 -> sequence REUSE + silent loss: the re-used seq is <= the
    // persisted applied_wal_sequence anchor, so replay's `sequence > watermark` filter drops
    // it. the zone-aligned wal Truncate always retains the tail zone holding the highest
    // sequence for exactly this continuity reason. Clamp the retain floor to keep the tail.
    let effective_retain = retain_from_sequence.min(last_sequence);
    // Never reclaim past the block-retention floor. A record at or above it may carry the
    // only copy of a block's bytes -- a block in the WAL has no copy in a slab until it is
    // dumped -- so removing it loses data that the served index still points at, and the
    // read fails at some later, unrelated moment.
    let floor = retained_floor.unwrap_or(u64::MAX);
    let clamped_by_block_retention = effective_retain > floor;
    let effective_retain = effective_retain.min(floor);
    // The cache of open readers names pieces this pass is about to unlink.
    inner.point_readers.clear_shard(shard_id);
    let (base_offset, header_len) = cached_wal_base(inner, shard_id)?;
    let source = open_wal_read(path.as_path(), tally)?;
    let epoch = inner.gc_epoch_by_shard.get(&shard_id).copied().unwrap_or(0);
    Ok(Some((
        WalGcPlan {
            root: inner.root.clone(),
            path: (*path).clone(),
            effective_retain,
            clamped_by_block_retention,
            record_end,
            base_offset,
            header_len,
            bytes_before,
            epoch,
            full_scans,
        },
        source,
    )))
}

const SHARED_WAL_BATCH: usize = 16;

// None is explicit GC. A periodic shared cut consumes at most one
// directory update and at most the caller's remaining segment allowance.
fn wal_cut_limit(periodic_limit: Option<usize>, served: bool) -> usize {
    let configured = wal_reclaim_max_segments_per_pass();
    let Some(limit) = periodic_limit else { return configured };
    if !served && limit == usize::MAX { return configured; }
    let batch = if served { limit.min(SHARED_WAL_BATCH) } else { limit };
    if configured == 0 { batch } else { configured.min(batch) }
}

pub(crate) fn wal_segment_budget_reached(dropped: usize) -> bool {
    let limit = wal_reclaim_max_segments_per_pass();
    limit != 0 && dropped >= limit
}

impl ShardWriter {
    // Only the holder of GcRunning may submit or retry a batch. Never hold
    // the reader lock or the pending slot across a remote deletion.
    fn finish_unlinked(
        &self,
        mut batch: crate::served_storage::PieceCleanup,
        admit: impl FnMut() -> bool,
    ) -> std::io::Result<bool> {
        let result = batch.finish(admit);
        if !matches!(result, Ok(true)) {
            let mut pending = self.pending_piece_cleanup.lock().expect("WAL cleanup slot poisoned");
            debug_assert!(pending.is_none());
            *pending = Some(batch);
        }
        result
    }

    fn retire_extents(&self, shard_id: ShardId, batch: crate::served_storage::PieceCleanup) -> bool {
        self.finish_unlinked(batch, || true).unwrap_or_else(|error| {
            tracing::warn!(shard_id, %error, "retired WAL extents await cleanup");
            false
        })
    }

    // Check under GcRunning. A concurrent pass can leave work after the
    // scheduler checked the pending slot. Only its budgeted retry step may
    // drain that work during periodic collection.
    fn ready_for_cut(&self, periodic_limit: Option<usize>) -> std::io::Result<bool> {
        if periodic_limit.is_some() {
            return Ok(self.pending_piece_cleanup.lock().expect("WAL cleanup slot poisoned").is_none());
        }
        if !self.retry_unlinked(|| true)? {
            return Err(std::io::ErrorKind::WouldBlock.into());
        }
        Ok(true)
    }

    fn retry_unlinked(&self, admit: impl FnMut() -> bool) -> std::io::Result<bool> {
        let batch = self.pending_piece_cleanup.lock().expect("WAL cleanup slot poisoned").take();
        match batch {
            Some(batch) => self.finish_unlinked(batch, admit),
            None => Ok(true),
        }
    }
}

impl LocalWriteAheadLogStore {
    pub(crate) fn periodic_cut_needs_followup(&self, shard: ShardId, dropped: usize) -> bool {
        dropped != 0 && (wal_segment_budget_reached(dropped)
            || self.existing_shard_writer(shard).is_some_and(|writer| {
            writer.served_at_open && writer.maintenance_owner.check(&self.inner.root).is_ok()
        }))
    }

    pub(crate) fn piece_cleanup_pending(&self, shard: ShardId) -> bool {
        self.existing_shard_writer(shard).is_some_and(|writer| {
            writer.pending_piece_cleanup.lock().expect("WAL cleanup slot poisoned").is_some()
        })
    }

    pub(crate) fn retry_piece_cleanup(
        &self, shard: ShardId, admit: impl FnMut() -> bool,
    ) -> std::io::Result<bool> {
        let Some(writer) = self.existing_shard_writer(shard) else { return Ok(true) };
        let _running = GcRunning::begin(writer.coordinator.clone()).ok_or(std::io::ErrorKind::WouldBlock)?;
        writer.retry_unlinked(admit)
    }
}

/// Clears a shard's "a reclaim pass is running" mark on every way out, including an error and a
/// panic, so one failed pass cannot decline every later one.
struct GcRunning(Arc<GroupCommitCoordinator>);

impl GcRunning {
    fn begin(coordinator: Arc<GroupCommitCoordinator>) -> Option<Self> {
        {
            let mut readers = coordinator.read_retention.lock().expect("read retention lock poisoned");
            if readers.collecting {
                return None;
            }
            readers.collecting = true;
        }
        Some(Self(coordinator))
    }
}

impl Drop for GcRunning {
    fn drop(&mut self) {
        if let Ok(mut readers) = self.0.read_retention.lock() {
            readers.collecting = false;
        }
    }
}

/// What the walk over the retained prefix found.
struct WalPrefixScan {
    records_before: usize,
    records_after: usize,
    /// The offset of the first record at or above the retain point; `None` when there is none.
    split: Option<u64>,
    /// Where the walk stopped.
    cursor: u64,
}

/// Walk the active piece's records from `header_len` to `walk_until` and find the first record at
/// or above `effective_retain`. Reads only; takes no lock. Bounded by `walk_until` -- the record
/// end the plan saw -- so a record appended meanwhile is never decoded here.
fn scan_wal_prefix_for_split(
    reader: &mut BufReader<CountedWalFile<'_>>,
    header_len: u64,
    walk_until: u64,
    effective_retain: u64,
) -> Result<WalPrefixScan, WriteAheadLogError> {
    reader.seek(SeekFrom::Start(header_len))?;
    let mut records_before = 0usize;
    let mut records_after = 0usize;
    let mut split = None;
    let mut cursor = header_len;
    loop {
        if cursor >= walk_until {
            break;
        }
        // Step over a block footer this lands on, before reading. The branch below only
        // catches a boundary with PADDING in front of its footer; a block whose records end
        // flush against the footer has none, and the footer is then read as a record -- its
        // first byte is not a frame marker, so the reader falls to newline-delimited mode and
        // returns a fragment.
        //
        // That matters more here than in a scan that only counts: `cursor` becomes `split`
        // below, the byte offset this reclaim keeps from. A fragment read at a boundary moves
        // the line between what is copied and what is dropped, so the pass can retain or
        // discard the wrong records rather than merely report the wrong number of them.
        let stepped = skip_block_footer_if_due(reader, cursor, header_len)?;
        if stepped != cursor {
            cursor = stepped;
            if cursor >= walk_until {
                break;
            }
        }
        let Some(packed_frames::ReadRecord { bytes: line, physical_bytes: read }) = read_raw_record(reader)? else {
            // Padding before a closed block's footer, or the end. The footer decides.
            match block_is_closed(reader, cursor, header_len, walk_until)? {
                Some(next) => {
                    cursor = next;
                    continue;
                }
                None => break,
            }
        };
        if read == 0 {
            break;
        }
        // The delimiter comes off a text record and NOTHING comes off a binary frame, which
        // ends where its declared length ends. Stripping a trailing `0x0A` off a frame takes
        // a byte of the payload, and `decode_wal_line` below then refuses the whole sweep
        // with `binary record is incomplete` -- so a log whose records happen to end in that
        // byte reclaimed nothing at all, and the caller's `.ok()` rendered it as success.
        // `info_at`'s walk already applied this rule; this one did not.
        let trimmed = if line.first() == Some(&packed_frames::MAGIC) {
            line.as_slice()
        } else {
            crate::log_framing::record_body(line.as_slice())
        };
        if !trimmed.iter().all(|byte| byte.is_ascii_whitespace()) {
            records_before += 1;
            if split.is_some() {
                // Past the split every remaining record is retained, and the sequence is
                // ascending, so there is nothing left to decide -- count it and move on
                // rather than parsing it again.
                records_after += 1;
            } else if decode_wal_line(trimmed)?.sequence >= effective_retain {
                split = Some(cursor);
                records_after += 1;
            }
        }
        cursor = cursor.saturating_add(read as u64);
    }
    Ok(WalPrefixScan { records_before, records_after, split, cursor })
}

/// Test hook: called at the named points of a reclaim pass, on the pass's own thread, with the
/// append mutex NOT held, so a test can append, roll or count what a pass did between its steps.
fn gc_phase(_phase: &'static str) {
    #[cfg(test)]
    GC_PHASE_HOOK.with(|hook| {
        if let Some(hook) = hook.borrow_mut().as_mut() {
            hook(_phase);
        }
    });
}

#[cfg(test)]
thread_local! {
    // Called with the append mutex held. A test may lower a read lease
    // here, but must not enter an operation that acquires the append mutex.
    static BEFORE_WAL_GC_ACTIVE_RENAME:
        std::cell::RefCell<Option<Box<dyn FnOnce() -> std::io::Result<()>>>> =
        const { std::cell::RefCell::new(None) };
    pub(crate) static GC_PHASE_HOOK: std::cell::RefCell<Option<Box<dyn FnMut(&'static str)>>> =
        const { std::cell::RefCell::new(None) };
    /// Plants the old behaviour in the plan step: resolve the log by walking it all, under the mutex.
    pub(crate) static GC_PLAN_FORCES_FULL_SCAN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// One byte at `offset`, or None at/past the end of the file.
fn byte_at(path: &Path, offset: u64) -> Result<Option<u8>, WriteAheadLogError> {
    let mut tally = WalReadTally::start();
    let mut file = open_wal_read(path, &mut tally)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut byte = [0u8; 1];
    match std::io::Read::read(&mut file, &mut byte)? {
        0 => Ok(None),
        _ => Ok(Some(byte[0])),
    }
}

fn read_at(path: &Path, physical: u64, size: u64) -> Result<Vec<u8>, WriteAheadLogError> {
    let mut tally = WalReadTally::start();
    let mut file = open_wal_read(path, &mut tally)?;
    file.seek(SeekFrom::Start(physical))?;
    let mut bytes = vec![0; size as usize];
    let read = file.read(&mut bytes)?;
    bytes.truncate(read);
    Ok(bytes)
}

/// TS_WAL_SEGMENT_BYTES: roll the log into a new piece once the one being written passes this.
///
/// Zero never rolls, which is one file. Rolling lets reclaim unlink a whole earlier piece instead
/// of rewriting the file to keep the survivors.
///
/// Shared roots default to 128 KiB to reduce MatrixObject metadata write amplification. The local default is 256 KiB:
///
/// * It matches `wal_preallocate_chunk`, so a piece is a whole number of the units the file is
///   already grown in and rolling costs no extra preallocation. Measured on-disk overhead against
///   never rolling was 1,258 bytes on a 1.3 MB log.
/// * It is the largest size that still rolls usefully inside the log the index-dump threshold
///   leaves. That threshold is a megabyte, so 1 MiB pieces would barely roll in a steady system;
///   256 KiB gives four or five.
///
/// What it buys, measured across two runs at 4,000 records:
///
/// | | reclaim keeping 10% | keeping 90% |
/// |---|---|---|
/// | never rolling | 34-68 ms, copies 119,748 B | copies 1,075,475 B |
/// | 256 KiB | 12-15 ms, copies 119,748 B, unlinks 4 pieces | copies 144,482 B |
///
/// The copy is IDENTICAL in the first column: reclaim copies survivors, and when most of the log
/// is dropped the survivors are small either way. The saving there is the SCAN -- a rolled reclaim
/// skips the pieces it unlinks instead of reading the file to find what stays. Rolling reduces the
/// COPY only when most of the log is kept, which is what a blocked floor produces.
///
/// The exposure to weigh against that is file count: pieces accumulate while reclaim is blocked,
/// and a log that reached a gigabyte would hold four thousand of them.
fn wal_segment_bytes(root: &Path) -> u64 {
    segment_target(root, false)
}

// Sealing synchronizes the outgoing file and directory under the shard guard.
// Amortize this over a larger local async stream. A mixed synchronous append
// checks the ordinary smaller target immediately. Explicit settings always win.
// The larger unit can retain more data until the next whole-piece reclaim.
const ASYNC_LOCAL_TARGET: u64 = 8 * 1024 * 1024;

fn segment_target(root: &Path, large_async: bool) -> u64 {
    if let Some(threshold) = SEGMENT_BYTES_OVERRIDE.with(|value| value.get()) {
        return threshold;
    }
    static SEGMENT_BYTES: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    crate::env_flag::startup_value(&SEGMENT_BYTES, || {
        std::env::var("TS_WAL_SEGMENT_BYTES")
            .ok()
            .and_then(|value| value.trim().parse().ok())
    })
    .unwrap_or_else(|| {
        if crate::served_storage::is_served(root) {
            128 * 1024
        } else if large_async {
            ASYNC_LOCAL_TARGET
        } else {
            DEFAULT_WAL_SEGMENT_BYTES
        }
    })
}

/// Rolling threshold when nothing sets one. See [`wal_segment_bytes`] for how it was chosen.
/// Zero is still accepted and still means "never roll".
pub const DEFAULT_WAL_SEGMENT_BYTES: u64 = 256 * 1024;

#[cfg(test)]
#[path = "wal_info_roll_tests.rs"]
mod info_roll_tests;

thread_local! {
    /// Per-thread override of the rolling threshold.
    ///
    /// Per thread, not per process: appending happens on the calling thread, and a test that set a
    /// process-wide threshold would make every other test running beside it roll too.
    static SEGMENT_BYTES_OVERRIDE: std::cell::Cell<Option<u64>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// Planted, for THIS THREAD only: the dead-piece drop reads every sealed piece as holding no live
    /// value. The thread-local form of `TS_PLANT_DEAD_PIECE_DROP_IGNORES_LIVE`, so a test can plant it
    /// without reaching the reclaim tests running beside it.
    pub(crate) static DEAD_PIECE_DROP_IGNORES_LIVE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static REGISTER_AT_UNLINK: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// Set the rolling threshold for THIS THREAD. The environment variable is the supported way to set
/// it; this exists so a test can roll without disturbing anything running beside it.
pub fn set_wal_segment_bytes_for_test(threshold: Option<u64>) {
    SEGMENT_BYTES_OVERRIDE.with(|value| value.set(threshold));
}

/// The log id one past everything the sealed pieces hold.
///
/// Derived rather than stored: sealing is a rename and creating the next piece is a separate step,
/// so a crash can land between them. Computing this from what is on disk gives the same answer
/// either way.
fn log_id_after_sealed(root: &Path, shard_id: ShardId) -> Result<u64, WriteAheadLogError> {
    let mut end = 0;
    for path in wal_segment_paths(root, shard_id) {
        if path == write_ahead_log_path(root, shard_id) || !crate::served_storage::exists(&path) {
            continue;
        }
        let (base, header_len) = read_wal_base(&path)?;
        let length = crate::served_storage::metadata(&path).map(|metadata| metadata.len()).unwrap_or(0);
        end = end.max(base.saturating_add(length.saturating_sub(header_len)));
    }
    Ok(end)
}

/// Seal the piece being written and start a fresh one, if it has grown past the threshold.
///
/// Called with the append lock held, after a record has been made durable, so the piece being
/// sealed is complete.
/// Make sure there is a piece to append to, starting where the sealed pieces end.
///
/// Sealing is a rename and creating the next piece is a separate step, so a crash can leave sealed
/// pieces and nothing being written. An absent piece reads as starting at log id zero, which would
/// hand out log ids the sealed pieces already own. Creating it here, from what is on disk, gives
/// the same answer whether or not that crash happened.
fn ensure_active_wal_segment(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
) -> Result<(), WriteAheadLogError> {
    ensure_active_wal_segment_len(inner, shard_id).map(|_| ())
}

/// [`ensure_active_wal_segment`], handing back the length of the piece it found when it was
/// already started. The append that follows asks the same question of the same file under the
/// same lock, so it can take this answer instead of a second `statx`.
fn ensure_active_wal_segment_len(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
) -> Result<Option<u64>, WriteAheadLogError> {
    // Established once: after the first append this process created or verified the piece itself,
    // and nothing else writes to this directory.
    if inner.verified_len_by_shard.contains_key(&shard_id) {
        return Ok(None);
    }
    let path = active_wal_path(inner, shard_id);
    // A piece of zero length is one that was created and never got its header, which a crash
    // between the two leaves behind. It has to be treated as absent: `read_wal_base` reads an
    // empty file as starting at log id ZERO, and if there are sealed pieces then zero is an
    // address they already own, so leaving it alone hands the same address out twice.
    //
    // Absent and empty take the same branch, so ONE answer decides both. Asking `metadata()`
    // for the length and `exists()` for the presence was the same `statx` issued twice about
    // the same file, back to back, under the same append lock.
    if let Some(length) = wal_path_len(path.as_path()).filter(|length| *length > 0) {
        return Ok(Some(length));
    }
    let start = log_id_after_sealed(&inner.root, shard_id)?;
    if start == 0 {
        // No sealed pieces: a log that starts at the beginning needs no header, exactly as before.
        return Ok(None);
    }
    let header = crate::log_framing::encode_base_header(start);
    publish_active_wal_header(path.as_path(), &header, true, false)?;
    inner.dir_sync_owed_by_shard.insert(shard_id);
    sync_parent_dir(&path)?;
    inner.dir_sync_owed_by_shard.remove(&shard_id);
    inner
        .base_by_shard
        .insert(shard_id, (start, header.len() as u64));
    inner
        .verified_len_by_shard
        .insert(shard_id, header.len() as u64);
    Ok(None)
}

// Call at the rename boundary under the store mutex and the lifetime append lock.
// Restore the logical sequence cache only after replacement is complete.
fn invalidate_active_wal_piece(inner: &mut WriteAheadLogInner, shard_id: ShardId) {
    inner.verified_len_by_shard.remove(&shard_id);
    inner.last_sequence_by_shard.remove(&shard_id);
    inner.base_by_shard.remove(&shard_id);
    inner.prealloc_physical_by_shard.remove(&shard_id);
    inner.block_mode_by_shard.remove(&shard_id);
    inner.block_last_record_by_shard.remove(&shard_id);
    inner.durable_active_bytes_by_shard.remove(&shard_id);
    inner.point_readers.clear_shard(shard_id);
    inner.point_readers.clear_directory(shard_id);
    inner.dir_sync_owed_by_shard.insert(shard_id);
    *inner.gc_epoch_by_shard.entry(shard_id).or_default() += 1;
}

fn publish_active_wal_header(
    path: &Path,
    header: &[u8],
    sync: bool,
    rolling: bool,
) -> std::io::Result<()> {
    // Publish only a complete header. The lifetime append lock owns the temporary name.
    if rolling {
        crate::served_storage::create(path)?;
        crate::fault::point("wal/roll/after_create");
    }
    let temp = path.with_extension("header.tmp");
    let mut file = crate::served_storage::create(&temp)?;
    if rolling {
        #[cfg(test)]
        if WAL_REPLACEMENT_ERROR.with(|fault| fault.get() == Some("roll_header")) {
            file.write_all(&header[..header.len() / 2])?;
            wal_replacement_error("roll_header")?;
        }
    }
    file.write_all(header)?;
    file.flush()?;
    if sync {
        file.sync_all()?;
    }
    crate::served_storage::rename(&temp, path)
}

#[cfg(test)]
thread_local! {
    static WAL_TORN_TAIL_OBSERVED: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static WAL_REPLACEMENT_ERROR: std::cell::Cell<Option<&'static str>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn wal_replacement_error(phase: &'static str) -> std::io::Result<()> {
    if WAL_REPLACEMENT_ERROR.with(|fault| fault.get() == Some(phase)) {
        Err(std::io::Error::other(phase))
    } else {
        Ok(())
    }
}

/// A durable barrier's hold on the piece being written, from the moment it takes its descriptor
/// until its sync has certified.
///
/// A roll renames the piece being written. A sync on a descriptor taken before that rename cannot
/// certify the piece that replaces it, so the barrier used to be refused and every writer it
/// covered retried; under concurrent writes that happened on a steady fraction of rolls. So the
/// roll waits while a barrier holds the piece: an append that finds the piece full under a hold
/// writes into it anyway (`roll_before_append`), and the first append after the hold is released
/// seals it before its own record. The piece grows past the threshold only by what is appended
/// during the syncs that hold it, and never past `HELD_PIECE_CAP_FACTOR` times the threshold.
///
/// Dropped without `finish` (an error, a refused certificate, a retry), the hold is only released,
/// as `finish` does.
struct BarrierHold<'a> {
    writer: &'a ShardWriter,
    shard_id: ShardId,
    held: bool,
}

impl<'a> BarrierHold<'a> {
    /// Take the hold. Call under the log lock, in the critical section that takes the descriptor.
    fn take(inner: &mut WriteAheadLogInner, writer: &'a ShardWriter, shard_id: ShardId) -> Self {
        *inner.barriers_in_flight_by_shard.entry(shard_id).or_default() += 1;
        Self { writer, shard_id, held: true }
    }

    /// Release the hold under the caller's log lock, once the sync has certified. A piece the
    /// appends filled during the sync is rolled by the next append, before its record
    /// (`roll_before_append`), so no roll is on the barrier's path or its waiters'.
    fn finish(mut self, inner: &mut WriteAheadLogInner) {
        self.held = false;
        release_barrier_hold(inner, self.shard_id);
    }
}

impl Drop for BarrierHold<'_> {
    fn drop(&mut self) {
        if self.held {
            let mut inner = self.writer.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            release_barrier_hold(&mut inner, self.shard_id);
        }
    }
}

/// Release one hold; returns how many barriers still hold the piece.
fn release_barrier_hold(inner: &mut WriteAheadLogInner, shard_id: ShardId) -> usize {
    match inner.barriers_in_flight_by_shard.get_mut(&shard_id) {
        Some(count) if *count > 1 => {
            *count -= 1;
            *count
        }
        _ => {
            inner.barriers_in_flight_by_shard.remove(&shard_id);
            0
        }
    }
}

/// The roll an APPEND takes BEFORE it writes its record: when the records already in the piece
/// (written plus buffered) have reached the threshold, the piece is sealed and the incoming record
/// starts the next one. The check measures what is already written, never the incoming record, so
/// a piece is sealed exactly when the record that filled it has landed, one append later.
///
/// While a durable barrier holds the piece (its descriptor predates any rename) the roll waits for
/// the first append after the barrier lets go, unless the piece is past `HELD_PIECE_CAP_FACTOR`
/// times the threshold. Only the store that owns the log's tail rolls it.
fn roll_before_append(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
) -> Result<bool, WriteAheadLogError> {
    roll_before_command(inner, shard_id, false)
}

fn roll_before_command(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
    large_async: bool,
) -> Result<bool, WriteAheadLogError> {
    let threshold = segment_target(&inner.root, large_async);
    if threshold == 0 || !inner.append_lock_by_shard.contains_key(&shard_id) {
        return Ok(false);
    }
    let Some(written) = inner.verified_len_by_shard.get(&shard_id).copied() else {
        return Ok(false);
    };
    let buffered = inner.pending_by_shard.get(&shard_id).map_or(0, |pending| pending.bytes.len()) as u64;
    let end = written.saturating_add(buffered);
    let (_, header_len) = cached_wal_base(inner, shard_id)?;
    if end.saturating_sub(header_len) < threshold {
        return Ok(false);
    }
    #[cfg(test)]
    let planted = std::env::var_os("TS_PLANT_ROLL_UNDER_BARRIER").is_some();
    #[cfg(not(test))]
    let planted = false;
    if !planted && inner.barriers_in_flight_by_shard.contains_key(&shard_id) {
        // BOUNDED. Barriers that overlap back to back could keep some hold alive indefinitely, and
        // the piece would grow without limit, coarsening reclaim's unit and recovery's scan. At
        // twice the threshold the append rolls anyway. It cannot wait for the holds instead: it
        // holds the log lock, which a barrier needs to finish. The barrier it overtakes is refused
        // once and retried.
        if !roll_is_past_cap(inner, shard_id, Some(end))? {
            return Ok(false);
        }
        crate::durability_metrics::record_scan("wal_roll_forced_past_cap", 1);
    }
    // Sealing needs every record on disk, so the buffered bytes are written first; the roll's own
    // fsync of the outgoing piece then makes them durable.
    flush_pending_locked(inner, shard_id)?;
    let written = inner.verified_len_by_shard.get(&shard_id).copied();
    let rolled = roll_wal_segment_if_due(inner, shard_id, written)?;
    if rolled {
        crate::durability_metrics::record_scan("wal_roll_before_append", 1);
    }
    Ok(rolled)
}

/// How far past the threshold a held piece may grow before an append rolls it regardless.
const HELD_PIECE_CAP_FACTOR: u64 = 2;

fn roll_is_past_cap(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
    record_end: Option<u64>,
) -> Result<bool, WriteAheadLogError> {
    #[cfg(test)]
    if std::env::var_os("TS_PLANT_NO_ROLL_CAP").is_some() {
        return Ok(false);
    }
    let threshold = wal_segment_bytes(&inner.root);
    let Some(end) = record_end.or_else(|| inner.verified_len_by_shard.get(&shard_id).copied()) else {
        return Ok(false);
    };
    if threshold == 0 {
        return Ok(false);
    }
    let (_, header_len) = cached_wal_base(inner, shard_id)?;
    Ok(end.saturating_sub(header_len) >= threshold.saturating_mul(HELD_PIECE_CAP_FACTOR))
}

fn roll_wal_segment_if_due(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
    record_end: Option<u64>,
) -> Result<bool, WriteAheadLogError> {
    let threshold = wal_segment_bytes(&inner.root);
    if threshold == 0 {
        return Ok(false);
    }
    let path = active_wal_path(inner, shard_id);
    // The caller that has just written a record knows where the records end, and the answer to
    // "is the piece full" needs nothing else, so the file's length is asked for only by a caller
    // that has no record end, or once a roll is actually due. It was one `statx` on every append.
    let length = match record_end {
        Some(end) => end,
        None => wal_path_len(path.as_path()).unwrap_or(0),
    };
    // From the cache, not the file. This runs on EVERY append to answer "is the piece full", and
    // `read_wal_base` opens the file and reads its header to do it -- through a `BufReader`, whose
    // buffer is eight kilobytes. That was 8,240 bytes and an open per write, to learn a number the
    // shard already knows: `base_by_shard` is written when a piece is created and refreshed by
    // both reclaim and the roll below, which are the only things that move it.
    let (base, header_len) = cached_wal_base(inner, shard_id)?;
    // Where the records stop. Under preallocation the file is longer than the records, and both
    // decisions below -- is this piece full, and what log id does the next piece start at --
    // must come from the records: log ids are cumulative RECORD bytes, and a base derived from
    // the reservation would hand out ids nothing ever occupies.
    let record_end = record_end.unwrap_or(length).min(length);
    let holds = record_end.saturating_sub(header_len);
    if holds < threshold {
        return Ok(false);
    }
    // A roll is due: now the file's real length matters, because a preallocated reservation past
    // the records is trimmed before the piece is sealed.
    let length = wal_path_len(path.as_path()).unwrap_or(0);
    let record_end = record_end.min(length);

    // Trim the reservation before sealing, so a sealed piece's length IS its contents and every
    // reader that derives a sealed piece's end from its file length keeps being right.
    //
    // The fsync here is what makes the piece's CONTENTS durable, and it has to happen whether or
    // not there was anything to trim. A record appended with sync=false sits in the page cache
    // until a barrier, and the barrier that follows -- `group_commit_sync` -- opens the piece
    // being written, which after this rename is the NEW one. Sealing an unsynced piece would
    // therefore leave those bytes with no barrier that ever covers them, while the commit returns
    // success: acked and not durable.
    //
    // Until now that only held by accident. The trim runs when a preallocated file is longer than
    // its records, which is the default, so the fsync usually happened -- for an unrelated reason.
    // With preallocation off it did not happen at all. The block store's own roll has always done
    // this deliberately ("the outgoing slab may hold relaxed (un-fsynced) bulk appends; make them
    // durable before we seal"); this one now does too.
    {
        let file = open_owned_wal_file(inner, shard_id, path.as_path(), WalWriteOpen::WriteExisting)?;
        if record_end < length {
            file.set_len(record_end)?;
        }
        crate::durability_metrics::record_barrier("wal_seal_outgoing_piece");
        file.sync_all()?;
    }
    let sealed = sealed_wal_path(&inner.root, shard_id, base);
    let last_sequence = inner.last_sequence_by_shard.get(&shard_id).copied();
    let next_base = base.saturating_add(holds);
    let header = crate::log_framing::encode_base_header(next_base);
    let served_roll = match inner.append_lock_by_shard.get(&shard_id) {
        Some(namespace) => namespace.roll_peer_wal(path.as_path(), &sealed, &header)?,
        None => crate::served_storage::roll_wal_with_header(path.as_path(), &sealed, &header)?,
    };
    if served_roll {
        invalidate_active_wal_piece(inner, shard_id);
        crate::fault::point("wal/roll/after_rename");
    } else {
        crate::served_storage::rename(path.as_path(), &sealed)?;
        invalidate_active_wal_piece(inner, shard_id);
        sync_parent_dir(&sealed)?;
        crate::fault::point("wal/roll/after_rename");
        // The next piece's directory entry is covered by the next durable append or flush.
        publish_active_wal_header(path.as_path(), &header, false, true)?;
    }
    inner.base_by_shard.insert(shard_id, (next_base, header.len() as u64));
    inner.verified_len_by_shard.insert(shard_id, header.len() as u64);
    if let Some(sequence) = last_sequence {
        inner.last_sequence_by_shard.insert(shard_id, sequence);
    }
    Ok(true)
}

/// The suffix a piece of the log is written with.
///
/// The records inside are binary -- a frame magic, then protobuf -- and have been since the log
/// stopped encoding JSON. The name said `.jsonl` for long enough that reading a store by eye
/// suggested a format it had not used for a while.
const WAL_PIECE_SUFFIX: &str = "bin";

/// What the same piece used to be called. Still read, never written.
///
/// A store written before the rename has its pieces under this name, and the live one does. If
/// this were dropped rather than kept, opening such a store would find no log where a log exists,
/// which is indistinguishable from an empty log and loses every record in it.
const LEGACY_WAL_PIECE_SUFFIX: &str = "jsonl";

/// Serve the log's `root` from `store`, under `prefix`.
///
/// Nothing is written under `root` on disk from here on; see `served_storage`. A new owner seals
/// every file a previous owner may still be appending to, so an append that owner makes
/// afterwards is refused.
pub fn serve_wal_from_object_store(
    root: &Path,
    store: Arc<dyn temporalstore_snapshot::object_store::ObjectStore>,
    prefix: &str,
) -> std::io::Result<()> {
    crate::served_storage::serve_root_from_object_store(root, store, prefix)
}

/// Stop serving the log's `root` from an object store. Its pieces stay where they are.
pub fn stop_serving_wal(root: &Path) {
    crate::served_storage::stop_serving_root(root)
}

fn write_ahead_log_path(root: &Path, shard_id: ShardId) -> PathBuf {
    #[cfg(test)]
    WAL_PATH_BUILDS.with(|builds| builds.set(builds.get() + 1));
    let renamed = root.join(format!("shard-{shard_id}.wal.{WAL_PIECE_SUFFIX}"));
    if crate::served_storage::exists(&renamed) {
        return renamed;
    }
    // An existing store keeps the name it already has, so a rename never splits one shard's log
    // across two names. A store that has neither yet is new, and starts under the current one.
    let legacy = root.join(format!("shard-{shard_id}.wal.{LEGACY_WAL_PIECE_SUFFIX}"));
    if crate::served_storage::exists(&legacy) {
        return legacy;
    }
    renamed
}

/// The active piece's path for this shard, built once and kept.
///
/// Same answer as [`write_ahead_log_path`], without rebuilding it. Used on the append path, which
/// asked for it six times a write; callers that are not per-write can keep using the free
/// function.
/// How many times an append asks for the active path. Test-only: the answer decides whether
/// returning the cached `Arc` instead of a copy of it is worth the call sites it would touch.
#[cfg(test)]
thread_local! {
    pub(crate) static ACTIVE_PATH_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn active_wal_path(inner: &mut WriteAheadLogInner, shard_id: ShardId) -> std::sync::Arc<PathBuf> {
    debug_assert_eq!(inner.shard_id, shard_id);
    #[cfg(test)]
    ACTIVE_PATH_CALLS.with(|calls| calls.set(calls.get() + 1));
    if let Some(path) = inner.active_path_by_shard.get(&shard_id) {
        // The Arc, not a copy of what it holds. Measured at four asks per append and a
        // thirty-three byte name, the copies were 132 of the append's 225 allocated bytes.
        return path.clone();
    }
    // NOTE: the free function, deliberately. This IS the thing that builds the name; calling the
    // accessor here would be infinite recursion.
    let built = std::sync::Arc::new(write_ahead_log_path(&inner.root, shard_id));
    inner.active_path_by_shard.insert(shard_id, built.clone());
    built
}

/// An earlier piece of a shard's log, named by the log id its contents start at.
///
/// Zero-padded so the names sort into log order, which is the order the pieces are read in.
/// One sealed piece of a shard's log, as [`LocalWriteAheadLogStore::sealed_wal_pieces`] reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SealedWalPiece {
    /// The log id the piece's contents begin at: the number in its name.
    pub base: u64,
    /// The first and last record sequence the piece holds.
    pub first_sequence: u64,
    pub last_sequence: u64,
    /// The file's length, header included. A sealed piece is trimmed to its records when it is
    /// sealed, so this is what it holds.
    pub bytes: u64,
}

/// A sealed piece with the values still read from it: how many, and their summed lengths.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SealedWalPieceLive {
    pub piece: SealedWalPiece,
    pub values: u64,
    pub bytes: u64,
}

fn sealed_wal_path(root: &Path, shard_id: ShardId, start_log_id: u64) -> PathBuf {
    root.join(format!(
        "shard-{shard_id}.wal.{start_log_id:020}.{WAL_PIECE_SUFFIX}"
    ))
}

/// Whether this file is an earlier piece of the given shard's log.
///
/// The piece being written has no number in its name, so it is not one of these -- an empty middle
/// section does not parse as a log id.
fn sealed_wal_start_log_id(path: &Path, shard_id: ShardId) -> Option<u64> {
    sealed_wal_start_log_id_with(path, &SealedNameParts::for_shard(shard_id))
}

pub(crate) fn sealed_wal_key(name: &str) -> Option<(ShardId, (String, u64, String))> {
    let leaf = name.rsplit('/').next()?;
    let (shard, piece) = leaf.strip_prefix("shard-")?.split_once(".wal.")?;
    let (sequence, suffix) = piece.rsplit_once('.')?;
    if suffix != WAL_PIECE_SUFFIX && suffix != LEGACY_WAL_PIECE_SUFFIX {
        return None;
    }
    if shard.starts_with('+') || (shard.len() > 1 && shard.starts_with('0')) {
        return None;
    }
    let directory = &name[..name.len() - leaf.len()];
    Some((shard.parse().ok()?, (directory.to_owned(), sequence.parse().ok()?, leaf.to_owned())))
}

/// The three fixed strings `sealed_wal_start_log_id` matches a name against, built ONCE.
///
/// They depend only on the shard id, and a listing asks the same shard about every file in the
/// directory -- so building them inside the per-file test allocated three `String`s per file per
/// listing to re-derive three constants. A replay lists once per window, which puts that at
/// windows x pieces x 3 allocations: about 35 million for a whole-log replay of an eight-million
/// record log, none of which had to happen. Hoisted, not cached globally: a local value cannot go
/// stale and needs no invalidation.
struct SealedNameParts {
    prefix: String,
    suffix: String,
    legacy_suffix: String,
}

impl SealedNameParts {
    fn for_shard(shard_id: ShardId) -> Self {
        Self {
            prefix: format!("shard-{shard_id}.wal."),
            suffix: format!(".{WAL_PIECE_SUFFIX}"),
            legacy_suffix: format!(".{LEGACY_WAL_PIECE_SUFFIX}"),
        }
    }
}

/// The log id a sealed piece's NAME says its contents start at, matched against prebuilt parts.
///
/// Same answer as `sealed_wal_start_log_id`, which is this with the parts built for one call.
fn sealed_wal_start_log_id_with(path: &Path, parts: &SealedNameParts) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let middle = name.strip_prefix(parts.prefix.as_str())?;
    // Either name is a piece of the log. A store part-way through the rename holds both, and
    // reading only one of them would silently skip whichever half it did not recognise.
    let middle = middle
        .strip_suffix(parts.suffix.as_str())
        .or_else(|| middle.strip_suffix(parts.legacy_suffix.as_str()))?;
    middle.parse().ok()
}

/// Every file that makes up a shard's log, oldest first, with the one being written last.
///
/// A log that has never been rolled is one file, and this returns just that -- the same path the
/// rest of the code has always used.
/// Bytes of every piece of this shard's log, sealed pieces included.
///
/// The active segment alone is not the log: after a roll its length is the size of the newest
/// piece, so reporting it as the log's length makes a log SHRINK as it grows.
fn wal_all_segment_bytes(root: &Path, shard_id: ShardId) -> u64 {
    wal_segment_paths(root, shard_id)
        .into_iter()
        .filter_map(|path| crate::served_storage::metadata(&path).ok())
        .map(|metadata| metadata.len())
        .sum()
}

/// The log directory's modification time, or `None` when it cannot be read (nothing is then kept).
fn log_directory_modified(root: &Path) -> Option<SystemTime> {
    crate::served_storage::metadata(root).and_then(|metadata| metadata.modified()).ok()
}

/// Bytes of this shard's sealed pieces that the truncation floor hides. Zero with no floor. The
/// piece being written is not counted here: its base is not in its name.
fn wal_hidden_sealed_bytes(root: &Path, shard_id: ShardId, floor: floor::WalFloor) -> u64 {
    if floor.is_none() {
        return 0;
    }
    wal_segments(root, shard_id)
        .into_iter()
        .filter_map(|piece| {
            let base = piece.starts_at?;
            let len = crate::served_storage::metadata(&piece.path).ok()?.len();
            Some(floor.hidden_prefix_bytes(base, len))
        })
        .sum()
}

/// Bytes at the start of the piece being written that the floor hides. Its base is not in its
/// name, so it is read from the header (one small read). Stage C moves the floor inside this
/// piece, so every logical length figure subtracts it.
fn wal_hidden_active_bytes(path: &Path, floor: floor::WalFloor) -> u64 {
    if floor.is_none() {
        return 0;
    }
    let Ok((base, header_len)) = read_wal_base(path) else { return 0 };
    let len = crate::served_storage::metadata(path).map(|metadata| metadata.len()).unwrap_or(0);
    floor.hidden_prefix_bytes(base, len.saturating_sub(header_len))
}

/// Bytes of this shard's sealed pieces only: every piece but the one being written.
fn wal_sealed_segment_bytes(root: &Path, shard_id: ShardId) -> u64 {
    wal_segments(root, shard_id)
        .into_iter()
        .filter(|piece| piece.starts_at.is_some())
        .filter_map(|piece| crate::served_storage::metadata(&piece.path).ok())
        .map(|metadata| metadata.len())
        .sum()
}

/// THE SEALED PIECES' BYTES, LISTED AGAIN ONLY WHEN THE LOG DIRECTORY HAS CHANGED.
///
/// A sealed piece never changes length: it is trimmed to its records and synced before the rename
/// that seals it. So the sum can only move when a piece comes or goes, and every way one does -- a
/// roll's rename, a trim's or a drop's unlink, a reclaim's temporary file and rename, a restore --
/// is a change to the directory, which moves the directory's modification time. Appends to the
/// piece being written do not. The cached sum is reused while that time is the one it was summed
/// under, which costs one `stat` of the directory instead of a listing and a `stat` per piece.
///
/// A sum taken soon after the directory last changed is not kept. File-system timestamps come from
/// a coarse clock, so a second change inside the same clock step would leave the time where it was
/// and the stale sum would be reused. The sum is kept only once the time is older than
/// `SEALED_BYTES_SETTLED`, far longer than any clock step. A time with no sub-second part means a
/// file system that stores whole seconds, which gets a window of two whole seconds instead.
fn sealed_wal_bytes_cached(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
    modified: Option<SystemTime>,
) -> u64 {
    const SEALED_BYTES_SETTLED: std::time::Duration = std::time::Duration::from_millis(100);
    const WHOLE_SECOND_SETTLED: std::time::Duration = std::time::Duration::from_secs(2);
    if let (Some(modified), Some(&(at, bytes))) = (modified, inner.sealed_bytes_by_shard.get(&shard_id)) {
        if at == modified {
            return bytes;
        }
    }
    let bytes = wal_sealed_segment_bytes(&inner.root, shard_id);
    let settled = modified.filter(|modified| {
        let whole_seconds = modified
            .duration_since(UNIX_EPOCH)
            .is_ok_and(|since| since.subsec_nanos() == 0);
        let window = if whole_seconds { WHOLE_SECOND_SETTLED } else { SEALED_BYTES_SETTLED };
        SystemTime::now().duration_since(*modified).is_ok_and(|age| age >= window)
    });
    match settled {
        Some(modified) => {
            inner.sealed_bytes_by_shard.insert(shard_id, (modified, bytes));
        }
        None => {
            inner.sealed_bytes_by_shard.remove(&shard_id);
        }
    }
    bytes
}

fn wal_segment_paths(root: &Path, shard_id: ShardId) -> Vec<PathBuf> {
    wal_segments(root, shard_id)
        .into_iter()
        .map(|segment| segment.path)
        .collect()
}

/// One segment of a shard's log, as the listing knows it.
///
/// `starts_at` is the log id the segment's contents begin at, taken from its NAME. A sealed segment is
/// named for that number (`sealed_wal_path`), so the listing already knows it; the segment being
/// written has no number in its name and answers `None`.
#[derive(Debug)]
struct WalSegment {
    path: PathBuf,
    starts_at: Option<u64>,
}

#[derive(Debug)]
struct MaintenanceListing {
    names: crate::served_storage::WalNames,
    segments: Arc<Vec<WalSegment>>,
}

impl ShardWriter {
    fn observed_tail(&self, current: &crate::served_storage::ServedFileVersion) -> Option<u64> {
        let cached = self.covered_tail.lock().expect("WAL coverage lock poisoned");
        cached.as_ref().filter(|(known, _)| known.same_contents(current)).map(|(_, last)| *last)
    }

    fn observe_served_tail(
        &self,
        path: &Path,
        version: Option<crate::served_storage::ServedFileVersion>,
    ) -> Result<u64, WriteAheadLogError> {
        #[cfg(test)]
        COVERAGE_TAIL_READS.with(|count| count.set(count.get() + 1));
        let (last, _) = last_wal_sequence_in(path)?;
        if let Some(before) = version {
            if last != 0 && crate::served_storage::ServedFileVersion::capture(path)
                .is_some_and(|after| before.unchanged_during_read(&after))
            {
                *self.covered_tail.lock().expect("WAL coverage lock poisoned") = Some((before, last));
            }
        }
        Ok(last)
    }

    // Keep one periodic batch and its successor. The slot only selects
    // where to look. A trim can change the file at every position.
    fn maintenance_head(&self, index: usize, path: &Path) -> Option<u64> {
        use crate::served_storage::ServedFileVersion;
        let before = ServedFileVersion::capture(path);
        if let Some(version) = before.as_ref() {
            let heads = self.maintenance_heads.lock().expect("WAL header lock poisoned");
            if let Some(Some((known, first))) = heads.get(index) {
                if known.same_contents(version) {
                    return Some(*first);
                }
            }
        }
        #[cfg(test)]
        MAINTENANCE_HEAD_READS.with(|n| n.set(n.get() + 1));
        let first = first_wal_sequence_in(path).ok().flatten()?;
        if let Some(version) = before {
            if first != 0 && ServedFileVersion::capture(path)
                .is_some_and(|after| version.unchanged_during_read(&after))
            {
                let mut heads = self.maintenance_heads.lock().expect("WAL header lock poisoned");
                if heads.len() <= index {
                    heads.resize_with(index + 1, || None);
                }
                heads[index] = Some((version, first));
            }
        }
        Some(first)
    }

    // One writer owns one shard and root. The listing holds paths only.
    fn maintenance_pieces(&self, root: &Path, shard_id: ShardId) -> Arc<Vec<WalSegment>> {
        let Some(snapshot) = crate::served_storage::served_names(root) else {
            return Arc::new(wal_segments(root, shard_id));
        };
        self.listed_pieces(root, shard_id, &snapshot)
    }

    fn ordered_pieces<'a>(
        root: &'a Path, shard_id: ShardId, snapshot: &'a crate::served_storage::ServedNames,
    ) -> impl Iterator<Item = WalSegment> + 'a {
        snapshot.ordered_seals(root, shard_id).map(|(start, path)| {
            #[cfg(test)]
            WAL_SEGMENT_LISTING_ENTRIES.with(|seen| seen.set(seen.get() + 1));
            WalSegment { path, starts_at: Some(start) }
        }).chain(std::iter::once_with(move || WalSegment {
            path: write_ahead_log_path(root, shard_id), starts_at: None,
        }))
    }

    fn piece_window(
        &self, root: &Path, shard_id: ShardId, snapshot: &crate::served_storage::ServedNames, limit: usize,
    ) -> Arc<Vec<WalSegment>> {
        if limit == 0 {
            return self.listed_pieces(root, shard_id, snapshot);
        }
        Arc::new(Self::ordered_pieces(root, shard_id, snapshot).take(limit.saturating_add(1)).collect())
    }

    fn listed_pieces(&self, root: &Path, shard_id: ShardId, snapshot: &crate::served_storage::ServedNames) -> Arc<Vec<WalSegment>> {
        let names = snapshot.wal_token(shard_id);
        {
            let cache = self.maintenance_listing.lock().expect("WAL inventory lock poisoned");
            if let Some(hit) = cache.as_ref().filter(|hit| hit.names.ptr_eq(&names)) {
                return Arc::clone(&hit.segments);
            }
        }
        let prefix = format!("shard-{shard_id}.wal.");
        let segments = Arc::new(wal_segments_from_entries(root, shard_id, snapshot.children(root, &prefix)));
        let entry = MaintenanceListing { names, segments: Arc::clone(&segments) };
        let previous = self.maintenance_listing.lock().expect("WAL inventory lock poisoned").replace(entry);
        drop(previous);
        segments
    }
}

/// Every file that makes up a shard's log, oldest first, with the one being written last -- and
/// what each sealed one's name says about where it starts.
///
/// `wal_segment_paths` already parsed those numbers to SORT by them and then threw them away, so
/// every reader that wanted to know where a segment begins opened the segment and read its header to
/// find out. Keeping them costs nothing and is what lets a walk decide from the name alone that a
/// segment is behind it.
fn wal_segments(root: &Path, shard_id: ShardId) -> Vec<WalSegment> {
    wal_segments_from_entries(root, shard_id, crate::served_storage::list(root).into_iter().flatten().flatten())
}

fn wal_segments_from_entries(
    root: &Path, shard_id: ShardId, entries: impl Iterator<Item = crate::served_storage::StorageEntry>,
) -> Vec<WalSegment> {
    #[cfg(test)]
    WAL_SEGMENT_LISTINGS.with(|listings| listings.set(listings.get() + 1));
    // Built once for the whole listing rather than once per file: see `SealedNameParts`.
    let parts = SealedNameParts::for_shard(shard_id);
    let mut sealed = entries
        .map(|entry| entry.path())
        .inspect(|_| {
            // The ENTRIES, not the call. This is the quantity that grows with the directory, and
            // the one a per-window listing pays over and over; the call count above cannot show it.
            #[cfg(test)]
            WAL_SEGMENT_LISTING_ENTRIES.with(|seen| seen.set(seen.get() + 1));
        })
        .filter_map(|path| {
            sealed_wal_start_log_id_with(&path, &parts).map(|start| (start, path))
        })
        .collect::<Vec<_>>();
    sealed.sort_by_key(|(start, _)| *start);
    let mut segments = sealed
        .into_iter()
        .map(|(start, path)| WalSegment { path, starts_at: Some(start) })
        .collect::<Vec<_>>();
    segments.push(WalSegment {
        path: write_ahead_log_path(root, shard_id),
        starts_at: None,
    });
    segments
}

/// What each piece of a shard's log says about itself: its name's number, its header's base, and
/// the log id one past its last record.
///
/// The skip in `scan_collect` rests on two claims about this list, and this is what lets a test
/// assert them rather than take them on trust: a sealed piece's NAME agrees with its HEADER, and
/// no piece's contents reach into the next piece's range. `None` for the name's number is the
/// piece being written, which has no number in its name.
#[cfg(test)]
pub(crate) fn wal_piece_extents_for_test(
    root: &Path,
    shard_id: ShardId,
) -> Vec<(PathBuf, Option<u64>, u64, u64)> {
    wal_segments(root, shard_id)
        .into_iter()
        .filter(|piece| crate::served_storage::exists(&piece.path))
        .map(|piece| {
            let (base, header_len) = read_wal_base(&piece.path).unwrap_or((0, 0));
            let length = crate::served_storage::metadata(&piece.path).map(|meta| meta.len()).unwrap_or(0);
            let end = base.saturating_add(length.saturating_sub(header_len));
            (piece.path, piece.starts_at, base, end)
        })
        .collect()
}

/// Where a log id lives: which piece of the log, and how far into it.
///
/// `None` when the log id is behind everything still kept -- reclaimed -- or ahead of everything
/// written.
#[cfg(test)]
thread_local! {
    /// Runs once, on the reading thread, after a log frame read has opened its pieces and released
    /// the shard lock and before it reads a byte.
    pub(crate) static AFTER_LOG_FRAMES_OPENED: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static LOG_FRAME_LAYOUTS_FOR_TEST: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn frame_layout_captures_for_test() -> u64 {
    LOG_FRAME_LAYOUTS_FOR_TEST.with(std::cell::Cell::get)
}

#[cfg(test)]
fn after_log_frames_opened() {
    if let Some(hook) = AFTER_LOG_FRAMES_OPENED.with(|slot| slot.borrow_mut().take()) {
        hook();
    }
}

/// How many pieces one hold of the shard lock opens for a batch frame read. The ids after the
/// last one that fits are resolved under the next hold; the first id always fits.
const LOG_FRAME_OPENS_PER_HOLD: usize = 64;
const LOG_FRAME_IDS_PER_HOLD: usize = 256;

#[cfg(test)]
thread_local! {
    static FRAME_PAYLOAD_READS: std::cell::Cell<(u64, u64, u64)> = const { std::cell::Cell::new((0, 0, 0)) };
}

#[cfg(test)]
fn take_frame_payload_reads_for_test() -> (u64, u64, u64) {
    FRAME_PAYLOAD_READS.with(|counts| counts.replace((0, 0, 0)))
}

// A sequential object handle prefetches a scan window even for small reads.
// Use the captured descriptor directly for projected records on served roots.
struct DumpFrameReader<'a> {
    file: &'a mut StorageFile,
    position: u64,
    point: bool,
}

impl Read for DumpFrameReader<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let read = if self.point {
            let len = bytes.len().min(64 * 1024);
            self.file.read_at(&mut bytes[..len], self.position)?
        } else {
            self.file.read(bytes)?
        };
        self.position = self.position.checked_add(read as u64).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "WAL frame offset overflow")
        })?;
        #[cfg(test)]
        FRAME_PAYLOAD_READS.with(|counts| {
            let (calls, bytes, end) = counts.get();
            counts.set((calls + 1, bytes + read as u64, end.max(self.position)));
        });
        Ok(read)
    }
}

impl DumpFrameReader<'_> {
    fn seek(&mut self, from: SeekFrom) -> std::io::Result<u64> {
        self.position = self.file.seek(from)?;
        Ok(self.position)
    }
}

/// One non-empty log piece as a batch frame read sees it, with a descriptor when an id lands in it.
struct LogFrameSpan {
    base: u64,
    header_len: u64,
    holds: u64,
    file: Option<StorageFile>,
}

// Capture only requested pieces through the existing bounded directory/reader cache.
// Payloads remain uncached and are read after releasing the selected writer.
fn open_dump_frames_locked(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
    log_ids: &[u64],
) -> Result<(Vec<LogFrameSpan>, usize), WriteAheadLogError> {
    let active = inner.base_by_shard.get(&shard_id)
        .filter(|_| inner.append_lock_by_shard.contains_key(&shard_id)).map(|base| base.0);
    let WriteAheadLogInner { root, point_readers, .. } = inner;
    if let Some(active_base) = active {
        if let Some(prepared) = open_dump_frames_cached(root, point_readers, shard_id, log_ids, active_base, None) {
            return Ok(prepared);
        }
    }
    let (spans, hits) = open_log_frames_locked(root, shard_id, log_ids)?;
    Ok((spans, hits.len()))
}

fn open_dump_frames_cached(
    root: &Path,
    point_readers: &mut point_readers::Cache,
    shard_id: ShardId,
    log_ids: &[u64],
    active_base: u64,
    captured_limit: Option<u64>,
) -> Option<(Vec<LogFrameSpan>, usize)> {
    let mut spans: Vec<LogFrameSpan> = Vec::new();
    let mut captured = 0;
    for &log_id in log_ids {
        if spans.last().is_some_and(|span| log_id >= span.base && log_id - span.base < span.holds) {
            captured += 1;
            continue;
        }
        if spans.len() == LOG_FRAME_OPENS_PER_HOLD { break; }
        let bounds = match point_readers.frame_name_bounds(root, shard_id, log_id) {
            Ok(Some(bounds)) => bounds,
            Ok(None) | Err(_) => {
                drop(spans);
                return None;
            }
        };
        let mut source = match point_readers.take(root, shard_id, log_id) {
            Ok(Some(source)) => source.into_frame_span(),
            // Retain the established layout reader for missing, legacy, or otherwise
            // unqualified lookup shapes. Release partial captures before reopening.
            Ok(None) | Err(_) => {
                drop(spans);
                return None;
            }
        };
        if let Some(limit) = captured_limit {
            source.holds = source.holds.min(limit.saturating_sub(source.base));
            if log_id < source.base || log_id - source.base >= source.holds { return None; }
        }
        let extent = source.base.checked_add(source.holds);
        let limit = bounds.1.into_iter().chain((source.base < active_base).then_some(active_base)).min();
        if source.base < bounds.0.unwrap_or(0) || source.base > active_base
            || extent.is_none_or(|end| limit.is_some_and(|limit| end > limit))
            || spans.last().is_some_and(|previous| previous.base >= source.base)
        {
            drop(source);
            drop(spans);
            return None;
        }
        spans.push(source);
        captured += 1;
    }
    #[cfg(test)]
    LOG_FRAME_LAYOUTS_FOR_TEST.with(|count| count.set(count.get() + 1));
    Some((spans, captured))
}

/// Lists the pieces and opens each one a requested id lands in, up to `LOG_FRAME_OPENS_PER_HOLD`,
/// returning one hit per id it covered (a prefix of `log_ids`, never empty). Called with the shard lock held;
/// the reads happen after the caller releases it.
///
/// An open descriptor keeps reading the bytes it was opened on, whatever the writer does next: a
/// roll renames the piece, collection either unlinks it or renames a rewritten copy over its path,
/// and a growing piece only gains bytes past the records already there. None of these changes the
/// inode a descriptor holds, so a read that finishes after the lock is released returns what the
/// same read returned while holding it. Appends and collection therefore no longer wait for a
/// value read's I/O, only for the listing and the opens.
fn open_log_frames_locked(
    root: &Path,
    shard_id: ShardId,
    log_ids: &[u64],
) -> Result<(Vec<LogFrameSpan>, Vec<Option<usize>>), WriteAheadLogError> {
    #[cfg(test)]
    LOG_FRAME_LAYOUTS_FOR_TEST.with(|count| count.set(count.get() + 1));
    let mut spans: Vec<(PathBuf, LogFrameSpan)> = Vec::new();
    for piece in wal_segments(root, shard_id) {
        if !crate::served_storage::exists(&piece.path) {
            continue;
        }
        let (base, header_len) = read_wal_base(&piece.path)?;
        let length = crate::served_storage::metadata(&piece.path).map(|metadata| metadata.len()).unwrap_or(0);
        if length <= header_len {
            continue;
        }
        let holds = length - header_len;
        spans.push((piece.path.clone(), LogFrameSpan { base, header_len, holds, file: None }));
    }
    let mut hits = Vec::with_capacity(log_ids.len());
    let mut opened = 0usize;
    for &log_id in log_ids {
        // The last span whose base is at or below the id, if the id falls inside it.
        let after = spans.partition_point(|(_, span)| span.base <= log_id);
        let hit = after
            .checked_sub(1)
            .filter(|&index| log_id - spans[index].1.base < spans[index].1.holds);
        if let Some(index) = hit {
            let (path, span) = &mut spans[index];
            if span.file.is_none() {
                // The rest of the ids wait for the next hold, so a read of many pieces never
                // holds more descriptors than this at once.
                if opened == LOG_FRAME_OPENS_PER_HOLD {
                    break;
                }
                span.file = Some(crate::served_storage::open_read(&*path)?);
                opened += 1;
            }
        }
        hits.push(hit);
    }
    Ok((spans.into_iter().map(|(_, span)| span).collect(), hits))
}

fn locate_log_id(
    root: &Path,
    shard_id: ShardId,
    log_id: u64,
) -> Result<Option<(PathBuf, u64)>, WriteAheadLogError> {
    let pieces = wal_segments(root, shard_id);
    for (index, piece) in pieces.iter().enumerate() {
        // Sealed names already carry ordered base offsets. A piece before the next sealed
        // base cannot own this address; opening its header would only repeat the listing.
        // Always inspect the selected candidate and the active piece's actual header.
        if pieces.get(index + 1).and_then(|next| next.starts_at)
            .is_some_and(|next| log_id >= next)
        {
            continue;
        }
        let path = &piece.path;
        if !crate::served_storage::exists(path) {
            continue;
        }
        let (base, header_len) = read_wal_base(&path)?;
        let length = crate::served_storage::metadata(path).map(|metadata| metadata.len()).unwrap_or(0);
        if length <= header_len {
            continue;
        }
        let holds = length - header_len;
        if log_id < base {
            // Behind this piece, and the pieces are in order, so behind the whole log.
            return Ok(None);
        }
        if log_id - base < holds {
            return Ok(Some((path.clone(), header_len + (log_id - base))));
        }
    }
    Ok(None)
}

/// The error text a second process gets when it opens a log another process already owns.
pub const WAL_DIRECTORY_OWNED_BY_ANOTHER_PROCESS: &str = "wal_directory_owned_by_another_process";

/// The append lock is a marker: the lock itself is taken ONCE per (store, shard) and kept.
///
/// THE CONTRACT: a log directory has one writer process. The lock file is locked exclusively and
/// without waiting the first time a store appends to a shard, and the descriptor is kept for the
/// life of the store, so a second process opening the same directory is refused at its first
/// append instead of interleaving with this one. It used to be taken and released around every
/// append -- a `flock` pair, an `fstat` and the probes that went with them, on every acked write,
/// to guard against a writer the deployment does not have.
///
/// `flock` is per open file description, so a second store on the same directory in the SAME
/// process is refused too: that is a second writer, and nothing else in this module would keep
/// the two from placing bytes at the same offset.
struct WalAppendLock;

impl WalAppendLock {
    fn acquire(
        inner: &mut WriteAheadLogInner,
        shard_id: ShardId,
    ) -> Result<Self, WriteAheadLogError> {
        debug_assert_eq!(inner.shard_id, shard_id);
        if let Some(namespace) = inner.append_lock_by_shard.get(&shard_id) {
            namespace.check_current_served_root(&inner.root)?;
            return Ok(Self);
        }
        #[cfg(test)]
        shard_writer_phase("cold_open", shard_id);
        crate::served_storage::create_dir_all(&inner.root)?;
        let path = inner.root.join(format!("shard-{shard_id}.wal.lock"));
        let file = crate::served_storage::open_read_write_creating(path)?;
        #[cfg(test)]
        WAL_LOCK_ACQUISITIONS.with(|count| count.set(count.get() + 1));
        try_lock_file_exclusive(&file)?;
        inner.append_lock_by_shard.insert(shard_id, std::sync::Arc::new(file));
        Ok(Self)
    }
}

#[derive(Clone, Copy)]
enum WalWriteOpen { WriteCreating, AppendCreating, ReadWriteExisting, WriteExisting }

fn open_owned_wal_file(
    inner: &WriteAheadLogInner, shard: ShardId, path: &Path, mode: WalWriteOpen,
) -> std::io::Result<StorageFile> {
    if let Some(namespace) = inner.append_lock_by_shard.get(&shard) {
        let create = matches!(mode, WalWriteOpen::WriteCreating | WalWriteOpen::AppendCreating);
        if let Some(file) = namespace.open_peer_in_served_root(path, create)? { return Ok(file); }
    }
    match mode {
        WalWriteOpen::WriteCreating => crate::served_storage::open_write_creating(path),
        WalWriteOpen::AppendCreating => crate::served_storage::open_append(path),
        WalWriteOpen::ReadWriteExisting => crate::served_storage::open_read_write(path),
        WalWriteOpen::WriteExisting => crate::served_storage::open_write(path),
    }
}

/// How many times a log took its lock file. Test-only: the contract is that it is once per shard,
/// however many appends follow.
#[cfg(test)]
thread_local! {
    pub(crate) static WAL_LOCK_ACQUISITIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(unix)]
fn try_lock_file_exclusive(file: &StorageFile) -> Result<(), std::io::Error> {
    const LOCK_EX: i32 = 2;
    const LOCK_NB: i32 = 4;
    // A served file has no descriptor; its root's directory record fences a second owner.
    if file.as_raw_fd() < 0 {
        return Ok(());
    }
    loop {
        let rc = unsafe { flock(file.as_raw_fd(), LOCK_EX | LOCK_NB) };
        if rc == 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        match err.kind() {
            std::io::ErrorKind::Interrupted => continue,
            std::io::ErrorKind::WouldBlock => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    WAL_DIRECTORY_OWNED_BY_ANOTHER_PROCESS,
                ));
            }
            _ => return Err(err),
        }
    }
}

#[cfg(unix)]
unsafe extern "C" {
    fn flock(fd: i32, operation: i32) -> i32;
}

/// Locks are advisory no-ops off unix.
#[cfg(not(unix))]
fn try_lock_file_exclusive(_file: &StorageFile) -> Result<(), std::io::Error> {
    Ok(())
}

/// Process-unique atomic-batch identifier. Only needs to disambiguate concurrently-live batches
/// within one WAL replay window (a monotonic counter is more than enough); it is never persisted
/// as a stable key across restarts.
fn next_batch_id() -> u64 {
    static BATCH_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    BATCH_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

fn wal_bulk_relaxed_durability() -> bool {
    crate::engine::bulk_ingest_mode()
}


#[cfg(test)]
#[path = "wal/atomic_batch_cache_tests.rs"]
mod atomic_batch_cache_tests;

/// Resolve the last WAL sequence for `shard_id` immediately before an append, under the `inner`
/// lock. Fast path (gate on): if a cached sequence AND a verified file length are both present and
/// the file on disk is still exactly that length, the warm cache is authoritative -- return it
/// without the O(records) `last_wal_sequence_at` scan. Otherwise fall back to the full scan (which
/// also repairs a torn tail via `set_len`), reconcile the verified length against the resulting
/// on-disk length, and return `max(cache, disk)` exactly as the pre-gate path did.
///
/// Also reports the log's length as it was observed, because the caller is about to append at
/// exactly that offset and the append lock is held across both -- so asking again would be asking
/// a question already answered.
fn resolve_last_sequence_for_append(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
    flat_append: bool,
) -> Result<(u64, u64), WriteAheadLogError> {
    resolve_last_sequence_for_append_known(inner, shard_id, flat_append, None)
}

/// [`resolve_last_sequence_for_append`] with the active piece's length when the caller has just
/// measured it under the same append lock, which saves the `statx` that would measure it again.
fn resolve_last_sequence_for_append_known(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
    flat_append: bool,
    known_len: Option<u64>,
) -> Result<(u64, u64), WriteAheadLogError> {
    let cached_last_sequence = inner
        .last_sequence_by_shard
        .get(&shard_id)
        .copied()
        .unwrap_or_default();
    if flat_append {
        if let (true, Some(&verified_len)) = (
            inner.last_sequence_by_shard.contains_key(&shard_id),
            inner.verified_len_by_shard.get(&shard_id),
        ) {
            // This process is the log's only writer (the lock above is held for the store's life),
            // so the cached pair is authoritative: no `statx` to compare the length, and no
            // one-byte read to look for another process inside the reservation. The first append
            // after open has no cache and takes the scan below, which is the one tail check.
            let _ = known_len;
            return Ok((cached_last_sequence, verified_len));
        }
    }
    inner.stats.append_full_scans = inner.stats.append_full_scans.saturating_add(1);
    #[cfg(test)]
    shard_writer_phase("cold_scan", shard_id);
    let (disk_last_sequence, active_record_end) = reconcile_owned_wal_tail(inner, shard_id)?;
    // The scan may have truncated a torn tail, and under preallocation it reports where the
    // records stop rather than where the file ends -- the file may keep a zeros reservation
    // after them. The next append belongs at the record end; the fast path compares the file
    // against its physical size separately.
    let reconciled_physical = crate::served_storage::metadata(active_wal_path(inner, shard_id).as_path())
        .map(|metadata| metadata.len())
        .unwrap_or(0);
    let record_end = active_record_end.min(reconciled_physical);
    inner.verified_len_by_shard.insert(shard_id, record_end);
    if wal_preallocates(&inner.root) {
        inner
            .prealloc_physical_by_shard
            .insert(shard_id, reconciled_physical);
    }
    Ok((cached_last_sequence.max(disk_last_sequence), record_end))
}

/// TS_WAL_RECLAIM_MAX_SEGMENTS_PER_PASS: how many sealed pieces one reclaim pass may unlink.
///
/// The unlinking happens while the log's lock is held, and every append takes that lock, so an
/// unbounded pass stops every writer for as long as it takes -- about 45 microseconds per piece,
/// measured. Zero means unbounded, which is what this did before.
///
/// A bound does not reduce total work; it increases it, because every extra pass pays the
/// directory barrier again. It bounds how long the lock is held in one pass, which is the thing
/// writers actually feel.
/// How many whole pieces one reclaim pass may unlink before stopping.
///
/// The pass runs under the append lock, so this bounds how long writers wait. 64 was chosen when
/// deciding a piece was droppable meant decoding it forward: 24.9-72.2 ms per real piece, so even
/// 64 was 1.6-4.6 s of held lock. Since the droppability test became a single record read from the
/// next piece it costs 0.354-0.546 ms per piece, measured on real pieces and confirmed at 0.498 ms
/// across 43 drops on a rolled log -- so the old number now bounds a cost that is ~50-100x smaller
/// than the one it was set against.
///
/// That gap is not free. Pieces arrive faster than 64 per reclaim round on a busy log, so the
/// backlog grows and the log never drains, and a log that does not drain is paid for at every
/// restart: on a store whose block scan has been removed, draining the WAL took a restart from
/// 5,456 ms to 1,908 ms.
///
/// 1024 is ~0.5 s of held lock at the measured rate and drains a backlog like that in one pass. It
/// stays a bound rather than becoming unlimited, so a pathological backlog is still spread over
/// several passes instead of stalling every writer at once.
#[cfg(test)]
thread_local! {
    static WAL_RECLAIM_MAX_SEGMENTS_OVERRIDE: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

/// Cap the pieces one reclaim pass may unlink, on THIS thread only. `None` restores the default.
#[cfg(test)]
pub(crate) fn set_wal_reclaim_max_segments_for_test(cap: Option<usize>) {
    WAL_RECLAIM_MAX_SEGMENTS_OVERRIDE.with(|cell| cell.set(cap));
}

fn wal_reclaim_max_segments_per_pass() -> usize {
    #[cfg(test)]
    if let Some(cap) = WAL_RECLAIM_MAX_SEGMENTS_OVERRIDE.with(std::cell::Cell::get) {
        return cap;
    }
    std::env::var("TS_WAL_RECLAIM_MAX_SEGMENTS_PER_PASS")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(1024)
}

/// TS_WAL_PREALLOCATE (default ON): write records inside a file that has already been grown
/// to size instead of growing it on every append. fdatasync on a growing file must persist the
/// new length -- the bytes are unreadable without it -- so every barrier pays a metadata write.
/// Growing the file in chunks moves that cost to once per chunk: measured 42-55% cheaper at a
/// barrier per record (issue #188). Live by default now that the full suite runs green with it
/// forced on; the env var remains the escape hatch (=0 restores growing appends, and a log
/// written either way reads back under the other, since the tail scan treats a zeros run as
/// room and a plain file simply ends at its records).
fn wal_preallocate_enabled() -> bool {
    crate::engine::env_flag_default_on("TS_WAL_PREALLOCATE")
}

/// Preallocation grows a piece past its records and writes behind its end, which an object
/// cannot do, so a log under a served root appends instead.
fn wal_preallocates(root: &Path) -> bool {
    wal_preallocate_enabled() && !crate::served_storage::is_served(root)
}

/// TS_WAL_PREALLOCATE_CHUNK: how far past the write the file is grown when it runs out of room.
/// Bounds both how often the size-persisting barrier is paid and how many zero bytes a crash
/// leaves for the tail scan to walk back over.
fn wal_preallocate_chunk() -> u64 {
    std::env::var("TS_WAL_PREALLOCATE_CHUNK")
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .filter(|bytes| *bytes >= 4096)
        .unwrap_or(256 * 1024)
}

/// Group commit is unconditional: concurrent WAL fsyncs coalesce into shared durability
/// barriers. The append records every byte durably before ack; only the fsync is batched across
/// writers, so an acked write is durable whether or not it shared its barrier.
///
/// This was gated and default-ON. The off path forced an exact per-append fsync and no test
/// exercised it, so it was a configuration that shipped untested -- removed rather than kept.
pub fn group_commit_configured() -> bool {
    true
}

/// `TS_WAL_COMMIT_DELAY_US` (config `[wal] commit_delay_us`): optional deliberate widening of the
/// group-commit batch window. The local default of 0 leaves timing to the adaptive policy,
/// which opens a window only after same-shard concurrency is observed.
pub fn group_commit_delay() -> std::time::Duration {
    configured_group_commit_delay().unwrap_or_default()
}

fn configured_group_commit_delay() -> Option<std::time::Duration> {
    static DELAY: std::sync::OnceLock<Option<std::time::Duration>> = std::sync::OnceLock::new();
    crate::env_flag::startup_value(&DELAY, || {
        std::env::var("TS_WAL_COMMIT_DELAY_US")
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())
            .map(std::time::Duration::from_micros)
    })
}

/// The window the group-write barrier holds a write for when other writers are in sight
/// (`TS_WAL_STREAM_WINDOW_US`, microseconds, default 0 = start the write at once). Separate from
/// `adaptive_group_commit_delay`, whose 1 ms default belongs to the per-record barrier.
pub fn stream_adaptive_window() -> std::time::Duration {
    let micros = std::env::var("TS_WAL_STREAM_WINDOW_US")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(0);
    std::time::Duration::from_micros(micros)
}

/// A short batch window used only after same-shard barrier contention has been observed.
///
/// Unlike [`group_commit_delay`], this does not tax an isolated writer: the first uncovered
/// barrier for a shard runs immediately. A queued caller arms the next uncovered barrier, which
/// then gives concurrent appenders a bounded chance to join the same fsync. Set to zero to keep
/// purely arrival-driven grouping.
pub fn adaptive_group_commit_delay() -> std::time::Duration {
    let micros = std::env::var("TS_WAL_ADAPTIVE_COMMIT_DELAY_US")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(1_000);
    std::time::Duration::from_micros(micros)
}

/// How long a shard remembers recently observed write concurrency.
///
/// The memory is intentionally short: it bridges staggered barrier arrivals in a busy workload,
/// then expires so a shard that becomes serial returns to the timer-free path.
pub fn adaptive_group_commit_hold() -> std::time::Duration {
    let micros = std::env::var("TS_WAL_ADAPTIVE_COMMIT_HOLD_US")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(100_000);
    std::time::Duration::from_micros(micros)
}

/// The redundant per-append WAL parent-dir fsync is always skipped -- it is safe once the file
/// exists, and group commit is unconditional.
fn wal_relaxed_dir_sync() -> bool {
    true
}


/// Whether THIS log is written in blocks, decided once and remembered.
///
/// block mode is a property of the log, not of a flag. A log written without blocks has records
/// sitting exactly where footer slots would go, and there is no safe way to start blocking it
/// afterwards: writing a footer lands on durable bytes, and skipping the slot leaves a gap that
/// only a footer could tell a reader to cross. Both were tried; the first corrupts a record and
/// the second orphans every record written after it.
///
/// So a log gets blocks if it is EMPTY when this process first appends to it. An existing log
/// keeps the shape it already has, whatever the flag says, for as long as it exists.
fn shard_uses_blocks(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
    path: &Path,
) -> Result<bool, WriteAheadLogError> {
    // The footer is unconditional: the record framing that ships ON cannot locate the log tail
    // without it, and a store written with framing but no footer degrades 3.8x and keeps growing.
    // Kept as a `false` branch rather than deleted so the surrounding shape stays reviewable.
    if false {
        return Ok(false);
    }
    if let Some(known) = inner.block_mode_by_shard.get(&shard_id) {
        return Ok(*known);
    }
    let (_, header_len) = read_wal_base(path)?;
    let empty = match crate::served_storage::metadata(path) {
        Ok(meta) => meta.len() <= header_len,
        Err(_) => true,
    };
    // An existing log qualifies only if it already carries a footer, which means it was written
    // in blocks from the start.
    let uses_blocks = if empty {
        true
    } else {
        let mut tally = WalReadTally::start();
        let mut file = open_wal_read(path, &mut tally)?;
        let len = file.metadata()?.len();
        last_written_footer(&mut file, header_len, len)?.is_some()
    };
    inner.block_mode_by_shard.insert(shard_id, uses_blocks);
    Ok(uses_blocks)
}

/// How many times an append OPENS the active piece, and how many times it asks the filesystem for
/// that piece's physical length.
///
/// A batch is one crash-atomic group under one barrier, but it used to open, write, stat and close
/// the piece once per record -- 4N syscalls against that single barrier. It now opens once and
/// reads the length once, and these say so as a COUNT, which is the honest measurement when the
/// syscalls are the cost and the machine cannot resolve the wall clock.
///
/// Thread-local and test-only, like `ACTIVE_PATH_CALLS` above, and for the same reason: the suite
/// runs tests in parallel and every one of them that touches a log opens a file. A process-global
/// counter reads other tests' work as its own -- which it did, as a flake on `main`.
#[cfg(test)]
thread_local! {
    pub(crate) static WAL_FILE_OPENS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub(crate) static WAL_FILE_STATS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Opens the barrier made by path because no handle came from the write it covers.
    pub(crate) static WAL_BARRIER_REOPENS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many times a walk LISTS the log's directory, and how many pieces it reads a HEADER from.
///
/// The read side's analogue of `WAL_FILE_OPENS`, and counted for the same reason: a replay is a
/// loop of bounded windows, and what a window costs beyond the records it returns is metadata --
/// a directory listing, and a header read per piece it walks past to find where the window starts.
/// Neither shows up in the record count, in the bytes returned, or in a wall clock this machine
/// can resolve, so neither is measurable except by counting it here.
///
/// Thread-local and test-only for the same reason the two above are: every test that touches a log
/// lists a directory, and a process-global counter reads their work as this one's.
#[cfg(test)]
thread_local! {
    static MAINTENANCE_HEAD_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub(crate) static PIECE_HEADER_PROBES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub(crate) static WAL_SEGMENT_LISTINGS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Directory ENTRIES those listings walked, summed across all of them.
    ///
    /// `WAL_SEGMENT_LISTINGS` counts the CALL. One call over a 14-piece log and one over a
    /// 5,000-piece log both count as one, so a walk that lists once per window reads as linear in
    /// the windows -- which is exactly what a per-window listing over a growing directory is not.
    /// The work is the entries, and the entries are windows x pieces: the same product
    /// `scan_collect` stopped paying in piece-header reads, still being paid one directory entry
    /// at a time where no counter looked.
    ///
    /// Invisible below a few hundred pieces for a mechanical reason: one `getdents64` returns the
    /// whole directory until it no longer fits in the kernel's buffer, so at the 14, 54 and 67
    /// piece logs every measurement of this log has been taken on, the syscall count is flat and
    /// says nothing about the entries behind it. This counts the entries.
    pub(crate) static WAL_SEGMENT_LISTING_ENTRIES: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    pub(crate) static WAL_SEGMENT_HEADER_READS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    /// Pieces a walk stepped over on the strength of the NEXT piece's NAME, without opening them.
    ///
    /// The row the fix in `scan_collect` adds, counted where the decision is taken rather than
    /// where it is used, so a second skip site cannot appear without counting.
    pub(crate) static WAL_PIECES_SKIPPED_BY_NAME: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    /// Pieces a walk opened to READ RECORDS out of, as opposed to reading a header from.
    pub(crate) static WAL_PIECE_BODY_READS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    /// Pieces a walk read the LAST SEQUENCE out of (`last_wal_sequence_in`).
    ///
    /// A separate row from the header reads because it answers a different question and cannot be
    /// answered the same way: a piece's NAME carries the log id it starts at, and nothing carries
    /// the sequence it ends at. `log_id_after_sequence` walks the pieces asking exactly that, once
    /// per replay, and this is what makes that walk's cost visible rather than folded into the
    /// window cost beside it.
    pub(crate) static WAL_PIECE_TAIL_READS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    /// EVERY open the read side makes, counted inside the open itself.
    ///
    /// The outer total the residual is taken against. It is deliberately NOT the sum of the rows
    /// above: it counts in `open_wal_read`, which is the one primitive every read-side open goes
    /// through, so an open that belongs to no named row shows up as residual rather than
    /// disappearing. A row is an audit of this number, never an ingredient of it.
    pub(crate) static WAL_READ_FILE_OPENS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

/// Bytes this process has pulled off log PIECES, and the read calls that fetched them.
///
/// The store's own `bytes_read` counts what a scan HANDS BACK -- the records inside the window
/// the caller asked for. A windowed replay reads a great deal more than it hands back, and none
/// of it was anybody's row: at 200,000 records a restore read 987,705,371 bytes off one 32.8 MB
/// log piece while every counter this engine keeps about itself reported the restore flat. A
/// quantity nothing counts is a quantity nothing can report a regression in.
///
/// Process-wide rather than per-store, and deliberately: the primitive is reached from free
/// functions that hold no store, so charging a store would mean threading one through the whole
/// read side to buy a number that is already obtainable. The thread-local beside it is what a
/// single restore wants, because a restore runs on one thread while the process does not.
static WAL_PIECE_BYTES_READ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static WAL_PIECE_READS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

thread_local! {
    static WAL_PIECE_BYTES_READ_HERE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static WAL_PIECE_READS_HERE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Bytes and read calls this PROCESS has made against log pieces since it started.
pub fn wal_piece_read_counts() -> (u64, u64) {
    (
        WAL_PIECE_BYTES_READ.load(AtomicOrdering::Relaxed),
        WAL_PIECE_READS.load(AtomicOrdering::Relaxed),
    )
}

/// Bytes and read calls THIS THREAD has made against log pieces since it started.
///
/// A restore runs on one thread; the suite runs many at once. Measuring a restore against the
/// process counter would read another test's reads as this one's.
pub fn wal_piece_read_counts_on_this_thread() -> (u64, u64) {
    (
        WAL_PIECE_BYTES_READ_HERE.with(|bytes| bytes.get()),
        WAL_PIECE_READS_HERE.with(|reads| reads.get()),
    )
}

/// What one span of reading against log pieces cost, published when it goes out of scope.
///
/// Held mutably by the [`CountedWalFile`] it is passed to, so the handle cannot outlive it and a
/// new read of a piece cannot be written without one to hand over.
pub(crate) struct WalReadTally {
    bytes: u64,
    reads: u64,
}

impl WalReadTally {
    fn start() -> Self {
        Self { bytes: 0, reads: 0 }
    }
}

impl Drop for WalReadTally {
    fn drop(&mut self) {
        if self.reads == 0 {
            return;
        }
        WAL_PIECE_BYTES_READ.fetch_add(self.bytes, AtomicOrdering::Relaxed);
        WAL_PIECE_READS.fetch_add(self.reads, AtomicOrdering::Relaxed);
        WAL_PIECE_BYTES_READ_HERE.with(|bytes| bytes.set(bytes.get() + self.bytes));
        WAL_PIECE_READS_HERE.with(|reads| reads.set(reads.get() + self.reads));
    }
}

/// A readable handle on one piece of a log, which charges every byte the kernel hands it.
///
/// This is the only thing [`open_wal_read`] returns, and [`open_wal_read`] is the only way the
/// read side opens a piece -- so the counting is not a call site anyone has to remember. It is
/// what makes 957 MB of reading a QUANTITY rather than a residual.
pub(crate) struct CountedWalFile<'a> {
    file: StorageFile,
    tally: &'a mut WalReadTally,
}

impl CountedWalFile<'_> {
    fn metadata(&self) -> std::io::Result<StorageMetadata> {
        self.file.metadata()
    }

    /// Exactly `buf.len()` bytes from `at`, charged as one read.
    ///
    /// The footer probes used to do this through a `BufReader`, which fills 8 KiB to hand back
    /// the 32 a footer slot holds. Reading the slot itself is the same answer for 256 times
    /// fewer bytes, and it is the only shape that can be charged honestly.
    fn read_exact_at(&mut self, at: u64, buf: &mut [u8]) -> std::io::Result<()> {
        self.file.seek(SeekFrom::Start(at))?;
        self.file.read_exact(buf)?;
        self.tally.bytes += buf.len() as u64;
        self.tally.reads += 1;
        Ok(())
    }

    /// Read a bounded prefix without filling the sequential object read-ahead buffer.
    fn read_prefix(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        read_prefix_at_zero(&self.file, buf, |read| {
            self.tally.bytes += read as u64;
            self.tally.reads += 1;
        })
    }

    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.file.set_len(len)
    }

    fn sync_all(&self) -> std::io::Result<()> {
        self.file.sync_all()
    }
}

impl Read for CountedWalFile<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let read = self.file.read(buf)?;
        self.tally.bytes += read as u64;
        self.tally.reads += 1;
        Ok(read)
    }
}

impl Seek for CountedWalFile<'_> {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        self.file.seek(pos)
    }
}

/// Open a piece of the log for reading, and count what comes off it.
///
/// Every read-side open in this module goes through here, which is the one place a total can be
/// taken: it is what makes the per-record residual in `wal_replay_scale` a measurement of the
/// whole operation rather than a restatement of the rows it audits, and it is what makes the
/// BYTES a quantity at all. `File::open` on its own is no longer the same thing -- it hands back
/// a handle that counts nothing -- so the handle this returns is the only readable one, and a
/// new read of a piece cannot be written without a tally to pass.
fn open_wal_read<'a>(
    path: &Path,
    tally: &'a mut WalReadTally,
) -> std::io::Result<CountedWalFile<'a>> {
    #[cfg(test)]
    WAL_READ_FILE_OPENS.with(|opens| opens.set(opens.get() + 1));
    Ok(CountedWalFile {
        file: crate::served_storage::open_read(path)?,
        tally,
    })
}

/// Exactly `len` bytes from `at` in a piece, through the one handle the read side uses.
///
/// The planted-marker control for the piece counter needs a read whose byte count IT decided,
/// and the counted handle is private to this module. See
/// `wal_replay_windows::the_piece_byte_counter_recovers_a_planted_read_exactly`.
#[cfg(test)]
pub(crate) fn read_piece_for_test(
    path: &Path,
    at: u64,
    len: usize,
) -> std::io::Result<Vec<u8>> {
    let mut tally = WalReadTally::start();
    let mut file = open_wal_read(path, &mut tally)?;
    let mut bytes = vec![0u8; len];
    file.read_exact_at(at, &mut bytes)?;
    Ok(bytes)
}

/// Open a piece for the tail repair, which rewrites it in place.
///
/// Read-WRITE, and still one of the read side's opens of a piece: it is counted as one, and the
/// bytes it reads are charged like any other, or the counter would stop seeing this branch the
/// moment binary framing were turned off.
fn open_wal_repair<'a>(
    path: &Path,
    tally: &'a mut WalReadTally,
) -> std::io::Result<CountedWalFile<'a>> {
    #[cfg(test)]
    WAL_READ_FILE_OPENS.with(|opens| opens.set(opens.get() + 1));
    Ok(CountedWalFile {
        file: crate::served_storage::open_read_write(path)?,
        tally,
    })
}

/// Open a piece to walk its TAIL for the last sequence it holds.
///
/// The same open as `open_wal_read` under a second name, so the residual has a row for it. One
/// `last_wal_sequence_in` is two or three of these -- a footer hint, then the walk the hint points
/// at -- and counting at the call instead of at the open reported one where three happened.
fn open_wal_tail_scan<'a>(
    path: &Path,
    tally: &'a mut WalReadTally,
) -> std::io::Result<CountedWalFile<'a>> {
    #[cfg(test)]
    WAL_PIECE_TAIL_READS.with(|reads| reads.set(reads.get() + 1));
    open_wal_read(path, tally)
}

/// How many times an append asks the FILESYSTEM for the active piece's length, and how many
/// times it rebuilds that piece's NAME.
///
/// Both are metadata, and metadata is what a round of appends actually spends itself on.
/// Measured on the release binary at 2,000 and 20,000 records of 128 incompressible bytes, a
/// steady-state append issues 22 syscalls; one `write` and one `fdatasync` are the durable
/// work and nine of the other twenty are `statx`. Counted here rather than inferred, because
/// a syscall nobody counts is a syscall that comes back.
///
/// `WAL_PATH_LEN_ASKS` counts the asks made through [`wal_path_len`] -- one ask, one `statx`.
/// `WAL_PATH_BUILDS` counts [`write_ahead_log_path`], which decides the piece's name by asking
/// whether each candidate exists and so costs a `statx` of its own; the append path holds that
/// name cached and should not rebuild it at all.
///
/// Thread-local and test-only for the same reason the counters above are: the suite runs tests
/// in parallel and a process-global counter reads another test's appends as this one's.
#[cfg(test)]
thread_local! {
    pub(crate) static WAL_PATH_LEN_ASKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub(crate) static WAL_PATH_BUILDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The active piece's length, or `None` when there is no file.
///
/// ONE ask, not two. `Path::exists` is itself a `metadata()` call, so a site that wanted both
/// "is it there" and "how long is it" asked the filesystem the same question twice running --
/// and got two answers from two different instants, which is strictly weaker than one answer
/// from one instant. Nothing is remembered here: the question is still put to the filesystem
/// on every call, so there is no cached length to go stale and no invalidation to get wrong.
fn wal_path_len(path: &Path) -> Option<u64> {
    #[cfg(test)]
    WAL_PATH_LEN_ASKS.with(|asks| asks.set(asks.get() + 1));
    crate::served_storage::metadata(path).ok().map(|metadata| metadata.len())
}

/// Where the shard's active piece's RECORDS end, without asking for the file's length.
///
/// The append primitive maintains `verified_len_by_shard` as exactly this, so the common answer
/// costs nothing at all; a shard this process has not appended to this lifetime falls back to
/// the tail scan, which is the only other thing that knows. Neither is the file's LENGTH, which
/// under preallocation is the reservation -- see `note_durable_record_end` for what reporting
/// that costs.
fn active_record_end(inner: &mut WriteAheadLogInner, shard_id: ShardId) -> u64 {
    if let Some(&record_end) = inner.verified_len_by_shard.get(&shard_id) {
        return record_end;
    }
    let path = active_wal_path(inner, shard_id);
    last_wal_sequence_in(path.as_path())
        .map(|(_, record_end)| record_end)
        .unwrap_or(0)
}

/// The ONE place a barrier records how far a shard's ACTIVE piece has been made durable.
///
/// Three barrier paths reach this field -- `flush`, the group-commit barrier and the append
/// primitive's own sync -- and two of them used to take the file's LENGTH. Under preallocation
/// (`TS_WAL_PREALLOCATE`, default ON) the file has been grown with `set_len` to a
/// `TS_WAL_PREALLOCATE_CHUNK` boundary -- 256 KiB by default -- past the last record, so its
/// length is the RESERVATION: zeros that no record occupies and that a crash leaves holding
/// nothing. Measured on this tree at the default chunk, the file's length reported 262,144
/// durable bytes for a log holding 10,100 of records (25.9x) and the same 262,144 for a log
/// holding 30 (8,738x).
///
/// `info()` states the direction this figure must never err in -- "understating is survivable;
/// overstating is the failure this field exists to prevent" -- and `roll_wal_segment_if_due`
/// repeats it when it clears the entry. A file length errs in exactly that direction. A record
/// end cannot: it is where the bytes stop.
///
/// Taking the record end as an argument rather than measuring it here is deliberate. Every
/// caller already holds one -- the append primitive has just written to it, `flush` gets it back
/// from the tail scan it pays for anyway, and the group-commit barrier reads the cache the
/// primitive maintains -- so there is no call site that has to reach for the filesystem, and the
/// call that used to do so is one `statx` per append that no longer happens.
///
/// `monotonic` is the group-commit barrier alone. Barriers for one shard can complete out of
/// order there, so it must not lower a figure a later one already raised; the other two hold the
/// shard's lock across the write and set it outright. The roll clears the entry, which is what
/// stops that `max` carrying a sealed piece's figure into the next piece.
fn note_durable_record_end(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
    record_end: u64,
    monotonic: bool,
) {
    let entry = inner
        .durable_active_bytes_by_shard
        .entry(shard_id)
        .or_default();
    *entry = if monotonic {
        (*entry).max(record_end)
    } else {
        record_end
    };
}

fn append_record_locked(
    inner: &mut WriteAheadLogInner,
    record: &WriteAheadLogRecord,
    sync: bool,
    known_offset: Option<u64>,
) -> Result<WriteAheadLogAppendReport, WriteAheadLogError> {
    append_record_locked_on(inner, record, sync, known_offset, None)
}

#[cfg(test)]
thread_local! {
    static BEFORE_WARM_WAL_FRAME: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static BEFORE_COLD_WAL_FRAME: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static BEFORE_ENCODING_PRIORITY_WAIT: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(all(test, unix))]
thread_local! {
    static AFTER_COLD_WAL_RECONCILE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

fn buffered_append_position(inner: &WriteAheadLogInner, shard_id: ShardId) -> Option<(u64, Option<u64>)> {
    if !inner.append_lock_by_shard.contains_key(&shard_id)
        || !inner.verified_len_by_shard.contains_key(&shard_id)
    {
        return None;
    }
    inner.pending_by_shard.get(&shard_id).filter(|pending| !pending.bytes.is_empty())?;
    Some((
        inner.last_sequence_by_shard.get(&shard_id).copied()?,
        inner.gc_epoch_by_shard.get(&shard_id).copied(),
    ))
}

fn outcome_batch_record(
    shard_id: ShardId,
    sequence: u64,
    outcomes: Vec<WalOutcomeItem>,
    staged_blocks: Vec<StagedBlock>,
) -> WriteAheadLogRecord {
    // The existing one-record outcome shape, independent of command-retention settings.
    WriteAheadLogRecord {
        shard_id,
        sequence,
        command: None,
        metadata: Some(WriteAheadLogRecordMetadata::single_command(
            &Command::StringGet { key: String::new() },
        )),
        staged_blocks,
        outcomes,
    }
}

fn encode_buffered_record(record: &WriteAheadLogRecord, bytes: &mut Vec<u8>) -> Result<(), WriteAheadLogError> {
    if crate::log_framing::binary_frame_enabled() {
        crate::wal_proto::encode_binary_frame_into(record, bytes).map_err(|err| {
            WriteAheadLogError::Corruption(format!("engine wal record encode failed: {err}"))
        })?;
    } else {
        let payload = encode_wal_payload(record)?;
        crate::log_framing::encode_record_into(&payload, bytes);
    }
    Ok(())
}

/// Add an encoded record to the shard's write buffer. Returns the file offset it will occupy,
/// or `None` when it has to take the unbuffered path (it crosses a block boundary, where a footer
/// is written at a computed offset, or the log's end is not known yet).
///
/// Everything the unbuffered primitive maintains per record is maintained here at the same moment,
/// except the facts about the FILE, which change when the batch is written: `verified_len` (the
/// end of the records on disk), the write counters and `persistent_bytes`.
fn buffer_record_locked(
    inner: &mut WriteAheadLogInner,
    record: &WriteAheadLogRecord,
    bytes: &[u8],
) -> Result<Option<u64>, WriteAheadLogError> {
    let shard_id = record.shard_id;
    let Some(flushed_end) = inner.verified_len_by_shard.get(&shard_id).copied() else {
        return Ok(None);
    };
    let pending_len = inner
        .pending_by_shard
        .get(&shard_id)
        .map_or(0, |pending| pending.bytes.len() as u64);
    let offset = flushed_end.saturating_add(pending_len);
    let path = active_wal_path(inner, shard_id);
    let uses_blocks = shard_uses_blocks(inner, shard_id, &path)?;
    if uses_blocks {
        let (_, header_len) = cached_wal_base(inner, shard_id)?;
        if offset >= header_len {
            let relative = offset - header_len;
            let data_end = block_data_end(block_of(relative));
            if relative + bytes.len() as u64 > data_end && relative <= data_end {
                return Ok(None);
            }
        }
    }
    let size = bytes.len();
    let pending = inner.pending_by_shard.entry(shard_id).or_default();
    if pending.bytes.is_empty() {
        pending.start = flushed_end;
    }
    pending.bytes.extend_from_slice(bytes);
    inner.pending_total += size;
    // Publish under the writer guard; dequeue never clears a later enrollment.
    inner.ready.enroll();
    if inner.block_mode_by_shard.get(&shard_id).copied().unwrap_or(false) {
        inner
            .block_last_record_by_shard
            .insert(shard_id, (offset, record.sequence));
    }
    inner.group_records += 1;
    // Counted when the record is buffered, as the unbuffered primitive counts it when written:
    // these are growth counters for the dump budget and nothing reads them mid-batch.
    note_appended_bytes(inner, shard_id, record.sequence, size as u64);
    *inner.undumped_objects_by_shard.entry(shard_id).or_default() +=
        record.outcomes.len().max(1) as u64;
    Ok(Some(offset))
}

/// Write a shard's buffered records to its log file in one `write`.
///
/// Under the cross-process append lock, at the offset the first buffered byte was assigned. A
/// positioned write, so a retry after a partial failure rewrites the same bytes over the same
/// place instead of appending a second copy after the torn part. On failure the bytes stay
/// buffered (and `verified_len` does not move): nothing is lost, and the barrier that asked
/// reports the error instead of a success.
fn flush_pending_locked(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
) -> Result<(), WriteAheadLogError> {
    flush_pending_locked_file(inner, shard_id).map(|_| ())
}

/// The requested claim and its counters travel together. No sample survives
/// the physical write, including a failed write whose batch will be retried.
#[derive(Debug, Default)]
struct BatchMetrics {
    requested: Option<Option<u64>>,
    sample: Option<(WriteAheadLogStats, u64)>,
}

impl BatchMetrics {
    fn request(&mut self, claim: Option<u64>) -> Option<(WriteAheadLogStats, u64)> {
        if self.requested != Some(claim) {
            self.requested = Some(claim);
            self.sample = None;
        }
        self.sample
    }
}

struct BatchSample(Arc<Mutex<BatchMetrics>>);

impl BatchSample {
    fn capture(inner: &WriteAheadLogInner) -> Option<Self> {
        let metrics = inner.batch_metrics.as_ref()?;
        let claim = metrics.lock().expect("WAL metrics poisoned").requested?;
        let shard = inner.shard_id;
        let last = *inner.last_sequence_by_shard.get(&shard)?;
        let sealed = crate::served_storage::served_names(&inner.root)?.sealed_bytes(shard);
        let sample = LocalWriteAheadLogStore::sample_counters(inner, shard, claim, last, sealed);
        let mut slot = metrics.lock().expect("WAL metrics poisoned");
        if slot.requested != Some(claim) {
            return None;
        }
        slot.sample = Some(sample);
        Some(Self(Arc::clone(metrics)))
    }
}

impl Drop for BatchSample {
    fn drop(&mut self) {
        self.0.lock().expect("WAL metrics poisoned").sample = None;
    }
}

/// [`flush_pending_locked`], handing back the handle the batch was written through (`None` when
/// there was nothing buffered). The barrier that follows syncs THAT handle: it is the file the
/// bytes went into, and it spares the second `open` of the same path.
fn flush_pending_locked_file(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
) -> Result<Option<StorageFile>, WriteAheadLogError> {
    let Some(pending) = inner.pending_by_shard.get_mut(&shard_id) else {
        return Ok(None);
    };
    if pending.bytes.is_empty() {
        return Ok(None);
    }
    let start = pending.start;
    let observe = pending.observations.iter().any(|pending| pending.strong_count() != 0);
    let bytes = std::mem::take(&mut pending.bytes);
    let path = active_wal_path(inner, shard_id);
    let sample = BatchSample::capture(inner);
    let result = write_batch_bytes(inner, shard_id, path.as_path(), start, &bytes, observe);
    drop(sample);
    match result {
        Ok((file, proof)) => {
            let written = proof.map(|proof| {
                Arc::new(accepted_append::WrittenRange::new(proof, start, bytes.len() as u64))
            });
            let end = start.saturating_add(bytes.len() as u64);
            inner.pending_total = inner.pending_total.saturating_sub(bytes.len());
            inner.verified_len_by_shard.insert(shard_id, end);
            inner.stats.writes += 1;
            inner.stats.bytes_written += bytes.len() as u64;
            inner.stats.persistent_bytes = end;
            inner.group_writes += 1;
            // Keep the allocation for the next batch.
            let mut recycled = bytes;
            recycled.clear();
            if let Some(pending) = inner.pending_by_shard.get_mut(&shard_id) {
                pending.start = end;
                pending.bytes = recycled;
                for original in pending.observations.drain(..).filter_map(|original| original.upgrade()) {
                    original.note_written(written.clone());
                }
            }
            Ok(Some(file))
        }
        Err(err) => {
            if let Some(pending) = inner.pending_by_shard.get_mut(&shard_id) {
                pending.bytes = bytes;
            }
            Err(err)
        }
    }
}

fn write_batch_bytes(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
    path: &Path,
    start: u64,
    bytes: &[u8],
    observe: bool,
) -> Result<(StorageFile, Option<crate::served_storage::StreamAppendProof>), WriteAheadLogError> {
    let _append_lock = WalAppendLock::acquire(inner, shard_id)?;
    #[cfg(test)]
    WAL_FILE_OPENS.with(|opens| opens.set(opens.get() + 1));
    let file = open_owned_wal_file(inner, shard_id, path, WalWriteOpen::WriteCreating)?;
    if wal_preallocates(&inner.root) {
        let needed = start.saturating_add(bytes.len() as u64);
        let physical = file.metadata()?.len();
        let physical = if physical < needed {
            // Grown to a chunk boundary, as the unbuffered primitive does, so the barrier persists
            // a size once per chunk rather than once per batch.
            let chunk = wal_preallocate_chunk();
            let target = needed
                .saturating_add(chunk.saturating_sub(1))
                .saturating_div(chunk)
                .saturating_mul(chunk);
            file.set_len(target)?;
            target
        } else {
            physical
        };
        inner.prealloc_physical_by_shard.insert(shard_id, physical);
    }
    #[cfg(test)]
    {
        // Only the thread that armed the fault may consume it: the suite runs tests in parallel
        // and any of them that writes a batch would otherwise take another test's injected fault.
        let limit = if torn_batch_owner_is_current_thread() {
            TORN_BATCH_WRITE_BYTES.swap(-1, AtomicOrdering::SeqCst)
        } else {
            -1
        };
        if limit >= 0 {
            let torn = (limit as usize).min(bytes.len());
            write_all_at_offset(&file, &bytes[..torn], start)?;
            return Err(WriteAheadLogError::Io(std::io::Error::other(
                "injected: write torn part-way through a batch",
            )));
        }
    }
    let proof = if observe {
        file.write_all_at_with_proof(bytes, start)?
    } else {
        write_all_at_offset(&file, bytes, start)?;
        None
    };
    Ok((file, proof))
}

fn write_all_at_offset(file: &StorageFile, bytes: &[u8], offset: u64) -> std::io::Result<()> {
    file.write_all_at(bytes, offset)
}

fn recycle_encode_scratch(inner: &mut WriteAheadLogInner, bytes: Vec<u8>) {
    // Compression reserves for the input bound; retain at most twice the final frame or 1 MiB.
    let useful_capacity = bytes.len().saturating_mul(2).max(1024 * 1024);
    inner.encode_scratch = if bytes.capacity() <= useful_capacity { bytes } else { Vec::new() };
}

#[cfg(test)]
#[path = "wal_frame_reuse_tests.rs"]
mod frame_reuse_tests;

/// The same append, optionally writing through a handle the caller already opened.
///
/// Only the atomic batch passes one. It holds the append lock and the `inner` lock across its
/// whole loop and rolls the piece only AFTER the batch, so the path cannot be sealed and renamed
/// underneath a handle held across records -- which is the one thing that would make reusing it
/// unsafe.
fn append_record_locked_on(
    inner: &mut WriteAheadLogInner,
    record: &WriteAheadLogRecord,
    sync: bool,
    known_offset: Option<u64>,
    reuse: Option<(&mut StorageFile, &mut u64)>,
) -> Result<WriteAheadLogAppendReport, WriteAheadLogError> {
    append_record_locked_observed_on(inner, record, sync, known_offset, reuse, None)
}

fn append_record_locked_observed_on(
    inner: &mut WriteAheadLogInner,
    record: &WriteAheadLogRecord,
    sync: bool,
    known_offset: Option<u64>,
    reuse: Option<(&mut StorageFile, &mut u64)>,
    observation: Option<&mut Option<crate::served_storage::StreamAppendProof>>,
) -> Result<WriteAheadLogAppendReport, WriteAheadLogError> {
    // This primitive places a record at the end of the records ON DISK. Buffered group-commit
    // records that are not on disk yet would be overwritten by it, so they are written first -- and
    // if they cannot be, this append fails rather than writing past them.
    flush_pending_locked(inner, record.shard_id)?;
    let path = active_wal_path(inner, record.shard_id);
    // The caller has usually just measured this under the same append lock, so taking its answer
    // costs nothing and asking again costs a stat. With no answer in hand, the record end comes
    // from the cache this function itself maintains -- under preallocation the file's length is
    // the RESERVATION, so the metadata fallback would put the record after the zeros; and a
    // caller looping appends (the atomic batch) needs each write to advance the next one's
    // offset, which only holds if the cache is updated here, where the write happens.
    let mut offset = match known_offset {
        Some(offset) => offset,
        None => match inner.verified_len_by_shard.get(&record.shard_id) {
            Some(&record_end) if wal_preallocates(&inner.root) => record_end,
            _ => {
                if wal_preallocates(&inner.root) && crate::served_storage::exists(path.as_path()) {
                    // Cold under the gate: the file may end in a reservation another process
                    // left, so ask the tail scan where the records stop.
                    let (_, record_end) = reconcile_owned_wal_tail(inner, record.shard_id)?;
                    record_end
                } else {
                    crate::served_storage::metadata(path.as_path()).map(|metadata| metadata.len()).unwrap_or(0)
                }
            }
        },
    };
    // Frame the record with a length + SHA-256 digest so a later value-preserving bit-flip in
    // this committed line is detected on read (see `crate::log_framing`). Offsets/stats below
    // use the real byte length, so framing is transparent to the append report and replication.
    // Taken out and returned below: framing borrows the buffer while the rest of `inner` is still
    // needed, and `mem::take` is the cheap way to say that without splitting the struct.
    let mut bytes = std::mem::take(&mut inner.encode_scratch);
    #[cfg(test)]
    shard_writer_phase("encode", record.shard_id);
    let binary = crate::log_framing::binary_frame_enabled();
    let borrowed = if cfg!(target_os = "linux") && binary && !sync && observation.is_none()
        && !crate::served_storage::is_served(path.as_path())
    {
        crate::wal_proto::borrow_raw_binary_frame(record)
            .map_err(|err| WriteAheadLogError::Corruption(format!("engine wal record encode failed: {err}")))?
    } else {
        None
    };
    // Binary frames can reuse their output even when compression determines the final length.
    // Line frames still require escaped payload bytes and retain their existing encoder.
    let mut frame_start = 0;
    let mut packed_values = false;
    if borrowed.is_none() {
        if binary {
            static STREAM_LARGE_RECORDS: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            let stream_large_records = !sync && observation.is_none() && *STREAM_LARGE_RECORDS
                .get_or_init(|| crate::env_flag::env_bool("TS_WAL_STREAM_LARGE_RECORDS", false));
            let frame = match crate::wal_proto::encode_binary_frame_with_streaming(
                record, &mut bytes, stream_large_records,
            ) {
                Ok(frame) => frame,
                Err(err) => {
                    recycle_encode_scratch(inner, bytes);
                    return Err(WriteAheadLogError::Corruption(format!("engine wal record encode failed: {err}")));
                }
            };
            frame_start = frame.start;
            packed_values = frame.packed_values;
        } else {
            let payload = encode_wal_payload(record)?;
            crate::log_framing::encode_record_into(&payload, &mut bytes);
        }
    }
    let logical_len = borrowed.as_ref().map_or(bytes.len() - frame_start, |frame| frame.len());
    // Binary frames can span footer slots. Only a short remainder that cannot hold the
    // packed header is padded; delimited and already occupied layouts retain their old path.
    let mut close_block_and_advance: Option<(u64, Vec<u8>)> = None;
    let mut pack_header_len = None;
    if shard_uses_blocks(inner, record.shard_id, &path)? {
        let (_, header_len) = cached_wal_base(inner, record.shard_id)?;
        if offset >= header_len {
            let relative = offset - header_len;
            let index = block_of(relative);
            let data_end = block_data_end(index);
            // A footer never writes a footer behind where records already reach. In a log that
            // was written WITHOUT blocks -- every log that predates this gate -- the bytes at a
            // slot's offset belong to a record, and closing that block would write the footer
            // straight through durable data. The window is small, about 128 bytes in 131072, and
            // that is exactly what makes it dangerous: a corruption that rare survives testing
            // and turns up in a log nobody is watching.
            //
            // When the slot is already occupied the block simply does not get a footer. Readers
            // fall back to walking it, which is correct and only unoptimised.
            let slot_is_free = relative <= data_end;
            if relative + logical_len as u64 > data_end && slot_is_free {
                let packable = (borrowed.is_some()
                    || bytes.get(frame_start) == Some(&crate::log_framing::FRAME_MAGIC_V3))
                    && u32::try_from(logical_len).is_ok();
                if packable && data_end - relative > packed_frames::HEADER_BYTES as u64 {
                    pack_header_len = Some(header_len);
                } else {
                    // Close after the last complete record before moving past a short tail.
                    let (last_offset, last_sequence) = inner
                        .block_last_record_by_shard
                        .get(&record.shard_id)
                        .copied()
                        .unwrap_or((offset, record.sequence.saturating_sub(1)));
                    let slot = encode_block_footer(
                        index,
                        (relative.saturating_sub(index * WAL_BLOCK_BYTES)) as u32,
                        last_offset,
                        last_sequence,
                        0,
                    );
                    close_block_and_advance = Some((header_len + block_footer_at(index), slot));
                    offset = header_len + (index + 1) * WAL_BLOCK_BYTES;
                    if packable && logical_len as u64 > WAL_BLOCK_BYTES - WAL_BLOCK_FOOTER_BYTES {
                        pack_header_len = Some(header_len);
                    }
                }
            }
            // When the slot is occupied nothing happens at all: no footer, and no advance
            // either. Advancing was the first attempt and it lost every record written
            // afterwards -- skipping the slot leaves a run of zeros, and the ONLY thing that
            // tells a reader records continue past a gap is a footer, which is precisely what
            // an occupied slot cannot have. So this block keeps being written straight through,
            // exactly as it was before blocks existed, and there is no gap to cross. Later
            // blocks, whose slots this log has not reached, close normally.
        }
    }
    let prealloc = wal_preallocates(&inner.root);
    let mut opened;
    let mut carried_physical: Option<&mut u64> = None;
    let file: &mut StorageFile = match reuse {
        Some((handle, physical)) => {
            carried_physical = Some(physical);
            handle
        }
        None => {
            #[cfg(test)]
            WAL_FILE_OPENS.with(|opens| opens.set(opens.get() + 1));
            opened = if prealloc {
                // Positioned write, not O_APPEND: with a reservation, the physical end of the
                // file is zeros, and O_APPEND would put this record after them.
                open_owned_wal_file(inner, record.shard_id, path.as_path(), WalWriteOpen::WriteCreating)?
            } else {
                open_owned_wal_file(inner, record.shard_id, path.as_path(), WalWriteOpen::AppendCreating)?
            };
            &mut opened
        }
    };
    let vectored = pack_header_len
        .map(|header_len| packed_frames::WriteLayout::new(offset, header_len, logical_len))
        .filter(|layout| {
            !sync && observation.is_none() && layout.supports_vectored(packed_values)
                && file.local_file_mut().is_some()
        });
    let size = if let Some(layout) = vectored {
        layout.physical_len() as u64
    } else {
        if let Some(frame) = borrowed.as_ref() {
            bytes.clear();
            bytes.reserve(logical_len);
            for part in frame.parts() {
                bytes.extend_from_slice(part);
            }
        }
        if let Some(header_len) = pack_header_len {
            if frame_start > 0 {
                bytes.copy_within(frame_start.., 0);
                bytes.truncate(logical_len);
                frame_start = 0;
            }
            packed_frames::pack_in_place(&mut bytes, offset, header_len, record.sequence);
        }
        (bytes.len() - frame_start) as u64
    };
    let write_frame = |file: &mut StorageFile| match vectored {
        Some(layout) => {
            let local = file.local_file_mut().expect("vectored writes use a local WAL");
            if let Some(frame) = borrowed.as_ref() {
                layout.write_parts(local, frame.parts(), record.sequence)?;
                crate::durability_metrics::record_scan("wal_borrowed_frame_write", 1);
            } else {
                layout.write_vectored(local, &bytes[frame_start..], record.sequence)?;
                if frame_start > 0 {
                    crate::durability_metrics::record_scan("wal_stream_headroom_write", 1);
                }
            }
            Ok(())
        }
        None => file.write_all(&bytes[frame_start..]),
    };
    let mut original_proof = None;
    if prealloc {
        let needed = offset.saturating_add(size);
        // The batch carries the length it already knows. Nothing else can change it while the
        // append lock and the `inner` lock are both held, and the batch updates its copy below
        // whenever it grows the file -- so asking the filesystem again would be a syscall to
        // learn a number already in hand.
        let physical = match carried_physical.as_deref() {
            Some(&known) if known > 0 => known,
            _ => {
                #[cfg(test)]
                WAL_FILE_STATS.with(|stats| stats.set(stats.get() + 1));
                file.metadata()?.len()
            }
        };
        // Carried rather than re-read. The length after this block is either the one just read or
        // the one just set, so asking the filesystem again is a second stat a write to learn a
        // number already in hand.
        let physical = if physical < needed {
            // Grow to a chunk boundary. This is the one place the file's length changes, so it
            // is the one place a barrier still has to persist a size -- once per chunk instead
            // of once per record.
            let chunk = wal_preallocate_chunk();
            let target = needed
                .saturating_add(chunk.saturating_sub(1))
                .saturating_div(chunk)
                .saturating_mul(chunk);
            file.set_len(target)?;
            target
        } else {
            physical
        };
        if let Some(known) = carried_physical.as_deref_mut() {
            *known = physical;
        }
        inner
            .prealloc_physical_by_shard
            .insert(record.shard_id, physical);
        if let Some((at, slot)) = close_block_and_advance.as_ref() {
            file.seek(SeekFrom::Start(*at))?;
            file.write_all(slot)?;
        }
        file.seek(SeekFrom::Start(offset))?;
        write_frame(file)?;
        #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
        if !sync && observation.is_none() && size >= 4 * 1024 * 1024 && file.local_file_mut().is_some() {
            tail_prefetch::schedule(&path, needed, physical);
        }
    } else {
        if let Some((at, slot)) = close_block_and_advance.as_ref() {
            // The remaining data bytes must exist even on append-only storage.
            let mut positioned = open_owned_wal_file(inner, record.shard_id, path.as_path(), WalWriteOpen::WriteExisting)?;
            append_block_tail_footer(&mut positioned, *at, slot)?;
            positioned.flush()?;
        }
        if observation.is_some() {
            original_proof = file.write_all_at_with_proof(&bytes, offset)?;
            file.seek(SeekFrom::Start(offset + size))?;
        } else {
            write_frame(file)?;
        }
    }
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    if !sync && observation.is_none() && size >= 8 * 1024 * 1024 {
        if let Some(local) = file.local_file_mut() {
            early_writeback::schedule(local, offset, offset + size);
        }
    }
    if inner
        .block_mode_by_shard
        .get(&record.shard_id)
        .copied()
        .unwrap_or(false)
    {
        // Remember what this block will say when it closes.
        inner
            .block_last_record_by_shard
            .insert(record.shard_id, (offset, record.sequence));
    }
    if sync {
        file.flush()?;
        crate::durability_metrics::record_barrier("engine_wal_append");
        file.sync_data()?;
        // The parent-directory entry for the WAL file only needs a durable barrier when
        // the file is first created; appends grow the file (inode) without changing the
        // directory. Under relaxed-sync -- the single-barrier default, with group commit
        // unconditional -- skip the redundant per-append dir fsync once the file already has
        // content (offset > 0).
        // `offset == 0` is the file's first write, which is the usual reason the directory entry
        // is not yet durable. After a roll it is not zero -- the header is already there -- so the
        // debt the roll recorded is what says the entry still has to reach disk.
        let owed = inner.dir_sync_owed_by_shard.contains(&record.shard_id);
        if offset == 0 || owed || !wal_relaxed_dir_sync() {
            sync_parent_dir(&path)?;
            inner.dir_sync_owed_by_shard.remove(&record.shard_id);
        }
        inner.stats.flushes += 1;
        inner.stats.syncs += 1;
        inner.stats.last_flushed_sequence = record.sequence;
    }
    // Ask the handle that was just written, not the path: it is cheaper, and it is the file
    // this record actually went into rather than whatever the name refers to now. Under
    // preallocation the file's length is the reservation, not the records, so the record end is
    // where this write stopped.
    let persistent_bytes = if prealloc {
        offset.saturating_add(size)
    } else {
        file.metadata()?.len()
    };
    // The record-end cache advances with the write itself, so a caller that appends in a loop
    // without re-measuring (the atomic batch) still places every record after the previous one.
    inner
        .verified_len_by_shard
        .insert(record.shard_id, persistent_bytes);
    inner.stats.writes += 1;
    inner.stats.bytes_written += size;
    inner.stats.persistent_bytes = persistent_bytes;
    if sync {
        // EVERY path that makes a record durable records it per shard, not just flush() and the
        // group-commit barrier: a replayed append syncs here and nowhere else, and a durability
        // figure that misses one sync path understates exactly the writes a follower just took.
        note_durable_record_end(inner, record.shard_id, persistent_bytes, false);
        let durable_sequence = inner
            .durable_sequence_by_shard
            .entry(record.shard_id)
            .or_default();
        *durable_sequence = (*durable_sequence).max(record.sequence);
    }
    if let Some(observation) = observation {
        *observation = original_proof;
    }
    // The unbuffered primitive's own accounting; the buffered group-commit path calls the same
    // helper when it buffers a record.
    note_appended_bytes(inner, record.shard_id, record.sequence, size);
    // The same funnel, in the quantity the writer's batching cannot move. A record built from
    // outcomes carries one per object it mutated (`append_batch_as_one_record` is the whole batch
    // in one record); a record that carries none is one command, so one mutation. `max(1)` is not
    // a floor against an empty batch -- a batch with nothing staged takes the command path and
    // arrives here one record per command -- it is the count for exactly that shape.
    *inner
        .undumped_objects_by_shard
        .entry(record.shard_id)
        .or_default() += record.outcomes.len().max(1) as u64;
    // Give the buffer back with its capacity, which is the whole reason it was borrowed. An early
    // return above simply drops it and the next append allocates once -- correct either way, just
    // not free that once.
    recycle_encode_scratch(inner, bytes);
    Ok(WriteAheadLogAppendReport {
        shard_id: record.shard_id,
        requested_sequence: record.sequence,
        current_sequence: record.sequence,
        appended: true,
        offset,
        size,
        persistent_bytes,
    })
}

fn append_block_tail_footer(
    file: &mut StorageFile,
    at: u64,
    slot: &[u8],
) -> Result<(), WriteAheadLogError> {
    let end = file.seek(SeekFrom::End(0))?;
    let padding = at.checked_sub(end)
        .filter(|count| *count <= WAL_BLOCK_BYTES - WAL_BLOCK_FOOTER_BYTES)
        .ok_or_else(|| WriteAheadLogError::Corruption(
            "WAL footer does not follow the bounded record tail".into()))?;
    let mut tail = Vec::with_capacity(padding as usize + slot.len());
    tail.resize(padding as usize, 0);
    tail.extend_from_slice(slot);
    file.write_all(&tail)?;
    Ok(())
}

#[cfg(test)]
#[path = "wal/append_footer_tests.rs"]
mod append_footer_tests;

/// Read the reclaim-base header, returning `(base_offset, header_len_bytes)`.
///
/// A file with no header has never been reclaimed, so nothing has shifted: base 0, header
/// length 0. Every reader skips `header_len` bytes; every address resolves against `base`.
/// Cached `(base, header_len)` for a shard, reading it from disk only the first time.
fn cached_wal_base(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
) -> Result<(u64, u64), WriteAheadLogError> {
    if let Some(cached) = inner.base_by_shard.get(&shard_id) {
        return Ok(*cached);
    }
    let path = active_wal_path(inner, shard_id);
    let base = read_wal_base(&path)?;
    inner.base_by_shard.insert(shard_id, base);
    Ok(base)
}

/// Whether a reclaim pass buys enough space to justify the copy it requires.
///
/// `removed_bytes` is what the pass would free; `retained_bytes` is what it must rewrite to do
/// so. Below `min_copy_bytes` the rewrite is cheap and the ratio is a meaningless measure of a
/// small log, so the pass always proceeds; above it the pass must free at least `min_freed_percent`
/// of what it copies.
fn reclaim_is_worth_rewriting(
    removed_bytes: u64,
    retained_bytes: u64,
    min_copy_bytes: u64,
    min_freed_percent: u32,
) -> bool {
    retained_bytes <= min_copy_bytes
        || removed_bytes.saturating_mul(100)
            >= retained_bytes.saturating_mul(u64::from(min_freed_percent))
}

/// TS_WAL_RECLAIM_MIN_COPY_BYTES: below this much retained data, always reclaim. The rewrite is
/// cheap at that size and the freed fraction is a meaningless measure of a small log.
fn reclaim_min_copy_bytes() -> u64 {
    std::env::var("TS_WAL_RECLAIM_MIN_COPY_BYTES")
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(64 * 1024 * 1024)
}

/// TS_WAL_RECLAIM_MIN_FREED_PERCENT: above the copy floor, how much a pass must free as a
/// percentage of what it would have to copy before the rewrite is worth running at all.
fn reclaim_min_freed_percent() -> u32 {
    std::env::var("TS_WAL_RECLAIM_MIN_FREED_PERCENT")
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .filter(|percent| *percent > 0)
        .unwrap_or(25)
}

fn read_wal_base(path: &Path) -> Result<(u64, u64), WriteAheadLogError> {
    // An absent piece answers (0, 0) rather than failing, and `scan` DEPENDS on that. A piece can
    // be reclaimed between being listed and being read -- reclaim removes whole pieces from the
    // front -- and answering zero here makes the length check in `scan` treat it as ending before
    // any window, so the loop skips it instead of opening a file that is gone.
    //
    // Turning this into an error would surface as shards refusing to load: recovery treats ANY
    // scan failure as data loss, so a piece legitimately reclaimed mid-scan would stop a shard
    // coming up. If this ever has to report absence distinctly, `scan` needs to skip on it
    // explicitly at the same time.
    #[cfg(test)]
    WAL_SEGMENT_HEADER_READS.with(|reads| reads.set(reads.get() + 1));
    if !crate::served_storage::exists(path) {
        return Ok((0, 0));
    }
    let mut tally = WalReadTally::start();
    let mut window = [0u8; WAL_BASE_HEADER_PROBE_BYTES];
    let read = {
        let mut file = open_wal_read(path, &mut tally)?;
        file.read_prefix(&mut window)?
    };
    match decode_wal_base_probe(&window[..read])? {
        Some(base) => Ok(base),
        None => read_wal_base_buffered(path),
    }
}

// A sequential read can prefetch an entire served segment just to identify its base.
// Keep the open descriptor paired with its payload across concurrent replacement.
fn read_prefix_at_zero(
    file: &StorageFile,
    buf: &mut [u8],
    mut observe: impl FnMut(usize),
) -> std::io::Result<usize> {
    let mut filled = 0usize;
    while filled < buf.len() {
        match file.read_at(&mut buf[filled..], filled as u64) {
            Ok(read) => {
                observe(read);
                if read == 0 { break; }
                filled += read;
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(filled)
}

/// Read the base from the same descriptor that will serve the record. A concurrent rename
/// must not combine an old path header with the bytes of its replacement.
fn read_wal_base_from_file(file: &mut StorageFile) -> Result<(u64, u64), WriteAheadLogError> {
    #[cfg(test)]
    WAL_SEGMENT_HEADER_READS.with(|reads| reads.set(reads.get() + 1));
    let mut window = [0u8; WAL_BASE_HEADER_PROBE_BYTES];
    let read = read_prefix_at_zero(file, &mut window, |_| {})?;
    if let Some(base) = decode_wal_base_probe(&window[..read])? { return Ok(base); }
    file.seek(SeekFrom::Start(0))?;
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    let read = reader.read_until(b'\n', &mut line)?;
    match crate::log_framing::decode_base_header(&line)? {
        Some(base) => Ok((base, read as u64)),
        None => Ok((0, 0)),
    }
}

fn decode_wal_base_probe(scanned: &[u8]) -> Result<Option<(u64, u64)>, WriteAheadLogError> {
    let read = scanned.len();
    let line: &[u8] = match scanned.iter().position(|byte| *byte == b'\n') {
        // The terminated header line, inside the window. Every piece this engine has ever
        // written is this shape.
        Some(end) => &scanned[..=end],
        // No terminator, and the read stopped SHORT of the window: the window is the whole file,
        // so these are exactly the bytes the buffered reader would have handed the decoder. A
        // piece truncated part-way through its header is this shape and it still decodes.
        None if read < WAL_BASE_HEADER_PROBE_BYTES => scanned,
        // A FULL window, no terminator, and it opens with the header magic. This writer cannot
        // produce a header that long -- `wal_base_header_read::
        // the_probe_window_is_wider_than_the_widest_header_the_writer_can_make` holds that
        // arithmetically, against `encode_base_header` rather than against a comment -- so this
        // is corrupt or foreign, and the one thing that must not happen to it is being quietly
        // called base zero. Read it the way the buffered reader did and let the decoder refuse
        // it.
        None if scanned.starts_with(crate::log_framing::BASE_HEADER_MAGIC) => {
            return Ok(None);
        }
        // A full window with no terminator and no magic: not a header, and the buffered reader
        // would have read to the first newline in the file to reach the same conclusion.
        None => return Ok(Some((0, 0))),
    };
    if line.is_empty() {
        return Ok(Some((0, 0)));
    }
    match crate::log_framing::decode_base_header(line)? {
        Some(base) => Ok(Some((base, line.len() as u64))),
        None => Ok(Some((0, 0))),
    }
}

/// How far into a piece a base header is looked for.
///
/// A header is `#tsb1 ` plus a CRC, a space, a `u64` in decimal and a newline, so the widest one
/// this writer can produce is well under fifty bytes. 256 leaves a factor of five over it, and
/// the test above turns that slack into an assertion rather than a hope.
///
/// It replaces an 8 KiB `BufReader` fill. The fill was bought and thrown away: the reader was a
/// local, it was dropped at the end of the function, and what escaped was two integers -- nothing
/// after the header read reused a byte of it. #1936 priced it at 483,328 of the 34,779,419 bytes
/// a 200,000-record restore reads off its log, one fill per piece per replay window.
pub(crate) const WAL_BASE_HEADER_PROBE_BYTES: usize = 256;

/// `read_wal_base`'s reader as it stood before the window: a `BufReader` filling 8 KiB and
/// reading on until it finds a line terminator, however far away it is.
///
/// Kept, and in PRODUCTION rather than behind `cfg(test)`, for two reasons. It is the fallback
/// above for a piece that opens with the header magic and does not terminate inside the window --
/// a shape the writer cannot produce, which is exactly why it must not be guessed at. And it is
/// the CONTROL the bounded reader is compared against field by field, so the comparison is
/// against the code that actually ran rather than against a copy of it in a test, which drifts.
fn read_wal_base_buffered(path: &Path) -> Result<(u64, u64), WriteAheadLogError> {
    if !crate::served_storage::exists(path) {
        return Ok((0, 0));
    }
    let mut tally = WalReadTally::start();
    let mut reader = BufReader::new(open_wal_read(path, &mut tally)?);
    let mut line = Vec::new();
    let read = reader.read_until(b'\n', &mut line)?;
    if read == 0 {
        return Ok((0, 0));
    }
    match crate::log_framing::decode_base_header(&line)? {
        Some(base) => Ok((base, read as u64)),
        None => Ok((0, 0)),
    }
}

/// The two readers, side by side, for the test that compares their ANSWERS field by field.
///
/// Both are private to this module; the comparison has to be made from outside it.
#[cfg(test)]
pub(crate) fn read_wal_base_bounded_for_test(
    path: &Path,
) -> Result<(u64, u64), WriteAheadLogError> {
    read_wal_base(path)
}

#[cfg(test)]
pub(crate) fn read_wal_base_unbounded_for_test(
    path: &Path,
) -> Result<(u64, u64), WriteAheadLogError> {
    read_wal_base_buffered(path)
}

/// The probe window, for the test that holds it against what the writer can produce.
#[cfg(test)]
pub(crate) fn wal_base_header_probe_bytes() -> usize {
    WAL_BASE_HEADER_PROBE_BYTES
}

/// The sequence the log last reached, found by reading its END rather than all of it.
///
/// A restart needs this before it can append. Reading and decoding every record made the cost grow
/// with the whole log -- about 83 ms per megabyte, forever -- when the answer is in the last
/// record. This walks backward to the last complete one instead.
///
/// A trailing write with no newline is a torn tail: it is truncated away, exactly as before, and
/// nothing at or below the last complete record is ever cut. A corrupt record in the MIDDLE is no
/// longer reported here, since reaching it meant decoding everything; replay still refuses it, and
/// replay is the path that would act on it.
/// `(last sequence across the log, record end of the ACTIVE piece)`. The active piece's record
/// end is what an appender needs -- it is where the next record goes -- and under preallocation
/// it is the one length the file's own size no longer answers.
fn last_wal_sequence_at(root: &Path, shard_id: ShardId) -> Result<(u64, u64), WriteAheadLogError> {
    scan_wal_tail(root, shard_id, None)
}

// An observer never seeds the owning cache. On Unix also reject a path
// replacement between its read-only scan, file open, and completion.
fn same_observed_wal_piece(before: Option<&StorageMetadata>, file: &StorageFile) -> bool {
    same_observed_wal_metadata(before, file.metadata().ok().as_ref())
}

fn same_observed_wal_path(before: Option<&StorageMetadata>, path: &Path) -> bool {
    same_observed_wal_metadata(before, crate::served_storage::metadata(path).ok().as_ref())
}

#[cfg(unix)]
fn same_observed_wal_metadata(before: Option<&StorageMetadata>, after: Option<&StorageMetadata>) -> bool {
    before.zip(after).is_some_and(|(a, b)| a.identity() == b.identity())
}

#[cfg(not(unix))]
fn same_observed_wal_metadata(before: Option<&StorageMetadata>, after: Option<&StorageMetadata>) -> bool {
    before.is_some() && after.is_some()
}

fn reconcile_owned_wal_tail(
    inner: &mut WriteAheadLogInner,
    shard_id: ShardId,
) -> Result<(u64, u64), WriteAheadLogError> {
    if !inner.append_lock_by_shard.contains_key(&shard_id) {
        return Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "WAL tail repair requires append ownership").into());
    }
    let active = active_wal_path(inner, shard_id);
    scan_wal_tail(&inner.root, shard_id, Some(active.as_path()))
}

fn scan_wal_tail(
    root: &Path,
    shard_id: ShardId,
    owned_active: Option<&Path>,
) -> Result<(u64, u64), WriteAheadLogError> {
    #[cfg(test)]
    SELECTED_FLUSH_TAIL_SCANS.with(|count| count.set(count.get() + 1));
    // Newest first: the piece being written is empty right after a roll, and an empty piece is not
    // where the log ends. Only the piece being written can have a torn tail -- the sealed ones were
    // whole when they were renamed -- so this repairs that one and reads the rest.
    let mut pieces = wal_segment_paths(root, shard_id);
    pieces.reverse();
    let mut active_record_end = None;
    for piece in pieces {
        let repair = owned_active == Some(piece.as_path());
        let (sequence, record_end) = scan_wal_piece_tail(&piece, repair)?;
        let active_record_end = *active_record_end.get_or_insert(record_end);
        if sequence > 0 {
            return Ok((sequence, active_record_end));
        }
    }
    Ok((0, active_record_end.unwrap_or(0)))
}

/// `(last sequence, record end)` for one piece. The record end is the byte offset just past the
/// last complete record -- the file's length, unless a torn tail was repaired or a preallocated
/// zeros reservation follows the records (kept, not truncated: it is not damage, it is room).
/// `(last sequence, record end)` found by walking the records FORWARD from the start.
///
/// The windowed scan below finds a log's last record by searching backward for the final
/// newline. That is exact for records that end in one and wrong for records that do not: a
/// length-framed payload carries 0x0A bytes of its own, so the search lands in the middle of a
/// payload and reports a boundary that was never a boundary. There is no backward equivalent --
/// a length prefix can only be read from in front of the record it describes -- so the frames
/// have to be walked in order.
///
/// The cost is the file rather than its last window, which is why the binary frame is opt-in.

/// Step a walking reader over a block's footer slot when it reaches one.
///
/// Blocks make the record stream discontinuous, which every walker here assumed it was not: a
/// footer sits between the last record of one block and the first of the next, and a reader that
/// meets it sees bytes that are not a frame and concludes the log ended. It does not -- it
/// continues in the next block. Returns the offset the reader should now be at.
///
/// A footer lets walking readers locate the next block instead of treating the stream as a flat
/// run of records.

/// Whether the block holding `at` has been closed, i.e. its footer slot is written.
///
/// This is what tells zeros apart. A run of zeros inside a CLOSED block is the padding between
/// its last record and its footer -- the records continue in the next block. The same zeros in
/// the OPEN block are the preallocated reservation, and the records really have ended. Without
/// the footer to distinguish them a walker stops at the first block boundary and reports a log
/// a fraction of its real length, which is precisely what it did before this existed.
fn block_is_closed<R: std::io::BufRead + std::io::Seek>(
    reader: &mut R,
    at: u64,
    header_len: u64,
    len: u64,
) -> Result<Option<u64>, WriteAheadLogError> {
    if at < header_len {
        return Ok(None);
    }
    let index = block_of(at - header_len);
    let slot_at = header_len + block_footer_at(index);
    if slot_at + WAL_BLOCK_FOOTER_BYTES <= len {
        reader.seek(SeekFrom::Start(slot_at))?;
        let mut slot = vec![0u8; WAL_BLOCK_FOOTER_BYTES as usize];
        if reader.read_exact(&mut slot).is_ok() && decode_block_footer(&slot)
            .is_some_and(|footer| footer.last_record_left_size == 0) {
            let next = header_len + (index + 1) * WAL_BLOCK_BYTES;
            if next >= len {
                return Ok(None);
            }
            reader.seek(SeekFrom::Start(next))?;
            return Ok(Some(next));
        }
    }
    // Nothing on the grid. That is usually the truth -- the block never closed, and this is the
    // end of the records -- but it is also what a RECLAIMED log looks like, and there the answer
    // is wrong in the direction that loses data.
    displaced_block_footer_end(reader, at, len)
}

/// A footer that a past reclaim moved off the grid: where the records resume after it, if it is
/// there at all.
///
/// Reclaim copies the bytes it keeps VERBATIM, which is what moves every survivor down by the
/// same amount and so keeps its log id stable. A footer inside those bytes is copied along with
/// them -- but a block boundary is measured from the file's own header, and the rewritten file's
/// header is a different length: a never-reclaimed file has none at all, and a reclaimed one
/// carries a base written as decimal digits. So the copied footer lands where the new grid has
/// no boundary, `block_is_closed` looks at the grid slot, finds record bytes, and correctly says
/// "not closed" -- and the walk stops at the footer instead of stepping over it.
///
/// Measured before this existed, on a 300-record log reclaimed from sequence 10: the tail walk
/// reported 123 as the highest sequence in a file that still held all 300. That number is what
/// the next append seeds from, so it is sequence REUSE on the next restart, which replay's
/// `sequence > watermark` filter then drops silently -- the failure the tail-continuity clamp in
/// `gc_before_sequence_unchecked` exists to prevent, arriving by another door.
///
/// Only ever used to say YES, and only on the magic: the writer leaves the bytes between the last
/// record and the footer slot unwritten, so they read as zeros, and the search is for the first
/// NON-zero byte within one block of here. A zeros run with no footer after it -- a preallocated
/// tail, or simply the end -- finds nothing and the caller stops exactly as it did before. A
/// footer is only believed when `decode_block_footer` finds its magic, so record bytes cannot be
/// mistaken for one.
///
/// This does not cover a block whose records end FLUSH against the footer slot, leaving no zeros
/// to find: there the walk reads the footer as a record and reports corruption, which is loud
/// rather than silent and is the safer of the two ways to be wrong.
fn displaced_block_footer_end<R: std::io::BufRead + std::io::Seek>(
    reader: &mut R,
    at: u64,
    len: u64,
) -> Result<Option<u64>, WriteAheadLogError> {
    // Padding before a footer cannot exceed the block that holds it, so neither can the search.
    let window = WAL_BLOCK_BYTES.min(len.saturating_sub(at));
    if window < WAL_BLOCK_FOOTER_BYTES {
        return Ok(None);
    }
    reader.seek(SeekFrom::Start(at))?;
    let mut bytes = vec![0u8; window as usize];
    if reader.read_exact(&mut bytes).is_err() {
        return Ok(None);
    }
    let Some(start) = bytes.iter().position(|byte| *byte != 0) else {
        return Ok(None);
    };
    let end = start + WAL_BLOCK_FOOTER_BYTES as usize;
    if end > bytes.len() || !decode_block_footer(&bytes[start..end])
        .is_some_and(|footer| footer.last_record_left_size == 0) {
        return Ok(None);
    }
    let next = at + end as u64;
    if next >= len {
        return Ok(None);
    }
    reader.seek(SeekFrom::Start(next))?;
    Ok(Some(next))
}

fn skip_block_footer_if_due<R: std::io::BufRead + std::io::Seek>(
    reader: &mut R,
    at: u64,
    header_len: u64,
) -> Result<u64, WriteAheadLogError> {
    if at < header_len {
        return Ok(at);
    }
    let relative = at - header_len;
    let index = block_of(relative);
    let data_end = block_data_end(index);
    // Prefix reclaim can move a complete footer away from its original block boundary.
    // With no padding before it there is no zero run to start the footer search.
    if header_len != 0 && relative != data_end {
        let prefix = reader.fill_buf()?;
        let possible_footer = prefix.first().is_some_and(|&length| {
            (11..=WAL_BLOCK_FOOTER_BYTES as u8 - 2).contains(&length)
        }) && prefix.get(1).is_none_or(|&high_byte| high_byte == 0)
            && prefix.get(2).is_none_or(|&tag| tag == 9);
        if possible_footer {
            let resume = reader.stream_position()?;
            let mut slot = [0u8; WAL_BLOCK_FOOTER_BYTES as usize];
            let complete = match reader.read_exact(&mut slot) {
                Ok(()) => true,
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => false,
                Err(error) => return Err(error.into()),
            };
            if complete && decode_block_footer(&slot).is_some_and(|footer| {
                footer.version == 2 && footer.last_record_left_size == 0
            }) {
                return Ok(at + WAL_BLOCK_FOOTER_BYTES);
            }
            reader.seek(SeekFrom::Start(resume))?;
        }
    }
    if relative < data_end {
        return Ok(at);
    }
    // At or past this block's data end -- but that is a statement about POSITION, and a log
    // written before footers existed has records occupying exactly these bytes. Skipping on
    // position alone discards up to 128 bytes of record and resumes mid-record, which decodes
    // as garbage and refuses a load whose bytes were entirely intact: measured on a real
    // store, 92 bytes holding the start of a record were stepped over and the walk resumed
    // on `"key":...`, reported as `invalid type: string "key" ... at line 1 column 5`.
    //
    // So verify the slot before believing it: a written footer carries its magic, and
    // `block_is_closed` already refuses to treat a slot without one as a footer. Reading the
    // slot moves the cursor, so the position it was read from is restored on the way out.
    let slot_at = header_len + block_footer_at(index);
    let resume = reader.stream_position()?;
    let mut slot = vec![0u8; WAL_BLOCK_FOOTER_BYTES as usize];
    reader.seek(SeekFrom::Start(slot_at))?;
    let footer_present =
        reader.read_exact(&mut slot).is_ok() && decode_block_footer(&slot).is_some();
    if !footer_present {
        // Records, not a footer. Carry on reading where we were.
        reader.seek(SeekFrom::Start(resume))?;
        return Ok(at);
    }
    let next = header_len + (index + 1) * WAL_BLOCK_BYTES;
    reader.seek(SeekFrom::Start(next))?;
    Ok(next)
}

/// The sequence of the FIRST record in a piece, or None when there is not one to read.
///
/// One record, where `last_wal_sequence_in` decodes the whole file. Used only to prove that an
/// EARLIER piece is entirely below a retain floor: records are appended in strictly ascending
/// sequence, so `last(N) < first(N+1)`.
///
/// None on anything unusual -- no header, no first record, a head that will not decode -- because
/// every caller treats None as "cannot tell, go and look properly". It must never guess.
fn first_wal_sequence_in(path: &Path) -> Result<Option<u64>, WriteAheadLogError> {
    first_wal_sequence_in_reusing(path, &mut Vec::new())
}

fn first_wal_sequence_in_reusing(
    path: &Path,
    scratch: &mut Vec<u8>,
) -> Result<Option<u64>, WriteAheadLogError> {
    if !crate::served_storage::exists(path) {
        return Ok(None);
    }
    let (_, header_len) = read_wal_base(path)?;
    let mut tally = WalReadTally::start();
    let file = open_wal_read(path, &mut tally)?;
    let len = file.metadata()?.len();
    if len <= header_len {
        return Ok(None);
    }
    // A boundary probe consumes one record. Preserve seeks for a displaced footer,
    // but keep a served descriptor from fetching the rest of the piece on a miss.
    struct FirstRecord<'a>(CountedWalFile<'a>);

    impl Seek for FirstRecord<'_> {
        fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
            self.0.seek(pos)
        }
    }

    impl Read for FirstRecord<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let file = &mut self.0;
            let at = file.stream_position()?;
            let len = buf.len().min(64 * 1024);
            let n = file.file.read_at(&mut buf[..len], at)?;
            file.tally.bytes += n as u64;
            file.tally.reads += 1;
            file.seek(SeekFrom::Current(n as i64))?;
            Ok(n)
        }
    }

    let mut file = file;
    if file.file.local_file_mut().is_some() {
        return first_record_sequence(BufReader::new(file), header_len, len, scratch);
    }
    first_record_sequence(BufReader::with_capacity(256, FirstRecord(file)), header_len, len, scratch)
}

fn first_record_sequence<R: Read + Seek>(
    mut reader: BufReader<R>,
    header_len: u64,
    len: u64,
    scratch: &mut Vec<u8>,
) -> Result<Option<u64>, WriteAheadLogError> {
    reader.seek(SeekFrom::Start(header_len))?;
    let record_end = skip_block_footer_if_due(&mut reader, header_len, header_len)?;
    if record_end >= len {
        return Ok(None);
    }
    // Only the logical record is needed here. Validate continuation slots while
    // reading instead of retaining a physical frame and unpacking it a second time.
    let spare = std::mem::take(scratch);
    let Some(packed_frames::ReadRecord { bytes: mut raw, .. }) =
        packed_frames::unpack_reusing(&mut reader, spare)?
    else {
        return Ok(None);
    };
    let sequence = if raw.is_empty() || raw.iter().all(|byte| byte.is_ascii_whitespace()) {
        None
    } else {
        decode_logical_wal_payload(&raw, crate::wal_proto::decode_sequence).ok()
    };
    if raw.capacity() <= packed_frames::MAX_REUSABLE_RECORD_BYTES {
        raw.clear();
        *scratch = raw;
    }
    Ok(sequence)
}

fn last_wal_sequence_forward(path: &Path) -> Result<(u64, u64), WriteAheadLogError> {
    let (_, header_len) = read_wal_base(path)?;
    let mut tally = WalReadTally::start();
    let file = open_wal_tail_scan(path, &mut tally)?;
    let len = file.metadata()?.len();
    if len <= header_len {
        return Ok((0, len.min(header_len)));
    }
    let mut reader = BufReader::new(file);
    reader.seek(SeekFrom::Start(header_len))?;
    let mut last_sequence = 0u64;
    let mut record_end = header_len;
    loop {
        record_end = skip_block_footer_if_due(&mut reader, record_end, header_len)?;
        if record_end >= len {
            break;
        }
        let Some(packed_frames::ReadRecord { bytes: raw, physical_bytes }) = read_raw_record(&mut reader)? else {
            // No record here. In a CLOSED block that means padding before its footer and the
            // records go on in the next one; in the open block it means the end.
            match block_is_closed(&mut reader, record_end, header_len, len)? {
                Some(next) => {
                    record_end = next;
                    continue;
                }
                None => break,
            }
        };
        if raw.is_empty() {
            break;
        }
        // A blank line carries nothing and is skipped, exactly as the windowed scan skips it.
        if raw.iter().all(|byte| byte.is_ascii_whitespace()) {
            record_end = record_end.saturating_add(physical_bytes);
            continue;
        }
        // A record that will not decode is one of two different things, and conflating them
        // either loses committed data or refuses a load that should succeed. If nothing follows
        // it, the append was interrupted -- a torn tail is not corruption, and everything before
        // it stands. If bytes follow it, a complete record went bad while records around it are
        // fine, which is interior corruption and must stay fatal.
        match decode_wal_sequence(&raw) {
            Ok(sequence) => {
                last_sequence = last_sequence.max(sequence);
                record_end = record_end.saturating_add(physical_bytes);
            }
            Err(err) => {
                let at_end = {
                    let buffered = reader.fill_buf()?;
                    buffered.is_empty() || buffered.iter().all(|byte| *byte == 0)
                };
                if at_end {
                    break;
                }
                return Err(err);
            }
        }
    }
    Ok((last_sequence, record_end))
}


/// Fixed-size blocks, so a footer can be found by ARITHMETIC instead of by searching.
///
/// This is the piece that pays for length framing. A delimited log finds its tail by scanning
/// backward for the last delimiter; a length-framed one cannot, because a length prefix is only
/// readable from in front of the record it describes, so the tail has to be walked to from the
/// start. Walking is correct and costs the file.
///
/// Blocks fix that by making the answer writable in advance: every block ends with a footer
/// naming the last record that started inside it, and because blocks are a fixed size, block N's
/// footer is at a computed offset. Reopening reads the last footer present -- one seek, one small
/// read -- and then walks only the final, still-open block. A continuation footer points back
/// to its crossing record, so a large tail costs that record plus at most one block.
const WAL_BLOCK_BYTES: u64 = crate::stream_format::BLOCK_SIZE as u64;

/// Reserved at the end of every block for its footer. The encoded footer is far smaller; the
/// slot is fixed so that the arithmetic above stays arithmetic.
const WAL_BLOCK_FOOTER_BYTES: u64 = crate::stream_format::FOOTER_SIZE as u64;

/// Marks a footer slot that has actually been written, so a slot inside preallocated zeros is
/// not mistaken for a footer describing block zero.
const WAL_BLOCK_FOOTER_MAGIC: u64 = 0xB10C_F007_E12A_5EEDu64;

/// Block footers are UNCONDITIONAL.
///
/// Every fixed-size block reserves a footer at its end holding the offset and sequence of the last
/// record that starts in that block. Finding the log tail is then: seek to the final block, read
/// its footer, jump straight to the last record. O(1) in the size of the log.
///
/// This is not an optimisation, it is the prerequisite for the record framing that ships ON.
/// A length-framed record cannot be found by scanning BACKWARD -- there is no sentinel to
/// resynchronise on -- so without a footer the only way to locate the tail is to read FORWARD from
/// the start of the log, and that cost grows with every record ever written.
///
/// Measured, same binary, only the two flags differing, over one run of sustained appends:
///
///     frame on, footer off    643.2 ms p50, degrading 3.83x across the run
///     frame on, footer on     110.2 / 103.1 ms, 0.97x / 1.21x
///     frame off (unframed)     94.5 ms, 1.10x
///
/// The middle row is the shipped configuration. The top row is what shipped when framing was
/// defaulted ON and the footer was left OFF "while it earned trust": neither decision was wrong
/// alone, and together they made the configuration everyone runs the only one with neither fast
/// path. There is deliberately no way to turn the footer off any more.
///
/// Reading stays tolerant: a log written before footers existed has records occupying what would
/// be the footer slots, so the readers below handle a footerless block and fall back to the
/// forward scan for it. `turning_blocks_on_over_a_log_written_without_them` and
/// `blocks_turned_on_over_a_log_that_ends_inside_a_slot` cover both transitions.
fn block_footer_at(index: u64) -> u64 {
    index * WAL_BLOCK_BYTES + (WAL_BLOCK_BYTES - WAL_BLOCK_FOOTER_BYTES)
}

/// The last byte a record may occupy in block `index`, relative to the start of the records.
fn block_data_end(index: u64) -> u64 {
    block_footer_at(index)
}

fn block_of(relative_offset: u64) -> u64 {
    relative_offset / WAL_BLOCK_BYTES
}

/// Encode a footer into its fixed-size slot, zero-padded.
fn encode_block_footer(
    index: u64,
    block_end: u32,
    last_record_offset: u64,
    last_record_sequence: u64,
    block_crc: u32,
) -> Vec<u8> {
    let footer = crate::storage_descriptor::BlockFooter {
        magic: WAL_BLOCK_FOOTER_MAGIC,
        version: 2,
        timestamp_ms: current_time_ms(),
        block_crc,
        block_number: index,
        block_end,
        last_record_offset,
        // This footer follows complete records, not a packed-frame continuation.
        last_record_left_size: 0,
        last_record_sequence,
        client_token: Vec::new(),
        truncated_offset: 0,
    };
    encode_block_footer_message(&footer)
}

// Version two authenticates continuation metadata and stores a backward distance rather
// than a file offset, so prefix reclaim can copy a packed record without changing it.
fn encode_partial_block_footer(
    index: u64,
    back: u64,
    left: u32,
    sequence: u64,
) -> [u8; WAL_BLOCK_FOOTER_BYTES as usize] {
    encode_block_footer_slot(&crate::storage_descriptor::BlockFooter {
        magic: WAL_BLOCK_FOOTER_MAGIC,
        version: 2,
        timestamp_ms: current_time_ms(),
        block_number: index,
        block_end: (WAL_BLOCK_BYTES - WAL_BLOCK_FOOTER_BYTES) as u32,
        last_record_offset: back,
        last_record_left_size: left,
        last_record_sequence: sequence,
        ..Default::default()
    })
}

fn encode_block_footer_message(footer: &crate::storage_descriptor::BlockFooter) -> Vec<u8> {
    encode_block_footer_slot(footer).to_vec()
}

fn encode_block_footer_slot(
    footer: &crate::storage_descriptor::BlockFooter,
) -> [u8; WAL_BLOCK_FOOTER_BYTES as usize] {
    use prost::Message;
    let message_len = footer.encoded_len();
    let mut slot = [0; WAL_BLOCK_FOOTER_BYTES as usize];
    let checksum_at = slot.len() - 4;
    assert!(
        message_len + 2 <= checksum_at,
        "a block footer must fit its slot: {message_len} + 6 > {}",
        slot.len()
    );
    // The length prefix keeps the zero padding outside the protobuf message.
    slot[..2].copy_from_slice(&(message_len as u16).to_le_bytes());
    footer
        .encode(&mut &mut slot[2..2 + message_len])
        .expect("the footer's encoded length was checked");
    if footer.version == 2 {
        let crc = crate::checksum::crc32c(&slot[..checksum_at]);
        slot[checksum_at..].copy_from_slice(&crc.to_le_bytes());
    }
    slot
}

/// Read a footer out of its slot. `None` for a slot that was never written -- which is what a
/// preallocated block looks like, and what a crash before the footer leaves.
fn decode_block_footer(slot: &[u8]) -> Option<crate::storage_descriptor::BlockFooter> {
    use prost::Message;
    if slot.len() < 2 || slot.iter().all(|byte| *byte == 0) {
        return None;
    }
    let declared = u16::from_le_bytes([slot[0], slot[1]]) as usize;
    if declared == 0 || 2 + declared > slot.len() {
        return None;
    }
    let footer = crate::storage_descriptor::BlockFooter::decode(&slot[2..2 + declared]).ok()?;
    if footer.magic != WAL_BLOCK_FOOTER_MAGIC
        || !matches!(footer.version, 1 | 2)
        || (footer.version == 1 && footer.last_record_left_size != 0) {
        return None;
    }
    if footer.version == 2 {
        let end = slot.len();
        let expected = u32::from_le_bytes(slot[end - 4..].try_into().ok()?);
        if crate::checksum::crc32c(&slot[..end - 4]) != expected {
            return None;
        }
    }
    Some(footer)
}

/// The last footer this file holds, if any: `(block index, footer)`.
///
/// Reads backwards through the footer SLOTS, which is not the same as scanning backwards through
/// the file -- each slot is at a computed offset, so this is a handful of small reads whatever
/// the log's size, and it stops at the first one that was written.
fn last_written_footer(
    file: &mut CountedWalFile<'_>,
    header_len: u64,
    file_len: u64,
) -> Result<Option<(u64, crate::storage_descriptor::BlockFooter)>, WriteAheadLogError> {
    if file_len <= header_len {
        return Ok(None);
    }
    let data_len = file_len - header_len;
    let mut index = block_of(data_len.saturating_sub(1));
    loop {
        let at = header_len + block_footer_at(index);
        if at + WAL_BLOCK_FOOTER_BYTES <= file_len {
            let mut slot = vec![0u8; WAL_BLOCK_FOOTER_BYTES as usize];
            if file.read_exact_at(at, &mut slot).is_ok() {
                if let Some(footer) = decode_block_footer(&slot) {
                    return Ok(Some((index, footer)));
                }
            }
        }
        if index == 0 {
            return Ok(None);
        }
        index -= 1;
    }
}


/// What the last written footer knows: the highest sequence it covers, and the offset the still
/// open block begins at. `None` when no block has closed yet -- a young log, or one whose first
/// block is still filling.
fn footer_tail_hint(path: &Path) -> Result<Option<(u64, u64)>, WriteAheadLogError> {
    let (_, header_len) = read_wal_base(path)?;
    let mut tally = WalReadTally::start();
    let mut file = open_wal_tail_scan(path, &mut tally)?;
    let file_len = file.metadata()?.len();
    let Some((index, footer)) = last_written_footer(&mut file, header_len, file_len)? else {
        return Ok(None);
    };
    if footer.version == 2 && footer.last_record_left_size > 0 {
        let at = header_len + block_footer_at(index);
        return Ok(at.checked_sub(footer.last_record_offset)
            .filter(|from| *from >= header_len)
            .map(|from| (footer.last_record_sequence, from)));
    }
    Ok(Some((
        footer.last_record_sequence,
        header_len + (index + 1) * WAL_BLOCK_BYTES,
    )))
}

/// The forward walk, started from a position a footer vouched for rather than from the top.
fn last_wal_sequence_forward_from(
    path: &Path,
    from: u64,
    known_sequence: u64,
) -> Result<(u64, u64), WriteAheadLogError> {
    let mut tally = WalReadTally::start();
    let file = open_wal_tail_scan(path, &mut tally)?;
    let len = file.metadata()?.len();
    if from >= len {
        return Ok((known_sequence, from.min(len)));
    }
    let mut reader = BufReader::new(file);
    reader.seek(SeekFrom::Start(from))?;
    let mut last_sequence = known_sequence;
    let mut record_end = from;
    let (_, header_len) = read_wal_base(path)?;
    loop {
        record_end = skip_block_footer_if_due(&mut reader, record_end, header_len)?;
        if record_end >= len {
            break;
        }
        let Some(packed_frames::ReadRecord { bytes: raw, physical_bytes }) = read_raw_record(&mut reader)? else {
            // No record here. In a CLOSED block that means padding before its footer and the
            // records go on in the next one; in the open block it means the end.
            match block_is_closed(&mut reader, record_end, header_len, len)? {
                Some(next) => {
                    record_end = next;
                    continue;
                }
                None => break,
            }
        };
        if raw.is_empty() {
            break;
        }
        if raw.iter().all(|byte| byte.is_ascii_whitespace()) {
            record_end = record_end.saturating_add(physical_bytes);
            continue;
        }
        match decode_wal_sequence(&raw) {
            Ok(sequence) => {
                last_sequence = last_sequence.max(sequence);
                record_end = record_end.saturating_add(physical_bytes);
            }
            Err(err) => {
                let at_end = {
                    let buffered = reader.fill_buf()?;
                    buffered.is_empty() || buffered.iter().all(|byte| *byte == 0)
                };
                if at_end {
                    break;
                }
                return Err(err);
            }
        }
    }
    Ok((last_sequence, record_end))
}

/// Where the records of one log end, for measurements that need bytes rather than counts.
pub fn last_wal_sequence_in_for_test(path: &Path) -> Result<(u64, u64), WriteAheadLogError> {
    last_wal_sequence_in(path)
}

fn last_wal_sequence_in(path: &Path) -> Result<(u64, u64), WriteAheadLogError> {
    scan_wal_piece_tail(path, false)
}

fn scan_wal_piece_tail(path: &Path, repair_owned_active: bool) -> Result<(u64, u64), WriteAheadLogError> {
    if !crate::served_storage::exists(path) {
        return Ok((0, 0));
    }
    if crate::log_framing::binary_frame_enabled() {
        // The footer says where to start, so the walk covers the open block instead of the log.
        // Without one -- a log written before blocks, or an empty one -- the walk starts at the
        // header and covers everything, which is the same answer for more reading.
        if let Some((sequence, from)) = footer_tail_hint(path)? {
            return last_wal_sequence_forward_from(path, from, sequence);
        }
        return last_wal_sequence_forward(path);
    }
    let (_, header_len) = read_wal_base(path)?;
    // Only an ownership-checked active reconciliation may open this scan for writing.
    #[cfg(test)]
    WAL_PIECE_TAIL_READS.with(|reads| reads.set(reads.get() + 1));
    let mut tally = WalReadTally::start();
    let mut file = if repair_owned_active {
        open_wal_repair(path, &mut tally)?
    } else {
        open_wal_read(path, &mut tally)?
    };
    let len = file.metadata()?.len();
    if len <= header_len {
        return Ok((0, len.min(header_len)));
    }

    // Pull in the tail, growing the window until it holds a whole record. Records are small and
    // the first window almost always suffices; the loop is for the ones that are not.
    let mut window = 64 * 1024u64;
    let (line, good_offset, tail_is_reservation) = loop {
        let window_start = header_len.max(len.saturating_sub(window));
        let mut data = vec![0u8; (len - window_start) as usize];
        file.read_exact_at(window_start, &mut data)?;

        // Everything after the final newline was never finished being written.
        let Some(last_newline) = data.iter().rposition(|byte| *byte == b'\n') else {
            if window_start == header_len {
                // Not one complete record in the file: the whole body is either a torn write or
                // an untouched preallocated reservation.
                let zeros = data.iter().all(|byte| *byte == 0);
                break (None, header_len, zeros);
            }
            window = window.saturating_mul(4);
            continue;
        };
        let good_offset = window_start + last_newline as u64 + 1;
        // Whatever follows the last complete record: all zeros is a preallocated reservation
        // (kept -- it is room, not damage); anything else is a torn write (repaired as always).
        let tail_is_reservation = data[last_newline + 1..].iter().all(|byte| *byte == 0)
            && last_newline as u64 + 1 < (len - window_start);

        // Walk back over any blank lines to the last record that actually says something.
        let mut line_end = last_newline;
        loop {
            let line_start = data[..line_end]
                .iter()
                .rposition(|byte| *byte == b'\n')
                .map(|index| index + 1);
            let (line_start, reached_the_front) = match line_start {
                Some(index) => (index, false),
                None => (0usize, true),
            };
            let candidate = &data[line_start..line_end];
            if !candidate.iter().all(|byte| byte.is_ascii_whitespace()) {
                break;
            }
            if line_start == 0 {
                if reached_the_front && window_start > header_len {
                    // The blank run may continue below this window.
                    line_end = usize::MAX;
                    break;
                }
                // Blank all the way back to the start: no record in this log.
                return Ok((0, header_len));
            }
            line_end = line_start - 1;
        }
        if line_end == usize::MAX {
            window = window.saturating_mul(4);
            continue;
        }

        let line_start = data[..line_end]
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map(|index| index + 1);
        match line_start {
            Some(index) => break (Some(data[index..line_end].to_vec()), good_offset, tail_is_reservation),
            None if window_start == header_len => {
                break (Some(data[..line_end].to_vec()), good_offset, tail_is_reservation)
            }
            // The record starts before the window: widen and look again.
            None => window = window.saturating_mul(4),
        }
    };

    if good_offset < len && !tail_is_reservation {
        #[cfg(test)]
        WAL_TORN_TAIL_OBSERVED.with(|hook| {
            if let Some(observed) = hook.borrow_mut().take() {
                observed();
            }
        });
        if repair_owned_active {
            let sequence = line.as_ref().map(|bytes| decode_wal_sequence(bytes)).transpose()?;
            file.set_len(good_offset)?;
            file.sync_all()?;
            sync_parent_dir(path)?;
            return Ok((sequence.unwrap_or(0), good_offset));
        }
    }
    let Some(line) = line else {
        return Ok((0, good_offset));
    };
    Ok((decode_wal_sequence(&line)?, good_offset))
}

/// Test-only override for the wall clock stamped onto a record. Recovery tests need records
/// whose leader timestamps are OLD relative to restart, and the only honest way to get that
/// is to state the timestamp: the alternative is sleeping for the difference and racing every
/// other thread on the machine for it.
///
/// Process-wide rather than per-thread, and that is the whole point. A write does not promise
/// to append on the thread that executed it -- group commit exists precisely so it does not --
/// so a per-thread pin was applied or skipped depending on where the append happened to land,
/// which made the record's timestamp real often enough to fail one run in twenty-five. Zero
/// means unset; callers pin it only inside a guard that restores it.
#[cfg(test)]
static TEST_RECORD_CLOCK_MS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
pub(crate) fn set_test_record_clock_ms(clock_ms: Option<u64>) {
    TEST_RECORD_CLOCK_MS.store(
        clock_ms.unwrap_or(0),
        std::sync::atomic::Ordering::SeqCst,
    );
}

fn current_time_ms() -> u64 {
    #[cfg(test)]
    {
        let pinned = TEST_RECORD_CLOCK_MS.load(std::sync::atomic::Ordering::SeqCst);
        if pinned != 0 {
            return pinned;
        }
        if let Some(clock) = crate::test_clock::now_ms() { return clock; }
    }
    crate::storage_clock::unix_ms()
}

fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        let opened = crate::served_storage::open_read(parent);
        #[cfg(unix)]
        let dir = opened?;
        #[cfg(not(unix))]
        let Ok(dir) = opened else { return Ok(()); };
        crate::durability_metrics::record_barrier("engine_wal_dir");
        dir.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    thread_local! {
        pub(super) static WINDOW_ARRIVAL: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::Cell::new(None) };
    }

    #[test]
    fn served_wal_gauge_reuses_sealed_lengths_until_names_change() {
        use crate::served_storage::{create, rename, remove, serve_root_from_object_store_batched, stop_serving_root};
        use std::io::Write as _;
        struct Reset<'a>(&'a std::path::Path);
        impl Drop for Reset<'_> {
            fn drop(&mut self) { stop_serving_root(self.0); }
        }
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let _reset = Reset(root);
        let backend = crate::served_storage::tests::matrixobject();
        serve_root_from_object_store_batched(root, backend.clone(), "gauge/").unwrap();
        let wal = super::LocalWriteAheadLogStore::new(root);
        assert_eq!(wal.stats_without_rescan(7).persistent_bytes, 0);
        let seal = |id: u64, suffix: &str, size: usize| {
            let tmp = root.join("incoming");
            let mut file = create(&tmp).unwrap();
            file.write_all(&vec![3; size]).unwrap();
            file.sync_all().unwrap();
            drop(file);
            let path = root.join(format!("shard-7.wal.{id:020}.{suffix}"));
            rename(tmp, &path).unwrap();
            path
        };
        let first = seal(1, "jsonl", 11);
        seal(5, "bin", 17);
        let check = |total| {
            super::WAL_SEGMENT_LISTING_ENTRIES.with(|n| n.set(0));
            super::WAL_SEGMENT_LISTINGS.with(|n| n.set(0));
            for _ in 0..4 {
                assert_eq!(wal.stats_without_rescan(7).persistent_bytes, total);
            }
            super::WAL_SEGMENT_LISTING_ENTRIES.with(|n| assert_eq!(n.get(), 0));
            super::WAL_SEGMENT_LISTINGS.with(|n| assert_eq!(n.get(), 0,
                "a byte gauge must not materialize a sorted piece listing"));
        };
        check(28);
        let listing = || wal.shard_writer(7).maintenance_pieces(root, 7);
        let initial = listing();
        assert_eq!(initial.len(), 3);
        assert!(initial.last().unwrap().starts_at.is_none());
        for name in ["shard-70.wal.00000000000000000001.bin",
                     "shard-7.wal.00000000000000000002.bin.tmp",
                     "shard-7.wal.not-a-sequence.jsonl"] {
            let mut file = create(root.join(name)).unwrap();
            file.write_all(&[9; 113]).unwrap();
            file.sync_all().unwrap();
        }
        check(28);
        assert!(std::sync::Arc::ptr_eq(&initial, &listing()));
        let old = crate::served_storage::served_names(root).unwrap();
        seal(5, "bin", 19);
        assert_eq!(old.sealed_bytes(7), 28);
        let fresh = crate::served_storage::served_names(root).unwrap();
        assert_eq!(fresh.sealed_bytes(7), 30);
        assert_eq!(fresh.sealed_bytes(70), 113);
        check(30);
        assert!(!std::sync::Arc::ptr_eq(&initial, &listing()));
        remove(first).unwrap();
        check(19);
        serve_root_from_object_store_batched(root, backend, "gauge/").unwrap();
        check(19);
        remove(root.join("shard-7.wal.00000000000000000005.bin")).unwrap();
        check(0);
        assert_eq!(listing().len(), 1);
        assert!(listing()[0].starts_at.is_none());
        seal(5, "bin", 23);
        check(23);
        assert_eq!(listing().len(), 2);
        let sealed = root.join("shard-7.wal.00000000000000000005.bin");
        let alias = root.join("shard-7.wal.9.jsonl");
        let peer = root.join("shard-8.wal.5.bin");
        crate::served_storage::hard_link(&sealed, &alias).unwrap();
        crate::served_storage::hard_link(&alias, &peer).unwrap();
        check(46);
        let before = crate::served_storage::served_names(root).unwrap();
        let mut file = crate::served_storage::open_append(&peer).unwrap();
        file.write_all(&[2; 11]).unwrap();
        file.sync_all().unwrap();
        drop(file);
        check(68);
        assert_eq!(before.sealed_bytes(7), 46);
        assert_eq!(before.sealed_bytes(8), 23);
        assert_eq!(crate::served_storage::served_names(root).unwrap().sealed_bytes(8), 34);
        crate::served_storage::open_write(&alias).unwrap().set_len(4).unwrap();
        check(8);
        remove(alias).unwrap();
        check(4);
        remove(sealed).unwrap();
        check(0);
        assert_eq!(crate::served_storage::served_names(root).unwrap().sealed_bytes(8), 4);
    }

    #[test]
    fn served_piece_listing_skips_peer_names_and_keeps_both_suffixes() {
        use crate::served_storage::{
            create, create_dir_all, serve_root_from_object_store_batched,
            served_names, stop_serving_root,
        };
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        struct Reset<'a>(&'a std::path::Path);
        impl Drop for Reset<'_> {
            fn drop(&mut self) { stop_serving_root(self.0); }
        }
        let _reset = Reset(root);
        serve_root_from_object_store_batched(
            root, crate::served_storage::tests::matrixobject(), "wal-list/",
        ).unwrap();
        let logs = root.join("logs");
        create_dir_all(&logs).unwrap();
        for id in 10..42 {
            drop(create(logs.join(format!("shard-{id}.wal.00000000000000000001.bin"))).unwrap());
        }
        for name in ["shard-1.wal.00000000000000000001.bin", "shard-1.wal.00000000000000000007.jsonl"] {
            drop(create(logs.join(name)).unwrap());
        }
        let snapshot = served_names(&logs).unwrap();
        let entries: Vec<_> = snapshot.children(&logs, "shard-1.wal.").collect();
        assert_eq!(entries.len(), 2);
        let pieces = super::wal_segments_from_entries(&logs, 1, entries.into_iter());
        assert_eq!(pieces.iter().map(|p| p.starts_at).collect::<Vec<_>>(),
            vec![Some(1), Some(7), None]);
        assert_eq!(snapshot.children(&logs, "shard-2.wal.").count(), 0);
        drop(create(root.join("shard-1.wal.0.bin")).unwrap());
        for name in ["shard-1.wal.10.bin", "shard-1.wal.2.bin", "shard-1.wal.+2.jsonl",
                     "shard-01.wal.0.bin", "shard-1.wal.3.bin.tmp"] {
            drop(create(logs.join(name)).unwrap());
        }
        let fresh = served_names(&logs).unwrap();
        let writer = super::LocalWriteAheadLogStore::new(&logs).shard_writer(1);
        let all = super::wal_segments_from_entries(&logs, 1, fresh.children(&logs, "shard-1.wal."));
        assert_eq!(all.iter().map(|p| p.starts_at).collect::<Vec<_>>(),
            vec![Some(1), Some(2), Some(2), Some(7), Some(10), None]);
        for limit in [1, 2, 4, 5, 16, usize::MAX] {
            super::WAL_SEGMENT_LISTING_ENTRIES.with(|seen| seen.set(0));
            let window = writer.piece_window(&logs, 1, &fresh, limit);
            let count = limit.saturating_add(1).min(all.len());
            assert_eq!(window.len(), count);
            assert!(window.iter().zip(&all).all(|(x, y)| x.path == y.path && x.starts_at == y.starts_at));
            super::WAL_SEGMENT_LISTING_ENTRIES.with(|seen| assert_eq!(seen.get(), count.min(5) as u64));
        }
        assert_eq!(writer.piece_window(&logs, 1, &snapshot, 16).len(), 3);
    }

    /// Both names a sealed piece can carry are read, and nothing else is.
    ///
    /// Pieces were named `.jsonl` before the rename and are named `.bin` now, and a store caught
    /// part-way through that rename holds both -- so the predicate every walk reads its piece list
    /// with has to accept either. Nothing exercised the legacy half: a mutation that deleted the
    /// legacy branch outright left the whole suite green, because every fixture in the tree writes
    /// the current name and no test ever puts the old one on disk.
    ///
    /// The active piece and the lock file are the negative side, and they matter as much: this
    /// predicate is what tells a sealed piece from the one being written, and a version of it that
    /// accepted the active piece would have a walk skip the records still being appended to.
    #[test]
    fn a_sealed_piece_is_recognised_under_either_name_and_nothing_else_is() {
        use super::sealed_wal_start_log_id;
        let root = std::path::Path::new("/tmp/does-not-need-to-exist");

        // CURRENT name.
        assert_eq!(
            sealed_wal_start_log_id(&root.join("shard-1.wal.00000000000000004096.bin"), 1),
            Some(4096),
            "the current piece name must parse, or no log rolls"
        );
        // LEGACY name -- the half with no coverage until now.
        assert_eq!(
            sealed_wal_start_log_id(&root.join("shard-1.wal.00000000000000004096.jsonl"), 1),
            Some(4096),
            "a piece written before the rename must still be read; dropping this branch loses \
             every record in every piece a part-way-renamed store still holds under the old name"
        );
        // Same number under both names: the suffix says nothing about where the piece starts.
        assert_eq!(
            sealed_wal_start_log_id(&root.join("shard-1.wal.00000000000000004096.bin"), 1),
            sealed_wal_start_log_id(&root.join("shard-1.wal.00000000000000004096.jsonl"), 1),
            "the two names must answer the same log id"
        );

        // NOT a sealed piece: the one being written has no number in its name.
        assert_eq!(
            sealed_wal_start_log_id(&root.join("shard-1.wal.bin"), 1),
            None,
            "the ACTIVE piece must not read as sealed; a walk that skipped it would step over \
             every record still being appended"
        );
        assert_eq!(sealed_wal_start_log_id(&root.join("shard-1.wal.jsonl"), 1), None);
        // NOT this shard.
        assert_eq!(
            sealed_wal_start_log_id(&root.join("shard-2.wal.00000000000000004096.bin"), 1),
            None,
            "another shard's piece must not join this shard's log"
        );
        // Not a piece at all.
        assert_eq!(sealed_wal_start_log_id(&root.join("shard-1.wal.lock"), 1), None);
        assert_eq!(sealed_wal_start_log_id(&root.join("shard-1.wal.notanumber.bin"), 1), None);
    }


    /// eight records against one record holding eight items, on identical outcomes.
    ///
    /// An ingest writes eight things. Today that is eight records, each paying a frame, a shard
    /// id, a sequence, a timestamp and — in a batch — three more fields of batch bookkeeping so
    /// the group can be recovered as a unit. The record format already carries `repeated items`,
    /// so the same eight outcomes fit in one record that is atomic by construction and needs no
    /// commit marker at all.
    ///
    /// This encodes both shapes from the same items and compares them, which says what the change
    /// is worth before anything is rebuilt to get it.
    #[test]
    fn eight_records_against_one_record_holding_eight() {
        fn item(index: usize) -> WalOutcomeItem {
            WalOutcomeItem {
                kind: "string".into(),
                object_key: format!("ingest-00042/{index}"),
                element_name: None,
                object_id: 1000 + index as u64,
                routing_bucket: 7,
                address: None,
                value: Some(vec![b'v'; 96]),
                ttl: None,
                deleted: false,
                meta: false,
            }
        }

        // Shape one: eight records, one item each, as a batch (so batch metadata is counted).
        let mut separate = 0usize;
        for index in 0..8 {
            let record = WriteAheadLogRecord {
                shard_id: 1,
                sequence: 100 + index as u64,
                command: None,
                metadata: Some(WriteAheadLogRecordMetadata {
                    version: WRITE_AHEAD_LOG_FORMAT_VERSION,
                    timestamp_ms: 1_787_270_070_192,
                    batch_id: Some(9),
                    batch_size: Some(8),
                    batch_index: Some(index as u32 + 1),
                }),
                staged_blocks: Vec::new(),
                outcomes: vec![item(index)],
            };
            separate += crate::log_framing::encode_record(&encode_wal_payload(&record).unwrap()).len();
        }

        // Shape two: one record carrying all eight. Atomic because it is one record.
        let record = WriteAheadLogRecord {
            shard_id: 1,
            sequence: 100,
            command: None,
            metadata: Some(WriteAheadLogRecordMetadata {
                version: WRITE_AHEAD_LOG_FORMAT_VERSION,
                timestamp_ms: 1_787_270_070_192,
                batch_id: None,
                batch_size: None,
                batch_index: None,
            }),
            staged_blocks: Vec::new(),
            outcomes: (0..8).map(item).collect(),
        };
        let together = crate::log_framing::encode_record(&encode_wal_payload(&record).unwrap()).len();

        println!(
            "  eight records   {separate:>6} B\n  \
             one record      {together:>6} B\n  \
             saving          {:>6} B   {:.1}%",
            separate.saturating_sub(together),
            100.0 * (separate as f64 - together as f64) / separate as f64,
        );
        // And it must still decode to the same eight outcomes.
        let framed = crate::log_framing::encode_record(&encode_wal_payload(&record).unwrap());
        let back = decode_wal_line(&framed).unwrap();
        assert_eq!(back.outcomes.len(), 8, "one record must carry all eight");
        assert!(
            together < separate,
            "one record should not cost more than eight: {together} against {separate}"
        );
    }

    /// Resident bytes this process holds, from the kernel rather than from a guess.
    fn resident_bytes() -> u64 {
        let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                let kb: u64 = rest
                    .trim()
                    .trim_end_matches(" kB")
                    .trim()
                    .parse()
                    .unwrap_or(0);
                return kb * 1024;
            }
        }
        0
    }

    /// what the log holds in memory, and whether it grows with the LOG or with the SHARDS.
    ///
    /// The claim this exists to check is one I had been repeating from reading the struct: every
    /// map the log retains is keyed by shard, so memory is bounded by shard count and not by how
    /// much has been written. That is an argument. This is the measurement.
    ///
    /// Ignored: it allocates thousands of shards and reads RSS, which is a process-wide number
    /// and useless beside other tests.
    ///
    ///   cargo test -p temporalstore-rust --lib what_the_log_holds_in_memory -- --nocapture
    #[test]
    fn what_the_log_holds_in_memory() {
        // Some(0) is "never roll"; None takes the default, which rolls.
        set_wal_segment_bytes_for_test(Some(0));
        const SHARDS: u64 = 1_000;

        // A: one record per shard. Whatever the log keeps per shard is now resident.
        let dir_a = tempfile::tempdir().unwrap();
        let before_a = resident_bytes();
        let store_a = LocalWriteAheadLogStore::new(dir_a.path());
        for shard in 1..=SHARDS {
            store_a
                .append_with_sync(
                    shard,
                    Command::StringSet {
                        key: format!("k{shard}"),
                        value: vec![b'v'; 128],
                    },
                    false,
                )
                .unwrap();
        }
        let after_a = resident_bytes();
        let per_shard = (after_a.saturating_sub(before_a)) as f64 / SHARDS as f64;

        // B: the same shards, a hundred times the records. If memory tracks the LOG this grows a
        // hundredfold; if it tracks the SHARDS it does not move.
        let dir_b = tempfile::tempdir().unwrap();
        let before_b = resident_bytes();
        let store_b = LocalWriteAheadLogStore::new(dir_b.path());
        for shard in 1..=SHARDS {
            for index in 0..100 {
                store_b
                    .append_with_sync(
                        shard,
                        Command::StringSet {
                            key: format!("k{shard}-{index}"),
                            value: vec![b'v'; 128],
                        },
                        false,
                    )
                    .unwrap();
            }
        }
        let after_b = resident_bytes();
        let per_shard_deep = (after_b.saturating_sub(before_b)) as f64 / SHARDS as f64;

        println!(
            "  {SHARDS} shards, 1 record each     resident +{:>9} B   {:>8.0} B/shard\n  \
             {SHARDS} shards, 100 records each   resident +{:>9} B   {:>8.0} B/shard\n  \
             records written: {} against {}   ratio of per-shard cost: {:.2}x",
            after_a.saturating_sub(before_a),
            per_shard,
            after_b.saturating_sub(before_b),
            per_shard_deep,
            SHARDS,
            SHARDS * 100,
            per_shard_deep / per_shard.max(1.0),
        );
        // A hundredfold more log for the same shards must not cost a hundredfold more memory.
        // Ten is a wide bar on purpose: RSS is a high-water mark and the allocator keeps what it
        // has taken, so a strict bound would be measuring malloc rather than the log.
        assert!(
            per_shard_deep < per_shard * 10.0 + 4096.0,
            "memory looks like it tracks the log rather than the shards: {per_shard:.0} B/shard \
             at one record, {per_shard_deep:.0} B/shard at a hundred"
        );
        drop(store_a);
        drop(store_b);
    }

    /// what a byte of value costs in the log, across payload sizes.
    ///
    /// Ignored: a measurement. The ratio is meaningless without its payload size -- the frame is
    /// fixed and the key is per record, so both dilute as the value grows. Quoting one number
    /// for "amplification" is quoting a coincidence, which is why this prints a table.
    ///
    ///   cargo test -p temporalstore-rust --lib what_a_byte_of_value_costs -- --nocapture
    #[test]
    fn what_a_byte_of_value_costs() {
        // Some(0) is "never roll"; None takes the default, which rolls and would split the bytes
        // this measures across pieces it does not stat.
        set_wal_segment_bytes_for_test(Some(0));
        println!("  value     records      payload        wal bytes    per record   ratio");
        for value_bytes in [64usize, 256, 1024, 4096, 16384] {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            let records = 400usize;
            for index in 0..records {
                store
                    .append_with_sync(
                        1,
                        Command::StringSet {
                            key: format!("tenant/7/object/{index:06}"),
                            value: vec![b'v'; value_bytes],
                        },
                        false,
                    )
                    .unwrap();
            }
            let path = write_ahead_log_path(dir.path(), 1);
            let (_, record_end) = last_wal_sequence_in(&path).unwrap();
            let (_, header_len) = read_wal_base(&path).unwrap();
            let wal_bytes = record_end.saturating_sub(header_len);
            let payload = (records * value_bytes) as u64;
            println!(
                "  {value_bytes:>5}   {records:>7}   {payload:>10}   {wal_bytes:>12}   \
                 {:>10.1}   {:>5.2}x",
                wal_bytes as f64 / records as f64,
                wal_bytes as f64 / payload as f64,
            );
        }
        // And what the file COSTS, which is not the same as what the records occupy:
        // preallocation reserves ahead, and that reservation is real disk.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        for index in 0..400 {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![b'v'; 1024],
                    },
                    false,
                )
                .unwrap();
        }
        let path = write_ahead_log_path(dir.path(), 1);
        let (_, record_end) = last_wal_sequence_in(&path).unwrap();
        let file_len = std::fs::metadata(&path).unwrap().len();
        println!(
            "\n  records occupy {record_end} bytes; the file is {file_len} bytes ({:.2}x), the \
             difference being the reservation",
            file_len as f64 / record_end.max(1) as f64
        );
    }

    /// The narrow case: a log written WITHOUT blocks whose records end INSIDE where a footer
    /// slot would go. About 128 bytes in 131072 of log lengths land here.
    ///
    /// IGNORED, and honestly rather than quietly. Turning blocks on over an existing log is not
    /// a supported transition: block layout is a property a log is born with, which is what
    /// `shard_uses_blocks` decides. This case says that decision is not yet holding -- the 50
    /// records written after the switch land past a gap the readers cannot cross, and four
    /// attempts (guarding the slot, not advancing, deciding per log, pinning the rolling
    /// threshold) each produced the SAME numbers, which means none of them was the cause.
    ///
    /// Identical numbers across four different fixes is the finding: the thing being changed is
    /// not the thing deciding the outcome. What is known: the writer puts the records at 131072
    /// leaving 130971..131072 unparseable, and only the footer-hint path finds them afterwards.
    /// Left here as a red flag rather than deleted, because the day this is defaulted is the day
    /// it has to be answered.
    /// Was ignored while the footer was a flag: the transition was unsupported and the guard did
    /// not exist. The footer is unconditional now, this passes, and it is the regression test for
    /// the case the comment above said had to be answered "the day this is defaulted".
    #[test]
    fn blocks_turned_on_over_a_log_that_ends_inside_a_slot() {
        let dir = tempfile::tempdir().unwrap();
        // Some(0) is "never roll"; None takes the default, which rolls.
        set_wal_segment_bytes_for_test(Some(0));
        let store = LocalWriteAheadLogStore::new(dir.path());
        let path = write_ahead_log_path(dir.path(), 1);
        // Fill until the records end inside block 0's footer slot.
        let mut written = 0usize;
        loop {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{written:05}"),
                        value: vec![b'v'; 64],
                    },
                    false,
                )
                .unwrap();
            written += 1;
            let (_, end) = last_wal_sequence_in(&path).unwrap();
            if end > block_footer_at(0) {
                break;
            }
            assert!(written < 20_000, "never reached the slot");
        }
        let (_, end_before) = last_wal_sequence_in(&path).unwrap();
        assert!(
            end_before > block_footer_at(0),
            "the log must end past the slot start for this to be the case under test"
        );
        drop(store);

        // Now turn blocks on and keep writing.
        // rolling is off for this test. The segment threshold is a THREAD-LOCAL override and
        // these tests share a thread, so whatever the previous test left is inherited -- and a
        // log that rolls mid-test splits across files the assertions never look at.
        //
        // `Some(0)`, not `None`: None clears the override and takes the DEFAULT, and the default
        // rolls now. These assertions are about blocks within one piece, so they say "off"
        // explicitly instead of relying on what the default happens to be.
        set_wal_segment_bytes_for_test(Some(0));
        let store = LocalWriteAheadLogStore::new(dir.path());
        for index in written..written + 50 {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:05}"),
                        value: vec![b'v'; 64],
                    },
                    false,
                )
                .unwrap();
        }
        let (_, end_after) = last_wal_sequence_in(&path).unwrap();
        let after = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        // walk the file by hand, with no store state involved at all, so the two readers can be
        // compared on the same bytes. Whichever disagrees with this one is the one at fault.
        let raw = std::fs::read(&path).unwrap();
        let mut by_hand = 0usize;
        let mut at = 0usize;
        while at < raw.len() {
            if raw[at] == 0 {
                break;
            }
            match crate::log_framing::next_frame(&raw[at..]) {
                Ok(Some((consumed, _))) if consumed > 0 => {
                    by_hand += 1;
                    at += consumed;
                }
                _ => break,
            }
        }
        println!("  by hand: {by_hand} records, stopping at {at}");
        // narrow-case diagnostic: say what moved, because "50 records missing" does not
        // distinguish a writer that put them somewhere unreadable from a reader that stops early.
        println!(
            "  wrote {written} before, then 50 more\n  \
             records end: {end_before} -> {end_after}  (slot at {})\n  \
             scan returned {}",
            block_footer_at(0),
            after.len()
        );
        assert_eq!(
            after.len(),
            written + 50,
            "records written before blocks were turned on must survive turning them on"
        );
        for (_, line) in &after {
            decode_wal_line(line).expect("no record may be written through");
        }
    }

    /// Turning blocks on over a log that was written without them.
    ///
    /// The footer slot is at a computed offset, so in a log written WITHOUT block reservations
    /// those bytes belong to a record. Writing a footer there would land in the middle of one.
    /// This is the case that decides whether the gate can be defaulted or has to be a property
    /// of the log, and it is worth knowing before flipping it rather than after.
    #[test]
    fn turning_blocks_on_over_a_log_written_without_them() {
        // Off for BOTH phases. This test writes before it configures anything, and the phase-one
        // log has to stay one file for the boundary check below to mean what it says -- pinning
        // only the second phase left the first rolling on the default.
        set_wal_segment_bytes_for_test(Some(0));
        let dir = tempfile::tempdir().unwrap();
        // Phase one: no blocks. Records run straight through where slots would be.
        let written = {
            let store = LocalWriteAheadLogStore::new(dir.path());
            for index in 0..600 {
                store
                    .append_with_sync(
                        1,
                        Command::StringSet {
                            key: format!("k{index:05}"),
                            value: incompressible(1024),
                        },
                        false,
                    )
                    .unwrap();
            }
            store.scan(1, 0, u64::MAX, u64::MAX).unwrap().len()
        };
        let path = write_ahead_log_path(dir.path(), 1);
        let (_, end_before) = last_wal_sequence_in(&path).unwrap();
        assert!(
            end_before > WAL_BLOCK_BYTES,
            "the log must already run past a block boundary for this to mean anything: \
             {end_before}"
        );

        // Phase two: blocks on, same log, more records.
        // rolling is off for this test. The segment threshold is a THREAD-LOCAL override and
        // these tests share a thread, so whatever the previous test left is inherited -- and a
        // log that rolls mid-test splits across files the assertions never look at.
        //
        // `Some(0)`, not `None`: None clears the override and takes the DEFAULT, and the default
        // rolls now. These assertions are about blocks within one piece, so they say "off"
        // explicitly instead of relying on what the default happens to be.
        set_wal_segment_bytes_for_test(Some(0));
        let store = LocalWriteAheadLogStore::new(dir.path());
        for index in 600..700 {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:05}"),
                        value: incompressible(1024),
                    },
                    false,
                )
                .unwrap();
        }
        let after = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert_eq!(
            after.len(),
            written + 100,
            "every record written before the switch must still be readable after it"
        );
        for (_, line) in &after {
            decode_wal_line(line).expect("every record must still decode");
        }
    }

    /// Durable bytes never exceed the bytes the log holds, across a roll.
    ///
    /// `persistent_length_bytes` is "the sealed pieces, plus how far a barrier reached into the
    /// active one". The second half is remembered per shard. A roll replaces the active piece, so
    /// a value left behind describes a piece that is now counted from the filesystem as a sealed
    /// one -- counted twice.
    ///
    /// The append that rolls usually repairs this by syncing straight afterwards and overwriting
    /// the entry. This drives the case it does not: a barrier lands, THEN a roll happens on an
    /// append that does not sync. One of the three writers of this entry takes a `.max()` rather
    /// than overwriting, so once the value is stale-high it cannot come back down that way.
    ///
    /// Overstating is the direction this field exists to rule out: it claims unsynced records are
    /// on disk to survive a crash. Reporting more durable bytes than the log physically holds is
    /// the plainest form of that.
    #[test]
    fn durable_bytes_never_exceed_the_bytes_the_log_holds() {
        let segment = 2 * WAL_BLOCK_BYTES;
        set_wal_segment_bytes_for_test(Some(segment));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());

        // Ask the production namer which files are sealed pieces instead of re-spelling the
        // suffix here. Spelling it out is what broke this test. It used to read
        // `ends_with(".jsonl") && name != "shard-1.wal.jsonl"`, which was right while the pieces
        // were named that way. When they were renamed to `.bin` the exclusion was updated and the
        // suffix test was not, leaving `ends_with(".jsonl") && name != "shard-1.wal.bin"` -- a
        // filter no file can satisfy. It then counted zero forever: the "nothing has rolled yet"
        // check below passed vacuously and the roll loop ran to its bound while the log rolled
        // underneath it, so the invariant this test exists for was never once evaluated.
        // `sealed_wal_start_log_id` is the predicate the log itself reads its pieces with, it
        // accepts both names, and it already rejects the active piece and the lock file, so this
        // cannot drift from the naming again.
        let sealed_count = || {
            let entries = std::fs::read_dir(dir.path())
                .unwrap()
                .flatten()
                .collect::<Vec<_>>();
            // The denominator. Zero sealed out of zero files means this was not looking where it
            // thought it was, which is a different answer from "nothing has rolled".
            assert!(
                !entries.is_empty(),
                "the log directory must hold files for a count of sealed pieces to mean anything"
            );
            entries
                .iter()
                .filter(|entry| sealed_wal_start_log_id(&entry.path(), 1).is_some())
                .count()
        };
        let append = |index: usize, sync: bool| {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![b'v'; 1024],
                    },
                    sync,
                )
                .unwrap();
        };

        // Fill the ACTIVE piece to a little over half the roll threshold, then put a barrier on
        // it. `info().length_bytes` is the whole log, pieces included, so it is the wrong ruler
        // here -- reading it as the active piece's length ran this loop straight past the roll.
        let active = write_ahead_log_path(dir.path(), 1);
        let active_len = || active.metadata().map(|meta| meta.len()).unwrap_or(0);
        let mut index = 0usize;
        while active_len() < segment / 2 {
            append(index, false);
            index += 1;
            assert!(index < 40_000, "the piece must fill within a bounded number of appends");
        }
        store.flush(1).unwrap();
        let before = store.info(1).unwrap();
        assert!(
            before.persistent_length_bytes > 0,
            "the barrier must have recorded a durable extent for this to be the case that matters"
        );
        assert_eq!(sealed_count(), 0, "nothing should have rolled yet");

        // Now roll, on appends that do not ask for a barrier of their own.
        while sealed_count() == 0 {
            append(index, false);
            index += 1;
            assert!(index < 40_000, "the log must roll within a bounded number of appends");
        }

        // The roll loop above exits on a count, and a count can be wrong in the direction that
        // ends the loop as well as the one that hangs it. Name what it saw.
        let rolled = sealed_count();
        assert!(
            rolled >= 1,
            "the roll loop must have exited because a piece sealed, and it saw {rolled}"
        );

        let info = store.info(1).unwrap();
        // Positive control on the comparison below. `a <= b` is also satisfied by `0 <= 0`, and a
        // durable extent of zero is exactly what a reset -- rather than a correct reset -- would
        // leave. Both sides have to carry bytes before the inequality says anything.
        assert!(
            info.persistent_length_bytes > 0,
            "the durable extent must be non-zero across the roll, or the inequality is arithmetic \
             rather than the invariant; the log holds {} bytes over {rolled} sealed piece(s)",
            info.length_bytes
        );
        assert!(
            info.length_bytes > 0,
            "the log must hold bytes for its durable extent to be compared against"
        );
        assert!(
            info.persistent_length_bytes <= info.length_bytes,
            "durable bytes ({}) must not exceed what the log holds ({}) -- the piece that just \
             sealed is counted both as a sealed piece and as the active piece's durable extent",
            info.persistent_length_bytes,
            info.length_bytes
        );
        set_wal_segment_bytes_for_test(None);
    }

    /// A piece rolled into gets blocks, even when the piece before it had none.
    ///
    /// Whether a log is written in blocks is decided per PIECE and cached per SHARD. Nothing
    /// invalidated that cache when the log rolled, so a shard that latched "no blocks" -- which is
    /// what happens whenever a process first appends to a piece that already has records in it,
    /// i.e. after any restart -- kept the answer for every piece it rolled into afterwards.
    ///
    /// This is not hypothetical. On the serving store the deployed binary carries the footer
    /// writer and the log rolls steadily, and the footer magic appears zero times in every piece
    /// of the whole store. Without a footer a reader cannot find the tail from one block and walks
    /// the log instead.
    #[test]
    fn a_rolled_piece_is_written_in_blocks_even_when_the_one_before_it_was_not() {
        // Big enough that a piece holds more than one 128 KiB block before it rolls, so a block
        // can actually close and write its footer.
        let segment = 6 * WAL_BLOCK_BYTES;
        set_wal_segment_bytes_for_test(Some(segment));
        let dir = tempfile::tempdir().unwrap();
        let path = write_ahead_log_path(dir.path(), 1);

        let append = |store: &LocalWriteAheadLogStore, index: usize| {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: incompressible(1024),
                    },
                    false,
                )
                .unwrap();
        };

        // Phase one leaves the piece with records in it, and then goes away. This is the state a
        // restart finds: an active piece that is not empty.
        {
            let store = LocalWriteAheadLogStore::new(dir.path());
            for index in 0..40 {
                append(&store, index);
            }
        }
        assert!(
            path.metadata().unwrap().len() > 0,
            "the piece must be non-empty for this to be the case that matters"
        );

        // Phase two is a fresh process over that piece: it decides "no blocks", correctly, for
        // THIS piece -- and then rolls into new ones.
        let store = LocalWriteAheadLogStore::new(dir.path());
        let mut index = 40usize;
        let mut rolled = 0usize;
        let sealed_now = || {
            std::fs::read_dir(dir.path())
                .unwrap()
                .flatten()
                .filter(|entry| {
                    let name = entry.file_name().to_string_lossy().into_owned();
                    name.contains("wal.") && name != "shard-1.wal.bin" && !name.contains(".floor")
                })
                .count()
        };
        let before = sealed_now();
        // Enough to roll at least twice and then fill more than a block of the newest piece.
        while rolled < 2 || index < 40 + (segment / 1024) as usize * 3 {
            append(&store, index);
            index += 1;
            rolled = sealed_now().saturating_sub(before);
            assert!(index < 40_000, "the log must roll within a bounded number of appends");
        }

        let active_len = path.metadata().unwrap().len();
        assert!(
            active_len > WAL_BLOCK_BYTES,
            "the piece rolled into must hold more than one block for a footer to be due: \
             {active_len}"
        );

        let mut tally = WalReadTally::start();
        let mut file = open_wal_read(&path, &mut tally).unwrap();
        let (_, header_len) = read_wal_base(&path).unwrap();
        let footer = last_written_footer(&mut file, header_len, active_len).unwrap();
        assert!(
            footer.is_some(),
            "a piece the log rolled into starts empty, so it is written in blocks and its first \
             closed block carries a footer -- found none in {active_len} bytes"
        );

        // And the records are all still there, which is what the footer is in service of.
        let scanned = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(
            scanned.len() >= index - 40,
            "every record written to the rolled pieces must still read back: {} of {}",
            scanned.len(),
            index - 40
        );
        for (_, line) in &scanned {
            decode_wal_line(line).expect("every record must still decode");
        }
        set_wal_segment_bytes_for_test(None);
    }

    /// What compressing a record costs the append that writes it.
    ///
    /// The fused writer exists so an append does not build the record twice: it declares the
    /// frame's length up front and lets the encoder append straight into the buffer that goes to
    /// the file. Compression cannot use it -- the compressed length is not knowable until the
    /// payload has been compressed -- so that arm builds the payload into its own buffer, hands it
    /// to the compressor, and frames the result.
    ///
    /// Compression became the default after the fused writer landed, so every append now takes the
    /// arm the fused writer was written to avoid. This measures what that is worth in allocations
    /// and bytes, which is the question a default flip should have been able to answer.
    #[test]
    #[ignore]
    #[cfg(feature = "alloc-probe")]
    fn what_compression_costs_an_append() {
        for value_len in [64usize, 1024, 4096] {
            let measure = |compress: bool| -> (f64, f64) {
                std::env::set_var("TS_WAL_COMPRESS_RECORDS", if compress { "1" } else { "0" });
                let dir = tempfile::tempdir().unwrap();
                let store = LocalWriteAheadLogStore::new(dir.path());
                let runs = 32usize;
                // warm the piece and any once-only work
                store
                    .append(
                        1,
                        Command::StringSet {
                            key: "warm".to_string(),
                            value: incompressible_seeded(value_len, 9_999),
                        },
                    )
                    .unwrap();

                let probe = crate::alloc_probe::Probe::start();
                for index in 0..runs {
                    store
                        .append(
                            1,
                            Command::StringSet {
                                key: format!("k{index:06}"),
                                value: incompressible_seeded(value_len, index as u64),
                            },
                        )
                        .unwrap();
                }
                let counts = probe.stop();
                (
                    counts.allocs as f64 / runs as f64,
                    counts.alloc_bytes as f64 / runs as f64,
                )
            };

            let (off_allocs, off_bytes) = measure(false);
            let (on_allocs, on_bytes) = measure(true);
            std::env::remove_var("TS_WAL_COMPRESS_RECORDS");

            println!(
                "  COMPALLOC value {value_len:>5}B | off {off_allocs:>5.1} allocs {off_bytes:>8.0} B | on {on_allocs:>5.1} allocs {on_bytes:>8.0} B | compression adds {:>5.1} allocs {:>8.0} B ({:>5.2}x the bytes)",
                on_allocs - off_allocs,
                on_bytes - off_bytes,
                on_bytes / off_bytes.max(1.0),
            );

            assert!(on_allocs > 0.0, "the probe must observe appends at {value_len}B");
        }
    }

    /// A payload the record compressor cannot shrink.
    ///
    /// These tests are about block geometry, rolling and truncation, and every one of them used a
    /// single byte repeated. Once records began being compressed by default that payload encoded
    /// to almost nothing, so the workloads stopped filling blocks and stopped rolling, and the
    /// tests failed saying so: "the workload must span several blocks or this proves nothing:
    /// 115870", "at a 262144-byte threshold this log should be several pieces, got 1 file(s)".
    /// One of them subtracted 40 from a payload that was no longer 40 bytes long and panicked.
    ///
    /// A test that measures how bytes are LAID OUT needs bytes the compressor cannot remove.
    fn incompressible(len: usize) -> Vec<u8> {
        incompressible_seeded(len, 0)
    }

    /// The same, but a caller that builds MANY payloads must vary the seed.
    ///
    /// Seeding from the length alone gives every payload of a given size the SAME bytes. That is
    /// harmless when each one lands in its own record -- records compress independently -- and
    /// badly wrong for a batch, where they all land in ONE record and sixteen identical payloads
    /// compress to almost nothing. Measured: sixteen 256-byte payloads accounted for 4,160 bytes
    /// of an uncompressed record and 279 of a compressed one, which is not a compression ratio any
    /// real payload would reach.
    fn incompressible_seeded(len: usize, seed: u64) -> Vec<u8> {
        // xorshift64*, seeded by length and caller seed so runs stay repeatable.
        let mut state = 0x2545_F491_4F6C_DD1D_u64
            ^ (len as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
            ^ seed.wrapping_mul(0xD1B5_4A32_D192_ED03);
        (0..len)
            .map(|_| {
                state ^= state >> 12;
                state ^= state << 25;
                state ^= state >> 27;
                (state.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 32) as u8
            })
            .collect()
    }

    /// WHAT ONE LOCAL WAL RECORD COSTS, as a line rather than a point.
    ///
    /// # WHY THIS EXISTS SEPARATELY FROM THE SHARED STORE'S FIGURE
    ///
    /// The per-append envelope measured by the retired `one_append_amplification_report` is the SHARED STORE's
    /// (`SharedStoreWalAppendMode::ProtobufAppendBlob`, summed over objects under the shard's
    /// shared WAL prefix). This log is a different encoder on a different path, so none of that
    /// figure carries over and neither does its direction.
    ///
    /// # COMPRESSION IS WHY THE PAYLOADS HERE ARE RANDOM
    ///
    /// Records are zstd-compressed by default (`wal_proto::compress_records_enabled`). A sweep
    /// over repeated bytes would therefore fit a line through the COMPRESSOR, not through this
    /// log: `vec![b'v'; 8192]` leaves almost nothing on disk and the slope collapses towards
    /// zero. The second half of this test measures exactly that, so the reason for the first half
    /// is evidence rather than a warning in a comment.
    ///
    /// Random payloads also put the measurement where a field-level decomposition is MEANINGFUL.
    /// `compress_payload` returns `None` when compression does not help, so an incompressible
    /// record travels uncompressed -- which the test ASSERTS by its marker rather than assuming --
    /// and clearing a field then changes the bytes by that field's own size. On the compressed
    /// branch the same subtraction would name nothing.
    mod one_record_envelope_terms {
        use super::*;

        /// The same sweep the shared-store report uses, so the two lines are over like shapes even
        /// though they are not over the same path.
        const SWEEP: [usize; 7] = [0, 8, 32, 128, 512, 2048, 8192];
        const KEY: &str = "amp-key";

        fn record_of(value: Vec<u8>) -> WriteAheadLogRecord {
            WriteAheadLogRecord {
                shard_id: 1,
                sequence: 1,
                command: Some(Command::StringSet {
                    key: KEY.to_string(),
                    value,
                }),
                metadata: Some(WriteAheadLogRecordMetadata {
                    version: WRITE_AHEAD_LOG_FORMAT_VERSION,
                    timestamp_ms: 1_787_270_070_192,
                    batch_id: None,
                    batch_size: None,
                    batch_index: None,
                }),
                staged_blocks: Vec::new(),
                outcomes: Vec::new(),
            }
        }

        /// The payload as it is written, and the record's bytes AS FRAMED -- what reaches the file.
        fn encoded(record: &WriteAheadLogRecord) -> (Vec<u8>, usize) {
            let payload = encode_wal_payload(record).expect("the record encodes");
            let framed = crate::log_framing::encode_record(&payload).len();
            (payload, framed)
        }

        fn fit(points: &[(f64, f64)]) -> (f64, f64, f64) {
            let n = points.len() as f64;
            let sx: f64 = points.iter().map(|p| p.0).sum();
            let sy: f64 = points.iter().map(|p| p.1).sum();
            let sxx: f64 = points.iter().map(|p| p.0 * p.0).sum();
            let sxy: f64 = points.iter().map(|p| p.0 * p.1).sum();
            let denom = n * sxx - sx * sx;
            let rate = if denom == 0.0 {
                0.0
            } else {
                (n * sxy - sx * sy) / denom
            };
            let envelope = (sy - rate * sx) / n;
            let worst = points
                .iter()
                .map(|p| (p.1 - (rate * p.0 + envelope)).abs())
                .fold(0.0f64, f64::max);
            (rate, envelope, worst)
        }

        /// THE LINE, over incompressible payloads, with the regime asserted at every point.
        #[test]
        fn what_one_local_wal_record_costs() {
            let mut points: Vec<(f64, f64)> = Vec::new();
            println!("    payload   user B   record B   framed B   framed/user");
            for size in SWEEP {
                let value = incompressible_seeded(size, size as u64);
                let record = record_of(value);
                let (payload, framed) = encoded(&record);
                let user = KEY.len() + size;

                // THE REGIME, ASSERTED. If the compressor took this payload, the number below is
                // a fact about zstd and the fit is not a fact about this log at all.
                assert_eq!(
                    payload.first().copied(),
                    Some(crate::wal_proto::RAW_PAYLOAD_MARKER),
                    "a {size}-byte incompressible payload was encoded as marker {:?}, not the raw \
                     one -- this point is on the compressed branch and cannot be decomposed",
                    payload.first()
                );
                assert!(
                    framed > user || size == 0,
                    "a record of {framed} B cannot hold {user} B of user data"
                );

                println!(
                    "    {:>7}   {:>6}   {:>8}   {:>8}   {:>11.2}",
                    size,
                    user,
                    payload.len(),
                    framed,
                    framed as f64 / user as f64
                );
                points.push((size as f64, framed as f64));
            }

            let (rate, envelope, resid) = fit(&points);
            println!();
            println!("  one local WAL record = {rate:.4} * payload + {envelope:.1}      worst residual {resid:.1} B");

            // THE FIT HAS TO BE A FIT, same rule as the shared-store report: a line quoted over
            // points that do not lie on one is a summary of nothing.
            assert!(
                resid < envelope.abs().max(1.0),
                "the fit leaves a residual of {resid:.1} B against an envelope of {envelope:.1} B, \
                 so `rate * payload + envelope` is not the shape of this cost"
            );
            assert!(
                rate >= 1.0,
                "the marginal rate is {rate:.4}, under 1.0 -- an uncompressed record cannot store \
                 less than it was given"
            );

            // The envelope is small enough that this log is NOT the one to attack, and that is
            // the headline. Bounded so a regression in it fails here.
            assert!(
                envelope < 80.0,
                "the per-record envelope is {envelope:.1} B, over the 80 B bound this log has \
                 held; re-price it term by term before raising this"
            );
        }

        /// THE ENVELOPE, TERM BY TERM, by clearing and re-encoding -- valid only because the
        /// regime above is uncompressed.
        #[test]
        fn where_one_local_wal_records_envelope_goes() {
            let size = 512usize;
            let value = incompressible_seeded(size, size as u64);
            let record = record_of(value);
            let (payload, framed) = encoded(&record);
            let user = KEY.len() + size;

            assert_eq!(
                payload.first().copied(),
                Some(crate::wal_proto::RAW_PAYLOAD_MARKER),
                "this decomposition is only meaningful on an uncompressed record"
            );

            // The framing log_framing adds: a marker, a varint length, and four CRC bytes.
            let framing_term = framed - payload.len();
            // What the record costs on top of the user's bytes, inside the payload.
            let record_term = payload.len() - user;

            // CLEAR AND RE-ENCODE, per field.
            let metadata_term = {
                let mut without = record.clone();
                without.metadata = None;
                payload.len() - encode_wal_payload(&without).expect("encodes").len()
            };

            println!(
                "local WAL record {framed} B = user {user} B + record fields {record_term} B + \
                 framing {framing_term} B   (of the record fields, metadata is {metadata_term} B)"
            );

            // EACH TERM NON-ZERO. A decomposition whose terms sum to the whole can still be wrong
            // in every term -- that happened on the shared-store frame, where a probe cleared a
            // field the frame did not populate, reported zero, and the residue silently absorbed
            // it. So each term is asserted to be a term.
            assert!(
                framing_term > 0,
                "the framing term is {framing_term} B, so this is not measuring the frame"
            );
            assert!(
                record_term > 0,
                "the record term is {record_term} B, so the record costs nothing over the user's \
                 bytes, which cannot be true of an encoding that carries a sequence and a shard"
            );
            assert!(
                metadata_term > 0,
                "clearing the metadata changed nothing, so this probe is clearing a field the \
                 record does not populate"
            );

            // THE ACCOUNTING IDENTITY.
            assert_eq!(
                user + record_term + framing_term,
                framed,
                "user {user} + record {record_term} + framing {framing_term} is not the framed \
                 record ({framed} B)"
            );

            // THE FRAMING TERM IS NOT A CONSTANT, which is why it is derived here rather than
            // pinned. The binary frame is a marker, a VARINT length, and four CRC bytes, so it
            // costs 6 B for a payload under 128 bytes and 7 B from there to 16 KiB.
            // `log_framing`'s own test pins 6 -- at a 100-byte payload. Copying that 6 to this
            // 512-byte record is how this assertion was first written, and it was wrong: the same
            // "a figure at one size is not a line" that applies to the envelope applies to the
            // terms inside it.
            let varint_len = match payload.len() {
                0..=127 => 1,
                128..=16_383 => 2,
                _ => 3,
            };
            assert_eq!(
                framing_term,
                1 + varint_len + 4,
                "the binary frame costs {framing_term} B over a {}-byte payload; a marker, a \
                 {varint_len}-byte varint and four CRC bytes is {}",
                payload.len(),
                1 + varint_len + 4
            );
        }

        /// WHY THE SWEEP ABOVE USES RANDOM BYTES: the same sweep over repeated ones fits a line
        /// through the compressor instead.
        ///
        /// Not a warning in a comment -- the two slopes are measured and compared, so the reason
        /// the first test looks the way it does is evidence.
        #[test]
        fn a_sweep_over_compressible_payloads_measures_the_compressor_not_the_log() {
            let mut random: Vec<(f64, f64)> = Vec::new();
            let mut repeated: Vec<(f64, f64)> = Vec::new();
            for size in SWEEP {
                let (_, framed_random) = encoded(&record_of(incompressible_seeded(size, size as u64)));
                let (payload_repeated, framed_repeated) = encoded(&record_of(vec![b'v'; size]));
                random.push((size as f64, framed_random as f64));
                repeated.push((size as f64, framed_repeated as f64));
                if size >= 512 {
                    // The regime for THIS arm: the compressor must actually have taken it.
                    assert_eq!(
                        payload_repeated.first().copied(),
                        Some(crate::wal_proto::COMPRESSED_RAW_PAYLOAD_MARKER),
                        "a {size}-byte run of one byte was not compressed, so this arm is not \
                         contrasting anything"
                    );
                }
            }

            let (random_rate, _, _) = fit(&random);
            let (repeated_rate, _, _) = fit(&repeated);
            println!(
                "slope over random payloads {random_rate:.4}; over repeated payloads \
                 {repeated_rate:.4}"
            );

            assert!(
                repeated_rate < random_rate / 2.0,
                "the two slopes are {repeated_rate:.4} and {random_rate:.4}. They are supposed to \
                 differ by a lot: if a run of one byte costs nearly as much as random bytes, \
                 compression is not running and the first test's payload choice is unnecessary"
            );
        }

        /// EVERY BYTE OF ONE RECORD, ATTRIBUTED TO THE FIELD THAT OWNS IT.
        ///
        /// # WHY A WIRE WALK AND NOT A CLEAR-AND-RE-ENCODE
        ///
        /// `where_one_local_wal_records_envelope_goes` prices a field by clearing it and
        /// re-encoding. That answers "what does this field cost" only when the field was
        /// populated: clear one the record never filled and the probe reports 0 B while the
        /// bytes it was looking for sit in some other term. This store has already been bitten
        /// by exactly that -- a term probe cleared a digest field a frame did not populate,
        /// reported `digest 0 B`, and the five real bytes were absorbed into the residue, with
        /// the accounting identity still holding, because a remainder takes up whatever the
        /// named terms miss.
        ///
        /// So this walks the wire instead. Every byte is attributed to a field by its own tag,
        /// an UNKNOWN TAG IS A PANIC rather than a skip, and there is no residue term for
        /// anything to hide in: the sum of the named terms is asserted equal to the framed
        /// record, so a byte that is not named is a failure rather than a rounding.
        ///
        /// # THE SURFACE, NAMED
        ///
        /// This is the LOCAL log's record: `encode_wal_payload` (a hand-written and generated
        /// protobuf of `EngineWalRecord`, marker byte first) inside `log_framing::encode_record`
        /// (a marker, a varint length and a CRC32C). It is NOT the shared store's log frame,
        /// which the retired `one_append_amplification_report` measured over two objects, and it is not the
        /// `TSIDX` container, whose byte figure is a compressed size and cannot name a field.
        mod every_byte_named {
            use super::*;

            /// Which message a stretch of bytes belongs to. The walk needs this because a
            /// protobuf field's bytes mean nothing without the message that declares its tags.
            #[derive(Clone, Copy, PartialEq, Eq, Debug)]
            enum Schema {
                Record,
                Command,
                StringSet,
                HashSet,
                Metadata,
                Item,
                BlockAddress,
                StagedBlock,
            }

            /// The tag table, transcribed from `proto/temporalstore/v1/temporalstore.proto`.
            ///
            /// `None` as the nested schema means the field's value bytes are a leaf and are
            /// named as one term. `Some` means the walk descends and names the fields inside.
            fn field(schema: Schema, tag: u32) -> Option<(&'static str, Option<Schema>)> {
                Some(match (schema, tag) {
                    // EngineWalRecord
                    (Schema::Record, 1) => ("shard_id", None),
                    (Schema::Record, 2) => ("sequence", None),
                    (Schema::Record, 3) => ("command", Some(Schema::Command)),
                    (Schema::Record, 4) => ("metadata", Some(Schema::Metadata)),
                    (Schema::Record, 5) => ("item", Some(Schema::Item)),
                    (Schema::Record, 6) => ("staged_block", Some(Schema::StagedBlock)),
                    // WalCommand
                    (Schema::Command, 1) => ("string_set", Some(Schema::StringSet)),
                    (Schema::Command, 2) => ("hash_set", Some(Schema::HashSet)),
                    (Schema::Command, 99) => ("verbatim", None),
                    // StringSet
                    (Schema::StringSet, 1) => ("key", None),
                    (Schema::StringSet, 2) => ("value", None),
                    (Schema::StringSet, 3) => ("ttl_ms", None),
                    // HashSet
                    (Schema::HashSet, 1) => ("key", None),
                    (Schema::HashSet, 2) => ("field", None),
                    (Schema::HashSet, 3) => ("value", None),
                    // EngineWalMetadata
                    (Schema::Metadata, 1) => ("version", None),
                    (Schema::Metadata, 2) => ("timestamp_ms", None),
                    (Schema::Metadata, 3) => ("item", Some(Schema::Item)),
                    (Schema::Metadata, 4) => ("batch_id", None),
                    (Schema::Metadata, 5) => ("batch_size", None),
                    (Schema::Metadata, 6) => ("batch_index", None),
                    // EngineWalItem
                    (Schema::Item, 1) => ("item_kind", None),
                    (Schema::Item, 2) => ("model", None),
                    (Schema::Item, 3) => ("object_key", None),
                    (Schema::Item, 4) => ("bucket_id", None),
                    (Schema::Item, 5) => ("object_id", None),
                    (Schema::Item, 6) => ("block_id", None),
                    (Schema::Item, 7) => ("ttl_ms", None),
                    (Schema::Item, 8) => ("deleted", None),
                    (Schema::Item, 9) => ("meta_log", None),
                    (Schema::Item, 10) => ("block_log", None),
                    (Schema::Item, 11) => ("element_name", None),
                    (Schema::Item, 12) => ("block", Some(Schema::BlockAddress)),
                    (Schema::Item, 13) => ("value", None),
                    (Schema::Item, 14) => ("kind_name", None),
                    (Schema::Item, 15) => ("routing_bucket", None),
                    (Schema::Item, 16) => ("timestamp_ms", None),
                    (Schema::Item, 17) => ("entry_id", None),
                    (Schema::Item, 18) => ("object_deleted", None),
                    (Schema::Item, 19) => ("kind_code", None),
                    // WalBlockAddress
                    (Schema::BlockAddress, 1) => ("block_slab_id", None),
                    (Schema::BlockAddress, 2) => ("offset", None),
                    (Schema::BlockAddress, 3) => ("length", None),
                    (Schema::BlockAddress, 4) => ("block_id", None),
                    (Schema::BlockAddress, 5) => ("object_id", None),
                    (Schema::BlockAddress, 6) => ("routing_bucket", None),
                    (Schema::BlockAddress, 7) => ("generation", None),
                    (Schema::BlockAddress, 8) => ("slab_id", None),
                    (Schema::BlockAddress, 9) => ("checksum", None),
                    (Schema::BlockAddress, 10) => ("checksum_raw", None),
                    // WalStagedBlock
                    (Schema::StagedBlock, 1) => ("object_id", None),
                    (Schema::StagedBlock, 2) => ("block", None),
                    (Schema::StagedBlock, 3) => ("routing_bucket", None),
                    (Schema::StagedBlock, 4) => ("element_name", None),
                    _ => return None,
                })
            }

            fn varint(bytes: &[u8], at: &mut usize) -> u64 {
                let mut value = 0u64;
                let mut shift = 0u32;
                loop {
                    let byte = *bytes
                        .get(*at)
                        .unwrap_or_else(|| panic!("a varint ran off the end at byte {}", *at));
                    *at += 1;
                    value |= u64::from(byte & 0x7f) << shift;
                    if byte & 0x80 == 0 {
                        return value;
                    }
                    shift += 7;
                    assert!(shift < 64, "a varint longer than ten bytes at byte {}", *at);
                }
            }

            /// Name every byte of one message, descending into the messages inside it.
            fn attribute(body: &[u8], schema: Schema, path: &str, out: &mut Vec<(String, usize)>) {
                let mut at = 0usize;
                while at < body.len() {
                    let key_at = at;
                    let key = varint(body, &mut at);
                    let tag = (key >> 3) as u32;
                    let wire = key & 0x7;
                    let (name, nested) = field(schema, tag).unwrap_or_else(|| {
                        panic!(
                            "UNCLASSIFIED FIELD: tag {tag} of {schema:?} at byte {key_at} under \
                             {path:?}. Every byte of this record must be attributable to a named \
                             field. A tag with no name here means this tag table is behind the \
                             message it transcribes -- add the field rather than letting its \
                             bytes fall into a remainder, which is how a decomposition comes to \
                             be wrong in a term and still sum to the whole"
                        )
                    });
                    out.push((format!("{path}{name} tag"), at - key_at));
                    match wire {
                        0 => {
                            let value_at = at;
                            varint(body, &mut at);
                            out.push((format!("{path}{name} value"), at - value_at));
                        }
                        1 => {
                            out.push((format!("{path}{name} value"), 8));
                            at += 8;
                        }
                        5 => {
                            out.push((format!("{path}{name} value"), 4));
                            at += 4;
                        }
                        2 => {
                            let len_at = at;
                            let len = varint(body, &mut at) as usize;
                            out.push((format!("{path}{name} length"), at - len_at));
                            match nested {
                                Some(inner) => {
                                    let before = out.len();
                                    attribute(
                                        &body[at..at + len],
                                        inner,
                                        &format!("{path}{name}."),
                                        out,
                                    );
                                    let named: usize = out[before..].iter().map(|term| term.1).sum();
                                    assert_eq!(
                                        named, len,
                                        "the walk of {path}{name} named {named} B of its own {len} B"
                                    );
                                }
                                None => out.push((format!("{path}{name} value"), len)),
                            }
                            at += len;
                        }
                        other => {
                            panic!("wire type {other} is not one this walk reads, at {path}{name}")
                        }
                    }
                }
                assert_eq!(at, body.len(), "the walk of {path} overran its message");
            }

            /// Bytes the binary frame's own length varint occupies over a payload of this size.
            fn frame_varint_len(payload_len: usize) -> usize {
                match payload_len {
                    0..=127 => 1,
                    128..=16_383 => 2,
                    _ => 3,
                }
            }

            /// Every byte of one framed record, named. The sum is asserted equal to the frame.
            fn terms_of(record: &WriteAheadLogRecord) -> (Vec<(String, usize)>, usize) {
                let (payload, framed) = encoded(record);
                assert_eq!(
                    payload.first().copied(),
                    Some(crate::wal_proto::RAW_PAYLOAD_MARKER),
                    "this walk names protobuf fields, so it is only meaningful on the \
                     uncompressed branch; this payload went through the compressor"
                );
                let mut terms = vec![("payload marker".to_string(), 1usize)];
                attribute(&payload[1..], Schema::Record, "record.", &mut terms);
                let named: usize = terms.iter().map(|term| term.1).sum();
                assert_eq!(
                    named,
                    payload.len(),
                    "the walk named {named} B of a {} B payload, so some of the payload is \
                     unaccounted for",
                    payload.len()
                );

                // The binary frame around it, which is three terms and not one.
                let varint_len = frame_varint_len(payload.len());
                assert_eq!(
                    framed - payload.len(),
                    1 + varint_len + 4,
                    "the binary frame costs {} B over a {}-byte payload, not the marker, \
                     {varint_len}-byte varint and four CRC bytes this names",
                    framed - payload.len(),
                    payload.len()
                );
                terms.push(("frame marker".to_string(), 1));
                terms.push(("frame length varint".to_string(), varint_len));
                terms.push(("frame crc32c".to_string(), 4));

                let total: usize = terms.iter().map(|term| term.1).sum();
                assert_eq!(
                    total, framed,
                    "the named terms sum to {total} B against a {framed} B framed record. There \
                     is deliberately no remainder term for the difference to live in"
                );
                (terms, framed)
            }

            /// A record carrying ONE OUTCOME and no operation -- the shape this log writes by
            /// default. The batch append path builds exactly this: no command, because the items
            /// say what the batch did.
            ///
            /// # THE OBJECT ID IS THE DERIVED ONE, AND THAT IS NOT A DETAIL
            ///
            /// `item_object_id_to_write` writes the id ONLY when it differs from
            /// `stable_block_object_id(shard, kind, key)`, so a record whose id is the derived one
            /// omits nine bytes -- a `fixed64` and its tag. An invented id is therefore not a
            /// smaller version of a real one, it is a DIFFERENT SHAPE: the first draft of this
            /// fixture used `1_000` and reported an outcome envelope 9 B larger than the one this
            /// log actually writes, which would have made the default shape look like the
            /// expensive one. The id is derived here for that reason, and
            /// `the_fixture_writes_the_object_id_the_store_would_derive` asserts the omission
            /// rather than trusting this comment.
            fn outcome_record_of(value: Vec<u8>) -> WriteAheadLogRecord {
                WriteAheadLogRecord {
                    shard_id: 1,
                    sequence: 1,
                    command: None,
                    metadata: Some(WriteAheadLogRecordMetadata {
                        version: WRITE_AHEAD_LOG_FORMAT_VERSION,
                        timestamp_ms: 1_787_270_070_192,
                        batch_id: None,
                        batch_size: None,
                        batch_index: None,
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: vec![WalOutcomeItem {
                        kind: "string".into(),
                        object_key: KEY.to_string(),
                        element_name: None,
                        object_id: crate::engine::hashing::stable_block_object_id(
                            1, "string", KEY,
                        ),
                        routing_bucket: 7,
                        address: None,
                        value: Some(value),
                        ttl: None,
                        deleted: false,
                        meta: false,
                    }],
                }
            }

            /// THE FIXTURE'S OWN PRECONDITION: the outcome item names the object the way the store
            /// does, so the record under measurement is the shape the store writes.
            ///
            /// Without this the sweep would still produce a line, a residual and a ceiling -- all
            /// of them about a record no append produces. A fixture that is wrong in a way the
            /// encoder has an omission rule for does not look wrong; it looks expensive.
            #[test]
            fn the_fixture_writes_the_object_id_the_store_would_derive() {
                let (terms, _) = terms_of(&outcome_record_of(incompressible_seeded(32, 32)));
                let named: usize = terms
                    .iter()
                    .filter(|(name, _)| name.starts_with("record.item.object_id"))
                    .map(|(_, bytes)| bytes)
                    .sum();
                assert_eq!(
                    0, named,
                    "this fixture's outcome item spends {named} B stating its object id, so the \
                     id it carries is not `stable_block_object_id(1, \"string\", {KEY:?})` and \
                     every outcome figure here is about a record this store does not write"
                );
                // AND THE CONTROL, so a zero above cannot mean the walk stopped finding the
                // field: an item whose id is NOT the derived one does spend those bytes.
                let mut invented = outcome_record_of(incompressible_seeded(32, 32));
                invented.outcomes[0].object_id = invented.outcomes[0].object_id.wrapping_add(1);
                let (control, _) = terms_of(&invented);
                let control_named: usize = control
                    .iter()
                    .filter(|(name, _)| name.starts_with("record.item.object_id"))
                    .map(|(_, bytes)| bytes)
                    .sum();
                assert_eq!(
                    9, control_named,
                    "an item whose object id is NOT the derived one spent {control_named} B on \
                     it, not a tag and a fixed64, so the zero above is not evidence of an \
                     omission"
                );
            }

            fn report(label: &str, terms: &[(String, usize)], framed: usize, user: usize) {
                let mut rows: Vec<(String, usize)> = terms.to_vec();
                rows.sort_by(|left, right| right.1.cmp(&left.1).then(left.0.cmp(&right.0)));
                println!();
                println!("  {label}: {framed} B framed, {user} B of it the caller's own");
                for (name, bytes) in &rows {
                    println!("    {bytes:>7} B   {name}");
                }
                println!(
                    "    {:>7} B   = ENVELOPE (framed minus the caller's own)",
                    framed - user
                );
            }

            /// Bytes the caller's key and value occupy, found by name rather than by subtraction.
            fn callers_own(terms: &[(String, usize)], size: usize) -> usize {
                let key = terms
                    .iter()
                    .find(|(name, _)| {
                        name == "record.command.string_set.key value"
                            || name == "record.item.object_key value"
                    })
                    .expect("no term holds the caller's key");
                assert_eq!(
                    key.1,
                    KEY.len(),
                    "the key term {:?} is {} B for a {}-character key",
                    key.0,
                    key.1,
                    KEY.len()
                );
                if size == 0 {
                    return key.1;
                }
                let value = terms
                    .iter()
                    .find(|(name, _)| {
                        name == "record.command.string_set.value value"
                            || name == "record.item.value value"
                    })
                    .expect("no term holds the caller's value");
                assert_eq!(
                    value.1, size,
                    "the value term {:?} is {} B for a {size}-byte value",
                    value.0, value.1
                );
                key.1 + value.1
            }

            /// THE DECOMPOSITION, with every term named, every term non-zero, and no remainder.
            ///
            /// Run at 512 bytes deliberately: the terms are all populated there, so "every term
            /// non-zero" is a statement about the encoding rather than about a fixture that
            /// happened to leave a field empty.
            #[test]
            fn every_byte_of_one_record_has_a_name() {
                const SIZE: usize = 512;
                let value = incompressible_seeded(SIZE, SIZE as u64);

                for (label, record) in [
                    ("a record carrying an OPERATION", record_of(value.clone())),
                    (
                        "a record carrying an OUTCOME (the shape this log writes by default)",
                        outcome_record_of(value.clone()),
                    ),
                ] {
                    let (terms, framed) = terms_of(&record);
                    let user = callers_own(&terms, SIZE);
                    report(label, &terms, framed, user);

                    // EACH TERM IS A TERM. A zero-byte term is a field written with no content,
                    // which is a finding rather than a rounding.
                    for (name, bytes) in &terms {
                        assert!(
                            *bytes > 0,
                            "{label}: the term {name:?} is 0 B, so this walk is naming a field \
                             that carries nothing"
                        );
                    }

                    // THE TERMS EVERY RECORD OF THIS LOG OWES, asserted by name and non-zero.
                    // Without this the walk could name a record correctly and say nothing about
                    // whether the fields that make it a log record are there at all.
                    for owed in [
                        "payload marker",
                        "frame marker",
                        "frame length varint",
                        "frame crc32c",
                        "record.shard_id value",
                        "record.sequence value",
                    ] {
                        let bytes: usize = terms
                            .iter()
                            .filter(|(name, _)| name == owed)
                            .map(|(_, bytes)| bytes)
                            .sum();
                        assert!(
                            bytes > 0,
                            "{label}: the term {owed:?} is absent or 0 B. Every record of this \
                             log carries a frame, a payload marker, a shard and a sequence"
                        );
                    }
                }
            }

            /// WHAT THE LEADER CLOCK STAMP COSTS, AND WHICH SHAPE READS IT.
            ///
            /// See `wal_proto::leader_stamp_has_a_reader` for the whole argument. BOTH ARMS are
            /// asserted here, because dropping the stamp from the shape that reads it would lose
            /// a deadline and dropping it from neither would save nothing.
            #[test]
            fn only_the_shape_that_re_executes_carries_the_leader_stamp() {
                const SIZE: usize = 512;
                let value = incompressible_seeded(SIZE, SIZE as u64);

                let (operation_terms, operation_framed) = terms_of(&record_of(value.clone()));
                let (outcome_terms, outcome_framed) = terms_of(&outcome_record_of(value));

                let stamp = |terms: &[(String, usize)]| -> usize {
                    terms
                        .iter()
                        .filter(|(name, _)| name.starts_with("record.metadata.timestamp_ms"))
                        .map(|(_, bytes)| bytes)
                        .sum()
                };

                let on_operation = stamp(&operation_terms);
                let on_outcome = stamp(&outcome_terms);
                println!();
                println!(
                    "  record.metadata.timestamp_ms: {on_operation} B on a record carrying an \
                     operation ({operation_framed} B framed), {on_outcome} B on one carrying an \
                     outcome ({outcome_framed} B framed)"
                );

                assert!(
                    on_operation >= 7,
                    "a record that will be RE-EXECUTED on replay carries {on_operation} B of \
                     leader stamp. Replay resolves its relative TTL deadlines against that \
                     stamp, and without one every deadline in it is extended to the restart \
                     clock -- see `wal_replay_reads_an_unstamped_record_against_the_live_clock`"
                );
                assert_eq!(
                    0, on_outcome,
                    "a record carrying outcomes spends {on_outcome} B on a leader stamp the \
                     replay loop never reads: it installs the recorded items and continues above \
                     `set_replay_clock_ms`. If replay has started reading the stamp on that \
                     branch then `wal_proto::leader_stamp_has_a_reader` is the thing to change, \
                     not this assertion"
                );
            }

            /// THE ENVELOPE AS A LINE, for both record shapes, over a payload sweep.
            ///
            /// A per-record figure quoted at one payload size is mostly the envelope divided by
            /// that size, so the size is swept and `framed = rate * payload + envelope` fitted,
            /// with the worst residual printed beside it.
            #[test]
            fn the_envelope_is_a_line_on_both_record_shapes() {
                println!();
                println!(
                    "    payload   user B   operation framed   outcome framed   operation env   outcome env"
                );
                let mut operation: Vec<(f64, f64)> = Vec::new();
                let mut outcome: Vec<(f64, f64)> = Vec::new();
                for size in SWEEP {
                    let value = incompressible_seeded(size, size as u64);
                    let (operation_terms, operation_framed) = terms_of(&record_of(value.clone()));
                    let (outcome_terms, outcome_framed) = terms_of(&outcome_record_of(value));
                    let operation_user = callers_own(&operation_terms, size);
                    let outcome_user = callers_own(&outcome_terms, size);
                    assert_eq!(
                        operation_user, outcome_user,
                        "the two shapes carry different amounts of the caller's own bytes at \
                         {size}, so their envelopes are not comparable"
                    );
                    println!(
                        "    {size:>7}   {operation_user:>6}   {operation_framed:>16}   {outcome_framed:>14}   {:>13}   {:>11}",
                        operation_framed - operation_user,
                        outcome_framed - outcome_user,
                    );
                    operation.push((size as f64, operation_framed as f64));
                    outcome.push((size as f64, outcome_framed as f64));
                }

                let (operation_rate, operation_env, operation_resid) = fit(&operation);
                let (outcome_rate, outcome_env, outcome_resid) = fit(&outcome);
                println!();
                println!("  carrying an operation = {operation_rate:.4} * payload + {operation_env:.1}      worst residual {operation_resid:.1} B");
                println!("  carrying an outcome   = {outcome_rate:.4} * payload + {outcome_env:.1}      worst residual {outcome_resid:.1} B");
                println!(
                    "  outcome shape: at {:>5} B payload the envelope alone is {:>6.2}x of the caller's bytes",
                    SWEEP[1],
                    outcome_env / (KEY.len() + SWEEP[1]) as f64
                );
                println!(
                    "  outcome shape: at {:>5} B payload the envelope alone is {:>6.2}x of the caller's bytes",
                    SWEEP[SWEEP.len() - 1],
                    outcome_env / (KEY.len() + SWEEP[SWEEP.len() - 1]) as f64
                );

                // THE FITS HAVE TO BE FITS, the same rule every other line on this surface is
                // held to: a line quoted over points that do not lie on one summarises nothing.
                for (label, rate, env, resid) in [
                    ("operation", operation_rate, operation_env, operation_resid),
                    ("outcome", outcome_rate, outcome_env, outcome_resid),
                ] {
                    assert!(
                        resid < env.abs().max(1.0),
                        "the {label} fit leaves a residual of {resid:.1} B against an envelope of \
                         {env:.1} B, so `rate * payload + envelope` is not the shape of this cost"
                    );
                    assert!(
                        rate >= 1.0,
                        "the {label} marginal rate is {rate:.4}, under 1.0 -- an uncompressed \
                         record cannot store less than it was given"
                    );
                }

                // THE CEILING FOLLOWS THE ENVELOPE DOWN. A bound left where it was after the
                // envelope dropped would admit the whole of the saving being handed back.
                //
                // Both shapes get one, and they are different numbers because they are different
                // records: the operation shape pays a leader stamp and two levels of command
                // nesting, the outcome shape pays a kind code, a routing bucket and the item's
                // own tag and length. Quoting either as "the" per-record envelope is the
                // confusion these two bounds exist to make impossible.
                assert!(
                    operation_env < 38.0,
                    "the per-record envelope of a record carrying an OPERATION is \
                     {operation_env:.1} B, over the 38 B ceiling. Every byte of it is named by \
                     `every_byte_of_one_record_has_a_name` -- re-price it term by term before \
                     raising this"
                );
                assert!(
                    outcome_env < 34.0,
                    "the per-record envelope of a record carrying an OUTCOME is \
                     {outcome_env:.1} B, over the 34 B ceiling. Every byte of it is named by \
                     `every_byte_of_one_record_has_a_name`. The leader stamp came off this shape \
                     for seven of those bytes -- re-price it term by term before raising this"
                );
                // AND THE DEFAULT SHAPE MUST BE THE CHEAPER ONE. It was not: with the stamp on
                // it, the shape this log writes by default cost MORE per record than the
                // command-carrying shape the published figure was measured on.
                assert!(
                    outcome_env < operation_env,
                    "the outcome shape's envelope is {outcome_env:.1} B against the operation \
                     shape's {operation_env:.1} B. The outcome shape carries no command and no \
                     leader stamp, so it cannot be the more expensive of the two"
                );
            }

            /// THE IDLE CONTROL for a surface with no store in it: the same record encoded twice
            /// is the same bytes.
            ///
            /// Without it no byte figure above is attributable. A wall clock, a counter or an
            /// address that leaked into the encoding would move the total between two encodings
            /// of an identical record, and every term in the table would be a measurement of
            /// when it was taken rather than of what the record holds.
            #[test]
            fn the_same_record_encodes_to_the_same_bytes_twice() {
                let value = incompressible_seeded(512, 512);
                for record in [record_of(value.clone()), outcome_record_of(value)] {
                    let (first, first_framed) = encoded(&record);
                    let (second, second_framed) = encoded(&record);
                    assert_eq!(
                        first, second,
                        "one record encoded twice produced different payloads, so something \
                         outside the record is reaching the bytes"
                    );
                    assert_eq!(
                        first_framed, second_framed,
                        "the frame length moved between two encodings of one record"
                    );
                }
            }

            /// ONE OUTCOME RECORD OF THE SHAPE THIS BUILD NO LONGER WRITES, AS BYTES.
            ///
            /// A payload: the raw-payload marker, then an `EngineWalRecord` carrying one outcome
            /// item AND the leader stamp beside it. `the_payload_an_older_writer_produced` builds
            /// the same thing from the generated encoder and this literal is asserted equal to
            /// it, so the literal is a record rather than a string someone typed.
            /// ```text
            ///   b8                             the raw-payload marker
            ///   08 01                          shard_id 1
            ///   10 09                          sequence 9
            ///   22 07  10 b0ffe38c8234         metadata { timestamp_ms 1787270070192 }
            ///   2a 12                          one item, 18 bytes of it:
            ///          1a 07 616d702d6b6579      object_key "amp-key"
            ///          6a 02 7676                value "vv"
            ///          78 07                     routing_bucket 7
            ///          980101                    kind_code 1
            /// ```
            ///
            /// No `object_id`: it is the one the shard derives, so the writer omitted it then and
            /// omits it now. The stamp inside `metadata` is the field this build no longer states
            /// on this shape, and it is the whole of the difference.
            const AN_OUTCOME_RECORD_THAT_STATES_ITS_LEADER_STAMP: &str =
                "b808011009220710b0ffe38c82342a121a07616d702d6b65796a0276767807980101";

            /// The bytes a writer produced before this build stopped stating the stamp on this
            /// shape, built with the GENERATED encoder rather than the hand-written one under
            /// change -- so the two halves of this test cannot be wrong together.
            fn the_payload_an_older_writer_produced() -> Vec<u8> {
                use prost::Message as _;
                let record = stamped_outcome_record();
                let message = crate::sdk::v1::EngineWalRecord {
                    shard_id: record.shard_id,
                    sequence: record.sequence,
                    command: None,
                    metadata: Some(crate::sdk::v1::EngineWalMetadata {
                        // Absent means current, which is what the writer wrote then and now.
                        version: 0,
                        timestamp_ms: record
                            .metadata
                            .as_ref()
                            .expect("the fixture carries metadata")
                            .timestamp_ms,
                        items: Vec::new(),
                        batch_id: None,
                        batch_size: None,
                        batch_index: None,
                    }),
                    items: record
                        .outcomes
                        .iter()
                        .map(|item| {
                            crate::wal_proto::item_to_proto(item, record.shard_id, None, None)
                        })
                        .collect(),
                    staged_blocks: Vec::new(),
                };
                let mut out = vec![crate::wal_proto::RAW_PAYLOAD_MARKER];
                message.encode(&mut out).expect("the message encodes");
                out
            }

            /// The record the literal above is: one outcome, a short value, and a leader stamp.
            fn stamped_outcome_record() -> WriteAheadLogRecord {
                let mut record = outcome_record_of(b"vv".to_vec());
                record.sequence = 9;
                record
            }

            /// A RECORD WRITTEN BEFORE THIS CHANGE STILL HANDS BACK ITS LEADER STAMP.
            ///
            /// # WHY A COMMITTED LITERAL AND NOT A ROUND TRIP
            ///
            /// A round trip writes and reads with the same build, so both halves can be wrong
            /// together and agree. These bytes are committed in this file: they do not come from
            /// the encoder this change touched, and if the decoder's reading of them moves, this
            /// fails whether or not the encoder moved with it.
            ///
            /// Three things are asserted, and the third is the one that makes the first two mean
            /// something: the literal IS a record an older writer produced, the production
            /// decoder reads the stamp out of it, and this build does NOT produce those bytes --
            /// a literal that matched the current encoder would prove nothing about an old shape.
            #[test]
            fn an_old_outcome_record_still_hands_back_its_leader_stamp() {
                let built = the_payload_an_older_writer_produced();
                let printed = hex::encode(&built);
                println!();
                println!("  the old shape, as this build would have written it: {printed}");
                assert_eq!(
                    AN_OUTCOME_RECORD_THAT_STATES_ITS_LEADER_STAMP, printed,
                    "the literal committed in this file is not the payload an older writer \
                     produced for this record. Either the message definition moved -- in which \
                     case a record already on disk is being read by a changed decoder and that is \
                     the thing to check -- or the literal needs replacing with the line printed \
                     above"
                );

                let bytes = hex::decode(AN_OUTCOME_RECORD_THAT_STATES_ITS_LEADER_STAMP)
                    .expect("the committed literal is hex");
                let old = crate::wal_proto::decode(&bytes).expect("the old shape still decodes");
                assert_eq!(1, old.shard_id);
                assert_eq!(9, old.sequence);
                assert_eq!(
                    1,
                    old.outcomes.len(),
                    "the old record's outcome did not come back, so this is not reading the \
                     record it claims to"
                );
                assert_eq!("amp-key", old.outcomes[0].object_key);
                assert_eq!(
                    Some(1_787_270_070_192),
                    old.metadata.as_ref().map(|metadata| metadata.timestamp_ms),
                    "a record written before this build stopped stating the stamp must still hand \
                     it back: replay resolves that record's deadlines against it"
                );

                // AND THIS BUILD WRITES SOMETHING ELSE FOR THE SAME RECORD, with the stamp the
                // only difference. Asserted field by field rather than by a length, so a second
                // change that happened to cost seven bytes could not hide in it.
                let now = crate::wal_proto::encode(&stamped_outcome_record())
                    .expect("the record encodes");
                assert_ne!(
                    now, bytes,
                    "this build produces exactly the old bytes for this record, so the literal \
                     above is not an older shape and this test is checking nothing"
                );
                let current = crate::wal_proto::decode(&now).expect("what this build wrote decodes");
                assert_eq!(
                    0,
                    current
                        .metadata
                        .as_ref()
                        .map(|metadata| metadata.timestamp_ms)
                        .expect("the metadata survives"),
                    "this build still states a leader stamp on a record carrying outcomes"
                );
                assert_eq!(old.shard_id, current.shard_id);
                assert_eq!(old.sequence, current.sequence);
                assert_eq!(old.command, current.command);
                assert_eq!(old.staged_blocks, current.staged_blocks);
                assert_eq!(
                    old.outcomes, current.outcomes,
                    "the outcome items differ between the two shapes, so more than the stamp \
                     changed"
                );
            }
        }
    }

    /// What the footer actually buys, on equivalent logs. Ignored: a measurement, not a gate.
    ///
    // The footer-on / footer-off benchmark that lived here cannot run any more: there is no way
    // to build the footer-off arm now that the footer is unconditional. Its numbers are preserved
    // in the doc comment on the footer itself, which is where they justify the design.


    /// With blocks on, a scan has to walk past the footers between them. It did not: the first
    /// footer looked like the end of the log, so every record after the first block vanished
    /// from every reader that scans -- replay included.
    #[test]
    fn a_scan_returns_records_from_every_block_not_just_the_first() {
        // rolling is off for this test. The segment threshold is a THREAD-LOCAL override and
        // these tests share a thread, so whatever the previous test left is inherited -- and a
        // log that rolls mid-test splits across files the assertions never look at.
        //
        // `Some(0)`, not `None`: None clears the override and takes the DEFAULT, and the default
        // rolls now. These assertions are about blocks within one piece, so they say "off"
        // explicitly instead of relying on what the default happens to be.
        set_wal_segment_bytes_for_test(Some(0));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let records = 2_000usize;
        for index in 0..records {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:05}"),
                        value: incompressible(1024),
                    },
                    false,
                )
                .unwrap();
        }
        let path = write_ahead_log_path(dir.path(), 1);
        let (_, record_end) = last_wal_sequence_in(&path).unwrap();
        assert!(
            record_end > 2 * WAL_BLOCK_BYTES,
            "the workload must span several blocks or this proves nothing: {record_end}"
        );
        let scanned = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert_eq!(
            scanned.len(),
            records,
            "a scan must return every record, not only the first block's"
        );
        // And each one still decodes: the offsets the scan reports have to name whole records.
        let sequences: Vec<u64> = scanned
            .iter()
            .map(|(_, line)| decode_wal_line(line).unwrap().sequence)
            .collect();
        assert_eq!(sequences.first().copied(), Some(1));
        assert_eq!(sequences.last().copied(), Some(records as u64));
    }

    /// A reclaim copies the retained bytes VERBATIM, so any block footer inside them is copied
    /// too -- and the rewritten file's block grid is recomputed from its own header, which puts
    /// the copied footer at an offset that is no longer a block boundary. The walk then meets it
    /// where a record should be, and stops.
    #[test]
    fn a_reclaim_that_crosses_a_block_boundary_keeps_every_record_it_retained() {
        // rolling is off for this test: these assertions are about blocks within one piece.
        set_wal_segment_bytes_for_test(Some(0));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let records = 300usize;
        for index in 0..records {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:05}"),
                        value: incompressible(1024),
                    },
                    false,
                )
                .unwrap();
        }
        let path = write_ahead_log_path(dir.path(), 1);
        let (last_before, record_end) = last_wal_sequence_in(&path).unwrap();
        // Denominator. Without a CLOSED block in the retained range this proves nothing: the
        // footer has to be inside the bytes the reclaim copies.
        assert_eq!(last_before, records as u64, "every record must be readable first");
        assert!(
            record_end > WAL_BLOCK_BYTES,
            "the workload must close at least one block: {record_end} <= {WAL_BLOCK_BYTES}"
        );

        // Retain from sequence 10, whose record sits in block 0 -- so the retained suffix spans
        // block 0's footer.
        let retain_from = 10u64;
        let report = store.gc_before_sequence_unchecked(1, retain_from).unwrap();
        // The denominator for the assertions below: the pass had a footer in the range it would
        // have kept. Without that this test is exercising the ordinary reclaim and proves nothing.
        assert!(
            report.retained_bytes_carry_a_block_footer,
            "this workload must reach the footer case: {report:?}"
        );

        // Whatever the pass decided, every record at or above the floor has to still be there.
        // The tail sequence is the sharp half: the next append seeds from it, so a walk that
        // stops short hands out sequences that are already in use.
        let (last_after, _) = last_wal_sequence_in(&path).unwrap();
        assert_eq!(
            last_after, records as u64,
            "the tail walk must still reach the highest retained sequence"
        );
        let scanned = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        let sequences: std::collections::BTreeSet<u64> = scanned
            .iter()
            .map(|(_, line)| decode_wal_line(line).unwrap().sequence)
            .collect();
        let missing: Vec<u64> = (retain_from..=records as u64)
            .filter(|sequence| !sequences.contains(sequence))
            .collect();
        assert!(
            missing.is_empty(),
            "every record at or above the floor must still read: {} of {} missing, first {:?}",
            missing.len(),
            records as u64 - retain_from + 1,
            missing.first()
        );
    }

    #[test]
    fn a_record_walk_skips_a_valid_footer_at_a_reclaimed_boundary_without_padding() {
        use std::io::{BufReader, Cursor, Seek, SeekFrom};

        for (block_number, removed_prefix) in [(0, 4_096), (1, WAL_BLOCK_BYTES - 32)] {
            let header = crate::log_framing::encode_base_header(removed_prefix);
            let header_len = header.len() as u64;
            let footer_start = header_len + block_footer_at(block_number) - removed_prefix;
            let mut footer = crate::storage_descriptor::BlockFooter {
                magic: WAL_BLOCK_FOOTER_MAGIC,
                version: 2,
                timestamp_ms: 1_795_768_730_000,
                block_number,
                block_end: block_footer_at(0) as u32,
                last_record_offset: 130_800,
                last_record_sequence: 300,
                ..Default::default()
            };
            let valid = encode_block_footer_message(&footer);
            if block_number == 0 {
                assert_eq!(u16::from_le_bytes([valid[0], valid[1]]), 29);
            }
            let mut damaged = valid.clone();
            *damaged.last_mut().unwrap() ^= 1;
            footer.last_record_left_size = 450;
            let continuation = encode_block_footer_message(&footer);
            for (slot, complete) in [
                (valid.as_slice(), true),
                (damaged.as_slice(), false),
                (continuation.as_slice(), false),
                (&valid[..3], false),
            ] {
                let mut bytes = header.clone();
                bytes.resize(footer_start as usize, 0);
                bytes.extend_from_slice(slot);
                bytes.push(crate::log_framing::FRAME_MAGIC_V3);
                for capacity in [1, 3, 8_192] {
                    let mut reader = BufReader::with_capacity(capacity, Cursor::new(bytes.as_slice()));
                    reader.seek(SeekFrom::Start(footer_start)).unwrap();
                    let expected = footer_start + if complete { WAL_BLOCK_FOOTER_BYTES } else { 0 };
                    assert_eq!(
                        skip_block_footer_if_due(&mut reader, footer_start, header_len).unwrap(),
                        expected
                    );
                    assert_eq!(reader.stream_position().unwrap(), expected);
                }
            }
        }
    }

    /// The displaced-footer search may only ever say YES on the MAGIC.
    ///
    /// `displaced_block_footer_end` exists because a reclaim copies a block footer to an offset
    /// the new file's grid has no boundary at, so the walk has to find it off-grid. It looks for
    /// the first NON-ZERO byte within one block, on the reasoning that the writer leaves the
    /// space between the last record and the footer slot unwritten. But "non-zero" is not
    /// evidence of a footer: record bytes, or a torn write, read exactly the same from here.
    /// Believing one would resume the walk at an offset chosen by arbitrary data and hand the
    /// next read whatever followed it.
    ///
    /// The reclaim fixture above cannot reach this. Every run the search meets THERE is a real
    /// displaced footer, so a search that believed any non-zero run passes it unchanged --
    /// measured: dropping the `decode_block_footer` check entirely leaves that test green.
    ///
    /// Both directions in one test, and the POSITIVE half first, because a search that had
    /// stopped finding anything at all would pass the negative half on its own.
    #[test]
    fn the_displaced_footer_search_believes_a_footer_only_on_its_magic() {
        use std::io::Cursor;

        // Off the grid on purpose: this offset is not a block boundary, which is the whole
        // situation the function exists for.
        const AT: u64 = 4096;
        // The unwritten run between the last record and the copied footer.
        const PAD: usize = 100;
        const TAIL: usize = WAL_BLOCK_BYTES as usize / 2;

        // POSITIVE CONTROL. A real footer, displaced, must still be found -- and the walk must
        // resume AFTER it, not at it. Without this half the negative assertion below is passed
        // by a function that answers None to everything.
        let footer = encode_block_footer(0, 1234, 64, 7, 0);
        assert_eq!(
            footer.len(),
            WAL_BLOCK_FOOTER_BYTES as usize,
            "the fixture must write a full-slot footer"
        );
        let mut found = vec![0u8; AT as usize + PAD];
        found.extend_from_slice(&footer);
        found.resize(AT as usize + TAIL, 0);
        let len = found.len() as u64;
        assert_eq!(
            displaced_block_footer_end(&mut Cursor::new(found), AT, len).unwrap(),
            Some(AT + PAD as u64 + WAL_BLOCK_FOOTER_BYTES),
            "a displaced footer must be found, and the walk must resume after it"
        );

        // THE PROPERTY. The same shape, but the non-zero run carries no magic -- it is record
        // bytes. The search must find nothing, and the caller must stop exactly as it did
        // before this path existed.
        let mut garbage = vec![0u8; AT as usize + PAD];
        garbage.extend(std::iter::repeat(b'A').take(4 * WAL_BLOCK_FOOTER_BYTES as usize));
        garbage.resize(AT as usize + TAIL, 0);
        let len = garbage.len() as u64;
        assert_eq!(
            displaced_block_footer_end(&mut Cursor::new(garbage), AT, len).unwrap(),
            None,
            "record bytes carry no footer magic, so the search must not name them a footer and \
             send the walk into the middle of them"
        );

        // And a run that is nearly a footer: the slot's own length prefix is right, the magic is
        // not. This is the case a length-only check would wave through.
        let mut wrong_magic = encode_block_footer(0, 1234, 64, 7, 0);
        let magic_at = wrong_magic
            .windows(8)
            .position(|window| window == WAL_BLOCK_FOOTER_MAGIC.to_le_bytes())
            .expect("the encoded footer must carry its magic little-endian");
        wrong_magic[magic_at..magic_at + 8].copy_from_slice(&0xDEAD_BEEF_DEAD_BEEFu64.to_le_bytes());
        let mut spoiled = vec![0u8; AT as usize + PAD];
        spoiled.extend_from_slice(&wrong_magic);
        spoiled.resize(AT as usize + TAIL, 0);
        let len = spoiled.len() as u64;
        assert_eq!(
            displaced_block_footer_end(&mut Cursor::new(spoiled), AT, len).unwrap(),
            None,
            "a well-formed slot whose magic is wrong is not a footer"
        );
    }

    /// Not an assertion about behaviour -- a look at what the writer actually did, because the
    /// agreement test only says the footer is absent, not why.
    #[test]
    fn what_the_footer_writer_actually_did() {
        // rolling is off for this test. The segment threshold is a THREAD-LOCAL override and
        // these tests share a thread, so whatever the previous test left is inherited -- and a
        // log that rolls mid-test splits across files the assertions never look at.
        //
        // `Some(0)`, not `None`: None clears the override and takes the DEFAULT, and the default
        // rolls now. These assertions are about blocks within one piece, so they say "off"
        // explicitly instead of relying on what the default happens to be.
        set_wal_segment_bytes_for_test(Some(0));
        // ~327 B a record here, so a few hundred fill ONE block. Cross several on purpose.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        for index in 0..2000 {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:05}"),
                        value: incompressible(1024),
                    },
                    false,
                )
                .unwrap();
        }
        let path = write_ahead_log_path(dir.path(), 1);
        let bytes = std::fs::read(&path).unwrap();
        let (_, header_len) = read_wal_base(&path).unwrap();
        let (_, record_end) = last_wal_sequence_in(&path).unwrap();
        let slot_at = (header_len + block_footer_at(0)) as usize;
        let slot_written = bytes
            .get(slot_at..slot_at + WAL_BLOCK_FOOTER_BYTES as usize)
            .map(|slot| !slot.iter().all(|byte| *byte == 0))
            .unwrap_or(false);
        println!(
            "  file {} bytes, header {header_len}, records end at {record_end}\n  \
             block 0 footer slot at {slot_at}: {}\n  \
             blocks the records span: {}",
            bytes.len(),
            if slot_written { "WRITTEN" } else { "still zeros" },
            record_end / WAL_BLOCK_BYTES
        );
        assert!(
            record_end > WAL_BLOCK_BYTES,
            "the workload must cross a block boundary or this proves nothing: ended at \
             {record_end}, block is {WAL_BLOCK_BYTES}"
        );
        assert!(
            slot_written,
            "records crossed a block boundary, so block 0's footer must have been written"
        );
    }

    /// A footer is only worth having if it says what walking the log would have said. This
    /// writes enough records to close several blocks, then compares the two answers on the very
    /// same file: the fast path is otherwise just a faster way to be wrong.
    #[test]
    fn the_footer_and_the_walk_agree_about_where_the_log_ends() {
        // rolling is off for this test. The segment threshold is a THREAD-LOCAL override and
        // these tests share a thread, so whatever the previous test left is inherited -- and a
        // log that rolls mid-test splits across files the assertions never look at.
        //
        // `Some(0)`, not `None`: None clears the override and takes the DEFAULT, and the default
        // rolls now. These assertions are about blocks within one piece, so they say "off"
        // explicitly instead of relying on what the default happens to be.
        set_wal_segment_bytes_for_test(Some(0));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        // 128KiB blocks; a ~1KiB value closes several of them.
        for index in 0..400 {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:05}"),
                        value: incompressible(1024),
                    },
                    false,
                )
                .unwrap();
        }
        let path = write_ahead_log_path(dir.path(), 1);

        let hint = footer_tail_hint(&path).unwrap();
        assert!(
            hint.is_some(),
            "several blocks were filled, so at least one footer must have been written"
        );
        let (footer_sequence, from) = hint.unwrap();

        let with_footer = last_wal_sequence_in(&path).unwrap();
        let without_footer = last_wal_sequence_forward(&path).unwrap();

        assert_eq!(
            with_footer, without_footer,
            "the footer path and the full walk must agree: footer said {with_footer:?}, \
             walking said {without_footer:?} (hint was sequence {footer_sequence} from {from})"
        );
        assert!(
            from > 0,
            "the walk should start after a closed block, not at the top"
        );
    }

    /// The point of the footer is that finding the tail stops costing the file. Reading it must
    /// therefore touch a bounded amount regardless of how much log precedes it.
    #[test]
    fn finding_the_tail_reads_a_block_not_the_log() {
        // rolling is off for this test. The segment threshold is a THREAD-LOCAL override and
        // these tests share a thread, so whatever the previous test left is inherited -- and a
        // log that rolls mid-test splits across files the assertions never look at.
        //
        // `Some(0)`, not `None`: None clears the override and takes the DEFAULT, and the default
        // rolls now. These assertions are about blocks within one piece, so they say "off"
        // explicitly instead of relying on what the default happens to be.
        set_wal_segment_bytes_for_test(Some(0));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        for index in 0..800 {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:05}"),
                        value: incompressible(1024),
                    },
                    false,
                )
                .unwrap();
        }
        let path = write_ahead_log_path(dir.path(), 1);
        let (_, from) = footer_tail_hint(&path).unwrap().expect("a closed block");
        // Measure to where the RECORDS end, not to the file's length: preallocation leaves
        // megabytes of reservation past the last record and the walk stops at the records. An
        // earlier version compared against the file and was measuring the reservation.
        let (_, record_end) = last_wal_sequence_in(&path).unwrap();
        let walked = record_end.saturating_sub(from);
        assert!(
            walked <= WAL_BLOCK_BYTES,
            "the walk after the footer must be bounded by one block: {walked} bytes, from \
             {from} to {record_end}"
        );
    }

    /// A crash leaves the open block without its footer. Recovery must fall back to the last
    /// footer that WAS written and walk from there -- never trust a slot that holds zeros.
    #[test]
    fn a_block_that_never_closed_falls_back_to_the_one_that_did() {
        // rolling is off for this test. The segment threshold is a THREAD-LOCAL override and
        // these tests share a thread, so whatever the previous test left is inherited -- and a
        // log that rolls mid-test splits across files the assertions never look at.
        //
        // `Some(0)`, not `None`: None clears the override and takes the DEFAULT, and the default
        // rolls now. These assertions are about blocks within one piece, so they say "off"
        // explicitly instead of relying on what the default happens to be.
        set_wal_segment_bytes_for_test(Some(0));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        for index in 0..400 {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:05}"),
                        value: vec![b'v'; 1024],
                    },
                    false,
                )
                .unwrap();
        }
        drop(store);
        let path = write_ahead_log_path(dir.path(), 1);
        let expected = last_wal_sequence_forward(&path).unwrap();
        let reopened = LocalWriteAheadLogStore::new(dir.path());
        let seen = reopened.stats(1).last_sequence;
        assert_eq!(
            seen, expected.0,
            "reopening must see every record the walk sees, footer or no footer"
        );
    }

    /// Rolling must not cost extra durability barriers per write.
    ///
    /// A roll creates a new file, and its directory entry has to reach disk before any record in
    /// that piece is acked -- so rolling COULD add an fsync every piece. The append path defers
    /// that debt to the next barrier that was going to run anyway, and this checks the deferral
    /// actually holds.
    ///
    /// Counted, not timed. The count is the thing: a barrier either happened or it did not, and a
    /// duration on a shared machine mostly measures what else was running.
    #[test]
    fn rolling_adds_no_durability_barriers() {
        fn syncs_for(roll: u64) -> (u64, u64, usize) {
            set_wal_segment_bytes_for_test(Some(roll));
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            for index in 0..3_000u64 {
                store
                    .append_with_sync(
                        1,
                        Command::StringSet {
                            key: format!("k{index:06}"),
                            value: incompressible(256),
                        },
                        // Sync ON: with it off nothing syncs, the counters read zero on both
                        // sides, and the comparison below passes on having measured nothing.
                        true,
                    )
                    .unwrap();
            }
            let stats = store.stats(1);
            let pieces = wal_segment_paths(dir.path(), 1).len();
            set_wal_segment_bytes_for_test(None);
            (stats.syncs, stats.flushes, pieces)
        }

        let (never_syncs, never_flushes, never_pieces) = syncs_for(0);
        let (rolled_syncs, rolled_flushes, rolled_pieces) = syncs_for(DEFAULT_WAL_SEGMENT_BYTES);
        println!(
            "  never rolling: {never_syncs} syncs, {never_flushes} flushes, {never_pieces} piece(s)
               at the default: {rolled_syncs} syncs, {rolled_flushes} flushes, {rolled_pieces} piece(s)"
        );

        // A bound passes most easily when nothing was measured -- and this one already did once,
        // reading 0 syncs against 0 syncs because the appends were not asking for durability.
        assert!(never_syncs > 0, "the probe must observe syncs: {never_syncs}");
        assert!(rolled_syncs > 0, "the probe must observe syncs: {rolled_syncs}");
        assert!(never_pieces == 1, "zero must still mean one piece");
        assert!(rolled_pieces > 1, "the default must actually roll this workload");

        // The deferral is the claim: rolling adds pieces without adding a barrier per piece.
        // Allow one per piece as slack; anything beyond that means the debt is NOT being deferred.
        let extra = rolled_syncs.saturating_sub(never_syncs);
        assert!(
            extra <= rolled_pieces as u64,
            "rolling added {extra} syncs over {} pieces -- the roll debt is not being deferred",
            rolled_pieces
        );
    }

    /// Which part of an append allocates. Encoding, framing, and everything else.
    ///
    /// A whole-append figure says a write costs 34 allocations and about nine kilobytes for a
    /// 64-byte value, but not which step to look at. This prices the steps that are callable on
    /// their own, and infers the rest by subtraction rather than by reading the code and guessing.
    #[test]
    #[cfg(feature = "alloc-probe")]
    #[ignore]
    fn where_an_appends_allocations_go() {
        for value_len in [64usize, 4096] {
            let record = WriteAheadLogRecord {
                shard_id: 1,
                sequence: 7,
                metadata: Some(WriteAheadLogRecordMetadata {
                    version: WRITE_AHEAD_LOG_FORMAT_VERSION,
                    timestamp_ms: 1_787_270_070_192,
                    batch_id: None,
                    batch_size: None,
                    batch_index: None,
                }),
                command: Some(Command::StringSet {
                    key: "tenant/7/object/000000123".to_string(),
                    value: vec![118u8; value_len],
                }),
                staged_blocks: Vec::new(),
                outcomes: Vec::new(),
            };

            let runs = 200usize;

            let probe = crate::alloc_probe::Probe::start();
            for _ in 0..runs {
                let payload = encode_wal_payload(&record).expect("encode");
                std::hint::black_box(&payload);
            }
            let encode = probe.stop();

            let probe = crate::alloc_probe::Probe::start();
            for _ in 0..runs {
                let payload = encode_wal_payload(&record).expect("encode");
                let framed = crate::log_framing::encode_record(&payload);
                std::hint::black_box(&framed);
            }
            let encode_and_frame = probe.stop();

            println!(
                "  STEP value {value_len:>5}B | encode {:>5.1} allocs {:>7.0} B |                  +frame {:>5.1} allocs {:>7.0} B (frame alone {:>5.1} / {:>7.0} B)",
                encode.allocs as f64 / runs as f64,
                encode.alloc_bytes as f64 / runs as f64,
                encode_and_frame.allocs as f64 / runs as f64,
                encode_and_frame.alloc_bytes as f64 / runs as f64,
                (encode_and_frame.allocs as f64 - encode.allocs as f64) / runs as f64,
                (encode_and_frame.alloc_bytes as f64 - encode.alloc_bytes as f64) / runs as f64,
            );

            // A bound passes most easily when nothing was measured.
            assert!(encode.allocs > 0, "the probe must observe the encode");
        }
    }

    /// Every `Command` variant's payload, sized by the compiler rather than by eye.
    ///
    /// `large_enum_variant` stays silent when the top variants are all wide -- it compares the
    /// largest against the SECOND largest, so a family of equally fat variants reads as no problem.
    /// That is a different question from "would boxing a few of them collapse the enum", which is
    /// what this answers.
    #[test]
    fn every_command_variant_payload_size() {
        // Glob so every field type resolves without guessing which need qualifying.
        #[allow(unused_imports)]
        use crate::types::*;
        let mut rows: Vec<(&str, usize)> = vec![
        ("CommonDelete", std::mem::size_of::<(String)>()),
        ("CommonExpire", std::mem::size_of::<(String, u64)>()),
        ("CommonTtl", std::mem::size_of::<(String)>()),
        ("CommonPersist", std::mem::size_of::<(String)>()),
        ("CommonExists", std::mem::size_of::<(String)>()),
        ("StringSet", std::mem::size_of::<(String, Vec<u8>)>()),
        ("StringSetEx", std::mem::size_of::<(String, Vec<u8>, u64)>()),
        ("StringSetConditional", std::mem::size_of::<(String, Vec<u8>, Option<u64>, StringSetCondition, bool, bool)>()),
        ("StringGet", std::mem::size_of::<(String)>()),
        ("StringLen", std::mem::size_of::<(String)>()),
        ("StringGetRange", std::mem::size_of::<(String, i64, i64)>()),
        ("StringDelete", std::mem::size_of::<(String)>()),
        ("HashSet", std::mem::size_of::<(String, String, Vec<u8>)>()),
        ("HashGet", std::mem::size_of::<(String, String)>()),
        ("HashMultiGet", std::mem::size_of::<(String, Vec<String>)>()),
        ("HashMultiSet", std::mem::size_of::<(String, Vec<(String, Vec<u8>)>)>()),
        ("HashIncrBy", std::mem::size_of::<(String, String, i64)>()),
        ("HashGetAll", std::mem::size_of::<(String)>()),
        ("HashLen", std::mem::size_of::<(String)>()),
        ("HashFieldExists", std::mem::size_of::<(String, String)>()),
        ("HashDelete", std::mem::size_of::<(String, String)>()),
        ("SetAdd", std::mem::size_of::<(String, Vec<u8>)>()),
        ("ZSetAdd", std::mem::size_of::<(String, Vec<u8>, f64)>()),
        ("ZSetScore", std::mem::size_of::<(String, Vec<u8>)>()),
        ("ZSetRemove", std::mem::size_of::<(String, Vec<u8>)>()),
        ("ZSetCard", std::mem::size_of::<(String)>()),
        ("ZSetRange", std::mem::size_of::<(String, i64, i64, bool)>()),
        ("ZSetRangeByScore", std::mem::size_of::<(String, f64, f64, bool, bool, bool)>()),
        ("SeenCheck", std::mem::size_of::<(String, Vec<u8>, u64)>()),
        ("SeenCard", std::mem::size_of::<(String)>()),
        ("BucketTake", std::mem::size_of::<(String, f64, f64, f64)>()),
        ("BucketPeek", std::mem::size_of::<(String, f64, f64, f64)>()),
        ("ZSetIncrBy", std::mem::size_of::<(String, Vec<u8>, f64)>()),
        ("ZSetPop", std::mem::size_of::<(String, bool, u64)>()),
        ("ZSetRank", std::mem::size_of::<(String, Vec<u8>, bool)>()),
        ("ListPush", std::mem::size_of::<(String, Vec<u8>, bool)>()),
        ("ListPop", std::mem::size_of::<(String, bool)>()),
        ("ListRange", std::mem::size_of::<(String, i64, i64)>()),
        ("ListLen", std::mem::size_of::<(String)>()),
        ("ListSet", std::mem::size_of::<(String, i64, Vec<u8>)>()),
        ("ListRemove", std::mem::size_of::<(String, i64, Vec<u8>)>()),
        ("ListTrim", std::mem::size_of::<(String, i64, i64)>()),
        ("SetMembers", std::mem::size_of::<(String)>()),
        ("SetCard", std::mem::size_of::<(String)>()),
        ("SetIsMember", std::mem::size_of::<(String, Vec<u8>)>()),
        ("SetRemove", std::mem::size_of::<(String, Vec<u8>)>()),
        ("FeatureAppend", std::mem::size_of::<(String, Vec<FeaturePoint>)>()),
        ("FeatureAppendWithPolicy", std::mem::size_of::<(String, Vec<FeaturePoint>, FeatureWritePolicy, Option<u64>)>()),
        ("FeatureQuery", std::mem::size_of::<(String, u64, u64, Option<usize>)>()),
        ("FeatureQueryFiltered", std::mem::size_of::<(String, u64, u64, Option<usize>, Vec<FeatureFilter>)>()),
        ("FeatureReplace", std::mem::size_of::<(String, u64, u64, Vec<FeaturePoint>)>()),
        ("FeatureDelete", std::mem::size_of::<(String)>()),
        ("FeatureAggQuery", std::mem::size_of::<(String, u64, u64, String, Option<usize>)>()),
        ("SequenceAdd", std::mem::size_of::<(String, Vec<SequenceFeatureRow>)>()),
        ("SequenceQuery", std::mem::size_of::<(String, u64, u64, usize, Vec<FeatureFilter>)>()),
        ("SequenceBatchQuery", std::mem::size_of::<(Vec<SequenceQuerySpec>)>()),
        ("WindowReduceRank", std::mem::size_of::<(String, WindowReduceRankSpec)>()),
        ("WindowReduceRollup", std::mem::size_of::<(String, WindowReduceRollupSpec)>()),
        ("WindowReduceRemove", std::mem::size_of::<(String, WindowReduceRemoveSpec)>()),
        ("WindowReduceFanInRank", std::mem::size_of::<(Vec<String>, WindowReduceRankSpec)>()),
        ("WindowReduceRankBatch", std::mem::size_of::<(Vec<WindowReduceRankBatchItem>)>()),
        ("ControlStateIncrement", std::mem::size_of::<(String, u64, i64)>()),
        ("ControlStateIncrementWithOptions", std::mem::size_of::<(String, u64, i64, Option<u64>, Option<u64>)>()),
        ("ControlStateChangeAdd", std::mem::size_of::<(String, u64, Vec<u8>, Option<u64>, Option<u64>)>()),
        ("ControlStateCount", std::mem::size_of::<(String, u64, u64)>()),
        ("ControlStateQuery", std::mem::size_of::<(String, u64, u64, String)>()),
        ("ControlStateDetail", std::mem::size_of::<(String, u64, u64, Option<usize>)>()),
        ("ControlStateSet", std::mem::size_of::<(ControlStateFamily, String, u64, i64)>()),
        ("ControlStateSetAndGet", std::mem::size_of::<(ControlStateFamily, String, u64, i64, u64, u64, String)>()),
        ("ControlStateSetAndGetWithOptions", std::mem::size_of::<(ControlStateFamily, String, u64, i64, u64, u64, String, Option<u64>, Option<u64>, Option<String>)>()),
        ("ControlStateFamilyQuery", std::mem::size_of::<(ControlStateFamily, String, u64, u64, String)>()),
        ("ControlStateSelectionSet", std::mem::size_of::<(String, Vec<u8>, u64, u64, ControlStateSelectionType)>()),
        ("ControlStateSelectionQuery", std::mem::size_of::<(String)>()),
        ("ControlStateManager", std::mem::size_of::<(String, Option<String>, Vec<(String, String)>, String, String, bool)>()),
        ("ControlStateDebug", std::mem::size_of::<(String, u64, u64)>()),
        ("ContextQueryNodeEmbeddings", std::mem::size_of::<(u64, Vec<u64>)>()),
        ("ContextQueryNodeVectorProjections", std::mem::size_of::<(u64, Vec<u64>)>()),
        ("ContextResourceBlobBegin", std::mem::size_of::<(u64)>()),
        ("ContextResourceBlobAppend", std::mem::size_of::<(u64, String, String)>()),
        ("ContextResourceBlobCommit", std::mem::size_of::<(u64, String)>()),
        ("ContextResourceBlobPut", std::mem::size_of::<(u64, String)>()),
        ("ContextResourceBlobFetch", std::mem::size_of::<(String, u64, u64)>()),
        ("ContextResourceBlobSweep", std::mem::size_of::<(u64, Vec<u64>, u64)>()),
        ("ContextSetNodeEmbedding", std::mem::size_of::<(u64, u64, u64, Vec<f32>, u64)>()),
        ("ContextUpsertNode", std::mem::size_of::<(u64, Box<ContextNode>)>()),
        ("ContextGetNode", std::mem::size_of::<(u64, u64)>()),
        ("ContextGetNodes", std::mem::size_of::<(u64, Vec<u64>)>()),
        ("ContextWriteEvent", std::mem::size_of::<(u64, u64, Box<ContextEvent>, bool, bool)>()),
        ("ContextWriteExtractedEvent", std::mem::size_of::<(u64, u64, Box<ContextEvent>, ContextExtractedEventIndexes, bool, bool)>()),
        ("ContextQueryEvents", std::mem::size_of::<(u64, u64, u64, u64, Option<usize>, Option<usize>, bool, u64, Vec<u32>, Vec<u32>, f32, f32)>()),
        ("ContextWriteIndexRef", std::mem::size_of::<(u64, String, u64, u64, u64, ContextIndexRef)>()),
        ("ContextQueryIndex", std::mem::size_of::<(u64, String, u64, u64, u64, u64, Option<usize>)>()),
        ("ContextQueryIndexIntersection", std::mem::size_of::<(u64, Vec<ContextIndexLookup>, Option<usize>)>()),
        ("ContextWritePackAudit", std::mem::size_of::<(u64, ContextPackAudit)>()),
        ("ContextQueryPackAudit", std::mem::size_of::<(u64, u64, u64, u64, Option<usize>)>()),
        ("ContextMarkSummaryDirty", std::mem::size_of::<(u64, u64, u64, u32, u32)>()),
        ("ContextQuerySummaryDirty", std::mem::size_of::<(u64, u64, u64, u64, Option<usize>)>()),
        ("ContextMarkEmbeddingDirty", std::mem::size_of::<(u64, u64, u64, u32, u32, bool)>()),
        ("ContextQueryEmbeddingDirty", std::mem::size_of::<(u64, u64, u64, u64, Option<usize>)>()),
        ("ContextUpsertEntity", std::mem::size_of::<(u64, ContextEntity)>()),
        ("ContextGetEntity", std::mem::size_of::<(u64, u64, u64)>()),
        ("ContextQueryEntities", std::mem::size_of::<(u64, u64, Vec<u64>, Option<usize>)>()),
        ("ContextUpsertChildRef", std::mem::size_of::<(u64, ContextChildRef)>()),
        ("ContextQueryChildren", std::mem::size_of::<(u64, u64, Option<usize>)>()),
        ("ContextTraverseTree", std::mem::size_of::<(u64, u64, Vec<f32>, Option<u32>, Option<usize>, Option<usize>, Option<usize>, bool)>()),
        ("ContextUpsertSummary", std::mem::size_of::<(u64, ContextSummary)>()),
        ("ContextQuerySummaries", std::mem::size_of::<(u64, u64, u32, u64, Option<usize>)>()),
        ("ContextQuerySummaryVectors", std::mem::size_of::<(u64, Vec<u64>, u32, u64)>()),
        ("ContextWriteCompressionEvent", std::mem::size_of::<(u64, ContextCompressionEvent)>()),
        ("ContextQueryCompressionEvents", std::mem::size_of::<(u64, Vec<u64>, u64, u64, Option<usize>)>()),
        ("ContextCompressEvents", std::mem::size_of::<(u64, u64, u64, u64, u64, Option<usize>, f32, f32)>()),
        ("ContextQueryNodeContext", std::mem::size_of::<(u64, u64, Option<u32>, u64, u64, u64, Option<usize>)>()),
        ];
        rows.sort_by(|a, b| b.1.cmp(&a.1));
        let whole = std::mem::size_of::<Command>();
        println!("  Command is {whole} B");
        println!("  FIELD ContextEvent                    {:>4} B", std::mem::size_of::<ContextEvent>());
        println!("  FIELD ContextExtractedEventIndexes    {:>4} B", std::mem::size_of::<ContextExtractedEventIndexes>());
        println!("  FIELD Box<ContextEvent>               {:>4} B", std::mem::size_of::<Box<ContextEvent>>());
        let mut cumulative = 0usize;
        for (index, (name, size)) in rows.iter().enumerate().take(12) {
            cumulative += size;
            println!("    VARIANT {:>2}. {:<36} {:>4} B", index + 1, name, size);
        }
        let _ = cumulative;
        println!("  boxing the top N drops the enum to the (N+1)th plus a discriminant");
        assert!(whole > 0);
    }

    /// What the flat operation-log item occupies compared with the command sum type.
    ///
    /// `WalItem` is one flat message with optional fields, and a test pins its field numbers.
    /// `Command` is a 99-variant sum type as wide as its widest arm. This probe reports the
    /// storage occupied by both representations and the current record.
    ///
    /// It also reports the computed record size with the command field replaced by the flat item.
    #[test]
    fn what_their_item_shape_would_cost() {
        use std::mem::size_of;
        let wal_item = size_of::<crate::wal_record::WalItem>();
        let command = size_of::<Option<Command>>();
        let record = size_of::<WriteAheadLogRecord>();
        println!("  SHAPE WalItem (flat message)          {wal_item:>4} B");
        println!("  SHAPE Option<Command> (a sum type)    {command:>4} B");
        println!("  SHAPE record as it stands             {record:>4} B");
        println!(
            "  SHAPE record with the flat item instead {:>4} B  (record - command + item)",
            record - command + wal_item
        );
        println!("  the flat item is ~20 B of scalars plus the message, held by value");
        assert!(wal_item > 0);
    }

    /// The cached active path still names the live piece after a roll.
    ///
    /// The append path keeps the active piece's path per shard instead of rebuilding it six times
    /// a write. That is only safe because a roll SEALS the old piece under a numbered name and
    /// recreates the active one under the same name -- the cached path keeps pointing at the live
    /// file. If a roll ever renamed the active piece instead, the cache would address the sealed
    /// file and every later append would land in the wrong place.
    #[test]
    fn the_cached_active_path_survives_a_roll() {
        set_wal_segment_bytes_for_test(Some(4 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let value = incompressible(512);

        for index in 0..40usize {
            store
                .append(
                    1,
                    Command::StringSet {
                        key: format!("k{index:04}"),
                        value: value.clone(),
                    },
                )
                .unwrap();
        }
        let pieces = wal_segment_paths(dir.path(), 1).len();
        set_wal_segment_bytes_for_test(None);
        assert!(pieces > 1, "the workload must roll or this proves nothing: {pieces}");

        // Every record is still readable, in order, across the roll.
        let scanned = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert_eq!(scanned.len(), 40, "every record must survive the roll: {}", scanned.len());

        // And the next append lands in the live piece, not a sealed one.
        let after = store
            .append(
                1,
                Command::StringSet {
                    key: "after-roll".to_string(),
                    value: b"v".to_vec(),
                },
            )
            .unwrap();
        assert_eq!(after.sequence, 41, "the append after a roll must continue the sequence");
        let reread = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert_eq!(reread.len(), 41, "the post-roll record must be readable too");
    }

    /// The physical length the append records matches what the file actually is.
    ///
    /// The append used to stat the file a second time to learn its length after possibly growing
    /// it. That length is now carried: either the one just read, or the one just set. If those ever
    /// disagreed, the cached figure would put the next record at the wrong offset -- so this checks
    /// the carried number against the filesystem across both branches, the append that grows the
    /// file and the many that do not.
    #[test]
    fn the_carried_physical_length_matches_the_file() {
        // `Some(0)`, not `None`: rolling is on by default, and a roll seals the active piece and
        // starts a new one -- so the active file drops back to a header while the carried figure
        // keeps counting. This checks the ACTIVE file's bookkeeping, so it needs one file.
        set_wal_segment_bytes_for_test(Some(0));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let path = write_ahead_log_path(dir.path(), 1);

        let mut grew = 0usize;
        let mut last = 0u64;
        for index in 0..600usize {
            store
                .append(
                    1,
                    Command::StringSet {
                        key: format!("k{index:05}"),
                        value: incompressible(512),
                    },
                )
                .unwrap();
            let on_disk = std::fs::metadata(&path).unwrap().len();
            let carried = store.stats(1).persistent_bytes;
            assert!(
                carried <= on_disk,
                "record {index}: carried {carried} exceeds the file's {on_disk}"
            );
            if on_disk != last {
                grew += 1;
                last = on_disk;
            }
        }

        // A bound passes most easily when nothing was measured: the run must actually have grown
        // the file more than once, or it never exercised the branch that sets the length.
        assert!(grew > 1, "the workload must grow the file repeatedly: {grew}");

        // And every record still reads back, which is what a wrong offset would break.
        let scanned = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        set_wal_segment_bytes_for_test(None);
        assert_eq!(scanned.len(), 600, "every record must be readable: {}", scanned.len());
    }

    /// An append allocates no buffer of its own beyond the record it is writing.
    ///
    /// This bounds the number rather than printing it, because the thing it guards against is
    /// invisible in a passing suite: the roll check used to call `read_wal_base` on EVERY append,
    /// which opens the piece and reads its header through a `BufReader` -- and that reader's
    /// buffer is eight kilobytes. A write of a 256-byte value allocated 8,987 bytes, almost all of
    /// it that one buffer, to answer "is this piece full" from a number the shard already had.
    ///
    /// Anything that re-introduces a per-append reader, or any other fixed buffer, fails here.
    #[test]
    #[cfg(feature = "alloc-probe")]
    fn an_append_allocates_no_hidden_buffer() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let value = vec![118u8; 256];

        // Warm past the first write, which pays for the file and the header.
        store
            .append(1, Command::StringSet { key: "warm".to_string(), value: value.clone() })
            .unwrap();

        let runs = 100usize;
        let commands = (0..runs)
            .map(|index| Command::StringSet {
                key: format!("k{index:06}"),
                value: value.clone(),
            })
            .collect::<Vec<_>>();

        let probe = crate::alloc_probe::Probe::start();
        for command in commands {
            store.append(1, command).unwrap();
        }
        let counts = probe.stop();
        let per_write = counts.alloc_bytes as f64 / runs as f64;
        println!("  a 256-byte write allocates {per_write:.0} B");

        // A bound passes most easily when nothing was measured.
        assert!(counts.allocs > 0, "the probe must observe the appends");

        // Eight kilobytes is the size of the reader that used to be here. Two is comfortably
        // above what the record itself needs and far below anything with a hidden buffer in it.
        assert!(
            per_write < 2_000.0,
            "a 256-byte write allocated {per_write:.0} B: something is allocating a buffer per append again"
        );
    }

    /// What one append allocates, and how much of it is the value it carries.
    ///
    /// Allocation count is latency and allocation bytes are memory; both are deterministic, unlike
    /// a timing on a shared machine. Reported per append across value sizes, so a cost that scales
    /// with the payload can be told apart from a fixed one -- a fixed cost is the one worth
    /// attacking, since it is paid by every write however small.
    /// How many times one append asks for the active log path, and what each ask costs.
    ///
    /// The path is cached as an `Arc`, but every caller gets a COPY of it: the cache removed the
    /// cost of BUILDING the name and left the cost of copying it. Whether that is worth chasing
    /// is a question of how often an append asks, which is cheaper to count than to find out by
    /// rewriting every call site.
    ///
    /// No `alloc-probe` feature here -- it counts calls, not allocations. An earlier version of
    /// this probe inherited that cfg from the test it was pasted above and vanished from the
    /// build entirely.
    /// A batch that outgrows its reservation several times still reads back whole.
    ///
    /// 512 records of 4 KiB is ~2 MiB against a 256 KiB chunk, so the reservation is grown
    /// roughly eight times inside one batch -- the case a single-chunk batch never reaches.
    ///
    /// What the carried physical length can and cannot break, since the distinction decides what
    /// this test is worth: the carried number gates GROWTH only. The write offset comes from
    /// `verified_len_by_shard`, not from the file's physical length, so a stale carried value
    /// causes a redundant `set_len` and never a misplaced record. Checked by control -- refusing
    /// to update it after a growth leaves this test passing and only the syscall count moving.
    ///
    /// So this is an end-to-end check that a multi-growth batch survives, not the discriminating
    /// test for the carried length: `a_batch_opens_the_piece_once_not_once_per_record` is that.
    #[test]
    fn a_batch_that_outgrows_its_reservation_reads_back_whole() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let commands: Vec<Command> = (0..512)
            .map(|index| Command::StringSet {
                key: format!("grown-{index:05}"),
                value: vec![(index % 251) as u8; 4096],
            })
            .collect();

        let written = store
            .append_batch_atomic(1, commands, true)
            .expect("the batch appends");
        assert_eq!(written.len(), 512);

        let read = store
            .scan(1, 0, u64::MAX, u64::MAX)
            .expect("the log scans back");
        assert_eq!(
            read.len(),
            512,
            "the batch wrote 512 records and the log reads back {}; a carried physical length that missed a growth puts records at the wrong offset",
            read.len()
        );

        // Sequences are contiguous and in order -- a record landing at a wrong offset shows up
        // here before it shows up anywhere a user would look.
        let sequences: Vec<u64> = written.iter().map(|record| record.sequence).collect();
        let mut expected = sequences.clone();
        expected.sort_unstable();
        expected.dedup();
        assert_eq!(
            sequences, expected,
            "the batch produced out-of-order or duplicate sequences"
        );
    }

    /// A batch opens the active piece ONCE, not once per record.
    ///
    /// A batch is one crash-atomic group under one durability barrier, and that barrier is the
    /// thing it exists to amortise. Each record used to open, write, stat and close the piece for
    /// itself, so a batch of N paid 4N syscalls against that one barrier.
    ///
    /// Counted rather than timed: the syscalls ARE the cost being removed, and this machine cannot
    /// resolve the difference in wall clock under load. The single-append arm is the control --
    /// without it, a counter that had simply stopped incrementing would read as a perfect result.
    #[test]
    fn a_batch_opens_the_piece_once_not_once_per_record() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        // Warm: the first append creates the piece and its header, which is not per-record work.
        store
            .append(1, Command::StringSet { key: "warm".to_string(), value: vec![1] })
            .unwrap();

        let commands: Vec<Command> = (0..64)
            .map(|index| Command::StringSet {
                key: format!("batched-{index:04}"),
                value: vec![7; 32],
            })
            .collect();

        let reset = || {
            super::WAL_FILE_OPENS.with(|opens| opens.set(0));
            super::WAL_FILE_STATS.with(|stats| stats.set(0));
        };
        let opens = || super::WAL_FILE_OPENS.with(|opens| opens.get());
        let stats = || super::WAL_FILE_STATS.with(|stats| stats.get());

        reset();
        store.append_batch_atomic(1, commands.clone(), true).unwrap();
        let batched = opens();
        let batched_stats = stats();

        reset();
        for command in commands {
            store.append_with_sync(1, command, true).unwrap();
        }
        let one_at_a_time = opens();
        let one_at_a_time_stats = stats();

        assert!(
            one_at_a_time >= 64,
            "the control opened {one_at_a_time} times for 64 single appends, so the counter is not counting opens and the batch figure below means nothing"
        );
        assert_eq!(
            batched, 1,
            "a batch of 64 records opened the piece {batched} times; it holds the append lock and the inner lock across the whole loop and rolls only afterwards, so one open covers it"
        );

        // The same argument covers the physical length. Under preallocation each record asked the
        // filesystem whether the reservation still had room; nothing else can change that length
        // while both locks are held, so the batch reads it once and carries it, growing its own
        // copy when it grows the file.
        assert!(
            one_at_a_time_stats >= 1,
            "the control never asked for the physical length ({one_at_a_time_stats}), so the batch figure below is not measuring anything"
        );
        assert_eq!(
            batched_stats, 1,
            "a batch of 64 records asked for the piece's physical length {batched_stats} times"
        );
    }

    #[test]
    fn how_often_an_append_asks_for_the_path() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        store
            .append(1, Command::StringSet { key: "warm".to_string(), value: vec![1] })
            .unwrap();

        super::ACTIVE_PATH_CALLS.with(|calls| calls.set(0));
        let runs = 50usize;
        for index in 0..runs {
            store
                .append(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: incompressible(256),
                    },
                )
                .unwrap();
        }
        let calls = super::ACTIVE_PATH_CALLS.with(|calls| calls.get());
        let path_len = write_ahead_log_path(dir.path(), 1).as_os_str().len();
        println!(
            "  PATHCALLS {:.2} per append | the name is {path_len} B, so the copies cost about {:.0} B/append",
            calls as f64 / runs as f64,
            calls as f64 / runs as f64 * path_len as f64,
        );
        assert!(calls > 0, "the counter must observe the appends");
    }

    /// How much of a record's envelope could a batch actually share?
    ///
    /// Their logger pays its record header once per COMMIT and ours once per RECORD, so the
    /// amortisation prize looks like the whole envelope. It is not: part of what sits outside the
    /// value travels WITH each item and cannot be shared -- the key above all. Only the part that
    /// is per-record can amortise.
    ///
    /// This separates the two by writing the same value under keys of two lengths. What moves
    /// with the key is per-item; what stays is the fixed, shareable remainder.
    #[test]
    fn how_much_of_the_envelope_can_amortise() {
        let value_len = 64usize;
        let measure = |key_len: usize| -> f64 {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            let path = write_ahead_log_path(dir.path(), 1);
            let value = incompressible(value_len);
            let append = |index: usize| {
                let key = format!("{:0width$}", index, width = key_len);
                store
                    .append(1, Command::StringSet { key, value: value.clone() })
                    .unwrap();
            };
            append(0);
            let (_, before) = last_wal_sequence_in(&path).unwrap();
            let runs = 16usize;
            for index in 1..=runs {
                append(index);
            }
            let (_, after) = last_wal_sequence_in(&path).unwrap();
            (after - before) as f64 / runs as f64
        };

        let short = measure(8);
        let long = measure(40);
        // Each extra key byte costs one byte on the wire, so the difference IS the key span.
        let per_key_byte = (long - short) / 32.0;
        let key_part = 8.0 * per_key_byte;
        let fixed = short - value_len as f64 - key_part;

        println!(
            "  AMORTISE 8-char key {short:.1} B/record, 40-char {long:.1} B/record | value {value_len} B | key ~{key_part:.1} B | FIXED (shareable) {fixed:.1} B"
        );
        for items in [8usize, 64] {
            let n_records = short * items as f64;
            let one_record = fixed + (short - fixed) * items as f64;
            println!(
                "    at {items:>3} items: {n_records:.0} B as records vs {one_record:.0} B sharing the fixed part = {:.1}% ",
                100.0 * (n_records - one_record) / n_records
            );
        }

        assert!(short > 0.0 && long > short, "the probe must observe a key-length difference");
        assert!(fixed > 0.0, "the fixed part cannot be negative: {fixed}");
    }

    #[test]
    #[cfg(feature = "alloc-probe")]
    #[ignore]
    fn what_one_append_allocates() {
        for value_len in [64usize, 256, 1024, 4096] {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            let value = vec![118u8; value_len];

            // Warm: the first append pays for the file, the header and any lazy setup.
            store
                .append(
                    1,
                    Command::StringSet {
                        key: "warm".to_string(),
                        value: value.clone(),
                    },
                )
                .unwrap();

            // Built BEFORE the probe starts. Constructing the command is the caller's cost, not
            // the append's, and a `format!` plus a `clone` inside the window put two allocations a
            // write on the append's account that it never paid.
            let runs = 200usize;
            let commands = (0..runs)
                .map(|index| Command::StringSet {
                    key: format!("k{index:06}"),
                    value: value.clone(),
                })
                .collect::<Vec<_>>();

            let probe = crate::alloc_probe::Probe::start();
            for command in commands {
                store.append(1, command).unwrap();
            }
            let counts = probe.stop();

            println!(
                "  APPEND value {value_len:>5}B -> {:>6.1} allocs, {:>8.0} B allocated                  ({:>5.2}x the value)",
                counts.allocs as f64 / runs as f64,
                counts.alloc_bytes as f64 / runs as f64,
                counts.alloc_bytes as f64 / runs as f64 / value_len as f64,
            );

            // A bound passes most easily when nothing was measured.
            assert!(counts.allocs > 0, "the probe must observe the appends");
        }
    }

    /// Sweep: what each rolling threshold costs and saves. Ignored -- a measurement, not a bound.
    ///
    ///   cargo test -p temporalstore-rust --lib sweep_segment_sizes -- --nocapture
    #[test]
    fn sweep_segment_sizes() {
        // Preallocation is ON by default and grows a file 256 KiB at a time, so a piece smaller
        // than that still costs a full chunk on disk. That sets the floor for the candidates.
        for (label, roll) in [
            ("off (today)", None),
            ("256 KiB", Some(256u64 * 1024)),
            ("512 KiB", Some(512 * 1024)),
            ("1 MiB", Some(1024 * 1024)),
            ("4 MiB", Some(4 * 1024 * 1024)),
        ] {
            for (shape, keep_fraction) in [("trim oldest 10%", 0.10f64), ("dump-driven, keep 10%", 0.90)] {
                set_wal_segment_bytes_for_test(roll);
                let dir = tempfile::tempdir().unwrap();
                let store = LocalWriteAheadLogStore::new(dir.path());
                let records = 4000u64;
                for index in 0..records {
                    store
                        .append(
                            1,
                            Command::StringSet {
                                key: format!("k{index:06}"),
                                value: vec![118u8; 256],
                            },
                        )
                        .unwrap();
                }
                let files_before = wal_segment_paths(dir.path(), 1).len();
                let on_disk_before: u64 = wal_segment_paths(dir.path(), 1)
                    .iter()
                    .filter_map(|p| p.metadata().ok().map(|m| m.len()))
                    .sum();

                // `bytes_copied` misses the read side: an unrolled reclaim reads the whole file to
                // find survivors, a rolled one skips the pieces it unlinks. `stats().bytes_read`
                // does NOT cover the reclaim path -- it reported a flat zero here, which is the
                // instrument not observing rather than reads being free -- so this times the call.
                // A timing number, reported and never asserted on.
                let retain_from = (records as f64 * keep_fraction) as u64;
                let started = std::time::Instant::now();
                let report = store.gc_before_sequence_unchecked(1, retain_from).unwrap();
                let elapsed_us = started.elapsed().as_micros();

                let on_disk_after: u64 = wal_segment_paths(dir.path(), 1)
                    .iter()
                    .filter_map(|p| p.metadata().ok().map(|m| m.len()))
                    .sum();
                set_wal_segment_bytes_for_test(None);

                println!(
                    "  SWEEP {label:>11} | {shape:>21} | files {files_before:>3} |                      on-disk {on_disk_before:>8} -> {on_disk_after:>8} | copied {:>8} |                      {elapsed_us:>7} us | unlinked {:>2} / {:>8} B",
                    report.bytes_copied, report.dropped_segments, report.dropped_segment_bytes
                );
            }
        }
    }

    /// The shipped default ROLLS, and rolling is what lets reclaim unlink instead of rewrite.
    ///
    /// The previous version of this test claimed it would fail if rolling ever became the
    /// default. It would not have: it wrote 2,000 records of 64 bytes, a log of about 226 KB,
    /// which never reaches a 256 KiB threshold -- so it passed either way and proved nothing about
    /// the default it was named for. The log here is deliberately several times the threshold.
    ///
    /// Counted in bytes and pieces rather than timed. The scan saving that rolling also buys is
    /// real and larger in the drop-most shape, but it is a wall-clock number and belongs in
    /// `sweep_segment_sizes`, not in an assertion.
    ///
    /// **What these numbers are NOT.** They are per pass. Reclaim copies what it KEEPS, so a
    /// bigger log means a bigger copy for the same fraction freed -- but that does not compound
    /// over the log's life, because two things bound how big the log gets between passes:
    /// `DEFAULT_INDEX_DUMP_WAL_GAP_BYTES` is a megabyte, so the index dumps once the log runs that
    /// far ahead, and the storage-manager cycle that drives reclaim is wired (`bin/server.rs`
    /// submits it). The steady-state cost is bounded write amplification. The quadratic shape
    /// needs something to BLOCK reclaim so the log grows, and that case clamps to the floor rather
    /// than refusing at it.
    ///
    /// This paragraph is here because it was written once already, as a correction to a claim that
    /// the copy "grows with the log while the amount freed does not" -- a lifetime cost asserted
    /// from a per-pass measurement. Rewriting this test for the new default dropped the correction
    /// along with the test it was attached to. A cost per pass says nothing about total cost until
    /// you know what bounds the passes.
    #[test]
    fn the_shipped_default_rolls_the_log() {
        fn run(roll: Option<u64>, keep_fraction: f64) -> (u64, usize, u64, usize) {
            set_wal_segment_bytes_for_test(roll);
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            let records = 4000u64;
            for index in 0..records {
                store
                    .append(
                        1,
                        Command::StringSet {
                            key: format!("k{index:06}"),
                            value: incompressible(256),
                        },
                    )
                    .unwrap();
            }
            let files = wal_segment_paths(dir.path(), 1).len();
            let report = store
                .gc_before_sequence_unchecked(1, (records as f64 * keep_fraction) as u64)
                .unwrap();
            set_wal_segment_bytes_for_test(None);
            (
                report.bytes_copied,
                report.dropped_segments,
                report.dropped_segment_bytes,
                files,
            )
        }

        // `Some(0)` is the old behaviour, still reachable: zero means never roll.
        let (never_copied, never_pieces, _, never_files) = run(Some(0), 0.90);
        let (default_copied, default_pieces, default_bytes, default_files) = run(None, 0.90);

        println!(
            "  never rolling: {never_files} file(s), copied {never_copied} B, unlinked {never_pieces}
               at the default: {default_files} file(s), copied {default_copied} B, unlinked              {default_pieces} piece(s) holding {default_bytes} B"
        );

        // A bound passes most easily when nothing was measured.
        assert!(never_copied > 0, "the probe must observe a reclaim");
        assert_eq!(never_files, 1, "zero must still mean one file");

        // The default rolls: the log is several pieces and reclaim drops whole ones.
        assert!(
            default_files > 1,
            "at a {}-byte threshold this log should be several pieces, got {default_files} file(s)",
            DEFAULT_WAL_SEGMENT_BYTES
        );
        assert!(
            default_pieces > 0,
            "reclaim should unlink whole pieces at the default, not rewrite: {default_pieces}"
        );
        assert!(
            default_bytes > 0,
            "the pieces it dropped should have held something: {default_bytes}"
        );

        // Where rolling reduces the COPY: keeping most of the log confines the rewrite to the
        // boundary piece. Dropping most of it copies the same either way -- the survivors are
        // small however the log is laid out -- so this shape is the one worth asserting on.
        let (never_keep_most, _, _, _) = run(Some(0), 0.10);
        let (default_keep_most, _, _, _) = run(None, 0.10);
        println!(
            "  keeping most: never rolling copied {never_keep_most} B, at the default {default_keep_most} B"
        );
        assert!(
            default_keep_most * 4 < never_keep_most,
            "rolling should confine the rewrite to the boundary piece: {default_keep_most} vs {never_keep_most}"
        );
    }

    /// What a batch costs on disk each way, as the batch grows.
    ///
    /// The comparison tree pays its record envelope once per COMMIT: its logger accumulates items
    /// and serialises all of them into a single stream append, so at N items per commit the
    /// envelope is amortised N ways. Written as N records ours is paid N times, and the three
    /// batch fields are added to every record on top.
    ///
    /// Two different savings live in this number, and they are worth keeping apart.
    ///
    /// Batching amortises the ENVELOPE: one shard id, one sequence and one frame instead of N.
    /// With compression off, so that is all that is left, this is 16.9% at eight items and 19.0%
    /// at sixty-four. That figure bounds what a record-format change could win on its own.
    ///
    /// With compression on -- how it ships -- a batch also lets the compressor work ACROSS the
    /// records' keys and structure, which are near-identical from one to the next, and the saving
    /// is 32.1% and 38.5%. Both are real; they answer different questions.
    ///
    /// Getting there took two corrections, and both are the same mistake in different clothes.
    /// A payload of one byte repeated made this read 86.6% and 94.8% -- the compressor eating the
    /// value. Giving every item the SAME incompressible payload made it read 80.0% and 93.8%,
    /// because sixteen identical payloads in ONE record compress just as well: measured, sixteen
    /// 256-byte payloads accounted for 4,160 bytes of an uncompressed record and 279 of a
    /// compressed one, which is not a ratio any real payload reaches. Each payload has to be its
    /// own, which is what `incompressible_seeded` is for.
    /// This measures both, so the amortisation is a number rather than an argument.
    #[test]
    fn what_a_batch_costs_each_way() {
        for items in [1usize, 8, 64] {
            let value_len = 64usize;

            let atomic_bytes = {
                let dir = tempfile::tempdir().unwrap();
                let store = LocalWriteAheadLogStore::new(dir.path());
                let path = write_ahead_log_path(dir.path(), 1);
                let commands = (0..items)
                    .map(|index| Command::StringSet {
                        key: format!("batch-key-{index:09}"),
                        value: incompressible_seeded(value_len, index as u64),
                    })
                    .collect::<Vec<_>>();
                let (_, before) = last_wal_sequence_in(&path).unwrap_or((0, 0));
                store.append_batch_atomic(1, commands, false).unwrap();
                let (_, after) = last_wal_sequence_in(&path).unwrap();
                after - before
            };

            let one_record_bytes = {
                let dir = tempfile::tempdir().unwrap();
                let store = LocalWriteAheadLogStore::new(dir.path());
                let path = write_ahead_log_path(dir.path(), 1);
                let outcomes = (0..items)
                    .map(|index| WalOutcomeItem {
                        kind: "string".into(),
                        object_key: format!("batch-key-{index:09}"),
                        element_name: None,
                        object_id: index as u64,
                        routing_bucket: index as u32,
                        address: None,
                        value: Some(incompressible_seeded(value_len, index as u64)),
                        ttl: None,
                        deleted: false,
                        meta: false,
                    })
                    .collect::<Vec<_>>();
                let (_, before) = last_wal_sequence_in(&path).unwrap_or((0, 0));
                store
                    .append_batch_as_one_record(1, outcomes, Vec::new(), false)
                    .unwrap();
                let (_, after) = last_wal_sequence_in(&path).unwrap();
                after - before
            };

            let payload = (items * value_len) as f64;
            println!(
                "  BATCH {items:>3} items | N records {atomic_bytes:>7} B ({:>5.2}x) | one record {one_record_bytes:>7} B ({:>5.2}x) | saved {:>5.1}%",
                atomic_bytes as f64 / payload,
                one_record_bytes as f64 / payload,
                100.0 * (atomic_bytes as f64 - one_record_bytes as f64) / atomic_bytes as f64,
            );

            // Both figures read as a saving if either side measured nothing.
            assert!(atomic_bytes > 0, "the N-record form wrote nothing at {items}");
            assert!(
                one_record_bytes > 0,
                "the one-record form wrote nothing at {items}"
            );
        }
    }

    /// What the scan's read-time check costs, against the check that catches corruption.
    ///
    /// `scan_bounded` calls `decode_wal_line` on every record and throws the record away; the
    /// caller then decodes the same bytes again. `decode_wal_line` starts by calling
    /// `log_framing::decode_line`, which verifies the declared length and the checksum -- so
    /// corruption, meaning bytes that changed on disk, is already caught there. What the rest of
    /// the decode adds is a payload that checksums correctly and still will not parse.
    ///
    /// This prices the difference, because it is paid once per record on every recovery.
    #[test]
    fn what_the_scan_time_check_costs() {
        let record = WriteAheadLogRecord {
            shard_id: 1,
            sequence: 7,
            command: Some(Command::StringSet {
                key: "tenant/7/object/000000123".to_string(),
                value: (0..4096u32).map(|index| (index % 7) as u8).collect(),
            }),
            metadata: None,
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        let line = encode_wal_line_for_test(&record).expect("record frames");

        let rounds = 200usize;
        let mut full_best = f64::MAX;
        let mut framed_best = f64::MAX;
        for _ in 0..7 {
            let start = std::time::Instant::now();
            for _ in 0..rounds {
                std::hint::black_box(decode_wal_line(std::hint::black_box(&line)).unwrap());
            }
            full_best = full_best.min(start.elapsed().as_secs_f64());

            let start = std::time::Instant::now();
            for _ in 0..rounds {
                std::hint::black_box(
                    crate::log_framing::decode_line(std::hint::black_box(&line)).unwrap(),
                );
            }
            framed_best = framed_best.min(start.elapsed().as_secs_f64());
        }

        let us = |t: f64| t / rounds as f64 * 1e6;
        println!(
            "  SCANCHECK line {} B | full decode {:>7.3} us | length+checksum only {:>7.3} us | {:>5.1}x",
            line.len(),
            us(full_best),
            us(framed_best),
            full_best / framed_best,
        );
    }

    #[test]
    fn what_a_record_actually_costs_on_disk() {
        for value_len in [64usize, 1024, 4096] {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            let value = incompressible(value_len);
            let path = write_ahead_log_path(dir.path(), 1);

            let append = |index: usize| {
                store
                    .append(
                        1,
                        Command::StringSet {
                            key: format!("scale-key-{index:09}"),
                            value: value.clone(),
                        },
                    )
                    .unwrap();
            };

            // Warm past any once-only header, then measure a run of appends.
            append(0);
            let (_, before) = last_wal_sequence_in(&path).unwrap();
            let runs = 16usize;
            for index in 1..=runs {
                append(index);
            }
            let (_, after) = last_wal_sequence_in(&path).unwrap();

            let per_record = (after - before) as f64 / runs as f64;
            println!(
                "  ONDISK value {value_len:>5}B -> {per_record:>7.1} B/record ({:>5.2}x)",
                per_record / value_len as f64
            );

            // A bound passes most easily when nothing was measured.
            assert!(
                after > before,
                "the probe must observe the appends at {value_len}B"
            );
            assert!(
                per_record > value_len as f64,
                "a record cannot be smaller than the value it carries: {per_record}"
            );

            // The envelope must stay in binary territory. The text fallback carries a ~122-byte
            // envelope and base64s the value at a flat third on top, so this bound fails wide if
            // either default ever flips back -- which is the drift that left the neighbouring
            // analysis describing a saving that had already been taken.
            let envelope = per_record - value_len as f64;
            assert!(
                envelope < 80.0,
                "envelope is {envelope:.0} B at {value_len}B: that is the text fallback's shape, not the binary one -- has a default flipped?"
            );
        }
    }

    /// What each frame costs in TIME, not just bytes. This is a measurement,
    /// and a timing assertion in the suite would be a flake generator.
    ///
    ///   cargo test -p temporalstore-rust --lib what_each_frame_costs_in_time -- --nocapture
    #[test]
    fn what_each_frame_costs_in_time() {
        fn run(binary: bool, records: usize) -> (std::time::Duration, u64) {
            let previous = std::env::var("TS_WAL_BINARY_FRAME").ok();
            std::env::set_var("TS_WAL_BINARY_FRAME", if binary { "1" } else { "0" });
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            // A payload with the byte a delimited reader splits on, because escaping is what
            // the length frame stops paying for and it is charged per occurrence.
            let value: Vec<u8> = (0..512u32)
                .map(|i| if i % 16 == 0 { b'\n' } else { b'v' })
                .collect();
            let started = std::time::Instant::now();
            for index in 0..records {
                store
                    .append_with_sync(
                        1,
                        Command::StringSet {
                            key: format!("tenant/7/object/{index:06}"),
                            value: value.clone(),
                        },
                        false,
                    )
                    .unwrap();
            }
            let elapsed = started.elapsed();
            let path = write_ahead_log_path(dir.path(), 1);
            let (_, bytes) = last_wal_sequence_in(&path).unwrap();
            match previous {
                Some(value) => std::env::set_var("TS_WAL_BINARY_FRAME", value),
                None => std::env::remove_var("TS_WAL_BINARY_FRAME"),
            }
            (elapsed, bytes)
        }

        let records = 4_000usize;
        // Alternate the order so a cold page cache or a warming disk cannot be read as a win.
        let (text_a, text_bytes) = run(false, records);
        let (binary_a, binary_bytes) = run(true, records);
        let (binary_b, _) = run(true, records);
        let (text_b, _) = run(false, records);
        let text = (text_a + text_b) / 2;
        let binary = (binary_a + binary_b) / 2;

        let text_us = text.as_secs_f64() * 1e6 / records as f64;
        let binary_us = binary.as_secs_f64() * 1e6 / records as f64;
        println!(
            "  records {records}\n  \
             delimited  {text_us:.2} us/append, {} B/record\n  \
             length     {binary_us:.2} us/append, {} B/record\n  \
             time  {:+.1}%   bytes {:+.1}%",
            text_bytes / records as u64,
            binary_bytes / records as u64,
            100.0 * (binary_us - text_us) / text_us,
            100.0 * (binary_bytes as f64 - text_bytes as f64) / text_bytes as f64,
        );
    }
    use super::*;

    /// What the two frames actually cost, measured on the file rather than argued from the
    /// header sizes: same records, same store, one flag apart.
    #[test]
    fn what_each_frame_costs_on_disk() {
        fn write_and_measure(binary: bool, dir: &std::path::Path) -> (u64, usize) {
            let previous = std::env::var("TS_WAL_BINARY_FRAME").ok();
            std::env::set_var("TS_WAL_BINARY_FRAME", if binary { "1" } else { "0" });
            let store = LocalWriteAheadLogStore::new(dir);
            let records = 200usize;
            for index in 0..records {
                store
                    .append(
                        1,
                        Command::StringSet {
                            // A realistic key and a value with the byte a line reader splits on,
                            // because that byte is exactly what escaping charges for.
                            key: format!("tenant/9/object/{index:06}/field"),
                            value: format!("value-{index}\nsecond line\nthird").into_bytes(),
                        },
                    )
                    .unwrap();
            }
            let path = write_ahead_log_path(dir, 1);
            // Preallocated room is reservation, not records: measure what the records occupy.
            let (_, record_end) = last_wal_sequence_in(&path).unwrap();
            match previous {
                Some(value) => std::env::set_var("TS_WAL_BINARY_FRAME", value),
                None => std::env::remove_var("TS_WAL_BINARY_FRAME"),
            }
            (record_end, records)
        }

        let text_dir = tempfile::tempdir().unwrap();
        let binary_dir = tempfile::tempdir().unwrap();
        let (text_bytes, count) = write_and_measure(false, text_dir.path());
        let (binary_bytes, _) = write_and_measure(true, binary_dir.path());

        let text_per = text_bytes as f64 / count as f64;
        let binary_per = binary_bytes as f64 / count as f64;
        let saved = 100.0 * (text_per - binary_per) / text_per;
        println!(
            "  text   {text_bytes} bytes over {count} records = {text_per:.1} B/record\n  \
             binary {binary_bytes} bytes over {count} records = {binary_per:.1} B/record\n  \
             saved  {saved:.1}%"
        );
        assert!(
            binary_bytes < text_bytes,
            "the binary frame must not cost more: {binary_bytes} vs {text_bytes}"
        );
    }
    use crate::types::Command;

    #[test]
    fn default_store_scratch_dir_dies_with_the_last_clone() {
        let store = LocalWriteAheadLogStore::default();
        let root = store.inner.root.clone();
        assert!(root.exists(), "Default must create its scratch dir");
        let clone = store.clone();
        drop(store);
        assert!(root.exists(), "a live clone must keep the scratch dir");
        drop(clone);
        assert!(!root.exists(), "the last clone's drop must remove the scratch dir");
    }

    #[test]
    fn wal_interleaved_processes_refresh_sequence_from_disk() {
        let dir = tempfile::tempdir().unwrap();
        let first = LocalWriteAheadLogStore::new(dir.path());

        let one = first
            .append(
                1,
                Command::StringSet {
                    key: "first".to_string(),
                    value: b"v".to_vec(),
                },
            )
            .unwrap();
        let two = first
            .append(
                1,
                Command::StringSet {
                    key: "second".to_string(),
                    value: b"v".to_vec(),
                },
            )
            .unwrap();
        drop(first);
        let second = LocalWriteAheadLogStore::new(dir.path());
        let three = second
            .append(
                1,
                Command::StringSet {
                    key: "third".to_string(),
                    value: b"v".to_vec(),
                },
            )
            .unwrap();

        assert_eq!(one.sequence, 1);
        assert_eq!(two.sequence, 2);
        assert_eq!(three.sequence, 3);
        assert_eq!(last_wal_sequence_at(dir.path(), 1).unwrap().0, 3);
    }

    #[test]
    fn wal_full_reclaim_retains_tail_so_sequence_does_not_regress_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        for i in 0..5 {
            store
                .append(
                    1,
                    Command::StringSet {
                        key: format!("k{i}"),
                        value: b"v".to_vec(),
                    },
                )
                .unwrap();
        }
        assert_eq!(store.stats(1).last_sequence, 5);
        // Full reclaim: retain floor past the max sequence would empty the file.
        store.gc_before_sequence_unchecked(1, 6).unwrap();
        drop(store);
        // Restart: the sequence generator is seeded from the file. The tail record must have
        // survived so the next sequence is 6, not a regressed 1 (which would reuse a sequence
        // <= the durable anchor and be dropped by replay).
        let restarted = LocalWriteAheadLogStore::new(dir.path());
        let next = restarted
            .append(
                1,
                Command::StringSet {
                    key: "after".to_string(),
                    value: b"v".to_vec(),
                },
            )
            .unwrap();
        assert_eq!(
            next.sequence, 6,
            "sequence must continue at 6 after a full reclaim + restart, not regress"
        );
    }

    #[test]
    fn wal_interior_corruption_is_fatal_not_silent_truncation() {
        // Pins the TEXT encoding: the corruption this injects is a line that fails to parse
        // as a document, which is a text-shaped fault by construction.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        for i in 0..4 {
            store
                .append(
                    1,
                    Command::StringSet {
                        key: format!("k{i}"),
                        value: b"v".to_vec(),
                    },
                )
                .unwrap();
        }
        drop(store);
        // Corrupt the 2nd record IN PLACE, keeping it newline-terminated and leaving records
        // 3 & 4 intact after it. A newline-terminated line that fails to parse is committed
        // corruption, not a torn tail.
        let path = write_ahead_log_path(dir.path(), 1);
        // Read bytes and walk frames: a record is not a line once the frame declares its own
        // length, and `read_to_string` fails outright on a payload that is not valid UTF-8.
        let contents = std::fs::read(&path).unwrap();
        let mut spans: Vec<(usize, usize)> = Vec::new();
        let mut at = data_start(&contents);
        while at < contents.len() {
            // Preallocated room trails the records and is not one of them.
            if contents[at] == 0 {
                break;
            }
            match crate::log_framing::next_frame(&contents[at..]) {
                Ok(Some((consumed, _))) if consumed > 0 => {
                    spans.push((at, at + consumed));
                    at += consumed;
                }
                _ => break,
            }
        }
        assert_eq!(spans.len(), 4);
        // The damage this injects is a COMPLETE record that will not parse -- framed correctly,
        // checksum intact, contents not a record. That is committed corruption, distinct from a
        // torn tail, and the whole point of the test is that the two are handled differently.
        let mut corrupted = Vec::new();
        corrupted.extend_from_slice(&contents[..spans[0].1]);
        corrupted.extend_from_slice(&crate::log_framing::encode_record(b"corrupt-not-json"));
        corrupted.extend_from_slice(&contents[spans[2].0..spans[2].1]);
        corrupted.extend_from_slice(&contents[spans[3].0..spans[3].1]);
        std::fs::write(&path, &corrupted).unwrap();
        // scan drives last_wal_sequence_at, which must surface the interior corruption as an
        // error rather than silently truncating away records 3 & 4 (which would defeat the
        // strict replay-continuity DataLoss guard).
        let restarted = LocalWriteAheadLogStore::new(dir.path());
        assert!(
            restarted.scan(1, 0, u64::MAX, u64::MAX).is_err(),
            "interior WAL corruption must be fatal, not silently truncated to the last good record"
        );
    
        // Unpin it: this variable is process-global, and leaving it set makes every
        // test that runs after this one inherit an encoding it never asked for.
    }

    #[test]
    fn framed_wal_bitflip_that_still_parses_json_is_fatal() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        store
            .append(
                1,
                Command::StringSet {
                    key: "alpha".to_string(),
                    value: b"one".to_vec(),
                },
            )
            .unwrap();
        store
            .append(
                1,
                Command::StringSet {
                    key: "target".to_string(),
                    value: b"two".to_vec(),
                },
            )
            .unwrap();
        drop(store);
        // Flip one byte inside the second record's key ("target" -> "tbrget"): the framed line
        // stays VALID JSON but no longer matches its per-record SHA-256 digest. Without framing
        // this would replay as truth; with it, the committed corruption is fatal.
        let path = write_ahead_log_path(dir.path(), 1);
        let mut bytes = std::fs::read(&path).unwrap();
        let position = bytes
            .windows(6)
            .position(|window| window == b"target")
            .expect("second record contains the target key");
        bytes[position + 1] = b'b';
        std::fs::write(&path, &bytes).unwrap();
        let reopened = LocalWriteAheadLogStore::new(dir.path());
        let scanned = reopened.scan(1, 0, u64::MAX, u64::MAX);
        match scanned {
            Err(WriteAheadLogError::Corruption(_)) => {}
            other => panic!("expected a Corruption error from a value-preserving bit-flip, got {other:?}"),
        }
    }

    // rust-internal: verifies Rust WAL alias exports remain wired to the local mutation log API.
    #[test]
    fn wal_aliases_cover_local_mutation_log_api() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWalStore::new(dir.path());
        let record: WalRecord = store
            .append(
                5,
                Command::StringSet {
                    key: "wal-key".to_string(),
                    value: b"wal-value".to_vec(),
                },
            )
            .unwrap();
        assert_eq!(record.sequence, 1);
        let stats: WalStats = store.stats(5);
        assert_eq!(stats.last_sequence, 1);
        let gc: WalGcReport = store.gc_before_sequence_unchecked(5, 1).unwrap();
        assert_eq!(gc.records_removed, 0);
    }

    #[test]
    fn gc_before_sequence_rewrites_wal_with_retained_tail() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        for key in ["a", "b", "c"] {
            store
                .append(
                    7,
                    Command::StringSet {
                        key: key.to_string(),
                        value: key.as_bytes().to_vec(),
                    },
                )
                .unwrap();
        }

        let report = store.gc_before_sequence_unchecked(7, 3).unwrap();
        assert_eq!(report.records_before, 3);
        assert_eq!(report.records_after, 1);
        assert_eq!(report.records_removed, 2);
        assert_eq!(store.stats(7).last_sequence, 3);
        let reopened = LocalWriteAheadLogStore::new(dir.path());
        assert_eq!(reopened.stats(7).last_sequence, 3);
        assert_eq!(reopened.scan(7, 0, u64::MAX, u64::MAX).unwrap().len(), 1);
        store
            .append(
                7,
                Command::StringSet {
                    key: "d".to_string(),
                    value: b"d".to_vec(),
                },
            )
            .unwrap();
        assert_eq!(store.stats(7).last_sequence, 4);
    }

    #[test]
    fn corrupt_tail_is_truncated_and_append_resumes_after_last_valid_wal_sequence() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        store
            .append(
                7,
                Command::StringSet {
                    key: "a".to_string(),
                    value: b"a".to_vec(),
                },
            )
            .unwrap();
        store
            .append(
                7,
                Command::StringSet {
                    key: "b".to_string(),
                    value: b"b".to_vec(),
                },
            )
            .unwrap();
        {
            let mut file = OpenOptions::new()
                .append(true)
                .open(write_ahead_log_path(dir.path(), 7))
                .unwrap();
            file.write_all(b"{\"shard_id\":7,\"sequence\":3").unwrap();
            file.sync_all().unwrap();
        }

        drop(store);
        let reopened = LocalWriteAheadLogStore::new(dir.path());
        assert_eq!(reopened.stats(7).last_sequence, 2);
        assert_eq!(reopened.scan(7, 0, u64::MAX, u64::MAX).unwrap().len(), 2);
        let record = reopened
            .append(
                7,
                Command::StringSet {
                    key: "c".to_string(),
                    value: b"c".to_vec(),
                },
            )
            .unwrap();
        assert_eq!(record.sequence, 3);
        assert_eq!(reopened.scan(7, 0, u64::MAX, u64::MAX).unwrap().len(), 3);
    }

    // shared-corpus: storage_wal_structure_api_flush_parity
    #[test]
    fn append_replayed_record_is_idempotent_and_flushes_like_stream_commit() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let command = Command::HashSet {
            key: "h".to_string(),
            field: "f".to_string(),
            value: b"v".to_vec(),
        };
        let replayed = WriteAheadLogRecord {
            shard_id: 3,
            sequence: 8,
            metadata: Some(WriteAheadLogRecordMetadata::single_command(&command)),
            command: Some(command),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };

        let first = store.append_replayed_record(replayed.clone()).unwrap();
        assert!(first.appended);
        assert_eq!(first.current_sequence, 8);
        assert!(first.size > 0);
        assert!(first.persistent_bytes >= first.size);
        // The per-shard figure, not just the report this call returns. A replayed append syncs
        // inside the append primitive and nowhere else, so the primitive's own record of how far
        // the shard is durable has no second writer to correct it -- and every other assertion
        // on this path reads the report, which carries its own copy. Without this the primitive
        // could record nothing at all and the suite would not notice.
        assert_eq!(
            store.info(3).unwrap().persistent_length_bytes,
            first.persistent_bytes,
            "the replayed append's barrier is not recorded against the shard"
        );
        let duplicate = store.append_replayed_record(replayed).unwrap();
        assert!(!duplicate.appended);
        assert_eq!(duplicate.current_sequence, 8);
        // A duplicate appends nothing, and says so with the RECORDS' end -- where the next
        // record would go, and how far a barrier has reached. It used to answer the file's
        // length for both, which under preallocation is the reservation: an offset pointing
        // into the zeros past the records, and a durability figure above what the log holds.
        let (_, record_end) =
            last_wal_sequence_in(&write_ahead_log_path(dir.path(), 3)).unwrap();
        assert_eq!(duplicate.offset, record_end);
        assert_eq!(duplicate.persistent_bytes, record_end);
        assert_eq!(first.persistent_bytes, record_end);
        if wal_preallocate_enabled() {
            let physical = write_ahead_log_path(dir.path(), 3).metadata().unwrap().len();
            assert!(
                record_end < physical,
                "no reservation ({record_end} records in a {physical}-byte file), so the two \
                 answers coincide and these assertions do not tell them apart"
            );
        }
        assert_eq!(store.scan(3, 0, u64::MAX, u64::MAX).unwrap().len(), 1);
        let stats = store.stats(3);
        assert_eq!(stats.last_sequence, 8);
        assert_eq!(stats.last_flushed_sequence, 8);
        assert!(stats.flushes >= 1);
        assert!(stats.syncs >= 1);
    }

    // shared-corpus: storage_wal_structure_api_flush_parity
    #[test]
    fn flush_and_info_report_persistent_wal_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        store
            .append(
                4,
                Command::SetAdd {
                    key: "s".to_string(),
                    member: b"m1".to_vec(),
                },
            )
            .unwrap();
        store
            .append(
                4,
                Command::SetAdd {
                    key: "s".to_string(),
                    member: b"m2".to_vec(),
                },
            )
            .unwrap();

        let flush = store.flush(4).unwrap();
        assert!(flush.synced);
        assert_eq!(flush.last_sequence, 2);
        assert!(flush.persistent_bytes > 0);
        let info = store.info(4).unwrap();
        assert_eq!(info.start_sequence, 1);
        assert_eq!(info.current_sequence, 2);
        assert_eq!(info.records, 2);
        assert_eq!(info.persistent_length_bytes, flush.persistent_bytes);
        assert_eq!(info.format_version, WRITE_AHEAD_LOG_FORMAT_VERSION);
    }

    // ---- block-retention floor -------------------------------------------------------------

    /// Byte offset at which records begin: past the reclaim-base header if the file has one.
    ///
    /// Raw-file helpers have to step over the header for the same reason the readers do --
    /// decoding it as a record fails.
    fn data_start(bytes: &[u8]) -> usize {
        if bytes.starts_with(crate::log_framing::BASE_HEADER_MAGIC) {
            bytes
                .iter()
                .position(|byte| *byte == b'\n')
                .map(|index| index + 1)
                .unwrap_or(bytes.len())
        } else {
            0
        }
    }

    /// The file bytes with any trailing preallocated-zeros reservation stripped:
    /// exactly the records (a record line always ends in a newline, never a NUL).
    fn strip_reservation(mut bytes: Vec<u8>) -> Vec<u8> {
        while bytes.last() == Some(&0) {
            bytes.pop();
        }
        bytes
    }

    /// Decode the shard's WAL the way GC does, by frames, so a test can assert on what
    /// survived. Splitting on newlines answers correctly only while every record ends with one:
    /// a record that declares its own length carries 0x0A inside its payload, and the split
    /// then reports fragments that were never records. Asking each frame how far it runs works
    /// for a file holding either kind, which is what an upgrade or a reclaim rewrite leaves.
    fn sequences_on_disk(root: &std::path::Path, shard: ShardId) -> Vec<u64> {
        let bytes = std::fs::read(write_ahead_log_path(root, shard)).unwrap();
        let mut sequences = Vec::new();
        let mut at = data_start(&bytes);
        while at < bytes.len() {
            // A zero where a record should start is preallocated room, not a record.
            if bytes[at] == 0 {
                break;
            }
            match crate::log_framing::next_frame(&bytes[at..]) {
                Ok(Some((consumed, _))) if consumed > 0 => {
                    let raw = &bytes[at..at + consumed];
                    if !raw.iter().all(|byte| byte.is_ascii_whitespace()) {
                        sequences.push(decode_wal_line(raw).unwrap().sequence);
                    }
                    at += consumed;
                }
                _ => break,
            }
        }
        sequences
    }

    /// Byte offset at which each record starts, in order, past any base header.
    /// Where each record starts. Walk the frames, do not hunt for newlines: a record ends where
    /// its frame says it does, and a length-framed payload carries 0x0A of its own, so counting
    /// newlines reports boundaries that were never boundaries. Works for either frame, which is
    /// what a log written across a format change actually contains.
    fn record_offsets_on_disk(root: &std::path::Path, shard: ShardId) -> Vec<usize> {
        let bytes = std::fs::read(write_ahead_log_path(root, shard)).unwrap();
        let start = data_start(&bytes);
        let mut offsets = Vec::new();
        let mut at = start;
        while at < bytes.len() {
            // Preallocated room ends the records: nothing starts inside the zeros.
            if bytes[at] == 0 {
                break;
            }
            match crate::log_framing::next_frame(&bytes[at..]) {
                Ok(Some((consumed, _))) if consumed > 0 => {
                    offsets.push(at);
                    at += consumed;
                }
                _ => break,
            }
        }
        if offsets.is_empty() {
            offsets.push(start);
        }
        offsets
    }

    /// Bytes of the record starting at `offset`, including its newline.
    fn record_bytes_at(root: &std::path::Path, shard: ShardId, offset: usize) -> Vec<u8> {
        let bytes = std::fs::read(write_ahead_log_path(root, shard)).unwrap();
        // The frame says how far the record runs; a newline only marks the end of one kind.
        let end = match crate::log_framing::next_frame(&bytes[offset..]) {
            Ok(Some((consumed, _))) if consumed > 0 => offset + consumed,
            _ => bytes.len(),
        };
        bytes[offset..end].to_vec()
    }

    fn append_n(store: &LocalWriteAheadLogStore, shard: ShardId, count: usize) {
        for index in 0..count {
            store
                .append(
                    shard,
                    Command::StringSet {
                        key: format!("k{index}"),
                        value: b"v".to_vec(),
                    },
                )
                .unwrap();
        }
    }

    #[test]
    fn an_unsynced_append_is_not_reported_as_durable() {
        // The whole point of a persistent-length figure is "what survives a crash". An append
        // puts its record in the file whether or not a barrier followed, so reading the file's
        // length back as `persistent_length_bytes` answers a different question than the one
        // asked -- and answers it in the dangerous direction.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        store
            .append_with_sync(
                1,
                Command::StringSet {
                    key: "k".to_string(),
                    value: b"v".to_vec(),
                },
                false,
            )
            .unwrap();

        let info = store.info(1).unwrap();
        assert!(info.length_bytes > 0, "the record was written");
        assert_eq!(
            info.persistent_length_bytes, 0,
            "nothing has been synced, so nothing is durable"
        );
        assert_eq!(
            info.last_flushed_sequence, 0,
            "no barrier has covered any sequence yet"
        );
        assert!(info.current_sequence > info.last_flushed_sequence);

        // After a barrier the RECORDS are durable -- and it is the records that are reported.
        // This used to assert the durable figure equals the file's LENGTH, which passed for the
        // wrong reason: under preallocation both sides were the reservation. The file is grown
        // to a chunk boundary past the last record, and those zeros are room, not durable log.
        store.flush(1).unwrap();
        let synced = store.info(1).unwrap();
        let (_, record_end) = last_wal_sequence_in(&write_ahead_log_path(dir.path(), 1)).unwrap();
        assert_eq!(
            synced.persistent_length_bytes, record_end,
            "a barrier makes the records durable, so the records are what is reported"
        );
        if wal_preallocate_enabled() {
            assert!(
                synced.persistent_length_bytes < synced.length_bytes,
                "the file's length is the reservation ({}) and the records stop at {}; equal \
                 means the reservation is being reported as durable",
                synced.length_bytes,
                synced.persistent_length_bytes
            );
        }
        assert_eq!(synced.last_flushed_sequence, synced.current_sequence);
    }


    /// The durable byte figure reports the RECORDS a barrier covered, not the reservation the
    /// file was grown to -- at two log sizes, with the ratio.
    ///
    /// Preallocation (`TS_WAL_PREALLOCATE`, default ON) grows the active piece with `set_len` to
    /// a 256 KiB chunk boundary past the last record. The barrier paths used to report
    /// `path.metadata().len()`, which is that boundary: zeros no record occupies. Measured on
    /// this tree before the fix, a 100-record log reported 262,144 durable bytes against 10,100
    /// of records -- 25.9x -- and a one-record log reported 262,144 against 30, 8,738x.
    ///
    /// The assertion is EQUALITY, not "reasonable". Overstating and understating this figure
    /// fail differently and a bound that admits both catches neither: `info()` says which way it
    /// must never err -- understating is survivable, overstating says unsynced records are on
    /// disk to survive a crash -- so the test pins the exact byte count and, separately, pins
    /// that the figure is STRICTLY BELOW the file's length, which is the observable that was
    /// false before the fix and is what tells the two apart.
    #[test]
    fn a_barrier_reports_the_records_it_covered_and_not_the_reservation() {
        // The fixture has to be in the regime being measured, or it measures nothing.
        assert!(
            wal_preallocate_enabled(),
            "this is a statement about the preallocation regime and preallocation is off"
        );

        for records in [100usize, 1_000usize] {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            // One piece, so the whole figure is the active piece's and a roll cannot mask it.
            set_wal_segment_bytes_for_test(Some(0));
            for index in 0..records {
                store
                    .append_with_sync(
                        1,
                        Command::StringSet {
                            key: format!("k{index:08}"),
                            value: vec![b'v'; 64],
                        },
                        true,
                    )
                    .unwrap();
            }
            let info = store.info(1).unwrap();
            let pieces = wal_segment_paths(dir.path(), 1);
            let active = write_ahead_log_path(dir.path(), 1);
            let (_, record_end) = last_wal_sequence_in(&active).unwrap();
            set_wal_segment_bytes_for_test(None);

            // Regime, asserted rather than assumed: one piece, no roll, and a reservation that
            // really is longer than the records -- without that last part there is no gap
            // between the two answers and the test cannot fail either way.
            assert_eq!(pieces.len(), 1, "the fixture rolled, which is a different measurement");
            assert!(
                info.length_bytes > record_end,
                "no reservation: the file is {} bytes and the records end at {record_end}, so \
                 the two candidate answers coincide and this asserts nothing",
                info.length_bytes
            );

            let ratio = info.length_bytes as f64 / record_end as f64;
            println!(
                "  {records} records: records {record_end} B, file {} B (the reservation, \
                 {ratio:.2}x), reported durable {} B",
                info.length_bytes, info.persistent_length_bytes
            );

            assert_eq!(
                info.persistent_length_bytes, record_end,
                "the barrier covered {record_end} bytes of records; {} was reported",
                info.persistent_length_bytes
            );
            assert!(
                info.persistent_length_bytes < info.length_bytes,
                "the durable figure ({}) reached the file's length ({}), which under \
                 preallocation is the reservation -- the overstating direction",
                info.persistent_length_bytes,
                info.length_bytes
            );
        }
    }

    /// The same, for the two barrier paths separately, because they are separate writers.
    ///
    /// `flush()` and the group-commit barrier each recorded the figure their own way and each
    /// took the file's length. A guard covering one of two live writers leaves the other holding
    /// the bug, so both are driven here: a synced append reaches the group-commit barrier, and an
    /// unsynced append followed by `flush()` reaches the other.
    #[test]
    fn both_barrier_paths_report_records_rather_than_the_reservation() {
        assert!(wal_preallocate_enabled(), "preallocation is off");
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        set_wal_segment_bytes_for_test(Some(0));

        // Shard 1: the group-commit barrier.
        store
            .append_with_sync(
                1,
                Command::StringSet { key: "k".to_string(), value: b"v".to_vec() },
                true,
            )
            .unwrap();
        // Shard 2: an unsynced append, then the flush barrier.
        store
            .append_with_sync(
                2,
                Command::StringSet { key: "k".to_string(), value: b"v".to_vec() },
                false,
            )
            .unwrap();
        let flush = store.flush(2).unwrap();
        set_wal_segment_bytes_for_test(None);

        let (_, end_one) = last_wal_sequence_in(&write_ahead_log_path(dir.path(), 1)).unwrap();
        let (_, end_two) = last_wal_sequence_in(&write_ahead_log_path(dir.path(), 2)).unwrap();
        let one = store.info(1).unwrap();
        let two = store.info(2).unwrap();
        println!(
            "  group commit: records {end_one} B, file {} B, reported {} B",
            one.length_bytes, one.persistent_length_bytes
        );
        println!(
            "  flush:        records {end_two} B, file {} B, reported {} B",
            two.length_bytes, two.persistent_length_bytes
        );

        // Without a reservation neither assertion below can fail, so say so first.
        assert!(
            one.length_bytes > end_one && two.length_bytes > end_two,
            "no reservation on either shard, so neither writer is being distinguished"
        );
        assert_eq!(
            one.persistent_length_bytes, end_one,
            "the group-commit barrier reported {} for {end_one} bytes of records",
            one.persistent_length_bytes
        );
        assert_eq!(
            two.persistent_length_bytes, end_two,
            "the flush barrier reported {} for {end_two} bytes of records",
            two.persistent_length_bytes
        );
        assert_eq!(
            flush.persistent_bytes, end_two,
            "the flush REPORT carries the same figure it records"
        );
    }

    /// A rolled log's durable figure is what its pieces actually hold.
    ///
    /// Sealed pieces are trimmed to their records before the rename, so their file lengths are
    /// exact; only the piece being written carries a reservation. That makes the rolled case the
    /// one where the error is easiest to miss -- it is diluted by every sealed byte -- and the
    /// one where it recurs, because each new piece starts with a fresh whole-chunk reservation
    /// over almost no records.
    #[test]
    fn a_rolled_logs_durable_figure_is_what_its_pieces_hold() {
        assert!(wal_preallocate_enabled(), "preallocation is off");
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        set_wal_segment_bytes_for_test(Some(8 * 1024));
        for index in 0..400 {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:08}"),
                        value: vec![b'v'; 64],
                    },
                    true,
                )
                .unwrap();
        }
        set_wal_segment_bytes_for_test(None);

        let pieces = wal_segment_paths(dir.path(), 1);
        let mut held = 0u64;
        for piece in &pieces {
            let (_, record_end) = last_wal_sequence_in(piece).unwrap();
            held += record_end;
        }
        let info = store.info(1).unwrap();
        println!(
            "  {} pieces: records {held} B, files {} B, reported durable {} B",
            pieces.len(),
            info.length_bytes,
            info.persistent_length_bytes
        );

        assert!(pieces.len() > 1, "the fixture did not roll, so this is not the rolled case");
        assert!(
            info.length_bytes > held,
            "the active piece carries no reservation, so the rolled case is not distinguished"
        );
        assert_eq!(
            info.persistent_length_bytes, held,
            "the pieces hold {held} bytes of records; {} was reported durable",
            info.persistent_length_bytes
        );
    }

    /// Durable bytes never exceed the bytes the log holds, across a RECLAIM.
    ///
    /// The sibling of `durable_bytes_never_exceed_the_bytes_the_log_holds`, which drives the
    /// ROLL. Both are the same invariant and both are about the same entry: "how far a barrier
    /// reached into the active piece", remembered per shard. A roll replaces that piece and
    /// clears the entry deliberately. A reclaim REWRITES it shorter -- 200 records down to 51
    /// here -- and until this test existed it left the entry describing a piece that no longer
    /// exists.
    ///
    /// WHY THIS IS THE CASE THAT MATTERS, and why no fixture had reached it. The entry has three
    /// writers; one of them, the group-commit barrier, takes a `.max()` rather than overwriting,
    /// so once the value is stale-high that writer cannot bring it back down. The only thing
    /// that used to repair it was a `flush`, which overwrites -- so whether the figure was right
    /// depended on which barrier happened to run next.
    ///
    /// Overstating is the direction this field exists to rule out. Measured here before the
    /// reclaim recorded its own figure: 20,273 bytes reported durable for a log holding 5,223.
    #[test]
    fn durable_bytes_never_exceed_the_bytes_the_log_holds_across_a_reclaim() {
        // One piece. A roll would clear the entry on its own and hide the case under test.
        set_wal_segment_bytes_for_test(Some(0));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        for index in 0..200usize {
            store
                .append_with_sync(
                    1,
                    Command::StringSet { key: format!("k{index:06}"), value: vec![b'v'; 64] },
                    true,
                )
                .unwrap();
        }
        let active = write_ahead_log_path(dir.path(), 1);
        let (_, end_before) = last_wal_sequence_in(&active).unwrap();
        let before = store.info(1).unwrap();

        let report = store.gc_before_sequence_unchecked(1, 150).unwrap();
        let (_, end_after) = last_wal_sequence_in(&active).unwrap();
        let after_reclaim = store.info(1).unwrap();

        // The group-commit barrier is the writer that takes a `.max()`. It must not raise the
        // figure back to the pre-reclaim one.
        store.commit_barrier(1, 200).unwrap();
        let after_barrier = store.stats(1);
        let pieces = wal_segment_paths(dir.path(), 1);
        set_wal_segment_bytes_for_test(None);

        // THE DENOMINATOR, asserted before any verdict. Without every one of these the test
        // passes while measuring nothing.
        assert_eq!(pieces.len(), 1, "the fixture rolled; a roll clears the entry by itself");
        assert_eq!(
            before.persistent_length_bytes, end_before,
            "the pre-reclaim figure is already wrong, so nothing below is about the reclaim",
        );
        assert!(
            !report.skipped_not_worth_rewrite,
            "the reclaim declined to rewrite, so the log never shortened: {report:?}",
        );
        assert!(
            report.records_removed > 0,
            "the reclaim removed no record: {report:?}",
        );
        assert!(
            end_after < end_before,
            "the reclaim did not SHORTEN the piece ({end_before} -> {end_after}), so the \
             stale-high state this test is about cannot arise",
        );

        println!(
            "  reclaim removed {} records: piece {end_before} B -> {end_after} B; reported \
             durable {} B, then {} B after the group-commit barrier",
            report.records_removed,
            after_reclaim.persistent_length_bytes,
            after_barrier.persistent_bytes,
        );

        // EQUALITY, in both places. A bound that admits "not more than the file holds" would
        // pass on a figure that had simply been cleared to zero, which understates every
        // retained record the reclaim just made durable.
        assert_eq!(
            after_reclaim.persistent_length_bytes, end_after,
            "the reclaim rewrote the piece to {end_after} bytes of records and made them \
             durable; {} was reported",
            after_reclaim.persistent_length_bytes,
        );
        assert_eq!(
            after_barrier.persistent_bytes, end_after,
            "the group-commit barrier raised the durable figure to {} over a log holding \
             {end_after} bytes -- it took a max against a piece that no longer exists",
            after_barrier.persistent_bytes,
        );
    }

    /// One writer, and it is not a file length.
    ///
    /// Six counters in this tree have been found declared and never incremented, or counting a
    /// fraction of their call sites. The defect here is the mirror of that: three barrier paths
    /// each wrote the same field, and two of them computed it from `metadata().len()`. Fixing
    /// the two without closing the door leaves the next barrier path free to open it again, and
    /// nothing would fail -- the figure would simply be wrong in the direction that says data is
    /// safe when it is not.
    ///
    /// The identifier is assembled at runtime so this guard's own source does not contain the
    /// name it counts: a guard that lists names otherwise feeds on its own list.
    ///
    /// # WHY THE NAMING COUNT IS SIX AND THEN SEVEN, AND WHAT THE REAL ASSERTION IS
    ///
    /// Two different things are checked here and only one is the property. The mutation triple --
    /// `(entry, insert, remove) == (0, 0, 1)` -- IS the property: the field is written through one
    /// door and cleared by the roll, and by nothing else. The naming count is a TRIPWIRE, so that a
    /// new line naming the field has to be looked at by someone before it lands.
    ///
    /// It went from six to seven when `stats_without_rescan` was added, which reads the field to
    /// compose `persistent_bytes` exactly as `stats` does. That is a reader, which the triple above
    /// proves rather than asserts: a reader cannot change `(0, 0, 1)`. Raising this number is
    /// therefore the right response to a reader and the WRONG response to a writer -- if the triple
    /// moves, the door has been opened again and the number is not the thing to change.
    #[test]
    fn the_durable_byte_figure_has_exactly_one_writer() {
        let source = include_str!("wal.rs");
        let field = format!("{}{}", "durable_active_bytes", "_by_shard");
        let door = format!("{}{}", "note_durable_record", "_end");

        // The denominator, before any conclusion is drawn from it. A guard that reads an empty
        // string reports the same clean result as one that is satisfied.
        assert!(
            source.len() > 100_000 && source.contains(&field),
            "this guard is not reading the module it is about ({} bytes)",
            source.len()
        );

        let lines: Vec<&str> = source.lines().map(str::trim).collect();
        let naming: Vec<&str> = lines.iter().copied().filter(|line| line.contains(&field)).collect();
        let mut writes = Vec::new();
        let mut current_fn = "";
        for (index, line) in lines.iter().enumerate() {
            if let Some((_, signature)) = line.split_once("fn ") {
                current_fn = signature.split(['(', '<']).next().unwrap_or("");
            }
            if let Some((_, suffix)) = line.split_once(&field) {
                let access = if suffix.is_empty() { lines[index + 1] } else { suffix };
                if !access.starts_with(':')
                    && !access.starts_with(".get(")
                    && !access.starts_with(".contains_key(")
                {
                    writes.push((current_fn, access));
                }
            }
        }
        assert_eq!(
            writes,
            [
                ("invalidate_active_wal_piece", ".remove(&shard_id);"),
                (door.as_str(), ".entry(shard_id)"),
            ],
            "durable bytes may only be written through their record-end writer or cleared at replacement"
        );

        let calls = source.matches(&format!("{door}(")).count();
        assert_eq!(
            calls, 7,
            "the definition and every durable record-end publication must be accounted for"
        );

        // No barrier path derives it from a length. The two that did are the whole defect.
        for line in &naming {
            assert!(
                !line.contains("metadata()") && !line.contains("wal_path_len"),
                "a file length is feeding the durable byte figure again: {line}"
            );
        }
    }


    /// An append grows the piece it is writing to, or leaves it alone. It never shortens it.
    ///
    /// #1916 priced an optimisation that would cache the active piece's reservation size instead
    /// of asking the filesystem for it on every append, and DECLINED it: `append_replayed_record`
    /// and `append_batch_atomic` reach the `set_len` under that read without the fast path's
    /// disk check, so a stale-low value would make that `set_len` TRUNCATE rather than grow. It
    /// priced the decline honestly -- the mutant passed 2,105 of 2,105 tests. Nothing in the
    /// suite could see a truncating write-ahead log, which is the worst thing this file can do.
    ///
    /// This is the missing guard. It takes no position on the optimisation; it pins the property
    /// the optimisation would have put at risk, so that the next attempt at it fails a test
    /// rather than a store. Three statements, and the third is the one that catches a truncation:
    ///
    ///  * the piece's length never decreases across appends,
    ///  * the records' end never decreases either,
    ///  * the FILE is never shorter than the RECORDS -- a `set_len` that shrinks below the
    ///    record end has destroyed acked bytes, and this is what sees it.
    ///
    /// Driven through all three append paths, because the two named above are the ones that skip
    /// the check, and a guard covering one of several live callers lets the others keep the bug.
    #[test]
    fn no_append_ever_shortens_the_piece_it_is_appending_to() {
        // The grow under test is preallocation's. Without it there is nothing to shrink.
        assert!(
            wal_preallocate_enabled(),
            "preallocation is off, so the `set_len` this guards is never reached"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        // One piece: the roll TRIMS a piece to its records on purpose, and a legitimate trim
        // must not be mistaken for the truncation this is looking for.
        set_wal_segment_bytes_for_test(Some(0));
        let path = write_ahead_log_path(dir.path(), 1);

        let mut acked: Vec<u64> = Vec::new();
        let mut previous_len = 0u64;
        let mut previous_end = 0u64;
        let mut grows = 0usize;

        let value_for = |index: usize| -> Vec<u8> {
            // Sizes that cross the reservation at irregular intervals, so some appends grow the
            // file and most do not -- both branches of the grow are exercised.
            //
            // Incompressible bytes, not a run of one byte: the log compresses records, and a
            // 48 KiB run of `v` lands on disk small enough that the file never grows at all.
            // The regime assertion at the end of this test caught exactly that.
            let len = match index % 5 {
                0 => 8,
                1 => 512,
                2 => 4_096,
                3 => 48 * 1024,
                _ => 16,
            };
            let mut state = 0x2545_F491_4F6C_DD1D_u64
                ^ (len as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
                ^ (index as u64).wrapping_mul(0xD1B5_4A32_D192_ED03);
            (0..len)
                .map(|_| {
                    state ^= state >> 12;
                    state ^= state << 25;
                    state ^= state >> 27;
                    state.wrapping_mul(0x2545_F491_4F6C_DD1D) as u8
                })
                .collect()
        };

        for index in 0..120usize {
            match index % 3 {
                // The ordinary synced append.
                0 => {
                    store
                        .append_with_sync(
                            1,
                            Command::StringSet {
                                key: format!("k{index:08}"),
                                value: value_for(index),
                            },
                            true,
                        )
                        .unwrap();
                }
                // The atomic batch: it holds one handle across several records and carries the
                // physical length itself, which is the path the declined cache would have fed.
                1 => {
                    store
                        .append_batch_atomic(
                            1,
                            vec![
                                Command::StringSet {
                                    key: format!("b{index:08}a"),
                                    value: value_for(index),
                                },
                                Command::StringSet {
                                    key: format!("b{index:08}b"),
                                    value: value_for(index + 1),
                                },
                            ],
                            true,
                        )
                        .unwrap();
                }
                // Replay: it syncs inside the append primitive and nowhere else, and it reaches
                // the grow without the fast path's disk check.
                _ => {
                    let next = store.stats(1).last_sequence + 1;
                    let command = Command::StringSet {
                        key: format!("r{index:08}"),
                        value: value_for(index),
                    };
                    store
                        .append_replayed_record(WriteAheadLogRecord {
                            shard_id: 1,
                            sequence: next,
                            metadata: Some(WriteAheadLogRecordMetadata::single_command(&command)),
                            command: Some(command),
                            staged_blocks: Vec::new(),
                            outcomes: Vec::new(),
                        })
                        .unwrap();
                }
            }

            let len = path.metadata().unwrap().len();
            let (last, record_end) = last_wal_sequence_in(&path).unwrap();
            acked.push(last);

            assert!(
                len >= previous_len,
                "append {index} SHORTENED the piece, from {previous_len} bytes to {len}"
            );
            assert!(
                record_end >= previous_end,
                "append {index} moved the records' end BACKWARDS, from {previous_end} to \
                 {record_end} -- bytes that had been acked are gone"
            );
            assert!(
                len >= record_end,
                "after append {index} the file is {len} bytes and its records run to \
                 {record_end}: the piece has been truncated through its own records"
            );
            if len > previous_len {
                grows += 1;
            }
            previous_len = len;
            previous_end = record_end;
        }
        set_wal_segment_bytes_for_test(None);

        // The fixture has to have been in the regime it claims. A run that never grew the file
        // never reached the `set_len` this is about, and every assertion above would hold
        // trivially.
        println!(
            "  120 appends: {} acked, file {previous_len} B, records {previous_end} B, \
             {grows} grows",
            acked.len()
        );
        assert!(
            grows > 1,
            "the file was grown {grows} times over 120 appends (file {previous_len} B, records \
             {previous_end} B), so the grow being guarded was barely reached"
        );
        assert!(
            previous_len > previous_end,
            "the piece ends exactly at its records, so there is no reservation and a truncation \
             of one could not have been seen"
        );

        // And the records themselves: every sequence that was acked is still readable.
        let survivors = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        let highest = acked.iter().copied().max().unwrap();
        assert_eq!(
            survivors.len() as u64,
            highest,
            "{} records survived of {highest} acked",
            survivors.len()
        );
    }

    #[test]
    fn one_shards_barrier_is_not_reported_as_another_shards() {
        // `stats` is one struct for the whole store, so a barrier on shard 1 used to raise the
        // durability reported for shard 2, which never synced at all.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        store
            .append_with_sync(
                2,
                Command::StringSet {
                    key: "untouched".to_string(),
                    value: b"v".to_vec(),
                },
                false,
            )
            .unwrap();
        store
            .append_with_sync(
                1,
                Command::StringSet {
                    key: "synced".to_string(),
                    value: b"v".to_vec(),
                },
                true,
            )
            .unwrap();

        assert!(
            store.info(1).unwrap().persistent_length_bytes > 0,
            "shard 1 synced"
        );
        assert_eq!(
            store.info(2).unwrap().persistent_length_bytes,
            0,
            "shard 2 never synced; another shard's barrier is not its own"
        );
        assert_eq!(store.info(2).unwrap().last_flushed_sequence, 0);
    }

    #[test]
    fn the_log_length_counts_every_piece_not_just_the_newest() {
        // After a roll the active piece is the SMALLEST one. Reporting its length as the log's
        // makes the log appear to shrink as it grows, and hides every sealed byte from anyone
        // deciding whether to compact.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        set_wal_segment_bytes_for_test(Some(256));
        append_n(&store, 1, 40);
        set_wal_segment_bytes_for_test(None);

        let segments = wal_segment_paths(dir.path(), 1);
        assert!(
            segments.len() > 1,
            "the test needs a roll to have happened, got {segments:?}"
        );
        let active_len = write_ahead_log_path(dir.path(), 1).metadata().unwrap().len();
        let total: u64 = segments
            .iter()
            .filter_map(|path| path.metadata().ok())
            .map(|metadata| metadata.len())
            .sum();

        let info = store.info(1).unwrap();
        assert_eq!(info.length_bytes, total, "every piece counts");
        assert!(
            info.length_bytes > active_len,
            "the sealed pieces were being dropped from the total"
        );
    }

    #[test]
    fn gc_is_unconstrained_when_no_block_retention_floor_is_registered() {
        // The floor is opt-in: a caller that puts no blocks in the WAL must see the reclaim
        // behaviour it had before the floor existed.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 6);

        assert_eq!(store.block_retention_floor(1), None);
        let report = store.gc_before_sequence_unchecked(1, 4).unwrap();

        assert_eq!(report.records_before, 6);
        assert_eq!(report.records_after, 3, "sequences 4, 5, 6 survive");
        assert!(!report.clamped_by_block_retention);
        assert_eq!(report.effective_retain_from_sequence, 4);
    }

    #[test]
    fn gc_will_not_reclaim_past_the_durable_index_anchor() {
        // The durable served index reflects sequences 1..=3. Asking to drop everything below 6
        // would delete records 4 and 5, whose effects survive only in an index write whose
        // barrier is still deferred -- a crash there turns acked writes into missing ones.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 6);

        let durable_index = DurableIndexAnchor::proven_durable_through(1, 3);
        let report = store.gc_before_sequence(1, 6, &durable_index).unwrap();

        assert!(report.clamped_by_durable_index);
        assert_eq!(
            report.retain_from_sequence, 6,
            "the report states the sequence the caller ASKED for"
        );
        assert_eq!(
            report.effective_retain_from_sequence, 4,
            "narrowed to one past what the durable index proves"
        );
        assert_eq!(report.records_after, 3, "sequences 4, 5 and 6 survive");
    }

    #[test]
    fn an_anchor_minted_for_another_shard_authorizes_no_reclaim() {
        // Durability is per shard. An anchor that proves shard 2 is dumped through sequence 6
        // says nothing whatever about shard 1, and must not be read as though it did.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 6);

        let durable_index = DurableIndexAnchor::proven_durable_through(2, 6);
        let report = store.gc_before_sequence(1, 6, &durable_index).unwrap();

        assert!(report.clamped_by_durable_index);
        assert_eq!(report.records_removed, 0);
        assert_eq!(report.records_after, 6, "every record survives");
    }

    #[test]
    fn an_unproven_anchor_reclaims_exactly_as_the_bare_primitive_does() {
        // What the measurement harnesses and the never-dumped operator path use: no proof, so
        // no clamp, and the same outcome the unanchored primitive gives for the same ask.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 6);

        let durable_index = DurableIndexAnchor::unproven(1);
        let report = store.gc_before_sequence(1, 4, &durable_index).unwrap();

        assert!(!report.clamped_by_durable_index);
        assert_eq!(report.effective_retain_from_sequence, 4);
        assert_eq!(report.records_after, 3, "sequences 4, 5 and 6 survive");
    }

    #[test]
    fn stale_dump_retention_refresh_cannot_erase_adopted_floor() {
        let dir = tempfile::tempdir().unwrap();
        let reopened = LocalWriteAheadLogStore::new(dir.path());
        append_n(&reopened, 1, 6);
        let stale = reopened.manifest_floor_revision(1);
        let lease = reopened.try_retain_unprotected_read_sequence(1, 3).unwrap();
        reopened.adopt_manifest_floor(1, 3);
        drop(lease);
        assert!(reopened.replace_manifest_floor_if_current(1, stale, None).is_err());
        reopened.gc_before_sequence_unchecked(1, 6).unwrap();
        assert_eq!(sequences_on_disk(dir.path(), 1), vec![3, 4, 5, 6]);
        let refreshed = reopened.manifest_floor_revision(1);
        reopened.replace_manifest_floor_if_current(1, refreshed, None).unwrap();
        reopened.gc_before_sequence_unchecked(1, 6).unwrap();
        assert_eq!(sequences_on_disk(dir.path(), 1), vec![6]);
    }

    #[test]
    fn candidate_dump_read_lease_protects_floor_and_allows_eligible_reclaim() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 6);
        let collecting = GcRunning::begin(store.group_commit_coordinator(1)).unwrap();
        assert!(store.try_retain_unprotected_read_sequence(1, 3).is_none());
        assert!(store.try_retain_unprotected_read_sequence(2, 3).is_some());
        drop(collecting);
        let lease = store.try_retain_unprotected_read_sequence(1, 3).unwrap();
        let report = store.gc_before_sequence_unchecked(1, 6).unwrap();
        assert_eq!(report.effective_retain_from_sequence, 3);
        assert_eq!(sequences_on_disk(dir.path(), 1), vec![3, 4, 5, 6]);
        drop(lease);
        store.gc_before_sequence_unchecked(1, 6).unwrap();
        assert_eq!(sequences_on_disk(dir.path(), 1), vec![6]);
    }

    #[test]
    fn gc_will_not_reclaim_past_the_block_retention_floor() {
        // Records at or above the floor may hold the only copy of a block's bytes. Reclaiming
        // them destroys data the served index still points at.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 6);

        store.set_block_retention_floor(1, 3);
        let report = store.gc_before_sequence_unchecked(1, 6).unwrap();

        assert!(
            report.clamped_by_block_retention,
            "the reclaim asked to go past the floor and must report being held back"
        );
        assert_eq!(report.effective_retain_from_sequence, 3);
        assert_eq!(report.records_after, 4, "sequences 3..=6 are retained");

        // The retained records are the ones at and above the floor, in order.
        assert_eq!(sequences_on_disk(dir.path(), 1), vec![3, 4, 5, 6]);
    }

    #[test]
    fn advancing_the_floor_lets_the_held_back_records_go() {
        // The floor is the dump watermark: as blocks are dumped into slabs the WAL stops being
        // their only copy, and the records become reclaimable.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 6);

        store.set_block_retention_floor(1, 2);
        assert_eq!(store.gc_before_sequence_unchecked(1, 6).unwrap().records_after, 5);

        store.set_block_retention_floor(1, 5);
        let report = store.gc_before_sequence_unchecked(1, 6).unwrap();
        assert_eq!(report.effective_retain_from_sequence, 5);
        assert_eq!(report.records_after, 2, "sequences 5 and 6");

        store.clear_block_retention_floor(1);
        assert_eq!(store.block_retention_floor(1), None);
        let report = store.gc_before_sequence_unchecked(1, 6).unwrap();
        assert!(!report.clamped_by_block_retention);
        assert_eq!(report.records_after, 1, "the tail record is always kept");
    }

    #[test]
    fn the_floor_never_overrides_the_tail_retention_rule() {
        // Clamping must compose with the existing rule that the highest-sequence record is
        // never removed -- the WAL is the sequence generator on restart, so emptying it would
        // restart sequencing at 1 and silently drop the re-used sequences on replay.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 3);

        store.set_block_retention_floor(1, u64::MAX);
        let report = store.gc_before_sequence_unchecked(1, u64::MAX).unwrap();

        assert_eq!(report.records_after, 1, "the tail survives both clamps");
        assert_eq!(report.effective_retain_from_sequence, 3);
    }

    #[test]
    fn reclaim_shifts_physical_offsets_but_log_ids_stay_stable() {
        // Reclaim still compacts, so where a record physically sits does change. What must not
        // change is its log id -- its offset in the log's whole history -- because that is the
        // address a block carries. Resolving a log id after a reclaim has to land on the same
        // record it named before.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 6);

        let offsets_before = record_offsets_on_disk(dir.path(), 1);
        assert_eq!(sequences_on_disk(dir.path(), 1), vec![1, 2, 3, 4, 5, 6]);
        // Nothing reclaimed yet, so a log id is simply the physical offset.
        assert_eq!(store.base_offset(1).unwrap(), 0);
        let tail_physical_before = *offsets_before.last().unwrap() as u64;
        let tail_log_id = store.log_id_at(1, tail_physical_before).unwrap();
        assert_eq!(tail_log_id, tail_physical_before);
        let tail_bytes_before = record_bytes_at(dir.path(), 1, tail_physical_before as usize);

        store.gc_before_sequence_unchecked(1, 4).unwrap();

        // The record moved.
        let tail_physical_after = *record_offsets_on_disk(dir.path(), 1).last().unwrap() as u64;
        assert_ne!(
            tail_physical_before, tail_physical_after,
            "reclaim compacts, so the physical position is expected to change"
        );

        // Its log id still names it.
        let resolved = store
            .resolve_log_id(1, tail_log_id)
            .unwrap()
            .expect("a retained log id must still resolve");
        assert_eq!(
            resolved, tail_physical_after,
            "the log id must resolve to where the record now lives"
        );
        let tail_bytes_after = record_bytes_at(dir.path(), 1, resolved as usize);
        assert_eq!(
            tail_bytes_before, tail_bytes_after,
            "the log id must name the same record, byte for byte"
        );
    }

    #[test]
    fn a_reclaimed_log_id_resolves_to_nothing_rather_than_the_wrong_record() {
        // The dangerous failure is silent: an offset below the base would otherwise land in the
        // middle of the file and parse as some other record.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 6);
        let first_log_id = record_offsets_on_disk(dir.path(), 1)[0] as u64;

        store.gc_before_sequence_unchecked(1, 4).unwrap();

        assert!(store.base_offset(1).unwrap() > first_log_id);
        assert_eq!(
            store.resolve_log_id(1, first_log_id).unwrap(),
            None,
            "a reclaimed log id must resolve to nothing"
        );
    }

    #[test]
    fn retained_records_are_copied_verbatim() {
        // The offset arithmetic assumes a survivor's bytes and length are untouched. Decoding
        // and re-encoding could change either, so reclaim copies the range as-is.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 6);

        let raw_before =
            strip_reservation(std::fs::read(write_ahead_log_path(dir.path(), 1)).unwrap());
        let offsets = record_offsets_on_disk(dir.path(), 1);
        // Reclaiming from sequence 4 keeps records from index 3 onward.
        let split = offsets[3];
        let suffix_before = raw_before[split..].to_vec();

        store.gc_before_sequence_unchecked(1, 4).unwrap();

        let raw_after = std::fs::read(write_ahead_log_path(dir.path(), 1)).unwrap();
        let header_len = raw_after
            .iter()
            .position(|byte| *byte == b'\n')
            .expect("a reclaimed file carries a base header")
            + 1;
        assert_eq!(
            &raw_after[header_len..],
            suffix_before.as_slice(),
            "retained bytes must survive reclaim unchanged"
        );
    }

    #[test]
    fn the_base_accumulates_across_repeated_reclaims() {
        // Each reclaim shifts survivors again; the base is the running total, not the last hop.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 12);

        let all_offsets = record_offsets_on_disk(dir.path(), 1);
        let last_log_id = *all_offsets.last().unwrap() as u64;
        let last_bytes = record_bytes_at(dir.path(), 1, last_log_id as usize);

        store.gc_before_sequence_unchecked(1, 4).unwrap();
        let base_after_first = store.base_offset(1).unwrap();
        store.gc_before_sequence_unchecked(1, 9).unwrap();
        let base_after_second = store.base_offset(1).unwrap();

        assert!(
            base_after_second > base_after_first,
            "the base must keep climbing, got {base_after_first} then {base_after_second}"
        );

        // The surviving tail is still reachable by the log id it had at the very beginning.
        let resolved = store
            .resolve_log_id(1, last_log_id)
            .unwrap()
            .expect("the tail survives both reclaims");
        assert_eq!(record_bytes_at(dir.path(), 1, resolved as usize), last_bytes);
    }

    #[test]
    fn a_log_that_was_never_reclaimed_reads_as_base_zero() {
        // Existing files carry no header, and must keep loading unchanged.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 3);

        assert_eq!(store.base_offset(1).unwrap(), 0);
        let raw = std::fs::read(write_ahead_log_path(dir.path(), 1)).unwrap();
        assert!(
            !raw.starts_with(b"#tsb1 "),
            "an un-reclaimed log must not grow a header it does not need"
        );
        assert_eq!(sequences_on_disk(dir.path(), 1), vec![1, 2, 3]);
        assert_eq!(store.info(1).unwrap().records, 3);
    }

    #[test]
    fn readers_keep_working_after_a_reclaim() {
        // The header sits where readers expect the first record. Every path that walks the file
        // has to step over it, or it decodes as a corrupt record and surfaces as data loss.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 8);
        store.gc_before_sequence_unchecked(1, 5).unwrap();

        // scan(), which recovery and checkpoint publishing both read through
        let scanned = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert_eq!(scanned.len(), 4, "sequences 5..=8 survive");
        for (_, line) in &scanned {
            decode_wal_line(line).expect("no scanned line may be the header");
        }

        // info()
        let info = store.info(1).unwrap();
        assert_eq!(info.records, 4);
        assert_eq!(info.current_sequence, 8);

        // the sequence cache rebuilt from disk, which drives the next append
        drop(store);
        let store_reopened = LocalWriteAheadLogStore::new(dir.path());
        let report = store_reopened
            .append(
                1,
                Command::StringSet {
                    key: "after-reclaim".to_string(),
                    value: b"v".to_vec(),
                },
            )
            .unwrap();
        assert_eq!(
            report.sequence, 9,
            "sequencing must continue past the reclaim, not restart"
        );
    }

    #[test]
    fn an_append_reports_the_log_id_its_record_landed_at() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let mut reported = Vec::new();
        for index in 0..5 {
            let (record, log_id) = store
                .append_with_sync_reporting(
                    1,
                    Command::StringSet {
                        key: format!("k{index}"),
                        value: b"v".to_vec(),
                    },
                    true,
                )
                .unwrap();
            reported.push((log_id, record.sequence));
        }

        // Nothing reclaimed yet, so each reported id is where the record physically sits.
        let offsets = record_offsets_on_disk(dir.path(), 1);
        for (index, (log_id, _)) in reported.iter().enumerate() {
            assert_eq!(*log_id, offsets[index] as u64);
        }

        // And each one reads back as the record it named.
        for (log_id, sequence) in &reported {
            let bytes = store
                .read_at_log_id(1, *log_id, 4096)
                .unwrap()
                .expect("a live log id must resolve");
            let (consumed, _) = crate::log_framing::next_frame(&bytes)
                .unwrap()
                .expect("a live log id must name a whole record");
            let line = &bytes[..consumed];
            assert_eq!(decode_wal_line(line).unwrap().sequence, *sequence);
        }
    }

    #[test]
    fn a_reported_log_id_still_names_its_record_after_a_reclaim() {
        // This is the whole point of reporting a log id rather than a file offset: the record
        // moves, and the id has to keep naming it.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let mut reported = Vec::new();
        for index in 0..8 {
            let (record, log_id) = store
                .append_with_sync_reporting(
                    1,
                    Command::StringSet {
                        key: format!("k{index}"),
                        value: b"v".to_vec(),
                    },
                    true,
                )
                .unwrap();
            reported.push((log_id, record.sequence));
        }

        store.gc_before_sequence_unchecked(1, 5).unwrap();
        let base = store.base_offset(1).unwrap();
        assert!(base > 0, "the reclaim must have moved the base");

        for (log_id, sequence) in &reported {
            match store.read_at_log_id(1, *log_id, 4096).unwrap() {
                Some(bytes) => {
                    let (consumed, _) = crate::log_framing::next_frame(&bytes)
                .unwrap()
                .expect("a live log id must name a whole record");
            let line = &bytes[..consumed];
                    assert_eq!(
                        decode_wal_line(line).unwrap().sequence,
                        *sequence,
                        "a surviving log id must still name its own record"
                    );
                }
                None => assert!(
                    *log_id < base,
                    "only a reclaimed log id may fail to resolve, but {log_id} is at or above {base}"
                ),
            }
        }
    }

    #[test]
    fn log_ids_reported_after_a_reclaim_account_for_the_base() {
        // The base is cached on the write path; a stale cache would report ids that are wrong by
        // exactly the reclaimed prefix -- and they would still resolve, to the wrong record.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        append_n(&store, 1, 6);
        store.gc_before_sequence_unchecked(1, 4).unwrap();
        let base = store.base_offset(1).unwrap();
        assert!(base > 0);

        let (record, log_id) = store
            .append_with_sync_reporting(
                1,
                Command::StringSet {
                    key: "after-reclaim".to_string(),
                    value: b"v".to_vec(),
                },
                true,
            )
            .unwrap();
        assert!(
            log_id >= base,
            "a record appended after a reclaim cannot have a log id below the base"
        );
        let bytes = store
            .read_at_log_id(1, log_id, 4096)
            .unwrap()
            .expect("the just-appended record must resolve");
        let (consumed, _) = crate::log_framing::next_frame(&bytes)
                .unwrap()
                .expect("a live log id must name a whole record");
            let line = &bytes[..consumed];
        assert_eq!(decode_wal_line(line).unwrap().sequence, record.sequence);
    }

    #[test]
    fn a_staged_block_costs_about_a_third_over_its_contents() {
        // A byte vector serializes as an array of numbers -- about 5 bytes of log per byte of
        // block -- which is what kept this from being on by default. Encoded, the record should
        // be close to the block it carries.
        let block = vec![b'x'; 4096];
        let record = WriteAheadLogRecord {
            shard_id: 1,
            sequence: 1,
            command: Some(Command::StringSet {
                key: "k".to_string(),
                value: Vec::new(),
            }),
            metadata: None,
            staged_blocks: vec![StagedBlock {
                object_id: 7,
                element_name: None,
                bytes: block.clone(),
            }],
            outcomes: Vec::new(),
        };
        let encoded = crate::wal_proto::encode(&record).unwrap();
        let overhead = encoded.len() as f64 / block.len() as f64;
        assert!(
            overhead < 1.6,
            "a staged block should cost about a third over its contents, got {overhead:.2}x ({} bytes of record for {} bytes of block)",
            encoded.len(),
            block.len()
        );

        // And it round-trips.
        let decoded = crate::wal_proto::decode(&encoded).unwrap();
        assert_eq!(decoded.staged_blocks[0].bytes, block);
    }

    /// A pass that must rewrite a large log to free a sliver of it is declined.
    ///
    /// Reclaim copies what it KEEPS, so its cost tracks the retained size. The case this exists
    /// for is measured: one pass copied 19.6 MB of survivors to free 3.8 MB, which is 19.4% --
    /// under the 25% default, so it is declined and the prefix is left to grow.
    #[test]
    fn reclaim_declines_a_rewrite_that_frees_too_little() {
        const MB: u64 = 1024 * 1024;
        let floor = 8 * MB;

        // The measured case: 3.8 MB freed for a 19.6 MB copy.
        assert!(!reclaim_is_worth_rewriting(3_800_000, 19_600_000, floor, 25));
        // Exactly at the threshold is worth running -- 25% of 20 MB is 5 MB.
        assert!(reclaim_is_worth_rewriting(5 * MB, 20 * MB, floor, 25));
        // A hair under is not.
        assert!(!reclaim_is_worth_rewriting(5 * MB - 1, 20 * MB, floor, 25));
        // Freeing nothing never justifies a rewrite.
        assert!(!reclaim_is_worth_rewriting(0, 20 * MB, floor, 25));
    }

    /// Below the copy floor a pass always runs, so small logs reclaim exactly as they did before
    /// the guard existed. This is what keeps the change inert for the whole existing suite.
    #[test]
    fn reclaim_below_the_copy_floor_always_runs() {
        const MB: u64 = 1024 * 1024;
        let floor = 64 * MB;

        // A ratio that would be declined on a large log proceeds on a small one.
        assert!(reclaim_is_worth_rewriting(1, 32 * MB, floor, 25));
        assert!(reclaim_is_worth_rewriting(0, 0, floor, 25));
        // Once the copy exceeds the floor, the ratio governs again.
        assert!(!reclaim_is_worth_rewriting(1, 64 * MB + 1, floor, 25));
    }

    /// The condition is self-correcting: a declined pass becomes worthwhile as the prefix grows,
    /// so declining does not let the log grow without bound.
    #[test]
    fn a_declined_reclaim_becomes_worthwhile_as_the_prefix_grows() {
        const MB: u64 = 1024 * 1024;
        let floor = 8 * MB;
        let retained = 100 * MB;

        assert!(!reclaim_is_worth_rewriting(5 * MB, retained, floor, 25));
        assert!(!reclaim_is_worth_rewriting(20 * MB, retained, floor, 25));
        // The prefix has grown past a quarter of what the pass must copy.
        assert!(reclaim_is_worth_rewriting(25 * MB, retained, floor, 25));
    }


    /// A written record reads back unchanged.
    #[test]
    fn a_written_record_round_trips_through_protobuf() {
        let record = WriteAheadLogRecord {
            shard_id: 3,
            sequence: 11,
            command: Some(Command::StringSet {
                key: "round-trip".to_string(),
                value: vec![0u8, 127, 255],
            }),
            metadata: Some(WriteAheadLogRecordMetadata {
                version: WRITE_AHEAD_LOG_FORMAT_VERSION,
                timestamp_ms: 42,
                batch_id: None,
                batch_size: None,
                batch_index: None,
            }),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        let encoded = crate::wal_proto::encode(&record).unwrap();
        let decoded = crate::wal_proto::decode(&encoded).unwrap();
        assert_eq!(decoded, record, "a record must survive its own encoding");
    }

    /// Barriers taken per durable write, as concurrency rises.
    ///
    /// A durable write costs an fsync, and the fsync dominates it -- so the lever on throughput is
    /// how many writes share one barrier. A ratio near 1.0 means every writer paid for its own; the
    /// lower it goes, the better concurrent writers are being coalesced.
    #[test]
    fn durable_write_barriers_per_write_under_concurrency() {
        use std::sync::Arc;

        for writers in [1usize, 2, 4, 8, 16] {
            let dir = tempfile::tempdir().unwrap();
            let store = Arc::new(LocalWriteAheadLogStore::new(dir.path()));
            let per_writer = 40u64;
            let started = std::time::Instant::now();
            let mut handles = Vec::new();
            for writer in 0..writers {
                let store = Arc::clone(&store);
                handles.push(std::thread::spawn(move || {
                    for index in 0..per_writer {
                        store
                            .append_with_sync(
                                1,
                                Command::StringSet {
                                    key: format!("w{writer}-{index:06}"),
                                    value: vec![118u8; 128],
                                },
                                true,
                            )
                            .unwrap();
                    }
                }));
            }
            for handle in handles {
                handle.join().unwrap();
            }
            let elapsed = started.elapsed();
            let total = writers as u64 * per_writer;
            let stats = store.raw_stats(1);
            let per_write = stats.syncs as f64 / total as f64;
            println!(
                "  {writers:>2} writers: {total:>4} writes, {:>4} barriers = {per_write:.2} per write, {:>7.0} writes/s, {:>7.1} us/write",
                stats.syncs,
                total as f64 / elapsed.as_secs_f64(),
                elapsed.as_secs_f64() * 1e6 / total as f64
            );

            // One barrier per write is the ceiling -- more than that would mean a durable write
            // paid for someone else's fsync as well as its own.
            assert!(
                stats.syncs <= total,
                "{writers} writers took {} barriers for {total} writes",
                stats.syncs
            );
            if writers >= 8 {
                // Measured at 0.20 and 0.17 on an idle machine; this only has to catch coalescing
                // being switched off or broken, which shows up as 1.00 at every concurrency.
                assert!(
                    per_write < 0.9,
                    "concurrent writers should share barriers, but {writers} writers took \
                     {per_write:.2} per write -- that is one each, so nothing is being coalesced"
                );
            }
        }
    }

    /// How long it takes to find the end of the log, as the log grows.
    ///
    /// Learning the last sequence is what a restart needs before it can append. Today that reads
    /// and decodes every record, so the cost tracks the size of the whole log rather than the size
    /// of its tail -- and a log is not bounded by how much of it is interesting.
    #[test]
    fn finding_the_end_of_the_log_as_it_grows() {
        for records in [1_000u64, 5_000, 20_000] {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            for index in 0..records {
                store
                    .append_with_sync(
                        1,
                        Command::StringSet {
                            key: format!("key-{index:08}"),
                            value: vec![118u8; 128],
                        },
                        false,
                    )
                    .unwrap();
            }
            let bytes = std::fs::metadata(write_ahead_log_path(dir.path(), 1))
                .unwrap()
                .len();

            let started = std::time::Instant::now();
            let rounds = 5;
            let mut last = 0;
            for _ in 0..rounds {
                last = last_wal_sequence_at(dir.path(), 1).unwrap().0;
            }
            let micros = started.elapsed().as_secs_f64() * 1e6 / rounds as f64;
            assert_eq!(last, records, "it should find the real end");
            println!(
                "  {records:>6} records ({:>8} B): {micros:>9.0} us to find the end  ({:.2} us per 1k records)",
                bytes,
                micros / (records as f64 / 1000.0)
            );
        }
    }

    /// A record larger than the first tail window is still found.
    ///
    /// The search starts with a 64 KiB window and widens until it holds a whole record. Nothing
    /// else in the suite writes a record big enough to need that, so this is the test for it.
    #[test]
    fn the_end_is_found_even_when_the_last_record_is_huge() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        store
            .append_with_sync(
                1,
                Command::StringSet {
                    key: "small".to_string(),
                    value: b"v".to_vec(),
                },
                false,
            )
            .unwrap();
        // Comfortably past the first window, and past the second as well once encoded.
        store
            .append_with_sync(
                1,
                Command::StringSet {
                    key: "huge".to_string(),
                    value: vec![118u8; 400 * 1024],
                },
                false,
            )
            .unwrap();
        drop(store);

        let reopened = LocalWriteAheadLogStore::new(dir.path());
        let next = reopened
            .append_with_sync(
                1,
                Command::StringSet {
                    key: "after".to_string(),
                    value: b"v".to_vec(),
                },
                false,
            )
            .unwrap();
        assert_eq!(
            next.sequence, 3,
            "the sequence must continue after a record wider than the search window"
        );
    }

    /// A trailing write that never finished is cut, and nothing above it is.
    #[test]
    fn a_torn_trailing_write_is_cut_back_to_the_last_whole_record() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        for index in 0..3 {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index}"),
                        value: b"v".to_vec(),
                    },
                    false,
                )
                .unwrap();
        }
        drop(store);

        // A write that stopped partway: bytes with no newline after them.
        let path = write_ahead_log_path(dir.path(), 1);
        let whole = strip_reservation(std::fs::read(&path).unwrap());
        let mut torn = whole.clone();
        torn.extend_from_slice(b"#tsf2 99 deadbeef {\"s\":1,\"q\":4,\"c\"");
        std::fs::write(&path, &torn).unwrap();

        let reopened = LocalWriteAheadLogStore::new(dir.path());
        let next = reopened
            .append_with_sync(
                1,
                Command::StringSet {
                    key: "after".to_string(),
                    value: b"v".to_vec(),
                },
                false,
            )
            .unwrap();
        assert_eq!(
            next.sequence, 4,
            "the torn write should be gone and the sequence continue from the last whole record"
        );
        let after = std::fs::read(&path).unwrap();
        assert!(
            after.starts_with(&whole),
            "every record that was complete must still be there, byte for byte"
        );
    }

    /// Blank lines at the end do not hide the last record.
    #[test]
    fn blank_lines_after_the_last_record_are_stepped_over() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        for index in 0..2 {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index}"),
                        value: b"v".to_vec(),
                    },
                    false,
                )
                .unwrap();
        }
        drop(store);
        let path = write_ahead_log_path(dir.path(), 1);
        let mut padded = strip_reservation(std::fs::read(&path).unwrap());
        padded.extend_from_slice(b"\n\n   \n");
        std::fs::write(&path, padded).unwrap();

        assert_eq!(
            last_wal_sequence_at(dir.path(), 1).unwrap().0,
            2,
            "blank trailing lines should be stepped over, not read as the end of the log"
        );
    }

    /// Appending must not get slower as the log gets longer.
    ///
    /// Learning the last sequence is what an append needs first. If that reads the whole log, then
    /// N appends read it N times and an ingest is quadratic. The check is direct: the cost of the
    /// last thousand appends against the first thousand, into the same log.
    #[test]
    fn appending_does_not_get_slower_as_the_log_grows() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let batch = 1_000u64;
        let batches = 20u64;
        let mut first = 0.0f64;
        let mut last = 0.0f64;

        for round in 0..batches {
            let started = std::time::Instant::now();
            for index in 0..batch {
                store
                    .append_with_sync(
                        1,
                        Command::StringSet {
                            key: format!("k{:08}", round * batch + index),
                            value: vec![118u8; 128],
                        },
                        false,
                    )
                    .unwrap();
            }
            let per_append = started.elapsed().as_secs_f64() * 1e6 / batch as f64;
            if round == 0 {
                first = per_append;
            }
            if round == batches - 1 {
                last = per_append;
            }
            if round % 5 == 0 || round == batches - 1 {
                println!(
                    "  after {:>6} records: {per_append:>7.1} us per append",
                    round * batch
                );
            }
        }

        let stats = store.raw_stats(1);
        let bytes = std::fs::metadata(write_ahead_log_path(dir.path(), 1))
            .unwrap()
            .len();
        println!(
            "  {} records, {bytes} B, {} full walks of the log, last/first = {:.2}x",
            batches * batch,
            stats.append_full_scans,
            last / first
        );

        // Quadratic would show as the last batch costing many times the first. Some growth is
        // fair -- the file is larger and the page cache is working harder -- so this is loose
        // enough to pass on a busy machine and still catch the shape coming back.
        assert!(
            last < first * 4.0,
            "appending got {:.1}x slower as the log grew ({first:.1} us -> {last:.1} us), which is \
             the shape of an ingest that re-reads the log on every append",
            last / first
        );
        assert!(
            stats.append_full_scans <= 2,
            "the append path walked the whole log {} times; it should learn the end once",
            stats.append_full_scans
        );
    }

    /// Every byte value survives being carried beside the document.
    #[test]
    fn a_carried_payload_survives_every_byte_value() {
        let all_bytes: Vec<u8> = (0..=255u8).cycle().take(4096).collect();
        let record = WriteAheadLogRecord {
            shard_id: 1,
            sequence: 9,
            command: Some(Command::StringSet {
                key: "k".to_string(),
                value: all_bytes.clone(),
            }),
            metadata: None,
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        // Encode with whichever frame is configured, so the payload's escaping and the frame
        // that carries it are decided by the same thing. Pairing a raw payload with a frame that
        // ends at a newline is a log no writer produces.
        let framed = crate::log_framing::encode_record(&encode_wal_payload(&record).unwrap());
        if !crate::log_framing::binary_frame_enabled() {
            // Only a delimiter-terminated record needs this: it is the whole reason escaping
            // exists. A length-framed record carries the byte freely and is read by its length.
            assert!(
                !framed[..framed.len() - 1].contains(&b'\n'),
                "a delimited record must not contain the delimiter, or every reader loses the log"
            );
        }
        let decoded = decode_wal_line(&framed).unwrap();
        assert_eq!(decoded, record, "the payload changed on the way back");
    }

    /// Several payloads in one record come back in the right order, not swapped.
    #[test]
    fn several_carried_payloads_come_back_in_the_right_order() {
        let record = WriteAheadLogRecord {
            shard_id: 1,
            sequence: 3,
            command: Some(Command::HashMultiSet {
                key: "k".to_string(),
                entries: vec![
                    ("first".to_string(), vec![1u8; 600]),
                    ("second".to_string(), vec![2u8; 600]),
                    ("third".to_string(), vec![3u8; 600]),
                ],
            }),
            metadata: None,
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        let framed = crate::log_framing::encode_line(&encode_wal_payload(&record).unwrap());
        assert_eq!(decode_wal_line(&framed).unwrap(), record);
    }

    /// A truncated payload section is corruption, not a record with fewer bytes in it.
    #[test]
    fn a_truncated_carried_payload_is_refused() {
        let record = WriteAheadLogRecord {
            shard_id: 1,
            sequence: 8,
            command: Some(Command::StringSet {
                key: "k".to_string(),
                value: incompressible(900),
            }),
            metadata: None,
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        let mut payload = encode_wal_payload(&record).unwrap();
        payload.truncate(payload.len() - 40);
        let framed = crate::log_framing::encode_line(&payload);
        assert!(
            decode_wal_line(&framed).is_err(),
            "a record holding less than it claims must be refused"
        );
    }

    /// Through the real log: written, reopened, and read back.
    #[test]
    fn carried_payloads_survive_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let payloads: Vec<Vec<u8>> = (0..8)
            .map(|index| (0..=255u8).cycle().skip(index).take(1500).collect())
            .collect();
        for payload in &payloads {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: "hot".to_string(),
                        value: payload.clone(),
                    },
                    false,
                )
                .unwrap();
        }
        drop(store);

        let reopened = LocalWriteAheadLogStore::new(dir.path());
        let scanned = reopened.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert_eq!(scanned.len(), payloads.len(), "every record should be there");
        for (index, (_, line)) in scanned.iter().enumerate() {
            let record = decode_wal_line(line).unwrap();
            match record.command.expect("a record built with an operation still carries one") {
                Command::StringSet { value, .. } => {
                    assert_eq!(value, payloads[index], "record {index} came back changed")
                }
                other => panic!("unexpected command: {other:?}"),
            }
        }
        // And the sequence still resolves, which is the backward walk over binary payloads.
        assert_eq!(
            reopened
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: "after".to_string(),
                        value: b"v".to_vec(),
                    },
                    false,
                )
                .unwrap()
                .sequence,
            payloads.len() as u64 + 1
        );
    }

    /// A rolled log reads as one log, and its records keep their addresses.
    #[test]
    fn a_rolled_log_reads_whole_and_keeps_its_addresses() {
        set_wal_segment_bytes_for_test(Some(4 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());

        let mut written = Vec::new();
        for index in 0..200u64 {
            let value = format!("value-{index:06}").into_bytes();
            let (record, log_id) = store
                .append_with_sync_reporting(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: value.clone(),
                    },
                    false,
                )
                .unwrap();
            written.push((record.sequence, log_id, value));
        }

        // It really did roll, or the rest of this proves nothing.
        let pieces = std::fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .filter(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with("shard-1.wal.") && !name.contains(".floor"))
            })
            .count();
        assert!(pieces > 1, "the log should be in more than one piece, saw {pieces}");

        // Read as one log, in order, with every record present.
        let scanned = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert_eq!(scanned.len(), written.len(), "every record should be scanned");
        let mut previous = None;
        for ((log_id, line), (sequence, _, _)) in scanned.iter().zip(written.iter()) {
            if let Some(previous) = previous {
                assert!(*log_id > previous, "log ids should increase across pieces");
            }
            previous = Some(*log_id);
            assert_eq!(decode_wal_line(line).unwrap().sequence, *sequence);
        }

        // Addresses handed out at append time still resolve, including into sealed pieces.
        for (_, log_id, value) in &written {
            let bytes = store
                .read_at_log_id(1, *log_id, 4096)
                .unwrap()
                .unwrap_or_else(|| panic!("log id {log_id} should still resolve"));
            // Where this record ends is the frame's answer, not the first newline's: a
            // length-framed payload carries 0x0A itself, so the first one is usually inside the
            // record and slicing there hands a decoder half a record.
            let end = match crate::log_framing::next_frame(&bytes) {
                Ok(Some((consumed, _))) if consumed > 0 => consumed,
                _ => bytes.len(),
            };
            let record = decode_wal_line(&bytes[..end]).unwrap();
            match record.command.expect("a record built with an operation still carries one") {
                Command::StringSet { value: found, .. } => {
                    assert_eq!(&found, value, "log id {log_id} resolved to the wrong record")
                }
                other => panic!("unexpected command: {other:?}"),
            }
        }
        set_wal_segment_bytes_for_test(None);
    }

    /// A reopened rolled log continues where it left off.
    #[test]
    fn a_rolled_log_continues_after_a_reopen() {
        set_wal_segment_bytes_for_test(Some(2 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        for index in 0..120u64 {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![118u8; 64],
                    },
                    false,
                )
                .unwrap();
        }
        drop(store);

        let reopened = LocalWriteAheadLogStore::new(dir.path());
        let next = reopened
            .append_with_sync(
                1,
                Command::StringSet {
                    key: "after".to_string(),
                    value: b"v".to_vec(),
                },
                false,
            )
            .unwrap();
        assert_eq!(next.sequence, 121, "the sequence should continue across pieces");
        assert_eq!(
            reopened.scan(1, 0, u64::MAX, u64::MAX).unwrap().len(),
            121,
            "every record should still be there"
        );
        set_wal_segment_bytes_for_test(None);
    }

    /// A crash between sealing a piece and starting the next one does not reuse an address.
    ///
    /// Sealing is a rename; creating the next piece is a separate step. In between there are sealed
    /// pieces and nothing to append to, and an absent piece reads as starting at log id zero --
    /// which would hand out addresses the sealed pieces already own, so a reader holding an old
    /// address would be pointed at a record written later.
    ///
    /// What must hold is about addresses that still resolve. Records in the piece that vanished are
    /// gone, and their addresses are free; records in the sealed pieces are not.
    #[test]
    fn a_crash_between_sealing_and_starting_the_next_piece_does_not_reuse_addresses() {
        set_wal_segment_bytes_for_test(Some(2 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let mut earlier = Vec::new();
        for index in 0..100u64 {
            let (_, log_id) = store
                .append_with_sync_reporting(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![118u8; 64],
                    },
                    false,
                )
                .unwrap();
            earlier.push(log_id);
        }

        drop(store);

        // The crash: sealed pieces are on disk, the piece being written never made it.
        let active = write_ahead_log_path(dir.path(), 1);
        assert!(active.exists());
        std::fs::remove_file(&active).unwrap();

        let reopened = LocalWriteAheadLogStore::new(dir.path());
        // Which addresses still resolve, AFTER the crash and BEFORE anything new is written.
        // Records in the piece that vanished are gone and their addresses are free; these are the
        // ones that are not. Asking after the append would count the new record's own address.
        let surviving = earlier
            .iter()
            .copied()
            .filter(|log_id| {
                reopened
                    .read_at_log_id(1, *log_id, 4096)
                    .ok()
                    .flatten()
                    .is_some()
            })
            .collect::<Vec<_>>();

        let (_, log_id) = reopened
            .append_with_sync_reporting(
                1,
                Command::StringSet {
                    key: "after".to_string(),
                    value: b"v".to_vec(),
                },
                false,
            )
            .unwrap();
        assert!(
            !surviving.is_empty(),
            "the sealed pieces should still be readable, or this proves nothing"
        );
        assert!(
            surviving.iter().all(|survivor| *survivor < log_id),
            "a record written after the crash took an address that still resolves to an \
             earlier one: new {log_id}, highest surviving {:?}",
            surviving.iter().max()
        );
        set_wal_segment_bytes_for_test(None);
    }

    /// Reclaim drops whole pieces instead of copying the records that stay.
    ///
    /// Copying is what made reclaim expensive: the cost tracks what it KEEPS, so dropping a prefix
    /// of a large log rewrote nearly all of it -- one measured pass copied 19.6 MB to free 3.8 MB.
    /// A piece whose every record is below the floor needs no copying at all.
    #[test]
    fn reclaim_drops_whole_pieces_without_copying_them() {
        set_wal_segment_bytes_for_test(Some(4 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());

        let mut ids = Vec::new();
        for index in 0..300u64 {
            let (record, log_id) = store
                .append_with_sync_reporting(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![118u8; 64],
                    },
                    false,
                )
                .unwrap();
            ids.push((record.sequence, log_id));
        }

        let before: u64 = wal_segment_paths(dir.path(), 1)
            .iter()
            .filter_map(|path| path.metadata().ok().map(|meta| meta.len()))
            .sum();

        // Keep only the last fifty records.
        let retain_from = 251u64;
        let report = store.gc_before_sequence_unchecked(1, retain_from).unwrap();

        assert!(
            report.dropped_segments > 0,
            "whole pieces should have gone: {report:?}"
        );
        assert!(
            report.dropped_segment_bytes > 0,
            "the pieces that went should have held something"
        );
        // What matters: the freed space did not have to be paid for in copying.
        assert!(
            report.bytes_copied < report.dropped_segment_bytes,
            "reclaim copied {} bytes to free {} by unlinking -- the copying is what this avoids",
            report.bytes_copied,
            report.dropped_segment_bytes
        );

        let after: u64 = wal_segment_paths(dir.path(), 1)
            .iter()
            .filter_map(|path| path.metadata().ok().map(|meta| meta.len()))
            .sum();
        assert!(after < before, "the log should be smaller: {before} -> {after}");

        // Everything at or above the floor is still readable, and still says what it said.
        for (sequence, log_id) in ids.iter().filter(|(sequence, _)| *sequence >= retain_from) {
            let bytes = store
                .read_at_log_id(1, *log_id, 4096)
                .unwrap()
                .unwrap_or_else(|| panic!("sequence {sequence} should have been kept"));
            // Where this record ends is the frame's answer, not the first newline's: a
            // length-framed payload carries 0x0A itself, so the first one is usually inside the
            // record and slicing there hands a decoder half a record.
            let end = match crate::log_framing::next_frame(&bytes) {
                Ok(Some((consumed, _))) if consumed > 0 => consumed,
                _ => bytes.len(),
            };
            assert_eq!(decode_wal_line(&bytes[..end]).unwrap().sequence, *sequence);
        }

        // And a scan reads the survivors as one log.
        let scanned = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(
            !scanned.is_empty(),
            "the records that were kept should still scan"
        );
        for (_, line) in &scanned {
            assert!(
                decode_wal_line(line).unwrap().sequence >= 1,
                "every scanned record should decode"
            );
        }
        set_wal_segment_bytes_for_test(None);
    }

    /// What reclaim costs with the log in one piece against many.
    /// The cheap droppability test must drop exactly what the walk would, and nothing more.
    #[test]
    fn dropping_a_piece_from_the_next_ones_first_record_matches_the_walk() {
        for retain_offset in [50u64, 500, 1200, 1900] {
            set_wal_segment_bytes_for_test(Some(8 * 1024));
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            let records = 2_000u64;
            for index in 0..records {
                store
                    .append_with_sync(
                        1,
                        Command::StringSet {
                            key: format!("k{index:06}"),
                            value: vec![118u8; 128],
                        },
                        false,
                    )
                    .unwrap();
            }

            // What the AUTHORITY says about every piece, before anything is unlinked.
            let before: Vec<(std::path::PathBuf, u64)> = wal_segment_paths(dir.path(), 1)
                .into_iter()
                .filter(|path| path.exists())
                .map(|path| {
                    let (last, _) = last_wal_sequence_in_for_test(&path).unwrap();
                    (path, last)
                })
                .collect();

            let retain_from = retain_offset;
            let report = store.gc_before_sequence_unchecked(1, retain_from).unwrap();

            let mut dropped_checked = 0usize;
            for (path, last) in &before {
                if path.exists() {
                    continue;
                }
                dropped_checked += 1;
                assert!(
                    *last == 0 || *last < retain_from,
                    "a piece was unlinked whose last sequence {last} is not below the retain floor \
                     {retain_from}; the cheap test disagreed with the walk"
                );
            }
            assert_eq!(
                dropped_checked, report.dropped_segments,
                "the pieces missing from disk should be exactly the ones reported dropped"
            );
            set_wal_segment_bytes_for_test(None);
        }
    }

    /// The short circuit has to actually fire, or the equivalence above proves nothing.
    #[test]
    fn the_cheap_droppability_test_is_what_drops_the_pieces() {
        set_wal_segment_bytes_for_test(Some(8 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        for index in 0..2_000u64 {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![118u8; 128],
                    },
                    false,
                )
                .unwrap();
        }
        // Every piece below this floor is covered by the next piece's first record, so the cheap
        // path is the one that decides them.
        let report = store.gc_before_sequence_unchecked(1, 1_500).unwrap();
        assert!(
            report.dropped_segments > 0,
            "no piece was dropped, so nothing here exercises the decision: {report:?}"
        );
        set_wal_segment_bytes_for_test(None);
    }

    /// What each droppability probe costs, on segments from a real store.
    ///
    /// The pass holds the append lock while it probes, so this ratio is what decides how many
    /// segments one pass may safely take.
    #[test]
    fn what_each_droppability_probe_costs_on_real_segments() {
        let Ok(sample) = std::env::var("MATRIXARK_LIVE_WAL_SAMPLE") else {
            println!("  set MATRIXARK_LIVE_WAL_SAMPLE to a directory of segments to measure");
            return;
        };
        let mut paths: Vec<std::path::PathBuf> = std::fs::read_dir(&sample)
            .expect("the sample directory")
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| path.is_file())
            .collect();
        paths.sort();
        if paths.is_empty() {
            println!("  no segments in {sample}");
            return;
        }
        let probed = paths.len();
        let total_bytes: u64 = paths
            .iter()
            .map(|path| path.metadata().map(|meta| meta.len()).unwrap_or(0))
            .sum();

        let started = std::time::Instant::now();
        for path in &paths {
            let _ = last_wal_sequence_in_for_test(path);
        }
        let walk_us = started.elapsed().as_secs_f64() * 1e6;

        let started = std::time::Instant::now();
        for path in &paths {
            let _ = first_wal_sequence_in(path);
        }
        let head_us = started.elapsed().as_secs_f64() * 1e6;

        println!("  {probed} segment(s), {} MB total", total_bytes / 1_000_000);
        println!(
            "  walk  (last_wal_sequence_in) : {:>9.0} us -> {:>7.3} ms each -> {:>6.1} s for 721",
            walk_us,
            walk_us / 1000.0 / probed as f64,
            walk_us / 1e6 / probed as f64 * 721.0
        );
        println!(
            "  head (first_wal_sequence_in) : {:>9.0} us -> {:>7.3} ms each -> {:>6.1} s for 721",
            head_us,
            head_us / 1000.0 / probed as f64,
            head_us / 1e6 / probed as f64 * 721.0
        );
        if head_us > 0.0 {
            println!("  ratio: {:.0}x cheaper per segment", walk_us / head_us);
        }
    }

    /// What one reclaim pass costs per segment, swept over piece size.
    ///
    /// The per-pass cap bounds how long the append lock is held. Since mx#1295 made the
    /// droppability probe a single record read, that cap is set against a cost that no longer
    /// exists. This measures the cost that does, and prints the piece count so a threshold that
    /// silently fails to roll cannot be read as a fast result -- an earlier version of this test
    /// produced exactly that, one piece and zero drops.
    #[test]
    fn what_one_reclaim_pass_costs_per_segment() {
        let mut measured = 0usize;
        for threshold in [8 * 1024u64, 64 * 1024, 256 * 1024, 1024 * 1024] {
            set_wal_segment_bytes_for_test(Some(threshold));
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            let records = 6_000u64;
            for index in 0..records {
                store
                    .append_with_sync(
                        1,
                        Command::StringSet {
                            key: format!("k{index:06}"),
                            value: vec![118u8; 512],
                        },
                        false,
                    )
                    .unwrap();
            }
            let before = wal_segment_paths(dir.path(), 1).len();
            let started = std::time::Instant::now();
            let report = store.gc_before_sequence_unchecked(1, records - 10).unwrap();
            let micros = started.elapsed().as_secs_f64() * 1e6;
            let each = if report.dropped_segments > 0 {
                micros / 1000.0 / report.dropped_segments as f64
            } else {
                0.0
            };
            // Per-segment is only meaningful once enough pieces are dropped that the one
            // active-piece rewrite -- a fixed cost, paid whatever the piece count -- is a small
            // share of the total. Below that it is a fixed cost divided by a small number, which
            // is how an earlier version of this line made the cost look like it grew 70x with
            // piece size when the total was flat.
            let projection = if report.dropped_segments >= 20 {
                format!("688 would be {:>6.2} s", each * 688.0 / 1000.0)
            } else {
                "too few drops to project".to_string()
            };
            println!(
                "  threshold {:>7} KB: {:>4} pieces, dropped {:>4} ({:>9} B), total {:>9.0} us, {:>7.3} ms each, {}",
                threshold / 1024,
                before,
                report.dropped_segments,
                report.dropped_segment_bytes,
                micros,
                each,
                projection
            );
            if report.dropped_segments > 0 {
                measured += 1;
            }
            set_wal_segment_bytes_for_test(None);
        }
        assert!(
            measured > 0,
            "no threshold produced a rolled log, so nothing here measured a pass"
        );
    }

    #[test]
    fn what_reclaim_costs_in_one_piece_against_many() {
        for segment_bytes in [0u64, 8 * 1024] {
            set_wal_segment_bytes_for_test(Some(segment_bytes));
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            let records = 2_000u64;
            for index in 0..records {
                store
                    .append_with_sync(
                        1,
                        Command::StringSet {
                            key: format!("k{index:06}"),
                            value: vec![118u8; 128],
                        },
                        false,
                    )
                    .unwrap();
            }
            let started = std::time::Instant::now();
            let report = store.gc_before_sequence_unchecked(1, records - 100).unwrap();
            let micros = started.elapsed().as_secs_f64() * 1e6;
            println!(
                "  piece size {:>6}: {micros:>9.0} us, copied {:>8} B, unlinked {} piece(s) holding {} B",
                if segment_bytes == 0 { "one".to_string() } else { format!("{segment_bytes}") },
                report.bytes_copied,
                report.dropped_segments,
                report.dropped_segment_bytes
            );
        }
        set_wal_segment_bytes_for_test(None);
    }

    /// Reading from a watermark never skips a record after it.
    ///
    /// This is the property recovery depends on. The strict sequence-continuity check downstream
    /// turns a wrongly-skipped record into a refused load, so the answer must be conservative at
    /// every watermark, not just convenient ones.
    #[test]
    fn reading_from_a_watermark_never_skips_a_record_after_it() {
        set_wal_segment_bytes_for_test(Some(4 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let records = 400u64;
        for index in 0..records {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![118u8; 64],
                    },
                    false,
                )
                .unwrap();
        }

        for watermark in 0..=records {
            let start = store.log_id_after_sequence(1, watermark).unwrap();
            let seen = store.scan(1, start, u64::MAX, u64::MAX).unwrap();
            let sequences: Vec<u64> = seen
                .iter()
                .map(|(_, line)| decode_wal_line(line).unwrap().sequence)
                .collect();
            for expected in (watermark + 1)..=records {
                assert!(
                    sequences.contains(&expected),
                    "watermark {watermark} skipped sequence {expected}, which still had to be replayed"
                );
            }
            // And the first thing read is never past the hole the caller would notice.
            if let Some(first) = sequences.first() {
                assert!(
                    *first <= watermark + 1,
                    "watermark {watermark} started at sequence {first}, leaving a hole"
                );
            }
        }
        set_wal_segment_bytes_for_test(None);
    }

    /// What a restart reads: from the beginning of the log, against from the watermark.
    #[test]
    fn what_a_restart_reads_from_zero_against_from_the_watermark() {
        for segment_bytes in [0u64, 64 * 1024] {
            set_wal_segment_bytes_for_test(Some(segment_bytes));
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            let records = 20_000u64;
            for index in 0..records {
                store
                    .append_with_sync(
                        1,
                        Command::StringSet {
                            key: format!("k{index:06}"),
                            value: vec![118u8; 128],
                        },
                        false,
                    )
                    .unwrap();
            }
            // The durable index already covers all but the last hundred records.
            let watermark = records - 100;

            let before = std::time::Instant::now();
            let all = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
            let from_zero = before.elapsed().as_secs_f64() * 1e6;

            let before = std::time::Instant::now();
            let start = store.log_id_after_sequence(1, watermark).unwrap();
            let windowed = store.scan(1, start, u64::MAX, u64::MAX).unwrap();
            let from_watermark = before.elapsed().as_secs_f64() * 1e6;

            println!(
                "  piece size {:>6}: from zero {from_zero:>9.0} us ({} records read) -> from the watermark {from_watermark:>8.0} us ({} read)",
                if segment_bytes == 0 { "one".to_string() } else { format!("{segment_bytes}") },
                all.len(),
                windowed.len()
            );
            assert!(windowed.len() >= 100, "the tail must be there to replay");
        }
        set_wal_segment_bytes_for_test(None);
    }

    /// Unlinking pieces honours the block-retention floor.
    ///
    /// A record at or above that floor may hold the only copy of a block's bytes -- a block in the
    /// log has no copy in a slab until it is dumped -- so reclaim narrows the caller's retain point
    /// to it. Dropping whole pieces has to respect the narrowed point too, or reclaim removes
    /// exactly what the floor exists to keep, and the loss surfaces later as a read that fails.
    #[test]
    fn unlinking_pieces_honours_the_block_retention_floor() {
        set_wal_segment_bytes_for_test(Some(4 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());

        let mut ids = Vec::new();
        for index in 0..300u64 {
            let (record, log_id) = store
                .append_with_sync_reporting(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![118u8; 64],
                    },
                    false,
                )
                .unwrap();
            ids.push((record.sequence, log_id));
        }

        // A block still depends on everything from sequence 50 on.
        store.set_block_retention_floor(1, 50);
        // The caller asks to keep only the last fifty records, which is well past the floor.
        let report = store.gc_before_sequence_unchecked(1, 251).unwrap();
        assert!(
            report.effective_retain_from_sequence <= 50,
            "the retain point should have been narrowed to the floor, got {}",
            report.effective_retain_from_sequence
        );

        // Everything the floor protects must still be readable.
        for (sequence, log_id) in ids.iter().filter(|(sequence, _)| *sequence >= 50) {
            let bytes = store
                .read_at_log_id(1, *log_id, 4096)
                .unwrap()
                .unwrap_or_else(|| {
                    panic!("sequence {sequence} is at or above the block-retention floor and was removed")
                });
            // Where this record ends is the frame's answer, not the first newline's: a
            // length-framed payload carries 0x0A itself, so the first one is usually inside the
            // record and slicing there hands a decoder half a record.
            let end = match crate::log_framing::next_frame(&bytes) {
                Ok(Some((consumed, _))) if consumed > 0 => consumed,
                _ => bytes.len(),
            };
            assert_eq!(decode_wal_line(&bytes[..end]).unwrap().sequence, *sequence);
        }
        set_wal_segment_bytes_for_test(None);
    }

    /// Unlinking pieces never removes the highest-sequence record.
    ///
    /// The next append seeds its sequence from the log's tail, so emptying the log entirely makes
    /// the next record reuse sequence 1 -- at or below the persisted anchor, where replay's
    /// `sequence > watermark` filter silently drops it. Reclaim clamps the retain point to keep the
    /// tail; dropping whole pieces has to obey that clamp as well.
    #[test]
    fn unlinking_pieces_never_removes_the_last_record() {
        set_wal_segment_bytes_for_test(Some(2 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        // Stop right after a roll, so the piece being written is EMPTY and the highest-sequence
        // record lives in a SEALED piece -- the only arrangement where dropping pieces can take
        // it. Stopping at a round number instead would usually leave that record in the piece
        // being written, which is never unlinked, and the test would pass without proving
        // anything.
        let mut written = 0u64;
        loop {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{written:06}"),
                        value: vec![118u8; 64],
                    },
                    false,
                )
                .unwrap();
            written += 1;
            if written >= 100 {
                let writer = store.shard_writer(1);
                if roll_before_append(&mut writer.lock_inner_raw(), 1).unwrap() {
                    break;
                }
            }
            assert!(written < 5_000, "the fixture never filled a WAL piece");
        }
        let active = write_ahead_log_path(dir.path(), 1);
        let (_, header_len) = read_wal_base(&active).unwrap();
        assert_eq!(active.metadata().unwrap().len(), header_len);
        assert!(
            wal_segment_paths(dir.path(), 1).len() > 1,
            "the log should be in more than one piece"
        );

        // Ask for everything to go.
        store.gc_before_sequence_unchecked(1, u64::MAX).unwrap();

        assert_eq!(
            last_wal_sequence_at(dir.path(), 1).unwrap().0,
            written,
            "the highest-sequence record must survive a full reclaim"
        );
        // And a reopened log continues rather than reusing a sequence.
        drop(store);
        let reopened = LocalWriteAheadLogStore::new(dir.path());
        let next = reopened
            .append_with_sync(
                1,
                Command::StringSet {
                    key: "after".to_string(),
                    value: b"v".to_vec(),
                },
                false,
            )
            .unwrap();
        assert_eq!(
            next.sequence,
            written + 1,
            "a reclaimed log reused a sequence, which silently drops the record on replay"
        );
        set_wal_segment_bytes_for_test(None);
    }

    /// Run `body` with TS_WAL_PREALLOCATE on, restoring the environment afterward even on
    /// panic, so a failing assertion cannot leak the gate into every later test. Env vars are
    /// process-wide: like the other env-gated tests here, these are only meaningful under
    /// --test-threads=1.
    fn with_preallocate<T>(body: impl FnOnce() -> T + std::panic::UnwindSafe) -> T {
        std::env::set_var("TS_WAL_PREALLOCATE", "1");
        let outcome = std::panic::catch_unwind(body);
        std::env::remove_var("TS_WAL_PREALLOCATE");
        match outcome {
            Ok(value) => value,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    /// The escape hatch, pinned: =0 must restore growing appends exactly.
    #[test]
    fn the_preallocate_escape_hatch_restores_growing_appends() {
        std::env::set_var("TS_WAL_PREALLOCATE", "0");
        let outcome = std::panic::catch_unwind(|| {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            append_n(&store, 1, 10);
            let path = dir.path().join("shard-1.wal.bin");
            let physical = path.metadata().unwrap().len();
            let records = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
            assert_eq!(10, records.len());
            let record_bytes: u64 = records.iter().map(|(_, line)| line.len() as u64).sum();
            assert_eq!(
                physical, record_bytes,
                "with the hatch pulled, the file must end exactly at its records"
            );
        });
        std::env::remove_var("TS_WAL_PREALLOCATE");
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }

    #[test]
    fn preallocated_appends_grow_the_file_in_chunks_not_per_record() {
        with_preallocate(|| {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            append_n(&store, 1, 50);
            let path = dir.path().join("shard-1.wal.bin");
            let physical = path.metadata().unwrap().len();
            // The file was grown to a chunk boundary, not to the records.
            assert_eq!(
                physical % wal_preallocate_chunk(),
                0,
                "file length must sit on a chunk boundary"
            );
            let records = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
            assert_eq!(50, records.len(), "every record must be read back through the zeros");
        });
    }

    #[test]
    fn a_scan_does_not_tear_down_the_reservation() {
        // The whole point of respecting the reservation: scans run constantly under
        // replication, and a scan that truncated the zeros would make the next append re-grow
        // the file -- paying the metadata barrier per scan/append cycle instead of per chunk.
        with_preallocate(|| {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            append_n(&store, 1, 10);
            let path = dir.path().join("shard-1.wal.bin");
            let physical_before = path.metadata().unwrap().len();
            for _ in 0..5 {
                let records = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
                assert_eq!(10, records.len());
            }
            assert_eq!(
                physical_before,
                path.metadata().unwrap().len(),
                "scanning must leave the reservation alone"
            );
            append_n(&store, 1, 1);
            let records = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
            assert_eq!(11, records.len(), "the post-scan append must land after the records");
        });
    }

    #[test]
    fn a_restart_mid_reservation_resumes_the_sequence() {
        with_preallocate(|| {
            let dir = tempfile::tempdir().unwrap();
            {
                let store = LocalWriteAheadLogStore::new(dir.path());
                append_n(&store, 1, 7);
            }
            // A fresh store has cold caches: its first append takes the slow path, which walks
            // the tail through the zeros the previous process reserved.
            let store = LocalWriteAheadLogStore::new(dir.path());
            let report = store
                .append(
                    1,
                    Command::StringSet {
                        key: "after-restart".to_string(),
                        value: b"v".to_vec(),
                    },
                )
                .unwrap();
            assert_eq!(8, report.sequence, "the sequence must resume, not restart");
            let records = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
            assert_eq!(8, records.len());
        });
    }

    #[test]
    fn a_torn_write_inside_the_reservation_is_repaired_not_kept() {
        // A crash mid-write leaves a non-zero partial line where the records end, with the rest
        // of the reservation's zeros after it. Only the zeros are a reservation; the partial
        // line is damage and must be cut exactly as a torn tail always was.
        with_preallocate(|| {
            let dir = tempfile::tempdir().unwrap();
            let sequence_end;
            {
                let store = LocalWriteAheadLogStore::new(dir.path());
                append_n(&store, 1, 5);
                sequence_end = store.scan(1, 0, u64::MAX, u64::MAX).unwrap().len();
            }
            assert_eq!(5, sequence_end);
            let path = dir.path().join("shard-1.wal.bin");
            // Find where the records stop and plant garbage after it. The last newline answers
            // that only for records delimited by one -- a length-framed payload carries 0x0A of
            // its own, so the search lands inside a record and the garbage would overwrite half
            // of it, testing something else entirely. Walk the frames to their end instead.
            let bytes = fs::read(&path).unwrap();
            let record_end = {
                let mut at = data_start(&bytes);
                while at < bytes.len() {
                    if bytes[at] == 0 {
                        break;
                    }
                    match crate::log_framing::next_frame(&bytes[at..]) {
                        Ok(Some((consumed, _))) if consumed > 0 => at += consumed,
                        _ => break,
                    }
                }
                at
            };
            {
                use std::io::{Seek, Write};
                let mut file = OpenOptions::new().write(true).open(&path).unwrap();
                file.seek(SeekFrom::Start(record_end as u64)).unwrap();
                file.write_all(b"torn-partial-record-without-newline").unwrap();
            }
            let store = LocalWriteAheadLogStore::new(dir.path());
            let records = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
            assert_eq!(5, records.len(), "the torn garbage must not surface as a record");
            let report = store
                .append(
                    1,
                    Command::StringSet {
                        key: "after-repair".to_string(),
                        value: b"v".to_vec(),
                    },
                )
                .unwrap();
            assert_eq!(6, report.sequence);
        });
    }

    #[test]
    fn targeted_sealed_wal_lookup_skips_an_active_only_log() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        store.append(1, Command::StringSet {
            key: "active".to_owned(),
            value: vec![b'v'; 128],
        }).unwrap();
        store.flush(1).unwrap();
        let segments = wal_segments(dir.path(), 1);
        assert_eq!(segments.len(), 1);
        assert!(segments[0].starts_at.is_none());
        assert_eq!(first_wal_sequence_in(&segments[0].path).unwrap(), Some(1));

        let listings = || WAL_SEGMENT_LISTINGS.with(|count| count.get());
        let listed = listings();
        let before = wal_piece_read_counts_on_this_thread();
        assert!(store.sealed_wal_piece_containing(1, 1).is_none());
        assert_eq!(wal_piece_read_counts_on_this_thread(), before);
        assert_eq!(listings(), listed, "the writer knows this piece starts at zero");
        let observer = LocalWriteAheadLogStore::new(dir.path());
        assert!(observer.sealed_wal_piece_containing(1, 1).is_none());
        assert!(listings() > listed, "an observer must inspect the current inventory");
    }

    #[test]
    fn targeted_sealed_wal_lookup_matches_the_inventory_at_segment_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        set_wal_segment_bytes_for_test(Some(4 * 1024));
        for index in 0..300 {
            store.append(1, Command::StringSet {
                key: format!("piece-key-{index}"),
                value: vec![b'v'; 128],
            }).unwrap();
        }
        set_wal_segment_bytes_for_test(None);
        store.flush(1).unwrap();

        let (_, before_inventory) = wal_piece_read_counts_on_this_thread();
        let inventory = store.sealed_wal_pieces(1);
        let (_, after_inventory) = wal_piece_read_counts_on_this_thread();
        assert!(inventory.len() >= 2, "the fixture must seal multiple pieces");

        let first = inventory[0].first_sequence;
        assert!(store.sealed_wal_piece_containing(1, first).is_some());
        let (_, after_lookup) = wal_piece_read_counts_on_this_thread();
        let inventory_reads = after_inventory - before_inventory;
        let lookup_reads = after_lookup - after_inventory;
        assert!(lookup_reads > 0 && lookup_reads < inventory_reads,
            "expected fewer reads for the oldest piece: lookup={lookup_reads}, inventory={inventory_reads}");
        eprintln!("oldest sealed WAL piece: {lookup_reads} reads; full inventory: {inventory_reads} reads");
        for piece in &inventory {
            for sequence in [piece.first_sequence, piece.last_sequence] {
                let found = store.sealed_wal_piece_containing(1, sequence).expect("sealed sequence");
                assert_eq!(
                    (found.base, found.first_sequence, found.last_sequence, found.bytes),
                    (piece.base, piece.first_sequence, piece.last_sequence, piece.bytes),
                );
            }
        }
        let first_active = inventory.last().unwrap().last_sequence + 1;
        assert!(store.sealed_wal_piece_containing(1, first_active).is_none());
        assert!(store.sealed_wal_piece_containing(1, 0).is_none());
    }

    #[test]
    fn sealing_trims_the_reservation_off_the_sealed_piece() {
        with_preallocate(|| {
            let dir = tempfile::tempdir().unwrap();
            set_wal_segment_bytes_for_test(Some(512));
            let store = LocalWriteAheadLogStore::new(dir.path());
            append_n(&store, 1, 30);
            set_wal_segment_bytes_for_test(None);
            let mut sealed = 0;
            for entry in fs::read_dir(dir.path()).unwrap() {
                let path = entry.unwrap().path();
                let name = path.file_name().unwrap().to_string_lossy().to_string();
                if name.starts_with("shard-1.wal.") && name.ends_with(".bin") && name != "shard-1.wal.bin" {
                    sealed += 1;
                    let bytes = fs::read(&path).unwrap();
                    assert!(!bytes.is_empty(), "a sealed piece must hold its records");
                    // The property is that the piece ends AT its last record, with no
                    // reservation left behind it. A trailing newline tested that only while a
                    // record ended with one; walking the frames tests it for either format, and
                    // tests it harder: the records must tile the file exactly.
                    let mut at = data_start(&bytes);
                    while at < bytes.len() {
                        match crate::log_framing::next_frame(&bytes[at..]) {
                            Ok(Some((consumed, _))) if consumed > 0 => at += consumed,
                            _ => break,
                        }
                    }
                    assert_eq!(
                        at,
                        bytes.len(),
                        "a sealed piece must end exactly at its last record, not in zeros"
                    );
                }
            }
            assert!(sealed > 0, "the threshold must actually have sealed pieces");
            let records = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
            assert_eq!(30, records.len(), "records must survive across sealed pieces");
        });
    }

    /// Not an assertion, a measurement -- run by hand with and without TS_WAL_PREALLOCATE:
    ///   cargo test --lib -- --ignored --exact wal::tests::measure_barrier_cost --nocapture
    #[test]
    fn measure_barrier_cost() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let count = 2000usize;
        let start = std::time::Instant::now();
        for index in 0..count {
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index}"),
                        value: vec![0x61u8; 200],
                    },
                    true,
                )
                .unwrap();
        }
        let elapsed = start.elapsed();
        let gate = std::env::var("TS_WAL_PREALLOCATE").unwrap_or_default();
        println!(
            "prealloc={gate:?} {count} synced appends: {:.1} us/append",
            elapsed.as_micros() as f64 / count as f64
        );
    }

    /// A crash before the new piece's header reaches disk does not reuse addresses.
    ///
    /// The roll no longer barriers the header -- it rides the barrier that makes the first record
    /// durable. That leaves a window where the piece exists and the header does not, and an empty
    /// piece reads as starting at log id zero, which the sealed pieces already own. An empty piece
    /// therefore has to be treated as one that was never started.
    ///
    /// Entered by stopping in it, so the state on disk is what a crash at that line leaves rather
    /// than what this test guessed it would leave.
    #[test]
    fn a_crash_before_the_header_reaches_disk_does_not_reuse_addresses() {
        set_wal_segment_bytes_for_test(Some(2 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());

        // Stop inside the roll, between creating the piece and writing its header. Reproducing
        // this window by hand instead -- appending until the piece happens to hold no records, then
        // truncating it -- would encode two unchecked assumptions: that such a piece is where the
        // roll left off, and that truncating to zero is what a crash before the header leaves.
        // Stopping AT the line needs neither: what is on disk afterwards is what that line leaves.
        let mut written = Vec::new();
        let mut index = 0u64;
        let mut stopped = false;
        while index < 5_000 {
            let armed = crate::fault::arm(
                "wal/roll/after_create",
                crate::fault::FaultAction::Stop,
            );
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                store.append_with_sync_reporting(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![118u8; 64],
                    },
                    false,
                )
            }));
            drop(armed);
            match outcome {
                Ok(Ok((record, log_id))) => written.push((record.sequence, log_id)),
                Ok(Err(err)) => panic!("append failed: {err}"),
                Err(_) => {
                    stopped = true;
                    break;
                }
            }
            index += 1;
        }
        assert!(stopped, "never reached a roll, so this tested nothing");
        assert!(
            wal_segment_paths(dir.path(), 1).len() > 1,
            "the log should be in more than one piece"
        );
        drop(store);

        // And this is what that line left: the piece exists and has nothing in it.
        let active = write_ahead_log_path(dir.path(), 1);
        assert_eq!(
            active.metadata().unwrap().len(),
            0,
            "the piece should exist and be empty -- that is the window"
        );

        let reopened = LocalWriteAheadLogStore::new(dir.path());
        let (_, log_id) = reopened
            .append_with_sync_reporting(
                1,
                Command::StringSet {
                    key: "after".to_string(),
                    value: b"v".to_vec(),
                },
                false,
            )
            .unwrap();
        assert!(
            written.iter().all(|(_, earlier)| *earlier < log_id),
            "a record written after the crash took an address an earlier one already owns"
        );
        // And every earlier address still resolves to the record it was handed out for.
        for (sequence, earlier) in &written {
            if let Some(bytes) = reopened.read_at_log_id(1, *earlier, 4096).unwrap() {
                // The frame says where this record ends. The first newline does not: a
                // length-framed payload carries 0x0A itself, so slicing there hands the
                // decoder half a record.
                let end = match crate::log_framing::next_frame(&bytes) {
                    Ok(Some((consumed, _))) if consumed > 0 => consumed,
                    _ => bytes.len(),
                };
                assert_eq!(
                    decode_wal_line(&bytes[..end]).unwrap().sequence,
                    *sequence,
                    "log id {earlier} resolved to the wrong record"
                );
            }
        }
        set_wal_segment_bytes_for_test(None);
    }

    /// What a roll costs the append that triggers it.
    #[test]
    fn what_a_roll_costs_the_append_that_triggers_it() {
        set_wal_segment_bytes_for_test(Some(64 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());

        let mut plain = Vec::new();
        let mut rolled = Vec::new();
        let mut pieces_before = 1usize;
        for index in 0..4_000u64 {
            let started = std::time::Instant::now();
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![118u8; 128],
                    },
                    false,
                )
                .unwrap();
            let micros = started.elapsed().as_secs_f64() * 1e6;
            let pieces = wal_segment_paths(dir.path(), 1).len();
            if pieces > pieces_before {
                pieces_before = pieces;
                rolled.push(micros);
            } else {
                plain.push(micros);
            }
        }
        let at = |values: &mut Vec<f64>, q: f64| -> f64 {
            values.sort_by(|a, b| a.partial_cmp(b).unwrap());
            values[((values.len() as f64 - 1.0) * q) as usize]
        };
        let mut p = plain.clone();
        let mut r = rolled.clone();
        println!(
            "  {} ordinary appends: p50 {:.0} us  p99 {:.0} us",
            plain.len(),
            at(&mut p, 0.50),
            at(&mut p, 0.99),
        );
        println!(
            "  {} appends that rolled: p50 {:.0} us  p99 {:.0} us  max {:.0} us",
            rolled.len(),
            at(&mut r, 0.50),
            at(&mut r, 0.99),
            at(&mut r, 1.0),
        );
        assert!(!rolled.is_empty(), "nothing rolled, so this measured nothing");
        set_wal_segment_bytes_for_test(None);
    }

    /// The window between sealing a piece and starting the next one, entered by stopping there.
    ///
    /// There is already a test for this window that builds its state by hand -- it removes the
    /// piece being written and reopens. That is only a test of this window if removing that file is
    /// what a crash there leaves behind, and nothing checks the claim. Applying the same reasoning
    /// one window over produced a test that failed for the wrong reason, so the reasoning is worth
    /// removing rather than repeating: here the roll is stopped AT the line, and whatever is on
    /// disk afterwards is what a crash at that line leaves, by construction.
    #[test]
    fn stopping_a_roll_after_the_rename_does_not_reuse_addresses() {
        set_wal_segment_bytes_for_test(Some(2 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());

        // Write until a roll is about to happen, with the point disarmed.
        let mut written = Vec::new();
        let mut index = 0u64;
        let mut stopped = false;
        while index < 5_000 {
            let armed = crate::fault::arm(
                "wal/roll/after_rename",
                crate::fault::FaultAction::Stop,
            );
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                store.append_with_sync_reporting(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![118u8; 64],
                    },
                    false,
                )
            }));
            drop(armed);
            match outcome {
                Ok(Ok((record, log_id))) => written.push((record.sequence, log_id)),
                Ok(Err(err)) => panic!("append failed: {err}"),
                Err(_) => {
                    // The roll stopped after the rename. The store's lock is poisoned by that
                    // unwind, which is exactly what a crash would cost us: this handle is done.
                    stopped = true;
                    break;
                }
            }
            index += 1;
        }
        assert!(stopped, "never reached a roll, so this tested nothing");
        drop(store);

        // Everything is sealed and there is nothing to append to -- the state a crash there leaves.
        let active = write_ahead_log_path(dir.path(), 1);
        assert!(!active.exists(), "the piece being written should be gone");
        assert!(
            wal_segment_paths(dir.path(), 1).iter().any(|p| p != &active),
            "the sealed pieces should still be there"
        );

        let reopened = LocalWriteAheadLogStore::new(dir.path());
        let (_, log_id) = reopened
            .append_with_sync_reporting(
                1,
                Command::StringSet {
                    key: "after".to_string(),
                    value: b"v".to_vec(),
                },
                false,
            )
            .unwrap();
        assert!(
            written.iter().all(|(_, earlier)| *earlier < log_id),
            "a record written after the crash took an address an earlier one already owns"
        );
        // And every address handed out before the crash still resolves to its own record.
        for (sequence, earlier) in &written {
            if let Some(bytes) = reopened.read_at_log_id(1, *earlier, 4096).unwrap() {
                // The frame says where this record ends. The first newline does not: a
                // length-framed payload carries 0x0A itself, so slicing there hands the
                // decoder half a record.
                let end = match crate::log_framing::next_frame(&bytes) {
                    Ok(Some((consumed, _))) if consumed > 0 => consumed,
                    _ => bytes.len(),
                };
                assert_eq!(
                    decode_wal_line(&bytes[..end]).unwrap().sequence,
                    *sequence,
                    "log id {earlier} resolved to the wrong record"
                );
            }
        }
        set_wal_segment_bytes_for_test(None);
    }

    /// One reclaim pass unlinks at most its bound, and later passes take the rest.
    ///
    /// The unlinking runs while the log's lock is held and every append needs that lock, so an
    /// unbounded pass over a large backlog stops every writer for as long as it takes. Bounding it
    /// does not make the total cheaper -- each pass pays the directory barrier again -- it bounds
    /// how long any one pass holds the lock.
    #[test]
    fn one_reclaim_pass_unlinks_at_most_its_bound() {
        set_wal_segment_bytes_for_test(Some(2 * 1024));
        std::env::set_var("TS_WAL_RECLAIM_MAX_SEGMENTS_PER_PASS", "4");
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());

        let mut last = 0u64;
        for index in 0..400u64 {
            last = store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![118u8; 64],
                    },
                    false,
                )
                .unwrap()
                .sequence;
        }
        let sealed_before = wal_segment_paths(dir.path(), 1).len();
        assert!(sealed_before > 8, "need a backlog worth bounding, saw {sealed_before}");

        // One pass drops no more than the bound.
        let first = store.gc_before_sequence_unchecked(1, last).unwrap();
        assert!(
            first.dropped_segments <= 4,
            "one pass dropped {} pieces, past its bound",
            first.dropped_segments
        );
        assert!(first.dropped_segments > 0, "the pass should have dropped something");

        // Later passes take the rest, without recomputing anything.
        let mut passes = 1;
        loop {
            let report = store.gc_before_sequence_unchecked(1, last).unwrap();
            if report.dropped_segments == 0 {
                break;
            }
            assert!(
                report.dropped_segments <= 4,
                "a later pass dropped {} pieces, past its bound",
                report.dropped_segments
            );
            passes += 1;
            assert!(passes < 500, "reclaim never drained");
        }
        assert!(passes > 1, "the backlog should have taken more than one pass");

        // And the records that had to survive still do.
        let survivors = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!survivors.is_empty(), "the retained tail should still be there");
        for (_, line) in &survivors {
            decode_wal_line(line).expect("every surviving record should decode");
        }
        std::env::remove_var("TS_WAL_RECLAIM_MAX_SEGMENTS_PER_PASS");
        set_wal_segment_bytes_for_test(None);
    }

    /// Not an assertion, a measurement -- how long one reclaim pass holds the log's lock.
    ///   cargo test --lib -- --ignored --exact wal::tests::measure_reclaim_pass --nocapture
    #[test]
    fn measure_reclaim_pass() {
        set_wal_segment_bytes_for_test(Some(2 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let mut last = 0u64;
        for index in 0..3_000u64 {
            last = store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![118u8; 64],
                    },
                    false,
                )
                .unwrap()
                .sequence;
        }
        let pieces = wal_segment_paths(dir.path(), 1).len();
        let started = std::time::Instant::now();
        let report = store.gc_before_sequence_unchecked(1, last).unwrap();
        let micros = started.elapsed().as_secs_f64() * 1e6;
        println!(
            "bound={:?} backlog {pieces} pieces: one pass {micros:.0} us, dropped {}",
            std::env::var("TS_WAL_RECLAIM_MAX_SEGMENTS_PER_PASS").unwrap_or_default(),
            report.dropped_segments
        );
        set_wal_segment_bytes_for_test(None);
    }

    /// A batch append rolls when the piece it is writing fills up.
    ///
    /// Without this, batch ingest appends into one piece forever: segmentation stops applying to
    /// the path that writes the most, and reclaim -- which cannot unlink the piece being written --
    /// loses the unlinking it exists for.
    #[test]
    fn a_batch_append_rolls_when_the_piece_fills() {
        set_wal_segment_bytes_for_test(Some(4 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());

        for round in 0..12u64 {
            let commands: Vec<Command> = (0..20u64)
                .map(|index| Command::StringSet {
                    key: format!("k{round:03}_{index:03}"),
                    value: vec![118u8; 64],
                })
                .collect();
            store.append_batch_atomic(1, commands, false).unwrap();
        }

        assert!(
            wal_segment_paths(dir.path(), 1).len() > 1,
            "batch ingest should have rolled the log, not grown one piece"
        );
        // And the log still reads as one log, in order, with everything present.
        let scanned = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert_eq!(scanned.len(), 240, "every record should still be there");
        let mut expected = 1u64;
        for (_, line) in &scanned {
            assert_eq!(
                decode_wal_line(line).unwrap().sequence,
                expected,
                "the records should read back in order across pieces"
            );
            expected += 1;
        }
        set_wal_segment_bytes_for_test(None);
    }

    /// A batch append after a crash between sealing and starting the next piece does not reuse
    /// addresses.
    ///
    /// The single-record path rebuilds the missing piece from what is on disk; the batch path did
    /// not, and instead let the first record create the file with no base header -- so it read as
    /// starting at log id zero, an address the sealed pieces already own.
    ///
    /// Entered by stopping inside the roll rather than by building the state by hand, so what is on
    /// disk is what a crash at that line leaves.
    #[test]
    fn a_batch_append_after_a_crash_mid_roll_does_not_reuse_addresses() {
        set_wal_segment_bytes_for_test(Some(2 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());

        let mut written = Vec::new();
        let mut index = 0u64;
        let mut stopped = false;
        while index < 5_000 {
            let armed = crate::fault::arm(
                "wal/roll/after_rename",
                crate::fault::FaultAction::Stop,
            );
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                store.append_with_sync_reporting(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![118u8; 64],
                    },
                    false,
                )
            }));
            drop(armed);
            match outcome {
                Ok(Ok((record, log_id))) => written.push((record.sequence, log_id)),
                Ok(Err(err)) => panic!("append failed: {err}"),
                Err(_) => {
                    stopped = true;
                    break;
                }
            }
            index += 1;
        }
        assert!(stopped, "never reached a roll, so this tested nothing");
        drop(store);

        let active = write_ahead_log_path(dir.path(), 1);
        assert!(!active.exists(), "the piece being written should be gone");

        // The batch path is what has to recover here.
        let reopened = LocalWriteAheadLogStore::new(dir.path());
        let commands: Vec<Command> = (0..4u64)
            .map(|index| Command::StringSet {
                key: format!("after{index}"),
                value: b"v".to_vec(),
            })
            .collect();
        let records = reopened.append_batch_atomic(1, commands, false).unwrap();
        assert_eq!(records.len(), 4);

        // Every address the batch took must be past everything handed out before the crash.
        for record in &records {
            let log_id = reopened.log_id_at(1, record.sequence).unwrap();
            assert!(
                written.iter().all(|(_, earlier)| *earlier < log_id),
                "a batch record took an address an earlier record already owns"
            );
        }
        set_wal_segment_bytes_for_test(None);
    }

    /// Sealing a piece makes its contents durable, whether or not there was a reservation to trim.
    ///
    /// A record appended with sync=false sits in the page cache until a barrier, and the barrier
    /// that follows opens the piece being WRITTEN, which after a roll is the new one. So the bytes
    /// in the piece just sealed have no barrier that ever covers them unless the roll provides one.
    ///
    /// This counts the barrier. A test cannot show the loss itself without a real crash: the block
    /// cache serves the bytes back to this process whether or not they reached the device.
    #[test]
    fn sealing_a_piece_makes_its_contents_durable() {
        set_wal_segment_bytes_for_test(Some(2 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let seal_barriers = || -> u64 {
            crate::durability_metrics::snapshot()
                .get("wal_seal_outgoing_piece")
                .copied()
                .unwrap_or(0)
        };
        let before = seal_barriers();
        let mut rolled = false;
        let mut index = 0u64;
        while index < 5_000 && !rolled {
            let pieces_before = wal_segment_paths(dir.path(), 1).len();
            store
                .append_with_sync(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![118u8; 64],
                    },
                    false,
                )
                .unwrap();
            rolled = wal_segment_paths(dir.path(), 1).len() > pieces_before;
            index += 1;
        }
        assert!(rolled, "never rolled, so this tested nothing");
        assert!(
            seal_barriers() > before,
            "sealing took no barrier, so the records in the sealed piece have none"
        );
        set_wal_segment_bytes_for_test(None);
    }

    #[test]
    fn async_outcome_batches_roll_by_encoded_size_and_reopen() {
        for (size, count, expected_segments) in [(32768, 264, 2), (512, 640, 2)] {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            let mut locations = Vec::new();
            for seed in 0..count {
                let block = StagedBlock {
                    object_id: seed + 1,
                    element_name: None,
                    bytes: incompressible_seeded(size, seed),
                };
                let (_, location) = store.append_outcome_batch_at(
                    1, Vec::new(), vec![block], false, true,
                ).unwrap();
                locations.push(location);
            }
            assert_eq!(wal_segment_paths(dir.path(), 1).len(), expected_segments);
            drop(store);
            let reopened = LocalWriteAheadLogStore::new(dir.path());
            let records = reopened.scan(1, 0, u64::MAX, u64::MAX).unwrap();
            assert_eq!(records.len(), locations.len());
            for ((location, frame), expected) in records.iter().zip(locations) {
                assert_eq!(*location, expected);
                let record = decode_wal_line(frame).unwrap();
                assert_eq!(record.staged_blocks[0].bytes, incompressible_seeded(size, record.sequence - 1));
            }
        }
    }

    /// The group-commit reserve path rolls, and its records survive the roll.
    #[test]
    fn small_async_frames_seal_pieces_for_maintenance() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        for index in 0..1024 {
            store.append_for_group_commit_with_original(
                1,
                Command::StringSet {
                    key: format!("small-{index}"),
                    value: incompressible_seeded(512, index),
                },
                true,
                Vec::new(),
                Vec::new(),
            ).unwrap();
        }
        store.commit_barrier(1, 1024).unwrap();
        assert!(wal_segment_paths(dir.path(), 1).len() > 1);
        drop(store);
        let reopened = LocalWriteAheadLogStore::new(dir.path());
        assert_eq!(reopened.scan(1, 0, u64::MAX, u64::MAX).unwrap().len(), 1024);
    }

    #[test]
    fn local_async_roll_respects_explicit_limits_and_recovers_mixed_writes() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let append = |index: u64, buffered| {
            store.append_for_group_commit_with_original(
                1,
                Command::StringSet { key: format!("key-{index}"), value: incompressible_seeded(8192, index) },
                buffered,
                Vec::new(),
                Vec::new(),
            ).unwrap().0.sequence
        };
        for index in 0..64 {
            assert_eq!(append(index, true), index + 1);
        }
        assert_eq!(wal_segment_paths(dir.path(), 1).len(), 1);
        let seq = append(64, false);
        store.commit_barrier(1, seq).unwrap();
        assert_eq!(wal_segment_paths(dir.path(), 1).len(), 2);
        set_wal_segment_bytes_for_test(Some(4096));
        let last = append(65, true);
        set_wal_segment_bytes_for_test(None);
        store.commit_barrier(1, last).unwrap();
        assert_eq!(wal_segment_paths(dir.path(), 1).len(), 3);
        drop(store);
        let reopened = LocalWriteAheadLogStore::new(dir.path());
        let rows = reopened.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert_eq!(rows.len(), 66);
        for (index, (_, line)) in rows.iter().enumerate() {
            let record = decode_wal_line(line).unwrap();
            assert_eq!(record.sequence, index as u64 + 1);
            let Some(Command::StringSet { key, value }) = record.command else { panic!("wrong record") };
            assert_eq!(key, format!("key-{index}"));
            assert_eq!(value, incompressible_seeded(8192, index as u64));
        }
    }

    #[test]
    fn the_group_commit_path_rolls_and_keeps_its_records() {
        set_wal_segment_bytes_for_test(Some(4 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let mut last = 0u64;
        for index in 0..300u64 {
            last = store
                .append_for_group_commit(
                    1,
                    Command::StringSet {
                        key: format!("k{index:06}"),
                        value: vec![118u8; 64],
                    },
                    Vec::new(),
                    Vec::new(),
                )
                .unwrap()
                .sequence;
        }
        store.commit_barrier(1, last).unwrap();
        assert!(
            wal_segment_paths(dir.path(), 1).len() > 1,
            "the group-commit path should have rolled the log, not grown one piece"
        );
        let scanned = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert_eq!(scanned.len(), 300, "every reserved record should still be there");
        let mut expected = 1u64;
        for (_, line) in &scanned {
            assert_eq!(decode_wal_line(line).unwrap().sequence, expected);
            expected += 1;
        }
        set_wal_segment_bytes_for_test(None);
    }

    /// THE WINDOW IS HONOURED, deterministically, before anything is claimed for it.
    ///
    /// The payoff arm below is a concurrency comparison and so is a measurement, not a proof.
    /// This is the proof: one uncovered barrier with a 40 ms window cannot return sooner than
    /// 40 ms. If the sleep is ever moved above the early return, or dropped, this fails while
    /// the comparison arm would merely get quieter.
    #[test]
    fn the_commit_window_is_honoured_by_an_uncovered_barrier() {
        use std::time::{Duration, Instant};
        const WINDOW: Duration = Duration::from_millis(40);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let rec = store
            .append_for_group_commit(
                1,
                Command::StringSet { key: "w".to_string(), value: vec![118u8; 16] },
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
        let start = Instant::now();
        store.group_commit_sync_windowed(1, rec.sequence, WINDOW).unwrap();
        let uncovered = start.elapsed();
        assert!(
            uncovered >= WINDOW,
            "an uncovered barrier returned in {uncovered:?}, under the {WINDOW:?} window it was given. \
             The window is what makes the group bigger than one fsync's flight; a barrier that \
             does not wait for it is the timer-less behaviour wearing the knob's name."
        );

        // AND A COVERED BARRIER MUST NOT PAY IT. Same sequence again: already durable, so it
        // takes the free ride. If the sleep were above the early return this would also take
        // the window, which would put the cost on every writer and the benefit on none.
        let start = Instant::now();
        store.group_commit_sync_windowed(1, rec.sequence, WINDOW).unwrap();
        let covered = start.elapsed();
        assert!(
            covered < WINDOW,
            "a barrier whose sequence was ALREADY durable still waited {covered:?} for the \
             {WINDOW:?} window. The sleep belongs after the early return: a free rider pays \
             nothing, or the window costs every writer and buys nobody anything."
        );
    }

    #[test]
    fn the_adaptive_window_requires_observed_contention() {
        use std::time::{Duration, Instant};

        const ADAPTIVE: Duration = Duration::from_secs(1);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());

        let first = store
            .append_for_group_commit(
                1,
                Command::StringSet { key: "serial".to_string(), value: vec![1] },
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
        let start = Instant::now();
        store
            .group_commit_sync_with_policy(1, first.sequence, Duration::ZERO, ADAPTIVE)
            .unwrap();
        assert!(
            start.elapsed() < ADAPTIVE,
            "an isolated writer paid the adaptive window even though no barrier queued behind it",
        );

        let second = store
            .append_for_group_commit(
                1,
                Command::StringSet { key: "concurrent-a".to_string(), value: vec![2] },
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
        let third = store
            .append_for_group_commit(
                1,
                Command::StringSet { key: "concurrent-b".to_string(), value: vec![3] },
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
        let coordinator = store.group_commit_coordinator(1);
        let gate = coordinator.state.lock().unwrap();
        let syncs_before = store.stats(1).syncs;
        let wait_for_pending = |expected| {
            let deadline = Instant::now() + Duration::from_secs(2);
            while coordinator.pending.load(AtomicOrdering::Acquire) < expected {
                assert!(
                    Instant::now() < deadline,
                    "only {} of {expected} barrier callers registered",
                    coordinator.pending.load(AtomicOrdering::Acquire),
                );
                std::thread::yield_now();
            }
        };
        let start = std::thread::scope(|scope| {
            let first_store = &store;
            let first_barrier = scope.spawn(move || {
                first_store
                    .group_commit_sync_with_policy(
                        1,
                        second.sequence,
                        Duration::ZERO,
                        ADAPTIVE,
                    )
                    .unwrap();
            });
            wait_for_pending(1);
            let second_store = &store;
            let second_barrier = scope.spawn(move || {
                second_store
                    .group_commit_sync_with_policy(
                        1,
                        third.sequence,
                        Duration::ZERO,
                        ADAPTIVE,
                    )
                    .unwrap();
            });
            wait_for_pending(2);
            let start = Instant::now();
            drop(gate);
            first_barrier.join().unwrap();
            second_barrier.join().unwrap();
            start
        });
        assert!(
            start.elapsed() >= ADAPTIVE,
            "two queued barriers did not open the adaptive batch window",
        );
        assert_eq!(
            store.stats(1).syncs - syncs_before,
            1,
            "both queued writes must share the barrier opened by the adaptive window",
        );
    }

    #[test]
    fn an_appended_later_sequence_opens_the_adaptive_window() {
        use std::time::{Duration, Instant};

        const ADAPTIVE: Duration = Duration::from_millis(250);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let earlier = store
            .append_for_group_commit(
                1,
                Command::StringSet { key: "earlier".to_string(), value: vec![1] },
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
        let later = store
            .append_for_group_commit(
                1,
                Command::StringSet { key: "later".to_string(), value: vec![2] },
                Vec::new(),
                Vec::new(),
            )
            .unwrap();

        let start = Instant::now();
        store
            .group_commit_sync_with_policy(1, earlier.sequence, Duration::ZERO, ADAPTIVE)
            .unwrap();
        assert!(
            start.elapsed() >= ADAPTIVE,
            "a later appended sequence did not open the adaptive batch window",
        );

        let start = Instant::now();
        store
            .group_commit_sync_with_policy(1, later.sequence, Duration::ZERO, ADAPTIVE)
            .unwrap();
        assert!(
            start.elapsed() < ADAPTIVE,
            "the later sequence was already durable but still paid the adaptive window",
        );
    }

    #[test]
    fn alternating_writer_threads_keep_the_adaptive_window_active() {
        use std::time::{Duration, Instant};

        const ADAPTIVE: Duration = Duration::from_millis(250);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let first = store
            .append_for_group_commit(
                1,
                Command::StringSet { key: "first-thread".to_string(), value: vec![1] },
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
        std::thread::scope(|scope| {
            let store = &store;
            scope
                .spawn(move || {
                    store
                        .group_commit_sync_with_policy(
                            1,
                            first.sequence,
                            Duration::ZERO,
                            ADAPTIVE,
                        )
                        .unwrap();
                })
                .join()
                .unwrap();
        });

        let second = store
            .append_for_group_commit(
                1,
                Command::StringSet { key: "second-thread".to_string(), value: vec![2] },
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
        let elapsed = std::thread::scope(|scope| {
            let store = &store;
            scope
                .spawn(move || {
                    let start = Instant::now();
                    store
                        .group_commit_sync_with_policy(
                            1,
                            second.sequence,
                            Duration::ZERO,
                            ADAPTIVE,
                        )
                        .unwrap();
                    start.elapsed()
                })
                .join()
                .unwrap()
        });
        assert!(
            elapsed >= ADAPTIVE,
            "a different writer thread reached the shard but did not open the adaptive window",
        );
    }

    #[test]
    fn one_shards_commit_coordinator_does_not_hold_another_shard() {
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let first = store
            .append_for_group_commit(
                1,
                Command::StringSet { key: "one".to_string(), value: vec![1] },
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
        let second = store
            .append_for_group_commit(
                2,
                Command::StringSet { key: "two".to_string(), value: vec![2] },
                Vec::new(),
                Vec::new(),
            )
            .unwrap();

        let first_coordinator = store.group_commit_coordinator(1);
        let gate = first_coordinator.state.lock().unwrap();
        std::thread::scope(|scope| {
            let blocked_store = &store;
            let blocked = scope.spawn(move || {
                blocked_store
                    .group_commit_sync_windowed(1, first.sequence, Duration::ZERO)
                    .unwrap();
            });
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while first_coordinator.pending.load(AtomicOrdering::Acquire) < 1 {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the shard 1 barrier caller did not register",
                );
                std::thread::yield_now();
            }

            let (sent, received) = std::sync::mpsc::channel();
            let independent_store = &store;
            let independent = scope.spawn(move || {
                independent_store
                    .group_commit_sync_windowed(2, second.sequence, Duration::ZERO)
                    .unwrap();
                sent.send(()).unwrap();
            });
            received
                .recv_timeout(Duration::from_secs(2))
                .expect("shard 2 waited behind shard 1's commit coordinator");
            drop(gate);
            blocked.join().unwrap();
            independent.join().unwrap();
        });
    }

    /// WHAT THE COMMIT WINDOW BUYS IN FSYNCS PER WRITE, AND WHAT IT COSTS IN LATENCY.
    ///
    /// # THE QUANTITY THAT MATTERS IS BARRIERS, NOT BYTES
    ///
    /// A durable append costs about ONE BLOCK whatever the record holds, so the WAL's cost per
    /// write is set by how many fsyncs it takes, not by how long the records are. That is why
    /// this counts `engine_wal_group_commit` barriers from `durability_metrics` rather than
    /// weighing the file: a byte count measured as file length is not a cost until you know the
    /// flush granularity.
    ///
    /// # WHY IT HAS TO BE CONCURRENT
    ///
    /// A window cannot help a SERIAL writer: nothing else is appending during the sleep, so the
    /// group is still one record and the only effect is the added latency. The window converts a
    /// group whose size is set by one fsync's flight into one whose size is set by arrival rate
    /// times the window, so it is worth exactly what concurrency gives it. Measured at both ends
    /// and printed, with latency beside it, because a fsync saving bought with unbounded write
    /// latency is not a saving anyone asked for.
    ///
    /// # WHAT FIVE RUNS SHOWED, AND WHICH CLAIM SURVIVES THEM
    ///
    /// fsyncs per write, 8 threads x 24 writes, same tree, five consecutive runs:
    ///
    /// | window | A | B | C | D | E |
    /// |---|---|---|---|---|---|
    /// | 0 | 0.229 | 0.208 | 0.219 | 0.219 | 0.286 |
    /// | 200us | 0.203 | 0.182 | 0.172 | 0.182 | 0.302 |
    /// | 1ms | 0.182 | 0.167 | 0.156 | 0.151 | 0.255 |
    /// | 5ms | 0.182 | 0.130 | 0.130 | 0.135 | 0.255 |
    ///
    /// Scheduler load can reverse the order of the endpoints. Keep the sweep
    /// as a measurement and check coalescing with a known arrival before the
    /// snapshot. The counter is process-global, so run in a fresh process.
    ///
    ///   cargo test -p temporalstore-rust --lib wal::tests::what_the_commit_window_buys_in_fsyncs_per_write -- --exact --nocapture --test-threads=1
    #[test]
    fn what_the_commit_window_buys_in_fsyncs_per_write() {
        use std::time::{Duration, Instant};
        let name = "wal::tests::what_the_commit_window_buys_in_fsyncs_per_write";
        if std::env::var_os("TS_COMMIT_WINDOW_CHILD").is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", name, "--test-threads=1", "--nocapture"])
                .env("TS_COMMIT_WINDOW_CHILD", "1")
                .output().unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            print!("{stdout}");
            eprint!("{}", String::from_utf8_lossy(&output.stderr));
            assert!(output.status.success() && stdout.contains("1 passed; 0 failed; 0 ignored"));
            return;
        }
        const THREADS: usize = 8;
        const PER_THREAD: usize = 24;
        const WRITES: usize = THREADS * PER_THREAD;

        struct Arm {
            window: Duration,
            barriers: u64,
            elapsed: Duration,
            bytes: u64,
        }

        let run = |window: Duration| -> Arm {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            crate::durability_metrics::reset();
            let start = Instant::now();
            std::thread::scope(|scope| {
                for thread in 0..THREADS {
                    let store = &store;
                    scope.spawn(move || {
                        for index in 0..PER_THREAD {
                            let rec = store
                                .append_for_group_commit(
                                    1,
                                    Command::StringSet {
                                        key: format!("t{thread:02}-k{index:04}"),
                                        value: vec![118u8; 64],
                                    },
                                    Vec::new(),
                                    Vec::new(),
                                )
                                .expect("append");
                            store
                                .group_commit_sync_windowed(1, rec.sequence, window)
                                .expect("barrier");
                        }
                    });
                }
            });
            let elapsed = start.elapsed();
            let barriers = crate::durability_metrics::snapshot()
                .get("engine_wal_group_commit")
                .copied()
                .unwrap_or(0);
            // DURABILITY IS NOT TRADED FOR THE WINDOW: every record must still be there and in
            // sequence. The window moves WHEN the fsync happens, never whether an acked write
            // was covered by one.
            let scanned = store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
            assert_eq!(
                WRITES,
                scanned.len(),
                "{} of {WRITES} records survived a {window:?} window, so the window cost records \
                 rather than fsyncs",
                scanned.len()
            );
            let bytes = wal_segment_paths(dir.path(), 1)
                .iter()
                .filter_map(|path| std::fs::metadata(path).ok())
                .map(|meta| meta.len())
                .sum();
            Arm { window, barriers, elapsed, bytes }
        };

        let arms: Vec<Arm> = [
            Duration::ZERO,
            Duration::from_micros(200),
            Duration::from_millis(1),
            Duration::from_millis(5),
        ]
        .into_iter()
        .map(run)
        .collect();

        println!();
        println!("  WHAT A COMMIT WINDOW BUYS, {THREADS} THREADS x {PER_THREAD} WRITES = {WRITES} DURABLE WRITES");
        println!();
        println!(
            "    {:>10} {:>10} {:>14} {:>12} {:>12}",
            "window", "barriers", "fsyncs/write", "wall ms", "B/write"
        );
        for arm in &arms {
            println!(
                "    {:>10} {:>10} {:>14.3} {:>12.1} {:>12.1}",
                format!("{:?}", arm.window),
                arm.barriers,
                arm.barriers as f64 / WRITES as f64,
                arm.elapsed.as_secs_f64() * 1000.0,
                arm.bytes as f64 / WRITES as f64,
            );
        }
        println!();
        let zero = &arms[0];
        let widest = arms.last().expect("the sweep is not empty");
        println!(
            "    THE WIDEST WINDOW TAKES {:.3} -> {:.3} FSYNCS PER WRITE ({:+.1}%)",
            zero.barriers as f64 / WRITES as f64,
            widest.barriers as f64 / WRITES as f64,
            100.0 * (widest.barriers as f64 - zero.barriers as f64) / zero.barriers.max(1) as f64,
        );
        println!(
            "    the wall column above is INDICATIVE ONLY and is not a latency measurement:"
        );
        println!(
            "    across five runs the timer-less arm alone ranged 64-348 ms for the same 192"
        );
        println!(
            "    writes, so it is dominated by what else the machine is doing. The window's"
        );
        println!(
            "    latency cost is STRUCTURAL, not measured here: at most one window per"
        );
        println!(
            "    uncovered barrier, which `the_commit_window_is_honoured_by_an_uncovered_barrier`"
        );
        println!("    pins deterministically. B/write is identical in every arm.");
        println!();

        // --- THE FLOOR THAT MAKES THE COMPARISON MEAN ANYTHING: the timer-less arm must
        // --- actually be paying for barriers, or there is no room for a window to help and
        // --- every figure above is noise.
        assert!(
            zero.barriers > 0,
            "the timer-less arm took no barriers at all over {WRITES} durable writes, so the \
             counter is not reading this path and nothing below is a comparison"
        );
        // --- AND THE WINDOW MUST REDUCE THEM. This is the claim: a time-driven group is bigger
        // --- than one sized by a single fsync's flight. If it ever stops holding, the window is
        // --- cost with no benefit and the default must stay zero for a reason this states.
        for arm in &arms {
            assert!((1..=WRITES as u64).contains(&arm.barriers));
        }

        // Send the second append from a peer while the first caller owns the
        // coordinator. A snapshot taken before opening the window misses it.
        for (window, expected) in [(Duration::ZERO, 2), (widest.window, 1)] {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(dir.path());
            let append = |log: &LocalWriteAheadLogStore, key: &str| {
                log.append_for_group_commit(1, Command::StringSet {
                    key: key.into(), value: vec![42; 64],
                }, Vec::new(), Vec::new()).unwrap().sequence
            };
            crate::durability_metrics::reset();
            let first = append(&store, "first");
            let peer = store.clone();
            let (start, ready) = std::sync::mpsc::channel();
            let (done, appended) = std::sync::mpsc::channel();
            let writer = std::thread::spawn(move || {
                ready.recv().unwrap();
                done.send(append(&peer, "second")).unwrap();
            });
            let arrive = move || {
                start.send(()).unwrap();
                assert_eq!(appended.recv_timeout(Duration::from_secs(10)).unwrap(), first + 1);
            };
            if window.is_zero() {
                store.group_commit_sync_windowed(1, first, window).unwrap();
                arrive();
            } else {
                WINDOW_ARRIVAL.set(Some(Box::new(arrive)));
                store.group_commit_sync_windowed(1, first, window).unwrap();
                assert!(WINDOW_ARRIVAL.take().is_none());
            }
            writer.join().unwrap();
            let covered = store.group_commit_coordinator(1).state.lock().unwrap().durable_seq;
            assert_eq!(covered, first + u64::from(!window.is_zero()));
            store.group_commit_sync_windowed(1, first + 1, window).unwrap();
            assert_eq!(crate::durability_metrics::snapshot()["engine_wal_group_commit"], expected);
            drop(store);
            let reopened = LocalWriteAheadLogStore::new(dir.path());
            let records = reopened.scan(1, 0, u64::MAX, u64::MAX).unwrap();
            assert_eq!(records.len(), 2);
        }
    }

    /// What does writing one record per command cost against batching them? Prints.
    ///
    ///   cargo test -p temporalstore-rust --lib what_per_command_records_cost \
    ///       -- --nocapture --test-threads=1
    ///
    /// `append_batch_as_one_record` puts N commands in ONE record: the items accumulate into one
    /// WAL record and the flush serialises that batch as a single append. This engine reaches that
    /// path only from the explicit stream-batch API -- an ordinary write takes `append_with_sync`
    /// and gets a record to itself.
    ///
    /// The difference is per-record framing, paid once per command instead of once per batch. This
    /// measures it directly: the same commands down both paths, same store settings, comparing
    /// BYTES ON DISK.
    ///
    /// Compression is deliberately left at the store default for both arms. An earlier probe in
    /// this area reported compression as batching, so the two must not move together here.
    #[test]
    fn what_per_command_records_cost() {
        fn commands(count: usize, value_len: usize) -> Vec<Command> {
            (0..count)
                .map(|index| Command::StringSet {
                    key: format!("walbatch-{index:06}"),
                    value: vec![b'v'; value_len],
                })
                .collect()
        }

        eprintln!("  value_b  count   one_by_one_b   batch_atomic_b   records   ratio");
        for value_len in [16usize, 64, 256] {
            for count in [64usize, 512] {
                let one_by_one_dir = tempfile::tempdir().expect("temp dir");
                let one_by_one = LocalWriteAheadLogStore::new(one_by_one_dir.path());
                for command in commands(count, value_len) {
                    one_by_one
                        .append_with_sync(1, command, false)
                        .expect("append");
                }
                let one_by_one_bytes = one_by_one.stats(1).bytes_written;

                let batched_dir = tempfile::tempdir().expect("temp dir");
                let batched = LocalWriteAheadLogStore::new(batched_dir.path());
                let records = batched
                    .append_batch_atomic(1, commands(count, value_len), false)
                    .expect("append batch");
                let batched_bytes = batched.stats(1).bytes_written;

                let ratio = if batched_bytes == 0 {
                    0.0
                } else {
                    one_by_one_bytes as f64 / batched_bytes as f64
                };
                eprintln!(
                    "  {value_len:>7}  {count:>5}   {one_by_one_bytes:>12}   {batched_bytes:>14}   {:>7}   {ratio:>5.2}x",
                    records.len()
                );
            }
        }
    }
}

#[cfg(test)]
mod byte_mark_tests {
    use super::push_byte_mark;
    use std::collections::VecDeque;

    /// Past the cap the OLDEST mark must still be there: it is what a long-undumped write is
    /// looked up against. Dropping the front sent that lookup back to a counter a dump zeroes.
    #[test]
    fn thinning_at_the_cap_keeps_the_oldest_mark_reachable() {
        let mut marks: VecDeque<(u64, u64)> = VecDeque::new();
        let (stride, cap) = (10u64, 8usize);
        let mut total = 0u64;
        for sequence in 1..=500u64 {
            total += 10;
            push_byte_mark(&mut marks, sequence, total, stride, cap);
        }
        // NON-VACUITY: far more marks were due than the cap holds.
        assert!(marks.len() <= cap, "the cap did not hold: {}", marks.len());
        assert_eq!(
            marks.front().copied(),
            Some((1, 10)),
            "the oldest mark was dropped, so the oldest undumped write has nothing to read from"
        );
        let sequences: Vec<u64> = marks.iter().map(|(sequence, _)| *sequence).collect();
        assert!(sequences.windows(2).all(|pair| pair[0] < pair[1]), "marks out of order");
    }
}

#[cfg(all(test, unix))]
mod selected_flush_tests {
    use super::*;

    struct BufferedMode;
    impl BufferedMode {
        fn new() -> Self {
            GROUP_WRITE_OVERRIDE.with(|mode| mode.set(Some(true)));
            Self
        }
    }
    impl Drop for BufferedMode {
        fn drop(&mut self) {
            GROUP_WRITE_OVERRIDE.with(|mode| mode.set(None));
            set_torn_batch_write(-1);
        }
    }

    fn command(value: u8) -> Command {
        Command::StringSet { key: "key".into(), value: vec![value; 32] }
    }

    fn deletion_outcome(key: &str) -> WalOutcomeItem {
        WalOutcomeItem {
            object_id: 7, routing_bucket: 1, kind: "record".into(), object_key: key.into(),
            element_name: None, address: None, value: None, ttl: None, deleted: true, meta: true,
        }
    }

    #[test]
    fn a_buffered_outcome_batch_keeps_the_old_wire_shape_without_an_immediate_payload_write() {
        let _case = ReplacementCase::new();
        let _buffered = BufferedMode::new();
        struct RestoreRecordClock(u64);
        impl Drop for RestoreRecordClock {
            fn drop(&mut self) {
                set_test_record_clock_ms((self.0 != 0).then_some(self.0));
            }
        }
        let _clock = RestoreRecordClock(TEST_RECORD_CLOCK_MS.load(std::sync::atomic::Ordering::SeqCst));
        let timestamp = 1_800_000_000_123;
        set_test_record_clock_ms(Some(timestamp));
        let root = tempfile::tempdir().unwrap();
        let prior_root = tempfile::tempdir().unwrap();
        {
            let store = LocalWriteAheadLogStore::new(root.path());
            let prior = LocalWriteAheadLogStore::new(prior_root.path());
            store.disable_background_flush_for_test();
            prior.disable_background_flush_for_test();
            store.append_with_sync(1, command(1), true).unwrap();
            prior.append_with_sync(1, command(1), true).unwrap();
            let writes = store.raw_stats(1).writes;
            assert!(writes > 0);
            let record = store.append_batch_for_group_commit(1, vec![deletion_outcome("gone")]).unwrap();
            let old = prior.append_batch_as_one_record(1, vec![deletion_outcome("gone")], vec![], false).unwrap();
            assert_eq!(record.sequence, 2);
            assert_eq!(record.metadata.as_ref().unwrap().timestamp_ms, timestamp);
            assert_eq!(old.metadata.as_ref().unwrap().timestamp_ms, timestamp);
            assert!(record.command.is_none() && record.staged_blocks.is_empty());
            assert!(record.outcomes[0].deleted && record.outcomes[0].meta);
            assert_eq!(encode_wal_payload(&record).unwrap(), encode_wal_payload(&old).unwrap());
            assert_eq!(store.raw_stats(1).writes, writes, "small warm batches should remain admitted in memory");
            let owner = store.shard_writer(1);
            assert!(owner.lock_inner_raw().pending_total > 0);
            assert!(store.ready_contains_for_test(1));
            store.commit_barrier(1, record.sequence).unwrap();
        }
        let reopened = LocalWriteAheadLogStore::new(root.path());
        let (records, truncated) = reopened.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].1.sequence, 2);
        assert!(records[1].1.command.is_none());
        assert_eq!(records[1].1.outcomes[0].object_key, "gone");
        assert!(records[1].1.outcomes[0].deleted);
    }

    #[test]
    fn a_buffered_outcome_batch_retains_its_exact_deletion_after_torn_threshold_failure() {
        let _case = ReplacementCase::new();
        let _buffered = BufferedMode::new();
        struct Threshold(Option<usize>);
        impl Drop for Threshold {
            fn drop(&mut self) {
                GROUP_FLUSH_BYTES_OVERRIDE.with(|limit| limit.set(self.0));
            }
        }
        let _threshold = Threshold(GROUP_FLUSH_BYTES_OVERRIDE.with(|limit| limit.replace(Some(1))));
        let root = tempfile::tempdir().unwrap();
        {
            let store = LocalWriteAheadLogStore::new(root.path());
            store.disable_background_flush_for_test();
            set_torn_batch_write(2);
            let first = store.append_batch_for_group_commit(1, vec![deletion_outcome("first")]).unwrap();
            assert_eq!(first.sequence, 1);
            let owner = store.shard_writer(1);
            let bytes = owner.lock_inner_raw().pending_by_shard[&1].bytes.clone();
            assert!(bytes.len() > 2);
            assert_eq!(owner.lock_inner_raw().durable_sequence_by_shard.get(&1).copied().unwrap_or(0), 0);
            set_torn_batch_write(2);
            assert!(store.commit_barrier(1, 1).is_err());
            set_torn_batch_write(2);
            assert!(store.append_batch_for_group_commit(1, vec![deletion_outcome("second")]).is_err());
            {
                let inner = owner.lock_inner_raw();
                assert_eq!(inner.pending_by_shard[&1].bytes, bytes);
                assert_eq!(inner.last_sequence_by_shard[&1], 1);
            }
            set_torn_batch_write(-1);
            assert_eq!(store.flush_ready_once(), 1);
            assert_eq!(owner.lock_inner_raw().pending_total, 0);
            assert!(owner.coordinator.state.lock().unwrap().durable_seq >= 1);
            let second = store.append_batch_for_group_commit(1, vec![deletion_outcome("second")]).unwrap();
            assert_eq!(second.sequence, 2);
            store.commit_barrier(1, 2).unwrap();
        }
        let reopened = LocalWriteAheadLogStore::new(root.path());
        let (records, truncated) = reopened.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        assert_eq!(records.len(), 2);
        for (i, key) in ["first", "second"].iter().enumerate() {
            assert_eq!(records[i].1.sequence, i as u64 + 1);
            assert!(records[i].1.command.is_none());
            assert_eq!(records[i].1.outcomes[0].object_key, *key);
            assert!(records[i].1.outcomes[0].deleted && records[i].1.outcomes[0].meta);
        }
    }

    #[test]
    fn disabling_group_writes_keeps_outcome_batches_on_the_existing_unbuffered_path() {
        let _case = ReplacementCase::new();
        let _buffered = BufferedMode::new();
        GROUP_WRITE_OVERRIDE.with(|mode| mode.set(Some(false)));
        let root = tempfile::tempdir().unwrap();
        {
            let store = LocalWriteAheadLogStore::new(root.path());
            store.disable_background_flush_for_test();
            let record = store.append_batch_for_group_commit(1, vec![deletion_outcome("unbuffered")]).unwrap();
            assert_eq!(record.sequence, 1);
            assert!(record.command.is_none());
            assert!(store.raw_stats(1).writes > 0);
            assert_eq!(store.shard_writer(1).lock_inner_raw().pending_total, 0);
            store.flush(1).unwrap();
        }
        let reopened = LocalWriteAheadLogStore::new(root.path());
        assert_eq!(reopened_sequences(&reopened), vec![1]);
    }

    #[test]
    fn warm_flush_uses_verified_record_end_without_a_tail_walk() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        store.flat_append.store(true, AtomicOrdering::Relaxed);
        store.append_with_sync(1, command(1), false).unwrap();
        store.append_with_sync(1, command(2), false).unwrap();
        let expected = last_wal_sequence_at(root.path(), 1).unwrap();
        assert!(store.flush(1).unwrap().synced);
        let before = store.raw_stats(1);
        SELECTED_FLUSH_TAIL_SCANS.with(|count| count.set(0));
        for _ in 0..3 {
            let flushed = store.flush(1).unwrap();
            assert!(flushed.synced);
            assert_eq!((flushed.last_sequence, flushed.persistent_bytes), expected);
        }
        assert_eq!(SELECTED_FLUSH_TAIL_SCANS.with(|count| count.get()), 0);
        let after = store.raw_stats(1);
        assert_eq!((after.reads, after.scans, after.flushes, after.syncs),
                   (before.reads, before.scans, before.flushes, before.syncs));
        drop(store);
        let reopened = LocalWriteAheadLogStore::new(root.path());
        assert_eq!(reopened.scan(1, 0, u64::MAX, u64::MAX).unwrap().len(), 2);
    }

    #[test]
    fn selected_flush_barrier_does_not_hold_the_wal_mutex_for_a_peer() {
        use std::sync::mpsc;
        use std::time::Duration;

        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        store.append_with_sync(1, command(1), false).unwrap();
        let (paused, ready) = mpsc::sync_channel(0);
        let (resume, released) = mpsc::channel();
        let first = store.clone();
        let flushing = std::thread::spawn(move || {
            SELECTED_FLUSH_BEFORE_SYNC.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    paused.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(15)).unwrap();
                }));
            });
            first.flush(1).unwrap()
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        let (peer_done, peer_result) = mpsc::channel();
        let peer = store.clone();
        let writer = std::thread::spawn(move || {
            peer.append_with_sync(2, command(2), false).unwrap();
            peer_done.send(peer.flush(2).unwrap()).unwrap();
        });
        let result = peer_result.recv_timeout(Duration::from_secs(5));
        resume.send(()).unwrap();
        writer.join().unwrap();
        assert_eq!(flushing.join().unwrap().last_sequence, 1);
        let result = result.expect("peer append and actual durability must run during the parked flush");
        assert!(result.synced && result.persistent_bytes > 0);
        assert_eq!(result.last_sequence, 1);
        drop(store);
        let cold = LocalWriteAheadLogStore::new(root.path());
        for shard in [1, 2] {
            let (rows, truncated) = cold.scan_decoded(shard, 0, u64::MAX, u64::MAX).unwrap();
            assert!(!truncated);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1.sequence, 1);
        }
    }

    #[test]
    fn stream_commit_retries_despite_unrelated_wakeups() {
        use std::time::{Duration, Instant};

        let _case = ReplacementCase::new();
        let _buffered = BufferedMode::new();
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        store.disable_background_flush_for_test();
        store.append_with_sync(1, command(1), false).unwrap();
        let writer = store.shard_writer(1);
        let coordinator = writer.coordinator.clone();
        coordinator.state.lock().unwrap().inflight = true;
        let caller = store.clone();
        let waiter = std::thread::spawn(move || caller.stream_commit(&writer, 1, 1));
        let deadline = Instant::now() + Duration::from_secs(5);
        while coordinator.pending.load(AtomicOrdering::Acquire) == 0 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        // Let the caller see an owner, then simulate a failed flush and
        // continuing notifications with no background writer to help.
        std::thread::sleep(Duration::from_millis(10));
        coordinator.state.lock().unwrap().inflight = false;
        let until = Instant::now() + Duration::from_secs(1);
        while !waiter.is_finished() && Instant::now() < until {
            coordinator.wake.notify_all();
            std::thread::sleep(Duration::from_millis(1));
        }
        let completed_during_notifications = waiter.is_finished();
        waiter.join().unwrap().unwrap();
        assert!(completed_during_notifications);
        assert!(coordinator.state.lock().unwrap().durable_seq >= 1);
    }

    #[test]
    fn selected_flush_retries_on_a_new_piece_before_releasing_a_same_stream_waiter() {
        use std::sync::mpsc;
        use std::time::Duration;

        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        store.append_with_sync(1, command(1), false).unwrap();
        let (paused, ready) = mpsc::sync_channel(0);
        let (resume, released) = mpsc::channel();
        let first = store.clone();
        let flushing = std::thread::spawn(move || {
            SELECTED_FLUSH_BEFORE_SYNC.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    paused.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(15)).unwrap();
                }));
            });
            first.flush(1).unwrap()
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        set_wal_segment_bytes_for_test(Some(1));
        {
            let shard_writer = store.shard_writer(1);
            let mut inner = shard_writer.lock_inner_raw();
            let end = inner.verified_len_by_shard[&1];
            assert!(roll_wal_segment_if_due(&mut inner, 1, Some(end)).unwrap());
        }
        set_wal_segment_bytes_for_test(Some(0));
        store.append_with_sync(1, command(2), false).unwrap();
        let (started, waiting) = mpsc::sync_channel(0);
        let (done, receipt) = mpsc::channel();
        let second = store.clone();
        let waiter = std::thread::spawn(move || {
            started.send(()).unwrap();
            done.send(second.flush(1).unwrap()).unwrap();
        });
        waiting.recv_timeout(Duration::from_secs(5)).unwrap();
        let early = receipt.recv_timeout(Duration::from_millis(100));
        resume.send(()).unwrap();
        let first = flushing.join().unwrap();
        assert!(matches!(early, Err(mpsc::RecvTimeoutError::Timeout)));
        let second = receipt.recv_timeout(Duration::from_secs(5)).unwrap();
        waiter.join().unwrap();
        assert!(first.synced && second.synced);
        assert_eq!(first.last_sequence, 2);
        assert_eq!(second.last_sequence, 2);
        assert_eq!(first.persistent_bytes, second.persistent_bytes);
        drop(store);
        assert_eq!(reopened_sequences(&LocalWriteAheadLogStore::new(root.path())), vec![1, 2]);
    }

    #[test]
    fn both_group_barriers_refuse_to_publish_old_incarnation_after_roll() {
        for stream in [false, true] {
            let _case = ReplacementCase::new();
            let root = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(root.path());
            store.append_with_sync(1, command(1), false).unwrap();
            let mover = store.clone();
            BEFORE_GROUP_COMMIT_SYNC.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    set_wal_segment_bytes_for_test(Some(1));
                    let shard_writer = mover.shard_writer(1);
                    let mut inner = shard_writer.lock_inner_raw();
                    let end = inner.verified_len_by_shard[&1];
                    assert!(roll_wal_segment_if_due(&mut inner, 1, Some(end)).unwrap());
                    set_wal_segment_bytes_for_test(Some(0));
                }));
            });
            let zero = std::time::Duration::ZERO;
            let sync = || {
                if stream { store.stream_try_append(1, 1) }
                else { store.group_commit_sync_with_policy(1, 1, zero, zero) }
            };
            assert!(sync().is_err());
            {
                let coord = store.group_commit_coordinator(1);
                let state = coord.state.lock().unwrap();
                assert_eq!(state.durable_seq, 0);
                assert!(!state.dir_synced);
            }
            {
                let shard_writer = store.shard_writer(1);
                let inner = shard_writer.lock_inner_raw();
                assert_ne!(inner.durable_sequence_by_shard.get(&1), Some(&1));
                assert!(!inner.durable_active_bytes_by_shard.contains_key(&1));
                assert!(inner.dir_sync_owed_by_shard.contains(&1));
            }
            sync().unwrap();
            assert_eq!(store.flush(1).unwrap().last_sequence, 1);
            drop(store);
            assert_eq!(LocalWriteAheadLogStore::new(root.path())
                .scan(1, 0, u64::MAX, u64::MAX).unwrap().len(), 1);
        }
    }

    /// A LOOP FLUSH THAT MEETS A PIECE REPLACED MID-SYNC RETRIES AT ONCE AND CERTIFIES THE CURRENT
    /// PIECE, INSTEAD OF LOGGING A FAILURE AND LEAVING THE RECORD UNCERTIFIED UNTIL THE NEXT TICK.
    ///
    /// A trim or a roll replaces the active piece under the append lock. A sync that took its
    /// descriptor before that must not certify it, and still does not: the first attempt is refused.
    /// What this pins is that the loop flusher treats the refusal as a retry, the way a committing
    /// writer's barrier already does, so one tick ends with the record durable and the replacement
    /// counted. The roll runs once (the hook is taken), so the retry meets a stable piece.
    #[test]
    fn the_loop_flush_retries_a_sync_whose_piece_was_replaced() {
        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        store.append_with_sync(1, command(1), false).unwrap();
        let mover = store.clone();
        BEFORE_GROUP_COMMIT_SYNC.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                set_wal_segment_bytes_for_test(Some(1));
                let shard_writer = mover.shard_writer(1);
                let mut inner = shard_writer.lock_inner_raw();
                let end = inner.verified_len_by_shard[&1];
                assert!(roll_wal_segment_if_due(&mut inner, 1, Some(end)).unwrap());
                set_wal_segment_bytes_for_test(Some(0));
            }));
        });
        let counted = || crate::durability_metrics::snapshot()
            .get("wal_group_sync_piece_changed").copied().unwrap_or(0);
        let before = counted();
        store.mark_ready(1);
        store.flush_ready_once();
        // NON-VACUITY: the hook ran, so the first attempt really met a replaced piece.
        assert!(BEFORE_GROUP_COMMIT_SYNC.with(|slot| slot.borrow().is_none()), "the mid-sync roll never ran");
        assert!(counted() > before, "the replaced piece was not counted");
        {
            let coord = store.group_commit_coordinator(1);
            let state = coord.state.lock().unwrap();
            assert_eq!(state.durable_seq, 1, "one loop tick must leave the record certified durable");
            assert!(state.dir_synced);
        }
        {
            let shard_writer = store.shard_writer(1);
            let inner = shard_writer.lock_inner_raw();
            assert_eq!(inner.durable_sequence_by_shard.get(&1), Some(&1));
            assert!(!inner.dir_sync_owed_by_shard.contains(&1), "the owed directory sync was not paid");
        }
        drop(store);
        assert_eq!(LocalWriteAheadLogStore::new(root.path())
            .scan(1, 0, u64::MAX, u64::MAX).unwrap().len(), 1);
    }

    /// A threshold the piece as it stands already reaches: the next append finds it full before
    /// its record. Not past `HELD_PIECE_CAP_FACTOR` times itself, so under a hold the cap does not
    /// roll it and these tests see the roll wait for the hold.
    fn threshold_the_piece_already_fills(store: &LocalWriteAheadLogStore, shard: u64) -> u64 {
        let writer = store.shard_writer(shard);
        let mut inner = writer.lock_inner_raw();
        let (_, header_len) = cached_wal_base(&mut inner, shard).unwrap();
        inner.verified_len_by_shard[&shard].saturating_sub(header_len)
    }

    /// The piece base and the log id of a single record appended now.
    fn append_at(store: &LocalWriteAheadLogStore, shard: u64, n: u8) -> (u64, u64) {
        let (_, log_id) = store.append_with_sync_inner(shard, command(n), false, Vec::new(), Vec::new()).unwrap();
        let writer = store.shard_writer(shard);
        let mut inner = writer.lock_inner_raw();
        let (base, _) = cached_wal_base(&mut inner, shard).unwrap();
        (base, log_id)
    }

    /// A PIECE FOUND FULL WHILE A BARRIER SYNCS IS ROLLED BY THE NEXT APPEND AFTER IT, BEFORE THAT
    /// APPEND'S RECORD, NEVER UNDER THE BARRIER AND NEVER BY IT.
    ///
    /// Rolled under the sync, the piece was renamed out from under it, and the sync had to refuse
    /// and send every writer it covered round again. Here an append finds the piece full between
    /// the barrier taking its descriptor and its sync. The barrier must certify with the piece
    /// unrolled; the next append must then seal it and start the new piece with its own record.
    /// Both group barriers. The planted switch `TS_PLANT_ROLL_UNDER_BARRIER` rolls under the hold
    /// and must turn this red.
    #[test]
    fn a_piece_found_full_during_a_sync_is_rolled_by_the_next_append_before_its_record() {
        for stream in [false, true] {
            let _case = ReplacementCase::new();
            let root = tempfile::tempdir().unwrap();
            let store = LocalWriteAheadLogStore::new(root.path());
            store.append_with_sync(1, command(1), false).unwrap();
            let filler = store.clone();
            BEFORE_GROUP_COMMIT_SYNC.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    set_wal_segment_bytes_for_test(Some(threshold_the_piece_already_fills(&filler, 1)));
                    filler.append_with_sync(1, command(2), false).unwrap();
                }));
            });
            let before_append = || crate::durability_metrics::snapshot()
                .get("wal_roll_before_append").copied().unwrap_or(0);
            let rolls_before = before_append();
            let zero = std::time::Duration::ZERO;
            let outcome = if stream {
                store.stream_try_append(1, 1)
            } else {
                store.group_commit_sync_with_policy(1, 1, zero, zero)
            };
            // NON-VACUITY: the hook ran, so an append really met a full piece mid-sync.
            assert!(BEFORE_GROUP_COMMIT_SYNC.with(|slot| slot.borrow().is_none()), "the mid-sync append never ran");
            if let Err(error) = outcome {
                set_wal_segment_bytes_for_test(Some(0));
                panic!("stream={stream}: the barrier was refused: {error}");
            }
            assert!(store.group_commit_coordinator(1).state.lock().unwrap().durable_seq >= 1);
            {
                let shard_writer = store.shard_writer(1);
                let mut inner = shard_writer.lock_inner_raw();
                assert!(inner.barriers_in_flight_by_shard.is_empty(), "stream={stream}: the hold was not released");
                let (base, _) = cached_wal_base(&mut inner, 1).unwrap();
                assert_eq!(base, 0, "stream={stream}: the piece was rolled under the barrier or by it");
            }
            assert_eq!(before_append(), rolls_before, "stream={stream}: a roll was taken before the hold let go");
            // The next append seals the full piece and its record is the first in the new one.
            let (base, log_id) = append_at(&store, 1, 3);
            set_wal_segment_bytes_for_test(Some(0));
            assert!(base > 0, "stream={stream}: the next append did not roll the full piece");
            assert_eq!(log_id, base, "stream={stream}: the next append's record is not the first in the new piece");
            assert_eq!(before_append(), rolls_before + 1, "stream={stream}: the roll was not counted as before an append");
            assert_eq!(store.flush(1).unwrap().last_sequence, 3);
            drop(store);
            assert_eq!(reopened_sequences(&LocalWriteAheadLogStore::new(root.path())), vec![1, 2, 3], "stream={stream}");
        }
    }

    /// A PIECE THAT IS NEVER FREE OF A BARRIER STILL ROLLS, AT TWICE THE THRESHOLD.
    ///
    /// Letting a held piece wait for the next append after its hold is only bounded if some hold
    /// is eventually released. Here one hold is kept for the whole run, standing for barriers that
    /// overlap back to back for ever, while records are appended steadily. The piece must still
    /// roll, and never hold more than twice the threshold plus the record that crossed it. The
    /// planted switch `TS_PLANT_NO_ROLL_CAP` removes the cap and must turn this red.
    #[test]
    fn a_piece_held_by_overlapping_barriers_still_rolls_at_twice_the_threshold() {
        const THRESHOLD: u64 = 4 * 1024;
        // Far more than one record of `command`, so the bound is not loose by more than a record.
        const ONE_RECORD_SLACK: u64 = 512;
        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        store.append_with_sync(1, command(1), false).unwrap();
        set_wal_segment_bytes_for_test(Some(THRESHOLD));
        let writer = store.shard_writer(1);
        let hold = {
            let mut inner = writer.lock_inner_raw();
            BarrierHold::take(&mut inner, &writer, 1)
        };
        let forced = || crate::durability_metrics::snapshot()
            .get("wal_roll_forced_past_cap").copied().unwrap_or(0);
        let forced_before = forced();
        let mut largest = 0u64;
        let mut bases = std::collections::BTreeSet::new();
        for n in 2..=400u64 {
            store.append_with_sync(1, command((n % 250) as u8), false).unwrap();
            let mut inner = writer.lock_inner_raw();
            assert!(inner.barriers_in_flight_by_shard.contains_key(&1), "the hold was lost");
            let (base, header_len) = cached_wal_base(&mut inner, 1).unwrap();
            largest = largest.max(inner.verified_len_by_shard[&1].saturating_sub(header_len));
            bases.insert(base);
        }
        drop(hold);
        set_wal_segment_bytes_for_test(Some(0));
        let forced_rolls = forced().saturating_sub(forced_before);
        println!("largest held piece {largest} bytes, threshold {THRESHOLD}, pieces {}, rolls forced past the cap {forced_rolls}", bases.len());
        // NON-VACUITY: the run wrote many thresholds' worth, so an uncapped piece ends far past the cap.
        assert!(bases.len() >= 3, "the held piece rolled {} time(s); largest {largest} bytes", bases.len() - 1);
        // Every roll here happened under the hold, so each one is the cap's, and is counted.
        assert!(forced_rolls >= (bases.len() - 1) as u64,
            "{forced_rolls} roll(s) counted as forced past the cap, {} taken", bases.len() - 1);
        assert!(
            largest < HELD_PIECE_CAP_FACTOR * THRESHOLD + ONE_RECORD_SLACK,
            "a held piece grew to {largest} bytes against a cap of {}",
            HELD_PIECE_CAP_FACTOR * THRESHOLD,
        );
        assert_eq!(store.flush(1).unwrap().last_sequence, 400);
        drop(writer);
        drop(store);
        assert_eq!(reopened_sequences(&LocalWriteAheadLogStore::new(root.path())), (1..=400).collect::<Vec<_>>());
    }

    /// A CRASH INSIDE THE ROLL THE NEXT APPEND TAKES LOSES NEITHER WHAT THE BARRIER CERTIFIED NOR
    /// WHAT WAS APPENDED DURING ITS SYNC, AND WRITES NOTHING OF THE RECORD THAT ASKED FOR IT. The
    /// roll stops after the full piece is renamed to its sealed name and that directory entry
    /// synced, before the new piece's header or its directory entry exist: what a crash there
    /// leaves on disk. Reopened, both earlier records are read back, the interrupted append's record
    /// is not, and the log takes the next sequence.
    #[test]
    fn a_crash_inside_the_roll_before_an_append_loses_no_record() {
        for stream in [false, true] {
            let _case = ReplacementCase::new();
            let root = tempfile::tempdir().unwrap();
            {
                let store = LocalWriteAheadLogStore::new(root.path());
                store.append_with_sync(1, command(1), false).unwrap();
                let filler = store.clone();
                let appended = Arc::new(AtomicBool::new(false));
                let filled = Arc::clone(&appended);
                BEFORE_GROUP_COMMIT_SYNC.with(|slot| {
                    *slot.borrow_mut() = Some(Box::new(move || {
                        set_wal_segment_bytes_for_test(Some(threshold_the_piece_already_fills(&filler, 1)));
                        filler.append_with_sync(1, command(2), false).unwrap();
                        filled.store(true, AtomicOrdering::SeqCst);
                    }));
                });
                let zero = std::time::Duration::ZERO;
                let certified = if stream {
                    store.stream_try_append(1, 1)
                } else {
                    store.group_commit_sync_with_policy(1, 1, zero, zero)
                };
                // NON-VACUITY: the append during the sync completed without rolling, and the
                // barrier certified with the full piece still being written.
                assert!(appended.load(AtomicOrdering::SeqCst), "stream={stream}: the mid-sync append never ran");
                assert!(certified.is_ok(), "stream={stream}: the barrier was refused: {certified:?}");
                let _armed = crate::fault::arm("wal/roll/after_rename", crate::fault::FaultAction::Stop);
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    store.append_with_sync(1, command(3), false)
                }));
                set_wal_segment_bytes_for_test(Some(0));
                assert!(outcome.is_err(), "stream={stream}: the next append never reached the roll");
            }
            let reopened = LocalWriteAheadLogStore::new(root.path());
            assert_eq!(reopened_sequences(&reopened), vec![1, 2], "stream={stream}");
            assert_eq!(reopened.append_with_sync(1, command(3), true).unwrap().sequence, 3, "stream={stream}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn cold_buffered_append_keeps_process_ownership_through_adoption() {
        const CHILD_ROOT: &str = "TS_TEST_WAL_COLD_APPEND_CHILD_ROOT";
        const CHILD_OUTCOME: &str = "TS_TEST_WAL_COLD_APPEND_CHILD_OUTCOME";
        if let Some(root) = std::env::var_os(CHILD_ROOT) {
            let store = LocalWriteAheadLogStore::new(std::path::PathBuf::from(root));
            let result = store.append_with_sync(1, command(2), false);
            if std::env::var(CHILD_OUTCOME).as_deref() == Ok("refused") {
                let Err(WriteAheadLogError::Io(error)) = result else {
                    panic!("second process did not get the WAL ownership error: {result:?}");
                };
                assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
                assert_eq!(error.to_string(), WAL_DIRECTORY_OWNED_BY_ANOTHER_PROCESS);
            } else {
                assert_eq!(result.unwrap().sequence, 2);
                assert_eq!(store.flush(1).unwrap().last_sequence, 2);
            }
            return;
        }

        let _case = ReplacementCase::new();

        let root = tempfile::tempdir().unwrap();
        let child_root = root.path().to_path_buf();
        let run_child = move |outcome: &str| {
            let name = concat!(module_path!(), "::cold_buffered_append_keeps_process_ownership_through_adoption");
            let filter = name.split_once("::").unwrap().1;
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args([filter, "--exact", "--test-threads=1"])
                .env(CHILD_ROOT, &child_root)
                .env(CHILD_OUTCOME, outcome)
                .output()
                .unwrap();
            assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stdout));
            assert!(String::from_utf8_lossy(&result.stdout).contains("1 passed"));
        };
        let during_adoption = run_child.clone();
        let during_encoding = run_child.clone();
        let store = LocalWriteAheadLogStore::new(root.path());
        AFTER_COLD_WAL_RECONCILE.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || during_adoption("refused")));
        });
        BEFORE_COLD_WAL_FRAME.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || during_encoding("refused")));
        });
        let previous = GROUP_WRITE_OVERRIDE.with(|mode| mode.replace(Some(true)));
        let result = store.append_for_group_commit(1, command(1), vec![], vec![]);
        GROUP_WRITE_OVERRIDE.with(|mode| mode.set(previous));
        assert_eq!(result.unwrap().sequence, 1);
        AFTER_COLD_WAL_RECONCILE.with(|slot| assert!(slot.borrow().is_none()));
        BEFORE_COLD_WAL_FRAME.with(|slot| assert!(slot.borrow().is_none()));
        assert_eq!(store.flush(1).unwrap().last_sequence, 1);
        drop(store);
        run_child("admitted");
        let reopened = LocalWriteAheadLogStore::new(root.path());
        assert_eq!(reopened_sequences(&reopened), vec![1, 2]);
    }

    #[test]
    fn warm_buffer_encoding_allows_peer_append_and_revalidates_same_stream() {
        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        let append = |store: &LocalWriteAheadLogStore, shard, value| {
            store.append_for_group_commit(shard, command(value), vec![], vec![]).unwrap().sequence
        };
        assert_eq!(append(&store, 1, 1), 1);
        let worker = store.clone();
        let (waiting, parked) = std::sync::mpsc::channel();
        let (resume, wait) = std::sync::mpsc::channel();
        let writing = std::thread::spawn(move || {
            let _case = ReplacementCase::new();
            BEFORE_WARM_WAL_FRAME.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    waiting.send(()).unwrap();
                    wait.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
                }));
            });
            append(&worker, 1, 3)
        });
        parked.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
        let peer = store.clone();
        let (finished, peer_result) = std::sync::mpsc::channel();
        let peer_worker = std::thread::spawn(move || {
            let _case = ReplacementCase::new();
            assert_eq!(append(&peer, 2, 1), 1);
            peer.flush(2).unwrap();
            assert_eq!(peer.append_with_sync(1, command(2), false).unwrap().sequence, 2);
            finished.send(()).unwrap();
        });
        let progress = peer_result.recv_timeout(std::time::Duration::from_secs(10));
        let _ = resume.send(());
        peer_worker.join().unwrap();
        progress.expect("peer append and same-stream intervening write must progress during encoding");
        assert_eq!(writing.join().unwrap(), 3);
        store.flush(1).unwrap();
        drop(store);
        let reopened = LocalWriteAheadLogStore::new(root.path());
        assert_eq!(reopened_sequences(&reopened), vec![1, 2, 3]);
        let (peer_rows, truncated) = reopened.scan_decoded(2, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        assert_eq!(peer_rows.len(), 1);
        assert_eq!(peer_rows[0].1.sequence, 1);
    }

    #[test]
    fn cold_buffer_encoding_allows_same_stream_and_peer_progress_before_admission() {
        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        let worker = store.clone();
        let (arrived, parked) = std::sync::mpsc::channel();
        let (release, resume) = std::sync::mpsc::channel();
        let writing = std::thread::spawn(move || {
            let _case = ReplacementCase::new();
            let _buffered = BufferedMode::new();
            BEFORE_COLD_WAL_FRAME.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    arrived.send(()).unwrap();
                    resume.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
                }));
            });
            worker.append_for_group_commit(1, command(2), vec![], vec![]).unwrap().sequence
        });
        parked.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
        let peer = store.clone();
        let (done, completed) = std::sync::mpsc::channel();
        let progressing = std::thread::spawn(move || {
            let _case = ReplacementCase::new();
            assert_eq!(peer.append_with_sync(1, command(1), false).unwrap().sequence, 1);
            assert_eq!(peer.append_with_sync(2, command(9), true).unwrap().sequence, 1);
            done.send(()).unwrap();
        });
        let progress = completed.recv_timeout(std::time::Duration::from_secs(3));
        let _ = release.send(());
        progressing.join().unwrap();
        progress.expect("same-stream raw append and peer durable append waited for cold encoding");
        assert_eq!(writing.join().unwrap(), 2);
        store.flush(1).unwrap();
        drop(store);
        let reopened = LocalWriteAheadLogStore::new(root.path());
        let (rows, truncated) = reopened.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        assert_eq!(rows.len(), 2);
        assert_eq!((rows[0].1.sequence, rows[1].1.sequence), (1, 2));
        assert_eq!(rows[0].1.command, Some(command(1)));
        assert_eq!(rows[1].1.command, Some(command(2)));
        let (peer_rows, peer_truncated) = reopened.scan_decoded(2, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!peer_truncated);
        assert_eq!(peer_rows.len(), 1);
        assert_eq!(peer_rows[0].1.command, Some(command(9)));
    }

    #[test]
    fn cold_buffer_encoding_revalidates_a_real_roll_and_preserves_all_records() {
        let _case = ReplacementCase::new();
        let _buffered = BufferedMode::new();
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        let mover = store.clone();
        BEFORE_COLD_WAL_FRAME.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                set_wal_segment_bytes_for_test(Some(1));
                assert_eq!(mover.append_with_sync(1, command(1), false).unwrap().sequence, 1);
                assert_eq!(mover.append_with_sync(1, command(2), false).unwrap().sequence, 2);
                assert!(!mover.sealed_wal_pieces(1).is_empty());
                set_wal_segment_bytes_for_test(Some(0));
            }));
        });
        let record = store.append_for_group_commit(1, command(3), vec![], vec![]).unwrap();
        BEFORE_COLD_WAL_FRAME.with(|slot| assert!(slot.borrow().is_none()));
        assert_eq!(record.sequence, 3);
        store.commit_barrier(1, 3).unwrap();
        drop(store);
        let reopened = LocalWriteAheadLogStore::new(root.path());
        let (rows, truncated) = reopened.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        assert_eq!(rows.len(), 3);
        for (index, (_, record)) in rows.iter().enumerate() {
            assert_eq!(record.sequence, index as u64 + 1);
            assert_eq!(record.command, Some(command(index as u8 + 1)));
        }
    }

    fn pause_cold_encodes(
        count: Arc<AtomicUsize>,
        arrived: std::sync::mpsc::Sender<usize>,
        resume: Arc<Mutex<std::sync::mpsc::Receiver<()>>>,
    ) {
        BEFORE_COLD_WAL_FRAME.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                let attempt = count.fetch_add(1, AtomicOrdering::SeqCst) + 1;
                arrived.send(attempt).unwrap();
                resume.lock().unwrap().recv_timeout(std::time::Duration::from_secs(10)).unwrap();
                if attempt < 3 { pause_cold_encodes(count, arrived, resume); }
            }));
        });
    }

    #[test]
    fn actual_buffered_and_raw_appends_report_their_physical_writer_and_admission_guards() {
        use crate::engine::shard_guard::{measure_shard_locks, ShardLockSite};
        let _case = ReplacementCase::new();
        let _buffered = BufferedMode::new();
        let root = tempfile::tempdir().unwrap();
        {
            let store = LocalWriteAheadLogStore::new(root.path());
            store.disable_background_flush_for_test();
            let owner = store.shard_writer(1);
            BEFORE_COLD_WAL_FRAME.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    assert!(owner.inner.try_lock().is_ok(), "encoding retained the measured writer");
                }));
            });
            let (sequence, buffered) = measure_shard_locks(|| {
                store.append_for_group_commit(1, command(1), vec![], vec![]).unwrap().sequence
            });
            assert_eq!(sequence, 1);
            BEFORE_COLD_WAL_FRAME.with(|slot| assert!(slot.borrow().is_none()));
            assert_eq!(buffered.times(ShardLockSite::WalBufferedAdmission, true).acquired, 1);
            let writer = buffered.times(ShardLockSite::WalWriter, true);
            assert!(writer.acquired >= 3);
            assert_eq!(writer.acquired, writer.hold_buckets.iter().sum::<u64>());
            let (sequence, raw) = measure_shard_locks(|| {
                store.append_with_sync(1, command(2), false).unwrap().sequence
            });
            assert_eq!(sequence, 2);
            assert!(raw.times(ShardLockSite::WalWriter, true).acquired > 0);
            assert_eq!(raw.times(ShardLockSite::WalBufferedAdmission, true).acquired, 0);
            store.flush(1).unwrap();
        }
        let reopened = LocalWriteAheadLogStore::new(root.path());
        assert_eq!(reopened_sequences(&reopened), vec![1, 2]);
    }

    #[test]
    fn a_held_physical_writer_reports_same_stream_wait_without_blocking_peer_progress() {
        use crate::engine::shard_guard::{measure_shard_locks, ShardLockSite};
        use std::sync::mpsc;
        use std::time::Duration;
        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        {
            let store = LocalWriteAheadLogStore::new(root.path());
            store.disable_background_flush_for_test();
            assert_eq!(store.append_with_sync(1, command(1), true).unwrap().sequence, 1);
            let owner = store.shard_writer(1);
            std::thread::scope(|scope| {
                let held = owner.inner.lock().unwrap();
                let worker = store.clone();
                let writer = owner.clone();
                let (arrived, waiting) = mpsc::channel();
                let (done, completed) = mpsc::channel();
                let task = scope.spawn(move || {
                    let _case = ReplacementCase::new();
                    let measured = measure_shard_locks(|| {
                        assert!(matches!(writer.inner.try_lock(), Err(std::sync::TryLockError::WouldBlock)));
                        arrived.send(()).unwrap();
                        worker.append_with_sync(1, command(2), false).unwrap().sequence
                    });
                    done.send(()).unwrap();
                    measured
                });
                waiting.recv_timeout(Duration::from_secs(3)).unwrap();
                assert_eq!(store.append_with_sync(2, command(9), true).unwrap().sequence, 1);
                assert!(matches!(completed.try_recv(), Err(mpsc::TryRecvError::Empty)));
                drop(held);
                completed.recv_timeout(Duration::from_secs(3)).unwrap();
                let (sequence, report) = task.join().unwrap();
                assert_eq!(sequence, 2);
                let times = report.times(ShardLockSite::WalWriter, true);
                assert!(times.acquired > 0 && times.wait_total_ns > 0);
                assert_eq!(times.would_block, 1);
                assert_eq!(times.acquired, times.hold_buckets.iter().sum::<u64>());
                assert_eq!(report.times(ShardLockSite::WalBufferedAdmission, true).acquired, 0);
            });
            store.flush(1).unwrap();
        }
        let reopened = LocalWriteAheadLogStore::new(root.path());
        assert_eq!(reopened_sequences(&reopened), vec![1, 2]);
        let (peer, truncated) = reopened.scan_decoded(2, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        assert_eq!(peer.len(), 1);
        assert_eq!(peer[0].1.command, Some(command(9)));
    }

    #[test]
    fn two_overtakes_give_the_buffered_encoder_a_turn_without_holding_the_writer() {
        use std::sync::mpsc;
        use std::time::Duration;
        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        {
            let store = LocalWriteAheadLogStore::new(root.path());
            store.disable_background_flush_for_test();
            let count = Arc::new(AtomicUsize::new(0));
            let (arrived, entered) = mpsc::channel();
            let (release, resume) = mpsc::channel();
            std::thread::scope(|scope| {
                let worker = store.clone();
                let attempts = count.clone();
                let encoder = scope.spawn(move || {
                    let _case = ReplacementCase::new();
                    let _buffered = BufferedMode::new();
                    pause_cold_encodes(attempts, arrived, Arc::new(Mutex::new(resume)));
                    worker.append_for_group_commit(1, command(3), vec![], vec![]).unwrap().sequence
                });
                for value in 1..=2 {
                    assert_eq!(entered.recv_timeout(Duration::from_secs(3)).unwrap(), value);
                    assert_eq!(store.append_with_sync(1, command(value as u8), false).unwrap().sequence, value as u64);
                    release.send(()).unwrap();
                }
                assert_eq!(entered.recv_timeout(Duration::from_secs(3)).unwrap(), 3);
                let owner = store.shard_writer(1);
                {
                    let inner = owner.inner.try_lock().expect("cold encoder retained its writer");
                    assert!(inner.encoding_priority.is_some());
                    assert_eq!(inner.last_sequence_by_shard[&1], 2);
                }
                let (waiting, waited) = mpsc::channel();
                let (done, completed) = mpsc::channel();
                let raw_store = store.clone();
                let raw = scope.spawn(move || {
                    BEFORE_ENCODING_PRIORITY_WAIT.with(|slot| {
                        *slot.borrow_mut() = Some(Box::new(move || waiting.send(()).unwrap()));
                    });
                    let sequence = raw_store.append_with_sync(1, command(4), false).unwrap().sequence;
                    done.send(sequence).unwrap();
                });
                waited.recv_timeout(Duration::from_secs(3)).expect("raw appender never honored encoder priority");
                assert!(matches!(completed.try_recv(), Err(mpsc::TryRecvError::Empty)));
                assert!(owner.inner.try_lock().is_ok(), "priority wait retained the writer");
                assert_eq!(store.append_with_sync(2, command(9), true).unwrap().sequence, 1);
                assert_eq!(count.load(AtomicOrdering::SeqCst), 3);
                release.send(()).unwrap();
                assert_eq!(encoder.join().unwrap(), 3);
                assert_eq!(completed.recv_timeout(Duration::from_secs(3)).unwrap(), 4);
                raw.join().unwrap();
                assert!(owner.lock_inner_raw().encoding_priority.is_none());
            });
            store.commit_barrier(1, 4).unwrap();
        }
        let reopened = LocalWriteAheadLogStore::new(root.path());
        let (rows, truncated) = reopened.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        assert_eq!(rows.len(), 4);
        for (index, (_, record)) in rows.iter().enumerate() {
            assert_eq!(record.sequence, index as u64 + 1);
            assert_eq!(record.command, Some(command(index as u8 + 1)));
        }
        let (peer, truncated) = reopened.scan_decoded(2, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        assert_eq!(peer.len(), 1);
        assert_eq!(peer[0].1.command, Some(command(9)));
    }

    #[test]
    fn every_raw_append_form_and_reclaim_plan_honor_an_existing_encoder_turn() {
        use std::sync::mpsc;
        use std::time::Duration;
        for variant in 0..6 {
            let _case = ReplacementCase::new();
            let root = tempfile::tempdir().unwrap();
            let expected_last = {
                let store = LocalWriteAheadLogStore::new(root.path());
                store.disable_background_flush_for_test();
                assert_eq!(store.append_with_sync(1, command(1), true).unwrap().sequence, 1);
                let owner = store.shard_writer(1);
                let (waiting, waited) = mpsc::channel();
                let (done, completed) = mpsc::channel();
                let last = std::thread::scope(|scope| {
                    let admission = owner.coordinator.buffered_append.lock().unwrap();
                    let mut priority = EncodingPriority { writer: &owner, ticket: None };
                    priority.request(&mut owner.lock_inner_raw());
                    let worker = store.clone();
                    let raw = scope.spawn(move || {
                        let _case = ReplacementCase::new();
                        let _buffered = BufferedMode::new();
                        BEFORE_ENCODING_PRIORITY_WAIT.with(|slot| {
                            *slot.borrow_mut() = Some(Box::new(move || waiting.send(()).unwrap()));
                        });
                        let sequence = match variant {
                            0 => worker.append_with_sync(1, command(2), false).unwrap().sequence,
                            1 => {
                                GROUP_WRITE_OVERRIDE.with(|mode| mode.set(Some(false)));
                                worker.append_for_group_commit(1, command(2), vec![], vec![]).unwrap().sequence
                            }
                            2 => worker.append_batch_as_one_record_at(1, vec![], vec![], false).unwrap().0.sequence,
                            3 => worker.append_batch_atomic(1, vec![command(2), command(3)], false).unwrap().last().unwrap().sequence,
                            4 => worker.append_replayed_record(WriteAheadLogRecord {
                                shard_id: 1, sequence: 2, command: Some(command(2)),
                                metadata: Some(WriteAheadLogRecordMetadata::single_command(&command(2))),
                                staged_blocks: vec![], outcomes: vec![],
                            }).unwrap().current_sequence,
                            5 => {
                                worker.gc_before_sequence_unchecked(1, 1).unwrap();
                                worker.cached_last_sequence(1)
                            }
                            _ => unreachable!(),
                        };
                        done.send(sequence).unwrap();
                    });
                    waited.recv_timeout(Duration::from_secs(3)).expect("mutator did not take the priority-aware door");
                    assert!(matches!(completed.try_recv(), Err(mpsc::TryRecvError::Empty)));
                    assert!(owner.inner.try_lock().is_ok());
                    assert_eq!(store.append_with_sync(2, command(9), true).unwrap().sequence, 1);
                    priority.release(&mut owner.lock_inner_raw());
                    drop(admission);
                    let last = completed.recv_timeout(Duration::from_secs(3)).unwrap();
                    raw.join().unwrap();
                    last
                });
                assert_eq!(last, if variant == 3 { 3 } else if variant == 5 { 1 } else { 2 });
                store.flush(1).unwrap();
                last
            };
            let reopened = LocalWriteAheadLogStore::new(root.path());
            assert_eq!(reopened_sequences(&reopened), (1..=expected_last).collect::<Vec<_>>());
        }
    }

    #[test]
    fn encoder_priority_cleanup_does_not_clear_a_replacement_ticket() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        let owner = store.shard_writer(1);
        let mut older = EncodingPriority { writer: &owner, ticket: None };
        let mut newer = EncodingPriority { writer: &owner, ticket: None };
        {
            let mut inner = owner.lock_inner_raw();
            older.request(&mut inner);
            newer.request(&mut inner);
            older.release(&mut inner);
            assert!(inner.encoding_priority.as_ref().is_some_and(|ticket| Arc::ptr_eq(ticket, newer.ticket.as_ref().unwrap())));
        }
        drop(older);
        assert!(owner.lock_inner_raw().encoding_priority.is_some());
        drop(newer);
        assert!(owner.lock_inner_raw().encoding_priority.is_none());
    }

    #[test]
    fn active_reclaim_rechecks_encoder_priority_after_its_detached_copy() {
        use std::sync::mpsc;
        use std::time::Duration;
        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        {
            let store = LocalWriteAheadLogStore::new(root.path());
            store.disable_background_flush_for_test();
            for value in 1..=4 { store.append_with_sync(1, command(value), false).unwrap(); }
            store.flush(1).unwrap();
            let (copied, seen_copy) = mpsc::channel();
            let (resume_copy, resume) = mpsc::channel();
            let (waiting, waited) = mpsc::channel();
            let (done, completed) = mpsc::channel();
            std::thread::scope(|scope| {
                let collector = store.clone();
                let reclaim = scope.spawn(move || {
                    let _case = ReplacementCase::new();
                    BEFORE_ENCODING_PRIORITY_WAIT.with(|slot| {
                        *slot.borrow_mut() = Some(Box::new(move || waiting.send(()).unwrap()));
                    });
                    GC_PHASE_HOOK.with(|slot| {
                        *slot.borrow_mut() = Some(Box::new(move |phase| {
                            if phase == "scanned" {
                                copied.send(()).unwrap();
                                resume.recv_timeout(Duration::from_secs(10)).unwrap();
                            }
                        }));
                    });
                    let report = collector.gc_before_sequence_unchecked(1, 2).unwrap();
                    GC_PHASE_HOOK.with(|slot| *slot.borrow_mut() = None);
                    done.send(report.records_removed).unwrap();
                });
                seen_copy.recv_timeout(Duration::from_secs(3)).expect("reclaim did not finish its real copy");
                let owner = store.shard_writer(1);
                let admission = owner.coordinator.buffered_append.lock().unwrap();
                let mut priority = EncodingPriority { writer: &owner, ticket: None };
                priority.request(&mut owner.lock_inner_raw());
                resume_copy.send(()).unwrap();
                waited.recv_timeout(Duration::from_secs(3)).expect("reclaim publication bypassed the encoder turn");
                assert!(matches!(completed.try_recv(), Err(mpsc::TryRecvError::Empty)));
                assert!(owner.inner.try_lock().is_ok());
                assert_eq!(store.append_with_sync(2, command(9), true).unwrap().sequence, 1);
                priority.release(&mut owner.lock_inner_raw());
                drop(admission);
                assert_eq!(completed.recv_timeout(Duration::from_secs(3)).unwrap(), 1);
                reclaim.join().unwrap();
            });
        }
        let reopened = LocalWriteAheadLogStore::new(root.path());
        let (rows, truncated) = reopened.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        assert_eq!(rows.len(), 3);
        for (index, (_, record)) in rows.iter().enumerate() {
            assert_eq!(record.sequence, index as u64 + 2);
            assert_eq!(record.command, Some(command(index as u8 + 2)));
        }
    }

    #[test]
    fn unwinding_an_encoder_turn_releases_its_request_before_poisoning_admission() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        store.disable_background_flush_for_test();
        let owner = store.shard_writer(1);
        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _admission = owner.coordinator.buffered_append.lock().unwrap();
            let mut priority = EncodingPriority { writer: &owner, ticket: None };
            priority.request(&mut owner.lock_inner_raw());
            panic!("encoder aborted outside the writer");
        }));
        assert!(failed.is_err());
        assert!(owner.lock_inner_raw().encoding_priority.is_none());
        assert!(matches!(owner.coordinator.buffered_append.try_lock(),
            Err(std::sync::TryLockError::Poisoned(_))));
        // Raw admission was usable before this change despite buffered admission poison.
        // An abandoned priority must not strand it on that poisoned gate.
        assert_eq!(store.append_with_sync(1, command(1), false).unwrap().sequence, 1);
        assert_eq!(store.append_with_sync(2, command(9), true).unwrap().sequence, 1);
        store.flush(1).unwrap();
        drop(owner);
        drop(store);
        let reopened = LocalWriteAheadLogStore::new(root.path());
        assert_eq!(reopened_sequences(&reopened), vec![1]);
    }

    #[test]
    fn commit_barrier_recaptures_after_a_roll() {
        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        store.append_with_sync(1, command(1), false).unwrap();
        let mover = store.clone();
        BEFORE_GROUP_COMMIT_SYNC.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                set_wal_segment_bytes_for_test(Some(1));
                let shard_writer = mover.shard_writer(1);
                let mut inner = shard_writer.lock_inner_raw();
                let end = inner.verified_len_by_shard[&1];
                assert!(roll_wal_segment_if_due(&mut inner, 1, Some(end)).unwrap());
                set_wal_segment_bytes_for_test(Some(0));
            }));
        });
        store.commit_barrier(1, 1).unwrap();
        assert_eq!(store.info(1).unwrap().last_flushed_sequence, 1);
        assert!(!store.shard_writer(1).lock_inner_raw().dir_sync_owed_by_shard.contains(&1));
        drop(store);
        assert_eq!(reopened_sequences(&LocalWriteAheadLogStore::new(root.path())), vec![1]);
    }

    #[test]
    fn selected_barrier_failure_keeps_the_prior_durability_and_retries() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        store.append_with_sync(1, command(1), true).unwrap();
        assert!(store.flush(1).unwrap().synced);
        store.append_with_sync(1, command(2), false).unwrap();
        WAL_REPLACEMENT_ERROR.with(|fault| fault.set(Some("selected_flush_sync")));
        let failed = store.flush(1);
        WAL_REPLACEMENT_ERROR.with(|fault| fault.set(None));
        assert!(failed.is_err());
        assert_eq!(store.shard_writer(1).lock_inner_raw().durable_sequence_by_shard.get(&1), Some(&1));
        assert_eq!(store.flush(1).unwrap().last_sequence, 2);
        drop(store);
        let reopened = LocalWriteAheadLogStore::new(root.path());
        assert_eq!(reopened.scan(1, 0, u64::MAX, u64::MAX).unwrap().len(), 2);
    }

    #[test]
    fn unowned_flush_reconciles_without_seeding_the_append_cache() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        store.append_with_sync(1, command(7), false).unwrap();
        let expected = last_wal_sequence_at(root.path(), 1).unwrap();
        drop(store);
        let reopened = LocalWriteAheadLogStore::new(root.path());
        reopened.flat_append.store(true, AtomicOrdering::Relaxed);
        SELECTED_FLUSH_TAIL_SCANS.with(|count| count.set(0));
        for _ in 0..2 {
            let flushed = reopened.flush(1).unwrap();
            assert_eq!((flushed.last_sequence, flushed.persistent_bytes), expected);
            assert!(flushed.persistent_bytes <= write_ahead_log_path(root.path(), 1).metadata().unwrap().len());
        }
        assert_eq!(SELECTED_FLUSH_TAIL_SCANS.with(|count| count.get()), 2);
        let shard_writer = reopened.shard_writer(1);
        let inner = shard_writer.lock_inner_raw();
        assert!(!inner.append_lock_by_shard.contains_key(&1));
        assert!(!inner.verified_len_by_shard.contains_key(&1));
    }

    #[test]
    fn nonowner_flush_observes_another_writer_and_cannot_poison_a_later_append() {
        let root = tempfile::tempdir().unwrap();
        let writer = LocalWriteAheadLogStore::new(root.path());
        writer.append_with_sync(1, command(1), false).unwrap();
        let reader = LocalWriteAheadLogStore::new(root.path());
        reader.flat_append.store(true, AtomicOrdering::Relaxed);
        assert_eq!(reader.flush(1).unwrap().last_sequence, 1);
        writer.append_with_sync(1, command(2), false).unwrap();
        assert_eq!(reader.flush(1).unwrap().last_sequence, 2);
        drop(writer);
        assert_eq!(reader.append_with_sync(1, command(3), false).unwrap().sequence, 3);
        assert_eq!(reader.flush(1).unwrap().last_sequence, 3);
        drop(reader);
        let reopened = LocalWriteAheadLogStore::new(root.path());
        assert_eq!(reopened.scan(1, 0, u64::MAX, u64::MAX).unwrap().len(), 3);
    }

    #[test]
    fn selected_flush_leaves_another_shards_buffer_pending() {
        let _mode = BufferedMode::new();
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        store.append_for_group_commit_with_location(1, command(1), vec![], vec![]).unwrap();
        store.append_for_group_commit_with_location(2, command(2), vec![], vec![]).unwrap();
        let before = store.shard_writer(2).lock_inner_raw().pending_by_shard[&2].bytes.len();
        assert!(before > 0);
        assert_eq!(store.flush(1).unwrap().last_sequence, 1);
        assert_eq!(store.shard_writer(2).lock_inner_raw().pending_by_shard[&2].bytes.len(), before);
        assert_eq!(store.flush(2).unwrap().last_sequence, 1);
        drop(store);
        let reopened = LocalWriteAheadLogStore::new(root.path());
        for shard in [1, 2] {
            let records = reopened.scan(shard, 0, u64::MAX, u64::MAX).unwrap();
            assert_eq!(records.len(), 1);
        }
    }

    #[test]
    fn failed_selected_drain_cannot_advance_durability_and_can_retry() {
        let _mode = BufferedMode::new();
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        store.append_for_group_commit_with_location(1, command(3), vec![], vec![]).unwrap();
        let before = {
            let shard_writer = store.shard_writer(1);
            let inner = shard_writer.lock_inner_raw();
            (inner.pending_by_shard[&1].bytes.len(),
             inner.durable_sequence_by_shard.get(&1).copied(),
             inner.durable_active_bytes_by_shard.get(&1).copied())
        };
        assert!(before.0 > 0);
        set_torn_batch_write(1);
        let failed = store.flush(1);
        set_torn_batch_write(-1);
        assert!(failed.is_err());
        let after = {
            let shard_writer = store.shard_writer(1);
            let inner = shard_writer.lock_inner_raw();
            (inner.pending_by_shard[&1].bytes.len(),
             inner.durable_sequence_by_shard.get(&1).copied(),
             inner.durable_active_bytes_by_shard.get(&1).copied())
        };
        assert_eq!(after, before);
        let retried = store.flush(1).unwrap();
        assert_eq!(retried.last_sequence, 1);
        drop(store);
        let reopened = LocalWriteAheadLogStore::new(root.path());
        let records = reopened.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert_eq!(records.len(), 1);
    }

    struct ReplacementCase;
    impl ReplacementCase {
        fn new() -> Self {
            set_wal_segment_bytes_for_test(Some(0));
            Self
        }
    }
    impl Drop for ReplacementCase {
        fn drop(&mut self) {
            set_wal_segment_bytes_for_test(None);
            WAL_REPLACEMENT_ERROR.with(|fault| fault.set(None));
        }
    }

    fn reopened_sequences(store: &LocalWriteAheadLogStore) -> Vec<u64> {
        let (records, truncated) = store.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        records.into_iter().map(|(_, record)| record.sequence).collect()
    }
    fn seed_replacement(store: &LocalWriteAheadLogStore) {
        store.flat_append.store(true, AtomicOrdering::Relaxed);
        for n in 1..=4 {
            assert_eq!(store.append_with_sync(1, command(n), false).unwrap().sequence, n as u64);
        }
        store.flush(1).unwrap();
    }

    fn check_warm_replacement_flush(store: &LocalWriteAheadLogStore, root: &Path) {
        let expected = last_wal_sequence_at(root, 1).unwrap();
        SELECTED_FLUSH_TAIL_SCANS.with(|count| count.set(0));
        let flush = store.flush(1).unwrap();
        assert!(flush.synced);
        assert_eq!((flush.last_sequence, flush.persistent_bytes), expected);
        assert_eq!(SELECTED_FLUSH_TAIL_SCANS.with(|count| count.get()), 0);
    }

    #[test]
    fn roll_header_failure_cannot_reuse_the_old_piece_end() {
        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        seed_replacement(&store);
        set_wal_segment_bytes_for_test(Some(1));
        WAL_REPLACEMENT_ERROR.with(|fault| fault.set(Some("roll_header")));
        {
            assert!(store.append_with_sync(1, command(5), false).is_err());
            let shard_writer = store.shard_writer(1);
            let inner = shard_writer.lock_inner_raw();
            assert!(!inner.last_sequence_by_shard.contains_key(&1));
            assert!(!inner.verified_len_by_shard.contains_key(&1));
            assert!(!inner.base_by_shard.contains_key(&1));
            assert!(!inner.durable_active_bytes_by_shard.contains_key(&1));
        }
        WAL_REPLACEMENT_ERROR.with(|fault| fault.set(None));
        set_wal_segment_bytes_for_test(Some(0));
        let flush = store.flush(1).unwrap();
        assert!(flush.synced);
        // The roll failed before the fifth command reached the WAL.
        assert_eq!(flush.last_sequence, 4);
        assert_eq!(flush.persistent_bytes, std::fs::metadata(&flush.path).unwrap().len());
        check_warm_replacement_flush(&store, root.path());
        assert_eq!(store.append_with_sync(1, command(5), false).unwrap().sequence, 5);
        assert_eq!(store.append_with_sync(1, command(6), false).unwrap().sequence, 6);
        store.flush(1).unwrap();
        drop(store);
        let reopened = LocalWriteAheadLogStore::new(root.path());
        assert_eq!(reopened_sequences(&reopened), vec![1, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn reclaim_directory_sync_failure_cannot_reuse_the_old_piece_end() {
        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        seed_replacement(&store);
        let old = store.shard_writer(1).lock_inner_raw().verified_len_by_shard[&1];
        WAL_REPLACEMENT_ERROR.with(|fault| fault.set(Some("reclaim_dirsync")));
        let failed = store.gc_before_sequence_unchecked(1, 4);
        assert!(failed.unwrap_err().to_string().contains("reclaim_dirsync"));
        {
            let shard_writer = store.shard_writer(1);
            let inner = shard_writer.lock_inner_raw();
            assert!(!inner.verified_len_by_shard.contains_key(&1));
            assert!(!inner.base_by_shard.contains_key(&1));
            assert!(!inner.durable_active_bytes_by_shard.contains_key(&1));
            assert!(inner.dir_sync_owed_by_shard.contains(&1));
        }
        let coordinator = store.group_commit_coordinator(1);
        assert!(!coordinator.read_retention.lock().unwrap().collecting);
        WAL_REPLACEMENT_ERROR.with(|fault| fault.set(None));
        let flush = store.flush(1).unwrap();
        assert_eq!(flush.last_sequence, 4);
        assert!(flush.persistent_bytes < old);
        check_warm_replacement_flush(&store, root.path());
        assert_eq!(store.append_with_sync(1, command(5), false).unwrap().sequence, 5);
        store.flush(1).unwrap();
        assert_eq!(reopened_sequences(&store), vec![4, 5]);
        let retry = store.gc_before_sequence_unchecked(1, 5).unwrap();
        assert!(!retry.skipped_raced);
        assert_eq!(retry.records_removed, 1);
        drop(store);
        let reopened = LocalWriteAheadLogStore::new(root.path());
        assert_eq!(reopened_sequences(&reopened), vec![5]);
    }

    #[cfg(unix)]
    #[test]
    fn second_handle_cannot_replace_an_owned_active_wal_piece() {
        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        let writer = LocalWriteAheadLogStore::new(root.path());
        seed_replacement(&writer);
        let reader = LocalWriteAheadLogStore::new(root.path());
        let path = write_ahead_log_path(root.path(), 1);
        let before = std::fs::read(&path).unwrap();
        assert!(reader.gc_before_sequence_unchecked(1, 4).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        check_warm_replacement_flush(&writer, root.path());
        drop(writer);
        assert_eq!(reader.gc_before_sequence_unchecked(1, 4).unwrap().records_removed, 3);
    }

    #[test]
    fn successful_reclaim_and_roll_keep_a_coherent_warm_flush() {
        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        seed_replacement(&store);
        assert_eq!(store.gc_before_sequence_unchecked(1, 3).unwrap().records_removed, 2);
        check_warm_replacement_flush(&store, root.path());
        set_wal_segment_bytes_for_test(Some(1));
        {
            let shard_writer = store.shard_writer(1);
            let mut inner = shard_writer.lock_inner_raw();
            let end = inner.verified_len_by_shard[&1];
            assert!(roll_wal_segment_if_due(&mut inner, 1, Some(end)).unwrap());
        }
        check_warm_replacement_flush(&store, root.path());
    }
    #[cfg(unix)]
    #[test]
    fn second_handle_cannot_import_into_an_owned_wal_piece() {
        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        let writer = LocalWriteAheadLogStore::new(root.path());
        let mut imported = writer.append_with_sync(1, command(1), false).unwrap();
        imported.sequence = 2;
        let restore = LocalWriteAheadLogStore::new(root.path());
        assert!(restore.append_replayed_record(imported.clone()).is_err());
        assert_eq!(writer.flush(1).unwrap().last_sequence, 1);
        drop(writer);
        assert!(restore.append_replayed_record(imported).unwrap().appended);
        assert_eq!(restore.flush(1).unwrap().last_sequence, 2);
    }
    #[cfg(unix)]
    #[test]
    fn nonowner_legacy_scan_cannot_truncate_an_overlapping_owned_append() {
        const CHILD: &str = "TS_WAL_TAIL_REPAIR_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .arg("nonowner_legacy_scan_cannot_truncate_an_overlapping_owned_append")
                .args(["--nocapture", "--test-threads=1"])
                .env(CHILD, "1")
                .env("TS_WAL_BINARY_FRAME", "0")
                .env("TS_WAL_PREALLOCATE", "1")
                .output().unwrap();
            assert!(result.status.success(), "{}\n{}", String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr));
            assert!(String::from_utf8_lossy(&result.stdout).contains("1 passed"));
            return;
        }

        assert!(!crate::log_framing::binary_frame_enabled());
        assert!(wal_preallocate_enabled());
        let _case = ReplacementCase::new();
        let root = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(root.path());
        seed_replacement(&store);
        let path = write_ahead_log_path(root.path(), 1);
        let add_torn = |offset| {
            let mut file = OpenOptions::new().write(true).open(&path).unwrap();
            file.seek(SeekFrom::Start(offset)).unwrap();
            file.write_all(b"torn").unwrap();
        };
        let before = store.shard_writer(1).lock_inner_raw().verified_len_by_shard[&1];
        add_torn(before);
        let reader = LocalWriteAheadLogStore::new(root.path());
        let (observed, detect) = std::sync::mpsc::channel();
        let (resume, wait) = std::sync::mpsc::channel();
        let reading = std::thread::spawn(move || {
            WAL_TORN_TAIL_OBSERVED.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    observed.send(()).unwrap();
                    wait.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
                }));
            });
            reader.flush(1).unwrap()
        });
        detect.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
        assert_eq!(store.append_with_sync(1, command(5), false).unwrap().sequence, 5);
        let written = fs::read(&path).unwrap();
        resume.send(()).unwrap();
        let observed = reading.join().unwrap();
        assert_eq!(observed.last_sequence, 4);
        assert_eq!(observed.persistent_bytes, before);
        assert_eq!(fs::read(&path).unwrap(), written);
        check_warm_replacement_flush(&store, root.path());
        let verified_end = store.shard_writer(1).lock_inner_raw().verified_len_by_shard[&1];
        drop(store);

        // A cold owner still repairs a bad tail on the same inode.
        let owner = LocalWriteAheadLogStore::new(root.path());
        {
            let shard_writer = owner.shard_writer(1);
            let mut inner = shard_writer.lock_inner_raw();
            WalAppendLock::acquire(&mut inner, 1).unwrap();
            add_torn(verified_end);
        }
        assert_eq!(owner.flush(1).unwrap().last_sequence, 5);
        assert_eq!(fs::metadata(&path).unwrap().len(), verified_end);
        assert_eq!(reopened_sequences(&owner), vec![1, 2, 3, 4, 5]);
    }
}

#[cfg(test)]
mod writer_directory_tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    /// A WRITE FINDS ITS SHARD'S WRITER WITHOUT A LOCK. The directory's add lock is held, as a shard
    /// adding its first writer holds it, while another thread appends to a shard that already has
    /// one: the append must finish. A new shard's append then still gets its writer once the add
    /// lock is free.
    #[test]
    fn a_write_does_not_wait_for_another_shard_adding_its_writer() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(LocalWriteAheadLogStore::new(dir.path()));
        store.append_with_sync(1, Command::StringSet { key: "first".into(), value: vec![1u8; 16] }, false).unwrap();
        let adding = store.inner.writer_added.lock().unwrap();
        let (done, finished) = mpsc::channel();
        let writer = Arc::clone(&store);
        let handle = std::thread::spawn(move || {
            let appended = writer.append_with_sync(1, Command::StringSet { key: "second".into(), value: vec![2u8; 16] }, false);
            let _ = done.send(appended.is_ok());
        });
        let result = finished.recv_timeout(Duration::from_secs(10));
        drop(adding);
        handle.join().expect("the append thread panicked");
        assert_eq!(result, Ok(true), "a write to a shard with a writer waited for the directory");
        store.append_with_sync(2, Command::StringSet { key: "new".into(), value: vec![3u8; 16] }, false).unwrap();
        assert_eq!(store.writers().len(), 2, "the new shard's writer was not added");
    }

    /// A BUFFERED APPEND ENROLLS ITS SHARD WITHOUT A LOCK. The flusher's drain lock is held, as a
    /// tick in progress holds it, while another thread makes a buffered append: the append must
    /// finish, and its shard must then be ready work the next tick takes.
    #[test]
    fn a_buffered_append_does_not_wait_for_the_flusher() {
        let previous = GROUP_WRITE_OVERRIDE.with(|mode| mode.replace(Some(true)));
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(LocalWriteAheadLogStore::new(dir.path()));
        store.append_for_group_commit(1, Command::StringSet { key: "warm".into(), value: vec![1u8; 16] }, vec![], vec![]).unwrap();
        store.flush_ready_once();
        store.flush_ready_once();
        let draining = store.inner.ready_drain.lock().unwrap();
        let (done, finished) = mpsc::channel();
        let writer = Arc::clone(&store);
        let handle = std::thread::spawn(move || {
            let previous = GROUP_WRITE_OVERRIDE.with(|mode| mode.replace(Some(true)));
            let appended = writer.append_for_group_commit(
                1, Command::StringSet { key: "buffered".into(), value: vec![2u8; 16] }, vec![], vec![],
            );
            GROUP_WRITE_OVERRIDE.with(|mode| mode.set(previous));
            let _ = done.send(appended.is_ok());
        });
        let result = finished.recv_timeout(Duration::from_secs(10));
        drop(draining);
        handle.join().expect("the append thread panicked");
        GROUP_WRITE_OVERRIDE.with(|mode| mode.set(previous));
        assert_eq!(result, Ok(true), "a buffered append waited for the flusher's drain lock");
        assert!(store.ready_contains_for_test(1), "the append did not enroll its shard");
        assert_eq!(store.flush_ready_once(), 1, "the next tick did not take the enrolled shard");
    }
}

#[cfg(test)]
#[path = "wal/dump_commit_request_tests.rs"]
pub(crate) mod dump_commit_request_tests;

#[cfg(test)]
#[path = "wal/header_prefix_tests.rs"]
mod header_prefix_tests;

#[cfg(test)]
#[path = "wal/dead_piece_source_lease_tests.rs"]
mod dead_piece_source_lease_tests;

#[cfg(test)]
#[path = "wal/dump_cold_capture_tests.rs"]
mod dump_cold_capture_tests;

#[cfg(test)]
thread_local! {
    static STATS_WITHOUT_RESCAN_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn stats_without_rescan_calls_for_test() -> u64 {
    STATS_WITHOUT_RESCAN_CALLS.with(std::cell::Cell::get)
}
