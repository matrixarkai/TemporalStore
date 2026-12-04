// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use thiserror::Error;

mod background_flush;
mod catalog_prefix_gc;
mod active_validation;
#[path = "index_log/pressure_continuation.rs"]
mod pressure_continuation;
pub(crate) use pressure_continuation::PressureStep;
#[cfg(test)]
pub(crate) use pressure_continuation::BEFORE_PRESSURE_READ;
mod recovery_publication;
mod live_share;
mod storage;
#[cfg(test)]
mod published_handles_tests;
#[cfg(test)]
mod cold_meta_tests;
pub(crate) use live_share::{live_share, AppendedItemTotals, LiveShare};
pub(crate) use storage::truncation_mark_path;
use storage::{read_truncation_mark, write_truncation_mark};
use storage::{
    active_index_log, index_log_path, index_log_segment_paths, index_log_total_bytes,
    sealed_index_log_path, sealed_index_log_span, sync_parent_dir, sync_parent_dir_observed,
    CapturedPieceIdentity, IndexSegmentSpan, StorageFile, StorageMetadata, INDEX_LOG_SUFFIX,
    INDEX_SEGMENT_UNREFLECTED, LEGACY_INDEX_LOG_SUFFIX,
};
pub use storage::{serve_index_log_from_object_store, stop_serving_index_log};
pub(crate) use catalog_prefix_gc::{CatalogIndexGc, CatalogPrefixStep, IndexPrefixCut, PreparedCatalogPrefix};
pub(crate) use active_validation::{ActiveValidationStep, PreparedActiveValidation};
#[cfg(test)]
pub(crate) use active_validation::{BEFORE_ACTIVE_SCAN, BEFORE_ACTIVE_FD_DROP, BEFORE_SURVIVOR_BARRIER};
#[cfg(test)]
pub(crate) use recovery_publication::{BEFORE_RECOVERY_METADATA_ADOPTION, take_recovery_metadata_adoptions_for_test};
#[cfg(test)]
pub(crate) use catalog_prefix_gc::{take_prefix_work_for_test, BEFORE_PREFIX_SCAN};

use crate::block_store::ElementEntry;
use crate::types::ShardId;

#[path = "index_log_compression_policy.rs"]
mod compression_policy;
#[path = "index_log/apply_mode.rs"]
mod apply_mode;
pub use apply_mode::IndexDeltaApplyMode;

/// Counters for the scale probes, tests only.
///
/// Every quantity here is a COUNT, not a duration. This box sits between load 2 and load 30 for
/// hours at a time, and a duration taken on it says as much about the neighbours as about the
/// code -- the same round has been measured at 490 ms and at 1,077 ms. A count does not move.
///
/// Each counter sits where EVERY path through the thing it counts must pass:
/// `index_log_segment_paths` is the only enumeration of a shard's pieces, and the frame counter
/// is incremented before the whitespace `continue` rather than after it, so a frame skipped by
/// the fold is still a frame the fold read.
///
/// Process-global, so the probes that read them require `--test-threads=1` -- which is how this
/// suite is run. Each probe resets immediately before the call it measures.
#[cfg(test)]
pub(crate) mod probe {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Mutex;

    use crate::types::ShardId;

    /// Calls to [`super::index_log_segment_paths`] -- one directory listing each.
    pub(crate) static DIR_LISTINGS: AtomicU64 = AtomicU64::new(0);
    /// Piece paths those listings HANDED BACK, summed. This is the per-piece quantity: every
    /// caller of the enumeration then stats, opens or compares each path it got.
    pub(crate) static PIECE_PATHS: AtomicU64 = AtomicU64::new(0);
    /// Frames [`super::LocalIndexLogStore::for_each_delta_record`] read off disk.
    pub(crate) static FOLD_FRAMES_READ: AtomicU64 = AtomicU64::new(0);
    /// Sealed pieces that fold DECLINED TO OPEN because their name said the dumped base
    /// already reflects every record in them.
    ///
    /// Counted only under [`super::LocalIndexLogStore::for_each_delta_record_above_anchor`],
    /// which is the load-path fold. Every other walk passes anchor 0 and declines nothing, so a
    /// zero here from those callers is the right answer rather than a silent one.
    pub(crate) static FOLD_PIECES_DECLINED: AtomicU64 = AtomicU64::new(0);
    /// Times an append actually asked the filesystem to create the log directory -- one
    /// `mkdir` and, when it returns `EEXIST`, one `statx` behind it.
    pub(crate) static APPEND_ROOT_CREATES: AtomicU64 = AtomicU64::new(0);
    /// Times an append resolved WHICH FILE the shard's log is being written to. Each pass is
    /// at least one `statx`, and the append used to make two of them per record.
    pub(crate) static APPEND_PATH_PROBES: AtomicU64 = AtomicU64::new(0);
    /// Entries to the post-dump sweep,
    /// [`super::LocalIndexLogStore::gc_reflected_before_anchor`] -- counted on the FIRST line of
    /// the function, before any early return, so a shard with no log on disk is still an entry.
    ///
    /// Which of the two sweeps a deployment actually drives is otherwise argued rather than
    /// measured, and an argument about a cadence is exactly the shape that has been wrong here.
    pub(crate) static SWEEP_ENTRIES_POST_DUMP: AtomicU64 = AtomicU64::new(0);
    /// Entries to the budgeted sweep,
    /// [`super::LocalIndexLogStore::gc_before_sequence_limited`], on the same terms.
    pub(crate) static SWEEP_ENTRIES_BUDGETED: AtomicU64 = AtomicU64::new(0);
    /// Frames either sweep READ off the piece being written.
    ///
    /// This is the quantity a per-round entry budget does NOT touch: both loops read the piece
    /// to the end whatever the budget says, because the budget decides which side of the rewrite
    /// a record lands on rather than whether the loop continues.
    pub(crate) static SWEEP_FRAMES_READ: AtomicU64 = AtomicU64::new(0);
    /// Frames either sweep COPIED into the rewritten piece.
    ///
    /// Counted where the bytes are written, not from `retained.len()`: a change that builds the
    /// retained list correctly and then writes something else leaves the list untouched.
    pub(crate) static SWEEP_FRAMES_COPIED: AtomicU64 = AtomicU64::new(0);
    thread_local! {
        pub(crate) static KEEP_SWEEP_PAYLOADS_FOR_PLANT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        pub(crate) static SWEEP_PAYLOAD_BYTES_PEAK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// Logical raw-frame bytes held by this collector, not allocator capacity or process RSS.
    pub(crate) struct SweepPayloads {
        kept: Vec<Vec<u8>>,
        kept_bytes: usize,
        plant: bool,
    }

    impl SweepPayloads {
        pub(crate) fn new() -> Self {
            SWEEP_PAYLOAD_BYTES_PEAK.with(|peak| peak.set(0));
            Self { kept: Vec::new(), kept_bytes: 0, plant: KEEP_SWEEP_PAYLOADS_FOR_PLANT.with(std::cell::Cell::get) }
        }

        pub(crate) fn observe(&self, bytes: usize) {
            SWEEP_PAYLOAD_BYTES_PEAK.with(|peak| peak.set(peak.get().max(self.kept_bytes + bytes)));
        }

        pub(crate) fn keep_for_plant(&mut self, payload: Vec<u8>) {
            if self.plant {
                self.kept_bytes += payload.len();
                self.kept.push(payload);
            }
        }
    }
    /// How many times a shard's truncation mark moved.
    pub(crate) static TRUNCATION_MARK_MOVES: AtomicU64 = AtomicU64::new(0);
    /// The sequences a sweep removed from the piece being written, in the order it decided them.
    ///
    /// ARMED EXPLICITLY, for the same reason [`FOLD_DECISIONS`] is: the scale fixtures measure
    /// what a sweep holds at tens of thousands of records, and a Vec that grows with the corpus
    /// would be measured along with it.
    pub(crate) static SWEEP_REMOVED_ARMED: AtomicBool = AtomicBool::new(false);
    pub(crate) static SWEEP_REMOVED: Mutex<Vec<(ShardId, u64)>> = Mutex::new(Vec::new());
    /// Appends that COMPLETED, counted beside the stream's write counter at all three append sites --
    /// so it is incremented while the appender holds the very lock a sweep takes.
    pub(crate) static APPENDS_COMPLETED: AtomicU64 = AtomicU64::new(0);
    /// [`APPENDS_COMPLETED`] as a sweep read it at the moment it took the lock, and again at the
    /// last statement before it dropped it.
    ///
    /// The difference is how many appends landed WHILE the sweep held the lock, with no timing in
    /// it: not "few", not "few relative to a control window", but a number that is 0 if the lock
    /// is held and climbs the moment it is not. The ratio this replaces was load-dependent --
    /// 485x on an idle box and 11x on a busy one, off the same code.
    pub(crate) static SWEEP_APPENDS_AT_LOCK: AtomicU64 = AtomicU64::new(0);
    pub(crate) static SWEEP_APPENDS_AT_RELEASE: AtomicU64 = AtomicU64::new(0);

    /// Takes the two readings above. Declared AFTER the lock guard so it drops BEFORE it, which
    /// is what makes the second reading a reading taken while the lock is still held.
    pub(crate) struct SweepLockSpan;

    impl SweepLockSpan {
        pub(crate) fn new() -> Self {
            SWEEP_APPENDS_AT_LOCK.store(APPENDS_COMPLETED.load(Ordering::SeqCst), Ordering::SeqCst);
            SWEEP_APPENDS_AT_RELEASE
                .store(APPENDS_COMPLETED.load(Ordering::SeqCst), Ordering::SeqCst);
            SweepLockSpan
        }
    }

    impl Drop for SweepLockSpan {
        fn drop(&mut self) {
            SWEEP_APPENDS_AT_RELEASE
                .store(APPENDS_COMPLETED.load(Ordering::SeqCst), Ordering::SeqCst);
        }
    }

    pub(crate) fn appends_completed() -> u64 {
        APPENDS_COMPLETED.load(Ordering::SeqCst)
    }
    /// Appends that landed while the last sweep held the lock.
    pub(crate) fn appends_during_the_sweep_lock() -> u64 {
        SWEEP_APPENDS_AT_RELEASE
            .load(Ordering::SeqCst)
            .saturating_sub(SWEEP_APPENDS_AT_LOCK.load(Ordering::SeqCst))
    }
    /// Records the load-path fold was asked about, and what it was told.
    ///
    /// Counted inside [`super::delta_record_is_reflected_by`] rather than at the fold, so a
    /// second caller of that predicate cannot ask the question without being counted here.
    pub(crate) static FOLD_RECORDS_TESTED: AtomicU64 = AtomicU64::new(0);
    /// Of those, the ones that carry NO anchor and carry something the fold would apply, asked
    /// about by a base that anchors somewhere. This is the population #1832 and #1842 are about,
    /// met at the third site; a zero here is "the fold never saw one", not "it saw one and kept
    /// it".
    pub(crate) static FOLD_ANCHORLESS_WITH_CONTENT: AtomicU64 = AtomicU64::new(0);
    /// The per-record decision sequence, in the order the fold made it: (shard, sequence,
    /// reflected). A test compares this ELEMENT BY ELEMENT against a control, because a count
    /// is equally happy when the right number of the wrong records is kept.
    ///
    /// ARMED EXPLICITLY. The fold-cost fixtures in `index_log_scale` measure the memory the
    /// fold holds at 10,000 records; a Vec that grows with the corpus would be measured along
    /// with it. Unarmed this is one relaxed load per record and nothing else.
    pub(crate) static FOLD_DECISIONS_ARMED: AtomicBool = AtomicBool::new(false);
    pub(crate) static FOLD_DECISIONS: Mutex<Vec<(ShardId, u64, bool)>> = Mutex::new(Vec::new());
    /// The records the fold actually APPLIED, in order, as (shard, sequence).
    ///
    /// Recorded where the WORK LANDS -- after the block items are re-attached and the key-states
    /// are applied -- and not where the decision is taken. The two are separate on purpose: a
    /// change that asks the predicate and then ignores the answer leaves [`FOLD_DECISIONS`]
    /// exactly as it was, and is visible only here.
    pub(crate) static FOLD_APPLIED: Mutex<Vec<(ShardId, u64)>> = Mutex::new(Vec::new());

    /// Start recording the decision and application sequences, from empty. Put back by
    /// [`disarm_decisions`].
    pub(crate) fn arm_decisions() {
        FOLD_DECISIONS
            .lock()
            .expect("fold decision probe poisoned")
            .clear();
        FOLD_APPLIED
            .lock()
            .expect("fold decision probe poisoned")
            .clear();
        FOLD_DECISIONS_ARMED.store(true, Ordering::Relaxed);
    }

    /// Note that the fold APPLIED a record. Called from inside the fold, after the work.
    pub(crate) fn note_fold_applied(shard_id: ShardId, sequence: u64) {
        if FOLD_DECISIONS_ARMED.load(Ordering::Relaxed) {
            FOLD_APPLIED
                .lock()
                .expect("fold decision probe poisoned")
                .push((shard_id, sequence));
        }
    }

    pub(crate) fn applied() -> Vec<(ShardId, u64)> {
        FOLD_APPLIED
            .lock()
            .expect("fold decision probe poisoned")
            .clone()
    }

    pub(crate) fn disarm_decisions() {
        FOLD_DECISIONS_ARMED.store(false, Ordering::Relaxed);
    }

    pub(crate) fn decisions() -> Vec<(ShardId, u64, bool)> {
        FOLD_DECISIONS
            .lock()
            .expect("fold decision probe poisoned")
            .clone()
    }

    pub(crate) fn fold_records_tested() -> u64 {
        FOLD_RECORDS_TESTED.load(Ordering::Relaxed)
    }

    pub(crate) fn fold_anchorless_with_content() -> u64 {
        FOLD_ANCHORLESS_WITH_CONTENT.load(Ordering::Relaxed)
    }

    /// The counting half of [`super::delta_record_is_reflected_by`], kept beside the statics it
    /// moves so the predicate reads as the decision alone.
    pub(crate) fn note_fold_decision(
        record: &super::IndexDeltaRecord,
        base_anchor: u64,
        reflected: bool,
    ) {
        FOLD_RECORDS_TESTED.fetch_add(1, Ordering::Relaxed);
        if base_anchor > 0
            && record.applied_wal_sequence.is_none()
            && super::delta_record_carries_content_of(record)
        {
            FOLD_ANCHORLESS_WITH_CONTENT.fetch_add(1, Ordering::Relaxed);
        }
        if FOLD_DECISIONS_ARMED.load(Ordering::Relaxed) {
            FOLD_DECISIONS
                .lock()
                .expect("fold decision probe poisoned")
                .push((record.shard_id, record.sequence, reflected));
        }
    }

    pub(crate) fn reset() {
        DIR_LISTINGS.store(0, Ordering::Relaxed);
        PIECE_PATHS.store(0, Ordering::Relaxed);
        FOLD_FRAMES_READ.store(0, Ordering::Relaxed);
        FOLD_PIECES_DECLINED.store(0, Ordering::Relaxed);
        APPEND_ROOT_CREATES.store(0, Ordering::Relaxed);
        APPEND_PATH_PROBES.store(0, Ordering::Relaxed);
        SWEEP_ENTRIES_POST_DUMP.store(0, Ordering::Relaxed);
        SWEEP_ENTRIES_BUDGETED.store(0, Ordering::Relaxed);
        SWEEP_FRAMES_READ.store(0, Ordering::Relaxed);
        SWEEP_FRAMES_COPIED.store(0, Ordering::Relaxed);
        APPENDS_COMPLETED.store(0, Ordering::SeqCst);
        SWEEP_APPENDS_AT_LOCK.store(0, Ordering::SeqCst);
        SWEEP_APPENDS_AT_RELEASE.store(0, Ordering::SeqCst);
        SWEEP_REMOVED
            .lock()
            .expect("sweep removal probe poisoned")
            .clear();
        FOLD_RECORDS_TESTED.store(0, Ordering::Relaxed);
        FOLD_ANCHORLESS_WITH_CONTENT.store(0, Ordering::Relaxed);
        FOLD_DECISIONS
            .lock()
            .expect("fold decision probe poisoned")
            .clear();
        FOLD_APPLIED
            .lock()
            .expect("fold decision probe poisoned")
            .clear();
    }

    pub(crate) fn dir_listings() -> u64 {
        DIR_LISTINGS.load(Ordering::Relaxed)
    }
    pub(crate) fn piece_paths() -> u64 {
        PIECE_PATHS.load(Ordering::Relaxed)
    }
    pub(crate) fn fold_frames_read() -> u64 {
        FOLD_FRAMES_READ.load(Ordering::Relaxed)
    }
    pub(crate) fn fold_pieces_declined() -> u64 {
        FOLD_PIECES_DECLINED.load(Ordering::Relaxed)
    }
    pub(crate) fn append_root_creates() -> u64 {
        APPEND_ROOT_CREATES.load(Ordering::Relaxed)
    }
    pub(crate) fn append_path_probes() -> u64 {
        APPEND_PATH_PROBES.load(Ordering::Relaxed)
    }

    pub(crate) fn sweep_entries_post_dump() -> u64 {
        SWEEP_ENTRIES_POST_DUMP.load(Ordering::Relaxed)
    }
    pub(crate) fn sweep_entries_budgeted() -> u64 {
        SWEEP_ENTRIES_BUDGETED.load(Ordering::Relaxed)
    }
    pub(crate) fn sweep_frames_read() -> u64 {
        SWEEP_FRAMES_READ.load(Ordering::Relaxed)
    }
    pub(crate) fn sweep_frames_copied() -> u64 {
        SWEEP_FRAMES_COPIED.load(Ordering::Relaxed)
    }

    /// Start recording the removal sequence, from empty. Put back by [`disarm_removals`].
    pub(crate) fn arm_removals() {
        SWEEP_REMOVED
            .lock()
            .expect("sweep removal probe poisoned")
            .clear();
        SWEEP_REMOVED_ARMED.store(true, Ordering::Relaxed);
    }

    pub(crate) fn disarm_removals() {
        SWEEP_REMOVED_ARMED.store(false, Ordering::Relaxed);
    }

    /// Note that a sweep removed a record from the piece being written.
    pub(crate) fn note_sweep_removed(shard_id: ShardId, sequence: u64) {
        if SWEEP_REMOVED_ARMED.load(Ordering::Relaxed) {
            SWEEP_REMOVED
                .lock()
                .expect("sweep removal probe poisoned")
                .push((shard_id, sequence));
        }
    }

    pub(crate) fn removals() -> Vec<(ShardId, u64)> {
        SWEEP_REMOVED
            .lock()
            .expect("sweep removal probe poisoned")
            .clone()
    }
}

#[derive(Debug, Error)]
pub enum IndexLogError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    /// A committed, newline-terminated served-index-log record failed its per-record
    /// integrity envelope (framing length / SHA-256 digest) or violated delta
    /// sequence-continuity. Surfaced as data loss so the load aborts instead of silently
    /// skipping a delta (an eviction/removal recorded ONLY in the delta -- not the WAL --
    /// would otherwise be lost, resurrecting the removed point or dangling its block ref).
    #[error("index-log record integrity error: {0}")]
    Corruption(String),
    /// A binary-container record could not be decoded: an unknown codec id (written by a
    /// newer binary) or a malformed payload. Distinct from `Corruption` because the framing
    /// envelope already passed -- the bytes arrived intact and this build cannot read them.
    #[error("index-log record encoding error: {0}")]
    Encoding(String),
}

/// Marks an index-log payload as a binary container rather than JSON.
///
/// A reader never has to be told which it is holding: a JSON record starts with `{`, a
/// container with this magic. That is the same discriminator the served-index container
/// uses, and it is what lets one log file hold both shapes while a deployment rolls.
/// Codec and shape, in one byte: codec in the high nibble, shape in the low one.
///
/// This replaced a nine-byte prefix -- a seven-byte magic, a codec byte and a shape byte -- on a
/// record averaging eighty-five bytes, so a tenth of the log was a header saying what the record
/// was. The magic was a second delimiter inside an already-delimited frame: every record reaches
/// disk through `log_framing`, which writes its own marker, a length and a CRC32C, so where a
/// record starts and whether it is intact are already answered before these bytes are read.
///
/// The magic also told a binary payload from the JSON one that predated it. Nothing writes JSON
/// any more, so that question has no second answer either.
fn index_container_byte(codec: u8, shape: u8) -> u8 {
    (codec << 4) | (shape & 0x0f)
}

/// The codec and shape a container byte carries.
fn index_container_parts(byte: u8) -> (u8, u8) {
    (byte >> 4, byte & 0x0f)
}

/// Payload codec: msgpack, struct-as-map.
pub(crate) const INDEX_LOG_CODEC_MSGPACK: u8 = 1;

/// Which record shape a payload holds.
///
/// Two shapes share this log: a whole-index record and a delta. While each row was a map the
/// reader could tell them apart by the names inside, and could read one as the other by matching
/// what it recognised. Rows carry no names, and a map is not proof of shape either -- a whole-index
/// record embeds a `serde_json::Value`, which is a map whatever the rows around it are. So the
/// container says which it holds instead of the reader guessing.
///
/// WHOLE is RETIRED: nothing writes it and no reader of the log skips it. The byte stays reserved so
/// the value 0 is never given another meaning, and tests that need a payload under an unassigned
/// shape still name it.
pub(crate) const INDEX_LOG_SHAPE_WHOLE: u8 = 0;
pub(crate) const INDEX_LOG_SHAPE_DELTA: u8 = 1;

/// The compaction anchor: which index a log position describes, without embedding it.
///
/// It used to be written as JSON, with the digest spelled out as 64 hex characters -- the only
/// thing in this log that was not binary, and the reason the reader had to keep a JSON path at
/// all. Its first two elements are the shard and the sequence, which is what the tail scan reads
/// and all it reads.
///
/// AND THE DIGEST IS NOW ACTUALLY RAW BYTES, which this note claimed before it was true. It carried
/// `bytes_serde` -- the JSON base64 codec -- on a msgpack path, so the 32 bytes were written as 46:
/// 44 base64 characters and a length prefix, against 34 for a `bin` string. Measured by
/// `what_the_durable_byte_encodings_cost` and corrected by pointing the field at
/// `bytes_serde::binary`. An anchor written the old way still loads, because the decoder was always
/// the same visitor and it accepts all three spellings.
pub(crate) const INDEX_LOG_SHAPE_ANCHOR: u8 = 2;

/// A bucket dump: what one dump wrote for ONE routing bucket -- the blocks and per-key state of the
/// keys it captured dirty there -- and the WAL sequence that capture reflects for the bucket.
///
/// Its own shape, so no delta walk, sweep or fold can take it for a per-command delta. Its first
/// two values are the shard and the sequence like every record's, and its next two are the bucket
/// and its dumped sequence, so a reader can tell which bucket a record speaks for, and how far,
/// from its head alone. Position four is always empty: it is where a delta keeps its applied WAL
/// sequence, and a bucket dump must never advance a whole-shard anchor.
pub(crate) const INDEX_LOG_SHAPE_BUCKET_DUMP: u8 = 3;

/// The record behind [`INDEX_LOG_SHAPE_BUCKET_DUMP`], positional.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "K: crate::engine::key_state_wire::KeyStateBlob",
    deserialize = "K: crate::engine::key_state_wire::KeyStateBlob"
))]
pub struct BucketDumpRecord<K = serde_json::Value> {
    pub shard_id: ShardId,
    pub sequence: u64,
    pub routing_bucket: u32,
    pub dumped_wal_sequence: u64,
    /// Always `None`; see [`INDEX_LOG_SHAPE_BUCKET_DUMP`].
    pub applied_wal_sequence: Option<u64>,
    pub items: Vec<IndexItem>,
    #[serde(with = "crate::engine::key_state_wire::blobs")]
    pub key_states: Vec<K>,
}

/// What a dump hands [`LocalIndexLogStore::append_bucket_dumps`] for one bucket.
#[derive(Debug, Clone)]
pub struct BucketDump {
    pub routing_bucket: u32,
    pub dumped_wal_sequence: u64,
    pub items: Vec<IndexItem>,
    pub key_states: Vec<KeyState>,
}

/// What an anchor says: the index it identifies, by digest and length.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IndexAnchorRecord {
    pub shard_id: ShardId,
    pub sequence: u64,
    #[serde(with = "crate::bytes_serde::binary")]
    pub index_sha256: Vec<u8>,
    pub index_len: u64,
}

/// Payload codec: msgpack, struct-as-map, zstd-compressed.
///
/// The index log is the largest durable tier on an ingest-heavy store and almost all of it
/// is text: object keys repeated thousands of times and ids written as decimal digits.
/// Measured on a one-box log of 14.4 MB: 24.8% of the bytes were long decimal ids and the
/// six most repeated key strings were another 20%, and the whole file compressed 11.1x.
///
/// Reading this codec is unconditional. The writer is opt-in and
/// can be disabled explicitly. A binary without codec support refuses it as unknown rather
/// than misreading it; disabling future compression does not rewrite existing records.
pub(crate) const INDEX_LOG_CODEC_MSGPACK_ZSTD: u8 = 2;

/// Payload codec: the protobuf schema of the design being followed, in its superset form
/// ([`crate::index_log_wire`]), for the DELTA shape only.
///
/// READER FIRST, AS EVERY CODEC HERE HAS BEEN. Reading it is unconditional; WRITING it is gated by
/// [`index_log_protobuf_enabled`], off by default -- the same shape codec 2 uses, and for the same
/// reason. A store can therefore be rolled forward to a build that reads it before any build is
/// asked to emit it, and a build older than this one refuses the id as an unknown codec rather than
/// misreading it, which is what the container byte is for.
///
/// (This said "nothing in this build writes it" after the writer had landed.
/// `encode_delta_protobuf_into` is reached from the delta append whenever that flag is on, so the
/// sentence described the build it was written for and not this one.)
///
/// Decoded by converting to the record and then taking the same msgpack path every other codec
/// ends in, so a reader of any type that reads a delta record reads this one, and there is exactly
/// one place the record's meaning is decided.
pub(crate) const INDEX_LOG_CODEC_PROTOBUF: u8 = 3;

/// The single place an index-log record becomes payload bytes.
///
/// Both append paths go through here so the whole-index record and the delta record cannot
/// drift into different shapes -- the reader tells them apart by their fields, which only
/// works while both are encoded the same way.
/// Compression remains opt-in; its level and minimum record size are configurable.
///
/// Reading codec 2 is unconditional; only writing it is gated, so a store can be rolled
/// forward and back without a migration.
fn index_log_compression_policy() -> compression_policy::CompressionPolicy {
    compression_policy::CompressionPolicy::from_env()
}

/// Whether new DELTA records are written in the protobuf codec. OFF by default.
///
/// Reading codec 3 is unconditional ([`decode_index_payload`]); only writing it is gated, exactly as
/// compression is, so a store can be rolled forward and back without a migration. Only the delta
/// append reads this: the whole-index and anchor records stay as they are, and a log may hold a
/// mixture.
///
/// IT COSTS SPACE, so this exists to emit the followed schema and not to save bytes: measured on a
/// delta record carrying eight block items, this codec is 595 bytes against 550 for the positional
/// msgpack it replaces -- about 8% more -- because a tag costs a byte per present field and a
/// position costs nothing. The measurement and that reasoning are recorded at the positional
/// encoder below. Turning this on is a deliberate size cost, not a tuning knob.
pub(crate) fn index_log_protobuf_enabled() -> bool {
    #[cfg(test)]
    if PROTOBUF_WRITER_ON_THIS_THREAD.with(|flag| flag.get()) {
        return true;
    }
    matches!(
        std::env::var("TS_INDEX_LOG_PROTOBUF_ENABLED")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// A test's way to turn the protobuf writer on for ITS OWN THREAD, without touching the process
/// environment that every other test in the binary shares. `append_delta` runs on the caller's
/// thread, so a thread-local reaches exactly the appends the test makes.
#[cfg(test)]
thread_local! {
    pub(crate) static PROTOBUF_WRITER_ON_THIS_THREAD: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// One delta record as protobuf payload bytes: the container byte for codec 3, then the message.
fn encode_delta_protobuf_into<K: crate::engine::key_state_wire::KeyStateBlob>(
    record: &IndexDeltaRecord<K>,
    out: &mut Vec<u8>,
) -> Result<(), IndexLogError> {
    out.clear();
    out.push(index_container_byte(INDEX_LOG_CODEC_PROTOBUF, INDEX_LOG_SHAPE_DELTA));
    out.extend_from_slice(
        &crate::index_log_wire::encode_delta_record(record).map_err(IndexLogError::Encoding)?,
    );
    Ok(())
}

/// The same encoding, into a buffer the caller owns and reuses.
///
/// [`encode_index_payload`] built the record in one vector and then copied the whole thing into a
/// second one so that a single container byte could go in front of it -- a full copy of every
/// record appended, thrown away immediately. Measured on a one-item delta record, that encode was
/// 5.99 allocations and 211 bytes per record, against 80.98 bytes of record.
///
/// The container byte goes in FIRST here and the serializer writes after it, so there is no second
/// buffer and nothing to copy. The buffer is CLEARED and not appended to, keeping its capacity,
/// which is what takes the growth out of a steady stream of appends: the write-ahead log's
/// `encode_scratch` is the same arrangement for the same reason.
///
/// The BYTES ARE UNCHANGED, and that is the binding constraint on this function: it writes the
/// same container byte, the same msgpack, and the same compressed form under the same two
/// conditions. `the_two_index_payload_encoders_agree_byte_for_byte` holds the two against each
/// other over every record shape this log writes.
pub(crate) fn encode_index_payload_into<T: serde::Serialize>(
    record: &T,
    shape: u8,
    out: &mut Vec<u8>,
) -> Result<(), IndexLogError> {
    out.clear();
    out.push(index_container_byte(INDEX_LOG_CODEC_MSGPACK, shape));
    let mut serializer = rmp_serde::Serializer::new(&mut *out);
    if let Err(error) = serde::Serialize::serialize(record, &mut serializer) {
        // REFUSED, NOT WRITTEN AS JSON. This used to fall through to `serde_json::to_writer`, on
        // the stated ground that "an encode failure must not cost the record ... the reader still
        // takes it". The reader does NOT: `decode_index_payload` reads the first byte as a
        // container byte, a JSON record starts with `{` (0x7B), which is codec 7, and codec 7 is
        // refused by name. So the fallback wrote a record this build cannot read back, framed
        // and checksummed like a good one, and the loss surfaced at the next load rather than at
        // the append that caused it. An error here is the append failing where it happened.
        //
        // The buffer comes back EMPTY, never half a record, so a caller that ignores the error
        // and reuses the buffer cannot frame a torn payload.
        out.clear();
        return Err(IndexLogError::Encoding(format!(
            "index-log record could not be packed: {error}"
        )));
    }
    // `out` is the container byte plus the packed record, so the packed length -- the number the
    // two conditions below are written in terms of -- is one less than it.
    let packed_len = out.len() - 1;
    let compression = index_log_compression_policy();
    if compression.should_compress(packed_len) {
        if let Ok(squeezed) = zstd::stream::encode_all(&out[1..], compression.level()) {
            // Only when it actually helps, and the comparison is between the PACKED forms,
            // exactly as it was: both shapes carry one container byte, so comparing `squeezed`
            // against `packed_len` and comparing the two whole payloads are the same test.
            if squeezed.len() < packed_len {
                out.clear();
                out.push(index_container_byte(INDEX_LOG_CODEC_MSGPACK_ZSTD, shape));
                out.extend_from_slice(&squeezed);
            }
        }
    }
    Ok(())
}

pub(crate) fn encode_index_payload<T: serde::Serialize>(
    record: &T,
    shape: u8,
) -> Result<Vec<u8>, IndexLogError> {
    // Struct-as-ARRAY: positional, with no field name written anywhere. `Serializer::new`
    // without `.with_struct_map()` is the compact form, and the rest of this comment only makes
    // sense that way -- `IndexRecordHead` takes the FIRST TWO VALUES of a record and ignores
    // whatever follows, which is a thing you can only do to an array.
    //
    // (This said "struct-as-MAP, not struct-as-array" while doing the opposite. On a durable
    // format that is not a typo: a reader who believes records are self-describing maps will
    // reorder or insert a field, and every record ever written then decodes into the wrong
    // fields with no error anywhere.)
    //
    // What makes positional safe is that nothing is ever skipped: every record writes every
    // field, so a position always means the same thing. That is the rule to keep. Adding a
    // field means adding it at the END and never reordering what precedes it.
    //
    // It is also why this encoding is SMALLER than the tagged alternative rather than larger.
    // Measured on a delta record carrying eight block items: 550 bytes here against 595 as
    // protobuf, because a tag costs a byte per present field and a position costs nothing.
    let mut packed = Vec::new();
    // Values in field order, for the record as well as for the rows inside it: nothing written
    // here spells a field name.
    let mut serializer = rmp_serde::Serializer::new(&mut packed);
    if let Err(error) = serde::Serialize::serialize(record, &mut serializer) {
        // REFUSED, NOT WRITTEN AS JSON. See `encode_index_payload_into`: the JSON this used to
        // return carries no container byte, and `decode_index_payload` refuses it as codec 7.
        return Err(IndexLogError::Encoding(format!(
            "index-log record could not be packed: {error}"
        )));
    }
    let compression = index_log_compression_policy();
    if compression.should_compress(packed.len()) {
        if let Ok(squeezed) = zstd::stream::encode_all(packed.as_slice(), compression.level()) {
            // Only when it actually helps: a record that does not compress would otherwise pay
            // the frame overhead for nothing.
            if squeezed.len() < packed.len() {
                let mut out = Vec::with_capacity(squeezed.len() + 1);
                out.push(index_container_byte(INDEX_LOG_CODEC_MSGPACK_ZSTD, shape));
                out.extend_from_slice(&squeezed);
                return Ok(out);
            }
        }
    }
    let mut out = Vec::with_capacity(packed.len() + 1);
    out.push(index_container_byte(INDEX_LOG_CODEC_MSGPACK, shape));
    out.extend_from_slice(&packed);
    Ok(out)
}

/// The single place index-log payload bytes become a record, whatever wrote them.
///
/// Every decode site goes through here. The previous attempt at a binary served index failed
/// because its decoders were scattered and could not move together; this file has four decode
/// sites and they move as one.
pub(crate) fn decode_index_payload<T: serde::de::DeserializeOwned>(payload: &[u8]) -> Result<T, IndexLogError> {
    let Some((container, body)) = payload.split_first() else {
        return Err(IndexLogError::Encoding(
            "index-log record has no container byte".to_string(),
        ));
    };
    let (codec, shape) = index_container_parts(*container);
    match codec {
        INDEX_LOG_CODEC_PROTOBUF => {
            if shape != INDEX_LOG_SHAPE_DELTA {
                return Err(IndexLogError::Encoding(format!(
                    "the protobuf codec carries delta records only, not shape {shape}"
                )));
            }
            let record = crate::index_log_wire::decode_delta_record(body)
                .map_err(IndexLogError::Encoding)?;
            let mut packed = Vec::new();
            serde::Serialize::serialize(&record, &mut rmp_serde::Serializer::new(&mut packed))
                .map_err(|error| IndexLogError::Encoding(error.to_string()))?;
            rmp_serde::from_slice(&packed)
                .map_err(|error| IndexLogError::Encoding(error.to_string()))
        }
        INDEX_LOG_CODEC_MSGPACK => rmp_serde::from_slice(body)
            .map_err(|error| IndexLogError::Encoding(error.to_string())),
        INDEX_LOG_CODEC_MSGPACK_ZSTD => {
            let plain = zstd::stream::decode_all(body)
                .map_err(|error| IndexLogError::Encoding(error.to_string()))?;
            rmp_serde::from_slice(&plain)
                .map_err(|error| IndexLogError::Encoding(error.to_string()))
        }
        other => Err(IndexLogError::Encoding(format!(
            "unknown index-log payload codec {other}"
        ))),
    }
}

impl From<crate::log_framing::FramingError> for IndexLogError {
    fn from(err: crate::log_framing::FramingError) -> Self {
        IndexLogError::Corruption(err.0)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct IndexLogRecord {
    #[serde(rename = "s")]
    pub shard_id: ShardId,
    #[serde(rename = "q")]
    pub sequence: u64,
    // Default so a delta-record line (which carries `items`/`meta` but no `index`) still
    // parses as an IndexLogRecord for the sequence-tail scan (`last_sequence_at`), which
    // only reads `.sequence`. Whole-index records always carry `index`.
    #[serde(default)]
    pub index: serde_json::Value,
}

/// Kind of a single delta item in the append-only served-index log. A write emits a
/// bounded set of these (the blocks/objects it touched), so the log grows by O(delta)
/// per write instead of O(store). Follows the on-disk item taxonomy: a block item is a
/// concrete block-index entry change, an OBJECT item is an object-level change (e.g. a
/// TTL-only or whole-object tombstone), and a META item carries the compaction anchor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexItemKind {
    #[serde(rename = "block")]
    Block,
    #[serde(rename = "object")]
    Object,
    #[serde(rename = "meta")]
    Meta,
}

impl Default for IndexItemKind {
    fn default() -> Self {
        IndexItemKind::Block
    }
}

/// One delta item: the smallest change to the served index a write can produce. The
/// field set is the native Rust page-index projection -- `routing_bucket`/`page_ref_key`
/// locate the entry in the bucket map, and `address`/`size`/`in_log`/`deleted`/`model_id`/
/// `object_id`/`page_id` mirror the durable block metadata so replay reconstructs the same
/// `BlockIndex` the whole-index serialization would have produced. `deleted` is a
/// tombstone: replaying it removes the entry.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(from = "IndexItemRow")]
pub struct IndexItem {
    #[serde(
        rename = "k",
        default,
        serialize_with = "item_kind_as_number",
        deserialize_with = "item_kind_either_shape"
    )]
    pub kind: IndexItemKind,
    #[serde(rename = "rb", default)]
    pub routing_bucket: u32,
    /// The block handle. A `String` in this struct, a NUMBER on the wire whenever it holds one.
    ///
    /// It is a `u64` everywhere else -- `BlockLookupRef::page_ref_key` is one, and the write path
    /// stringifies it on the way in. As decimal text it was 20 bytes of a 161-byte item, 12.4%;
    /// as a number it is about nine.
    ///
    /// Both halves have landed. `block_ref_key_as_number_when_it_is_one` parses the string and
    /// serializes a `u64` when it parses, falling back to a string when it does not; the reader
    /// takes either shape, because records written before the writer half exist on disk and are
    /// not going to rewrite themselves.
    ///
    /// (This said "Nothing writes a number yet" while sitting directly above the serializer that
    /// writes one. That order was right when the reader half landed alone -- a writer emitting a
    /// number to a reader expecting a string would have been refused outright by msgpack rather
    /// than degrading -- and the sentence outlived the sequencing it described. On a durable
    /// format a stale claim about what is on the wire is the kind that gets acted on: the same
    /// file's encoder comment claimed struct-as-map while calling the array form.)
    #[serde(
        rename = "pk",
        default,
        deserialize_with = "block_ref_key_either_shape",
        serialize_with = "block_ref_key_as_number_when_it_is_one",
    )]
    pub block_ref_key: String,
    /// SHARED WITH THE RESIDENT ENTRY, which holds this same text as an `Arc<str>`. A
    /// `String` spends a capacity word on a value that is never grown in place.
    #[serde(rename = "ok", default)]
    pub object_key: std::sync::Arc<str>,
    #[serde(
        rename = "mi",
        default,
        serialize_with = "model_id_as_number_when_it_is_known",
        deserialize_with = "model_id_either_shape"
    )]
    pub model_id: String,
    #[serde(rename = "oi", default)]
    pub object_id: u64,
    /// WHERE THE ELEMENT LIVES -- the SHARED payload, the same struct the resident model map
    /// holds as its level-2 value.
    ///
    /// # WHY FOUR FIELDS BECAME ONE
    ///
    /// This row used to carry `address`, `size`, `in_log` and `block_id` side by side, and three
    /// of those were DERIVATIONS of the first: `size` is `address.length()`, `block_id` is
    /// `address.block_id()`, and `in_log` is `address.block_id().is_none()`. Both builders said so
    /// in their own code -- one of them filled `in_log` by calling `BlockIndex::log_backed()`,
    /// which is the accessor added when the equivalent stored flag was removed from the RESIDENT
    /// entry for exactly this reason. Two spellings of one derivation, on a row, after the
    /// entry-side copy was already deleted.
    ///
    /// So they are gone as fields and computed where they are written. The payload that remains is
    /// the address, which is also what the model map's level-2 value holds -- one struct, two
    /// containers, and ONE place where the meaning of a field is defined.
    ///
    /// # AN `Option` AND NOT A DEFAULTED ENTRY
    ///
    /// `address` was an `Option` and could be absent. Collapsing an absent address into a
    /// defaulted all-zero one is the silent conflation this file refuses elsewhere: an old
    /// record's `ps` of 1 beside an `o` of 2 would land as a well-formed address for a block that
    /// is not the one that was written, and nothing would fail. So absence stays absence.
    /// `Option<ElementEntry>` is 24 bytes, exactly what `Option<BlockAddress>` was.
    ///
    /// # THE TWELVE SLOTS DID NOT MOVE
    ///
    /// Nothing here changes the wire. The index log is POSITIONAL and carries no struct version,
    /// and the format stamp cannot help, because it guards the NAMED served index. All twelve slots
    /// are still written; the three derived ones are computed in the serializer and CROSS-CHECKED
    /// in the conversion from [`IndexItemWire`], which is signal this row did not have before.
    ///
    /// # A CORRECTION: THE GUARANTEE THIS PARAGRAPH USED TO STATE DOES NOT EXIST
    ///
    /// It said a row whose LENGTH does not match the struct decoding it is REFUSED. There is no
    /// length check anywhere on this path. What refuses a mismatch is SLOT TYPING, and only where
    /// the types happen to disagree -- measured, with both arms driven: a stored twelve-slot row
    /// read by an eleven-field struct is refused with "wrong msgpack marker FixStr(2)" when slot 5
    /// holds a name and "invalid type: unit value, expected u64" when it holds nil. In both cases
    /// the shift put a string or a nil where a `u64` was expected. Nothing counted the slots.
    ///
    /// AND A ROW SHORT AT THE TAIL WAS ACCEPTED, WHICH IS WHAT [`IndexItemRow`] NOW REFUSES.
    /// Every field here carries `#[serde(default)]`, so a seq that simply ENDS EARLY had the rest
    /// filled in: measured, a row missing only its last slot decoded with `deleted: false` on a
    /// row that never said so, and a tombstone read as live is a resurrection. The TAIL was the
    /// one position where a slot leaving was silent rather than loud -- a property of position
    /// rather than of length, which is why nothing about slot typing could have caught it.
    ///
    /// THERE IS A LENGTH CHECK NOW, AND ONLY ON THE ROW. [`IndexItemRow`] reads the arity off the
    /// msgpack array header before any element is touched and refuses anything that is not
    /// [`INDEX_ITEM_SLOTS`]; measured, arities 11, 10, 9 and 8 were all accepted before it and
    /// are all refused after. The NAMED map arm is untouched, because a map has no tail to be
    /// short at. [`IndexDeltaRecord`] is deliberately left alone: its slots have GROWN at its own
    /// tail, so an older record really is short there and must keep loading.
    ///
    /// Leaving the false sentence in place beside a change that relies on slot typing would be
    /// worse than having no sentence: it is the shape that has misdirected decisions in this file
    /// before, which is why the wrong version is quoted rather than quietly replaced -- and the
    /// correction's own conclusion is restated above rather than deleted, for the same reason.
    #[serde(skip)]
    pub entry: Option<ElementEntry>,
    #[serde(rename = "d", default)]
    pub deleted: bool,
}

/// THE TWELVE SLOTS, EXACTLY AS THEY HAVE ALWAYS BEEN, for reading only.
///
/// [`IndexItem`] rides `serde(from)` over this, which is the pattern [`BlockAddress`] already uses
/// for its own wire struct. Two things fall out of it, and both are the reason it is shaped this
/// way rather than hand-written:
///
///   * BOTH SHAPES KEEP WORKING FOR FREE. The derived `Deserialize` accepts a positional row and a
///     named map, which is what the aliases below are for. Only the two msgpack paths exist today
///     and the map arm is DEFENSIVE -- there is no live JSON consumer of this row -- but a codec
///     that handles only the shape currently exercised is the kind of thing that breaks in silence
///     later, and the aliases are evidence a named shape was once read.
///   * THE CROSS-CHECK HAS SOMEWHERE TO STAND. The three derived slots are read here and compared
///     against the address in [`IndexItem::from`], rather than being dropped.
#[derive(Debug, Clone, Deserialize)]
// THE NAMED ARM REFUSES AN UNKNOWN KEY, AND IT HAS TO, because of what came off this struct.
//
// A derived `Deserialize` IGNORES a key it has no field for. The element-name slot is gone from
// this struct and from the row, so without this a stored row written as a MAP by a binary that
// still had the field would decode with its `"c"` silently thrown away -- a store that loads and
// then cannot be dumped, with no error anywhere, which is the one outcome this file refuses
// everywhere else. The POSITIONAL arm is refused by arity in [`IndexItemRow`]; this is the same
// refusal for the shape an arity cannot see.
//
// IT IS SAFE TO BE STRICT HERE AND IT WOULD NOT BE ON THE RECORD. This row's named arm is
// READ-ONLY LEGACY -- `IndexItem::serialize` is hand-written and only ever emits a sequence, so no
// writer in this crate produces a map -- and the row's slots have never GROWN. [`IndexDeltaRecord`]
// is the opposite case: its slots have grown at its tail, an older record really is short there,
// and it must stay tolerant. So the strictness goes on the row and nowhere else.
#[serde(deny_unknown_fields)]
struct IndexItemWire {
    #[serde(
        rename = "k",
        default,
        deserialize_with = "item_kind_either_shape"
    )]
    kind: IndexItemKind,
    #[serde(rename = "rb", default)]
    routing_bucket: u32,
    #[serde(
        rename = "pk",
        default,
        deserialize_with = "block_ref_key_either_shape",
    )]
    block_ref_key: String,
    #[serde(rename = "ok", default)]
    object_key: std::sync::Arc<str>,
    #[serde(
        rename = "mi",
        default,
        deserialize_with = "model_id_either_shape"
    )]
    model_id: String,
    #[serde(rename = "oi", default)]
    object_id: u64,
    #[serde(rename = "pi", default)]
    block_id: u64,
    #[serde(rename = "a", default)]
    address: Option<ElementEntry>,
    #[serde(rename = "sz", default)]
    size: u64,
    #[serde(rename = "il", default)]
    in_log: bool,
    #[serde(rename = "d", default)]
    deleted: bool,
}

// THE DROPPED-NAME COUNTER IS GONE BECAUSE A DROP IS NO LONGER POSSIBLE, and that is the whole
// difference this step makes. `STORED_ELEMENT_NAMES_DROPPED` counted stored rows whose slot 5 held
// an element name this binary had no field for: the slot was still read, the value had nowhere to
// go, and counting it was the only way the drop was visible at all. The slot is now GONE from the
// row -- eleven slots, not twelve -- and both decode arms REFUSE a row that carries one: the
// positional arm by arity in [`IndexItemRow`], the named arm by `deny_unknown_fields` on
// [`IndexItemWire`]. A refusal needs no detector, so the counter, its reader and its reset come
// off with the thing they were watching. `DERIVED_SLOT_DISAGREEMENTS` below STAYS: its subject is
// a row that still decodes.

/// How many stored rows disagreed with their own address about a derived slot.
///
/// A DETECTOR, NOT A REFUSAL. Today a row carrying `sz` that disagrees with `address.length()` is
/// accepted in silence -- `restore_size_repeat` only fills the slot when it is zero, so a
/// disagreeing non-zero value is simply kept. Turning that into a decode error would refuse rows
/// that load today, which is a bigger change than this is allowed to be. So the disagreement is
/// COUNTED where it was previously invisible, and the count is what a test can assert on.
static DERIVED_SLOT_DISAGREEMENTS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// How many derived slots have disagreed with their address since the last reset.
pub fn derived_slot_disagreements() -> usize {
    DERIVED_SLOT_DISAGREEMENTS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Reset the disagreement count, so a test measures its own rows and not another test's.
pub fn reset_derived_slot_disagreements() {
    DERIVED_SLOT_DISAGREEMENTS.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// How many positional slots a stored index-log row carries.
///
/// ONE PLACE, because [`IndexItem`]'s serializer writes this many and [`IndexItemRow`] refuses a
/// row that does not carry this many. Two spellings of one arity is how a reader comes to refuse
/// what the writer beside it just wrote.
///
/// ELEVEN, NOT TWELVE, SINCE THE ELEMENT-NAME SLOT CAME OFF. Slot 5 held the element name and
/// then, for one step, a CONSTANT NIL -- kept so that every stored row would still decode while
/// nothing read the value. A slot written on every row forever to say nothing is the dead weight a
/// pre-release format is allowed to shed, so the slot is gone and the arity moved with it.
///
/// WHAT THAT COSTS IS STATED WHERE IT IS PAID: a stored TWELVE-slot row is now REFUSED, by this
/// constant, in a message naming both arities. `engine::SHARD_INDEX_FORMAT_VERSION` moved to 13 in
/// the same step so a store written by a twelve-slot binary is rebuilt rather than read -- but the
/// stamp is NOT what refuses the row, because it guards the NAMED served index and this log has no
/// version of its own. The arity check below is.
const INDEX_ITEM_SLOTS: usize = 11;

/// THE ARITY GATE ON THE POSITIONAL ROW: a row SHORT AT ITS TAIL is refused here.
///
/// # THE DEFECT THIS CLOSES
///
/// Every slot of [`IndexItemWire`] carries `#[serde(default)]`. The NAMED map arm needs that and
/// the POSITIONAL arm must not have it: serde's derived `visit_seq` fills a slot the array never
/// reached with `Default`, so an eleven-slot row loaded as a twelve-slot one whose last slot said
/// `false`. The last slot is `deleted`. A stored TOMBSTONE therefore decoded as a LIVE row and
/// the object it had removed came back, with no error anywhere -- which is the one outcome this
/// log's replay exists to prevent. The slot before it drops `in_log`, the one before that drops
/// the whole `address`, and each is the same failure wearing another field's name.
///
/// # WHY AN ARITY MAY BE CHECKED AT ALL
///
/// Because no legitimately-written row is ever short. The positional row landed carrying twelve
/// slots and `IndexItem::serialize` has written `INDEX_ITEM_SLOTS` of them unconditionally ever
/// since: there is no `skip_serializing_if` anywhere on the row, and no older writer emitted
/// fewer.
///
/// THAT IS NOT TRUE ONE LEVEL OUT, and the difference is the whole reason this gate is on the
/// ROW and not on the record. [`IndexDeltaRecord`] has GROWN slots at its tail -- `upsert` says
/// "every record written before this field existed", and `shared_object_key` says "appended at
/// the END, which is the only safe place to add to a positional record" -- so records written by
/// an older binary really are short and must keep loading. The record's arity is not checked and
/// must not be.
///
/// # WHAT WAS ALREADY REFUSED, AND WHAT WAS NOT
///
/// `rmp_serde` compares the array header against the slots the visitor consumed and refuses what
/// is LEFT OVER -- "array had incorrect length, expected 12" -- so a row longer than this build
/// reads has always been refused. Nothing looked at the other side. This makes the two sides
/// symmetric, and that is the whole of the change.
///
/// # REFUSED, NOT PADDED
///
/// Substituting a safe value for an absent slot is the same defect with better manners: the row
/// did not say `false`, and a reader that invents an answer cannot be told from one that read a
/// real one.
///
/// # IT IS AN `Encoding` ERROR AND NOT `Corruption`, DELIBERATELY
///
/// A short row cannot be torn bytes. The msgpack array header states the arity BEFORE the
/// elements, so losing bytes off the end leaves the header still claiming twelve and the decode
/// already fails on the marker it cannot read -- and `log_framing::next_frame` refuses a torn
/// tail earlier still, returning `Ok(None)` when fewer bytes are present than the frame declares
/// and `Err` when a complete record's CRC32C disagrees. So a WELL-FORMED eleven-slot array can
/// only have been written by something that writes eleven, which is a question about shape, and
/// [`IndexLogError::Encoding`] is defined as exactly that -- a malformed payload, "distinct from
/// `Corruption` because the framing envelope already passed". `decode_index_payload` already
/// maps every serde failure there, so the class follows from where the check lives rather than
/// from a special case that could drift away from it.
///
/// # WHERE IT DOES NOT REACH
///
/// Slot 8 is the address, which is ITSELF a positional array of five
/// (`block_store::BlockAddressWire`). This gate checks the ROW's arity, not the address's: an
/// address sub-array short at its tail still loads with `generation` absent, and that field's own
/// documentation says its PRESENCE is a meaning. Same class, one struct down, not closed here.
struct IndexItemRow(IndexItemWire);

impl From<IndexItemRow> for IndexItem {
    fn from(row: IndexItemRow) -> Self {
        IndexItem::from(row.0)
    }
}

impl<'de> serde::Deserialize<'de> for IndexItemRow {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        /// Refuses to report exhaustion, so a derived `visit_seq` cannot default a slot the array
        /// never reached. The arity check below catches a short row first on every format that
        /// states an array's length up front -- msgpack does, and msgpack is the only shape this
        /// log is written in -- and this is what holds when one does not.
        struct EverySlotPresent<A>(A);

        impl<'de, A> serde::de::SeqAccess<'de> for EverySlotPresent<A>
        where
            A: serde::de::SeqAccess<'de>,
        {
            type Error = A::Error;

            fn next_element_seed<T>(&mut self, seed: T) -> Result<Option<T::Value>, Self::Error>
            where
                T: serde::de::DeserializeSeed<'de>,
            {
                match self.0.next_element_seed(seed)? {
                    Some(value) => Ok(Some(value)),
                    None => Err(<A::Error as serde::de::Error>::custom(format!(
                        "index-log row ran out of positional slots before all \
                         {INDEX_ITEM_SLOTS} were read; a missing tail slot reads back as its \
                         default, which turns a stored tombstone into a live row"
                    ))),
                }
            }

            fn size_hint(&self) -> Option<usize> {
                self.0.size_hint()
            }
        }

        struct EitherShape;

        impl<'de> serde::de::Visitor<'de> for EitherShape {
            type Value = IndexItemRow;

            fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(
                    out,
                    "an index-log row: {INDEX_ITEM_SLOTS} positional slots, or a named map"
                )
            }

            /// THE POSITIONAL ARM, WHICH IS THE ONE THAT IS STRICT.
            fn visit_seq<A>(self, seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                if let Some(slots) = seq.size_hint() {
                    if slots != INDEX_ITEM_SLOTS {
                        return Err(<A::Error as serde::de::Error>::custom(format!(
                            "index-log row carries {slots} positional slots, not \
                             {INDEX_ITEM_SLOTS}: a missing tail slot reads back as its default, \
                             which turns a stored tombstone into a live row"
                        )));
                    }
                }
                <IndexItemWire as serde::Deserialize>::deserialize(
                    serde::de::value::SeqAccessDeserializer::new(EverySlotPresent(seq)),
                )
                .map(IndexItemRow)
            }

            /// THE NAMED ARM, WHICH STAYS TOLERANT ON PURPOSE. A map has no tail to be short at:
            /// an absent key is an absent key wherever it sits, the aliases on [`IndexItemWire`]
            /// are evidence this shape was once read, and the compatibility arms in this file
            /// build their fixtures this way. Nothing here changes for it.
            fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                <IndexItemWire as serde::Deserialize>::deserialize(
                    serde::de::value::MapAccessDeserializer::new(map),
                )
                .map(IndexItemRow)
            }
        }

        deserializer.deserialize_any(EitherShape)
    }
}

impl From<IndexItemWire> for IndexItem {
    fn from(wire: IndexItemWire) -> Self {
        // THE CROSS-CHECK. Each of the three derived slots is compared against the address that
        // defines it. `size` is checked only when the row carried a value: a zero is the STRIP
        // SENTINEL -- the encoder writes it when the size equals the address length -- and not a
        // disagreement.
        if let Some(address) = wire.address.as_ref() {
            let mut disagreed = 0usize;
            if wire.size != 0 && wire.size != address.length() {
                disagreed += 1;
            }
            if wire.block_id != address.block_id().unwrap_or_default() {
                disagreed += 1;
            }
            if wire.in_log != address.block_id().is_none() {
                disagreed += 1;
            }
            if disagreed > 0 {
                DERIVED_SLOT_DISAGREEMENTS
                    .fetch_add(disagreed, std::sync::atomic::Ordering::Relaxed);
            }
        }
        Self {
            kind: wire.kind,
            routing_bucket: wire.routing_bucket,
            block_ref_key: wire.block_ref_key,
            object_key: wire.object_key,
            model_id: wire.model_id,
            object_id: wire.object_id,
            entry: wire.address,
            deleted: wire.deleted,
        }
    }
}

/// One per changed block per write, and transient -- it lives for the length of an append.
/// Pinned because it is the widest thing built per block anywhere in the engine.
///
/// WHAT THIS NUMBER IS MADE OF IS RECONSTRUCTED RATHER THAN RESTATED, by
/// `tests::what_every_byte_of_an_index_item_is_spent_on`: the eight-aligned fields come to 96
/// and the tail -- the routing bucket, the kind and the ONE remaining flag -- comes to 6, which
/// the aligner
/// rounds to 8. The probe asserts each field is really in the group it counts it in, so a field
/// that MOVES between the two fails there with the group it left.
///
/// (96, NOT 112, AND THAT IS ONE MORE DRIFT THAN THE FIVE THE NOTE AT THE END OF THIS CHAIN
/// COUNTS. This sentence said 112 while the assertion below said 104 -- and 112 plus the 8-byte
/// tail is 120, the width before the element name came off -- so the first thing a reader met
/// described the struct as it was one step ago. The arm itself has read 96 since that step; only
/// the prose lagged, which is exactly the failure the parenthetical below documents.)
///
/// THE TEST IS THE AUTHORITY, NOT THIS PARAGRAPH. It reconstructs the two groups from the
/// declaration and fails naming the group a field left, which is how the 120 below was caught
/// the moment three fields became derivations. Prose stating a width has drifted five times in
/// this area; a reconstruction has not drifted once.
///
/// AND THE TWO SPARE BYTES IN THAT TAIL ARE THE WHOLE VERDICT ON NARROWING THIS STRUCT. Seven bytes
/// of field in eight means a one-byte field added to the tail is FREE, and every narrowing inside
/// it is worth EXACTLY ZERO: the routing bucket at sixteen bits leaves five and rounds back to
/// eight, and deleting the kind and both flags outright leaves four and still rounds to eight.
/// Shedding eight bytes means taking a WHOLE WORD out of the eight-aligned group.
///
/// 152, not 160, since that `BlockAddress` then shed its `object_id` and became a derivation of the
/// terms beside it. The address is inside an `Option` here with no niche to put the discriminant
/// in, so the eight bytes that left the address take the `Option` from 32 to 24 and the item from
/// 160 to 152.
///
/// 160, not 168, since the `BlockAddress` it carries shed its `routing_bucket` and narrowed its
/// `block_id` to sixteen bits. The address is inside an `Option` here and the item is 8-aligned, so
/// the six bytes of payload that left round to one whole word -- the same step, and the same reason,
/// as in the block entry. 168, not 176, since that address merged its slab id and its offset into one
/// word; 176, not 184, since it shed its derived `generation` before that.
///
/// (THE CHAIN USED TO START AT 160 WHILE THE ASSERTION BELOW SAID 152. The step the address took
/// when its identity became derived moved this width and nothing moved the prose, so the first
/// sentence a reader met named a width this struct had not had for a release. This file has a
/// documented history of exactly that failure about its own wire format, and the same rule applies
/// to the resident one: a width chain that does not start where the assertion does is read as the
/// current width by whoever reads it next.)
const _: () = assert!(std::mem::size_of::<IndexItem>() == 104);
// BRACKETED, so 104 is EXACT and not a bound. 120 before the element name came off: the name was
// an `Option<Arc<str>>`, and `Arc<str>` is a fat pointer, so the `Option` was 16 bytes with the
// discriminant in the pointer's niche.
const _: () = assert!(std::mem::size_of::<IndexItem>() != 103);
const _: () = assert!(std::mem::size_of::<IndexItem>() != 105);

/// A field whose value is its default says nothing, and every field here carries
/// `#[serde(default)]` -- so a reader that meets an absent one fills in the same value it would
/// have read. That is what makes omitting them safe in a single step, with no ordering between
/// writers and readers: unlike a renamed field or a changed type, an absent field with a default
/// is exactly what an older reader already handles.
fn is_false(value: &bool) -> bool {
    !*value
}

/// See [`is_false`].
fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

/// Accept a block handle written either as text or as a number.
///
/// The handle is a `u64`; it has been carried as decimal text. This lets a reader consume a log
/// whose writer has moved to the number, so the writer can move whenever every reader has this.
/// Write the block-ref key as a NUMBER when it is one, and as text when it is not.
///
/// This is the second half of the two-step change the reader half landed for. The key is a `u64`
/// everywhere else and the write path stringifies it on the way in; as decimal text it was 20
/// bytes of a 161-byte item, and as a msgpack integer it is about nine.
///
/// Safe to flip because `block_ref_key_either_shape` already takes both, and it has shipped: a
/// reader that had only ever seen the string would have had msgpack refuse the type outright
/// rather than degrade, which is exactly why the reader went first.
///
/// A key that does NOT parse as a number still goes out as text, so nothing depends on the write
/// path's stringification being reversible.
impl IndexItem {
    /// Drop the composite key when the record already carries every part of it.
    ///
    /// `page_ref_key` is `block_ref_key_from_parts` of this item's own model, object key,
    /// element name and address -- measured at 43 bytes of a 176-byte record, the largest single
    /// field in the index log, and every byte of it is spelled out again in the fields beside it.
    /// A reader rebuilds it with the same function, so the log carries the parts and not the
    /// concatenation.
    ///
    /// Cleared only on an exact match. Anything the derivation does not reproduce is written as
    /// it stands, so a key that is not the composite -- the numeric handle form, for one --
    /// survives untouched.
    /// # WHAT A FORMAT STAMP DOES AND DOES NOT PROTECT HERE, AND A CORRECTION TO THIS COMMENT
    ///
    /// Written down because the natural assumption is that a stored-shape change is made safe by
    /// bumping `SHARD_INDEX_FORMAT_VERSION`, and because the first version of this comment got the
    /// consequence WRONG in a way that read as rigorous. Both halves are kept, because the error is
    /// the more useful half.
    ///
    /// THE SHAPE OF THE HAZARD, which is real. A stamp protects a change to how bytes are LAID OUT.
    /// It cannot protect a change to how an OMITTED value is RECONSTRUCTED, because the fallback is
    /// the reconstructor: `persistence.rs` refuses an index whose stamp is below the constant and
    /// falls back to replay, and replay is where `restore_block_ref_key_repeat` rebuilds the key this
    /// function omitted, from these same eight parts. A bump sends such a record down that path
    /// rather than shielding it from it.
    ///
    /// THE PRECONDITION THAT WAS MISSING, AND IT IS THE WHOLE POINT. That only bites WHEN SOMETHING
    /// DOWNSTREAM READS THE RECONSTRUCTION. Here nothing does. `fold_delta_block_items` is the only
    /// thing that turns index-log items into blocks, and it never mentions `block_ref_key`: it builds a
    /// `BlockIndex` from the item's own fields and hands it to `BlockIndexMap::insert`, which
    /// ALLOCATES the handle the map is keyed by. `persistence.rs` does not mention the field at all.
    /// Driven: a record whose handle was OMITTED, and a record carrying a handle that is no derivation
    /// of anything, BOTH load and serve -- filed, WAL-resident, slab, offset and length intact.
    ///
    /// SO THE CLAIM THIS COMMENT USED TO MAKE IS FALSE: that removing `element_name` would make every
    /// already-stripped record rebuild a different key and resolve a durably acknowledged write to
    /// MISSING, needing a migration no stamp could buy. It reasoned from "the field is an input to a
    /// derivation whose output is stored" to "changing it corrupts stored data", and never asked
    /// whether anything reads the output. Every step was true; the conclusion was not.
    ///
    /// `element_name` WAS BLOCKED FOR A SECOND AND STRONGER REASON, AND THE BLOCK IS DISCHARGED --
    /// recorded rather than deleted, because the condition it named is exactly what lifted it. The
    /// paragraph read: unlike `block_ref_key` the element name is carried into memory and
    /// participates in MATCHING, because `fold_delta_block_items` set it on the `BlockIndex` and the
    /// upsert `retain` compared `block.element_name.as_deref() == item.element_name.as_deref()`; it was the
    /// only discriminator between two elements of ONE folded block, which share model id, object key
    /// AND address; and it "cannot go until the entry stops being per-element".
    ///
    /// THE ENTRY HAS STOPPED BEING PER-ELEMENT. `BlockIndex::element_name` came off when the block entry
    /// went 56 bytes to 40, so the fold has no field to set, and that comparison is deleted as a
    /// tautology with the reason at its own site -- both sides were already `None` for every kind.
    /// What discriminates two elements of one block now is the block's own payload, which names every
    /// element on it, and the four durable maps, which are keyed by the element.
    ///
    /// So `IndexItem::element_name` is gone too and slot 5 carries a constant nil. The rule below is
    /// what settled it, asked in the right order: nothing reads the reconstruction. The compiler
    /// enumerated the readers -- 39 diagnostics across 10 files -- and the only ones were this
    /// function, its inverse, and the positional encoder.
    ///
    /// THE RULE, in the order the questions have to be asked. For a stored field omitted because it is
    /// derivable: find WHO READS THE RECONSTRUCTION first. If something does, the omission is a
    /// promise about the derivation, and changing any input needs a migration for the records that
    /// already relied on it. If nothing does, the stored field is dead weight and the derivation is
    /// free to change. Asking those two questions the other way round is what produced the error
    /// above.
    fn strip_block_ref_key_repeat(&mut self) {
        let Some(address) = self.entry.as_ref() else {
            return;
        };
        let derived = block_ref_key_from_parts(
            &self.model_id,
            &self.object_key,
            // `None`, AND IT MUST MATCH WHAT THE WRITER BUILT. This is a CLEAR-ON-EXACT-MATCH
            // strip, so if an emitter still names the element in the handle it builds, this
            // derivation disagrees and the strip DECLINES -- storing the whole composite key on
            // every row. That is not hypothetical: when `generation` stopped being
            // `block_id.or(object_id)` the two copies of this derivation drifted and the delta
            // went from 100 allocations and 4,520 bytes to 2,202 and 82,653 over twenty writes at
            // a 3,200-member set. `collect_upsert_index_items` passes `None` too, for this reason.
            None,
            address.block_slab_id(),
            address.offset(),
            address.length(),
            address.block_id().unwrap_or_default(),
            address.generation().unwrap_or_default(),
        );
        if derived == self.block_ref_key {
            self.block_ref_key.clear();
        }
    }

    /// Rebuild the composite key the writer left out.
    ///
    /// The inverse of `strip_block_ref_key_repeat`. A log written before that stripping carries the
    /// key, and this leaves it alone: it fills only what is absent.
    fn restore_block_ref_key_repeat(&mut self) {
        if !self.block_ref_key.is_empty() {
            return;
        }
        let Some(address) = self.entry.as_ref() else {
            return;
        };
        self.block_ref_key = block_ref_key_from_parts(
            &self.model_id,
            &self.object_key,
            // `None`, the inverse of the strip's own term. A row stored before this change carries
            // a name in slot 5 and this rebuilds a handle that does not spell it -- which is inert,
            // because nothing reads the rebuilt handle:
            // `page_entry_element_naming::the_stored_page_handle_decides_nothing_the_fold_files`
            // folds the same item under the named, the unnamed and a nonsense handle and gets one
            // identical entry, down to the handle the map allocated.
            None,
            address.block_slab_id(),
            address.offset(),
            address.length(),
            address.block_id().unwrap_or_default(),
            address.generation().unwrap_or_default(),
        );
    }

    /// Drop the size when the address already states it.
    ///
    /// `size` and `address.length` are the same number on a block item, written twice.
    /// ABSORBED INTO THE CODEC, and kept as a no-op only so the call sites that walk a record
    /// still read as one list of per-item steps.
    ///
    /// The size is no longer a field, so it cannot repeat the address's length: the serializer
    /// writes the strip sentinel unconditionally and the conversion from the wire restores it.
    /// What this function used to do is now true by construction.
    fn strip_size_repeat(&mut self) {}

    /// Put the size back from the address that carries it.
    /// ABSORBED INTO THE CODEC. See [`IndexItem::strip_size_repeat`].
    fn restore_size_repeat(&mut self) {}

    /// Drop the object id when it is the hash of what this row already says.
    ///
    /// An object id is `stable_block_object_id` of the shard, the kind and the key -- and a row
    /// carries the last two, with the record carrying the shard. So the nine bytes it takes are
    /// nine bytes restating a hash of fields sitting beside it.
    ///
    /// The element name used to be a term of that hash and is not one now. It does not matter here:
    /// the row still carries it as its own field, and what this strips is a REPEAT of the
    /// derivation, which is recomputed from the same terms on the way back in.
    ///
    /// Stripped only when the derivation AGREES with what is stored. A row whose id came from
    /// somewhere else keeps it, so a disagreement costs bytes rather than correctness.
    fn strip_object_id_repeat(&mut self, shard_id: ShardId) {
        let derived = self.derived_object_id(shard_id);
        self.strip_object_id_repeat_with_derived(derived);
    }

    fn strip_object_id_repeat_with_derived(&mut self, derived: u64) {
        if self.object_id == derived {
            self.object_id = 0;
        }
    }

    /// Put the object id back by deriving it again.
    fn restore_object_id_repeat(&mut self, shard_id: ShardId) {
        if self.object_id == 0 {
            let derived = self.derived_object_id(shard_id);
            self.restore_object_id_repeat_with_derived(derived);
        }
    }

    fn restore_object_id_repeat_with_derived(&mut self, derived: u64) {
        if self.object_id == 0 {
            self.object_id = derived;
        }
    }

    fn derived_object_id(&self, shard_id: ShardId) -> u64 {
        crate::engine::hashing::stable_block_object_id(
            shard_id,
            &self.model_id,
            &self.object_key,
        )
    }

    /// NOTHING LEFT TO STRIP, AND THE FUNCTION STAYS AS THE PLACE THAT RECORDS WHY.
    ///
    /// It stripped the object-id repeat that an item and its address both carried: for a block
    /// belonging to one object those were the same value, and the WAL side strips the same pair on
    /// its way to protobuf -- `item_to_proto` calls it "a full varint on every item whose block
    /// belongs to one object". MEASURED WHILE IT EXISTED, the pair was 18 bytes of a 142-byte item,
    /// 12.7%. That figure is kept rather than deleted with the behaviour, because it is the reason
    /// there was something to strip and therefore the reason there is now nothing.
    ///
    /// THE ADDRESS CARRIES NEITHER OF THEM NOW. The routing bucket went when an address stopped
    /// holding one; the object id went the same way, and the entry derives it from its own terms.
    /// So the item's own fields are the only copy on the wire, which is exactly the state this
    /// stripping existed to arrange -- it did not become unnecessary, it succeeded.
    ///
    /// `restore_address_repeats` is its inverse and is empty for the same reason: a row written
    /// before the width moved still carries an `oi`, the decode reads it for the generation
    /// cross-check, and the entry ignores it.
    fn strip_address_repeats(&mut self) {}

    /// Put back what the writer left out, from the fields that carry it.
    ///
    /// The inverse of `strip_address_repeats` for anything that writer produced. A log written
    /// before that stripping still carries both, and this leaves those alone: it fills only what is
    /// absent.
    fn restore_address_repeats(&mut self) {
        // NOTHING LEFT TO RESTORE, and the body that used to stand here was already an empty
        // `if` over the address. The routing bucket is not restored onto the address because the
        // address has nowhere to put it -- the item's `routing_bucket` field is what every reader
        // uses -- and the object id is derived by `restore_object_id_repeat`. Kept as a no-op so
        // the per-item restore steps still read as one list at their call sites.
    }
}

/// The model names this log writes as a number instead of as themselves.
///
/// A page header in this design spells the model as an integer; ours spelled it as its name, on
/// every item -- "string" and "hash" written out again for every block a shard has ever indexed,
/// measured at 7 bytes of a 176-byte item.
///
/// APPEND ONLY, and never reordered. The position IS what goes on disk, so moving a name changes
/// what an already-written log says. A name that is not in this table is written as itself, so the
/// table never has to be complete and a new model costs nothing until it is added here.
/// The item kind, as a number.
///
/// The item taxonomy this follows is an enum -- an integer on the wire. Ours was three words,
/// `"page"`, `"object"` and `"meta"`, written once per item, and the block kind was nearly every
/// item a shard writes. The word is now spelled `"block"` wherever the enum is serialized
/// directly; this encoding writes the number either way, and the inverse below reads both words.
///
/// The numbers are fixed by this function and its inverse; a kind added later takes the next one
/// and must never take another kind's. A name is still read, so a log written before this decodes
/// unchanged.
fn item_kind_as_number<S>(value: &IndexItemKind, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    serializer.serialize_u64(match value {
        IndexItemKind::Block => 0,
        IndexItemKind::Object => 1,
        IndexItemKind::Meta => 2,
    })
}

fn item_kind_either_shape<'de, D>(deserializer: D) -> Result<IndexItemKind, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct EitherShape;

    impl serde::de::Visitor<'_> for EitherShape {
        type Value = IndexItemKind;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("an item kind, as its name or as its number")
        }

        fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<IndexItemKind, E> {
            match value {
                // THE ONLY SPELLING of the block kind. The enum's own serde `rename` does not reach
                // this visitor: the row writes the kind through `item_kind_as_number` and reads it
                // back here. The retired `page` spelling is not accepted by either decoder.
                "block" => Ok(IndexItemKind::Block),
                "object" => Ok(IndexItemKind::Object),
                "meta" => Ok(IndexItemKind::Meta),
                other => Err(E::custom(format!("unknown item kind {other}"))),
            }
        }

        fn visit_string<E: serde::de::Error>(self, value: String) -> Result<IndexItemKind, E> {
            self.visit_str(&value)
        }

        fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<IndexItemKind, E> {
            match value {
                0 => Ok(IndexItemKind::Block),
                1 => Ok(IndexItemKind::Object),
                2 => Ok(IndexItemKind::Meta),
                // Refused rather than defaulted: a kind this cannot name would otherwise arrive as
                // a block item, and a block item names an address that an object or meta item does
                // not have.
                other => Err(E::custom(format!("unknown item kind number {other}"))),
            }
        }

        fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<IndexItemKind, E> {
            if value < 0 {
                return Err(E::custom(format!("negative item kind {value}")));
            }
            self.visit_u64(value as u64)
        }
    }

    deserializer.deserialize_any(EitherShape)
}

/// Does this payload SAY it is a record the delta fold has nothing to do with?
///
/// One shape qualifies: the ANCHOR, which every engine caller of `append_index_bytes` writes. An
/// anchor is a four-slot row and an `IndexDeltaRecord` wants eleven, so a reader that took it for a
/// delta could not fold, roll or sweep the log it sits in. The whole-index record this used to name
/// as well has no writer left, so a payload that carries its shape byte is not skipped here: it goes
/// to the decoder and is refused, which is the right answer for bytes nothing in this build wrote.
pub(crate) fn payload_says_it_is_not_a_delta(payload: &[u8]) -> bool {
    matches!(
        index_payload_shape(payload),
        Some(INDEX_LOG_SHAPE_ANCHOR) | Some(INDEX_LOG_SHAPE_BUCKET_DUMP)
    )
}

/// Which shape a payload says it holds, if it says.
///
/// A payload with no container magic is the JSON fallback, which only the whole-index path ever
/// wrote, so it answers for that shape rather than for nothing.
pub(crate) fn index_payload_shape(payload: &[u8]) -> Option<u8> {
    match payload.first() {
        Some(container) => Some(index_container_parts(*container).1),
        // No container: written before there was one. Nothing writes that shape now -- every
        // append wraps its record -- so a payload without a container says nothing about
        // which record it holds, and answering None hands it to the decoder. That serves both
        // cases it can be: a record from an older writer decodes, and a well-framed payload of
        // garbage is REPORTED rather than skipped, because a sweep that quietly skips what it
        // cannot read turns committed corruption into silent data loss.
        None => None,
    }
}

/// The first two values of a record, whatever the rest of it holds.
///
/// Two record shapes share this log and the sweep reads one as the other: it wants a sequence and
/// nothing else, and a delta record also parses as a whole index record with its delta fields
/// dropped. A map allowed that, matching by name and defaulting what was absent. A row cannot: a
/// reader built for three values refuses a row of six.
///
/// Both shapes begin with the same two values, so this takes those by position and ignores
/// whatever follows. It reads a map too, so a record written before rows still answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IndexRecordHead {
    pub(crate) shard_id: ShardId,
    pub(crate) sequence: u64,
    pub(crate) applied_wal_sequence: Option<u64>,
}

impl<'de> serde::Deserialize<'de> for IndexRecordHead {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct Head;

        impl<'de> serde::de::Visitor<'de> for Head {
            type Value = IndexRecordHead;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("an index-log record, as a row or as a map")
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<IndexRecordHead, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                use serde::de::Error as _;
                let shard_id: ShardId = seq
                    .next_element()?
                    .ok_or_else(|| A::Error::custom("record has no shard"))?;
                let sequence: u64 = seq
                    .next_element()?
                    .ok_or_else(|| A::Error::custom("record has no sequence"))?;
                // Position two is the payload -- rows, or a whole index. A whole-index record
                // ends there; a delta carries its meta and then its applied sequence.
                let _payload: Option<serde::de::IgnoredAny> = seq.next_element()?;
                // Position three is the meta item on a delta record; a whole-index record ends
                // before it. It is skipped rather than read: reading it as the applied sequence
                // is a five-field struct answering a question about a number.
                let _meta: Option<serde::de::IgnoredAny> = seq.next_element()?;
                let applied_wal_sequence: Option<u64> =
                    seq.next_element::<Option<u64>>()?.flatten();
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(IndexRecordHead {
                    shard_id,
                    sequence,
                    applied_wal_sequence,
                })
            }

            fn visit_map<A>(self, mut map: A) -> Result<IndexRecordHead, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                use serde::de::Error as _;
                let mut shard_id = None;
                let mut sequence = None;
                let mut applied = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "s" | "shard_id" => shard_id = Some(map.next_value()?),
                        "q" | "sequence" => sequence = Some(map.next_value()?),
                        "aw" | "applied_wal_sequence" => applied = map.next_value()?,
                        _ => {
                            let _: serde::de::IgnoredAny = map.next_value()?;
                        }
                    }
                }
                Ok(IndexRecordHead {
                    shard_id: shard_id.ok_or_else(|| A::Error::custom("record has no shard"))?,
                    sequence: sequence.ok_or_else(|| A::Error::custom("record has no sequence"))?,
                    applied_wal_sequence: applied,
                })
            }
        }

        deserializer.deserialize_any(Head)
    }
}

/// A row, not a map: the values in field order, with the order fixed here.
///
/// Every row in this log has the same shape, so the shape does not belong in the row. As a map,
/// each row carried its own field names -- measured at about 25 bytes of a 126-byte record, the
/// largest single line item left in it. A protobuf design pays a tag for this; a self-describing
/// one pays a name; a row pays nothing and is read by position.
///
/// The record AROUND the rows stays a map on purpose. Two record shapes share this log and one is
/// read as the other -- a delta container is decoded as a whole index record by the sweep -- which
/// works because a map matches by name and a missing field defaults. Positions cannot do that, so
/// only the rows are positional.
///
/// The derived `Deserialize` takes either shape, so rows written before this still decode; the
/// order below must match the field order of the struct and must not be reordered.
impl serde::Serialize for IndexItem {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeSeq as _;

        struct Kind<'a>(&'a IndexItemKind);
        impl serde::Serialize for Kind<'_> {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                item_kind_as_number(self.0, s)
            }
        }
        struct Handle<'a>(&'a str);
        impl serde::Serialize for Handle<'_> {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                block_ref_key_as_number_when_it_is_one(self.0, s)
            }
        }
        struct Model<'a>(&'a str);
        impl serde::Serialize for Model<'_> {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                model_id_as_number_when_it_is_known(self.0, s)
            }
        }

        let mut row = serializer.serialize_seq(Some(INDEX_ITEM_SLOTS))?;
        row.serialize_element(&Kind(&self.kind))?;
        row.serialize_element(&self.routing_bucket)?;
        row.serialize_element(&Handle(&self.block_ref_key))?;
        row.serialize_element(&self.object_key)?;
        row.serialize_element(&Model(&self.model_id))?;
        // SLOT 5 IS GONE, AND THAT IS A STORED-FORMAT CHANGE RATHER THAN A CHANGE OF VALUE.
        //
        // It held the element name, and then a constant nil for one step -- the slot kept so every
        // stored row would still decode while nothing read what it carried. The note that stood
        // here recorded the measurement that made keeping it the only option at the time, and that
        // measurement still holds as a statement about compatibility: a stored twelve-slot row read
        // by an eleven-field struct is refused ("wrong msgpack marker FixStr(2)" when the slot
        // holds a name, "invalid type: unit value, expected u64" when it holds nil), and an
        // eleven-slot row read by a twelve-field struct is refused too. BOTH DIRECTIONS BREAK,
        // which is exactly why this is spent as a format change and not smuggled in as a
        // compatible one.
        //
        // WHAT PAYS FOR IT: nothing is deployed, so there are no rows written by an older binary
        // that have to keep loading, and a slot written on every row to say nothing is dead weight.
        // What is NOT being done is the dangerous half -- no field something READS to reconstruct
        // state comes off here. `IndexItem` had already stopped carrying this one, the fold has no
        // field to set, and the rule above `strip_block_ref_key_repeat` settled who reads the
        // reconstruction: nothing does.
        //
        // AND THE REFUSAL IS THE DELIVERABLE, NOT THE SAVING. A stored twelve-slot row is refused
        // BY NAME in both decode arms -- by arity in `IndexItemRow`, in a message naming twelve and
        // eleven, and by `deny_unknown_fields` for the named shape -- so it cannot be half-applied.
        //
        // THE SAVING IS ONE BYTE A ROW, MEASURED: the hoisted common row went 30 B to 29 B in
        // `tests::the_hoisted_row_is_twenty_nine_bytes_and_the_kind_spelling_is_not_a_confound`,
        // which is the baseline every row figure in this file is quoted against. One byte is what a
        // msgpack nil costs, and the slot carried nothing else -- so the figure is also the whole
        // of it, on every row of every kind. Not quoted from arithmetic: that arm reddened at 30
        // against a measured 29, which is how the number was taken.
        row.serialize_element(&self.object_id)?;
        // THE THREE DERIVED SLOTS, computed here because here is where they are written.
        //
        // `sz` IS THE STRIP SENTINEL AND ALWAYS ZERO NOW, which is what keeps the stored bytes
        // identical. `strip_size_repeat` already wrote zero whenever the size equalled
        // `address.length()`, and with the field gone that equality is no longer representable --
        // so the harvest it banked is now unconditional rather than conditional. Writing the real
        // length here instead would have undone a 4 B/row saving with every row still decoding
        // and nothing failing.
        let address = self.entry.as_ref();
        row.serialize_element(&address.and_then(ElementEntry::block_id).unwrap_or_default())?;
        row.serialize_element(&address)?;
        row.serialize_element(&0u64)?;
        row.serialize_element(&address.map(|a| a.block_id().is_none()).unwrap_or(false))?;
        row.serialize_element(&self.deleted)?;
        row.end()
    }
}

/// The spellings a row may write as a NUMBER instead of a string, and the number IS the position.
///
/// APPEND-ONLY, AND THE POSITION IS THE WIRE VALUE. Index 0 is `"string"`, so a stored row holding
/// the number 0 means `"string"` and will mean it forever. Inserting or reordering an entry
/// renumbers every entry after it and silently reinterprets the model of every row already
/// written. New spellings go at the END and nowhere else.
///
/// AND THIS NUMBERING IS NOT THE REGISTRY'S, WHICH IS THE TRAP WORTH NAMING. The entry spelling's
/// own registry (`engine::storage_bucket_internals`'s `model_kind_registry!`) gives each kind an
/// EXPLICIT code with deliberate holes -- `"string"` is 1 there, `"hash"` is 2, and 5 and 15 belong
/// to retired names. This list is POSITIONAL and 0-based, so `"hash"` is 1 here and 1 is
/// `"string"` there. The two numbering schemes agree on nothing.
///
/// So if `IndexItem::model_id` ever becomes the one-byte `StoredModelKind` the resident entry
/// already holds -- which is worth 23 bytes resident and is the obvious next step -- THE WIRE
/// NUMBER MUST STILL BE THIS LIST'S POSITION AND NOT THE REGISTRY'S CODE. Serializing the
/// registry code would be slot-preserving in shape and incompatible in value: every stored row's
/// model would be reinterpreted as a different kind, with no error anywhere. The in-memory type
/// may change; the mapping through this list may not.
///
/// MEMBERSHIP IS GUARDED, because this is a second list of spellings sitting beside a registry
/// that derives its own retired half as the complement of its live half "so it cannot disagree
/// with the declaration". This list had no such tie and did go stale: `"zset"` and `"list"` were
/// added to the registry as live kinds and never added here, so two live kinds wrote their full
/// string spelling on every index-log row. `engine::tests::model_number_agreement` is the tie.
pub(crate) const MODEL_ID_NUMBERS: &[&str] = &[
    "string",
    "hash",
    "set",
    "feature",
    "sequence",
    "control_state",
    "context_node",
    "context_event",
    "context_index",
    "context_audit",
    "context_child",
    "context_embedding",
    "context_summary",
    "context_compression",
    "context_entity",
    // APPENDED, NOT INSERTED. Both are LIVE kinds the registry declares -- `"zset"` at its
    // code 6 and `"list"` at its code 12, the two codes the old packed report skipped -- and
    // this list never learned either, so both wrote their full string spelling on every row.
    // They go at the END so every position above keeps the meaning it already has on disk.
    "zset",
    "list",
];

fn model_id_as_number_when_it_is_known<S>(value: &str, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    match MODEL_ID_NUMBERS.iter().position(|name| *name == value) {
        Some(index) => serializer.serialize_u64(index as u64),
        None => serializer.serialize_str(value),
    }
}

/// What the model slot costs for one spelling, priced THROUGH the adapter the row writes it with.
///
/// Exists so the guard on the two spelling lists can carry a byte figure rather than a correctness
/// claim alone, and so that figure cannot drift from the encoder: pricing this slot any other way
/// -- encoding the `&str` directly, say -- prices a row nobody emits.
/// What NUMBER the model slot actually carries for one spelling, read back THROUGH the adapter
/// that writes it.
///
/// The sibling of [`model_id_slot_bytes`] and for the same reason: pricing or pinning this slot any
/// other way pins a row nobody emits. This one returns the VALUE rather than the width, because the
/// hazard here is not size -- it is that the number written is `MODEL_ID_NUMBERS`' POSITION and not
/// the registry's `report_code()`, and those two agree on nothing. `None` means the spelling was
/// written as itself, which is what an unlisted model does.
#[cfg(test)]
pub(crate) fn model_id_slot_number(model: &str) -> Option<u64> {
    struct Model<'a>(&'a str);
    impl serde::Serialize for Model<'_> {
        fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            model_id_as_number_when_it_is_known(self.0, s)
        }
    }
    let value: serde_json::Value =
        serde_json::to_value(Model(model)).expect("encode the model slot");
    value.as_u64()
}

#[cfg(test)]
pub(crate) fn model_id_slot_bytes(model: &str) -> usize {
    struct Model<'a>(&'a str);
    impl serde::Serialize for Model<'_> {
        fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            model_id_as_number_when_it_is_known(self.0, s)
        }
    }
    rmp_serde::to_vec(&Model(model))
        .expect("encode the model slot")
        .len()
}

fn model_id_either_shape<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct EitherShape;

    impl serde::de::Visitor<'_> for EitherShape {
        type Value = String;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a model, as its name or as its number")
        }

        fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<String, E> {
            Ok(value.to_string())
        }

        fn visit_string<E: serde::de::Error>(self, value: String) -> Result<String, E> {
            Ok(value)
        }

        fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<String, E> {
            // A number this table cannot name is refused rather than guessed. Answering the wrong
            // model would file a block under a model that did not write it, which reads as missing
            // data for one model and foreign data for another.
            MODEL_ID_NUMBERS
                .get(value as usize)
                .map(|name| (*name).to_string())
                .ok_or_else(|| E::custom(format!("unknown model number {value}")))
        }

        fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<String, E> {
            if value < 0 {
                return Err(E::custom(format!("negative model number {value}")));
            }
            self.visit_u64(value as u64)
        }
    }

    deserializer.deserialize_any(EitherShape)
}

/// One empty `Arc<str>`, shared, for blanking a key the record has hoisted.
///
/// `String::clear()` was free. An `Arc<str>` cannot be emptied in place, and
/// `Arc::from("")` allocates -- once per ITEM on the hoist path, which is the path the
/// hoist exists to make cheaper. Cloning one shared empty is an atomic increment and no
/// allocation at all, so the hoist keeps costing what it did.
fn empty_object_key() -> std::sync::Arc<str> {
    static EMPTY: std::sync::OnceLock<std::sync::Arc<str>> = std::sync::OnceLock::new();
    EMPTY.get_or_init(|| std::sync::Arc::from("")).clone()
}

fn block_ref_key_as_number_when_it_is_one<S>(value: &str, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    match value.parse::<u64>() {
        Ok(number) => serializer.serialize_u64(number),
        Err(_) => serializer.serialize_str(value),
    }
}

fn block_ref_key_either_shape<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct EitherShape;

    impl serde::de::Visitor<'_> for EitherShape {
        type Value = String;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a block handle, as a string or an unsigned integer")
        }

        fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<String, E> {
            Ok(value.to_string())
        }

        fn visit_string<E: serde::de::Error>(self, value: String) -> Result<String, E> {
            Ok(value)
        }

        fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<String, E> {
            Ok(value.to_string())
        }

        fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<String, E> {
            Ok(value.to_string())
        }
    }

    deserializer.deserialize_any(EitherShape)
}

/// Slab lifecycle state folded into the index-log MetaItem. 1:1 with
/// `block_store::BlockStoreSlabState` and with the on-disk slab-state encoding
/// (INIT/CREATED/FROZEN/RECYCLED): Active==CREATED, Sealed==FROZEN, DelayedDestroy/Purged
/// cover the RECYCLED grace. Serialized snake_case so it round-trips with the slab manifest's
/// own state enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlabCatalogState {
    Active,
    Sealed,
    DelayedDestroy,
    Purged,
}

/// One slab catalog entry folded into the index-log MetaItem, mirroring this design
/// the durable slab catalog in the index-log anchor. Carries the DURABLE catalog fields the
/// slab descriptor tracks -- lifecycle state, byte counts, timestamps, block-id range, version.
/// The slab descriptor's DIAGNOSTIC fields (readable_prefix_physical_bytes / has_corruption /
/// first_error*) are intentionally ABSENT: they are recomputed on load by scanning the slab
/// (`inspect_slab`, driven by `rebuild_slab_manifest_at` / reconcile-on-open), exactly as the
/// are not persisted. So this is the lossless durable projection of a slab.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlabCatalogEntry {
    pub block_slab_id: u64,
    pub state: SlabCatalogState,
    pub physical_bytes: u64,
    #[serde(default)]
    pub logical_bytes: u64,
    #[serde(default)]
    pub created_unix_ms: Option<u64>,
    #[serde(default)]
    pub updated_unix_ms: Option<u64>,
    #[serde(rename = "first_block_id", default)]
    pub first_block_id: Option<u64>,
    #[serde(rename = "last_block_id", default)]
    pub last_block_id: Option<u64>,
    #[serde(default)]
    pub version: u64,
    /// The shard that owns this slab, or `None` for a slab no shard owns (the shared legacy
    /// writer's, checkpoint and imported slabs). A shard's meta lists its own slabs and the
    /// unowned ones, never another shard's.
    #[serde(default)]
    pub owner_shard_id: Option<u64>,
}

/// One per SLAB, not per item: a slab is a gigabyte of blocks by default, so this is here to be
/// ranked last rather than to be narrowed.
const _: () = assert!(std::mem::size_of::<SlabCatalogEntry>() == 120);

/// Compaction anchor for the delta log. `start_wal_sequence` is the lowest WAL sequence
/// still required to reconstruct the served index on top of the base snapshot: once the
/// base `shard-{id}.index.json` is rewritten at a compaction point, the anchor advances
/// and every delta record at or before it can be truncated. Matches
/// MetaItem's `start_WAL_id` role in the native WAL vocabulary.
///
/// `slabs` folds the slab catalog into the anchor, and serializes under its original
/// `zones` key. It
/// is populated ONLY at a threshold dump;
/// with the gate off it is always empty and (via `skip_serializing_if`) not serialized, so an
/// anchor record is byte-identical to the pre-fold record. Anchors without `zones`
/// deserialize to an empty catalog and replay unchanged.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaItem {
    #[serde(default)]
    pub version: u64,
    #[serde(default)]
    pub start_wal_sequence: u64,
    #[serde(default)]
    pub timestamp_ms: u64,
    #[serde(rename = "zones", default)]
    pub slabs: Vec<SlabCatalogEntry>,
    #[serde(default)]
    pub slab_version: u64,
    /// THE DUMPED LOG ID: every WAL record at or below this is reflected in blocks and index
    /// records a dump made durable, so recovery and the WAL reclaim need nothing below it. Set
    /// only by [`LocalIndexLogStore::set_dumped_wal_sequence`]. 0 = no dump recorded.
    ///
    /// Kept apart from `start_wal_sequence` because that field already means something else here:
    /// the catalog dump writes it as the base image's anchor, which is the WAL TAIL at capture,
    /// and buckets still dirty at that moment own records below it.
    #[serde(default)]
    pub dumped_wal_sequence: u64,
    /// The same frontier in index-log sequences: every index record at or below it describes
    /// state a dump made durable. Native has no such figure, because its index log holds only
    /// dumped state; ours also takes a record per write, and a still-dirty bucket's records must
    /// outlive the collection. 0 = no dump recorded.
    #[serde(default)]
    pub dumped_index_sequence: u64,
}

/// A per-key state blob on its way to the log.
///
/// `Json` is the blob as a `serde_json::Value`, which is what every reader gets back. `Captured`
/// is a blob whose `features` series is held as the points themselves and written straight to the
/// encoder, because turning a series into a `Value` first built a map, five keys and a node per
/// point on every write that trimmed one -- 7 allocations a point, 95.7% of what an append at its
/// cap allocated. Both serialize to the SAME bytes in every encoder: a `Captured` writes the keys
/// of `rest` and `features` merged in sorted order, as a `Value` object keeps them, with the
/// series keys in the order of their decimal spelling (a `Value` object sorts its keys as text).
#[derive(Debug, Clone)]
pub enum KeyState {
    Json(serde_json::Value),
    Captured {
        /// Every field but `features`, including `key`.
        rest: serde_json::Map<String, serde_json::Value>,
        /// The series, ordered by the decimal spelling of the instant.
        features: Vec<(u64, crate::block_store::ElementEntry)>,
    },
}

impl From<serde_json::Value> for KeyState {
    fn from(value: serde_json::Value) -> Self {
        KeyState::Json(value)
    }
}

impl KeyState {
    /// The blob as the `Value` a reader would decode.
    pub fn to_value(&self) -> serde_json::Value {
        match self {
            KeyState::Json(value) => value.clone(),
            captured => serde_json::to_value(captured).expect("a key state serializes"),
        }
    }
}

impl PartialEq for KeyState {
    fn eq(&self, other: &Self) -> bool {
        self.to_value() == other.to_value()
    }
}

/// The decimal digits of `n`, in a caller's buffer: the spelling a `Value` object key has.
fn decimal_digits(n: u64, buf: &mut [u8; 20]) -> &str {
    let mut at = buf.len();
    let mut rest = n;
    loop {
        at -= 1;
        buf[at] = b'0' + (rest % 10) as u8;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    std::str::from_utf8(&buf[at..]).expect("digits are ascii")
}

/// Order instants as the text their `Value` object keys would sort by.
pub fn compare_instants_as_text(left: u64, right: u64) -> std::cmp::Ordering {
    let (mut a, mut b) = ([0u8; 20], [0u8; 20]);
    decimal_digits(left, &mut a).cmp(decimal_digits(right, &mut b))
}

struct CapturedSeries<'a>(&'a [(u64, crate::block_store::ElementEntry)]);

struct StoredAddress<'a>(&'a crate::block_store::ElementEntry);

impl serde::Serialize for StoredAddress<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize_as_sorted_map(serializer)
    }
}

impl serde::Serialize for CapturedSeries<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        let mut buf = [0u8; 20];
        for (instant, address) in self.0 {
            map.serialize_entry(decimal_digits(*instant, &mut buf), &StoredAddress(address))?;
        }
        map.end()
    }
}

impl serde::Serialize for KeyState {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        match self {
            KeyState::Json(value) => value.serialize(serializer),
            KeyState::Captured { rest, features } => {
                let mut map = serializer.serialize_map(Some(rest.len() + 1))?;
                let mut written = false;
                for (name, value) in rest {
                    if !written && name.as_str() > "features" {
                        map.serialize_entry("features", &CapturedSeries(features))?;
                        written = true;
                    }
                    map.serialize_entry(name, value)?;
                }
                if !written {
                    map.serialize_entry("features", &CapturedSeries(features))?;
                }
                map.end()
            }
        }
    }
}

/// One appended delta record: either a batch of block/object item deltas (BLOCK/OBJECT) or
/// a compaction anchor (META). Written one JSON line per record to the same append-only
/// log file as `IndexLogRecord`; the two are distinguished on read by the presence of the
/// `items`/`meta` fields, so legacy whole-index records replay untouched.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "K: crate::engine::key_state_wire::KeyStateBlob",
    deserialize = "K: crate::engine::key_state_wire::KeyStateBlob"
))]
pub struct IndexDeltaRecord<K = serde_json::Value> {
    #[serde(rename = "s")]
    pub shard_id: ShardId,
    #[serde(rename = "q")]
    pub sequence: u64,
    #[serde(default)]
    pub items: Vec<IndexItem>,
    #[serde(default)]
    pub meta: Option<MetaItem>,
    /// The WAL sequence this write reflected (the served-index anchor at append time). On
    /// load, deltas with a sequence at or below the base snapshot's anchor are already
    /// folded into the base and are skipped; folding the rest advances the reconstructed
    /// anchor so WAL replay re-executes only the uncaptured tail (never relocating the
    /// blocks the deltas already pin at their original addresses).
    #[serde(rename = "aw", default)]
    pub applied_wal_sequence: Option<u64>,
    /// A legacy true flag means items are the exact blocks the write produced: replay replaces
    /// each item's (kind, object, element name) predecessor and inserts, WITHOUT the covered-key
    /// wipe -- mirroring the write path's upsert_bucket_index_block. When false (the default,
    /// and every record written before this field existed), the record snapshots each covered
    /// object's whole block set and replay wipes-then-restores. The snapshot shape is what made
    /// every append O(store): a batch touching the grow-with-the-store index hashes logged
    /// every block of each of them, every time. Keyed mode replaces only its named keys,
    /// then applies the remaining block updates in the same framed record.
    #[serde(rename = "u", default)]
    pub upsert: IndexDeltaApplyMode,
    /// Opaque per-touched-key state blobs (one protobuf message per key, see
    /// `engine::key_state_wire`) carrying the
    /// authoritative post-write value of the maps that are NOT reconstructable from a
    /// single block-index entry -- packed timestamped series (feature membership survives
    /// eviction) and the non-block maps (TTL, control-state change/selection, context
    /// nodes). Opaque here so the index-log layer stays decoupled from `ShardState`; the
    /// engine builds and applies them. Replaying these on load pins the exact membership a
    /// write produced, so reconstruction from physical blocks cannot resurrect evicted data.
    #[serde(rename = "ks", default, with = "crate::engine::key_state_wire::blobs")]
    pub key_states: Vec<K>,
    /// The one object key every item carries, when at least two items carry the same one.
    ///
    /// A timestamped write stages ONE ITEM PER REF -- all for the same object, differing only in
    /// their element name -- so a feature append of thirty-two points wrote that key thirty-two
    /// times. Measured on a record of that shape: 21 bytes per item, 24-31% of the record.
    ///
    /// Set only when every item agrees, and then each item's own `object_key` is written empty
    /// and this is what the reader puts back.
    ///
    /// Deliberately NOT a "same as the previous item" marker. That has to read an empty key as
    /// "repeat", and an item whose key really is empty cannot be ruled out here: the empty-key
    /// guards live in the HTTP handlers and the proxy, not in the engine. This is unambiguous in
    /// every case instead -- keys that differ leave it `None` and are all written, and a record
    /// whose items all share the empty string sets it to `Some(String::new())` and restores
    /// exactly that.
    ///
    /// No `skip_serializing_if`. The encoding is POSITIONAL, so a skipped field shifts every
    /// field after it; `None` goes on the wire as nil. Appended at the END, which is the only
    /// safe place to add to a positional record.
    ///
    /// AND THE RULE THAT MAKES THIS HOIST SAFE, WHICH IS NOT THE STAMP. Hoisting a repeated field
    /// onto the record means the writer puts a SENTINEL in each item's own slot and the reader
    /// puts the real value back. That is safe here for one reason and it is worth naming, because
    /// it does not generalise: AN EMPTY OBJECT KEY IS OUTSIDE THE FIELD'S LEGAL DOMAIN. A reader
    /// that does not know about this field -- an older binary -- folds items whose key is the
    /// empty string, and an empty key is not a key, so the damage is loud.
    ///
    /// `routing_bucket` is the counter-example, and it is why a bucket hoist is NOT available on
    /// the same pattern despite being worth a measured 2 B of a 30 B row. Its sentinel would have
    /// to be zero, and ZERO IS A LEGAL BUCKET: `bucket_for_object` returns
    /// `start_routing_bucket + hash % count`, so a shard whose range starts at zero owns bucket
    /// zero. An older binary reading a hoisted record would take that zero literally and fold
    /// EVERY entry into bucket zero, silently and with no error anywhere.
    ///
    /// AND A FORMAT STAMP CANNOT STOP IT. The guard at `engine::persistence`'s index load is
    /// one-sided -- `if shard.index_format_version < SHARD_INDEX_FORMAT_VERSION` -- so it refuses
    /// a store written by an OLDER binary and ACCEPTS one written by a newer. Raising the stamp
    /// protects a new binary from an old store and does nothing in the direction that matters
    /// here. So the rule is a property of the field, not of the version: HOIST ONLY WHEN THE
    /// SENTINEL IS OUTSIDE THE FIELD'S LEGAL DOMAIN, and when it is not, the field stays on the
    /// item however much it repeats.
    #[serde(rename = "sk", default)]
    pub shared_object_key: Option<String>,
    /// A RELOCATION RECORD: where each of `items` WAS. `relocated_from[i]` is the same block as
    /// `items[i]` (same kind, object, routing bucket) carrying its OLD address; `items[i]` carries the
    /// new one. Empty for every other record. A compaction moves blocks without writing the WAL, so
    /// nothing else can say where a block went, and the recovery that loads only the base image (the
    /// default) cannot fold ordinary deltas, because their fsync is deferred.
    ///
    /// THE FOLD OF THESE IS CONDITIONAL, and the condition is the whole safety of it: an item is
    /// applied only when the base state still names that block at exactly the old address.
    /// Otherwise the key was written again after the base, the WAL tail re-executes that write, and
    /// applying the relocation too would apply the write twice. The old address is the identity: a
    /// block is append-only, so (slab, offset, length) names immutable content and no digest is
    /// needed.
    ///
    /// Appended at the END, the only safe place to add to a positional record; `default` makes every
    /// record written before it read as "not a relocation".
    #[serde(rename = "rf", default)]
    pub relocated_from: Vec<IndexItem>,
    /// The container ELEMENT each relocated block belongs to, one per `relocated_from`, in the same
    /// order: the hash field, the set or zset member's element name, the list position's element name;
    /// empty for a string. An index entry names a BLOCK, not an element, and the container maps that
    /// recovery reads back are keyed by element, so the fold cannot find the element whose address
    /// moved without it. Empty for every record that is not a relocation.
    #[serde(rename = "re", default)]
    pub relocated_elements: Vec<String>,
}

/// What a relocation record adds to an ordinary delta record: where each block was, and which
/// container element it carries. Empty for every other record.
#[derive(Default)]
struct Relocation {
    from: Vec<IndexItem>,
    elements: Vec<String>,
}

/// The key a block is written under, from its parts.
///
/// One definition, called from the block index's serialization and from the replay log, so the two
/// cannot drift into different spellings of the same page.
pub fn block_ref_key_from_parts(
    kind: &str,
    object_key: &str,
    element_name: Option<&str>,
    block_slab_id: u64,
    offset: u64,
    length: u64,
    block_id: u64,
    generation: u64,
) -> String {
    // Built into one buffer rather than with `format!`, which allocates its own and then
    // allocates again to hand back a String. This runs once per block on every dump of the index,
    // where it was the largest single source of allocations.
    use std::fmt::Write as _;
    let element_name = element_name.unwrap_or("");
    // Five u64 at their widest, plus the seven separators.
    let mut key = String::with_capacity(kind.len() + object_key.len() + element_name.len() + 7 + 100);
    key.push_str(kind);
    key.push(':');
    key.push_str(object_key);
    key.push(':');
    key.push_str(element_name);
    // `write!` into a String appends in place; it does not allocate.
    let _ = write!(
        key,
        ":{block_slab_id}:{offset}:{length}:{block_id}:{generation}"
    );
    key
}

/// The eight slots [`block_ref_key_from_parts`] composed, read back out of the key it built.
///
/// BORROWED, NOT OWNED. The text slots are slices of the key, so reading a block's identity back
/// out of the name it is filed under allocates nothing until a caller asks for an owned copy. The
/// served index's decode asks for exactly one -- the object key, as the `Arc<str>` the entry used
/// to carry -- so the parse costs what the removed field cost and no more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockRefKeyParts<'a> {
    pub kind: &'a str,
    pub object_key: &'a str,
    pub element_name: &'a str,
    pub block_slab_id: u64,
    pub offset: u64,
    pub length: u64,
    pub block_id: u64,
    pub generation: u64,
}

/// WHY A KEY THAT WILL NOT PARSE IS AN `Err` AND NEVER A PANIC.
///
/// Every caller of the parse is a LOAD PATH. `ObjectRecord::try_from` and
/// `StoredModelKind::deserialize` both state the trade in as many words and this follows them: a
/// panic on the load path makes a store UNOPENABLE, while an `Err` becomes a decode failure that
/// `load_index` turns into a replay of the write-ahead log -- slower and correct.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockRefKeyUnparsable {
    pub key: String,
    pub because: &'static str,
}

impl std::fmt::Display for BlockRefKeyUnparsable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the stored block key {:?} is not a block-ref key: {}. A block's identity is read back \
             out of the name it is filed under, so a key this cannot invert is an index that \
             names no object -- refused here so the caller replays its log rather than serving a \
             block filed under a guess",
            self.key, self.because
        )
    }
}

/// A decimal slot is accepted only in the spelling [`block_ref_key_from_parts`] would WRITE.
///
/// `u64::from_str` takes a leading `+` and takes leading zeros, and both of those re-render as
/// something else -- so accepting them would make the parse something other than the renderer's
/// inverse, on keys that round-trip to a DIFFERENT string. Rejecting them is what lets the
/// recomposition be exact by construction rather than by a rebuilt string compared per block.
fn canonical_decimal(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    if text.len() > 1 && text.as_bytes()[0] == b'0' {
        return None;
    }
    text.parse::<u64>().ok()
}

/// THE INVERSE OF [`block_ref_key_from_parts`], AND IT IS EXACT.
///
/// # THE SPLIT IS POSITIONAL FROM THE RIGHT, WHICH IS THE WHOLE DESIGN
///
/// An OBJECT KEY arrives from a caller and may hold a colon; the kind may not (every spelling in
/// `model_kind_registry` is a lowercase identifier, which
/// `the_key_a_page_is_filed_under_inverts_exactly::no_stored_model_spelling_holds_the_separator`
/// asserts rather than assumes) and a rendered `u64` may not. So the six right-hand fields are cut
/// from the RIGHT, the kind from the LEFT, and whatever is between them is the object key --
/// colons included. An object key that itself spells a plausible tail, `x:0:0:1:2:3`, therefore
/// comes back whole: the cuts are counted from the end, not searched for.
///
/// # WHERE IT IS NOT EXACT, AND WHY NOTHING THIS TREE WRITES CAN REACH THERE
///
/// A NON-EMPTY ELEMENT NAME CONTAINING A COLON MAKES THE ELEMENT NAME/OBJECT-KEY BOUNDARY
/// UNRECOVERABLE, and that is a property of the format rather than of this parse:
/// `block_ref_key_from_parts("string", "a:b", None, ..)` and
/// `block_ref_key_from_parts("string", "a", Some("b:"), ..)` compose the IDENTICAL key.
/// `what_the_core_index_puts_on_the_wire::the_stored_page_key_is_not_self_delimiting_so_no_parser_can_invert_it`
/// is the proof and it still stands. This parse resolves the ambiguity one way -- positionally,
/// reading that key as the object `a:b` with no element name.
///
/// NO BLOCK KEY THIS TREE WRITES CAN BE AMBIGUOUS, and that is structural rather than measured:
/// [`crate::engine::state::block_index_written_key`] takes no element name parameter and passes a
/// literal `None`, so the slot is always empty. It is also MEASURED, on 8,000 blocks of two key
/// shapes, by
/// `the_key_a_page_is_filed_under_inverts_exactly::the_renderer_and_the_parse_are_inverse_on_every_page_of_the_shipped_corpus`,
/// which asserts the element name slot empty block by block. An index carrying the ambiguous shape
/// predates `SHARD_INDEX_FORMAT_VERSION` 27 and is refused by `persistence`'s `<` comparison at
/// every one of `decode_index_bytes`'s production callers before anything acts on it.
///
/// # EXACT BY CONSTRUCTION RATHER THAN BY A REBUILT STRING
///
/// The eight slots are SLICES of the key taken at the separator offsets, so concatenating them
/// with the seven separators reproduces the input byte for byte without anything having to check
/// it -- provided each decimal slot is in the one spelling the renderer writes, which
/// [`canonical_decimal`] is what enforces. A verification string built per block would cost an
/// allocation per block on every load to re-establish what the index arithmetic already gives.
/// `the_renderer_and_the_parse_are_inverse_on_every_page_of_the_shipped_corpus` drives the
/// property on 8,000 real blocks and
/// `a_key_that_does_not_round_trip_is_refused_rather_than_guessed` drives the refusals.
pub fn block_ref_key_parts(key: &str) -> Result<BlockRefKeyParts<'_>, BlockRefKeyUnparsable> {
    let refuse = |because: &'static str| BlockRefKeyUnparsable { key: key.to_string(), because };
    // Six fields from the right -- the five numbers and the element name slot -- so six separators.
    let mut cut = key.len();
    let mut at = [0usize; 6];
    for slot in 0..6 {
        match key[..cut].rfind(':') {
            Some(found) => {
                at[slot] = found;
                cut = found;
            }
            None => {
                return Err(refuse(
                    "it holds fewer than seven separators, so it cannot be the eight-slot \
                     composite the block index is keyed by",
                ))
            }
        }
    }
    let head = &key[..at[5]];
    let (kind, object_key) = head.split_once(':').ok_or_else(|| {
        refuse(
            "its head holds no separator, so there is no slot in it for a kind and an object key \
             both",
        )
    })?;
    let numeric = |text: &str, which: &'static str| {
        canonical_decimal(text).ok_or(BlockRefKeyUnparsable { key: key.to_string(), because: which })
    };
    Ok(BlockRefKeyParts {
        kind,
        object_key,
        element_name: &key[at[5] + 1..at[4]],
        block_slab_id: numeric(
            &key[at[4] + 1..at[3]],
            "its slab id slot is not a decimal in the spelling the renderer writes",
        )?,
        offset: numeric(
            &key[at[3] + 1..at[2]],
            "its offset slot is not a decimal in the spelling the renderer writes",
        )?,
        length: numeric(
            &key[at[2] + 1..at[1]],
            "its length slot is not a decimal in the spelling the renderer writes",
        )?,
        block_id: numeric(
            &key[at[1] + 1..at[0]],
            "its block id slot is not a decimal in the spelling the renderer writes",
        )?,
        generation: numeric(
            &key[at[0] + 1..],
            "its generation slot is not a decimal in the spelling the renderer writes",
        )?,
    })
}

// ---------------------------------------------------------------------------------------------
// WHAT THIS STORE READS OFF DISK, COUNTED WHERE THE READING HAPPENS.
//
// `IndexLogStats::bytes_read` counts what a read HANDS BACK -- the records inside the window a
// caller asked for. That is a useful number and it is not this one. The load-path fold reads
// whole PIECES and hands back RECORDS, and it fed neither counter at all: #1936 measured a
// 200,000-record restore reading 8,119,256 bytes off this store's pieces in 1,069 reads while
// `index_log_store().stats()` answered `bytes_read: 0`. Measured again here at 2,000 and 8,000
// records, the fold read 163,236 and 655,236 bytes -- the whole log, both times -- against a
// store that reported zero.
//
// A READER WITH NO COUNTER CONTRIBUTES ZERO TO EVERY REPORT, WHICH IS INDISTINGUISHABLE FROM A
// READER DOING NO WORK. That is how 965,415,651 bytes -- 95% of a restore -- survived every
// previous measurement of that path.
//
// Process-wide rather than per-store, and deliberately: pieces are read from free functions that
// hold no store (`last_sequence_at`, `index_log_segment_span_of`), so charging a store would mean
// threading one through the whole read side to buy a number that is already obtainable. The
// thread-local beside it is what a single restore wants, because a restore runs on one thread
// while the suite does not.
// ---------------------------------------------------------------------------------------------

static INDEX_LOG_PIECE_BYTES_READ: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static INDEX_LOG_PIECE_READS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

thread_local! {
    static INDEX_LOG_PIECE_BYTES_READ_HERE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static INDEX_LOG_PIECE_READS_HERE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Bytes and read calls this PROCESS has made against index-log pieces since it started.
pub fn index_log_piece_read_counts() -> (u64, u64) {
    (
        INDEX_LOG_PIECE_BYTES_READ.load(std::sync::atomic::Ordering::Relaxed),
        INDEX_LOG_PIECE_READS.load(std::sync::atomic::Ordering::Relaxed),
    )
}

/// Bytes and read calls THIS THREAD has made against index-log pieces since it started.
///
/// A restore runs on one thread; the suite runs many at once. Measuring a restore against the
/// process counter reads another test's reads as this one's.
pub fn index_log_piece_read_counts_on_this_thread() -> (u64, u64) {
    (
        INDEX_LOG_PIECE_BYTES_READ_HERE.with(|bytes| bytes.get()),
        INDEX_LOG_PIECE_READS_HERE.with(|reads| reads.get()),
    )
}

/// What one span of reading against index-log pieces cost, published when it goes out of scope.
///
/// Held mutably by the [`CountedIndexLogFile`] it is passed to, so the handle cannot outlive it
/// and A NEW READ OF A PIECE CANNOT BE WRITTEN WITHOUT A TALLY TO HAND OVER.
pub(crate) struct IndexLogReadTally {
    bytes: u64,
    reads: u64,
}

impl IndexLogReadTally {
    fn start() -> Self {
        Self { bytes: 0, reads: 0 }
    }
}

impl Drop for IndexLogReadTally {
    fn drop(&mut self) {
        if self.reads == 0 {
            return;
        }
        INDEX_LOG_PIECE_BYTES_READ
            .fetch_add(self.bytes, std::sync::atomic::Ordering::Relaxed);
        INDEX_LOG_PIECE_READS.fetch_add(self.reads, std::sync::atomic::Ordering::Relaxed);
        INDEX_LOG_PIECE_BYTES_READ_HERE.with(|bytes| bytes.set(bytes.get() + self.bytes));
        INDEX_LOG_PIECE_READS_HERE.with(|reads| reads.set(reads.get() + self.reads));
    }
}

/// A readable handle on one piece of an index log, which charges every byte the kernel hands it.
///
/// This is the only thing [`open_index_log_read`] and [`open_index_log_repair`] return, and they
/// are the only way this module opens a piece to read it -- so the counting is not a call site
/// anyone has to remember. No file type is imported into this module any
/// more: a new read written the old way does not compile.
pub(crate) struct CountedIndexLogFile<'a> {
    file: StorageFile,
    tally: &'a mut IndexLogReadTally,
}

impl CountedIndexLogFile<'_> {
    fn metadata(&self) -> std::io::Result<StorageMetadata> {
        self.file.metadata()
    }

    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.file.set_len(len)
    }

    fn sync_all(&self) -> std::io::Result<()> {
        self.file.sync_all()
    }
}

impl Read for CountedIndexLogFile<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let read = self.file.read(buf)?;
        self.tally.bytes += read as u64;
        self.tally.reads += 1;
        Ok(read)
    }
}

impl Seek for CountedIndexLogFile<'_> {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        self.file.seek(pos)
    }
}

/// Open a piece of an index log for reading, and count what comes off it.
///
/// Every read-side open in this module goes through here or [`open_index_log_repair`], which is
/// what makes a total takeable at all: the handle this returns is the only readable one, and a
/// new read of a piece cannot be written without a tally to pass.
fn open_index_log_read<'a>(
    path: &Path,
    tally: &'a mut IndexLogReadTally,
) -> std::io::Result<CountedIndexLogFile<'a>> {
    Ok(CountedIndexLogFile {
        file: storage::open_read(path)?,
        tally,
    })
}

/// Open the piece being written, for the tail trim that reads it and then truncates it.
///
/// Read-WRITE, and still one of the read side's opens: the bytes it reads are charged like any
/// other, or the counter would stop seeing this branch the moment a torn tail appeared.
fn open_index_log_repair<'a>(
    path: &Path,
    tally: &'a mut IndexLogReadTally,
) -> std::io::Result<CountedIndexLogFile<'a>> {
    Ok(CountedIndexLogFile {
        file: storage::open_read_write(path)?,
        tally,
    })
}

/// Exactly `len` bytes from `at` in a piece, through the one handle the read side uses.
///
/// The planted-marker control for the piece counter needs a read whose byte count IT decided, and
/// the counted handle is private to this module.
#[cfg(test)]
pub(crate) fn read_index_log_piece_for_test(
    path: &Path,
    at: u64,
    len: usize,
) -> std::io::Result<Vec<u8>> {
    let mut tally = IndexLogReadTally::start();
    let mut file = open_index_log_read(path, &mut tally)?;
    file.seek(SeekFrom::Start(at))?;
    let mut bytes = vec![0u8; len];
    let mut filled = 0usize;
    while filled < len {
        match file.read(&mut bytes[filled..]) {
            Ok(0) => break,
            Ok(read) => filled += read,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    bytes.truncate(filled);
    Ok(bytes)
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexLogStats {
    pub writes: u64,
    pub reads: u64,
    pub scans: u64,
    pub bytes_written: u64,
    /// Bytes of RECORDS this store has handed back, which is not what it read off disk.
    ///
    /// The two came apart badly enough to hide a restore: see
    /// [`index_log_piece_read_counts`], which is charged inside the read itself and is the
    /// number to use for what a path COSTS. This one stays what it has always been, because a
    /// caller reporting how much record data it received is asking a real question -- it is
    /// simply a different one.
    pub bytes_read: u64,
    /// Records this store has read back and handed to a decoder.
    ///
    /// Beside `bytes_read`, which is the same work measured the other way. Both are what makes a
    /// claim about what a round COSTS checkable without a clock: a guard that asserts a bound on
    /// milliseconds asserts something about the machine, and this box cannot hold one still.
    #[serde(default)]
    pub records_read: u64,
    pub last_sequence: u64,
}

/// What the index-GC gate needs, and what answering it cost.
///
/// The gate decides on a REMOVABLE-RECORD RATIO, which is two counts. Getting them by scanning
/// and decoding the whole log made the maintenance round O(log size) even after reclaim itself
/// stopped being -- the cost moved from the collector to the thing that decides whether to
/// collect. Every one of these numbers except the last two is arithmetic on piece NAMES plus the
/// one piece being written.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexLogGateSummary {
    pub shard_id: ShardId,
    /// The retain floor the counts below were taken against.
    pub retain_from_sequence: u64,
    /// On-disk bytes of the whole log: one `stat` per piece, nothing opened.
    pub bytes: u64,
    /// How many records the log holds.
    pub records: usize,
    /// How many of them sit below the floor.
    pub removable_records: usize,
    /// The on-disk bytes those records occupy. For a sealed piece this is its length scaled by
    /// the share of its records below the floor, which is exact for a piece wholly below the
    /// floor and for one wholly above it, and an even-spread estimate for the one the floor
    /// falls inside. For the piece being written it is the sum of the frames actually decoded.
    #[serde(default)]
    pub removable_bytes: u64,
    /// Files the log is in, the one being written included. This is what the gate now costs.
    pub pieces: usize,
    /// How many of those were answered from the NAME alone -- every sealed one.
    pub pieces_named: usize,
    /// Bytes read and decoded: the piece being written, and nothing else. Bounded by the rolling
    /// threshold, not by the log.
    pub bytes_decoded: u64,
    /// Records read and decoded, bounded the same way.
    pub records_decoded: usize,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexLogGcReport {
    pub shard_id: ShardId,
    pub retain_from_sequence: u64,
    #[serde(default)]
    pub max_entries_per_round: usize,
    pub records_before: usize,
    pub records_after: usize,
    pub records_removed: usize,
    #[serde(default)]
    pub removable_records_before_budget: usize,
    #[serde(default)]
    pub budget_exhausted: bool,
    pub bytes_before: u64,
    pub bytes_after: u64,
    /// On-disk bytes the sweep found reclaimable, whether or not it rewrote the log for them.
    #[serde(default)]
    pub reclaimable_bytes: u64,
    /// The sweep read the log, decided what was reclaimable, and did NOT rewrite it -- because
    /// nothing was reclaimable, or too little was to be worth the barrier. Distinguishes a log
    /// that had nothing to give from one that was rewritten and gave nothing, which otherwise
    /// look identical: both report zero records removed and the same bytes before and after.
    #[serde(default)]
    pub rewrite_skipped: bool,
    /// Bytes the round COPIED: what it wrote into the replacement for the piece being written.
    ///
    /// This is what a round costs. The collector used to rewrite every record it retained, so
    /// this number was the size of everything it KEPT, and a round that removed less copied
    /// more. Earlier pieces are now unlinked instead, and nothing in them is read or copied, so
    /// this is bounded by the piece being written however deep the log is.
    #[serde(default)]
    pub bytes_copied: u64,
    /// Whole pieces of the log this round unlinked.
    #[serde(default)]
    pub dropped_segments: usize,
    /// What those pieces held on disk.
    #[serde(default)]
    pub dropped_segment_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct LocalIndexLogStore {
    background_flush: Arc<background_flush::BackgroundFlush>,
    streams: Arc<IndexStreams>,
    root: Arc<IndexLogRoot>,
}

#[derive(Debug, Default)]
struct IndexStreams {
    // Handles are stable. Release the registry guard before using a writer.
    handles: crate::engine::shard_table::ShardTable<Arc<IndexStreamHandle>>,
    active_validation_files: Arc<AtomicUsize>,
    active_rewrite_bytes: Arc<AtomicUsize>,
    active_rewrite_cleanup_failed: Arc<AtomicBool>,
}

#[derive(Debug)]
struct IndexStreamHandle {
    writer: Arc<Mutex<IndexLogInner>>,
    validation_in_flight: AtomicBool,
    counters: Arc<IndexStreamCounters>,
    flush: Arc<std::sync::OnceLock<Arc<background_flush::StreamFlush>>>,
    /// The shard's current index meta. `None` until seeded from the log's last meta record.
    ///
    /// EVERY META WRITER GOES THROUGH THIS LOCK, and each writes the WHOLE meta: a record is a
    /// full copy, so a writer that built its
    /// record from anything but this cache would drop the fields the other writers own. Taken
    /// BEFORE the stream lock and never while holding it.
    meta: Arc<Mutex<Option<MetaItem>>>,
    /// `(index-log sequence, dumped WAL sequence)` of the bucket dump records not yet known to be
    /// under the base, oldest first: what the index-log collector must keep. Seeded by the load's
    /// fold and extended by every append; pruned against the base's anchor when read. A leaf lock:
    /// nothing else is taken while it is held.
    bucket_dumps: Arc<Mutex<Vec<(u64, u64)>>>,
}

#[derive(Clone, Copy)]
enum GcCaptureCut {
    Catalog(u64),
    BucketFrontier { wal: u64, index: u64 },
}

#[derive(Debug)]
struct IndexLogRoot {
    path: PathBuf,
    created: AtomicBool,
    create_lock: Mutex<()>,
    // Streams keep the scratch directory alive through any final flush.
    _scratch: Option<Arc<crate::scratch::ScratchDirGuard>>,
    pending_records: AtomicUsize,
    #[cfg(test)]
    pending_limit: usize,
}

// Keep the existing store-wide diagnostic totals without sharing a writer lock.
#[derive(Debug, Default)]
struct IndexStreamCounters {
    writes: AtomicU64,
    reads: AtomicU64,
    scans: AtomicU64,
    bytes_written: AtomicU64,
    bytes_read: AtomicU64,
    records_read: AtomicU64,
}

/// One sealed piece as the gate's ledger remembers it: what the piece's NAME says it holds and what
/// its file measured when it was sealed. `span` is `None` for a file under a sealed name that does
/// not parse, which the gate counts by size and never by records, exactly as a directory walk does.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SealedPieceFact {
    path: PathBuf,
    span: Option<IndexSegmentSpan>,
    bytes: u64,
}

/// The sealed pieces of one shard, in log order, with the totals the index-GC gate asks for kept
/// up to date as pieces are sealed and unlinked, so the gate reads them instead of adding them up.
///
/// The totals are RUNNING, not cached: every push and pop adjusts them, the way an append-time
/// counter is kept, and there is no walk for them to go stale against. `ends` holds cumulative
/// record spans. Mutable byte totals use a fixed-depth ordinal sum tree: replacing an interior
/// piece updates at most 65 nodes, never every later cumulative end. No file or payload lives there.
///
/// `irregular` counts what would make that prefix arithmetic wrong: a piece whose name does not
/// parse, and each neighbouring pair whose spans are not in order. While it is zero, every piece
/// before the one the floor falls inside is wholly below the floor and every piece after it wholly
/// above, so the gate's answer is a prefix sum plus one share -- exactly what the per-piece loop
/// computes. While it is not, the gate keeps that loop.
#[derive(Debug, Default)]
struct SealedLedger {
    facts: VecDeque<SealedPieceFact>,
    ends: VecDeque<u64>,
    base: u64,
    first_ordinal: u64,
    byte_totals: PieceBytes,
    named: usize,
    irregular: usize,
}

/// Owner-local metadata only. A point update and prefix query have fixed depth,
/// and removing the front also prunes its empty branch (no retired ordinal leak).
#[derive(Debug, Default)]
struct PieceBytes(Option<Box<PieceByteNode>>);

#[derive(Debug, Default)]
struct PieceByteNode {
    total: u128,
    children: [Option<Box<PieceByteNode>>; 2],
}

impl PieceBytes {
    fn set(&mut self, ordinal: u64, bytes: u64) {
        fn write(slot: &mut Option<Box<PieceByteNode>>, bits: u32, key: u64, bytes: u64) {
            if slot.is_none() && bytes == 0 { return; }
            let node = slot.get_or_insert_with(Default::default);
            if bits == 0 { node.total = u128::from(bytes); }
            else {
                let side = ((key >> (bits - 1)) & 1) as usize;
                write(&mut node.children[side], bits - 1, key, bytes);
                node.total = node.children.iter().flatten().map(|child| child.total).sum();
            }
            if node.total == 0 { *slot = None; }
        }
        write(&mut self.0, 64, ordinal, bytes);
    }

    fn before(&self, exclusive: u64) -> u64 {
        let mut node = self.0.as_deref();
        let mut total = 0u128;
        for bit in (0..64).rev() {
            let Some(held) = node else { break; };
            let side = ((exclusive >> bit) & 1) as usize;
            if side == 1 { total += held.children[0].as_ref().map_or(0, |child| child.total); }
            node = held.children[side].as_deref();
        }
        u64::try_from(total).unwrap_or(u64::MAX)
    }
}

impl SealedLedger {
    fn held_records(fact: &SealedPieceFact) -> u64 {
        fact.span.map_or(0, |span| span.end.saturating_sub(span.start))
    }

    /// Whether `next` may follow `previous` in a ledger the prefix arithmetic can trust.
    fn in_order(previous: &SealedPieceFact, next: &SealedPieceFact) -> bool {
        matches!((previous.span, next.span), (Some(before), Some(after)) if before.end <= after.start)
    }

    fn push_back(&mut self, fact: SealedPieceFact) {
        let before = self.ends.back().copied().unwrap_or(self.base);
        self.ends.push_back(before.saturating_add(Self::held_records(&fact)));
        let ordinal = self.first_ordinal.checked_add(self.facts.len() as u64).expect("sealed ordinal exhausted");
        assert!(ordinal < u64::MAX, "sealed ordinal exhausted");
        self.byte_totals.set(ordinal, fact.bytes);
        if fact.span.is_some() {
            self.named += 1;
        } else {
            self.irregular += 1;
        }
        if let Some(previous) = self.facts.back() {
            if fact.span.is_some() && previous.span.is_some() && !Self::in_order(previous, &fact) {
                self.irregular += 1;
            }
        }
        self.facts.push_back(fact);
    }

    fn pop_front(&mut self) -> Option<SealedPieceFact> {
        let fact = self.facts.pop_front()?;
        self.base = self.ends.pop_front().expect("one cumulative end per sealed piece");
        self.byte_totals.set(self.first_ordinal, 0);
        self.first_ordinal = self.first_ordinal.checked_add(1).expect("sealed ordinal exhausted");
        if fact.span.is_some() {
            self.named -= 1;
        } else {
            self.irregular -= 1;
        }
        if let Some(next) = self.facts.front() {
            if fact.span.is_some() && next.span.is_some() && !Self::in_order(&fact, next) {
                self.irregular -= 1;
            }
        }
        Some(fact)
    }

    fn drain_front(&mut self, count: usize) {
        for _ in 0..count {
            if self.pop_front().is_none() {
                break;
            }
        }
    }

    fn front(&self) -> Option<&SealedPieceFact> {
        self.facts.front()
    }

    fn containing(&self, sequence: u64) -> Option<&SealedPieceFact> {
        if self.irregular != 0 { return None; }
        let index = self.facts.partition_point(|fact| fact.span.expect("regular ledger").end <= sequence);
        self.facts.get(index).filter(|fact| fact.span.is_some_and(|span| span.start <= sequence))
    }

    fn at_or_after(&self, sequence: u64) -> Option<&SealedPieceFact> {
        if self.irregular != 0 { return None; }
        let index = self.facts.partition_point(|fact| fact.span.expect("regular ledger").end <= sequence);
        self.facts.get(index)
    }

    fn replace_piece_bytes(&mut self, sequence: u64, path: &Path, old: u64, new: u64) -> bool {
        if self.irregular != 0 || new > old { return false; }
        let index = self.facts.partition_point(|fact| fact.span.expect("regular ledger").end <= sequence);
        let Some(piece) = self.facts.get_mut(index) else { return false; };
        if piece.path != path || piece.bytes != old || !piece.span.is_some_and(|span| span.start <= sequence) { return false; }
        self.byte_totals.set(self.first_ordinal + index as u64, new);
        piece.bytes = new;
        true
    }

    fn iter(&self) -> std::collections::vec_deque::Iter<'_, SealedPieceFact> {
        self.facts.iter()
    }

    fn len(&self) -> usize {
        self.facts.len()
    }

    /// Cumulative (records, bytes) of the first `count` pieces.
    fn prefix(&self, count: usize) -> (u64, u64) {
        let end = if count == 0 { self.base } else { self.ends[count - 1] };
        (end - self.base, self.byte_totals.before(self.first_ordinal + count as u64))
    }

    /// On-disk bytes of every sealed piece.
    fn bytes(&self) -> u64 {
        self.prefix(self.facts.len()).1
    }

    /// Add this ledger's share of the gate's answer against `retain_from_sequence`.
    fn summarize(&self, summary: &mut IndexLogGateSummary, retain_from_sequence: u64) {
        if self.irregular > 0 {
            for fact in &self.facts {
                #[cfg(test)]
                SEALED_FACTS_VISITED.with(|visited| visited.set(visited.get() + 1));
                summary.pieces += 1;
                summary.bytes = summary.bytes.saturating_add(fact.bytes);
                if let Some(span) = fact.span {
                    add_sealed_piece(summary, span, fact.bytes, retain_from_sequence);
                }
            }
            return;
        }
        let (records, bytes) = self.prefix(self.facts.len());
        summary.pieces += self.facts.len();
        summary.pieces_named += self.named;
        summary.bytes = summary.bytes.saturating_add(bytes);
        summary.records = summary.records.saturating_add(records as usize);
        // Every span is named and in order, so `end` is non-decreasing along the ledger.
        let below = self.facts.partition_point(|fact| {
            fact.span.expect("a regular ledger names every piece").end <= retain_from_sequence
        });
        let (removable_records, removable_bytes) = self.prefix(below);
        summary.removable_records = summary.removable_records.saturating_add(removable_records as usize);
        summary.removable_bytes = summary.removable_bytes.saturating_add(removable_bytes);
        if let Some(straddling) = self.facts.get(below) {
            let span = straddling.span.expect("a regular ledger names every piece");
            let held = span.end.saturating_sub(span.start);
            let removable = span.end.min(retain_from_sequence).saturating_sub(span.start);
            summary.removable_records = summary.removable_records.saturating_add(removable as usize);
            if held > 0 {
                let share = (straddling.bytes as u128).saturating_mul(removable as u128) / held as u128;
                summary.removable_bytes = summary
                    .removable_bytes
                    .saturating_add(u64::try_from(share).unwrap_or(u64::MAX));
            }
        }
    }
}

impl From<VecDeque<SealedPieceFact>> for SealedLedger {
    fn from(facts: VecDeque<SealedPieceFact>) -> Self {
        let mut ledger = SealedLedger::default();
        for fact in facts {
            ledger.push_back(fact);
        }
        ledger
    }
}

impl From<Vec<SealedPieceFact>> for SealedLedger {
    fn from(facts: Vec<SealedPieceFact>) -> Self {
        VecDeque::from(facts).into()
    }
}

// Sealed pieces the gate visited one at a time on this thread: zero for a regular ledger, whatever
// its length. Per thread so a test reads only its own gate calls.
#[cfg(test)]
thread_local! {
    static SEALED_FACTS_VISITED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[derive(Debug)]
struct IndexLogInner {
    shard_id: ShardId,
    root: PathBuf,
    shared_root: Arc<IndexLogRoot>,
    counters: Arc<IndexStreamCounters>,
    flush: Arc<std::sync::OnceLock<Arc<background_flush::StreamFlush>>>,
    file_durability: Option<Arc<IndexFileDurability>>,
    failed_append: Option<FailedIndexAppend>,
    last_sequence_by_shard: HashMap<ShardId, u64>,
    // Valid only while the active file still has the path and length recorded below.
    active_span_by_shard: HashMap<ShardId, ActiveIndexSegment>,
    // Append-maintained sequence/frame ends, never record payloads.
    active_gate_records_by_shard: HashMap<ShardId, ActiveIndexGateRecords>,
    /// Changes whenever this writer invalidates the mutable piece, including failed renames.
    active_piece_epoch: Arc<()>,
    recovery_epoch: Arc<()>,
    recovery_mutations: Arc<AtomicUsize>,
    // Weak metadata handoff only: the cursor owns its files and never owns this writer.
    validation_source: std::sync::Weak<Mutex<active_validation::SourceLocation>>,
    // Last physically written frame, not the sequence assigned to queued records.
    active_written_tip: Option<(PathBuf, u64, u64)>,
    /// The piece being written: its path and on-disk length, MAINTAINED rather than asked of the
    /// filesystem. Set from one `stat` the first time it is needed after the stream opens or the
    /// piece is replaced (roll, rewrite), then advanced by every append. See `active_piece_len`.
    active_len_by_shard: HashMap<ShardId, (PathBuf, u64)>,
    /// Every SEALED piece of each shard, in log order, so the index-GC gate is arithmetic over
    /// memory instead of a directory listing and a `stat` per piece. Built by one listing the first
    /// time a shard's gate is asked and updated at the seal and unlink boundaries. A successful
    /// sweep retains the remaining facts after verifying the inventory and syncing the directory.
    /// Absent means unknown. One writer store per log directory makes the facts reusable.
    sealed_ledger_by_shard: HashMap<ShardId, SealedLedger>,
    catalog_prefix_cursor: Option<catalog_prefix_gc::PrefixCursor>,
    sealed_catalog_inventory_verified: bool,
    verified_sealed_bytes: u64,
    /// MANIFEST-CONFORMANCE FOLD: the index-log byte length recorded at the last catalog dump, per
    /// shard. `undumped_len_since_dump` subtracts this from the current on-disk length to get the
    /// undumped gap that drives the threshold-dump cadence. Reset to 0
    /// on process restart, so the first post-restart cycle may dump once -- harmless (a dump only
    /// materializes durable state that is already recoverable).
    last_dumped_len_by_shard: HashMap<ShardId, u64>,
    /// Bytes and block items of every item-carrying record appended since the process started, per
    /// shard: what an item costs in the log on average, which the collection's trigger multiplies
    /// by the shard's live item count. Not persisted -- a reopened store reads "all live" until its
    /// first appends measure an item, so the first rounds after a restart decline rather than scan
    /// the log to seed it.
    appended_item_totals_by_shard: HashMap<ShardId, live_share::AppendedItemTotals>,
    /// When the last catalog dump of a shard completed. Read by `ms_since_catalog_dump` to hold
    /// the next dump off until the minimum interval has passed.
    ///
    /// An `Instant`, not a wall clock, because the question is "how long since", and a wall
    /// clock that steps backwards would hold a dump off for as long as the step, while one that
    /// steps forward would release it early. A shard never dumped in this process has no entry,
    /// and no entry means no floor: the first dump after a restart is never delayed.
    last_dumped_at_by_shard: HashMap<ShardId, std::time::Instant>,
    /// THE TRUNCATION MARK: records whose sequence is below it are truncated. Every reader of the
    /// log's records passes over them and the gate does not count them, whether or not the bytes
    /// are still on disk; whole pieces wholly below it are unlinked when a collection reaches them.
    /// Moving it is how a collection truncates, so a truncation never rewrites the piece being
    /// written. Kept in memory, read from `truncation_mark_path` the first time a shard asks, and
    /// written there (atomically, without a barrier) when it moves. Losing a write loses nothing:
    /// a record is truncated only once a dump reflects it, so reading it again after a crash
    /// reads a record the load already passes over. Never moves down.
    truncated_before_by_shard: HashMap<ShardId, u64>,
    /// The buffer a delta append encodes its payload into, kept between appends.
    ///
    /// The encode used to start from an empty vector every time and grow it by doubling to the
    /// size of the record. Reusing one buffer leaves a steady stream of appends allocating
    /// nothing here after the first few, which is the arrangement the write-ahead log's
    /// `encode_scratch` already had. Held on `inner` rather than in a thread-local because the
    /// append holds this lock across the encode anyway, so there is no contention to avoid and
    /// no second place for it to live.
    encode_scratch: Vec<u8>,
    /// The buffer that payload is FRAMED into, kept for the same reason.
    ///
    /// Separate from the one above because the frame is built from the payload, so the two are
    /// alive at the same moment.
    frame_scratch: Vec<u8>,
    /// This stream's numbered delta records awaiting write, in the order
    /// they were accepted. Written as one batch per shard by the loop flusher, or by whichever
    /// call needs the log to be complete first.
    queued: Vec<PendingDelta>,
    queued_pending: PendingIndexRecords,
    /// Batches whose write failed, already encoded, in order. They are written again, whole and
    /// before anything newer, so a transient error costs a delay and never a hole.
    stuck: Vec<StuckBatch>,
    /// A batch has been taken out of `queued` and is being encoded without this lock. Anything that
    /// needs the log complete waits on `flight` until it is written, and never writes around it.
    flushing: bool,
    flight: Arc<std::sync::Condvar>,
}

/// The largest scratch buffer worth keeping between appends.
///
/// The buffers grow to the largest record this store has encoded and would otherwise hold that
/// capacity for the life of the process. Past this they are dropped instead. Same ceiling, and
/// the same reason, as `MAX_ENCODE_SCRATCH_BYTES` in the write-ahead encoder.
const MAX_INDEX_ENCODE_SCRATCH_BYTES: usize = 1024 * 1024;

impl IndexLogInner {
    /// The piece being written was just sealed under `span` at `bytes`: add it to the shard's
    /// sealed ledger if one is kept. A shard with no ledger yet needs nothing, because the first
    /// ledger it is given is read from the directory, sealed piece included.
    ///
    /// A new piece always has the highest sequence, so appending keeps the ledger in log order.
    fn note_sealed_piece(&mut self, shard_id: ShardId, span: IndexSegmentSpan, bytes: u64) {
        if let Some(ledger) = self.sealed_ledger_by_shard.get_mut(&shard_id) {
            ledger.push_back(SealedPieceFact {
                path: sealed_index_log_path(&self.root, shard_id, span),
                span: Some(span),
                bytes,
            });
            if self.sealed_catalog_inventory_verified {
                self.verified_sealed_bytes = self.verified_sealed_bytes.saturating_add(bytes);
            }
        }
    }

    /// The shard's truncation mark: records below this sequence are truncated. 0 = none.
    fn truncated_before(&mut self, shard_id: ShardId) -> u64 {
        #[cfg(test)]
        if TRUNCATION_MARK_IGNORED_FOR_PLANT.with(std::cell::Cell::get) {
            return 0;
        }
        if let Some(mark) = self.truncated_before_by_shard.get(&shard_id) {
            return *mark;
        }
        let mark = read_truncation_mark(&self.root, shard_id);
        self.truncated_before_by_shard.insert(shard_id, mark);
        mark
    }

    /// Truncate every record below `mark`. A mark at or below the current one changes nothing.
    /// The caller passes one past a record it has seen, never a floor it has not reached, so the
    /// mark can never cover a record not yet appended.
    fn truncate_before(&mut self, shard_id: ShardId, mark: u64) -> Result<bool, IndexLogError> {
        if mark <= self.truncated_before(shard_id) {
            return Ok(false);
        }
        write_truncation_mark(&self.root, shard_id, mark)?;
        self.truncated_before_by_shard.insert(shard_id, mark);
        #[cfg(test)]
        probe::TRUNCATION_MARK_MOVES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(true)
    }

    /// The sealed ledger of a shard, built by one listing if it is not kept yet.
    fn ensure_sealed_ledger(&mut self, shard_id: ShardId) {
        if self.sealed_ledger_by_shard.contains_key(&shard_id) {
            return;
        }
        self.sealed_catalog_inventory_verified = false;
        let active = index_log_path(&self.root, shard_id);
        let mut facts = VecDeque::new();
        for path in index_log_segment_paths(&self.root, shard_id) {
            if path == active {
                continue;
            }
            // A piece unlinked out from under the listing is simply not counted, as in the walk.
            let Ok(metadata) = storage::metadata(&path) else {
                continue;
            };
            facts.push_back(SealedPieceFact {
                span: sealed_index_log_span(&path, shard_id),
                path,
                bytes: metadata.len(),
            });
        }
        self.sealed_ledger_by_shard.insert(shard_id, facts.into());
    }

    fn reclaim_sealed_prefix(
        &mut self,
        inventory: &IndexGcInventory,
        covered: impl FnMut(&Path, IndexSegmentSpan) -> bool,
    ) -> Result<IndexGcRemovedPrefix, IndexLogError> {
        let result = inventory.unlink_prefix(covered, |path| storage::remove(path), sync_index_gc_parent);
        self.note_sealed_prefix_removed(inventory, result)
    }

    /// Bring the sealed ledger up to date with an unlink of `inventory`'s prefix, which may have
    /// run without this lock. The ledger is drained only when it still lists exactly the pieces
    /// the inventory captured; anything else -- a piece sealed meanwhile, an unlink that failed --
    /// drops it, and the next reader rebuilds it from one listing.
    fn note_sealed_prefix_removed(
        &mut self,
        inventory: &IndexGcInventory,
        result: Result<IndexGcRemovedPrefix, IndexLogError>,
    ) -> Result<IndexGcRemovedPrefix, IndexLogError> {
        self.recovery_epoch = Arc::new(());
        let shard_id = self.shard_id;
        if let Some(ledger) = self.sealed_ledger_by_shard.get_mut(&shard_id) {
            match &result {
                Ok(removed) if removed.directory_synced
                    && ledger.len() == inventory.sealed.len()
                    && ledger.iter().zip(&inventory.sealed).all(|(fact, piece)| {
                        piece.regular && piece.bytes.is_some_and(|bytes| {
                            fact.path == piece.path && fact.span == Some(piece.span) && fact.bytes == bytes
                        })
                    }) =>
                {
                    ledger.drain_front(removed.segments);
                    if self.sealed_catalog_inventory_verified {
                        self.verified_sealed_bytes = self.verified_sealed_bytes.saturating_sub(removed.bytes);
                    }
                }
                _ => {
                    self.sealed_ledger_by_shard.remove(&shard_id);
                }
            }
        }
        result
    }

    /// Make the log directory if `new` could not, and then never ask again.
    ///
    /// `new` already created it, and NOTHING IN THIS TREE REMOVES IT UNDER A LIVE STORE: the
    /// scratch guard's drop runs when the last clone is gone, the scratch sweep keeps every
    /// directory whose owning process is still alive (its own included), and the crash
    /// harness removes the directory from a SEPARATE process, after the writer has aborted and
    /// before the next one constructs its store. So the `create_dir_all` this replaces asked
    /// the kernel, on every single append, a question whose answer it already had -- 10,001
    /// `EEXIST` mkdirs in 10,002 at the measured size.
    ///
    /// If the directory IS gone, this no longer puts it back: the append's own `open` fails
    /// with the directory named in the error. The creation flag is shared by every stream.
    fn ensure_root(&self) -> Result<(), IndexLogError> {
        if self.shared_root.created.load(AtomicOrdering::Acquire) {
            return Ok(());
        }
        let _creating = self.shared_root.create_lock.lock().expect("index log root lock poisoned");
        if self.shared_root.created.load(AtomicOrdering::Relaxed) {
            return Ok(());
        }
        #[cfg(test)]
        probe::APPEND_ROOT_CREATES.fetch_add(1, AtomicOrdering::Relaxed);
        storage::create_dir_all(&self.root)?;
        self.shared_root.created.store(true, AtomicOrdering::Release);
        Ok(())
    }
}

#[derive(Debug)]
struct IndexFileDurability {
    path: PathBuf,
    gate: crate::flush_gate::FlushGate,
    directory_synced: AtomicBool,
}

impl IndexFileDurability {
    fn sync_directory(&self) -> std::io::Result<()> {
        if !self.directory_synced.load(AtomicOrdering::Acquire) {
            #[cfg(unix)]
            {
                let parent = self.path.parent().expect("Index file has a parent directory");
                let directory = storage::open_read(parent)?;
                crate::durability_metrics::record_barrier("engine_index_log_append_directory");
                directory.sync_all()?;
            }
            #[cfg(not(unix))]
            sync_parent_dir(&self.path)?;
            self.directory_synced.store(true, AtomicOrdering::Release);
        }
        Ok(())
    }
}

#[derive(Debug)]
struct FailedIndexAppend {
    path: PathBuf,
    file: StorageFile,
    prefix_end: u64,
    attempted_end: u64,
}

impl FailedIndexAppend {
    fn check_target(&self, max_len: u64) -> std::io::Result<()> {
        let held = self.file.metadata()?;
        let named = storage::metadata(&self.path)?;
        if !storage::same_piece(&held, &named) {
            return Err(std::io::Error::other("Index rollback file identity changed"));
        }
        if held.len() != named.len() || held.len() < self.prefix_end || held.len() > max_len {
            return Err(std::io::Error::other("Index rollback length changed"));
        }
        Ok(())
    }

    fn rollback(&self) -> std::io::Result<()> {
        self.check_target(self.attempted_end)?;
        #[cfg(test)]
        if FAIL_INDEX_TAIL_TRUNCATE.with(|fault| fault.replace(false)) {
            return Err(std::io::Error::other("injected Index tail truncation failure"));
        }
        self.file.set_len(self.prefix_end)?;
        crate::durability_metrics::record_barrier("engine_index_log_tail_rollback");
        self.file.sync_data()?;
        self.check_target(self.prefix_end)
    }
}

impl IndexLogInner {
    fn active_durability(&mut self, path: &Path) -> Arc<IndexFileDurability> {
        if self.file_durability.as_ref().is_some_and(|active| active.path.as_path() != path) {
            self.file_durability = None;
        }
        Arc::clone(self.file_durability.get_or_insert_with(|| Arc::new(IndexFileDurability {
            path: path.to_path_buf(), gate: Default::default(), directory_synced: AtomicBool::new(false),
        })))
    }

    fn invalidate_active_piece(&mut self) {
        self.recovery_epoch = Arc::new(());
        if let Some(source) = self.validation_source.upgrade() {
            let mut source = source.lock().expect("Index validation location poisoned");
            if matches!(&*source, active_validation::SourceLocation::Active { .. }) {
                *source = active_validation::SourceLocation::Stale;
            }
        }
        self.active_piece_epoch = Arc::new(());
        self.active_written_tip = None;
        self.file_durability = None;
        self.active_span_by_shard.remove(&self.shard_id);
        self.active_gate_records_by_shard.remove(&self.shard_id);
        self.active_len_by_shard.remove(&self.shard_id);
    }

    fn roll_active_piece(
        &mut self, path: &Path, length: u64, span: Option<IndexSegmentSpan>,
    ) -> Result<Option<IndexSegmentSpan>, IndexLogError> {
        self.check_append_fence()?;
        let result = roll_index_log_segment_at(&self.root, self.shard_id, path, length, span);
        if let Ok(Some(sealed)) = &result {
            self.note_validation_seal(path, length, *sealed);
        }
        if !matches!(&result, Ok(None)) {
            // A failed parent sync can follow a successful rename. Invalidate
            // before releasing the writer, including on the error path.
            self.invalidate_active_piece();
        }
        if result.is_err() {
            self.sealed_ledger_by_shard.remove(&self.shard_id);
        }
        result
    }

    fn note_validation_seal(&self, path: &Path, length: u64, span: IndexSegmentSpan) {
        if let Some(source) = self.validation_source.upgrade() {
            let mut source = source.lock().expect("Index validation location poisoned");
            if matches!(&*source, active_validation::SourceLocation::Active { path: held, epoch }
                if held == path && Arc::ptr_eq(epoch, &self.active_piece_epoch)) {
                *source = active_validation::SourceLocation::Sealed {
                    path: sealed_index_log_path(&self.root, self.shard_id, span), span, end: length,
                };
            }
        }
    }

    fn check_append_fence(&self) -> Result<(), IndexLogError> {
        if self.failed_append.is_some() {
            return Err(std::io::Error::new(std::io::ErrorKind::Interrupted,
                "Index append has an unresolved tail").into());
        }
        Ok(())
    }

    fn repair_failed_append(&mut self) -> Result<(), IndexLogError> {
        if let Some(failed) = &self.failed_append {
            #[cfg(unix)]
            {
                failed.rollback()?;
                self.failed_append = None;
            }
            #[cfg(not(unix))]
            {
                // Immediate rollback is serialized with the original write.
                // Deferred repair requires verifying the retained file identity.
                let _ = failed;
                return self.check_append_fence();
            }
        }
        Ok(())
    }

    fn write_active_frames(
        &mut self, path: &Path, base_len: u64, bytes: &[u8], sync_inline: bool,
    ) -> Result<StorageFile, IndexLogError> {
        self.check_append_fence()?;
        let mut file = storage::open_append(path)?;
        let written = (|| -> std::io::Result<()> {
            #[cfg(test)]
            if let Some(cut) = FAIL_PARTIAL_FRAME_WRITE.with(|cell| cell.take()) {
                file.write_all(&bytes[..cut.min(bytes.len())])?;
                return Err(std::io::Error::other("injected: the write stopped part-way"));
            }
            file.write_all(bytes)?;
            file.flush()?;
            if sync_inline {
                file.sync_data()?;
                self.active_durability(path).sync_directory()?;
            }
            Ok(())
        })();
        if let Err(error) = written {
            let failed = FailedIndexAppend {
                path: path.to_path_buf(), file, prefix_end: base_len,
                attempted_end: base_len.saturating_add(bytes.len() as u64),
            };
            if let Err(rollback) = failed.rollback() {
                self.failed_append = Some(failed);
                return Err(std::io::Error::new(rollback.kind(),
                    format!("Index write failed: {error}; rollback failed: {rollback}")).into());
            }
            return Err(error.into());
        }
        Ok(file)
    }
}


fn indexlog_enabled() -> bool {
    // The index-log is the delta served-index's durable per-write delta stream: the
    // load-time fold reconstructs the served index (at the original block addresses) from
    // these records, so it must be written in ALL builds, not just tests. It is kept
    // bounded by GC-at-compaction, which truncates every delta already folded into the
    // durably-rewritten base snapshot (retain-from-anchor). Always on.
    true
}

fn bulk_ingest_mode() -> bool {
    crate::engine::bulk_ingest_mode()
}

/// Defer the ack-path index-log fsync (WAL replay is the durable recovery source). This is the
/// single-barrier default; restored to a synchronous fsync only under the TS_WAL_LEGACY_RECOVERY
/// escape hatch (whose delta-fold recovery trusts the durable delta).
fn indexlog_wal_only_sync() -> bool {
    // See `block_store::block_wal_single_barrier`: one reader, in `engine`, so the three barriers
    // this hatch controls cannot end up disagreeing about whether it is set.
    !crate::engine::wal_legacy_recovery()
}

/// MANIFEST-CONFORMANCE FOLD, always on: the slab catalog is folded into the index-log
/// anchor at a threshold dump, and the per-write slab-manifest file is no longer the catalog's
/// source of truth (it is reconstructed on load from the durable blocks plus the folded anchor).
/// `TS_INDEX_CATALOG_FOLD` used to be able to skip all of it. It shipped dark (the flip once
/// broke proxy tests), then defaulted on once the upsert-delta and single-barrier work landed,
/// and nothing ever selected the off position again -- the five tests that exercise the fold
/// pinned it ON rather than off. The threshold dump is also what lets the embedded (proxy)
/// engine reclaim its index-log and WAL at all, so the off side disabled reclaim entirely.
///
/// The off side's compatibility claim still holds and is not conditional on anything: an anchor
/// whose `slabs` is empty serializes with no `zones` key, byte-identical to a pre-fold MetaItem.
/// `meta_item_without_zones_serializes_byte_identically_to_pre_fold` asserts exactly that.
///
/// How many bytes a threshold dump may WRITE for each byte it RELEASES.
///
/// A dump's cost is the whole served index; its release is the index log accrued since the
/// previous dump. Against a constant accrual threshold those two quantities have nothing to do
/// with each other, so bytes written per byte released is linear in the store: measured at 9.89
/// on a 20,000-record store and 84.23 on a 200,000-record one, for the same 4,000 records of work
/// in both. Requiring the accrual to reach `base_index / INDEX_DUMP_BASE_FRACTION_DIVISOR` before
/// a threshold dump fires bounds that figure at the divisor, whatever the store holds.
///
/// It is bought with index-log footprint. Between dumps the log may now stand at
/// `base_index / divisor` rather than at the configured floor -- 12.5% of the base index on top
/// of it at 8 -- and it still returns to its floor at every dump. That is the trade: the store's
/// steady-state disk grows by an eighth, and the bytes it writes to hold that bound stop growing
/// with it.
///
/// A constant rather than a deployment knob. It is a dimensionless ratio, it is the same at every
/// size by construction, and the deployment already sets the FLOOR through
/// `TS_INDEX_DUMP_WAL_GAP_BYTES`.
///
/// # WHY 8, AND WHY THE EXPRESSION STAYS A DIVISION OF THE BASE INDEX
///
/// Chosen on measurement rather than inherited. `index_write_amplification` drives this divisor
/// across a sweep and prices the WRITE side; `index_recovery_cost` recovers the same five stores
/// at the budget's high-water mark -- the worst moment a crash can pick -- and prices the READ
/// side. At 4,000 objects on the shipped routing range `0..1023`, physical bytes throughout:
///
/// ```text
///   divisor      b        a    index log    base read    WAL read    NAMED read    wall
///         2  1.3563    3.810      143,669      286,242     763,392     1,193,303  1671 ms
///         4  1.2125    5.715       61,768      243,537     566,784       872,089   405 ms
///         8  1.1159    9.658       28,807      223,389     493,056       745,252   252 ms
///        16  1.0609   17.511       14,409      213,124     468,480       696,013   249 ms
///        32  1.0347   30.083        7,245      208,503     443,904       659,652   228 ms
/// ```
///
/// The two sides are RECIPROCAL in `b - 1`. `a = b/(b-1)` is about `divisor + 1`, and the index
/// log a recovery reads is `(b - 1)` times the base index -- read WHOLE, because the default load
/// path's `latest_slab_catalog` walks every record to find the last one carrying a catalog, and
/// the piece-name decline buys nothing in a post-sweep state (measured: the sweep has already
/// dropped every piece the base reflects, so there is no piece left to decline). A looser budget
/// also dumps less often, which leaves a longer unreflected write-ahead tail, so the replay term
/// moves with the same threshold -- and that is the one term in a restore that is superlinear in
/// its own size (`restore_large_scale`: 89% of what a 200,000-record restart reads, 6.70x per
/// stored record for a 10x store).
///
/// So neither direction is free and the sweep identifies no interior optimum on its own -- the two
/// costs are in different units, one paid continuously and one per restart, and no measurement
/// fixes the exchange rate between them. What the measurement DOES decide is both ends:
///
/// - TIGHTER IS A BAD TRADE. 8 -> 16 costs 81% more bytes written per byte logged (9.658 ->
///   17.511) and takes 6.6% off what a recovery reads (745,252 -> 696,013 B). The first is paid on
///   every write for as long as the store is up; the second once per restart.
/// - LOOSER PAST `b = 2` CANNOT BE EXPRESSED HERE, AND SHOULD NOT BE. `b = 1 + 1/divisor` for
///   integer `divisor >= 1` confines `b` to `(1, 2]`, so `a >= 2` structurally; reaching
///   `a <= 1.25` needs `b = 5`, a threshold FOUR TIMES the base index. At the measured 0.1255
///   share that is a 32-fold increase in both the whole-log read and the unreflected tail -- a
///   recovery that reads several times the store it is recovering. A multiplier, a rational or a
///   configured byte value would each reach it; none of them should.
/// - LOOSER WITHIN REACH IS ARGUABLE AND NOT FORCED. 8 -> 4 buys 41% off `a` for 17% more recovery
///   read. It is the only move this measurement leaves open, and it would spend the budget on a
///   read that is currently UNBOUNDED rather than on one that is minimal: the catalog walk needs
///   one record and reads the whole log for it. Bounding that read is the prerequisite for
///   revisiting this constant, not a reason to move it first.
///
/// AND THAT IS WHY THE FORM STAYS A DIVISION. Every budget the evidence supports lies in
/// `(1, 2]`, which a division of the base index expresses exactly; a multiplier or a rational
/// would only widen the reachable range into the region the recovery measurement refuses. A
/// configured byte value would give up the property every figure above depends on -- the threshold
/// is a FRACTION of the base index, so `b`, `a` and the recovery's index-log term are the same at
/// every store size, measured at 0.1290 and 0.1255 of the base index across a 5.2x corpus.
pub const INDEX_DUMP_BASE_FRACTION_DIVISOR: u64 = 8;

/// The accrual a threshold dump must have to show for itself: the configured floor, raised so a
/// dump never writes more than `divisor` bytes of base index per byte of index log it releases.
///
/// `configured_threshold_bytes` is a FLOOR and never a ceiling. A store whose base index is
/// smaller than `divisor * configured_threshold_bytes` keeps exactly the cadence it has today --
/// the relative term can only ever make a dump wait for MORE to release, never fire earlier -- so
/// nothing below the crossover changes behaviour at all.
///
/// A zero configured floor DISABLES threshold dumping: `should_dump_index_catalog` refuses every
/// undumped length against it, `u64::MAX` included, which is how an operator pins dumps to
/// compaction and unload only. The relative term is a `max` against a quantity that grows without
/// bound, so it would silently switch threshold dumping back ON for exactly the largest stores --
/// the ones an operator who set a zero was most likely protecting. A zero in either position
/// therefore returns the configured value unchanged and leaves the caller the decision it had.
pub fn effective_index_dump_threshold_bytes(
    configured_threshold_bytes: u64,
    base_index_bytes: u64,
    divisor: u64,
) -> u64 {
    if configured_threshold_bytes == 0 || divisor == 0 {
        return configured_threshold_bytes;
    }
    configured_threshold_bytes.max(base_index_bytes / divisor)
}

/// Threshold decision for the background catalog/index dump, mirroring this design
/// index-meta dump gate (the dump-delay check compares the undumped
/// WAL length against the 1 MiB gap). `undumped_bytes` is the served-index-log growth since
/// the last dumped watermark; when it crosses `gap_bytes` the dump fires. A zero gap disables
/// the cadence (never dump on threshold) so an operator can pin dumps to compaction/unload only.
pub fn should_dump_index_catalog(undumped_bytes: u64, gap_bytes: u64) -> bool {
    gap_bytes > 0 && undumped_bytes >= gap_bytes
}

/// The threshold decision above, with a floor on how often it may say yes.
///
/// `ms_since_dump` is `None` for a shard this process has never dumped, which is not a dump
/// "0 ms ago" -- it is no dump at all, and nothing to wait behind. Getting that backwards would
/// silence the first dump after every restart for the length of the interval, on exactly the
/// engine that has the most to reclaim.
///
/// A zero interval is no floor at all, so the byte gap alone decides. That is what a test which
/// is not exercising the timer passes, and it says so by passing it.
pub fn should_dump_index_catalog_now(
    undumped_bytes: u64,
    gap_bytes: u64,
    ms_since_dump: Option<u64>,
    min_interval_ms: u64,
) -> bool {
    if !should_dump_index_catalog(undumped_bytes, gap_bytes) {
        return false;
    }
    match ms_since_dump {
        Some(elapsed) => elapsed >= min_interval_ms,
        None => true,
    }
}

impl LocalIndexLogStore {
    /// On-disk byte length of a shard's index-log file (0 if absent). Used as the "undumped
    /// length" signal for the threshold-dump cadence: the growth of this file since the last
    /// dumped watermark is the undumped-length signal.
    pub fn log_len_bytes(&self, shard_id: ShardId) -> u64 {
        let stream = self.stream(shard_id);
        let mut inner = lock_stream_flushed(&stream);
        log_len_bytes_locked(&mut inner, shard_id)
    }

    /// COMMIT THE SHARD'S INDEX LOG: write every queued record and make the active piece durable,
    /// reporting a failure rather than logging it. The batch path writes queued frames without a
    /// sync, so a record written but not synced can still be lost with the machine. A purge takes
    /// this before it destroys anything, so no queued re-point is lost behind a slab it unlinks.
    pub(crate) fn commit_queued(&self, shard_id: ShardId) -> Result<(), IndexLogError> {
        let stream = self.stream(shard_id);
        let mut inner = stream.lock().expect("index log lock poisoned");
        inner = flush_queued_ok(&stream, inner)?;
        let (active, _) = active_index_log(&inner.root, shard_id);
        if active.exists() {
            storage::open_append(&active)?.sync_data().map_err(IndexLogError::Io)?;
            inner.active_durability(&active).sync_directory().map_err(IndexLogError::Io)?;
        }
        Ok(())
    }

    /// [`Self::log_len_bytes`] WITHOUT finishing the queue first: the bytes already written, not
    /// counting records still queued. For pressure gauges and metrics, which only need to know how
    /// long the log is roughly, and which must not do the writers' batch I/O under the stream lock
    /// to find out (`log_len_bytes` encodes and writes every queued record before it answers).
    /// The index stage's floor checks use it too: they only decide whether the stage has work.
    /// Callers that act on the log -- a dump, a collection, a truncation -- keep the flushed read.
    ///
    /// THE BYTES EXCLUDE THE QUEUE, while [`Self::last_sequence_unflushed`] INCLUDES it (a queued
    /// record is numbered at enqueue), so `last_sequence - dumped` counts records accepted but not
    /// yet written. The pair disagreeing is deliberate. With `failed_append` set this returns 0,
    /// exactly as the flushed read does.
    pub fn log_len_bytes_unflushed(&self, shard_id: ShardId) -> u64 {
        let stream = self.stream(shard_id);
        let mut inner = stream.lock().expect("index log lock poisoned");
        log_len_bytes_locked(&mut inner, shard_id)
    }

    /// The last sequence numbered for a shard WITHOUT finishing the queue first. A queued record
    /// is numbered when it is appended, so this includes records not yet written. For gauges.
    /// With `failed_append` set this returns 0; it never encodes, writes or clears the queue.
    pub fn last_sequence_unflushed(&self, shard_id: ShardId) -> u64 {
        let stream = self.stream(shard_id);
        let mut inner = stream.lock().expect("index log lock poisoned");
        if inner.failed_append.is_some() {
            return 0;
        }
        match inner.last_sequence_by_shard.get(&shard_id).copied() {
            Some(sequence) => sequence,
            None => {
                TAIL_SCANS.with(|cell| cell.set(cell.get().saturating_add(1)));
                let sequence = last_sequence_at(&inner.root, shard_id).unwrap_or(0);
                inner.last_sequence_by_shard.insert(shard_id, sequence);
                sequence
            }
        }
    }

    /// Records numbered and queued for a shard but not yet written. Test only.
    #[cfg(test)]
    pub(crate) fn queued_records_for_test(&self, shard_id: ShardId) -> usize {
        self.stream(shard_id).lock().expect("index log lock poisoned").queued.len()
    }
}

fn log_len_bytes_locked(inner: &mut IndexLogInner, shard_id: ShardId) -> u64 {
    {
        if inner.failed_append.is_some() {
            return 0;
        }
        // Every piece, not just the one being written. After a roll the active piece is the
        // NEWEST and smallest part of the log, so reporting its length as the log's length makes
        // a log SHRINK as it grows -- and the dump cadence that reads this would stop firing
        // exactly when there is most to dump.
        //
        // The sealed pieces come from the ledger (no directory listing, no `stat` per piece once
        // the shard's ledger is kept) and the piece being written is its maintained length. Equal to
        // `index_log_total_bytes`, which the test over the ledger compares it against.
        inner.ensure_sealed_ledger(shard_id);
        let sealed = inner
            .sealed_ledger_by_shard
            .get(&shard_id)
            .map(SealedLedger::bytes)
            .unwrap_or(0);
        let path = index_log_path(&inner.root, shard_id);
        let active = active_piece_len(inner, shard_id, &path).unwrap_or(0);
        sealed.saturating_add(active)
    }
}

impl LocalIndexLogStore {
    /// Undumped index-log length for a shard: the on-disk byte growth since the last catalog
    /// dump (`mark_catalog_dumped`). This is the native analog of this design
    /// the undumped WAL length, and is the signal compared against `index_dump_wal_gap_bytes`
    /// to decide a threshold dump. A shard never dumped this process (or freshly restarted)
    /// reports the whole current length.
    /// Milliseconds since this shard's last catalog dump, or `None` if it has not dumped in
    /// this process. Feeds `should_dump_index_catalog_now`'s interval check.
    pub fn ms_since_catalog_dump(&self, shard_id: ShardId) -> Option<u64> {
        let stream = self.stream(shard_id);
        let inner = lock_stream_flushed(&stream);
        inner
            .last_dumped_at_by_shard
            .get(&shard_id)
            .map(|at| at.elapsed().as_millis() as u64)
    }

    pub fn undumped_len_since_dump(&self, shard_id: ShardId) -> u64 {
        let stream = self.stream(shard_id);
        let inner = lock_stream_flushed(&stream);
        if inner.failed_append.is_some() {
            return 0;
        }
        let current = index_log_total_bytes(&inner.root, shard_id);
        let dumped = inner
            .last_dumped_len_by_shard
            .get(&shard_id)
            .copied()
            .unwrap_or(0);
        current.saturating_sub(dumped)
    }

    /// Record that a catalog dump captured the shard's index-log up to its current on-disk
    /// length, resetting the undumped gap to 0. Called by the engine ONLY after the dump's base
    /// index + folded anchor are durably written, so the watermark never advances past
    /// non-durable state (restart-during-dump re-dumps rather than skipping).
    pub fn mark_catalog_dumped(&self, shard_id: ShardId) {
        let stream = self.stream(shard_id);
        let mut inner = lock_stream_flushed(&stream);
        if inner.failed_append.is_some() {
            return;
        }
        let current = index_log_total_bytes(&inner.root, shard_id);
        inner.last_dumped_len_by_shard.insert(shard_id, current);
        // Stamped in the same call as the length, so the two halves of the cadence -- how much
        // has accumulated, and how long ago -- can never disagree about which dump they describe.
        inner
            .last_dumped_at_by_shard
            .insert(shard_id, std::time::Instant::now());
    }

    /// The most recent `MetaItem` anchor carrying a folded slab catalog, or `None` if no
    /// anchor with a non-empty `slabs` list has been written. Used on load (gate on) to seed the
    /// block-store slab catalog from the folded anchor when the slab-manifest file is absent.
    pub fn latest_slab_catalog(&self, shard_id: ShardId) -> Result<Option<MetaItem>, IndexLogError> {
        // The LAST matching record wins, so this cannot stop early -- but it never needed to
        // hold the records it walks past. It kept every record in the log, with every item each
        // one carries, to take one field out of one of them.
        let mut latest = None;
        self.for_each_delta_record(shard_id, 0, |record| {
            if let Some(meta) = record.meta {
                if !meta.slabs.is_empty() {
                    latest = Some(meta);
                }
            }
        })?;
        Ok(latest)
    }

    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self::with_root(root.into(), None)
    }

    fn with_root(path: PathBuf, scratch: Option<Arc<crate::scratch::ScratchDirGuard>>) -> Self {
        let created = storage::create_dir_all(&path).is_ok();
        let streams = Arc::new(IndexStreams::default());
        Self {
            background_flush: Arc::new(background_flush::BackgroundFlush::new(Arc::clone(&streams))),
            streams,
            root: Arc::new(IndexLogRoot {
                path, created: AtomicBool::new(created), create_lock: Mutex::new(()),
                _scratch: scratch,
                pending_records: AtomicUsize::new(0),
                #[cfg(test)]
                pending_limit: MAX_PENDING_DELTAS,
            }),
        }
    }

    fn handle(&self, shard_id: ShardId) -> Arc<IndexStreamHandle> {
        if let Some(handle) = self.streams.handles.get(shard_id) {
            return handle;
        }
        let mut handles = self.streams.handles.write().expect("index stream registry poisoned");
        let handle = handles.entry(shard_id).or_insert_with(|| {
            let counters = Arc::new(IndexStreamCounters::default());
            let flush = Arc::new(std::sync::OnceLock::new());
            let writer = Arc::new(Mutex::new(IndexLogInner {
                shard_id,
                root: self.root.path.clone(),
                shared_root: Arc::clone(&self.root),
                counters: Arc::clone(&counters),
                flush: Arc::clone(&flush),
                file_durability: None,
                failed_append: None,
                last_sequence_by_shard: HashMap::new(),
                active_span_by_shard: HashMap::new(),
                active_gate_records_by_shard: HashMap::new(),
                active_piece_epoch: Arc::new(()),
                recovery_epoch: Arc::new(()),
                recovery_mutations: Arc::default(),
                validation_source: Default::default(),
                active_written_tip: None,
                active_len_by_shard: HashMap::new(),
                sealed_ledger_by_shard: HashMap::new(),
                catalog_prefix_cursor: None,
                sealed_catalog_inventory_verified: false,
                verified_sealed_bytes: 0,
                last_dumped_len_by_shard: HashMap::new(),
                appended_item_totals_by_shard: HashMap::new(),
                last_dumped_at_by_shard: HashMap::new(),
                truncated_before_by_shard: HashMap::new(),
                encode_scratch: Vec::new(),
                frame_scratch: Vec::new(),
                queued: Vec::new(),
                queued_pending: PendingIndexRecords { root: Arc::clone(&self.root), count: 0 },
                stuck: Vec::new(),
                flushing: false,
                flight: Arc::new(std::sync::Condvar::new()),
            }));
            Arc::new(IndexStreamHandle {
                writer,
                validation_in_flight: AtomicBool::new(false),
                counters,
                flush,
                meta: Arc::new(Mutex::new(None)),
                bucket_dumps: Arc::new(Mutex::new(Vec::new())),
            })
        });
        Arc::clone(handle)
    }

    fn stream(&self, shard_id: ShardId) -> Arc<Mutex<IndexLogInner>> {
        Arc::clone(&self.handle(shard_id).writer)
    }

    fn meta_slot(&self, shard_id: ShardId) -> Arc<Mutex<Option<MetaItem>>> {
        Arc::clone(&self.handle(shard_id).meta)
    }

    fn bucket_dump_slot(&self, shard_id: ShardId) -> Arc<Mutex<Vec<(u64, u64)>>> {
        Arc::clone(&self.handle(shard_id).bucket_dumps)
    }

    /// Replace what the store knows of the shard's bucket dump records above its base: the load's
    /// fold calls this with every record it folded.
    pub fn note_bucket_dumps_above_base(&self, shard_id: ShardId, records: Vec<(u64, u64)>) {
        *self.bucket_dump_slot(shard_id).lock().expect("bucket dump list poisoned") = records;
    }

    /// Whether any bucket dump record is noted for the shard, so a caller can skip reading the
    /// base's anchor when there is nothing to compare it with.
    pub fn has_bucket_dumps_noted(&self, shard_id: ShardId) -> bool {
        !self.bucket_dump_slot(shard_id).lock().expect("bucket dump list poisoned").is_empty()
    }

    /// The index-log sequence of the oldest bucket dump record above a base at `base_anchor`: the
    /// load needs it and every record after it, so the collector must keep them. Records at or
    /// below the anchor are in the base and are forgotten here.
    pub fn first_bucket_dump_above(&self, shard_id: ShardId, base_anchor: u64) -> Option<u64> {
        let slot = self.bucket_dump_slot(shard_id);
        let mut noted = slot.lock().expect("bucket dump list poisoned");
        noted.retain(|(_, dumped_wal_sequence)| *dumped_wal_sequence > base_anchor);
        noted.iter().map(|(sequence, _)| *sequence).min()
    }

    /// The last meta record in the shard's log, whatever it carries.
    fn latest_meta_in_log(
        &self, shard_id: ShardId,
        _serialized: &std::sync::MutexGuard<'_, Option<MetaItem>>,
    ) -> Result<Option<MetaItem>, IndexLogError> {
        let mut latest = None;
        // All Meta producers retain this shard's metadata serialization guard.
        // Content appends may proceed while the fixed descriptor is decoded.
        self.walk_delta_records(shard_id, 0, 0, IndexReadMode::MetadataSnapshot, |record| {
            if let Some(meta) = record.meta {
                latest = Some(meta);
            }
        }, None)?;
        Ok(latest)
    }

    /// Changes the shard's meta under the meta lock and appends the whole of it, durably:
    /// version bumped, timestamp stamped, one record. The
    /// cache moves only once the record is written, so a failed append leaves it as the log has it.
    fn on_meta_update(
        &self,
        shard_id: ShardId,
        change: impl FnOnce(&mut MetaItem),
    ) -> Result<(MetaItem, u64), IndexLogError> {
        self.on_meta_update_with(shard_id, true, change)
    }

    /// THE PERIODIC META REFRESH: the shard's meta as it stands, version bumped and timestamp
    /// stamped, appended as one record that nothing waits on (queued with the log's other
    /// non-durable records, not synced on its own). The storage manager's prepare step calls this
    /// about once a second. No meta field changes.
    pub fn refresh_meta(&self, shard_id: ShardId) -> Result<u64, IndexLogError> {
        let (_, sequence) = self.on_meta_update_with(shard_id, false, |_| {})?;
        Ok(sequence)
    }

    /// [`Self::on_meta_update`], with the append durable or queued as `durable` says.
    fn on_meta_update_with(
        &self,
        shard_id: ShardId,
        durable: bool,
        change: impl FnOnce(&mut MetaItem),
    ) -> Result<(MetaItem, u64), IndexLogError> {
        self.on_meta_update_with_capture(shard_id, durable, change, false)
            .map(|(meta, sequence, _)| (meta, sequence))
    }

    fn on_meta_update_with_capture(
        &self, shard_id: ShardId, durable: bool, change: impl FnOnce(&mut MetaItem),
        capture_frontier: bool,
    ) -> Result<(MetaItem, u64, Option<CatalogIndexGc>), IndexLogError> {
        let slot = self.meta_slot(shard_id);
        let mut cached = slot.lock().expect("index meta lock poisoned");
        let mut meta = match cached.as_ref() {
            Some(meta) => meta.clone(),
            None => self.latest_meta_in_log(shard_id, &cached)?.unwrap_or_default(),
        };
        change(&mut meta);
        meta.version += 1;
        meta.timestamp_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_millis() as u64);
        #[cfg(test)]
        if let Some(clock) = crate::test_clock::now_ms() { meta.timestamp_ms = clock; }
        let mut authority = None;
        let capture = capture_frontier.then_some((GcCaptureCut::BucketFrontier {
            wal: meta.dumped_wal_sequence, index: meta.dumped_index_sequence,
        }, &mut authority));
        let appended = self.append_delta_inner(
            shard_id, Vec::new(), Vec::new(), None, Some(meta.clone()), false.into(), durable,
            Relocation::default(), None, capture,
        );
        let sequence = match appended {
            Ok(sequence) => sequence,
            Err(error) => {
                let retired = cached.take();
                drop(cached); drop(retired);
                return Err(error);
            }
        };
        *cached = Some(meta.clone());
        Ok((meta, sequence, authority))
    }

    /// THE DUMPED LOG ID, set by the storage manager once a dump's blocks are durable:
    /// records that every WAL
    /// record at or below `wal_sequence`, and every index record at or below `index_sequence`,
    /// is reflected in dumped state. One meta record, durable before this returns; the other
    /// meta fields are carried forward unchanged.
    ///
    /// LOCK ORDER: the caller must have finished every block append of the dump. A slab roll
    /// writes this same meta, so holding a block writer across this call is fine, but holding
    /// the meta lock across a block append is not -- and this function never does.
    pub fn set_dumped_wal_sequence(
        &self,
        shard_id: ShardId,
        wal_sequence: u64,
        index_sequence: u64,
    ) -> Result<u64, IndexLogError> {
        let (_, sequence) = self.on_meta_update(shard_id, |meta| {
            meta.dumped_wal_sequence = wal_sequence;
            meta.dumped_index_sequence = index_sequence;
        })?;
        Ok(sequence)
    }

    pub(crate) fn set_dumped_frontier_for_gc(
        &self, shard: ShardId, wal: u64, index: u64,
    ) -> Result<(u64, Option<CatalogIndexGc>), IndexLogError> {
        let (_, sequence, authority) = self.on_meta_update_with_capture(shard, true, |meta| {
            meta.dumped_wal_sequence = wal;
            meta.dumped_index_sequence = index;
        }, true)?;
        Ok((sequence, authority))
    }

    /// THE SHARD'S SLABS, recorded as one meta record: replaces the slab list, bumps
    /// `slab_version` and stamps it on every entry, and carries every other meta field forward.
    /// Durable before this returns.
    ///
    /// LOCK ORDER: called by a slab roll while it holds that shard's block writer, so the order is
    /// block writer -> meta lock -> index stream lock. Nothing here takes a block writer.
    pub fn set_slabs(
        &self,
        shard_id: ShardId,
        slabs: Vec<SlabCatalogEntry>,
    ) -> Result<u64, IndexLogError> {
        let (_, sequence) = self.on_meta_update(shard_id, |meta| {
            meta.slab_version += 1;
            let version = meta.slab_version;
            let named: std::collections::BTreeSet<u64> =
                slabs.iter().map(|entry| entry.block_slab_id).collect();
            let unowned: Vec<SlabCatalogEntry> = std::mem::take(&mut meta.slabs)
                .into_iter()
                .filter(|entry| entry.owner_shard_id.is_none() && !named.contains(&entry.block_slab_id))
                .collect();
            meta.slabs = slabs;
            meta.slabs.extend(unowned);
            for entry in &mut meta.slabs {
                entry.version = version;
            }
        })?;
        Ok(sequence)
    }

    /// The dumped frontier as
    /// `(wal_sequence, index_sequence)`, or `None` when no dump has been recorded. Read from the
    /// cache, seeded from the log's last meta record the first time it is asked.
    pub fn dumped_wal_sequence(&self, shard_id: ShardId) -> Result<Option<(u64, u64)>, IndexLogError> {
        let slot = self.meta_slot(shard_id);
        let mut cached = slot.lock().expect("index meta lock poisoned");
        if cached.is_none() {
            *cached = Some(self.latest_meta_in_log(shard_id, &cached)?.unwrap_or_default());
        }
        Ok(cached.as_ref()
            .filter(|meta| meta.dumped_wal_sequence > 0)
            .map(|meta| (meta.dumped_wal_sequence, meta.dumped_index_sequence)))
    }

    fn aggregate_stats(&self) -> IndexLogStats {
        let handles: Vec<_> = self.streams.handles.read().expect("index stream registry poisoned")
            .values().map(|handle| Arc::clone(&handle.counters)).collect();
        let mut stats = IndexLogStats::default();
        for counters in handles {
            stats.writes += counters.writes.load(AtomicOrdering::Relaxed);
            stats.reads += counters.reads.load(AtomicOrdering::Relaxed);
            stats.scans += counters.scans.load(AtomicOrdering::Relaxed);
            stats.bytes_written += counters.bytes_written.load(AtomicOrdering::Relaxed);
            stats.bytes_read += counters.bytes_read.load(AtomicOrdering::Relaxed);
            stats.records_read += counters.records_read.load(AtomicOrdering::Relaxed);
        }
        stats
    }

    pub fn append_index_bytes(
        &self,
        shard_id: ShardId,
        index_bytes: &[u8],
    ) -> Result<u64, IndexLogError> {
        if bulk_ingest_mode() || !indexlog_enabled() {
            return Ok(0);
        }
        // This once asserted the bytes parse as JSON, from when this appender spliced the whole
        // index into the record. It no longer does -- it writes a digest and a length, and never
        // looks inside -- so the JSON demand was a precondition that outlived its reason, and it
        // fires the moment the index is written in its binary container. Assert what this code
        // actually needs: that it was handed an index at all, in either format a reader accepts.
        debug_assert!(
            crate::engine::bytes_look_like_served_index(index_bytes),
            "index-log anchor was handed {} bytes that are not a served index in any known format",
            index_bytes.len()
        );
        let stream = self.stream(shard_id);
        let mut inner = stream.lock().expect("index log lock poisoned");
        inner = flush_queued_ok(&stream, inner)?;
        inner.ensure_root()?;
        let last_sequence = match inner.last_sequence_by_shard.get(&shard_id).copied() {
            Some(sequence) => sequence,
            None => {
                let sequence = last_sequence_at(&inner.root, shard_id)?;
                inner.last_sequence_by_shard.insert(shard_id, sequence);
                sequence
            }
        };
        // Seal the piece being written if this record would take it past the rolling threshold,
        // so reclaim has whole pieces to unlink instead of a file to rewrite. The check is a
        // stat; the piece is walked only when the in-memory span is unavailable, never to
        // answer "is this piece full" on every write.
        //
        // AFTER the sequence probe above, not before it. That probe is what trims a tail a crash
        // left half-written, and only the piece being written is ever trimmed -- so rolling first
        // would seal the torn bytes into a piece nothing trims again, and the piece's recorded
        // end would be taken from the last record before them.
        // ONE probe, for both questions. This resolves which file the shard's log is being
        // written to and how long it is; the roll needs the length, the open needs the name,
        // and asking separately is what made the append probe the same path twice per record.
        let (mut active, active_len) = active_index_log(&inner.root, shard_id);
        let cached_span = active_span_at(&inner, shard_id, &active, active_len);
        let sealed =
            inner.roll_active_piece(&active, active_len, cached_span)?;
        let rolled = sealed.is_some();
        if let Some(span) = sealed {
            inner.note_sealed_piece(shard_id, span, active_len);
            // Re-resolve ONLY here. The seal RENAMES the piece away, and that rename is the one
            // event that can change which name the next record belongs under -- so the answer is
            // taken again exactly when it has been invalidated, and never cached past it. A roll
            // is 1 append in 1,000 at the rolling default, so this costs nothing per record.
            active = active_index_log(&inner.root, shard_id).0;
        }
        let next_sequence = last_sequence.saturating_add(1);
        // Record WHICH index this checkpoint anchors, not a second copy of it.
        //
        // This used to splice the whole served index into the record -- 2.31 MB for a 2,000-key
        // shard, written again here after it had just been written to the index file. Nothing
        // ever read it back: every path that reconstructs a shard decodes the index FILE or a
        // dump manifest, and the log's own readers take only `sequence` (the tail scan and the
        // GC anchor probe) or raw bytes (the debug stream). Removing the payload and running
        // the reload, recovery-sweep, storage-lifecycle, dump, index-format, load-index and
        // anchor suites changed nothing -- 77 tests, all still green.
        //
        // The digest keeps what the copy was actually good for: an anchor can still be checked
        // against the index file it claims to describe.
        let digest = {
            use sha2::{Digest, Sha256};
            let mut hasher = Sha256::new();
            hasher.update(index_bytes);
            hasher.finalize().to_vec()
        };
        let index_len = index_bytes.len();
        let anchor = IndexAnchorRecord {
            shard_id,
            sequence: next_sequence,
            index_sha256: digest,
            index_len: index_len as u64,
        };
        let bytes = crate::log_framing::encode_record(&encode_index_payload(
            &anchor,
            INDEX_LOG_SHAPE_ANCHOR,
        )?);
        // Under the single-barrier default the WAL covers this checkpoint's
        // deferred sync. The legacy mode waits before publishing the anchor.
        inner.write_active_frames(
            &active, if rolled { 0 } else { active_len }, &bytes, !indexlog_wal_only_sync(),
        )?;
        inner.counters.writes.fetch_add(1, AtomicOrdering::Relaxed);
        #[cfg(test)]
        probe::APPENDS_COMPLETED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        inner.counters.bytes_written.fetch_add(bytes.len() as u64, AtomicOrdering::Relaxed);
        inner.last_sequence_by_shard.insert(shard_id, next_sequence);
        note_active_append(
            &mut inner,
            shard_id,
            &active,
            if rolled { 0 } else { active_len },
            bytes.len() as u64,
            next_sequence,
            None,
            false,
        );
        Ok(next_sequence)
    }

    /// Appends one [`BucketDumpRecord`] per dumped bucket, in order, and makes the last one durable
    /// before returning: the dump's per-bucket index records, which go to the log BEFORE the meta
    /// record that records the dump's frontier. Returns the sequences written.
    pub fn append_bucket_dumps(
        &self,
        shard_id: ShardId,
        dumps: Vec<BucketDump>,
    ) -> Result<Vec<u64>, IndexLogError> {
        if dumps.is_empty() || bulk_ingest_mode() || !indexlog_enabled() {
            return Ok(Vec::new());
        }
        let stream = self.stream(shard_id);
        let mut inner = stream.lock().expect("index log lock poisoned");
        inner = flush_queued_ok(&stream, inner)?;
        inner.ensure_root()?;
        let mut last_sequence = match inner.last_sequence_by_shard.get(&shard_id).copied() {
            Some(sequence) => sequence,
            None => {
                let sequence = last_sequence_at(&inner.root, shard_id)?;
                inner.last_sequence_by_shard.insert(shard_id, sequence);
                sequence
            }
        };
        let count = dumps.len();
        let mut sequences = Vec::with_capacity(count);
        let mut noted = Vec::with_capacity(count);
        for (position, dump) in dumps.into_iter().enumerate() {
            let (mut active, active_len) = active_index_log(&inner.root, shard_id);
            let cached_span = active_span_at(&inner, shard_id, &active, active_len);
            let sealed = inner.roll_active_piece(&active, active_len, cached_span)?;
            let rolled = sealed.is_some();
            if let Some(span) = sealed {
                inner.note_sealed_piece(shard_id, span, active_len);
                active = active_index_log(&inner.root, shard_id).0;
            }
            let next_sequence = last_sequence.saturating_add(1);
            let record_dumped_wal_sequence = dump.dumped_wal_sequence;
            let record = BucketDumpRecord {
                shard_id,
                sequence: next_sequence,
                routing_bucket: dump.routing_bucket,
                dumped_wal_sequence: dump.dumped_wal_sequence,
                applied_wal_sequence: None,
                items: dump.items,
                key_states: dump.key_states,
            };
            let bytes = crate::log_framing::encode_record(&encode_index_payload(
                &record,
                INDEX_LOG_SHAPE_BUCKET_DUMP,
            )?);
            // ONE durability barrier, on the last record: it covers every frame before it in
            // the same file, and a roll seals the earlier piece before the next one opens.
            let durable = position + 1 == count;
            inner.write_active_frames(&active, if rolled { 0 } else { active_len }, &bytes, durable)?;
            inner.counters.writes.fetch_add(1, AtomicOrdering::Relaxed);
            #[cfg(test)]
            probe::APPENDS_COMPLETED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            inner.counters.bytes_written.fetch_add(bytes.len() as u64, AtomicOrdering::Relaxed);
            inner
                .appended_item_totals_by_shard
                .entry(shard_id)
                .or_default()
                .note(bytes.len() as u64, record.items.len() as u64);
            inner.last_sequence_by_shard.insert(shard_id, next_sequence);
            note_active_append(
                &mut inner,
                shard_id,
                &active,
                if rolled { 0 } else { active_len },
                bytes.len() as u64,
                next_sequence,
                None,
                true,
            );
            last_sequence = next_sequence;
            sequences.push(next_sequence);
            noted.push((next_sequence, record_dumped_wal_sequence));
        }
        drop(inner);
        self.bucket_dump_slot(shard_id).lock().expect("bucket dump list poisoned").extend(noted);
        Ok(sequences)
    }

    /// Every [`BucketDumpRecord`] in the shard's log, oldest first. Records of every other shape
    /// are passed over by their shape byte, never decoded.
    pub fn for_each_bucket_dump_record(
        &self,
        shard_id: ShardId,
        mut take: impl FnMut(BucketDumpRecord),
    ) -> Result<(), IndexLogError> {
        let stream = self.stream(shard_id);
        let mut inner = stream.lock().expect("index log lock poisoned");
        inner = flush_queued_ok(&stream, inner)?;
        let truncated_before = inner.truncated_before(shard_id);
        let mut tally = IndexLogReadTally::start();
        for path in index_log_segment_paths(&inner.root, shard_id) {
            if sealed_index_log_span(&path, shard_id).is_some_and(|span| span.end <= truncated_before) {
                continue;
            }
            if !storage::exists(&path) {
                continue;
            }
            let file = open_index_log_read(&path, &mut tally)?;
            let mut reader = BufReader::new(file);
            while let Some((_, payload)) = crate::log_framing::read_frame(&mut reader)? {
                if index_payload_shape(&payload) != Some(INDEX_LOG_SHAPE_BUCKET_DUMP) {
                    continue;
                }
                let record: BucketDumpRecord = decode_index_payload(&payload)?;
                if record.sequence < truncated_before {
                    continue;
                }
                take(record);
            }
        }
        Ok(())
    }

    /// Append one O(delta) served-index record: the block/object items a single write
    /// touched, optionally carrying a compaction anchor. Unlike an anchor, this
    /// does not name the whole index -- the appended bytes are proportional to the change,
    /// which is what turns the per-write served-index persist cost from O(store) into
    /// O(delta). Returns the assigned monotonic sequence.
    ///
    /// `durable` controls the fsync, and WHAT IT IS AT THE SHIPPED DEFAULT IS PER CALL SITE.
    /// There are exactly FOUR in the library, and they do not agree:
    ///
    /// | call site | expression | at the shipped default |
    /// |---|---|---|
    /// | `engine.rs` single-command ack | `!raft_applying() && !wal_single_barrier()` | **false** |
    /// | `engine/recovery_sweep_compact.rs` expiry flush | `!raft_applying() && !wal_single_barrier()` | **false** |
    /// | `engine/stream_batch_methods.rs` batch ack | `!raft_applying() && !wal_single_barrier()` | **false** |
    /// | `engine/engine_persistence.rs` threshold catalog dump | `true` | **true** |
    ///
    /// `wal_single_barrier()` is `!wal_legacy_recovery()`, which reads `TS_WAL_LEGACY_RECOVERY`,
    /// off by default -- so the three expressions carrying that term evaluate false, and the raft
    /// term is what defers them on the apply path instead. The single-command ack therefore
    /// defers, because recovery uses the WAL rather than this delta. Batch
    /// acknowledgment now uses the same gate; shared-row batches still await their pending
    /// WAL commit barrier before returning. The dump passes a literal `true`, which
    /// is the point of a dump -- step 4 of `dump_index_catalog` advances the dumped watermark on
    /// the strength of this record being durable.
    ///
    /// # THIS DOC HAS NOW BEEN WRONG TWICE, IN OPPOSITE DIRECTIONS
    ///
    /// It first claimed the normal path fsync'd and only raft deferred. That was corrected to
    /// "under the shipped default no production caller passes `true`", over "both callers", and
    /// THAT IS ALSO WRONG -- the correction is mine and it is the worse of the two, because a
    /// reader who checks it finds a literal `true` at the second call site down.
    ///
    /// Two separate errors produced it. "Both callers" was a count taken from a grep: there are
    /// four, and at that time only two computed the expression quoted. And "no caller passes `true`" read the
    /// term `!wal_single_barrier()` as though every call site carried it.
    ///
    /// The caller count here is the COMPILER's, not a grep's. `append_delta`'s `durable`
    /// parameter was removed and `cargo check --lib` run: four arity errors, the four rows above.
    /// A grep over the same tree reports 89 call sites and 28 that look like production -- the
    /// rest are inside `#[cfg(test)]` functions of the measurement modules, which a grep cannot
    /// see and the compiler does not compile.
    ///
    /// Either way the record is WRITTEN and flushed to the OS at every one of the four, so the
    /// served-index stream is the same shape regardless, and a tail lost from a deferred one is
    /// rebuilt by replay.
    ///
    /// The consumer-aware GC never truncates such a tail: its retain floor is
    /// `min(durable frontier, slowest cursor) + 1`, which
    /// `the_index_log_retain_floor_never_passes_the_durable_frontier` asserts rather than leaving
    /// to this sentence.
    pub fn append_delta(
        &self,
        shard_id: ShardId,
        items: Vec<IndexItem>,
        key_states: Vec<KeyState>,
        applied_wal_sequence: Option<u64>,
        meta: Option<MetaItem>,
        upsert: impl Into<IndexDeltaApplyMode>,
        durable: bool,
    ) -> Result<u64, IndexLogError> {
        // The single and the batch write paths are two live callers of this, which is exactly the
        // pair a charge at one call site would have split: an exploratory scope placed at the
        // single-command site read ZERO on a batch ingest. Here both are counted, and the
        // disabled-log return below is inside the class so a store with the log off reports a
        // measured zero rather than an absent one.
        crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::IndexLogDelta, || {
            // Explicit metadata appends share the same order as all other Meta
            // producers. A recovery projection must not overwrite a newer one.
            let upsert = upsert.into();
            let proposed = meta.clone();
            let slot = meta.as_ref().map(|_| self.meta_slot(shard_id));
            let mut cached = slot.as_ref().map(|slot| slot.lock().expect("index meta lock poisoned"));
            let result = self.append_delta_inner(
                shard_id,
                items,
                key_states,
                applied_wal_sequence,
                meta,
                upsert,
                durable,
                Relocation::default(),
                None,
                None,
            );
            let retired = cached.as_mut().map(|cached|
                std::mem::replace(&mut **cached, if result.is_ok() { proposed } else { None }));
            drop(cached);
            drop(retired);
            result
        })
    }

    /// The catalog is the recovery metadata restatement for a published checkpoint.
    /// Return a reclaim capability only after this exact append's file barrier.
    pub(crate) fn append_catalog_for_gc(
        &self,
        shard_id: ShardId,
        meta: MetaItem,
        captured_through: u64,
    ) -> Result<(u64, Option<CatalogIndexGc>), IndexLogError> {
        // A meta record is a whole copy, so this one carries the dumped frontier forward: written
        // without it, the last meta record would say no dump was ever recorded.
        let slot = self.meta_slot(shard_id);
        let mut cached = slot.lock().expect("index meta lock poisoned");
        let current = match cached.as_ref() {
            Some(current) => current.clone(),
            None => self.latest_meta_in_log(shard_id, &cached)?.unwrap_or_default(),
        };
        let mut meta = meta;
        meta.dumped_wal_sequence = current.dumped_wal_sequence;
        meta.dumped_index_sequence = current.dumped_index_sequence;
        let anchor = meta.start_wal_sequence;
        let appended = meta.clone();
        let mut authority = None;
        let capture = (anchor > 0 && !meta.slabs.is_empty()).then_some((GcCaptureCut::Catalog(captured_through), &mut authority));
        let written = self.append_delta_inner(
            shard_id, Vec::new(), Vec::new(), Some(anchor), Some(meta), false.into(), true,
            Relocation::default(), None, capture,
        );
        let sequence = match written {
            Ok(sequence) => sequence,
            Err(error) => {
                let retired = cached.take();
                drop(cached); drop(retired);
                return Err(error);
            }
        };
        *cached = Some(appended);
        Ok((sequence, authority))
    }

    /// A detached expiry delta is valid only at its current accepted WAL cut.
    pub(crate) fn append_expiry_delta(
        &self, shard_id: ShardId, items: Vec<IndexItem>, key_states: Vec<KeyState>,
        cut: u64, durable: bool, wal: Option<&crate::wal::LocalWriteAheadLogStore>,
    ) -> Result<u64, IndexLogError> {
        crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::IndexLogDelta, || {
            self.append_delta_inner(
                shard_id,
                items,
                key_states,
                Some(cut),
                None,
                false.into(),
                durable,
                Relocation::default(),
                wal,
                None,
            )
        })
    }

    /// Append ONE durable relocation record: `to[i]` is where block `from[i]` now lives.
    ///
    /// The record carries NO WAL anchor, on purpose. The load fold skips a record whose anchor is at
    /// or below the base image's as already folded, and a relocation moves blocks without advancing
    /// any WAL sequence, so an anchored record would be skipped while the base still names the old
    /// slab. An anchor-less record with content is "reflected by nothing": its piece is sealed under
    /// the UNREFLECTED name. A checkpoint must fold it before the post-dump sweep can unlink it;
    /// the replay anchor does not move.
    ///
    /// Always `durable` (fsynced before this returns) and always an upsert. The caller must have
    /// fsynced the blocks `to` names BEFORE calling, so no durable record names bytes that are not on
    /// disk. Returns the record's sequence, or 0 when nothing was written (bulk ingest or a disabled
    /// log): a caller must treat 0 as "not durable".
    pub fn append_relocation(
        &self,
        shard_id: ShardId,
        from: Vec<IndexItem>,
        to: Vec<IndexItem>,
        elements: Vec<String>,
    ) -> Result<u64, IndexLogError> {
        if from.len() != to.len() || from.len() != elements.len() {
            return Err(IndexLogError::Encoding(format!(
                "a relocation record needs one old placement and one element name per new \
                 placement, got {}, {} and {}",
                from.len(),
                to.len(),
                elements.len()
            )));
        }
        crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::IndexLogDelta, || {
            self.append_delta_inner(
                shard_id,
                to,
                Vec::new(),
                None,
                None,
                true.into(),
                true,
                Relocation { from, elements },
                None,
                None,
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn append_delta_inner(
        &self,
        shard_id: ShardId,
        items: Vec<IndexItem>,
        key_states: Vec<KeyState>,
        applied_wal_sequence: Option<u64>,
        meta: Option<MetaItem>,
        upsert: IndexDeltaApplyMode,
        durable: bool,
        relocation: Relocation,
        expiry_wal: Option<&crate::wal::LocalWriteAheadLogStore>,
        catalog_gc: Option<(GcCaptureCut, &mut Option<CatalogIndexGc>)>,
    ) -> Result<u64, IndexLogError> {
        if bulk_ingest_mode() || !indexlog_enabled() {
            return Ok(0);
        }
        // NOT `lock_flushed`: this is the writer, and what is already queued stays queued.
        let stream = self.stream(shard_id);
        let mut inner = stream.lock().expect("index log lock poisoned");
        if let Some(wal) = expiry_wal {
            // O(1) raw cache probe; ordinary writers reserve WAL order before
            // taking this Index gate. No WAL mutex is held over Index I/O.
            if applied_wal_sequence != Some(wal.cached_last_sequence(shard_id)) {
                return Err(std::io::Error::new(std::io::ErrorKind::Interrupted,
                    "expiry delta WAL cut changed before Index admission").into());
            }
        }
        inner.repair_failed_append()?;
        inner.ensure_root()?;
        let last_sequence = match inner.last_sequence_by_shard.get(&shard_id).copied() {
            Some(sequence) => sequence,
            None => {
                let sequence = last_sequence_at(&inner.root, shard_id)?;
                inner.last_sequence_by_shard.insert(shard_id, sequence);
                sequence
            }
        };
        // A record nothing waits on is QUEUED, not written: it is numbered here, under the caller's
        // locks, and the encode, the frame, the digest and the write happen once for the whole batch
        // away from them. See `enqueue_delta`.
        if !durable && index_log_group_write_enabled() {
            return self.enqueue_delta(
                &stream,
                inner,
                shard_id,
                last_sequence.saturating_add(1),
                items,
                key_states,
                applied_wal_sequence,
                meta,
                upsert,
                expiry_wal.is_some(),
            );
        }
        // This record is written now, so whatever is still queued goes first and the log stays in
        // sequence order.
        inner = flush_queued_ok(&stream, inner)?;
        // Seal the piece being written if this record would take it past the rolling threshold,
        // so reclaim has whole pieces to unlink instead of a file to rewrite. The check is a
        // stat; the piece is walked only when the in-memory span is unavailable, never to
        // answer "is this piece full" on every write.
        //
        // AFTER the sequence probe above, not before it. That probe is what trims a tail a crash
        // left half-written, and only the piece being written is ever trimmed -- so rolling first
        // would seal the torn bytes into a piece nothing trims again, and the piece's recorded
        // end would be taken from the last record before them.
        // ONE probe, for both questions. This resolves which file the shard's log is being
        // written to and how long it is; the roll needs the length, the open needs the name,
        // and asking separately is what made the append probe the same path twice per record.
        let (mut active, active_len) = active_index_log(&inner.root, shard_id);
        let cached_span = active_span_at(&inner, shard_id, &active, active_len);
        let sealed =
            inner.roll_active_piece(&active, active_len, cached_span)?;
        let rolled = sealed.is_some();
        if let Some(span) = sealed {
            inner.note_sealed_piece(shard_id, span, active_len);
            // Re-resolve ONLY here. The seal RENAMES the piece away, and that rename is the one
            // event that can change which name the next record belongs under -- so the answer is
            // taken again exactly when it has been invalidated, and never cached past it. A roll
            // is 1 append in 1,000 at the rolling default, so this costs nothing per record.
            active = active_index_log(&inner.root, shard_id).0;
        }
        let next_sequence = last_sequence.saturating_add(1);
        let mut record = prepare_delta_record(
            shard_id,
            next_sequence,
            items,
            key_states,
            applied_wal_sequence,
            meta,
            upsert,
        );
        record.relocated_from = relocation.from;
        record.relocated_elements = relocation.elements;
        // Frame the delta record with a length + SHA-256 digest (crate::log_framing) so a
        // value-preserving bit-flip (e.g. a flipped `deleted` flag or block address) in this
        // committed line is detected on read rather than replayed as truth on recovery.
        // Both buffers are taken off `inner` and put back below, because the framing borrows one
        // while the other is still being read and `inner` is needed either side.
        //
        // A failed append puts them back holding WHATEVER THEY HELD -- a partial encode, or the
        // previous record's frame -- and that is safe because both writers CLEAR before they
        // write, so no byte of a failed or an earlier record can reach the next one. What must
        // not happen is LOSING them, which would leave the next append allocating from nothing.
        let mut payload = std::mem::take(&mut inner.encode_scratch);
        let mut bytes = std::mem::take(&mut inner.frame_scratch);
        // Encode, frame and write inside one closure so that EVERY way out of it -- including the
        // three I/O failures -- passes through the restore below. A `?` here would drop the two
        // buffers on the floor and leave `inner` holding empty ones, so the next append would
        // allocate from nothing: not a correctness bug, but exactly the cost this removes,
        // reappearing after the first transient write error and never going away.
        let written = (|payload: &mut Vec<u8>, bytes: &mut Vec<u8>| -> Result<StorageFile, IndexLogError> {
            if index_log_protobuf_enabled() {
                encode_delta_protobuf_into(&record, payload)?;
            } else {
                encode_index_payload_into(&record, INDEX_LOG_SHAPE_DELTA, payload)?;
            }
            crate::log_framing::encode_record_into(payload, bytes);
            inner.write_active_frames(&active, if rolled { 0 } else { active_len }, bytes, false)
        })(&mut payload, &mut bytes);
        let written_len = bytes.len() as u64;
        // A buffer that grew to hold one enormous record does not keep that capacity for the life
        // of the process; past the ceiling it is dropped and the next append starts again.
        if payload.capacity() > MAX_INDEX_ENCODE_SCRATCH_BYTES {
            payload = Vec::new();
        }
        if bytes.capacity() > MAX_INDEX_ENCODE_SCRATCH_BYTES {
            bytes = Vec::new();
        }
        inner.encode_scratch = payload;
        inner.frame_scratch = bytes;
        let file = written?;
        inner.counters.writes.fetch_add(1, AtomicOrdering::Relaxed);
        #[cfg(test)]
        probe::APPENDS_COMPLETED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        inner.counters.bytes_written.fetch_add(written_len, AtomicOrdering::Relaxed);
        inner
            .appended_item_totals_by_shard
            .entry(shard_id)
            .or_default()
            .note(written_len, record.items.len() as u64);
        inner.last_sequence_by_shard.insert(shard_id, next_sequence);
        note_active_append(
            &mut inner,
            shard_id,
            &active,
            if rolled { 0 } else { active_len },
            written_len,
            next_sequence,
            record.applied_wal_sequence,
            delta_record_carries_content_of(&record),
        );
        // The bytes are in the file and the bookkeeping is done, so claim a barrier and then let
        // the lock go before taking it. Holding the lock across the fsync meant writers could
        // never reach the barrier together, so each paid for one that would have covered all of
        // them.
        let barrier = durable.then(|| {
            let active = inner.active_durability(&active);
            let ticket = active.gate.register_write();
            (active, ticket)
        });
        let catalog_origin = catalog_gc.as_ref().and_then(|(request, _)| {
            match *request {
                GcCaptureCut::Catalog(through) => CatalogIndexGc::capture(
                    &self.streams, shard_id, &file, record.applied_wal_sequence?, next_sequence, through,
                ),
                GcCaptureCut::BucketFrontier { wal, index } => {
                    if !record.meta.as_ref().is_some_and(|meta|
                        meta.dumped_wal_sequence == wal && meta.dumped_index_sequence == index) { return None; }
                    CatalogIndexGc::recorded_frontier(
                        &self.streams, shard_id, &file, &active, &inner.active_piece_epoch,
                        next_sequence, wal, index,
                        (if rolled { 0 } else { active_len }).saturating_add(written_len),
                    )
                }
            }
        });
        drop(inner);
        if let Some((active, ticket)) = barrier {
            #[cfg(test)]
            if let Some((arrived, resume)) = BEFORE_INDEX_APPEND_BARRIER.with(|slot| slot.borrow_mut().take()) {
                let _ = arrived.send(());
                let _ = resume.recv_timeout(std::time::Duration::from_secs(10));
            }
            active.gate.await_durable(ticket, || {
                #[cfg(test)]
                if FAIL_INDEX_APPEND_BARRIER.with(|fault| fault.replace(false)) {
                    return Err(std::io::Error::other("injected Index append barrier failure"));
                }
                crate::durability_metrics::record_barrier("engine_index_log_append");
                file.sync_data()?;
                active.sync_directory()
            })?;
            if let Some((_, output)) = catalog_gc {
                *output = catalog_origin;
            }
        }
        Ok(next_sequence)
    }

    /// Read every delta record for a shard in log order. Records at or before
    /// `retain_after_sequence` (the base snapshot's anchor) are skipped, so replay applies
    /// only the suffix the base does not already reflect. Legacy whole-index
    /// (`IndexLogRecord`) lines are ignored here -- they are not delta records.
    pub fn read_delta_records(
        &self,
        shard_id: ShardId,
        retain_after_sequence: u64,
    ) -> Result<Vec<IndexDeltaRecord>, IndexLogError> {
        let mut records = Vec::new();
        self.for_each_delta_record(shard_id, retain_after_sequence, |record| {
            records.push(record);
        })?;
        Ok(records)
    }

    /// The same walk, handing each record over instead of collecting them.
    ///
    /// The file was already read a frame at a time, so what a caller held was never the FILE --
    /// it was every record the file DECODES to, which is the larger of the two and lives until
    /// the caller drops the vector. A caller that folds the records into one answer has no use
    /// for that, and the folding caller here runs on the load path, which is when a store can
    /// least afford to hold the log twice over.
    ///
    /// `read_delta_records` keeps its shape on top of this, so a caller that genuinely wants all
    /// of them -- the tests that assert what a log holds -- is unchanged.
    pub fn for_each_delta_record(
        &self,
        shard_id: ShardId,
        retain_after_sequence: u64,
        take: impl FnMut(IndexDeltaRecord),
    ) -> Result<(), IndexLogError> {
        // Anchor 0 declines nothing, so this opens every piece exactly as it always has. Every
        // caller but the load-path fold asks about the LOG ITSELF -- what it holds, what its
        // newest catalog is -- and no base anchor makes any part of that answer redundant.
        self.for_each_delta_record_above_anchor(shard_id, retain_after_sequence, 0, take)
    }

    /// The same walk, declining WHOLE PIECES the dumped base already reflects, from their names.
    ///
    /// The load-path fold in `fold_index_log_deltas` hands every record it is given to the same
    /// test: a record whose `applied_wal_sequence` is at or below the base's anchor is already
    /// in the base, so folding it again would change nothing. That test was applied AFTER the
    /// frame had been read off the disk, the payload decoded and every stripped repeat put back
    /// -- so a restore whose base reflects the entire log still paid for the entire log.
    ///
    /// A sealed piece's name already carries the one number that test reads: `max_applied_wal`,
    /// the highest anchor any record in it carries. When that is at or below `base_anchor`,
    /// EVERY record in the piece fails the same test, so the piece can be passed over unopened.
    ///
    /// WHAT THE NAME PINS, AND WHY THAT IS ENOUGH HERE.
    ///
    /// - `max_applied_wal` is a max over the records' own anchors, taken at SEAL time by
    ///   [`index_log_segment_span_of`], after a complete append. A record carrying NO anchor
    ///   does not take part in that max at all: one carrying something the fold would apply
    ///   makes the whole name [`INDEX_SEGMENT_UNREFLECTED`], and one carrying nothing leaves
    ///   the max where it was. The load-path test is [`delta_record_is_reflected_by`], which
    ///   asks those same two questions of the same record, so the two agree about it. That
    ///   agreement is what makes the piece-level test equivalent to the per-record one.
    ///
    ///   THIS BULLET OUTLIVED WHAT IT DESCRIBED, AND IS KEPT AS THE RECORD OF HOW. It used to
    ///   read "A record carrying NO anchor contributes 0 to that max -- and the load-path test
    ///   reads a missing anchor as 0 in exactly the same way (`applied_wal_sequence
    ///   .unwrap_or(0)`), so the two agree about it." Both halves stopped being true, one at a
    ///   time. #1842 stopped the SEAL from reading a missing anchor as 0, because a piece of
    ///   nothing but anchor-less deltas named 0 and the post-dump sweep unlinked it unread. The
    ///   fold went on reading it as 0 for longer -- so a piece held open by #1842 precisely to
    ///   save an anchor-less record handed that record to a fold that dropped it one line
    ///   later, and the sentence above still said the two agreed. The agreement is a property
    ///   of the predicate both sides now call, not of this paragraph.
    /// - [`INDEX_SEGMENT_UNREFLECTED`] is excluded EXPLICITLY rather than left to the `<=`. It
    ///   is `u64::MAX`, so the comparison would already decline to fire for any real anchor --
    ///   but "already" is a property of the anchors a deployment happens to reach, not of this
    ///   code, and the one value that means "no base reflects this" must not be reachable by
    ///   arithmetic on the boundary.
    /// - Nothing renames, copies or appends to a sealed piece. The only writer of a sealed name
    ///   is the `fs::rename` in [`roll_index_log_segment_at`], which renames the piece being
    ///   WRITTEN to a name computed from a fresh walk of it; the two index-GC rewrites both
    ///   target [`index_log_path`], the active piece, which has no numbers in its name and is
    ///   never declined here. So a piece's name and its contents are fixed together.
    /// - The piece being written is never declined: it has no sealed name, so
    ///   [`sealed_index_log_span`] answers `None` for it and the walk reads it whole. The tail
    ///   of the log -- the part no dump can have reflected -- is therefore always read.
    ///
    /// WHICH WAY A WRONG ANSWER FAILS. Declining a piece that still holds a record the fold
    /// would have applied is SILENT DATA LOSS: an eviction or removal recorded only in that
    /// delta is recovered from neither the delta nor the write-ahead log, and the load reports
    /// success. Reading a piece that could have been declined is merely slow. Only one of those
    /// two is observable, so the tests attack that one: they assert the RECORDS THE FOLD HANDS
    /// BACK are identical with the decline and without it, and take the saving as a separate
    /// half.
    ///
    /// WHAT IS GIVEN UP. A declined piece is not checked for sequence continuity, because it is
    /// not read. The watermark is still carried across it from its name, so a hole ON a piece
    /// boundary is still refused; a hole INSIDE a declined piece is not. That is a strictly
    /// smaller concession than the one this project has already made: the post-dump sweep
    /// UNLINKS a piece on the same predicate (the reflected sweep), so a piece
    /// this fold declines to read is a piece reclaim would delete unread.
    pub fn for_each_delta_record_above_anchor(
        &self,
        shard_id: ShardId,
        retain_after_sequence: u64,
        base_anchor: u64,
        take: impl FnMut(IndexDeltaRecord),
    ) -> Result<(), IndexLogError> {
        self.walk_delta_records(shard_id, retain_after_sequence, base_anchor, IndexReadMode::Locked, take, None)
            .map(|_| ())
    }

    pub(crate) fn capture_checkpoint_relocations(
        &self,
        shard_id: ShardId,
        base_anchor: u64,
        mut take: impl FnMut(IndexDeltaRecord),
    ) -> Result<CapturedRelocations, IndexLogError> {
        self.walk_delta_records(shard_id, 0, base_anchor, IndexReadMode::CheckpointCapture, |record| {
            if is_relocation_record(&record) {
                take(record);
            }
        }, None)
    }

    pub(crate) fn recover_delta_records(
        &self,
        shard_id: ShardId,
        mut take: impl FnMut(&IndexDeltaRecord),
    ) -> Result<Option<MetaItem>, IndexLogError> {
        let mut latest = None;
        let mut latest_meta = None;
        let mut publication = None;
        // Catalog metadata can precede the base anchor, so read the retained prefix once.
        self.walk_delta_records(shard_id, 0, 0, IndexReadMode::CapturedPrefix, |record| {
            take(&record);
            if let Some(meta) = record.meta {
                latest_meta = Some(meta.clone());
                if !meta.slabs.is_empty() {
                    latest = Some(meta);
                }
            }
        }, Some(&mut publication))?;
        if let Some(publication) = publication { publication.publish(latest_meta); }
        Ok(latest)
    }

    fn walk_delta_records(
        &self,
        shard_id: ShardId,
        retain_after_sequence: u64,
        base_anchor: u64,
        mode: IndexReadMode,
        mut take: impl FnMut(IndexDeltaRecord),
        recovery_target: Option<&mut Option<recovery_publication::Publication>>,
    ) -> Result<CapturedRelocations, IndexLogError> {
        let capture_relocations = mode != IndexReadMode::Locked;
        let handle = self.handle(shard_id);
        let stream = Arc::clone(&handle.writer);
        let mut tally = IndexLogReadTally::start();
        let mut active_tally = IndexLogReadTally::start();
        // Declared before the writer: retained descriptors/metadata drop after
        // its guard on every early error, not only the success path.
        let mut recovery = None;
        let mut active_capture = None;
        let mut inner = if capture_relocations {
            let inner = stream.lock().expect("index log lock poisoned");
            flush_queued_ok(&stream, inner)?
        } else {
            let inner = lock_stream_flushed(&stream);
            inner.check_append_fence()?;
            inner
        };
        let through_sequence = if mode == IndexReadMode::CheckpointCapture {
            match inner.last_sequence_by_shard.get(&shard_id) {
                Some(sequence) => *sequence,
                None => last_sequence_at(&inner.root, shard_id)?,
            }
        } else if matches!(mode, IndexReadMode::CapturedPrefix | IndexReadMode::MetadataSnapshot) {
            // Restore owns the byte prefix, not a GC certificate. Discovering the last
            // sequence here would read a cold active piece twice before replay can begin.
            u64::MAX
        } else {
            0
        };
        let truncated_before = inner.truncated_before(shard_id);
        let mut captured = CapturedRelocations {
            store: std::sync::Arc::as_ptr(&self.streams) as usize,
            shard_id,
            through_sequence,
            pieces: Vec::new(),
        };
        // Every piece of the log, oldest first. A log that has never rolled is one file, and this
        // is then the single path this fold has always read.
        //
        // `last_sequence` is carried ACROSS the pieces, not reset per piece: the continuity check
        // below is what refuses a holed delta stream, and per-piece it would stop seeing a hole
        // that falls on a boundary -- which is the only new place a hole can appear.
        let mut last_sequence = 0_u64;
        let paths = if mode == IndexReadMode::CapturedPrefix && recovery_target.is_some() {
            let (capture, paths) = recovery_publication::Capture::begin(&inner, Arc::clone(&handle), truncated_before)?;
            recovery = Some(capture);
            paths
        } else { index_log_segment_paths(&inner.root, shard_id) };
        // Retain the mutable piece before yielding. Sealed pieces can be opened one at a time;
        // a missing sealed piece aborts capture instead of certifying an incomplete prefix.
        let active_path = if capture_relocations { paths.last().cloned() } else { None };
        active_capture = if let Some(path) = active_path.as_ref() {
            match open_index_log_read(path, &mut active_tally) {
                Ok(file) => {
                    let identity = CapturedPieceIdentity::of(&file.metadata()?)?;
                    if let Some(recovery) = &mut recovery { recovery.active_opened(&identity); }
                    Some((file, identity))
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => return Err(error.into()),
            }
        } else { None };
        for path in paths {
            // From the NAME, before the `exists` probe and before the open, so a declined piece
            // costs neither. `sealed_index_log_span` parses the path string and touches no
            // filesystem, and the enumeration handed the path over already.
            if let Some(span) = sealed_index_log_span(&path, shard_id) {
                if piece_is_reflected_by(span, base_anchor) || span.end <= truncated_before {
                    #[cfg(test)]
                    probe::FOLD_PIECES_DECLINED
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    // Carry the continuity watermark ACROSS the declined piece, from its name.
                    // Leaving it behind would put the next piece's first record up against a
                    // watermark from before this one, which is a WEAKER check than the walk has
                    // today -- it would pass a record that repeats a sequence inside the piece
                    // just declined. `end` is one past the last sequence the piece held when it
                    // was sealed. `max` rather than assignment, and no new refusal: a name that
                    // somehow ran backwards must not turn a load that succeeds today into one
                    // that fails.
                    last_sequence = last_sequence.max(span.end.saturating_sub(1));
                    if let Some(recovery) = &mut recovery {
                        drop(inner);
                        recovery.skip(&path, span);
                        inner = stream.lock().expect("index log lock poisoned");
                    }
                    continue;
                }
            }
            let (file, identity) = if active_path.as_ref() == Some(&path) {
                let Some((file, identity)) = active_capture.take() else { continue };
                (file, Some(identity))
            } else {
                if !capture_relocations && !storage::exists(&path) { continue; }
                let file = open_index_log_read(&path, &mut tally)?;
                let identity = if capture_relocations {
                    Some(CapturedPieceIdentity::of(&file.metadata()?)?)
                } else { None };
                (file, identity)
            };
            let prefix_bytes = identity.as_ref().map_or(u64::MAX, |identity| identity.len);
            let mut reader = BufReader::new(file.take(prefix_bytes));
            let mut reflection = PieceReflection::default();
            let mut consumed = 0u64;
            // The open handle owns a fixed prefix. Decode and model folding need no append lock.
            let held_log = if capture_relocations { drop(inner); None } else { Some(inner) };
            #[cfg(test)]
            if mode == IndexReadMode::MetadataSnapshot {
                let hook = BEFORE_COLD_META_READ.with(|slot| slot.borrow_mut().take());
                if let Some(hook) = hook { hook(); }
            }
            // Read by FRAME, not by line. A record's payload may be binary, and a binary payload
            // may contain 0x0A -- a reader splitting on newlines would cut such a record in half
            // and, being `lines()`, would also demand it be valid UTF-8. `read_frame` takes the
            // length the frame declares instead, and reads text-framed and legacy unframed
            // records unchanged. Streaming keeps memory bounded by the largest record.
            while let Some((frame_bytes, payload)) = crate::log_framing::read_frame(&mut reader)? {
                consumed = consumed.saturating_add(frame_bytes as u64);
                if let Some(recovery) = &mut recovery { recovery.frame(&path, frame_bytes, &payload); }
                // Before the `continue` below, not after it: a frame this walk passes over is
                // still a frame this walk read off the disk, and that is what the probe counts.
                #[cfg(test)]
                probe::FOLD_FRAMES_READ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if payload.iter().all(|byte| byte.is_ascii_whitespace()) {
                    continue;
                }
                let payload = payload.as_slice();
                // PROPAGATE decode/parse failures instead of silently skipping the line. Silently
                // dropping an unparseable interior delta record and continuing the fold advances
                // the reconstructed anchor past it, so an eviction/removal recorded ONLY in that
                // delta (not the WAL) is recovered from neither source = silent loss / dangling
                // ref. `decode_line` also verifies the per-record integrity envelope, so a
                // value-preserving bit-flip surfaces here as `Corruption`.
                // Skip only a payload that SAYS it is the other shape. Anything else -- an
                // unrecognised shape, a truncated container -- goes to the decoder and is
                // reported, because a sweep that quietly skips what it cannot read is how
                // committed corruption becomes silent data loss.
                if payload_says_it_is_not_a_delta(payload) {
                    continue;
                }
                let mut record: IndexDeltaRecord = decode_index_payload(payload)?;
                if let Some(recovery) = &mut recovery { recovery.delta(&path, &record); }
                if capture_relocations {
                    if record.sequence > through_sequence {
                        return Err(IndexLogError::Corruption(
                            "index-log record exceeds the checkpoint capture sequence".into(),
                        ));
                    }
                    if mode == IndexReadMode::CheckpointCapture {
                        reflection.observe(&record);
                    }
                }
                // Put back what the writer left out because the item already stated it. A record
                // written before that stripping carries both already, and this leaves those
                // alone. The hoisted key FIRST: everything below derives from the item's own
                // fields and `object_key` is one of them.
                if let Some(shared) = record.shared_object_key.as_deref() {
                    // Converted ONCE for the record, not once per item: every item in a
                    // hoisted record carries the same key, so they share one allocation.
                    let shared: std::sync::Arc<str> = std::sync::Arc::from(shared);
                    for item in record.items.iter_mut() {
                        item.object_key = shared.clone();
                    }
                }
                let mut previous_object_id: Option<(String, std::sync::Arc<str>, u64)> = None;
                for item in record.items.iter_mut() {
                    // The item's id first: the address is restored FROM it.
                    let derived = match previous_object_id.as_ref() {
                        Some((model_id, object_key, object_id))
                            if model_id == &item.model_id && object_key == &item.object_key => {
                                *object_id
                            }
                        _ => {
                            let object_id = item.derived_object_id(record.shard_id);
                            previous_object_id = Some((
                                item.model_id.clone(),
                                item.object_key.clone(),
                                object_id,
                            ));
                            object_id
                        }
                    };
                    item.restore_object_id_repeat_with_derived(derived);
                    item.restore_address_repeats();
                    item.restore_block_ref_key_repeat();
                    item.restore_size_repeat();
                }
                // Enforce delta sequence-continuity: sequences are assigned strictly
                // monotonically across ALL appended records (whole-index and delta share one
                // counter), reclaim only ever removes a leading prefix, and pieces are read in
                // log order -- so each record's sequence must be strictly greater than the
                // previous one, boundaries included. A drop below or a duplicate means a lost /
                // reordered / corrupted record, or pieces read out of order; refuse rather than
                // fold a holed delta stream.
                if record.sequence <= last_sequence {
                    return Err(IndexLogError::Corruption(format!(
                        "index-log delta sequence continuity violation: record sequence {} is not greater than previous {}",
                        record.sequence, last_sequence
                    )));
                }
                last_sequence = record.sequence;
                // A whole-index IndexLogRecord also deserializes into IndexDeltaRecord (its
                // `index` field is ignored, leaving the delta fields empty). Only keep records
                // that carry a delta payload OR a WAL anchor (an anchor-only record still
                // advances the reconstructed watermark on load).
                if record.items.is_empty()
                    && record.meta.is_none()
                    && record.key_states.is_empty()
                    && record.upsert.replacement_keys().is_none()
                    && record.applied_wal_sequence.is_none()
                {
                    continue;
                }
                // A truncated record is passed over like one the base reflects: continuity above
                // still saw it, so a hole below the mark is refused all the same.
                if record.sequence > retain_after_sequence && record.sequence >= truncated_before {
                    take(record);
                }
            }
            if mode == IndexReadMode::MetadataSnapshot && consumed != prefix_bytes {
                return Err(IndexLogError::Corruption("incomplete captured Index metadata frame".into()));
            }
            if let Some(identity) = identity.as_ref() {
                let after = CapturedPieceIdentity::of(&reader.get_ref().get_ref().metadata()?)?;
                let span = sealed_index_log_span(&path, shard_id);
                let unchanged = if span.is_some() { identity == &after }
                    else { identity.permits_append(&after) };
                if !unchanged {
                    return Err(IndexLogError::Corruption(
                        "index-log piece changed during checkpoint capture".into(),
                    ));
                }
                if let Some(span) = span.filter(|_| mode == IndexReadMode::CheckpointCapture) {
                    captured.pieces.push(CapturedRelocationPiece {
                        path: path.clone(),
                        span,
                        identity: identity.clone(),
                        reflection,
                    });
                }
            }
            let file = reader.into_inner().into_inner();
            if let (Some(recovery), Some(identity)) = (&mut recovery, identity.as_ref()) {
                recovery.piece_finished(&path, consumed, identity, file);
            } else { drop(file); }
            inner = match held_log {
                Some(inner) => inner,
                None => stream.lock().expect("index log lock poisoned"),
            };
        }
        drop(inner);
        if let (Some(target), Some(recovery)) = (recovery_target, recovery) {
            *target = recovery.finish();
        }
        Ok(captured)
    }

    /// Raw bytes of the log at `offset`.
    ///
    /// `offset` is a position in the LOG, not in whichever piece holds it: the pieces are read
    /// back to back, so a window that starts in one continues into the next rather than stopping
    /// at a boundary the caller cannot see.
    pub fn read_range(
        &self,
        shard_id: ShardId,
        offset: u64,
        size: u64,
    ) -> Result<Vec<u8>, IndexLogError> {
        let stream = self.stream(shard_id);
        let inner = lock_stream_flushed(&stream);
        inner.check_append_fence()?;
        let mut bytes: Vec<u8> = Vec::new();
        let mut at = 0_u64;
        let mut tally = IndexLogReadTally::start();
        for path in index_log_segment_paths(&inner.root, shard_id) {
            if bytes.len() as u64 >= size {
                break;
            }
            let length = storage::metadata(&path).map(|metadata| metadata.len()).unwrap_or(0);
            if length == 0 {
                continue;
            }
            // A piece that ends before the window starts holds nothing the caller asked for, and
            // skipping it costs a stat rather than a read.
            if at.saturating_add(length) <= offset {
                at = at.saturating_add(length);
                continue;
            }
            let start_in_piece = offset.saturating_sub(at);
            let want = size.saturating_sub(bytes.len() as u64);
            let mut file = open_index_log_read(&path, &mut tally)?;
            file.seek(SeekFrom::Start(start_in_piece))?;
            file.take(want).read_to_end(&mut bytes)?;
            at = at.saturating_add(length);
        }
        inner.counters.reads.fetch_add(1, AtomicOrdering::Relaxed);
        inner.counters.bytes_read.fetch_add(bytes.len() as u64, AtomicOrdering::Relaxed);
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
    ) -> Result<Vec<(u64, Vec<u8>)>, IndexLogError> {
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
    ) -> Result<(Vec<(u64, Vec<u8>)>, bool), IndexLogError> {
        self.scan_collect(shard_id, start_offset, end_offset, max_bytes, |offset, raw| {
            (offset, raw)
        })
    }

    /// What an item has cost this shard's log on average: the bytes and block items of every
    /// item-carrying record written since the process started. A record still queued for the
    /// group writer is counted when it is written, not when it is numbered.
    pub(crate) fn appended_item_totals(&self, shard_id: ShardId) -> AppendedItemTotals {
        let stream = self.stream(shard_id);
        let inner = stream.lock().expect("index log lock poisoned");
        inner.appended_item_totals_by_shard.get(&shard_id).copied().unwrap_or_default()
    }

    /// How many records the log holds, without building them.
    ///
    /// The caller that wanted this asked `scan(.., u64::MAX, u64::MAX)` and took `.len()` of the
    /// result, so it read the whole log into a vector to learn how many records were in it --
    /// on the plan path of every maintenance round.
    ///
    /// The same walk, projecting to `()`. A zero-sized element costs nothing per record, so peak
    /// memory is one record rather than all of them, and the count cannot drift from what a scan
    /// would have returned because it IS the scan. The write-ahead log store has the twin of
    /// this, for the same caller.
    pub fn record_count(&self, shard_id: ShardId) -> Result<usize, IndexLogError> {
        self.scan_collect(shard_id, 0, u64::MAX, u64::MAX, |_offset, _raw| ())
            .map(|(records, _truncated)| records.len())
    }

    /// The one walk every scan of this log shares, so they cannot drift about what a window
    /// contains. Mirrors `scan_collect` on the write-ahead log store.
    fn scan_collect<T>(
        &self,
        shard_id: ShardId,
        start_offset: u64,
        end_offset: u64,
        max_bytes: u64,
        mut take: impl FnMut(u64, Vec<u8>) -> T,
    ) -> Result<(Vec<T>, bool), IndexLogError> {
        let stream = self.stream(shard_id);
        let mut inner = lock_stream_flushed(&stream);
        inner.check_append_fence()?;
        let truncated_before = inner.truncated_before(shard_id);
        let segments = index_log_segment_paths(&inner.root, shard_id)
            .into_iter()
            .filter(|path| storage::exists(&path))
            .collect::<Vec<_>>();
        if segments.is_empty() {
            inner.counters.scans.fetch_add(1, AtomicOrdering::Relaxed);
            return Ok((Vec::new(), false));
        }
        let _ = last_sequence_at(&inner.root, shard_id)?;
        // A record's position is where it sits in the LOG, counted across the pieces in order --
        // not an offset into whichever file holds it, which would mean nothing to a caller once
        // there is more than one.
        let mut offset = 0_u64;
        let mut total = 0;
        let mut truncated = false;
        let mut records = Vec::new();
        let mut tally = IndexLogReadTally::start();

        'segments: for path in segments {
            let length = storage::metadata(&path).map(|metadata| metadata.len()).unwrap_or(0);
            if offset.saturating_add(length) <= start_offset {
                offset = offset.saturating_add(length);
                continue;
            }
            let mut file = open_index_log_read(&path, &mut tally)?;
            let skip = start_offset.saturating_sub(offset);
            file.seek(SeekFrom::Start(skip))?;
            offset = offset.saturating_add(skip);
            let mut reader = BufReader::new(file);

            // Walk by RECORD, not by newline. What this returns is each record's raw framed
            // bytes -- the caller ships them onward untouched -- so the walk has to agree with
            // the writer about where a record ends. A newline scan decides that from a delimiter
            // a binary payload may itself contain, and would hand the caller half a record that
            // still looks like a whole one. The write-ahead log walks its own records with this
            // same reader, for this same reason.
            while let Some(raw) = crate::log_framing::read_raw_record(&mut reader)? {
                let read = raw.len() as u64;
                let next_offset = offset.saturating_add(read);
                if next_offset > end_offset {
                    break 'segments;
                }
                // Below the truncation mark the record is gone, whatever the bytes say: its
                // position still counts, so the offsets of the records after it do not move.
                if truncated_before > 0
                    && crate::log_framing::decode_line(&raw)
                        .ok()
                        .and_then(|payload| decode_index_payload::<IndexRecordHead>(payload).ok())
                        .is_some_and(|head| head.sequence < truncated_before)
                {
                    offset = next_offset;
                    continue;
                }
                if total + read > max_bytes {
                    // Out of budget with the window not yet walked: there is more to read.
                    truncated = true;
                    break 'segments;
                }
                records.push(take(offset, raw));
                offset = next_offset;
                total += read;
            }
        }
        inner.counters.scans.fetch_add(1, AtomicOrdering::Relaxed);
        inner.counters.bytes_read.fetch_add(total, AtomicOrdering::Relaxed);
        inner.counters.records_read.fetch_add(records.len() as u64, AtomicOrdering::Relaxed);
        Ok((records, truncated))
    }

    /// Answer the index-GC gate from the piece NAMES plus the piece being written.
    ///
    /// The gate wants three numbers -- the log's size, how many records it holds, and how many of
    /// them sit below a retain floor -- and used to get the last two by scanning the whole log and
    /// decoding every record. That is the cost sealed prefix reclaim stopped paying: a
    /// sealed piece's name already carries `start`, `end` and its highest WAL anchor, so
    ///
    /// - the piece holds `end - start` records, because sequences are assigned `last + 1` with no
    ///   holes -- the same arithmetic a round already reports its removals with, so the gate and the
    ///   collector cannot disagree about a piece;
    /// - the records in it below a floor are `min(end, floor) - start`, saturating, for exactly the
    ///   same reason: contiguity makes a count out of a subtraction, and a floor at or under
    ///   `start` leaves none.
    ///
    /// Only the piece being WRITTEN has no numbers in its name, so only that one is opened. It is
    /// at most the rolling threshold (64 KiB shipped), whatever the log has grown to, which is
    /// what makes this cost the number of PIECES rather than the number of records.
    ///
    /// THE ONE SHAPE THIS DOES NOT BOUND, said plainly rather than left to be discovered: a log
    /// that has never rolled is ONE piece and that piece is the whole log, so this decodes all of
    /// it -- exactly what the old gate did, no better and no worse. `TS_INDEX_LOG_SEGMENT_BYTES=0`
    /// and any store written before pieces are that shape. The bound is on the ROLLED log, and a
    /// guard asserting it has to say how many pieces its fixture actually had.
    ///
    /// Infallible on purpose. This is a GC-pressure metric, not the recovery path: a corrupt frame
    /// in the piece being written stops the walk and leaves the sealed pieces counted, where
    /// returning an error would have the caller read the whole log as EMPTY -- which reads as a
    /// log with nothing to collect rather than as a log that could not be measured. Replay is
    /// where a corrupt record is surfaced, and it still surfaces it.
    pub fn gate_summary(
        &self,
        shard_id: ShardId,
        retain_from_sequence: u64,
    ) -> IndexLogGateSummary {
        self.gate_summary_impl(shard_id, retain_from_sequence, true)
    }

    /// Periodic preparation measures the published physical extent, not queued work.
    /// Pending writes remain the ordinary flusher's responsibility.
    pub(crate) fn gate_summary_unflushed(
        &self,
        shard_id: ShardId,
        retain_from_sequence: u64,
    ) -> IndexLogGateSummary {
        self.gate_summary_impl(shard_id, retain_from_sequence, false)
    }

    fn gate_summary_impl(
        &self,
        shard_id: ShardId,
        retain_from_sequence: u64,
        flush: bool,
    ) -> IndexLogGateSummary {
        let stream = self.stream(shard_id);
        let mut retired_cache;
        let mut inner = if flush {
            lock_stream_flushed(&stream)
        } else {
            stream.lock().expect("index log lock poisoned")
        };
        if inner.failed_append.is_some() {
            return IndexLogGateSummary { shard_id, retain_from_sequence, ..Default::default() };
        }
        let active = index_log_path(&inner.root, shard_id);
        inner.ensure_sealed_ledger(shard_id);
        // The log's length is what lies at or above the truncation mark, as the stream's own usage
        // is its persistent length less its truncated offset. Counted against `floor` and then
        // `below` (what lies under the mark) taken off every total.
        let truncated_before = inner.truncated_before(shard_id);
        let floor = retain_from_sequence.max(truncated_before);
        let mut below = IndexLogGateSummary::default();
        let mut summary = IndexLogGateSummary {
            shard_id,
            retain_from_sequence,
            ..IndexLogGateSummary::default()
        };
        // The sealed pieces from the ledger: no directory listing and no `stat` per piece once the
        // shard's ledger is kept. The arithmetic is the walk's own (`add_sealed_piece`).
        if let Some(ledger) = inner.sealed_ledger_by_shard.get(&shard_id) {
            // Running totals plus one binary search for the floor: no per-piece loop while the
            // ledger is regular (see `SealedLedger`).
            ledger.summarize(&mut summary, floor);
            if truncated_before > 0 {
                ledger.summarize(&mut below, truncated_before);
            }
        }
        // The piece being written: its maintained length, then the append-maintained record
        // boundaries when they still describe the file, or one walk of the piece (at most the
        // rolling threshold).
        if let Some(active_len) = active_piece_len(&mut inner, shard_id, &active) {
            summary.pieces += 1;
            summary.bytes = summary.bytes.saturating_add(active_len);
            let mut tally = IndexLogReadTally::start();
            let cached = inner
                .active_gate_records_by_shard
                .get(&shard_id)
                .filter(|cached| cached.path == active && cached.len == active_len)
                .map(|cached| {
                    let end_below = |at: u64| {
                        let count = cached.records.partition_point(|(sequence, _)| *sequence < at);
                        (count, if count > 0 { cached.records[count - 1].1 } else { 0 })
                    };
                    let (removable, removable_bytes) = end_below(floor);
                    let (truncated, truncated_bytes) = end_below(truncated_before);
                    (cached.records.len(), removable, removable_bytes, truncated, truncated_bytes)
                });
            if let Some((held, removable, removable_bytes, truncated, truncated_bytes)) = cached {
                summary.records = summary.records.saturating_add(held);
                summary.removable_records = summary.removable_records.saturating_add(removable);
                summary.removable_bytes = summary.removable_bytes.saturating_add(removable_bytes);
                below.removable_records = below.removable_records.saturating_add(truncated);
                below.removable_bytes = below.removable_bytes.saturating_add(truncated_bytes);
            } else {
                retired_cache = inner.active_gate_records_by_shard.remove(&shard_id);
                if let Ok(file) = open_index_log_read(&active, &mut tally) {
                    let epoch = Arc::clone(&inner.active_piece_epoch);
                    let identity = file.metadata().ok()
                        .and_then(|metadata| CapturedPieceIdentity::of(&metadata).ok());
                    // The gate is a snapshot of the published extent. Decode without the
                    // writer; late appends belong to the next snapshot, not this scan.
                    drop(inner);
                    drop(retired_cache.take());
                    #[cfg(test)]
                    {
                        let hook = GATE_CAPTURED.with(|cell| cell.borrow_mut().take());
                        if let Some(hook) = hook { hook(); }
                    }
                    let mut reader = BufReader::new(file.take(active_len));
                    let mut gate_records = Vec::new();
                    let mut cacheable = true;
                    let mut consumed = 0_u64;
                    loop {
                        let (frame_bytes, payload) = match crate::log_framing::read_frame(&mut reader) {
                            Ok(Some(frame)) => frame,
                            Ok(None) => break,
                            Err(_) => {
                                cacheable = false;
                                break;
                            }
                        };
                        consumed = consumed.saturating_add(frame_bytes as u64);
                        summary.bytes_decoded = summary.bytes_decoded.saturating_add(frame_bytes as u64);
                        if payload.iter().all(|byte| byte.is_ascii_whitespace()) {
                            cacheable = false;
                            continue;
                        }
                        summary.records_decoded += 1;
                        summary.records += 1;
                        // Only the HEAD of the record: two shapes share this log and both carry a
                        // sequence. A record that will not decode is COUNTED but not called
                        // removable, so it can only ever decline a round, never fire one.
                        if let Ok(head) = decode_index_payload::<IndexRecordHead>(&payload) {
                            if head.sequence < floor {
                                summary.removable_records += 1;
                                summary.removable_bytes =
                                    summary.removable_bytes.saturating_add(frame_bytes as u64);
                            }
                            if head.sequence < truncated_before {
                                below.removable_records += 1;
                                below.removable_bytes =
                                    below.removable_bytes.saturating_add(frame_bytes as u64);
                            }
                            if cacheable {
                                if gate_records.len() < MAX_ACTIVE_GATE_RECORDS
                                    && gate_records.last().is_none_or(|(sequence, _)| *sequence < head.sequence)
                                {
                                    gate_records.push((head.sequence, consumed));
                                } else {
                                    cacheable = false;
                                    gate_records.clear();
                                }
                            }
                        } else {
                            cacheable = false;
                            gate_records.clear();
                        }
                    }
                    let file = reader.into_inner().into_inner();
                    let after = file.metadata().ok()
                        .and_then(|metadata| CapturedPieceIdentity::of(&metadata).ok());
                    let visible = storage::metadata(&active).ok()
                        .and_then(|metadata| CapturedPieceIdentity::of(&metadata).ok());
                    drop(file);
                    inner = stream.lock().expect("index log lock poisoned");
                    // Pressure metadata grants no retirement authority. Still never publish a
                    // cold cache over a replacement, a late append, or a different prefix mark.
                    let unchanged = identity.as_ref().is_some_and(|before| {
                        before.len == active_len && after.as_ref() == Some(before)
                            && visible.as_ref() == Some(before)
                    }) && Arc::ptr_eq(&epoch, &inner.active_piece_epoch)
                        && inner.failed_append.is_none()
                        && inner.truncated_before(shard_id) == truncated_before
                        && inner.active_len_by_shard.get(&shard_id).is_none_or(|(path, len)| {
                            path == &active && *len == active_len
                        });
                    let mut unused_records = Some(gate_records);
                    let displaced = if cacheable && consumed == active_len && unchanged {
                        inner.active_gate_records_by_shard.insert(shard_id, ActiveIndexGateRecords {
                            path: active.clone(),
                            len: consumed,
                            records: unused_records.take().expect("decoded gate records"),
                        })
                    } else { None };
                    let counters = Arc::clone(&inner.counters);
                    drop(inner);
                    drop(displaced);
                    drop(unused_records);
                    take_off_truncated(&mut summary, &below);
                    counters.scans.fetch_add(1, AtomicOrdering::Relaxed);
                    counters.bytes_read.fetch_add(summary.bytes_decoded, AtomicOrdering::Relaxed);
                    counters.records_read.fetch_add(summary.records_decoded as u64, AtomicOrdering::Relaxed);
                    return summary;
                }
            }
        }
        take_off_truncated(&mut summary, &below);
        inner.counters.scans.fetch_add(1, AtomicOrdering::Relaxed);
        inner.counters.bytes_read.fetch_add(summary.bytes_decoded, AtomicOrdering::Relaxed);
        inner.counters.records_read.fetch_add(summary.records_decoded as u64, AtomicOrdering::Relaxed);
        summary
    }

    /// The walking gate this one replaced: a directory listing and a `stat` per piece. Kept for the
    /// test that compares the ledger-backed answer against it through every change to the log.
    #[cfg(test)]
    pub fn gate_summary_walked(
        &self,
        shard_id: ShardId,
        retain_from_sequence: u64,
    ) -> IndexLogGateSummary {
        let stream = self.stream(shard_id);
        let mut inner = lock_stream_flushed(&stream);
        if inner.failed_append.is_some() {
            return IndexLogGateSummary { shard_id, retain_from_sequence, ..Default::default() };
        }
        let root = inner.root.clone();
        let active = index_log_path(&root, shard_id);
        let truncated_before = inner.truncated_before(shard_id);
        let floor = retain_from_sequence.max(truncated_before);
        let mut below = IndexLogGateSummary::default();
        let mut summary = IndexLogGateSummary {
            shard_id,
            retain_from_sequence,
            ..IndexLogGateSummary::default()
        };
        let mut tally = IndexLogReadTally::start();
        for path in index_log_segment_paths(&root, shard_id) {
            // A `stat`, and for a sealed piece that is the whole of it. A piece that has just been
            // unlinked out from under this walk is simply not counted, the same way
            // `index_log_total_bytes` does not count it.
            let Ok(metadata) = storage::metadata(&path) else {
                continue;
            };
            summary.pieces += 1;
            summary.bytes = summary.bytes.saturating_add(metadata.len());
            if path != active {
                let Some(span) = sealed_index_log_span(&path, shard_id) else {
                    continue;
                };
                summary.pieces_named += 1;
                let held = span.end.saturating_sub(span.start);
                summary.records = summary.records.saturating_add(held as usize);
                for (at, into) in [(floor, &mut summary), (truncated_before, &mut below)] {
                    let removable = span.end.min(at).saturating_sub(span.start);
                    into.removable_records = into.removable_records.saturating_add(removable as usize);
                    if held > 0 {
                        let share = (metadata.len() as u128).saturating_mul(removable as u128)
                            / held as u128;
                        into.removable_bytes = into
                            .removable_bytes
                            .saturating_add(u64::try_from(share).unwrap_or(u64::MAX));
                    }
                }
                continue;
            }
            if let Some(cached) = inner.active_gate_records_by_shard.get(&shard_id)
                .filter(|cached| cached.path == path && cached.len == metadata.len())
            {
                summary.records = summary.records.saturating_add(cached.records.len());
                for (at, into) in [(floor, &mut summary), (truncated_before, &mut below)] {
                    let removable = cached.records.partition_point(|(sequence, _)| *sequence < at);
                    into.removable_records = into.removable_records.saturating_add(removable);
                    if removable > 0 {
                        into.removable_bytes = into.removable_bytes
                            .saturating_add(cached.records[removable - 1].1);
                    }
                }
                continue;
            }
            inner.active_gate_records_by_shard.remove(&shard_id);
            let Ok(file) = open_index_log_read(&path, &mut tally) else {
                continue;
            };
            let mut reader = BufReader::new(file);
            let mut gate_records = Vec::new();
            let mut cacheable = true;
            let mut consumed = 0_u64;
            // By FRAME, not by newline, for the reason every other walk of this log gives: a
            // binary payload may contain the delimiter a newline scan would stop at.
            loop {
                let (frame_bytes, payload) = match crate::log_framing::read_frame(&mut reader) {
                    Ok(Some(frame)) => frame,
                    Ok(None) => break,
                    Err(_) => {
                        cacheable = false;
                        break;
                    }
                };
                consumed = consumed.saturating_add(frame_bytes as u64);
                summary.bytes_decoded = summary.bytes_decoded.saturating_add(frame_bytes as u64);
                if payload.iter().all(|byte| byte.is_ascii_whitespace()) {
                    cacheable = false;
                    continue;
                }
                summary.records_decoded += 1;
                summary.records += 1;
                // Through the index log's own decoder, and only the HEAD of the record: two shapes
                // share this log and both carry a sequence. A record that will not decode is
                // COUNTED but not called removable, which is what the scan this replaces did -- it
                // makes the ratio smaller, so it can only ever decline a round, never fire one.
                if let Ok(head) = decode_index_payload::<IndexRecordHead>(&payload) {
                    if head.sequence < floor {
                        summary.removable_records += 1;
                        summary.removable_bytes =
                            summary.removable_bytes.saturating_add(frame_bytes as u64);
                    }
                    if head.sequence < truncated_before {
                        below.removable_records += 1;
                        below.removable_bytes =
                            below.removable_bytes.saturating_add(frame_bytes as u64);
                    }
                    if cacheable {
                        if gate_records.len() < MAX_ACTIVE_GATE_RECORDS
                            && gate_records.last().is_none_or(|(sequence, _)| *sequence < head.sequence)
                        {
                            gate_records.push((head.sequence, consumed));
                        } else {
                            cacheable = false;
                            gate_records.clear();
                        }
                    }
                } else {
                    cacheable = false;
                    gate_records.clear();
                }
            }
            if cacheable && consumed == metadata.len() {
                inner.active_gate_records_by_shard.insert(shard_id, ActiveIndexGateRecords {
                    path,
                    len: consumed,
                    records: gate_records,
                });
            }
        }
        take_off_truncated(&mut summary, &below);
        inner.counters.scans.fetch_add(1, AtomicOrdering::Relaxed);
        inner.counters.bytes_read.fetch_add(summary.bytes_decoded, AtomicOrdering::Relaxed);
        inner.counters.records_read.fetch_add(summary.records_decoded as u64, AtomicOrdering::Relaxed);
        summary
    }

    /// How many files this shard's log is in, the one being written included.
    pub fn piece_count(&self, shard_id: ShardId) -> usize {
        let stream = self.stream(shard_id);
        let inner = lock_stream_flushed(&stream);
        index_log_segment_paths(&inner.root, shard_id)
            .into_iter()
            .filter(|path| storage::exists(&path))
            .count()
    }

    pub fn gc_before_sequence(
        &self,
        shard_id: ShardId,
        retain_from_sequence: u64,
    ) -> Result<IndexLogGcReport, IndexLogError> {
        self.gc_before_sequence_limited(shard_id, retain_from_sequence, 0)
    }

    pub fn gc_before_sequence_limited(
        &self,
        shard_id: ShardId,
        retain_from_sequence: u64,
        // This caps active records removed, not scanned records, sealed paths, or elapsed time.
        // The active piece is fully validated before its prefix mark can advance; it is not
        // rewritten. Whole covered sealed pieces are handled separately below.
        max_entries_per_round: usize,
    ) -> Result<IndexLogGcReport, IndexLogError> {
        #[cfg(test)]
        probe::SWEEP_ENTRIES_BUDGETED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // The append lock covers queue draining and active-file capture, then ledger/mark
        // publication. Listing, unlinking and the bounded FD read run between those holds.
        // Queue writes, capture metadata/open and truncation-mark persistence still perform I/O
        // under this lock; releasing those boundaries requires a separate publication change.
        let stream = self.stream(shard_id);
        let mut inner = stream.lock().expect("index log lock poisoned");
        // AFTER the guard and dropped before the lock is released: the two readings bracket the
        // first hold. `a_sweep_lets_appends_through_while_it_unlinks_and_reads` reads the rest.
        #[cfg(test)]
        let lock_span = probe::SweepLockSpan::new();
        inner = flush_queued_ok(&stream, inner)?;
        let _recovery_change = recovery_publication::Mutation::begin(&mut inner);
        let root = inner.root.clone();
        let path = index_log_path(&root, shard_id);
        repair_index_gc_active_tail(&inner, shard_id, &path)?;
        let truncated_before = inner.truncated_before(shard_id);
        let mut tally = IndexLogReadTally::start();
        // The PUBLISHED end of the piece being written, where the log keeps one for this very
        // piece; the file's length otherwise. A batch being written is in the file but not yet
        // published, and the read below must stop at what is published. Never past the file.
        let published_end = inner
            .active_len_by_shard
            .get(&shard_id)
            .filter(|(published_path, _)| *published_path == path)
            .map(|(_, len)| *len);
        let active = match storage::metadata(&path) {
            Ok(metadata) => {
                let end = published_end.map_or(metadata.len(), |len| len.min(metadata.len()));
                Some((open_index_log_read(&path, &mut tally)?, end))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        #[cfg(test)]
        drop(lock_span);
        let held = release_unless_planted(inner);
        #[cfg(test)]
        run_between_sweep_locks_hook();

        storage::create_dir_all(&root)?;
        // Sealed names and sizes, captured once and used for the unlink and the report. A piece
        // sealed after this listing is simply not in it, and the ledger update below notices.
        let inventory = IndexGcInventory::capture(&root, shard_id);
        let Some(bytes_before) = inventory.bytes_before() else {
            let mut inner = held.unwrap_or_else(|| stream.lock().expect("index log lock poisoned"));
            inner.sealed_ledger_by_shard.remove(&shard_id);
            return Ok(IndexLogGcReport {
                shard_id,
                retain_from_sequence,
                max_entries_per_round,
                ..IndexLogGcReport::default()
            });
        };
        let unlinked = inventory.unlink_prefix(
            |_, span| span.end <= retain_from_sequence,
            |piece| match storage::remove(piece) {
                // Another sweep got there first: the piece is gone either way.
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                other => other,
            },
            sync_index_gc_parent,
        );
        let mut records_before = 0usize;
        let mut removed_this_round = 0usize;
        let mut removable_records_before_budget = 0usize;
        let mut retained_records = 0usize;
        #[cfg(test)]
        let mut payloads = probe::SweepPayloads::new();
        let mut reclaimable_bytes = 0u64;
        let mut last_removed: Option<u64> = None;
        if let Some((file, active_len)) = active {
            // By frame, not by line: see the fold path above. Only as far as the length the lock
            // saw, through the handle opened under it.
            let mut reader = BufReader::new(std::io::Read::take(file, active_len));
            while let Some((frame_bytes, payload)) = crate::log_framing::read_frame(&mut reader)? {
                if payload.iter().all(|byte| byte.is_ascii_whitespace()) {
                    continue;
                }
                records_before += 1;
                #[cfg(test)]
                probe::SWEEP_FRAMES_READ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                #[cfg(test)]
                payloads.observe(payload.len());
                // Decode still verifies the integrity envelope. The original bytes remain in
                // the active file: this path advances a mark and never rewrites retained data.
                let record: IndexRecordHead = decode_index_payload(&payload)?;
                // Already truncated by an earlier round: not in the log, so not counted again.
                if record.sequence < truncated_before {
                    records_before = records_before.saturating_sub(1);
                    continue;
                }
                if record.sequence < retain_from_sequence {
                    removable_records_before_budget =
                        removable_records_before_budget.saturating_add(1);
                }
                // Truncation is a prefix: once one record is kept, every later one is kept too.
                if record.sequence >= retain_from_sequence
                    || retained_records > 0
                    || (max_entries_per_round > 0 && removed_this_round >= max_entries_per_round)
                {
                    retained_records += 1;
                    #[cfg(test)]
                    payloads.keep_for_plant(payload);
                } else {
                    removed_this_round = removed_this_round.saturating_add(1);
                    reclaimable_bytes = reclaimable_bytes.saturating_add(frame_bytes as u64);
                    last_removed = Some(record.sequence);
                    #[cfg(test)]
                    probe::note_sweep_removed(shard_id, record.sequence);
                }
            }
        }

        // THE PIECE BEING WRITTEN IS TRUNCATED, NOT REWRITTEN. The removed records stay on disk
        // below the truncation mark, which every reader passes over and the gate does not count,
        // and they go with the piece once it is sealed and a later round unlinks it whole. The
        // mark is one past the last record removed -- a record this round saw -- never the floor
        // it was asked for, which can lie past the tail. Nothing is copied and no barrier is taken.
        let bytes_copied = 0u64;
        let rewrite_skipped = true;
        // The second hold: the ledger and the mark, both state an append reads.
        let mut inner = held.unwrap_or_else(|| stream.lock().expect("index log lock poisoned"));
        let IndexGcRemovedPrefix {
            segments: dropped_segments, bytes: dropped_segment_bytes, records: dropped_records, ..
        } = inner.note_sealed_prefix_removed(&inventory, unlinked)?;
        if let Some(last_removed) = last_removed {
            inner.truncate_before(shard_id, last_removed.saturating_add(1))?;
        }
        let truncated_active = truncated_active_bytes(&inner, shard_id, &path, truncated_before);
        drop(inner);
        // The log's length is what is still in it: the bytes this round truncated are not.
        let bytes_after = inventory
            .bytes_after(dropped_segment_bytes)
            .saturating_sub(reclaimable_bytes)
            .saturating_sub(truncated_active);
        let removed_from_active = records_before.saturating_sub(retained_records);
        Ok(IndexLogGcReport {
            shard_id,
            retain_from_sequence,
            max_entries_per_round,
            records_before: dropped_records.saturating_add(records_before),
            records_after: retained_records,
            records_removed: dropped_records.saturating_add(removed_from_active),
            removable_records_before_budget: dropped_records
                .saturating_add(removable_records_before_budget),
            budget_exhausted: max_entries_per_round > 0
                && removable_records_before_budget > max_entries_per_round,
            bytes_before,
            bytes_after,
            reclaimable_bytes: dropped_segment_bytes.saturating_add(reclaimable_bytes),
            rewrite_skipped,
            bytes_copied,
            dropped_segments,
            dropped_segment_bytes,
        })
    }

    /// Remove every record a completed catalog dump has made redundant, deciding retention per
    /// record on CONTENT rather than on log position alone.
    ///
    /// A dump durably materializes the base served index at WAL anchor `wal_anchor` and then
    /// appends its folded catalog anchor, which lands at index-log sequence `meta_sequence`.
    /// Everything the base reflects -- records whose own WAL anchor is at or below `wal_anchor`
    /// -- is redundant on load (the fold skips them), so it goes. Two kinds of record sit below
    /// `meta_sequence` yet must SURVIVE:
    ///
    /// - a delta a concurrent writer appended between the dump's serialization and its anchor
    ///   append: its WAL anchor is above `wal_anchor`, so the base does not reflect it, and
    ///   removing it would lose an eviction/removal that lives only in the delta stream;
    /// - a record carrying NO anchor that still holds items, a meta item or key-states. The
    ///   fold applies those whatever the anchor says, so nothing shows the base reflects them.
    ///   A legacy whole-index line also carries no anchor, but holds nothing the fold applies
    ///   and is read by no load path, so it IS treated as reflected and removed. Reading a
    ///   missing anchor as 0 made the two indistinguishable, and 0 is at or below every
    ///   anchor -- so every anchor-less record was removed, the content-bearing ones included.
    ///
    /// The folded catalog anchor itself is at `meta_sequence`, above the removal window, so the
    /// load-time catalog seed always survives. Position (`sequence < meta_sequence`) still
    /// bounds the sweep so a record appended AFTER the dump with a stale-looking anchor is never
    /// touched.
    /// `min_reclaimable_bytes` is the least the sweep must be able to reclaim before it will
    /// rewrite the log. Below it -- and always when nothing at all is reclaimable -- the log is
    /// left exactly as it is and the report says so.
    ///
    /// NO PER-ROUND ENTRY BUDGET, DELIBERATELY, and it is the sweep a background thread drives
    /// once a second while its budgeted sibling runs when an operator asks. Both halves of that
    /// are measured; [`POST_DUMP_SWEEP_ENTRY_BUDGET`] is the long form, and the short one is that
    /// a budget would bound neither the walk nor the lock this holds, and would make the rewrite
    /// copy more. What bounds this round is the rolling threshold: pieces below the floor are
    /// unlinked by name and never opened, so only the piece being written is walked.
    pub fn gc_reflected_before_anchor(
        &self,
        shard_id: ShardId,
        wal_anchor: u64,
        meta_sequence: u64,
        min_reclaimable_bytes: u64,
    ) -> Result<IndexLogGcReport, IndexLogError> {
        self.gc_reflected_checkpoint(shard_id, wal_anchor, meta_sequence, min_reclaimable_bytes, None)
    }

    pub(crate) fn gc_reflected_after_relocations(
        &self,
        shard_id: ShardId,
        wal_anchor: u64,
        meta_sequence: u64,
        min_reclaimable_bytes: u64,
        captured: &CapturedRelocations,
    ) -> Result<IndexLogGcReport, IndexLogError> {
        if captured.shard_id != shard_id
            || captured.store != std::sync::Arc::as_ptr(&self.streams) as usize
        {
            return Err(IndexLogError::Encoding("relocation capture belongs to another log".into()));
        }
        self.gc_reflected_checkpoint(
            shard_id, wal_anchor, meta_sequence, min_reclaimable_bytes, Some(captured),
        )
    }

    fn gc_reflected_checkpoint(
        &self,
        shard_id: ShardId,
        wal_anchor: u64,
        meta_sequence: u64,
        min_reclaimable_bytes: u64,
        relocations: Option<&CapturedRelocations>,
    ) -> Result<IndexLogGcReport, IndexLogError> {
        let reclaim_before = relocations.map_or(meta_sequence, |capture| {
            meta_sequence.min(capture.through_sequence.saturating_add(1))
        });
        #[cfg(test)]
        probe::SWEEP_ENTRIES_POST_DUMP.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // Held to the end of the function, exactly as the budgeted sweep holds it, and for the
        // same reason: this is the lock `append_index_bytes` takes.
        let stream = self.stream(shard_id);
        let mut inner = stream.lock().expect("index log lock poisoned");
        inner = flush_queued_ok(&stream, inner)?;
        #[cfg(test)]
        let _lock_span = probe::SweepLockSpan::new();
        storage::create_dir_all(&inner.root)?;
        let root = inner.root.clone();
        // Capture sealed names and sizes once under the stream writer. Use the same
        // inventory for unlink and reporting. Only the active file can change below.
        let inventory = IndexGcInventory::capture(&root, shard_id);
        let Some(bytes_before) = inventory.bytes_before() else {
            inner.sealed_ledger_by_shard.remove(&shard_id);
            return Ok(IndexLogGcReport {
                shard_id,
                retain_from_sequence: meta_sequence,
                ..IndexLogGcReport::default()
            });
        };
        let path = &inventory.active;
        // A sealed piece can go below the position bound only if the checkpoint or
        // its captured relocations also cover the records it holds.
        let IndexGcRemovedPrefix {
            segments: dropped_segments, bytes: dropped_segment_bytes, records: dropped_records, ..
        } = inner.reclaim_sealed_prefix(&inventory, |piece, span| {
            span.end <= reclaim_before && (
                (span.max_applied_wal != INDEX_SEGMENT_UNREFLECTED && span.max_applied_wal <= wal_anchor)
                    || relocations.is_some_and(|capture| capture.reflects_piece(piece, span, wal_anchor))
            )
        })?;

        repair_index_gc_active_tail(&inner, shard_id, path)?;
        let mut records_before = 0usize;
        let mut retained = Vec::new();
        // `read_frame` hands back how many bytes the record OCCUPIED, which this loop used to
        // discard. It is the exact on-disk size of what a rewrite would drop, so the threshold
        // below is measured in the same bytes the file is measured in rather than in payloads.
        let mut reclaimable_bytes = 0u64;
        if storage::exists(&path) {
            let mut tally = IndexLogReadTally::start();
            // By frame, not by line: see the fold path above.
            let mut reader = BufReader::new(open_index_log_read(path, &mut tally)?);
            while let Some((frame_bytes, payload)) = crate::log_framing::read_frame(&mut reader)? {
                if payload.iter().all(|byte| byte.is_ascii_whitespace()) {
                    continue;
                }
                records_before += 1;
                #[cfg(test)]
                probe::SWEEP_FRAMES_READ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                // Decode verifies the integrity envelope; the retained raw payload is re-framed
                // on write-out below, so a retained delta record keeps its exact on-disk bytes.
                let probe: IndexRecordHead = decode_index_payload(&payload)?;
                // THREE clauses, not two: below the position bound, AND the base PROVABLY
                // reflects it. `unwrap_or(0)` was not a proof -- it read a missing anchor as
                // anchor 0, which is at or below every anchor, so every anchor-less record was
                // classified reflected and removed. That is right for the legacy whole-index
                // lines named above and wrong for a DELTA that carries no anchor:
                // `for_each_delta_record` still folds its items and key-states, so removing it
                // loses exactly the eviction the fold would have applied. The expiry sweep
                // writes such a record whenever it reaches its checkpoint while
                // `shard.applied_wal_sequence` is still `None` -- no items, and every tombstone
                // of the round in its key-states.
                //
                // The missing clause is the FOLD'S OWN predicate, asked of the same record, so
                // the sweep and the walk cannot drift about which records matter. It costs a
                // second decode only for an anchor-less record, which is the rare one.
                let reflected = match probe.applied_wal_sequence {
                    Some(anchor) => anchor <= wal_anchor,
                    None if payload_says_it_is_not_a_delta(&payload) => true,
                    None => {
                        let record: IndexDeltaRecord = decode_index_payload(&payload)?;
                        !delta_record_carries_content_of(&record)
                            || relocations.is_some_and(|capture| {
                                record.sequence <= capture.through_sequence
                                    && is_relocation_record(&record)
                            })
                    }
                };
                if probe.sequence >= reclaim_before || !reflected {
                    retained.push(payload);
                } else {
                    reclaimable_bytes = reclaimable_bytes.saturating_add(frame_bytes as u64);
                    #[cfg(test)]
                    crate::index_log::probe::note_sweep_removed(shard_id, probe.sequence);
                }
            }
        }

        // Rewriting while retaining every record writes the file back byte for byte, so the
        // barrier and the rename buy nothing at all -- that half is arithmetic, not policy. The
        // threshold is the policy: a rewrite that reclaims a handful of bytes still costs a full
        // read, a full write and an fsync, and the post-dump sweep runs on every dump.
        let removable = records_before.saturating_sub(retained.len());
        if removable == 0 || reclaimable_bytes < min_reclaimable_bytes {
            let bytes_after = inventory.bytes_after(dropped_segment_bytes);
            return Ok(IndexLogGcReport {
                shard_id,
                retain_from_sequence: meta_sequence,
                records_before: dropped_records.saturating_add(records_before),
                records_after: records_before,
                records_removed: dropped_records,
                removable_records_before_budget: dropped_records.saturating_add(removable),
                bytes_before,
                bytes_after,
                reclaimable_bytes: dropped_segment_bytes.saturating_add(reclaimable_bytes),
                rewrite_skipped: true,
                bytes_copied: 0,
                dropped_segments,
                dropped_segment_bytes,
                ..IndexLogGcReport::default()
            });
        }

        let temp_path = path.with_extension("gc.tmp");
        let mut bytes_copied = 0u64;
        {
            // A WRITE, not a read. See the note on the other rewrite.
            let mut temp = storage::create(&temp_path)?;
            for payload in &retained {
                let framed = crate::log_framing::encode_record(payload);
                bytes_copied = bytes_copied.saturating_add(framed.len() as u64);
                #[cfg(test)]
                crate::index_log::probe::SWEEP_FRAMES_COPIED
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                temp.write_all(&framed)?;
            }
            temp.flush()?;
            crate::durability_metrics::record_barrier("engine_index_log_gc");
            temp.sync_all()?;
        }
        storage::rename(&temp_path, path)?;
        inner.invalidate_active_piece();
        sync_parent_dir(path)?;
        let bytes_after = inventory.bytes_after(dropped_segment_bytes);
        Ok(IndexLogGcReport {
            shard_id,
            retain_from_sequence: meta_sequence,
            // NOT a bare zero. See the constant: an entry budget bounds neither this round's read
            // nor its lock hold, and setting one here would only make the rewrite copy more.
            max_entries_per_round: POST_DUMP_SWEEP_ENTRY_BUDGET,
            records_before: dropped_records.saturating_add(records_before),
            records_after: retained.len(),
            records_removed: dropped_records.saturating_add(removable),
            removable_records_before_budget: dropped_records.saturating_add(removable),
            budget_exhausted: false,
            bytes_before,
            bytes_after,
            reclaimable_bytes: dropped_segment_bytes.saturating_add(reclaimable_bytes),
            rewrite_skipped: false,
            bytes_copied,
            dropped_segments,
            dropped_segment_bytes,
        })
    }

    pub fn stats(&self, shard_id: ShardId) -> IndexLogStats {
        let stream = self.stream(shard_id);
        let inner = lock_stream_flushed(&stream);
        let last_sequence = if inner.failed_append.is_some() {
            0
        } else {
            TAIL_SCANS.with(|cell| cell.set(cell.get().saturating_add(1)));
            last_sequence_at(&inner.root, shard_id).unwrap_or_default()
        };
        drop(inner);
        IndexLogStats { last_sequence, ..self.aggregate_stats() }
    }

    /// `stats`, WITHOUT reading the active piece back to learn its last sequence.
    ///
    /// `stats` answers `last_sequence` with `last_sequence_at`, which opens the piece being written
    /// and decodes the head of EVERY record in it -- work proportional to the piece, and bounded
    /// only by the rolling threshold. A maintenance round asks three or four times, and the plans
    /// that ask are on a timer.
    ///
    /// THE CACHED SEQUENCE IS ALREADY THE ONE EVERY APPEND TRUSTS. The three append paths read
    /// `last_sequence_by_shard` and scan only on a miss, then write the sequence they assigned back,
    /// so a value good enough to number the next record is good enough to report. A store that has
    /// neither appended nor scanned for this shard has no cached value, and answering 0 there would
    /// under-report after a cold load, so a miss scans -- and keeps what it found, once per shard
    /// per process instead of once per read. A scan that FAILS is not kept: the failure is the
    /// answer `stats` gives (0), and remembering it would make a damaged log read as empty for good.
    ///
    /// The scan also trims a torn tail. That repair still happens on the first read of a shard and
    /// on the first append, which is where a tail can have been torn; nothing tears it afterwards
    /// without a restart, and a restart starts with an empty cache.
    pub fn stats_without_rescan(&self, shard_id: ShardId) -> IndexLogStats {
        let stream = self.stream(shard_id);
        let mut inner = lock_stream_flushed(&stream);
        if inner.failed_append.is_some() {
            drop(inner);
            return self.aggregate_stats();
        }
        let last_sequence = match inner.last_sequence_by_shard.get(&shard_id).copied() {
            Some(sequence) => sequence,
            None => {
                TAIL_SCANS.with(|cell| cell.set(cell.get().saturating_add(1)));
                match last_sequence_at(&inner.root, shard_id) {
                    Ok(sequence) => {
                        inner.last_sequence_by_shard.insert(shard_id, sequence);
                        sequence
                    }
                    Err(_) => 0,
                }
            }
        };
        drop(inner);
        IndexLogStats { last_sequence, ..self.aggregate_stats() }
    }
}

/// The record a delta append writes: the items stripped of what the log can derive, the shared
/// object key hoisted, and the sequence stamped. Built the same way whether the record is written
/// at once or after it has been queued.
#[allow(clippy::too_many_arguments)]
fn prepare_delta_record(
    shard_id: ShardId,
    next_sequence: u64,
    items: Vec<IndexItem>,
    key_states: Vec<KeyState>,
    applied_wal_sequence: Option<u64>,
    meta: Option<MetaItem>,
    upsert: IndexDeltaApplyMode,
) -> IndexDeltaRecord<KeyState> {
    // Do not write what the item already says. Each item carries `object_id` and
    // `routing_bucket`, and the address it points at repeats both -- 18 bytes of a 142-byte
    // item. `restore_address_repeats` at the decode site puts them back.
    let mut items = items;
    let mut previous_object_id: Option<(String, std::sync::Arc<str>, u64)> = None;
    for item in items.iter_mut() {
        item.strip_block_ref_key_repeat();
        item.strip_size_repeat();
        // The address first, because it is stripped against the item's id, and the item's
        // id is what goes next.
        item.strip_address_repeats();
        let derived = match previous_object_id.as_ref() {
            Some((model_id, object_key, object_id))
                if model_id == &item.model_id && object_key == &item.object_key => *object_id,
            _ => {
                let object_id = item.derived_object_id(shard_id);
                previous_object_id = Some((
                    item.model_id.clone(),
                    item.object_key.clone(),
                    object_id,
                ));
                object_id
            }
        };
        item.strip_object_id_repeat_with_derived(derived);
    }
    // Hoist the object key when at least two items name the same one, and blank the copies.
    // A one-item record has no repeated key to remove: moving its key to the record writes the
    // same number of bytes while allocating a String here and rebuilding an Arc on replay.
    //
    // LAST, after the strips above. `strip_block_ref_key_repeat` DERIVES the block handle from
    // the item's own fields and `object_key` is one of them, so blanking the key first would
    // derive a different handle and the strip would decline -- costing more than this saves.
    let shared_object_key = match items.split_first() {
        Some((first, rest))
            if !rest.is_empty()
                && rest.iter().all(|item| item.object_key == first.object_key) =>
        {
            Some(first.object_key.to_string())
        }
        _ => None,
    };
    if shared_object_key.is_some() {
        let blank = empty_object_key();
        for item in items.iter_mut() {
            item.object_key = blank.clone();
        }
    }
    IndexDeltaRecord {
        shard_id,
        sequence: next_sequence,
        items,
        meta,
        applied_wal_sequence,
        key_states,
        upsert,
        shared_object_key,
        relocated_from: Vec::new(),
        relocated_elements: Vec::new(),
    }
}

// =================================================================================================
// GROUP WRITE: the delta records of concurrent writers reach the log as ONE WRITE PER BATCH
// =================================================================================================
//
// Every set used to run, under the engine's write guard, an `open`, a probe of the active piece, an
// encode, a framing with a SHA-256 digest, a `write` and a `close` of this log -- for a record
// nothing waits on: under the single-barrier default the ack is the WAL barrier, and a delta tail
// lost in a crash is rebuilt by WAL replay (the note on `append_delta` says so for every caller that
// does not ask for `durable`).
//
// Now such a record is NUMBERED and QUEUED under the caller's locks, which costs a move into a
// vector, and a loop flusher (or whichever call needs the log complete first) writes everything
// that has queued for a shard as one frame buffer in one `write`. Order is the order of the
// numbers. A caller that does ask for `durable` writes at once, after the queue, as before.

/// How often the loop flusher writes what has queued, in milliseconds.
const INDEX_LOG_FLUSH_INTERVAL_MS: u64 = 2;
/// Idle ticks (about two seconds) after which the flusher thread exits. The next queued record
/// starts one again.
const INDEX_LOG_FLUSHER_IDLE_TICKS: u32 = 1000;
/// The most records held back at once. A log that cannot be written must not grow the queue without
/// bound, and past this an append FAILS, exactly as one whose write failed always did: nothing was
/// numbered, so no sequence is promised that the log will not keep.
const MAX_PENDING_DELTAS: usize = 50_000;

/// A delta record accepted and numbered, waiting for its write.
struct QueuedDelta {
    shard_id: ShardId,
    sequence: u64,
    items: Vec<IndexItem>,
    key_states: Vec<KeyState>,
    applied_wal_sequence: Option<u64>,
    meta: Option<MetaItem>,
    upsert: IndexDeltaApplyMode,
}

impl std::fmt::Debug for QueuedDelta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueuedDelta")
            .field("shard_id", &self.shard_id)
            .field("sequence", &self.sequence)
            .field("items", &self.items.len())
            .finish()
    }
}

#[derive(Debug)]
enum PendingDelta {
    Deferred(QueuedDelta),
    /// An expiry deletion must have a retryable frame before later anchors can pass it.
    Framed { bytes: Vec<u8>, meta: FrameMeta },
}

impl QueuedDelta {
    fn prepare(self) -> IndexDeltaRecord<KeyState> {
        prepare_delta_record(
            self.shard_id, self.sequence, self.items, self.key_states,
            self.applied_wal_sequence, self.meta, self.upsert,
        )
    }
}

/// What the bookkeeping after a write needs to know about one framed record in the batch.
#[derive(Debug, Clone, Copy)]
struct FrameMeta {
    sequence: u64,
    applied_wal_sequence: Option<u64>,
    carries_content: bool,
    len: u64,
    /// Block items the record carries, for the collection trigger's per-item average.
    items: u64,
}

/// A batch whose write failed: its bytes, as framed, and what each record in it was.
#[derive(Debug)]
struct StuckBatch {
    shard_id: ShardId,
    bytes: Vec<u8>,
    frames: Vec<FrameMeta>,
    _pending: PendingIndexRecords,
}

// The stream transfers its fresh queue's claim into this batch before encoding.
// A write error keeps the claim with the encoded retry.
#[derive(Debug)]
struct PendingIndexRecords {
    root: Arc<IndexLogRoot>,
    count: usize,
}

impl PendingIndexRecords {
    fn try_add(&mut self) -> bool {
        if !self.root.reserve_pending() {
            return false;
        }
        self.count += 1;
        true
    }

    fn take(&mut self) -> Self {
        Self { root: Arc::clone(&self.root), count: std::mem::take(&mut self.count) }
    }

    fn discard(&mut self, count: usize) {
        self.count -= count;
        self.root.release_pending(count);
    }
}

impl Drop for PendingIndexRecords {
    fn drop(&mut self) {
        self.root.release_pending(self.count);
    }
}

impl IndexLogRoot {
    fn reserve_pending(&self) -> bool {
        #[cfg(test)]
        let limit = self.pending_limit;
        #[cfg(not(test))]
        let limit = MAX_PENDING_DELTAS;
        self.pending_records.fetch_update(AtomicOrdering::Relaxed, AtomicOrdering::Relaxed,
            |count| (count < limit).then_some(count + 1)).is_ok()
    }

    fn release_pending(&self, count: usize) {
        if count != 0 {
            let previous = self.pending_records.fetch_sub(count, AtomicOrdering::Relaxed);
            debug_assert!(previous >= count);
        }
    }
}

/// Whether delta records that nothing waits on are queued and written as a batch.
///
/// ON by default. `TS_INDEX_LOG_GROUP_WRITE=0` writes each record at once, as before.
fn index_log_group_write_enabled() -> bool {
    #[cfg(test)]
    let default_on = GROUP_WRITE_IN_TEST.with(std::cell::Cell::get);
    #[cfg(not(test))]
    let default_on = true;
    crate::env_flag::env_bool("TS_INDEX_LOG_GROUP_WRITE", default_on)
}

#[cfg(test)]
thread_local! {
    /// Test builds default the switch OFF on the thread, so the many tests written against the
    /// write-at-once behaviour (they read the file the moment an append returns) keep meaning what
    /// they say. The tests of the batch turn it on.
    static GROUP_WRITE_IN_TEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether a test wants the loop flusher thread. Off by default, so a test decides when the
    /// queue is written.
    static FLUSHER_IN_TEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Fail the next batch write, once, before any byte is written.
    static FAIL_NEXT_FRAME_WRITE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Make the next batch write stop after this many bytes and then fail, once.
    static FAIL_PARTIAL_FRAME_WRITE: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    static FAIL_PENDING_INDEX_ENCODE: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    static FAIL_EXPIRY_DELTA_PREPARE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_INDEX_TAIL_TRUNCATE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_INDEX_APPEND_BARRIER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static BEFORE_INDEX_APPEND_BARRIER: std::cell::RefCell<Option<IndexTestPause>> =
        const { std::cell::RefCell::new(None) };
    static BEFORE_PENDING_INDEX_ENCODE: std::cell::RefCell<Option<IndexTestPause>> =
        const { std::cell::RefCell::new(None) };
    static BEFORE_COLD_META_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    /// PLANT: keep the stream lock while a batch is encoded, as every flush did before the encode
    /// moved out of it. The held-lock test must turn red with this on.
    static ENCODE_UNDER_THE_LOCK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
type IndexTestPause = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

/// Turn the batched write on or off for this thread until the guard drops.
#[cfg(test)]
pub(crate) fn group_write_in_test(on: bool) -> impl Drop {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            GROUP_WRITE_IN_TEST.with(|cell| cell.set(self.0));
        }
    }
    Restore(GROUP_WRITE_IN_TEST.with(|cell| cell.replace(on)))
}

#[cfg(test)]
pub(crate) fn fail_next_expiry_delta_prepare_for_test() {
    FAIL_EXPIRY_DELTA_PREPARE.with(|fault| fault.set(true));
}

#[cfg(test)]
pub(crate) fn fail_next_pending_index_write_for_test() {
    FAIL_NEXT_FRAME_WRITE.with(|fault| fault.set(true));
}

#[cfg(test)]
pub(crate) fn flusher_in_test(on: bool) -> impl Drop {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            FLUSHER_IN_TEST.with(|cell| cell.set(self.0));
        }
    }
    Restore(FLUSHER_IN_TEST.with(|cell| cell.replace(on)))
}

#[cfg(test)]
thread_local! {
    /// PLANT: the sweep keeps its first hold of the append lock across the listing, the unlinks
    /// and the read, as it did when one hold covered the whole round.
    /// `a_sweep_lets_appends_through_while_it_unlinks_and_reads` must fail with it on.
    pub(crate) static SWEEP_HOLDS_ITS_LOCK_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Run by the sweep between its two holds of the append lock, on the sweeping thread.
    pub(crate) static BETWEEN_SWEEP_LOCKS: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn run_between_sweep_locks_hook() {
    if let Some(hook) = BETWEEN_SWEEP_LOCKS.with(|slot| slot.borrow_mut().take()) {
        hook();
    }
}

/// Release the sweep's first hold of the append lock -- unless the test plant says to keep it.
fn release_unless_planted(
    guard: std::sync::MutexGuard<'_, IndexLogInner>,
) -> Option<std::sync::MutexGuard<'_, IndexLogInner>> {
    #[cfg(test)]
    if SWEEP_HOLDS_ITS_LOCK_FOR_PLANT.with(std::cell::Cell::get) {
        return Some(guard);
    }
    drop(guard);
    None
}

/// Flush the selected stream before observing its log.
fn lock_stream_flushed(stream: &Mutex<IndexLogInner>) -> std::sync::MutexGuard<'_, IndexLogInner> {
    let inner = stream.lock().expect("index log lock poisoned");
    let (inner, result) = flush_queued(stream, inner);
    if let Err(error) = result {
        tracing::error!(shard_id = inner.shard_id, %error, "index log batch write failed");
    }
    inner
}

impl LocalIndexLogStore {
    /// Number a record and queue it. Returns the sequence it will be written under.
    #[allow(clippy::too_many_arguments)]
    fn enqueue_delta<'a>(
        &self,
        stream: &'a Arc<Mutex<IndexLogInner>>,
        mut inner: std::sync::MutexGuard<'a, IndexLogInner>,
        shard_id: ShardId,
        next_sequence: u64,
        items: Vec<IndexItem>,
        key_states: Vec<KeyState>,
        applied_wal_sequence: Option<u64>,
        meta: Option<MetaItem>,
        upsert: IndexDeltaApplyMode,
        prepare_expiry: bool,
    ) -> Result<u64, IndexLogError> {
        if !inner.queued_pending.try_add() {
            inner = flush_queued_ok(stream, inner)?;
            if !inner.queued_pending.try_add() {
                return Err(IndexLogError::Io(std::io::Error::other("the index log queue is full")));
            }
        }
        let queued = QueuedDelta {
            shard_id,
            sequence: next_sequence,
            items,
            key_states,
            applied_wal_sequence,
            meta,
            upsert,
        };
        let pending = if prepare_expiry {
            match frame_expiry_delta(queued.prepare()) {
                Ok(pending) => pending,
                Err(error) => {
                    inner.queued_pending.discard(1);
                    return Err(error);
                }
            }
        } else {
            PendingDelta::Deferred(queued)
        };
        inner.queued.push(pending);
        inner.last_sequence_by_shard.insert(shard_id, next_sequence);
        self.ensure_flusher(shard_id, stream, inner);
        Ok(next_sequence)
    }

    /// Get the control from the admitted writer, then release it before dispatch.
    fn ensure_flusher(
        &self,
        shard: ShardId,
        stream: &Arc<Mutex<IndexLogInner>>,
        inner: std::sync::MutexGuard<'_, IndexLogInner>,
    ) {
        #[cfg(test)]
        if !FLUSHER_IN_TEST.with(std::cell::Cell::get) {
            return;
        }
        let control = Arc::clone(inner.flush.get_or_init(Arc::default));
        drop(inner);
        self.background_flush.request(shard, stream, &control);
    }
}

impl Drop for IndexLogInner {
    /// The last handle going away writes the tail. A crash loses it and replay rebuilds it; an
    /// orderly stop has no reason to.
    fn drop(&mut self) {
        if self.failed_append.is_some() || !self.queued.is_empty() || !self.stuck.is_empty() {
            let _ = flush_queued_exclusive(self);
        }
    }
}

fn frame_expiry_delta(record: IndexDeltaRecord<KeyState>) -> Result<PendingDelta, IndexLogError> {
    #[cfg(test)]
    if FAIL_EXPIRY_DELTA_PREPARE.with(|fault| fault.replace(false)) {
        return Err(IndexLogError::Encoding("injected expiry delta preparation error".into()));
    }
    let mut payload = Vec::new();
    encode_pending_delta(&record, &mut payload)?;
    let bytes = crate::log_framing::encode_record(&payload);
    let meta = FrameMeta {
        sequence: record.sequence,
        applied_wal_sequence: record.applied_wal_sequence,
        carries_content: delta_record_carries_content_of(&record),
        len: bytes.len() as u64,
        items: record.items.len() as u64,
    };
    Ok(PendingDelta::Framed { bytes, meta })
}

fn encode_pending_delta(record: &IndexDeltaRecord<KeyState>, payload: &mut Vec<u8>) -> Result<(), IndexLogError> {
    if index_log_protobuf_enabled() {
        encode_delta_protobuf_into(record, payload)
    } else {
        encode_index_payload_into(record, INDEX_LOG_SHAPE_DELTA, payload)
    }
}

/// One batch after encoding: the bytes to write, what each frame is, and what the scratch
/// buffers grew to.
struct EncodedBatch {
    bytes: Vec<u8>,
    frames: Vec<FrameMeta>,
    first_error: Option<IndexLogError>,
    payload: Vec<u8>,
    frame: Vec<u8>,
}

/// Encode and frame a batch taken out of a stream's queue. Touches no stream state, so it runs
/// with or without the stream lock.
fn encode_batch(
    shard_id: ShardId,
    records: Vec<PendingDelta>,
    pending: &mut PendingIndexRecords,
    mut payload: Vec<u8>,
    mut frame: Vec<u8>,
) -> EncodedBatch {
    let mut first_error: Option<IndexLogError> = None;
    let mut bytes: Vec<u8> = Vec::new();
    let mut frames: Vec<FrameMeta> = Vec::with_capacity(records.len());
    for queued in records {
        let record = match queued {
            PendingDelta::Deferred(queued) => queued.prepare(),
            PendingDelta::Framed { bytes: framed, meta } => {
                bytes.extend_from_slice(&framed);
                frames.push(meta);
                continue;
            }
        };
        let encoded = encode_pending_delta(&record, &mut payload);
        #[cfg(test)]
        let encoded = if FAIL_PENDING_INDEX_ENCODE.with(|fault| fault.get()) == Some(record.sequence) {
            FAIL_PENDING_INDEX_ENCODE.with(|fault| fault.set(None));
            Err(IndexLogError::Encoding("injected pending Index record encoding error".into()))
        } else {
            encoded
        };
        match encoded {
            Ok(()) => {
                crate::log_framing::encode_record_into(&payload, &mut frame);
                frames.push(FrameMeta {
                    sequence: record.sequence,
                    applied_wal_sequence: record.applied_wal_sequence,
                    carries_content: delta_record_carries_content_of(&record),
                    len: frame.len() as u64,
                    items: record.items.len() as u64,
                });
                bytes.extend_from_slice(&frame);
            }
            Err(err) => {
                // A record that cannot be encoded cannot be written by any retry. It is
                // reported and left out; the WAL holds the write it describes.
                tracing::error!(shard_id, sequence = record.sequence, error = %err, "an index log record could not be encoded and was dropped");
                pending.discard(1);
                first_error.get_or_insert(err);
            }
        }
    }
    if payload.capacity() > MAX_INDEX_ENCODE_SCRATCH_BYTES {
        payload = Vec::new();
    }
    if frame.capacity() > MAX_INDEX_ENCODE_SCRATCH_BYTES {
        frame = Vec::new();
    }
    EncodedBatch { bytes, frames, first_error, payload, frame }
}

/// Write an encoded batch under the stream lock, or keep it as a stuck batch if the write fails.
fn write_encoded_locked(
    inner: &mut IndexLogInner,
    shard_id: ShardId,
    encoded: EncodedBatch,
    pending: PendingIndexRecords,
) -> Result<(), IndexLogError> {
    let EncodedBatch { bytes, frames, mut first_error, payload, frame } = encoded;
    inner.encode_scratch = payload;
    inner.frame_scratch = frame;
    if frames.is_empty() {
        return first_error.map_or(Ok(()), Err);
    }
    if let Err(err) = write_frames_locked(inner, shard_id, &bytes, &frames) {
        inner.stuck.push(StuckBatch {
            shard_id,
            bytes,
            frames,
            _pending: pending,
        });
        first_error.get_or_insert(err);
    }
    first_error.map_or(Ok(()), Err)
}

/// Retry older frames before writing this stream's newly admitted records, with the stream lock
/// held throughout. For a stream nobody else can reach (its last handle is going away).
fn flush_queued_exclusive(inner: &mut IndexLogInner) -> Result<(), IndexLogError> {
    inner.repair_failed_append()?;
    while !inner.stuck.is_empty() {
        let batch = inner.stuck.remove(0);
        if let Err(err) = write_frames_locked(inner, batch.shard_id, &batch.bytes, &batch.frames) {
            inner.stuck.insert(0, batch);
            return Err(err);
        }
    }
    if inner.queued.is_empty() {
        return Ok(());
    }
    let records = std::mem::take(&mut inner.queued);
    let mut pending = inner.queued_pending.take();
    debug_assert_eq!(records.len(), pending.count);
    let shard_id = inner.shard_id;
    let payload = std::mem::take(&mut inner.encode_scratch);
    let frame = std::mem::take(&mut inner.frame_scratch);
    let encoded = encode_batch(shard_id, records, &mut pending, payload, frame);
    write_encoded_locked(inner, shard_id, encoded, pending)
}

/// Ends a flush in flight if its encoding unwinds, so nothing waits on it forever. The batch is
/// lost, as a record that cannot be encoded is: the WAL holds the writes it describes.
struct FlushFlag<'a> {
    stream: &'a Mutex<IndexLogInner>,
    armed: bool,
}

impl Drop for FlushFlag<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut inner = self.stream.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            inner.flushing = false;
            inner.flight.notify_all();
        }
    }
}

fn encode_under_the_lock_in_test() -> bool {
    #[cfg(test)]
    {
        ENCODE_UNDER_THE_LOCK.with(std::cell::Cell::get)
    }
    #[cfg(not(test))]
    {
        false
    }
}

/// Retry older frames before writing this stream's newly admitted records, and hand the stream
/// lock back.
///
/// ONE FLUSH IS IN FLIGHT PER STREAM, AND ITS ENCODING RUNS WITHOUT THE STREAM LOCK. The flusher
/// takes the queued records and marks the flush in flight under the lock, releases it for the
/// encode and framing (the CPU part of a batch), and relocks to write and publish. A writer
/// that only queues a record takes the lock, numbers and queues, and returns. Anything that needs
/// the log complete before it reads or writes waits here for a flush in flight and then flushes
/// what is queued itself, so a reader never sees neither the queue nor the file and a batch is
/// never written behind a newer one. The write itself still runs under the lock.
fn flush_queued<'a>(
    stream: &'a Mutex<IndexLogInner>,
    mut inner: std::sync::MutexGuard<'a, IndexLogInner>,
) -> (std::sync::MutexGuard<'a, IndexLogInner>, Result<(), IndexLogError>) {
    if inner.flushing {
        let flight = Arc::clone(&inner.flight);
        while inner.flushing {
            inner = flight.wait(inner).expect("index log lock poisoned");
        }
    }
    if let Err(err) = inner.repair_failed_append() {
        return (inner, Err(err));
    }
    while !inner.stuck.is_empty() {
        let batch = inner.stuck.remove(0);
        if let Err(err) = write_frames_locked(&mut inner, batch.shard_id, &batch.bytes, &batch.frames) {
            inner.stuck.insert(0, batch);
            return (inner, Err(err));
        }
    }
    if inner.queued.is_empty() {
        return (inner, Ok(()));
    }
    let records = std::mem::take(&mut inner.queued);
    let mut pending = inner.queued_pending.take();
    debug_assert_eq!(records.len(), pending.count);
    let shard_id = inner.shard_id;
    let payload = std::mem::take(&mut inner.encode_scratch);
    let frame = std::mem::take(&mut inner.frame_scratch);
    inner.flushing = true;
    let mut flag = FlushFlag { stream, armed: true };
    let held = if encode_under_the_lock_in_test() {
        Some(inner)
    } else {
        drop(inner);
        None
    };
    #[cfg(test)]
    if let Some((arrived, resume)) = BEFORE_PENDING_INDEX_ENCODE.with(|slot| slot.borrow_mut().take()) {
        let _ = arrived.send(());
        let _ = resume.recv_timeout(std::time::Duration::from_secs(10));
    }
    let encoded = encode_batch(shard_id, records, &mut pending, payload, frame);
    let mut inner = match held {
        Some(inner) => inner,
        None => stream.lock().expect("index log lock poisoned"),
    };
    flag.armed = false;
    let result = write_encoded_locked(&mut inner, shard_id, encoded, pending);
    inner.flushing = false;
    inner.flight.notify_all();
    (inner, result)
}

/// [`flush_queued`] for the callers that want the guard back only on success.
fn flush_queued_ok<'a>(
    stream: &'a Mutex<IndexLogInner>,
    inner: std::sync::MutexGuard<'a, IndexLogInner>,
) -> Result<std::sync::MutexGuard<'a, IndexLogInner>, IndexLogError> {
    let (inner, result) = flush_queued(stream, inner);
    result.map(|()| inner)
}

/// One write of a batch of framed records onto the end of a shard's active piece.
///
/// The piece is resolved and rolled ONCE for the batch, as it was once per record. A failed write
/// cuts the piece back to where it started before returning, so the retry writes the same bytes
/// over the same place and never leaves a torn record in front of a whole one.
fn write_frames_locked(
    inner: &mut IndexLogInner,
    shard_id: ShardId,
    bytes: &[u8],
    frames: &[FrameMeta],
) -> Result<(), IndexLogError> {
    #[cfg(test)]
    if FAIL_NEXT_FRAME_WRITE.with(|cell| cell.replace(false)) {
        return Err(IndexLogError::Io(std::io::Error::other(
            "injected: the batch write failed",
        )));
    }
    inner.ensure_root()?;
    let (mut active, active_len) = active_index_log(&inner.root, shard_id);
    let cached_span = active_span_at(inner, shard_id, &active, active_len);
    let sealed = inner.roll_active_piece(&active, active_len, cached_span)?;
    let rolled = sealed.is_some();
    if let Some(span) = sealed {
        // The seal is a piece the gate's ledger must hold, here as at the two single-record writers.
        inner.note_sealed_piece(shard_id, span, active_len);
    }
    if rolled {
        active = active_index_log(&inner.root, shard_id).0;
    }
    let base_len = if rolled { 0 } else { active_len };
    inner.write_active_frames(&active, base_len, bytes, false)?;
    let mut previous_len = base_len;
    for frame in frames {
        note_active_append(
            inner,
            shard_id,
            &active,
            previous_len,
            frame.len,
            frame.sequence,
            frame.applied_wal_sequence,
            frame.carries_content,
        );
        inner
            .appended_item_totals_by_shard
            .entry(shard_id)
            .or_default()
            .note(frame.len, frame.items);
        previous_len = previous_len.saturating_add(frame.len);
    }
    inner.counters.writes.fetch_add(1, AtomicOrdering::Relaxed);
    inner.counters.bytes_written.fetch_add(bytes.len() as u64, AtomicOrdering::Relaxed);
    #[cfg(test)]
    probe::APPENDS_COMPLETED.fetch_add(frames.len() as u64, std::sync::atomic::Ordering::SeqCst);
    Ok(())
}

impl Default for LocalIndexLogStore {
    fn default() -> Self {
        let scratch = crate::scratch::owned_scratch_dir("index-logs");
        Self::with_root(scratch.path().to_path_buf(), Some(scratch))
    }
}

#[cfg(test)]
thread_local! {
    /// Times THIS THREAD had `active_piece_len` ask the filesystem for the active piece's length
    /// because no maintained length was held. Per thread, like `TAIL_SCANS`.
    static ACTIVE_LEN_STATS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many times this thread has had to `stat` the active piece for its length.
#[cfg(test)]
pub(crate) fn active_len_stats_on_this_thread() -> u64 {
    ACTIVE_LEN_STATS.with(std::cell::Cell::get)
}

thread_local! {
    /// Times THIS THREAD asked `stats` or `stats_without_rescan` to read a piece back for its last
    /// sequence. Per thread, so a probe counts its own reads and not a neighbouring test's.
    static TAIL_SCANS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many times this thread has had a stats read decode the active index-log piece.
pub fn index_log_tail_scans() -> u64 {
    TAIL_SCANS.with(std::cell::Cell::get)
}

/// Bytes of the piece being written that lie under an earlier truncation mark, from the gate's
/// append-maintained record boundaries. 0 when those do not describe the piece.
fn truncated_active_bytes(inner: &IndexLogInner, shard_id: ShardId, path: &Path, mark: u64) -> u64 {
    if mark == 0 {
        return 0;
    }
    inner
        .active_gate_records_by_shard
        .get(&shard_id)
        .filter(|cached| cached.path == path)
        .map(|cached| {
            let count = cached.records.partition_point(|(sequence, _)| *sequence < mark);
            if count > 0 { cached.records[count - 1].1 } else { 0 }
        })
        .unwrap_or(0)
}

#[cfg(test)]
thread_local! {
    /// PLANT: every reader and the gate ignore the truncation mark, as if a truncation had moved
    /// nothing. `a_truncation_moves_a_mark_and_rewrites_nothing` must fail with it on.
    pub(crate) static TRUNCATION_MARK_IGNORED_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Take what lies under the truncation mark (`below`'s removable counts) off a gate's totals: it
/// is neither in the log nor removable any more. Both counts were taken over the same pieces and
/// `below`'s floor is at or under the summary's, so nothing here goes negative except by rounding
/// in a straddling piece, which saturates.
fn take_off_truncated(summary: &mut IndexLogGateSummary, below: &IndexLogGateSummary) {
    summary.records = summary.records.saturating_sub(below.removable_records);
    summary.bytes = summary.bytes.saturating_sub(below.removable_bytes);
    summary.removable_records = summary.removable_records.saturating_sub(below.removable_records);
    summary.removable_bytes = summary.removable_bytes.saturating_sub(below.removable_bytes);
}

fn last_sequence_at(root: &Path, shard_id: ShardId) -> Result<u64, IndexLogError> {
    // A sealed piece SAYS what its last sequence is, in its name. It was sealed after a complete
    // append, so the number is authoritative -- and reading the piece back to learn it would make
    // every sequence probe cost the log's whole history again, which is the cost the pieces exist
    // to remove.
    let mut last = 0_u64;
    for piece in index_log_segment_paths(root, shard_id) {
        if let Some(span) = sealed_index_log_span(&piece, shard_id) {
            last = last.max(span.end.saturating_sub(1));
        }
    }
    let path = index_log_path(root, shard_id);
    if !storage::exists(&path) {
        return Ok(last);
    }
    // Only the piece being written can have a torn tail: a sealed piece was made durable and
    // renamed after a whole record landed, and nothing appends to it afterwards. So this trims
    // the active piece, exactly as it trimmed the single file before there were pieces.
    let mut tally = IndexLogReadTally::start();
    let mut reader = BufReader::new(open_index_log_repair(&path, &mut tally)?);
    let mut good_offset = 0_u64;
    loop {
        // By FRAME, not by newline. This function truncates: it trims the file back to the
        // last whole record. A newline scan decides where records end by looking for a
        // delimiter, which a binary payload may legitimately contain -- so it would find an
        // end that is not one, call the remainder torn, and set_len durable records away.
        // `read_frame` takes the length the record declares, and still reads text-framed and
        // legacy unframed records, so what counts as "whole" no longer depends on the payload
        // encoding. Mirrors wal.rs::last_wal_sequence_at.
        match crate::log_framing::read_frame(&mut reader) {
            // A complete record. Whitespace-only filler advances the good offset without
            // being parsed, exactly as the newline scan did.
            Ok(Some((consumed, payload))) => {
                good_offset = good_offset.saturating_add(consumed as u64);
                if payload.iter().all(|byte| byte.is_ascii_whitespace()) {
                    continue;
                }
                // A COMPLETE record that fails to parse is committed corruption, not a torn
                // tail. Treating it as end-of-log would set_len the file down to the last
                // parseable record -- silently dropping durable index-log records after the
                // corrupt one AND rewinding the sequence counter (the next append reuses a
                // sequence that durable dump manifests already cite). Surface it as an error;
                // index-log replay returns DataLoss on a hole or digest mismatch, never trims.
                let record = decode_index_payload::<IndexRecordHead>(&payload)?;
                last = last.max(record.sequence);
            }
            // Nothing further, or fewer bytes than the record declares: a crash mid-append.
            // That tail is what `good_offset` trims below.
            Ok(None) => break,
            // A whole record whose digest does not match its payload: committed damage.
            Err(err) => return Err(IndexLogError::Corruption(err.0)),
        }
    }
    // Back out of the reader to truncate through the same handle: the bytes it read are
    // already charged, and taking a second descriptor to do this is what made the write-ahead
    // log's tail repair count one open where two happened.
    let file = reader.into_inner();
    if good_offset < file.metadata()?.len() {
        file.set_len(good_offset)?;
        crate::durability_metrics::record_barrier("engine_index_log_seq_probe");
        file.sync_all()?;
        sync_parent_dir(&path)?;
    }
    Ok(last)
}

/// TS_INDEX_LOG_SEGMENT_BYTES: roll the index log into a new piece once the one being written
/// passes this many bytes.
///
/// Zero never rolls, which is one file -- the shape every store written before this has, and the
/// shape this code still reads.
///
/// Rolling is what makes reclaim cost what it REMOVES. One file per shard has to be reclaimed by
/// reading it and rewriting every record it keeps, so a round that removes little copies almost
/// everything: 40,000 records took 357 ms in one unlimited round against 492 ms limited to 200 --
/// bounding the round made it DEARER, because the bound is on what it removes and the cost is on
/// what it retains. In pieces the removal is an unlink: a stat and a `remove_file`, whatever the
/// piece holds, and nothing is read or copied.
///
/// Shared roots default to 32 KiB to reduce MatrixObject metadata write amplification. The local default is 64 KiB. Index
/// GC fires at `DEFAULT_INDEX_GC_INDEX_LOG_BYTES_THRESHOLD`, 768 KiB, and only when at least 40%
/// of the records are removable -- so the log a round actually meets is about 768 KiB with a
/// removable prefix of about 300 KiB. A round can only unlink pieces that lie WHOLLY inside that
/// prefix, so the piece size is the granularity of reclaim:
///
/// | piece | pieces in 768 KiB | unlinked from a 40% prefix |
/// |---|---|---|
/// | 256 KiB (the write-ahead log's) | 3 | 1 -- a third of the log |
/// | 64 KiB | 12 | 4 -- 87% of what is removable |
/// | 8 KiB | 96 | 38 -- 99%, and 96 names per shard |
///
/// 64 KiB is where the granularity stops being the limit and the file count has not yet started
/// to be one. The write-ahead log's 256 KiB is larger because it is pinned to its preallocation
/// chunk, which this log does not have.
fn index_log_segment_bytes(root: &Path) -> u64 {
    if let Some(threshold) = INDEX_SEGMENT_BYTES_OVERRIDE.with(|value| value.get()) {
        return threshold;
    }
    static SEGMENT_BYTES: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    crate::env_flag::startup_value(&SEGMENT_BYTES, || {
        std::env::var("TS_INDEX_LOG_SEGMENT_BYTES")
            .ok()
            .and_then(|value| value.trim().parse().ok())
    })
    .unwrap_or_else(|| {
        if crate::served_storage::is_served(root) {
            32 * 1024
        } else {
            DEFAULT_INDEX_LOG_SEGMENT_BYTES
        }
    })
}

/// Rolling threshold when nothing sets one. See [`index_log_segment_bytes`].
pub const DEFAULT_INDEX_LOG_SEGMENT_BYTES: u64 = 64 * 1024;

/// The per-round entry budget the post-dump sweep applies: NONE, deliberately.
///
/// [`LocalIndexLogStore::gc_reflected_before_anchor`] takes no `max_entries_per_round` parameter
/// and has no budget test in its record loop. This is the value its report carries, so a reader
/// of an `IndexLogGcReport` off that path sees the absence stated rather than inferred -- and so
/// a third sweep cannot pick up a bare literal without meeting the reason for it.
///
/// WHAT `0` MEANS, READ FROM THE CONSUMER. The only code that consumes this quantity is
/// [`LocalIndexLogStore::gc_before_sequence_limited`], which guards it as
/// `max_entries_per_round > 0 && removed_this_round >= max_entries_per_round`, and the
/// `budget_exhausted` term, guarded the same way. `0` is therefore "no budget" and not "use the
/// default" -- `the_default_entry_budget_belongs_to_the_path_that_runs_when_asked` drives the
/// consumer at this value and asserts it removes everything it can.
///
/// WHY THIS PATH HAS NONE, AND WHY MATCHING THE OTHER PATH'S 256 WOULD BE A PESSIMISATION.
/// An entry budget is not a bound on the work of either sweep. When the budget is reached the
/// record is pushed onto `retained` and the loop CONTINUES, so the budget:
///
/// - does not bound what the round READS -- both loops read the piece being written to its end;
/// - does not bound how long the round holds `inner`, which is the lock `append_index_bytes` takes;
/// - bounds what the round REMOVES, and so makes the rewrite copy MORE, not less.
///
/// Measured in counts in `index_log_sweep_bound::an_entry_budget_copies_more_and_reads_exactly_as_much`:
/// the same log, budgeted at 256, reads the identical number of frames, removes fewer records
/// and copies strictly more bytes than the same round with no budget at all. The note on
/// `gc_before_sequence_limited`'s parameter records the same inversion in milliseconds at 40,000
/// records, from the shape that preceded piece unlinking.
///
/// WHAT DOES BOUND THIS SWEEP is [`DEFAULT_INDEX_LOG_SEGMENT_BYTES`]. Sealed pieces below the
/// floor are unlinked by NAME without being opened, so the walk and the rewrite see only the
/// piece being written -- at most the rolling threshold, whatever the store holds. That is a
/// bound on what a round READS, which is the kind this engine has very few of.
///
/// AND THE CADENCES ARE THE OTHER WAY ROUND FROM THE BOUNDS. This unbudgeted sweep is the one
/// the embedded proxy's background thread drives once a second
/// (`MATRIXARK_RUST_PROXY_LOG_RECLAIM_INTERVAL_MS`); the budgeted one is reached from
/// `run_storage_manager_cycle`, which in that proxy is a request op that runs when asked.
/// Counted at both entry points in
/// `index_log_sweep_bound::each_production_driver_reaches_exactly_one_of_the_two_sweeps`.
pub(crate) const POST_DUMP_SWEEP_ENTRY_BUDGET: usize = 0;

thread_local! {
    /// Per-thread override of the rolling threshold.
    ///
    /// Per thread, not per process: appending happens on the calling thread, and a test that set
    /// a process-wide threshold would make every other test running beside it roll too.
    static INDEX_SEGMENT_BYTES_OVERRIDE: std::cell::Cell<Option<u64>> =
        const { std::cell::Cell::new(None) };
}

/// Set the rolling threshold for THIS THREAD. The environment variable is the supported way to
/// set it; this exists so a test can roll without disturbing anything running beside it.
pub fn set_index_log_segment_bytes_for_test(threshold: Option<u64>) {
    INDEX_SEGMENT_BYTES_OVERRIDE.with(|value| value.set(threshold));
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IndexReadMode {
    Locked,
    CapturedPrefix,
    MetadataSnapshot,
    CheckpointCapture,
}

/// Only the checkpoint that consumed this capture may use it after durable publication.
/// The sequence is not a load cursor and is never sufficient on its own to reclaim a piece.
#[derive(Debug)]
pub(crate) struct CapturedRelocations {
    store: usize,
    shard_id: ShardId,
    through_sequence: u64,
    pieces: Vec<CapturedRelocationPiece>,
}

impl CapturedRelocations {
    pub(crate) fn through_sequence(&self) -> u64 {
        self.through_sequence
    }

    fn reflects_piece(&self, path: &Path, span: IndexSegmentSpan, wal_anchor: u64) -> bool {
        self.pieces.binary_search_by_key(&span.start, |piece| piece.span.start)
            .ok().and_then(|index| self.pieces.get(index)).is_some_and(|piece| {
            piece.path == path && piece.span == span
                && span.end <= self.through_sequence.saturating_add(1)
                && !piece.reflection.unanchored_content
                && piece.reflection.max_wal <= wal_anchor
                && storage::metadata(&path).ok()
                    .and_then(|metadata| CapturedPieceIdentity::of(&metadata).ok())
                    .is_some_and(|identity| identity == piece.identity)
        })
    }
}

#[derive(Debug)]
struct CapturedRelocationPiece {
    path: PathBuf,
    span: IndexSegmentSpan,
    identity: CapturedPieceIdentity,
    reflection: PieceReflection,
}

#[derive(Debug, Default)]
struct PieceReflection {
    max_wal: u64,
    unanchored_content: bool,
}

impl PieceReflection {
    fn observe(&mut self, record: &IndexDeltaRecord) {
        match record.applied_wal_sequence {
            Some(anchor) => self.max_wal = self.max_wal.max(anchor),
            None => {
                self.unanchored_content |= delta_record_carries_content_of(record)
                    && !is_relocation_record(record);
            }
        }
    }
}

fn is_relocation_record(record: &IndexDeltaRecord) -> bool {
    !record.relocated_from.is_empty()
        && record.applied_wal_sequence.is_none()
        && record.relocated_from.len() == record.items.len()
        && record.relocated_from.len() == record.relocated_elements.len()
        && record.key_states.is_empty()
        && record.meta.is_none()
        && record.upsert.legacy_upsert() == Some(true)
}

#[derive(Debug)]
struct ActiveIndexSegment {
    path: PathBuf,
    len: u64,
    span: IndexSegmentSpan,
}

// At most 64 KiB of sequence/frame-end metadata per active shard log. Larger or
// irregular pieces keep the scanning path rather than growing an unbounded side index.
const MAX_ACTIVE_GATE_RECORDS: usize = 4096;

#[cfg(test)]
thread_local! {
    static GATE_CAPTURED: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
#[path = "index_log/detached_gate_tests.rs"]
mod detached_gate_tests;

#[derive(Debug)]
struct ActiveIndexGateRecords {
    path: PathBuf,
    len: u64,
    records: Vec<(u64, u64)>,
}

/// The on-disk length of the piece being written, or `None` when there is no such file.
///
/// A MAINTAINED VALUE, NOT A `stat` PER ASK. The gate and the log-length readers ran on every
/// maintenance round and each paid a `stat` for a number this stream already knows: every byte of
/// the active piece is written by `write_active_frames`, which records the new length in
/// `note_active_append`, and every replacement of the piece (roll, collection rewrite) goes
/// through `invalidate_active_piece`, which forgets it. The append rollback truncates back to the
/// length recorded before the failed write, so it leaves the recorded length right. One `stat`
/// establishes the length after the stream opens or the piece is replaced, and every append
/// re-establishes it from the length the append itself read.
///
/// Tests check the maintained length against the file on every ask, so a writer that bypasses
/// the stream shows up as a failure there instead of a wrong gate here.
fn active_piece_len(inner: &mut IndexLogInner, shard_id: ShardId, path: &Path) -> Option<u64> {
    if let Some((held, len)) = inner.active_len_by_shard.get(&shard_id) {
        if held.as_path() == path {
            #[cfg(test)]
            {
                let on_disk = storage::metadata(&path).map(|metadata| metadata.len()).ok();
                assert_eq!(
                    on_disk,
                    Some(*len),
                    "the maintained active-piece length disagrees with the file at {}",
                    path.display()
                );
            }
            return Some(*len);
        }
    }
    #[cfg(test)]
    ACTIVE_LEN_STATS.with(|cell| cell.set(cell.get().saturating_add(1)));
    let len = storage::metadata(&path).ok()?.len();
    // KEPT ONLY ONCE THE TAIL IS VERIFIED. Until `last_sequence_at` has run for this shard the
    // piece may end in a torn frame that the probe will trim, and a length taken before the trim
    // would outlive it. After the probe a torn tail can only come from an append whose rollback
    // also failed, and that sets `failed_append`, which every reader checks first.
    if inner.last_sequence_by_shard.contains_key(&shard_id) {
        inner.active_len_by_shard.insert(shard_id, (path.to_path_buf(), len));
    }
    Some(len)
}

fn note_active_gate_append(
    inner: &mut IndexLogInner,
    shard_id: ShardId,
    path: &Path,
    previous_len: u64,
    written_len: u64,
    sequence: u64,
) {
    let len = previous_len.saturating_add(written_len);
    if previous_len == 0 {
        inner.active_gate_records_by_shard.insert(shard_id, ActiveIndexGateRecords {
            path: path.to_path_buf(),
            len,
            records: vec![(sequence, len)],
        });
    } else if let Some(cached) = inner.active_gate_records_by_shard.get_mut(&shard_id) {
        if cached.path == path && cached.len == previous_len
            && cached.records.len() < MAX_ACTIVE_GATE_RECORDS
            && cached.records.last().is_some_and(|(last, _)| *last < sequence)
        {
            cached.records.push((sequence, len));
            cached.len = len;
        } else {
            inner.active_gate_records_by_shard.remove(&shard_id);
        }
    }
}

fn active_span_at(
    inner: &IndexLogInner,
    shard_id: ShardId,
    path: &Path,
    len: u64,
) -> Option<IndexSegmentSpan> {
    inner
        .active_span_by_shard
        .get(&shard_id)
        .filter(|cached| cached.path == path && cached.len == len)
        .map(|cached| cached.span)
}

fn repair_index_gc_active_tail(
    inner: &IndexLogInner,
    shard_id: ShardId,
    path: &Path,
) -> Result<(), IndexLogError> {
    // Completed appends and fully decoded gate scans already establish the tail.
    // Unknown or changed pieces still need repair; collection always validates payloads.
    let complete_tail = storage::metadata(&path).ok().is_some_and(|metadata| {
        active_span_at(inner, shard_id, path, metadata.len()).is_some()
            || inner
                .active_gate_records_by_shard
                .get(&shard_id)
                .is_some_and(|cached| cached.path == path && cached.len == metadata.len())
    });
    if !complete_tail {
        let _ = last_sequence_at(&inner.root, shard_id)?;
    }
    Ok(())
}

fn note_active_append(
    inner: &mut IndexLogInner,
    shard_id: ShardId,
    path: &Path,
    previous_len: u64,
    written_len: u64,
    sequence: u64,
    applied_wal_sequence: Option<u64>,
    carries_content: bool,
) {
    inner.active_written_tip = Some((path.to_path_buf(), previous_len.saturating_add(written_len), sequence));
    note_active_gate_append(inner, shard_id, path, previous_len, written_len, sequence);
    inner
        .active_len_by_shard
        .insert(shard_id, (path.to_path_buf(), previous_len.saturating_add(written_len)));
    let anchor = if applied_wal_sequence.is_none() && carries_content {
        INDEX_SEGMENT_UNREFLECTED
    } else {
        applied_wal_sequence.unwrap_or(0)
    };
    if previous_len == 0 {
        inner.active_span_by_shard.insert(
            shard_id,
            ActiveIndexSegment {
                path: path.to_path_buf(),
                len: written_len,
                span: IndexSegmentSpan {
                    start: sequence,
                    end: sequence.saturating_add(1),
                    max_applied_wal: anchor,
                },
            },
        );
    } else if let Some(cached) = inner.active_span_by_shard.get_mut(&shard_id) {
        if cached.path != path || cached.len != previous_len {
            inner.active_span_by_shard.remove(&shard_id);
            return;
        }
        cached.len = previous_len.saturating_add(written_len);
        cached.span.end = cached.span.end.max(sequence.saturating_add(1));
        cached.span.max_applied_wal = cached.span.max_applied_wal.max(anchor);
    }
}

/// Add one sealed piece's share to a gate summary: the records its name says it holds, how many of
/// them sit below the floor, and the bytes those occupy (the piece's length scaled by the removable
/// share, exact for a piece wholly below or wholly above the floor).
fn add_sealed_piece(
    summary: &mut IndexLogGateSummary,
    span: IndexSegmentSpan,
    bytes: u64,
    retain_from_sequence: u64,
) {
    summary.pieces_named += 1;
    let held = span.end.saturating_sub(span.start);
    let removable = span.end.min(retain_from_sequence).saturating_sub(span.start);
    summary.records = summary.records.saturating_add(held as usize);
    summary.removable_records = summary.removable_records.saturating_add(removable as usize);
    if held > 0 {
        let share = (bytes as u128).saturating_mul(removable as u128) / held as u128;
        summary.removable_bytes = summary
            .removable_bytes
            .saturating_add(u64::try_from(share).unwrap_or(u64::MAX));
    }
}

/// Every file that makes up a shard's index log, oldest first, with the one being written last.
///
/// A log that has never rolled is one file, and this returns just that -- the same path the rest
/// of the code has always used, which is what makes a store written before pieces still load.
/// Whether a base at `base_anchor` already reflects every record in this sealed piece.
///
/// The same comparison the reflected sweep makes before it UNLINKS a piece, minus
/// that sweep's position bound, which is about where reclaim may cut the log rather than about
/// what a base holds. A base at anchor 0 is no base at all -- an absent or empty dump -- and
/// reflects nothing, which is why the whole predicate is off there rather than comparing
/// against 0.
fn piece_is_reflected_by(span: IndexSegmentSpan, base_anchor: u64) -> bool {
    base_anchor > 0
        && span.max_applied_wal != INDEX_SEGMENT_UNREFLECTED
        && span.max_applied_wal <= base_anchor
}

/// Does a base snapshot anchored at `base_anchor` PROVABLY already hold this delta record?
///
/// The load-path fold's own test. It lives here, beside [`piece_is_reflected_by`] and the record
/// walk in [`LocalIndexLogStore::gc_reflected_before_anchor`], because the three ask ONE
/// question of three different views of the same record -- a whole piece from its name, a raw
/// payload, a decoded record -- and a fourth copy is how the first three came apart.
///
/// A MISSING ANCHOR IS NOT ANCHOR 0. `applied_wal_sequence.unwrap_or(0)` made one, and 0 is at
/// or below every anchor, so an anchor-less record compared as older than everything, was
/// classified reflected, and was dropped. #1832 took that reading out of the record walk and
/// #1842 out of the piece name; the fold was the third site and kept it longest -- long enough
/// that #1842's fix, which holds such a piece OPEN so the fold can see the record, delivered it
/// to a fold that skipped it.
///
/// So an anchor-less record is reflected by nothing UNLESS it carries nothing the fold would
/// apply. The content-less shapes -- the legacy whole-index line, and the checkpoint that
/// records no key -- stay reflected, which is what the post-dump sweep exists to reclaim.
///
/// THE FOLD NEVER MEETS A CONTENT-LESS RECORD, AND THE BRANCH IS STILL LOAD-BEARING.
/// [`LocalIndexLogStore::for_each_delta_record_above_anchor`] drops such a record before any
/// caller sees it ("only keep records that carry a delta payload OR a WAL anchor"), so via the
/// fold that arm is unreachable -- a FOURTH spelling of this same question, and one that agrees
/// with this one. The arm answers for the OTHER two callers, which read raw payloads off the
/// disk and do meet the legacy line. Writing it as anything else would make the walk, the sweep
/// and the piece name disagree again, which is how this started.
///
/// WHICH WAY A WRONG ANSWER FAILS. Answering `true` about a record the fold would have applied
/// is SILENT DATA LOSS: the removal or eviction it describes lives only in the delta, so it is
/// recovered from neither the delta nor the write-ahead log, and the load reports success.
/// Answering `false` about a record the base already holds costs a re-apply of something
/// already applied. Only one of those is observable, so the tests attack that one.
pub(crate) fn delta_record_is_reflected_by(record: &IndexDeltaRecord, base_anchor: u64) -> bool {
    // A base that anchors nowhere reflects nothing, whatever the record says -- the same first
    // clause `piece_is_reflected_by` opens with.
    let reflected = base_anchor > 0
        && match record.applied_wal_sequence {
            Some(anchor) => anchor <= base_anchor,
            None => !delta_record_carries_content_of(record),
        };
    #[cfg(test)]
    probe::note_fold_decision(record, base_anchor, reflected);
    reflected
}

/// What the piece being written holds, by walking it.
///
/// Used when no cached span is available, normally after restart or an active-file rewrite.
/// The steady append path supplies its span without reopening and decoding the piece.
///
/// `None` when the piece holds no record at all, which is nothing to seal.
fn index_log_segment_span_of(path: &Path) -> Result<Option<IndexSegmentSpan>, IndexLogError> {
    let mut tally = IndexLogReadTally::start();
    let mut reader = BufReader::new(open_index_log_read(path, &mut tally)?);
    let mut first = None;
    let mut last = 0_u64;
    let mut max_applied_wal = 0_u64;
    // A MISSING anchor is not anchor 0. `unwrap_or(0)` made one, and 0 loses every max it takes
    // part in, so an anchor-less record was invisible in the name: a piece of nothing but
    // anchor-less deltas named 0 -- at or below every anchor -- and a single anchored record
    // beside them hid them behind ITS anchor. Either way the post-dump sweep unlinked the piece
    // whole, WITHOUT READING IT, which is past the point where #1832's record walk can save it.
    //
    // The question asked here is the walk's own predicate (`delta_record_carries_content`), of
    // the same record, so the seal and the walk cannot drift about which records matter. It is
    // asked only of an anchor-less record, and only at a ROLL -- which already reads every frame
    // in the piece -- so it costs a second decode of the rare record, once per thousands of
    // appends. Deciding the same question by reading the piece at SWEEP time instead was measured
    // at 95.261 ms against 0.014 ms for the name, over 14 pieces holding 917,718 bytes.
    let mut unreflected = false;
    while let Some((_, payload)) = crate::log_framing::read_frame(&mut reader)? {
        if payload.iter().all(|byte| byte.is_ascii_whitespace()) {
            continue;
        }
        let head: IndexRecordHead = decode_index_payload(&payload)?;
        first.get_or_insert(head.sequence);
        last = last.max(head.sequence);
        match head.applied_wal_sequence {
            Some(anchor) => max_applied_wal = max_applied_wal.max(anchor),
            // A whole-index line carries no anchor either, and carries nothing the fold applies.
            // It answers false here, so the legacy shape this sweep exists to reclaim keeps
            // naming its real anchor and keeps being droppable.
            None => unreflected = unreflected || delta_record_carries_content(&payload)?,
        }
    }
    Ok(first.map(|start| IndexSegmentSpan {
        start,
        end: last.saturating_add(1),
        max_applied_wal: if unreflected {
            INDEX_SEGMENT_UNREFLECTED
        } else {
            max_applied_wal
        },
    }))
}

/// Seal the piece being written and start a fresh one, if it has grown past the threshold.
///
/// Called with the append lock held, before the append opens the file -- so no handle is left
/// pointing at a piece across the rename, and the record about to be written lands in the new
/// piece rather than growing the one just sealed.
fn roll_index_log_segment_if_due(root: &Path, shard_id: ShardId) -> Result<bool, IndexLogError> {
    let (path, length) = active_index_log(root, shard_id);
    roll_index_log_segment_at(root, shard_id, &path, length, None).map(|sealed| sealed.is_some())
}

/// The roll, given a piece the caller has ALREADY resolved and measured.
///
/// The append resolves the piece anyway -- it is about to open it -- so handing the answer in
/// removes the probe this function used to make for itself. Neither the name nor the length is
/// remembered across appends: each append resolves once, under the lock, and uses that answer
/// for both the roll decision and the open. The span is cached only while the measured length
/// and path still match.
fn roll_index_log_segment_at(
    root: &Path,
    shard_id: ShardId,
    path: &Path,
    length: u64,
    cached_span: Option<IndexSegmentSpan>,
) -> Result<Option<IndexSegmentSpan>, IndexLogError> {
    let threshold = index_log_segment_bytes(root);
    if threshold == 0 {
        return Ok(None);
    }
    if length < threshold {
        return Ok(None);
    }
    let span = match cached_span {
        Some(span) => Some(span),
        None => index_log_segment_span_of(path)?,
    };
    let Some(span) = span else {
        return Ok(None);
    };

    seal_index_log_segment_at(root, shard_id, path, span)?;
    Ok(Some(span))
}

fn seal_index_log_segment_at(
    root: &Path, shard_id: ShardId, path: &Path, span: IndexSegmentSpan,
) -> Result<(), IndexLogError> {

    // Make the piece durable BEFORE sealing it. Index-log appends defer their fsync under the
    // single-barrier default, so the piece can hold bytes no barrier has covered -- and the next
    // barrier opens the piece being written, which after this rename is a different file. Sealing
    // first would leave those bytes with no barrier that ever covers them, on a write that has
    // already been acked.
    {
        let file = storage::open_write(path)?;
        crate::durability_metrics::record_barrier("engine_index_log_seal");
        file.sync_all()?;
    }

    // Seal by rename: atomic, so the piece is either being written or sealed, never neither. The
    // next append finds no file under the active name and creates an empty one.
    let sealed = sealed_index_log_path(root, shard_id, span);
    storage::rename(path, &sealed)?;
    sync_parent_dir(&sealed)?;
    Ok(())
}

struct IndexGcSealedPiece {
    path: PathBuf,
    span: IndexSegmentSpan,
    bytes: Option<u64>,
    regular: bool,
}

struct IndexGcInventory {
    active: PathBuf,
    active_bytes: Option<u64>,
    sealed: Vec<IndexGcSealedPiece>,
    sealed_bytes: u64,
}

#[derive(Debug, Default)]
struct IndexGcRemovedPrefix {
    segments: usize,
    bytes: u64,
    /// A sequence-span upper bound. Interior holes can survive an earlier rewrite.
    records: usize,
    directory_synced: bool,
}

impl IndexGcInventory {
    fn capture(root: &Path, shard_id: ShardId) -> Self {
        let mut paths = index_log_segment_paths(root, shard_id);
        let active = paths.pop().expect("the inventory always includes the active path");
        let active_bytes = storage::metadata(&active).ok().map(|metadata| metadata.len());
        let mut sealed_bytes = 0u64;
        let sealed = paths.into_iter().filter_map(|path| {
            let span = sealed_index_log_span(&path, shard_id)?;
            let metadata = storage::metadata(&path).ok();
            let bytes = metadata.as_ref().map(|metadata| metadata.len());
            let regular = metadata.is_some_and(|metadata| metadata.is_file());
            sealed_bytes = sealed_bytes.saturating_add(bytes.unwrap_or(0));
            Some(IndexGcSealedPiece { path, span, bytes, regular })
        }).collect();
        Self { active, active_bytes, sealed, sealed_bytes }
    }

    fn bytes_before(&self) -> Option<u64> {
        if self.active_bytes.is_none() && !self.sealed.iter().any(|piece| piece.bytes.is_some()) {
            return None;
        }
        Some(self.sealed_bytes.saturating_add(self.active_bytes.unwrap_or(0)))
    }

    fn bytes_after(&self, dropped_bytes: u64) -> u64 {
        let active = storage::metadata(&self.active).ok().map_or(0, |metadata| metadata.len());
        self.sealed_bytes.saturating_sub(dropped_bytes).saturating_add(active)
    }

    fn unlink_prefix(
        &self,
        mut covered: impl FnMut(&Path, IndexSegmentSpan) -> bool,
        mut unlink: impl FnMut(&Path) -> std::io::Result<()>,
        sync_parent: impl FnOnce(&Path) -> std::io::Result<bool>,
    ) -> Result<IndexGcRemovedPrefix, IndexLogError> {
        let mut removed = IndexGcRemovedPrefix { directory_synced: true, ..Default::default() };
        for piece in &self.sealed {
            if !covered(&piece.path, piece.span) {
                break;
            }
            if let Err(error) = unlink(&piece.path) {
                // Preserve the first unlink error, and complete the earlier changes.
                if removed.segments > 0 {
                    if let Err(sync_error) = sync_parent(&self.active) {
                        tracing::warn!(%sync_error, "index prefix sync after unlink failure");
                    }
                }
                return Err(error.into());
            }
            removed.bytes = removed.bytes.saturating_add(piece.bytes.unwrap_or(0));
            removed.records = removed.records
                .saturating_add(piece.span.end.saturating_sub(piece.span.start) as usize);
            removed.segments += 1;
        }
        if removed.segments > 0 {
            removed.directory_synced = sync_parent(&self.active)?;
        }
        Ok(removed)
    }
}

#[cfg(test)]
thread_local! {
    static BEFORE_INDEX_GC_PREFIX_SYNC: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

fn sync_index_gc_parent(path: &Path) -> std::io::Result<bool> {
    #[cfg(test)]
    {
        let hook = BEFORE_INDEX_GC_PREFIX_SYNC.with(|slot| slot.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }
    sync_parent_dir_observed(path)
}

/// Whether this payload holds anything [`LocalIndexLogStore::for_each_delta_record`] would fold.
///
/// The same three content fields that walk decides on, read from the same decode, so the sweep
/// and the load-time fold cannot disagree about which records are worth keeping. `applied_wal_
/// sequence` is deliberately NOT one of the terms here: the only caller asks this question of a
/// record that has none, so testing it would be a clause that can never fire.
///
/// A payload that SAYS it is a whole-index record or an anchor is answered without decoding it --
/// no load path reads either as a delta, which is the whole reason the sweep may remove it.
fn delta_record_carries_content(payload: &[u8]) -> Result<bool, IndexLogError> {
    if payload_says_it_is_not_a_delta(payload) {
        return Ok(false);
    }
    // A legacy whole-index line carries no container to say so, and decodes here into an
    // IndexDeltaRecord with every delta field empty -- which is the same answer, reached by
    // reading it rather than by trusting a byte that is not there.
    let record: IndexDeltaRecord = decode_index_payload(payload)?;
    Ok(delta_record_carries_content_of(&record))
}

/// The same question asked of a record that is ALREADY DECODED, which is how the load-path fold
/// meets it. Split out of [`delta_record_carries_content`] rather than written twice: the sweep
/// reads raw payloads and the fold reads records, and "what the fold would apply" has to mean
/// the same thing to both or the two drift about which records matter.
pub(crate) fn delta_record_carries_content_of<K>(record: &IndexDeltaRecord<K>) -> bool {
    !record.items.is_empty()
        || record.meta.is_some()
        || !record.key_states.is_empty()
        || record.upsert.replacement_keys().is_some()
}

#[cfg(test)]
#[path = "index_log_scale.rs"]
mod index_log_scale;

#[cfg(test)]
#[path = "index_log_dumped_frontier_tests.rs"]
mod index_log_dumped_frontier_tests;

#[cfg(test)]
#[path = "index_log_sweep_bound.rs"]
mod index_log_sweep_bound;

#[cfg(test)]
#[path = "index_log_read_bytes.rs"]
mod index_log_read_bytes;

#[cfg(test)]
#[path = "index_log_gate_records_tests.rs"]
mod gate_records_tests;

#[cfg(test)]
#[path = "index_log_group_write_tests.rs"]
mod index_log_group_write_tests;

#[cfg(test)]
#[path = "index_log_served_from_matrixobject_tests.rs"]
mod served_from_matrixobject_tests;

#[cfg(test)]
mod tests {
    #[allow(unused_imports)]
    use std::fs::{self, OpenOptions};
    /// Bytes that LOOK like a served index to the anchor appender, which only digests and measures
    /// them. `tag` makes two records differ so a log of them is not a log of one record repeated.
    fn fixture_index(tag: impl std::fmt::Display) -> Vec<u8> {
        format!("TSIDX\x01\x02{tag}").into_bytes()
    }

    /// A BUCKET DUMP RECORD AT EXACTLY THE BASE'S ANCHOR IS COVERED; ONE ABOVE IT IS KEPT.
    ///
    /// `first_bucket_dump_above` is the collector's clamp: it keeps a noted bucket dump record only
    /// when its dumped WAL sequence is STRICTLY above the base's anchor. The anchor is inclusive --
    /// the image holds every write up to it and none after -- so a record at the anchor is the
    /// base's own state and is forgotten, and the first record past it is recovery state.
    ///
    /// Mutation that must fail this: `>` to `>=` in `first_bucket_dump_above`. The anchor-100 case
    /// then returns Some(11) rather than Some(12).
    #[test]
    fn a_bucket_dump_record_at_exactly_the_base_anchor_is_covered_and_one_above_is_kept() {
        // (index-log sequence, dumped WAL sequence)
        const NOTED: [(u64, u64); 3] = [(10, 99), (11, 100), (12, 101)];
        // (base anchor, the oldest record the collector must keep)
        let cases = [
            (98, Some(10)),  // all three are above a base this old
            (99, Some(11)),  // the record AT the anchor, (10, 99), is covered
            (100, Some(12)), // the record AT the anchor, (11, 100), is covered; only 101 is above
            (101, None),     // every record is at or below the anchor
        ];
        for (anchor, expected) in cases {
            // A fresh store per case: the call forgets what is covered, so cases must not share one.
            let dir = tempfile::tempdir().unwrap();
            let store = LocalIndexLogStore::new(dir.path());
            store.note_bucket_dumps_above_base(7, NOTED.to_vec());
            assert!(store.has_bucket_dumps_noted(7), "vacuous: nothing was noted");
            assert_eq!(
                store.first_bucket_dump_above(7, anchor),
                expected,
                "base anchor {anchor}: a record exactly at the anchor must count as covered and one \
                 above it as recovery state"
            );
        }
    }

    /// The splicing appender and the parsing one must produce the SAME record bytes.
    ///
    /// The engine's index-log appends were routed to the splicing path to stop re-parsing and
    /// re-encoding a multi-megabyte index on every append. That is only safe while the two
    /// produce identical bytes, which holds because `IndexLogRecord` declares its fields in
    /// exactly the order the splice writes them. This test fails if either side drifts.
    /// An anchor is constant-size and the whole-index record it replaced embedded the index. This
    /// pins that difference against a whole-index record built here, since nothing writes one now.
    #[test]
    fn the_anchor_appender_writes_far_less_than_the_embedding_one() {
        let anchor_dir = tempfile::tempdir().unwrap();
        let anchoring = LocalIndexLogStore::new(anchor_dir.path());
        // An index big enough that copying it is obviously different from naming it.
        let mut index = br#"{"index_format_version":3,"strings":{"#.to_vec();
        for i in 0..500 {
            if i > 0 {
                index.push(b',');
            }
            index.extend_from_slice(format!("\"k{i:04}\":{{\"page_slab_id\":{i}}}").as_bytes());
        }
        index.extend_from_slice(b"}}");

        let mut served_index = fixture_index("large");
        served_index.resize(index.len(), 0);
        anchoring.append_index_bytes(11, &served_index).unwrap();
        // The whole-index record, built here: nothing in the store writes one any more, but the
        // comparison this test pins is the size of an anchor against the size of the record it
        // replaced.
        let whole_index_record = IndexLogRecord {
            shard_id: 11,
            sequence: 1,
            index: serde_json::from_slice(&index).unwrap(),
        };
        let embed_bytes = crate::log_framing::encode_record(
            &encode_index_payload(&whole_index_record, INDEX_LOG_SHAPE_WHOLE).unwrap(),
        );

        let anchor_bytes = std::fs::read(index_log_path(anchor_dir.path(), 11)).unwrap();
        assert!(
            anchor_bytes.len() < 250,
            "the anchor record should be constant-size (got {})",
            anchor_bytes.len()
        );
        // That the embedding appender carries the index was asserted by BYTE COUNT, which
        // was an assumption about the encoding rather than about the record: the container
        // spells a 500-key index in fewer bytes than its JSON does, so the comparison broke
        // while the property it meant to check still held. Decode the record and look.
        let embed_payload = crate::log_framing::next_frame(&embed_bytes)
            .unwrap()
            .expect("the embedding record is one whole frame")
            .1;
        let embedded: IndexLogRecord = decode_index_payload(embed_payload).unwrap();
        assert_eq!(
            embedded
                .index
                .get("strings")
                .and_then(|strings| strings.as_object())
                .map(|strings| strings.len()),
            Some(500),
            "the embedding appender still carries the whole index"
        );
        assert!(
            embed_bytes.len() > anchor_bytes.len() * 20,
            "anchoring must be dramatically smaller than embedding ({} vs {})",
            anchor_bytes.len(),
            embed_bytes.len()
        );
    }

    use super::*;

    /// The gate's answer for a ledger as the per-piece loop computes it: the meaning the running
    /// totals have to keep.
    fn sealed_summary_by_loop(ledger: &SealedLedger, floor: u64) -> IndexLogGateSummary {
        let mut summary = IndexLogGateSummary::default();
        for fact in ledger.iter() {
            summary.pieces += 1;
            summary.bytes = summary.bytes.saturating_add(fact.bytes);
            if let Some(span) = fact.span {
                add_sealed_piece(&mut summary, span, fact.bytes, floor);
            }
        }
        summary
    }

    fn sealed_fact(start: u64, end: u64, bytes: u64) -> SealedPieceFact {
        SealedPieceFact {
            path: PathBuf::from(format!("piece-{start}-{end}")),
            span: Some(IndexSegmentSpan { start, end, max_applied_wal: 0 }),
            bytes,
        }
    }

    /// The running totals give the per-piece loop's answer after every seal and every unlink, at
    /// every floor that can matter: below the log, on each piece's boundaries, inside each piece,
    /// and above the log. The sequence of changes is fixed (a linear congruential stream, not a
    /// seeded hash), and it includes the shapes that send the gate back to the loop -- a name
    /// that does not parse and a piece out of order -- so both paths are held to the same answer,
    /// and the test proves it took each of them.
    #[test]
    fn the_sealed_ledger_totals_give_the_per_piece_answer_through_every_seal_and_unlink() {
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut next = move || {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            state >> 33
        };
        let mut ledger = SealedLedger::default();
        let mut sequence = 1_u64;
        let (mut regular_checks, mut irregular_checks) = (0_usize, 0_usize);
        // Cycles of 200 changes: 150 that mostly seal, then 50 that unlink until the ledger is
        // empty again. Odd cycles plant one irregular piece mid-growth -- alternately a name that
        // does not parse and a piece behind its predecessor -- which the unlinks later clear, so
        // the ledger goes regular -> irregular -> regular through pops alone.
        for step in 0..2_000_u64 {
            let (cycle, phase) = (step / 200, step % 200);
            if phase == 75 && cycle % 2 == 1 {
                if cycle % 4 == 1 {
                    ledger.push_back(SealedPieceFact {
                        path: PathBuf::from(format!("unparsed-{step}")),
                        span: None,
                        bytes: next() % 4_096,
                    });
                } else {
                    let start = sequence.saturating_sub(30);
                    ledger.push_back(sealed_fact(start, start + 3, 512));
                }
            } else if phase < 150 && next() % 5 != 0 {
                // A sealed piece: usually contiguous, sometimes after a gap the sweep left.
                let start = sequence + if next() % 4 == 0 { next() % 5 } else { 0 };
                let end = start + 1 + next() % 40;
                ledger.push_back(sealed_fact(start, end, 64 + next() % 65_536));
                sequence = end;
            } else if next() % 2 == 0 {
                ledger.drain_front(1 + (next() % 4) as usize);
            } else {
                ledger.pop_front().map_or((), drop);
            }
            // Floors below, inside, on the edges of, and above a sample of the pieces.
            let mut floors = vec![0, 1, sequence, sequence + 1, u64::MAX];
            let stride = (ledger.len() / 8).max(1);
            for fact in ledger.iter().step_by(stride) {
                if let Some(span) = fact.span {
                    floors.extend([span.start, span.start + 1, (span.start + span.end) / 2, span.end, span.end + 1]);
                }
            }
            for floor in floors {
                let mut by_totals = IndexLogGateSummary::default();
                ledger.summarize(&mut by_totals, floor);
                assert_eq!(by_totals, sealed_summary_by_loop(&ledger, floor),
                           "step {step}, floor {floor}, {} pieces, irregular {}", ledger.len(), ledger.irregular);
                if ledger.irregular == 0 { regular_checks += 1 } else { irregular_checks += 1 }
            }
        }
        assert!(regular_checks > 1_000 && irregular_checks > 100,
                "both paths must be exercised: regular {regular_checks}, irregular {irregular_checks}");
    }

    /// On a regular ledger the gate costs the same at ten pieces and at a hundred thousand: it
    /// reads running totals and binary-searches the floor, visiting no piece one at a time.
    #[test]
    fn the_index_gate_visits_no_sealed_piece_on_a_regular_ledger_of_any_length() {
        for pieces in [10_u64, 100_000] {
            let mut ledger = SealedLedger::default();
            for piece in 0..pieces {
                ledger.push_back(sealed_fact(piece * 16, piece * 16 + 16, 4_096));
            }
            let floor = pieces * 8 + 5;
            let visited_before = SEALED_FACTS_VISITED.with(std::cell::Cell::get);
            let mut summary = IndexLogGateSummary::default();
            ledger.summarize(&mut summary, floor);
            assert_eq!(SEALED_FACTS_VISITED.with(std::cell::Cell::get), visited_before,
                       "{pieces} pieces: the gate walked the ledger");
            assert_eq!(summary, sealed_summary_by_loop(&ledger, floor));
            assert_eq!(summary.removable_records as u64, floor, "every sequence below the floor");
            assert_eq!(summary.pieces, pieces as usize);
        }
        // The control: one unparsed name sends the gate back to the loop, and the counter sees it.
        let mut ledger = SealedLedger::default();
        ledger.push_back(sealed_fact(0, 16, 4_096));
        ledger.push_back(SealedPieceFact { path: PathBuf::from("unparsed"), span: None, bytes: 9 });
        let visited_before = SEALED_FACTS_VISITED.with(std::cell::Cell::get);
        ledger.summarize(&mut IndexLogGateSummary::default(), 8);
        assert_eq!(SEALED_FACTS_VISITED.with(std::cell::Cell::get), visited_before + 2,
                   "the counter must see a walk when one happens");
    }

    #[test]
    fn cached_active_span_matches_disk_and_is_cleared_by_rewrite() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store
            .append_delta(
                9,
                vec![block_item(1, "first", false)],
                Vec::new(),
                Some(1),
                None,
                false,
                false,
            )
            .unwrap();
        store
            .append_delta(
                9,
                Vec::new(),
                vec![serde_json::json!({"key": "second"}).into()],
                None,
                None,
                false,
                false,
            )
            .unwrap();
        store.append_index_bytes(9, &fixture_index(9)).unwrap();

        let (path, len) = active_index_log(dir.path(), 9);
        let scanned = index_log_segment_span_of(&path).unwrap().unwrap();
        let stream = store.stream(9);
        let inner = stream.lock().unwrap();
        assert_eq!(active_span_at(&inner, 9, &path, len), Some(scanned));
        assert_eq!(scanned.max_applied_wal, INDEX_SEGMENT_UNREFLECTED);
        drop(inner);

        // A truncation moves the mark and leaves the piece being written as it is, so the span
        // cached for it still describes the file.
        store.gc_before_sequence(9, 2).unwrap();
        {
            let (path, len) = active_index_log(dir.path(), 9);
            let on_disk = index_log_segment_span_of(&path).unwrap().unwrap();
            let inner = stream.lock().unwrap();
            assert_eq!(active_span_at(&inner, 9, &path, len), Some(on_disk));
        }
        let (path, len) = active_index_log(dir.path(), 9);
        set_index_log_segment_bytes_for_test(Some(len));
        let expected = index_log_segment_span_of(&path).unwrap().unwrap();
        store
            .append_delta(
                9,
                vec![block_item(1, "third", false)],
                Vec::new(),
                Some(3),
                None,
                false,
                false,
            )
            .unwrap();
        let sealed = index_log_segment_paths(dir.path(), 9)
            .into_iter()
            .find_map(|piece| sealed_index_log_span(&piece, 9))
            .unwrap();
        assert_eq!(sealed, expected);
    }

    /// A removed log directory must STOP an append, not be quietly rebuilt under it.
    ///
    /// The per-append `create_dir_all` this replaced made the directory again and the append
    /// then created an empty log beside it, so "someone removed the log directory" arrived as
    /// "the shard's log began again, empty" -- every delta before it gone, with a success
    /// returned to the caller. Nothing in this tree removes the directory under a live store
    /// (the scratch guard's drop runs when the last clone is gone, the scratch sweep keeps
    /// every directory whose owner is alive, and the crash harness removes it from a separate
    /// process), so this is not a case an append has to recover from -- it is one an append
    /// has to REPORT.
    #[test]
    fn an_append_fails_loudly_when_the_log_directory_is_removed_underneath_it() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("indexlogs");
        let store = LocalIndexLogStore::new(&root);
        let item = IndexItem {
            kind: IndexItemKind::Block,
            routing_bucket: 0,
            block_ref_key: "k".to_string(),
            object_key: "k".into(),
            model_id: "m".to_string(),
            object_id: 1,
            // ADDRESS-LESS BY DESIGN: this fixture measures a floor, so it stays at
            // the floor. An address would take the row from one nil to a six-slot
            // array -- bigger, not smaller -- and the size it stated was never
            // restored, because there was no address to derive it from.
            entry: None,
            deleted: false,
        };
        store
            .append_delta(3, vec![item.clone()], Vec::new(), None, None, false, false)
            .expect("the first append must land");
        // THE DENOMINATOR: there is a log here to lose. Without this the removal below could be
        // removing an empty directory and the assertions would hold vacuously.
        assert!(
            index_log_path(&root, 3).exists(),
            "the first append wrote no log, so there is nothing for this test to protect"
        );

        std::fs::remove_dir_all(&root).expect("remove the log directory underneath the store");
        let result = store.append_delta(3, vec![item], Vec::new(), None, None, false, false);
        // FIRST, and reading nothing from `result`: the directory must still be gone. A mutant
        // that puts it back fails here whatever it returns to the caller.
        assert!(
            !root.exists(),
            "the append re-created the log directory -- a removed log would silently start again \
             empty, which is lost durable state dressed as resilience"
        );
        // Second: and it must say so.
        assert!(
            result.is_err(),
            "the append reported success with no log directory to write into"
        );
    }

    /// A root `new` could not make is made ONCE, by the first append -- and not again.
    ///
    /// `new` creates the log directory and cannot report a failure: it returns `Self`. So it
    /// keeps the ANSWER instead, and an append trusts it. This pins both halves of that: the
    /// one case the removed per-append `create_dir_all` genuinely covered is still covered, and
    /// covering it does not put the per-append cost back.
    #[test]
    fn a_root_new_could_not_create_is_made_by_the_first_append_and_not_the_second() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("indexlogs");
        // A FILE where the directory belongs, so `new`'s own creation cannot succeed.
        std::fs::write(&root, b"in the way").unwrap();
        let store = LocalIndexLogStore::new(&root);
        std::fs::remove_file(&root).expect("take the obstruction away again");
        // THE DENOMINATOR: nothing has created the directory, so the append below is genuinely
        // the first thing that can.
        assert!(
            !root.exists(),
            "the fixture left a root behind -- the first append has nothing to create"
        );

        probe::reset();
        store
            .append_index_bytes(4, &fixture_index("a1"))
            .expect("the first append must make the root that `new` could not");
        // Half one: it made it, and said so.
        assert_eq!(
            probe::append_root_creates(),
            1,
            "the first append made the log directory {} times, expected once",
            probe::append_root_creates()
        );
        assert!(root.is_dir(), "the first append did not make the log directory");

        // Half two, ORDERED after it: the second append does NOT ask again. This is the whole
        // per-append cost the change removes, asserted on the one path that still pays it once.
        store.append_index_bytes(4, &fixture_index("a2")).expect("the second append must land");
        assert_eq!(
            probe::append_root_creates(),
            1,
            "the log directory was created {} times over two appends -- the per-append \
             create_dir_all is back",
            probe::append_root_creates()
        );
    }

    /// Sealing a legacy-named piece moves the next record onto the CURRENT name.
    ///
    /// An append resolves the active piece once and uses that answer for both the roll and the
    /// open. The rename inside the roll is the one event that changes which name the next record
    /// belongs under, so the answer is taken again there and only there. Without that, the
    /// record would be written back to the name the roll had just sealed away -- re-creating it,
    /// and splitting one shard's log across two names, which is exactly what `index_log_path`
    /// exists to prevent.
    #[test]
    fn a_roll_of_a_legacy_named_log_puts_the_next_record_on_the_current_name() {
        struct Threshold;
        impl Drop for Threshold {
            fn drop(&mut self) {
                set_index_log_segment_bytes_for_test(None);
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let shard: ShardId = 77;
        let store = LocalIndexLogStore::new(dir.path());
        let current = dir
            .path()
            .join(format!("shard-{shard}.indexlog.{INDEX_LOG_SUFFIX}"));
        let legacy = dir
            .path()
            .join(format!("shard-{shard}.indexlog.{LEGACY_INDEX_LOG_SUFFIX}"));

        store
            .append_index_bytes(shard, &fixture_index("a1"))
            .expect("seed the log under the current name");
        std::fs::rename(&current, &legacy).expect("give the log the name an older store carries");
        // THE DENOMINATOR: from here the active piece really is the legacy-named one, and it
        // really does hold a record. Both halves below are vacuous without it.
        assert!(
            legacy.exists() && !current.exists(),
            "the fixture did not produce a legacy-named active log"
        );
        let legacy_len = legacy.metadata().unwrap().len();
        assert!(legacy_len > 0, "the legacy-named log is empty");

        // A threshold the legacy piece is already over, so the next append rolls it.
        set_index_log_segment_bytes_for_test(Some(legacy_len));
        let _threshold = Threshold;
        store
            .append_index_bytes(shard, &fixture_index("a2"))
            .expect("the append that rolls must still land");

        // Half one: the record went onto the current name.
        assert!(
            current.exists(),
            "after sealing the legacy piece the next record did not land on the current name"
        );
        // Half two, ORDERED after it and reading none of its values: the sealed piece did not
        // come back under the name it was sealed from.
        assert!(
            !legacy.exists(),
            "the legacy name was re-created after the roll -- one shard's log is now split \
             across two names, and only one of them is ever read"
        );
    }

    #[test]
    fn default_store_scratch_dir_dies_with_the_last_clone() {
        let store = LocalIndexLogStore::default();
        let root = store.root.path.clone();
        assert!(root.exists(), "Default must create its scratch dir");
        let clone = store.clone();
        drop(store);
        assert!(root.exists(), "a live clone must keep the scratch dir");
        drop(clone);
        assert!(!root.exists(), "the last clone's drop must remove the scratch dir");
    }

    #[test]
    fn gc_before_sequence_rewrites_index_log_with_retained_tail() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        for value in [1, 2, 3] {
            store
                .append_index_bytes(5, &fixture_index(value))
                .unwrap();
        }

        let report = store.gc_before_sequence(5, 2).unwrap();
        assert_eq!(report.records_before, 3);
        assert_eq!(report.records_after, 2);
        assert_eq!(report.records_removed, 1);
        assert_eq!(store.stats(5).last_sequence, 3);
        let reopened = LocalIndexLogStore::new(dir.path());
        assert_eq!(reopened.stats(5).last_sequence, 3);
        assert_eq!(reopened.scan(5, 0, u64::MAX, u64::MAX).unwrap().len(), 2);
        store.append_index_bytes(5, &fixture_index("value4")).unwrap();
        assert_eq!(store.stats(5).last_sequence, 4);
    }

    /// What a truncation leaves, read four ways: the file, a scan, the gate, and a reopen.
    fn truncate_and_read(dir: &Path) -> (u64, u64, usize, usize, usize, IndexLogGcReport) {
        let store = LocalIndexLogStore::new(dir);
        for value in [1, 2, 3] {
            store.append_index_bytes(5, &fixture_index(value)).unwrap();
        }
        let path = index_log_path(dir, 5);
        let len_before = path.metadata().unwrap().len();
        let report = store.gc_before_sequence(5, 2).unwrap();
        let len_after = path.metadata().unwrap().len();
        let scanned = store.scan(5, 0, u64::MAX, u64::MAX).unwrap().len();
        let gate_records = store.gate_summary(5, 1).records;
        let reopened = LocalIndexLogStore::new(dir).scan(5, 0, u64::MAX, u64::MAX).unwrap().len();
        (len_before, len_after, scanned, gate_records, reopened, report)
    }

    /// A TRUNCATION MOVES A MARK; IT DOES NOT REWRITE THE PIECE BEING WRITTEN.
    ///
    /// The removed record stays on disk, so the file does not shrink and nothing is copied. It is
    /// gone for every reader all the same: a scan does not return it, the gate does not count
    /// it, and a reopened store still passes over it. Appends continue from the old tail.
    #[test]
    fn a_truncation_moves_a_mark_and_rewrites_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (len_before, len_after, scanned, gate_records, reopened, report) =
            truncate_and_read(dir.path());
        assert_eq!(report.records_removed, 1, "{report:?}");
        assert!(report.rewrite_skipped && report.bytes_copied == 0, "nothing is copied: {report:?}");
        assert_eq!(len_after, len_before, "the piece being written is not rewritten");
        assert_eq!(scanned, 2, "a scan passes over the truncated record");
        assert_eq!(gate_records, 2, "the gate does not count the truncated record");
        assert_eq!(reopened, 2, "the mark outlives the store");
        let store = LocalIndexLogStore::new(dir.path());
        assert_eq!(store.append_index_bytes(5, &fixture_index(4)).unwrap(), 4);
        // A second truncation below the mark moves nothing and removes nothing.
        let again = store.gc_before_sequence(5, 2).unwrap();
        assert_eq!(again.records_removed, 0, "{again:?}");
    }

    /// PLANT for the guard above: readers that ignore the mark still see the truncated record.
    #[test]
    fn readers_that_ignore_the_mark_still_see_the_truncated_record() {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                TRUNCATION_MARK_IGNORED_FOR_PLANT.with(|cell| cell.set(false));
            }
        }
        let _reset = Reset;
        TRUNCATION_MARK_IGNORED_FOR_PLANT.with(|cell| cell.set(true));
        let dir = tempfile::tempdir().unwrap();
        let (_, _, scanned, gate_records, reopened, _) = truncate_and_read(dir.path());
        assert_eq!((scanned, gate_records, reopened), (3, 3, 3));
    }

    /// A checkpoint record ANCHORS an index; it does not carry a second copy of it.
    #[test]
    fn append_index_bytes_writes_an_anchor_that_identifies_the_index_without_embedding_it() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let index = &fixture_index("value1");
        let sequence = store.append_index_bytes(5, index).unwrap();
        assert_eq!(sequence, 1);
        let rows = store.scan(5, 0, u64::MAX, u64::MAX).unwrap();
        assert_eq!(rows.len(), 1);
        let payload = crate::log_framing::decode_line(&rows[0].1).unwrap();

        // It says it is an anchor, and the tail scan still reads its sequence -- the scan
        // takes the first two elements of any row, and an anchor puts the same two first.
        assert_eq!(index_payload_shape(payload), Some(INDEX_LOG_SHAPE_ANCHOR));
        let head: IndexRecordHead = decode_index_payload(payload).unwrap();
        assert_eq!(head.shard_id, 5);
        assert_eq!(head.sequence, 1);

        // And it identifies exactly the index it anchors, by digest and length.
        let anchor: IndexAnchorRecord = decode_index_payload(payload).unwrap();
        let expected = {
            use sha2::{Digest, Sha256};
            let mut hasher = Sha256::new();
            hasher.update(index);
            hasher.finalize().to_vec()
        };
        assert_eq!(anchor.index_sha256, expected);
        assert_eq!(anchor.index_len, index.len() as u64);
        assert!(
            !payload
                .windows(index.len())
                .any(|window| window == index),
            "the index itself must not be copied into the log"
        );
        assert!(
            payload.len() < 64,
            "a row anchor is the digest and two numbers, not 160 bytes of JSON (got {} bytes)",
            payload.len()
        );
    }

    #[test]
    fn corrupt_tail_is_truncated_and_append_resumes_after_last_valid_index_log_sequence() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store.append_index_bytes(5, &fixture_index("value1")).unwrap();
        store.append_index_bytes(5, &fixture_index("value2")).unwrap();
        {
            let mut file = OpenOptions::new()
                .append(true)
                .open(index_log_path(dir.path(), 5))
                .unwrap();
            file.write_all(b"{\"shard_id\":5,\"sequence\":3").unwrap();
            file.sync_all().unwrap();
        }

        let reopened = LocalIndexLogStore::new(dir.path());
        assert_eq!(reopened.stats(5).last_sequence, 2);
        assert_eq!(reopened.scan(5, 0, u64::MAX, u64::MAX).unwrap().len(), 2);
        let sequence = reopened.append_index_bytes(5, &fixture_index("value3")).unwrap();
        assert_eq!(sequence, 3);
        assert_eq!(reopened.scan(5, 0, u64::MAX, u64::MAX).unwrap().len(), 3);
    }


    /// Split a log file into its records, whatever shape they are in.
    ///
    /// Tests that rewrite a log -- to corrupt one record, or to reorder them -- used to split
    /// on newlines. A record may now hold one, so they walk frames instead. Splitting on
    /// newlines here would silently produce fragments that are not records, and the tests
    /// would then "pass" while exercising nothing.
    fn split_records(bytes: &[u8]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        let mut at = 0usize;
        while at < bytes.len() {
            match crate::log_framing::next_frame(&bytes[at..]) {
                Ok(Some((consumed, _))) => {
                    out.push(bytes[at..at + consumed].to_vec());
                    at += consumed;
                }
                _ => break,
            }
        }
        out
    }

    /// A well-formed record whose payload cannot be decoded: committed corruption rather than
    /// a torn tail. Framed the way the writer frames, so what fails is the DECODE -- which is
    /// the thing these tests are about. A raw text splice would fail the frame check instead,
    /// and would stop being a record at all once records stopped being lines.
    fn undecodable_record() -> Vec<u8> {
        crate::log_framing::encode_record(b"corrupt-not-a-record")
    }

    /// Encode the way the writer did BEFORE rows: a map, with absent fields left out.
    ///
    /// The decoder still takes this shape, and these tests are what keeps that true. A row cannot
    /// express a partial item -- that is the point of a row -- so a test about what happens to an
    /// absent field has to write the shape that could leave one out.
    fn encode_as_map<T: serde::Serialize>(record: &T, shape: u8) -> Vec<u8> {
        let mut packed = Vec::new();
        let mut serializer = rmp_serde::Serializer::new(&mut packed).with_struct_map();
        serde::Serialize::serialize(record, &mut serializer).expect("map encode");
        let mut out = vec![index_container_byte(INDEX_LOG_CODEC_MSGPACK, shape)];
        out.extend_from_slice(&packed);
        out
    }

    fn block_item(bucket: u32, key: &str, deleted: bool) -> IndexItem {
        IndexItem {
            kind: IndexItemKind::Block,
            routing_bucket: bucket,
            block_ref_key: key.to_string(),
            object_key: key.into(),
            model_id: "m".to_string(),
            object_id: 1,
            // ADDRESS-LESS BY DESIGN: this fixture measures a floor, so it stays at
            // the floor. An address would take the row from one nil to a six-slot
            // array -- bigger, not smaller -- and the size it stated was never
            // restored, because there was no address to derive it from.
            entry: None,
            deleted,
        }
    }

    /// WHAT A BASE ANCHOR REFLECTS, AT EVERY CORNER, AS A TABLE.
    ///
    /// [`super::delta_record_is_reflected_by`] is the one test the load-path fold, the post-dump
    /// record walk and the piece name all ask, so every corner of it is a corner of all three.
    /// Each row is written from the INVARIANT -- a record is reflected only when the base
    /// PROVABLY already holds it -- rather than read off the implementation.
    ///
    /// The two rows about a base anchor of 0 are the ones that look redundant and are not: the
    /// `<=` alone would answer them correctly only for the anchors a deployment happens to
    /// reach, and "no base has been written yet" must not be a number the comparison can reason
    /// about. The last row is the legacy whole-index line, which the post-dump sweep exists to
    /// reclaim: it carries no anchor AND nothing the fold would apply, and it must stay
    /// reflected or that sweep stops being able to drop anything.
    #[test]
    fn what_a_base_anchor_reflects_at_every_corner() {
        // (what it is, the record's anchor, items, meta, key-states, the base anchor, reflected)
        let cases: &[(&str, Option<u64>, bool, bool, bool, u64, bool)] = &[
            ("a base anchored nowhere reflects no anchored record", Some(1), true, false, false, 0, false),
            ("a base anchored nowhere reflects no anchor-less record either", None, false, false, false, 0, false),
            ("an anchor BELOW the base is in the base", Some(4), true, false, false, 5, true),
            ("an anchor AT the base is in the base", Some(5), true, false, false, 5, true),
            ("an anchor ABOVE the base is not", Some(6), true, false, false, 5, false),
            ("no anchor, block items: no base reflects it", None, true, false, false, 5, false),
            ("no anchor, a folded catalog: no base reflects it", None, false, true, false, 5, false),
            ("no anchor, key-states: no base reflects it", None, false, false, true, 5, false),
            ("no anchor and nothing at all: the legacy whole-index shape", None, false, false, false, 5, true),
        ];
        // VACUITY FLOOR, before the rows are read: a table asking for one answer throughout is
        // passed by a predicate that returns a constant.
        let yes = cases.iter().filter(|case| case.6).count();
        assert!(
            yes > 0 && yes < cases.len(),
            "the table asks for `true` {yes} times out of {}, so a constant passes it",
            cases.len()
        );

        let mut wrong = Vec::new();
        for (what, anchor, items, meta, key_states, base_anchor, reflected) in cases {
            let record = IndexDeltaRecord {
                shard_id: 1,
                sequence: 1,
                items: if *items {
                    vec![block_item(0, "tenant/1/object/0", false)]
                } else {
                    Vec::new()
                },
                meta: if *meta { Some(MetaItem::default()) } else { None },
                applied_wal_sequence: *anchor,
                upsert: false.into(),
                key_states: if *key_states {
                    vec![serde_json::json!({ "key": "tenant/1/object/0" })]
                } else {
                    Vec::new()
                },
                shared_object_key: None,
                relocated_from: Vec::new(),
                relocated_elements: Vec::new(),
            };
            let answer = super::delta_record_is_reflected_by(&record, *base_anchor);
            if answer != *reflected {
                wrong.push(format!(
                    "base {base_anchor}, {what}: reflected={answer}, must be {reflected}"
                ));
            }
        }
        assert!(
            wrong.is_empty(),
            "{} of {} rows answer wrongly:\n  {}",
            wrong.len(),
            cases.len(),
            wrong.join("\n  ")
        );
    }

    /// An object id that is the hash of the row's own fields is not written, and comes back.
    ///
    /// It is `stable_block_object_id` of the shard, the model and the key -- and a row carries the
    /// last two while the record carries the shard. Nine bytes restating a hash of fields sitting
    /// beside it.
    ///
    /// The ELEMENT NAME was a term of that hash until #2019 and is not one now. The row still carries
    /// it as its own field; what it no longer does is contribute to this id.
    #[test]
    fn a_row_does_not_write_the_object_id_it_can_derive() {
        let shard_id: ShardId = 7;
        let mut derivable = block_item(3, "tenant/1/object/9", false);
        derivable.object_id = crate::engine::hashing::stable_block_object_id(
            shard_id,
            &derivable.model_id,
            &derivable.object_key,
        );

        let mut stripped = derivable.clone();
        stripped.strip_object_id_repeat(shard_id);
        assert_eq!(stripped.object_id, 0, "a derivable id is not written");
        stripped.restore_object_id_repeat(shard_id);
        assert_eq!(
            stripped.object_id, derivable.object_id,
            "and it comes back as what it was"
        );

        // An id that is NOT the hash of this row is kept, because a reader could not put it
        // back. Being wrong here costs bytes, not correctness.
        let mut foreign = derivable.clone();
        foreign.object_id = derivable.object_id ^ 0xFFFF;
        let kept = foreign.clone();
        foreign.strip_object_id_repeat(shard_id);
        assert_eq!(
            foreign.object_id, kept.object_id,
            "an id that cannot be derived stays in the row"
        );
    }

    /// A delta record written with a long field name is not read as the same record.
    ///
    /// The record-level names are short, and the long spellings (`shard_id`, `sequence`,
    /// `applied_wal_sequence`, `upsert`, `key_states`) are not accepted: the first release carries
    /// no installed base. `items` and `meta` are NOT short names; whole-index and delta records are
    /// told apart on read by the presence of those two keys. Each long name is swapped in alone for
    /// its short name against the control that the unmodified document loads, so one alias coming
    /// back is caught and not only all of them.
    #[test]
    fn a_delta_record_with_a_long_field_name_is_not_read_as_the_same_record() {
        // A blob is a protobuf message, which JSON spells as a list of numbers: `[10, 3, 109, 58, 48]`
        // is the message naming the key `m:0`.
        let current = r#"{"s":7,"q":3,"items":[],"aw":11,"u":true,"ks":[[10,3,109,58,48]]}"#;
        let original: IndexDeltaRecord =
            serde_json::from_str(current).expect("the control, in the written names, must load");
        assert_eq!(original.shard_id, 7);
        assert_eq!(original.sequence, 3);
        assert_eq!(original.applied_wal_sequence, Some(11));
        assert_eq!(original.upsert.legacy_upsert(), Some(true));
        assert_eq!(original.key_states.len(), 1);
        for (short, long) in [
            ("s", "shard_id"),
            ("q", "sequence"),
            ("aw", "applied_wal_sequence"),
            ("u", "upsert"),
            ("ks", "key_states"),
        ] {
            let swapped = current.replacen(&format!("\"{short}\":"), &format!("\"{long}\":"), 1);
            assert_ne!(swapped, current, "the swap of `{short}` did not take");
            let loaded = serde_json::from_str::<IndexDeltaRecord>(&swapped);
            assert!(
                loaded.as_ref().map_or(true, |record| {
                    (
                        record.shard_id,
                        record.sequence,
                        record.applied_wal_sequence,
                        record.upsert.legacy_upsert(),
                        record.key_states.len(),
                    ) != (7, 3, Some(11), Some(true), 1)
                }),
                "a delta record with `{short}` spelled `{long}` loaded as the same record: the alias is back"
            );
        }
    }

    #[test]
    fn a_delta_record_still_announces_itself_by_its_items_key() {
        // The property the discriminator depends on: a written delta record carries a literal
        // `items` key, which is how a reader tells it from a whole-index line.
        let record: IndexDeltaRecord = IndexDeltaRecord {
            shard_id: 7,
            sequence: 1,
            items: vec![block_item(1, "a", false)],
            meta: None,
            applied_wal_sequence: Some(2),
            upsert: true.into(),
            key_states: Vec::new(),
            shared_object_key: None,
            relocated_from: Vec::new(),
            relocated_elements: Vec::new(),
        };
        let encoded = serde_json::to_string(&record).unwrap();
        assert!(encoded.contains("\"items\""), "the discriminator must survive: {encoded}");
        // And the long record-level spellings are gone from the written form.
        for gone in ["shard_id", "applied_wal_sequence", "key_states"] {
            assert!(!encoded.contains(gone), "{gone} should not be written any more");
        }
        // Not vacuous: it still round-trips with its values.
        let back: IndexDeltaRecord = serde_json::from_str(&encoded).unwrap();
        assert_eq!(back.shard_id, 7);
        assert_eq!(back.applied_wal_sequence, Some(2));
    }

    #[test]
    fn malformed_keyed_mode_in_complete_frame_is_not_skipped_or_truncated() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store.append_delta(7, vec![block_item(1, "a", false)], Vec::new(), Some(1), None, true, true).unwrap();
        drop(store);
        let malformed = serde_json::json!({
            "s": 7, "q": 2, "items": [], "u": {"replace_keys": []}
        });
        let payload = encode_as_map(&malformed, INDEX_LOG_SHAPE_DELTA);
        let path = index_log_path(dir.path(), 7);
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(&crate::log_framing::encode_record(&payload)).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let before = std::fs::read(&path).unwrap();
        let reopened = LocalIndexLogStore::new(dir.path());
        assert!(reopened.read_delta_records(7, 0).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before,
            "a complete framed record with invalid apply semantics is not a torn tail");
    }

    #[test]
    fn keyed_snapshot_with_no_items_survives_log_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let mode = IndexDeltaApplyMode::keyed_snapshots(vec!["empty".into()]).unwrap();
        store.append_delta(7, Vec::new(), Vec::new(), None, None, mode.clone(), true).unwrap();
        drop(store);
        let reopened = LocalIndexLogStore::new(dir.path());
        let records = reopened.read_delta_records(7, 0).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].upsert, mode);
        assert!(delta_record_carries_content_of(&records[0]));
    }

    #[test]
    fn append_delta_grows_log_by_only_the_changed_items() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let seq1 = store
            .append_delta(7, vec![block_item(1, "a", false)], Vec::new(), None, None, false, true)
            .unwrap();
        assert_eq!(seq1, 1);
        let seq2 = store
            .append_delta(7, vec![block_item(1, "b", false)], Vec::new(), None, None, false, true)
            .unwrap();
        assert_eq!(seq2, 2);
        // The two single-item deltas together are far smaller than a whole-index blob
        // would be, and each append wrote only its own item.
        let records = store.read_delta_records(7, 0).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].items.len(), 1);
        assert_eq!(records[1].items[0].block_ref_key, "b");
        // The sequence tail is readable across a reopen even though the log now holds
        // delta records rather than whole-index records.
        let reopened = LocalIndexLogStore::new(dir.path());
        assert_eq!(reopened.stats(7).last_sequence, 2);
    }

    /// The slab catalog is the LAST record that carries one, and nothing after it clears it.
    ///
    /// The fold keeps a running answer instead of every record it walks past, so three things
    /// an ordering change can break are pinned here: a later catalog must WIN; a later record
    /// carrying a meta with NO slabs must not replace it; and a log whose only meta carries no
    /// slabs must answer None rather than that meta.
    ///
    /// The second and third are what make this more than one assertion. Writing it with only a
    /// catalog-less record after the catalogs let a fold that kept "the last meta, slabs or not"
    /// pass -- the record had no meta at all, so the wrong rule never fired.
    #[test]
    fn the_slab_catalog_is_the_last_record_that_carries_one() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());

        let catalog = |slab: u64| MetaItem {
            version: 1,
            start_wal_sequence: 1,
            timestamp_ms: 1,
            slab_version: 1,
            slabs: vec![SlabCatalogEntry { owner_shard_id: None,
                block_slab_id: slab,
                state: SlabCatalogState::Active,
                physical_bytes: 1,
                logical_bytes: 1,
                created_unix_ms: None,
                updated_unix_ms: None,
                first_block_id: None,
                last_block_id: None,
                version: 1,
            }],
            dumped_wal_sequence: 0,
            dumped_index_sequence: 0,
        };
        // A meta that carries no slabs. An anchor looks like this whenever the fold is off.
        let slabless = MetaItem {
            version: 2,
            start_wal_sequence: 2,
            timestamp_ms: 2,
            slab_version: 0,
            slabs: Vec::new(),
            dumped_wal_sequence: 0,
            dumped_index_sequence: 0,
        };

        store
            .append_delta(4, Vec::new(), Vec::new(), None, Some(catalog(11)), false, true)
            .unwrap();
        store
            .append_delta(4, Vec::new(), Vec::new(), None, Some(catalog(22)), false, true)
            .unwrap();
        // A meta AFTER the catalogs that carries none of its own.
        store
            .append_delta(4, Vec::new(), Vec::new(), None, Some(slabless.clone()), false, true)
            .unwrap();
        // And a record with no meta at all.
        store
            .append_delta(4, vec![block_item(1, "later", false)], Vec::new(), None, None, false, true)
            .unwrap();

        let found = store.latest_slab_catalog(4).unwrap().expect("a catalog");
        assert_eq!(
            found.slabs.first().map(|slab| slab.block_slab_id),
            Some(22),
            "the last record CARRYING a catalog wins, and neither record after it clears it"
        );

        // A log whose only meta carries no slabs has no catalog to find. This is the control:
        // a fold that kept the last meta whether or not it held slabs passes the assertion
        // above and fails here.
        store
            .append_delta(5, Vec::new(), Vec::new(), None, Some(slabless), false, true)
            .unwrap();
        assert!(
            store.latest_slab_catalog(5).unwrap().is_none(),
            "a meta carrying no slabs is not a catalog"
        );
    }

    /// A log that holds a REAL anchor -- the record every engine caller of `append_index_bytes`
    /// writes -- can still be folded, rolled into pieces and swept.
    ///
    /// The tests that were meant to cover this built their anchor with a writer of the whole-index
    /// record, so the one record the engine actually puts between deltas was never in
    /// any of them. Read as a delta, an anchor failed the fold, the seal that names a piece and the
    /// sweep, each with an Encoding error.
    /// THE WHOLE-INDEX RECORD HAS NO WRITER AND NO READER LEFT, and the code that says so is read
    /// rather than driven: a function that was deleted cannot fail a test by being absent, and a
    /// shape nobody writes cannot be produced to be refused.
    ///
    /// Reads the part of this file that is not tests, comments removed, and asserts that
    /// `append_json` is not declared, that the shape constant is named once (its declaration), and
    /// that the predicate the fold and the content test share names the anchor and not the retired
    /// shape. The CONTROL is the text this replaced, verbatim: the scan is shown able to see all
    /// three of those things, so a clean result is not the scan being blind.
    #[test]
    fn the_whole_index_record_has_no_writer_and_no_reader_in_the_index_log() {
        fn uncommented(text: &str) -> String {
            text.lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n")
        }
        let whole_file = include_str!("index_log.rs");
        let production = &whole_file[..whole_file
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("the tests module is declared in this file")];
        let code = uncommented(production);
        assert!(code.len() > 10_000, "the scan found almost nothing: {} bytes", code.len());

        assert!(
            !code.contains("fn append_json"),
            "the whole-index appender is declared again"
        );
        assert_eq!(
            code.matches("INDEX_LOG_SHAPE_WHOLE").count(),
            1,
            "the retired shape is named somewhere other than its declaration: a writer or a reader \
             of it is back"
        );
        let predicate_at = code
            .find("pub(crate) fn payload_says_it_is_not_a_delta(")
            .expect("the shared predicate is declared");
        let predicate = &code[predicate_at..predicate_at + 200];
        assert!(
            predicate.contains("INDEX_LOG_SHAPE_ANCHOR") && !predicate.contains("INDEX_LOG_SHAPE_WHOLE"),
            "the shared predicate no longer names the anchor alone: {predicate}"
        );

        // THE CONTROL: what was here before, verbatim.
        let before = uncommented(
            "pub(crate) const INDEX_LOG_SHAPE_WHOLE: u8 = 0;\npub fn append_json(\n    &self,\n) {\n    encode_index_payload(&record, INDEX_LOG_SHAPE_WHOLE)?;\n}\nmatches!(index_payload_shape(payload), Some(INDEX_LOG_SHAPE_WHOLE) | Some(INDEX_LOG_SHAPE_ANCHOR))\n",
        );
        assert!(
            before.contains("fn append_json") && before.matches("INDEX_LOG_SHAPE_WHOLE").count() > 1,
            "the control no longer shows the scan the old text"
        );
    }

    #[test]
    fn a_log_holding_a_real_anchor_still_folds_rolls_and_sweeps() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store
            .append_delta(9, vec![block_item(1, "a", false)], Vec::new(), Some(1), None, false, true)
            .unwrap();
        // A real anchor: digest and length of an index, in the shape the engine writes.
        let anchor_seq = store.append_index_bytes(9, b"TSIDX\x01\x02anchor").unwrap();
        store
            .append_delta(9, vec![block_item(1, "b", false)], Vec::new(), Some(2), None, false, true)
            .unwrap();
        // DENOMINATOR: the log really holds the anchor, between the two deltas.
        let mut reader = std::io::BufReader::new(
            std::fs::File::open(index_log_path(dir.path(), 9)).unwrap(),
        );
        let mut shapes = Vec::new();
        while let Some((_, payload)) = crate::log_framing::read_frame(&mut reader).unwrap() {
            shapes.push(index_payload_shape(&payload));
        }
        assert_eq!(
            shapes,
            vec![
                Some(INDEX_LOG_SHAPE_DELTA),
                Some(INDEX_LOG_SHAPE_ANCHOR),
                Some(INDEX_LOG_SHAPE_DELTA)
            ],
            "the fixture must put an anchor between two deltas"
        );
        assert_eq!(anchor_seq, 2);

        // The fold reads the two deltas and passes over the anchor.
        let folded = store.read_delta_records(9, 0).unwrap();
        assert_eq!(folded.len(), 2, "the anchor must be skipped, not refused: {folded:?}");

        // A roll must read the piece to name it, anchor included.
        let _rolling = roll_at(1);
        store
            .append_delta(9, vec![block_item(1, "c", false)], Vec::new(), Some(3), None, false, true)
            .expect("the append that rolls a piece holding an anchor must land");
        assert!(store.piece_count(9) >= 2, "denominator: the piece must have rolled");
        assert_eq!(store.read_delta_records(9, 0).unwrap().len(), 3);

        // The sweep walks the same records.
        let report = store
            .gc_reflected_before_anchor(9, 3, 4, 0)
            .expect("a sweep over a log holding an anchor must not refuse it");
        assert!(report.records_before >= 3, "denominator: {report:?}");
    }

    #[test]
    fn read_delta_records_skips_anchor_and_ignores_whole_index_lines() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        // A legacy whole-index record and a delta record share the log file.
        store.append_index_bytes(9, &fixture_index("value1")).unwrap();
        let anchor_seq = store
            .append_delta(9, vec![block_item(1, "a", false)], Vec::new(), None, None, false, true)
            .unwrap();
        store
            .append_delta(9, vec![block_item(1, "b", false)], Vec::new(), None, None, false, true)
            .unwrap();
        // Only delta records are returned; the whole-index line is ignored.
        let all = store.read_delta_records(9, 0).unwrap();
        assert_eq!(all.len(), 2);
        // Retaining after the first delta's sequence yields only the later delta.
        let suffix = store.read_delta_records(9, anchor_seq).unwrap();
        assert_eq!(suffix.len(), 1);
        assert_eq!(suffix[0].items[0].block_ref_key, "b");
    }

    #[test]
    fn append_delta_meta_anchor_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store
            .append_delta(3, vec![block_item(1, "a", false)], Vec::new(), None, None, false, true)
            .unwrap();
        let meta = MetaItem {
            version: 1,
            start_wal_sequence: 42,
            timestamp_ms: 100,
            ..MetaItem::default()
        };
        store.append_delta(3, Vec::new(), Vec::new(), None, Some(meta), false, true).unwrap();
        let records = store.read_delta_records(3, 0).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].meta.as_ref().unwrap().start_wal_sequence, 42);
    }

    /// The sweep only rewrites the log when the rewrite is worth taking.
    ///
    /// The middle pair carries the weight: the SAME log, with the same records reclaimable, is
    /// left alone one byte above what it can give and rewritten at exactly what it can give.
    /// Without that pairing, "it did not rewrite" could just as well mean "there was nothing to
    /// remove" -- which is the last state, and is asserted on its own terms -- and "enough"
    /// could quietly mean "more than enough", which a mutation to a strict comparison survived
    /// until those two thresholds sat either side of the boundary.
    ///
    /// The first two states are proved by the log itself and not only by the report: a rewrite
    /// there removes three of four records, so the surviving count and the byte total say
    /// plainly whether it happened. The third cannot be proved that way -- a rewrite retaining
    /// every record writes the file back byte for byte -- which is why the field exists.
    #[test]
    fn a_sweep_rewrites_the_log_only_when_the_rewrite_is_worth_taking() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        for key in ["a", "b", "c"] {
            store
                .append_delta(9, vec![block_item(1, key, false)], Vec::new(), Some(2), None, false, true)
                .unwrap();
        }
        let meta_sequence = store
            .append_delta(9, Vec::new(), Vec::new(), Some(2), Some(MetaItem::default()), false, true)
            .unwrap();

        // 1. Reclaimable, but nowhere near a megabyte of it: the log is left exactly as it is.
        let held = store
            .gc_reflected_before_anchor(9, 2, meta_sequence, 1 << 20)
            .unwrap();
        assert!(held.rewrite_skipped, "a sweep this small must not rewrite the log");
        assert_eq!(held.records_removed, 0);
        assert_eq!(
            held.removable_records_before_budget, 3,
            "and it must still report what it COULD have removed, or the skip is unreadable"
        );
        assert!(
            held.reclaimable_bytes > 0,
            "the bytes it declined to reclaim are the reason it declined"
        );
        assert_eq!(held.bytes_after, held.bytes_before);
        assert_eq!(
            store.read_delta_records(9, 0).unwrap().len(),
            4,
            "every record is still there"
        );

        // 1b. One byte more than it can reclaim is still too much to ask: the near side of the
        //     boundary, without which "enough" could quietly mean "strictly more than enough".
        let short = store
            .gc_reflected_before_anchor(9, 2, meta_sequence, held.reclaimable_bytes + 1)
            .unwrap();
        assert!(
            short.rewrite_skipped,
            "one byte short of the threshold is short of the threshold"
        );

        // 2. The same log, the same records reclaimable, and a threshold it meets EXACTLY: it
        //    rewrites. Reaching the threshold is enough; it does not have to be exceeded.
        let swept = store
            .gc_reflected_before_anchor(9, 2, meta_sequence, held.reclaimable_bytes)
            .unwrap();
        assert!(
            !swept.rewrite_skipped,
            "a sweep that meets the threshold exactly must rewrite"
        );
        assert_eq!(swept.records_removed, 3);
        assert!(swept.bytes_after < swept.bytes_before);
        assert_eq!(
            swept.reclaimable_bytes, held.reclaimable_bytes,
            "the same log offers the same bytes either way -- only the decision changed"
        );
        assert_eq!(store.read_delta_records(9, 0).unwrap().len(), 1);

        // 3. Nothing left to reclaim: skipped even with the threshold turned off, because a
        //    rewrite that retains every record writes the file back byte for byte.
        let empty = store.gc_reflected_before_anchor(9, 2, meta_sequence, 0).unwrap();
        assert!(
            empty.rewrite_skipped,
            "a sweep with nothing to remove must not take a barrier for it"
        );
        assert_eq!(empty.removable_records_before_budget, 0);
        assert_eq!(empty.reclaimable_bytes, 0);
    }

    #[test]
    fn gc_reflected_before_anchor_keeps_unreflected_deltas_and_the_catalog_anchor() {
        // Content-based post-dump sweep: records whose WAL anchor the durable base already
        // reflects go; a delta a concurrent writer landed with a HIGHER anchor survives even
        // though it sits below the catalog anchor in the log, and the anchor record itself
        // (the load-time catalog seed) survives its own sweep.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        // seq 1: legacy whole-index line (no anchor; read by no load path -> reflected).
        store.append_index_bytes(7, &fixture_index("value1")).unwrap();
        // seq 2: delta reflected by the dump (WAL anchor 2 <= dump anchor 2).
        store
            .append_delta(7, vec![block_item(1, "covered", false)], Vec::new(), Some(2), None, false, true)
            .unwrap();
        // seq 3: concurrent delta landed after the dump serialized (WAL anchor 5 > 2).
        store
            .append_delta(7, vec![block_item(1, "racing", false)], Vec::new(), Some(5), None, false, true)
            .unwrap();
        // seq 4: the dump's folded catalog anchor.
        let meta = MetaItem {
            version: 1,
            start_wal_sequence: 2,
            timestamp_ms: 100,
            ..MetaItem::default()
        };
        let meta_sequence = store
            .append_delta(7, Vec::new(), Vec::new(), Some(2), Some(meta), false, true)
            .unwrap();

        let report = store.gc_reflected_before_anchor(7, 2, meta_sequence, 0).unwrap();
        assert_eq!(report.records_before, 4);
        assert_eq!(report.records_removed, 2, "the whole-index line and the covered delta go");
        assert!(report.bytes_after < report.bytes_before);

        let survivors = store.read_delta_records(7, 0).unwrap();
        assert_eq!(survivors.len(), 2);
        assert_eq!(
            survivors[0].items[0].block_ref_key, "racing",
            "the unreflected concurrent delta must survive the sweep"
        );
        assert!(
            survivors[1].meta.is_some(),
            "the folded catalog anchor must survive the sweep"
        );
        // Sequence continuity: the next append lands above the anchor record.
        let next = store
            .append_delta(7, vec![block_item(1, "later", false)], Vec::new(), Some(6), None, false, true)
            .unwrap();
        assert_eq!(next, meta_sequence + 1);
    }

    #[cfg(unix)]
    #[test]
    fn catalog_prefix_gc_scans_two_hundred_physical_frames_and_resumes_after_roll() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let log = LocalIndexLogStore::new(dir.path());
        for value in 1..=205u64 {
            let sequence = log.append_delta(
                7, vec![], vec![], Some(value), Some(restore_catalog(value)), false, true,
            ).unwrap();
            assert_eq!(sequence, value);
        }
        set_index_log_segment_bytes_for_test(Some(1));
        let (catalog_sequence, proof) = log.append_catalog_for_gc(7, restore_catalog(205), 205).unwrap();
        let proof = proof.expect("committed catalog");
        assert_eq!(catalog_sequence, 206);
        let PreparedCatalogPrefix::Scan(first) = log.prepare_catalog_prefix_gc(&proof, 200).unwrap()
        else { panic!("sealed prefix was not offered") };
        assert_eq!(first.frames_read, 200);
        assert!(matches!(log.adopt_catalog_prefix_gc(&proof, first).unwrap(), CatalogPrefixStep::Pending));
        // The 200 records this step read are truncated by the mark at once; the piece holding
        // them goes when the cursor reaches its end.
        assert_eq!(log.record_count(7).unwrap(), 6);

        let later = log.append_delta(
            7, vec![block_item(1, "late", false)], vec![], Some(206), None, false, true,
        ).unwrap();
        let PreparedCatalogPrefix::Scan(last) = log.prepare_catalog_prefix_gc(&proof, 200).unwrap()
        else { panic!("rolled catalog lost its retained identity") };
        assert_eq!(last.frames_read, 5);
        let CatalogPrefixStep::Removed(report) = log.adopt_catalog_prefix_gc(&proof, last).unwrap()
        else { panic!("verified piece was not retired") };
        assert_eq!(report.records_removed, 205);
        assert_eq!(report.dropped_segments, 1);
        assert_eq!(report.bytes_copied, 0);
        assert!(report.bytes_after < report.bytes_before);
        drop(proof);
        drop(log);

        let reopened = LocalIndexLogStore::new(dir.path());
        let records = reopened.read_delta_records(7, 0).unwrap();
        assert_eq!(records.iter().map(|record| record.sequence).collect::<Vec<_>>(), vec![206, later]);
        assert_eq!(reopened.latest_slab_catalog(7).unwrap(), Some(restore_catalog(205)));
        assert_eq!(records[1].items[0].block_ref_key, "late");
    }

    #[cfg(unix)]
    #[test]
    fn relocation_admission_keeps_budget_foreign_store_and_opaque_refusals_distinct() {
        for canonical in [true, false] {
            let _rolling = roll_at(0);
            let dir = tempfile::tempdir().unwrap();
            let log = LocalIndexLogStore::new(dir.path());
            let item = block_item(1, "relocated", false);
            let original = if canonical {
                log.append_relocation(7, vec![item.clone()], vec![item], vec![String::new()]).unwrap()
            } else {
                // A relocation-shaped record with metadata is not a pure move.
                log.append_delta_inner(7, vec![item.clone()], vec![], None,
                    Some(restore_catalog(10)), true.into(), true,
                    Relocation { from: vec![item], elements: vec![String::new()] }, None, None).unwrap()
            };
            assert!(original > 0);
            set_index_log_segment_bytes_for_test(Some(1));
            let (_, proof) = log.append_catalog_for_gc(7, restore_catalog(10), original).unwrap();
            let proof = proof.unwrap();
            let source = index_log_segment_paths(dir.path(), 7)[0].clone();
            let bytes = fs::read(&source).unwrap();
            assert!(matches!(log.prepare_catalog_prefix_gc(&proof, 0).unwrap(),
                PreparedCatalogPrefix::Blocked));
            let other_dir = tempfile::tempdir().unwrap();
            let other = LocalIndexLogStore::new(other_dir.path());
            assert!(matches!(other.prepare_catalog_prefix_gc(&proof, 200).unwrap(),
                PreparedCatalogPrefix::Blocked));
            let prepared = log.prepare_catalog_prefix_gc(&proof, 200).unwrap();
            assert!(if canonical {
                matches!(prepared, PreparedCatalogPrefix::NeedsRelocationProof)
            } else { matches!(prepared, PreparedCatalogPrefix::Blocked) });
            assert_eq!(fs::read(source).unwrap(), bytes);
        }
    }

    #[cfg(unix)]
    #[test]
    fn relocation_admission_validates_the_sequence_and_endpoint_before_requesting_a_sweep() {
        for fault in 0..4 {
            let _rolling = roll_at(0);
            let dir = tempfile::tempdir().unwrap();
            let log = LocalIndexLogStore::new(dir.path());
            if fault == 2 {
                log.append_delta(7, vec![block_item(1, "prior", false)], vec![], Some(1), None, false, true).unwrap();
            }
            let item = block_item(1, "moved", false);
            let moved = log.append_relocation(7, vec![item.clone()], vec![item], vec![String::new()]).unwrap();
            if fault == 3 {
                log.append_delta(7, vec![block_item(1, "tail", false)], vec![], Some(1), None, false, true).unwrap();
            }
            let cut = log.stats_without_rescan(7).last_sequence;
            set_index_log_segment_bytes_for_test(Some(1));
            let (_, proof) = log.append_catalog_for_gc(7, restore_catalog(10), cut).unwrap();
            let mut records: Vec<_> = log.read_delta_records(7, 0).unwrap().into_iter()
                .filter(|record| record.sequence <= cut).collect();
            let position = records.iter().position(|record| record.sequence == moved).unwrap();
            match fault {
                0 => records[position].sequence += 1,
                1 => records[position].sequence = 0,
                2 => records[position].sequence = records[position - 1].sequence,
                3 => records.retain(|record| record.sequence == moved),
                _ => unreachable!(),
            }
            assert!(is_relocation_record(&records[position.min(records.len() - 1)]));
            let bytes: Vec<u8> = records.iter().flat_map(|record| {
                crate::log_framing::encode_record(&encode_index_payload(record, INDEX_LOG_SHAPE_DELTA).unwrap())
            }).collect();
            let source = index_log_segment_paths(dir.path(), 7)[0].clone();
            fs::write(&source, &bytes).unwrap();
            // Re-census the actual changed extent, leaving its original sequence span intact.
            log.stream(7).lock().unwrap().sealed_catalog_inventory_verified = false;
            let error = log.prepare_catalog_prefix_gc(&proof.unwrap(), 200).err()
                .expect("malformed relocation must not request a fallback sweep");
            assert!(matches!(error, IndexLogError::Corruption(ref message) if message ==
                if fault == 3 { "sealed Index extent has no verified endpoint" }
                else { "sealed Index extent disagrees with its records" }), "{error:?}");
            assert_eq!(fs::read(source).unwrap(), bytes);
        }
    }

    #[cfg(unix)]
    #[test]
    fn catalog_prefix_gc_requires_successful_catalog_barrier_and_keeps_anchorless_updates() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let log = LocalIndexLogStore::new(dir.path());
        let original = log.append_delta(
            7, vec![block_item(1, "anchorless", true)], vec![], None, None, false, true,
        ).unwrap();
        set_index_log_segment_bytes_for_test(Some(1));
        FAIL_INDEX_APPEND_BARRIER.with(|fault| fault.set(true));
        assert!(log.append_catalog_for_gc(7, restore_catalog(10), original).is_err());
        let original_file = index_log_segment_paths(dir.path(), 7)[0].clone();
        let before = fs::read(&original_file).unwrap();
        let (_, proof) = log.append_catalog_for_gc(7, restore_catalog(10), original).unwrap();
        assert!(matches!(
            log.prepare_catalog_prefix_gc(&proof.unwrap(), 200).unwrap(),
            PreparedCatalogPrefix::Blocked
        ));
        assert_eq!(fs::read(&original_file).unwrap(), before);
        drop(log);

        let reopened = LocalIndexLogStore::new(dir.path());
        let records = reopened.read_delta_records(7, 0).unwrap();
        assert_eq!(records[0].sequence, original);
        assert!(records[0].items[0].deleted);
        assert_eq!(records[0].items[0].block_ref_key, "anchorless");
    }

    #[cfg(unix)]
    #[test]
    fn catalog_prefix_gc_releases_writer_during_decode_and_keeps_late_records() {
        use std::sync::mpsc;
        use std::time::Duration;

        let _rolling = roll_at(1);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let prior = store.append_delta(
            7, vec![block_item(1, "old", false)], vec![], Some(1), None, false, true,
        ).unwrap();
        let (catalog, authority) = store.append_catalog_for_gc(7, restore_catalog(1), prior).unwrap();
        let authority = Arc::new(authority.unwrap());

        let (parked_tx, parked_rx) = mpsc::sync_channel(1);
        let (release_tx, release_rx) = mpsc::sync_channel(1);
        let collector_store = store.clone();
        let scan_authority = Arc::clone(&authority);
        let scanner = std::thread::spawn(move || {
            catalog_prefix_gc::BEFORE_PREFIX_SCAN.with(|slot| {
                slot.replace(Some(Box::new(move || {
                    parked_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
                })));
            });
            collector_store.prepare_catalog_prefix_gc(&scan_authority, 200).unwrap()
        });
        parked_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        let (done_tx, done_rx) = mpsc::sync_channel(1);
        let writer_store = store.clone();
        let writer = std::thread::spawn(move || {
            let _rolling = roll_at(1);
            let late = writer_store.append_delta(
                7, vec![block_item(1, "late-after-cut", false)], vec![], Some(2), None, false, true,
            ).unwrap();
            let peer = writer_store.append_delta(
                8, vec![block_item(1, "peer", false)], vec![], Some(1), None, false, true,
            ).unwrap();
            done_tx.send((late, peer)).unwrap();
        });
        let completed = done_rx.recv_timeout(Duration::from_secs(5));
        release_tx.send(()).unwrap();
        let PreparedCatalogPrefix::Scan(round) = scanner.join().unwrap()
        else { panic!("GC did not scan the pinned prefix") };
        writer.join().unwrap();
        let (late, peer) = completed.expect("accepted write did not finish while GC was parked");
        let CatalogPrefixStep::Removed(report) = store.adopt_catalog_prefix_gc(&authority, round).unwrap()
        else { panic!("rolled, still-retained catalog should authorize the original cut") };
        assert_eq!(report.records_removed, 1);
        assert_eq!(report.bytes_copied, 0);
        drop(store);

        let reopened = LocalIndexLogStore::new(dir.path());
        let kept = reopened.read_delta_records(7, 0).unwrap();
        assert_eq!(kept.iter().map(|record| record.sequence).collect::<Vec<_>>(), vec![catalog, late]);
        assert_eq!(kept[1].items[0].block_ref_key, "late-after-cut");
        let peers = reopened.read_delta_records(8, 0).unwrap();
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].sequence, peer);
        assert_eq!(peers[0].items[0].block_ref_key, "peer");
    }

    #[cfg(unix)]
    #[test]
    fn catalog_prefix_gc_refuses_prepared_round_after_catalog_file_replacement() {
        let _rolling = roll_at(1);
        let dir = tempfile::tempdir().unwrap();
        let log = LocalIndexLogStore::new(dir.path());
        let prior = log.append_delta(
            7, vec![block_item(1, "keep-until-adopt", false)], vec![], Some(1), None, false, true,
        ).unwrap();
        let (_, authority) = log.append_catalog_for_gc(7, restore_catalog(1), prior).unwrap();
        let authority = authority.unwrap();
        let PreparedCatalogPrefix::Scan(round) = log.prepare_catalog_prefix_gc(&authority, 200).unwrap()
        else { panic!("sealed prefix was not offered") };
        let path = index_log_path(dir.path(), 7);
        let replacement = path.with_extension("fixture-replacement");
        fs::copy(&path, &replacement).unwrap();
        fs::rename(&replacement, path).unwrap();
        assert!(matches!(log.adopt_catalog_prefix_gc(&authority, round).unwrap(), CatalogPrefixStep::Stale));
        assert_eq!(log.read_delta_records(7, 0).unwrap().len(), 2);
    }

    #[cfg(unix)]
    #[test]
    fn reclaim_reuses_the_verified_sealed_inventory_after_roll_and_reopens() {
        let _rolling = roll_at(1);
        for reflect in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalIndexLogStore::new(dir.path());
            let append = |key, anchor| {
                store.append_delta(
                    7, vec![block_item(1, key, false)], Vec::new(), Some(anchor), None, false, true,
                ).unwrap()
            };
            let first = append("covered", 2);
            // Capture the cutoff before a newer WAL generation lands in a later piece.
            let cutoff = append("retained-before-roll", 5);
            let newer = append("newer-generation", 9);
            let active = index_log_path(dir.path(), 7);
            let active_before = fs::read(&active).unwrap();
            let first_gate = store.gate_summary(7, cutoff);
            assert_eq!(first_gate.removable_records, 1);
            let listings = probe::dir_listings();

            let report = if reflect {
                store.gc_reflected_before_anchor(7, 2, cutoff, 0)
            } else {
                store.gc_before_sequence_limited(7, cutoff, 1)
            }.unwrap();

            assert_eq!(report.dropped_segments, 1);
            assert_eq!(report.records_removed, 1);
            assert!(report.bytes_before > report.bytes_after);
            assert_eq!(report.bytes_after, report.bytes_before - report.dropped_segment_bytes);
            assert_eq!(report.bytes_copied, 0);
            assert_eq!(probe::dir_listings(), listings + 1);
            assert_eq!(fs::read(&active).unwrap(), active_before);
            for _ in 0..2 {
                let gate = store.gate_summary(7, cutoff);
                assert_eq!(gate.removable_records, 0);
                assert_eq!(gate.bytes, report.bytes_after);
            }
            assert_eq!(probe::dir_listings(), listings + 1);

            let last = append("after-reclaim-roll", 10);
            assert!(first < cutoff && newer + 1 == last);
            let before_gate = probe::dir_listings();
            assert_eq!(store.gate_summary(7, cutoff).records, 3);
            assert_eq!(probe::dir_listings(), before_gate);

            drop(store);
            let reopened = LocalIndexLogStore::new(dir.path());
            let rows = reopened.read_delta_records(7, 0).unwrap().into_iter()
                .map(|record| (record.sequence, record.items[0].block_ref_key.clone()))
                .collect::<Vec<_>>();
            assert_eq!(rows, vec![
                (cutoff, "retained-before-roll".into()),
                (newer, "newer-generation".into()),
                (last, "after-reclaim-roll".into()),
            ]);
        }
    }

    #[test]
    fn reclaim_durable_sealed_prefix_on_one_stream_allows_peer_progress() {
        use std::sync::mpsc;
        use std::time::Duration;
        let _rolling = roll_at(1);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let first = store.append_delta(
            7, vec![block_item(1, "covered", false)], Vec::new(), Some(2), None, false, true,
        ).unwrap();
        let cutoff = store.append_delta(
            7, vec![block_item(1, "retained", false)], Vec::new(), Some(3), None, false, true,
        ).unwrap();
        let (parked_tx, parked_rx) = mpsc::sync_channel(1);
        let (release_tx, release_rx) = mpsc::sync_channel(1);
        let collector_store = store.clone();
        let gc = std::thread::spawn(move || {
            BEFORE_INDEX_GC_PREFIX_SYNC.with(|slot| {
                slot.replace(Some(Box::new(move || {
                    parked_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
                })));
            });
            collector_store.gc_before_sequence_limited(7, cutoff, 1).unwrap()
        });
        parked_rx.recv_timeout(Duration::from_secs(30)).unwrap();

        let (done_tx, done_rx) = mpsc::sync_channel(1);
        let peer_store = store.clone();
        let peer = std::thread::spawn(move || {
            let sequence = peer_store.append_delta(
                8, vec![block_item(1, "peer", false)], Vec::new(), Some(1), None, false, true,
            ).unwrap();
            done_tx.send(sequence).unwrap();
        });
        let peer_sequence = done_rx.recv_timeout(Duration::from_secs(5));
        release_tx.send(()).unwrap();
        let report = gc.join().unwrap();
        peer.join().unwrap();
        assert_eq!(peer_sequence.unwrap(), 1, "peer did not finish while reclaim was parked");
        assert_eq!(report.dropped_segments, 1);
        assert_eq!(report.records_removed, 1);
        assert_eq!(cutoff, first + 1);
        drop(store);

        let reopened = LocalIndexLogStore::new(dir.path());
        for (shard, expected_sequence, key) in [(7, cutoff, "retained"), (8, 1, "peer")] {
            let records = reopened.read_delta_records(shard, 0).unwrap();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].sequence, expected_sequence);
            assert_eq!(records[0].items[0].block_ref_key, key);
        }
    }

    #[test]
    fn reclaim_repeats_the_active_removal_cap_to_exact_retained_suffix() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        for row in 1..=13 {
            let sequence = store.append_delta(
                7, vec![block_item(1, &format!("key-{row}"), false)], Vec::new(),
                Some(row), None, false, true,
            ).unwrap();
            assert_eq!(sequence, row);
        }
        let expected_suffix = store.read_delta_records(7, 0).unwrap().split_off(10);

        for (removed, exhausted) in [(4, true), (4, true), (2, false)] {
            let report = store.gc_before_sequence_limited(7, 11, 4).unwrap();
            assert_eq!(report.records_removed, removed);
            assert_eq!(report.budget_exhausted, exhausted);
            assert_eq!(report.dropped_segments, 0);
            assert!(report.bytes_before > report.bytes_after);
        }
        let idle = store.gc_before_sequence_limited(7, 11, 4).unwrap();
        assert_eq!((idle.records_removed, idle.bytes_copied), (0, 0));
        assert!(idle.rewrite_skipped);
        drop(store);

        let reopened = LocalIndexLogStore::new(dir.path());
        assert_eq!(reopened.read_delta_records(7, 0).unwrap(), expected_suffix);
    }

    #[test]
    fn reflected_sealed_prefix_syncs_completed_unlinks_and_retries_only_the_suffix() {
        let _rolling = roll_at(1);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let append = |name, anchor| {
            store.append_delta(
                7, vec![block_item(1, name, false)], Vec::new(), Some(anchor),
                None, false, true,
            ).unwrap()
        };
        let first = append("first", 2);
        let second = append("second", 2);
        let pinned = append("pinned", 2);
        let active = append("active", 3);
        let active_path = index_log_path(dir.path(), 7);
        let active_before = fs::read(&active_path).unwrap();
        let mut attempts = 0;
        let mut synced = false;
        let inventory = IndexGcInventory::capture(dir.path(), 7);
        let result = inventory.unlink_prefix(
            |_, span| span.end <= pinned && span.max_applied_wal <= 2,
            |path| {
                attempts += 1;
                if attempts == 2 {
                    return Err(std::io::Error::other("injected second unlink failure"));
                }
                fs::remove_file(path)
            },
            |path| {
                synced = true;
                sync_parent_dir_observed(path)
            },
        );
        assert!(result.unwrap_err().to_string().contains("injected second unlink failure"));
        assert_eq!(attempts, 2);
        assert!(synced);
        assert_eq!(fs::read(&active_path).unwrap(), active_before);
        drop(store);
        let reopened = LocalIndexLogStore::new(dir.path());
        let sequences = || reopened.read_delta_records(7, 0).unwrap()
            .into_iter().map(|record| record.sequence).collect::<Vec<_>>();
        assert_eq!(sequences(), vec![second, pinned, active]);
        assert!(first < second);
        assert_eq!(reopened.gc_reflected_before_anchor(7, 2, pinned, 0).unwrap().dropped_segments, 1);
        assert_eq!(sequences(), vec![pinned, active]);
        assert_eq!(fs::read(&active_path).unwrap(), active_before);
    }

    #[test]
    fn relocation_capture_reclaims_only_the_captured_prefix() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let append_move = |key: &str| {
            store.append_relocation(
                7,
                vec![block_item(1, key, false)],
                vec![block_item(2, key, false)],
                vec![String::new()],
            ).unwrap()
        };
        let captured_sequence = append_move("captured");
        let mut folded = Vec::new();
        let capture = store.capture_checkpoint_relocations(7, 2, |record| {
            folded.push(record.sequence);
        }).unwrap();
        assert_eq!(folded, vec![captured_sequence]);
        assert_eq!(capture.through_sequence(), captured_sequence);
        let late_sequence = append_move("late");
        let meta_sequence = store.append_delta(
            7, Vec::new(), Vec::new(), Some(2), Some(MetaItem::default()), false, true,
        ).unwrap();
        let report = store.gc_reflected_after_relocations(
            7, 2, meta_sequence, 0, &capture,
        ).unwrap();
        assert_eq!(report.records_removed, 1, "{report:?}");
        let survivors = store.read_delta_records(7, 0).unwrap();
        assert_eq!(survivors.iter().map(|record| record.sequence).collect::<Vec<_>>(),
            vec![late_sequence, meta_sequence]);
    }

    #[test]
    fn relocation_capture_unlinks_sealed_moves() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store.append_relocation(
            7, vec![block_item(1, "moved", false)],
            vec![block_item(2, "moved", false)], vec![String::new()],
        ).unwrap();
        let active_len = index_log_path(dir.path(), 7).metadata().unwrap().len();
        set_index_log_segment_bytes_for_test(Some(active_len));
        store.append_delta(7, Vec::new(), Vec::new(), Some(2), None, false, true).unwrap();
        let capture = store.capture_checkpoint_relocations(7, 2, |_| {}).unwrap();
        assert_eq!(capture.pieces.len(), 1);
        assert_eq!(capture.pieces[0].span.max_applied_wal, INDEX_SEGMENT_UNREFLECTED);
        let meta_sequence = store.append_delta(
            7, Vec::new(), Vec::new(), Some(2), Some(MetaItem::default()), false, true,
        ).unwrap();
        let report = store.gc_reflected_after_relocations(
            7, 2, meta_sequence, 0, &capture,
        ).unwrap();
        assert!(report.records_removed >= 1, "{report:?}");
        assert!(report.dropped_segments >= 1, "{report:?}");
        assert!(!capture.pieces[0].path.exists());
        assert!(store.read_delta_records(7, 0).unwrap().iter()
            .all(|record| record.relocated_from.is_empty()));
    }

    #[test]
    fn relocation_capture_preserves_unknown_content_and_later_wal() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store.append_relocation(
            7, vec![block_item(1, "moved", false)],
            vec![block_item(2, "moved", false)], vec![String::new()],
        ).unwrap();
        let unknown = store.append_delta(
            7, Vec::new(), vec![serde_json::json!({"key": "expired"}).into()],
            None, None, false, true,
        ).unwrap();
        let later_wal = store.append_delta(
            7, vec![block_item(1, "newer", false)], Vec::new(), Some(9), None, false, true,
        ).unwrap();
        let active_len = index_log_path(dir.path(), 7).metadata().unwrap().len();
        set_index_log_segment_bytes_for_test(Some(active_len));
        store.append_delta(7, Vec::new(), Vec::new(), Some(2), None, false, true).unwrap();
        let capture = store.capture_checkpoint_relocations(7, 2, |_| {}).unwrap();
        assert_eq!(capture.pieces.len(), 1);
        let meta_sequence = store.append_delta(
            7, Vec::new(), Vec::new(), Some(2), Some(MetaItem::default()), false, true,
        ).unwrap();
        let report = store.gc_reflected_after_relocations(
            7, 2, meta_sequence, 0, &capture,
        ).unwrap();
        assert_eq!(report.dropped_segments, 0, "{report:?}");
        let survivors = store.read_delta_records(7, 0).unwrap();
        assert!(survivors.iter().any(|record| record.sequence == unknown));
        assert!(survivors.iter().any(|record| record.sequence == later_wal));
    }

    #[test]
    fn relocation_capture_rejects_other_store_and_replaced_piece() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store.append_relocation(
            7, vec![block_item(1, "moved", false)],
            vec![block_item(2, "moved", false)], vec![String::new()],
        ).unwrap();
        let active_len = index_log_path(dir.path(), 7).metadata().unwrap().len();
        set_index_log_segment_bytes_for_test(Some(active_len));
        store.append_delta(7, Vec::new(), Vec::new(), Some(2), None, false, true).unwrap();
        let capture = store.capture_checkpoint_relocations(7, 2, |_| {}).unwrap();
        let piece = &capture.pieces[0];
        assert!(capture.reflects_piece(&piece.path, piece.span, 2));
        let replacement = piece.path.with_extension("replacement");
        std::fs::copy(&piece.path, &replacement).unwrap();
        std::fs::rename(&replacement, &piece.path).unwrap();
        assert!(!capture.reflects_piece(&piece.path, piece.span, 2));
        let other = LocalIndexLogStore::new(dir.path());
        assert!(other.gc_reflected_after_relocations(7, 2, 100, 0, &capture).is_err());
        assert!(store.gc_reflected_after_relocations(8, 2, 100, 0, &capture).is_err());
    }

    #[test]
    fn relocation_capture_yields_to_appends_and_excludes_the_late_tail() {
        use std::sync::mpsc;
        use std::time::Duration;

        for (rotate, sealed_first) in [(false, false), (true, false), (false, true), (true, true)] {
            let _rolling = roll_at(0);
            let dir = tempfile::tempdir().unwrap();
            let store = LocalIndexLogStore::new(dir.path());
            let key = "captured".repeat(16 * 1024);
            let first = store.append_relocation(
                7, vec![block_item(1, &key, false)], vec![block_item(2, &key, false)],
                vec![String::new()],
            ).unwrap();
            assert!(index_log_path(dir.path(), 7).metadata().unwrap().len()
                > 64 * 1024);
            let cutoff = if sealed_first {
                set_index_log_segment_bytes_for_test(Some(1));
                let sequence = store.append_relocation(
                    7, vec![block_item(1, "initial-active", false)],
                    vec![block_item(2, "initial-active", false)], vec![String::new()],
                ).unwrap();
                set_index_log_segment_bytes_for_test(Some(0));
                sequence
            } else { first };
            let (started_tx, started_rx) = mpsc::sync_channel(1);
            let (release_tx, release_rx) = mpsc::sync_channel(1);
            let capturing = store.clone();
            let worker = std::thread::spawn(move || {
                let mut folded = Vec::new();
                let mut started = Some(started_tx);
                let result = capturing.capture_checkpoint_relocations(7, 2, |record| {
                    folded.push(record.sequence);
                    if let Some(sender) = started.take() {
                        sender.send(()).unwrap();
                        release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
                    }
                });
                result.map(|capture| (capture, folded))
            });
            started_rx.recv_timeout(Duration::from_secs(30)).unwrap();
            let (appended_tx, appended_rx) = mpsc::sync_channel(1);
            let appending = store.clone();
            let writer = std::thread::spawn(move || {
                let _rolling = roll_at(if rotate { 1 } else { 0 });
                let sequence = appending.append_relocation(
                    7, vec![block_item(1, "late", false)],
                    vec![block_item(2, "late", false)], vec![String::new()],
                ).unwrap();
                appended_tx.send(sequence).unwrap();
                sequence
            });
            let completed_before_release = appended_rx.recv_timeout(Duration::from_secs(5));
            release_tx.send(()).unwrap();
            let (capture, folded) = worker.join().unwrap().unwrap();
            let late = writer.join().unwrap();
            assert!(completed_before_release.is_ok(),
                "append waited for model folding; rotate={rotate}, sealed_first={sealed_first}");
            assert_eq!(folded, if sealed_first { vec![first, cutoff] } else { vec![first] });
            assert_eq!(capture.through_sequence(), cutoff);
            assert!(late > capture.through_sequence());
            let meta = store.append_delta(
                7, Vec::new(), Vec::new(), Some(2), Some(MetaItem::default()), false, true,
            ).unwrap();
            store.gc_reflected_after_relocations(7, 2, meta, 0, &capture).unwrap();
            assert!(store.read_delta_records(7, 0).unwrap().iter()
                .any(|record| record.sequence == late));
        }
    }

    #[test]
    fn relocation_capture_propagates_a_failed_queued_write_before_folding() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store.append_relocation(
            7, vec![block_item(1, "moved", false)],
            vec![block_item(2, "moved", false)], vec![String::new()],
        ).unwrap();
        let _queued = group_write_in_test(true);
        let _inactive = flusher_in_test(false);
        assert_eq!(store.append_delta(
            7, vec![block_item(1, "queued", false)], Vec::new(), Some(5), None, true, false,
        ).unwrap(), 2);
        FAIL_NEXT_FRAME_WRITE.with(|fault| fault.set(true));
        let mut folded = 0;
        assert!(store.capture_checkpoint_relocations(7, 2, |_| folded += 1).is_err());
        assert_eq!(folded, 0, "an incomplete flush cannot establish a capture cutoff");
        let capture = store.capture_checkpoint_relocations(7, 2, |_| folded += 1).unwrap();
        assert_eq!(folded, 1);
        assert_eq!(capture.through_sequence(), 2);
        assert_eq!(store.read_delta_records(7, 0).unwrap().iter()
            .map(|record| record.sequence).collect::<Vec<_>>(), [1, 2]);
    }

    #[test]
    fn relocation_capture_rejects_a_sealed_piece_beyond_its_cutoff() {
        let _rolling = roll_at(1);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        for key in ["first", "second"] {
            store.append_relocation(
                7, vec![block_item(1, key, false)], vec![block_item(2, key, false)],
                vec![String::new()],
            ).unwrap();
        }
        store.append_delta(
            7, Vec::new(), Vec::new(), Some(2), Some(MetaItem::default()), false, true,
        ).unwrap();
        assert_eq!(index_log_segment_paths(dir.path(), 7).iter()
            .filter_map(|path| sealed_index_log_span(path, 7)).count(), 2);
        store.stream(7).lock().unwrap().last_sequence_by_shard.insert(7, 1);
        assert!(matches!(store.capture_checkpoint_relocations(7, 2, |_| {}),
            Err(IndexLogError::Corruption(_))));
    }

    /// An anchor-less delta that still carries content must SURVIVE the post-dump sweep.
    ///
    /// The sweep read a missing anchor as anchor 0 and 0 is at or below every anchor, so a delta
    /// written while `shard.applied_wal_sequence` was still `None` -- which is what the expiry
    /// round writes when it reaches its checkpoint under WAL replay -- was removed although the
    /// dumped base reflects none of it. Its key-states are the only record of those expiries in
    /// the delta stream, so the fold would then restore what the round deleted.
    ///
    /// Both halves are asserted separately: the content-bearing anchor-less record stays, AND
    /// the reflected record still goes. Asserting only the first would pass just as well against
    /// a sweep that had stopped removing anything at all.
    #[test]
    fn an_anchor_less_delta_that_carries_content_survives_the_post_dump_sweep() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        // seq 1: reflected by the dump (anchor 2 <= dump anchor 2). Must GO.
        store
            .append_delta(3, vec![block_item(1, "covered", false)], Vec::new(), Some(2), None, false, true)
            .unwrap();
        // seq 2: no anchor at all, and it carries block items. Must STAY.
        store
            .append_delta(3, vec![block_item(1, "anchorless", false)], Vec::new(), None, None, false, true)
            .unwrap();
        // seq 3: no anchor, no items -- key-states only, which is the shape the expiry round
        // writes. Must STAY: those key-states are the tombstones.
        store
            .append_delta(
                3,
                Vec::new(),
                vec![serde_json::json!({"key": "expired"}).into()],
                None,
                None,
                false,
                true,
            )
            .unwrap();
        // seq 4: the dump's folded catalog anchor, above the removal window.
        let meta_sequence = store
            .append_delta(3, Vec::new(), Vec::new(), Some(2), Some(MetaItem::default()), false, true)
            .unwrap();

        let report = store.gc_reflected_before_anchor(3, 2, meta_sequence, 0).unwrap();
        // The denominator, with a floor: a sweep over an empty log would pass everything below.
        assert_eq!(report.records_before, 4, "denominator: {report:?}");
        assert_eq!(
            report.records_removed, 1,
            "only the reflected record may go: {report:?}"
        );
        assert_eq!(report.records_after, 3, "{report:?}");

        let survivors = store.read_delta_records(3, 0).unwrap();
        assert_eq!(survivors.len(), 3, "{survivors:?}");
        // HALF ONE: the anchor-less record carrying items is still there.
        assert!(
            survivors
                .iter()
                .any(|record| record.items.iter().any(|item| item.block_ref_key == "anchorless")),
            "an anchor-less delta carrying items was swept: {survivors:?}"
        );
        // HALF TWO: the anchor-less record carrying only key-states is still there.
        assert!(
            survivors
                .iter()
                .any(|record| !record.key_states.is_empty()),
            "an anchor-less delta carrying key-states was swept: {survivors:?}"
        );
        // HALF THREE, the control: the reflected record really did go, so this is not a sweep
        // that has simply stopped sweeping.
        assert!(
            !survivors
                .iter()
                .any(|record| record.items.iter().any(|item| item.block_ref_key == "covered")),
            "the reflected delta must still be removed: {survivors:?}"
        );
    }

    /// The positive control for the clause above: an anchor-less record that carries NOTHING the
    /// fold would apply is still removed, in both spellings a whole-index record has.
    #[test]
    fn an_anchor_less_record_with_no_content_is_still_swept() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        // seq 1: a whole-index line, which is anchor-less by construction.
        store.append_index_bytes(8, &fixture_index("value1")).unwrap();
        // seq 2: a delta record with no anchor and no content.
        store
            .append_delta(8, Vec::new(), Vec::new(), None, None, false, true)
            .unwrap();
        // seq 3: the catalog anchor.
        let meta_sequence = store
            .append_delta(8, Vec::new(), Vec::new(), Some(1), Some(MetaItem::default()), false, true)
            .unwrap();

        let report = store.gc_reflected_before_anchor(8, 1, meta_sequence, 0).unwrap();
        assert_eq!(report.records_before, 3, "denominator: {report:?}");
        assert_eq!(
            report.records_removed, 2,
            "an anchor-less record holding nothing the fold applies must still go: {report:?}"
        );
        assert_eq!(report.records_after, 1, "{report:?}");
    }

    /// THE INSTRUMENT. A sealed piece made only of anchor-less deltas is unlinked WHOLE.
    ///
    /// #1832 fixed this reasoning inside the record walk: `applied_wal_sequence.unwrap_or(0)`
    /// read a missing anchor as anchor 0, which is at or below every anchor, so an anchor-less
    /// record was classified reflected and removed. The piece NAME is built from a max over the
    /// same `unwrap_or(0)`, so a piece holding nothing but anchor-less deltas names 0 -- and the
    /// post-dump sweep unlinks it without ever opening it, which the record walk can no longer
    /// reach to save.
    ///
    /// The records here are the shape the expiry round writes when it reaches its checkpoint
    /// under WAL replay: no items, key-states only, no anchor. Those key-states are the only
    /// description of the round's deletions in the delta stream.
    #[test]
    fn a_sealed_piece_of_anchor_less_deltas_is_unlinked_without_being_read() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        // 24 expiry-shape checkpoints: no items, no anchor, one key-state each.
        const ROUNDS: usize = 24;
        for round in 0..ROUNDS {
            store
                .append_delta(
                    3,
                    Vec::new(),
                    vec![serde_json::json!({ "key": format!("expired-{round:03}") }).into()],
                    None,
                    None,
                    false,
                    true,
                )
                .unwrap();
        }
        // Seal them into pieces: roll at the length they already occupy, so the next append
        // starts a fresh piece and everything written so far is sealed behind it.
        let active_len = index_log_path(dir.path(), 3)
            .metadata()
            .unwrap()
            .len();
        assert!(active_len > 0, "fixture wrote nothing");
        set_index_log_segment_bytes_for_test(Some(active_len));
        // The dump's folded catalog anchor, which lands in the new active piece.
        let meta_sequence = store
            .append_delta(
                3,
                Vec::new(),
                Vec::new(),
                Some(9),
                Some(MetaItem::default()),
                false,
                true,
            )
            .unwrap();

        // DENOMINATOR, with a vacuity floor: there must be a sealed piece for this to be about
        // anything, and it must name anchor 0.
        let sealed: Vec<IndexSegmentSpan> = index_log_segment_paths(dir.path(), 3)
            .iter()
            .filter_map(|path| sealed_index_log_span(path, 3))
            .collect();
        assert_eq!(sealed.len(), 1, "fixture must seal exactly one piece: {sealed:?}");
        // Not one record in the piece carries an anchor, so a max over `unwrap_or(0)` named it
        // 0 -- at or below every anchor, which is what made it look reflected. It must now name
        // the saturated anchor instead.
        assert_eq!(
            sealed[0].max_applied_wal, INDEX_SEGMENT_UNREFLECTED,
            "a piece of nothing but anchor-less content must name an anchor no dump reaches: \
             {sealed:?}"
        );

        let report = store.gc_reflected_before_anchor(3, 9, meta_sequence, 0).unwrap();

        let survivors = store.read_delta_records(3, 0).unwrap();
        let tombstones = survivors
            .iter()
            .filter(|record| !record.key_states.is_empty())
            .count();
        // HALF ONE: every expiry checkpoint is still there. The dumped base reflects none of
        // them -- they carry no anchor at all -- so none of them may go.
        assert_eq!(
            tombstones, ROUNDS,
            "a sealed piece of anchor-less expiry checkpoints was unlinked whole: \
             {tombstones} of {ROUNDS} survive, report {report:?}"
        );
        // HALF TWO, asserted separately: the sweep still reports honestly about what it did.
        // A sweep that had simply stopped removing anything would pass half one alone.
        assert_eq!(
            report.dropped_segments, 0,
            "no piece here is provably reflected: {report:?}"
        );
    }

    /// The positive control for the instrument above: a sealed piece that IS provably reflected
    /// is still unlinked whole, and still without being read.
    ///
    /// Without this, a sweep that had stopped dropping pieces at all would pass the test above.
    #[test]
    fn a_sealed_piece_the_dump_reflects_is_still_unlinked_whole() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        const RECORDS: usize = 12;
        for value in 0..RECORDS {
            store
                .append_delta(
                    4,
                    vec![block_item(1, &format!("covered-{value:03}"), false)],
                    Vec::new(),
                    Some(2),
                    None,
                    false,
                    true,
                )
                .unwrap();
        }
        let active_len = index_log_path(dir.path(), 4).metadata().unwrap().len();
        set_index_log_segment_bytes_for_test(Some(active_len));
        let meta_sequence = store
            .append_delta(
                4,
                Vec::new(),
                Vec::new(),
                Some(2),
                Some(MetaItem::default()),
                false,
                true,
            )
            .unwrap();
        let sealed: Vec<IndexSegmentSpan> = index_log_segment_paths(dir.path(), 4)
            .iter()
            .filter_map(|path| sealed_index_log_span(path, 4))
            .collect();
        assert_eq!(sealed.len(), 1, "fixture must seal exactly one piece: {sealed:?}");
        assert_eq!(sealed[0].max_applied_wal, 2, "{sealed:?}");

        let report = store.gc_reflected_before_anchor(4, 2, meta_sequence, 0).unwrap();
        assert_eq!(
            report.dropped_segments, 1,
            "a piece every record of which the dump reflects must still go: {report:?}"
        );
        let survivors = store.read_delta_records(4, 0).unwrap();
        assert!(
            !survivors
                .iter()
                .any(|record| record.items.iter().any(|item| item.block_ref_key.starts_with("covered-"))),
            "the reflected piece was kept: {survivors:?}"
        );
    }

    /// The piece NAME cannot see an anchor-less record that shares a piece with anchored ones.
    ///
    /// This is why "never unlink a piece whose name says 0" does not close the hole. The name
    /// carries a MAX over `unwrap_or(0)`, and 0 loses every max it takes part in -- so a single
    /// anchored record anywhere in the piece hides every anchor-less one beside it, and the piece
    /// names a number the dump reflects.
    #[test]
    fn an_anchor_less_record_is_hidden_by_any_anchored_record_in_the_same_piece() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        // PIECE ONE: reflected through and through. The control -- it must still go.
        store
            .append_delta(6, vec![block_item(1, "alone", false)], Vec::new(), Some(2), None, false, true)
            .unwrap();
        let first_len = index_log_path(dir.path(), 6).metadata().unwrap().len();
        set_index_log_segment_bytes_for_test(Some(first_len));
        // PIECE TWO: an anchored record AND an anchor-less one carrying the round's tombstones.
        store
            .append_delta(6, vec![block_item(1, "mixed", false)], Vec::new(), Some(2), None, false, true)
            .unwrap();
        set_index_log_segment_bytes_for_test(Some(0));
        store
            .append_delta(
                6,
                Vec::new(),
                vec![serde_json::json!({ "key": "hidden-tombstone" }).into()],
                None,
                None,
                false,
                true,
            )
            .unwrap();
        let second_len = index_log_path(dir.path(), 6).metadata().unwrap().len();
        set_index_log_segment_bytes_for_test(Some(second_len));
        let meta_sequence = store
            .append_delta(6, Vec::new(), Vec::new(), Some(2), Some(MetaItem::default()), false, true)
            .unwrap();

        let sealed: Vec<IndexSegmentSpan> = index_log_segment_paths(dir.path(), 6)
            .iter()
            .filter_map(|path| sealed_index_log_span(path, 6))
            .collect();
        assert_eq!(sealed.len(), 2, "fixture must seal two pieces: {sealed:?}");
        // THE FIXTURE'S WHOLE POINT. The mixed piece holds one record anchored at 2, so a max
        // over `unwrap_or(0)` named the piece 2 -- a number this very dump reflects, identical to
        // the name of the piece beside it that really IS reflected. Nothing about that name said
        // an anchor-less record was in there, which is why "decline to unlink a piece naming 0"
        // does not reach this: the piece does not name 0.
        assert_eq!(
            sealed[0].max_applied_wal, 2,
            "fixture: the reflected piece names the anchor the dump reaches: {sealed:?}"
        );
        assert_eq!(
            sealed[1].max_applied_wal, INDEX_SEGMENT_UNREFLECTED,
            "a piece holding an anchor-less record must say so however many anchored records \
             sit beside it: {sealed:?}"
        );

        let report = store.gc_reflected_before_anchor(6, 2, meta_sequence, 0).unwrap();
        let survivors = store.read_delta_records(6, 0).unwrap();
        // HALF ONE: the hidden tombstone survives.
        assert!(
            survivors.iter().any(|record| !record.key_states.is_empty()),
            "an anchor-less record sharing a piece with an anchored one was unlinked: \
             {survivors:?}, report {report:?}"
        );
        // HALF TWO, separately: the piece that really is reflected still goes, so this is not a
        // sweep that has stopped unlinking.
        assert_eq!(
            report.dropped_segments, 1,
            "exactly the provably reflected piece may go: {report:?}"
        );
        assert!(
            !survivors
                .iter()
                .any(|record| record.items.iter().any(|item| item.block_ref_key == "alone")),
            "the reflected piece was kept: {survivors:?}"
        );
    }

    /// The name a piece gets when nothing can reflect it is one an OLDER binary still parses.
    ///
    /// This is the whole argument for saturating the existing field instead of adding a fourth
    /// one. A fourth field fails `sealed_index_log_span`'s "no more parts" check on a binary that
    /// predates it, and a piece whose name does not parse is not stale -- it is absent from
    /// `index_log_segment_paths`, so it is neither read, nor folded, nor reclaimed. This asserts
    /// the shape the old parser requires: the same three fields, each the same width.
    #[test]
    fn an_unreflectable_piece_keeps_the_name_shape_an_older_binary_parses() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store
            .append_delta(
                2,
                Vec::new(),
                vec![serde_json::json!({ "key": "tombstone" }).into()],
                None,
                None,
                false,
                true,
            )
            .unwrap();
        let len = index_log_path(dir.path(), 2).metadata().unwrap().len();
        set_index_log_segment_bytes_for_test(Some(len));
        store
            .append_delta(2, Vec::new(), Vec::new(), Some(4), None, false, true)
            .unwrap();

        let sealed: Vec<PathBuf> = index_log_segment_paths(dir.path(), 2)
            .into_iter()
            .filter(|path| sealed_index_log_span(path, 2).is_some())
            .collect();
        assert_eq!(sealed.len(), 1, "fixture must seal one piece: {sealed:?}");
        let name = sealed[0].file_name().unwrap().to_str().unwrap().to_string();
        let middle = name
            .strip_prefix("shard-2.indexlog.")
            .and_then(|rest| rest.strip_suffix(&format!(".{INDEX_LOG_SUFFIX}")))
            .unwrap_or_else(|| panic!("unexpected piece name: {name}"));
        let fields: Vec<&str> = middle.split('-').collect();
        // HALF ONE: the shape the old parser requires -- three fields, each 20 digits.
        assert_eq!(fields.len(), 3, "a fourth field would make this piece invisible: {name}");
        assert!(
            fields.iter().all(|field| field.len() == 20 && field.bytes().all(|b| b.is_ascii_digit())),
            "every field must stay a 20-digit number: {name}"
        );
        // HALF TWO, asserted separately: the field actually carries the saturated anchor, so an
        // old binary asking `max_applied_wal > wal_anchor` declines to unlink it exactly as the
        // new one does. Half one would pass just as well against a piece named with a real
        // anchor, which is the bug.
        let span = sealed_index_log_span(&sealed[0], 2).unwrap();
        assert_eq!(
            span.max_applied_wal, INDEX_SEGMENT_UNREFLECTED,
            "an unreflectable piece must name the saturated anchor: {name}"
        );
        assert_eq!(fields[2], format!("{:020}", u64::MAX), "{name}");
    }

    /// How many pieces in a store name anchor 0, and what "never unlink a piece naming 0" costs.
    ///
    /// Printed with its denominator. The answer decides whether the cheap conservative sweep is
    /// a fix or a refusal to reclaim: a whole-index record carries no anchor BY CONSTRUCTION, so
    /// a log written in that shape names 0 in every piece -- and that shape is exactly the
    /// legacy one the sweep exists to reclaim.
    #[test]
    fn how_many_sealed_pieces_name_anchor_zero() {
        // Enough records that both shapes roll several times at the 64 KiB default -- a shape
        // that seals no piece measures nothing, which the floor below enforces rather than
        // prints.
        const RECORDS: usize = 6_000;
        let mut reported = 0usize;
        for (label, anchored) in [("anchored deltas", true), ("whole-index records", false)] {
            let _rolling = roll_at(DEFAULT_INDEX_LOG_SEGMENT_BYTES);
            let dir = tempfile::tempdir().unwrap();
            let store = LocalIndexLogStore::new(dir.path());
            for value in 0..RECORDS {
                if anchored {
                    store
                        .append_delta(
                            5,
                            vec![block_item(1, &format!("k{value:04}"), false)],
                            Vec::new(),
                            Some(value as u64 + 1),
                            None,
                            false,
                            true,
                        )
                        .unwrap();
                } else {
                    store
                        .append_index_bytes(5, &fixture_index(value))
                        .unwrap();
                }
            }
            let sealed: Vec<IndexSegmentSpan> = index_log_segment_paths(dir.path(), 5)
                .iter()
                .filter_map(|path| sealed_index_log_span(path, 5))
                .collect();
            let naming_zero = sealed
                .iter()
                .filter(|span| span.max_applied_wal == 0)
                .count();
            assert!(
                sealed.len() >= 2,
                "{label}: the shape must seal pieces or this measures nothing: {}",
                sealed.len()
            );
            println!(
                "  {label:<22} {naming_zero:>4} of {:>4} sealed pieces name anchor 0",
                sealed.len()
            );
            if anchored {
                assert_eq!(
                    naming_zero, 0,
                    "{label}: an anchored log should name no piece 0"
                );
            } else {
                assert_eq!(
                    naming_zero,
                    sealed.len(),
                    "{label}: every whole-index piece names 0, so declining to unlink a piece \
                     naming 0 declines to reclaim this shape at all"
                );
            }
            reported += 1;
        }
        assert_eq!(reported, 2, "both shapes must be measured");
    }

    /// What it costs to DECIDE a piece by reading it, at the size pieces actually reach.
    ///
    /// Three routes to the same decision, measured on 64 KiB pieces -- the rolling default:
    /// the name alone (a `stat`), a framing walk that counts records without parsing any of
    /// them, and a full decode of every payload. The framing walk is what an exact dropped-record
    /// count would cost; the full decode is what deciding reflectedness by reading would cost.
    #[test]
    fn what_it_costs_to_decide_a_piece_by_reading_it() {
        let _rolling = roll_at(DEFAULT_INDEX_LOG_SEGMENT_BYTES);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        const RECORDS: usize = 20_000;
        for value in 0..RECORDS {
            store
                .append_delta(
                    5,
                    vec![block_item(1, &format!("k{value:05}"), false)],
                    Vec::new(),
                    Some(value as u64 + 1),
                    None,
                    false,
                    true,
                )
                .unwrap();
        }
        let pieces: Vec<PathBuf> = index_log_segment_paths(dir.path(), 5)
            .into_iter()
            .filter(|path| sealed_index_log_span(path, 5).is_some())
            .collect();
        assert!(pieces.len() >= 8, "too few pieces to measure: {}", pieces.len());
        let bytes: u64 = pieces
            .iter()
            .filter_map(|path| path.metadata().ok())
            .map(|meta| meta.len())
            .sum();

        let at = std::time::Instant::now();
        let mut named = 0usize;
        for path in &pieces {
            if sealed_index_log_span(path, 5).is_some() {
                named += 1;
            }
        }
        let name_ms = at.elapsed().as_secs_f64() * 1000.0;

        let at = std::time::Instant::now();
        let mut framed = 0usize;
        let mut tally = IndexLogReadTally::start();
        for path in &pieces {
            let mut reader = BufReader::new(open_index_log_read(path, &mut tally).unwrap());
            while let Some((_, payload)) = crate::log_framing::read_frame(&mut reader).unwrap() {
                if !payload.iter().all(|byte| byte.is_ascii_whitespace()) {
                    framed += 1;
                }
            }
        }
        let frame_ms = at.elapsed().as_secs_f64() * 1000.0;

        let at = std::time::Instant::now();
        let mut decoded = 0usize;
        let mut tally = IndexLogReadTally::start();
        for path in &pieces {
            let mut reader = BufReader::new(open_index_log_read(path, &mut tally).unwrap());
            while let Some((_, payload)) = crate::log_framing::read_frame(&mut reader).unwrap() {
                if payload.iter().all(|byte| byte.is_ascii_whitespace()) {
                    continue;
                }
                let head: IndexRecordHead = decode_index_payload(&payload).unwrap();
                if head.applied_wal_sequence.is_none() {
                    let _ = delta_record_carries_content(&payload).unwrap();
                }
                decoded += 1;
            }
        }
        let decode_ms = at.elapsed().as_secs_f64() * 1000.0;

        println!(
            "\n  {} pieces, {bytes} bytes, {framed} records\n  \
             name-only {name_ms:>8.3} ms   framing {frame_ms:>8.3} ms   \
             full decode {decode_ms:>8.3} ms",
            pieces.len()
        );
        assert_eq!(named, pieces.len(), "the name route must decide every piece");
        assert_eq!(framed, decoded, "the two reading routes must see the same records");
        assert!(framed > 0, "vacuity floor: nothing was read");
    }

    /// A dropped piece reports its sequence SPAN, which is an upper bound on what it held.
    ///
    /// The span was the record count while sequences had no holes. #1832's fix puts holes in: the
    /// post-dump sweep rewrites the piece being written and keeps an INTERIOR subset of it, so
    /// once that piece is sealed its span is wider than its contents. The number reaches
    /// Prometheus as `index_log_records_removed`.
    ///
    /// Counting exactly costs opening every piece being unlinked -- 17.033 ms against 0.014 ms
    /// over 14 pieces of 917,718 bytes, measured by the test above -- on the one path whose
    /// design is that a piece goes by `stat` and `unlink`. So the bound is kept and published as
    /// a bound, and this pins it: visible, one-directional, and impossible to quietly widen.
    #[test]
    fn a_dropped_piece_reports_its_sequence_span_as_an_upper_bound() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        // Three reflected records the post-dump sweep will remove from the middle of the piece,
        // between two that carry no anchor and so must stay.
        store
            .append_delta(
                7,
                Vec::new(),
                vec![serde_json::json!({ "key": "first" }).into()],
                None,
                None,
                false,
                true,
            )
            .unwrap();
        for value in 0..3 {
            store
                .append_delta(
                    7,
                    vec![block_item(1, &format!("reflected-{value}"), false)],
                    Vec::new(),
                    Some(2),
                    None,
                    false,
                    true,
                )
                .unwrap();
        }
        store
            .append_delta(
                7,
                Vec::new(),
                vec![serde_json::json!({ "key": "last" }).into()],
                None,
                None,
                false,
                true,
            )
            .unwrap();
        let meta_sequence = store
            .append_delta(7, Vec::new(), Vec::new(), Some(2), Some(MetaItem::default()), false, true)
            .unwrap();

        // The sweep takes the interior three, leaving holes in the piece being written.
        let swept = store.gc_reflected_before_anchor(7, 2, meta_sequence, 0).unwrap();
        assert_eq!(swept.records_removed, 3, "fixture: {swept:?}");
        let held = store.record_count(7).unwrap();
        assert_eq!(held, 3, "fixture: three records survive the sweep");

        // Seal the holed piece.
        set_index_log_segment_bytes_for_test(Some(1));
        assert!(
            roll_index_log_segment_if_due(dir.path(), 7).unwrap(),
            "fixture must seal the piece"
        );
        let sealed: Vec<IndexSegmentSpan> = index_log_segment_paths(dir.path(), 7)
            .iter()
            .filter_map(|path| sealed_index_log_span(path, 7))
            .collect();
        assert_eq!(sealed.len(), 1, "{sealed:?}");
        // The span is WIDER than the piece: that difference is the over-report.
        assert_eq!(
            sealed[0].end.saturating_sub(sealed[0].start),
            6,
            "fixture: the span still spells the removed records: {sealed:?}"
        );

        // Drop the whole piece and read what the round says it removed.
        let report = store
            .gc_before_sequence_limited(7, sealed[0].end, 0)
            .unwrap();
        assert_eq!(
            report.dropped_segments, 1,
            "fixture: the piece must be dropped whole: {report:?}"
        );
        // HALF ONE, and FIRST because it is the property the metric is read for: the bound is an
        // UPPER one. It may exceed what the piece held; it may never fall short. A round that
        // reported nothing at all would satisfy half two's shape in some other fixture and would
        // die right here.
        assert!(
            report.records_removed >= held,
            "a reclaim count must never understate what went: {} < {held}, {report:?}",
            report.records_removed
        );
        assert!(
            report.records_removed > held,
            "fixture: this piece must actually be over-reported, or the bound is untested \
             here: {} vs {held}",
            report.records_removed
        );
        // HALF TWO, asserted separately and reached only when half one holds: the number is the
        // SPAN exactly, which is what makes the bound a stated one rather than a vague promise.
        assert_eq!(
            report.records_removed,
            sealed[0].end.saturating_sub(sealed[0].start) as usize,
            "the round reports the piece's sequence span: {report:?}"
        );
        println!(
            "  dropped piece: span {} records, held {held}, over-reported by {}",
            report.records_removed,
            report.records_removed - held
        );
    }

    #[test]
    fn interior_corruption_is_fatal_not_silent_truncation() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        for i in 1..=4 {
            store
                .append_index_bytes(5, &fixture_index(i))
                .unwrap();
        }
        drop(store);
        // Corrupt the 2nd record IN PLACE, keeping it newline-terminated with records 3 & 4
        // intact after it. A newline-terminated line that fails to parse is committed
        // corruption, not a torn tail.
        let path = index_log_path(dir.path(), 5);
        let contents = std::fs::read(&path).unwrap();
        let mut records = split_records(&contents);
        assert_eq!(records.len(), 4);
        records[1] = undecodable_record();
        std::fs::write(&path, records.concat()).unwrap();
        // scan drives last_sequence_at, which must surface interior corruption as an error
        // rather than silently truncating records 3 & 4 and rewinding the sequence counter
        // (which durable dump manifests reference via index_log_sequence).
        let reopened = LocalIndexLogStore::new(dir.path());
        assert!(
            reopened.scan(5, 0, u64::MAX, u64::MAX).is_err(),
            "interior index-log corruption must be fatal, not silently truncated"
        );
    }

    #[test]
    fn read_delta_records_propagates_interior_delta_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        for key in ["a", "b", "c"] {
            store
                .append_delta(5, vec![block_item(1, key, false)], Vec::new(), Some(1), None, false, true)
                .unwrap();
        }
        drop(store);
        // Corrupt the 2nd delta record in place, keeping it newline-terminated with the 3rd
        // intact after it. Previously read_delta_records `if let Ok(..)` SILENTLY SKIPPED such
        // a line and folded on -- losing a removal/eviction recorded only in that delta. It
        // must now propagate the error and abort.
        let path = index_log_path(dir.path(), 5);
        let contents = std::fs::read(&path).unwrap();
        let mut records = split_records(&contents);
        assert_eq!(records.len(), 3);
        records[1] = undecodable_record();
        std::fs::write(&path, records.concat()).unwrap();
        let reopened = LocalIndexLogStore::new(dir.path());
        assert!(
            reopened.read_delta_records(5, 0).is_err(),
            "an interior delta record that fails to decode must abort, not be silently skipped"
        );
    }

    #[test]
    fn read_delta_records_enforces_sequence_continuity() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        for (index, key) in ["a", "b", "c"].iter().enumerate() {
            store
                .append_delta(
                    5,
                    vec![block_item(1, key, false)],
                    Vec::new(),
                    Some(index as u64 + 1),
                    None,
                    false,
                    true,
                )
                .unwrap();
        }
        drop(store);
        // Reorder the (valid, framed) records so their sequences read 1, 3, 2 -- a continuity
        // violation that means a record was lost/reordered. Each line is individually valid
        // (correct digest), so this exercises the sequence-continuity guard, not the checksum.
        let path = index_log_path(dir.path(), 5);
        let contents = std::fs::read(&path).unwrap();
        let records = split_records(&contents);
        assert_eq!(records.len(), 3);
        let reordered: Vec<u8> = [0usize, 2, 1]
            .iter()
            .flat_map(|index| records[*index].clone())
            .collect();
        std::fs::write(&path, reordered).unwrap();
        let reopened = LocalIndexLogStore::new(dir.path());
        match reopened.read_delta_records(5, 0) {
            Err(IndexLogError::Corruption(_)) => {}
            other => panic!("out-of-order delta sequences must be a Corruption error, got {other:?}"),
        }
    }

    /// AN INDEX ITEM SPELLED WITH A RETIRED NAME IS NOT READ AS THE SAME ITEM.
    ///
    /// The first release carries no installed base, so the long names an older log used
    /// (`routing_slot`, `page_ref_key`) and the retired kind token `page` are not accepted. Each
    /// is swapped in alone for the short name the writer produces, against a control that the
    /// unmodified item loads with those values populated.
    #[test]
    fn an_index_item_spelled_with_a_retired_name_is_not_read_as_the_same_item() {
        const CURRENT: &str = r#"{"k":"block","rb":545210715,"pk":"string:m:0::0:0:126:0:0","ok":"m:0","mi":"string","oi":122110326161599232,"pi":4242,"sz":126,"il":false,"d":false}"#;
        let original: IndexItem = serde_json::from_str(CURRENT).expect("the control loads");
        assert_eq!(original.routing_bucket, 545210715);
        assert_eq!(original.block_ref_key, "string:m:0::0:0:126:0:0");
        assert_eq!(original.kind, IndexItemKind::Block);

        let by_slot = CURRENT.replace("\"rb\":", "\"routing_slot\":");
        assert_ne!(by_slot, CURRENT, "the swap of `rb` did not take");
        let loaded = serde_json::from_str::<IndexItem>(&by_slot);
        assert!(
            loaded.as_ref().map_or(true, |item| item.routing_bucket != 545210715),
            "`routing_slot` was read as the routing bucket: the retired name is accepted"
        );

        let by_page_key = CURRENT.replace("\"pk\":", "\"page_ref_key\":");
        assert_ne!(by_page_key, CURRENT, "the swap of `pk` did not take");
        let loaded = serde_json::from_str::<IndexItem>(&by_page_key);
        assert!(
            loaded.as_ref().map_or(true, |item| item.block_ref_key != original.block_ref_key),
            "`page_ref_key` was read as the block ref key: the retired name is accepted"
        );

        let by_page_kind = CURRENT.replace("\"k\":\"block\"", "\"k\":\"page\"");
        assert_ne!(by_page_kind, CURRENT, "the swap of the kind token did not take");
        assert!(
            serde_json::from_str::<IndexItem>(&by_page_kind).is_err(),
            "the retired kind token `page` was read: the retired name is accepted"
        );
    }

    #[test]
    fn an_index_item_costs_far_less_than_its_field_names_used_to() {
        // Field names were 65.3% of a measured 859-byte index-log record: they are written once
        // per item, forever, and cost more than the addresses they label.
        let item = IndexItem {
            kind: IndexItemKind::Block,
            routing_bucket: 545210715,
            block_ref_key: "string:m:0::0:0:126:0:0".to_string(),
            object_key: "m:0".into(),
            model_id: "string".to_string(),
            object_id: 122110326161599232,
            // ADDRESS-LESS BY DESIGN: this fixture measures a floor, so it stays at
            // the floor. An address would take the row from one nil to a six-slot
            // array -- bigger, not smaller -- and the size it stated was never
            // restored, because there was no address to derive it from.
            entry: None,
            deleted: false,
        };
        let encoded = serde_json::to_string(&item).unwrap();
        // Not vacuous: the item must still carry its values, so assert the payload is present
        // before asserting the envelope is small.
        assert!(encoded.contains("545210715"));
        assert!(encoded.contains("m:0"));
        assert!(encoded.contains("122110326161599232"));
        // The long spellings must be gone from the WRITTEN form.
        for gone in ["routing_slot", "page_ref_key", "object_key", "model_id", "object_id"] {
            assert!(!encoded.contains(gone), "{gone} should not be written any more");
        }
        assert!(
            encoded.len() < 150,
            "expected a compact item, got {} bytes: {encoded}",
            encoded.len()
        );
    }

    #[test]
    fn meta_item_without_zones_serializes_byte_identically_to_pre_fold() {
        // Pre-fold compatibility invariant: an anchor whose `slabs` is empty must serialize with
        // NO `zones` key and NO
        // `slab_version` beyond what a pre-fold MetaItem produced. `slab_version` defaults to 0
        // and is not skipped, so it appears; assert the value carries only the legacy three
        // fields plus a zero slab_version and no zones array.
        let meta = MetaItem {
            version: 7,
            start_wal_sequence: 11,
            timestamp_ms: 22,
            ..MetaItem::default()
        };
        let value = serde_json::to_value(&meta).unwrap();
        let object = value.as_object().unwrap();
        // Every field is written now, empty or not: a row is read by position, so a field that
        // disappears when it is empty moves every field behind it. An empty slab list costs one
        // byte and keeps the position of everything after it.
        assert_eq!(
            object.get("zones").expect("the slab list is always written"),
            &serde_json::json!([]),
            "an empty slab list is written, not skipped"
        );
        assert_eq!(object.get("version").unwrap(), 7);
        assert_eq!(object.get("start_wal_sequence").unwrap(), 11);
        assert_eq!(object.get("timestamp_ms").unwrap(), 22);
        // Present, not skipped, and spelled the new way. The `unwrap` IS the presence
        // check: a key that stopped being written fails here rather than reading as an
        // absent zero, which is the shape that lets a renamed key pass unnoticed.
        assert_eq!(object.get("slab_version").unwrap(), 0);
        assert!(
            object.get("zone_version").is_none(),
            "the retired spelling is a read alias now, not something written"
        );
        // And it round-trips.
        let back: MetaItem = serde_json::from_value(value).unwrap();
        assert_eq!(back, meta);
    }

    #[test]
    fn meta_item_slab_catalog_round_trips_through_the_delta_log() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let meta = MetaItem {
            version: 1,
            start_wal_sequence: 5,
            timestamp_ms: 100,
            slab_version: 3,
            slabs: vec![
                SlabCatalogEntry { owner_shard_id: None,
                    block_slab_id: 0,
                    state: SlabCatalogState::Sealed,
                    physical_bytes: 4096,
                    logical_bytes: 4000,
                    created_unix_ms: Some(10),
                    updated_unix_ms: Some(20),
                    first_block_id: Some(0),
                    last_block_id: Some(9),
                    version: 3,
                },
                SlabCatalogEntry { owner_shard_id: None,
                    block_slab_id: 1,
                    state: SlabCatalogState::Active,
                    physical_bytes: 512,
                    logical_bytes: 512,
                    created_unix_ms: Some(30),
                    updated_unix_ms: Some(30),
                    first_block_id: Some(10),
                    last_block_id: Some(10),
                    version: 3,
                },
            ],
            dumped_wal_sequence: 0,
            dumped_index_sequence: 0,
        };
        store
            .append_delta(4, Vec::new(), Vec::new(), Some(5), Some(meta.clone()), false, true)
            .unwrap();
        // A reopen reads the folded catalog back exactly, and latest_slab_catalog finds it.
        let reopened = LocalIndexLogStore::new(dir.path());
        let recovered = reopened.latest_slab_catalog(4).unwrap().unwrap();
        assert_eq!(recovered, meta);
        assert_eq!(recovered.slabs.len(), 2);
        assert_eq!(recovered.slabs[0].state, SlabCatalogState::Sealed);
        assert_eq!(recovered.slabs[1].block_slab_id, 1);
    }

    #[test]
    fn latest_slab_catalog_prefers_the_newest_anchor_and_ignores_empty_ones() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let older = MetaItem {
            version: 1,
            start_wal_sequence: 1,
            timestamp_ms: 1,
            slab_version: 1,
            slabs: vec![SlabCatalogEntry { owner_shard_id: None,
                block_slab_id: 0,
                state: SlabCatalogState::Active,
                physical_bytes: 1,
                logical_bytes: 1,
                created_unix_ms: None,
                updated_unix_ms: None,
                first_block_id: None,
                last_block_id: None,
                version: 1,
            }],
            dumped_wal_sequence: 0,
            dumped_index_sequence: 0,
        };
        let newer = MetaItem {
            version: 2,
            start_wal_sequence: 9,
            timestamp_ms: 9,
            slab_version: 2,
            slabs: vec![SlabCatalogEntry { owner_shard_id: None,
                block_slab_id: 0,
                state: SlabCatalogState::Sealed,
                physical_bytes: 2,
                logical_bytes: 2,
                created_unix_ms: None,
                updated_unix_ms: None,
                first_block_id: None,
                last_block_id: None,
                version: 2,
            }],
            dumped_wal_sequence: 0,
            dumped_index_sequence: 0,
        };
        store
            .append_delta(6, Vec::new(), Vec::new(), Some(1), Some(older), false, true)
            .unwrap();
        // An anchor with no slabs between them must not shadow the folded catalog.
        store
            .append_delta(6, Vec::new(), Vec::new(), Some(5), Some(MetaItem::default()), false, true)
            .unwrap();
        store
            .append_delta(6, Vec::new(), Vec::new(), Some(9), Some(newer.clone()), false, true)
            .unwrap();
        assert_eq!(store.latest_slab_catalog(6).unwrap().unwrap(), newer);
    }

    fn restore_catalog(version: u64) -> MetaItem {
        MetaItem {
            version, start_wal_sequence: version, timestamp_ms: version, slab_version: version,
            slabs: vec![SlabCatalogEntry { owner_shard_id: None,
                block_slab_id: 0, state: SlabCatalogState::Active,
                physical_bytes: version, logical_bytes: version,
                created_unix_ms: None, updated_unix_ms: None,
                first_block_id: None, last_block_id: None, version,
            }],
            dumped_wal_sequence: 0,
            dumped_index_sequence: 0,
        }
    }

    #[test]
    fn restore_prefix_folds_records_and_catalog_once() {
        let _rolling = roll_at(1);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let catalog = restore_catalog(1);
        store.append_delta(7, vec![], vec![], Some(1), Some(catalog.clone()), false, true).unwrap();
        store.append_delta(7, vec![block_item(1, "data", false)], vec![], Some(9), None, true, true).unwrap();
        store.append_delta(7, vec![], vec![], Some(10), Some(MetaItem::default()), false, true).unwrap();
        drop(store);
        let store = LocalIndexLogStore::new(dir.path());
        let bytes: u64 = index_log_segment_paths(dir.path(), 7).iter()
            .map(|path| path.metadata().unwrap().len()).sum();
        let (before, reads_before) = index_log_piece_read_counts_on_this_thread();
        let mut sequences = Vec::new();
        let recovered = store.recover_delta_records(7, |record| sequences.push(record.sequence)).unwrap();
        let (after, reads_after) = index_log_piece_read_counts_on_this_thread();
        assert_eq!(sequences, vec![1, 2, 3]);
        assert_eq!(recovered, Some(catalog), "empty metadata must not hide the sealed catalog");
        assert_eq!(after - before, bytes, "each retained byte must be read only once");
        assert_eq!(reads_after - reads_before, 3);
    }

    #[test]
    fn restore_prefix_rejects_corruption_after_a_valid_catalog() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store.append_delta(7, vec![], vec![], Some(1), Some(restore_catalog(1)), false, true).unwrap();
        let mut file = std::fs::OpenOptions::new().append(true).open(index_log_path(dir.path(), 7)).unwrap();
        use std::io::Write;
        file.write_all(&crate::log_framing::encode_record(b"not an index record")).unwrap();
        file.sync_all().unwrap();
        let mut seen = 0;
        assert!(store.recover_delta_records(7, |_| seen += 1).is_err());
        assert_eq!(seen, 1, "the valid prefix must be encountered before corruption");
    }

    #[test]
    fn restore_prefix_recovers_the_protobuf_catalog() {
        struct WriterReset(bool);
        impl Drop for WriterReset {
            fn drop(&mut self) { PROTOBUF_WRITER_ON_THIS_THREAD.with(|flag| flag.set(self.0)); }
        }
        let previous = PROTOBUF_WRITER_ON_THIS_THREAD.with(|flag| flag.replace(true));
        let _reset = WriterReset(previous);
        restore_prefix_folds_records_and_catalog_once();
    }

    #[test]
    fn restore_prefix_yields_to_append_and_excludes_rotated_tail() {
        use std::sync::mpsc;
        use std::time::Duration;
        for rotate in [false, true] {
            let _rolling = roll_at(0);
            let dir = tempfile::tempdir().unwrap();
            let store = LocalIndexLogStore::new(dir.path());
            store.append_delta(7, vec![], vec![], Some(1), Some(restore_catalog(1)), false, true).unwrap();
            let (started_tx, started_rx) = mpsc::sync_channel(1);
            let (release_tx, release_rx) = mpsc::sync_channel(1);
            let reader = store.clone();
            let reading = std::thread::spawn(move || {
                let mut seen = Vec::new();
                let mut started = Some(started_tx);
                let catalog = reader.recover_delta_records(7, |record| {
                    seen.push(record.sequence);
                    if let Some(sender) = started.take() {
                        sender.send(()).unwrap();
                        release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
                    }
                }).unwrap();
                (seen, catalog)
            });
            started_rx.recv_timeout(Duration::from_secs(30)).unwrap();
            let writer = store.clone();
            let (done_tx, done_rx) = mpsc::sync_channel(1);
            let writing = std::thread::spawn(move || {
                let _rolling = roll_at(if rotate { 1 } else { 0 });
                writer.append_delta(7, vec![], vec![], Some(2), Some(restore_catalog(2)), false, true).unwrap();
                done_tx.send(()).unwrap();
            });
            let completed = done_rx.recv_timeout(Duration::from_secs(5));
            release_tx.send(()).unwrap();
            let (seen, catalog) = reading.join().unwrap();
            writing.join().unwrap();
            assert!(completed.is_ok(), "restore decoding held the append mutex");
            assert_eq!(seen, vec![1]);
            assert_eq!(catalog, Some(restore_catalog(1)), "late metadata escaped the captured prefix");
        }
    }

    /// The interval holds a second dump off, and a shard that has never dumped is not held.
    ///
    /// Both halves matter and neither alone is enough. A rule that only checked the gap would
    /// satisfy "fires when enough has accumulated"; a rule that treated "never dumped" as
    /// "dumped just now" would satisfy "holds a second dump off" while silencing the FIRST dump
    /// of every restart -- the case with the most to reclaim and the one no interval should
    /// ever cover.
    #[test]
    fn the_dump_interval_holds_off_a_second_dump_but_never_the_first() {
        // Never dumped: no floor to wait behind, however long the interval.
        assert!(should_dump_index_catalog_now(4096, 1024, None, 60_000));
        // Dumped recently: the gap is crossed and the dump still waits.
        assert!(!should_dump_index_catalog_now(4096, 1024, Some(200), 1_500));
        // Waited long enough: it fires. The boundary itself counts as waited.
        assert!(should_dump_index_catalog_now(4096, 1024, Some(1_500), 1_500));
        assert!(should_dump_index_catalog_now(4096, 1024, Some(9_000), 1_500));
        // A zero interval is no floor -- the gap alone decides, in both directions.
        assert!(should_dump_index_catalog_now(4096, 1024, Some(0), 0));
        assert!(!should_dump_index_catalog_now(512, 1024, Some(0), 0));
        // And the interval never SUBSTITUTES for the gap: waiting is not accumulating.
        assert!(!should_dump_index_catalog_now(512, 1024, Some(9_000), 1_500));
    }

    /// A record whose items share one object key writes it once, and reads back identical.
    ///
    /// All four corners, because three of them are the ways this could be wrong rather than
    /// merely unhelpful:
    ///
    /// - items that SHARE a key: hoisted, and every item gets it back
    /// - items that share the EMPTY key: hoisted as `Some("")` and restored as empty, which is
    ///   why this is a record-level key and not a "same as the previous item" marker -- that
    ///   marker cannot tell a repeat from a genuinely empty key
    /// - items that DIFFER: not hoisted, every key written and returned unchanged
    /// - a single item: hoisted (it trivially agrees with itself) and restored
    ///
    /// The round-trip goes through the real writer and the real reader, so it also proves the
    /// ORDER holds: `page_ref_key` is derived from `object_key` among other fields, so a reader
    /// that restored the key after the handle would put back a handle derived against an empty
    /// key.
    #[test]
    fn a_record_whose_items_share_an_object_key_writes_it_once() {
        // Carries an ADDRESS, so `page_ref_key` is really derived from `object_key` and the
        // restore ORDER is exercised. With no address the derive returns early and a reader that
        // restored the key too late would still pass -- which is what the first version of this
        // test did.
        // THE PARAMETER THAT VARIED THE FIXTURE IS NOW AN OFFSET, NOT AN ELEMENT NAME. These
        // items were distinguished only by their element name, and nothing can carry one: with the
        // name gone the four cases below would have built runs of IDENTICAL rows, and a fixture
        // parameter that varies nothing is how a case list stops testing what it names. The
        // offset is in the handle derivation, so it varies the thing the round trip is about.
        fn item(key: &str, offset: u64) -> IndexItem {
            let address = crate::block_store::ElementEntry::from_parts(
                7,
                offset,
                832,
                None,
                None,
            );
            let block_ref_key = block_ref_key_from_parts(
                "feature",
                key,
                None,
                address.block_slab_id(),
                address.offset(),
                address.length(),
                address.block_id().unwrap_or_default(),
                address.generation().unwrap_or_default(),
            );
            IndexItem {
                kind: IndexItemKind::Block,
                routing_bucket: 1024,
                block_ref_key,
                object_key: key.into(),
                model_id: "feature".to_string(),
                object_id: 0,
                // The three slots this used to state were its own derivation; the codec
                // computes them where they are written.
                entry: Some(address),
                deleted: false,
            }
        }

        let cases: Vec<(&str, Vec<IndexItem>)> = vec![
            ("shared", vec![item("ctx:event:41", 4096), item("ctx:event:41", 8192), item("ctx:event:41", 12288)]),
            ("shared-empty", vec![item("", 4096), item("", 8192)]),
            ("differing", vec![item("ctx:event:41", 4096), item("ctx:event:99", 8192)]),
            ("single", vec![item("ctx:event:41", 4096)]),
        ];

        for (label, items) in cases {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalIndexLogStore::new(dir.path());
            let expected: Vec<String> = items.iter().map(|item| item.object_key.clone()).map(|v| v.to_string()).collect();
            let expected_handles: Vec<String> =
                items.iter().map(|item| item.block_ref_key.clone()).collect();
            store
                .append_delta(11, items.clone(), Vec::new(), Some(1), None, false, true)
                .unwrap();

            let read = store.read_delta_records(11, 0).unwrap();
            assert_eq!(read.len(), 1, "{label}: expected one record");
            let back: Vec<String> = read[0].items.iter().map(|item| item.object_key.clone()).map(|v| v.to_string()).collect();
            assert_eq!(back, expected, "{label}: object keys did not round-trip");
            // The derived handle too: it is derived FROM the object key, so a key restored after
            // it would have produced a handle derived against an empty key.
            let handles: Vec<String> =
                read[0].items.iter().map(|item| item.block_ref_key.clone()).collect();
            assert_eq!(handles, expected_handles, "{label}: block handles did not round-trip");

            let distinct = expected.iter().collect::<std::collections::BTreeSet<_>>().len();
            let hoisted = read[0].shared_object_key.is_some();
            assert_eq!(
                hoisted,
                items.len() > 1 && distinct == 1,
                "{label}: hoisted={hoisted} with {} item(s) and {distinct} distinct key(s)",
                items.len(),
            );
        }
    }

    #[test]
    fn a_single_item_keeps_its_key_without_growing_the_record() {
        let item = block_item(1, "ctx:event:41", false);
        let mut blanked = item.clone();
        blanked.object_key = empty_object_key();

        let record = |item, shared_object_key| IndexDeltaRecord::<serde_json::Value> {
            shard_id: 11,
            sequence: 1,
            items: vec![item],
            meta: None,
            applied_wal_sequence: Some(1),
            upsert: true.into(),
            key_states: Vec::new(),
            shared_object_key,
            relocated_from: Vec::new(),
            relocated_elements: Vec::new(),
        };
        let inline = encode_index_payload(&record(item.clone(), None), INDEX_LOG_SHAPE_DELTA).unwrap();
        let moved = encode_index_payload(
            &record(blanked, Some(item.object_key.to_string())),
            INDEX_LOG_SHAPE_DELTA,
        )
        .unwrap();
        assert_eq!(
            inline.len(),
            moved.len(),
            "moving a lone key must not be described as byte compression",
        );

        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store
            .append_delta(11, vec![item], Vec::new(), Some(1), None, false, true)
            .unwrap();
        let records = store.read_delta_records(11, 0).unwrap();
        assert_eq!(records.len(), 1);
        assert!(
            records[0].shared_object_key.is_none(),
            "a lone item must keep its existing shared key allocation",
        );
        assert_eq!(records[0].items[0].object_key.as_ref(), "ctx:event:41");
    }

    /// What hoisting the key is worth, on a record shaped like a timestamped write.
    #[test]
    fn hoisting_a_shared_object_key_shrinks_the_record() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let items: Vec<IndexItem> = (0..32)
            .map(|index| IndexItem {
                kind: IndexItemKind::Block,
                routing_bucket: 1024,
                block_ref_key: String::new(),
                object_key: "ctx:event:41:tenant-7".into(),
                model_id: "feature".to_string(),
                // THE ROWS ARE IDENTICAL NOW, AND THAT IS HONEST FOR THIS FIXTURE. They were
                // distinguished only by an element name, which no row can carry. This arm measures a
                // per-row FLOOR -- address-less, handle-less, by design -- so a run of identical
                // rows is the floor it is about rather than a weakened case.
                object_id: 0,
                // ADDRESS-LESS BY DESIGN: this fixture measures a floor, so it stays at
                // the floor. An address would take the row from one nil to a six-slot
                // array -- bigger, not smaller -- and the size it stated was never
                // restored, because there was no address to derive it from.
                entry: None,
                deleted: false,
            })
            .collect();

        let mut hoisted = items.clone();
        let shared = hoisted[0].object_key.clone();
        for item in hoisted.iter_mut() {
            item.object_key = empty_object_key();
        }
        let before = encode_index_payload(
            &IndexDeltaRecord::<serde_json::Value> {
                shard_id: 11,
                sequence: 1,
                items,
                meta: None,
                applied_wal_sequence: Some(1),
                upsert: true.into(),
                key_states: Vec::new(),
                shared_object_key: None,
                relocated_from: Vec::new(),
                relocated_elements: Vec::new(),
            },
            INDEX_LOG_SHAPE_DELTA,
        )
        .unwrap()
        .len();
        let after = encode_index_payload(
            &IndexDeltaRecord::<serde_json::Value> {
                shard_id: 11,
                sequence: 1,
                items: hoisted,
                meta: None,
                applied_wal_sequence: Some(1),
                upsert: true.into(),
                key_states: Vec::new(),
                shared_object_key: Some(shared.to_string()),
                relocated_from: Vec::new(),
                relocated_elements: Vec::new(),
            },
            INDEX_LOG_SHAPE_DELTA,
        )
        .unwrap()
        .len();
        eprintln!(
            "\n  32 items sharing one object key: {before} B -> {after} B ({:.1}% smaller)\n",
            100.0 * (before - after) as f64 / before as f64
        );
        assert!(after < before, "hoisting must shrink the record: {before} -> {after}");
        let _ = &store;
    }

    #[test]
    fn should_dump_index_catalog_fires_only_past_the_gap() {
        assert!(!should_dump_index_catalog(0, 1024));
        assert!(!should_dump_index_catalog(1023, 1024));
        assert!(should_dump_index_catalog(1024, 1024));
        assert!(should_dump_index_catalog(4096, 1024));
        // A zero gap disables the threshold cadence entirely.
        assert!(!should_dump_index_catalog(u64::MAX, 0));
    }

    /// Set the rolling threshold for this test and put it back afterwards.
    ///
    /// The override is per THREAD, and with `--test-threads=1` every test in this binary runs on
    /// the same one -- so a test that set it and walked away would decide how every test after it
    /// rolls. Restored on drop, so a panicking assertion restores it too.
    struct RollingThreshold;

    impl Drop for RollingThreshold {
        fn drop(&mut self) {
            set_index_log_segment_bytes_for_test(None);
        }
    }

    fn roll_at(bytes: u64) -> RollingThreshold {
        set_index_log_segment_bytes_for_test(Some(bytes));
        RollingThreshold
    }

    /// Measurement harness, not a gate: what one index-GC gate call costs on a DEEP log, ledger against
    /// walk. `--ignored --nocapture`, one test thread, `LOG_PIECES=<n>` (default 2000) pieces of the
    /// shipped 64 KiB (about 128 MiB of log). Prints microseconds per call for the ledger-backed gate,
    /// the walked gate, the ledger length and the walked length, and the directory listings each made.
    #[test]
    #[ignore]
    fn what_the_index_gate_costs_on_a_deep_log() {
        let pieces: usize = std::env::var("LOG_PIECES")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(2000);
        let _rolling = roll_at(64 * 1024);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let mut value = 0usize;
        while store.piece_count(7) < pieces {
            for _ in 0..2000 {
                store.append_index_bytes(7, &fixture_index(value)).unwrap();
                value += 1;
            }
        }
        let floor = last_sequence_at(dir.path(), 7).unwrap() / 2;
        let calls = 200u32;
        let time = |name: &str, f: &dyn Fn()| {
            f();
            let listings = probe::dir_listings();
            let started = std::time::Instant::now();
            for _ in 0..calls {
                f();
            }
            let per_call = started.elapsed().as_micros() as f64 / f64::from(calls);
            eprintln!(
                "G {name:<22} {per_call:>10.1} us/call  dir listings in {calls} calls: {}",
                probe::dir_listings() - listings
            );
        };
        eprintln!("G log: {} pieces, {} records, {} bytes", store.piece_count(7), value, index_log_total_bytes(dir.path(), 7));
        time("gate_summary (ledger)", &|| {
            store.gate_summary(7, floor);
        });
        time("gate_summary_walked", &|| {
            store.gate_summary_walked(7, floor);
        });
        time("log_len_bytes (ledger)", &|| {
            store.log_len_bytes(7);
        });
        time("index_log_total_bytes", &|| {
            index_log_total_bytes(dir.path(), 7);
        });
    }

    /// THE GATE THAT ANSWERS FROM MEMORY AGREES WITH THE ONE THAT WALKS THE DIRECTORY, through every
    /// way the log changes, and it stops listing the directory once it is warm.
    ///
    /// `gate_summary_walked` lists the directory and `stat`s every piece on each call; `gate_summary`
    /// keeps the sealed pieces in a ledger and the piece being written in the append-maintained record
    /// boundaries. A ledger is only as good as the places that keep it in step, so this drives each of
    /// them -- appends that seal pieces, both collectors that unlink them, a rewrite of the piece being
    /// written, and a second store opened over the same directory -- and compares ALL the gate's counts
    /// after each, at floors below, inside and above the log.
    ///
    /// Planted faults: dropping the push in `note_sealed_piece` leaves the ledger a piece short after
    /// the first seal; keeping the ledger after the budgeted collector unlinked pieces leaves it with
    /// pieces that no longer exist. Both fail the comparison right after the change.
    #[test]
    fn the_ledger_gate_agrees_with_the_walked_gate_through_every_change_to_the_log() {
        let _rolling = roll_at(2 * 1024);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let mut compared = 0usize;
        let compare = |store: &LocalIndexLogStore, what: &str, compared: &mut usize| {
            let last = last_sequence_at(dir.path(), 7).unwrap_or(0);
            for floor in [0, 1, last / 3, last / 2, last.saturating_sub(1), last + 1, u64::MAX / 2] {
                let walked = store.gate_summary_walked(7, floor);
                let ledger = store.gate_summary(7, floor);
                assert_eq!(
                    (
                        ledger.records,
                        ledger.removable_records,
                        ledger.removable_bytes,
                        ledger.bytes,
                        ledger.pieces,
                        ledger.pieces_named
                    ),
                    (
                        walked.records,
                        walked.removable_records,
                        walked.removable_bytes,
                        walked.bytes,
                        walked.pieces,
                        walked.pieces_named
                    ),
                    "{what}: the ledger gate disagrees with the walked one at floor {floor} \
                     (ledger {ledger:?}, walked {walked:?})"
                );
                *compared += 1;
            }
            assert_eq!(
                store.log_len_bytes(7),
                index_log_total_bytes(dir.path(), 7),
                "{what}: the ledger length disagrees with the walked one"
            );
        };

        // Asked BEFORE the first append, so the ledger exists and every seal that follows has to be
        // pushed onto it rather than found by a listing.
        compare(&store, "empty log", &mut compared);
        for value in 0..500usize {
            if value % 2 == 0 {
                store.append_index_bytes(7, &fixture_index(value)).unwrap();
            } else {
                store
                    .append_delta(
                        7,
                        vec![block_item(1, &format!("k{value}"), false)],
                        Vec::new(),
                        Some(value as u64 / 4),
                        None,
                        false,
                        true,
                    )
                    .unwrap();
            }
            if value % 23 == 0 {
                compare(&store, &format!("after append {value}"), &mut compared);
            }
        }
        assert!(
            store.piece_count(7) >= 8,
            "the fixture must seal several pieces or the ledger is untested: {}",
            store.piece_count(7)
        );
        compare(&store, "after the appends", &mut compared);

        // Warm, the ledger gate lists no directory and the walked one lists it every call.
        let before = probe::dir_listings();
        for _ in 0..20 {
            store.gate_summary(7, 100);
        }
        assert_eq!(
            probe::dir_listings(),
            before,
            "a warm ledger gate must not list the log directory"
        );
        let before = probe::dir_listings();
        store.gate_summary_walked(7, 100);
        assert!(probe::dir_listings() > before, "the walked gate lists it: that is the cost");

        // A second store over the same directory sees the same log.
        let peer = LocalIndexLogStore::new(dir.path());
        compare(&peer, "a second store over the same directory", &mut compared);

        // The collector updates the ledger after confirmed unlinks; the walked gate must agree.
        let last = last_sequence_at(dir.path(), 7).unwrap();
        let report = store.gc_before_sequence_limited(7, last / 2, 0).unwrap();
        assert!(report.dropped_segments > 0, "fixture: pieces must go: {report:?}");
        compare(&store, "after the budgeted sweep unlinked pieces", &mut compared);

        // A rewrite of the piece being written changes its length, so its boundaries are rebuilt.
        let _ = store.gc_before_sequence_limited(7, last - 2, 5).unwrap();
        compare(&store, "after a rewrite of the piece being written", &mut compared);

        // The post-dump collector, then more appends over the rebuilt ledger.
        let meta_sequence = store
            .append_delta(7, Vec::new(), Vec::new(), Some(50), Some(MetaItem::default()), false, true)
            .unwrap();
        compare(&store, "after a meta record", &mut compared);
        let _ = store.gc_reflected_before_anchor(7, 50, meta_sequence, 0).unwrap();
        compare(&store, "after the post-dump collector", &mut compared);
        for value in 0..200usize {
            store.append_index_bytes(7, &fixture_index(value + 1000)).unwrap();
            if value % 29 == 0 {
                compare(&store, &format!("after append {} on the rebuilt ledger", value + 1000), &mut compared);
            }
        }
        compare(&store, "at the end", &mut compared);
        assert!(compared >= 60, "the comparison must run many times: {compared}");
    }

    /// Reclaim costs what it REMOVES, not what it KEEPS.
    ///
    /// This log used to be one file per shard, and the collector reclaimed it by reading the file
    /// and rewriting every record it retained. The cost was therefore on the survivors, which
    /// inverts the thing reclaim is for: a round that removed LESS copied MORE. Measured on the
    /// shape this replaces -- 2,000 records took 22.7 ms in one unlimited round against 29.0 ms
    /// limited to 200, and 40,000 took 356.7 ms against 492.0 ms -- and the bounded round left the
    /// rest of the work for later rounds that were dearer still. Every caller passed 0 because
    /// unbounded was the cheap option.
    ///
    /// The log now rolls into pieces and a round unlinks whole pieces, so what it removes is never
    /// read and never copied. What a round copies is the piece being WRITTEN, whatever the log
    /// retains -- which is the assertion below, and the one that fails if the collector goes back
    /// to rewriting its survivors.
    ///
    /// Asserted on bytes rather than on time: bytes are what makes it true, and they do not depend
    /// on the machine or on what else is running on it.
    #[test]
    fn reclaim_costs_what_it_removes_not_what_it_keeps() {
        let piece = 8 * 1024u64;
        let _rolling = roll_at(piece);
        let records = 8_000usize;

        // Three rounds on three copies of the same log, at three retain floors: one that removes
        // everything it can, one that removes most of it, and one that removes a sliver off the
        // front and keeps the rest. The sliver is the case the old shape was worst at -- it kept
        // the most, and the old cost was on what was kept.
        let mut rounds = Vec::new();
        for retain_from in [records as u64, (records * 9 / 10) as u64, (records / 10) as u64] {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalIndexLogStore::new(dir.path());
            for value in 0..records {
                store
                    .append_index_bytes(5, &fixture_index(value))
                    .unwrap();
            }
            let written = store.log_len_bytes(5);
            let pieces = index_log_segment_paths(dir.path(), 5).len();
            // Sequences run 1..=records, and a record goes when its sequence is below the floor.
            let report = store.gc_before_sequence_limited(5, retain_from, 0).unwrap();

            // A round that unlinks whole pieces is cheap in exactly the way a round that unlinks
            // too many is. Say what it must not lose, beside what it must not cost: every record
            // AT OR ABOVE the floor is still there afterwards.
            let survivors = store
                .scan(5, 0, u64::MAX, u64::MAX)
                .unwrap()
                .into_iter()
                .filter_map(|(_, raw)| {
                    let payload = crate::log_framing::decode_line(&raw).ok()?;
                    decode_index_payload::<IndexRecordHead>(payload).ok()
                })
                .map(|head| head.sequence)
                .collect::<std::collections::HashSet<_>>();
            let lost = (retain_from..=records as u64)
                .filter(|sequence| !survivors.contains(sequence))
                .count();
            assert_eq!(
                lost, 0,
                "reclaiming to {retain_from} lost {lost} record(s) it had to keep"
            );

            // What a round REPORTS removed is now taken from the unlinked pieces' names rather
            // than from reading them, so it is arithmetic on numbers written at seal time -- and
            // arithmetic that is one out reads as a cheaper round rather than as an error. Pin it
            // against the sequences that are actually gone.
            let gone = (1..=records as u64)
                .filter(|sequence| !survivors.contains(sequence))
                .count();
            assert_eq!(
                report.records_removed, gone,
                "reclaiming to {retain_from}: the round reported {} removed, {gone} are gone",
                report.records_removed
            );

            rounds.push((written, pieces, report));
        }

        let (all_written, all_pieces, remove_all) = &rounds[0];
        let (_, most_pieces, remove_most) = &rounds[1];
        let (_, sliver_pieces, remove_sliver) = &rounds[2];

        // THE DENOMINATOR, first. Every bound below is "no more than one piece", which says
        // nothing at all about a log that IS one piece -- so print what the log actually was.
        assert!(
            *all_written > piece * 6,
            "the log must be many pieces deep or the bounds below are vacuous: wrote \
             {all_written} B in {all_pieces} piece(s), piece size {piece} B"
        );
        assert!(
            *all_pieces >= 6 && *most_pieces >= 6 && *sliver_pieces >= 6,
            "every log must have rolled: {all_pieces}, {most_pieces}, {sliver_pieces} piece(s)"
        );
        assert!(
            remove_all.dropped_segments >= 1
                && remove_most.dropped_segments >= 1
                && remove_sliver.dropped_segments >= 1,
            "every round must have had whole pieces to unlink ({}, {}, {})",
            remove_all.dropped_segments,
            remove_most.dropped_segments,
            remove_sliver.dropped_segments
        );

        // What a round COPIES is bounded by the piece being written, however much it retains.
        // Under the shape this replaces the last round below copied nine tenths of the log.
        for (label, report) in [
            ("removing all", remove_all),
            ("removing most", remove_most),
            ("removing a sliver", remove_sliver),
        ] {
            assert!(
                report.bytes_copied <= piece,
                "{label}: the round retained {} B and copied {} B of them; the collector is \
                 rewriting what it keeps again (piece size {piece} B, {all_written} B written)",
                report.bytes_after,
                report.bytes_copied
            );
        }

        // RECLAIMING LESS MUST NOT COST MORE. This is the inversion itself: the sliver round
        // removes a ninth of what the other removes, and used to copy nine times as much.
        assert!(
            remove_sliver.bytes_copied <= remove_most.bytes_copied.saturating_add(piece),
            "the round that removes LESS copied MORE ({} B against {} B) -- the inversion is back",
            remove_sliver.bytes_copied,
            remove_most.bytes_copied
        );

        // A floor that lands INSIDE the piece being written truncates it by the mark: nothing is
        // copied, and what lies below the floor is gone for every reader all the same (the
        // survivor check above reads the log through a scan).
        assert!(
            remove_all.bytes_copied == 0 && remove_all.rewrite_skipped,
            "a floor inside the active piece moves the mark and copies nothing: {remove_all:?}"
        );
        assert!(
            remove_all.bytes_after * 8 < remove_all.bytes_before,
            "removing everything it can must shrink the log: {} B -> {} B",
            remove_all.bytes_before,
            remove_all.bytes_after
        );
        assert!(
            remove_all.records_removed * 10 > records * 9,
            "the round must report what the unlinked pieces held: {} of {records}",
            remove_all.records_removed
        );
        assert_eq!(
            remove_all.records_after, 1,
            "the piece being written keeps exactly the record above the floor"
        );
    }

    /// The gate's counts come from the piece NAMES and agree with reading every record.
    ///
    /// `gate_summary` is only worth having if it answers the same question the whole-log scan it
    /// replaces answered. Two halves, and both are needed:
    ///
    /// - AGREEMENT. The counts are checked against the scan-and-decode this replaces, run here
    ///   over the same log. Filename arithmetic that is one out reads as a cheaper gate rather
    ///   than as an error, which is the way this fails silently.
    /// - COST. What it decodes is bounded by ONE piece, and does not grow when the log does. The
    ///   second log is three times the first; if the bound tracked records it would be three
    ///   times as much.
    #[test]
    fn the_gate_reads_piece_names_not_every_record() {
        let piece = 8 * 1024u64;
        let _rolling = roll_at(piece);
        // A record is roughly 120 B here, so the small log is about 60 pieces and the large one
        // about 180. Both are far enough past `piece` that "no more than one piece" says something.
        let small = 4_000usize;
        let large = 12_000usize;

        /// The shape this replaces, run here as the thing to agree with: the whole log into a
        /// vector, then a decode of every record to count the ones below the floor.
        fn by_reading_every_record(
            store: &LocalIndexLogStore,
            shard_id: ShardId,
            floor: u64,
        ) -> (usize, usize, u64) {
            let records = store.scan(shard_id, 0, u64::MAX, u64::MAX).unwrap();
            let bytes = records.iter().map(|(_, raw)| raw.len() as u64).sum::<u64>();
            let removable = records
                .iter()
                .filter_map(|(_, raw)| {
                    let payload = crate::log_framing::decode_line(raw).ok()?;
                    decode_index_payload::<IndexRecordHead>(payload).ok()
                })
                .filter(|head| head.sequence < floor)
                .count();
            (records.len(), removable, bytes)
        }

        let mut arms = Vec::new();
        for records in [small, large] {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalIndexLogStore::new(dir.path());
            for value in 0..records {
                store
                    .append_index_bytes(
                        7,
                        &fixture_index(value),
                    )
                    .unwrap();
            }
            // Sequences run 1..=records, so a floor at 60% leaves `floor - 1` below it -- a
            // removable ratio of neither nothing nor everything, which is where an off-by-a-piece
            // shows up.
            let floor = (records * 6 / 10) as u64;
            let written = store.log_len_bytes(7);
            let pieces = store.piece_count(7);
            let gate = store.gate_summary(7, floor);
            let (scanned_records, scanned_removable, scanned_bytes) =
                by_reading_every_record(&store, 7, floor);

            // THE DENOMINATORS, before any bound that mentions a piece. "No more than one piece"
            // is vacuously true of a log that IS one piece, and "did not grow" is vacuous if the
            // two logs are the same size.
            assert!(
                pieces >= 20 && written > piece * 20,
                "the log must be many pieces deep or every bound below is vacuous: {records} \
                 records, {written} B in {pieces} piece(s), piece size {piece} B"
            );
            assert_eq!(
                gate.pieces, pieces,
                "the gate must have walked every piece: {} of {pieces}",
                gate.pieces
            );
            assert_eq!(
                gate.pieces_named,
                pieces - 1,
                "every piece but the one being written must be answered from its NAME: {} named \
                 of {pieces}",
                gate.pieces_named
            );

            // AGREEMENT with reading every record, and with the arithmetic said out loud.
            assert_eq!(
                (gate.records, gate.removable_records),
                (scanned_records, scanned_removable),
                "the gate disagrees with a full scan of the same log ({records} records, floor \
                 {floor}): names say {}/{} records/removable, reading says \
                 {scanned_records}/{scanned_removable}",
                gate.records,
                gate.removable_records
            );
            assert_eq!(
                (gate.records, gate.removable_records),
                (records, floor as usize - 1),
                "sequences run 1..={records} and the floor is {floor}, so the log holds {records} \
                 records of which {} are below it",
                floor - 1
            );
            assert_eq!(
                (gate.bytes, gate.bytes.min(scanned_bytes)),
                (written, scanned_bytes),
                "the gate's byte count must be the log's on-disk length ({written} B) and must \
                 not be under what the records themselves occupy ({scanned_bytes} B), got {}",
                gate.bytes
            );

            // THE BYTES THE REMOVABLE RECORDS OCCUPY, which is what the index-GC byte threshold
            // is compared against. Checked against the same records read one by one: the names
            // scale a sealed piece's length by its removable share, so the answer may differ
            // from the true sum by how unevenly record sizes fall across the one piece the
            // floor lands in, and by per-record framing -- both small against the whole.
            let scanned_removable_bytes = store
                .scan(7, 0, u64::MAX, u64::MAX)
                .unwrap()
                .iter()
                .filter(|(_, raw)| {
                    crate::log_framing::decode_line(raw)
                        .ok()
                        .and_then(|payload| decode_index_payload::<IndexRecordHead>(payload).ok())
                        .is_some_and(|head| head.sequence < floor)
                })
                .map(|(_, raw)| raw.len() as u64)
                .sum::<u64>();
            assert!(
                gate.removable_bytes > 0 && gate.removable_bytes < gate.bytes,
                "a floor at 60% must leave some bytes removable and some not: {} of {} B",
                gate.removable_bytes,
                gate.bytes
            );
            let tolerance = piece + scanned_removable_bytes / 20;
            assert!(
                gate.removable_bytes.abs_diff(scanned_removable_bytes) <= tolerance,
                "removable bytes from the names ({}) must agree with the records read one by one ({scanned_removable_bytes}) to within {tolerance} B",
                gate.removable_bytes
            );

            // COST. What it decoded is the piece being written, and nothing else.
            assert!(
                gate.bytes_decoded <= piece,
                "the gate decoded {} B of a {written} B log ({records} records, {pieces} pieces); \
                 it is reading the whole log again (piece size {piece} B)",
                gate.bytes_decoded
            );
            assert!(
                gate.bytes_decoded * 4 < written && gate.records_decoded * 4 < records,
                "the gate decoded {} B / {} records of a {written} B / {records} record log in \
                 {pieces} pieces -- at this piece count one piece is a twentieth of the log, so \
                 anything near a quarter of it is a whole-log walk",
                gate.bytes_decoded,
                gate.records_decoded
            );
            arms.push((records, written, pieces, gate));
        }

        let (_, small_written, small_pieces, small_gate) = arms[0];
        let (_, large_written, large_pieces, large_gate) = arms[1];

        // THE DENOMINATOR for "did not grow": the second log really is much bigger, in bytes,
        // records and pieces. Without this the comparison below could pass on two equal logs.
        assert!(
            large_written > small_written * 2
                && large_gate.records > small_gate.records * 2
                && large_pieces > small_pieces * 2,
            "the two log sizes must differ or the bound below is vacuous: {small_written} B / \
             {} records / {small_pieces} pieces against {large_written} B / {} records / \
             {large_pieces} pieces",
            small_gate.records,
            large_gate.records
        );
        // The log tripled and what the gate decoded did not. The bound is one piece either way,
        // which is the whole claim: the cost is a property of the PIECE SIZE, not of the log.
        assert!(
            large_gate.bytes_decoded <= small_gate.bytes_decoded.saturating_add(piece),
            "the gate's cost grew with the LOG: {} B / {} records decoded on a {small_written} B \
             log against {} B / {} records on a {large_written} B one -- it tracks records again",
            small_gate.bytes_decoded,
            small_gate.records_decoded,
            large_gate.bytes_decoded,
            large_gate.records_decoded
        );
    }

    /// What a reclaim round COSTS, measured both ways in one binary.
    ///
    /// `#[ignore]`d: it is a measurement, not a guard, and it writes a quarter of a million
    /// records. Run it with
    /// `cargo test -p temporalstore-rust --lib measure_reclaim_cost_shape -- --ignored --nocapture`.
    ///
    /// Both arms run here rather than across two builds, because the rolling threshold is the
    /// only difference between them: zero is one file per shard, which is byte for byte the shape
    /// this replaces. The PIECES column is the proof the treatment actually ran -- one piece in
    /// the first arm, many in the second -- so an arm that silently failed to roll cannot be read
    /// as a win.
    #[test]
    #[ignore]
    fn measure_reclaim_cost_shape() {
        // Enough to clear the 768 KiB byte threshold that gates index GC, so the round being
        // measured is the size of round that actually happens.
        let records = 40_000usize;
        println!(
            "\n  {:<16} {:>9} {:>7} {:>13} {:>11} {:>11} {:>9}",
            "shape", "retained", "pieces", "log before", "copied", "unlinked", "ms"
        );
        for (label, threshold) in [
            ("one file", 0u64),
            ("64 KiB pieces", DEFAULT_INDEX_LOG_SEGMENT_BYTES),
        ] {
            for retained_percent in [10usize, 40, 60, 90, 99] {
                let _rolling = roll_at(threshold);
                let dir = tempfile::tempdir().unwrap();
                let store = LocalIndexLogStore::new(dir.path());
                for value in 0..records {
                    store
                        .append_index_bytes(5, &fixture_index(value))
                        .unwrap();
                }
                let pieces = index_log_segment_paths(dir.path(), 5).len();
                let retain_from = (records * (100 - retained_percent) / 100) as u64;
                let at = std::time::Instant::now();
                let report = store.gc_before_sequence_limited(5, retain_from, 0).unwrap();
                let ms = at.elapsed().as_secs_f64() * 1000.0;
                println!(
                    "  {label:<16} {:>8}% {pieces:>7} {:>13} {:>11} {:>11} {ms:>9.1}",
                    retained_percent,
                    report.bytes_before,
                    report.bytes_copied,
                    report.dropped_segment_bytes,
                );
            }
        }
    }

    /// A log written before there were pieces still loads, still folds, and still reclaims.
    ///
    /// One file per shard is what every existing store holds, and dropping that shape would find
    /// no index log where one exists -- which reads as an EMPTY log rather than an error, and an
    /// empty index log is a silently emptier shard.
    #[test]
    fn a_log_written_as_one_file_still_reads_and_reclaims() {
        let dir = tempfile::tempdir().unwrap();
        let records = 2_000usize;
        {
            // Never rolling is the shape of a store written before this.
            let _never = roll_at(0);
            let store = LocalIndexLogStore::new(dir.path());
            for value in 0..records {
                store
                    .append_index_bytes(5, &fixture_index(value))
                    .unwrap();
            }
            assert_eq!(
                index_log_segment_paths(dir.path(), 5).len(),
                1,
                "the fixture must be ONE file, or this proves nothing about the old shape"
            );
            assert!(index_log_path(dir.path(), 5).exists());
        }

        let _rolling = roll_at(16 * 1024);
        let store = LocalIndexLogStore::new(dir.path());
        assert_eq!(store.stats(5).last_sequence, records as u64);
        assert_eq!(store.record_count(5).unwrap(), records);

        // It still reclaims: there is no piece to unlink, so the mark does the whole job.
        let report = store.gc_before_sequence_limited(5, records as u64, 0).unwrap();
        assert_eq!(report.dropped_segments, 0, "a one-file log has no piece to drop");
        assert_eq!(report.records_removed, records - 1);
        assert_eq!(report.bytes_copied, 0, "the single file is truncated by the mark, not rewritten");
        assert_eq!(store.record_count(5).unwrap(), 1);
    }

    /// The fold crosses a piece boundary, with both record shapes on either side of it.
    ///
    /// The log holds two shapes -- whole-index records and deltas -- sharing one sequence counter.
    /// A boundary that split or reordered them would surface as a hole in the delta stream, which
    /// the fold's continuity check refuses, or as a record read as the wrong shape.
    #[test]
    fn the_fold_crosses_piece_boundaries_with_both_record_shapes() {
        let _rolling = roll_at(8 * 1024);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let mut expected = Vec::new();
        for index in 0..400usize {
            if index % 25 == 24 {
                // A whole-index record shares this log and is not a delta.
                store
                    .append_index_bytes(6, &fixture_index(index))
                    .unwrap();
            } else {
                let sequence = store
                    .append_delta(
                        6,
                        vec![block_item(1, &format!("tenant/1/object/{index:06}"), false)],
                        Vec::new(),
                        Some(index as u64 + 1),
                        None,
                        false,
                        false,
                    )
                    .unwrap();
                expected.push(sequence);
            }
        }

        let pieces = index_log_segment_paths(dir.path(), 6).len();
        assert!(
            pieces >= 3,
            "the log must have rolled or this crosses no boundary (got {pieces} piece(s))"
        );
        let folded = store.read_delta_records(6, 0).unwrap();
        assert_eq!(
            folded.iter().map(|record| record.sequence).collect::<Vec<_>>(),
            expected,
            "every delta record, in log order, across the piece boundaries"
        );
        assert_eq!(
            folded[0].items[0].object_key.as_ref(), "tenant/1/object/000000",
            "an item survives the boundary with its fields put back"
        );
        assert_eq!(store.record_count(6).unwrap(), 400, "both shapes are still counted");
        assert_eq!(store.stats(6).last_sequence, 400);
        // The raw stream reads back across the boundary too: the debug read is addressed by
        // position in the LOG, not in whichever piece holds it.
        let head = store.read_range(6, 0, u64::MAX).unwrap();
        assert_eq!(
            head.len() as u64,
            store.log_len_bytes(6),
            "reading the whole log must not stop at the first boundary"
        );
    }

    /// The post-dump sweep unlinks whole pieces the dumped base already reflects, and keeps every
    /// record it does not.
    ///
    /// This sweep decides on CONTENT, not position alone: a delta appended between the dump's
    /// serialization and its anchor carries a WAL anchor the base does not reflect, and removing
    /// it would lose an eviction that lives only in the delta stream. A piece's name carries the
    /// highest anchor in it, so a piece goes only when all of it is reflected.
    #[test]
    fn the_post_dump_sweep_unlinks_pieces_the_base_reflects() {
        let piece = 16 * 1024u64;
        let _rolling = roll_at(piece);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let total = 1_200usize;
        for index in 0..total {
            store
                .append_delta(
                    7,
                    vec![block_item(1, &format!("tenant/1/object/{index:06}"), false)],
                    Vec::new(),
                    // Anchor == sequence, so "reflected" and "below the bound" move together and
                    // the piece boundary is the only thing deciding what survives.
                    Some(index as u64 + 1),
                    None,
                    false,
                    false,
                )
                .unwrap();
        }
        let pieces_before = index_log_segment_paths(dir.path(), 7).len();
        assert!(
            pieces_before >= 4,
            "the log must be several pieces deep (got {pieces_before})"
        );

        // A dump that materialised the base through WAL anchor 600, anchored at index sequence 900.
        let report = store.gc_reflected_before_anchor(7, 600, 900, 0).unwrap();
        assert!(
            report.dropped_segments >= 1,
            "whole pieces the base reflects must be unlinked, not rewritten"
        );
        assert!(
            report.bytes_copied <= piece,
            "the sweep copied {} B; it must copy no more than the piece being written ({piece} B)",
            report.bytes_copied
        );
        assert!(
            report.bytes_after < report.bytes_before,
            "the log must actually shrink: {} B -> {} B",
            report.bytes_before,
            report.bytes_after
        );

        let survivors = store
            .read_delta_records(7, 0)
            .unwrap()
            .into_iter()
            .map(|record| record.sequence)
            .collect::<std::collections::HashSet<_>>();
        let lost = (601..=total as u64)
            .filter(|sequence| !survivors.contains(sequence))
            .count();
        assert_eq!(
            lost, 0,
            "every record the dumped base does not reflect must survive the sweep"
        );
    }

    /// Concurrent appends to one shard's index log must SHARE durability barriers.
    ///
    /// An fsync makes every byte already in the file durable, so a barrier taken while other
    /// writers are queued behind it covers them too. This held the store lock across the fsync,
    /// so writers could not reach the barrier together and each paid for one of its own -- the
    /// same shape the raft node log had.
    #[test]
    fn concurrent_index_log_appends_share_barriers() {
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(LocalIndexLogStore::new(dir.path()));
        let writers = 16usize;
        let each = 8usize;
        // Release the threads together, so they genuinely overlap rather than trickling through
        // one at a time and each finding no barrier to ride.
        let start = std::sync::Arc::new(std::sync::Barrier::new(writers));

        crate::durability_metrics::reset();
        let handles: Vec<_> = (0..writers)
            .map(|writer| {
                let store = std::sync::Arc::clone(&store);
                let start = std::sync::Arc::clone(&start);
                std::thread::spawn(move || {
                    start.wait();
                    for index in 0..each {
                        store
                            .append_delta(
                                4,
                                vec![block_item(1, &format!("k-{writer}-{index}"), false)],
                                Vec::new(),
                                None,
                                None,
                                false,
                                true,
                            )
                            .unwrap();
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }

        let appends = (writers * each) as u64;
        let barriers = crate::durability_metrics::snapshot()
            .get("engine_index_log_append")
            .copied()
            .unwrap_or(0);
        assert!(barriers >= 1, "some barrier must actually be taken");
        assert!(
            barriers < appends,
            "{barriers} barriers for {appends} concurrent appends -- nothing coalesced"
        );

        // Sharing a barrier must cost nobody their record: every append is still readable.
        let records = store.read_delta_records(4, 0).unwrap();
        assert_eq!(records.len() as u64, appends, "every append must survive");
    }

    /// What a binary index-log record would actually save, measured on the record the log
    /// really writes rather than a hand-made one.
    ///
    /// The line below is copied verbatim from a 100k-record ingest, so the shape, the string
    /// lengths and the integer magnitudes are the ones that occur -- parsing it here also
    /// keeps the current code honest about loading what it wrote. Name shortening has already
    /// taken this record from 962.8 to 365.5 bytes across four rounds and is asymptotic: what
    /// is left is the JSON itself -- quotes, braces, commas, and integers spelled in decimal.
    #[test]
    fn what_is_left_to_gain_from_a_binary_index_record() {
        // One block item plus a key-state blob: the common delta the ingest path appends.
        let line = r#"{"s":1,"q":1,"items":[{"k":"block","rb":545210715,
            "pk":"string:m:0::0:0:126:0:0","ok":"m:0","mi":"string",
            "oi":122110326161599232,"pi":0,
            "a":{"a":0,"l":126,"pi":0,"oi":122110326161599232,
                 "rs":545210715,"g":0,"b":0},
            "sz":126,"il":false,"d":false}],
            "aw":1,"u":true,
            "ks":[[10,10,115,116,114,105,110,103,58,109,58,48]]}"#;
        let record: IndexDeltaRecord =
            serde_json::from_str(line).expect("the record the log writes must still load");

        let json = serde_json::to_vec(&record).unwrap();
        let today = crate::log_framing::encode_line(&json);

        // struct-as-MAP, matching the served-index container: the array form is positional,
        // and positional mis-reads a struct that skipped an absent optional -- and the GC's
        // anchor probe deserializes two fields by NAME out of an arbitrary record, which a
        // positional encoding makes impossible.
        let mut packed = Vec::new();
        let mut serializer = rmp_serde::Serializer::new(&mut packed).with_struct_map();
        serde::Serialize::serialize(&record, &mut serializer).unwrap();
        let framed_packed = crate::log_framing::encode_line(&packed);

        let zstd_json = zstd::stream::encode_all(json.as_slice(), 3).unwrap();
        let zstd_packed = zstd::stream::encode_all(packed.as_slice(), 3).unwrap();

        println!("  framing            {:>5} B", today.len() - json.len());
        println!("  json (today)       {:>5} B framed {:>5} B", json.len(), today.len());
        println!(
            "  msgpack named      {:>5} B framed {:>5} B  ({:.2}x)",
            packed.len(),
            framed_packed.len(),
            today.len() as f64 / framed_packed.len() as f64
        );
        println!("  zstd(json)         {:>5} B", zstd_json.len());
        println!("  zstd(msgpack)      {:>5} B", zstd_packed.len());

        // The round trip has to be exact, or the saving is not a saving.
        let back: IndexDeltaRecord = rmp_serde::from_slice(&packed).unwrap();
        assert_eq!(back, record, "msgpack must round-trip the record exactly");

        // And the GC's probe must still find its two fields by name in the binary form,
        // because GC retains raw payloads and never re-encodes them.
        #[derive(serde::Deserialize)]
        struct AnchorProbe {
            #[serde(rename = "q")]
            sequence: u64,
            #[serde(rename = "aw", default)]
            applied_wal_sequence: Option<u64>,
        }
        let probe: AnchorProbe = rmp_serde::from_slice(&packed).unwrap();
        assert_eq!(probe.sequence, record.sequence);
        assert_eq!(probe.applied_wal_sequence, record.applied_wal_sequence);

        // Pin the direction, not a brittle exact size: binary must actually be smaller, and
        // the assertion is paired with a nonzero check so it cannot pass by measuring nothing.
        assert!(packed.len() > 0, "measured nothing");
        assert!(
            packed.len() < json.len(),
            "binary {} B is not smaller than json {} B",
            packed.len(),
            json.len()
        );
    }

    /// The decoder sniffs, so one file may hold both shapes -- which is exactly what a log
    /// written across a rollout looks like. Nothing records which shape a line is; if the
    /// sniff were wrong this is where it would show.
    #[test]
    fn one_log_file_can_hold_both_shapes() {
        let json_record: IndexDeltaRecord = IndexDeltaRecord {
            shard_id: 1,
            sequence: 1,
            items: vec![block_item(1, "a", false)],
            meta: None,
            applied_wal_sequence: Some(1),
            upsert: false.into(),
            key_states: Vec::new(),
            shared_object_key: None,
            relocated_from: Vec::new(),
            relocated_elements: Vec::new(),
        };
        let binary_record = IndexDeltaRecord {
            sequence: 2,
            items: vec![block_item(2, "b", false)],
            ..json_record.clone()
        };

        let mut whole_packed = Vec::new();
        let mut whole_ser = rmp_serde::Serializer::new(&mut whole_packed).with_struct_map();
        serde::Serialize::serialize(&json_record, &mut whole_ser).unwrap();
        let mut json_payload =
            vec![index_container_byte(INDEX_LOG_CODEC_MSGPACK, INDEX_LOG_SHAPE_WHOLE)];
        json_payload.extend_from_slice(&whole_packed);
        let mut packed = Vec::new();
        let mut ser = rmp_serde::Serializer::new(&mut packed).with_struct_map();
        serde::Serialize::serialize(&binary_record, &mut ser).unwrap();
        let mut binary_payload =
            vec![index_container_byte(INDEX_LOG_CODEC_MSGPACK, INDEX_LOG_SHAPE_DELTA)];
        binary_payload.extend_from_slice(&packed);

        // Framing is independent of the payload shape, so both frame and verify the same way.
        for payload in [&json_payload, &binary_payload] {
            let framed = crate::log_framing::encode_line(payload);
            let back = crate::log_framing::decode_line(&framed[..framed.len() - 1]).unwrap();
            assert_eq!(back, payload.as_slice(), "framing must not care about the shape");
        }

        let a: IndexDeltaRecord = decode_index_payload(&json_payload).unwrap();
        let b: IndexDeltaRecord = decode_index_payload(&binary_payload).unwrap();
        assert_eq!(a.sequence, 1);
        assert_eq!(b.sequence, 2);
        assert_eq!(b.items[0].block_ref_key, "b");
    }

    /// GC retains the raw payload of a record it keeps, never re-encoding it -- a delta record
    /// also parses as an IndexLogRecord, so re-serializing would drop its items. A binary
    /// payload has to survive that path byte-for-byte too.
    #[test]
    fn the_anchor_probe_reads_a_binary_record_without_decoding_the_rest() {
        #[derive(serde::Deserialize)]
        struct AnchorProbe {
            #[serde(rename = "q")]
            sequence: u64,
            #[serde(rename = "aw", default)]
            applied_wal_sequence: Option<u64>,
        }

        let record: IndexDeltaRecord = IndexDeltaRecord {
            shard_id: 4,
            sequence: 77,
            items: vec![block_item(5, "c", false)],
            meta: None,
            applied_wal_sequence: Some(31),
            upsert: true.into(),
            key_states: Vec::new(),
            shared_object_key: None,
            relocated_from: Vec::new(),
            relocated_elements: Vec::new(),
        };
        let mut packed = Vec::new();
        let mut ser = rmp_serde::Serializer::new(&mut packed).with_struct_map();
        serde::Serialize::serialize(&record, &mut ser).unwrap();
        let mut payload =
            vec![index_container_byte(INDEX_LOG_CODEC_MSGPACK, INDEX_LOG_SHAPE_DELTA)];
        payload.extend_from_slice(&packed);

        let probe: AnchorProbe = decode_index_payload(&payload).unwrap();
        assert_eq!(probe.sequence, 77);
        assert_eq!(probe.applied_wal_sequence, Some(31));

        // And the bytes GC would retain are the bytes it was given.
        let retained = payload.clone();
        let again: AnchorProbe = decode_index_payload(&retained).unwrap();
        assert_eq!(again.sequence, 77);
        assert_eq!(retained, payload, "GC must retain the payload untouched");
    }

    /// A container written by a newer binary is refused with a clear error rather than
    /// mis-parsed. Silently mis-reading a durable record is the failure worth preventing.
    #[test]
    fn an_unknown_payload_codec_is_refused_not_guessed_at() {
        let mut payload = vec![index_container_byte(9, INDEX_LOG_SHAPE_DELTA)];
        payload.extend_from_slice(b"whatever a later format puts here");
        let result: Result<IndexDeltaRecord, _> = decode_index_payload(&payload);
        match result {
            Err(IndexLogError::Encoding(message)) => {
                assert!(message.contains('9'), "the error should name the codec: {message}")
            }
            other => panic!("an unknown codec must be refused, got {other:?}"),
        }

        // An empty payload has no container byte at all, and is refused the same way.
        let result: Result<IndexDeltaRecord, _> = decode_index_payload(&[]);
        assert!(matches!(result, Err(IndexLogError::Encoding(_))));
    }

    /// A RECORD THE BINARY ENCODER CANNOT PACK IS AN ERROR, NOT A JSON RECORD NO READER TAKES.
    ///
    /// Both encoders used to fall through to JSON when msgpack refused a record, on the stated
    /// ground that the reader still takes it. This pins that it does not: a bare JSON record
    /// starts with `{`, which `decode_index_payload` reads as codec 7, and refuses by name. A
    /// record written that way was framed and checksummed like any other and only failed at the
    /// next load.
    ///
    /// No record type in this tree fails to pack (they all derive `Serialize`), so the failure is
    /// MADE: `Refuses` serialises fine to a human-readable format and errors on a binary one, which
    /// is exactly the shape of failure the fallback existed for. It is the only way to drive the
    /// arm, and the control is the same value through a human-readable serializer succeeding.
    #[test]
    fn a_record_the_binary_encoder_cannot_pack_is_refused_not_written_as_unreadable_json() {
        struct Refuses;
        impl serde::Serialize for Refuses {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                if serializer.is_human_readable() {
                    serializer.serialize_str("fine as text")
                } else {
                    Err(serde::ser::Error::custom("refused by a binary serializer"))
                }
            }
        }

        // CONTROL: the value is serialisable, so the refusals below are the BINARY encoder's.
        assert!(serde_json::to_vec(&Refuses).is_ok());

        // ---- the buffer-reusing encoder: an error, and the buffer left EMPTY.
        let mut out = vec![0xAA; 16];
        let err = encode_index_payload_into(&Refuses, INDEX_LOG_SHAPE_DELTA, &mut out)
            .expect_err("a record msgpack refuses was written anyway");
        assert!(matches!(err, IndexLogError::Encoding(_)), "{err:?}");
        assert!(out.is_empty(), "a half-written payload was left in the buffer: {out:?}");

        // ---- the allocating encoder.
        let err = encode_index_payload(&Refuses, INDEX_LOG_SHAPE_DELTA)
            .expect_err("a record msgpack refuses was written anyway");
        assert!(matches!(err, IndexLogError::Encoding(_)), "{err:?}");

        // ---- WHY an error beats the fallback: JSON of a record is not readable by this build.
        let a_record = IndexLogRecord {
            shard_id: 1,
            sequence: 2,
            index: serde_json::Value::Null,
        };
        let bare_record = serde_json::to_vec(&a_record).unwrap();
        assert_eq!(
            bare_record[0], b'{',
            "a JSON record starts with the byte the container reads as codec 7"
        );
        let refused: Result<IndexLogRecord, _> = decode_index_payload(&bare_record);
        match refused {
            Err(IndexLogError::Encoding(message)) => assert!(
                message.contains('7'),
                "the reader should refuse a bare JSON record as codec 7: {message}"
            ),
            other => panic!("a bare JSON record was read back, so the fallback was safe: {other:?}"),
        }

        // ---- CONTROL: a record that packs still encodes, in both encoders, with a container byte.
        let ok = a_record;
        let mut buffer = Vec::new();
        encode_index_payload_into(&ok, INDEX_LOG_SHAPE_DELTA, &mut buffer).unwrap();
        assert_eq!(index_container_parts(buffer[0]), (INDEX_LOG_CODEC_MSGPACK, INDEX_LOG_SHAPE_DELTA));
        let allocated = encode_index_payload(&ok, INDEX_LOG_SHAPE_DELTA).unwrap();
        assert_eq!(buffer, allocated);
    }

    /// NO JSON ENCODE ARM IS LEFT IN THE TWO INDEX-LOG PAYLOAD ENCODERS.
    ///
    /// The test above drives the failure; this sees an arm nobody reaches YET. It reads each
    /// function's own code with comment lines removed, anchored on its declaration up to the next
    /// function, and its POSITIVE CONTROL is the log's own record reader of legacy lines in this
    /// file, which calls `serde_json`: a scan that could not see a `serde_json` call at all would
    /// pass over any encoder.
    #[test]
    fn no_json_encode_arm_is_left_in_the_index_log_payload_encoders() {
        let source = include_str!("index_log.rs");
        fn body(source: &'static str, from: &str, to: &str) -> String {
            let start = source
                .find(from)
                .unwrap_or_else(|| panic!("no declaration {from}"));
            let rest = &source[start..];
            let end = rest[from.len()..]
                .find(to)
                .unwrap_or_else(|| panic!("no declaration {to} after {from}"))
                + from.len();
            rest[..end]
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n")
        }
        let into = body(
            source,
            "pub(crate) fn encode_index_payload_into<",
            "pub(crate) fn encode_index_payload<",
        );
        let alloc = body(
            source,
            "pub(crate) fn encode_index_payload<",
            "pub(crate) fn decode_index_payload<",
        );
        for (name, code) in [("encode_index_payload_into", &into), ("encode_index_payload", &alloc)] {
            assert!(code.len() > 300, "{name}: the scan found almost nothing");
            assert!(
                code.contains("rmp_serde::Serializer"),
                "{name} is not the msgpack encoder this scan thinks it is"
            );
            assert!(
                !code.contains("serde_json"),
                "{name} still reaches for serde_json: a JSON encode arm survives, and the reader \
                 refuses what it writes"
            );
        }
        // The control: this file's struct definitions name `serde_json::Value`, so the scan's
        // notion of "contains serde_json" is demonstrably able to fire on code in this file.
        let record_def = body(
            source,
            "pub struct IndexLogRecord {",
            "pub enum IndexItemKind {",
        );
        assert!(
            record_def.contains("serde_json::Value"),
            "the control no longer sees a serde_json use, so this scan could pass over an encoder"
        );
    }

    /// An item that omits its default-valued fields still decodes, with those defaults.
    ///
    /// This is what makes omitting them safe in ONE step, with no ordering between writers and
    /// readers. A renamed field or a changed type breaks an old reader -- it meets a name it does
    /// not know, or a type it refuses. An ABSENT field with `#[serde(default)]` is a case every
    /// reader already handles, including ones deployed long before this.
    ///
    /// So the property to pin is that the fields really do carry defaults, and that a record
    /// written without them comes back saying the same thing.
    #[test]
    fn an_item_missing_its_default_fields_still_decodes() {
        // A record from a writer that omits everything default-valued.
        #[derive(serde::Serialize)]
        struct Sparse {
            #[serde(rename = "k")]
            kind: IndexItemKind,
            #[serde(rename = "rb")]
            routing_bucket: u32,
            #[serde(rename = "pk")]
            block_ref_key: String,
            #[serde(rename = "ok")]
            object_key: String,
            #[serde(rename = "mi")]
            model_id: String,
            #[serde(rename = "oi")]
            object_id: u64,
        }

        let sparse = Sparse {
            kind: IndexItemKind::Block,
            routing_bucket: 8539,
            block_ref_key: "17665223918442101733".to_string(),
            object_key: "tenant/7/object/000000123".to_string(),
            model_id: "string".to_string(),
            object_id: 12_345,
        };
        let encoded = encode_as_map(&sparse, INDEX_LOG_SHAPE_DELTA);
        let decoded: IndexItem =
            decode_index_payload(&encoded).expect("an item missing defaults must decode");

        // THE THREE DERIVED SLOTS ARE READ AT THE WIRE, because they are no longer fields.
        // Their defaults are the subject of this half, and the wire row is where a default
        // actually lands -- asserting them after the conversion would assert a derivation
        // instead of the stored value.
        let sparse_wire: IndexItemWire =
            decode_index_payload(&encoded).expect("the sparse row must decode as a wire row");
        assert!(!sparse_wire.in_log, "in_log must default to false when absent");
        assert_eq!(sparse_wire.block_id, 0, "page_id must default to zero when absent");
        assert_eq!(sparse_wire.size, 0, "size must default to zero when absent");

        assert!(!decoded.deleted, "deleted must default to false when absent");
        assert!(
            decoded.entry.is_none(),
            "a row that wrote no address has no payload"
        );
        assert_eq!(decoded.routing_bucket, 8539, "what WAS written must survive");
        assert_eq!(decoded.object_key.as_ref(), "tenant/7/object/000000123");

        // And a full item still round-trips: skipping is about what is written, not what is meant.
        let full = IndexItem {
            kind: IndexItemKind::Block,
            routing_bucket: 8539,
            block_ref_key: "17665223918442101733".to_string(),
            object_key: "tenant/7/object/000000123".into(),
            model_id: "string".to_string(),
            object_id: 12_345,
            // AN ADDRESS, DELIBERATELY. This half's subject is that a NON-DEFAULT value in each
            // slot is still written, and the three derived slots only carry non-defaults when
            // there is an address to derive them from. A length of 4096 and a block id of 7 make
            // `sz` and `pi` non-default; `il` is then false, because a row holding a block id is
            // not log-resident. The fixture used to state `block_id: 7` and `in_log: true`
            // together, which the derivation says cannot both be true.
            entry: Some(crate::block_store::ElementEntry::from_parts(
                42, 1_048_576, 4096, Some(7), None,
            )),
            deleted: true,
        };
        let round_tripped: IndexItem = decode_index_payload(
            &encode_index_payload(&full, INDEX_LOG_SHAPE_DELTA).expect("encode"),
        )
        .expect("decode");
        // READ AT THE WIRE, for the same reason as the sparse half: these are slots now.
        let full_wire: IndexItemWire = decode_index_payload(
            &encode_index_payload(&full, INDEX_LOG_SHAPE_DELTA).expect("encode"),
        )
        .expect("decode");
        assert_eq!(full_wire.block_id, 7, "a set page_id must still be written");
        assert!(
            !full_wire.in_log,
            "a row holding a block id is not log-resident, so this slot is written false"
        );
        // `sz` IS THE STRIP SENTINEL. The size equals the address length by construction now, so
        // the encoder always writes zero here and the reader derives 4096 back from the address.
        // That is the harvest the conditional strip used to take only when the two agreed.
        assert_eq!(0, full_wire.size, "the size slot carries the strip sentinel");
        assert_eq!(
            4096,
            round_tripped
                .entry
                .as_ref()
                .expect("the payload survives")
                .length(),
            "and the length comes back from the address"
        );
        assert!(round_tripped.deleted, "a true deleted must still be written");
    }

    /// A block handle reads whether it was written as a number or as text.
    ///
    /// The handle is a `u64` everywhere but the log, where it is stringified -- 20 bytes of a
    /// 161-byte item. Moving the writer to the number cannot come first: msgpack refuses a type it
    /// was not expecting rather than degrading, so a reader that only knows the string shape fails
    /// outright on a log the new writer produced.
    ///
    /// This pins the half that lands first. Readers take both; the writer still emits text.
    #[test]
    fn a_block_handle_reads_as_a_number_or_a_string() {
        // The same field names the item uses, with the handle as a NUMBER -- what a future writer
        // would produce.
        #[derive(serde::Serialize)]
        struct NumericHandle {
            #[serde(rename = "k")]
            kind: IndexItemKind,
            #[serde(rename = "rb")]
            routing_bucket: u32,
            #[serde(rename = "pk")]
            block_ref_key: u64,
            #[serde(rename = "ok")]
            object_key: String,
            #[serde(rename = "mi")]
            model_id: String,
            #[serde(rename = "oi")]
            object_id: u64,
            #[serde(rename = "pi")]
            block_id: u64,
            #[serde(rename = "sz")]
            size: u64,
            #[serde(rename = "il")]
            in_log: bool,
            #[serde(rename = "d")]
            deleted: bool,
        }

        let handle = 17_665_223_918_442_101_733u64;
        let numeric = NumericHandle {
            kind: IndexItemKind::Block,
            routing_bucket: 8539,
            block_ref_key: handle,
            object_key: "tenant/7/object/000000123".to_string(),
            model_id: "string".to_string(),
            object_id: 12_345,
            block_id: 7,
            size: 4096,
            in_log: false,
            deleted: false,
        };
        let as_number = encode_as_map(&numeric, INDEX_LOG_SHAPE_DELTA);
        let decoded: IndexItem =
            decode_index_payload(&as_number).expect("a numeric handle must decode");
        assert_eq!(
            decoded.block_ref_key,
            handle.to_string(),
            "a handle written as a number must come back as the same handle"
        );
        assert_eq!(decoded.routing_bucket, 8539, "the rest of the item must survive too");

        // The text shape still reads, and is still what gets written.
        let textual = IndexItem {
            kind: IndexItemKind::Block,
            routing_bucket: 8539,
            block_ref_key: handle.to_string(),
            object_key: "tenant/7/object/000000123".into(),
            model_id: "string".to_string(),
            object_id: 12_345,
            // ADDRESS-LESS BY DESIGN: this fixture measures a floor, so it stays at
            // the floor. An address would take the row from one nil to a six-slot
            // array -- bigger, not smaller -- and the size it stated was never
            // restored, because there was no address to derive it from.
            entry: None,
            deleted: false,
        };
        let as_text = encode_as_map(&textual, INDEX_LOG_SHAPE_DELTA);
        let round_tripped: IndexItem = decode_index_payload(&as_text).expect("text must decode");
        assert_eq!(round_tripped.block_ref_key, handle.to_string());

        // The writer now emits the number, so `as_text` above is ALSO numeric and the two are no
        // longer a text-vs-number comparison -- they are two different structs. `NumericHandle`
        // is a hand-rolled mirror that does not skip its false bools, where `IndexItem` does, so
        // it comes out SEVEN BYTES LARGER despite carrying the same handle. Comparing them was
        // only ever meaningful while the text penalty outweighed that difference.
        //
        // Compare like with like instead: the same item, with a handle that parses as a number
        // and one of the same length that does not.
        let mut unparseable = textual.clone();
        unparseable.block_ref_key = format!("x{}", &handle.to_string()[1..]);
        assert_eq!(
            unparseable.block_ref_key.len(),
            handle.to_string().len(),
            "the two handles must be the same length or the comparison measures the length"
        );
        let as_forced_text =
            encode_as_map(&unparseable, INDEX_LOG_SHAPE_DELTA);
        assert!(
            as_forced_text.len() > as_text.len(),
            "a handle that parses should be written as a number and be smaller: text {} vs number {}",
            as_forced_text.len(),
            as_text.len()
        );
        println!(
            "  HANDLE same item, 20-char handle: as text {} B, as a number {} B (saves {} B a record)",
            as_forced_text.len(),
            as_text.len(),
            as_forced_text.len() - as_text.len()
        );
        println!(
            "  HANDLE text {} B vs number {} B ({} B a record if the writer ever moves)",
            as_text.len(),
            as_number.len(),
            as_text.len().saturating_sub(as_number.len())
        );
    }

    /// Stripping the address repeats and putting them back returns the item that went in.
    ///
    /// The shape that decides this is the third one: an address whose object id DIFFERS from the
    /// item's. Stripping must leave it alone, or the restore would overwrite a real value with the
    /// item's -- silently pointing an index entry at the wrong object. The fourth covers an address
    /// that never had one, where restore fills from the item, which is what the WAL does too.
    #[test]
    fn the_address_repeats_round_trip() {
        let object_id = 12_345_678_901_234_567u64;
        let bucket = 8539u32;
        let build = |address: Option<crate::block_store::ElementEntry>| IndexItem {
            kind: IndexItemKind::Block,
            routing_bucket: bucket,
            block_ref_key: 17_665_223_918_442_101_733u64.to_string(),
            object_key: "tenant/7/object/000000123".into(),
            model_id: "string".to_string(),
            object_id,
            deleted: false,
            // The address arrives as the closure's parameter, so it becomes the payload directly
            // and the `None` case in the table below still builds an address-less row. The three
            // slots stated here were this address's own derivation.
            entry: address,
        };
        let cases = [
            ("no address", None),
            ("address repeats both", Some(crate::block_store::ElementEntry::from_parts(
                42, 1_048_576, 4096, Some(7), Some(object_id), ))),
            ("address holds a DIFFERENT object", Some(crate::block_store::ElementEntry::from_parts(
                42, 0, 0, None, Some(object_id + 1), ))),
            ("address holds neither", Some(crate::block_store::ElementEntry::from_parts(
                42, 0, 0, None, None, ))),
        ];

        for (label, address) in cases {
            let original = build(address);
            let mut stripped = original.clone();
            stripped.strip_address_repeats();

            let payload = encode_index_payload(&stripped, INDEX_LOG_SHAPE_DELTA).expect("encode");
            let mut back: IndexItem = decode_index_payload(&payload).expect("decode");
            back.restore_address_repeats();

            match label {
                // NEITHER IS RESTORED ANY MORE, and there is nothing left to restore: an address
                // has nowhere to put a routing bucket and nowhere to put an object id. The item's
                // own fields are the only copy on the wire, which is what the stripping was
                // arranging for, and `derived_object_id` turns the terms back into the id.
                "address holds neither" => {
                    assert!(back.entry.is_some(), "{label}: address survives");
                    assert_eq!(back.object_id, object_id, "{label}: the item carries the id");
                    assert_eq!(back.routing_bucket, bucket, "{label}");
                }
                _ => assert_eq!(back, original, "{label} did not round-trip"),
            }
        }
    }


    /// THE TWELVE STORED SLOTS DID NOT MOVE, ASSERTED AS SLOTS AND NOT AS A DIGEST.
    ///
    /// # WHY NOT A DIGEST, AND WHY NOT A ROUND TRIP
    ///
    /// A raw byte digest of an encoded row cannot be compared against anything: there is no
    /// previous build to hash, and goldening one from this build proves the code equals itself.
    /// And a ROUND TRIP cannot see this at all -- `encode` then `decode` agrees with itself
    /// whatever the slots are called or wherever they sit, which is exactly why the shared-key
    /// hoist test keeps passing while the bytes its fixture emits change. **A round trip cannot
    /// detect a change in what gets encoded.**
    ///
    /// So the row is decoded as a POSITIONAL ARRAY and each slot is checked where it sits. That
    /// states the wire contract rather than restating the encoder, and it fails if a slot is
    /// reordered, retired, added, or given a different value -- any of which is a stored-format
    /// change on a log that is positional and carries no version. (It does NOT "refuse a length
    /// mismatch" -- see the correction on [`IndexItem::entry`]. A mismatch is refused by SLOT
    /// TYPING where the types disagree, and a row short at the TAIL is accepted with its missing
    /// slots defaulted.)
    ///
    /// # THE THREE DERIVED SLOTS ARE THE POINT
    ///
    /// `pi`, `sz` and `il` are no longer fields. They are computed in the serializer from the
    /// address, so this is where "the bytes did not move" is actually proved: the block id slot
    /// still carries the address's block id, the size slot carries the strip sentinel, and the
    /// log-resident slot still carries `block_id().is_none()`.
    /// A STORED DELTA ROW THAT NAMES ITS ELEMENT, AS BYTES, CAPTURED BEFORE THE WRITER COULD NOT.
    ///
    /// 44 bytes, twelve positional slots, produced by the capture helper that stood here, from
    /// the production authority and the production strip pass. Slot 5 holds `"f0"`, which is what
    /// `engine::collect_upsert_index_items` used to put there for a hash field, before both the
    /// field and the helper were removed.
    ///
    /// NEVER REGENERATE THIS, AND THERE IS NOTHING LEFT TO REGENERATE IT WITH.
    /// `capture_a_stored_row_that_names_its_element` stood below and is DELETED with the field:
    /// `IndexItem` has no slot for an element name, so the helper could not build the row it
    /// captured. These bytes are now the only record of the shape in the tree. A golden holding
    /// YESTERDAY'S INPUT keeps its bytes; what moves is the assertions about what this binary
    /// derives FROM them.
    ///
    /// # ITS PURPOSE HAS INVERTED, AND THAT IS WHY IT IS KEPT RATHER THAN RETIRED
    ///
    /// These twelve slots are now the RETIRED shape. `INDEX_ITEM_SLOTS` is eleven, so this row is
    /// REFUSED -- and that makes it the only fixture in the tree that can drive the refusal against
    /// bytes a build actually stored, rather than against a row this binary wrote and then chopped.
    /// A golden whose only purpose was old-format TOLERANCE would come off under a pre-release
    /// format change; this one's purpose is now the opposite of tolerance, so its bytes stay and the
    /// assertions over them invert. That inversion is the change, and it is written at each arm.
    ///
    /// AND IT IS STILL THE SOURCE OF THE CURRENT SHAPE'S FIXTURE. `the_golden_without_its_element_name`
    /// below excises slot 5 from these bytes, which is EXACTLY the edit this step makes to the
    /// format -- and it is checked against what this binary writes rather than trusted, so ten of
    /// the eleven slots of the current-shape fixture still come off a build that stored them.
    const A_STORED_ROW_THAT_NAMES_ITS_ELEMENT: &str =
        "9c00cd215ba0ac756e67617465642f6861736801a26630000795cf0000002a00100000cd100007c00700c2c2";

    /// A STORED TWELVE-SLOT ROW IS REFUSED, BY NAME, AND THE ELEVEN-SLOT SHAPE LOADS.
    ///
    /// # WHAT THIS ARM USED TO SAY, AND WHY ITS SUBJECT INVERTED
    ///
    /// It was `a_stored_row_naming_its_element_decodes_and_its_name_is_still_readable`, and it
    /// asserted the opposite of what is asserted below: that the twelve-slot golden DECODES, that
    /// the wire row recovers `"f0"` out of slot 5, and that the handle the reader rebuilds from it
    /// is the page-named spelling. Every one of those was true while the row carried a slot nothing
    /// read. The slot is gone, the row is eleven slots, and a stored twelve-slot row is now refused
    /// -- so the arm keeps its fixture and inverts its claim. Kept as one test rather than split
    /// into "the old one is deleted" and "a new one is added", because the thing worth reading here
    /// is which way round the statement goes.
    ///
    /// # WHAT IT PINS
    ///
    ///   1. THE BYTES, UNCHANGED. Twelve slots, slot 5 is `"f0"`, slot 2 is empty. Facts about a
    ///      stored row, stable forever -- and 3 is what makes 2 load-bearing: the composite handle
    ///      was stripped, so slot 5 was the element name's ONLY home on a stored row.
    ///   2. THE REFUSAL, IN BOTH DECODE ARMS AND BY NAME. `IndexItem` and `IndexItemWire` both
    ///      refuse, the message names BOTH arities, and it is the ARITY that is complained about
    ///      rather than a type -- a refusal for the wrong reason is not a passing control, and
    ///      "wrong msgpack marker" would be the decoder tripping over the shift rather than the gate
    ///      talking.
    ///   3. NOT HALF-APPLIED. Asserted as `is_err()` on the whole decode, which is the only way a
    ///      twelve-slot row cannot become an item with a slot invented or dropped.
    ///   4. THE CONTROL, WHICH IS WHAT STOPS THIS PASSING FOR THE WRONG REASON. The same stored row
    ///      with slot 5 EXCISED decodes, and decodes as the row it is -- object key, model, address
    ///      and tombstone flag all intact. A decoder that refused everything would satisfy 2 and 3
    ///      and fail here.
    ///   5. AND THE EXCISED FIXTURE IS WHAT THIS BINARY WRITES, byte for byte. That is the
    ///      load-bearing check on the fixture itself: it says the eleven-slot row below is the
    ///      production shape and not an arrangement of this test's own, so ten of its eleven slots
    ///      are still bytes a build stored.
    #[test]
    fn a_stored_twelve_slot_row_is_refused_by_arity_and_the_eleven_slot_shape_loads() {
        let bytes =
            hex::decode(A_STORED_ROW_THAT_NAMES_ITS_ELEMENT).expect("the golden is valid hex");
        // A TRUNCATED PASTE IS THE ONE WAY A BYTE LITERAL GOES WRONG IN SILENCE.
        assert_eq!(
            44,
            bytes.len(),
            "the golden is {} B, not the 44 B that were captured -- the literal has been edited",
            bytes.len()
        );

        // (1) READ OFF THE BYTES, as a generic value, so the assertions name POSITIONS and no
        // struct re-imposes the mapping under test. These three are facts about a stored row and
        // do not move with this change.
        let row: serde_json::Value =
            rmp_serde::from_slice(&bytes).expect("the golden decodes as a generic value");
        let slots = match &row {
            serde_json::Value::Array(slots) => slots,
            other => panic!("the golden is not an array, it is {other:?} -- the log is POSITIONAL"),
        };
        assert_eq!(12, slots.len(), "the golden holds {} slots, not 12", slots.len());
        assert_eq!(
            Some("f0"),
            slots[5].as_str(),
            "slot 5 of the stored row is {:?}, not the element name this fixture exists to hold",
            slots[5]
        );
        assert_eq!(
            Some(""),
            slots[2].as_str(),
            "slot 2 is {:?}; the whole point of this golden is that the composite handle was \
             cleared, so the element name is not also spelled there",
            slots[2]
        );
        println!("[golden] 12 slots, slot5={:?}, slot2={:?}", slots[5], slots[2]);

        // (2) AND (3) THE REFUSAL, ON THE PATH A LOAD TAKES. `IndexItem` rides
        // `serde(from = "IndexItemRow")`, so the arity gate is on this decode and nowhere else.
        let refused = rmp_serde::from_slice::<IndexItem>(&bytes);
        match &refused {
            Err(error) => println!("[refused] IndexItem: {error}"),
            Ok(item) => println!("[refused] IndexItem: ACCEPTED, deleted={}", item.deleted),
        }
        let message = refused
            .expect_err(
                "a stored TWELVE-slot row decoded into an IndexItem. The row is eleven slots now, \
                 so accepting a twelve-slot one means a slot was dropped or invented in silence -- \
                 a store that loads and then cannot be dumped, with no error anywhere",
            )
            .to_string();
        assert!(
            message.contains("positional slots"),
            "the row was refused, but not on its ARITY: {message}. A refusal for an unintended \
             reason is not a passing control -- a shifted slot also fails as a type mismatch, and \
             THAT failure would survive the arity gate being deleted"
        );
        assert!(
            message.contains("12") && message.contains("11"),
            "the refusal does not name BOTH arities: {message}. Naming only one leaves whoever \
             reads a load failure to guess which shape the store is in"
        );

        // AND THE OTHER ARM, WHICH REFUSES FOR A DIFFERENT REASON AND IS ASSERTED SEPARATELY.
        // `IndexItemWire` is deserialized by the DERIVE, so it never reaches `IndexItemRow`'s gate:
        // what refuses it is `rmp_serde` comparing the array header against the slots the visitor
        // consumed and rejecting the LEFTOVER. Two mechanisms, so two assertions -- folding them
        // into one loop over a shared message check is how a test comes to assert that both arms
        // share a gate they do not.
        let wire = rmp_serde::from_slice::<IndexItemWire>(&bytes);
        match &wire {
            Err(error) => println!("[refused] IndexItemWire: {error}"),
            Ok(_) => println!("[refused] IndexItemWire: ACCEPTED"),
        }
        assert!(
            wire.is_err(),
            "the wire row accepted twelve slots into eleven fields. rmp_serde refuses a leftover \
             element, so this means the struct still has a field for the slot"
        );

        // (4) THE CONTROL: the same stored row, with the slot this step removes EXCISED.
        let current = the_golden_without_its_element_name();
        assert_eq!(
            41,
            current.len(),
            "excising a two-character fixstr drops 3 bytes of 44; this is {} B",
            current.len()
        );
        let item: IndexItem = rmp_serde::from_slice(&current)
            .expect("the eleven-slot shape of the same stored row must load");
        assert_eq!(
            "ungated/hash", &*item.object_key,
            "the eleven-slot row decoded as some other row, so the slots did not simply close up"
        );
        assert_eq!("hash", item.model_id, "the model spelling moved with the excision");
        assert_eq!(8539, item.routing_bucket, "the routing bucket moved with the excision");
        let address = item.entry.as_ref().expect("the eleven-slot row carries its address");
        assert_eq!(Some(7), address.block_id(), "the address lost its block id");
        assert!(!item.deleted, "the captured row is a live row and must stay one");
        assert!(
            item.block_ref_key.is_empty(),
            "slot 2 is the stripped handle and must still arrive empty"
        );

        // (5) AND IT IS WHAT THE WRITER EMITS. This is what makes the fixture above production
        // shape rather than this test's own arrangement.
        let rewritten = rmp_serde::to_vec(&item).expect("re-encode the decoded row");
        assert_eq!(
            current,
            rewritten,
            "the eleven-slot fixture is not what this binary writes for the row it decodes to. \
             Excising slot 5 from the stored bytes is supposed to BE the format change, so a \
             difference here means the writer and this fixture disagree about the current shape"
        );
        println!("[current] 11 slots, {} B, byte-identical to what the writer emits", current.len());
    }

    #[test]
    fn the_eleven_stored_slots_are_in_order_and_the_three_derived_ones_carry_their_derivation() {
        let address =
            crate::block_store::ElementEntry::from_parts(42, 1_048_576, 4096, Some(7), None);
        let item = IndexItem {
            kind: IndexItemKind::Block,
            routing_bucket: 8539,
            block_ref_key: "17665223918442101733".to_string(),
            object_key: "tenant/7/object/000000123".into(),
            model_id: "string".to_string(),
            object_id: 12_345,
            entry: Some(address.clone()),
            deleted: false,
        };

        // THE POSITIONAL SHAPE. Decoded as a generic value so the ASSERTIONS name positions,
        // not fields -- a struct would re-impose the very mapping under test.
        let bytes = rmp_serde::to_vec(&item).expect("encode the row positionally");
        let row: serde_json::Value =
            rmp_serde::from_slice(&bytes).expect("the row decodes as a generic value");
        let slots = match &row {
            serde_json::Value::Array(slots) => slots,
            other => panic!("the row is not an array, it is {other:?} -- the log is POSITIONAL"),
        };
        assert_eq!(
            11,
            slots.len(),
            "the row has {} slots, not 11. The index log is positional and carries no version, \
             and the format stamp cannot help because it guards the NAMED served index. A slot \
             leaving or arriving in the MIDDLE stops stored rows decoding -- by slot typing, not \
             by any length check -- and one leaving the TAIL used to be worse, because \
             `serde(default)` filled it in and the row then decoded wrongly in silence. \
             `IndexItemRow` refuses a row that does not carry INDEX_ITEM_SLOTS slots, so the \
             tail is loud too; this count is what the writer must keep emitting. ELEVEN since the \
             element-name slot came off; a twelve here means it has come back.",
            slots.len(),
        );

        let u = |at: usize| -> u64 {
            slots[at].as_u64().unwrap_or_else(|| {
                panic!("slot {at} is {:?}, which is not an unsigned number", slots[at])
            })
        };

        // EVERY DERIVED SLOT MOVED DOWN ONE, WHICH IS WHAT TAKING A SLOT OUT OF THE MIDDLE
        // MEANS. The positions below were 7, 9, 10 and 11 while the element-name slot sat at 5.
        // Spelled out rather than left to the reader, because an off-by-one here would assert the
        // neighbouring slot's derivation and still pass on a row where both happen to be zero.
        //
        // Slot 6 is the block id, and it is the ADDRESS'S block id.
        assert_eq!(
            address.block_id().unwrap_or_default(),
            u(6),
            "slot 6 must carry the address's block id",
        );
        // Slot 8 is the size, and it is the STRIP SENTINEL -- always zero, because the size is
        // derived from the address and so cannot differ from its length.
        assert_eq!(0, u(8), "slot 8 must carry the strip sentinel");
        // Slot 9 is the log-resident flag, derived from whether the address names a block.
        assert_eq!(
            Some(address.block_id().is_none()),
            slots[9].as_bool(),
            "slot 9 must carry `block_id().is_none()`",
        );
        // And slot 10 is the tombstone, which is still a field.
        assert_eq!(Some(false), slots[10].as_bool(), "slot 10 must carry `deleted`");

        // SLOT 5 IS THE OBJECT ID NOW, AND THAT IS THE TRIPWIRE. It held the element name, then a
        // constant nil, and now the slot is gone and its successor has moved into position 5. A
        // STRING here means an element name has come back to the row; a NIL here means the
        // constant-nil slot has come back. Asserting the type of the value that is supposed to be
        // in the vacated position catches both, which a `slots[5].is_null()` pin could not -- that
        // pin passed on exactly the shape this step removes.
        assert_eq!(
            Some(item.object_id),
            slots[5].as_u64(),
            "slot 5 carries {:?}, not the object id that moved into the vacated position. A \
             string means the element name is back; a nil means the dead slot is back",
            slots[5]
        );
        println!("[slots] 11 positional slots, with 6/8/9 carrying their derivation");

        // AND THE NAMED SHAPE IS NOT THIS ROW'S TO WRITE, which is worth saying because it
        // looks like an omission. `IndexItem`'s `Serialize` is hand-written and always calls
        // `serialize_seq(Some(INDEX_ITEM_SLOTS))`, so it ignores `with_struct_map()` -- an item encoded
        // "as a map" still comes out a sequence. The row is therefore only ever WRITTEN
        // positionally, and the named shape exists only on the READ side, for rows an older
        // binary wrote through a derived `Serialize`. Order and arity are what this test holds.
        let as_map = encode_as_map(&item, INDEX_LOG_SHAPE_DELTA);
        let still_a_sequence: Result<std::collections::BTreeMap<String, serde_json::Value>, _> =
            decode_index_payload(&as_map);
        assert!(
            still_a_sequence.is_err(),
            "an item encoded through the map writer came out as a map. Its `Serialize` is \
             hand-written positional, so this would mean the eleven slots are no longer written \
             by position -- which is a stored-format change on a log that has no version to \
             guard it.",
        );
        println!("[slots] and the row is written positionally even through the map writer");
    }

    /// A SIZE CANNOT DISAGREE WITH ITS ADDRESS, AND A STORED DISAGREEMENT IS COUNTED.
    ///
    /// # WHAT THIS TEST USED TO SAY, AND WHY ITS SUBJECT IS GONE
    ///
    /// It used to say the size strip is CONDITIONAL, and that the condition was the entire
    /// content of it: `restore_size_repeat` can only put back `address.length`, so a size
    /// stripped while it was something else is not recoverable -- the reader invents
    /// `address.length` and cannot tell it did. Its doc recorded that mutation testing found
    /// exactly that, and that dropping the equality check left the whole index-log and
    /// block-store suite green.
    ///
    /// The size is no longer a field. It is derived from the address wherever it is written, so
    /// a size that disagrees is not something this crate can construct -- the mutation that test
    /// was written to kill is now the design.
    ///
    /// WHAT MAKES THAT A STRENGTHENING RATHER THAN A DELETED GUARD is the other thing the old
    /// doc established: every item the engine writes sets `size` to `address.length`, at BOTH
    /// production construction sites. So the condition protected a case no producer produces,
    /// and removing the field turns "unproduced" into "unrepresentable". Without that sentence
    /// the two would be indistinguishable.
    ///
    /// # SO THE PURPOSE IS INHERITED, NOT DROPPED
    ///
    /// The old test's real worry was a STORED row whose size disagrees, because the reader
    /// cannot tell. That row is still possible -- an older or foreign writer could have produced
    /// one -- and the conversion from [`IndexItemWire`] now COUNTS it instead of accepting it in
    /// silence. Counted and not refused, deliberately: `restore_size_repeat` accepted such a row
    /// before, so erroring would refuse rows that load today, which is a separate decision with
    /// its own blast radius.
    ///
    /// Driven through a planted MAP row, because the in-memory type can no longer express the
    /// disagreement. That is a codec-level drive rather than a weakened assertion.
    #[test]
    fn a_size_cannot_disagree_with_the_address_and_a_stored_disagreement_is_counted() {
        let address = crate::block_store::ElementEntry::from_parts(7, 4096, 832, Some(3), None);
        assert_eq!(832, address.length(), "VACUITY: the fixture address states its length");

        let item = IndexItem {
            kind: IndexItemKind::Block,
            routing_bucket: 1024,
            block_ref_key: "k".to_string(),
            object_key: "tenant/1/object/9".into(),
            model_id: "feature".to_string(),
            object_id: 0,
            entry: Some(address.clone()),
            deleted: false,
        };

        // ONE: the encoder always writes the strip sentinel, because the size cannot differ from
        // the length it is derived from. The harvest the conditional strip took only when the two
        // agreed is now unconditional.
        let encoded = encode_index_payload(&item, INDEX_LOG_SHAPE_DELTA).expect("encode");
        let wire: IndexItemWire = decode_index_payload(&encoded).expect("decode as a wire row");
        assert_eq!(
            0, wire.size,
            "the size slot must carry the strip sentinel for every row that has an address",
        );

        // TWO: and nothing is lost -- the length comes back from the address.
        let back: IndexItem = decode_index_payload(&encoded).expect("decode");
        assert_eq!(
            832,
            back.entry.as_ref().expect("the payload survives").length(),
            "the length must come back from the address the row carries",
        );

        // THREE: a STORED row that disagrees is COUNTED. Planted as a map, because the in-memory
        // type cannot hold a disagreeing size any more.
        #[derive(serde::Serialize)]
        struct PlantedRow {
            #[serde(rename = "a")]
            address: Option<crate::block_store::ElementEntry>,
            #[serde(rename = "sz")]
            size: u64,
        }
        reset_derived_slot_disagreements();
        assert_eq!(
            0,
            derived_slot_disagreements(),
            "VACUITY: the counter must start at zero or the increment below proves nothing",
        );
        let planted = encode_as_map(
            &PlantedRow { address: Some(address.clone()), size: 999 },
            INDEX_LOG_SHAPE_DELTA,
        );
        assert_ne!(999, address.length(), "the planted case only exists while these differ");
        let _decoded: IndexItem =
            decode_index_payload(&planted).expect("a disagreeing row still decodes");
        assert!(
            derived_slot_disagreements() >= 1,
            "a stored size that disagrees with its address was accepted in silence; the counter \
             is the only thing that now notices what the conditional strip used to protect",
        );
        println!(
            "[derived-slots] a planted stored disagreement was counted: {}",
            derived_slot_disagreements()
        );
    }

    /// A NAMED STORED ROW THAT NAMES ITS ELEMENT IS REFUSED, NOT SILENTLY IGNORED.
    ///
    /// # WHAT THIS ARM USED TO BE, AND WHY THE SUBJECT INVERTED
    ///
    /// `a_stored_element_name_is_counted_when_it_is_dropped_and_a_nil_slot_is_not`. The element
    /// name was still READ off a stored row and then dropped, because `IndexItem` had no field for
    /// it, and `STORED_ELEMENT_NAMES_DROPPED` existed so the drop was not invisible. Its three
    /// conversions of a named row and two of a nil row counted to exactly 3, and that count was the
    /// whole test.
    ///
    /// THE SLOT IS GONE NOW AND SO IS THE COUNTER. A detector for a silent drop is only worth
    /// having while the drop is possible; what replaces it is a REFUSAL, and this arm drives the
    /// half of that refusal an arity check cannot see.
    ///
    /// # THE DEFECT IT CLOSES, WHICH IS A SERDE DEFAULT AND NOT A MISTAKE ANYONE MADE
    ///
    /// A derived `Deserialize` IGNORES a key it has no field for. The positional arm is refused by
    /// arity in [`IndexItemRow`] -- twelve slots against eleven, named in the message -- but a MAP
    /// has no arity. Without `deny_unknown_fields` on [`IndexItemWire`], a stored row written as a
    /// named map by a binary that still had the field would decode with its `"c"` thrown away and
    /// nothing anywhere would say so: an index that loads and then cannot be dumped. So the
    /// strictness is declared on the struct, and this is what proves it fires.
    ///
    /// # THE CONTROLS, WHICH ARE WHAT MAKE THE REFUSAL MEAN WHAT IT SAYS
    ///
    ///   * THE SAME MAP WITHOUT THE KEY MUST LOAD, and must load as the row it is. A struct that
    ///     refused every map would satisfy the subject and fail here, and that is the failure mode
    ///     a blanket `deny_unknown_fields` could actually have: the named arm is the one the
    ///     compatibility arms in this file build their fixtures through.
    ///   * THE REFUSAL MUST NAME THE KEY. "unknown field" alone would be satisfied by a typo in
    ///     the fixture; the message has to say which key, or this arm cannot tell a closed door
    ///     from a misspelled one.
    ///   * AND THE TWO PLANTED ROWS MUST DIFFER, or the control is the subject.
    #[test]
    fn a_named_stored_row_that_names_its_element_is_refused_rather_than_ignored() {
        // Planted as a MAP, because no writer left in this binary can build a row that names an
        // element -- the field it would have come from is gone, and so is the slot.
        #[derive(serde::Serialize)]
        struct PlantedRow {
            #[serde(rename = "ok")]
            object_key: std::sync::Arc<str>,
            #[serde(rename = "mi")]
            model_id: String,
            #[serde(rename = "c", skip_serializing_if = "Option::is_none")]
            element_name: Option<std::sync::Arc<str>>,
        }
        let plant = |named: Option<&str>| {
            encode_as_map(
                &PlantedRow {
                    object_key: "tenant/1/object/9".into(),
                    model_id: "feature".to_string(),
                    element_name: named.map(std::sync::Arc::from),
                },
                INDEX_LOG_SHAPE_DELTA,
            )
        };
        let names_the_element = plant(Some("f0"));
        let names_nothing = plant(None);
        assert_ne!(
            names_the_element, names_nothing,
            "the two planted rows are the same bytes, so the control is the subject"
        );

        // THE CONTROL FIRST, so a blanket refusal is ruled out before the refusal is read as a
        // gate. Both halves: it decodes, AND it decodes as the row that was planted.
        let tolerated: IndexItem = decode_index_payload(&names_nothing)
            .expect("a named row carrying no element name must still load -- that tolerance is \
                     what the aliases on IndexItemWire are for, and the compatibility arms in \
                     this file build their fixtures through it");
        assert_eq!(
            "tenant/1/object/9", &*tolerated.object_key,
            "the tolerated row decoded as something else, so this control says nothing"
        );
        assert_eq!("feature", tolerated.model_id, "the tolerated row lost its model spelling");
        println!("[named] a map with no element name still loads");

        // THE SUBJECT, ON BOTH DECODE TYPES, because `IndexItem` rides `serde(from)` over the wire
        // row and `deny_unknown_fields` sits on the wire row -- so the refusal has to be shown
        // arriving at the type a load actually asks for, not only at the one that declares it.
        for what in ["IndexItem", "IndexItemWire"] {
            let message = match what {
                "IndexItem" => decode_index_payload::<IndexItem>(&names_the_element)
                    .err()
                    .map(|error| error.to_string()),
                _ => decode_index_payload::<IndexItemWire>(&names_the_element)
                    .err()
                    .map(|error| error.to_string()),
            };
            let Some(message) = message else {
                panic!(
                    "a named stored row carrying an element name decoded into {what} with the key \
                     THROWN AWAY. A serde derive ignores an unknown key, so this is the silent \
                     drop `deny_unknown_fields` exists to stop: the store loads and then cannot be \
                     dumped, with no error anywhere"
                );
            };
            println!("[named] {what} refused: {message}");
            assert!(
                message.contains("unknown field"),
                "{what} refused the row, but not as an unknown field: {message}. A refusal for an \
                 unintended reason is not a passing control"
            );
            assert!(
                message.contains("`c`"),
                "the refusal does not name the key it refused: {message}. Without the key named, \
                 a misspelled fixture is indistinguishable from the gate firing"
            );
        }
    }

    /// `budget_exhausted` is a claim about what is LEFT OVER, and the boundary is the claim.
    ///
    /// A round whose removable count is exactly its budget removes all of it and leaves nothing,
    /// so the flag is false. One off here tells the caller in `storage_lifecycle_methods` that
    /// there is more to do on a log that is already down to its retained tail. Mutation testing
    /// found the boundary unguarded: flipping `>` to `>=` left the whole index-log suite green.
    ///
    /// Both sides are asserted, with a denominator -- a round that removed nothing would satisfy
    /// a one-sided version of this while saying nothing about either side.
    #[test]
    fn the_index_log_budget_says_exhausted_only_when_records_are_left_over() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        for value in 1..=10u64 {
            store
                .append_index_bytes(5, &fixture_index(value))
                .unwrap();
        }

        // Sequences 1..=5 sit below the floor, so five records are removable.
        const REMOVABLE: usize = 5;

        // AT the budget: all five go, nothing is left, the flag is false.
        let exact = store.gc_before_sequence_limited(5, 6, REMOVABLE).unwrap();
        assert_eq!(
            exact.dropped_segments, 0,
            "this measures the ACTIVE piece; a rolled log would put the records somewhere the \
budget does not apply and the boundary below would be about nothing",
        );
        assert_eq!(
            exact.removable_records_before_budget, REMOVABLE,
            "denominator: the round has to have found the five removable records",
        );
        assert_eq!(exact.records_removed, REMOVABLE, "and removed all of them");
        assert!(
            !exact.budget_exhausted,
            "a round that removed every removable record left nothing over, so the budget was \
not exhausted -- reporting otherwise schedules another round to find an empty log",
        );

        // BELOW the budget: one record is left over, and the flag says so.
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        for value in 1..=10u64 {
            store
                .append_index_bytes(5, &fixture_index(value))
                .unwrap();
        }
        let capped = store.gc_before_sequence_limited(5, 6, REMOVABLE - 1).unwrap();
        assert_eq!(capped.removable_records_before_budget, REMOVABLE);
        assert!(
            capped.budget_exhausted,
            "five removable records against a budget of four leaves one over, which is what the \
flag exists to say",
        );
    }

    /// What the address repeats costs, per index item.
    ///
    /// `BlockAddress` carries `object_id` and `routing_bucket`, and the item carries both again as
    /// its own fields. For a block belonging to one object they hold the same value, so the pair is
    /// written twice per item. The WAL side already strips that on its way to protobuf --
    /// `item_to_proto` drops the address's object id when it repeats the item's, and says why --
    /// and this measures whether the index log is paying what the WAL stopped paying.
    #[test]
    #[ignore]
    fn what_the_address_repeats_costs() {
        let object_id = 12_345_678_901_234_567u64;
        let bucket = 8539u32;
        let item = |address: Option<crate::block_store::ElementEntry>| IndexItem {
            kind: IndexItemKind::Block,
            routing_bucket: bucket,
            block_ref_key: 17_665_223_918_442_101_733u64.to_string(),
            object_key: "tenant/7/object/000000123".into(),
            model_id: "string".to_string(),
            object_id,
            deleted: false,
            // The address arrives as the closure's parameter, so it becomes the payload directly
            // and the `None` case in the table below still builds an address-less row. The three
            // slots stated here were this address's own derivation.
            entry: address,
        };

        // As written today: the address repeats the item's object id and routing bucket.
        let repeats = item(Some(crate::block_store::ElementEntry::from_parts(
            42, 1_048_576, 4096, Some(7), Some(object_id),
        )));
        // The same address with the two the item already states left out.
        let deduped = item(Some(crate::block_store::ElementEntry::from_parts(
            42, 1_048_576, 4096, Some(7), None,
        )));

        let a = encode_index_payload(&repeats, INDEX_LOG_SHAPE_DELTA).expect("encode").len();
        let b = encode_index_payload(&deduped, INDEX_LOG_SHAPE_DELTA).expect("encode").len();
        println!(
            "  REPEATS item {a} B with the repeats, {b} B without -- {} B, {:.1}% of the item",
            a - b,
            100.0 * (a - b) as f64 / a as f64,
        );
        assert!(a >= b, "dropping fields cannot make it larger");
    }

    /// What an index-log item is actually made of, field by field.
    ///
    /// The whole record measures 233 bytes on a real ingest. Before proposing to narrow anything,
    /// find out which field is paying for it -- a guess about which one dominates is how the last
    /// three measurements in this area went wrong.
    ///
    /// Measured by encoding the item, then encoding it again with one field cleared, and taking
    /// the difference. That prices each field in the SHAPE THE LOG ACTUALLY WRITES rather than in
    /// the size of the Rust type.
    #[test]
    #[ignore]
    fn what_an_index_item_is_made_of() {
        let full = IndexItem {
            kind: IndexItemKind::Block,
            routing_bucket: 8539,
            block_ref_key: 17_665_223_918_442_101_733u64.to_string(),
            object_key: "tenant/7/object/000000123".into(),
            model_id: "string".to_string(),
            object_id: 12_345_678_901_234_567u64,
            // The three slots this used to state were its own derivation; the codec
            // computes them where they are written.
            entry: Some(crate::block_store::ElementEntry::from_parts(
                42, 1_048_576, 4096, Some(7), Some(12_345_678_901_234_567),
            )),
            deleted: false,
        };

        let whole = encode_index_payload(&full, INDEX_LOG_SHAPE_DELTA).expect("encode").len();
        let price = |label: &str, mut cleared: IndexItem| {
            let without = encode_index_payload(&cleared, INDEX_LOG_SHAPE_DELTA).expect("encode").len();
            let _ = &mut cleared;
            println!(
                "    ITEMFIELD {label:<14} {:>4} B ({:>4.1}% of {whole})",
                whole.saturating_sub(without),
                100.0 * whole.saturating_sub(without) as f64 / whole as f64
            );
        };

        println!("  ITEM whole record {whole} B");
        price("address", IndexItem { entry: None, ..full.clone() });
        price("object_key", IndexItem { object_key: empty_object_key(), ..full.clone() });
        price("page_ref_key", IndexItem { block_ref_key: String::new(), ..full.clone() });
        price("model_id", IndexItem { model_id: String::new(), ..full.clone() });
        price("object_id", IndexItem { object_id: 0, ..full.clone() });

        assert!(whole > 0, "the probe must encode something");
    }

    /// WHAT EVERY BYTE OF AN INDEX ITEM IS SPENT ON, AS ARITHMETIC RATHER THAN AS A LITERAL.
    ///
    /// Two reconstructions, and each one is a SUM THAT HAS TO CLOSE. Neither restates a width:
    /// the literals stay where they belong -- at the declaration, as a `const` assertion, and in
    /// `engine::tests::per_item_byte_budget` -- and this says WHY each number is the number it is,
    /// so a field that moves fails here with the group it moved out of.
    ///
    ///   * RESIDENT. The declared fields in TWO GROUPS -- the eight-aligned ones, and the tail the
    ///     aligner rounds up -- plus the proof that each field is really in the group this test
    ///     puts it in. A decomposition that only adds up is satisfied by a field counted in the
    ///     wrong group and a compensating error elsewhere; asserting each member's own alignment
    ///     is what makes the split a statement rather than a coincidence.
    ///
    ///   * WIRE. A msgpack array is a header followed by its elements CONCATENATED, so the twelve
    ///     slot encodings sum to the row EXACTLY, and the test asserts they do. Each slot is
    ///     priced by encoding its own value through the same adapter the row's `Serialize` uses.
    ///
    /// WHY NOT THE DIFFERENCE METHOD, AND THE SIZE OF THE ERROR IT MAKES.
    /// `what_an_index_item_is_made_of` above clears one field and subtracts. Under a POSITIONAL
    /// encoding that does not price the slot: clearing a field writes `nil` or an empty string in
    /// the slot it already had, so the difference is value-minus-placeholder and the slot itself --
    /// which is what a format break would have to remove -- is never priced at all. Run both and
    /// the gap is exactly that placeholder: the difference probe prices the address slot at 15 B
    /// where it is 16, one byte of `nil` short, and prices `model_id` at 0 B for a slot that costs
    /// 1 -- a field it reports as free. The two probes answer different questions and the
    /// difference one reads like this one, which is the whole reason for saying so here.
    ///
    /// AND THE RESIDENT NUMBER IS NOT A PER-CORPUS COST, which is the thing most likely to be read
    /// off this test wrongly. This struct is per CHANGED BLOCK PER APPEND and transient: it is
    /// built, stripped, encoded and dropped inside one append, so what it costs at any moment is
    /// bounded by the BATCH, not by the store. `engine::tests::per_item_byte_budget`'s own corpus
    /// ranking is the evidence -- it measures eight structures at two corpus sizes and this one is
    /// not among them, because there is no corpus count to measure. The durable per-item cost of an
    /// index item is the WIRE row below, and that is the number a footprint argument wants.
    #[test]
    fn what_every_byte_of_an_index_item_is_spent_on() {
        use std::mem::{align_of, size_of};

        // ------------------------------------------------------------------
        // RESIDENT
        // ------------------------------------------------------------------
        let align = align_of::<IndexItem>();
        assert_eq!(8, align, "the groups below are an eight-aligned split");

        // Each member of the first group must actually BE eight-aligned, or it does not belong
        // to it and the split is a fiction that happens to add up.
        for (name, member) in [
            ("String", align_of::<String>()),
            ("Option<String>", align_of::<Option<String>>()),
            ("Arc<str>", align_of::<std::sync::Arc<str>>()),
            (
                "Option<Arc<str>>",
                align_of::<Option<std::sync::Arc<str>>>(),
            ),
            (
                "Option<ElementEntry>",
                align_of::<Option<crate::block_store::ElementEntry>>(),
            ),
            ("u64", align_of::<u64>()),
        ] {
            assert_eq!(
                align, member,
                "{name} is counted in the eight-aligned group and is {member}-aligned",
            );
        }
        for (name, member) in [
            ("u32", align_of::<u32>()),
            ("IndexItemKind", align_of::<IndexItemKind>()),
            ("bool", align_of::<bool>()),
        ] {
            assert!(
                member < align,
                "{name} is counted in the rounded tail and is {member}-aligned, which puts it in \
                 the other group",
            );
        }

        //   block_ref_key, model_id             : String                (2 x 24)
        //   object_key                          : Arc<str>              (16, a thin pointer and a
        //                                          length, shared with the resident entry)
        //   address                             : Option<BlockAddress>  (24: a 16-byte address
        //                                          with no niche, so the discriminant costs a word)
        //   object_id                           : u64                   (1 x 8)
        //
        // TWO WORDS LEFT THIS GROUP. `block_id` and `size` were derivations of the address --
        // `address.block_id()` and `address.length()` -- so they are computed where they are
        // written instead of stored beside it. The payload that replaced the address is the same
        // width: `Option<ElementEntry>` is 24, exactly what `Option<BlockAddress>` was.
        // TWO WORDS LEFT THIS GROUP, AND THE PRICE IS THE DISTANCE. The element name was an
        // `Option<Arc<str>>`, and `Arc<str>` is a FAT pointer, so the option cost two whole words
        // with its discriminant in the pointer's niche. 112 -> 96, which with the 8-byte tail is
        // the struct's 104. The TERM IS REMOVED rather than the total adjusted, so the sum is
        // still reconstructed from the types and still fails naming the group a field left.
        let eight_aligned = 2 * size_of::<String>()
            + size_of::<std::sync::Arc<str>>()
            + size_of::<Option<crate::block_store::ElementEntry>>()
            + size_of::<u64>();
        //   routing_bucket : u32            (4)
        //   kind           : IndexItemKind  (1, a three-variant enum with no payload)
        //   deleted        : bool           (1)
        //
        // `in_log` left this group with the other two: it was `address.block_id().is_none()`.
        let tail = size_of::<u32>() + size_of::<IndexItemKind>() + size_of::<bool>();
        let rounded_tail = (tail + align - 1) / align * align;

        println!("=== IndexItem, resident ===");
        println!("  eight-aligned group {eight_aligned:>4} B");
        println!("  tail                {tail:>4} B -> {rounded_tail} rounded");
        println!("  total               {:>4} B", size_of::<IndexItem>());

        assert_eq!(
            96, eight_aligned,
            "the eight-aligned group is {eight_aligned} B, not 96 -- a field entered or left it",
        );
        // THE STEP IS ASSERTED AS A DISTANCE, not left as two numbers in a comment. This group was
        // 112 while the row named its element, and the sixteen bytes that left are exactly what an
        // `Option<Arc<str>>` costs -- so the identity below holds only while THAT is the width that
        // left. A later change taking something else out of this group breaks it rather than
        // quietly inheriting the number.
        assert_eq!(
            112,
            eight_aligned + size_of::<Option<std::sync::Arc<str>>>(),
            "the group plus the element name's own width is {}, not the 112 it was before the name \
             came off -- so 96 was not reached by removing an `Option<Arc<str>>`",
            eight_aligned + size_of::<Option<std::sync::Arc<str>>>(),
        );
        assert_eq!(6, tail, "the tail is {tail} B of field, not 6");
        assert_eq!(8, rounded_tail, "the tail rounds to {rounded_tail}, not 8");
        assert_eq!(
            eight_aligned + rounded_tail,
            size_of::<IndexItem>(),
            "the groups add to {} and the struct is {} -- the field list here has drifted from \
             the declaration",
            eight_aligned + rounded_tail,
            size_of::<IndexItem>(),
        );

        // THE TWO SPARE BYTES, AND THEY ARE THE WHOLE VERDICT ON NARROWING THIS STRUCT.
        //
        // The tail holds 6 bytes of field in the 8 the aligner gives it -- it was 7 before
        // `in_log` left. So: a field of up to TWO BYTES added to the tail is FREE, and EVERY
        // narrowing of a tail field is worth EXACTLY ZERO -- `routing_bucket` at 16 bits leaves a
        // 4-byte tail that rounds straight back to 8, and deleting `kind` and `deleted` outright
        // leaves 4 and still rounds to 8. Shedding eight bytes means taking a WHOLE WORD out of
        // the eight-aligned group, or emptying the tail completely -- all three of its fields,
        // for one word.
        assert_eq!(
            2,
            rounded_tail - tail,
            "the tail has {} spare bytes, not 2; the narrowing verdict above is derived from \
             there being exactly two, which is what `in_log` leaving the tail bought",
            rounded_tail - tail,
        );

        // ------------------------------------------------------------------
        // WIRE
        // ------------------------------------------------------------------
        // The adapters the row's `Serialize` wraps three of its slots in. Re-declared here rather
        // than shared, because the point is to price what the row writes: if either copy drifts,
        // the closing assertion below stops summing to the row.
        struct Kind<'a>(&'a IndexItemKind);
        impl serde::Serialize for Kind<'_> {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                item_kind_as_number(self.0, s)
            }
        }
        struct Handle<'a>(&'a str);
        impl serde::Serialize for Handle<'_> {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                block_ref_key_as_number_when_it_is_one(self.0, s)
            }
        }
        struct Model<'a>(&'a str);
        impl serde::Serialize for Model<'_> {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                model_id_as_number_when_it_is_known(self.0, s)
            }
        }
        fn one<T: serde::Serialize>(value: &T) -> usize {
            rmp_serde::to_vec(value).expect("encode one slot").len()
        }

        let shard: ShardId = 7;
        let address = crate::block_store::ElementEntry::from_parts(42, 1_048_576, 4096, Some(7), None);
        let object_key = "tenant/7/object/000000123".to_string();
        let model_id = "string".to_string();
        let mut item = IndexItem {
            kind: IndexItemKind::Block,
            routing_bucket: 8539,
            block_ref_key: block_ref_key_from_parts(
                &model_id,
                &object_key,
                None,
                address.block_slab_id(),
                address.offset(),
                address.length(),
                address.block_id().unwrap_or_default(),
                address.generation().unwrap_or_default(),
            ),
            object_key: object_key.clone().into(),
            model_id: model_id.clone(),
            object_id: crate::engine::hashing::stable_block_object_id(shard, &model_id, &object_key),
            // The three slots this used to state were its own derivation; the codec
            // computes them where they are written.
            entry: Some(address.clone()),
            deleted: false,
        };

        // THE THREE DERIVED SLOTS, as the serializer computes them. Defined once so both
        // tables and the sentinel assertion price the same expressions the encoder uses.
        fn slot_block_id(item: &IndexItem) -> u64 {
            item.entry
                .as_ref()
                .and_then(|entry| entry.block_id())
                .unwrap_or_default()
        }
        fn slot_address(item: &IndexItem) -> Option<&crate::block_store::ElementEntry> {
            item.entry.as_ref()
        }
        fn slot_in_log(item: &IndexItem) -> bool {
            item.entry
                .as_ref()
                .map(|entry| entry.log_resident())
                .unwrap_or(false)
        }
        fn slot_size_written(_item: &IndexItem) -> u64 {
            0
        }

        // THE UNSTRIPPED ROW FIRST, so each strip is priced against the row that carries it.
        let before: Vec<(&str, usize)> = vec![
            ("kind", one(&Kind(&item.kind))),
            ("routing_bucket", one(&item.routing_bucket)),
            ("block handle", one(&Handle(&item.block_ref_key))),
            ("object_key", one(&item.object_key)),
            ("model", one(&Model(&item.model_id))),
            // THE ELEMENT-NAME SLOT IS NOT PRICED BECAUSE IT IS NOT WRITTEN. It stood here at
            // position 5, priced as the constant nil the encoder put in it -- one byte on every
            // row of every kind, which is exactly what this table is for showing. The slot is gone
            // and the row is eleven slots, so the line comes out: a table that priced a slot the
            // writer does not emit would not sum to the row, and the closing assertions below are
            // what would catch that.
            ("object_id", one(&item.object_id)),
            // THE THREE DERIVED SLOTS, priced as the SERIALIZER writes them. They are no longer
            // fields, but all eleven slots are still on the wire, so this stays a measurement of
            // the row rather than of the struct. `size` is the strip sentinel and so always zero.
            ("block_id", one(&slot_block_id(&item))),
            ("address", one(&slot_address(&item))),
            ("size", one(&0u64)),
            ("in_log", one(&slot_in_log(&item))),
            ("deleted", one(&item.deleted)),
        ];
        let unstripped = rmp_serde::to_vec(&item).expect("encode the row").len();

        // POSITIVE CONTROLS. Each strip has to actually FIRE on this row, or the "after" column
        // below is the cost of a writer that gave up, which reads identically to a cheap one.
        item.strip_block_ref_key_repeat();
        assert!(
            item.block_ref_key.is_empty(),
            "the composite-handle strip did not fire, so this row is not the shape the writer emits",
        );
        item.strip_size_repeat();
        // THE SENTINEL IS UNCONDITIONAL. The size is derived from the address, so it cannot
        // differ from the length and the encoder always writes zero. What used to be a
        // conditional that had to be shown firing is now a property of the type.
        assert_eq!(
            0,
            slot_size_written(&item),
            "the size slot must carry the strip sentinel",
        );
        item.strip_address_repeats();
        item.strip_object_id_repeat(shard);
        assert_eq!(0, item.object_id, "the object-id strip did not fire");

        let after: Vec<(&str, usize)> = vec![
            ("kind", one(&Kind(&item.kind))),
            ("routing_bucket", one(&item.routing_bucket)),
            ("block handle", one(&Handle(&item.block_ref_key))),
            ("object_key", one(&item.object_key)),
            ("model", one(&Model(&item.model_id))),
            // THE ELEMENT-NAME SLOT IS NOT PRICED BECAUSE IT IS NOT WRITTEN. It stood here at
            // position 5, priced as the constant nil the encoder put in it -- one byte on every
            // row of every kind, which is exactly what this table is for showing. The slot is gone
            // and the row is eleven slots, so the line comes out: a table that priced a slot the
            // writer does not emit would not sum to the row, and the closing assertions below are
            // what would catch that.
            ("object_id", one(&item.object_id)),
            // THE THREE DERIVED SLOTS, priced as the SERIALIZER writes them. They are no longer
            // fields, but all eleven slots are still on the wire, so this stays a measurement of
            // the row rather than of the struct. `size` is the strip sentinel and so always zero.
            ("block_id", one(&slot_block_id(&item))),
            ("address", one(&slot_address(&item))),
            ("size", one(&0u64)),
            ("in_log", one(&slot_in_log(&item))),
            ("deleted", one(&item.deleted)),
        ];
        let stripped = rmp_serde::to_vec(&item).expect("encode the row").len();

        // An eleven-element array is one header byte (`0x9b`, fixarray) and then the elements.
        const ARRAY_HEADER: usize = 1;
        let sum_before: usize = before.iter().map(|slot| slot.1).sum();
        let sum_after: usize = after.iter().map(|slot| slot.1).sum();

        println!("=== IndexItem, on the wire: 11 positional slots ===");
        println!("  {:<16} {:>9} {:>9}", "slot", "written", "stripped");
        for (index, (name, bytes)) in before.iter().enumerate() {
            println!("  {name:<16} {bytes:>9} {:>9}", after[index].1);
        }
        println!("  {:<16} {ARRAY_HEADER:>9} {ARRAY_HEADER:>9}", "array header");
        println!(
            "  {:<16} {:>9} {:>9}",
            "ROW",
            ARRAY_HEADER + sum_before,
            ARRAY_HEADER + sum_after
        );

        // THE CLOSING ASSERTIONS. These are what make the table a decomposition: if any slot were
        // priced through the wrong adapter, or a slot were missing from the list, the sum would
        // not be the row.
        assert_eq!(
            ARRAY_HEADER + sum_before,
            unstripped,
            "the eleven slot sizes sum to {} and the written row is {unstripped} B",
            ARRAY_HEADER + sum_before,
        );
        assert_eq!(
            ARRAY_HEADER + sum_after,
            stripped,
            "the eleven slot sizes sum to {} and the stripped row is {stripped} B",
            ARRAY_HEADER + sum_after,
        );
        assert_eq!(
            INDEX_ITEM_SLOTS,
            before.len(),
            "the row writes {INDEX_ITEM_SLOTS} slots; this table prices {}",
            before.len(),
        );
        assert!(
            stripped < unstripped,
            "the strips are supposed to make the row SMALLER: {unstripped} -> {stripped}",
        );
    }

    /// WHAT AN INDEX ITEM COSTS PER APPEND, AT THREE BATCH SIZES.
    ///
    /// The row is not the whole story and the record is not the row: a delta record carries an
    /// envelope -- shard, sequence, meta, the key states, the hoisted object key -- that a batch
    /// of one pays in full and a batch of thirty-two divides. So the per-item figure is the
    /// MARGINAL one, read off the slope between batch sizes, and a single batch size cannot tell
    /// an envelope from an item.
    ///
    /// THREE SIZES AND NOT TWO, because two points fit any line. The slope between 1 and 8 and
    /// the slope between 8 and 32 have to agree, or the thing being measured is not per-item.
    #[test]
    fn what_an_index_item_costs_per_append_at_three_batch_sizes() {
        let shard: ShardId = 7;
        let mut measured: Vec<(usize, usize)> = Vec::new();
        for count in [1usize, 8, 32] {
            let items: Vec<IndexItem> = (0..count)
                .map(|index| {
                    let object_key = format!("tenant/7/object/{index:09}");
                    let model_id = "string".to_string();
                    let address = crate::block_store::ElementEntry::from_parts(
                        42,
                        1_048_576 + index as u64 * 4096,
                        4096,
                        Some(index as u64),
                        None,
                    );
                    let mut item = IndexItem {
                        kind: IndexItemKind::Block,
                        routing_bucket: 8539,
                        block_ref_key: block_ref_key_from_parts(
                            &model_id,
                            &object_key,
                            None,
                            address.block_slab_id(),
                            address.offset(),
                            address.length(),
                            address.block_id().unwrap_or_default(),
                            address.generation().unwrap_or_default(),
                        ),
                        object_key: object_key.clone().into(),
                        model_id: model_id.clone(),
                        object_id: crate::engine::hashing::stable_block_object_id(
                            shard, &model_id, &object_key,
                        ),
                        // The three slots this used to state were its own derivation; the codec
                        // computes them where they are written.
                        entry: Some(address.clone()),
                        deleted: false,
                    };
                    item.strip_block_ref_key_repeat();
                    item.strip_size_repeat();
                    item.strip_address_repeats();
                    item.strip_object_id_repeat(shard);
                    assert!(
                        item.block_ref_key.is_empty(),
                        "the handle strip must fire, or this measures an unstripped writer",
                    );
                    item
                })
                .collect();
            let record: IndexDeltaRecord = IndexDeltaRecord {
                shard_id: shard,
                sequence: 1,
                items,
                meta: None,
                applied_wal_sequence: Some(1),
                upsert: true.into(),
                key_states: Vec::new(),
                shared_object_key: None,
                relocated_from: Vec::new(),
                relocated_elements: Vec::new(),
            };
            // The payload WITHOUT compression, so the figure is the record's own shape rather
            // than zstd's opinion of this fixture's repetitiveness.
            let bytes = rmp_serde::to_vec(&record).expect("encode the record").len();
            measured.push((count, bytes));
        }

        println!("=== a delta record, by batch size ===");
        for (count, bytes) in &measured {
            println!(
                "  {count:>3} items {bytes:>6} B  ({:>6.1} B/item all-in)",
                *bytes as f64 / *count as f64
            );
        }
        let (small, small_bytes) = measured[0];
        let (mid, mid_bytes) = measured[1];
        let (large, large_bytes) = measured[2];
        let slope_low = (mid_bytes - small_bytes) as f64 / (mid - small) as f64;
        let slope_high = (large_bytes - mid_bytes) as f64 / (large - mid) as f64;
        println!("  marginal {slope_low:.2} B/item over 1..8, {slope_high:.2} B/item over 8..32");

        assert!(
            (slope_low - slope_high).abs() < 4.0,
            "the two slopes are {slope_low:.2} and {slope_high:.2} B/item -- a per-item cost has \
             one slope, so something here scales with the record and not with the items",
        );
        assert!(
            slope_high > 0.0,
            "a record carrying more items must be larger",
        );
    }

    /// WHAT THE REMAINING NARROWING MECHANISMS ARE WORTH ON A DELTA ROW, MEASURED.
    ///
    /// `what_every_byte_of_an_index_item_is_spent_on` prices the row a writer emits for items
    /// that each name a DIFFERENT object: 119 B unstripped, 55 B stripped. That is the worst
    /// case and not the common one. A write that touches several blocks almost always touches
    /// several blocks OF ONE OBJECT, and then a sixth harvest fires that the per-slot table
    /// cannot show, because it lives on the RECORD and not on the item: the writer hoists the
    /// object key to `IndexDeltaRecord::shared_object_key` and blanks every copy. The object key
    /// is 26 of those 55 bytes, so the common row is a different number and this measures it.
    ///
    /// Then each mechanism still on the table is priced as a MEASURED re-encode of that row,
    /// not as arithmetic over the slot widths. The widths do not predict the encoding: this is
    /// msgpack, which writes the smallest form of a VALUE and is indifferent to the Rust type
    /// the value came out of. That single fact kills the first candidate outright, and only a
    /// measurement shows it -- an arithmetic argument from `size_of` would have predicted a win.
    ///
    /// WHAT EACH VERDICT COSTS, AND WHICH ARE SLOT-PRESERVING. The row is a positional array
    /// with no field name written anywhere, so a mechanism that changes the NUMBER of slots
    /// shortens the array and every already-written row stops decoding. That is a format break
    /// and a stamp. A mechanism that keeps the arity and writes a cheaper value into one slot is
    /// not: an old row carries the dear value and restores as a no-op. So the two classes are
    /// priced separately and the cheap-looking one is usually the one that breaks the format.
    ///
    /// AND ONE SLOT-REMOVING MECHANISM HAS NOW BEEN SPENT, which is why this doc no longer says
    /// "twelve". The element-name slot came off -- twelve slots to eleven -- and it cost exactly
    /// what this paragraph predicts: every already-written row stops decoding, a refusal naming
    /// both arities, and `engine::SHARD_INDEX_FORMAT_VERSION` at 13. The verdicts below are
    /// unchanged in kind; only the arity they are measured against moved.
    #[test]
    fn what_the_remaining_index_item_mechanisms_are_worth() {
        let shard: ShardId = 7;
        let model_id = "string".to_string();
        let object_key = "tenant/7/object/000000123".to_string();

        // Eight blocks of ONE object -- the shape the hoist was built for.
        let build = || -> Vec<IndexItem> {
            (0..8u64)
                .map(|index| {
                    let address = crate::block_store::ElementEntry::from_parts(
                        42,
                        1_048_576 + index * 4096,
                        4096,
                        Some(index),
                        None,
                    );
                    let mut item = IndexItem {
                        kind: IndexItemKind::Block,
                        routing_bucket: 8539,
                        block_ref_key: block_ref_key_from_parts(
                            &model_id,
                            &object_key,
                            None,
                            address.block_slab_id(),
                            address.offset(),
                            address.length(),
                            address.block_id().unwrap_or_default(),
                            address.generation().unwrap_or_default(),
                        ),
                        object_key: object_key.clone().into(),
                        model_id: model_id.clone(),
                        object_id: crate::engine::hashing::stable_block_object_id(
                            shard, &model_id, &object_key,
                        ),
                        // The three slots this used to state were its own derivation; the codec
                        // computes them where they are written.
                        entry: Some(address.clone()),
                        deleted: false,
                    };
                    // The writer's order, which is load-bearing: the handle strip DERIVES from
                    // `object_key`, so blanking the key before it runs makes it decline.
                    item.strip_block_ref_key_repeat();
                    item.strip_size_repeat();
                    item.strip_address_repeats();
                    item.strip_object_id_repeat(shard);
                    item
                })
                .collect()
        };

        let row = |item: &IndexItem| rmp_serde::to_vec(item).expect("encode a row").len();

        // POSITIVE CONTROLS on the four item strips. Without these the "common row" below is
        // the cost of a writer that gave up, which reads identically to a cheap one.
        let distinct = build();
        assert!(
            distinct[0].block_ref_key.is_empty(),
            "the composite-handle strip did not fire",
        );
        // THE SENTINEL IS UNCONDITIONAL, so there is no conditional left to show firing: the
        // size is derived from the address and the encoder always writes zero.
        assert!(
            distinct[0].entry.is_some(),
            "the row carries a payload, so its size slot is the sentinel by construction",
        );
        assert_eq!(0, distinct[0].object_id, "the object-id strip did not fire");
        let unhoisted = row(&distinct[0]);

        // THE SIXTH HARVEST, the one that does not appear in a per-slot table of the item.
        let mut hoisted = build();
        let shared = match hoisted.split_first() {
            Some((first, rest)) if rest.iter().all(|i| i.object_key == first.object_key) => {
                Some(first.object_key.clone())
            }
            _ => None,
        };
        assert!(
            shared.is_some(),
            "eight blocks of one object must hoist, or this measures the wrong case",
        );
        for item in hoisted.iter_mut() {
            item.object_key = empty_object_key();
        }
        let common = row(&hoisted[0]);

        println!("=== a delta row, by case ===");
        println!("  distinct objects   {unhoisted:>4} B");
        println!("  one object, hoisted{common:>5} B   <- the common case");

        assert!(
            common < unhoisted,
            "hoisting the key must shrink the row: {unhoisted} -> {common}",
        );

        // ------------------------------------------------------------------
        // The mechanisms, each measured against the COMMON row.
        // ------------------------------------------------------------------
        let mut priced: Vec<(&str, usize, &str)> = Vec::new();

        // (1) NARROWING A FIELD'S TYPE. Priced by giving the field a value that a sixteen-bit
        // field could hold and re-encoding. If the encoding cared about the declared width this
        // would move; it does not, because the value is already written in its smallest form.
        let mut narrowed = hoisted[0].clone();
        narrowed.routing_bucket = 8539; // already fits sixteen bits
        assert_eq!(
            common,
            row(&narrowed),
            "a value that fits sixteen bits already encodes as its smallest form, so declaring \
             the field u16 cannot move the row",
        );
        priced.push(("narrow routing_bucket to u16", 0, "slot-preserving"));

        // (2) PACKING kind, in_log AND deleted INTO ONE SLOT. Priced by measuring the three
        // slots the row writes today against the one byte a bitfield would write. This is the
        // candidate that looks cheap and is not: it takes the array from eleven slots to nine.
        //
        // THROUGH THE ADAPTER THE ROW ACTUALLY USES. `kind` is not written as a Rust enum --
        // it goes through `item_kind_as_number`, and encoding the enum directly writes its
        // variant NAME instead. The first version of this test did exactly that and the
        // mechanism looked like a 6-byte win at 20% of the row, which is the cost of a slot
        // nobody emits. The control below is that adapter pricing at one byte.
        struct Kind<'a>(&'a IndexItemKind);
        impl serde::Serialize for Kind<'_> {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                item_kind_as_number(self.0, s)
            }
        }
        let kind_slot = rmp_serde::to_vec(&Kind(&hoisted[0].kind)).expect("k").len();
        assert_eq!(
            1, kind_slot,
            "the row writes `kind` as a number in one byte; this priced it at {kind_slot}, so it \
             is not going through the adapter the row uses",
        );
        // THE `il` SLOT IS DERIVED NOW, so it is priced as the serializer writes it rather
        // than read off a field.
        let hoisted_in_log = hoisted[0]
            .entry
            .as_ref()
            .map(|entry| entry.log_resident())
            .unwrap_or(false);
        let three_slots = kind_slot
            + rmp_serde::to_vec(&hoisted_in_log).expect("l").len()
            + rmp_serde::to_vec(&hoisted[0].deleted).expect("d").len();
        let one_slot = rmp_serde::to_vec(&0u8).expect("packed").len();
        priced.push((
            "pack kind + in_log + deleted",
            three_slots - one_slot,
            "SLOT-REMOVING: eleven slots become nine, every written row stops decoding",
        ));

        // (3) HOISTING routing_bucket TO THE RECORD, the way the object key already is. The
        // item keeps its slot and the writer puts a zero in it, so this is slot-preserving: an
        // old row carries a real bucket and the restore, keyed on the RECORD field being
        // present rather than on the item's zero, leaves it alone. No sentinel is spent, which
        // matters because a zero IS a legal routing bucket.
        let mut bucket_hoisted = hoisted[0].clone();
        bucket_hoisted.routing_bucket = 0;
        priced.push((
            "hoist routing_bucket to the record",
            common - row(&bucket_hoisted),
            "slot-preserving; needs the record to carry it",
        ));

        println!("=== mechanisms, against a {common} B common row ===");
        for (name, saving, note) in &priced {
            println!(
                "  {name:<34} {saving:>2} B  {:>5.1}%  {note}",
                *saving as f64 / common as f64 * 100.0
            );
        }

        // ------------------------------------------------------------------
        // THE VERDICTS, as assertions so a change that makes one of them wrong fails here.
        // ------------------------------------------------------------------

        // Narrowing is worth nothing on the wire, and `what_every_byte_of_an_index_item_is_spent_on`
        // has already shown it is worth nothing resident -- the tail holds 7 bytes of field in
        // the 8 the aligner gives it, so every narrowing of a tail field rounds straight back.
        assert_eq!(
            0, priced[0].1,
            "narrowing is supposed to be worth zero on the wire; it measured {} B",
            priced[0].1,
        );

        // The bitfield is worth two bytes and costs the format. Stated as a bound rather than an
        // equality: what matters is that it is small, not that it is exactly two.
        assert!(
            priced[1].1 <= 3,
            "packing three one-byte slots into one cannot save more than 2 B; it measured {}",
            priced[1].1,
        );

        // The hoist is the only one of the three that is both non-zero and slot-preserving.
        assert!(
            priced[2].1 > 0,
            "hoisting the bucket must save something, or there is nothing to propose",
        );
        assert!(
            priced[2].1 >= priced[0].1,
            "the hoist is the surviving candidate and must beat the refuted one",
        );

        // AND THE ONE MECHANISM THAT IS NOT PRICED HERE, BECAUSE IT IS A CORRECTNESS BUG.
        //
        // Reading `size == 0` as a tombstone, and dropping the `deleted` flag, is unavailable in
        // this encoding for a reason that has nothing to do with how many bytes it would save:
        // `size == 0` IS ALREADY TAKEN. `strip_size_repeat` zeroes the field whenever it equals
        // the address's length and `restore_size_repeat` reads that zero as "take the length
        // from the address" -- so a zero size is what a LIVE row looks like after stripping,
        // which is nearly every row. The assertion below is that collision, stated.
        //
        // The second collision is independent of the strip and is the one that loses data: a
        // block that legitimately holds zero bytes has an address whose length is zero, so it
        // restores to a zero size and would be read as a tombstone -- and a tombstone REMOVES
        // the entry on replay. An empty value is a supported command shape, not a hypothetical;
        // the WAL's own round-trip fixtures carry a case named for it.
        let live = hoisted[0].clone();
        assert_eq!(
            4096,
            live.entry
                .as_ref()
                .expect("a live row carries a payload")
                .length(),
            "a live row's length comes back from the address, which is what makes a zero size \
             slot mean 'derivable' rather than 'deleted'",
        );
        // AND THE PROPERTY IS NOW TRIVIALLY TRUE RATHER THAN MERELY OBSERVED. The size slot is
        // the sentinel for every row that has an address, so a zero there can only ever mean
        // derivable -- it cannot also mean deleted, because it no longer varies at all.
        assert!(
            !hoisted[0].deleted,
            "this row is live, and its zero size slot is the sentinel every live row carries",
        );
        assert!(
            !hoisted[0].deleted,
            "the row the assertion above is about must be a LIVE one for it to say anything",
        );
    }

    /// THE HOISTED ELEMENT_NAMELESS ROW IS THIRTY BYTES, AND THE KIND SPELLING IS NOT A CONFOUND.
    ///
    /// # WHAT THIS ARM MEASURED, AND WHY THAT HALF IS DELETED RATHER THAN LEFT RED
    ///
    /// It was `what_a_container_elements_row_costs`, and it priced an element name on a delta row
    /// at three name lengths -- 1, 16 and 64, the last crossing msgpack's fixstr boundary. All
    /// three arms and all three verdicts are DELETED, because a row cannot carry an element name
    /// any more: `IndexItem` has no such field and the encoder writes a constant nil into slot 5.
    ///
    /// THE RESULT IS WRITTEN HERE RATHER THAN LEFT AS A DELETION, because a deletion leaves a
    /// reviewer nothing to read. What the three verdicts claimed was: a name is not free on any
    /// arm; it is paid PER ROW at its own length plus a header, so between `length` and
    /// `length + 2`; and at 64 characters the name alone outweighed the entire 30-byte
    /// nameless row. The post-change measurement is that a 1-character name left the row at
    /// 30 B against a 30 B control -- a delta of ZERO, which is what reddened the first verdict.
    ///
    /// AND THE 30 IS 29 NOW, WHICH IS A SECOND STEP AND NOT A RE-GOLDENING. The slot that held the
    /// constant nil came off the row entirely -- `INDEX_ITEM_SLOTS` went twelve to eleven -- and a
    /// msgpack nil is one byte, so the hoisted row is one byte shorter and nothing else about it
    /// moved. The reason is written here because a baseline whose number changes without one is
    /// exactly how a stale figure comes to be read as a measured one: the pin below is the thing
    /// every row figure in this campaign is quoted against, so it has to say WHY it moved.
    ///
    /// THE PRE-CHANGE FIGURES ARE NOT QUOTED, AND THAT IS DELIBERATE. The arm was not re-run on
    /// the base in this session, so the only numbers in hand are the BOUNDS its own assertions
    /// stated, not measurements. Writing 2, 17 and 66 here because the bounds imply them would be
    /// arithmetic wearing a measurement's clothes.
    ///
    /// # AND THE COST DID NOT VANISH, IT MOVED -- WHICH IS THE ACCOUNTING THAT MATTERS
    ///
    /// Zero per ROW is not zero. A container element's name is carried once per touched element in
    /// the delta record's own `key_states` blobs, under `engine::CARRIED_CONTAINER_FIELDS`, beside
    /// the address. So the charge moved from one copy per BLOCK ENTRY to one copy per TOUCHED
    /// ELEMENT per record, and anyone pricing it has to price it there. This arm does not measure
    /// that, and says so rather than leaving a zero to be read as a saving.
    ///
    /// # WHAT SURVIVES, AND IT IS THE TWO CONTROLS
    ///
    /// The 30-byte pin and the kind-spelling control are unaffected by the removal -- both rows
    /// were already nameless -- and both catch a real failure: a fixture that stopped
    /// hoisting, or a strip that stopped firing, moves them. They are kept and the arm is renamed
    /// to what it now does.
    ///
    /// EVERY ROW FIGURE THIS CAMPAIGN PUBLISHED WAS MEASURED ON A ROW WITH `element_name: None`.
    /// 119 B unstripped and 55 B stripped come from `what_every_byte_of_an_index_item_is_spent_on`;
    /// the hoisted common row comes from `what_the_remaining_index_item_mechanisms_are_worth`
    /// directly above. All three fixtures build a `string` record, and a string record's block
    /// names no element inside its object because there is no element -- those rows are
    /// ELEMENT_NAMELESS.
    ///
    /// A CONTAINER ROW IS NOT. A hash field, a set member and a zset member each carry the
    /// element's own name in the `element_name` slot, at the length of that name, ONCE PER ROW. So
    /// the conclusion that was drawn from those figures -- that the identity still on a row is
    /// down to a couple of bytes, so sharing it would buy nothing -- is a true statement about
    /// the rows that were measured and says nothing at all about the rows that carry an element
    /// name. This prices that difference.
    ///
    /// WHY THE CONTROL IS ASSERTED AND NOT MERELY PRINTED. A fixture that quietly stopped
    /// hoisting, or a strip that stopped firing, moves every arm here in the same direction, and
    /// three deltas against a moved baseline still read as plausible. So the nameless row is
    /// built on this same fixture and asserted equal to the figure the campaign's own rows were
    /// taken against, and the three arms are reported as deltas FROM it.
    ///
    /// AND THE KIND NAME IS ELIMINATED AS A CONFOUND IN THE SAME BREATH. The campaign's rows say
    /// `string` in the model slot and a container row says `hash`, which is a different number of
    /// characters -- so a second control re-measures the nameless row under `hash` and
    /// asserts the two agree. They do, because both spellings go through
    /// `model_id_as_number_when_it_is_known` and both are known; without this arm the element
    /// deltas below would silently carry the model slot's difference as well.
    #[test]
    fn the_hoisted_row_is_twenty_nine_bytes_and_the_kind_spelling_is_not_a_confound() {
        let shard: ShardId = 7;
        let object_key = "tenant/7/object/000000123".to_string();

        // The eight-blocks-of-one-object fixture of the mechanism pricing above, verbatim apart
        // from the two things being varied: the model spelling and the element name.
        // THE ELEMENT-NAME PARAMETER IS GONE, NOT RENAMED TO `_element_name`. It could no longer
        // reach the row, so keeping it would have made the three arms below encode the SAME row
        // three times and compare it with itself -- a fixture parameter that varies nothing, which
        // is how an arm reads as a tree fact while asserting only its own setup. A caller that
        // tries to name an element is now a compile error instead.
        let row_of = |model: &str| -> usize {
            let model_id = model.to_string();
            let mut items: Vec<IndexItem> = (0..8u64)
                .map(|index| {
                    let address = crate::block_store::ElementEntry::from_parts(
                        42,
                        1_048_576 + index * 4096,
                        4096,
                        Some(index),
                        None,
                    );
                    let mut item = IndexItem {
                        kind: IndexItemKind::Block,
                        routing_bucket: 8539,
                        // `None`, NOT THE LOOP'S OWN NAME. The strip clears the stored handle
                        // only on an exact match against a derivation that passes `None`, so
                        // naming the element here would make it DECLINE and this fixture would
                        // price a row carrying a whole composite key -- a shape no writer
                        // produces.
                        block_ref_key: block_ref_key_from_parts(
                            &model_id,
                            &object_key,
                            None,
                            address.block_slab_id(),
                            address.offset(),
                            address.length(),
                            address.block_id().unwrap_or_default(),
                            address.generation().unwrap_or_default(),
                        ),
                        object_key: object_key.clone().into(),
                        model_id: model_id.clone(),
                        object_id: crate::engine::hashing::stable_block_object_id(
                            shard, &model_id, &object_key,
                        ),
                        // The three slots this used to state were its own derivation; the codec
                        // computes them where they are written.
                        entry: Some(address.clone()),
                        deleted: false,
                    };
                    // The writer's order. The handle strip DERIVES from `object_key` AND from
                    // `element_name`, so it fires for an element row exactly as it does for a
                    // nameless one -- which is the only reason these arms are comparable.
                    item.strip_block_ref_key_repeat();
                    item.strip_size_repeat();
                    item.strip_address_repeats();
                    item.strip_object_id_repeat(shard);
                    item
                })
                .collect();

            // POSITIVE CONTROLS ON EVERY ARM, not once on the baseline. A row left unstripped is
            // the cost of a writer that gave up, and it reads identically to an expensive element.
            assert!(
                items[0].block_ref_key.is_empty(),
                "the composite-handle strip did not fire for model {model}",
            );
            assert!(
                items[0].entry.is_some(),
                "model {model} must carry a payload, so its size slot is the sentinel by \
                 construction",
            );
            assert_eq!(
                0, items[0].object_id,
                "the object-id strip did not fire for model {model}",
            );

            // The record-level hoist, which is what makes this the COMMON row rather than the
            // worst case. Checked before it is applied, so a fixture that stopped sharing the
            // object key fails here instead of measuring a case nobody emits.
            assert!(
                items.iter().all(|i| i.object_key == items[0].object_key),
                "eight blocks of one object must hoist, or this measures the wrong case",
            );
            for item in items.iter_mut() {
                item.object_key = empty_object_key();
            }

            rmp_serde::to_vec(&items[0]).expect("encode a row").len()
        };

        // THE CONTROL: the nameless hoisted row every published figure in this campaign was
        // measured against. 29, NOT 30, SINCE THE ELEMENT-NAME SLOT CAME OFF -- one byte of
        // msgpack nil, written on every row of every kind, and now not written at all.
        const CONTROL_ROW_BYTES: usize = 29;
        let control = row_of("string");
        assert_eq!(
            CONTROL_ROW_BYTES, control,
            "the nameless hoisted row measured {control} B, not the {CONTROL_ROW_BYTES} B \
             the campaign's row figures were taken against. The fixture, the strips or the \
             encoding has moved, and every delta below would be against the wrong baseline",
        );

        // THE SECOND CONTROL: the kind name is not what the deltas below are measuring.
        let control_hash = row_of("hash");
        assert_eq!(
            control, control_hash,
            "a nameless row costs {control} B under `string` and {control_hash} B under \
             `hash`, so the model slot differs between the campaign's fixture and a container's \
             and the element deltas below would carry that difference too",
        );

        println!("=== the hoisted nameless row ===");
        println!("  string  {control} B");
        println!("  hash    {control_hash} B");
        println!(
            "  the three element-name arms that stood here are deleted: a row cannot carry an \
             element name, and their result is recorded in this arm's doc"
        );
    }



    /// Append a binary-framed record carrying a msgpack payload, after whatever is already in
    /// the log. Returns the path so a test can measure the file.
    #[cfg(test)]
    fn append_binary_framed(dir: &std::path::Path, record: &IndexDeltaRecord) -> PathBuf {
        let mut packed = Vec::new();
        let mut serializer = rmp_serde::Serializer::new(&mut packed).with_struct_map();
        serde::Serialize::serialize(record, &mut serializer).unwrap();
        let mut payload =
            vec![index_container_byte(INDEX_LOG_CODEC_MSGPACK, INDEX_LOG_SHAPE_DELTA)];
        payload.extend_from_slice(&packed);

        let path = index_log_path(dir, record.shard_id);
        let mut file = OpenOptions::new().create(true).append(true).open(&path).unwrap();
        file.write_all(&crate::log_framing::encode_frame(&payload)).unwrap();
        file.sync_all().unwrap();
        path
    }

    /// A record carrying a raw newline inside its payload must still be read whole.
    ///
    /// Sequence 10 encodes as the single byte 0x0A -- a literal newline sitting in the middle
    /// of a record. A reader that finds record boundaries by scanning for '\n' cuts this
    /// record in half; one that takes the length the frame declares does not. This is the
    /// whole reason every read path had to stop splitting on newlines BEFORE a binary payload
    /// could ever be written: with the old reader this record is unreadable, and the sequence
    /// tail scan would have trimmed it off the end of the file as a torn append.
    #[test]
    fn a_record_whose_payload_holds_a_newline_byte_is_read_whole() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store
            .append_delta(3, vec![block_item(1, "first", false)], Vec::new(), Some(1), None, true, true)
            .unwrap();
        drop(store);

        let record = IndexDeltaRecord {
            shard_id: 3,
            sequence: 10,
            items: vec![block_item(2, "second", false)],
            meta: None,
            applied_wal_sequence: Some(2),
            upsert: true.into(),
            key_states: Vec::new(),
            shared_object_key: None,
            relocated_from: Vec::new(),
            relocated_elements: Vec::new(),
        };
        let path = append_binary_framed(dir.path(), &record);
        let on_disk = std::fs::read(&path).unwrap();
        assert!(
            on_disk.windows(1).any(|b| b == b"\n"),
            "the log must contain a newline byte for this test to mean anything"
        );

        let reopened = LocalIndexLogStore::new(dir.path());
        let records = reopened.read_delta_records(3, 0).unwrap();
        assert_eq!(records.len(), 2, "both records must survive: {records:?}");
        assert_eq!(records[1].sequence, 10);
        assert_eq!(records[1].items[0].block_ref_key, "second");
        assert_eq!(records[1].applied_wal_sequence, Some(2));
    }

    /// A delta record in the protobuf codec, framed like any other, is read by the live read path
    /// and by the tail scan, between two records in the codec this build writes.
    ///
    /// Nothing in this build writes that codec, so the record is made by hand: container byte for
    /// codec 3 and the delta shape, then the protobuf bytes, framed with the same frame.
    #[test]
    fn a_protobuf_coded_delta_record_is_read_by_the_live_read_path() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store
            .append_delta(3, vec![block_item(1, "first", false)], Vec::new(), Some(1), None, true, true)
            .unwrap();
        drop(store);

        let record = IndexDeltaRecord {
            shard_id: 3,
            sequence: 2,
            items: vec![block_item(2, "second", false)],
            meta: None,
            applied_wal_sequence: Some(2),
            upsert: true.into(),
            key_states: vec![serde_json::json!({"key": "k", "expires_at_ms": 1u64})],
            shared_object_key: None,
            relocated_from: Vec::new(),
            relocated_elements: Vec::new(),
        };
        let mut payload =
            vec![index_container_byte(INDEX_LOG_CODEC_PROTOBUF, INDEX_LOG_SHAPE_DELTA)];
        payload.extend_from_slice(&crate::index_log_wire::encode_delta_record(&record).unwrap());
        let path = index_log_path(dir.path(), 3);
        let mut file = OpenOptions::new().create(true).append(true).open(&path).unwrap();
        file.write_all(&crate::log_framing::encode_frame(&payload)).unwrap();
        file.sync_all().unwrap();
        drop(file);

        // The whole read path, from a fresh store.
        let reopened = LocalIndexLogStore::new(dir.path());
        let records = reopened.read_delta_records(3, 0).unwrap();
        assert_eq!(records.len(), 2, "both records must be read: {records:?}");
        assert_eq!(records[1].sequence, 2);
        assert_eq!(records[1].items[0].object_key.as_ref(), "second");
        assert_eq!(records[1].applied_wal_sequence, Some(2));
        assert_eq!(records[1].key_states, record.key_states);

        // And a write AFTER it continues the sequence: the tail scan read the protobuf record's
        // sequence through the same decode, which is what `append_delta` depends on.
        let next = reopened
            .append_delta(3, vec![block_item(3, "third", false)], Vec::new(), Some(3), None, true, true)
            .unwrap();
        assert_eq!(next, 3);
    }

    /// A KEY-STATE BLOB THAT IS A JSON DOCUMENT IS REFUSED, NOT READ AND NOT DROPPED.
    ///
    /// The record is a protobuf record whose one blob is the document form a record used to carry. The
    /// reader must not return it as a record with that blob in it (that would be reading a document as
    /// a message), and it must say it refused: either the read errors, or the record is not among
    /// those returned, and the refusal is counted. The record before it is the control: it is read.
    #[test]
    fn a_json_key_state_blob_in_a_protobuf_record_is_refused_and_counted() {
        use prost::Message as _;
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store
            .append_delta(3, vec![block_item(1, "first", false)], Vec::new(), Some(1), None, true, true)
            .unwrap();
        drop(store);

        let record = IndexDeltaRecord::<serde_json::Value> {
            shard_id: 3,
            sequence: 2,
            items: vec![block_item(2, "second", false)],
            meta: None,
            applied_wal_sequence: Some(2),
            upsert: true.into(),
            key_states: Vec::new(),
            shared_object_key: None,
            relocated_from: Vec::new(),
            relocated_elements: Vec::new(),
        };
        let mut wire = crate::index_log_wire::ProtoIndexLog::from_record(&record).unwrap();
        wire.key_states =
            vec![serde_json::to_vec(&serde_json::json!({"key": "k", "expires_at_ms": 1u64})).unwrap()];
        let mut payload =
            vec![index_container_byte(INDEX_LOG_CODEC_PROTOBUF, INDEX_LOG_SHAPE_DELTA)];
        payload.extend_from_slice(&wire.encode_to_vec());
        let path = index_log_path(dir.path(), 3);
        let mut file = OpenOptions::new().create(true).append(true).open(&path).unwrap();
        file.write_all(&crate::log_framing::encode_frame(&payload)).unwrap();
        file.sync_all().unwrap();
        drop(file);

        crate::engine::reset_key_state_blobs_refused();
        let reopened = LocalIndexLogStore::new(dir.path());
        match reopened.read_delta_records(3, 0) {
            Err(_) => {}
            Ok(records) => {
                assert!(
                    records.iter().all(|read| read.sequence != 2),
                    "the record holding a JSON blob was read: {records:?}"
                );
                assert_eq!(records.len(), 1, "the control record was not read: {records:?}");
            }
        }
        assert!(
            crate::engine::key_state_blobs_refused() >= 1,
            "the refusal of a JSON blob was not counted"
        );
    }

    /// THE WRITER, WHEN ASKED: the same appends in the two codecs read back as the same records.
    ///
    /// Two stores get identical `append_delta` calls, one with the protobuf writer on for this
    /// thread. The control is the file itself: every delta in the first store carries codec 3 and
    /// none in the second does, so a pass cannot be two stores that both took the same path.
    #[test]
    fn the_protobuf_writer_reads_back_as_the_same_records_as_the_default_writer() {
        let calls = |dir: &std::path::Path| {
            let store = LocalIndexLogStore::new(dir);
            for (position, key) in ["alpha", "beta", "gamma", "delta"].into_iter().enumerate() {
                store
                    .append_delta(
                        9,
                        vec![block_item(position as u32 + 1, key, position % 2 == 1)],
                        vec![serde_json::json!({"key": key, "expires_at_ms": position as u64}).into()],
                        Some(position as u64 + 10),
                        None,
                        position % 2 == 0,
                        true,
                    )
                    .unwrap();
            }
            // A multi-item record that shares one object key, so the hoist is exercised.
            store
                .append_delta(
                    9,
                    vec![block_item(7, "shared", false), block_item(8, "shared", false)],
                    Vec::new(),
                    Some(99),
                    None,
                    true,
                    true,
                )
                .unwrap();
            store.read_delta_records(9, 0).unwrap()
        };
        let default_dir = tempfile::tempdir().unwrap();
        let default_records = calls(default_dir.path());

        let proto_dir = tempfile::tempdir().unwrap();
        PROTOBUF_WRITER_ON_THIS_THREAD.with(|flag| flag.set(true));
        let proto_records = calls(proto_dir.path());
        PROTOBUF_WRITER_ON_THIS_THREAD.with(|flag| flag.set(false));

        assert_eq!(default_records.len(), 5);
        assert_eq!(proto_records, default_records);

        let codecs = |dir: &std::path::Path| {
            let bytes = std::fs::read(index_log_path(dir, 9)).unwrap();
            let mut reader = std::io::BufReader::new(bytes.as_slice());
            let mut seen = Vec::new();
            while let Some((_, payload)) = crate::log_framing::read_frame(&mut reader).unwrap() {
                seen.push(index_container_parts(payload[0]).0);
            }
            seen
        };
        assert_eq!(codecs(proto_dir.path()), vec![INDEX_LOG_CODEC_PROTOBUF; 5]);
        assert!(codecs(default_dir.path()).iter().all(|codec| *codec != INDEX_LOG_CODEC_PROTOBUF));
        // A fresh store on the protobuf log appends the next sequence: the tail scan reads it.
        let reopened = LocalIndexLogStore::new(proto_dir.path());
        let next = reopened
            .append_delta(9, vec![block_item(1, "after", false)], Vec::new(), Some(100), None, true, true)
            .unwrap();
        assert_eq!(next, 6);
    }

    /// The protobuf codec is for deltas: any other shape is refused rather than guessed at.
    #[test]
    fn the_protobuf_codec_refuses_a_shape_it_does_not_carry() {
        let record: IndexDeltaRecord = IndexDeltaRecord {
            shard_id: 1,
            sequence: 1,
            items: Vec::new(),
            meta: None,
            applied_wal_sequence: None,
            upsert: false.into(),
            key_states: Vec::new(),
            shared_object_key: None,
            relocated_from: Vec::new(),
            relocated_elements: Vec::new(),
        };
        let body = crate::index_log_wire::encode_delta_record(&record).unwrap();
        for shape in [INDEX_LOG_SHAPE_WHOLE, INDEX_LOG_SHAPE_ANCHOR] {
            let mut payload = vec![index_container_byte(INDEX_LOG_CODEC_PROTOBUF, shape)];
            payload.extend_from_slice(&body);
            assert!(decode_index_payload::<IndexDeltaRecord>(&payload).is_err());
        }
        // The control: the same bytes under the delta shape decode.
        let mut delta = vec![index_container_byte(INDEX_LOG_CODEC_PROTOBUF, INDEX_LOG_SHAPE_DELTA)];
        delta.extend_from_slice(&body);
        assert_eq!(decode_index_payload::<IndexDeltaRecord>(&delta).unwrap().sequence, 1);
        // And garbage under the codec is an error, not a panic.
        let garbage = vec![index_container_byte(INDEX_LOG_CODEC_PROTOBUF, INDEX_LOG_SHAPE_DELTA), 0xFF, 0xFF, 0xFF];
        assert!(decode_index_payload::<IndexDeltaRecord>(&garbage).is_err());
    }

    /// The tail scan trims the file back to its last whole record. Given a record it cannot
    /// find the end of, it would trim a durable record away -- so this pins that it does not.
    #[test]
    fn the_tail_scan_does_not_trim_a_whole_binary_record() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store
            .append_delta(4, vec![block_item(1, "a", false)], Vec::new(), Some(1), None, true, true)
            .unwrap();
        drop(store);

        let record = IndexDeltaRecord {
            shard_id: 4,
            sequence: 10,
            items: vec![block_item(2, "b", false)],
            meta: None,
            applied_wal_sequence: Some(2),
            upsert: true.into(),
            key_states: Vec::new(),
            shared_object_key: None,
            relocated_from: Vec::new(),
            relocated_elements: Vec::new(),
        };
        let path = append_binary_framed(dir.path(), &record);
        let before = std::fs::metadata(&path).unwrap().len();

        // `scan` drives last_sequence_at, which is the path that truncates.
        let reopened = LocalIndexLogStore::new(dir.path());
        reopened.scan(4, 0, u64::MAX, u64::MAX).unwrap();

        let after = std::fs::metadata(&path).unwrap().len();
        assert_eq!(after, before, "the tail scan trimmed a whole record");
        assert_eq!(reopened.read_delta_records(4, 0).unwrap().len(), 2);
    }

    /// `scan_bounded` hands the caller each record's raw framed bytes to ship onward, so its
    /// idea of where a record ends has to be the writer's. A newline slice would hand on half
    /// a record, and the half would still look like a plausible one.
    #[test]
    fn scan_bounded_hands_back_whole_records_not_newline_slices() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store
            .append_delta(6, vec![block_item(1, "a", false)], Vec::new(), Some(1), None, true, true)
            .unwrap();
        drop(store);

        let record = IndexDeltaRecord {
            shard_id: 6,
            sequence: 10,
            items: vec![block_item(2, "b", false)],
            meta: None,
            applied_wal_sequence: Some(2),
            upsert: true.into(),
            key_states: Vec::new(),
            shared_object_key: None,
            relocated_from: Vec::new(),
            relocated_elements: Vec::new(),
        };
        append_binary_framed(dir.path(), &record);

        let reopened = LocalIndexLogStore::new(dir.path());
        let (rows, truncated) = reopened.scan_bounded(6, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated, "the whole log fits in the budget");
        assert_eq!(rows.len(), 2, "one row per record");

        // The binary row must be a complete frame on its own, and decode to what was written.
        let (consumed, payload) = crate::log_framing::next_frame(&rows[1].1)
            .unwrap()
            .expect("the row must be a whole frame");
        assert_eq!(consumed, rows[1].1.len(), "the row is exactly one record");
        let back: IndexDeltaRecord = decode_index_payload(payload).unwrap();
        assert_eq!(back, record);
    }

    /// A torn binary tail -- a crash partway through an append -- is trimmed, not reported as
    /// corruption. The distinction matters: trimming committed damage loses durable records,
    /// and erroring on a torn tail wedges a node that merely crashed at the wrong moment.
    #[test]
    fn a_torn_binary_tail_is_trimmed_rather_than_called_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store
            .append_delta(8, vec![block_item(1, "a", false)], Vec::new(), Some(1), None, true, true)
            .unwrap();
        drop(store);

        let record = IndexDeltaRecord {
            shard_id: 8,
            sequence: 10,
            items: vec![block_item(2, "b", false)],
            meta: None,
            applied_wal_sequence: Some(2),
            upsert: true.into(),
            key_states: Vec::new(),
            shared_object_key: None,
            relocated_from: Vec::new(),
            relocated_elements: Vec::new(),
        };
        let path = append_binary_framed(dir.path(), &record);
        let whole = std::fs::metadata(&path).unwrap().len();

        // Chop the last few bytes: the frame now declares more than the file holds.
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(whole - 3).unwrap();
        file.sync_all().unwrap();
        drop(file);

        let reopened = LocalIndexLogStore::new(dir.path());
        let records = reopened
            .read_delta_records(8, 0)
            .expect("a torn tail is not corruption");
        assert_eq!(records.len(), 1, "the torn record is dropped, the whole one kept");
        assert_eq!(records[0].items[0].block_ref_key, "a");
    }


    /// End to end: what the store writes now is a container in a binary frame, and it reads
    /// back. The unit tests above encode and decode by hand; this one goes through the append
    /// path, the file, and the fold -- which is where a mismatch between writer and reader
    /// would actually show up.
    #[test]
    fn a_record_written_now_is_a_container_and_still_folds() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        store
            .append_delta(9, vec![block_item(1, "a", false)], Vec::new(), Some(1), None, true, true)
            .unwrap();
        store
            .append_delta(9, vec![block_item(2, "b", false)], Vec::new(), Some(2), None, true, true)
            .unwrap();
        drop(store);

        let path = index_log_path(dir.path(), 9);
        let raw = std::fs::read(&path).unwrap();
        assert_eq!(
            raw.first(),
            Some(&crate::log_framing::FRAME_MAGIC_V3),
            "the record carries the binary frame"
        );
        assert!(
            raw.iter().any(|byte| {
                let (codec, shape) = index_container_parts(*byte);
                (codec == INDEX_LOG_CODEC_MSGPACK || codec == INDEX_LOG_CODEC_MSGPACK_ZSTD)
                    && (shape == INDEX_LOG_SHAPE_WHOLE || shape == INDEX_LOG_SHAPE_DELTA)
            }),
            "the payload carries a container byte"
        );
        assert!(
            !raw.starts_with(b"#tsf2 "),
            "nothing should still be writing the text frame"
        );

        let reopened = LocalIndexLogStore::new(dir.path());
        let records = reopened.read_delta_records(9, 0).unwrap();
        assert_eq!(records.len(), 2, "both records fold back: {records:?}");
        assert_eq!(records[0].items[0].block_ref_key, "a");
        assert_eq!(records[1].items[0].block_ref_key, "b");
        assert_eq!(records[1].applied_wal_sequence, Some(2));
    }


    /// GC decodes EVERY record as an IndexLogRecord -- including delta records, of which it
    /// reads only `sequence`. A container that mis-read that one field would make GC retain
    /// everything while reporting nothing reclaimable.
    #[test]
    fn a_delta_container_still_reads_as_a_whole_index_record_for_gc() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        for i in 1..=3u64 {
            store
                .append_delta(5, vec![block_item(1, "k", false)], Vec::new(), Some(i), None, true, true)
                .unwrap();
        }
        drop(store);

        let contents = std::fs::read(index_log_path(dir.path(), 5)).unwrap();
        let records = split_records(&contents);
        assert_eq!(records.len(), 3, "three records on disk");

        let sequences: Vec<u64> = records
            .iter()
            .map(|raw| {
                let payload = crate::log_framing::next_frame(raw).unwrap().unwrap().1;
                // What the sweep actually reads: the head of the record, whichever shape it
                // is. A delta no longer decodes as a whole-index record -- rows carry no names to
                // match on -- and the head is what made that unnecessary.
                let record: IndexRecordHead = decode_index_payload(payload)
                    .expect("a delta container must still answer for its sequence");
                record.sequence
            })
            .collect();
        assert_eq!(sequences, vec![1, 2, 3], "GC must see the real sequences");
    }

    /// The load-path fold's own test, CALLED rather than copied, so the piece-level decline and
    /// the per-record one are literally the same predicate.
    ///
    /// This used to be a transcription of `fold_index_log_deltas`'s first three lines, under a
    /// comment claiming it could not drift from them. It drifted: the fold read a missing anchor
    /// as anchor 0 and so did this, after #1842 had already stopped the piece name from doing so.
    fn load_path_applies(record: &IndexDeltaRecord, base_anchor: u64) -> bool {
        !super::delta_record_is_reflected_by(record, base_anchor)
    }

    /// Fold a log the two ways and report what each cost, for a given base anchor.
    fn fold_both_ways(
        store: &LocalIndexLogStore,
        shard_id: ShardId,
        base_anchor: u64,
    ) -> (Vec<u64>, u64, Vec<u64>, u64, u64) {
        probe::reset();
        let mut opening_everything = Vec::new();
        store
            .for_each_delta_record(shard_id, 0, |record| {
                if load_path_applies(&record, base_anchor) {
                    opening_everything.push(record.sequence);
                }
            })
            .unwrap();
        let frames_opening_everything = probe::fold_frames_read();

        probe::reset();
        let mut declining = Vec::new();
        store
            .for_each_delta_record_above_anchor(shard_id, 0, base_anchor, |record| {
                if load_path_applies(&record, base_anchor) {
                    declining.push(record.sequence);
                }
            })
            .unwrap();
        (
            opening_everything,
            frames_opening_everything,
            declining,
            probe::fold_frames_read(),
            probe::fold_pieces_declined(),
        )
    }

    /// Append `records` anchored deltas whose anchors CLIMB, so the pieces do not all name the
    /// same thing.
    ///
    /// ONE store handle for the whole fixture, not one per append: the handle caches the shard's
    /// last sequence, and a fresh handle re-derives it by reading the piece being written from
    /// the start -- which makes building an n-record fixture cost n-squared frame reads.
    fn climbing_anchor_log(
        store: &LocalIndexLogStore,
        shard_id: ShardId,
        records: usize,
    ) {
        for value in 0..records {
            store
                .append_delta(
                    shard_id,
                    vec![block_item(
                        (value % 64) as u32,
                        &format!("tenant/1/object/{value:08}"),
                        false,
                    )],
                    Vec::new(),
                    // The anchor climbs with the record, so successive pieces name successively
                    // higher anchors and a base anchor can fall BETWEEN two pieces. A fixture
                    // whose pieces all named one anchor could not tell a correct decision from a
                    // constant one.
                    Some(value as u64 + 1),
                    None,
                    false,
                    false,
                )
                .unwrap();
        }
    }

    /// THE DIRECTION THAT LOSES DATA: what the load path APPLIES must not move.
    ///
    /// A wrong piece-level decision fails one way silently and one way loudly. Declining a piece
    /// that still holds a record the fold would apply loses an eviction recorded only in that
    /// delta, and the load reports success -- invisible. Opening a piece that could have been
    /// declined is merely slow. So the assertion that matters is an EQUALITY on the records
    /// handed back, not an inequality on the cost; the cost is taken as a separate half, after.
    ///
    /// The fixture has to be able to express the defect, which takes three things and each is
    /// floored rather than hoped for: more than one sealed piece, pieces that do NOT all name
    /// the same anchor, and a base anchor that falls strictly inside the range they name -- so
    /// some pieces are declinable, some are not, and a decline of "all" or "none" fails.
    #[test]
    fn declining_a_piece_changes_nothing_about_what_the_load_path_applies() {
        let _rolling = roll_at(4 * 1024);
        let dir = tempfile::tempdir().unwrap();
        const RECORDS: usize = 3_000;
        let store = LocalIndexLogStore::new(dir.path());
        climbing_anchor_log(&store, 11, RECORDS);

        let spans: Vec<IndexSegmentSpan> = index_log_segment_paths(dir.path(), 11)
            .iter()
            .filter_map(|path| sealed_index_log_span(path, 11))
            .collect();
        // DENOMINATOR ONE: more than one piece. A single-piece log cannot express a per-piece
        // decision at all.
        assert!(
            spans.len() >= 4,
            "fixture sealed {} pieces -- a per-piece decision needs several",
            spans.len()
        );
        // DENOMINATOR TWO: the pieces are not identical in the dimension the decline keys on.
        let distinct_anchors: std::collections::BTreeSet<u64> =
            spans.iter().map(|span| span.max_applied_wal).collect();
        assert!(
            distinct_anchors.len() >= 4,
            "every piece names the same anchor ({distinct_anchors:?}) -- this fixture cannot \
             tell a correct decision from a constant one"
        );

        // DENOMINATOR THREE: a base anchor STRICTLY INSIDE what the pieces name, so the right
        // answer is neither "decline everything" nor "decline nothing".
        let lowest = *distinct_anchors.iter().next().unwrap();
        let highest = *distinct_anchors.iter().next_back().unwrap();
        let base_anchor = lowest + (highest - lowest) / 2;
        assert!(
            base_anchor > lowest && base_anchor < highest,
            "base anchor {base_anchor} is not strictly inside the named range {lowest}..{highest}"
        );

        let (everything, frames_everything, declining, frames_declining, declined) =
            fold_both_ways(&store, 11, base_anchor);

        println!(
            "index-log replay fold at base anchor {base_anchor}: opening every piece = {} frames \
             / {} applied | declining = {} frames / {} applied / {} of {} sealed pieces declined",
            frames_everything,
            everything.len(),
            frames_declining,
            declining.len(),
            declined,
            spans.len(),
        );

        // HALF ONE, AND IT IS THE POINT: the records the load path applies are IDENTICAL. Not a
        // count -- the sequences themselves, in order, so a decline that dropped one record and
        // duplicated another would still fail.
        assert_eq!(
            declining, everything,
            "declining pieces changed WHICH records the load path applies -- this is the silent \
             direction"
        );
        // HALF TWO, ORDERED AFTER IT AND NON-VACUOUS: something was actually applied, so half
        // one is not an equality between two empty lists.
        assert!(
            !everything.is_empty(),
            "the fold applied nothing at all -- half one compared two empty lists"
        );
        // HALF THREE: and it cost less. Some pieces were declined, and not all of them.
        assert!(
            declined > 0 && (declined as usize) < spans.len(),
            "expected a strict subset of {} pieces to be declined, got {declined}",
            spans.len()
        );
        assert!(
            frames_declining < frames_everything,
            "the decline read {frames_declining} frames against {frames_everything} -- it saved \
             nothing"
        );
    }

    /// A PIECE NO DUMP CAN REFLECT IS NEVER DECLINED, EVEN AT THE TOP BASE ANCHOR.
    ///
    /// `INDEX_SEGMENT_UNREFLECTED` is `u64::MAX`, so a comparison alone would decline such a
    /// piece at exactly one base anchor: `u64::MAX` itself. That value is not reachable by a
    /// deployment, which is precisely why it must be excluded by the CODE and not by the
    /// deployment -- the same reasoning #1842 used to keep the sweep off these pieces.
    ///
    /// This is the boundary value, and it is the one a mutant that drops the
    /// `!= INDEX_SEGMENT_UNREFLECTED` clause fails.
    #[test]
    fn a_piece_no_dump_reflects_is_read_even_at_the_top_base_anchor() {
        let _rolling = roll_at(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        const ROUNDS: usize = 16;
        for round in 0..ROUNDS {
            store
                .append_delta(
                    12,
                    Vec::new(),
                    vec![serde_json::json!({ "key": format!("expired-{round:03}") }).into()],
                    None,
                    None,
                    false,
                    false,
                )
                .unwrap();
        }
        let active_len = index_log_path(dir.path(), 12).metadata().unwrap().len();
        assert!(active_len > 0, "fixture wrote nothing");
        set_index_log_segment_bytes_for_test(Some(active_len));
        store
            .append_delta(12, Vec::new(), Vec::new(), Some(9), Some(MetaItem::default()), false, false)
            .unwrap();

        // DENOMINATOR: exactly one sealed piece, and it names the saturated anchor. Without
        // this the test below would pass against a piece naming a small anchor.
        let spans: Vec<IndexSegmentSpan> = index_log_segment_paths(dir.path(), 12)
            .iter()
            .filter_map(|path| sealed_index_log_span(path, 12))
            .collect();
        assert_eq!(spans.len(), 1, "fixture must seal exactly one piece: {spans:?}");
        assert_eq!(
            spans[0].max_applied_wal, INDEX_SEGMENT_UNREFLECTED,
            "fixture piece does not name the saturated anchor: {spans:?}"
        );

        probe::reset();
        let mut tombstones = 0usize;
        store
            .for_each_delta_record_above_anchor(12, 0, u64::MAX, |record| {
                if !record.key_states.is_empty() {
                    tombstones += 1;
                }
            })
            .unwrap();
        let declined = probe::fold_pieces_declined();
        println!(
            "unreflectable piece at base anchor u64::MAX: {declined} declined, {tombstones} of \
             {ROUNDS} expiry checkpoints read"
        );
        assert_eq!(
            declined, 0,
            "a piece naming the saturated anchor was declined at base anchor u64::MAX"
        );
        assert_eq!(
            tombstones, ROUNDS,
            "the fold read {tombstones} of {ROUNDS} anchor-less checkpoints"
        );
    }

    /// THE BOUNDARY ON THE COMPARISON ITSELF: at the named anchor, declined; one below it, read.
    ///
    /// The piece holds `start..end` and names the highest anchor any record in it carries. A base
    /// AT that anchor reflects every record in the piece, so it may go unread; a base ONE BELOW
    /// it does not reflect the last record, so the piece must be opened. A mutant that turns the
    /// `<=` into `<` fails the first half; one that turns it into `>=` or drops the comparison
    /// fails the second.
    #[test]
    fn a_piece_is_declined_at_the_anchor_it_names_and_read_one_below_it() {
        let _rolling = roll_at(4 * 1024);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        climbing_anchor_log(&store, 13, 2_000);

        let spans: Vec<IndexSegmentSpan> = index_log_segment_paths(dir.path(), 13)
            .iter()
            .filter_map(|path| sealed_index_log_span(path, 13))
            .collect();
        assert!(spans.len() >= 2, "fixture sealed {} pieces", spans.len());
        // The FIRST piece's named anchor is the boundary under test: at it, that piece and
        // nothing else is declinable.
        let named = spans[0].max_applied_wal;
        assert!(named > 1, "first piece names anchor {named} -- no room below it");

        probe::reset();
        store
            .for_each_delta_record_above_anchor(13, 0, named, |_| {})
            .unwrap();
        let at_the_anchor = probe::fold_pieces_declined();

        probe::reset();
        store
            .for_each_delta_record_above_anchor(13, 0, named - 1, |_| {})
            .unwrap();
        let one_below = probe::fold_pieces_declined();

        println!(
            "boundary at the anchor a piece names ({named}): declined {at_the_anchor} at it, \
             {one_below} one below it, over {} sealed pieces",
            spans.len()
        );
        assert_eq!(
            at_the_anchor, 1,
            "a base AT the anchor the first piece names declined {at_the_anchor} pieces, expected 1"
        );
        assert_eq!(
            one_below, 0,
            "a base ONE BELOW the anchor the first piece names declined {one_below} pieces -- \
             that piece still holds a record the base does not reflect"
        );
    }

    /// THE PIECE BEING WRITTEN IS NEVER DECLINED, AT ANY BASE ANCHOR.
    ///
    /// It carries no numbers in its name, so there is nothing to decide from -- and it is the one
    /// piece that certainly holds records no dump has reflected, because it is still being
    /// appended to. A decline that reached it would drop the newest writes on every restore,
    /// which is the worst version of the silent direction.
    ///
    /// A base anchor of `u64::MAX` is above every record in the log, so every SEALED piece is
    /// declinable here and only the active one can account for what is read.
    #[test]
    fn the_piece_being_written_is_never_declined() {
        let _rolling = roll_at(4 * 1024);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        climbing_anchor_log(&store, 14, 2_000);

        let spans: Vec<IndexSegmentSpan> = index_log_segment_paths(dir.path(), 14)
            .iter()
            .filter_map(|path| sealed_index_log_span(path, 14))
            .collect();
        let active_records = {
            let mut count = 0usize;
            let mut tally = IndexLogReadTally::start();
            let file = open_index_log_read(&index_log_path(dir.path(), 14), &mut tally).unwrap();
            let mut reader = BufReader::new(file);
            while let Some((_, payload)) = crate::log_framing::read_frame(&mut reader).unwrap() {
                if !payload.iter().all(|byte| byte.is_ascii_whitespace()) {
                    count += 1;
                }
            }
            count
        };
        // DENOMINATOR: the active piece must hold something, or "it was still read" is vacuous.
        assert!(
            active_records > 0,
            "the piece being written holds no record -- there is nothing for this to be about"
        );
        assert!(!spans.is_empty(), "fixture sealed no piece");

        probe::reset();
        let mut taken = 0usize;
        store
            .for_each_delta_record_above_anchor(14, 0, u64::MAX, |_| taken += 1)
            .unwrap();
        let declined = probe::fold_pieces_declined();
        let frames = probe::fold_frames_read();
        println!(
            "at base anchor u64::MAX: {declined} of {} sealed pieces declined, {frames} frames \
             read, {taken} records taken, active piece holds {active_records}",
            spans.len()
        );
        assert_eq!(
            declined as usize,
            spans.len(),
            "every sealed piece is below u64::MAX and should have been declined"
        );
        assert_eq!(
            frames as usize, active_records,
            "the frames read must be exactly the piece being written: {frames} against \
             {active_records}"
        );
        assert_eq!(
            taken, active_records,
            "the piece being written was not handed over whole: {taken} of {active_records}"
        );
    }

    /// A LOG WHOSE PIECES NAME ANCHOR 0 IS NEVER DECLINED, BY ANY CALLER.
    ///
    /// `base_anchor > 0` looks like a defensive clause and is not. A whole-index log names 0 in
    /// EVERY piece -- `how_many_sealed_pieces_name_anchor_zero` measures exactly that -- so
    /// without the guard `0 <= 0` is true and every piece of such a log is declined by every
    /// caller, including the two that pass no anchor at all and are supposed to read the log
    /// whole.
    ///
    /// The fixture is the one that can express it: a log of anchors, which carry no WAL anchor by
    /// construction. A fixture of anchored deltas
    /// names nothing 0 and cannot tell the guard from a constant.
    #[test]
    fn a_log_whose_pieces_name_anchor_zero_is_never_declined() {
        let _rolling = roll_at(4 * 1024);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        const RECORDS: usize = 3_000;
        for value in 0..RECORDS {
            store
                .append_index_bytes(15, &fixture_index(format!("{value:08}")))
                .unwrap();
        }

        // DENOMINATOR: several sealed pieces, and EVERY one of them names anchor 0. Without this
        // the assertions below would hold for a log that simply had nothing declinable in it.
        let spans: Vec<IndexSegmentSpan> = index_log_segment_paths(dir.path(), 15)
            .iter()
            .filter_map(|path| sealed_index_log_span(path, 15))
            .collect();
        assert!(spans.len() >= 4, "fixture sealed {} pieces", spans.len());
        let naming_zero = spans.iter().filter(|span| span.max_applied_wal == 0).count();
        assert_eq!(
            naming_zero,
            spans.len(),
            "fixture must name every piece 0 or it cannot express this: {spans:?}"
        );

        // The two entry points that pass no anchor, and the anchor-aware one at a base of 0 --
        // which is what an absent or empty base gives it.
        probe::reset();
        store.for_each_delta_record(15, 0, |_| {}).unwrap();
        let plain = (probe::fold_pieces_declined(), probe::fold_frames_read());
        probe::reset();
        store.read_delta_records(15, 0).unwrap();
        let collecting = (probe::fold_pieces_declined(), probe::fold_frames_read());
        probe::reset();
        store
            .for_each_delta_record_above_anchor(15, 0, 0, |_| {})
            .unwrap();
        let at_zero = (probe::fold_pieces_declined(), probe::fold_frames_read());

        println!(
            "a log of {RECORDS} whole-index records in {} pieces, every piece naming anchor 0: \
             for_each_delta_record = {} declined / {} frames | read_delta_records = {} declined / \
             {} frames | at base anchor 0 = {} declined / {} frames",
            spans.len(),
            plain.0,
            plain.1,
            collecting.0,
            collecting.1,
            at_zero.0,
            at_zero.1,
        );

        // THE APPARATUS FLOOR, FIRST: all three walks must have read the log, or three zeroes in
        // the declined column mean only that nothing ran.
        assert_eq!(
            plain.1 as usize, RECORDS,
            "APPARATUS: the plain walk read {} frames of {RECORDS}",
            plain.1
        );
        assert_eq!(collecting.1 as usize, RECORDS, "APPARATUS: the collecting walk");
        assert_eq!(at_zero.1 as usize, RECORDS, "APPARATUS: the walk at base anchor 0");
        // THE CLAIM: nothing was declined anywhere. A base at anchor 0 is no base at all.
        assert_eq!(plain.0, 0, "for_each_delta_record declined {} pieces", plain.0);
        assert_eq!(collecting.0, 0, "read_delta_records declined {} pieces", collecting.0);
        assert_eq!(
            at_zero.0, 0,
            "a base anchor of 0 declined {} pieces -- an absent base reflects nothing, and every \
             piece of a whole-index log names 0",
            at_zero.0
        );
    }

    /// THE CONTINUITY WATERMARK CROSSES A DECLINED PIECE, TAKEN FROM ITS NAME.
    ///
    /// The fold refuses a delta stream whose sequences do not strictly climb, and that refusal is
    /// what stops a holed stream being folded as though it were whole. A declined piece is not
    /// read, so the records inside it cannot advance the watermark -- and if nothing else does,
    /// the first record AFTER the declined piece is compared against a watermark from BEFORE it,
    /// which passes sequences that overlap the piece just declined.
    ///
    /// The piece's name says the sequence one past its last record, so the watermark is carried
    /// across from there instead. This test makes the two answers differ: the first piece is
    /// renamed so its name claims a span reaching past every later record, which is exactly the
    /// shape an overlap has. With the watermark carried, the fold refuses. Without it, the fold
    /// accepts a stream whose sequences run backwards across the boundary.
    ///
    /// The rename is the only way to build this: the writer cannot produce an overlapping pair,
    /// which is the point -- the check exists for a log that has been damaged, and damage has to
    /// be applied from outside.
    #[test]
    fn the_continuity_watermark_crosses_a_declined_piece_from_its_name() {
        let _rolling = roll_at(4 * 1024);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        const RECORDS: usize = 1_500;
        climbing_anchor_log(&store, 16, RECORDS);

        let sealed: Vec<PathBuf> = index_log_segment_paths(dir.path(), 16)
            .into_iter()
            .filter(|path| sealed_index_log_span(path, 16).is_some())
            .collect();
        assert!(sealed.len() >= 3, "fixture sealed {} pieces", sealed.len());
        let first = sealed[0].clone();
        let span = sealed_index_log_span(&first, 16).unwrap();

        // THE CONTROL, AND IT RUNS FIRST: undamaged, at a base anchor that declines this piece,
        // the fold succeeds. Without this the refusal below could be the fixture rather than the
        // overlap.
        let base_anchor = span.max_applied_wal;
        assert!(base_anchor > 0, "the first piece names anchor 0: {span:?}");
        probe::reset();
        store
            .for_each_delta_record_above_anchor(16, 0, base_anchor, |_| {})
            .expect("CONTROL: an undamaged log must fold");
        let declined_clean = probe::fold_pieces_declined();
        assert!(
            declined_clean > 0,
            "CONTROL: nothing was declined at base anchor {base_anchor}, so the watermark never \
             had to cross anything"
        );

        // THE DAMAGE. The name now claims the piece holds every sequence in the log, which
        // overlaps every later piece. Only the name changes; the bytes are untouched.
        let widened = IndexSegmentSpan {
            start: span.start,
            end: (RECORDS as u64) + 1,
            max_applied_wal: span.max_applied_wal,
        };
        assert!(
            widened.end > span.end,
            "the widened name {widened:?} does not overlap anything: {span:?}"
        );
        let damaged = sealed_index_log_path(dir.path(), 16, widened);
        fs::rename(&first, &damaged).unwrap();

        probe::reset();
        let outcome = store.for_each_delta_record_above_anchor(16, 0, base_anchor, |_| {});
        let declined_damaged = probe::fold_pieces_declined();
        println!(
            "continuity across a declined piece: clean fold declined {declined_clean} and \
             succeeded; with the first piece renamed {:?} -> {:?} the fold declined \
             {declined_damaged} and returned {}",
            span,
            widened,
            match &outcome {
                Ok(()) => "Ok".to_string(),
                Err(err) => format!("Err({err})"),
            }
        );

        // FLOOR: the damaged run must still have declined the piece, or the watermark was never
        // asked to cross it and this test is about nothing.
        assert!(
            declined_damaged > 0,
            "the damaged run declined nothing, so the carried watermark was never exercised"
        );
        match outcome {
            Ok(()) => panic!(
                "the fold accepted a stream whose later pieces overlap the span the declined \
                 piece NAMES. The watermark did not cross it, so every record after the declined \
                 piece was checked against a watermark from before it"
            ),
            Err(err) => {
                let text = err.to_string();
                assert!(
                    text.contains("continuity"),
                    "the fold refused, but not for continuity: {text}"
                );
            }
        }
    }

    /// The byte offset just past each of the twelve slots of `A_STORED_ROW_THAT_NAMES_ITS_ELEMENT`.
    ///
    /// THAT CONST IS REUSED RATHER THAN RE-CAPTURED. It already holds 44 bytes of a positional row
    /// a previous build stored, with its capture helper beside it as provenance, and it is a
    /// golden recording YESTERDAY'S INPUT -- the kind whose bytes must not move. One fixture, three
    /// statements about it, and no second copy of the literal to drift.
    ///
    /// TWELVE, STILL, AND THAT IS NOT A STALE NUMBER. It describes the GOLDEN, which is a stored
    /// row of the shape this step retired. The row the WRITER emits is eleven slots, and the
    /// fixture for that shape is derived from this table by
    /// [`the_golden_without_its_element_name`] -- so the one place twelve and eleven meet is the
    /// excision, and it is checked against the writer rather than asserted.
    ///
    /// NOT TRUSTED, CHECKED. The test below rebuilds every prefix from these and asserts each one
    /// decodes as an array whose elements are the full row's own leading elements, so an offset
    /// that does not land on an element boundary fails there rather than producing a row that is
    /// short for the wrong reason.
    const SLOT_ENDS: [usize; 12] = [2, 5, 6, 19, 20, 23, 24, 25, 41, 42, 43, 44];

    /// The leading `slots` elements of `row`, as a well-formed msgpack array.
    ///
    /// The fixarray header is REWRITTEN rather than left alone, which is what makes this a short
    /// ROW and not a truncated FILE: a byte-truncated row keeps its original header and fails on a
    /// marker it cannot read, which was never the defect.
    ///
    /// `ends` is the offset table FOR THAT ROW, passed in rather than read off a constant, because
    /// there are two shapes in play now -- the twelve-slot golden and the eleven-slot row the
    /// writer emits -- and a helper that silently used the golden's table on the current row would
    /// cut at the wrong bytes and still produce something that decodes.
    fn leading_slots_of(row: &[u8], ends: &[usize], slots: usize) -> Vec<u8> {
        assert_eq!(
            0x90 | ends.len() as u8,
            row[0],
            "the row's header does not declare the {} slots its offset table describes",
            ends.len()
        );
        assert!((1..=15).contains(&slots), "a fixarray header can only say 0..=15");
        assert!(slots <= ends.len(), "there is no slot {slots} to stop after");
        let mut out = Vec::with_capacity(1 + ends[slots - 1]);
        out.push(0x90 | slots as u8);
        out.extend_from_slice(&row[1..ends[slots - 1]]);
        out
    }

    /// THE GOLDEN WITH ITS ELEMENT-NAME SLOT EXCISED: the shape this binary writes, from bytes a
    /// build stored.
    ///
    /// # WHY DERIVE IT RATHER THAN CAPTURE A NEW ONE
    ///
    /// Because the excision IS the change. Slot 5 held the element name; taking it out of a stored
    /// row produces exactly what the current writer emits for that row, so ten of the eleven slots
    /// of this fixture are still bytes that came off a build rather than off this binary -- which
    /// is the whole reason the golden exists. Capturing afresh from this binary would have replaced
    /// a stored row with this binary's own output and lost that.
    ///
    /// AND IT IS CHECKED AGAINST THE WRITER, not assumed equal to it, by
    /// `a_stored_twelve_slot_row_is_refused_by_arity_and_the_eleven_slot_shape_loads`: it decodes
    /// this and re-encodes the item, and the bytes must match. A derived fixture that the writer
    /// disagrees with is the shape that turns a format test into a test of its own arrangement.
    fn the_golden_without_its_element_name() -> Vec<u8> {
        let row = hex::decode(A_STORED_ROW_THAT_NAMES_ITS_ELEMENT).expect("the golden is valid hex");
        assert_eq!(0x9c, row[0], "the golden does not start as a twelve-element fixarray");
        assert_eq!(44, row.len(), "the golden is {} B, not 44 -- the literal has been edited", row.len());
        let mut out = Vec::with_capacity(1 + ELEVEN_SLOT_ENDS[10]);
        out.push(0x9b);
        out.extend_from_slice(&row[1..SLOT_ENDS[4]]);
        out.extend_from_slice(&row[SLOT_ENDS[5]..]);
        out
    }

    /// `SLOT_ENDS`, for the row [`the_golden_without_its_element_name`] produces.
    ///
    /// DERIVED FROM THE GOLDEN'S TABLE RATHER THAN WRITTEN OUT, so there is no second literal to
    /// drift against the first: every offset past the excised slot moves down by its width and
    /// every offset before it does not move at all. The prefix loop in the arity test is what
    /// proves these land on element boundaries -- the same check the golden's own table gets.
    const ELEVEN_SLOT_ENDS: [usize; 11] = {
        let gap = SLOT_ENDS[5] - SLOT_ENDS[4];
        [
            SLOT_ENDS[0],
            SLOT_ENDS[1],
            SLOT_ENDS[2],
            SLOT_ENDS[3],
            SLOT_ENDS[4],
            SLOT_ENDS[6] - gap,
            SLOT_ENDS[7] - gap,
            SLOT_ENDS[8] - gap,
            SLOT_ENDS[9] - gap,
            SLOT_ENDS[10] - gap,
            SLOT_ENDS[11] - gap,
        ]
    };

    /// A STORED ROW SHORT AT ITS TAIL IS REFUSED, SO A TOMBSTONE CANNOT COME BACK LIVE.
    ///
    /// # THE DEFECT
    ///
    /// The index-log row is a POSITIONAL msgpack array of `INDEX_ITEM_SLOTS` and every slot of
    /// `IndexItemWire` carries `#[serde(default)]`. serde's derived `visit_seq` fills a slot the
    /// array never reached with `Default`, so a row one slot short decoded as a full one whose last
    /// slot said `false` -- and the last slot is `deleted`. A stored tombstone read back as a LIVE
    /// row, which resurrects the object it had removed, with no error anywhere.
    ///
    /// # WHY IT IS DRIVEN FROM CAPTURED BYTES
    ///
    /// Because the shape under test is what a WRITER put on disk, and nothing in this crate can be
    /// asked to write a short row -- `IndexItem::serialize` writes `INDEX_ITEM_SLOTS`
    /// unconditionally. Encoding a row with this binary and chopping it would test this binary's
    /// output against itself; these bytes came off a build that stored them.
    ///
    /// THE ARITY MOVED AND THE PROVENANCE DID NOT. The row is eleven slots now, and the fixture is
    /// the captured twelve-slot golden with its element-name slot EXCISED -- the one edit this
    /// format change makes -- so ten of its eleven slots are still stored bytes. The excision is
    /// checked against what the writer emits in
    /// `a_stored_twelve_slot_row_is_refused_by_arity_and_the_eleven_slot_shape_loads`, which is
    /// what keeps "captured" from quietly becoming "arranged".
    ///
    /// # THE CLASS, NOT ONE FIELD
    ///
    /// Four arities are driven, each one slot shorter than the last. Ten loses `deleted` (a
    /// tombstone goes live), nine also loses `in_log`, eight also loses the size sentinel, and
    /// seven loses the whole ADDRESS -- an entry that named a block reads back naming none. Every
    /// one of those defaults is a lie the row never told.
    ///
    /// # AND THE SIDE THAT WAS ALREADY REFUSED
    ///
    /// Asserted too, because a change that made the short side loud by making the long side quiet
    /// would look identical from the short side alone.
    #[test]
    fn a_stored_row_short_at_its_tail_is_refused_and_a_tombstone_stays_dead() {
        // THE CURRENT SHAPE, FROM STORED BYTES: the captured row with its element-name slot
        // excised. The helper asserts the golden's own length and header, so an edited literal
        // fails there.
        let stored = the_golden_without_its_element_name();
        assert_eq!(
            41,
            stored.len(),
            "the current-shape fixture is {} B; excising a two-character fixstr takes 44 to 41",
            stored.len(),
        );

        // POSITIVE CONTROL ON THE INSTRUMENT: the sound row still decodes, and it decodes as the
        // row it is. A refusal that also refused this would be a broken decoder, not a gate.
        let sound: IndexItem = rmp_serde::from_slice(&stored)
            .expect("the eleven-slot row must decode -- it is the shape the writer emits");
        assert_eq!(
            "ungated/hash",
            &*sound.object_key,
            "the fixture decoded as some other row",
        );
        assert!(sound.entry.is_some(), "the fixture carries an address");
        assert!(!sound.deleted, "the captured row is a live row");

        // THE OFFSET TABLE IS CHECKED, NOT TRUSTED. Every prefix must decode as an array whose
        // elements ARE the full row's leading elements, which is what makes "short at the tail"
        // mean an element boundary rather than an arbitrary byte. This also checks the DERIVED
        // table: `ELEVEN_SLOT_ENDS` is `SLOT_ENDS` with the excised slot's width taken out of
        // every offset past it, and an arithmetic slip there would land off a boundary here.
        let full = match rmp_serde::from_slice::<serde_json::Value>(&stored) {
            Ok(serde_json::Value::Array(slots)) => slots,
            other => panic!("the fixture is not an array: {other:?} -- the log is POSITIONAL"),
        };
        assert_eq!(
            INDEX_ITEM_SLOTS,
            full.len(),
            "the fixture holds {} slots, not {INDEX_ITEM_SLOTS}",
            full.len()
        );
        for slots in 1..=INDEX_ITEM_SLOTS {
            let prefix = leading_slots_of(&stored, &ELEVEN_SLOT_ENDS, slots);
            let decoded = match rmp_serde::from_slice::<serde_json::Value>(&prefix) {
                Ok(serde_json::Value::Array(values)) => values,
                other => panic!("the {slots}-slot prefix is not a well-formed array: {other:?}"),
            };
            assert_eq!(
                full[..slots],
                decoded[..],
                "ELEVEN_SLOT_ENDS[{}] does not land on an element boundary of the fixture",
                slots - 1,
            );
        }

        // THE TOMBSTONE THIS IS ABOUT. The captured row is live, so its last slot is flipped from
        // msgpack false to msgpack true -- a one-byte change at an element boundary the loop above
        // just proved, producing exactly the bytes the writer emits for a removal.
        let mut tombstone = stored.clone();
        let last = ELEVEN_SLOT_ENDS[ELEVEN_SLOT_ENDS.len() - 1] - 1;
        assert_eq!(40, last, "the last slot of an eleven-slot fixture does not start at byte 40");
        assert_eq!(0xc2, tombstone[last], "the last slot of the fixture is not msgpack false");
        tombstone[last] = 0xc3;
        let dead: IndexItem = rmp_serde::from_slice(&tombstone)
            .expect("the tombstone variant must be a decodable eleven-slot row");
        assert!(
            dead.deleted,
            "the flip did not land on `deleted`, so nothing below is about a tombstone",
        );

        // THE DEFECT, ON THE TOMBSTONE. One slot short: the row never said anything about
        // `deleted`, and before the arity was checked it read back as `false`.
        let one_short = INDEX_ITEM_SLOTS - 1;
        let short = leading_slots_of(&tombstone, &ELEVEN_SLOT_ENDS, one_short);
        assert_eq!(40, short.len(), "dropping one slot of msgpack true drops exactly one byte");
        // It is WELL-FORMED msgpack -- so a refusal below is the arity gate talking, not a parser
        // running off the end of the buffer.
        let decoded = match rmp_serde::from_slice::<serde_json::Value>(&short) {
            Ok(serde_json::Value::Array(values)) => values,
            other => panic!("the {one_short}-slot row is not well-formed msgpack: {other:?}"),
        };
        assert_eq!(
            one_short,
            decoded.len(),
            "the short row holds {} slots",
            decoded.len()
        );

        let refused = rmp_serde::from_slice::<IndexItem>(&short);
        match &refused {
            Err(error) => println!("[short] {one_short} slots refused: {error}"),
            Ok(item) => println!("[short] {one_short} slots ACCEPTED, deleted={}", item.deleted),
        }
        assert!(
            refused.is_err(),
            "a {one_short}-slot row decoded into an IndexItem whose `deleted` is {:?}; the row \
             never said so, and a tombstone read as live resurrects the object it removed",
            refused.as_ref().map(|item| item.deleted).ok(),
        );
        let message = refused.unwrap_err().to_string();
        assert!(
            message.contains("positional slots"),
            "the refusal does not say the arity was what was wrong: {message}",
        );

        // THE CLASS. Each shorter arity drops one more trailing slot, and each of those defaults
        // is a value the row never carried.
        for (slots, what_would_be_lost) in [
            (10usize, "deleted -- a tombstone reads live"),
            (9, "in_log -- an entry reads as not log-resident"),
            (8, "the size sentinel"),
            (7, "the whole address -- an entry reads as naming no block"),
        ] {
            let candidate = leading_slots_of(&tombstone, &ELEVEN_SLOT_ENDS, slots);
            assert!(
                rmp_serde::from_slice::<serde_json::Value>(&candidate).is_ok(),
                "the {slots}-slot row is not well-formed msgpack, so it tests the wrong thing",
            );
            let outcome = rmp_serde::from_slice::<IndexItem>(&candidate);
            println!(
                "[class] {slots} slots -> {}",
                if outcome.is_err() { "refused" } else { "ACCEPTED" }
            );
            assert!(
                outcome.is_err(),
                "a {slots}-slot row was accepted, losing {what_would_be_lost}",
            );
        }

        // THE LONG SIDE, so a change cannot trade one for the other. TWELVE IS THE RETIRED
        // SHAPE and gets its own arm -- `a_stored_twelve_slot_row_is_refused_by_arity_and_the
        // _eleven_slot_shape_loads`, over the unexcised golden -- so what is driven here is one
        // slot longer than that again, which nothing has ever written.
        let mut longer = vec![0x9du8];
        longer.extend_from_slice(&tombstone[1..]);
        longer.push(0xc0);
        longer.push(0xc0);
        assert!(
            rmp_serde::from_slice::<IndexItem>(&longer).is_err(),
            "a thirteen-slot row must still be refused -- the arity gate reads the header first",
        );
        // And a BYTE-truncated row, whose header still claims the full arity, was never the
        // defect: it fails as malformed msgpack. Asserted so the two failures are not confused
        // for each other, here or in a later reading of this file.
        assert!(
            rmp_serde::from_slice::<IndexItem>(&tombstone[..tombstone.len() - 1]).is_err(),
            "a byte-truncated row must fail as malformed msgpack",
        );

        // THE TOLERANT PATH, UNTOUCHED. The NAMED shape is deliberately missing-key tolerant and
        // the compatibility arms in this file depend on it. A map has no tail to be short at.
        let named = serde_json::json!({
            "k": "block",
            "rb": 8539,
            "ok": "ungated/hash",
            "mi": "hash",
        });
        let packed = rmp_serde::to_vec_named(&named).expect("pack the named shape");
        let tolerated: IndexItem = rmp_serde::from_slice(&packed)
            .expect("a named row with no `d` key must keep loading -- that tolerance is on purpose");
        assert!(!tolerated.deleted, "the named arm fills an absent `d` with its default, as before");
        println!("[named] a map with four of {INDEX_ITEM_SLOTS} keys still loads");
    }

    /// A RECORD CARRYING A SHORT ROW IS REFUSED AS AN `Encoding` ERROR, NOT AS `Corruption`.
    ///
    /// # WHY THE CLASS IS THIS ONE
    ///
    /// `Corruption` is defined in this file as a record that failed its per-record integrity
    /// envelope -- the framing length or digest -- or that broke delta sequence continuity. A
    /// short row fails none of those: the frame's length matched and its CRC32C matched, so the
    /// bytes arrived exactly as they were written. `Encoding` is defined as a malformed payload
    /// behind an envelope that already passed, which is what this is. It also cannot be torn
    /// bytes: a msgpack array states its arity before its elements, so byte loss leaves a header
    /// claiming the full arity, and `log_framing::next_frame` stops at a torn tail before the row
    /// decoder is reached at all.
    ///
    /// # DRIVEN THROUGH `decode_index_payload`
    ///
    /// Because that is where the class is decided, and a test asserting it anywhere else would be
    /// asserting its own arrangement. The short row is SPLICED into a record this binary wrote,
    /// so the envelope around it is a real one.
    #[test]
    fn a_record_carrying_a_short_row_is_refused_as_an_encoding_error() {
        let shard: ShardId = 1;
        let address = crate::block_store::ElementEntry::from_parts(42, 1_048_576, 4096, Some(7), None);
        let item = IndexItem {
            kind: IndexItemKind::Block,
            routing_bucket: 8539,
            block_ref_key: String::new(),
            object_key: "ungated/hash".into(),
            model_id: "hash".to_string(),
            object_id: 0,
            entry: Some(address),
            deleted: true,
        };
        let row = rmp_serde::to_vec(&item).expect("encode the row");
        assert_eq!(
            0x90 | INDEX_ITEM_SLOTS as u8,
            row[0],
            "the writer no longer emits a {INDEX_ITEM_SLOTS}-element fixarray"
        );
        assert_eq!(
            0xc3,
            row[row.len() - 1],
            "the last slot of a tombstone row is not msgpack true, so the drop below is not `deleted`",
        );
        let mut short_row = vec![0x90 | (INDEX_ITEM_SLOTS - 1) as u8];
        short_row.extend_from_slice(&row[1..row.len() - 1]);

        let record: IndexDeltaRecord = IndexDeltaRecord {
            shard_id: shard,
            sequence: 1,
            items: vec![item],
            meta: None,
            applied_wal_sequence: Some(1),
            upsert: true.into(),
            key_states: Vec::new(),
            shared_object_key: None,
            relocated_from: Vec::new(),
            relocated_elements: Vec::new(),
        };
        let payload = encode_index_payload(&record, INDEX_LOG_SHAPE_DELTA).expect("encode");

        // POSITIVE CONTROL: the record decodes and the tombstone is a tombstone.
        let sound: IndexDeltaRecord =
            decode_index_payload(&payload).expect("the unspliced record must decode");
        assert_eq!(1, sound.items.len(), "the control record carries one item");
        assert!(sound.items[0].deleted, "the control item must be a tombstone");

        // THE SPLICE. The row's bytes appear verbatim inside the record, exactly once.
        let at = payload
            .windows(row.len())
            .position(|window| window == row.as_slice())
            .expect("the row bytes are not in the record, so this splices nothing");
        assert_eq!(
            1,
            payload.windows(row.len()).filter(|w| *w == row.as_slice()).count(),
            "the row bytes occur more than once, so the splice is ambiguous",
        );
        let mut spliced = Vec::with_capacity(payload.len() - 1);
        spliced.extend_from_slice(&payload[..at]);
        spliced.extend_from_slice(&short_row);
        spliced.extend_from_slice(&payload[at + row.len()..]);
        assert_eq!(
            payload.len() - 1,
            spliced.len(),
            "the splice did not drop exactly one byte",
        );

        let outcome = decode_index_payload::<IndexDeltaRecord>(&spliced);
        match &outcome {
            Err(error) => println!("[record] refused: {error}"),
            Ok(decoded) => println!(
                "[record] ACCEPTED with deleted={:?}",
                decoded.items.first().map(|item| item.deleted),
            ),
        }
        match outcome {
            Err(IndexLogError::Encoding(message)) => {
                assert!(
                    message.contains("positional slots"),
                    "the refusal does not name the arity: {message}",
                );
            }
            Err(other) => panic!(
                "a short row must be an Encoding error -- the framing envelope passed and the \
                 bytes arrived intact -- and it came back as {other:?}",
            ),
            Ok(decoded) => panic!(
                "a record whose row lost its last slot decoded, with deleted={:?}",
                decoded.items.first().map(|item| item.deleted),
            ),
        }
    }
}
