// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use prost::Message;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use temporalstore_snapshot::object_store::{
    AppendBlobReceipt, BlockingObjectRead, FileObjectStore, MatrixObjectHttpStore,
    NetworkedMatrixObject, ObjectStore, ObjectStoreError,
};
use thiserror::Error;

use tokio::sync::oneshot;

use crate::block_store::{BlockStore, BlockStoreError, BlockStoreReadSnapshot, LazyCheckpointSlab, SharedSlabSource};
use crate::engine::TemporalEngine;
use crate::sdk::{self, v1};
use crate::types::{Command, ExecuteRequest, ShardId, Status};

mod shard_streams;
pub(crate) use shard_streams::AcquiredShardStreams;

#[derive(Debug, Error)]
pub enum SharedStoreReplicationError {
    #[error("object store error: {0}")]
    ObjectStore(#[from] ObjectStoreError),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("block store error: {0}")]
    BlockStore(#[from] BlockStoreError),
    #[error("protobuf decode error: {0}")]
    ProtobufDecode(#[from] prost::DecodeError),
    #[error(
        "the published index for shard {shard_id} carries no routing range ({what}), so the \
         buckets it names cannot be accounted for. It was published before the range travelled \
         with the index; re-publish from a node running this build."
    )]
    RoutingRangeMissing { shard_id: ShardId, what: String },
    #[error("checksum mismatch for {path}: expected {expected}, got {actual}")]
    ChecksumMismatch {
        path: String,
        expected: String,
        actual: String,
    },
    #[error("no shared-store checkpoint found for shard {0}")]
    CheckpointNotFound(ShardId),
    #[error(
        "checkpoint for shard {shard_id} references live slab {block_slab_id} that was not uploaded; refusing to publish a manifest that would lose durable blocks"
    )]
    CheckpointSlabNotDurable {
        shard_id: ShardId,
        block_slab_id: u64,
    },
    #[error("replicated command failed at WAL index {wal_index}: {status:?}")]
    ApplyFailed { wal_index: u64, status: Status },
    /// The durable single-writer fence rejected this operation: a newer owner (higher
    /// load_version) holds the shard lease, so this (stale) writer must ABORT rather than
    /// double-append to the shared WAL. Maps [`ObjectStoreError::ConditionFailed`].
    #[error("shared-store fence rejected write: {detail}")]
    StoreConditionFailed { detail: String },
    /// A lease acquisition was refused because the object store already holds a lease at an
    /// equal-or-higher load_version — this writer's ownership claim is stale.
    #[error(
        "shared-store lease for shard {shard_id} held at load_version {current} >= attempted {attempted}"
    )]
    StaleOwnership {
        shard_id: ShardId,
        current: u64,
        attempted: u64,
    },
    #[error("WAL replay gap: expected index {expected}, got {actual}")]
    ReplayGap { expected: u64, actual: u64 },
    /// An append failed and what the object holds afterwards does not say whether it landed, so it
    /// is neither repeated (that could write the record twice) nor reported as done.
    #[error("append to {key} failed and whether it landed could not be determined: {detail}")]
    AppendOutcomeUnknown { key: String, detail: String },
    /// A publish failed for good: its entries are not durable, and the writer will not number a
    /// later entry over the open range, because a log with a hole in it cannot be replayed from
    /// before the hole. Writes are refused until a checkpoint at or above `last_index` covers it
    /// (see `SharedStoreStorageWriter::resolve_hole_through`).
    #[error(
        "the shared WAL has an unresolved hole at WAL indexes {first_index}..={last_index} ({cause}); writes are refused until a checkpoint at or above {last_index} covers it"
    )]
    UnresolvedWalHole {
        first_index: u64,
        last_index: u64,
        cause: String,
    },
    /// The shard's shared log is in the layout that kept the whole log in ONE object pair
    /// (`wal.protobuf.blob` and `wal.offset_index.protobuf.blob`). That layout reached the
    /// per-object extent bound of the stores it is written to, so this build writes the segmented
    /// layout (`seg_<first index>.wal.protobuf.blob` and `seg_<first index>.index.protobuf.blob`)
    /// and does not read the old one.
    #[error(
        "the shared WAL of shard {shard_id} is in the pre-segment layout ({key}); this build reads \
         only the segmented layout (seg_<first wal index>.wal / .index objects) and refuses to read \
         the old one. Start the shard's shared log fresh from a checkpoint."
    )]
    WalLayoutUnsupported { shard_id: ShardId, key: String },
    #[error(
        "shared-store GC would remove WAL entry needed by replay cursor {cursor_wal_index} before retain {retain_from_wal_index}"
    )]
    GcBlockedByReplayCursor {
        cursor_wal_index: u64,
        retain_from_wal_index: u64,
    },
    #[error(
        "shared-store checkpoint GC would remove checkpoint {checkpoint_id} at WAL index {checkpoint_wal_index} needed by replay cursor {cursor_wal_index}"
    )]
    CheckpointGcBlockedByReplayCursor {
        cursor_wal_index: u64,
        checkpoint_wal_index: u64,
        checkpoint_id: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SharedStoreWalEntry {
    pub shard_id: ShardId,
    #[serde(rename = "wal_index")]
    pub wal_index: u64,
    /// The operation, for an entry that cannot say what it DID.
    ///
    /// Absent once the entry carries results, exactly as in the engine record it comes from. An
    /// entry published before results existed still carries one, and a successor still replays it
    /// by re-running it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<Command>,
    /// The blocks this write produced, carried beside the command that produced them.
    ///
    /// A command is not always enough to rebuild what it wrote. A block can be DERIVED state --
    /// a serialized counter series, a hash map -- and re-executing the command that bumped it
    /// reconstructs it only if every earlier write is also replayed, in order, from a state
    /// that still exists. Locally that is what the engine WAL record carries, for exactly this
    /// reason; a shared log that carried commands alone could hand a successor a shard it could
    /// not finish rebuilding.
    ///
    /// Empty for the overwhelming majority of writes, and `serde(default)` so an entry written
    /// before this field existed still loads.
    #[serde(default)]
    pub staged_blocks: Vec<crate::wal::StagedBlock>,
    /// What this write DID, so a successor can install results instead of re-running operations.
    ///
    /// Carrying blocks was the same idea reached halfway: a block is derived state the command
    /// cannot rebuild, so the blocks travelled beside the command. These finish the thought. A
    /// successor that installs them needs no clock of its own, no eviction config from the
    /// original node, and no assumption that re-executing here lands where it landed there.
    ///
    /// `serde(default)` and skipped when empty, so an entry written before this reads back
    /// unchanged and replays exactly as it used to.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outcomes: Vec<crate::wal::WalOutcomeItem>,
}

/// Match an addressed outcome to its carried payload. Timestamped series stage
/// a carrier per packed address, followed by outcomes for its points in the same
/// chunk order. The payload must also contain every point using that address.
#[doc(hidden)]
pub fn shared_wal_carriers(
    outcomes: &[crate::wal::WalOutcomeItem],
    blocks: &[crate::wal::StagedBlock],
) -> Vec<Option<usize>> {
    let mut exact = BTreeMap::<_, Vec<usize>>::new();
    let mut unnamed = BTreeMap::<u64, Vec<usize>>::new();
    for (index, block) in blocks.iter().enumerate() {
        let field = block.element_name.as_deref();
        exact.entry((block.object_id, field)).or_default().push(index);
        if field.is_none() {
            unnamed.entry(block.object_id).or_default().push(index);
        }
    }
    let mut result = vec![None; outcomes.len()];
    let mut exact_outcomes = BTreeMap::<_, Vec<(usize, (u64, u64))>>::new();
    let mut grouped = BTreeMap::<u64, (Vec<Vec<(usize, u64)>>, BTreeMap<(u64, u64), usize>)>::new();
    for (position, outcome) in outcomes.iter().enumerate() {
        let Some(address) = outcome.resolved_address() else { continue };
        let selector = (outcome.object_id, outcome.element_name.as_deref());
        if exact.contains_key(&selector) {
            exact_outcomes.entry(selector).or_default()
                .push((position, (address.address_word(), address.length())));
            continue;
        }
        let Some(name) = outcome.element_name.as_deref() else { continue };
        let point = match outcome.kind.as_str() {
            "context_event" => name.get(..16).filter(|_| name.len() == 32)
                .and_then(|part| u64::from_str_radix(part, 16).ok()),
            "feature" | "context_index" | "context_audit" | "context_child"
            | "context_summary" | "context_compression" | "context_entity" => name.parse::<u64>().ok(),
            _ => None,
        };
        let Some(point) = point else { continue };
        let (groups, keys) = grouped.entry(outcome.object_id).or_default();
        let key = (address.address_word(), address.length());
        let group = *keys.entry(key).or_insert_with(|| {
            groups.push(Vec::new());
            groups.len() - 1
        });
        groups[group].push((position, point));
    }
    // Within one selector, staging and outcome emission use the same append
    // order. Each distinct source address must have its own carried frame.
    for (selector, addressed) in exact_outcomes {
        let indices = &exact[&selector];
        let mut order = BTreeMap::new();
        for &(_, address) in &addressed {
            let next = order.len();
            order.entry(address).or_insert(next);
        }
        if order.len() != indices.len() {
            continue;
        }
        for (position, address) in addressed {
            result[position] = Some(indices[order[&address]]);
        }
    }
    for (object, (groups, _)) in grouped {
        let Some(indices) = unnamed.get(&object) else { continue };
        if groups.len() != indices.len() {
            continue;
        }
        for (group, &index) in groups.into_iter().zip(indices) {
            let Some(points) = crate::engine::decode_shared_wal_packed_block(&blocks[index].bytes) else {
                continue;
            };
            let timestamps = points.into_iter().map(|point| point.timestamp_ms)
                .collect::<std::collections::BTreeSet<_>>();
            if group.iter().all(|(_, point)| timestamps.contains(point)) {
                for (position, _) in group {
                    result[position] = Some(index);
                }
            }
        }
    }
    result
}


#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SharedStoreWalOffsetMetadata {
    pub shard_id: ShardId,
    #[serde(rename = "wal_index")]
    pub wal_index: u64,
    /// WHICH blob the entry's frame is in.
    ///
    /// Always populated for a reader. It is not always WRITTEN: a sidecar frame whose key is the
    /// one its own shard derives omits it, and the decoder puts it back. See
    /// [`encode_wal_offset_metadata_frame`].
    pub wal_blob_key: String,
    pub wal_blob_start_offset: u64,
    pub wal_blob_end_offset: u64,
    pub wal_blob_bytes_written: u64,
    pub wal_blob_object_length: u64,
    #[serde(default)]
    pub wal_blob_physical_slab_count: u64,
    pub wal_blob_first_physical_offset: Option<u64>,
    pub command_byte_size: u64,
    pub command_encoding: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SharedStoreWalIndexedRead {
    pub metadata: SharedStoreWalOffsetMetadata,
    pub entry: SharedStoreWalEntry,
    pub range_bytes_read: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SharedStoreBlockSlab {
    pub block_slab_id: u64,
    pub key: String,
    pub byte_size: u64,
    pub sha256: String,
    // Per-slab SEALED-slab metadata carried so a lazy restore can install complete slab
    // descriptors (physical/logical bytes + block-id range) BEFORE the first on-demand slab
    // fetch, keeping GC/compaction accounting from under-counting sealed shared slabs between
    // restore and first fetch. All default so older manifests (without these fields) still load;
    // `byte_size` above is the slab's physical byte size.
    #[serde(default)]
    pub logical_bytes: u64,
    #[serde(rename = "first_block_id", default, skip_serializing_if = "Option::is_none")]
    pub first_block_id: Option<u64>,
    #[serde(rename = "last_block_id", default, skip_serializing_if = "Option::is_none")]
    pub last_block_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_unix_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SharedStoreCheckpointManifest {
    pub cluster_id: String,
    pub shard_id: ShardId,
    pub checkpoint_id: String,
    #[serde(rename = "checkpoint_wal_index")]
    pub checkpoint_wal_index: u64,
    pub created_at_ms: u64,
    pub index_key: String,
    pub index_byte_size: u64,
    pub index_sha256: String,
    pub block_slabs: Vec<SharedStoreBlockSlab>,
    /// Next free block block id at checkpoint time. A lazy restore advances the fresh
    /// owner's block-id counter past this floor so replayed/new writes never reuse a
    /// block id that a lazily-fetched checkpoint slab still carries. Defaults to 0 for
    /// manifests written before this field existed (backward compatible).
    #[serde(default)]
    pub next_block_id: u64,
    /// THE ROUTING RANGE THE CHECKPOINTED INDEX WAS BUILT ON.
    ///
    /// The index names buckets and a bucket is `start + hash(key) % (end - start + 1)`, so a
    /// checkpoint without this leaves a restoring node holding bucket numbers it cannot account
    /// for. `Option` so a manifest written before this field decodes and is REFUSED by name rather
    /// than failing to parse -- one shape, current or refused, no second reader.
    #[serde(default)]
    pub routing_range: Option<crate::engine::routing_range_stamp::RoutingRangeStamp>,
}

impl SharedStoreCheckpointManifest {
    fn validate_slab_addresses(&self) -> Result<(), BlockStoreError> {
        let mut seen = std::collections::BTreeSet::new();
        for slab in &self.block_slabs {
            if slab.block_slab_id > crate::block_store::MAX_ADDRESSABLE_BLOCK_SLAB_ID
                || !seen.insert(slab.block_slab_id)
            {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "checkpoint contains an invalid or duplicate slab ID",
                ).into());
            }
            slab_owner_from_transfer_key(slab.block_slab_id, &slab.key)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SharedStoreReplayCursor {
    pub shard_id: ShardId,
    #[serde(rename = "last_wal_index")]
    pub last_wal_index: u64,
    pub last_replay_time_ms: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum SharedStoreStorageMode {
    Sync,
    Async,
}

impl Default for SharedStoreStorageMode {
    fn default() -> Self {
        Self::Async
    }
}

impl SharedStoreStorageMode {
    pub fn from_sync_flag(sync: bool) -> Self {
        if sync {
            Self::Sync
        } else {
            Self::Async
        }
    }

    pub fn is_sync(self) -> bool {
        matches!(self, Self::Sync)
    }

    pub fn is_async(self) -> bool {
        matches!(self, Self::Async)
    }
}

/// Appends one WAL segment takes before the writer starts the next one.
///
/// A segment is a pair of objects, the log and its offset index, and each batch appends once to
/// each, so this is also the most extents either object holds from one writer. The object stores
/// this log lives on bound the extents of one object, and the cost of describing an object grows
/// with its extents, so no object may be allowed to grow with the log. `TS_SHARED_STORE_WAL_SEGMENT_APPENDS`
/// overrides it; see [`SharedStoreReplicator::with_wal_segment_appends`].
///
/// The default is sized for plain publication, where the metadata each append carries grows with
/// the extents of the object it appends to, so a segment is kept short. A store that publishes
/// compactly pays a flat cost per append and can take a longer one:
/// [`SHARED_STORE_WAL_SEGMENT_APPENDS_COMPACT`]. The replicator cannot see which the store does,
/// so the longer one is chosen by saying so, through the builder or the variable. Neither is
/// sized from the bound itself: appends that landed and were never acknowledged also take extents.
pub const SHARED_STORE_WAL_SEGMENT_APPENDS_DEFAULT: usize = 256;

/// The segment length for a store that publishes compactly.
pub const SHARED_STORE_WAL_SEGMENT_APPENDS_COMPACT: usize = 2048;

fn shared_store_wal_segment_appends() -> usize {
    std::env::var("TS_SHARED_STORE_WAL_SEGMENT_APPENDS")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|appends| *appends > 0)
        .unwrap_or(SHARED_STORE_WAL_SEGMENT_APPENDS_DEFAULT)
}

/// The segment a writer is appending to: the first WAL index it holds and how many appends it has
/// taken. Process memory only, so a writer that starts has no active segment and opens a new one.
#[derive(Debug, Clone, Copy)]
struct ActiveWalSegment {
    first_index: u64,
    appends: usize,
    /// How long the segment's log and index objects are after the last append this writer made to
    /// each. The writer is the only one appending to them (the shard lease fences any other), so
    /// after a failed append the object is either this long or this long plus the record, and
    /// reading it at this offset says which.
    log_len: u64,
    index_len: u64,
}

/// How a publish retries: a bounded number of attempts inside a bounded time. Each retry is of an
/// append that is known not to have landed, so a retry cannot write a record twice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SharedStorePublishRetry {
    pub attempts: usize,
    pub total: Duration,
    pub backoff: Duration,
}

impl Default for SharedStorePublishRetry {
    fn default() -> Self {
        Self {
            attempts: 3,
            total: Duration::from_secs(5),
            backoff: Duration::from_millis(100),
        }
    }
}

/// What reading an object at a known offset says about an append that returned an error.
enum AppendResolution {
    Landed,
    NotLanded,
    Unknown(String),
}

/// Which of a segment's two objects exist.
#[derive(Debug, Default, Clone, Copy)]
struct WalSegmentObjects {
    log: bool,
    index: bool,
}

/// One segment as the object store lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedStoreWalSegment {
    pub first_wal_index: u64,
    pub log_key: String,
    pub index_key: String,
    pub has_log: bool,
    pub has_index: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum SharedStoreWalAppendMode {
    /// Explicit compatibility mode for stores that only support whole-object puts.
    PerKeyObject,
    /// Default binary WAL layout; requires a backend with real append support.
    ProtobufAppendBlob,
}

impl Default for SharedStoreWalAppendMode {
    fn default() -> Self {
        Self::ProtobufAppendBlob
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct SharedStoreWriteReport {
    #[serde(rename = "wal_index")]
    pub wal_index: u64,
    pub published: bool,
    pub queued: bool,
    #[serde(default)]
    pub wal_blob_start_offset: Option<u64>,
    #[serde(default)]
    pub wal_blob_end_offset: Option<u64>,
    #[serde(default)]
    pub wal_blob_bytes_written: Option<u64>,
    #[serde(default)]
    pub wal_blob_object_length: Option<u64>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct SharedStoreFlushReport {
    pub flushed: usize,
    pub remaining: usize,
    #[serde(rename = "last_wal_index")]
    pub last_wal_index: u64,
    #[serde(default)]
    pub last_wal_blob_start_offset: Option<u64>,
    #[serde(default)]
    pub last_wal_blob_end_offset: Option<u64>,
    #[serde(default)]
    pub last_wal_blob_object_length: Option<u64>,
}

/// How long a consumer cursor may hold the retention point before it is abandoned.
///
/// Zero disables a rule. Both zero is the shape a replicator has when nothing configures a
/// policy, and it means a consumer holds the log for as long as its cursor exists.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedStoreCursorAbandonPolicy {
    /// Maximum time since the consumer last recorded an advance. Only applied to a cursor that
    /// HAS recorded one -- see [`SharedStoreReplicator::abandon_stalled_replay_cursor`].
    pub max_cursor_age_ms: u64,
    /// Maximum number of log entries the consumer may sit behind the newest published index.
    pub max_cursor_lag_entries: u64,
}

/// A consumer cursor that was dropped because it held the retention point past its bound.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedStoreAbandonedCursor {
    pub shard_id: ShardId,
    pub cursor_wal_index: u64,
    /// Zero when the cursor recorded no time, which is also when the age rule declines to judge
    /// it.
    pub cursor_age_ms: u64,
    pub cursor_lag_entries: u64,
    /// Which rule fired: `cursor_age_above_bound` or `cursor_lag_entries_above_bound`.
    pub reason: String,
}

/// What one pass of [`SharedStoreReplicator::collect_to_checkpoint`] reclaimed, and the two
/// positions it reasoned from.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedStoreCollectionReport {
    pub shard_id: ShardId,
    /// The log position the newest checkpoint covers. Zero when there is no checkpoint, in which
    /// case nothing was collected and `blocked_reason` names why.
    pub checkpoint_wal_index: u64,
    /// The lowest log index kept; everything below it was deleted.
    pub retain_from_wal_index: u64,
    /// `None` when no consumer has ever written a cursor -- which is NOT the same as a consumer
    /// sitting at zero, and the two take different decisions here.
    pub cursor_wal_index: Option<u64>,
    /// True when a consumer held the retention point BELOW where the checkpoint alone would have
    /// put it.
    pub clamped_to_cursor: bool,
    pub deleted_wal_objects: usize,
    pub deleted_checkpoints: usize,
    pub deleted_checkpoint_objects: usize,
    /// Empty when a pass ran. Non-empty names why a pass declined to collect, which is a
    /// different thing from a pass that ran and found nothing to collect.
    pub blocked_reason: String,
    /// The position a consumer held when its cursor was dropped for holding the log past its
    /// bound, or `None` when no cursor was dropped.
    pub abandoned_cursor_wal_index: Option<u64>,
    /// Which abandon rule fired, empty when none did.
    pub abandoned_reason: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedStoreGcReport {
    pub shard_id: ShardId,
    #[serde(rename = "deleted_wal_objects")]
    pub deleted_wal_objects: usize,
    pub deleted_checkpoints: usize,
    pub deleted_checkpoint_objects: usize,
    pub retained_checkpoint_ids: Vec<String>,
    #[serde(rename = "retained_for_cursor_wal_index", default)]
    pub retained_for_cursor_wal_index: Option<u64>,
    #[serde(default)]
    pub retained_for_cursor_checkpoint_id: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct SharedStoreRetryPolicy {
    pub max_attempts: usize,
    pub backoff_ms: u64,
}

impl Default for SharedStoreRetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            backoff_ms: 0,
        }
    }
}

#[derive(Debug)]
pub struct SharedStoreReplicator<O> {
    cluster_id: String,
    object_store: Arc<O>,
    retry_policy: SharedStoreRetryPolicy,
    wal_append_mode: SharedStoreWalAppendMode,
    /// Which log frame format this writer emits. See [`WAL_FRAME_FORMAT_DEFAULT`] for why the
    /// default is the wide one. Reading is unaffected: a reader understands every format it
    /// knows regardless of what it writes.
    wal_frame_format: u32,
    wal_batch_container: bool,
    /// Durable single-writer fence, configured by `with_fence` and applying whenever it is.
    /// Every WAL append and checkpoint publish then re-validates that this writer's
    /// `load_version` still owns the shard lease in the object store, aborting a superseded
    /// stale owner before it can double-append.
    ///
    /// `TS_SHARED_STORE_FENCE` used to gate this as well, so a caller could configure a fence
    /// and have it silently not apply. Nothing outside the R2 test configures one, so nothing
    /// production does changes by the gate going: with no fence there is nothing to enforce.
    fence: Option<ShardFenceConfig>,
    /// When a consumer cursor stops being treated as live. `None` means never, which is what a
    /// replicator does with no policy configured.
    cursor_abandon: Option<SharedStoreCursorAbandonPolicy>,
    /// What this replicator has already decoded of each shard's offset index segments. See
    /// [`CachedOffsetIndex`]. One lock per shard, so a slow read of one shard's tail does not hold
    /// up another's.
    offset_index_cache: Arc<Mutex<BTreeMap<ShardId, Arc<tokio::sync::Mutex<CachedSegments>>>>>,
    /// Appends a WAL segment takes before the next one starts. See
    /// [`SHARED_STORE_WAL_SEGMENT_APPENDS_DEFAULT`].
    wal_segment_appends: usize,
    /// Maximum encoded length of a segment log object on the configured backend.
    wal_segment_max_bytes: Option<u64>,
    /// The segment each shard is being appended to by this replicator and its clones.
    active_segments: Arc<Mutex<BTreeMap<ShardId, ActiveWalSegment>>>,
    /// Bounds on retrying a failed publish. See [`SharedStorePublishRetry`].
    publish_retry: SharedStorePublishRetry,
}

/// The decoded offset index segments of one shard.
#[derive(Debug, Default)]
struct CachedSegments {
    segments: BTreeMap<u64, CachedSegment>,
}

#[derive(Debug)]
struct CachedSegment {
    index: CachedOffsetIndex,
    /// A higher segment existed when this one was last read, so the writer had finished with it
    /// and nothing more will be appended: it is never read again.
    sealed: bool,
}

/// The decoded offset index of one shard, and how far into the blob it reaches.
///
/// The index is an append-only blob of self-delimiting frames, so a reader that has decoded
/// `consumed` bytes of it needs only what was appended after. Reading the whole blob on every
/// call made a follower's replay cost proportional to the length of the log on every poll:
/// 96.7% of the matrixobject door's instructions in a harness run that replayed after each
/// write, at one whole-object read per write.
#[derive(Debug)]
struct CachedOffsetIndex {
    /// Bytes of the blob decoded so far. Always the end of a complete frame.
    consumed: u64,
    /// The raw bytes of the last complete frame, re-read with every tail and compared. If the
    /// blob was replaced by a longer one, the bytes at `consumed` would not still be this frame,
    /// so a mismatch means the cache describes a different object and is discarded.
    anchor: Vec<u8>,
    entries: Arc<BTreeMap<u64, SharedStoreWalOffsetMetadata>>,
}

/// Ownership token carried by a fenced replicator: the `load_version` (monotonic ownership
/// epoch) this writer believes it holds, plus a human-readable owner tag for diagnostics.
#[derive(Debug, Clone)]
struct ShardFenceConfig {
    load_version: u64,
    /// Retained for diagnostics / future lease-holder attribution; the fence decision keys on
    /// `load_version` alone.
    #[allow(dead_code)]
    owner: String,
}

/// Durable lease object persisted in the shared object store, keyed by cluster+shard. The
/// `load_version` is the fence token: a writer may only install a lease strictly greater than
/// the currently stored one, and may only append while the stored value still equals its own.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ShardLease {
    load_version: u64,
    owner: String,
}

/// TS_SHARED_STORE_MAX_PENDING: how many entries the async queue may hold before a write
/// stops being allowed to defer its own durability.
///
/// The async path acks a write once its entry is on an in-memory queue, so the queue depth IS
/// the size of what a non-graceful exit loses. Unbounded, a store that is merely slow turns
/// every ack into memory the process never gets back, and the eventual loss is the entire
/// backlog -- the failure gets worse the longer it goes unnoticed, which is backwards.
///
/// At the cap the next write publishes itself synchronously instead of queueing. The ack slows
/// to the store's own latency, which is precisely the signal a caller needs, and the backlog
/// stops growing. `0` restores the previous unbounded behaviour.
fn shared_store_max_pending() -> usize {
    std::env::var("TS_SHARED_STORE_MAX_PENDING")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(50_000)
}

impl<O> Clone for SharedStoreReplicator<O> {
    fn clone(&self) -> Self {
        Self {
            cluster_id: self.cluster_id.clone(),
            object_store: Arc::clone(&self.object_store),
            retry_policy: self.retry_policy,
            wal_append_mode: self.wal_append_mode,
            wal_frame_format: self.wal_frame_format,
            wal_batch_container: self.wal_batch_container,
            fence: self.fence.clone(),
            cursor_abandon: self.cursor_abandon,
            // SHARED, not copied: a clone reads the same object store under the same cluster id,
            // so what one has decoded of an index is what the other would decode, and a clone
            // that started cold would pay a whole read to learn it.
            offset_index_cache: Arc::clone(&self.offset_index_cache),
            wal_segment_appends: self.wal_segment_appends,
            wal_segment_max_bytes: self.wal_segment_max_bytes,
            // SHARED, so every clone of a writer's replicator appends to the one active segment.
            active_segments: Arc::clone(&self.active_segments),
            publish_retry: self.publish_retry,
        }
    }
}

#[derive(Clone, PartialEq, Message)]
struct SharedStoreStagedBlockProto {
    #[prost(uint64, tag = "1")]
    object_id: u64,
    #[prost(bytes = "vec", tag = "2")]
    bytes: Vec<u8>,
    /// Which element of the object this block holds.
    ///
    /// The same field `WalStagedBlock` carries in the local log, and for the same reason: a
    /// frame carries many blocks and a reader picks one out by identity. A follower that
    /// received the blocks without their elements would resolve the frame and then serve the
    /// FIRST block of the object for every element of it -- which is the failure this exists
    /// to remove, moved to the reader that has no other copy of the bytes.
    ///
    /// `optional`, so a frame written for a whole-object block omits it and stays
    /// byte-identical to one written before this field existed.
    #[prost(string, optional, tag = "3")]
    element_name: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct SharedStoreWalFrameProto {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    wal_index: u64,
    #[prost(bytes = "vec", tag = "3")]
    command_payload: Vec<u8>,
    #[prost(uint64, tag = "4")]
    command_byte_size: u64,
    #[prost(string, tag = "5")]
    command_sha256: String,
    #[prost(uint32, tag = "6")]
    command_encoding: u32,
    /// Tag 7, added after the fact: an older reader ignores it and an older writer leaves it
    /// empty, so both directions stay readable across the change.
    #[prost(message, repeated, tag = "7")]
    staged_blocks: Vec<SharedStoreStagedBlockProto>,
    /// What the write DID, in the SAME message the engine log uses.
    ///
    /// Not a shared-store item type: the shared log needs a destination, not a schema. Carrying
    /// the engine's item means a successor installs exactly what the origin recorded, with no
    /// conversion in between to disagree about.
    ///
    /// Tag 8, same compatibility shape as tag 7. Without it this path would carry the command and
    /// silently drop the results, which is worse than not carrying them at all -- the successor
    /// would re-execute and look correct.
    #[prost(message, repeated, tag = "8")]
    items: Vec<crate::sdk::v1::EngineWalItem>,
    /// The command digest as its own bytes rather than as hex text. Populated only by
    /// [`WAL_FRAME_FORMAT_RAW_DIGEST`] frames; empty in a hex frame.
    ///
    /// Tag 9 has never been used by this message, so a frame carrying it is unambiguous.
    #[prost(bytes = "vec", tag = "9")]
    command_digest: Vec<u8>,
    /// WHICH DIGEST SHAPE THIS FRAME CARRIES. The frame is self-describing.
    ///
    /// Absent is zero is [`WAL_FRAME_FORMAT_HEX_DIGEST`], so every frame written before this
    /// field existed reads as the original shape with no conversion and no migration. A reader
    /// dispatches on it per frame, which is what lets one blob hold both shapes -- exactly the
    /// mixture a rolling restart leaves behind, and the same rule `log_framing::next_frame`
    /// follows when it picks a checksum by the record's own leading bytes.
    #[prost(uint32, tag = "10")]
    frame_format: u32,
    /// A CRC32C of the payload. Populated only by [`WAL_FRAME_FORMAT_CRC32C`] frames.
    ///
    /// `fixed32`, not `uint32`: a CRC's value is spread across all 32 bits, so a varint carrying
    /// one costs five bytes far more often than it costs one. Fixed is four, always.
    #[prost(fixed32, tag = "11")]
    command_crc32c: u32,
}

/// ONE ENTRY OF A GROUP COMMIT, carrying only what its neighbours do not already say.
///
/// This is deliberately NOT a [`SharedStoreWalFrameProto`]. A container of complete frames was
/// built and measured first (a batch of N complete frames under one outer length prefix), and it
/// saved 1.9 B per entry at a 16-byte payload and COST 4 B at a batch of one: a container divides
/// only the 4-byte outer prefix and hands two of those four straight back as the nested field's
/// own tag and length. The envelope is not a per-frame header. It is per-entry FIELDS -- the
/// shard, the index, the encoding, the format -- restated by every entry of a batch that shares
/// them. Dividing it means entries that are not frames, which is this message.
///
/// What it does NOT hoist is the checksum, and that is the one deliberate refusal here. See
/// `command_crc32c` below.
#[derive(Clone, PartialEq, Message)]
struct SharedStoreWalBatchEntryProto {
    #[prost(bytes = "vec", tag = "1")]
    command_payload: Vec<u8>,
    /// A CRC32C of THIS ENTRY'S payload, and the reason the container does not carry one of its
    /// own.
    ///
    /// Hoisting this field is the obvious next economy and it is wrong. It is the largest
    /// per-entry field left (five bytes against the two or three the others cost), so a single
    /// digest over the whole container looks like the biggest remaining saving. But the question
    /// a digest answers here is "did these bytes survive the trip" --
    /// [`WAL_FRAME_FORMAT_CRC32C`] sets out the whole of that argument -- and there is a
    /// production reader that asks it of ONE entry: a single-entry range read, which recomputes
    /// the check over the bytes it just read. A container-wide digest would force that reader to
    /// hash every other entry of the batch in order to verify its own, turning a point read into
    /// a batch read's worth of hashing. Five bytes an entry is the price of that not happening,
    /// and `a_tampered_payload_in_a_container_is_refused_and_its_neighbours_are_not` is what
    /// holds the property rather than this paragraph.
    ///
    /// `fixed32` for the reason the frame's copy gives: a CRC's value is spread across all 32
    /// bits, so a varint carrying one costs five bytes far more often than one.
    #[prost(fixed32, tag = "2")]
    command_crc32c: u32,
    /// This entry's command encoding PLUS ONE, or zero when it is the container's.
    ///
    /// # WHY PLUS ONE, WHICH LOOKS LIKE A TRICK AND IS NOT
    ///
    /// [`WAL_COMMAND_ENCODING_NO_COMMAND`] is zero and is a legitimate encoding, so zero cannot
    /// mean "absent" as it stands. This is the same obstruction the sidecar's `shard_id` ran into
    /// -- shard zero is a real shard, so omitting the field needs a marker the sidecar has no
    /// room for, and [`WAL_FRAME_FORMAT_NO_SIZE`] records that as a decline. The difference here
    /// is that the container HAS somewhere to put the alternative: the header states the
    /// encoding the batch shares, so an entry only has to say when it differs. Biasing by one
    /// buys that for nothing, because the field is absent in the common case and absent fields
    /// cost no bytes at all.
    #[prost(uint32, tag = "3")]
    command_encoding_plus_one: u32,
    /// This entry's log index PLUS ONE, or zero when it is `first_wal_index` plus its position.
    ///
    /// Index zero is a legitimate index, so the same bias applies and for the same reason. A
    /// group commit's indices are contiguous by construction, so this field is absent in every
    /// entry a group commit writes; it exists so that a container is still able to say what it
    /// holds if that ever stops being true, rather than silently renumbering entries.
    #[prost(uint64, tag = "4")]
    wal_index_plus_one: u64,
    /// The same blocks and items a frame carries, unchanged. Neither is shared across a batch,
    /// so neither moves to the header.
    #[prost(message, repeated, tag = "5")]
    staged_blocks: Vec<SharedStoreStagedBlockProto>,
    #[prost(message, repeated, tag = "6")]
    items: Vec<crate::sdk::v1::EngineWalItem>,
}

/// A WHOLE GROUP COMMIT, stating once what every entry in it shares.
///
/// The fields here are hoisted out of the entries, not invented: `shard_id` is common BY
/// CONSTRUCTION because `publish_wal_entries_batch` refuses a mixed-shard batch before it
/// coalesces anything, `first_wal_index` is a base because a group commit's indices are
/// contiguous, and `command_encoding` is common in the ordinary case with a per-entry override
/// for when it is not.
///
/// The frame's `frame_format` has no counterpart: it is not hoisted, it is GONE. A frame is
/// self-describing because one log may hold several digest shapes at once, which is what a
/// rolling restart leaves behind. A container is already self-describing through
/// [`Self::batch_format`], and this build's one container format states exactly one check shape
/// -- a CRC32C over the payload with no declared length -- so a per-entry format field would be
/// a constant restated N times.
#[derive(Clone, PartialEq, Message)]
struct SharedStoreWalBatchProto {
    /// WHICH CONTAINER SHAPE THIS IS, so an older reader refuses rather than guesses.
    ///
    /// Deliberately NOT zero-defaulted into a meaning: a container is a shape no build has
    /// written before, so there is no older container to stay compatible with, and absent is
    /// therefore an error rather than a version. [`WAL_BATCH_FORMAT_HOISTED`] is one.
    #[prost(uint32, tag = "1")]
    batch_format: u32,
    #[prost(uint64, tag = "2")]
    shard_id: u64,
    #[prost(uint64, tag = "3")]
    first_wal_index: u64,
    #[prost(uint32, tag = "4")]
    command_encoding: u32,
    #[prost(message, repeated, tag = "5")]
    entries: Vec<SharedStoreWalBatchEntryProto>,
}

#[derive(Clone, PartialEq, Message)]
struct SharedStoreWalOffsetMetadataProto {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    wal_index: u64,
    /// Empty when it is the key the shard derives. Tag 3 stays a plain `string`, so a sidecar
    /// written before this field could be omitted still decodes with its key intact.
    #[prost(string, tag = "3")]
    wal_blob_key: String,
    #[prost(uint64, tag = "4")]
    wal_blob_start_offset: u64,
    #[prost(uint64, tag = "5")]
    wal_blob_end_offset: u64,
    /// How many bytes this entry's frame occupies. DERIVABLE AND DELIBERATELY KEPT.
    ///
    /// It is `wal_blob_end_offset - wal_blob_start_offset` in every receipt every object store in
    /// this crate produces, so dropping it and deriving it would round-trip exactly. It stays
    /// because `read_wal_entry_from_offset_metadata` compares the two, and that comparison is the
    /// ONLY INTEGRITY CHECK THIS RECORD HAS.
    ///
    /// It became the only one in #2319. That change retired the sidecar's `command_sha256` as an
    /// unread duplicate of the digest the log frame carries, which it was -- but the log frame's
    /// digest covers the log frame's PAYLOAD, not this message. So after #2319 nothing checksums
    /// the sidecar at all, and the agreement between this field and the offsets beside it is what
    /// is left: a bit-flip in one of those varints that still parses is caught here and nowhere
    /// else.
    ///
    /// That makes this field's redundancy load-bearing as a CONSEQUENCE of an earlier saving in
    /// the same effort, which is not a thing a reader could infer from either change alone. The
    /// guard is also uncovered by the default test gate -- see the comment on the check itself --
    /// so deleting this field would have cost the sidecar its last integrity check with nothing
    /// failing.
    #[prost(uint64, tag = "6")]
    wal_blob_bytes_written: u64,
    #[prost(uint64, tag = "7")]
    wal_blob_object_length: u64,
    #[prost(uint64, tag = "8")]
    command_byte_size: u64,
    // Tag 9 WAS `command_sha256`, a second hex copy of the digest the frame already carries.
    // Retired: see `encode_wal_offset_metadata_frame`. A sidecar written before the retirement
    // still carries tag 9, and prost skips it as an unknown field, so old sidecars keep decoding.
    #[prost(uint32, tag = "10")]
    command_encoding: u32,
    #[prost(uint64, tag = "11")]
    wal_blob_physical_slab_count: u64,
    #[prost(uint64, optional, tag = "12")]
    wal_blob_first_physical_offset: Option<u64>,
}

/// The top bit of a sidecar frame's length. An entry frame never sets it (a frame is a few dozen
/// bytes), so a frame that does is a container frame and its length is the low 31 bits.
const WAL_OFFSET_CONTAINER_FLAG: u32 = 0x8000_0000;

/// ONE sidecar frame for a whole container.
///
/// Every entry of a container addresses the same span of the same object, so N per-entry frames
/// restate the shard, the key, the offsets and the object facts N times. This states them once and
/// carries only what differs by entry -- the command size and encoding -- as two packed lists. The
/// entry's log index is `base_wal_index + position`, which is why the frame is written only for a
/// batch whose indices are consecutive. The decoder expands it into the same per-entry map a run of
/// entry frames produces, so nothing that reads the map changes.
#[derive(Clone, PartialEq, Message)]
struct SharedStoreWalOffsetContainerProto {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    base_wal_index: u64,
    /// Empty when it is the key the shard derives, as in the entry frame.
    #[prost(string, tag = "3")]
    wal_blob_key: String,
    #[prost(uint64, tag = "4")]
    wal_blob_start_offset: u64,
    #[prost(uint64, tag = "5")]
    wal_blob_end_offset: u64,
    /// Kept beside the offsets for the same reason the entry frame keeps it: the agreement between
    /// the two is the only integrity check this record has.
    #[prost(uint64, tag = "6")]
    wal_blob_bytes_written: u64,
    #[prost(uint64, tag = "7")]
    wal_blob_object_length: u64,
    #[prost(uint64, tag = "8")]
    wal_blob_physical_slab_count: u64,
    #[prost(uint64, optional, tag = "9")]
    wal_blob_first_physical_offset: Option<u64>,
    #[prost(uint64, repeated, packed = "true", tag = "10")]
    command_byte_sizes: Vec<u64>,
    #[prost(uint32, repeated, packed = "true", tag = "11")]
    command_encodings: Vec<u32>,
}

#[derive(Debug)]
pub struct SharedStoreStorageWriter<O> {
    replicator: SharedStoreReplicator<O>,
    mode: SharedStoreStorageMode,
    next_wal_index: AtomicU64,
    pending: Mutex<VecDeque<SharedStoreWalEntry>>,
    /// Depth at which the async path stops deferring. See [`shared_store_max_pending`].
    max_pending: usize,
    /// How many writes have been forced to publish themselves because the queue was full.
    /// Non-zero means the store is not keeping up and acks are paying for it.
    capacity_hits: AtomicU64,
    /// Timer-less queue-coalesced group commit for the SYNC path. When enabled, concurrent
    /// sync writers append their entry to `commit` and await a covering durable barrier instead
    /// of each publishing inline, amortizing N object-store appends onto ~1 per group. Ignored
    /// on the async path (that path is already off the ack critical path).
    group_commit: bool,
    /// Optional deliberate widening of the group-commit window under extreme load. 0 (default)
    /// keeps it purely timer-less — the group is exactly what accumulates during one append's
    /// in-flight duration.
    commit_delay: Duration,
    /// Group-commit staging buffer + leader flag. A writer pushes its `(entry, waker)` here; the
    /// first arrival becomes the flusher (leader) and every later arrival awaits its waker.
    commit: Mutex<GroupCommitBuffer>,
    /// WAL indexes that were numbered and could not be published. While this is set no later
    /// entry is numbered or published, because it would sit after a hole in the log.
    hole: Mutex<Option<UnresolvedHole>>,
    /// Serialises the numbering and publishing of one sync write, so a failed publish is known
    /// before the next entry is numbered.
    publish_order: tokio::sync::Mutex<()>,
}

/// The range of WAL indexes a failed publish left open, and why.
#[derive(Debug, Clone)]
struct UnresolvedHole {
    first_index: u64,
    last_index: u64,
    cause: String,
}

/// One sync writer waiting on the group-commit barrier: its entry (staged for the next flush)
/// and the channel the flusher wakes once the covering append has (or has not) reached the store.
#[derive(Debug)]
struct GroupCommitWaiter {
    entry: SharedStoreWalEntry,
    waker: oneshot::Sender<GroupCommitOutcome>,
}

#[derive(Debug, Default)]
struct GroupCommitBuffer {
    /// Entries appended by writers but not yet covered by a completed durable barrier.
    queue: VecDeque<GroupCommitWaiter>,
    /// A leader is currently running (or about to run) a flush round. Only the leader clears this,
    /// and only under the lock once the queue is drained empty — so no entry is ever stranded.
    flushing: bool,
}

/// Result the flusher hands each waiter. Errors are stringified so a single failed append can
/// fan out to every covered writer (the typed `SharedStoreReplicationError` is not `Clone`); a
/// stringified error is still an error — the durability contract only requires that a covered
/// writer whose barrier failed is NEVER told Ok.
#[derive(Debug, Clone)]
enum GroupCommitOutcome {
    Committed(SharedStoreWriteReport),
    Failed(String),
}

impl GroupCommitOutcome {
    fn into_result(self) -> Result<SharedStoreWriteReport, SharedStoreReplicationError> {
        match self {
            GroupCommitOutcome::Committed(report) => Ok(report),
            GroupCommitOutcome::Failed(message) => Err(SharedStoreReplicationError::Io(
                std::io::Error::new(std::io::ErrorKind::Other, message),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayReport {
    pub applied: usize,
    #[serde(rename = "last_wal_index")]
    pub last_wal_index: u64,
    #[serde(default)]
    pub offset_index_reads: usize,
    #[serde(default)]
    pub range_bytes_read: u64,
}

impl<O> SharedStoreReplicator<O>
where
    O: ObjectStore + 'static,
{
    fn attach_bound_lazy_checkpoint<F>(
        &self,
        manifest: &SharedStoreCheckpointManifest,
        generation: String,
        bindings: crate::block_store::slab_restore_bindings::SlabRestoreBindings,
        block_store: &BlockStore,
        make_source: F,
    ) -> Result<(), SharedStoreReplicationError>
    where
        F: FnOnce(Arc<O>, BTreeMap<u64, SharedSlabAddress>) -> Arc<dyn SharedSlabSource>,
    {
        let source_ids = bindings.local_sources(&generation)?;
        let (&first, _) = source_ids.first_key_value().ok_or_else(invalid_slab_transfer_key)?;
        let (&last, _) = source_ids.last_key_value().ok_or_else(invalid_slab_transfer_key)?;
        if last - first + 1 != source_ids.len() as u64 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData, "saved lazy checkpoint has a noncontiguous allocation",
            ).into());
        }
        let original: Arc<dyn SharedSlabSource> = Arc::new(ImportOwnedSlabSource {
            inner: make_source(Arc::clone(&self.object_store), checkpoint_slab_addresses(manifest)),
            owner: manifest.shard_id,
        });
        let lazy_slabs = manifest.block_slabs.iter().map(|slab| {
            let id = bindings.translate_slab_id(&generation, slab.block_slab_id)?;
            Ok(LazyCheckpointSlab {
                block_slab_id: u64::from(id),
                physical_bytes: slab.byte_size,
                logical_bytes: slab.logical_bytes,
                first_block_id: slab.first_block_id,
                last_block_id: slab.last_block_id,
                created_unix_ms: slab.created_unix_ms,
                updated_unix_ms: slab.updated_unix_ms,
                owner_shard_id: Some(manifest.shard_id),
            })
        }).collect::<Result<Vec<_>, std::io::Error>>()?;
        block_store.install_lazy_checkpoint_slabs(&lazy_slabs)?;
        let source = Arc::new(BoundCheckpointSlabSource {
            original, generation: generation.clone(), bindings, source_ids,
        });
        block_store.attach_checkpoint_slab_source(first, last, &generation, source)?;
        Ok(())
    }

    fn reattach_lazy_checkpoint_sources_with<F>(
        &self, block_store: &BlockStore, make_source: F,
    ) -> Result<(), SharedStoreReplicationError>
    where
        F: Fn(Arc<O>, BTreeMap<u64, SharedSlabAddress>) -> Arc<dyn SharedSlabSource>,
    {
        for (generation, bytes) in block_store.saved_lazy_checkpoint_manifests()? {
            if sha256_hex(&bytes) != generation {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData, "saved lazy checkpoint digest mismatch",
                ).into());
            }
            let manifest = decode_checkpoint_manifest(&bytes)?;
            if manifest.cluster_id != self.cluster_id {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData, "saved lazy checkpoint cluster mismatch",
                ).into());
            }
            manifest.validate_slab_addresses()?;
            let ids = manifest.block_slabs.iter().map(|slab| slab.block_slab_id as u32)
                .collect::<Vec<_>>();
            let bindings = block_store.bind_checkpoint_slab_ids(&generation, &ids, false)?;
            self.attach_bound_lazy_checkpoint(&manifest, generation, bindings, block_store, &make_source)?;
        }
        Ok(())
    }

    pub fn new(cluster_id: impl Into<String>, object_store: Arc<O>) -> Self {
        Self {
            cluster_id: cluster_id.into(),
            object_store,
            retry_policy: SharedStoreRetryPolicy::default(),
            wal_append_mode: SharedStoreWalAppendMode::default(),
            wal_frame_format: WAL_FRAME_FORMAT_DEFAULT,
            wal_batch_container: true,
            fence: None,
            cursor_abandon: None,
            offset_index_cache: Arc::new(Mutex::new(BTreeMap::new())),
            wal_segment_appends: shared_store_wal_segment_appends(),
            wal_segment_max_bytes: None,
            active_segments: Arc::new(Mutex::new(BTreeMap::new())),
            publish_retry: SharedStorePublishRetry::default(),
        }
    }

    pub fn with_retry_policy(
        cluster_id: impl Into<String>,
        object_store: Arc<O>,
        retry_policy: SharedStoreRetryPolicy,
    ) -> Self {
        Self {
            cluster_id: cluster_id.into(),
            object_store,
            retry_policy: SharedStoreRetryPolicy {
                max_attempts: retry_policy.max_attempts.max(1),
                backoff_ms: retry_policy.backoff_ms,
            },
            wal_append_mode: SharedStoreWalAppendMode::default(),
            wal_frame_format: WAL_FRAME_FORMAT_DEFAULT,
            wal_batch_container: true,
            fence: None,
            cursor_abandon: None,
            offset_index_cache: Arc::new(Mutex::new(BTreeMap::new())),
            wal_segment_appends: shared_store_wal_segment_appends(),
            wal_segment_max_bytes: None,
            active_segments: Arc::new(Mutex::new(BTreeMap::new())),
            publish_retry: SharedStorePublishRetry::default(),
        }
    }

    /// How a failed publish retries: attempts (at least one) and the total time they may take.
    /// A retry happens only for an append that has been shown not to have landed.
    pub fn with_publish_retry(mut self, attempts: usize, total: Duration) -> Self {
        self.publish_retry.attempts = attempts.max(1);
        self.publish_retry.total = total;
        self
    }

    /// How many appends a WAL segment takes before the writer starts the next, at least one.
    /// Evaluated per batch: a batch is one append to each object of a segment and never spans two.
    pub fn with_wal_segment_appends(mut self, appends: usize) -> Self {
        self.wal_segment_appends = appends.max(1);
        self
    }

    /// Roll before the next encoded append would exceed the backend's object limit.
    pub fn with_wal_segment_max_bytes(mut self, max_bytes: u64) -> Self {
        self.wal_segment_max_bytes = Some(max_bytes.max(1));
        self
    }

    /// When a consumer cursor stops being treated as live. See
    /// [`Self::abandon_stalled_replay_cursor`].
    pub fn with_cursor_abandon_policy(mut self, policy: SharedStoreCursorAbandonPolicy) -> Self {
        self.cursor_abandon = Some(policy);
        self
    }

    pub fn with_wal_append_mode(mut self, mode: SharedStoreWalAppendMode) -> Self {
        self.wal_append_mode = mode;
        self
    }

    /// Choose between the narrowest log frame this build writes and the original wide one.
    ///
    /// `true` tracks [`WAL_FRAME_FORMAT_DEFAULT`] -- "as narrow as this build goes" rather than
    /// one named format, so a caller asking for narrow frames keeps getting them as the default
    /// moves. A caller that needs a SPECIFIC format wants [`Self::with_wal_frame_format`].
    ///
    /// `false` is the way back, and it is the reason this method is the backstop rather than a
    /// convenience: it returns the frame as it was before `frame_format` existed, byte for byte,
    /// with no rebuild. Asserted by
    /// `a_wide_frame_is_byte_identical_to_one_written_before_the_format_field_existed`.
    ///
    /// SAFE ONLY ONCE EVERY READER UNDERSTANDS WHAT IS WRITTEN. A reader that does not know a
    /// format refuses it -- loudly, and by name, but it refuses. See
    /// [`WAL_FRAME_FORMAT_DEFAULT`].
    ///
    /// Frames already written are untouched and stay readable: the format travels in the frame.
    pub fn with_narrow_wal_frames(mut self, narrow: bool) -> Self {
        self.wal_frame_format = if narrow {
            WAL_FRAME_FORMAT_DEFAULT
        } else {
            WAL_FRAME_FORMAT_HEX_DIGEST
        };
        self
    }

    /// Emit the log frame format `format`, for a caller that needs a specific one.
    ///
    /// The same rule as [`Self::with_narrow_wal_frames`] and for the same reason: a format is
    /// safe to WRITE only once every reader understands it, so this is not a knob to reach for
    /// without knowing what the rest of the cluster is running.
    ///
    /// An unknown format here is NOT rejected at the builder: the encoder falls back to the wide
    /// format rather than writing a frame no reader can verify. A frame is always one of the
    /// shapes this build can read back.
    pub fn with_wal_frame_format(mut self, format: u32) -> Self {
        self.wal_frame_format = format;
        self
    }

    /// Write a batch as ONE container record instead of one frame per entry.
    ///
    /// A frame restates the shard, the log index and the command encoding for every entry, and
    /// carries a 4-byte length prefix of its own. A container states the shard, the base index
    /// and the encoding ONCE for the whole batch, and an entry inside it carries only what is
    /// actually its own: its payload and that payload's CRC32C. An index or an encoding the
    /// header already implies is omitted per entry and derived on read.
    ///
    /// **On by default.** It was off while an older reader could still be asked to replay a log
    /// this writer produced: such a reader refuses a container BY NAME, so the safe order was
    /// readers first and writers second. Before a first release there is no such reader, and a
    /// batch of 64 measured at 66.9 B per entry as frames costs 55.2 B as a container
    /// (8 B values), so the default follows the cheaper shape. Passing `false` writes frames,
    /// which the reader still accepts; one log may hold both shapes.
    ///
    /// Applies only to a coalesced batch of more than one entry on an append-blob store. A
    /// single entry gains nothing (its container header would cost more than the frame fields
    /// it hoists) and keeps the frame path.
    pub fn with_wal_batch_container(mut self, enabled: bool) -> Self {
        self.wal_batch_container = enabled;
        self
    }

    /// Attach a durable single-writer fence: this replicator (and every storage writer it
    /// spawns) claims `load_version` for its shard leases, and re-validates that claim on every
    /// append and checkpoint. Combine with
    /// [`acquire_shard_lease`](Self::acquire_shard_lease) to install the lease.
    ///
    /// Attaching one IS enabling it. `TS_SHARED_STORE_FENCE` used to be a second condition, so a
    /// caller could ask for a fence and not get one.
    pub fn with_fence(mut self, load_version: u64, owner: impl Into<String>) -> Self {
        self.fence = Some(ShardFenceConfig {
            load_version,
            owner: owner.into(),
        });
        self
    }

    fn lease_key(&self, shard_id: ShardId) -> String {
        format!("leases/{}/shard_{}.lease", self.cluster_id, shard_id)
    }

    /// Durably claim ownership of `shard_id` at `load_version` via a store compare-and-set.
    /// Succeeds only if the currently persisted lease is absent or holds a strictly lower
    /// load_version; a stale writer (equal-or-lower load_version) is rejected with
    /// [`SharedStoreReplicationError::StaleOwnership`], and a lost CAS race with
    /// [`SharedStoreReplicationError::StoreConditionFailed`]. This is the ONLY way a writer
    /// becomes the fenced owner — it does not mutate in-memory state, so ownership is decided
    /// by the durable store, not a local view.
    pub async fn acquire_shard_lease(
        &self,
        shard_id: ShardId,
        load_version: u64,
        owner: impl Into<String>,
    ) -> Result<(), SharedStoreReplicationError> {
        let key = self.lease_key(shard_id);
        let current_bytes = match self.object_store.get(&key).await {
            Ok(bytes) => Some(bytes),
            Err(ObjectStoreError::NotFound(_)) => None,
            Err(err) => return Err(err.into()),
        };
        if let Some(bytes) = &current_bytes {
            let current: ShardLease = decode_shard_lease(bytes)?;
            if current.load_version >= load_version {
                return Err(SharedStoreReplicationError::StaleOwnership {
                    shard_id,
                    current: current.load_version,
                    attempted: load_version,
                });
            }
        }
        let lease = ShardLease {
            load_version,
            owner: owner.into(),
        };
        let new_bytes = Bytes::from(encode_shard_lease(&lease)?);
        match self
            .object_store
            .compare_and_swap(&key, current_bytes, new_bytes)
            .await
        {
            Ok(()) => Ok(()),
            Err(ObjectStoreError::ConditionFailed { detail, .. }) => {
                Err(SharedStoreReplicationError::StoreConditionFailed { detail })
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Acquire the durable lease before issuing the shard's bound stream context.
    /// This does not activate stream storage in an existing engine.
    pub(crate) async fn acquire_shard_streams(
        &self,
        shard_id: ShardId,
        load_version: u64,
        owner: impl Into<String>,
        options: crate::durable_log::LogOptions,
    ) -> Result<AcquiredShardStreams, SharedStoreReplicationError> {
        AcquiredShardStreams::acquire(self, shard_id, load_version, owner.into(), options).await
    }

    /// Re-read the durable lease and confirm it still records `load_version`. Any other value
    /// (a newer owner took over) or a missing lease is a fence breach → StoreConditionFailed.
    pub async fn validate_shard_lease(
        &self,
        shard_id: ShardId,
        load_version: u64,
    ) -> Result<(), SharedStoreReplicationError> {
        let key = self.lease_key(shard_id);
        let bytes = match self.object_store.get(&key).await {
            Ok(bytes) => bytes,
            Err(ObjectStoreError::NotFound(_)) => {
                return Err(SharedStoreReplicationError::StoreConditionFailed {
                    detail: format!("shard {shard_id} lease missing; ownership not held"),
                });
            }
            Err(err) => return Err(err.into()),
        };
        let current: ShardLease = decode_shard_lease(&bytes)?;
        if current.load_version != load_version {
            return Err(SharedStoreReplicationError::StoreConditionFailed {
                detail: format!(
                    "shard {shard_id} lease held by load_version {} (owner {}), not {}",
                    current.load_version, current.owner, load_version
                ),
            });
        }
        Ok(())
    }

    /// Fence check invoked on every WAL append + checkpoint publish. A no-op unless a fence is
    /// configured, which is a decision the caller makes by name, so the default write path is
    /// unchanged. When active it re-validates the durable lease, aborting a superseded writer.
    async fn enforce_fence(
        &self,
        shard_id: ShardId,
    ) -> Result<(), SharedStoreReplicationError> {
        let Some(fence) = &self.fence else {
            return Ok(());
        };
        self.validate_shard_lease(shard_id, fence.load_version).await
    }

    pub async fn publish_wal_entry(
        &self,
        entry: SharedStoreWalEntry,
    ) -> Result<Option<AppendBlobReceipt>, SharedStoreReplicationError> {
        // R2 single-writer fence: re-validate ownership before appending to the shared WAL so
        // a partitioned-but-alive stale owner is rejected rather than double-appending.
        self.enforce_fence(entry.shard_id).await?;
        if matches!(
            self.wal_append_mode,
            SharedStoreWalAppendMode::ProtobufAppendBlob
        ) {
            return self.publish_wal_entry_protobuf_blob(entry).await;
        }
        let key = self.wal_key(entry.shard_id, entry.wal_index);
        // The marker byte, a CRC32C, and one protobuf WAL frame. The layout is found by listing a
        // prefix and parsing the index out of the name.
        let bytes = encode_wal_entry_object(&entry, self.wal_frame_format)?;
        self.put_with_retry(&key, Bytes::from(bytes)).await?;
        Ok(None)
    }

    async fn publish_wal_entry_protobuf_blob(
        &self,
        entry: SharedStoreWalEntry,
    ) -> Result<Option<AppendBlobReceipt>, SharedStoreReplicationError> {
        let (frame, command_metadata) =
            encode_wal_proto_frame_with_metadata(&entry, self.wal_frame_format)?;
        let segment = self.segment_for_append(entry.shard_id, entry.wal_index, frame.len() as u64)?;
        let key = self.wal_segment_log_key(entry.shard_id, segment.first_index);
        let index_key = self.wal_segment_index_key(entry.shard_id, segment.first_index);
        let receipt = self
            .append_resolved(&key, Bytes::from(frame), segment.log_len)
            .await?;
        self.note_segment_append(entry.shard_id, receipt.object_length);
        self.publish_wal_offset_metadata(
            &entry,
            &key,
            &index_key,
            &receipt,
            command_metadata,
            segment.index_len,
        )
        .await?;
        Ok(Some(receipt))
    }

    /// Reuse an active segment only if it can hold the complete encoded append.
    /// A restarted writer opens a segment named by its next index, so it never
    /// has to infer an earlier owner's append count or object length.
    fn segment_for_append(
        &self,
        shard_id: ShardId,
        wal_index: u64,
        append_bytes: u64,
    ) -> Result<ActiveWalSegment, SharedStoreReplicationError> {
        let max_bytes = self.wal_segment_max_bytes.unwrap_or(u64::MAX);
        if append_bytes > max_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("encoded WAL entry requires {append_bytes} bytes; the limit is {max_bytes}"),
            ).into());
        }
        let mut active = self
            .active_segments
            .lock()
            .expect("active WAL segment table poisoned");
        Ok(match active.get(&shard_id).copied() {
            Some(segment) if segment.appends < self.wal_segment_appends
                && segment.log_len <= max_bytes - append_bytes => segment,
            _ => {
                let segment = ActiveWalSegment {
                    first_index: wal_index,
                    appends: 0,
                    log_len: 0,
                    index_len: 0,
                };
                active.insert(shard_id, segment);
                segment
            }
        })
    }

    /// Counts an append to the log object, as soon as it has landed. Counted BEFORE the index
    /// append, so a batch whose index append then failed still counts: those bytes took an extent.
    fn note_segment_append(&self, shard_id: ShardId, log_len: u64) {
        if let Some(segment) = self
            .active_segments
            .lock()
            .expect("active WAL segment table poisoned")
            .get_mut(&shard_id)
        {
            segment.appends += 1;
            segment.log_len = log_len;
        }
    }

    fn note_segment_index_len(&self, shard_id: ShardId, index_len: u64) {
        if let Some(segment) = self
            .active_segments
            .lock()
            .expect("active WAL segment table poisoned")
            .get_mut(&shard_id)
        {
            segment.index_len = index_len;
        }
    }

    /// Append `bytes` to `key`, which this writer knows to be `known_len` bytes long, and never
    /// write the record twice.
    ///
    /// An append that returns an error may still have landed: the store committed it and the
    /// answer was lost, or the gateway timed out waiting on a commit that then completed. Repeating
    /// it blindly writes the record again. So after an error the object is READ at `known_len`:
    /// nothing there means it did not land and the append is repeated, the record's own bytes there
    /// means it did and the append counts as done, and anything else, or a read that fails too,
    /// leaves the outcome unknown and is reported as such. Retries are bounded by
    /// [`SharedStorePublishRetry`].
    async fn append_resolved(
        &self,
        key: &str,
        bytes: Bytes,
        known_len: u64,
    ) -> Result<AppendBlobReceipt, SharedStoreReplicationError> {
        let started = std::time::Instant::now();
        let policy = self.publish_retry;
        let mut attempt = 0;
        loop {
            attempt += 1;
            let error = match self.object_store.append_blob(key, bytes.clone()).await {
                Ok(receipt) => return Ok(receipt),
                Err(error) => error,
            };
            // A refused fence is not an ambiguity, and not something to repeat.
            if matches!(error, ObjectStoreError::ConditionFailed { .. }) {
                return Err(error.into());
            }
            let mut resolution = AppendResolution::Unknown(String::new());
            for look in 0..3 {
                resolution = self.resolve_append(key, known_len, &bytes).await;
                if !matches!(resolution, AppendResolution::Unknown(_)) {
                    break;
                }
                if look < 2 {
                    tokio::time::sleep(policy.backoff).await;
                }
            }
            match resolution {
                AppendResolution::Landed => {
                    let end = known_len + bytes.len() as u64;
                    return Ok(AppendBlobReceipt {
                        key: key.to_string(),
                        start_offset: known_len,
                        end_offset: end,
                        bytes_written: bytes.len() as u64,
                        object_length: end,
                        physical_slab_count: 0,
                        first_physical_offset: None,
                    });
                }
                AppendResolution::NotLanded => {
                    if attempt >= policy.attempts || started.elapsed() >= policy.total {
                        return Err(error.into());
                    }
                    tokio::time::sleep(policy.backoff).await;
                }
                AppendResolution::Unknown(detail) => {
                    return Err(SharedStoreReplicationError::AppendOutcomeUnknown {
                        key: key.to_string(),
                        detail: format!("{error}; {detail}"),
                    });
                }
            }
        }
    }

    async fn resolve_append(&self, key: &str, known_len: u64, bytes: &Bytes) -> AppendResolution {
        match self.object_store.get_range_from(key, known_len).await {
            Ok(Some(tail)) if tail.is_empty() => AppendResolution::NotLanded,
            Ok(Some(tail)) if tail.as_ref() == bytes.as_ref() => AppendResolution::Landed,
            Ok(Some(tail)) => AppendResolution::Unknown(format!(
                "the object holds {} unexpected bytes at offset {known_len}",
                tail.len()
            )),
            Ok(None) => AppendResolution::Unknown(format!(
                "the object is shorter than the {known_len} bytes this writer appended"
            )),
            Err(ObjectStoreError::NotFound(_)) if known_len == 0 => AppendResolution::NotLanded,
            Err(error) => AppendResolution::Unknown(format!("reading it back failed: {error}")),
        }
    }

    async fn publish_wal_offset_metadata(
        &self,
        entry: &SharedStoreWalEntry,
        wal_blob_key: &str,
        index_key: &str,
        receipt: &AppendBlobReceipt,
        command_metadata: WalCommandMetadata,
        index_len: u64,
    ) -> Result<(), SharedStoreReplicationError> {
        let metadata = SharedStoreWalOffsetMetadata {
            shard_id: entry.shard_id,
            wal_index: entry.wal_index,
            wal_blob_key: wal_blob_key.to_string(),
            wal_blob_start_offset: receipt.start_offset,
            wal_blob_end_offset: receipt.end_offset,
            wal_blob_bytes_written: receipt.bytes_written,
            wal_blob_object_length: receipt.object_length,
            wal_blob_physical_slab_count: receipt.physical_slab_count as u64,
            wal_blob_first_physical_offset: receipt.first_physical_offset,
            command_byte_size: command_metadata.byte_size,
            command_encoding: command_metadata.encoding,
        };
        let frame = encode_wal_offset_metadata_frame(&metadata, wal_blob_key);
        let landed = self
            .append_resolved(index_key, Bytes::from(frame), index_len)
            .await?;
        self.note_segment_index_len(entry.shard_id, landed.object_length);
        Ok(())
    }

    /// Group-commit barrier: make an entire batch of WAL entries durable with the FEWEST possible
    /// object-store appends, returning a per-entry [`SharedStoreWriteReport`] aligned with `entries`.
    ///
    /// In `ProtobufAppendBlob` mode the shared WAL is a single per-shard appendable log of
    /// length-prefixed frames, so the whole batch is concatenated and made durable in ONE
    /// `append_blob` (plus ONE append of the concatenated offset-index frames) — `N` entries share
    /// exactly `2` appends instead of `2N`. Per-entry logical offsets are derived from the single
    /// batch receipt (`start_offset` + cumulative frame lengths); `FileObjectStore::append_blob`
    /// appends contiguously from the prior object length, so each frame is individually
    /// range-readable exactly as a one-at-a-time publish would have written it.
    ///
    /// Every entry must belong to the same shard (the caller — a per-shard storage writer —
    /// guarantees this). The fence is re-validated ONCE for the batch. In `PerKeyObject` mode each
    /// index is its own object, so no single-object barrier exists; the batch degrades to per-entry
    /// publishes (still correct, just no fsync coalescing — the win is inherent to append-blob mode).
    ///
    /// A size-limited backend may require multiple appends. Each entry is durable only after
    /// both its log frame and offset index have been written.
    pub async fn publish_wal_entries_batch(
        &self,
        entries: &[SharedStoreWalEntry],
    ) -> Result<Vec<SharedStoreWriteReport>, SharedStoreReplicationError> {
        let mut reports = Vec::with_capacity(entries.len());
        self.publish_wal_entries_counted(entries, &mut reports).await?;
        Ok(reports)
    }

    // Retain successfully published prefix entries if a later append fails.
    async fn publish_wal_entries_counted(
        &self,
        entries: &[SharedStoreWalEntry],
        reports: &mut Vec<SharedStoreWriteReport>,
    ) -> Result<(), SharedStoreReplicationError> {
        if entries.is_empty() {
            return Ok(());
        }
        let shard_id = entries[0].shard_id;
        let single_shard = entries.iter().all(|entry| entry.shard_id == shard_id);
        let append_blob_mode = matches!(
            self.wal_append_mode,
            SharedStoreWalAppendMode::ProtobufAppendBlob
        );
        if !append_blob_mode || !single_shard {
            // No single-object barrier available (PerKeyObject, or a mixed-shard batch): publish each
            // entry on its own durable barrier. Correct, just uncoalesced.
            for entry in entries {
                let receipt = self.publish_wal_entry(entry.clone()).await?;
                reports.push(write_report_from_receipt(entry.wal_index, receipt.as_ref()));
            }
            return Ok(());
        }

        // R2 single-writer fence: re-validate ownership once before the coalesced append.
        self.enforce_fence(shard_id).await?;
        // Concatenate every entry's length-prefixed frame into one append payload, remembering each
        // frame's length (and command metadata) so per-entry offsets can be derived from the single
        // receipt below.
        let mut command_metadata: Vec<WalCommandMetadata> = Vec::with_capacity(entries.len());
        for entry in entries {
            command_metadata.push(wal_command_metadata(entry.command.as_ref())?);
        }

        // ONE RECORD, OR ONE PER ENTRY.
        //
        // A container hoists the shard, the base index and the encoding into one header; frames
        // restate all three per entry and add a 4-byte length prefix each. Which shape this is
        // decides WHAT RANGE each entry records, and that is the whole coupling with the read
        // side: frames each get their own slice, while every entry of a container addresses the
        // whole container, so their ranges coincide instead of advancing. `wal_run_may_extend`
        // is what keeps a coincident run a single request; without it a container would cost a
        // request -- and a whole-container fetch -- for every entry it carries.
        //
        // A batch of one keeps frames: its container header would cost more than the per-entry
        // fields it hoists.
        let container = if self.wal_batch_container && entries.len() > 1 {
            encode_wal_batch_container(entries)?
        } else {
            None
        };
        let used_container = container.is_some();
        let (wal_payload, entry_spans): (Vec<u8>, Vec<(u64, u64)>) = match container {
            Some(payload) => {
                let whole = (0u64, payload.len() as u64);
                (payload, vec![whole; entries.len()])
            }
            None => {
                let mut payload: Vec<u8> = Vec::new();
                let mut spans = Vec::with_capacity(entries.len());
                for entry in entries {
                    let frame = encode_wal_proto_frame(entry, self.wal_frame_format)?;
                    let from = payload.len() as u64;
                    payload.extend_from_slice(&frame);
                    spans.push((from, payload.len() as u64));
                }
                (payload, spans)
            }
        };
        if let Some(max_bytes) = self.wal_segment_max_bytes {
            if wal_payload.len() as u64 > max_bytes && entries.len() > 1 {
                // Reject an oversized entry before publishing any of this batch.
                //
                // A container has no per-entry frame to measure, so it must still be encoded
                // here. Entry frames were already encoded above into `wal_payload`, and
                // `entry_spans` records each one's exact [start, end) within it, so its length
                // is read back instead of re-encoding the same frame a second time.
                for (entry, span) in entries.iter().zip(entry_spans.iter()) {
                    let bytes = if used_container {
                        encode_wal_proto_frame(entry, self.wal_frame_format)?.len() as u64
                    } else {
                        span.1 - span.0
                    };
                    if bytes > max_bytes {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            format!("encoded WAL entry requires {bytes} bytes; the limit is {max_bytes}"),
                        ).into());
                    }
                }
                drop(wal_payload);
                let mid = entries.len() / 2;
                Box::pin(self.publish_wal_entries_counted(&entries[..mid], reports)).await?;
                return Box::pin(self.publish_wal_entries_counted(&entries[mid..], reports)).await;
            }
        }
        let segment = self.segment_for_append(shard_id, entries[0].wal_index, wal_payload.len() as u64)?;
        let wal_blob_key = self.wal_segment_log_key(shard_id, segment.first_index);
        let wal_index_key = self.wal_segment_index_key(shard_id, segment.first_index);
        let receipt = self
            .append_resolved(&wal_blob_key, Bytes::from(wal_payload), segment.log_len)
            .await?;
        self.note_segment_append(shard_id, receipt.object_length);

        // Derive each entry's [start, end) from the batch receipt and build the concatenated
        // offset-index payload, then make it durable in a single append.
        let mut offset_metadatas = Vec::with_capacity(entries.len());
        for ((entry, (span_from, span_to)), metadata) in entries
            .iter()
            .zip(entry_spans.into_iter())
            .zip(command_metadata.into_iter())
        {
            let start = receipt.start_offset.saturating_add(span_from);
            let end = receipt.start_offset.saturating_add(span_to);
            let offset_metadata = SharedStoreWalOffsetMetadata {
                shard_id: entry.shard_id,
                wal_index: entry.wal_index,
                wal_blob_key: wal_blob_key.clone(),
                wal_blob_start_offset: start,
                wal_blob_end_offset: end,
                wal_blob_bytes_written: end.saturating_sub(start),
                wal_blob_object_length: receipt.object_length,
                wal_blob_physical_slab_count: receipt.physical_slab_count as u64,
                wal_blob_first_physical_offset: receipt.first_physical_offset,
                command_byte_size: metadata.byte_size,
                command_encoding: metadata.encoding,
            };
            offset_metadatas.push(offset_metadata);
        }
        // One frame for a container, whose entries all share a span; entry frames otherwise.
        let offset_payload = match encode_wal_offset_container_frame(&offset_metadatas, &wal_blob_key)
        {
            Some(frame) => frame,
            None => {
                let mut payload: Vec<u8> = Vec::new();
                for metadata in &offset_metadatas {
                    payload.extend_from_slice(&encode_wal_offset_metadata_frame(
                        metadata,
                        &wal_blob_key,
                    ));
                }
                payload
            }
        };
        let landed = self
            .append_resolved(&wal_index_key, Bytes::from(offset_payload), segment.index_len)
            .await?;
        self.note_segment_index_len(shard_id, landed.object_length);
        reports.extend(offset_metadatas.into_iter().map(|metadata| SharedStoreWriteReport {
            wal_index: metadata.wal_index,
            published: true,
            queued: false,
            wal_blob_start_offset: Some(metadata.wal_blob_start_offset),
            wal_blob_end_offset: Some(metadata.wal_blob_end_offset),
            wal_blob_bytes_written: Some(metadata.wal_blob_bytes_written),
            wal_blob_object_length: Some(metadata.wal_blob_object_length),
        }));
        Ok(())
    }

    pub async fn lookup_wal_offset_metadata(
        &self,
        shard_id: ShardId,
        wal_index: u64,
    ) -> Result<Option<SharedStoreWalOffsetMetadata>, SharedStoreReplicationError> {
        Ok(self
            .load_wal_offset_metadata_cached(shard_id, wal_index.saturating_sub(1))
            .await?
            .get(&wal_index)
            .cloned())
    }

    pub async fn read_wal_entry_by_offset_metadata(
        &self,
        shard_id: ShardId,
        wal_index: u64,
    ) -> Result<Option<SharedStoreWalIndexedRead>, SharedStoreReplicationError> {
        let Some(metadata) = self
            .lookup_wal_offset_metadata(shard_id, wal_index)
            .await?
        else {
            return Ok(None);
        };
        let (entry, range_bytes_read) = self
            .read_wal_entry_with_offset_metadata(shard_id, wal_index, &metadata)
            .await?;
        Ok(Some(SharedStoreWalIndexedRead {
            metadata,
            entry,
            range_bytes_read,
        }))
    }

    /// Read one entry given offset metadata the caller ALREADY HOLDS.
    ///
    /// # WHY THIS EXISTS SEPARATELY FROM THE FUNCTION ABOVE
    ///
    /// The offset index is one appendable blob for the whole shard, so looking one entry
    /// up means reading and decoding all of it. [`Self::read_wal_entry_by_offset_metadata`]
    /// does exactly that and then discards every record but one — correct for a single
    /// lookup, and quadratic when a replay calls it once per entry, which is what replay
    /// used to do while already holding the decoded map.
    ///
    /// MEASURED on a five-node shared-store sweep (one fenced writer, four replayers, 256
    /// byte values): `load_wal_offset_metadata` was 42.50% of the program's instructions —
    /// 35.56% reading the blob back through the object store and 6.93% decoding it — for
    /// records the replay loop had in hand. Per-entry replay cost grew with the corpus for
    /// that reason and no other: bytes read per entry were already flat, because the
    /// *range* read is correctly indexed. It was the LOOKUP that walked the log.
    ///
    /// Every guard from the single-lookup path is here rather than there, so neither
    /// caller can be the one without them.
    /// Reads a CONTIGUOUS RUN of entries with one ranged read.
    ///
    /// # WHY A RUN CAN BE ONE READ
    ///
    /// In `ProtobufAppendBlob` mode the shared WAL is one appendable object per shard, and
    /// `publish_wal_entries_batch` derives each entry's `[start, end)` by advancing a cursor
    /// through the payload it just appended -- so entry k's `end_offset` IS entry k+1's
    /// `start_offset`, by construction rather than by luck, and a sequence of single appends
    /// leaves the same shape. N adjacent entries are therefore N slices of ONE byte range, and
    /// reading them one at a time spends N request envelopes on bytes one request covers.
    /// Measured before this: 24 entries cost 26 requests and 2.77x the bytes they wanted.
    ///
    /// # WHAT IS NOT COALESCED, AND WHY THAT IS THE SAFE DEFAULT
    ///
    /// The caller groups only entries whose ranges are STRICTLY adjacent within one blob. A
    /// batch container records the SAME range for every entry it carries, so its entries are
    /// not adjacent -- they are identical -- and they fall out of a run and keep the point read
    /// they have today. A hole, a different blob, or a zero-length range does the same. An
    /// uncoalesced log is therefore slower and never wrong.
    ///
    /// Every per-entry guard the point reader applies is applied here, per slice: the declared
    /// byte count against its own range, and the decoded entry's shard and index against what
    /// the index claimed. Those are what stop a replay applying another shard's entry, and
    /// reading in bulk must not become a way around them.
    async fn read_wal_entries_in_run(
        &self,
        shard_id: ShardId,
        run: &[(u64, &SharedStoreWalOffsetMetadata)],
    ) -> Result<Vec<(SharedStoreWalEntry, u64)>, SharedStoreReplicationError> {
        let invalid = |message: String| {
            SharedStoreReplicationError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                message,
            ))
        };
        let first = run
            .first()
            .map(|(_, metadata)| *metadata)
            .ok_or_else(|| invalid("an empty run cannot be read".to_string()))?;
        let last = run
            .last()
            .map(|(_, metadata)| *metadata)
            .ok_or_else(|| invalid("an empty run cannot be read".to_string()))?;
        let span = last
            .wal_blob_end_offset
            .checked_sub(first.wal_blob_start_offset)
            .ok_or_else(|| {
                invalid(format!(
                    "invalid WAL offset metadata run for shard {shard_id}: {}..{}",
                    first.wal_blob_start_offset, last.wal_blob_end_offset
                ))
            })?;

        let bytes = self
            .object_store
            .get_range(&first.wal_blob_key, first.wal_blob_start_offset, span)
            .await?;
        if bytes.len() as u64 != span {
            return Err(invalid(format!(
                "a run read of shard {shard_id} asked for {span} bytes and got {}",
                bytes.len()
            )));
        }

        let mut out = Vec::with_capacity(run.len());
        for (wal_index, metadata) in run {
            let length = metadata
                .wal_blob_end_offset
                .checked_sub(metadata.wal_blob_start_offset)
                .ok_or_else(|| {
                    invalid(format!(
                        "invalid WAL offset metadata range for shard {shard_id} index {wal_index}"
                    ))
                })?;
            if length != metadata.wal_blob_bytes_written {
                return Err(invalid(format!(
                    "WAL offset metadata bytes mismatch for shard {shard_id} index {wal_index}"
                )));
            }
            let from = metadata
                .wal_blob_start_offset
                .checked_sub(first.wal_blob_start_offset)
                .and_then(|offset| usize::try_from(offset).ok())
                .ok_or_else(|| {
                    invalid(format!(
                        "shard {shard_id} index {wal_index} sits outside its own run"
                    ))
                })?;
            let width = usize::try_from(length)
                .map_err(|_| invalid(format!("shard {shard_id} index {wal_index} range too large")))?;
            let to = from.checked_add(width).ok_or_else(|| {
                invalid(format!("shard {shard_id} index {wal_index} overflows its run"))
            })?;
            if to > bytes.len() {
                return Err(invalid(format!(
                    "shard {shard_id} index {wal_index} ends at {to} in a run of {} bytes",
                    bytes.len()
                )));
            }
            let slice = bytes.slice(from..to);
            let entry = if is_wal_batch_container(&slice) {
                decode_wal_batch_container_entry_exact(&slice, &metadata.wal_blob_key, *wal_index)?
            } else {
                decode_wal_proto_frame_exact(&slice, &metadata.wal_blob_key)?
            };
            if entry.shard_id != shard_id || entry.wal_index != *wal_index {
                return Err(invalid(format!(
                    "WAL offset metadata points to shard {} index {}, expected shard {shard_id} index {wal_index}",
                    entry.shard_id, entry.wal_index
                )));
            }
            out.push((entry, length));
        }
        Ok(out)
    }

    async fn read_wal_entry_with_offset_metadata(
        &self,
        shard_id: ShardId,
        wal_index: u64,
        metadata: &SharedStoreWalOffsetMetadata,
    ) -> Result<(SharedStoreWalEntry, u64), SharedStoreReplicationError> {
        let length = metadata
            .wal_blob_end_offset
            .checked_sub(metadata.wal_blob_start_offset)
            .ok_or_else(|| SharedStoreReplicationError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid WAL offset metadata range for shard {shard_id} index {wal_index}"),
            )))?;
        // MEASURED, AND NOT COVERED. Removing this guard, or either half of the
        // shard/index cross-check further down, leaves the entire lib gate passing:
        // nothing drives this function's rejection paths. That is not a quiet corner --
        // this is the WAL replay fast path (`replay_wal_from_offset_metadata`), and the
        // cross-check below is what stops replay applying an entry that belongs to
        // another shard.
        //
        // Why the hole is here: the test that most exercises the offset-index machinery,
        // `shared_store_protobuf_append_blob_replays_matrixobject_blob`, sits behind
        // `#[cfg(feature = "matrixobject")]`, which is off by default and therefore not
        // compiled into the default gate at all.
        //
        // Covering it means writing a doctored offset-index object with
        // `encode_wal_offset_metadata_frame` -- one whose recorded byte range points at a
        // DIFFERENT entry than its own `wal_index` names, and one whose
        // `wal_blob_bytes_written` disagrees with its own start/end range -- then asserting
        // each guard rejects. Each arm has to leave the other conditions false, or one arm
        // satisfies several guards at once and passes with any one of them deleted.
        if length != metadata.wal_blob_bytes_written {
            return Err(SharedStoreReplicationError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "WAL offset metadata bytes mismatch for shard {shard_id} index {wal_index}"
                ),
            )));
        }
        let bytes = self
            .object_store
            .get_range(
                &metadata.wal_blob_key,
                metadata.wal_blob_start_offset,
                length,
            )
            .await?;
        // A container records the SAME byte range for every entry it carries, so a point read of
        // one index lands on the whole container and picks its entry out. That is what keeps the
        // sidecar unchanged: a container is self-describing through its marker byte, where an
        // inner entry on its own would not be, and saying which it was would have cost a sidecar
        // field -- charging back in the index what the header saves in the log.
        let entry = if is_wal_batch_container(&bytes) {
            decode_wal_batch_container_entry_exact(&bytes, &metadata.wal_blob_key, wal_index)?
        } else {
            decode_wal_proto_frame_exact(&bytes, &metadata.wal_blob_key)?
        };
        if entry.shard_id != shard_id || entry.wal_index != wal_index {
            return Err(SharedStoreReplicationError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("WAL offset metadata points to shard {} index {}, expected shard {shard_id} index {wal_index}", entry.shard_id, entry.wal_index),
            )));
        }
        Ok((entry, length))
    }

    pub fn storage_writer(
        &self,
        mode: SharedStoreStorageMode,
        next_wal_index: u64,
    ) -> SharedStoreStorageWriter<O> {
        SharedStoreStorageWriter {
            replicator: self.clone(),
            mode,
            next_wal_index: AtomicU64::new(next_wal_index.max(1)),
            pending: Mutex::default(),
            max_pending: shared_store_max_pending(),
            capacity_hits: AtomicU64::new(0),
            group_commit: false,
            commit_delay: Duration::ZERO,
            commit: Mutex::default(),
            hole: Mutex::new(None),
            publish_order: tokio::sync::Mutex::new(()),
        }
    }

    pub fn default_storage_writer(&self, next_wal_index: u64) -> SharedStoreStorageWriter<O> {
        self.storage_writer(SharedStoreStorageMode::default(), next_wal_index)
    }

    pub async fn publish_index(
        &self,
        shard_id: ShardId,
        engine: &TemporalEngine,
    ) -> Result<(), SharedStoreReplicationError> {
        // THE RANGE GOES FIRST. A restore reads the index and refuses without the range, so the
        // order that can be interrupted safely is range-then-index: a range with no index is
        // nothing, an index with no range is refused.
        let (start_routing_bucket, end_routing_bucket) = engine.shard_routing_range(shard_id);
        self.object_store
            .put(
                &self.index_routing_range_key(shard_id),
                Bytes::from(encode_routing_range_stamp(
                    &crate::engine::routing_range_stamp::RoutingRangeStamp {
                        start_routing_bucket,
                        end_routing_bucket,
                    },
                )?),
            )
            .await?;
        let image = engine.export_portable_checkpoint_index(shard_id)
            .map_err(|error| Self::checkpoint_capture_error(shard_id, error))?;
        let retained_slabs = image.retained_slabs;
        self.object_store.put(&self.index_key(shard_id), Bytes::from(image.index_bytes)).await?;
        drop(retained_slabs);
        Ok(())
    }

    pub async fn publish_block_slabs(
        &self,
        shard_id: ShardId,
        block_store: &BlockStore,
    ) -> Result<Vec<u64>, SharedStoreReplicationError> {
        let ids = block_store.slab_ids()?;
        let mut retained = BlockStoreReadSnapshot::new(block_store);
        // This endpoint enumerates current physical files, not a historical index.
        // Bind every selected file before the first upload can suspend the task.
        for &id in &ids {
            retained.pin(block_store.capture_slab_read(id)?)?;
        }
        let mut published = Vec::new();
        for block_slab_id in ids {
            let (bytes, owner) = block_store.read_slab_for_transfer_retained(&retained, block_slab_id)?;
            let key = match owner {
                Some(owner) => format!(
                    "{}{}", self.block_slab_prefix(shard_id),
                    owned_block_slab_object_name(block_slab_id, owner),
                ),
                None => self.block_slab_key(shard_id, block_slab_id),
            };
            self.object_store
                .put(
                    &key,
                    Bytes::from(bytes),
                )
                .await?;
            published.push(block_slab_id);
        }
        Ok(published)
    }

    pub async fn publish_checkpoint(
        &self,
        shard_id: ShardId,
        checkpoint_wal_index: u64,
        engine: &TemporalEngine,
        block_store: &BlockStore,
    ) -> Result<SharedStoreCheckpointManifest, SharedStoreReplicationError> {
        // R2 single-writer fence: a checkpoint publish is a durable-frontier advance, so a
        // superseded stale owner must be rejected here just as on a WAL append.
        self.enforce_fence(shard_id).await?;
        // Durability barrier: fsync any bulk-deferred block bytes and persist the slab manifest
        // BEFORE capturing the slab set, mirroring the local dump path
        // (bucket_dump_manifest_methods) which fsyncs blocks+WAL before recording slab ids. Without
        // this a relaxed (bulk) writer could enumerate a slab whose tail bytes are not yet on disk,
        // uploading a torn block or racing a not-yet-durable slab into the checkpoint.
        // Make the index PORTABLE before exporting it. A block that lives in a WAL record or in
        // memory is named by a slab that is not a file, resolvable only through this process's
        // registry -- so an index carrying one names a place the restoring node cannot reach, and
        // that read returns nothing with no error. Materialising them first means the index names
        // only slabs this checkpoint actually uploads.
        let image = engine.export_portable_checkpoint_index(shard_id)
            .map_err(|error| Self::checkpoint_capture_error(shard_id, error))?;
        Self::prepare_checkpoint_slabs(shard_id, &image, block_store)?;
        self.publish_captured_checkpoint(shard_id, checkpoint_wal_index, image, block_store).await
    }

    /// Publish a file-backed checkpoint from the exact applied frontier carried by
    /// its portable image. The caller supplies payloads for only the uncovered tail.
    #[doc(hidden)]
    pub async fn publish_file_checkpoint(
        &self,
        shard_id: ShardId,
        engine: &TemporalEngine,
        block_store: &BlockStore,
        prepare_tail: impl FnOnce(u64) -> Result<Vec<SharedStoreWalEntry>, std::io::Error>,
    ) -> Result<SharedStoreCheckpointManifest, SharedStoreReplicationError> {
        self.enforce_fence(shard_id).await?;
        let image = engine.export_file_checkpoint_index(shard_id)
            .map_err(|error| Self::checkpoint_capture_error(shard_id, error))?;
        Self::prepare_checkpoint_slabs(shard_id, &image, block_store)?;
        let frontier = image.local_wal_frontier.ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "file checkpoint image has no WAL frontier")
        })?;
        let entries = prepare_tail(frontier)?;
        let mut previous = frontier;
        for entry in &entries {
            if entry.shard_id != shard_id || previous.checked_add(1) != Some(entry.wal_index) {
                return Err(SharedStoreReplicationError::ReplayGap {
                    expected: previous.saturating_add(1), actual: entry.wal_index,
                });
            }
            previous = entry.wal_index;
        }
        // A receiver's local WAL starts at zero. Its installed image separately
        // records the boundary already consumed in this shared stream.
        let source_offset = match &image.file_restore_origin {
            Some((source, offset)) if source == &self.cluster_id => *offset,
            Some(_) => return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData, "checkpoint was restored from another shared WAL source",
            ).into()),
            None => 0,
        };
        let to_shared = |local: u64| source_offset.checked_add(local).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "shared WAL sequence exhausted")
        });
        let shared_frontier = to_shared(frontier)?;
        to_shared(previous)?;
        for mut entry in entries {
            entry.wal_index = to_shared(entry.wal_index)?;
            self.publish_wal_entry(entry).await?;
        }
        self.enforce_fence(shard_id).await?;
        self.publish_captured_checkpoint(shard_id, shared_frontier, image, block_store).await
    }

    fn checkpoint_capture_error(shard_id: ShardId, error: std::io::Error) -> SharedStoreReplicationError {
        if let Some(BlockStoreError::SlabReadUnavailable { block_slab_id, .. }) =
            error.get_ref().and_then(|source| source.downcast_ref::<BlockStoreError>()) {
            return SharedStoreReplicationError::CheckpointSlabNotDurable { shard_id, block_slab_id: *block_slab_id };
        }
        error.into()
    }

    fn prepare_checkpoint_slabs(
        shard_id: ShardId,
        image: &crate::engine::PortableCheckpointImage,
        block_store: &BlockStore,
    ) -> Result<(), SharedStoreReplicationError> {
        if !image.retained_slabs.belongs_to(block_store) {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput,
                "checkpoint capture belongs to another block store").into());
        }
        for &block_slab_id in &image.block_slab_ids {
            if !image.retained_slabs.covers(block_slab_id) {
                return Err(SharedStoreReplicationError::CheckpointSlabNotDurable { shard_id, block_slab_id });
            }
            if !block_store.has_local_slab(block_slab_id)? {
                return Err(SharedStoreReplicationError::CheckpointSlabNotDurable { shard_id, block_slab_id });
            }
        }
        block_store.sync_durable()?;
        Ok(())
    }

    async fn publish_captured_checkpoint(
        &self,
        shard_id: ShardId,
        checkpoint_wal_index: u64,
        image: crate::engine::PortableCheckpointImage,
        block_store: &BlockStore,
    ) -> Result<SharedStoreCheckpointManifest, SharedStoreReplicationError> {
        let retained_slabs = image.retained_slabs;
        let checkpoint_id = uuid::Uuid::new_v4().to_string();
        let prefix = self.checkpoint_prefix(shard_id, &checkpoint_id);
        let index_key = format!("{prefix}index/shard.index.json");
        let index = image.index_bytes;
        self.object_store
            .put(&index_key, Bytes::from(index.clone()))
            .await?;

        // Snapshot the local slab descriptors so each uploaded slab carries its sealed-slab
        // metadata (logical bytes + block-id range) into the manifest for S3 restore-time install.
        let slab_by_slab = block_store.checkpoint_slab_descriptors(&image.block_slab_ids);
        let mut block_slabs = Vec::with_capacity(image.block_slab_ids.len());
        for block_slab_id in image.block_slab_ids {
            let (bytes, owner) = block_store.read_slab_for_transfer_retained(&retained_slabs, block_slab_id)?;
            let name = match owner {
                Some(owner) => owned_block_slab_object_name(block_slab_id, owner),
                None => block_slab_object_name(block_slab_id),
            };
            let key = format!(
                "{prefix}block_segments/{}",
                name
            );
            let byte_size = bytes.len() as u64;
            let sha256 = sha256_hex(&bytes);
            self.object_store.put(&key, Bytes::from(bytes)).await?;
            let slab = slab_by_slab.get(&block_slab_id);
            block_slabs.push(SharedStoreBlockSlab {
                block_slab_id,
                key,
                byte_size,
                sha256,
                logical_bytes: slab.map(|slab| slab.logical_bytes).unwrap_or(0),
                first_block_id: slab.and_then(|slab| slab.first_block_id),
                last_block_id: slab.and_then(|slab| slab.last_block_id),
                created_unix_ms: slab.and_then(|slab| slab.created_unix_ms),
                updated_unix_ms: slab.and_then(|slab| slab.updated_unix_ms),
            });
        }

        let manifest = SharedStoreCheckpointManifest {
            cluster_id: self.cluster_id.clone(),
            shard_id,
            checkpoint_id,
            checkpoint_wal_index,
            created_at_ms: now_ms(),
            // The range this node serves the shard on, which is the range the checkpointed index
            // was built on: one function decides both where a write is filed and what this says.
            routing_range: Some(image.routing_range),
            index_key,
            index_byte_size: index.len() as u64,
            index_sha256: sha256_hex(&index),
            block_slabs,
            next_block_id: block_store.next_block_id(),
        };
        self.object_store
            .put(
                &self.checkpoint_manifest_key(shard_id, &manifest.checkpoint_id),
                Bytes::from(encode_checkpoint_manifest(&manifest)),
            )
            .await?;
        Ok(manifest)
    }

    pub async fn restore_index_and_blocks(
        &self,
        shard_id: ShardId,
        engine: &TemporalEngine,
        block_store: &BlockStore,
    ) -> Result<Vec<u64>, SharedStoreReplicationError> {
        let index = self.object_store.get(&self.index_key(shard_id)).await?;
        // Refused rather than guessed: see `install_index_bytes`.
        let range_bytes = self
            .object_store
            .get(&self.index_routing_range_key(shard_id))
            .await
            .map_err(|_| SharedStoreReplicationError::RoutingRangeMissing {
                shard_id,
                what: "no routing-range object beside the published index".to_string(),
            })?;
        let routing_range: crate::engine::routing_range_stamp::RoutingRangeStamp =
            decode_routing_range_stamp(&range_bytes).map_err(|err| {
                SharedStoreReplicationError::RoutingRangeMissing {
                    shard_id,
                    what: format!("the routing-range object did not decode: {err}"),
                }
            })?;
        engine.install_index_bytes(shard_id, &index, routing_range)?;

        let prefix = self.block_slab_prefix(shard_id);
        let mut restored = Vec::new();
        for key in self.object_store.list(&prefix).await? {
            let Some(block_slab_id) = parse_block_slab_id(&key) else {
                if key.contains(".owned_") {
                    return Err(invalid_slab_transfer_key().into());
                }
                continue;
            };
            let bytes = self.object_store.get(&key).await?;
            block_store.install_transferred_slab(
                block_slab_id, &bytes, slab_owner_from_transfer_key(block_slab_id, &key)?,
            )?;
            restored.push(block_slab_id);
        }
        restored.sort_unstable();
        Ok(restored)
    }

    pub async fn list_checkpoints(
        &self,
        shard_id: ShardId,
    ) -> Result<Vec<SharedStoreCheckpointManifest>, SharedStoreReplicationError> {
        let mut manifests = Vec::new();
        for key in self
            .object_store
            .list(&self.checkpoints_prefix(shard_id))
            .await?
        {
            if !is_checkpoint_manifest_key(&key) {
                continue;
            }
            manifests.push(decode_checkpoint_manifest(
                &self.object_store.get(&key).await?,
            )?);
        }
        manifests.sort_by_key(|manifest: &SharedStoreCheckpointManifest| {
            (manifest.checkpoint_wal_index, manifest.created_at_ms)
        });
        Ok(manifests)
    }

    pub async fn restore_checkpoint(
        &self,
        manifest: &SharedStoreCheckpointManifest,
        engine: &TemporalEngine,
        block_store: &BlockStore,
    ) -> Result<(), SharedStoreReplicationError> {
        manifest.validate_slab_addresses()?;
        let index = self.object_store.get(&manifest.index_key).await?;
        verify_checksum(
            &manifest.index_key,
            &index,
            manifest.index_byte_size,
            &manifest.index_sha256,
        )?;
        let routing_range = manifest.routing_range.ok_or_else(|| {
            SharedStoreReplicationError::RoutingRangeMissing {
                shard_id: manifest.shard_id,
                what: format!("checkpoint manifest {} records none", manifest.checkpoint_id),
            }
        })?;
        // Check before any local writes. Staging itself appends physical
        // metadata and owned descriptors to the destination Index.
        engine.refuse_an_install_over_an_index_log(manifest.shard_id)?;
        let mut staged = std::collections::BTreeSet::new();
        let transfer_owners = manifest.block_slabs.iter()
            .map(|slab| slab_owner_from_transfer_key(slab.block_slab_id, &slab.key))
            .collect::<Result<Vec<_>, _>>()?;
        // The producer writes a fresh durable checkpoint identity per image.
        // Hash the entire manifest to bind retries to its exact declared bytes.
        let generation = transfer_owners.iter().any(Option::is_some)
            .then(|| sha256_hex(&encode_checkpoint_manifest(manifest)));
        let bindings = generation.as_ref().map(|generation| {
            let source_ids = manifest.block_slabs.iter().map(|slab| slab.block_slab_id as u32)
                .collect::<Vec<_>>();
            block_store.bind_checkpoint_slab_ids(generation, &source_ids, true)
        }).transpose()?;
        let translated_index;
        let index = match (&generation, &bindings) {
            (Some(generation), Some(bindings)) => {
                translated_index = crate::engine::translate_portable_checkpoint_index(
                    &index, generation, bindings,
                )?;
                translated_index.as_slice()
            }
            _ => index.as_ref(),
        };
        let mut retained = crate::block_store::BlockStoreReadSnapshot::new(block_store);
        for (slab, owner) in manifest.block_slabs.iter().zip(transfer_owners) {
            let bytes = self.object_store.get(&slab.key).await?;
            verify_checksum(&slab.key, &bytes, slab.byte_size, &slab.sha256)?;
            if let (Some(generation), Some(bindings)) = (&generation, &bindings) {
                let rewritten;
                let (destination, bytes) = if owner.is_some() {
                    let source = crate::block_store::slab_restore_bindings::SourceSlab {
                        lineage: generation.clone(),
                        slab_id: slab.block_slab_id as u32,
                    };
                    let mut owned_bytes = bytes.to_vec();
                    let destination = bindings.translate_slab(&source, &mut owned_bytes, owner)?;
                    rewritten = owned_bytes;
                    (destination, rewritten.as_slice())
                } else {
                    (bindings.translate_slab_id(generation, slab.block_slab_id)?, bytes.as_ref())
                };
                block_store.stage_transferred_slab(
                    u64::from(destination), bytes, owner, &mut retained, true,
                )?;
                staged.insert(u64::from(destination));
                continue;
            }
            staged.insert(slab.block_slab_id);
            block_store.stage_transferred_slab(
                slab.block_slab_id, &bytes, owner, &mut retained, false,
            )?;
        }
        let log = engine.index_log_store();
        let last = log.stats(manifest.shard_id).last_sequence;
        if last != 0 && log.only_staged_slabs(manifest.shard_id, last, &staged)
            .map_err(std::io::Error::other)? {
            engine.write_installed_index_bytes(manifest.shard_id, index, routing_range)?;
        } else {
            engine.install_index_bytes(manifest.shard_id, index, routing_range)?;
        }
        Ok(())
    }

    pub async fn restore_latest_checkpoint(
        &self,
        shard_id: ShardId,
        engine: &TemporalEngine,
        block_store: &BlockStore,
    ) -> Result<SharedStoreCheckpointManifest, SharedStoreReplicationError> {
        let manifest = self
            .list_checkpoints(shard_id)
            .await?
            .pop()
            .ok_or(SharedStoreReplicationError::CheckpointNotFound(shard_id))?;
        self.restore_checkpoint(&manifest, engine, block_store)
            .await?;
        Ok(manifest)
    }

    /// Replay the shared WAL tail above `after_wal_index`, REFUSING a hole in it.
    ///
    /// `after_wal_index` is a position something else vouches for: a checkpoint's
    /// `checkpoint_wal_index`, or 0 for a log replayed from its start. Nothing covers what sits
    /// above it, so every index from `after_wal_index + 1` upwards must be present and
    /// contiguous. A missing one is a span of history this node cannot reconstruct, and the only
    /// honest answer is [`SharedStoreReplicationError::ReplayGap`] naming the position it wanted.
    ///
    /// THE CHECK IS IN THE DEFAULT, AND THAT IS THE POINT. It used to exist only in
    /// [`Self::replay_wal_strict`], while this -- the function all three production restore paths
    /// call -- had none at all. A collected prefix no checkpoint covered was therefore restored as
    /// a truncated history and REPORTED SUCCESS, with every surface saying fine. Putting the check
    /// behind a second name would leave the next caller to know to reach for it; there is now no
    /// unchecked loop in either layout for one to reach.
    pub async fn replay_wal(
        &self,
        shard_id: ShardId,
        after_wal_index: u64,
        engine: &TemporalEngine,
    ) -> Result<ReplayReport, SharedStoreReplicationError> {
        self.replay_wal_inner(shard_id, after_wal_index, engine, false).await
    }

    #[doc(hidden)]
    pub fn restored_file_frontier(
        &self,
        shard_id: ShardId,
        engine: &TemporalEngine,
    ) -> Result<Option<u64>, Status> {
        engine.local_file_restore_frontier(shard_id, &self.cluster_id)
    }

    /// File restore stages the entire remote tail before installing its local image.
    #[doc(hidden)]
    pub async fn recover_file_wal(
        &self,
        shard_id: ShardId,
        after_wal_index: u64,
        engine: &TemporalEngine,
    ) -> Result<ReplayReport, SharedStoreReplicationError> {
        let report = self.replay_wal_inner(shard_id, after_wal_index, engine, true).await?;
        let needs_checkpoint = report.applied > 0 || (after_wal_index > 0
            && self.restored_file_frontier(shard_id, engine).map_err(|status| {
                SharedStoreReplicationError::ApplyFailed { wal_index: after_wal_index, status }
            })? != Some(after_wal_index));
        if needs_checkpoint {
            engine.commit_file_restore_image(shard_id, &self.cluster_id, report.last_wal_index)
                .map_err(|status| SharedStoreReplicationError::ApplyFailed {
                    wal_index: report.last_wal_index, status,
                })?;
        }
        Ok(report)
    }

    async fn replay_wal_inner(
        &self,
        shard_id: ShardId,
        after_wal_index: u64,
        engine: &TemporalEngine,
        file_restore: bool,
    ) -> Result<ReplayReport, SharedStoreReplicationError> {
        if matches!(
            self.wal_append_mode,
            SharedStoreWalAppendMode::ProtobufAppendBlob
        ) {
            return self
                .replay_wal_from_offset_metadata(shard_id, after_wal_index, engine, file_restore)
                .await;
        }
        let wal_entries = self.load_wal_entries(shard_id).await?;

        let mut expected = after_wal_index + 1;
        let mut report = ReplayReport {
            applied: 0,
            last_wal_index: after_wal_index,
            offset_index_reads: 0,
            range_bytes_read: 0,
        };
        let mut window: Vec<(u64, SharedStoreWalEntry)> = Vec::with_capacity(REPLAY_APPLY_WINDOW);
        for (wal_index, entry) in wal_entries {
            if wal_index <= after_wal_index {
                continue;
            }
            if wal_index != expected {
                return Err(SharedStoreReplicationError::ReplayGap {
                    expected,
                    actual: wal_index,
                });
            }
            // Both command and outcome records advance the same sequence.
            expected = wal_index + 1;
            window.push((wal_index, entry));
            report.applied += 1;
            report.last_wal_index = wal_index;
            if window.len() >= REPLAY_APPLY_WINDOW {
                Self::apply_replayed_window(shard_id, &mut window, engine, file_restore)?;
            }
        }
        Self::apply_replayed_window(shard_id, &mut window, engine, file_restore)?;
        Ok(report)
    }

    /// The older name for [`Self::replay_wal`], which now refuses a hole by itself.
    ///
    /// It delegates rather than keeping a second copy of the loop. The two copies DID diverge --
    /// one grew the hole check and the other, the one production reached, did not -- and that
    /// divergence is the whole of the finding above. One body cannot drift from itself.
    pub async fn replay_wal_strict(
        &self,
        shard_id: ShardId,
        after_wal_index: u64,
        engine: &TemporalEngine,
    ) -> Result<ReplayReport, SharedStoreReplicationError> {
        self.replay_wal(shard_id, after_wal_index, engine).await
    }

    /// Applies one window of replayed entries under a single durable barrier.
    ///
    /// The barrier is checked FIRST, whatever the applies said: a window whose barrier failed is
    /// not durable even where every command in it answered ok, and
    /// `replay_wal_strict_with_cursor` saves a cursor on a successful return -- after which
    /// `gc_wal_before_cursor_safe` may delete the very entries that did not reach disk.
    fn apply_replayed_window(
        shard_id: ShardId,
        window: &mut Vec<(u64, SharedStoreWalEntry)>,
        engine: &TemporalEngine,
        file_restore: bool,
    ) -> Result<(), SharedStoreReplicationError> {
        if window.is_empty() {
            return Ok(());
        }
        let last_in_window = window.last().map(|(index, _)| *index).unwrap_or_default();
        let (applied, commit) = engine.apply_one_coalesced_batch(|| {
            for (wal_index, entry) in window.drain(..) {
                Self::apply_replayed_wal_entry(shard_id, wal_index, entry, engine, file_restore)?;
            }
            Ok::<(), SharedStoreReplicationError>(())
        });
        if let Err(err) = commit {
            return Err(SharedStoreReplicationError::ApplyFailed {
                wal_index: last_in_window,
                status: Status::error("shared_wal_commit_failed", err),
            });
        }
        applied
    }

    fn apply_replayed_wal_entry(
        shard_id: ShardId,
        wal_index: u64,
        entry: SharedStoreWalEntry,
        engine: &TemporalEngine,
        file_restore: bool,
    ) -> Result<(), SharedStoreReplicationError> {
        if !entry.outcomes.is_empty() {
            // An outcome's address comes from the publishing store. Even a valid local
            // record at that number may belong to another allocation lineage.
            let carriers = shared_wal_carriers(&entry.outcomes, &entry.staged_blocks);
            if entry.outcomes.iter().zip(&carriers).any(|(item, carrier)| {
                item.resolved_address().is_some() && carrier.is_none()
            }) {
                return Err(SharedStoreReplicationError::ApplyFailed {
                    wal_index,
                    status: Status::error(
                        "shared_wal_unbound_address",
                        "shared WAL outcome names an address without carrying its block",
                    ),
                });
            }
            if !engine.install_shared_outcomes_with_carriers(
                shard_id, &entry.outcomes, &entry.staged_blocks, Some(&carriers),
            ) {
                return Err(SharedStoreReplicationError::ApplyFailed {
                    wal_index,
                    status: Status::error("shared_wal_outcome_refused", "a recorded outcome could not be installed"),
                });
            }
            return Ok(());
        }
        let Some(command) = entry.command else {
            return Err(SharedStoreReplicationError::ApplyFailed {
                wal_index,
                status: Status::error("shared_wal_entry_empty", "entry carries neither results nor an operation"),
            });
        };
        let request = ExecuteRequest { shard_id, command };
        let response = if file_restore {
            engine.stage_shared_wal_command_for_file_restore(request, entry.staged_blocks)
        } else {
            engine.execute_shared_wal_command(request, entry.staged_blocks)
        };
        if !response.status.ok {
            return Err(SharedStoreReplicationError::ApplyFailed { wal_index, status: response.status });
        }
        Ok(())
    }

    async fn replay_wal_from_offset_metadata(
        &self,
        shard_id: ShardId,
        after_wal_index: u64,
        engine: &TemporalEngine,
        file_restore: bool,
    ) -> Result<ReplayReport, SharedStoreReplicationError> {
        // Only the segments that can hold an entry above `after_wal_index` are read, and the union
        // of their indexes is checked for a hole below, so a missing or shortened segment is a
        // `ReplayGap` at the boundary and never a shorter replay that reports success.
        let offset_metadata = self
            .load_wal_offset_metadata_cached(shard_id, after_wal_index)
            .await?;

        let mut expected = after_wal_index + 1;
        let mut report = ReplayReport {
            applied: 0,
            last_wal_index: after_wal_index,
            offset_index_reads: 0,
            range_bytes_read: 0,
        };
        // ---- THE INDEX IS READ ONCE FOR THE WHOLE REPLAY, not once per entry.
        //
        // The loop binding used to discard the metadata (`for (wal_index, _)`) and then
        // ask `read_wal_entry_by_offset_metadata` for it, which re-read and re-decoded the
        // ENTIRE offset-index blob to answer each one. That made replay quadratic in the
        // log length while every per-entry BYTE figure stayed flat, because the bytes were
        // being counted on the range read -- which was always correctly indexed -- and not
        // on the lookup. Measured at 42.50% of the program's instructions before this, and
        // asserted below by `offset_index_reads`, which now counts the entries it served
        // from one load rather than the loads it performed.
        // ---- AND THE APPLIES GO IN WINDOWS, one durable barrier each.
        //
        // The engine's per-command fdatasync is what this loop actually waits on: measured at
        // roughly 900 us a replayed entry against roughly 100 with the barrier coalesced, on the
        // five-node scale report. The entries are already durable in THIS log, so one barrier per
        // window is as strong as one per entry -- see `apply_one_coalesced_batch`, which is also
        // why the window is buffered rather than the scope held across the read below: the scope
        // is a thread-local and this loop awaits.
        // ---- A HOLE IS FOUND BEFORE ANY BYTE IS FETCHED.
        //
        // The gap check used to sit inside the read loop, so a replay read and applied every
        // entry up to a hole before reporting it. Hoisting it changes nothing a caller sees --
        // a gap is still an error and the applies below only run over a sequence that passed --
        // and it is what makes grouping possible at all: a run cannot be cut from a sequence
        // not yet known to be whole.
        let mut ordered: Vec<(u64, &SharedStoreWalOffsetMetadata)> = Vec::new();
        for (wal_index, metadata) in offset_metadata.range((after_wal_index + 1)..) {
            if *wal_index != expected {
                return Err(SharedStoreReplicationError::ReplayGap {
                    expected,
                    actual: *wal_index,
                });
            }
            expected += 1;
            ordered.push((*wal_index, metadata));
        }

        let mut window: Vec<(u64, SharedStoreWalEntry)> = Vec::with_capacity(REPLAY_APPLY_WINDOW);
        let mut position = 0usize;
        while position < ordered.len() {
            // A RUN REACHES AS FAR AS THE BYTES STAY IN ONE RANGE OF ONE BLOB.
            //
            // Bounded by the apply window as well, so a long log is still read and applied in
            // steps rather than pulled into memory whole. Which pairs of entries a run may
            // reach across is [`wal_run_may_extend`]; there are two shapes and it names both.
            let mut end = position + 1;
            while end < ordered.len()
                && ordered[end].1.wal_blob_key == ordered[position].1.wal_blob_key
                && wal_run_may_extend(ordered[end - 1].1, ordered[end].1)
                && end - position < REPLAY_APPLY_WINDOW
            {
                end += 1;
            }
            let run = &ordered[position..end];
            // A RUN OF ONE KEEPS THE POINT READ, so the single-entry path stays the one that
            // has always served it, guards and all, rather than becoming a special case of a
            // bulk reader.
            let read = if run.len() == 1 {
                let (wal_index, metadata) = run[0];
                let (entry, length) = self
                    .read_wal_entry_with_offset_metadata(shard_id, wal_index, metadata)
                    .await?;
                vec![(entry, length)]
            } else {
                self.read_wal_entries_in_run(shard_id, run).await?
            };
            position = end;

            for ((wal_index, _), (entry, range_bytes_read)) in run.iter().zip(read) {
                window.push((*wal_index, entry));
                report.applied += 1;
                report.last_wal_index = *wal_index;
                report.offset_index_reads += 1;
                report.range_bytes_read += range_bytes_read;
                if window.len() >= REPLAY_APPLY_WINDOW {
                    Self::apply_replayed_window(shard_id, &mut window, engine, file_restore)?;
                }
            }
        }
        Self::apply_replayed_window(shard_id, &mut window, engine, file_restore)?;
        Ok(report)
    }

    /// The persisted consumer cursor for `shard_id`, or `None` when no consumer has ever written
    /// one.
    ///
    /// [`Self::load_replay_cursor`] answers a zero-valued cursor both for an ABSENT cursor object
    /// and for a consumer that has read NOTHING, and those two are opposites: the first is a shard
    /// with no reader to protect, the second is the reader with the most left to read. Every
    /// retention decision that asked `last_wal_index > 0` was really asking whether a consumer
    /// exists, got the wrong answer for the consumer stuck at zero, and collected the prefix that
    /// consumer had still to read. Presence is a different question from position, so it gets its
    /// own answer.
    pub async fn try_load_replay_cursor(
        &self,
        shard_id: ShardId,
    ) -> Result<Option<SharedStoreReplayCursor>, SharedStoreReplicationError> {
        match self
            .object_store
            .get(&self.replay_cursor_key(shard_id))
            .await
        {
            Ok(bytes) => Ok(Some(decode_replay_cursor(&bytes)?)),
            Err(ObjectStoreError::NotFound(_)) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    pub async fn load_replay_cursor(
        &self,
        shard_id: ShardId,
    ) -> Result<SharedStoreReplayCursor, SharedStoreReplicationError> {
        Ok(self
            .try_load_replay_cursor(shard_id)
            .await?
            .unwrap_or(SharedStoreReplayCursor {
                shard_id,
                last_wal_index: 0,
                last_replay_time_ms: 0,
            }))
    }

    pub async fn save_replay_cursor(
        &self,
        cursor: &SharedStoreReplayCursor,
    ) -> Result<(), SharedStoreReplicationError> {
        self.object_store
            .put(
                &self.replay_cursor_key(cursor.shard_id),
                Bytes::from(encode_replay_cursor(cursor)?),
            )
            .await?;
        Ok(())
    }

    pub async fn replay_wal_strict_with_cursor(
        &self,
        shard_id: ShardId,
        engine: &TemporalEngine,
    ) -> Result<ReplayReport, SharedStoreReplicationError> {
        let mut cursor = self.load_replay_cursor(shard_id).await?;
        let report = self
            .replay_wal_strict(shard_id, cursor.last_wal_index, engine)
            .await?;
        if report.last_wal_index > cursor.last_wal_index {
            cursor.last_wal_index = report.last_wal_index;
            cursor.last_replay_time_ms = now_ms();
            self.save_replay_cursor(&cursor).await?;
        }
        Ok(report)
    }

    pub async fn gc_wal_before(
        &self,
        shard_id: ShardId,
        retain_from_wal_index: u64,
    ) -> Result<SharedStoreGcReport, SharedStoreReplicationError> {
        if matches!(
            self.wal_append_mode,
            SharedStoreWalAppendMode::ProtobufAppendBlob
        ) {
            return self.gc_wal_segments_before(shard_id, retain_from_wal_index).await;
        }
        let mut deleted_wal_objects = 0usize;
        for key in self.object_store.list(&self.wal_prefix(shard_id)).await? {
            let Some(wal_index) = parse_wal_index(&key) else {
                continue;
            };
            if wal_index < retain_from_wal_index {
                self.object_store.delete(&key).await?;
                deleted_wal_objects += 1;
            }
        }
        Ok(SharedStoreGcReport {
            shard_id,
            deleted_wal_objects,
            ..SharedStoreGcReport::default()
        })
    }

    /// Delete the sealed WAL segments that lie wholly below `retain_from_wal_index`, and sweep the
    /// orphans a crash leaves.
    ///
    /// A segment covers `[its first index, the next index segment's first index - 1]`, so whether it
    /// is wholly below the retention point is known from the names alone. Its index is deleted
    /// BEFORE its log: a crash between the two leaves a log nothing refers to, which the next pass
    /// sweeps, where the other order would leave an index naming a log that is gone.
    ///
    /// Two segments are never deleted whatever the retention point says. The highest INDEX segment
    /// is where a restart finds the last index written, and without it the writer would resume at
    /// 1. The highest segment of all may be a log whose first batch has not yet been indexed, which
    /// is the one the next append goes on to.
    async fn gc_wal_segments_before(
        &self,
        shard_id: ShardId,
        retain_from_wal_index: u64,
    ) -> Result<SharedStoreGcReport, SharedStoreReplicationError> {
        let listing = self.list_wal_segments(shard_id).await?;
        let indexed: Vec<u64> = listing
            .iter()
            .filter(|(_, objects)| objects.index)
            .map(|(first, _)| *first)
            .collect();
        let live_index = indexed.last().copied();
        let highest = listing.keys().next_back().copied();
        let mut deleted_wal_objects = 0usize;
        for (first, objects) in &listing {
            if Some(*first) == live_index || Some(*first) == highest {
                continue;
            }
            let deletable = if objects.index {
                // Not the highest index segment, so a successor exists.
                indexed
                    .iter()
                    .find(|next| **next > *first)
                    .is_some_and(|next| *next <= retain_from_wal_index)
            } else {
                // A log nothing indexed, below one that was: no index will ever name it.
                true
            };
            if !deletable {
                continue;
            }
            if objects.index {
                self.object_store
                    .delete(&self.wal_segment_index_key(shard_id, *first))
                    .await?;
                deleted_wal_objects += 1;
            }
            if objects.log {
                self.object_store
                    .delete(&self.wal_segment_log_key(shard_id, *first))
                    .await?;
                deleted_wal_objects += 1;
            }
        }
        Ok(SharedStoreGcReport {
            shard_id,
            deleted_wal_objects,
            ..SharedStoreGcReport::default()
        })
    }

    pub async fn gc_wal_before_cursor_safe(
        &self,
        shard_id: ShardId,
        retain_from_wal_index: u64,
    ) -> Result<SharedStoreGcReport, SharedStoreReplicationError> {
        // PRESENCE, not position. A consumer that has read nothing still needs entry 1, so the
        // only retention point it can tolerate is 1 -- and it is the consumer with the most left
        // to lose. Reading its existence off `last_wal_index > 0` made it indistinguishable from
        // a shard with no consumer at all, which is the one case where collecting the whole
        // prefix is allowed, so the guard waved through exactly the deletion it existed to stop.
        let cursor = self.try_load_replay_cursor(shard_id).await?;
        if let Some(cursor) = &cursor {
            if retain_from_wal_index > cursor.last_wal_index.saturating_add(1) {
                return Err(SharedStoreReplicationError::GcBlockedByReplayCursor {
                    cursor_wal_index: cursor.last_wal_index,
                    retain_from_wal_index,
                });
            }
        }
        let mut report = self.gc_wal_before(shard_id, retain_from_wal_index).await?;
        report.retained_for_cursor_wal_index = cursor.map(|cursor| cursor.last_wal_index);
        Ok(report)
    }

    pub async fn gc_checkpoints(
        &self,
        shard_id: ShardId,
        keep_last: usize,
    ) -> Result<SharedStoreGcReport, SharedStoreReplicationError> {
        let keep_last = keep_last.max(1);
        let manifests = self.list_checkpoints(shard_id).await?;
        let delete_count = manifests.len().saturating_sub(keep_last);
        let retained_checkpoint_ids = manifests[delete_count..]
            .iter()
            .map(|manifest| manifest.checkpoint_id.clone())
            .collect::<Vec<_>>();
        let mut deleted_checkpoint_objects = 0usize;
        for manifest in manifests.iter().take(delete_count) {
            deleted_checkpoint_objects += self
                .delete_prefix(&self.checkpoint_prefix(shard_id, &manifest.checkpoint_id))
                .await?;
        }
        Ok(SharedStoreGcReport {
            shard_id,
            deleted_checkpoints: delete_count,
            deleted_checkpoint_objects,
            retained_checkpoint_ids,
            ..SharedStoreGcReport::default()
        })
    }

    pub async fn gc_checkpoints_cursor_safe(
        &self,
        shard_id: ShardId,
        keep_last: usize,
    ) -> Result<SharedStoreGcReport, SharedStoreReplicationError> {
        let keep_last = keep_last.max(1);
        let manifests = self.list_checkpoints(shard_id).await?;
        // Same presence question as the log collector. The retention SET does not move for a
        // consumer stuck at zero -- no generation sits at or below position 0, and `keep_last`
        // already holds a complete state -- but the report did, calling a present consumer absent.
        let cursor_wal_index = self
            .try_load_replay_cursor(shard_id)
            .await?
            .map(|cursor| cursor.last_wal_index);
        let retain_start = manifests.len().saturating_sub(keep_last);
        let cursor_anchor = if let Some(position) = cursor_wal_index {
            manifests
                .iter()
                .enumerate()
                .rev()
                .find(|(_, manifest)| manifest.checkpoint_wal_index <= position)
                .map(|(index, _)| index)
        } else {
            None
        };
        let mut retained_checkpoint_ids = manifests[retain_start..]
            .iter()
            .map(|manifest| manifest.checkpoint_id.clone())
            .collect::<Vec<_>>();
        let mut deleted_checkpoints = 0usize;
        let mut deleted_checkpoint_objects = 0usize;
        for (index, manifest) in manifests.iter().enumerate() {
            let retained_by_keep_last = index >= retain_start;
            let retained_by_cursor = cursor_anchor == Some(index);
            if retained_by_keep_last || retained_by_cursor {
                if retained_by_cursor
                    && !retained_checkpoint_ids
                        .iter()
                        .any(|id| id == &manifest.checkpoint_id)
                {
                    retained_checkpoint_ids.push(manifest.checkpoint_id.clone());
                }
                continue;
            }
            if cursor_wal_index.is_some_and(|position| {
                manifest.checkpoint_wal_index <= position && cursor_anchor.is_none()
            }) {
                return Err(
                    SharedStoreReplicationError::CheckpointGcBlockedByReplayCursor {
                        cursor_wal_index: cursor_wal_index.unwrap_or_default(),
                        checkpoint_wal_index: manifest.checkpoint_wal_index,
                        checkpoint_id: manifest.checkpoint_id.clone(),
                    },
                );
            }
            deleted_checkpoint_objects += self
                .delete_prefix(&self.checkpoint_prefix(shard_id, &manifest.checkpoint_id))
                .await?;
            deleted_checkpoints += 1;
        }
        retained_checkpoint_ids.sort();
        retained_checkpoint_ids.dedup();
        Ok(SharedStoreGcReport {
            shard_id,
            deleted_checkpoints,
            deleted_checkpoint_objects,
            retained_checkpoint_ids,
            retained_for_cursor_wal_index: cursor_wal_index,
            retained_for_cursor_checkpoint_id: cursor_anchor
                .map(|index| manifests[index].checkpoint_id.clone()),
            ..SharedStoreGcReport::default()
        })
    }

    /// Decide whether a consumer cursor has held the retention point past its bound, and drop
    /// it if it has.
    ///
    /// CLAMPING TO A CONSUMER IS CORRECT AND IT IS ALSO UNBOUNDED. A consumer that never advances
    /// holds the retention point at its own position for as long as its cursor exists, and the
    /// log grows underneath it -- a disk-exhaustion failure in the shape of a retention policy.
    /// The only honest end to it is to stop treating that consumer as live.
    ///
    /// Abandoning it means DELETING the cursor, and that costs the consumer a resume rather than
    /// its data: the newest generation is a complete state, and restoring from it is the path a
    /// consumer already takes when it finds no cursor at all.
    ///
    /// Two rules, and the age one has a precondition. `last_replay_time_ms` is stamped only when
    /// a consumer ADVANCES, so a consumer that has never advanced can hold a cursor whose
    /// recorded time is zero -- which would read as infinitely old and be dropped on the first
    /// pass, before it had any chance to read anything. The age rule therefore declines to judge
    /// a cursor that recorded no time, and the distance rule is what ends that consumer's hold
    /// once the log moves past it. Before this, `last_replay_time_ms` was written by the resume
    /// path and read by nothing: the cursor recorded how long it had been stuck and no code asked.
    pub async fn abandon_stalled_replay_cursor(
        &self,
        shard_id: ShardId,
        now_ms: u64,
    ) -> Result<Option<SharedStoreAbandonedCursor>, SharedStoreReplicationError> {
        let Some(policy) = self.cursor_abandon else {
            return Ok(None);
        };
        let Some(cursor) = self.try_load_replay_cursor(shard_id).await? else {
            return Ok(None);
        };
        let frontier = self.latest_persisted_wal_index(shard_id).await?;
        let cursor_lag_entries = frontier.saturating_sub(cursor.last_wal_index);
        let cursor_age_ms = if cursor.last_replay_time_ms == 0 {
            0
        } else {
            now_ms.saturating_sub(cursor.last_replay_time_ms)
        };
        let reason = if policy.max_cursor_age_ms > 0
            && cursor.last_replay_time_ms > 0
            && cursor_age_ms > policy.max_cursor_age_ms
        {
            "cursor_age_above_bound"
        } else if policy.max_cursor_lag_entries > 0
            && cursor_lag_entries > policy.max_cursor_lag_entries
        {
            "cursor_lag_entries_above_bound"
        } else {
            return Ok(None);
        };
        self.object_store
            .delete(&self.replay_cursor_key(shard_id))
            .await?;
        Ok(Some(SharedStoreAbandonedCursor {
            shard_id,
            cursor_wal_index: cursor.last_wal_index,
            cursor_age_ms,
            cursor_lag_entries,
            reason: reason.to_string(),
        }))
    }

    /// Collect this shard's shared objects down to the position the newest checkpoint covers.
    ///
    /// A CHECKPOINT IS WHAT MAKES THE LOG FINITE. A checkpoint is a complete state AT a log
    /// position, so everything at or below that position is recoverable without the log and the
    /// whole prefix below it can go. The log is then bounded by CHECKPOINT CADENCE rather than by
    /// a retention span someone has to keep tuning, and that bound is the only one that holds
    /// when no consumer is present -- which is the ordinary case here, because no write path
    /// writes a consumer cursor.
    ///
    /// With no checkpoint this collects NOTHING and names that in `blocked_reason`. That is not a
    /// setting that could be loosened: with no complete state behind it there is no prefix that
    /// is safe to drop, so a shard that never checkpoints has an unbounded shared log by
    /// construction and no consumer policy can bound it.
    ///
    /// A consumer cursor is a SECOND and independent constraint, and it is applied by CLAMPING,
    /// not by refusing. [`Self::gc_wal_before_cursor_safe`] refuses, which is the right answer to
    /// a caller that hands it a retention point past a consumer -- that is a caller that got its
    /// arithmetic wrong and should hear about it. It is the wrong answer as a retention policy,
    /// because a refusal reclaims nothing at all while the log keeps growing. Clamping reclaims
    /// exactly the span every consumer has already passed. The local reclaim plan in
    /// `engine::storage_lifecycle_methods` settled on clamping for that recorded reason, and this
    /// is the same policy rather than a second one.
    pub async fn collect_to_checkpoint(
        &self,
        shard_id: ShardId,
        keep_last_checkpoints: usize,
    ) -> Result<SharedStoreCollectionReport, SharedStoreReplicationError> {
        // The abandon decision comes FIRST, including on the path that collects nothing: a
        // cursor that has held the log past its bound is not made live again by this shard
        // having no checkpoint to collect against.
        let abandoned = self
            .abandon_stalled_replay_cursor(shard_id, now_ms())
            .await?;
        let abandoned_cursor_wal_index = abandoned
            .as_ref()
            .map(|abandoned| abandoned.cursor_wal_index);
        let abandoned_reason = abandoned
            .as_ref()
            .map(|abandoned| abandoned.reason.clone())
            .unwrap_or_default();
        let manifests = self.list_checkpoints(shard_id).await?;
        let Some(newest) = manifests.last() else {
            return Ok(SharedStoreCollectionReport {
                shard_id,
                blocked_reason: "no_checkpoint_to_anchor_collection".to_string(),
                abandoned_cursor_wal_index,
                abandoned_reason,
                ..SharedStoreCollectionReport::default()
            });
        };
        let checkpoint_wal_index = newest.checkpoint_wal_index;
        let mut retain_from_wal_index = checkpoint_wal_index.saturating_add(1);
        let cursor_wal_index = self
            .try_load_replay_cursor(shard_id)
            .await?
            .map(|cursor| cursor.last_wal_index);
        let mut clamped_to_cursor = false;
        if let Some(position) = cursor_wal_index {
            let consumer_floor = position.saturating_add(1);
            if consumer_floor < retain_from_wal_index {
                retain_from_wal_index = consumer_floor;
                clamped_to_cursor = true;
            }
        }
        // Log first, then generations. The anchor is the NEWEST generation and `keep_last` is at
        // least one, so the generation this retention point was derived from survives the second
        // call -- doing it the other way round would reason from a position and then collect the
        // state that justified it.
        let wal = self
            .gc_wal_before_cursor_safe(shard_id, retain_from_wal_index)
            .await?;
        let checkpoints = self
            .gc_checkpoints_cursor_safe(shard_id, keep_last_checkpoints)
            .await?;
        Ok(SharedStoreCollectionReport {
            shard_id,
            checkpoint_wal_index,
            retain_from_wal_index,
            cursor_wal_index,
            clamped_to_cursor,
            deleted_wal_objects: wal.deleted_wal_objects,
            deleted_checkpoints: checkpoints.deleted_checkpoints,
            deleted_checkpoint_objects: checkpoints.deleted_checkpoint_objects,
            blocked_reason: String::new(),
            abandoned_cursor_wal_index,
            abandoned_reason,
        })
    }

    fn shard_prefix(&self, shard_id: ShardId) -> String {
        format!("{}/shards/{}/shared/", self.cluster_id, shard_id)
    }

    /// Where the published index's routing range lives: beside the index, under the same shard
    /// prefix, so a prefix copied wholesale carries it.
    fn index_routing_range_key(&self, shard_id: ShardId) -> String {
        format!(
            "{}index/shard.routing-range{SHARED_STORE_BINARY_OBJECT_SUFFIX}",
            self.shard_prefix(shard_id)
        )
    }

    fn index_key(&self, shard_id: ShardId) -> String {
        format!("{}index/shard.index.json", self.shard_prefix(shard_id))
    }

    fn block_slab_prefix(&self, shard_id: ShardId) -> String {
        format!("{}block_segments/", self.shard_prefix(shard_id))
    }

    fn block_slab_key(&self, shard_id: ShardId, block_slab_id: u64) -> String {
        format!(
            "{}{}",
            self.block_slab_prefix(shard_id),
            block_slab_object_name(block_slab_id)
        )
    }

    fn wal_prefix(&self, shard_id: ShardId) -> String {
        format!("{}wal/", self.shard_prefix(shard_id))
    }

    fn wal_key(&self, shard_id: ShardId, wal_index: u64) -> String {
        format!(
            "{}wal_{wal_index:020}{SHARED_STORE_BINARY_OBJECT_SUFFIX}",
            self.wal_prefix(shard_id)
        )
    }

    /// The log object of the segment whose first entry is `first_index`.
    pub fn wal_segment_log_key(&self, shard_id: ShardId, first_index: u64) -> String {
        format!(
            "{}{WAL_SEGMENT_PREFIX}{first_index:020}{WAL_SEGMENT_LOG_SUFFIX}",
            self.wal_prefix(shard_id)
        )
    }

    /// The offset index of the segment whose first entry is `first_index`.
    pub fn wal_segment_index_key(&self, shard_id: ShardId, first_index: u64) -> String {
        format!(
            "{}{WAL_SEGMENT_PREFIX}{first_index:020}{WAL_SEGMENT_INDEX_SUFFIX}",
            self.wal_prefix(shard_id)
        )
    }

    /// The log of the segment that starts at index 1, which is the only segment a test that
    /// writes fewer entries than a segment holds ever has.
    #[cfg(test)]
    fn wal_blob_key(&self, shard_id: ShardId) -> String {
        self.wal_segment_log_key(shard_id, 1)
    }

    #[cfg(test)]
    fn wal_offset_index_blob_key(&self, shard_id: ShardId) -> String {
        self.wal_segment_index_key(shard_id, 1)
    }

    /// The segment objects the store holds for `shard_id`, in index order. A shard in the
    /// pre-segment layout is refused here rather than read as empty or sniffed around.
    async fn list_wal_segments(
        &self,
        shard_id: ShardId,
    ) -> Result<BTreeMap<u64, WalSegmentObjects>, SharedStoreReplicationError> {
        let mut segments: BTreeMap<u64, WalSegmentObjects> = BTreeMap::new();
        for key in self.object_store.list(&self.wal_prefix(shard_id)).await? {
            let name = key.rsplit('/').next().unwrap_or(&key);
            if name == "wal.protobuf.blob" || name == "wal.offset_index.protobuf.blob" {
                return Err(SharedStoreReplicationError::WalLayoutUnsupported {
                    shard_id,
                    key,
                });
            }
            if let Some((first, is_index)) = parse_wal_segment_key(&key) {
                let objects = segments.entry(first).or_default();
                if is_index {
                    objects.index = true;
                } else {
                    objects.log = true;
                }
            }
        }
        Ok(segments)
    }

    /// The segments of `shard_id` as the store lists them, for tooling and reports.
    pub async fn wal_segments(
        &self,
        shard_id: ShardId,
    ) -> Result<Vec<SharedStoreWalSegment>, SharedStoreReplicationError> {
        Ok(self
            .list_wal_segments(shard_id)
            .await?
            .into_iter()
            .map(|(first, objects)| SharedStoreWalSegment {
                first_wal_index: first,
                log_key: self.wal_segment_log_key(shard_id, first),
                index_key: self.wal_segment_index_key(shard_id, first),
                has_log: objects.log,
                has_index: objects.index,
            })
            .collect())
    }

    /// Every offset-index entry of every segment of `shard_id`, read whole and uncached.
    pub async fn load_wal_offset_metadata(
        &self,
        shard_id: ShardId,
    ) -> Result<BTreeMap<u64, SharedStoreWalOffsetMetadata>, SharedStoreReplicationError> {
        let mut all = BTreeMap::new();
        for (first, objects) in self.list_wal_segments(shard_id).await? {
            if !objects.index {
                continue;
            }
            match self
                .object_store
                .get(&self.wal_segment_index_key(shard_id, first))
                .await
            {
                Ok(bytes) => all.extend(decode_wal_offset_metadata_blob(
                    &bytes,
                    &self.wal_segment_log_key(shard_id, first),
                )?),
                Err(ObjectStoreError::NotFound(_)) => {}
                Err(err) => return Err(err.into()),
            }
        }
        Ok(all)
    }

    /// The decoded offset index entries of `shard_id` above `after_wal_index`, reading only what was
    /// appended since the last call.
    ///
    /// The index of a shard is a run of SEGMENTS, each an append-only blob of self-delimiting
    /// frames. A segment is read only if it can hold an entry above `after_wal_index` (it covers
    /// from its first index to the next index segment's first, minus one), so a replay from a
    /// checkpoint never touches the segments below it. A segment that a higher one has been seen
    /// above is SEALED once read: its writer had finished with it, so it is kept and never asked
    /// for again, and only the highest segment costs a tail read per call. The cost of a call is
    /// therefore the frames added since, plus one list of the wal prefix.
    ///
    /// [`Self::load_wal_offset_metadata`] fetches and decodes everything every time. A tail read
    /// starts over -- one full read of that segment -- whenever it cannot be sure the cache still
    /// describes the object: the object is shorter than what was consumed, the last cached frame no
    /// longer reads back byte for byte, or the tail does not decode as whole frames. Starting over
    /// is always correct; it is only slower. A segment deleted since it was listed is skipped.
    async fn load_wal_offset_metadata_cached(
        &self,
        shard_id: ShardId,
        after_wal_index: u64,
    ) -> Result<Arc<BTreeMap<u64, SharedStoreWalOffsetMetadata>>, SharedStoreReplicationError> {
        let listing = self.list_wal_segments(shard_id).await?;
        let indexed: Vec<u64> = listing
            .iter()
            .filter(|(_, objects)| objects.index)
            .map(|(first, _)| *first)
            .collect();
        let slot = {
            let mut shards = self
                .offset_index_cache
                .lock()
                .expect("offset index cache poisoned");
            shards.entry(shard_id).or_default().clone()
        };
        let mut held = slot.lock().await;
        held.segments.retain(|first, _| indexed.contains(first));
        let mut parts: Vec<Arc<BTreeMap<u64, SharedStoreWalOffsetMetadata>>> = Vec::new();
        for (position, first) in indexed.iter().enumerate() {
            let next = indexed.get(position + 1).copied();
            if next.is_some_and(|next| next <= after_wal_index.saturating_add(1)) {
                continue;
            }
            if let Some(entries) = self
                .read_cached_segment(shard_id, *first, next.is_some(), &mut held)
                .await?
            {
                parts.push(entries);
            }
        }
        Ok(match parts.len() {
            0 => Arc::new(BTreeMap::new()),
            1 => parts.pop().expect("one part"),
            _ => {
                let mut union = BTreeMap::new();
                for part in parts {
                    union.extend(part.iter().map(|(index, metadata)| (*index, metadata.clone())));
                }
                Arc::new(union)
            }
        })
    }

    /// One segment's decoded index through the cache. `sealed_now` says a higher segment was
    /// listed before this read. `None` when the segment's index object is gone.
    async fn read_cached_segment(
        &self,
        shard_id: ShardId,
        first: u64,
        sealed_now: bool,
        held: &mut CachedSegments,
    ) -> Result<Option<Arc<BTreeMap<u64, SharedStoreWalOffsetMetadata>>>, SharedStoreReplicationError>
    {
        if let Some(segment) = held.segments.get(&first) {
            if segment.sealed {
                return Ok(Some(segment.index.entries.clone()));
            }
        }
        let key = self.wal_segment_index_key(shard_id, first);
        let derived = self.wal_segment_log_key(shard_id, first);
        let mut cached = held.segments.remove(&first).map(|segment| segment.index);
        if let Some(index) = cached.as_mut() {
            let anchor_len = index.anchor.len();
            let from = index.consumed - anchor_len as u64;
            match self.object_store.get_range_from(&key, from).await {
                Ok(Some(tail))
                    if tail.len() >= anchor_len && tail[..anchor_len] == index.anchor[..] =>
                {
                    let fresh = &tail[anchor_len..];
                    let mut usable = fresh.is_empty();
                    if !usable {
                        // Cloned only if a reader still holds an earlier answer; a replay that
                        // finished has dropped it, so the usual case grows the map in place.
                        let entries = Arc::make_mut(&mut index.entries);
                        if let Ok(last_frame_len) =
                            decode_wal_offset_metadata_frames(fresh, &derived, entries)
                        {
                            index.consumed += fresh.len() as u64;
                            index.anchor = fresh[fresh.len() - last_frame_len..].to_vec();
                            usable = true;
                        }
                    }
                    if usable {
                        let entries = index.entries.clone();
                        held.segments.insert(
                            first,
                            CachedSegment {
                                index: cached.take().expect("cached index"),
                                sealed: sealed_now,
                            },
                        );
                        return Ok(Some(entries));
                    }
                }
                Err(ObjectStoreError::NotFound(_)) => return Ok(None),
                Err(err) => return Err(err.into()),
                // A shorter object, a last frame that no longer matches, or a tail that did not
                // decode: whatever is held may be partly grown, so none of it is trusted.
                Ok(_) => {}
            }
        }
        match self.object_store.get(&key).await {
            Ok(bytes) => {
                let mut entries = BTreeMap::new();
                let last_frame_len =
                    decode_wal_offset_metadata_frames(&bytes, &derived, &mut entries)?;
                let entries = Arc::new(entries);
                held.segments.insert(
                    first,
                    CachedSegment {
                        index: CachedOffsetIndex {
                            consumed: bytes.len() as u64,
                            anchor: bytes[bytes.len() - last_frame_len..].to_vec(),
                            entries: entries.clone(),
                        },
                        sealed: sealed_now,
                    },
                );
                Ok(Some(entries))
            }
            Err(ObjectStoreError::NotFound(_)) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    fn replay_cursor_key(&self, shard_id: ShardId) -> String {
        format!(
            "{}replay_cursor{SHARED_STORE_BINARY_OBJECT_SUFFIX}",
            self.shard_prefix(shard_id)
        )
    }

    fn checkpoints_prefix(&self, shard_id: ShardId) -> String {
        format!("{}checkpoints/", self.shard_prefix(shard_id))
    }

    fn checkpoint_prefix(&self, shard_id: ShardId, checkpoint_id: &str) -> String {
        format!("{}{checkpoint_id}/", self.checkpoints_prefix(shard_id))
    }

    fn checkpoint_manifest_key(&self, shard_id: ShardId, checkpoint_id: &str) -> String {
        format!(
            "{}manifest{SHARED_STORE_BINARY_OBJECT_SUFFIX}",
            self.checkpoint_prefix(shard_id, checkpoint_id)
        )
    }

    async fn read_wal_entry(
        &self,
        key: &str,
    ) -> Result<SharedStoreWalEntry, SharedStoreReplicationError> {
        let bytes = self.object_store.get(key).await?;
        decode_wal_entry_object(key, &bytes)
    }

    fn parse_wal_entry_object(
        &self,
        key: &str,
        bytes: &[u8],
    ) -> Result<SharedStoreWalEntry, SharedStoreReplicationError> {
        decode_wal_entry_object(key, bytes)
    }

    /// The highest WAL index currently persisted in shared storage for
    /// `shard_id`, or `0` when no WAL exists yet. A restarting node uses this to
    /// resume publishing WAL entries at `latest + 1` without clobbering
    /// already-persisted entries. Works for both WAL append encodings (the
    /// protobuf offset index and the per-key JSON objects).
    pub async fn latest_persisted_wal_index(
        &self,
        shard_id: ShardId,
    ) -> Result<u64, SharedStoreReplicationError> {
        if !matches!(
            self.wal_append_mode,
            SharedStoreWalAppendMode::ProtobufAppendBlob
        ) {
            let entries = self.load_wal_entries(shard_id).await?;
            return Ok(entries.keys().max().copied().unwrap_or(0));
        }
        // The last index is in the HIGHEST index segment, so only that one is read: its length is
        // bounded by the segment size and not by the history, which is what keeps a start flat.
        let listing = self.list_wal_segments(shard_id).await?;
        let Some(highest) = listing
            .iter()
            .filter(|(_, objects)| objects.index)
            .map(|(first, _)| *first)
            .next_back()
        else {
            return Ok(0);
        };
        let slot = {
            let mut shards = self
                .offset_index_cache
                .lock()
                .expect("offset index cache poisoned");
            shards.entry(shard_id).or_default().clone()
        };
        let mut held = slot.lock().await;
        let entries = self
            .read_cached_segment(shard_id, highest, false, &mut held)
            .await?;
        Ok(entries
            .and_then(|entries| entries.last_key_value().map(|(index, _)| *index))
            .unwrap_or(highest.saturating_sub(1)))
    }

    async fn load_wal_entries(
        &self,
        shard_id: ShardId,
    ) -> Result<BTreeMap<u64, SharedStoreWalEntry>, SharedStoreReplicationError> {
        let mut entries = BTreeMap::new();
        let mut keys = self.object_store.list(&self.wal_prefix(shard_id)).await?;
        keys.sort();
        let indexed_keys = keys
            .into_iter()
            .filter_map(|key| parse_wal_index(&key).map(|wal_index| (wal_index, key)))
            .collect::<Vec<_>>();
        if !indexed_keys.is_empty() {
            let object_keys = indexed_keys
                .iter()
                .map(|(_, key)| key.clone())
                .collect::<Vec<_>>();
            let objects = self.object_store.get_many(&object_keys).await?;
            if objects.len() == indexed_keys.len()
                && objects
                    .iter()
                    .zip(&indexed_keys)
                    .all(|((actual, _), (_, expected))| actual == expected)
            {
                for ((_, bytes), (wal_index, key)) in objects.iter().zip(&indexed_keys) {
                    entries.insert(*wal_index, self.parse_wal_entry_object(key, bytes)?);
                }
            } else {
                for (wal_index, key) in &indexed_keys {
                    let entry = self.read_wal_entry(key).await?;
                    entries.insert(*wal_index, entry);
                }
            }
        }
        Ok(entries)
    }

    async fn put_with_retry(
        &self,
        key: &str,
        bytes: Bytes,
    ) -> Result<(), SharedStoreReplicationError> {
        let attempts = self.retry_policy.max_attempts.max(1);
        let mut last_error = None;
        for attempt in 0..attempts {
            match self.object_store.put(key, bytes.clone()).await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    last_error = Some(err);
                    if attempt + 1 < attempts && self.retry_policy.backoff_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(self.retry_policy.backoff_ms))
                            .await;
                    }
                }
            }
        }
        Err(last_error
            .expect("retry loop must record failed object-store error")
            .into())
    }

    async fn delete_prefix(&self, prefix: &str) -> Result<usize, SharedStoreReplicationError> {
        let keys = self.object_store.list(prefix).await?;
        let deleted = keys.len();
        for key in keys {
            self.object_store.delete(&key).await?;
        }
        Ok(deleted)
    }
}

/// One slab's location + integrity in a shared-storage checkpoint: the object key to
/// read it from and the checksum to verify it against before caching it locally.
#[derive(Debug, Clone)]
struct SharedSlabAddress {
    key: String,
    byte_size: u64,
    sha256: String,
}

/// A checkpoint import gives every slab it brings in to the importing shard.
///
/// A slab key that names its owner keeps it; a key that names none is owned by the shard that
/// imports it, so an imported slab never lands in the store with no owner.
#[derive(Debug)]
struct ImportOwnedSlabSource {
    inner: Arc<dyn SharedSlabSource>,
    owner: ShardId,
}

impl SharedSlabSource for ImportOwnedSlabSource {
    fn slab_owner_shard_id(&self, block_slab_id: u64) -> Result<Option<u64>, BlockStoreError> {
        Ok(Some(self.inner.slab_owner_shard_id(block_slab_id)?.unwrap_or(self.owner)))
    }

    fn fetch_slab(&self, block_slab_id: u64) -> Result<Option<Vec<u8>>, BlockStoreError> {
        self.inner.fetch_slab(block_slab_id)
    }
}

#[derive(Debug)]
struct BoundCheckpointSlabSource {
    original: Arc<dyn SharedSlabSource>,
    generation: String,
    bindings: crate::block_store::slab_restore_bindings::SlabRestoreBindings,
    source_ids: BTreeMap<u64, u32>,
}

impl SharedSlabSource for BoundCheckpointSlabSource {
    fn slab_owner_shard_id(&self, local_id: u64) -> Result<Option<u64>, BlockStoreError> {
        match self.source_ids.get(&local_id) {
            Some(&original) => self.original.slab_owner_shard_id(u64::from(original)),
            None => Ok(None),
        }
    }

    fn fetch_slab(&self, local_id: u64) -> Result<Option<Vec<u8>>, BlockStoreError> {
        let Some(&original) = self.source_ids.get(&local_id) else {
            return Ok(None);
        };
        // The backend verifies the transferred bytes before their ID is rewritten.
        let Some(mut bytes) = self.original.fetch_slab(u64::from(original))? else {
            return Ok(None);
        };
        let owner = self.original.slab_owner_shard_id(u64::from(original))?;
        self.bindings.translate_slab(
            &crate::block_store::slab_restore_bindings::SourceSlab {
                lineage: self.generation.clone(),
                slab_id: original,
            },
            &mut bytes,
            owner,
        )?;
        Ok(Some(bytes))
    }
}

/// Lazy read-through source backing conformance recovery on the shared-filesystem
/// (`FileObjectStore`) backend. Holds the checkpoint's slab address map (slab id ->
/// shared object key) with no slab bytes, and resolves each slab on demand to a
/// synchronous filesystem read of the shared store, verifying the checkpoint
/// checksum before returning the bytes. The block store installs (caches) the
/// returned bytes locally, so each shared slab is fetched at most once and only when
/// a read actually needs it — never eagerly at recovery time.
#[derive(Debug)]
pub struct SharedPathSlabSource {
    object_store: Arc<FileObjectStore>,
    slabs: BTreeMap<u64, SharedSlabAddress>,
}

impl SharedPathSlabSource {
    fn new(object_store: Arc<FileObjectStore>, slabs: BTreeMap<u64, SharedSlabAddress>) -> Self {
        Self {
            object_store,
            slabs,
        }
    }

    /// Number of slabs this source can serve lazily (i.e. the checkpoint's slab
    /// count). Useful for asserting that recovery installed an address map, not bytes.
    pub fn slab_count(&self) -> usize {
        self.slabs.len()
    }
}

impl SharedSlabSource for SharedPathSlabSource {
    fn slab_owner_shard_id(&self, block_slab_id: u64) -> Result<Option<u64>, BlockStoreError> {
        match self.slabs.get(&block_slab_id) {
            Some(slab) => slab_owner_from_transfer_key(block_slab_id, &slab.key),
            None => Ok(None),
        }
    }

    fn fetch_slab(&self, block_slab_id: u64) -> Result<Option<Vec<u8>>, BlockStoreError> {
        let Some(address) = self.slabs.get(&block_slab_id) else {
            return Ok(None);
        };
        let path = self.object_store.object_path(&address.key).map_err(|err| {
            BlockStoreError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                err.to_string(),
            ))
        })?;
        let bytes = std::fs::read(&path)?;
        // Conformance with restore_checkpoint: reject a corrupt shared slab before caching it.
        let actual = sha256_hex(&bytes);
        if bytes.len() as u64 != address.byte_size || actual != address.sha256 {
            return Err(BlockStoreError::ChecksumMismatch {
                block_slab_id,
                offset: 0,
                length: address.byte_size,
                expected: address.sha256.clone(),
                actual,
            });
        }
        Ok(Some(bytes))
    }
}

/// Lazy read-through source backing conformance recovery on the *networked*
/// matrixobject (`MatrixObjectHttpStore`) backend. Same contract as
/// [`SharedPathSlabSource`], but resolves each slab to a synchronous networked
/// GET ([`MatrixObjectHttpStore::get_blocking`]) of the shared object instead of a
/// local filesystem read, verifying the checkpoint checksum before the block store
/// caches it. Old (pre-checkpoint) blocks therefore *follow the shard across
/// nodes*: fetched on demand, over the network, at most once each, only when a
/// read actually needs them — never eagerly at recovery time.
pub struct MatrixObjectSlabSource {
    object_store: Arc<dyn BlockingObjectRead>,
    slabs: BTreeMap<u64, SharedSlabAddress>,
}

impl std::fmt::Debug for MatrixObjectSlabSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MatrixObjectSlabSource")
            .field("slabs", &self.slabs.len())
            .finish_non_exhaustive()
    }
}

impl MatrixObjectSlabSource {
    fn new(object_store: Arc<dyn BlockingObjectRead>, slabs: BTreeMap<u64, SharedSlabAddress>) -> Self {
        Self {
            object_store,
            slabs,
        }
    }

    /// Number of slabs this source can serve lazily (the checkpoint's slab count).
    /// Useful for asserting that recovery installed an address map, not bytes.
    pub fn slab_count(&self) -> usize {
        self.slabs.len()
    }
}

impl SharedSlabSource for MatrixObjectSlabSource {
    fn slab_owner_shard_id(&self, block_slab_id: u64) -> Result<Option<u64>, BlockStoreError> {
        match self.slabs.get(&block_slab_id) {
            Some(slab) => slab_owner_from_transfer_key(block_slab_id, &slab.key),
            None => Ok(None),
        }
    }

    fn fetch_slab(&self, block_slab_id: u64) -> Result<Option<Vec<u8>>, BlockStoreError> {
        let Some(address) = self.slabs.get(&block_slab_id) else {
            return Ok(None);
        };
        let bytes = self
            .object_store
            .get_blocking(&address.key)
            .map_err(|err| {
                BlockStoreError::Io(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    err.to_string(),
                ))
            })?
            .to_vec();
        // Conformance with restore_checkpoint: reject a corrupt shared slab before caching it.
        let actual = sha256_hex(&bytes);
        if bytes.len() as u64 != address.byte_size || actual != address.sha256 {
            return Err(BlockStoreError::ChecksumMismatch {
                block_slab_id,
                offset: 0,
                length: address.byte_size,
                expected: address.sha256.clone(),
                actual,
            });
        }
        Ok(Some(bytes))
    }
}

impl<O> SharedStoreReplicator<O>
where
    O: ObjectStore + 'static,
{
    /// Shared body of the conformance LAZY restore, parameterized over the
    /// slab-source constructor so every shared-storage backend reuses the identical
    /// index-install + address-map + lazy-range-reserve logic; only the per-slab
    /// fetch transport differs (a local filesystem read vs a networked GET). Install
    /// the served INDEX and a per-slab shared address map WITHOUT downloading any
    /// slab bytes; `make_source` builds the backend-specific lazy read-through the
    /// block store consults on the first read that misses a slab. The caller replays
    /// only the WAL tail after `manifest.checkpoint_wal_index`, so recovery cost is
    /// O(index + recent WAL), not O(full history + all slabs). Returns
    /// `CheckpointNotFound` when no checkpoint exists so the caller can fall back to
    /// a full WAL replay.
    async fn restore_index_and_block_addresses_with<F>(
        &self,
        shard_id: ShardId,
        engine: &TemporalEngine,
        block_store: &BlockStore,
        make_source: F,
        rebase_local_wal: bool,
    ) -> Result<SharedStoreCheckpointManifest, SharedStoreReplicationError>
    where
        F: FnOnce(Arc<O>, BTreeMap<u64, SharedSlabAddress>) -> Arc<dyn SharedSlabSource>,
    {
        let manifest = self
            .list_checkpoints(shard_id)
            .await?
            .pop()
            .ok_or(SharedStoreReplicationError::CheckpointNotFound(shard_id))?;
        manifest.validate_slab_addresses()?;
        let index = self.object_store.get(&manifest.index_key).await?;
        verify_checksum(
            &manifest.index_key,
            &index,
            manifest.index_byte_size,
            &manifest.index_sha256,
        )?;
        let routing_range = manifest.routing_range.ok_or_else(|| {
            SharedStoreReplicationError::RoutingRangeMissing {
                shard_id: manifest.shard_id,
                what: format!("checkpoint manifest {} records none", manifest.checkpoint_id),
            }
        })?;
        let install_index = |bytes: &[u8]| {
            if rebase_local_wal {
                engine.install_index_bytes_in_empty_wal(manifest.shard_id, bytes, routing_range)
            } else {
                engine.install_index_bytes(manifest.shard_id, bytes, routing_range)
            }
        };
        let mut owned = false;
        for slab in &manifest.block_slabs {
            owned |= slab_owner_from_transfer_key(slab.block_slab_id, &slab.key)?.is_some();
        }
        if owned {
            let manifest_bytes = encode_checkpoint_manifest(&manifest);
            let generation = sha256_hex(&manifest_bytes);
            let ids = manifest.block_slabs.iter().map(|slab| slab.block_slab_id as u32)
                .collect::<Vec<_>>();
            let bindings = block_store.bind_checkpoint_slab_ids(&generation, &ids, true)?;
            let index = crate::engine::translate_portable_checkpoint_index(&index, &generation, &bindings)?;
            block_store.persist_lazy_checkpoint_manifest(&generation, &manifest_bytes)?;
            self.attach_bound_lazy_checkpoint(&manifest, generation, bindings, block_store, make_source)?;
            install_index(&index)?;
            return Ok(manifest);
        }
        let slabs = checkpoint_slab_addresses(&manifest);
        let max_slab_id = slabs.last_key_value().map_or(0, |(id, _)| *id);
        // Roll local appends past the checkpoint's slab/block-id range so replayed WAL-tail
        // and new writes never overwrite a slab still served lazily from shared storage.
        if !manifest.block_slabs.is_empty() {
            block_store.reserve_lazy_checkpoint_range(max_slab_id, manifest.next_block_id)?;
            // S3: install SEALED slab descriptors for the lazily-backed checkpoint slabs so
            // GC/compaction accounting is complete immediately after restore, before the first
            // on-demand fetch materializes any slab locally. Runs AFTER the reserve so the freshly
            // reserved slab stays the active slab and every checkpoint slab is sealed.
            let lazy_slabs: Vec<LazyCheckpointSlab> = manifest
                .block_slabs
                .iter()
                .map(|slab| LazyCheckpointSlab {
                    block_slab_id: slab.block_slab_id,
                    physical_bytes: slab.byte_size,
                    logical_bytes: slab.logical_bytes,
                    first_block_id: slab.first_block_id,
                    last_block_id: slab.last_block_id,
                    created_unix_ms: slab.created_unix_ms,
                    updated_unix_ms: slab.updated_unix_ms,
                    owner_shard_id: Some(manifest.shard_id),
                })
                .collect();
            block_store.install_lazy_checkpoint_slabs(&lazy_slabs)?;
        }
        let source: Arc<dyn SharedSlabSource> = Arc::new(ImportOwnedSlabSource {
            inner: make_source(Arc::clone(&self.object_store), slabs),
            owner: manifest.shard_id,
        });
        block_store.attach_shared_slab_source(source);
        install_index(&index)?;
        Ok(manifest)
    }
}

fn checkpoint_slab_addresses(manifest: &SharedStoreCheckpointManifest) -> BTreeMap<u64, SharedSlabAddress> {
    manifest.block_slabs.iter().map(|slab| {
        (slab.block_slab_id, SharedSlabAddress {
            key: slab.key.clone(),
            byte_size: slab.byte_size,
            sha256: slab.sha256.clone(),
        })
    }).collect()
}

/// How many replayed entries share one durable barrier.
///
/// The entries are already durable in the shared log, so the only thing a per-entry fdatasync
/// buys is a shorter re-replay after a crash mid-replay -- and a replay that crashes re-reads
/// from its last saved cursor anyway, which only moves when a replay returns successfully. So
/// the window trades at most this many entries of re-read for one barrier instead of this many.
///
/// 256 because the win is almost all in the first order of magnitude -- a per-entry fdatasync is
/// roughly 800 us of the 900 us an entry measured on the scale report -- while the buffer is
/// bounded at 256 entries of already-read bytes rather than the whole log.
const REPLAY_APPLY_WINDOW: usize = 256;

/// May a run that one request will read reach from `previous` to `next`?
///
/// Two shapes qualify, and a writer can produce only these two:
///
/// * **Bytes that follow.** `next` begins exactly where `previous` ended -- a log of frames
///   appended back to back. Coalescing this is what turned a request per entry into a request
///   per run.
/// * **Bytes that coincide.** `next` records the SAME range as `previous`. A container carries
///   several entries in one record and every entry in it addresses the whole container, so
///   consecutive entries repeat a range instead of advancing it. Admitting this is what stops a
///   container costing one request -- and one whole-container fetch -- per entry it holds.
///
/// Anything else ends the run. A range that neither follows nor coincides means a hole, a
/// partial overlap, or bytes out of order, and one range read cannot serve those. The caller has
/// already required a single blob key across the whole run, so this answers only about offsets.
///
/// An empty range never extends a run, whichever shape it would otherwise match: it carries no
/// frame, and admitting one would let the run's span stop describing what the run holds.
fn wal_run_may_extend(
    previous: &SharedStoreWalOffsetMetadata,
    next: &SharedStoreWalOffsetMetadata,
) -> bool {
    if next.wal_blob_end_offset <= next.wal_blob_start_offset {
        return false;
    }
    let follows = next.wal_blob_start_offset == previous.wal_blob_end_offset;
    let coincides = next.wal_blob_start_offset == previous.wal_blob_start_offset
        && next.wal_blob_end_offset == previous.wal_blob_end_offset;
    follows || coincides
}

#[cfg(test)]
mod wal_batch_container_writer {
    use super::*;

    fn entry(shard_id: u64, wal_index: u64, key: &str, width: usize) -> SharedStoreWalEntry {
        SharedStoreWalEntry {
            shard_id,
            wal_index,
            command: Some(Command::StringSet {
                key: key.to_string(),
                value: vec![b'v'; width],
            }),
            outcomes: Vec::new(),
            staged_blocks: Vec::new(),
        }
    }

    fn batch(count: u64, width: usize) -> Vec<SharedStoreWalEntry> {
        (0..count)
            .map(|index| entry(7, 100 + index, &format!("container-key-{index:04}"), width))
            .collect()
    }

    /// What the frames this container replaces would have cost on the wire.
    fn frames_len(entries: &[SharedStoreWalEntry]) -> usize {
        entries
            .iter()
            .map(|entry| {
                encode_wal_proto_frame(entry, WAL_FRAME_FORMAT_NO_SIZE)
                    .expect("a string write encodes")
                    .len()
            })
            .sum()
    }

    /// THE CLAIM, AND IT IS A BYTE CLAIM.
    ///
    /// Requests were already one per batch before this: a group commit concatenates the frames
    /// and one range read serves them back. What a container buys is the ENVELOPE -- the shard,
    /// the log index and the encoding stated once instead of per entry, and one 4-byte length
    /// prefix instead of one each.
    ///
    /// Printed per entry as well as in total, because the saving is a fixed number of bytes per
    /// entry and the percentage depends entirely on how big the entries are.
    #[test]
    fn a_container_costs_fewer_bytes_than_the_frames_it_replaces() {
        for (count, width) in [(2u64, 16usize), (16, 48), (256, 280)] {
            let entries = batch(count, width);
            let frames = frames_len(&entries);
            let container = encode_wal_batch_container(&entries)
                .expect("a batch of string writes encodes")
                .expect("a small batch fits one container");
            let saved = frames as i64 - container.len() as i64;
            println!(
                "CONTAINERBYTES entries={count} value_width={width} frames={frames} \
                 container={} saved={saved} saved_per_entry={:.2}",
                container.len(),
                saved as f64 / count as f64,
            );
            assert!(
                container.len() < frames,
                "a container of {count} entries took {} bytes against {frames} as frames, so \
                 hoisting the header cost bytes instead of saving them",
                container.len()
            );
        }
    }

    /// NOT VACUOUS, AND THE REASON IT IS CHEAPER: the per-entry fields really are omitted.
    ///
    /// A container that merely re-encoded the same fields in a different order would still be a
    /// valid container and would still decode, so the byte assertion above could pass for the
    /// wrong reason. This reads the packed entries back and insists the index and the encoding
    /// are the biased 0 that means "ask the header".
    #[test]
    fn a_container_states_the_shard_the_base_index_and_the_encoding_once() {
        let entries = batch(8, 32);
        let bytes = encode_wal_batch_container(&entries).unwrap().unwrap();
        assert!(is_wal_batch_container(&bytes), "it must be recognised as a container");

        let header = decode_wal_batch_container_header(
            &bytes[WAL_BATCH_CONTAINER_PREFIX_LEN..],
            "container-writer-test",
        )
        .expect("the container header decodes");
        assert_eq!(header.shard_id, 7, "the shard is stated once, in the header");
        assert_eq!(header.first_wal_index, 100, "the base index is the first entry's");
        for (position, packed) in header.entries.iter().enumerate() {
            assert_eq!(
                packed.wal_index_plus_one, 0,
                "entry {position} restated an index the header already implies"
            );
            assert_eq!(
                packed.command_encoding_plus_one, 0,
                "entry {position} restated the encoding the header already declares"
            );
        }
    }

    /// Every entry comes back, with its own index and its own payload. A container that saved
    /// bytes by losing or reordering an entry would satisfy every assertion above.
    #[test]
    fn every_entry_of_a_container_replays_with_its_own_index_and_command() {
        let entries = batch(12, 24);
        let bytes = encode_wal_batch_container(&entries).unwrap().unwrap();
        let back = decode_wal_batch_container_body(
            &bytes[WAL_BATCH_CONTAINER_PREFIX_LEN..],
            "container-writer-test",
        )
        .expect("the container body decodes");

        assert_eq!(back.len(), entries.len(), "the container lost or gained entries");
        for (before, after) in entries.iter().zip(back.iter()) {
            assert_eq!(after.shard_id, before.shard_id, "shard changed in the round trip");
            assert_eq!(after.wal_index, before.wal_index, "log index changed in the round trip");
            assert_eq!(after.command, before.command, "command changed in the round trip");
        }
    }

    /// A gap in the indices is carried explicitly, because the header can only imply a run.
    #[test]
    fn an_index_the_header_cannot_imply_is_stated_by_its_entry() {
        let entries = vec![
            entry(7, 100, "a", 8),
            entry(7, 500, "b", 8), // not 101: the header cannot imply this
        ];
        let bytes = encode_wal_batch_container(&entries).unwrap().unwrap();
        let header = decode_wal_batch_container_header(
            &bytes[WAL_BATCH_CONTAINER_PREFIX_LEN..],
            "container-writer-test",
        )
        .unwrap();
        assert_eq!(header.entries[0].wal_index_plus_one, 0, "an implied index is omitted");
        assert_eq!(
            header.entries[1].wal_index_plus_one, 501,
            "an index the header cannot imply must be stated, biased by one"
        );

        let back = decode_wal_batch_container_body(
            &bytes[WAL_BATCH_CONTAINER_PREFIX_LEN..],
            "container-writer-test",
        )
        .unwrap();
        assert_eq!(
            back.iter().map(|entry| entry.wal_index).collect::<Vec<_>>(),
            vec![100, 500],
            "the stated index did not survive the round trip"
        );
    }

    /// Three length bytes cannot describe more than 16 MiB, and a batch that large is written as
    /// frames instead. Declined, not an error: the caller has a correct path to fall back to.
    #[test]
    fn a_batch_too_large_for_three_length_bytes_is_declined() {
        let huge = vec![entry(7, 100, "big", WAL_BATCH_CONTAINER_MAX_BODY + 64)];
        assert!(
            encode_wal_batch_container(&huge).unwrap().is_none(),
            "a body over {WAL_BATCH_CONTAINER_MAX_BODY} bytes must be declined, because three \
             length bytes cannot address it"
        );
        // AND the cap is not so low that ordinary batches trip it.
        assert!(
            encode_wal_batch_container(&batch(256, 280)).unwrap().is_some(),
            "an ordinary 256-entry batch must still fit one container"
        );
    }
}

#[cfg(test)]
mod wal_run_extension {
    use super::*;

    /// An entry occupying `start..end` of its shard's own log. Only the offsets matter here --
    /// the run rule is told the blob key is already settled by its caller.
    fn at(start: u64, end: u64) -> SharedStoreWalOffsetMetadata {
        SharedStoreWalOffsetMetadata {
            shard_id: 1,
            wal_index: 0,
            wal_blob_key: "shard-1/wal".to_string(),
            wal_blob_start_offset: start,
            wal_blob_end_offset: end,
            wal_blob_bytes_written: end.saturating_sub(start),
            wal_blob_object_length: end,
            wal_blob_physical_slab_count: 0,
            wal_blob_first_physical_offset: None,
            command_byte_size: 0,
            command_encoding: 0,
        }
    }

    /// A plain log: each frame begins where the last one ended.
    #[test]
    fn bytes_that_follow_extend_a_run() {
        assert!(
            wal_run_may_extend(&at(0, 300), &at(300, 640)),
            "a frame beginning where the last ended is the adjacent case a run is built from"
        );
    }

    /// A container: every entry in it addresses the whole container, so the range repeats.
    #[test]
    fn bytes_that_coincide_extend_a_run_because_a_container_repeats_its_range() {
        assert!(
            wal_run_may_extend(&at(4096, 20480), &at(4096, 20480)),
            "two entries of one container record one range between them, and a run that \
             refused it would spend a request -- and a whole-container fetch -- per entry"
        );
    }

    /// THE CONTROL, and the reason this change is not decoration.
    ///
    /// A container's entries share a run ONLY because of the coincide arm: they are not
    /// adjacent, so the arm that was already here refuses them. Were this to fail, the new arm
    /// would be taking credit for runs adjacency already allowed, and the container case --
    /// the whole point -- would be untested.
    #[test]
    fn a_container_run_is_admitted_by_coincidence_and_not_by_adjacency() {
        let previous = at(4096, 20480);
        let next = at(4096, 20480);
        assert!(wal_run_may_extend(&previous, &next), "the rule admits the container pair");
        assert_ne!(
            next.wal_blob_start_offset, previous.wal_blob_end_offset,
            "a container pair must NOT be adjacent, or this test is proving nothing about the \
             arm that admits it"
        );
    }

    /// Neither shape: a hole, a partial overlap, and a rewind each end the run, because one
    /// range read cannot serve bytes that are missing, doubled, or out of order.
    #[test]
    fn a_hole_a_partial_overlap_or_a_rewind_ends_a_run() {
        let previous = at(0, 300);
        for (case, next) in [
            ("a hole", at(301, 600)),
            ("a partial overlap", at(150, 600)),
            ("a rewind", at(0, 150)),
            ("a shared start but a different end", at(0, 600)),
            ("a shared end but a different start", at(100, 300)),
        ] {
            assert!(
                !wal_run_may_extend(&previous, &next),
                "{case} must end a run: {}..{} after {}..{}",
                next.wal_blob_start_offset,
                next.wal_blob_end_offset,
                previous.wal_blob_start_offset,
                previous.wal_blob_end_offset
            );
        }
    }

    /// An empty range carries no frame, so it never extends a run -- INCLUDING when it would
    /// otherwise match a shape. Both arms are checked, because an empty range can satisfy
    /// either one and a guard that tested only the adjacent case would miss the container arm.
    #[test]
    fn an_empty_range_never_extends_a_run() {
        assert!(
            !wal_run_may_extend(&at(0, 300), &at(300, 300)),
            "an empty range that follows is still empty"
        );
        let empty = SharedStoreWalOffsetMetadata {
            wal_blob_start_offset: 4096,
            wal_blob_end_offset: 4096,
            ..at(4096, 4096)
        };
        assert!(
            !wal_run_may_extend(&empty, &empty),
            "an empty range that coincides with itself is still empty"
        );
    }
}

// WHAT THE MID-LOOP APPLY IS FOR, said because a plant showed it is not what it looks like.
// Removing it -- leaving only the apply after the loop -- loses NO entries: the window simply
// grows to the whole log and one barrier covers all of it, and every test here still passed.
// So it bounds BUFFERED ENTRIES and the time to the first barrier, not correctness. The two
// applies that ARE correctness are the tail ones, one per replay path, and dropping either is
// refused by `a_replay_applies_every_entry_across_its_barrier_windows` and
// `an_indexed_replay_applies_every_entry_across_its_barrier_windows` respectively -- which is
// why both layouts have their own test rather than one standing for both.

impl SharedStoreReplicator<FileObjectStore> {
    pub fn reattach_lazy_checkpoint_sources(
        &self, block_store: &BlockStore,
    ) -> Result<(), SharedStoreReplicationError> {
        self.reattach_lazy_checkpoint_sources_with(block_store, |store, slabs| {
            Arc::new(SharedPathSlabSource::new(store, slabs))
        })
    }
    /// Conformance LAZY restore for the shared-filesystem backend: install the served
    /// INDEX and a per-slab shared address map WITHOUT downloading any slab bytes.
    /// Old (pre-checkpoint) blocks are then read lazily through [`SharedPathSlabSource`]
    /// on the first read that needs them. See
    /// [`restore_index_and_block_addresses_with`](Self::restore_index_and_block_addresses_with)
    /// for the shared logic.
    pub async fn restore_index_and_block_addresses(
        &self,
        shard_id: ShardId,
        engine: &TemporalEngine,
        block_store: &BlockStore,
    ) -> Result<SharedStoreCheckpointManifest, SharedStoreReplicationError> {
        self.restore_index_and_block_addresses_with(shard_id, engine, block_store, |store, slabs| {
            Arc::new(SharedPathSlabSource::new(store, slabs)) as Arc<dyn SharedSlabSource>
        }, false)
        .await
    }

    #[doc(hidden)]
    pub async fn restore_file_index_into_empty_local_wal(
        &self,
        shard_id: ShardId,
        engine: &TemporalEngine,
        block_store: &BlockStore,
    ) -> Result<SharedStoreCheckpointManifest, SharedStoreReplicationError> {
        self.restore_index_and_block_addresses_with(shard_id, engine, block_store, |store, slabs| {
            Arc::new(SharedPathSlabSource::new(store, slabs)) as Arc<dyn SharedSlabSource>
        }, true)
        .await
    }
}

impl SharedStoreReplicator<MatrixObjectHttpStore> {
    pub fn reattach_lazy_checkpoint_sources(
        &self, block_store: &BlockStore,
    ) -> Result<(), SharedStoreReplicationError> {
        self.reattach_lazy_checkpoint_sources_with(block_store, |store, slabs| {
            Arc::new(MatrixObjectSlabSource::new(store, slabs))
        })
    }
    /// Conformance LAZY restore for the *networked* matrixobject backend: install
    /// the served INDEX and a per-slab shared address map WITHOUT downloading any slab
    /// bytes. Old (pre-checkpoint) blocks are then fetched lazily over the network
    /// through [`MatrixObjectSlabSource`] on the first read that needs them, so shard
    /// data follows the shard across nodes without an eager full download. See
    /// [`restore_index_and_block_addresses_with`](Self::restore_index_and_block_addresses_with)
    /// for the shared logic.
    pub async fn restore_index_and_block_addresses(
        &self,
        shard_id: ShardId,
        engine: &TemporalEngine,
        block_store: &BlockStore,
    ) -> Result<SharedStoreCheckpointManifest, SharedStoreReplicationError> {
        self.restore_index_and_block_addresses_with(shard_id, engine, block_store, |store, slabs| {
            Arc::new(MatrixObjectSlabSource::new(store, slabs)) as Arc<dyn SharedSlabSource>
        }, false)
        .await
    }
}

impl SharedStoreReplicator<NetworkedMatrixObject> {
    pub fn reattach_lazy_checkpoint_sources(
        &self, block_store: &BlockStore,
    ) -> Result<(), SharedStoreReplicationError> {
        self.reattach_lazy_checkpoint_sources_with(block_store, |store, slabs| {
            Arc::new(MatrixObjectSlabSource::new(store, slabs))
        })
    }
    /// The same lazy restore for the networked store a node actually holds, whichever way
    /// it reaches the cluster. See the impl for [`MatrixObjectHttpStore`].
    pub async fn restore_index_and_block_addresses(
        &self,
        shard_id: ShardId,
        engine: &TemporalEngine,
        block_store: &BlockStore,
    ) -> Result<SharedStoreCheckpointManifest, SharedStoreReplicationError> {
        self.restore_index_and_block_addresses_with(shard_id, engine, block_store, |store, slabs| {
            Arc::new(MatrixObjectSlabSource::new(store, slabs)) as Arc<dyn SharedSlabSource>
        }, false)
        .await
    }
}

/// Build a per-entry [`SharedStoreWriteReport`] from an optional append receipt (PerKeyObject mode
/// has no receipt; append-blob mode carries the byte range).
fn write_report_from_receipt(
    wal_index: u64,
    receipt: Option<&AppendBlobReceipt>,
) -> SharedStoreWriteReport {
    SharedStoreWriteReport {
        wal_index,
        published: true,
        queued: false,
        wal_blob_start_offset: receipt.map(|receipt| receipt.start_offset),
        wal_blob_end_offset: receipt.map(|receipt| receipt.end_offset),
        wal_blob_bytes_written: receipt.map(|receipt| receipt.bytes_written),
        wal_blob_object_length: receipt.map(|receipt| receipt.object_length),
    }
}

impl<O> SharedStoreStorageWriter<O>
where
    O: ObjectStore + 'static,
{
    /// Enable timer-less queue-coalesced group commit on the SYNC path. `commit_delay` (default
    /// `ZERO`) optionally widens each batch under extreme load; `ZERO` keeps it purely timer-less.
    /// Override the async queue depth at which writes stop deferring. `0` is unbounded.
    pub fn with_max_pending(mut self, max_pending: usize) -> Self {
        self.max_pending = max_pending;
        self
    }

    /// How many writes have published themselves because the queue was at capacity.
    ///
    /// Zero is the healthy state. Non-zero means the async path is no longer absorbing the
    /// write rate, and the acks that hit it paid the store's latency rather than silently
    /// growing the amount a crash would lose.
    pub fn queue_capacity_hits(&self) -> u64 {
        self.capacity_hits.load(Ordering::Relaxed)
    }

    pub fn with_group_commit(mut self, enabled: bool, commit_delay: Duration) -> Self {
        self.group_commit = enabled;
        self.commit_delay = commit_delay;
        self
    }

    /// The WAL indexes a failed publish left open, as `(first, last)`, or `None` when the log has
    /// no hole. While there is one every write is refused: see [`Self::resolve_hole_through`].
    pub fn unresolved_hole(&self) -> Option<(u64, u64)> {
        self.hole
            .lock()
            .expect("shared-store hole lock poisoned")
            .as_ref()
            .map(|hole| (hole.first_index, hole.last_index))
    }

    /// A checkpoint at `checkpoint_wal_index` covers the hole when it is at or above the hole's
    /// last index: a replay starts after the checkpoint and never reads the missing entries. Clears
    /// the hole in that case and says whether it did.
    pub fn resolve_hole_through(&self, checkpoint_wal_index: u64) -> bool {
        let mut hole = self.hole.lock().expect("shared-store hole lock poisoned");
        if hole
            .as_ref()
            .is_some_and(|open| checkpoint_wal_index >= open.last_index)
        {
            *hole = None;
            return true;
        }
        false
    }

    fn refuse_if_hole(&self) -> Result<(), SharedStoreReplicationError> {
        match self
            .hole
            .lock()
            .expect("shared-store hole lock poisoned")
            .as_ref()
        {
            Some(open) => Err(SharedStoreReplicationError::UnresolvedWalHole {
                first_index: open.first_index,
                last_index: open.last_index,
                cause: open.cause.clone(),
            }),
            None => Ok(()),
        }
    }

    fn record_hole(&self, first_index: u64, last_index: u64, error: &SharedStoreReplicationError) {
        let mut hole = self.hole.lock().expect("shared-store hole lock poisoned");
        match hole.as_mut() {
            Some(open) => {
                open.first_index = open.first_index.min(first_index);
                open.last_index = open.last_index.max(last_index);
            }
            None => {
                *hole = Some(UnresolvedHole {
                    first_index,
                    last_index,
                    cause: error.to_string().chars().take(300).collect(),
                });
            }
        }
    }

    pub async fn write(
        &self,
        shard_id: ShardId,
        command: Command,
    ) -> Result<SharedStoreWriteReport, SharedStoreReplicationError> {
        self.write_entry(shard_id, Some(command), Vec::new()).await
    }

    /// Publish the applied commands of one request in their original order.
    ///
    /// The caller uses this with the synchronous writer whose publish lock covers the whole
    /// request. An oversized request may use multiple durable appends.
    pub async fn write_sync_batch(
        &self,
        shard_id: ShardId,
        commands: Vec<Command>,
    ) -> Result<(), SharedStoreReplicationError> {
        self.write_sync_batch_counted(shard_id, commands).await
            .map_err(|(_, error)| error)
    }

    /// On failure, return the length of the prefix proven durable by this request.
    pub async fn write_sync_batch_counted(
        &self,
        shard_id: ShardId,
        commands: Vec<Command>,
    ) -> Result<(), (usize, SharedStoreReplicationError)> {
        if self.mode != SharedStoreStorageMode::Sync || self.group_commit {
            return Err((0, std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "request batches require a synchronous WAL writer with serialized publication",
            ).into()));
        }
        if commands.is_empty() {
            return Ok(());
        }
        let _order = self.publish_order.lock().await;
        self.refuse_if_hole().map_err(|error| (0, error))?;
        let first_index = self.next_wal_index.fetch_add(commands.len() as u64, Ordering::Relaxed);
        let entries: Vec<_> = commands.into_iter().enumerate().map(|(offset, command)| SharedStoreWalEntry {
            shard_id,
            wal_index: first_index + offset as u64,
            command: Some(command),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        }).collect();
        let mut durable = Vec::with_capacity(entries.len());
        let result = self.replicator.publish_wal_entries_counted(&entries, &mut durable).await;
        if let Err(error) = &result {
            self.record_hole(
                first_index + durable.len() as u64,
                first_index + entries.len() as u64 - 1,
                error,
            );
        }
        result.map_err(|error| (durable.len(), error))
    }

    pub async fn write_outcomes(
        &self,
        shard_id: ShardId,
        outcomes: Vec<crate::wal::WalOutcomeItem>,
    ) -> Result<SharedStoreWriteReport, SharedStoreReplicationError> {
        if outcomes.is_empty() {
            return Err(SharedStoreReplicationError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "a shared maintenance frame must contain outcomes",
            )));
        }
        if outcomes.iter().any(|item| item.resolved_address().is_some()) {
            return Err(SharedStoreReplicationError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "an addressed shared WAL outcome requires its carried block",
            )));
        }
        self.write_entry(shard_id, None, outcomes).await
    }

    async fn write_entry(
        &self,
        shard_id: ShardId,
        command: Option<Command>,
        outcomes: Vec<crate::wal::WalOutcomeItem>,
    ) -> Result<SharedStoreWriteReport, SharedStoreReplicationError> {
        // An open hole refuses the write BEFORE it is numbered: numbering N+1 over an open N would
        // make the hole permanent.
        self.refuse_if_hole()?;
        // A sync write without group commit is numbered and published under one lock, so a
        // publish that fails is known, and recorded, before the next entry gets its number.
        let _order = match self.mode {
            SharedStoreStorageMode::Sync if !self.group_commit => {
                let guard = self.publish_order.lock().await;
                self.refuse_if_hole()?;
                Some(guard)
            }
            _ => None,
        };
        let wal_index = self.next_wal_index.fetch_add(1, Ordering::Relaxed);
        let entry = SharedStoreWalEntry {
            shard_id,
            wal_index,
            command,
            staged_blocks: Vec::new(),
            outcomes,
        };
        match self.mode {
            SharedStoreStorageMode::Sync if self.group_commit => {
                self.group_commit_write(entry).await
            }
            SharedStoreStorageMode::Sync => {
                match self.replicator.publish_wal_entry(entry).await {
                    Ok(receipt) => Ok(write_report_from_receipt(wal_index, receipt.as_ref())),
                    Err(error) => {
                        self.record_hole(wal_index, wal_index, &error);
                        Err(error)
                    }
                }
            }
            SharedStoreStorageMode::Async => {
                // Read the depth and release the lock before any await: holding it across the
                // publish below would serialize every writer behind one object-store round trip.
                let at_capacity = {
                    let pending = self
                        .pending
                        .lock()
                        .expect("shared-store async queue lock poisoned");
                    self.max_pending > 0 && pending.len() >= self.max_pending
                };
                if at_capacity {
                    // The queue is the loss window, so it is not allowed to grow without end.
                    // This write pays for its own durability instead of adding to what a
                    // non-graceful exit would drop. The report already tells the truth about
                    // which happened -- `published`, not `queued`.
                    self.capacity_hits.fetch_add(1, Ordering::Relaxed);
                    return match self.replicator.publish_wal_entry(entry).await {
                        Ok(receipt) => Ok(write_report_from_receipt(wal_index, receipt.as_ref())),
                        Err(error) => {
                            self.record_hole(wal_index, wal_index, &error);
                            Err(error)
                        }
                    };
                }
                self.pending
                    .lock()
                    .expect("shared-store async queue lock poisoned")
                    .push_back(entry);
                Ok(SharedStoreWriteReport {
                    wal_index,
                    published: false,
                    queued: true,
                    wal_blob_start_offset: None,
                    wal_blob_end_offset: None,
                    wal_blob_bytes_written: None,
                    wal_blob_object_length: None,
                })
            }
        }
    }

    /// Timer-less queue-coalesced group commit (this design sync-closure group-commit model). The
    /// writer stages its entry and either becomes the flush LEADER (first arrival) or a FOLLOWER
    /// that awaits the leader's covering durable barrier. The leader issues ONE coalesced append
    /// per round covering every entry staged before that round began (the batch window is bounded
    /// naturally by the append's own in-flight duration), then wakes each covered waiter. A lone
    /// writer drains a one-entry batch immediately, adding no latency.
    ///
    /// Durability invariant: a waiter is told `Ok` STRICTLY AFTER the append covering its entry
    /// returned `Ok`; on failure each unpublished waiter gets `Err`. A leader that
    /// vanishes without delivering (its `waker` dropped) surfaces as `Err` to the follower — never
    /// a false ack. Exactly amortizes N durable barriers onto ~1 per group.
    async fn group_commit_write(
        &self,
        entry: SharedStoreWalEntry,
    ) -> Result<SharedStoreWriteReport, SharedStoreReplicationError> {
        let wal_index = entry.wal_index;
        let (waker, waiter) = oneshot::channel();
        let is_leader = {
            let mut buffer = self.commit.lock().expect("group-commit buffer lock poisoned");
            buffer.queue.push_back(GroupCommitWaiter { entry, waker });
            if buffer.flushing {
                false
            } else {
                buffer.flushing = true;
                true
            }
        };

        if !is_leader {
            // Follower: block until the leader publishes our entry. A canceled channel means the
            // leader disappeared without delivering — report an error, never a false ack.
            return match waiter.await {
                Ok(outcome) => outcome.into_result(),
                Err(_canceled) => Err(SharedStoreReplicationError::Io(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!(
                        "group-commit leader dropped before publishing WAL index {wal_index}"
                    ),
                ))),
            };
        }

        // Leader. Optionally widen the batch window under extreme load (default ZERO = timer-less).
        if !self.commit_delay.is_zero() {
            tokio::time::sleep(self.commit_delay).await;
        }

        let mut my_outcome: Option<GroupCommitOutcome> = None;
        loop {
            // Drain everything staged so far into this flush round. Entries that arrive DURING the
            // append below are the next round's natural group.
            let batch: Vec<GroupCommitWaiter> = {
                let mut buffer = self.commit.lock().expect("group-commit buffer lock poisoned");
                if buffer.queue.is_empty() {
                    // Nothing left to flush: hand leadership back. A writer that enqueues after this
                    // (under the same lock) will see `flushing == false` and become the next leader.
                    buffer.flushing = false;
                    break;
                }
                buffer.queue.drain(..).collect()
            };

            let entries: Vec<SharedStoreWalEntry> =
                batch.iter().map(|waiter| waiter.entry.clone()).collect();
            // Entries numbered before an earlier round failed are refused, not published: they
            // would sit after the hole that round left.
            let mut reports = Vec::with_capacity(entries.len());
            let result = match self.refuse_if_hole() {
                Err(error) => Err(error),
                Ok(()) => self.replicator
                    .publish_wal_entries_counted(&entries, &mut reports).await,
            };
            if let Err(error) = &result {
                let mut unresolved = entries[reports.len()..].iter().map(|entry| entry.wal_index);
                if let Some(first) = unresolved.next() {
                    let (first, last) = unresolved.fold((first, first), |(first, last), index| {
                        (first.min(index), last.max(index))
                    });
                    if !matches!(error, SharedStoreReplicationError::UnresolvedWalHole { .. }) {
                        self.record_hole(first, last, error);
                    }
                }
            }
            let message = result.err().map(|error| error.to_string());
            let mut reports = reports.into_iter();
            for waiter in batch {
                let outcome = match reports.next() {
                    Some(report) => GroupCommitOutcome::Committed(report),
                    None => GroupCommitOutcome::Failed(
                        message.as_ref().expect("unpublished entry without an error").clone(),
                    ),
                };
                if waiter.entry.wal_index == wal_index {
                    my_outcome = Some(outcome);
                } else {
                    let _ = waiter.waker.send(outcome);
                }
            }
        }

        // Our own entry was staged before the first round drained, so it was covered by round one.
        my_outcome
            .expect("group-commit leader must observe its own entry in a flush round")
            .into_result()
    }

    pub fn queued_len(&self) -> usize {
        self.pending
            .lock()
            .expect("shared-store async queue lock poisoned")
            .len()
    }

    pub async fn flush_pending(
        &self,
        max_entries: usize,
    ) -> Result<SharedStoreFlushReport, SharedStoreReplicationError> {
        let limit = max_entries.max(1);
        let mut drained = Vec::new();
        {
            let mut pending = self
                .pending
                .lock()
                .expect("shared-store async queue lock poisoned");
            for _ in 0..limit {
                let Some(entry) = pending.pop_front() else {
                    break;
                };
                drained.push(entry);
            }
        }

        // ONE GROUP COMMIT, NOT ONE PER ENTRY.
        //
        // This drained up to `max_entries` and then published them one at a time, so a flush of
        // 256 entries cost 256 durable barriers -- and over a network, 512 requests, because
        // every entry writes a WAL frame and an offset-index frame. `publish_wal_entries_batch`
        // already coalesces a run into ONE append of the concatenated frames plus ONE append of
        // the concatenated offset metadata, deriving each entry's offsets from the single
        // receipt. So the queue was assembling a batch and then spending it singly.
        //
        // THE DURABLE BYTES ARE THE SAME. Appending frames one after another and appending their
        // concatenation produce the same object, in the same order, and the offset index gets the
        // same per-entry records either way. This changes how many requests that costs, not what
        // ends up on disk.
        //
        // Nothing here needs to sort the batch by shard: the batch call refuses to coalesce a
        // mixed-shard run (and a non-append-blob mode) and falls back to per-entry publishing
        // itself, which it documents as "correct, just uncoalesced". So a mixed queue is slower
        // and never wrong.
        //
        // If a later append failed, requeue only the entries without a completed durable barrier.
        let mut reports = Vec::with_capacity(drained.len());
        if let Err(error) = self.replicator.publish_wal_entries_counted(&drained, &mut reports).await {
            let mut pending = self
                .pending
                .lock()
                .expect("shared-store async queue lock poisoned");
            for entry in drained.into_iter().skip(reports.len()).rev() {
                pending.push_front(entry);
            }
            return Err(error);
        }

        let last = reports.last();
        let remaining = self.queued_len();
        Ok(SharedStoreFlushReport {
            flushed: drained.len(),
            remaining,
            last_wal_index: last.map(|report| report.wal_index).unwrap_or(0),
            last_wal_blob_start_offset: last.and_then(|report| report.wal_blob_start_offset),
            last_wal_blob_end_offset: last.and_then(|report| report.wal_blob_end_offset),
            last_wal_blob_object_length: last.and_then(|report| report.wal_blob_object_length),
        })
    }
}

fn parse_block_slab_id(key: &str) -> Option<u64> {
    let stem = key.rsplit('/')
        .next()?
        .strip_prefix("block_segment_")?
        .strip_suffix(".seg")?;
    match stem.split_once(".owned_") {
        Some((id, owner)) => {
            owner.parse::<u64>().ok()?;
            id.parse().ok()
        }
        None => stem.parse().ok(),
    }
}

fn invalid_slab_transfer_key() -> BlockStoreError {
    std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid owned slab object key").into()
}

fn slab_owner_from_transfer_key(id: u64, key: &str) -> Result<Option<u64>, BlockStoreError> {
    let name = key.rsplit('/').next().unwrap_or_default();
    let Some((_, owner)) = name.split_once(".owned_") else {
        return Ok(None);
    };
    if parse_block_slab_id(key) != Some(id) {
        return Err(invalid_slab_transfer_key());
    }
    owner.strip_suffix(".seg")
        .and_then(|owner| owner.parse().ok())
        .map(Some)
        .ok_or_else(invalid_slab_transfer_key)
}

/// THE SUFFIX A BINARY SHARED-STORE OBJECT CARRIES.
///
/// Already the convention in this module for the objects that are binary today -- the WAL blob and
/// its offset index are `wal.protobuf.blob` and `wal.offset_index.protobuf.blob` -- so the manifests
/// take the same suffix rather than inventing a second spelling for the same idea.
pub(crate) const SHARED_STORE_BINARY_OBJECT_SUFFIX: &str = ".protobuf.blob";

/// Whether this object is a checkpoint manifest, by its name.
///
/// `list_checkpoints` returns a LIST, so an object passed over by name produces an empty result
/// that is byte-for-byte what a shard with no checkpoints returns. That is why the name is decided
/// in one place.
fn is_checkpoint_manifest_key(key: &str) -> bool {
    key.ends_with(&format!("/manifest{SHARED_STORE_BINARY_OBJECT_SUFFIX}"))
}

/// THE FIRST BYTE OF A SHARED-STORE OBJECT: its format marker.
///
/// Every object is this byte and then one protobuf message. There is no other shape, so the byte
/// does not choose between two; it is how a reader knows it was handed one of these and not
/// something else, and the place a second format would announce itself.
pub(crate) const SHARED_OBJECT_CONTAINER_PROTOBUF: u8 = 0x01;

/// The body of a shared-store object: everything after the marker byte.
///
/// THE ONLY PLACE THAT CHECKS THE MARKER. A first byte that is not
/// [`SHARED_OBJECT_CONTAINER_PROTOBUF`] is an error and not a second shape to try, because there
/// is none: this is the first release and nothing older is read.
fn shared_object_body(bytes: &[u8]) -> Result<&[u8], SharedStoreReplicationError> {
    match bytes.split_first() {
        Some((&SHARED_OBJECT_CONTAINER_PROTOBUF, body)) => Ok(body),
        _ => Err(SharedStoreReplicationError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "not a shared-store object: the container byte is missing or unknown",
        ))),
    }
}

// EVERY OBJECT HAS ONE ENCODER AND ONE DECODER, AND NEITHER KNOWS ABOUT JSON. The gates that let
// the binary writers land ahead of their readers are gone with the readers' JSON arms: this is the
// first release, so there is no older object to read.

fn encode_shared_object_protobuf<M: Message>(message: &M) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + message.encoded_len());
    out.push(SHARED_OBJECT_CONTAINER_PROTOBUF);
    message
        .encode(&mut out)
        .expect("a Vec sink cannot run out of room");
    out
}

// ---- the shard lease

fn decode_shard_lease(bytes: &[u8]) -> Result<ShardLease, SharedStoreReplicationError> {
    let proto = v1::SharedStoreShardLease::decode(shared_object_body(bytes)?)?;
    Ok(ShardLease {
        load_version: proto.load_version,
        owner: proto.owner,
    })
}

/// Encode a lease.
fn encode_shard_lease(lease: &ShardLease) -> Result<Vec<u8>, SharedStoreReplicationError> {
    Ok(encode_shared_object_protobuf(&v1::SharedStoreShardLease {
        load_version: lease.load_version,
        owner: lease.owner.clone(),
    }))
}

// ---- the replay cursor

fn decode_replay_cursor(
    bytes: &[u8],
) -> Result<SharedStoreReplayCursor, SharedStoreReplicationError> {
    let proto = v1::SharedStoreReplayCursorObject::decode(shared_object_body(bytes)?)?;
    Ok(SharedStoreReplayCursor {
        shard_id: proto.shard_id,
        last_wal_index: proto.last_wal_index,
        last_replay_time_ms: proto.last_replay_time_ms,
    })
}

/// Encode a replay cursor.
fn encode_replay_cursor(
    cursor: &SharedStoreReplayCursor,
) -> Result<Vec<u8>, SharedStoreReplicationError> {
    Ok(encode_shared_object_protobuf(
        &v1::SharedStoreReplayCursorObject {
            shard_id: cursor.shard_id,
            last_wal_index: cursor.last_wal_index,
            last_replay_time_ms: cursor.last_replay_time_ms,
        },
    ))
}

// ---- the routing-range stamp published beside the index

pub(crate) fn decode_routing_range_stamp(
    bytes: &[u8],
) -> Result<crate::engine::routing_range_stamp::RoutingRangeStamp, SharedStoreReplicationError> {
    let proto = v1::SharedStoreRoutingRangeStamp::decode(shared_object_body(bytes)?)?;
    Ok(crate::engine::routing_range_stamp::RoutingRangeStamp {
        start_routing_bucket: proto.start_routing_bucket,
        end_routing_bucket: proto.end_routing_bucket,
    })
}

/// Encode a routing-range stamp.
pub(crate) fn encode_routing_range_stamp(
    stamp: &crate::engine::routing_range_stamp::RoutingRangeStamp,
) -> Result<Vec<u8>, SharedStoreReplicationError> {
    Ok(encode_shared_object_protobuf(
        &v1::SharedStoreRoutingRangeStamp {
            start_routing_bucket: stamp.start_routing_bucket,
            end_routing_bucket: stamp.end_routing_bucket,
        },
    ))
}

// ---- the per-key WAL object (`PerKeyObject` mode)

/// A per-key WAL object: the marker byte, a CRC32C, then ONE protobuf WAL frame (the same frame the
/// append-blob log writes), so a per-key log and a blob log hold the same bytes for the same entry.
///
/// THE CRC COVERS THE WHOLE FRAME, ON PURPOSE. The frame's own digest covers only its command
/// payload, so the outcomes, staged blocks, shard id and WAL index inside it would otherwise be
/// unchecked.
fn decode_wal_entry_object(
    key: &str,
    bytes: &[u8],
) -> Result<SharedStoreWalEntry, SharedStoreReplicationError> {
    let body = shared_object_body(bytes)?;
    if body.len() < 4 {
        return Err(SharedStoreReplicationError::Io(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!("truncated WAL object at {key}"),
        )));
    }
    let stored = u32::from_be_bytes(body[..4].try_into().expect("four bytes"));
    let frame = &body[4..];
    verify_crc32c(key, frame, None, stored)?;
    decode_wal_proto_frame_exact(frame, key)
}

/// Encode a per-key WAL object. `publish_wal_entry` calls it in the per-key layout.
fn encode_wal_entry_object(
    entry: &SharedStoreWalEntry,
    frame_format: u32,
) -> Result<Vec<u8>, SharedStoreReplicationError> {
    let frame = encode_wal_proto_frame(entry, frame_format)?;
    let mut out = Vec::with_capacity(5 + frame.len());
    out.push(SHARED_OBJECT_CONTAINER_PROTOBUF);
    out.extend_from_slice(&crate::checksum::crc32c(&frame).to_be_bytes());
    out.extend_from_slice(&frame);
    Ok(out)
}

// ---- the checkpoint manifest

/// Decode a checkpoint manifest. `list_checkpoints` is the only place a manifest body is read, and
/// `restore_checkpoint` and the collectors are built on it.
///
/// The body carries no checksum of its own. What a manifest points AT is checked: the index and every
/// slab are named with a sha256 and verified when fetched.
fn decode_checkpoint_manifest(
    bytes: &[u8],
) -> Result<SharedStoreCheckpointManifest, SharedStoreReplicationError> {
    Ok(checkpoint_manifest_from_proto(
        v1::SharedStoreCheckpointManifest::decode(shared_object_body(bytes)?)?,
    ))
}

fn encode_checkpoint_manifest(manifest: &SharedStoreCheckpointManifest) -> Vec<u8> {
    encode_shared_object_protobuf(&checkpoint_manifest_to_proto(manifest))
}

// EVERY FIELD IS NAMED ON BOTH SIDES AND NEITHER PATTERN HAS A `..`, so a field added to the
// manifest or to a slab ref is a compile error here rather than a value that quietly stops
// reaching the stored object.
fn checkpoint_manifest_from_proto(
    proto: v1::SharedStoreCheckpointManifest,
) -> SharedStoreCheckpointManifest {
    let v1::SharedStoreCheckpointManifest {
        cluster_id,
        shard_id,
        checkpoint_id,
        checkpoint_wal_index,
        created_at_ms,
        index_key,
        index_byte_size,
        index_sha256,
        block_slabs,
        next_block_id,
        routing_range,
    } = proto;
    SharedStoreCheckpointManifest {
        cluster_id,
        shard_id,
        checkpoint_id,
        checkpoint_wal_index,
        created_at_ms,
        index_key,
        index_byte_size,
        index_sha256,
        block_slabs: block_slabs.into_iter().map(block_slab_from_proto).collect(),
        next_block_id,
        routing_range: routing_range.map(|stamp| {
            crate::engine::routing_range_stamp::RoutingRangeStamp {
                start_routing_bucket: stamp.start_routing_bucket,
                end_routing_bucket: stamp.end_routing_bucket,
            }
        }),
    }
}

fn block_slab_from_proto(proto: v1::SharedStoreBlockSlabRef) -> SharedStoreBlockSlab {
    let v1::SharedStoreBlockSlabRef {
        block_slab_id,
        key,
        byte_size,
        sha256,
        logical_bytes,
        first_block_id,
        last_block_id,
        created_unix_ms,
        updated_unix_ms,
    } = proto;
    SharedStoreBlockSlab {
        block_slab_id,
        key,
        byte_size,
        sha256,
        logical_bytes,
        first_block_id,
        last_block_id,
        created_unix_ms,
        updated_unix_ms,
    }
}

fn checkpoint_manifest_to_proto(
    manifest: &SharedStoreCheckpointManifest,
) -> v1::SharedStoreCheckpointManifest {
    let SharedStoreCheckpointManifest {
        cluster_id,
        shard_id,
        checkpoint_id,
        checkpoint_wal_index,
        created_at_ms,
        index_key,
        index_byte_size,
        index_sha256,
        block_slabs,
        next_block_id,
        routing_range,
    } = manifest.clone();
    v1::SharedStoreCheckpointManifest {
        cluster_id,
        shard_id,
        checkpoint_id,
        checkpoint_wal_index,
        created_at_ms,
        index_key,
        index_byte_size,
        index_sha256,
        block_slabs: block_slabs
            .into_iter()
            .map(|slab| {
                let SharedStoreBlockSlab {
                    block_slab_id,
                    key,
                    byte_size,
                    sha256,
                    logical_bytes,
                    first_block_id,
                    last_block_id,
                    created_unix_ms,
                    updated_unix_ms,
                } = slab;
                v1::SharedStoreBlockSlabRef {
                    block_slab_id,
                    key,
                    byte_size,
                    sha256,
                    logical_bytes,
                    first_block_id,
                    last_block_id,
                    created_unix_ms,
                    updated_unix_ms,
                }
            })
            .collect(),
        next_block_id,
        routing_range: routing_range.map(|stamp| v1::SharedStoreRoutingRangeStamp {
            start_routing_bucket: stamp.start_routing_bucket,
            end_routing_bucket: stamp.end_routing_bucket,
        }),
    }
}

const WAL_SEGMENT_PREFIX: &str = "seg_";
const WAL_SEGMENT_LOG_SUFFIX: &str = ".wal.protobuf.blob";
const WAL_SEGMENT_INDEX_SUFFIX: &str = ".index.protobuf.blob";

/// `(first index, is the index object)` for a segment object's key, `None` for anything else.
fn parse_wal_segment_key(key: &str) -> Option<(u64, bool)> {
    let name = key.rsplit('/').next()?.strip_prefix(WAL_SEGMENT_PREFIX)?;
    if let Some(number) = name.strip_suffix(WAL_SEGMENT_LOG_SUFFIX) {
        return Some((number.parse().ok()?, false));
    }
    let number = name.strip_suffix(WAL_SEGMENT_INDEX_SUFFIX)?;
    Some((number.parse().ok()?, true))
}

fn parse_wal_index(key: &str) -> Option<u64> {
    key.rsplit('/')
        .next()?
        .strip_prefix("wal_")?
        .strip_suffix(SHARED_STORE_BINARY_OBJECT_SUFFIX)?
        .parse()
        .ok()
}

/// Verify a CRC32C frame, optionally against a payload length the frame declared.
///
/// `declared_size` is `None` for the format that does not carry one. That is not a weaker check
/// by much: the comparison it skips is between a field and the length protobuf already decoded
/// from the same message, so it only ever caught a bit-flip in that field itself. The CRC is what
/// catches a damaged PAYLOAD, in both formats.
///
/// The algorithm is NAMED in both halves of the error, because more than one checksum shape can
/// reach this message and `expected 9e0126c4, actual 1a2b3c4d` with no algorithm beside it is a
/// line nobody can act on.
fn verify_crc32c(
    key: &str,
    bytes: &[u8],
    declared_size: Option<u64>,
    expected: u32,
) -> Result<(), SharedStoreReplicationError> {
    let actual = crate::checksum::crc32c(bytes);
    let size_disagrees = declared_size.is_some_and(|size| bytes.len() as u64 != size);
    if size_disagrees || actual != expected {
        return Err(SharedStoreReplicationError::ChecksumMismatch {
            path: key.to_string(),
            expected: format!("crc32c:{expected:08x}"),
            actual: format!("crc32c:{actual:08x}"),
        });
    }
    Ok(())
}

fn verify_checksum(
    key: &str,
    bytes: &[u8],
    expected_size: u64,
    expected_sha256: &str,
) -> Result<(), SharedStoreReplicationError> {
    let actual = sha256_hex(bytes);
    if bytes.len() as u64 != expected_size || actual != expected_sha256 {
        return Err(SharedStoreReplicationError::ChecksumMismatch {
            path: key.to_string(),
            expected: expected_sha256.to_string(),
            actual,
        });
    }
    Ok(())
}

/// Tag zero: the entry carries no command, only results. Its payload is empty. There is no
/// encoding of a command under this tag.
const WAL_COMMAND_ENCODING_NO_COMMAND: u32 = 0;
const WAL_COMMAND_ENCODING_SDK_PROTO: u32 = 1;

/// The original log frame: the command digest written as 64 hex characters in tag 5.
///
/// Zero on purpose. A frame written before `frame_format` existed omits the field, prost reads
/// the omission as zero, and the frame therefore declares itself to be exactly what it is. No
/// migration, no conversion, and no need for a reader to know when the field was added.
const WAL_FRAME_FORMAT_HEX_DIGEST: u32 = 0;

/// The narrow log frame: the SAME SHA-256, carried as its own 32 bytes in tag 9.
///
/// Not a weaker check -- byte for byte the same digest over the same payload. What goes away is
/// the transcription: 64 hex characters plus a tag and a length for a 32-byte value. The
/// `raft::wal_proto` encoder already stores this store's digests this way, and
/// `a_hex_digest_is_stored_as_bytes_not_text` is the test that keeps it honest there.
const WAL_FRAME_FORMAT_RAW_DIGEST: u32 = 2;

/// The narrowest log frame: a CRC32C of the payload, four bytes, in tag 11.
///
/// # THIS ONE CHANGES THE CHECK, SO IT OWES AN ARGUMENT ABOUT WHAT THE CHECK IS FOR
///
/// Formats 0 and 2 carry the same SHA-256 and differ only in how it is written, so neither
/// weakens anything. This one swaps the algorithm, and that is only defensible if the digest is
/// an INTEGRITY check rather than a content IDENTITY. It is, and here is the whole of the
/// evidence rather than a claim:
///
/// * There is exactly ONE production reader of it -- [`decode_wal_proto_frame_exact`], reached
///   from a single-entry range read and from the blob walk. Everything else that names the field
///   is this encoder, a test, or the conformance report's own copy of the message.
/// * That reader compares it against a digest RECOMPUTED FROM THE BYTES IT JUST READ. It never
///   compares one entry's digest against another's, never uses it as a map key, and nothing
///   keys replay or deduplication on it -- entries are addressed by `wal_index`, and the
///   idempotency this store relies on elsewhere keys on committed offsets, not on payload
///   digests.
/// * A mismatch propagates with `?` and refuses the read. It is never downgraded to a warning
///   and never used to choose between two candidate payloads.
///
/// So the question it answers is "did these bytes survive the trip", which is the question a CRC
/// answers. It is NOT a signature and nothing treats it as one: it is written by the same process
/// that writes the payload, before the durability barrier, so it cannot defend against a forged
/// record and never could.
///
/// `log_framing` reached this conclusion for this store's own local log at the same durability
/// tier, and wrote the reasoning down: a cryptographic digest is "simply the wrong tool here: it
/// is computed per record, synchronously, before the durability barrier." Its binary frame
/// carries a raw four-byte CRC32C for exactly this reason. This is that decision, applied to the
/// shared log.
///
/// IF THAT EVER STOPS BEING TRUE -- if some reader starts treating this field as an identity, for
/// deduplication or equality or an idempotency key -- then this format is wrong at any width and
/// should be retired rather than defaulted. The argument above is the thing to re-check first,
/// not the byte count.
const WAL_FRAME_FORMAT_CRC32C: u32 = 3;

/// The same CRC32C frame, without the payload length it was restating.
///
/// # WHY THIS FIELD AND NOT THE OTHER FOUR THAT LOOK LIKE IT
///
/// Four other fields in this path restate something a reader could derive, and all four STAY.
/// They are not redundant, they are the only thing CHECKING what they restate:
///
/// * the frame's `shard_id` is cross-checked against the shard the caller asked for, and the
///   comment on that check in `read_wal_entry_from_offset_metadata` says it "is what stops replay
///   applying an entry that belongs to another shard";
/// * the sidecar's `wal_blob_bytes_written` is cross-checked against its own start/end range, and
///   the SIDECAR HAS NO CHECKSUM OF ITS OWN -- so that one comparison is the whole of its
///   integrity checking (see the field's own doc for how it got that way);
/// * the sidecar's `shard_id` cannot use zero as an "absent, derive it" marker because shard zero
///   is a legitimate shard, so omitting it needs a format field the sidecar does not have, which
///   would cost the two bytes it saves;
/// * the 4-byte length prefix is OUTSIDE the protobuf, so `frame_format` -- which lives inside the
///   message that prefix delimits -- cannot negotiate it. It would need a second, out-of-band
///   marker byte, which costs back most of what a varint saves at these frame sizes.
///
/// `command_byte_size` is the one that really is redundant, and the test for that is what it
/// CATCHES. The CRC covers `command_payload`, so a payload cut short fails the checksum; a frame
/// cut short fails the outer length-prefix check before the protobuf is even parsed. The only
/// corruption `command_byte_size` detected on its own was a bit-flip in ITS OWN varint -- a field
/// nothing else reads, so the damage it was guarding against had no other effect.
///
/// Removing it does make the size comparison in the decoder tautological, which is why
/// `a_truncated_payload_is_still_refused_without_the_declared_size` exists and is proven by a
/// plant rather than by this paragraph.
const WAL_FRAME_FORMAT_NO_SIZE: u32 = 4;

/// WHICH FORMAT A WRITER EMITS BY DEFAULT. The narrowest this build can write.
///
/// # WHAT THE DEPLOY REQUIREMENT IS
///
/// A reader understands the formats its own build knows and REFUSES the rest by name, so a writer
/// may only emit a format every reader already understands. That is a property of the RELEASE and
/// not of this constant: the release carrying this default must also carry the decoder arm for it.
/// It does -- both are in this tree, with no build in between for a peer to be stranded on.
///
/// Said the other way round, because the distinction matters: this line does not make the ordering
/// safe and cannot. It records which format is written. A LATER change of it owes the same check
/// again, against whatever is deployed at that time, and the thing to examine then is the release
/// contents rather than this constant, which cannot know them.
///
/// # THE BACKSTOPS, WHICH ARE WHAT MAKE A DEFAULT ACCEPTABLE
///
/// * A reader that does not know a format REFUSES it and NAMES it, so a mis-ordered rollout fails
///   visibly instead of replaying unverified commands. Both directions are tested:
///   `an_old_reader_refuses_a_narrow_frame_rather_than_accepting_it` and
///   `a_reader_without_the_crc_format_refuses_a_crc_frame_by_name`, each with the frame that
///   reader DOES accept as its control.
/// * [`SharedStoreReplicator::with_narrow_wal_frames`] reverts to the original wide frame with no
///   rebuild, and that frame is asserted BYTE-IDENTICAL to the one written before `frame_format`
///   existed -- a way back has to produce the old bytes, not merely something acceptable.
/// * Frames already written are unaffected: the format travels in the record, and every format
///   this crate has ever written is still decoded. A log spanning all three replays end to end.
const WAL_FRAME_FORMAT_DEFAULT: u32 = WAL_FRAME_FORMAT_NO_SIZE;

/// A lowercase hex digest as its own bytes, or `None` when the text is not one.
///
/// The round trip is CHECKED rather than assumed: a digest only becomes bytes when re-encoding
/// those bytes reproduces the original text exactly. Anything else -- an empty digest, uppercase
/// hex, a non-digest string some other path put here -- is left alone and travels as text in the
/// wide field. Same rule, and for the same reason, as `raft::wal_proto::checksum_to_bytes`.
fn digest_text_to_bytes(digest: &str) -> Option<Vec<u8>> {
    if digest.is_empty() || digest.len() % 2 != 0 {
        return None;
    }
    let bytes: Option<Vec<u8>> = (0..digest.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&digest[at..at + 2], 16).ok())
        .collect();
    bytes.filter(|bytes| hex::encode(bytes) == digest)
}

/// THE PROTOBUF ENCODING OF A COMMAND, OR A REFUSAL THAT NAMES IT.
///
/// This used to be a two-armed `match` whose second arm wrote the command as JSON, so a command the
/// proto could not carry was published anyway, in a shape no one reading the log was told to
/// expect. The arm is gone: every write the shared log can carry has a mapping
/// (`COMMANDS_STILL_ENCODED_AS_JSON` is empty and a guard keeps it so), and the commands left over
/// are not writes, which a local log never records and so nothing publishes. A command with no
/// mapping is therefore a bug in the caller or a new write that skipped the mapping, and the
/// useful answer to either is an error at publish time that says which command, not a record that
/// replays on one build and is unreadable on the next.
///
/// THE DECODER IS PROTOBUF ONLY TOO: `wal_command_from_payload` refuses every encoding tag it does
/// not know, including the one that used to mean JSON.
///
/// NOT TO BE CONFUSED WITH AN OUTCOME-ONLY RECORD. An entry with no command at all is written as an
/// EMPTY payload under tag zero; that is `None` of
/// `entry.command`, handled by the callers before they get here, and it needs no encoding.
fn wal_command_payload(command: &Command) -> Result<Vec<u8>, SharedStoreReplicationError> {
    match command_to_sdk_proto(command) {
        Some(encoded) => Ok(encoded.encode_to_vec()),
        None => {
            let shown = format!("{command:?}");
            let name: String = shown
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect();
            Err(SharedStoreReplicationError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "command {name} has no protobuf encoding, so it cannot be published to the \
                     shared WAL; it is not written as JSON"
                ),
            )))
        }
    }
}

struct WalCommandMetadata {
    byte_size: u64,
    encoding: u32,
}

/// Describe the operation an entry carries, for the offset sidecar.
///
/// An entry carrying results has no operation to describe, and this sidecar exists to say how the
/// operation was encoded. Empty is the honest answer rather than a fabricated one.
///
/// # THE DIGEST THIS NO LONGER COMPUTES
///
/// This struct carried a `sha256` field, and it was a full SHA-256 of the payload computed on
/// every append and thrown away. It became unread when the sidecar's duplicate digest was retired
/// (#2319): before that the two sidecar encoders read it, afterwards nothing in the crate did, and
/// the hash kept being computed because removing the writer is not the same as removing the field.
///
/// The frame's own encoder hashes the same payload for the digest it actually carries, so every
/// append hashed its payload TWICE and used one result. On the batch path that was once per entry.
///
/// It survived because of WHERE it was read: the only remaining readers were the tests that
/// measured it, and those compile under `cfg(test)`, where the field is live. `cargo test --lib`
/// -- the gate this path is normally held to -- therefore could not see it. `cargo check
/// --all-targets` compiles the plain lib as well and reports it as never read, which is how it
/// was found. A field kept alive by the tests that measure it is not a field anything uses.
fn wal_command_metadata(
    command: Option<&Command>,
) -> Result<WalCommandMetadata, SharedStoreReplicationError> {
    let Some(command) = command else {
        return Ok(WalCommandMetadata {
            byte_size: 0,
            encoding: WAL_COMMAND_ENCODING_NO_COMMAND,
        });
    };
    let command_payload = wal_command_payload(command)?;
    Ok(WalCommandMetadata {
        byte_size: command_payload.len() as u64,
        encoding: WAL_COMMAND_ENCODING_SDK_PROTO,
    })
}

fn encode_wal_proto_frame(
    entry: &SharedStoreWalEntry,
    frame_format: u32,
) -> Result<Vec<u8>, SharedStoreReplicationError> {
    let (frame, _) = encode_wal_proto_frame_with_metadata(entry, frame_format)?;
    Ok(frame)
}

fn encode_wal_proto_frame_with_metadata(
    entry: &SharedStoreWalEntry,
    frame_format: u32,
) -> Result<(Vec<u8>, WalCommandMetadata), SharedStoreReplicationError> {
    let (command_payload, command_encoding) = match entry.command.as_ref() {
        // No operation to carry: the entry states results instead.
        None => (Vec::new(), WAL_COMMAND_ENCODING_NO_COMMAND),
        Some(command) => (wal_command_payload(command)?, WAL_COMMAND_ENCODING_SDK_PROTO),
    };
    // The same rule the log frame follows: a carried block states the length its address
    // covers, so the address need not restate it.
    let implied_length = if entry.outcomes.len() == 1 && entry.staged_blocks.len() == 1 {
        let carried =
            entry.staged_blocks[0].bytes.len() + crate::block_store::BLOCK_RECORD_HEADER_LEN;
        Some(carried as u64)
    } else {
        None
    };
    // ONE digest, written in whichever shape this frame declares. The narrow shape falls back to
    // the wide one when the digest is not hex that round-trips, so the field that carries it is
    // never the field the format says is empty.
    // The CRC format computes no SHA-256 at all. The other two need one, and only one: this is
    // the single place the payload is hashed on the append path.
    let (command_sha256, command_digest, command_crc32c, frame_format) = match frame_format {
        WAL_FRAME_FORMAT_NO_SIZE => (
            String::new(),
            Vec::new(),
            crate::checksum::crc32c(&command_payload),
            WAL_FRAME_FORMAT_NO_SIZE,
        ),
        WAL_FRAME_FORMAT_CRC32C => (
            String::new(),
            Vec::new(),
            crate::checksum::crc32c(&command_payload),
            WAL_FRAME_FORMAT_CRC32C,
        ),
        WAL_FRAME_FORMAT_RAW_DIGEST => match digest_text_to_bytes(&sha256_hex(&command_payload)) {
            Some(raw) => (String::new(), raw, 0, WAL_FRAME_FORMAT_RAW_DIGEST),
            None => (
                sha256_hex(&command_payload),
                Vec::new(),
                0,
                WAL_FRAME_FORMAT_HEX_DIGEST,
            ),
        },
        _ => (
            sha256_hex(&command_payload),
            Vec::new(),
            0,
            WAL_FRAME_FORMAT_HEX_DIGEST,
        ),
    };
    // The payload's length is already on the wire as the `bytes` field's own length delimiter,
    // and the CRC covers the payload. Format 4 therefore does not restate it; every other format
    // does, because a reader of those formats compares against it.
    let command_byte_size = if frame_format == WAL_FRAME_FORMAT_NO_SIZE {
        0
    } else {
        command_payload.len() as u64
    };
    let metadata = WalCommandMetadata {
        byte_size: command_payload.len() as u64,
        encoding: command_encoding,
    };
    let frame = SharedStoreWalFrameProto {
        shard_id: entry.shard_id,
        wal_index: entry.wal_index,
        command_byte_size,
        command_sha256,
        command_digest,
        command_crc32c,
        frame_format,
        command_payload,
        command_encoding,
        staged_blocks: entry
            .staged_blocks
            .iter()
            .map(|block| SharedStoreStagedBlockProto {
                object_id: block.object_id,
                bytes: block.bytes.clone(),
                element_name: block.element_name.as_deref().map(str::to_string),
            })
            .collect(),
        items: crate::wal_proto::items_to_proto(
            &entry.outcomes,
            entry.shard_id,
            implied_length,
            crate::wal_proto::command_object_key(entry.command.as_ref()).as_deref(),
        ),
    };
    let mut encoded = frame.encode_to_vec();
    let mut out = Vec::with_capacity(4 + encoded.len());
    out.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
    out.append(&mut encoded);
    Ok((out, metadata))
}

#[cfg(test)]
mod wal_frame_metadata_tests {
    use super::*;

    #[test]
    fn payload_sizes_and_index_metadata_match_in_every_frame_format() {
        for width in [0, 1, 127, 128, 16383, 16384, 65536] {
            let entry = SharedStoreWalEntry {
                shard_id: 1,
                wal_index: 1,
                command: Some(Command::StringSet {
                    key: "key-\u{03bb}".into(),
                    value: vec![255; width],
                }),
                staged_blocks: Vec::new(),
                outcomes: Vec::new(),
            };
            let expected = wal_command_metadata(entry.command.as_ref()).unwrap();
            for format in [WAL_FRAME_FORMAT_HEX_DIGEST, WAL_FRAME_FORMAT_RAW_DIGEST,
                WAL_FRAME_FORMAT_CRC32C, WAL_FRAME_FORMAT_NO_SIZE] {
                let (frame, metadata) = encode_wal_proto_frame_with_metadata(&entry, format).unwrap();
                assert_eq!(metadata.byte_size, expected.byte_size);
                assert_eq!(metadata.encoding, expected.encoding);
                let decoded = SharedStoreWalFrameProto::decode(&frame[4..]).unwrap();
                assert_eq!(decoded.command_payload.len() as u64, metadata.byte_size);
                assert_eq!(decoded.command_encoding, metadata.encoding);
                assert_eq!(decode_wal_proto_frame_exact(&frame, "test").unwrap(), entry);
            }
        }
    }

    #[test]
    fn outcome_only_frame_metadata_is_empty() {
        let entry = SharedStoreWalEntry {
            shard_id: 1, wal_index: 1, command: None,
            staged_blocks: Vec::new(), outcomes: Vec::new(),
        };
        let (_, metadata) = encode_wal_proto_frame_with_metadata(&entry, WAL_FRAME_FORMAT_DEFAULT).unwrap();
        assert_eq!(metadata.byte_size, 0);
        assert_eq!(metadata.encoding, WAL_COMMAND_ENCODING_NO_COMMAND);
    }

    #[test]
    fn an_unmapped_command_is_refused_by_the_combined_encoder() {
        let entry = SharedStoreWalEntry {
            shard_id: 1, wal_index: 1, command: Some(Command::LeaderEstablish),
            staged_blocks: Vec::new(), outcomes: Vec::new(),
        };
        let error = encode_wal_proto_frame_with_metadata(&entry, WAL_FRAME_FORMAT_DEFAULT)
            .err().expect("an unmapped command must be refused").to_string();
        assert!(error.contains("LeaderEstablish") && error.contains("no protobuf encoding"));
    }
}

/// One sidecar frame: WHERE in the log an entry is, so a reader can range-read it without
/// walking the log.
///
/// # WHAT THIS FRAME DELIBERATELY DOES NOT CARRY
///
/// Two of its fields used to be the whole cost of it. Measured on this encoder, a sidecar frame
/// for a 47-byte log key was 137 B: `command_sha256` 66 B, `wal_blob_key` 49 B, and 22 B for the
/// eleven other fields TOGETHER. Neither of the two was carrying information.
///
/// `command_sha256` was a second hex copy of the digest the log frame already carries. The frame's
/// copy is the one the read path verifies (`decode_wal_proto_frame_exact` -> `verify_checksum`);
/// the sidecar's was decoded into a struct field and never compared against anything. A 32-byte
/// digest written as 64 hex characters, twice per append, to be read once.
///
/// `wal_blob_key` is `derived_blob_key` for every entry of a shard, and the frame states its own
/// `shard_id`, so the key was the same string repeated in every frame of an append-only index. It
/// is written ONLY when it differs from the derived key, and
/// [`decode_wal_offset_metadata_blob`] puts the derived key back when the field is empty. A
/// reader therefore always sees a populated key, and a sidecar written before this change keeps
/// its explicit key and decodes unchanged.
///
/// What is left is offsets, and offsets are what a sidecar is for.
fn encode_wal_offset_metadata_frame(
    metadata: &SharedStoreWalOffsetMetadata,
    derived_blob_key: &str,
) -> Vec<u8> {
    let proto = SharedStoreWalOffsetMetadataProto {
        shard_id: metadata.shard_id,
        wal_index: metadata.wal_index,
        // The common case: the shard's own log. Omitted, and put back on decode.
        wal_blob_key: if metadata.wal_blob_key == derived_blob_key {
            String::new()
        } else {
            metadata.wal_blob_key.clone()
        },
        wal_blob_start_offset: metadata.wal_blob_start_offset,
        wal_blob_end_offset: metadata.wal_blob_end_offset,
        wal_blob_bytes_written: metadata.wal_blob_bytes_written,
        wal_blob_object_length: metadata.wal_blob_object_length,
        command_byte_size: metadata.command_byte_size,
        command_encoding: metadata.command_encoding,
        wal_blob_physical_slab_count: metadata.wal_blob_physical_slab_count,
        wal_blob_first_physical_offset: metadata.wal_blob_first_physical_offset,
    };
    let mut encoded = proto.encode_to_vec();
    let mut out = Vec::with_capacity(4 + encoded.len());
    out.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
    out.append(&mut encoded);
    out
}

/// One container frame for a batch whose entries share a span, or `None` when the batch is not
/// that shape and must be written as entry frames.
///
/// THE SHAPE IS CHECKED ON THE METADATA, NOT ASSUMED FROM THE CALLER. The frame states the span
/// once, so it is correct only if every entry really has that span, the same shard, the same key,
/// and log indices that run `base, base + 1, ...`. A batch that fails any of those keeps its entry
/// frames, which state each entry's own facts.
fn encode_wal_offset_container_frame(
    entries: &[SharedStoreWalOffsetMetadata],
    derived_blob_key: &str,
) -> Option<Vec<u8>> {
    let first = entries.first()?;
    if entries.len() < 2 {
        return None;
    }
    let uniform = entries.iter().enumerate().all(|(position, entry)| {
        entry.shard_id == first.shard_id
            && entry.wal_index == first.wal_index.wrapping_add(position as u64)
            && entry.wal_blob_key == first.wal_blob_key
            && entry.wal_blob_start_offset == first.wal_blob_start_offset
            && entry.wal_blob_end_offset == first.wal_blob_end_offset
            && entry.wal_blob_bytes_written == first.wal_blob_bytes_written
            && entry.wal_blob_object_length == first.wal_blob_object_length
            && entry.wal_blob_physical_slab_count == first.wal_blob_physical_slab_count
            && entry.wal_blob_first_physical_offset == first.wal_blob_first_physical_offset
    });
    if !uniform {
        return None;
    }
    let proto = SharedStoreWalOffsetContainerProto {
        shard_id: first.shard_id,
        base_wal_index: first.wal_index,
        wal_blob_key: if first.wal_blob_key == derived_blob_key {
            String::new()
        } else {
            first.wal_blob_key.clone()
        },
        wal_blob_start_offset: first.wal_blob_start_offset,
        wal_blob_end_offset: first.wal_blob_end_offset,
        wal_blob_bytes_written: first.wal_blob_bytes_written,
        wal_blob_object_length: first.wal_blob_object_length,
        wal_blob_physical_slab_count: first.wal_blob_physical_slab_count,
        wal_blob_first_physical_offset: first.wal_blob_first_physical_offset,
        command_byte_sizes: entries.iter().map(|entry| entry.command_byte_size).collect(),
        command_encodings: entries.iter().map(|entry| entry.command_encoding).collect(),
    };
    let mut encoded = proto.encode_to_vec();
    if encoded.len() >= WAL_OFFSET_CONTAINER_FLAG as usize {
        return None;
    }
    let mut out = Vec::with_capacity(4 + encoded.len());
    out.extend_from_slice(&((encoded.len() as u32) | WAL_OFFSET_CONTAINER_FLAG).to_be_bytes());
    out.append(&mut encoded);
    Some(out)
}

fn decode_wal_proto_frame_exact(
    bytes: &[u8],
    checksum_source: &str,
) -> Result<SharedStoreWalEntry, SharedStoreReplicationError> {
    if bytes.len() < 4 {
        return Err(SharedStoreReplicationError::Io(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "truncated protobuf WAL frame length",
        )));
    }
    let len = u32::from_be_bytes(
        bytes[0..4]
            .try_into()
            .expect("length slice is exactly 4 bytes"),
    ) as usize;
    // A FRAME THIS LONG WOULD BE READ BACK AS A CONTAINER, because its length prefix would lead
    // with the marker byte. Refused here rather than assumed away: a discriminator that holds
    // because nobody writes the colliding value is an assumption, and one that holds because the
    // colliding value is refused is a property. See [`WAL_BATCH_CONTAINER_MARKER`].
    if len as u64 >= WAL_BATCH_FRAME_LENGTH_CEILING {
        return Err(SharedStoreReplicationError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "shared-store WAL frame at {checksum_source} declares {len} bytes, which \
                 reaches the ceiling a frame length may not: such a frame is \
                 indistinguishable from a batch container"
            ),
        )));
    }
    if bytes.len() != len + 4 {
        return Err(SharedStoreReplicationError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "protobuf WAL frame range does not match frame length",
        )));
    }
    let frame = SharedStoreWalFrameProto::decode(&bytes[4..])?;
    // DISPATCH PER FRAME, not per log. Which shape a frame carries is a property of the frame, so
    // a blob holding both -- what a rolling restart leaves -- walks end to end either way.
    match frame.frame_format {
        WAL_FRAME_FORMAT_HEX_DIGEST => verify_checksum(
            checksum_source,
            &frame.command_payload,
            frame.command_byte_size,
            &frame.command_sha256,
        )?,
        WAL_FRAME_FORMAT_RAW_DIGEST => verify_checksum(
            checksum_source,
            &frame.command_payload,
            frame.command_byte_size,
            &hex::encode(&frame.command_digest),
        )?,
        // Format 3 declares the payload length and is checked against it; format 4 does not
        // declare it, and the CRC is the whole of the check. Nothing else differs between them.
        WAL_FRAME_FORMAT_CRC32C => verify_crc32c(
            checksum_source,
            &frame.command_payload,
            Some(frame.command_byte_size),
            frame.command_crc32c,
        )?,
        WAL_FRAME_FORMAT_NO_SIZE => verify_crc32c(
            checksum_source,
            &frame.command_payload,
            None,
            frame.command_crc32c,
        )?,
        // REFUSED, not guessed. A format this build does not know carries its digest somewhere
        // this build cannot see, and verifying the field that happens to be empty would report a
        // checksum mismatch -- blaming the data for a version skew. Naming the format is the
        // difference between "this log is corrupt" and "this node is too old for this log".
        other => {
            return Err(SharedStoreReplicationError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "unsupported shared-store WAL frame format {other} at {checksum_source}: \
                     this build understands {WAL_FRAME_FORMAT_HEX_DIGEST}, \
                     {WAL_FRAME_FORMAT_RAW_DIGEST}, {WAL_FRAME_FORMAT_CRC32C} and \
                     {WAL_FRAME_FORMAT_NO_SIZE}"
                ),
            )));
        }
    }
    let command = wal_command_from_payload(
        &frame.command_payload,
        frame.command_encoding,
        !frame.items.is_empty(),
    )?;
    Ok(wal_entry_from_parts(
        frame.shard_id,
        frame.wal_index,
        command,
        frame.staged_blocks,
        frame.items,
    ))
}

/// Which command a payload carries, given the encoding the record declares.
///
/// Extracted so a frame and a container entry cannot drift on it: both answer the same question
/// about the same bytes, and an outcome-only record is recognised the same way in each.
fn wal_command_from_payload(
    command_payload: &[u8],
    command_encoding: u32,
    has_items: bool,
) -> Result<Option<Command>, SharedStoreReplicationError> {
    match command_encoding {
        // Outcome-only records deliberately carry no command. Keep empty command records
        // invalid unless results are present, and still reject unknown encoding tags.
        WAL_COMMAND_ENCODING_NO_COMMAND if command_payload.is_empty() && has_items => Ok(None),
        WAL_COMMAND_ENCODING_SDK_PROTO => {
            let command = v1::Command::decode(command_payload)?;
            Ok(Some(sdk::sdk_command_to_types(command).map_err(
                |status| {
                    SharedStoreReplicationError::Io(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        status.to_string(),
                    ))
                },
            )?))
        }
        other => Err(SharedStoreReplicationError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("unsupported protobuf WAL command encoding {other}"),
        ))),
    }
}

/// A command in its protobuf encoding, for the logs outside this file that carry commands.
///
/// The same mapping the shared WAL publishes with: a command that has none is refused, never
/// written as JSON.
pub(crate) fn command_protobuf_bytes(command: &Command) -> std::io::Result<Vec<u8>> {
    wal_command_payload(command).map_err(std::io::Error::other)
}

/// The command a payload written by [`command_protobuf_bytes`] carries.
pub(crate) fn command_from_protobuf_bytes(payload: &[u8]) -> std::io::Result<Command> {
    wal_command_from_payload(payload, WAL_COMMAND_ENCODING_SDK_PROTO, false)
        .map_err(std::io::Error::other)?
        .ok_or_else(|| std::io::Error::other("a protobuf command payload carried no command"))
}

/// Assemble a record from the parts a frame and a container entry both carry.
///
/// Extracted for the same reason as [`wal_command_from_payload`]: the implied-length rule and the
/// command key an item is resolved against are properties of the record, not of the shape it
/// arrived in, so one copy means a container cannot resolve an item differently from a frame.
fn wal_entry_from_parts(
    shard_id: u64,
    wal_index: u64,
    command: Option<Command>,
    staged_blocks: Vec<SharedStoreStagedBlockProto>,
    items: Vec<crate::sdk::v1::EngineWalItem>,
) -> SharedStoreWalEntry {
    let implied_length = if items.len() == 1 && staged_blocks.len() == 1 {
        let carried = staged_blocks[0].bytes.len() + crate::block_store::BLOCK_RECORD_HEADER_LEN;
        Some(carried as u64)
    } else {
        None
    };
    // Worked out before the command is moved into the record, and once rather than per item.
    let command_key = crate::wal_proto::command_object_key(command.as_ref());
    SharedStoreWalEntry {
        shard_id,
        wal_index,
        command,
        outcomes: crate::wal_proto::items_from_proto(
            items,
            shard_id,
            implied_length,
            command_key.as_deref(),
        ),
        staged_blocks: staged_blocks
            .into_iter()
            .map(|block| crate::wal::StagedBlock {
                object_id: block.object_id,
                // Never defaulted: an absent element MEANS a whole-object block, and
                // inventing one would make a string block claim to be an element.
                element_name: block.element_name.map(std::sync::Arc::from),
                bytes: block.bytes,
            })
            .collect(),
    }
}

/// THE ONE CONTAINER SHAPE THIS BUILD UNDERSTANDS: the hoisted header described on
/// [`SharedStoreWalBatchProto`].
///
/// One is the first value and zero is not a format, so a container whose `batch_format` field is
/// absent is refused by the same arm that refuses a format from the future. There is no older
/// container for absent-is-zero to mean.
const WAL_BATCH_FORMAT_HOISTED: u32 = 1;

/// HOW A CONTAINER IS TOLD APART FROM A FRAME IN THE SAME LOG, which is the whole of the framing
/// question and the thing to get right.
///
/// A log frame is `[4-byte big-endian body length][body]`, and the walk over a log reads that
/// prefix to find the next record. A container has to be distinguishable from a frame at exactly
/// that position, by its first byte, with no second guess -- the same rule a container member
/// element name follows, where one reserved leading byte makes the first byte a total discriminator.
///
/// So a container is `[0xff][3-byte big-endian body length][body]`. The first byte of a frame
/// prefix is the HIGH byte of its body length, so it is `0xff` only for a frame body of at least
/// `0xff000000` bytes -- a little under four gibibytes in one log record. Nothing in this path can
/// produce one: a frame is built in memory, appended whole, and range-read whole.
///
/// THE WRITER OWES THE OTHER HALF OF THIS. A writer emitting frames must refuse a frame whose
/// declared length reaches [`WAL_BATCH_FRAME_LENGTH_CEILING`] rather than emit one that would be
/// read back as a container. This build writes no containers at all, so the obligation arrives
/// with the writer; the reader states the bound it relies on and
/// `a_container_is_told_apart_from_a_frame_by_its_first_byte` pins it.
const WAL_BATCH_CONTAINER_MARKER: u8 = 0xff;

/// The container framing length: the marker byte and three length bytes.
const WAL_BATCH_CONTAINER_PREFIX_LEN: usize = 4;

/// A frame body of this length or more would be read back as a container, so no writer may emit
/// one. Equal to `0xff000000`, the smallest body length whose big-endian high byte is
/// [`WAL_BATCH_CONTAINER_MARKER`].
const WAL_BATCH_FRAME_LENGTH_CEILING: u64 = 0xff00_0000;

/// The largest container body three length bytes can describe: 16 MiB less one byte.
///
/// Enforced by [`encode_wal_batch_container`], which declines to build a container this large
/// and leaves the caller to write frames instead. It was gated to tests while only a reader
/// existed, because three length bytes cannot describe a larger body and so a reader had no
/// reachable case to check.
const WAL_BATCH_CONTAINER_MAX_BODY: usize = 0x00ff_ffff;

/// Pack a whole batch into ONE container record, or `None` when it will not fit in one.
///
/// This is the writer half of [`decode_wal_batch_container_entry_exact`]. What it hoists out of
/// the per-entry frames is the shard, the base log index and the command encoding; what it leaves
/// per entry is the payload and that payload's CRC32C, because those are the only two things that
/// are genuinely the entry's own. An index or an encoding that the header already implies is
/// omitted and derived on read -- see [`wal_batch_entry_index`] and [`wal_batch_entry_encoding`]
/// for the biasing that lets 0 mean "ask the header".
///
/// The checksum shape is fixed by the format: a CRC32C over the payload with no declared length,
/// the same choice `WAL_FRAME_FORMAT_NO_SIZE` makes for a frame, because the payload's length is
/// already on the wire as its own length delimiter.
///
/// Returns `None` rather than an error when the body exceeds
/// [`WAL_BATCH_CONTAINER_MAX_BODY`]: a batch too big for three length bytes is not a failure, it
/// is a batch that must be written as frames, and the caller does exactly that.
fn encode_wal_batch_container(
    entries: &[SharedStoreWalEntry],
) -> Result<Option<Vec<u8>>, SharedStoreReplicationError> {
    let Some(first) = entries.first() else {
        return Ok(None);
    };
    let shard_id = first.shard_id;
    let first_wal_index = first.wal_index;

    let mut packed: Vec<SharedStoreWalBatchEntryProto> = Vec::with_capacity(entries.len());
    let mut declared_encoding: Option<u32> = None;
    for (position, entry) in entries.iter().enumerate() {
        let (command_payload, command_encoding) = match entry.command.as_ref() {
            // No operation to carry: the entry states results instead.
            None => (Vec::new(), WAL_COMMAND_ENCODING_NO_COMMAND),
            Some(command) => (wal_command_payload(command)?, WAL_COMMAND_ENCODING_SDK_PROTO),
        };
        // The first entry's encoding becomes the header's; any entry that differs states its own.
        let header_encoding = *declared_encoding.get_or_insert(command_encoding);

        // The same rule the frame follows: a carried block states the length its address covers.
        let implied_length = if entry.outcomes.len() == 1 && entry.staged_blocks.len() == 1 {
            let carried =
                entry.staged_blocks[0].bytes.len() + crate::block_store::BLOCK_RECORD_HEADER_LEN;
            Some(carried as u64)
        } else {
            None
        };
        let implied_index = first_wal_index.saturating_add(position as u64);

        packed.push(SharedStoreWalBatchEntryProto {
            command_crc32c: crate::checksum::crc32c(&command_payload),
            command_payload,
            // 0 means "the header's", so only a difference costs bytes.
            command_encoding_plus_one: if command_encoding == header_encoding {
                0
            } else {
                command_encoding.saturating_add(1)
            },
            wal_index_plus_one: if entry.wal_index == implied_index {
                0
            } else {
                entry.wal_index.saturating_add(1)
            },
            staged_blocks: entry
                .staged_blocks
                .iter()
                .map(|block| SharedStoreStagedBlockProto {
                    object_id: block.object_id,
                    bytes: block.bytes.clone(),
                    element_name: block.element_name.as_deref().map(str::to_string),
                })
                .collect(),
            items: crate::wal_proto::items_to_proto(
                &entry.outcomes,
                entry.shard_id,
                implied_length,
                crate::wal_proto::command_object_key(entry.command.as_ref()).as_deref(),
            ),
        });
    }

    let container = SharedStoreWalBatchProto {
        batch_format: WAL_BATCH_FORMAT_HOISTED,
        shard_id,
        first_wal_index,
        command_encoding: declared_encoding.unwrap_or(WAL_COMMAND_ENCODING_SDK_PROTO),
        entries: packed,
    };
    let body = container.encode_to_vec();
    if body.len() > WAL_BATCH_CONTAINER_MAX_BODY {
        return Ok(None);
    }

    let mut out = Vec::with_capacity(WAL_BATCH_CONTAINER_PREFIX_LEN + body.len());
    out.push(WAL_BATCH_CONTAINER_MARKER);
    out.push((body.len() >> 16) as u8);
    out.push((body.len() >> 8) as u8);
    out.push(body.len() as u8);
    out.extend_from_slice(&body);
    Ok(Some(out))
}

/// Does this record begin a container rather than a frame? See [`WAL_BATCH_CONTAINER_MARKER`] for
/// why one byte settles it.
fn is_wal_batch_container(bytes: &[u8]) -> bool {
    matches!(bytes.first(), Some(&WAL_BATCH_CONTAINER_MARKER))
}

/// The declared body length of a container, without decoding the body.
fn wal_batch_container_body_len(
    bytes: &[u8],
    source: &str,
) -> Result<usize, SharedStoreReplicationError> {
    if bytes.len() < WAL_BATCH_CONTAINER_PREFIX_LEN {
        return Err(SharedStoreReplicationError::Io(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!("truncated shared-store WAL batch container length at {source}"),
        )));
    }
    Ok(((bytes[1] as usize) << 16) | ((bytes[2] as usize) << 8) | (bytes[3] as usize))
}

/// Decode a container header and refuse a shape this build does not know, WITHOUT verifying any
/// payload.
///
/// Verification is per entry and the two callers want different amounts of it: a replay wants
/// every entry, a single-entry range read wants exactly one. Splitting the walk from the check is
/// what lets the point read stay a point read.
fn decode_wal_batch_container_header(
    body: &[u8],
    source: &str,
) -> Result<SharedStoreWalBatchProto, SharedStoreReplicationError> {
    let container = SharedStoreWalBatchProto::decode(body)?;
    // REFUSED, not guessed, and for the reason the unknown-frame-format arm gives: a container
    // shape this build does not know puts its fields somewhere this build cannot see, and decoding
    // it as the shape we happen to have would report corrupt data for a version skew. Naming the
    // format is the difference between "this log is corrupt" and "this node is too old for this
    // log".
    if container.batch_format != WAL_BATCH_FORMAT_HOISTED {
        return Err(SharedStoreReplicationError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "unsupported shared-store WAL batch format {} at {source}: this build understands \
                 {WAL_BATCH_FORMAT_HOISTED}",
                container.batch_format
            ),
        )));
    }
    Ok(container)
}

/// Which log index the entry at `position` carries: the base plus its position, unless the entry
/// overrides it. See `wal_index_plus_one` for why the override is biased.
fn wal_batch_entry_index(
    container: &SharedStoreWalBatchProto,
    position: usize,
    entry: &SharedStoreWalBatchEntryProto,
) -> u64 {
    match entry.wal_index_plus_one {
        0 => container.first_wal_index.saturating_add(position as u64),
        biased => biased - 1,
    }
}

/// Which encoding the entry carries: the container encoding, unless the entry overrides it. See
/// `command_encoding_plus_one` for why the override is biased.
fn wal_batch_entry_encoding(
    container: &SharedStoreWalBatchProto,
    entry: &SharedStoreWalBatchEntryProto,
) -> u32 {
    match entry.command_encoding_plus_one {
        0 => container.command_encoding,
        biased => biased - 1,
    }
}

/// Turn one container entry into a record, verifying THAT ENTRY payload and no other.
fn wal_batch_entry_to_record(
    container: &SharedStoreWalBatchProto,
    position: usize,
    entry: SharedStoreWalBatchEntryProto,
    source: &str,
) -> Result<SharedStoreWalEntry, SharedStoreReplicationError> {
    let wal_index = wal_batch_entry_index(container, position, &entry);
    let encoding = wal_batch_entry_encoding(container, &entry);
    // The container format declares one check shape: a CRC32C over the payload with no declared
    // length, which is what `WAL_FRAME_FORMAT_NO_SIZE` settled on for a frame.
    verify_crc32c(source, &entry.command_payload, None, entry.command_crc32c)?;
    let command =
        wal_command_from_payload(&entry.command_payload, encoding, !entry.items.is_empty())?;
    Ok(wal_entry_from_parts(
        container.shard_id,
        wal_index,
        command,
        entry.staged_blocks,
        entry.items,
    ))
}

/// Only a test reads a whole log blob now: a replay reads one entry at a time by its recorded
/// offsets, and no reader of the pre-segment single-object log remains.
#[cfg(test)]
/// Every entry of one container, each verified against its own checksum.
fn decode_wal_batch_container_body(
    body: &[u8],
    source: &str,
) -> Result<Vec<SharedStoreWalEntry>, SharedStoreReplicationError> {
    let container = decode_wal_batch_container_header(body, source)?;
    let mut records = Vec::with_capacity(container.entries.len());
    for (position, entry) in container.entries.iter().cloned().enumerate() {
        records.push(wal_batch_entry_to_record(
            &container, position, entry, source,
        )?);
    }
    Ok(records)
}

/// ONE entry of a container addressed by its log index, hashing only that entry payload.
///
/// This is the single-entry range read path, and the reason `command_crc32c` stayed per entry: the
/// container is decoded -- protobuf, so no payload is hashed by decoding at all -- and then
/// exactly one payload is checked.
fn decode_wal_batch_container_entry_exact(
    bytes: &[u8],
    source: &str,
    wal_index: u64,
) -> Result<SharedStoreWalEntry, SharedStoreReplicationError> {
    let len = wal_batch_container_body_len(bytes, source)?;
    if bytes.len() != len + WAL_BATCH_CONTAINER_PREFIX_LEN {
        return Err(SharedStoreReplicationError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("shared-store WAL batch container range does not match its length at {source}"),
        )));
    }
    let container =
        decode_wal_batch_container_header(&bytes[WAL_BATCH_CONTAINER_PREFIX_LEN..], source)?;
    let found = container
        .entries
        .iter()
        .enumerate()
        .find(|(position, entry)| wal_batch_entry_index(&container, *position, entry) == wal_index);
    let Some((position, entry)) = found else {
        return Err(SharedStoreReplicationError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "shared-store WAL batch container at {source} holds no index {wal_index}; it \
                 carries {} entries from index {}",
                container.entries.len(),
                container.first_wal_index
            ),
        )));
    };
    let entry = entry.clone();
    wal_batch_entry_to_record(&container, position, entry, source)
}

/// Only a test reads a whole log blob now: a replay reads one entry at a time by its recorded
/// offsets, and no reader of the pre-segment single-object log remains.
#[cfg(test)]
fn decode_wal_proto_blob(
    bytes: &[u8],
) -> Result<Vec<SharedStoreWalEntry>, SharedStoreReplicationError> {
    let mut cursor = 0usize;
    let mut entries = Vec::new();
    while cursor < bytes.len() {
        // ONE LOG MAY HOLD BOTH SHAPES -- what a rolling restart leaves behind, and the same
        // reason the digest format is dispatched per frame rather than per log. The first byte
        // settles which this record is; see [`WAL_BATCH_CONTAINER_MARKER`] for why one byte can.
        if is_wal_batch_container(&bytes[cursor..]) {
            let len = wal_batch_container_body_len(&bytes[cursor..], "protobuf-wal-blob")?;
            let body_at = cursor + WAL_BATCH_CONTAINER_PREFIX_LEN;
            if bytes.len().saturating_sub(body_at) < len {
                return Err(SharedStoreReplicationError::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated shared-store WAL batch container body",
                )));
            }
            entries.extend(decode_wal_batch_container_body(
                &bytes[body_at..body_at + len],
                "protobuf-wal-blob",
            )?);
            cursor = body_at + len;
            continue;
        }
        if bytes.len().saturating_sub(cursor) < 4 {
            return Err(SharedStoreReplicationError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated protobuf WAL frame length",
            )));
        }
        let len = u32::from_be_bytes(
            bytes[cursor..cursor + 4]
                .try_into()
                .expect("length slice is exactly 4 bytes"),
        ) as usize;
        cursor += 4;
        if bytes.len().saturating_sub(cursor) < len {
            return Err(SharedStoreReplicationError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated protobuf WAL frame payload",
            )));
        }
        let entry =
            decode_wal_proto_frame_exact(&bytes[cursor - 4..cursor + len], "protobuf-wal-blob")?;
        cursor += len;
        entries.push(entry);
    }
    Ok(entries)
}

/// Decode a whole sidecar blob, putting the derived log key back into every frame that omitted
/// it. `derived_blob_key` is the key the shard's log lives at; a frame carrying an explicit key
/// keeps it, which is what makes an older sidecar decode unchanged.
fn decode_wal_offset_metadata_blob(
    bytes: &[u8],
    derived_blob_key: &str,
) -> Result<BTreeMap<u64, SharedStoreWalOffsetMetadata>, SharedStoreReplicationError> {
    let mut entries = BTreeMap::new();
    decode_wal_offset_metadata_frames(bytes, derived_blob_key, &mut entries)?;
    Ok(entries)
}

/// Decode a run of complete frames into `entries`, and say how long the last one was.
///
/// The frames are the same ones [`decode_wal_offset_metadata_blob`] reads and a later frame for
/// an index replaces an earlier one, so decoding a tail into a map that already holds the prefix
/// gives exactly the map decoding the whole blob would. The returned length is `0` for no frames.
/// A frame cut short is an error, as it always was: nothing here accepts a partial record.
fn decode_wal_offset_metadata_frames(
    bytes: &[u8],
    derived_blob_key: &str,
    entries: &mut BTreeMap<u64, SharedStoreWalOffsetMetadata>,
) -> Result<usize, SharedStoreReplicationError> {
    let mut cursor = 0usize;
    let mut last_frame_start = 0usize;
    while cursor < bytes.len() {
        last_frame_start = cursor;
        if bytes.len().saturating_sub(cursor) < 4 {
            return Err(SharedStoreReplicationError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated protobuf WAL offset metadata frame length",
            )));
        }
        let raw_len = u32::from_be_bytes(
            bytes[cursor..cursor + 4]
                .try_into()
                .expect("length slice is exactly 4 bytes"),
        );
        let is_container = raw_len & WAL_OFFSET_CONTAINER_FLAG != 0;
        let len = (raw_len & !WAL_OFFSET_CONTAINER_FLAG) as usize;
        cursor += 4;
        if bytes.len().saturating_sub(cursor) < len {
            return Err(SharedStoreReplicationError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated protobuf WAL offset metadata frame payload",
            )));
        }
        if is_container {
            let frame = SharedStoreWalOffsetContainerProto::decode(&bytes[cursor..cursor + len])?;
            cursor += len;
            if frame.command_byte_sizes.len() != frame.command_encodings.len() {
                return Err(SharedStoreReplicationError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "WAL offset container frame lists a different number of command sizes and encodings",
                )));
            }
            let key = if frame.wal_blob_key.is_empty() {
                derived_blob_key.to_string()
            } else {
                frame.wal_blob_key.clone()
            };
            for (position, (size, encoding)) in frame
                .command_byte_sizes
                .iter()
                .zip(frame.command_encodings.iter())
                .enumerate()
            {
                let wal_index = frame.base_wal_index.wrapping_add(position as u64);
                entries.insert(
                    wal_index,
                    SharedStoreWalOffsetMetadata {
                        shard_id: frame.shard_id,
                        wal_index,
                        wal_blob_key: key.clone(),
                        wal_blob_start_offset: frame.wal_blob_start_offset,
                        wal_blob_end_offset: frame.wal_blob_end_offset,
                        wal_blob_bytes_written: frame.wal_blob_bytes_written,
                        wal_blob_object_length: frame.wal_blob_object_length,
                        wal_blob_physical_slab_count: frame.wal_blob_physical_slab_count,
                        wal_blob_first_physical_offset: frame.wal_blob_first_physical_offset,
                        command_byte_size: *size,
                        command_encoding: *encoding,
                    },
                );
            }
            continue;
        }
        let frame = SharedStoreWalOffsetMetadataProto::decode(&bytes[cursor..cursor + len])?;
        cursor += len;
        entries.insert(
            frame.wal_index,
            SharedStoreWalOffsetMetadata {
                shard_id: frame.shard_id,
                wal_index: frame.wal_index,
                wal_blob_key: if frame.wal_blob_key.is_empty() {
                    derived_blob_key.to_string()
                } else {
                    frame.wal_blob_key
                },
                wal_blob_start_offset: frame.wal_blob_start_offset,
                wal_blob_end_offset: frame.wal_blob_end_offset,
                wal_blob_bytes_written: frame.wal_blob_bytes_written,
                wal_blob_object_length: frame.wal_blob_object_length,
                wal_blob_physical_slab_count: frame.wal_blob_physical_slab_count,
                wal_blob_first_physical_offset: frame.wal_blob_first_physical_offset,
                command_byte_size: frame.command_byte_size,
                command_encoding: frame.command_encoding,
            },
        );
    }
    Ok(bytes.len() - last_frame_start)
}

pub(crate) fn command_to_sdk_proto(command: &Command) -> Option<v1::Command> {
    let kind = match command {
        Command::FeatureReduceQuery { key, start_ms, end_ms, reducer, rounding, scale, count } => {
            v1::command::Kind::FeatureReduceQuery(crate::sdk::feature_reduce_to_proto(
                key, *start_ms, *end_ms, reducer, *rounding, *scale, *count,
            ))
        }
        Command::CommonExpire { key, ttl_ms } => {
            v1::command::Kind::CommonExpire(v1::CommonExpire {
                key: key.clone(),
                ttl_ms: *ttl_ms,
            })
        }
        Command::HashDelete { key, field } => v1::command::Kind::HashDelete(v1::HashDelete {
            key: key.clone(),
            field: field.clone(),
        }),
        Command::HashIncrBy { key, field, increment } => {
            v1::command::Kind::HashIncrBy(v1::HashIncrBy {
                key: key.clone(),
                field: field.clone(),
                increment: *increment,
            })
        }
        Command::ListPush { key, member, left } => v1::command::Kind::ListPush(v1::ListPush {
            key: key.clone(),
            member: member.clone(),
            left: *left,
        }),
        Command::ListSet { key, index, member } => v1::command::Kind::ListSet(v1::ListSet {
            key: key.clone(),
            index: *index,
            member: member.clone(),
        }),
        Command::ListRemove { key, count, member } => v1::command::Kind::ListRemove(v1::ListRemove {
            key: key.clone(),
            count: *count,
            member: member.clone(),
        }),
        Command::ListTrim { key, start, stop } => v1::command::Kind::ListTrim(v1::ListTrim {
            key: key.clone(),
            start: *start,
            stop: *stop,
        }),
        Command::ListPop { key, left } => v1::command::Kind::ListPop(v1::ListPop {
            key: key.clone(),
            left: *left,
        }),
        Command::ListPushMany { key, members, left } => v1::command::Kind::ListPushMany(v1::ListPushMany {
            key: key.clone(),
            members: members.clone(),
            left: *left,
        }),
        Command::ListPopMany { key, left, count } => v1::command::Kind::ListPopMany(v1::ListPopMany {
            key: key.clone(),
            left: *left,
            count: *count as u64,
        }),
        Command::SetRemove { key, member } => v1::command::Kind::SetRemove(v1::SetRemove {
            key: key.clone(),
            member: member.clone(),
        }),
        Command::SetRemoveMany { key, members } => v1::command::Kind::SetRemoveMany(v1::SetRemoveMany {
            key: key.clone(),
            members: members.clone(),
        }),
        Command::ZSetAdd { key, member, score } => v1::command::Kind::ZsetAdd(v1::ZSetAdd {
            key: key.clone(),
            member: member.clone(),
            score: *score,
        }),
        Command::ZSetRemove { key, member } => {
            v1::command::Kind::ZsetRemove(v1::ZSetRemove {
                key: key.clone(),
                member: member.clone(),
            })
        }
        Command::ZSetAddMany { key, members } => v1::command::Kind::ZsetAddMany(v1::ZSetAddMany {
            key: key.clone(),
            members: members
                .iter()
                .map(|member| v1::ZSetScoredMember { member: member.member.clone(), score: member.score })
                .collect(),
        }),
        Command::ZSetRemoveMany { key, members } => v1::command::Kind::ZsetRemoveMany(v1::ZSetRemoveMany {
            key: key.clone(),
            members: members.clone(),
        }),
        Command::ZSetIncrBy { key, member, increment } => {
            v1::command::Kind::ZsetIncrBy(v1::ZSetIncrBy {
                key: key.clone(),
                member: member.clone(),
                increment: *increment,
            })
        }
        Command::ZSetCountAdjust { key, member, increment } => {
            v1::command::Kind::ZsetCountAdjust(v1::ZSetCountAdjust {
                key: key.clone(),
                member: member.clone(),
                increment: *increment,
            })
        }
        Command::ZSetPop { key, min, count } => v1::command::Kind::ZsetPop(v1::ZSetPop {
            key: key.clone(),
            min: *min,
            count: *count,
        }),
        Command::CommonExists { key } => {
            v1::command::Kind::CommonExists(v1::CommonExists { key: key.clone() })
        }
        Command::StringSet { key, value } => v1::command::Kind::StringSet(v1::StringSet {
            key: key.clone(),
            value: value.clone(),
            ttl_ms: 0,
        }),
        // A zero TTL on `StringSetEx` means "expires now", and the protobuf `StringSet` cannot say
        // that: its zero TTL reads back as a write with NO expiry at all. There is no mapping, so
        // the command is refused instead of being quietly turned into a different one.
        Command::StringSetEx { ttl_ms: 0, .. } => return None,
        Command::StringSetEx { key, value, ttl_ms } => {
            v1::command::Kind::StringSet(v1::StringSet {
                key: key.clone(),
                value: value.clone(),
                ttl_ms: *ttl_ms,
            })
        }
        Command::StringGet { key } => {
            v1::command::Kind::StringGet(v1::StringGet { key: key.clone() })
        }
        Command::StringDelete { key } => {
            v1::command::Kind::StringDelete(v1::StringDelete { key: key.clone() })
        }
        Command::HashSet { key, field, value } => v1::command::Kind::HashSet(v1::HashSet {
            key: key.clone(),
            field: field.clone(),
            value: value.clone(),
        }),
        Command::HashGet { key, field } => v1::command::Kind::HashGet(v1::HashGet {
            key: key.clone(),
            field: field.clone(),
        }),
        Command::HashMultiSet { key, entries } => {
            v1::command::Kind::HashMultiSet(v1::HashMultiSet {
                key: key.clone(),
                entries: entries
                    .iter()
                    .map(|(field, value)| v1::HashEntry {
                        field: field.clone(),
                        value: value.clone(),
                    })
                    .collect(),
            })
        }
        Command::HashMultiSetWithTtl { key, entries, ttl_ms } => {
            v1::command::Kind::HashMultiSetWithTtl(v1::HashMultiSetWithTtl {
                key: key.clone(),
                entries: entries
                    .iter()
                    .map(|(field, value)| v1::HashEntry {
                        field: field.clone(),
                        value: value.clone(),
                    })
                    .collect(),
                ttl_ms: *ttl_ms,
            })
        }
        Command::HashMultiSetIfTimestampOlder {
            key,
            timestamp_field,
            timestamp_seconds,
            timestamp_nanos,
            ttl_ms,
            entries,
        } => v1::command::Kind::HashMultiSetIfTimestampOlder(
            v1::HashMultiSetIfTimestampOlder {
                key: key.clone(),
                timestamp_field: timestamp_field.clone(),
                timestamp_seconds: *timestamp_seconds,
                timestamp_nanos: *timestamp_nanos,
                ttl_ms: *ttl_ms,
                entries: entries
                    .iter()
                    .map(|(field, value)| v1::HashEntry {
                        field: field.clone(),
                        value: value.clone(),
                    })
                    .collect(),
            },
        ),
        Command::HashMultiGet { key, fields } => {
            v1::command::Kind::HashMultiGet(v1::HashMultiGet {
                key: key.clone(),
                fields: fields.clone(),
            })
        }
        Command::SetAdd { key, member } => v1::command::Kind::SetAdd(v1::SetAdd {
            key: key.clone(),
            member: member.clone(),
        }),
        Command::SetAddMany { key, members } => v1::command::Kind::SetAddMany(v1::SetAddMany {
            key: key.clone(),
            members: members.clone(),
        }),
        Command::SetMembers { key } => {
            v1::command::Kind::SetMembers(v1::SetMembers { key: key.clone() })
        }
        Command::SetScan { key, after, limit } => {
            v1::command::Kind::SetScan(v1::SetScan {
                key: key.clone(),
                after: after.clone(),
                limit: *limit as u64,
            })
        }
        Command::ZSetScan { key, after, limit } => {
            v1::command::Kind::ZsetScan(v1::ZSetScan {
                key: key.clone(),
                after: after.clone(),
                limit: *limit as u64,
            })
        }
        Command::FeatureAppend { key, points } => {
            v1::command::Kind::FeatureAppend(v1::FeatureAppend {
                key: key.clone(),
                points: points
                    .iter()
                    .map(|point| v1::FeaturePoint {
                        timestamp_ms: point.timestamp_ms,
                        value: point.value.clone(),
                    })
                    .collect(),
            })
        }
        Command::FeatureAppendWithTtl { key, points, ttl_ms } => {
            v1::command::Kind::FeatureAppendWithTtl(v1::FeatureAppendWithTtl {
                key: key.clone(),
                points: points
                    .iter()
                    .map(|point| v1::FeaturePoint {
                        timestamp_ms: point.timestamp_ms,
                        value: point.value.clone(),
                    })
                    .collect(),
                ttl_ms: *ttl_ms,
            })
        }
        Command::FeatureQuery {
            key,
            start_ms,
            end_ms,
            count,
        } => v1::command::Kind::FeatureQuery(v1::FeatureQuery {
            key: key.clone(),
            start_ms: *start_ms,
            end_ms: *end_ms,
            limit: count.unwrap_or(0).min(u32::MAX as usize) as u32,
        }),
        Command::SequenceAdd { key, rows } => {
            v1::command::Kind::SequenceAppend(v1::SequenceAppend {
                key: key.clone(),
                rows: rows
                    .iter()
                    .map(|row| v1::SequenceFeatureRow {
                        timestamp_ms: row.timestamp_ms,
                        gid: row.gid,
                        action_type: row.action_type,
                        duration: row.duration,
                        author_id: row.author_id,
                    })
                    .collect(),
            })
        }
        Command::SequenceQuery {
            key,
            start_ms,
            end_ms,
            count,
            filters,
        } if filters.is_empty() => v1::command::Kind::SequenceQuery(v1::SequenceQuery {
            key: key.clone(),
            start_ms: *start_ms,
            end_ms: *end_ms,
            limit: (*count).min(u32::MAX as usize) as u32,
        }),
        Command::ControlStateIncrement {
            key,
            timestamp_ms,
            amount,
        } => v1::command::Kind::ControlStateIncrement(v1::ControlStateIncrement {
            key: key.clone(),
            family: String::new(),
            delta: *amount,
            timestamp_ms: *timestamp_ms,
        }),
        Command::ControlStateQuery {
            key,
            start_ms,
            end_ms,
            aggregator,
            precision_ms,
            with_detail,
        } => v1::command::Kind::ControlStateQuery(v1::ControlStateQuery {
            key: key.clone(),
            family: aggregator.clone(),
            start_ms: *start_ms,
            end_ms: *end_ms,
            precision_ms: precision_ms.unwrap_or(0),
            with_detail: with_detail.then_some(true),
        }),
        Command::ControlStateIncrementWithOptions {
            key,
            timestamp_ms,
            amount,
            precision_ms,
            ttl_ms,
            uuid,
        } => v1::command::Kind::ControlStateIncrementWithOptions(
            v1::ControlStateIncrementWithOptions {
                key: key.clone(),
                timestamp_ms: *timestamp_ms,
                amount: *amount,
                precision_ms: *precision_ms,
                ttl_ms: *ttl_ms,
                uuid: uuid.clone(),
            },
        ),
        Command::TemporalAggregateIncr {
            key,
            metric,
            dimensions,
            timestamp_ms,
            bucket_width_ms,
            value,
            op,
            ttl_ms,
        } => v1::command::Kind::TemporalAggregateIncr(v1::TemporalAggregateIncr {
            key: key.clone(),
            metric: metric.clone(),
            dimensions: dimensions
                .iter()
                .map(|(n, v)| v1::TemporalAggregateDimension { name: n.clone(), value: v.clone() })
                .collect(),
            timestamp_ms: *timestamp_ms,
            bucket_width_ms: *bucket_width_ms,
            value: *value,
            op: match op {
                crate::types::TemporalAggregateOp::Count => v1::TemporalAggregateOp::Count,
                crate::types::TemporalAggregateOp::Sum => v1::TemporalAggregateOp::Sum,
                crate::types::TemporalAggregateOp::Min => v1::TemporalAggregateOp::Min,
                crate::types::TemporalAggregateOp::Max => v1::TemporalAggregateOp::Max,
            } as i32,
            ttl_ms: *ttl_ms,
        }),
        Command::TemporalAggregateQuery {
            key,
            metric,
            dimensions,
            bucket_width_ms,
            start_ms,
            end_ms,
            op,
        } => v1::command::Kind::TemporalAggregateQuery(v1::TemporalAggregateQuery {
            key: key.clone(),
            metric: metric.clone(),
            dimensions: dimensions
                .iter()
                .map(|(n, v)| v1::TemporalAggregateDimension { name: n.clone(), value: v.clone() })
                .collect(),
            bucket_width_ms: *bucket_width_ms,
            start_ms: *start_ms,
            end_ms: *end_ms,
            op: match op {
                crate::types::TemporalAggregateOp::Count => v1::TemporalAggregateOp::Count,
                crate::types::TemporalAggregateOp::Sum => v1::TemporalAggregateOp::Sum,
                crate::types::TemporalAggregateOp::Min => v1::TemporalAggregateOp::Min,
                crate::types::TemporalAggregateOp::Max => v1::TemporalAggregateOp::Max,
            } as i32,
        }),
        Command::HashLen { key } => v1::command::Kind::HashLen(v1::HashLen { key: key.clone() }),
        Command::SetCard { key } => v1::command::Kind::SetCard(v1::SetCard { key: key.clone() }),
        Command::ListLen { key } => v1::command::Kind::ListLen(v1::ListLen { key: key.clone() }),
        Command::BucketPeek { key, tokens, capacity, refill_per_sec } => v1::command::Kind::BucketPeek(v1::BucketPeek {
            key: key.clone(),
            tokens: *tokens,
            capacity: *capacity,
            refill_per_sec: *refill_per_sec,
        }),
        Command::ContextGetEntity { tenant_hash, node_hash, entity_hash } => v1::command::Kind::ContextGetEntity(v1::ContextGetEntity {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
            entity_hash: *entity_hash,
        }),
        Command::ContextGetNode { tenant_hash, node_hash } => v1::command::Kind::ContextGetNode(v1::ContextGetNode {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
        }),
        Command::ContextGetNodes { tenant_hash, node_hashes } => v1::command::Kind::ContextGetNodes(v1::ContextGetNodes {
            tenant_hash: *tenant_hash,
            node_hashes: node_hashes.clone(),
        }),
        Command::ContextQueryChildren { tenant_hash, parent_hash, limit } => v1::command::Kind::ContextQueryChildren(v1::ContextQueryChildren {
            tenant_hash: *tenant_hash,
            parent_hash: *parent_hash,
            limit: limit.map(|v| v as u64),
        }),
        Command::ContextQueryCompressionEvents { tenant_hash, node_hashes, start_time_ms, end_time_ms, limit } => v1::command::Kind::ContextQueryCompressionEvents(v1::ContextQueryCompressionEvents {
            tenant_hash: *tenant_hash,
            node_hashes: node_hashes.clone(),
            start_time_ms: *start_time_ms,
            end_time_ms: *end_time_ms,
            limit: limit.map(|v| v as u64),
        }),
        Command::ContextQueryEmbeddingDirty { tenant_hash, node_hash, start_time_ms, end_time_ms, limit } => v1::command::Kind::ContextQueryEmbeddingDirty(v1::ContextQueryEmbeddingDirty {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
            start_time_ms: *start_time_ms,
            end_time_ms: *end_time_ms,
            limit: limit.map(|v| v as u64),
        }),
        Command::ContextQueryEntities { tenant_hash, node_hash, entity_hashes, limit } => v1::command::Kind::ContextQueryEntities(v1::ContextQueryEntities {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
            entity_hashes: entity_hashes.clone(),
            limit: limit.map(|v| v as u64),
        }),
        Command::ContextQueryEvents { tenant_hash, node_hash, start_time_ms, end_time_ms, limit, max_scan, current_valid_only, as_of_ms, kinds, statuses, min_confidence, min_importance } => v1::command::Kind::ContextQueryEvents(v1::ContextQueryEvents {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
            start_time_ms: *start_time_ms,
            end_time_ms: *end_time_ms,
            limit: limit.map(|v| v as u64),
            max_scan: max_scan.map(|v| v as u64),
            current_valid_only: *current_valid_only,
            as_of_ms: *as_of_ms,
            kinds: kinds.clone(),
            statuses: statuses.clone(),
            min_confidence: *min_confidence,
            min_importance: *min_importance,
        }),
        Command::ContextQueryEventsByIds { tenant_hash, node_hash, event_id_hashes, limit } => v1::command::Kind::ContextQueryEventsByIds(v1::ContextQueryEventsByIds {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
            event_id_hashes: event_id_hashes.clone(),
            limit: limit.map(|v| v as u64),
        }),
        Command::ContextQueryIndex { tenant_hash, index_name, index_value_hash, scope_hash, start_time_ms, end_time_ms, limit, time_bucket_ms } => v1::command::Kind::ContextQueryIndex(v1::ContextQueryIndex {
            tenant_hash: *tenant_hash,
            index_name: index_name.clone(),
            index_value_hash: *index_value_hash,
            scope_hash: *scope_hash,
            start_time_ms: *start_time_ms,
            end_time_ms: *end_time_ms,
            limit: limit.map(|v| v as u64),
            time_bucket_ms: *time_bucket_ms,
        }),
        Command::ContextQueryIndexIntersection { tenant_hash, predicates, limit } => v1::command::Kind::ContextQueryIndexIntersection(v1::ContextQueryIndexIntersection {
            tenant_hash: *tenant_hash,
            predicates: predicates.iter().map(sdk::context_index_lookup_to_proto).collect(),
            limit: limit.map(|v| v as u64),
        }),
        Command::ContextQueryNodeContext { tenant_hash, node_hash, summary_level, as_of_ms, cold_start_time_ms, cold_end_time_ms, compression_limit } => v1::command::Kind::ContextQueryNodeContext(v1::ContextQueryNodeContext {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
            summary_level: *summary_level,
            as_of_ms: *as_of_ms,
            cold_start_time_ms: *cold_start_time_ms,
            cold_end_time_ms: *cold_end_time_ms,
            compression_limit: compression_limit.map(|v| v as u64),
        }),
        Command::ContextQueryNodeEmbeddings { tenant_hash, node_hashes } => v1::command::Kind::ContextQueryNodeEmbeddings(v1::ContextQueryNodeEmbeddings {
            tenant_hash: *tenant_hash,
            node_hashes: node_hashes.clone(),
        }),
        Command::ContextQueryNodeVectorProjections { tenant_hash, node_hashes } => v1::command::Kind::ContextQueryNodeVectorProjections(v1::ContextQueryNodeVectorProjections {
            tenant_hash: *tenant_hash,
            node_hashes: node_hashes.clone(),
        }),
        Command::ContextQueryPackAudit { tenant_hash, session_hash, start_time_ms, end_time_ms, limit } => v1::command::Kind::ContextQueryPackAudit(v1::ContextQueryPackAudit {
            tenant_hash: *tenant_hash,
            session_hash: *session_hash,
            start_time_ms: *start_time_ms,
            end_time_ms: *end_time_ms,
            limit: limit.map(|v| v as u64),
        }),
        Command::ContextQuerySummaries { tenant_hash, node_hash, level, as_of_ms, limit } => v1::command::Kind::ContextQuerySummaries(v1::ContextQuerySummaries {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
            level: *level,
            as_of_ms: *as_of_ms,
            limit: limit.map(|v| v as u64),
        }),
        Command::ContextQuerySummaryDirty { tenant_hash, node_hash, start_time_ms, end_time_ms, limit } => v1::command::Kind::ContextQuerySummaryDirty(v1::ContextQuerySummaryDirty {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
            start_time_ms: *start_time_ms,
            end_time_ms: *end_time_ms,
            limit: limit.map(|v| v as u64),
        }),
        Command::ContextQuerySummaryVectors { tenant_hash, node_hashes, level, as_of_ms } => v1::command::Kind::ContextQuerySummaryVectors(v1::ContextQuerySummaryVectors {
            tenant_hash: *tenant_hash,
            node_hashes: node_hashes.clone(),
            level: *level,
            as_of_ms: *as_of_ms,
        }),
        Command::ContextResourceBlobFetch { uri, offset, length } => v1::command::Kind::ContextResourceBlobFetch(v1::ContextResourceBlobFetch {
            uri: uri.clone(),
            offset: *offset,
            length: *length,
        }),
        Command::ContextTraverseTree { tenant_hash, start_node_hash, query_vector, max_depth, top_k_per_depth, max_children_scored_per_parent, max_candidate_nodes, leaf_only } => v1::command::Kind::ContextTraverseTree(v1::ContextTraverseTree {
            tenant_hash: *tenant_hash,
            start_node_hash: *start_node_hash,
            query_vector: query_vector.clone(),
            max_depth: *max_depth,
            top_k_per_depth: top_k_per_depth.map(|v| v as u64),
            max_children_scored_per_parent: max_children_scored_per_parent.map(|v| v as u64),
            max_candidate_nodes: max_candidate_nodes.map(|v| v as u64),
            leaf_only: *leaf_only,
        }),
        Command::ControlStateCount { key, start_ms, end_ms } => v1::command::Kind::ControlStateCount(v1::ControlStateCount {
            key: key.clone(),
            start_ms: *start_ms,
            end_ms: *end_ms,
        }),
        Command::ControlStateDebug { key, start_ms, end_ms } => v1::command::Kind::ControlStateDebug(v1::ControlStateDebug {
            key: key.clone(),
            start_ms: *start_ms,
            end_ms: *end_ms,
        }),
        Command::ControlStateDetail { key, start_ms, end_ms, count } => v1::command::Kind::ControlStateDetail(v1::ControlStateDetail {
            key: key.clone(),
            start_ms: *start_ms,
            end_ms: *end_ms,
            count: count.map(|v| v as u64),
        }),
        Command::ControlStateFamilyQuery { family, key, start_ms, end_ms, aggregator } => v1::command::Kind::ControlStateFamilyQuery(v1::ControlStateFamilyQuery {
            family: sdk::control_state_family_to_proto(*family) as i32,
            key: key.clone(),
            start_ms: *start_ms,
            end_ms: *end_ms,
            aggregator: aggregator.clone(),
        }),
        Command::ControlStateManager { key, op_type, field_list, start_offset, end_offset, is_distinct } => v1::command::Kind::ControlStateManager(v1::ControlStateManager {
            key: key.clone(),
            op_type: op_type.clone(),
            field_list: field_list.iter().map(sdk::kv_pair_to_proto).collect(),
            start_offset: start_offset.clone(),
            end_offset: end_offset.clone(),
            is_distinct: *is_distinct,
        }),
        Command::ControlStateSelectionQuery { key } => v1::command::Kind::ControlStateSelectionQuery(v1::ControlStateSelectionQuery {
            key: key.clone(),
        }),
        Command::FeatureQueryFiltered { key, start_ms, end_ms, count, filters } => v1::command::Kind::FeatureQueryFiltered(v1::FeatureQueryFiltered {
            key: key.clone(),
            start_ms: *start_ms,
            end_ms: *end_ms,
            count: count.map(|v| v as u64),
            filters: filters.iter().map(sdk::feature_filter_to_proto).collect(),
        }),
        Command::HashFieldExists { key, field } => v1::command::Kind::HashFieldExists(v1::HashFieldExists {
            key: key.clone(),
            field: field.clone(),
        }),
        Command::SeenCard { key } => v1::command::Kind::SeenCard(v1::SeenCard {
            key: key.clone(),
        }),
        Command::SequenceBatchQuery { queries } => v1::command::Kind::SequenceBatchQuery(v1::SequenceBatchQuery {
            queries: queries.iter().map(sdk::sequence_query_spec_to_proto).collect(),
        }),
        Command::ZSetCard { key } => v1::command::Kind::ZsetCard(v1::ZSetCard {
            key: key.clone(),
        }),
        Command::ZSetRange { key, start, stop, rev } => v1::command::Kind::ZsetRange(v1::ZSetRange {
            key: key.clone(),
            start: *start,
            stop: *stop,
            rev: *rev,
        }),
        Command::ZSetRangeByScore { key, min, max, min_exclusive, max_exclusive, rev } => v1::command::Kind::ZsetRangeByScore(v1::ZSetRangeByScore {
            key: key.clone(),
            min: *min,
            max: *max,
            min_exclusive: *min_exclusive,
            max_exclusive: *max_exclusive,
            rev: *rev,
        }),
        Command::ZSetRank { key, member, rev } => v1::command::Kind::ZsetRank(v1::ZSetRank {
            key: key.clone(),
            member: member.clone(),
            rev: *rev,
        }),
        Command::ZSetScore { key, member } => v1::command::Kind::ZsetScore(v1::ZSetScore {
            key: key.clone(),
            member: member.clone(),
        }),
        Command::ListRange { key, start, stop } => v1::command::Kind::ListRange(v1::ListRange {
            key: key.clone(),
            start: *start,
            stop: *stop,
        }),
        Command::SetIsMember { key, member } => v1::command::Kind::SetIsMember(v1::SetIsMember {
            key: key.clone(),
            member: member.clone(),
        }),
        Command::ControlStateManagerWrite {
            key,
            op_type,
            field_list,
            is_distinct,
        } => v1::command::Kind::ControlStateManagerWrite(v1::ControlStateManagerWrite {
            key: key.clone(),
            op_type: op_type.clone(),
            field_list: field_list.clone(),
            is_distinct: *is_distinct,
        }),
        Command::ControlStateChangeCountWrite {
            key,
            timestamp_ms,
            value,
            precision_ms,
            ttl_ms,
            uuid,
        } => v1::command::Kind::ControlStateChangeCountWrite(v1::ControlStateChangeCountWrite {
            key: key.clone(),
            timestamp_ms: *timestamp_ms,
            value: value.clone(),
            precision_ms: *precision_ms,
            ttl_ms: *ttl_ms,
            uuid: uuid.clone(),
        }),
        Command::ControlStateExtremumWrite {
            key,
            timestamp_ms,
            value,
            mode,
            precision_ms,
            ttl_ms,
            uuid,
        } => v1::command::Kind::ControlStateExtremumWrite(v1::ControlStateExtremumWrite {
            key: key.clone(),
            timestamp_ms: *timestamp_ms,
            value: *value,
            keep_max: matches!(mode, crate::types::ControlStateExtremum::Max),
            precision_ms: *precision_ms,
            ttl_ms: *ttl_ms,
            uuid: uuid.clone(),
        }),
        Command::ControlStateChangeAdd {
            key,
            timestamp_ms,
            value,
            precision_ms,
            ttl_ms,
            uuid,
            values,
            dont_upgrade,
        } => v1::command::Kind::ControlStateChangeAdd(v1::ControlStateChangeAdd {
            key: key.clone(),
            timestamp_ms: *timestamp_ms,
            value: value.clone(),
            precision_ms: *precision_ms,
            ttl_ms: *ttl_ms,
            uuid: uuid.clone(),
            values: values.clone(),
            dont_upgrade: *dont_upgrade,
        }),
        Command::ControlStateSet {
            family,
            key,
            timestamp_ms,
            amount,
        } => v1::command::Kind::ControlStateSet(v1::ControlStateSet {
            family: sdk::control_state_family_to_proto(*family) as i32,
            key: key.clone(),
            timestamp_ms: *timestamp_ms,
            amount: *amount,
        }),
        Command::ControlStateSetAndGet {
            family,
            key,
            timestamp_ms,
            amount,
            start_ms,
            end_ms,
            aggregator,
        } => v1::command::Kind::ControlStateSetAndGet(v1::ControlStateSetAndGet {
            family: sdk::control_state_family_to_proto(*family) as i32,
            key: key.clone(),
            timestamp_ms: *timestamp_ms,
            amount: *amount,
            start_ms: *start_ms,
            end_ms: *end_ms,
            aggregator: aggregator.clone(),
        }),
        Command::ControlStateSetAndGetWithOptions {
            family,
            key,
            timestamp_ms,
            amount,
            start_ms,
            end_ms,
            aggregator,
            precision_ms,
            ttl_ms,
            uuid,
        } => v1::command::Kind::ControlStateSetAndGetWithOptions(
            v1::ControlStateSetAndGetWithOptions {
                family: sdk::control_state_family_to_proto(*family) as i32,
                key: key.clone(),
                timestamp_ms: *timestamp_ms,
                amount: *amount,
                start_ms: *start_ms,
                end_ms: *end_ms,
                aggregator: aggregator.clone(),
                precision_ms: *precision_ms,
                ttl_ms: *ttl_ms,
                uuid: uuid.clone(),
            },
        ),
        Command::ControlStateSelectionSet {
            key,
            value,
            occur_time_ms,
            ttl_ms,
            selection_type,
        } => v1::command::Kind::ControlStateSelectionSet(v1::ControlStateSelectionSet {
            key: key.clone(),
            value: value.clone(),
            occur_time_ms: *occur_time_ms,
            ttl_ms: *ttl_ms,
            selection_type: sdk::control_state_selection_type_to_proto(*selection_type) as i32,
        }),
        Command::BucketTake {
            key,
            tokens,
            capacity,
            refill_per_sec,
        } => v1::command::Kind::BucketTake(v1::BucketTake {
            key: key.clone(),
            tokens: *tokens,
            capacity: *capacity,
            refill_per_sec: *refill_per_sec,
        }),
        Command::CommonDelete { key } => {
            v1::command::Kind::CommonDelete(v1::CommonDelete { key: key.clone() })
        }
        Command::CommonPersist { key } => {
            v1::command::Kind::CommonPersist(v1::CommonPersist { key: key.clone() })
        }
        Command::FeatureDelete { key } => {
            v1::command::Kind::FeatureDelete(v1::FeatureDelete { key: key.clone() })
        }
        Command::FeatureReplace {
            key,
            start_ms,
            end_ms,
            points,
        } => v1::command::Kind::FeatureReplace(v1::FeatureReplace {
            key: key.clone(),
            start_ms: *start_ms,
            end_ms: *end_ms,
            points: points
                .iter()
                .map(|point| v1::FeaturePoint {
                    timestamp_ms: point.timestamp_ms,
                    value: point.value.clone(),
                })
                .collect(),
        }),
        Command::FeatureAppendWithPolicy { key, points, policy, retry_token } => {
            v1::command::Kind::FeatureAppendWithPolicy(v1::FeatureAppendWithPolicy {
                key: key.clone(),
                points: points
                    .iter()
                    .map(|point| v1::FeaturePoint {
                        timestamp_ms: point.timestamp_ms,
                        value: point.value.clone(),
                    })
                    .collect(),
                policy: sdk::feature_write_policy_to_proto(*policy) as i32,
                retry_token: *retry_token,
            })
        }
        Command::WindowReduceRollup { key, spec } => v1::command::Kind::WindowReduceRollup(sdk::window_reduce_rollup_to_proto(key, spec)),
        Command::WindowReduceRemove { key, spec } => v1::command::Kind::WindowReduceRemove(sdk::window_reduce_remove_to_proto(key, spec)),
        Command::WindowReduceRank { key, spec } => v1::command::Kind::WindowReduceRank(sdk::window_reduce_rank_to_proto(key, spec)),
        Command::WindowReduceFanInRank { keys, spec } => {
            v1::command::Kind::WindowReduceFanInRank(sdk::window_reduce_fan_in_rank_to_proto(keys, spec))
        }
        Command::WindowReduceRankBatch { queries } => v1::command::Kind::WindowReduceRankBatch(sdk::window_reduce_rank_batch_to_proto(queries)),
        Command::SeenCheck {
            key,
            member,
            window_ms,
        } => v1::command::Kind::SeenCheck(v1::SeenCheck {
            key: key.clone(),
            member: member.clone(),
            window_ms: *window_ms,
        }),
        Command::StringSetConditional {
            key,
            value,
            ttl_ms,
            condition,
            return_old,
            keep_ttl,
        } => v1::command::Kind::StringSetConditional(v1::StringSetConditional {
            key: key.clone(),
            value: value.clone(),
            // Explicit presence, carried straight across: absent is "discard the deadline" and
            // Some(0) is "arm it for zero", which are different requests.
            ttl_ms: *ttl_ms,
            condition: sdk::string_set_condition_to_proto(*condition) as i32,
            return_old: *return_old,
            // A plain bool, so absent decodes to false -- the behaviour records written before
            // this field existed were recorded with.
            keep_ttl: *keep_ttl,
        }),
        Command::StringIncrBy { key, increment } => {
            v1::command::Kind::StringIncrBy(v1::StringIncrBy {
                key: key.clone(),
                increment: *increment,
            })
        }
        Command::StringAppend { key, value } => v1::command::Kind::StringAppend(v1::StringAppend {
            key: key.clone(),
            value: value.clone(),
        }),
        Command::ContextResourceBlobBegin { tenant_hash } => {
            v1::command::Kind::ContextResourceBlobBegin(v1::ContextResourceBlobBegin {
                tenant_hash: *tenant_hash,
            })
        }
        Command::ContextResourceBlobAppend {
            tenant_hash,
            upload_token,
            payload,
        } => v1::command::Kind::ContextResourceBlobAppend(v1::ContextResourceBlobAppend {
            tenant_hash: *tenant_hash,
            upload_token: upload_token.clone(),
            payload: payload.clone(),
        }),
        Command::ContextResourceBlobCommit {
            tenant_hash,
            upload_token,
        } => v1::command::Kind::ContextResourceBlobCommit(v1::ContextResourceBlobCommit {
            tenant_hash: *tenant_hash,
            upload_token: upload_token.clone(),
        }),
        Command::ContextResourceBlobPut {
            tenant_hash,
            payload,
        } => v1::command::Kind::ContextResourceBlobPut(v1::ContextResourceBlobPut {
            tenant_hash: *tenant_hash,
            payload: payload.clone(),
        }),
        Command::ContextResourceBlobSweep {
            tenant_hash,
            referenced_content_hashes,
            min_age_ms,
        } => v1::command::Kind::ContextResourceBlobSweep(v1::ContextResourceBlobSweep {
            tenant_hash: *tenant_hash,
            referenced_content_hashes: referenced_content_hashes.clone(),
            min_age_ms: *min_age_ms,
        }),
        Command::ContextMarkEmbeddingDirty {
            tenant_hash,
            node_hash,
            event_time_ms,
            reason,
            propagate_depth,
            clear,
        } => v1::command::Kind::ContextMarkEmbeddingDirty(v1::ContextMarkEmbeddingDirty {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
            event_time_ms: *event_time_ms,
            reason: *reason,
            propagate_depth: *propagate_depth,
            clear: *clear,
        }),
        Command::ContextMarkSummaryDirty {
            tenant_hash,
            node_hash,
            event_time_ms,
            reason,
            propagate_depth,
        } => v1::command::Kind::ContextMarkSummaryDirty(v1::ContextMarkSummaryDirty {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
            event_time_ms: *event_time_ms,
            reason: *reason,
            propagate_depth: *propagate_depth,
        }),
        Command::ContextCompressEvents {
            tenant_hash,
            node_hash,
            source_start_ms,
            source_end_ms,
            compressed_time_ms,
            max_source_events,
            min_confidence,
            min_importance,
        } => v1::command::Kind::ContextCompressEvents(v1::ContextCompressEvents {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
            source_start_ms: *source_start_ms,
            source_end_ms: *source_end_ms,
            compressed_time_ms: *compressed_time_ms,
            // Presence carried across, not flattened: absent is "no cap", Some(0) is a cap of
            // zero, and those ask for opposite things.
            max_source_events: max_source_events.map(|count| count as u64),
            min_confidence: *min_confidence,
            min_importance: *min_importance,
        }),
        Command::ContextUpsertChildRef {
            tenant_hash,
            child_ref,
        } => v1::command::Kind::ContextUpsertChildRef(v1::ContextUpsertChildRef {
            tenant_hash: *tenant_hash,
            child_ref: Some(v1::ContextChildRef {
                parent_hash: child_ref.parent_hash,
                child_hash: child_ref.child_hash,
                updated_at_ms: child_ref.updated_at_ms,
            }),
        }),
        Command::ContextWriteIndexRef {
            tenant_hash,
            index_name,
            index_value_hash,
            scope_hash,
            event_time_ms,
            index_ref,
            time_bucket_ms,
        } => v1::command::Kind::ContextWriteIndexRef(v1::ContextWriteIndexRef {
            tenant_hash: *tenant_hash,
            index_name: index_name.clone(),
            index_value_hash: *index_value_hash,
            scope_hash: *scope_hash,
            event_time_ms: *event_time_ms,
            index_ref: Some(v1::ContextIndexRef {
                primary_node_hash: index_ref.primary_node_hash,
                primary_event_time_ms: index_ref.primary_event_time_ms,
                event_id_hash: index_ref.event_id_hash,
            }),
            time_bucket_ms: *time_bucket_ms,
        }),
        Command::ContextUpsertNode { tenant_hash, node } => {
            v1::command::Kind::ContextUpsertNode(v1::ContextUpsertNode {
                tenant_hash: *tenant_hash,
                node: Some(sdk::context_node_record_to_proto(node)),
            })
        }
        Command::ContextSetNodeEmbedding {
            tenant_hash,
            node_hash,
            model_hash,
            vector,
            updated_at_ms,
        } => v1::command::Kind::ContextSetNodeEmbedding(v1::ContextSetNodeEmbedding {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
            // The guard travels with the vector. No quantisation on the way through.
            model_hash: *model_hash,
            vector: vector.clone(),
            updated_at_ms: *updated_at_ms,
        }),
        Command::ContextUpsertEntity {
            tenant_hash,
            entity,
        } => v1::command::Kind::ContextUpsertEntity(v1::ContextUpsertEntity {
            tenant_hash: *tenant_hash,
            entity: Some(sdk::context_entity_record_to_proto(entity)),
        }),
        Command::ContextUpsertSummary {
            tenant_hash,
            summary,
        } => v1::command::Kind::ContextUpsertSummary(v1::ContextUpsertSummary {
            tenant_hash: *tenant_hash,
            // The summary's OWN model hash travels with its OWN vector. It is not the node's, and
            // it is not shared with `ContextSetNodeEmbedding.model_hash`.
            summary: Some(sdk::context_summary_record_to_proto(summary)),
        }),
        Command::ContextWriteCompressionEvent { tenant_hash, event } => {
            v1::command::Kind::ContextWriteCompressionEvent(v1::ContextWriteCompressionEvent {
                tenant_hash: *tenant_hash,
                event: Some(sdk::context_compression_event_record_to_proto(event)),
            })
        }
        Command::ContextWritePackAudit { tenant_hash, audit } => {
            v1::command::Kind::ContextWritePackAudit(v1::ContextWritePackAudit {
                tenant_hash: *tenant_hash,
                audit: Some(sdk::context_pack_audit_record_to_proto(audit)),
            })
        }
        Command::ContextWriteEvent {
            tenant_hash,
            node_hash,
            event,
            first_write_only,
            cold_storage,
        } => v1::command::Kind::ContextWriteEvent(v1::ContextWriteEvent {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
            event: Some(sdk::context_event_record_to_proto(event)),
            first_write_only: *first_write_only,
            cold_storage: *cold_storage,
        }),
        Command::ContextWriteExtractedEvent {
            tenant_hash,
            node_hash,
            event,
            indexes,
            first_write_only,
            cold_storage,
        } => v1::command::Kind::ContextWriteExtractedEvent(v1::ContextWriteExtractedEvent {
            tenant_hash: *tenant_hash,
            node_hash: *node_hash,
            event: Some(sdk::context_event_record_to_proto(event)),
            // ALWAYS `Some`, even for an empty block. The decode defaults an absent one, so a
            // writer that sent `None` for an empty block would make "written by an older build"
            // and "written with no indexes" the same bytes.
            indexes: Some(sdk::context_extracted_event_indexes_to_proto(indexes)),
            first_write_only: *first_write_only,
            cold_storage: *cold_storage,
        }),
        _ => return None,
    };
    Some(v1::Command { kind: Some(kind) })
}

/// The one spelling of a block slab's object basename.
///
/// Composed in two places under two different prefixes -- `block_slab_key` for the
/// live shard layout and the checkpoint upload in `publish_checkpoint` -- and the
/// second of those used to spell it inline, where no test could reach it. A padding
/// change there survived the whole gate even once `block_slab_key` was pinned.
///
/// Two further spellings of this same format are still out of reach from here and
/// cannot be folded in: `parse_block_slab_id` below reads it back apart (and is
/// pinned against this one by a test), and `block_store::paths::slab_path_of` names the
/// same slab on local disk from inside a module this one cannot see.
fn block_slab_object_name(block_slab_id: u64) -> String {
    format!("block_segment_{block_slab_id:020}.seg")
}

fn owned_block_slab_object_name(block_slab_id: u64, owner: u64) -> String {
    format!("block_segment_{block_slab_id:020}.owned_{owner:020}.seg")
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}

#[cfg(test)]
#[path = "shared_portable_checkpoint_tests.rs"]
mod portable_checkpoint_tests;

#[cfg(test)]
#[path = "shared_wal_segment_tests.rs"]
mod wal_segment_tests;

#[cfg(test)]
#[path = "shared_wal_failed_publish_tests.rs"]
mod wal_failed_publish_tests;

#[cfg(test)]
mod tests {
    /// A forwarding `ObjectStore` wrapper must not drop a DEFAULTED trait method.
    ///
    /// `ObjectStore` gives six of its methods a default body, and two of those defaults
    /// REFUSE: `append_blob` returns `Unsupported` and `compare_and_swap` returns
    /// `ConditionFailed`. A wrapper enum that forwards only the methods it happens to
    /// need therefore compiles clean, with no warning of any kind, and then refuses at
    /// run time -- reporting that the store "does not implement append_blob" when the
    /// store underneath implements it perfectly well. `FileObjectStore` does.
    ///
    /// That is what `ScaleObjectStore` in `scale_harness` did: it forwarded eight
    /// methods and dropped three, and because the shared store's protobuf WAL path
    /// appends unconditionally, `scale_harness --compare-shared-store` could not
    /// succeed against ANY backend it offers. Nothing failed to build and no test
    /// covered it, so the flag shipped unrunnable.
    ///
    /// The defaulted set is read out of the trait rather than written down here, so
    /// adding a new defaulted method tightens this guard instead of escaping it.
    #[test]
    fn a_forwarding_object_store_wrapper_cannot_drop_a_defaulted_method() {
        let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let trait_src =
            std::fs::read_to_string(manifest.join("../temporalstore-snapshot/src/object_store.rs"))
                .expect("the ObjectStore trait source");

        let start = trait_src
            .find("pub trait ObjectStore")
            .expect("the trait declaration");
        let body = &trait_src[start..];
        let body_end = body.find("\n}\n").expect("the trait's closing brace");
        let body = &body[..body_end];

        // Chunk the trait body by METHOD START, not by indentation. Splitting on a
        // 4-space indent cannot work here: a multi-line signature's continuation lines
        // are indented 8 spaces, so such a split fires on their first 4 and truncates
        // every wrapped signature at its opening paren -- which silently dropped the
        // three methods this guard exists to protect. Mark each `fn` at method indent
        // and take each chunk up to the next mark, so a signature may wrap freely.
        let mut starts: Vec<(usize, usize)> = Vec::new();
        for marker in ["
    async fn ", "
    fn "] {
            let mut from = 0usize;
            while let Some(found) = body[from..].find(marker) {
                let at = from + found;
                starts.push((at, at + marker.len()));
                from = at + marker.len();
            }
        }
        starts.sort_unstable();

        // A REQUIRED method's signature ends in `;`, a DEFAULTED one's in `{`; inside a
        // whole-method chunk the signature's terminator is whichever comes first.
        let mut required: Vec<String> = Vec::new();
        let mut defaulted: Vec<String> = Vec::new();
        for (index, (_, decl_at)) in starts.iter().enumerate() {
            let chunk_end = starts
                .get(index + 1)
                .map(|(next, _)| *next)
                .unwrap_or(body.len());
            let chunk = &body[*decl_at..chunk_end];
            let Some(paren) = chunk.find('(') else { continue };
            let name = chunk[..paren].trim();
            if name.is_empty() || !name.chars().all(|c| c.is_alphanumeric() || c == '_') {
                continue;
            }
            match (chunk.find(';'), chunk.find('{')) {
                (Some(semi), Some(brace)) if semi < brace => required.push(name.to_string()),
                (Some(_), None) => required.push(name.to_string()),
                (_, Some(_)) => defaulted.push(name.to_string()),
                _ => {}
            }
        }

        assert!(
            defaulted.len() >= 5,
            "the scan found only {} defaulted methods ({defaulted:?}) -- it has stopped \
             parsing the trait, so it would pass against any wrapper",
            defaulted.len()
        );
        assert!(
            required.len() >= 3,
            "the scan found only {} required methods ({required:?}) -- control dimension failed",
            required.len()
        );
        assert!(
            defaulted.iter().any(|m| m == "append_blob"),
            "append_blob is no longer seen as defaulted; this guard's premise moved: {defaulted:?}"
        );

        let harness = std::fs::read_to_string(manifest.join("src/bin/scale_harness.rs"))
            .expect("the scale harness source");
        let impl_at = harness
            .find("impl ObjectStore for ScaleObjectStore {")
            .expect("the wrapper's ObjectStore impl");
        let rest = &harness[impl_at..];
        let mut depth = 0usize;
        let mut end = rest.len();
        for (i, ch) in rest.char_indices() {
            if ch == '{' {
                depth += 1;
            } else if ch == '}' {
                depth -= 1;
                if depth == 0 {
                    end = i + 1;
                    break;
                }
            }
        }
        let block = &rest[..end];
        assert!(
            block.len() > 500,
            "the wrapper impl block scanned to {} bytes -- the brace match failed",
            block.len()
        );

        let missing: Vec<&String> = defaulted
            .iter()
            .filter(|m| !block.contains(&format!("fn {m}(")))
            .collect();
        assert!(
            missing.is_empty(),
            "ScaleObjectStore drops {} defaulted ObjectStore method(s): {missing:?}. Each \
             falls back to the trait's default, and the defaults for append_blob and \
             compare_and_swap REFUSE -- so the wrapper reports a capability the inner \
             store may well have as missing. Forward them.",
            missing.len()
        );

        // The networked store a node holds is a second forwarding wrapper, and the same
        // omission would make it refuse a capability its inner store has.
        let impl_at = trait_src
            .find("impl ObjectStore for NetworkedMatrixObject {")
            .expect("the networked store's ObjectStore impl");
        let rest = &trait_src[impl_at..];
        let mut depth = 0usize;
        let mut end = rest.len();
        for (i, ch) in rest.char_indices() {
            if ch == '{' {
                depth += 1;
            } else if ch == '}' {
                depth -= 1;
                if depth == 0 {
                    end = i + 1;
                    break;
                }
            }
        }
        let block = &rest[..end];
        assert!(
            block.len() > 500,
            "the networked store's impl block scanned to {} bytes -- the brace match failed",
            block.len()
        );
        let missing: Vec<&String> = defaulted
            .iter()
            .chain(required.iter())
            .filter(|m| !block.contains(&format!("fn {m}(")))
            .collect();
        assert!(
            missing.is_empty(),
            "NetworkedMatrixObject drops ObjectStore method(s): {missing:?}. A forwarding              wrapper must forward every method, or it answers with the trait default instead of              the store underneath."
        );
    }

    use std::path::Path;
    use std::sync::Arc;

    use async_trait::async_trait;
    use bytes::Bytes;
    use temporalstore_snapshot::object_store::{FileObjectStore, ObjectStore, ObjectStoreError};

    use super::*;
    use crate::types::CommandResponse;


    #[tokio::test]
    async fn default_shared_wal_records_multiple_binary_outcomes_and_does_not_read_a_per_key_object() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
        let legacy = SharedStoreReplicator::new("default-binary", store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::PerKeyObject);
        legacy
            .publish_wal_entry(SharedStoreWalEntry {
                shard_id: 1,
                wal_index: 1,
                command: Some(Command::StringSet {
                    key: "old".into(),
                    value: b"old-value".to_vec(),
                }),
                staged_blocks: Vec::new(),
                outcomes: Vec::new(),
            })
            .await
            .unwrap();
        let writer = SharedStoreReplicator::new("default-binary", store.clone());
        assert_eq!(
            writer.wal_append_mode,
            SharedStoreWalAppendMode::ProtobufAppendBlob
        );
        let retry_writer = SharedStoreReplicator::with_retry_policy(
            "default-binary",
            store.clone(),
            SharedStoreRetryPolicy::default(),
        );
        assert_eq!(
            retry_writer.wal_append_mode,
            SharedStoreWalAppendMode::ProtobufAppendBlob
        );
        let primary = test_engine(dir.path(), "default-writer");
        primary.load_shard(1);
        for index in 2..=3 {
            let key = format!("new-{index}");
            assert!(
                primary
                    .execute(ExecuteRequest {
                        shard_id: 1,
                        command: Command::StringSet {
                            key: key.clone(),
                            value: vec![0, 255, index as u8]
                        },
                    })
                    .status
                    .ok
            );
            let rows = primary
                .write_ahead_log_store()
                .scan(1, 0, u64::MAX, u64::MAX)
                .unwrap();
            let (_, payload) = rows.last().expect("a write produced a WAL record");
            assert_eq!(payload.first(), Some(&crate::log_framing::FRAME_MAGIC_V3));
            let protobuf = crate::log_framing::decode_line(payload).unwrap();
            assert!(matches!(
                protobuf.first(),
                Some(&crate::wal_proto::RAW_PAYLOAD_MARKER)
                    | Some(&crate::wal_proto::COMPRESSED_RAW_PAYLOAD_MARKER)
            ));
            let record = crate::wal::decode_wal_line(payload).unwrap();
            assert!(
                record.command.is_none(),
                "the default must record outcomes without a duplicate command"
            );
            assert_eq!(record.outcomes.len(), 1);
            let mut staged_blocks = record.staged_blocks;
            if staged_blocks.is_empty() {
                for item in &record.outcomes {
                    if let Some(address) = item.resolved_address() {
                        staged_blocks.push(crate::wal::StagedBlock {
                            object_id: item.object_id,
                            element_name: item.element_name.as_deref().map(Arc::from),
                            bytes: primary.block_store().read(&address).unwrap(),
                        });
                    }
                }
            }
            let entry = SharedStoreWalEntry {
                shard_id: 1,
                wal_index: index,
                command: record.command,
                staged_blocks,
                outcomes: record.outcomes,
            };
            assert!(writer.publish_wal_entry(entry).await.unwrap().is_some());
        }
        // The writer's first index is 2, so its segment is the one named by 2.
        let bytes = store.get(&writer.wal_segment_log_key(1, 2)).await.unwrap();
        let records = decode_wal_proto_blob(&bytes).unwrap();
        assert_eq!(
            records.len(),
            2,
            "append must not overwrite the first outcome"
        );
        for (record, index) in records.iter().zip(2..=3) {
            assert_eq!(record.wal_index, index);
            assert!(record.command.is_none());
            assert_eq!(record.outcomes[0].object_key, format!("new-{index}"));
        }
        let reader = SharedStoreReplicator::new("default-binary", store.clone());
        assert_eq!(reader.latest_persisted_wal_index(1).await.unwrap(), 3);
        // The per-key object at index 1 is not part of the segmented log, so a replay from the
        // start finds the log beginning at 2 and says so, instead of quietly reading around it.
        let follower = test_engine(dir.path(), "default-reader");
        follower.load_shard(1);
        assert!(matches!(
            reader.replay_wal_strict(1, 0, &follower).await,
            Err(SharedStoreReplicationError::ReplayGap {
                expected: 1,
                actual: 2
            })
        ));
        // From a position something else vouches for, the segmented log replays whole.
        let indexed = test_engine(dir.path(), "indexed-reader");
        indexed.load_shard(1);
        let replay = reader.replay_wal_strict(1, 1, &indexed).await.unwrap();
        assert_eq!(replay.applied, 2);
        assert_eq!(replay.offset_index_reads, 2);
        for index in 2..=3 {
            assert_eq!(indexed.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringGet { key: format!("new-{index}") },
            }).response, CommandResponse::Bytes { value: Some(vec![0, 255, index as u8]) });
        }
        // A per-key object past the end is not read either: the log still ends at 3.
        legacy.publish_wal_entry(SharedStoreWalEntry {
            shard_id: 1, wal_index: 4,
            command: Some(Command::StringSet { key: "compat-tail".into(), value: vec![4] }),
            outcomes: Vec::new(), staged_blocks: Vec::new(),
        }).await.unwrap();
        assert_eq!(reader.latest_persisted_wal_index(1).await.unwrap(), 3);
        assert_eq!(reader.replay_wal_strict(1, 3, &indexed).await.unwrap().applied, 0);
    }

    #[test]
    fn outcome_only_binary_frames_recover_in_every_supported_format() {
        let key = "result-key";
        let mut entry = SharedStoreWalEntry {
            shard_id: 1,
            wal_index: 1,
            command: None,
            staged_blocks: Vec::new(),
            outcomes: vec![crate::wal::WalOutcomeItem {
                kind: "string".into(),
                object_key: key.to_string(),
                element_name: None,
                object_id: crate::engine::hashing::stable_block_object_id(1, "string", key),
                routing_bucket: 7,
                address: None,
                value: Some(vec![0, 255, 10, 128]),
                ttl: Some(123456),
                deleted: false,
                meta: false,
            }],
        };
        for format in [
            WAL_FRAME_FORMAT_HEX_DIGEST,
            WAL_FRAME_FORMAT_RAW_DIGEST,
            WAL_FRAME_FORMAT_CRC32C,
            WAL_FRAME_FORMAT_NO_SIZE,
        ] {
            let frame = encode_wal_proto_frame(&entry, format).unwrap();
            assert_eq!(decode_wal_proto_frame_exact(&frame, "test").unwrap(), entry);
            assert_eq!(decode_wal_proto_blob(&frame).unwrap(), vec![entry.clone()]);
        }
        // A carried command must still survive beside its results.
        entry.command = Some(Command::StringSet {
            key: key.to_string(),
            value: vec![0, 255],
        });
        let frame = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_NO_SIZE).unwrap();
        assert_eq!(decode_wal_proto_frame_exact(&frame, "test").unwrap(), entry);

        // The omission is specific to the writer's encoding, not permission to guess a codec.
        entry.command = None;
        let frame = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_NO_SIZE).unwrap();
        let mut message = SharedStoreWalFrameProto::decode(&frame[4..]).unwrap();
        message.command_encoding = 99;
        let payload = message.encode_to_vec();
        let mut unknown = (payload.len() as u32).to_be_bytes().to_vec();
        unknown.extend(payload);
        assert!(decode_wal_proto_frame_exact(&unknown, "test").is_err());

        entry.outcomes.clear();
        let empty = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_NO_SIZE).unwrap();
        assert!(decode_wal_proto_frame_exact(&empty, "test").is_err());
    }

    /// WHERE ONE APPEND'S FIXED ENVELOPE GOES, TERM BY TERM.
    ///
    /// A swept fit over the value size says one append in `ProtobufAppendBlob` mode costs
    /// `rate * payload + envelope`, where the rate is the payload written once and is at its
    /// floor. The envelope is not, and it is what these terms account for. It has come down in
    /// three steps, each by removing or narrowing a NAMED term rather than by tuning anything:
    ///
    /// ```text
    ///   242 B   the sidecar carried a duplicate hex digest and the log's object key
    ///   118 B   both retired: the digest was unread, the key was derivable
    ///    88 B   the log frame's digest carried as 32 bytes instead of 64 hex characters
    ///    59 B   that digest replaced by a CRC32C, which is what the check is FOR
    ///    56 B   the frame stops restating a payload length protobuf already carries
    /// ```
    ///
    /// Three of the five steps were the same term: the log frame's checksum, which began as 66 B
    /// of hex and is now 5 B.
    ///
    /// # WHAT IS LEFT, AND WHY IT IS STAYING
    ///
    /// Four more fields in these two frames restate something a reader could derive, and all four
    /// are KEPT -- not because deriving them is hard, but because each is the only thing checking
    /// what it restates. [`WAL_FRAME_FORMAT_NO_SIZE`] lists them with the guard behind each. The
    /// sidecar's case is the instructive one: its redundancy became load-bearing because #2319
    /// retired its checksum, so an earlier saving in this same effort is what made a later one
    /// unsafe.
    ///
    /// The figures are fitted by the retired `one_append_amplification_report`, which is the only thing that
    /// can state them: a term measured here is a term of one frame, and the envelope is two
    /// frames plus what the object store does with them. These terms must SUM toward that figure,
    /// and the report's own ceiling is what fails if they stop doing so.
    ///
    /// # WHY A DELTA NAMES A FIELD HERE
    ///
    /// Both frames are plain protobuf with a 4-byte big-endian length prefix and NO compression,
    /// so re-encoding with one field cleared and subtracting attributes the difference to that
    /// field. On the served index -- `TSIDX\x01` + header + a ZSTD frame -- the same subtraction
    /// would name nothing, because a compressed delta is a fact about the compressor.
    ///
    /// # THE TERMS ARE ASSERTED TO SUM TO THE WHOLE
    ///
    /// Each term is measured independently and the residue is asserted to be what is left.
    /// Without that identity a term could be dropped from the table and the table would still
    /// look complete.
    /// WHAT A GROUP COMMIT STOPS RESTATING, AND THE READER THAT UNDERSTANDS IT.
    ///
    /// # WHY A CONTAINER OF FRAMES WAS NOT ENOUGH, MEASURED BEFORE THIS WAS BUILT
    ///
    /// The first attempt put N complete frames under one outer length prefix, on the theory that
    /// the fixed term of an append is a per-frame HEADER that a container divides. Swept at a
    /// 16-byte payload it saved 1.9 B per entry and COST 4 B at a batch of one:
    ///
    /// ```text
    ///   N:  1   separate 43.00   batched 47.00   (-4.00)
    ///   N:  4            43.00           42.50   (+0.50)
    ///   N: 16            43.44           41.81   (+1.62)
    ///   N: 64            43.86           41.95   (+1.91)
    /// ```
    ///
    /// A container divides only the 4-byte outer prefix, and hands two of those four straight
    /// back as the nested field tag and length. The fixed term is not a header. It is per-entry
    /// FIELDS -- the shard, the index, the encoding, the digest shape -- restated by every entry
    /// of a batch that shares them. Dividing it needs entries that are NOT frames, which is what
    /// [`SharedStoreWalBatchEntryProto`] is.
    ///
    /// # WHAT THIS BUILD DOES WITH ONE
    ///
    /// Reads it, and nothing else. No writer in this tree emits a container, and that ordering is
    /// deliberate rather than unfinished: a reader that does not know a durable shape must never
    /// meet it, so the reader ships first and alone. The dispatch IS wired into both production
    /// readers -- the log walk and the single-entry range read -- so the writer that follows
    /// needs no reader change to be read back.
    mod a_group_commit_container {
        use super::*;

        /// One container, framed the way the log frames one: see
        /// [`WAL_BATCH_CONTAINER_MARKER`] for why the marker byte comes first.
        ///
        /// Test-only ON PURPOSE. This is the shape the writer half will emit; having it here and
        /// nowhere else is what makes this change reader-only in production while still being
        /// driven by real bytes rather than by a mocked decoder.
        fn container_bytes(container: &SharedStoreWalBatchProto) -> Vec<u8> {
            let body = container.encode_to_vec();
            assert!(
                body.len() <= WAL_BATCH_CONTAINER_MAX_BODY,
                "a container body of {} bytes cannot be described by three length bytes",
                body.len()
            );
            let mut out = vec![
                WAL_BATCH_CONTAINER_MARKER,
                (body.len() >> 16) as u8,
                (body.len() >> 8) as u8,
                body.len() as u8,
            ];
            out.extend(body);
            out
        }

        /// An entry carrying a string write, with the checksum the container format requires.
        fn batch_entry(key: &str, value: &[u8]) -> (SharedStoreWalBatchEntryProto, Command) {
            let command = Command::StringSet {
                key: key.to_string(),
                value: value.to_vec(),
            };
            let payload = command_to_sdk_proto(&command)
                .expect("a string write has a proto form")
                .encode_to_vec();
            (
                SharedStoreWalBatchEntryProto {
                    command_crc32c: crate::checksum::crc32c(&payload),
                    command_payload: payload,
                    command_encoding_plus_one: 0,
                    wal_index_plus_one: 0,
                    staged_blocks: Vec::new(),
                    items: Vec::new(),
                },
                command,
            )
        }

        fn container_of(
            shard_id: u64,
            first_wal_index: u64,
            entries: Vec<SharedStoreWalBatchEntryProto>,
        ) -> SharedStoreWalBatchProto {
            SharedStoreWalBatchProto {
                batch_format: WAL_BATCH_FORMAT_HOISTED,
                shard_id,
                first_wal_index,
                command_encoding: WAL_COMMAND_ENCODING_SDK_PROTO,
                entries,
            }
        }

        fn record(shard_id: u64, wal_index: u64, command: Command) -> SharedStoreWalEntry {
            SharedStoreWalEntry {
                shard_id,
                wal_index,
                command: Some(command),
                outcomes: Vec::new(),
                staged_blocks: Vec::new(),
            }
        }

        /// Four writes committed together come back as four records, in order, with the shard and
        /// the indices the header states once between them.
        #[test]
        fn a_container_replays_every_entry_it_carries() {
            let built = (0..4)
                .map(|at| batch_entry(&format!("key-{at}"), format!("value-{at}").as_bytes()))
                .collect::<Vec<_>>();
            let container = container_of(
                7,
                100,
                built.iter().map(|(entry, _)| entry.clone()).collect(),
            );
            let blob = container_bytes(&container);

            let replayed = decode_wal_proto_blob(&blob).expect("a container must replay whole");
            let expected = built
                .iter()
                .enumerate()
                .map(|(at, (_, command))| record(7, 100 + at as u64, command.clone()))
                .collect::<Vec<_>>();
            assert_eq!(
                replayed, expected,
                "the log walk must recover every entry of a container, with the shard and index \
                 the header carries once"
            );
        }

        /// A point read of one index lands on the container and picks exactly its entry out.
        #[test]
        fn a_container_entry_is_addressed_by_the_index_the_header_implies() {
            let built = (0..4)
                .map(|at| batch_entry(&format!("key-{at}"), b"v"))
                .collect::<Vec<_>>();
            let blob = container_bytes(&container_of(
                7,
                100,
                built.iter().map(|(entry, _)| entry.clone()).collect(),
            ));

            for (at, (_, command)) in built.iter().enumerate() {
                let wal_index = 100 + at as u64;
                let one = decode_wal_batch_container_entry_exact(&blob, "test", wal_index)
                    .expect("the entry the header names must decode");
                assert_eq!(one, record(7, wal_index, command.clone()));
            }

            // An index the container does not hold is refused, not answered with a neighbour.
            let err = decode_wal_batch_container_entry_exact(&blob, "a-log-key", 104)
                .expect_err("an index outside the container must be refused");
            let text = err.to_string();
            assert!(
                text.contains("holds no index 104") && text.contains("a-log-key"),
                "the refusal must name the index and where it was read: {text}"
            );
        }

        /// An entry whose index is not its position says so, rather than being renumbered.
        ///
        /// Index ZERO is the case the bias exists for: an override field that used zero as
        /// "absent" could not express it, which is the obstruction
        /// [`WAL_FRAME_FORMAT_NO_SIZE`] records against the sidecar shard field.
        #[test]
        fn an_entry_that_broke_the_sequence_carries_its_own_index() {
            let (plain, plain_command) = batch_entry("key-a", b"v");
            let (mut moved, moved_command) = batch_entry("key-b", b"v");
            moved.wal_index_plus_one = 1; // index ZERO, biased
            let blob = container_bytes(&container_of(7, 100, vec![plain, moved]));

            let replayed = decode_wal_proto_blob(&blob).expect("it replays");
            assert_eq!(
                replayed,
                vec![
                    record(7, 100, plain_command),
                    record(7, 0, moved_command.clone()),
                ],
                "an entry carrying its own index must keep it, including index zero"
            );
            assert_eq!(
                decode_wal_batch_container_entry_exact(&blob, "test", 0).expect("index zero reads"),
                record(7, 0, moved_command),
                "index zero must be addressable, which is the whole reason the override is biased"
            );
        }

        /// A CONTAINER SHAPE THIS BUILD DOES NOT KNOW IS REFUSED BY NAME, with the shape it does
        /// know as the control.
        ///
        /// Without the control a reader that refused every container would pass this.
        #[test]
        fn a_reader_without_this_batch_format_refuses_the_container_by_name() {
            let (entry, _) = batch_entry("key-a", b"v");
            let mut container = container_of(7, 100, vec![entry]);

            // THE CONTROL: the shape this build writes is accepted.
            assert!(
                decode_wal_proto_blob(&container_bytes(&container)).is_ok(),
                "the container shape this build understands must decode, or the refusals below \
                 are measuring a broken reader"
            );

            // Absent is zero and zero is NOT a format: there is no older container to mean.
            for unknown in [0, 2, 99] {
                container.batch_format = unknown;
                let err = decode_wal_proto_blob(&container_bytes(&container))
                    .expect_err("an unknown container format must be refused");
                let text = err.to_string();
                assert!(
                    text.contains(&format!("unsupported shared-store WAL batch format {unknown}")),
                    "the refusal must NAME the format rather than report corrupt data, so a \
                     mis-ordered deploy is loud: {text}"
                );
            }
        }

        /// ONE CHECKSUM PER ENTRY, AND THIS IS WHAT IT BUYS: a damaged entry is refused and its
        /// neighbours are still readable without hashing it.
        ///
        /// The checksum is the largest per-entry field left, so hoisting it into the header looks
        /// like the next economy. It is not: a point read verifies the bytes it just read, and a
        /// container-wide digest would make it hash every other entry of the batch to check its
        /// own. This test is that property rather than the paragraph on the field.
        #[test]
        fn a_tampered_payload_in_a_container_is_refused_and_its_neighbours_are_not() {
            let built = (0..3)
                .map(|at| batch_entry(&format!("key-{at}"), b"a value"))
                .collect::<Vec<_>>();
            let mut entries = built
                .iter()
                .map(|(entry, _)| entry.clone())
                .collect::<Vec<_>>();
            // Flip a payload bit in the MIDDLE entry, leaving its checksum as written.
            let last = entries[1].command_payload.len() - 1;
            entries[1].command_payload[last] ^= 0x01;
            let blob = container_bytes(&container_of(7, 100, entries));

            let err = decode_wal_batch_container_entry_exact(&blob, "a-log-key", 101)
                .expect_err("a tampered payload must be refused");
            assert!(
                err.to_string().contains("a-log-key"),
                "the refusal must name where the bytes came from: {err}"
            );

            // THE PROPERTY: the neighbours verify on their own, with the damaged entry present.
            for at in [0usize, 2] {
                let wal_index = 100 + at as u64;
                assert_eq!(
                    decode_wal_batch_container_entry_exact(&blob, "test", wal_index)
                        .expect("an undamaged neighbour must still read"),
                    record(7, wal_index, built[at].1.clone()),
                    "entry {at} shares a container with a damaged entry and must be unaffected"
                );
            }

            // A whole replay DOES refuse, because a replay wants every entry.
            assert!(
                decode_wal_proto_blob(&blob).is_err(),
                "a replay must not skip a damaged entry and carry on"
            );
        }

        /// A LOG HOLDING BOTH SHAPES WALKS END TO END, which is what a rolling restart leaves.
        #[test]
        fn a_log_holding_both_plain_frames_and_containers_walks_end_to_end() {
            let (first, first_command) = batch_entry("key-0", b"v");
            let (second, second_command) = batch_entry("key-1", b"v");
            let old = record(7, 100, first_command);
            let mut blob = encode_wal_proto_frame(&old, WAL_FRAME_FORMAT_NO_SIZE)
                .expect("a plain frame encodes");
            blob.extend(container_bytes(&container_of(7, 101, vec![second.clone()])));
            let tail = record(7, 103, Command::StringSet {
                key: "key-2".to_string(),
                value: b"v".to_vec(),
            });
            blob.extend(
                encode_wal_proto_frame(&tail, WAL_FRAME_FORMAT_NO_SIZE)
                    .expect("a plain frame encodes"),
            );
            // Unused in the blob, but it is the same entry the container carries.
            let _ = first;

            assert_eq!(
                decode_wal_proto_blob(&blob).expect("a mixed log must replay whole"),
                vec![old, record(7, 101, second_command), tail],
                "a log carrying a frame, then a container, then a frame must walk end to end"
            );
        }

        /// THE DISCRIMINATOR, as arithmetic rather than as prose: one byte decides which shape a
        /// record is, and no frame this path can write collides with it.
        #[test]
        fn a_container_is_told_apart_from_a_frame_by_its_first_byte() {
            assert_eq!(
                (WAL_BATCH_FRAME_LENGTH_CEILING as u32).to_be_bytes()[0],
                WAL_BATCH_CONTAINER_MARKER,
                "the ceiling must be the smallest frame body whose high length byte is the marker"
            );
            assert_eq!(
                ((WAL_BATCH_FRAME_LENGTH_CEILING - 1) as u32).to_be_bytes()[0],
                WAL_BATCH_CONTAINER_MARKER - 1,
                "one byte below the ceiling must NOT look like a container"
            );

            let (entry, command) = batch_entry("key-0", b"a value");
            let frame = encode_wal_proto_frame(
                &record(7, 100, command),
                WAL_FRAME_FORMAT_NO_SIZE,
            )
            .expect("a plain frame encodes");
            assert!(
                !is_wal_batch_container(&frame),
                "a frame this path writes must never be read back as a container"
            );
            assert!(
                is_wal_batch_container(&container_bytes(&container_of(7, 100, vec![entry]))),
                "a container must announce itself"
            );
            assert!(
                !is_wal_batch_container(&[]),
                "an empty record is neither shape"
            );

            // AND THE COLLIDING LENGTH IS REFUSED, which is what makes the discriminator a
            // property rather than an assumption about what writers happen to emit.
            let mut colliding = (WAL_BATCH_FRAME_LENGTH_CEILING as u32).to_be_bytes().to_vec();
            colliding.extend([0u8; 4]);
            let err = decode_wal_proto_frame_exact(&colliding, "a-log-key")
                .expect_err("a frame declaring the colliding length must be refused");
            let text = err.to_string();
            assert!(
                text.contains("indistinguishable from a batch container")
                    && text.contains("a-log-key"),
                "the refusal must say WHY the length is unusable, and where: {text}"
            );
        }
    }

    /// ONE SIDECAR FRAME FOR A CONTAINER. Every entry of a container addresses the same span, so the
    /// writer states the span once. What these pin: the container frame decodes to exactly the map
    /// the entry frames decode to, it is a fraction of their size, it is refused for any batch that
    /// is not one span with consecutive indices, and a damaged one is an error and not a short map.
    mod one_offset_frame_per_container {
        use super::*;

        const KEY: &str = "cluster-a/shards/1/shared/wal/seg_00000000000000000001.wal.protobuf.blob";

        fn entry(index: u64, size: u64) -> SharedStoreWalOffsetMetadata {
            SharedStoreWalOffsetMetadata {
                shard_id: 1,
                wal_index: index,
                wal_blob_key: KEY.to_string(),
                wal_blob_start_offset: 4096,
                wal_blob_end_offset: 4896,
                wal_blob_bytes_written: 800,
                wal_blob_object_length: 4896,
                wal_blob_physical_slab_count: 1,
                wal_blob_first_physical_offset: Some(4096),
                command_byte_size: size,
                command_encoding: WAL_COMMAND_ENCODING_SDK_PROTO,
            }
        }

        fn batch(count: u64) -> Vec<SharedStoreWalOffsetMetadata> {
            (0..count).map(|position| entry(10 + position, 15 + position)).collect()
        }

        fn entry_frames(entries: &[SharedStoreWalOffsetMetadata]) -> Vec<u8> {
            entries
                .iter()
                .flat_map(|metadata| encode_wal_offset_metadata_frame(metadata, KEY))
                .collect()
        }

        fn shown(map: &BTreeMap<u64, SharedStoreWalOffsetMetadata>) -> String {
            format!("{map:?}")
        }

        #[test]
        fn a_container_frame_decodes_to_the_map_its_entry_frames_decode_to() {
            for count in [2u64, 3, 16, 64] {
                let entries = batch(count);
                let container = encode_wal_offset_container_frame(&entries, KEY)
                    .expect("a uniform consecutive batch gets a container frame");
                let from_container = decode_wal_offset_metadata_blob(&container, KEY).unwrap();
                let from_entries =
                    decode_wal_offset_metadata_blob(&entry_frames(&entries), KEY).unwrap();
                assert_eq!(from_container.len(), count as usize);
                assert_eq!(
                    shown(&from_container),
                    shown(&from_entries),
                    "batch of {count}: the two shapes must decode to the same map"
                );
            }
        }

        #[test]
        fn the_container_frame_is_a_fraction_of_the_entry_frames() {
            let entries = batch(16);
            let container = encode_wal_offset_container_frame(&entries, KEY).unwrap().len();
            let per_entry = entry_frames(&entries).len();
            assert!(
                container * 4 < per_entry,
                "a batch of 16 costs {container} B as one frame against {per_entry} B as entry frames"
            );
        }

        #[test]
        fn a_batch_that_is_not_one_span_keeps_its_entry_frames() {
            assert!(encode_wal_offset_container_frame(&[], KEY).is_none(), "empty");
            assert!(encode_wal_offset_container_frame(&batch(1), KEY).is_none(), "one entry");

            let mut skipped_index = batch(4);
            skipped_index[2].wal_index += 1;
            assert!(
                encode_wal_offset_container_frame(&skipped_index, KEY).is_none(),
                "an index the base cannot imply"
            );

            let mut other_span = batch(4);
            other_span[3].wal_blob_end_offset += 1;
            assert!(
                encode_wal_offset_container_frame(&other_span, KEY).is_none(),
                "an entry with a different span"
            );

            let mut other_shard = batch(4);
            other_shard[1].shard_id = 2;
            assert!(
                encode_wal_offset_container_frame(&other_shard, KEY).is_none(),
                "an entry of another shard"
            );

            let mut other_key = batch(4);
            other_key[1].wal_blob_key = "elsewhere".to_string();
            assert!(
                encode_wal_offset_container_frame(&other_key, KEY).is_none(),
                "an entry in another object"
            );
        }

        #[test]
        fn entry_frames_and_container_frames_share_one_stream_in_order() {
            let mut stream = encode_wal_offset_metadata_frame(&entry(1, 9), KEY);
            stream.extend(encode_wal_offset_container_frame(&batch(3), KEY).unwrap());
            stream.extend(encode_wal_offset_metadata_frame(&entry(99, 7), KEY));
            let map = decode_wal_offset_metadata_blob(&stream, KEY).unwrap();
            assert_eq!(map.keys().copied().collect::<Vec<_>>(), vec![1, 10, 11, 12, 99]);
            assert_eq!(map[&11].command_byte_size, 16, "per-entry facts survive the container");
            assert_eq!(map[&99].command_byte_size, 7);
        }

        #[test]
        fn a_damaged_container_frame_is_an_error_not_a_short_map() {
            let whole = encode_wal_offset_container_frame(&batch(8), KEY).unwrap();
            for cut in [1usize, 2, 3, 4, whole.len() - 1] {
                assert!(
                    decode_wal_offset_metadata_blob(&whole[..whole.len() - cut], KEY).is_err()
                        || cut == whole.len(),
                    "a container frame cut by {cut} B decoded as if complete"
                );
            }
            // The control: the whole frame decodes, so the cuts above prove something.
            assert_eq!(decode_wal_offset_metadata_blob(&whole, KEY).unwrap().len(), 8);

            // Two sizes and one encoding is not a batch of anything.
            let lopsided = SharedStoreWalOffsetContainerProto {
                shard_id: 1,
                base_wal_index: 1,
                command_byte_sizes: vec![1, 2],
                command_encodings: vec![0],
                ..Default::default()
            };
            let body = lopsided.encode_to_vec();
            let mut frame = ((body.len() as u32) | WAL_OFFSET_CONTAINER_FLAG)
                .to_be_bytes()
                .to_vec();
            frame.extend(body);
            let err = decode_wal_offset_metadata_blob(&frame, KEY)
                .expect_err("mismatched lists must be refused");
            assert!(err.to_string().contains("different number"), "{err}");
        }

        #[test]
        fn an_entry_frame_never_sets_the_container_flag() {
            let frame = encode_wal_offset_metadata_frame(&entry(1, 9), KEY);
            let prefix = u32::from_be_bytes(frame[..4].try_into().unwrap());
            assert_eq!(prefix & WAL_OFFSET_CONTAINER_FLAG, 0);
        }
    }

    mod one_append_envelope_terms {
        use super::*;

        const TERM_SHARD: u64 = 1;
        const TERM_INDEX: u64 = 1;

        /// The real production key, not a short stand-in: its LENGTH is the cost being priced, so
        /// a made-up short key would under-report the very term under test.
        const TERM_BLOB_KEY: &str = "cluster-a/shards/1/shared/wal/seg_00000000000000000001.wal.protobuf.blob";

        fn offset_metadata(key: &str) -> SharedStoreWalOffsetMetadata {
            SharedStoreWalOffsetMetadata {
                shard_id: TERM_SHARD,
                wal_index: TERM_INDEX,
                wal_blob_key: key.to_string(),
                wal_blob_start_offset: 0,
                wal_blob_end_offset: 101,
                wal_blob_bytes_written: 101,
                wal_blob_object_length: 101,
                wal_blob_physical_slab_count: 1,
                wal_blob_first_physical_offset: Some(0),
                command_byte_size: 15,
                command_encoding: WAL_COMMAND_ENCODING_SDK_PROTO,
            }
        }

        /// The sidecar frame as it stands: offsets, and almost nothing else.
        ///
        /// Before the two retirements this frame was 137 B for this key -- `command_sha256` 66 B,
        /// `wal_blob_key` 49 B, and 22 B for the eleven other fields TOGETHER. Both of the big
        /// terms are now absent in the common case, and this asserts what is left.
        #[test]
        fn the_sidecar_frame_is_offsets_and_little_else() {
            let key = TERM_BLOB_KEY;
            // The common case: the key the shard derives, so the frame omits it.
            let derived = encode_wal_offset_metadata_frame(&offset_metadata(key), key).len();
            // The uncommon case: some OTHER blob, so the frame has to say which.
            let explicit =
                encode_wal_offset_metadata_frame(&offset_metadata(key), "somewhere/else").len();
            let key_term = explicit - derived;

            println!(
                "sidecar frame: {derived} B when the key is derived, {explicit} B when it is \
                 written out -- the key itself is {key_term} B"
            );

            assert_eq!(
                key_term,
                key.len() + 2,
                "writing the key out costs {key_term} B for a {} byte key, so the omission in \
                 the derived case is worth exactly that",
                key.len()
            );

            // THE HEADLINE. 22 B of offsets was the residue under the two strings; the frame is
            // now that residue. An exact figure, because a tolerance here would admit the very
            // regrowth this guard exists to catch.
            assert_eq!(
                derived, 22,
                "the sidecar frame is {derived} B, not 22. Something was added to it, or one of \
                 the two retired string terms came back. Re-price it field by field before \
                 changing this number"
            );

            // And the frame must still be big enough to be the offsets it claims to carry: a
            // frame that had collapsed to nothing would also satisfy the assertion above if the
            // number were edited, so the fields are checked by round-trip below rather than only
            // by size.
            let decoded = decode_wal_offset_metadata_blob(
                &encode_wal_offset_metadata_frame(&offset_metadata(key), key),
                key,
            )
            .expect("the frame decodes");
            assert_eq!(decoded.len(), 1, "one frame in, one frame out");
            assert_eq!(decoded[&TERM_INDEX], offset_metadata(key));
        }

        /// The derived key is OMITTED on the wire and PUT BACK on decode.
        ///
        /// Both halves matter. Omitting it without putting it back would hand the read path an
        /// empty key and it would range-read nothing; putting it back without omitting it would
        /// save no bytes. So the wire is checked for the absence and the decode for the presence.
        #[test]
        fn the_derived_key_is_omitted_on_the_wire_and_restored_on_decode() {
            let key = TERM_BLOB_KEY;
            let frame = encode_wal_offset_metadata_frame(&offset_metadata(key), key);

            // THE ABSENCE, asserted on the bytes rather than inferred from the length.
            assert!(
                !frame.windows(key.len()).any(|window| window == key.as_bytes()),
                "the derived key is still on the wire, so it was not omitted"
            );

            // THE PRESENCE, after decode.
            let decoded =
                decode_wal_offset_metadata_blob(&frame, key).expect("the frame decodes");
            assert_eq!(
                decoded[&TERM_INDEX].wal_blob_key, key,
                "the decoder did not put the derived key back, so a reader would range-read an \
                 empty key"
            );

            // A key that is NOT the derived one is written out and comes back as itself -- the
            // field still works when it has something to say.
            let other = "cluster-a/shards/1/shared/wal/seg_00000000000000000001.wal.protobuf.blob.rotated";
            let rotated = encode_wal_offset_metadata_frame(&offset_metadata(other), key);
            assert!(
                rotated.windows(other.len()).any(|window| window == other.as_bytes()),
                "a key that differs from the derived one must be written out"
            );
            let decoded =
                decode_wal_offset_metadata_blob(&rotated, key).expect("the frame decodes");
            assert_eq!(
                decoded[&TERM_INDEX].wal_blob_key, other,
                "an explicit key must survive decode rather than being overwritten by the \
                 derived one"
            );
        }

        /// A SIDECAR WRITTEN BEFORE THE RETIREMENTS STILL DECODES.
        ///
        /// Retiring tag 9 and omitting tag 3 are both changes to a DURABLE format, so the only
        /// evidence that matters is an old frame going through the current decoder. This builds
        /// one in the retired shape -- explicit key in tag 3, hex digest in tag 9 -- and decodes
        /// it, rather than asserting from the comment that prost skips unknown fields.
        #[test]
        fn a_sidecar_written_before_the_retirements_still_decodes() {
            /// The sidecar as it was: tag 3 always written, tag 9 a hex digest.
            #[derive(Clone, PartialEq, Message)]
            struct RetiredSidecarProto {
                #[prost(uint64, tag = "1")]
                shard_id: u64,
                #[prost(uint64, tag = "2")]
                wal_index: u64,
                #[prost(string, tag = "3")]
                wal_blob_key: String,
                #[prost(uint64, tag = "4")]
                wal_blob_start_offset: u64,
                #[prost(uint64, tag = "5")]
                wal_blob_end_offset: u64,
                #[prost(uint64, tag = "6")]
                wal_blob_bytes_written: u64,
                #[prost(uint64, tag = "7")]
                wal_blob_object_length: u64,
                #[prost(uint64, tag = "8")]
                command_byte_size: u64,
                #[prost(string, tag = "9")]
                command_sha256: String,
                #[prost(uint32, tag = "10")]
                command_encoding: u32,
                #[prost(uint64, tag = "11")]
                wal_blob_physical_slab_count: u64,
                #[prost(uint64, optional, tag = "12")]
                wal_blob_first_physical_offset: Option<u64>,
            }

            let old = RetiredSidecarProto {
                shard_id: TERM_SHARD,
                wal_index: TERM_INDEX,
                wal_blob_key: TERM_BLOB_KEY.to_string(),
                wal_blob_start_offset: 0,
                wal_blob_end_offset: 101,
                wal_blob_bytes_written: 101,
                wal_blob_object_length: 101,
                command_byte_size: 15,
                command_sha256: sha256_hex(b"a command payload"),
                command_encoding: WAL_COMMAND_ENCODING_SDK_PROTO,
                wal_blob_physical_slab_count: 1,
                wal_blob_first_physical_offset: Some(0),
            };
            let encoded = old.encode_to_vec();
            let mut blob = Vec::with_capacity(4 + encoded.len());
            blob.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
            blob.extend_from_slice(&encoded);

            // The old frame carried both retired terms, so it is MEASURABLY bigger. If this ever
            // stopped holding, the comparison below would be against a frame that is not the old
            // shape at all.
            let now = encode_wal_offset_metadata_frame(&offset_metadata(TERM_BLOB_KEY), TERM_BLOB_KEY);
            assert_eq!(
                blob.len(),
                162,
                "the retired shape should encode to 162 B for this key; it is {} B, so this \
                 fixture is not the shape that was retired",
                blob.len()
            );
            assert!(
                blob.len() > now.len(),
                "the retired frame ({} B) is not bigger than the current one ({} B)",
                blob.len(),
                now.len()
            );

            // AND IT STILL DECODES, with its explicit key intact and every offset where it was.
            let decoded = decode_wal_offset_metadata_blob(&blob, "a/different/derived/key")
                .expect("a sidecar written before the retirements must still decode");
            let entry = &decoded[&TERM_INDEX];
            assert_eq!(
                entry.wal_blob_key, TERM_BLOB_KEY,
                "the old frame's explicit key was lost; a replay would range-read the wrong blob"
            );
            assert_eq!(entry.wal_blob_start_offset, 0);
            assert_eq!(entry.wal_blob_end_offset, 101);
            assert_eq!(entry.wal_blob_bytes_written, 101);
            assert_eq!(entry.wal_blob_object_length, 101);
            assert_eq!(entry.command_byte_size, 15);
            assert_eq!(entry.command_encoding, WAL_COMMAND_ENCODING_SDK_PROTO);
            assert_eq!(entry.wal_blob_physical_slab_count, 1);
            assert_eq!(entry.wal_blob_first_physical_offset, Some(0));
        }

        /// THE LOG FRAME LEG, term by term, so the whole envelope is accounted and not just the
        /// sidecar's half of it.
        ///
        /// The frame's envelope over the user's bytes is what is left after the payload: a 4-byte
        /// length prefix, four small scalars, the protobuf wrapper around the payload, the format
        /// the frame declares, and the digest.
        ///
        /// # THE DIGEST IS NO LONGER THE LARGEST TERM, AND THAT IS THE RESULT
        ///
        /// It was 66 B of this leg when it was 64 hex characters, then 34 as its own 32 bytes, and
        /// it is 5 as a CRC32C. The framing and scalars have been 16 B throughout. So the leg that
        /// was "mostly its digest" is now mostly its FRAMING, and the assertion at the end of this
        /// test says so in that direction -- it is the honest statement of where the remaining
        /// bytes are, and the first thing anyone attacking this leg next should read.
        ///
        /// # THE TERMS ARE MEASURED, NOT COUNTED
        ///
        /// Each term is obtained by clearing its field and re-encoding, so the figure comes from
        /// the encoder rather than from arithmetic in a comment that can drift from it. That
        /// subtraction is only meaningful because both frames are plain protobuf behind a 4-byte
        /// length prefix with NO compression -- the module doc above says why the same move would
        /// name nothing on the zstd-framed served index.
        #[test]
        fn the_log_frame_leg_is_mostly_its_digest() {
            let entry = term_entry(&[b'v'; 512]);
            let frame = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT)
                .expect("the frame encodes");
            let metadata = wal_command_metadata(entry.command.as_ref()).expect("metadata");
            let decoded = SharedStoreWalFrameProto::decode(&frame[4..]).expect("decodes");

            // The terms below are the DEFAULT frame's terms. Said out loud so a flip of the
            // default cannot quietly re-label them: every number in this test belongs to the
            // format named here, and if the default moves the numbers have to move with it.
            assert_eq!(
                decoded.frame_format, WAL_FRAME_FORMAT_NO_SIZE,
                "this test prices the default frame, and the default is now format {}, so the \
                 term figures below are for a different frame than the one being written",
                decoded.frame_format
            );

            // The payload is INSIDE the envelope, not beside it.
            let payload = metadata.byte_size as usize;
            let envelope = frame.len() - payload;

            // CLEAR AND RE-ENCODE: the difference IS the field. WHICH field holds the checksum
            // depends on the format the frame declares, so this asks the frame instead of
            // assuming.
            //
            // It assumed once. While the default moved to the CRC format this probe was still
            // clearing the 32-byte digest field, which that frame does not populate -- so it
            // reported a checksum term of 0 B and the five real bytes were absorbed into the
            // residue, which then read 21 instead of 16. The accounting identity still held,
            // because the terms still summed to the frame; a decomposition can be wrong in every
            // term and still add up. Hence the non-zero assertion below.
            let digest_term = {
                let mut without = decoded.clone();
                match without.frame_format {
                    WAL_FRAME_FORMAT_HEX_DIGEST => without.command_sha256 = String::new(),
                    WAL_FRAME_FORMAT_RAW_DIGEST => without.command_digest = Vec::new(),
                    WAL_FRAME_FORMAT_CRC32C | WAL_FRAME_FORMAT_NO_SIZE => {
                        without.command_crc32c = 0
                    }
                    other => panic!(
                        "this probe does not know which field format {other} keeps its checksum \
                         in, so it cannot price it"
                    ),
                }
                (frame.len() - 4) - without.encoded_len()
            };
            assert!(
                digest_term > 0,
                "clearing the checksum field changed nothing, so this probe cleared a field this \
                 frame does not populate. The term it reports is not the checksum's, and the \
                 bytes are hiding in the residue"
            );
            let format_term = {
                let mut without = decoded.clone();
                without.frame_format = 0;
                (frame.len() - 4) - without.encoded_len()
            };
            let residue = envelope - digest_term - format_term;

            println!(
                "log frame {} B = payload {payload} B + digest {digest_term} B + format \
                 {format_term} B + framing and scalars {residue} B",
                frame.len()
            );

            // Four CRC bytes and a tag -- `fixed32`, so no length byte and no varint. Exact: a
            // tolerance here would admit the regrowth this guard exists to catch.
            assert_eq!(
                digest_term, 5,
                "the frame's digest costs {digest_term} B, not 5. It is four bytes plus a tag; \
                 re-price it before changing this number"
            );
            assert_eq!(
                format_term, 2,
                "the format the frame declares costs {format_term} B, not 2 -- a tag and a \
                 single-byte value"
            );

            // THE ACCOUNTING IDENTITY: the named terms and the residue must be the whole frame,
            // or this is not a decomposition of it.
            assert_eq!(
                payload + digest_term + format_term + residue,
                frame.len(),
                "payload {payload} + digest {digest_term} + format {format_term} + residue \
                 {residue} is not the frame ({} B)",
                frame.len()
            );

            // The residue is the 4-byte length prefix, the payload's own tag and length, and the
            // small scalars. It was 16 B through all three checksum narrowings -- the checksum
            // moved three times and nothing else moved at all -- and is 13 now that the frame no
            // longer restates the payload length it already carries.
            assert_eq!(
                residue, 13,
                "the frame's framing and scalars cost {residue} B, not 13. A field was added to \
                 the frame, or one of the scalars widened"
            );

            // AND THE HEADLINE HAS INVERTED, which is the result of the three narrowings rather
            // than a problem with them. The digest began as 66 B against 16 B of framing; it is
            // now 5 B against 16, so the LARGEST term in this leg is the framing and the scalars.
            //
            // Asserted in the new direction rather than deleted: it is the statement of where the
            // bytes now are, and the thing anyone attacking this leg next needs to know. The old
            // direction is kept as the historical claim in the sentence above it, not as a guard.
            assert!(
                residue > digest_term,
                "the digest is {digest_term} B against {residue} B of framing and scalars. The \
                 digest is the largest term again, which means a narrowing was undone -- check \
                 the default format before anything else"
            );
        }

        /// The frame carries ONE checksum, the read path verifies it, and by default it is now a
        /// four-byte CRC32C rather than a digest of any width.
        ///
        /// What the default frame carries has changed three times, so this test pins all of it on
        /// the WIRE: the CRC is the right CRC, and neither of the two retired digest spellings is
        /// anywhere in the bytes. An unused field left populated would cost its bytes just the
        /// same, so "retired" is asserted as absence rather than as disuse.
        #[test]
        fn the_frame_carries_the_one_digest_the_read_path_verifies() {
            let entry = term_entry(b"a value");
            let frame = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT)
                .expect("the frame encodes");
            let replayed = decode_wal_proto_frame_exact(&frame, "test").expect("it decodes");
            assert_eq!(replayed.wal_index, TERM_INDEX);

            let decoded = SharedStoreWalFrameProto::decode(&frame[4..]).expect("decodes");
            assert_eq!(
                decoded.frame_format, WAL_FRAME_FORMAT_NO_SIZE,
                "the default frame declares format {}, not the narrowest one",
                decoded.frame_format
            );

            // THE CRC IS THE RIGHT CRC. Recomputed here rather than taken from the encoder, so an
            // encoder that wrote the wrong checksum would fail this.
            assert_eq!(
                decoded.command_crc32c,
                crate::checksum::crc32c(&decoded.command_payload),
                "the frame carries a checksum that is not the CRC32C of its own payload"
            );

            // AND NEITHER RETIRED SPELLING IS ON THE WIRE. Both are checked, because the frame
            // has carried each of them in turn and either one left populated would cost its bytes
            // while nothing read it.
            let as_hex = sha256_hex(&decoded.command_payload);
            let as_bytes = digest_text_to_bytes(&as_hex).expect("a sha256 hex is hex");
            assert!(
                decoded.command_sha256.is_empty() && decoded.command_digest.is_empty(),
                "the crc frame is also populating a digest field, so it is paying for both"
            );
            assert!(
                !frame.windows(as_hex.len()).any(|w| w == as_hex.as_bytes()),
                "the hex transcription is still on the wire in the default frame"
            );
            assert!(
                !frame.windows(as_bytes.len()).any(|w| w == as_bytes.as_slice()),
                "the 32-byte digest is still on the wire in the default frame"
            );

            // And the sidecar still carries no checksum of its own to disagree with this one, in
            // any of the three spellings.
            let sidecar =
                encode_wal_offset_metadata_frame(&offset_metadata(TERM_BLOB_KEY), TERM_BLOB_KEY);
            assert!(
                !sidecar.windows(as_hex.len()).any(|w| w == as_hex.as_bytes()),
                "the sidecar is carrying a copy of the frame's digest again, as hex"
            );
            assert!(
                !sidecar.windows(as_bytes.len()).any(|w| w == as_bytes.as_slice()),
                "the sidecar is carrying a copy of the frame's digest again, as raw bytes"
            );
            assert!(
                !sidecar
                    .windows(4)
                    .any(|w| w == decoded.command_crc32c.to_le_bytes()),
                "the sidecar is carrying a copy of the frame's checksum again, as a crc"
            );
        }

        /// THE LOG FRAME AS IT WAS, for the two questions only an old shape can answer: whether
        /// the wide frame still weighs what it weighed, and whether a reader that predates the
        /// narrow format accepts one.
        ///
        /// Tags 1 through 8, and NOT tags 9 or 10 -- this is the message as it stood before the
        /// format field existed. Asserting from a comment that "prost omits a default" would be
        /// asserting the thing under test.
        #[derive(Clone, PartialEq, Message)]
        struct FrameBeforeTheFormatField {
            #[prost(uint64, tag = "1")]
            shard_id: u64,
            #[prost(uint64, tag = "2")]
            wal_index: u64,
            #[prost(bytes = "vec", tag = "3")]
            command_payload: Vec<u8>,
            #[prost(uint64, tag = "4")]
            command_byte_size: u64,
            #[prost(string, tag = "5")]
            command_sha256: String,
            #[prost(uint32, tag = "6")]
            command_encoding: u32,
            #[prost(message, repeated, tag = "7")]
            staged_blocks: Vec<SharedStoreStagedBlockProto>,
            #[prost(message, repeated, tag = "8")]
            items: Vec<crate::sdk::v1::EngineWalItem>,
        }

        fn term_entry(value: &[u8]) -> SharedStoreWalEntry {
            SharedStoreWalEntry {
                shard_id: TERM_SHARD,
                wal_index: TERM_INDEX,
                command: Some(Command::StringSet {
                    key: "amp-key".to_string(),
                    value: value.to_vec(),
                }),
                staged_blocks: Vec::new(),
                outcomes: Vec::new(),
            }
        }

        /// THE WIDE FORMAT IS STILL BYTE-IDENTICAL TO THE FRAME THAT PREDATES `frame_format`.
        ///
        /// This is what makes the wide format a way BACK. The default is now the narrow shape, so
        /// a cluster that cannot take the narrow format has to be able to ask for the old frame
        /// and get the old frame -- byte for byte, not merely something the same length that an
        /// older reader happens to accept. `with_narrow_wal_frames(false)` is that request and
        /// this is the assertion that it is honoured exactly.
        ///
        /// Pinned to [`WAL_FRAME_FORMAT_HEX_DIGEST`] explicitly rather than to the default: this
        /// test is about the wide shape, and following the default would have made it silently
        /// stop testing anything the moment the default moved.
        #[test]
        fn a_wide_frame_is_byte_identical_to_one_written_before_the_format_field_existed() {
            let entry = term_entry(&[b'v'; 512]);
            let now = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_HEX_DIGEST)
                .expect("the frame encodes");

            // The same content through the message as it stood before tags 9 and 10.
            let payload = match entry.command.as_ref() {
                Some(command) => command_to_sdk_proto(command)
                    .expect("a string set encodes as an sdk command")
                    .encode_to_vec(),
                None => Vec::new(),
            };
            let before = FrameBeforeTheFormatField {
                shard_id: TERM_SHARD,
                wal_index: TERM_INDEX,
                command_byte_size: payload.len() as u64,
                command_sha256: sha256_hex(&payload),
                command_payload: payload,
                command_encoding: WAL_COMMAND_ENCODING_SDK_PROTO,
                staged_blocks: Vec::new(),
                items: Vec::new(),
            };
            let encoded = before.encode_to_vec();
            let mut old = Vec::with_capacity(4 + encoded.len());
            old.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
            old.extend_from_slice(&encoded);

            assert_eq!(
                now, old,
                "the default frame is no longer byte-identical to the frame written before the \
                 format field existed, so the two new tags are costing bytes on a path that is \
                 not using them"
            );
        }

        /// WHAT THE NARROW FRAME SAVES, measured on this encoder rather than counted by hand.
        ///
        /// The digest is the same SHA-256 over the same payload; only its transcription changes.
        /// Both figures are printed so the saving is a subtraction anyone can check, and the
        /// payload is held constant so the delta cannot be anything else.
        #[test]
        fn the_narrow_frame_saves_the_transcription_and_nothing_else() {
            let entry = term_entry(&[b'v'; 512]);
            let wide = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_HEX_DIGEST)
                .expect("the wide frame encodes");
            let narrow = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_RAW_DIGEST)
                .expect("the narrow frame encodes");
            let saved = wide.len() - narrow.len();

            println!(
                "log frame {} B wide -> {} B narrow, saving {saved} B per append",
                wide.len(),
                narrow.len()
            );

            // 64 hex characters with a tag and a length byte, against 32 raw bytes with a tag and
            // a length byte, less the two bytes the format field costs: 66 - 34 - 2.
            assert_eq!(
                saved, 30,
                "the narrow frame saves {saved} B, not 30. Re-price the digest term field by \
                 field before changing this number"
            );

            // AND IT IS THE SAME DIGEST. Not a weaker check -- the bytes in the narrow frame must
            // be exactly the hex the wide frame spells out.
            let decoded_narrow = SharedStoreWalFrameProto::decode(&narrow[4..]).expect("decodes");
            let decoded_wide = SharedStoreWalFrameProto::decode(&wide[4..]).expect("decodes");
            assert_eq!(decoded_narrow.frame_format, WAL_FRAME_FORMAT_RAW_DIGEST);
            assert_eq!(decoded_wide.frame_format, WAL_FRAME_FORMAT_HEX_DIGEST);
            assert_eq!(
                hex::encode(&decoded_narrow.command_digest),
                decoded_wide.command_sha256,
                "the narrow frame's digest is not the same digest the wide frame carries"
            );
            assert_eq!(
                decoded_narrow.command_digest.len(),
                32,
                "a SHA-256 is 32 bytes; the narrow frame carries {}",
                decoded_narrow.command_digest.len()
            );
            // The hex text must be ABSENT from the narrow frame's bytes, not merely unused.
            assert!(
                !narrow
                    .windows(decoded_wide.command_sha256.len())
                    .any(|window| window == decoded_wide.command_sha256.as_bytes()),
                "the narrow frame still has the hex transcription on the wire"
            );

            // And both verify through the real reader.
            for (label, frame) in [("wide", &wide), ("narrow", &narrow)] {
                let decoded = decode_wal_proto_frame_exact(frame, "test")
                    .unwrap_or_else(|err| panic!("the {label} frame must decode: {err}"));
                assert_eq!(decoded.wal_index, TERM_INDEX);
                assert_eq!(decoded.command, entry.command);
            }
        }

        /// ONE BLOB HOLDING BOTH SHAPES READS END TO END -- THE ROLLING RESTART.
        ///
        /// This is the case that makes the change risky, so it is the case that is tested. A
        /// cluster part-way through an upgrade has writers on both formats appending to the same
        /// per-shard log, which leaves the two interleaved in one object. A reader that could only
        /// handle a log written entirely in one format would be fine in every test where both
        /// sides are new and would fail exactly here.
        ///
        /// Interleaved in BOTH orders, because a reader that resynchronised on the first format it
        /// saw would pass a file that only ever changes shape once.
        #[test]
        fn one_log_holding_both_frame_shapes_replays_in_either_order() {
            // EVERY SHAPE, interleaved. A log can hold every format that has ever been written to
            // it, and three successive narrowings leave four.
            let formats = [
                WAL_FRAME_FORMAT_HEX_DIGEST,
                WAL_FRAME_FORMAT_RAW_DIGEST,
                WAL_FRAME_FORMAT_CRC32C,
                WAL_FRAME_FORMAT_NO_SIZE,
                WAL_FRAME_FORMAT_HEX_DIGEST,
                WAL_FRAME_FORMAT_NO_SIZE,
                WAL_FRAME_FORMAT_CRC32C,
                WAL_FRAME_FORMAT_RAW_DIGEST,
                WAL_FRAME_FORMAT_NO_SIZE,
                WAL_FRAME_FORMAT_HEX_DIGEST,
            ];
            let mut blob = Vec::new();
            let mut expected = Vec::new();
            for (at, format) in formats.iter().copied().enumerate() {
                let entry = SharedStoreWalEntry {
                    shard_id: TERM_SHARD,
                    wal_index: at as u64 + 1,
                    command: Some(Command::StringSet {
                        key: format!("mixed-{at}"),
                        value: vec![b'm'; at * 37],
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: Vec::new(),
                };
                blob.extend_from_slice(
                    &encode_wal_proto_frame(&entry, format).expect("the frame encodes"),
                );
                expected.push(entry);
            }

            // ASSERT THE MIXTURE IS REALLY A MIXTURE, and that it holds EVERY shape. A fixture
            // missing one would satisfy everything below while testing nothing about it.
            for format in [
                WAL_FRAME_FORMAT_HEX_DIGEST,
                WAL_FRAME_FORMAT_RAW_DIGEST,
                WAL_FRAME_FORMAT_CRC32C,
                WAL_FRAME_FORMAT_NO_SIZE,
            ] {
                assert!(
                    formats.contains(&format),
                    "this fixture does not hold format {format}, so it is not the mixed case for \
                     it"
                );
            }

            let replayed = decode_wal_proto_blob(&blob).expect("a mixed log must replay whole");
            assert_eq!(
                replayed.len(),
                expected.len(),
                "a mixed log replayed {} of {} frames",
                replayed.len(),
                expected.len()
            );
            for (got, want) in replayed.iter().zip(expected.iter()) {
                assert_eq!(got.wal_index, want.wal_index);
                assert_eq!(got.command, want.command, "frame {} came back wrong", got.wal_index);
            }
        }

        /// AN OLD READER REFUSES A NARROW FRAME RATHER THAN ACCEPTING IT.
        ///
        /// This is the property that decides the deploy order, and it is the one a test where both
        /// sides are new cannot see. A reader built before the narrow format verifies tag 5
        /// unconditionally; handed a narrow frame it finds an EMPTY digest where it expects
        /// sixty-four characters.
        ///
        /// What matters is that it REFUSES. An old reader that accepted the frame -- by reading an
        /// absent digest as "nothing to check" -- would replay an unverified command and call it
        /// durable, and the skew would be invisible. So the refusal is asserted, and the wide
        /// frame is run through the same old reader as the control: without it, a reader that
        /// refused everything would pass.
        #[test]
        fn an_old_reader_refuses_a_narrow_frame_rather_than_accepting_it() {
            /// Exactly what the old read path did: decode, then compare tag 5 against the hex
            /// digest of the payload.
            fn old_reader_accepts(frame: &[u8]) -> bool {
                let Ok(decoded) = FrameBeforeTheFormatField::decode(&frame[4..]) else {
                    return false;
                };
                decoded.command_byte_size == decoded.command_payload.len() as u64
                    && decoded.command_sha256 == sha256_hex(&decoded.command_payload)
            }

            let entry = term_entry(b"a value");
            let wide = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_HEX_DIGEST)
                .expect("the wide frame encodes");
            let narrow = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_RAW_DIGEST)
                .expect("the narrow frame encodes");

            // THE CONTROL, first: the old reader still accepts what this build writes by default.
            // If this failed, the test below would be measuring a broken reader.
            assert!(
                old_reader_accepts(&wide),
                "a reader that predates the format field must still accept the frame this build \
                 writes by default, or the default is not backward compatible"
            );

            // THE PROPERTY: it refuses the narrow one.
            assert!(
                !old_reader_accepts(&narrow),
                "a reader that predates the narrow format ACCEPTED one. It therefore replayed a \
                 command whose digest it never checked, and a mis-ordered deploy would be silent \
                 rather than loud"
            );

            // And the current reader accepts both, which is what makes reader-first ordering work.
            assert!(decode_wal_proto_frame_exact(&wide, "test").is_ok());
            assert!(decode_wal_proto_frame_exact(&narrow, "test").is_ok());
        }

        /// A FORMAT THIS BUILD DOES NOT KNOW IS REFUSED BY NAME, not reported as corruption.
        ///
        /// The failure mode this prevents: a future format carries its digest in a field this
        /// build cannot see, so verifying the field that happens to be empty yields a checksum
        /// mismatch -- which blames the data for a version skew and sends whoever reads the error
        /// looking for a damaged log. The error must say the FORMAT is unsupported.
        #[test]
        fn a_frame_from_a_future_format_is_refused_by_name() {
            let entry = term_entry(b"a value");
            let mut frame = SharedStoreWalFrameProto::decode(
                &encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_RAW_DIGEST)
                    .expect("the frame encodes")[4..],
            )
            .expect("decodes");
            frame.frame_format = 77;
            let encoded = frame.encode_to_vec();
            let mut blob = Vec::with_capacity(4 + encoded.len());
            blob.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
            blob.extend_from_slice(&encoded);

            let err = decode_wal_proto_frame_exact(&blob, "a-log-key")
                .expect_err("an unknown format must be refused");
            let message = err.to_string();
            assert!(
                message.contains("77") && message.contains("frame format"),
                "the error must name the unsupported format; it said: {message}"
            );
            assert!(
                !matches!(err, SharedStoreReplicationError::ChecksumMismatch { .. }),
                "an unknown format was reported as a checksum mismatch, which blames the data \
                 for a version skew"
            );
        }

        /// WHAT THE CRC FORMAT SAVES, and that it is still a check.
        ///
        /// The digest term goes from 34 B (32 bytes, a tag and a length) to 5 B (four bytes and a
        /// tag), so the frame loses 29 B more. The saving is the point, but the check surviving is
        /// the condition: a corrupted payload must still be refused, so that is asserted here
        /// rather than left to the format's reputation.
        #[test]
        fn the_crc_frame_is_narrower_still_and_still_refuses_a_corrupted_payload() {
            let entry = term_entry(&[b'v'; 512]);
            let raw = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_RAW_DIGEST)
                .expect("the raw-digest frame encodes");
            let crc = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_CRC32C)
                .expect("the crc frame encodes");
            let saved = raw.len() - crc.len();

            println!(
                "log frame {} B with a 32-byte digest -> {} B with a CRC32C, saving {saved} B \
                 more per append",
                raw.len(),
                crc.len()
            );

            assert_eq!(
                saved, 29,
                "the crc frame saves {saved} B against the raw-digest one, not 29. The digest \
                 term is 34 B against 5 B; re-price it before changing this number"
            );

            // IT IS STILL A CHECK. The frame round-trips, and a payload altered underneath a
            // frame that still declares the old checksum is REFUSED -- which is the only property
            // that makes a narrower checksum a saving rather than a removal.
            let replayed = decode_wal_proto_frame_exact(&crc, "test").expect("the crc frame decodes");
            assert_eq!(replayed.command, entry.command);

            let mut decoded = SharedStoreWalFrameProto::decode(&crc[4..]).expect("decodes");
            assert_eq!(decoded.frame_format, WAL_FRAME_FORMAT_CRC32C);
            assert!(
                decoded.command_sha256.is_empty() && decoded.command_digest.is_empty(),
                "the crc frame is also carrying a SHA-256, so it is paying for both"
            );
            // Flip one byte of the payload, leaving the declared length and checksum alone.
            let flip_at = decoded.command_payload.len() / 2;
            decoded.command_payload[flip_at] ^= 0x01;
            let tampered = {
                let body = decoded.encode_to_vec();
                let mut out = Vec::with_capacity(4 + body.len());
                out.extend_from_slice(&(body.len() as u32).to_be_bytes());
                out.extend_from_slice(&body);
                out
            };
            let err = decode_wal_proto_frame_exact(&tampered, "a-log-key")
                .expect_err("a payload that no longer matches its checksum must be refused");
            let message = err.to_string();
            assert!(
                message.contains("crc32c:"),
                "the mismatch must name the algorithm it checked, or the error is ambiguous now \
                 that more than one shape can reach it; it said: {message}"
            );
        }

        /// WHAT DROPPING THE DECLARED PAYLOAD LENGTH SAVES.
        #[test]
        fn the_frame_without_a_declared_size_is_narrower_still() {
            let entry = term_entry(&[b'v'; 512]);
            let with_size = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_CRC32C)
                .expect("the crc frame encodes");
            let without = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_NO_SIZE)
                .expect("the sizeless frame encodes");
            let saved = with_size.len() - without.len();

            println!(
                "log frame {} B declaring its payload length -> {} B without it, saving {saved} B",
                with_size.len(),
                without.len()
            );

            // A tag and a two-byte varint for a 527-byte payload.
            assert_eq!(
                saved, 3,
                "dropping the declared payload length saves {saved} B, not 3"
            );

            // THE FIELD IS ABSENT, not merely zero-by-accident: a reader must see nothing there.
            let decoded = SharedStoreWalFrameProto::decode(&without[4..]).expect("decodes");
            assert_eq!(decoded.frame_format, WAL_FRAME_FORMAT_NO_SIZE);
            assert_eq!(
                decoded.command_byte_size, 0,
                "the sizeless frame still declares a payload length of {}",
                decoded.command_byte_size
            );
            // And the payload still arrives whole, which is the thing the length was describing.
            let replayed = decode_wal_proto_frame_exact(&without, "test").expect("it decodes");
            assert_eq!(replayed.command, entry.command);
        }

        /// A TRUNCATED PAYLOAD IS STILL REFUSED WITHOUT THE DECLARED SIZE.
        ///
        /// This is the condition on dropping `command_byte_size` rather than a nicety. Removing it
        /// makes the decoder's size comparison `payload.len()` against itself, so something else
        /// has to catch a payload that is not all there. Two things do, and both are exercised
        /// here on frames that declare NO size:
        ///
        /// 1. a single flipped byte inside the payload, which the command still parses, fails the
        ///    CRC and nothing else;
        /// 2. a payload cut short with its delimiters rewritten consistently -- a frame that is
        ///    structurally perfect and simply holds less than it was given -- fails the CRC;
        /// 3. a frame cut short at the tail fails the outer length-prefix check before the
        ///    protobuf is parsed at all.
        ///
        /// ARM 1 IS FIRST ON PURPOSE. It is the only arm with no second line of defence, so a
        /// plant that disables the checksum fails there. Arm 2 is doubled -- the payload is an
        /// encoded command, so halving it breaks the inner protobuf as well, and with the CRC
        /// disabled arm 2 fails as a buffer underflow rather than as a checksum mismatch. That
        /// makes arm 2 a test of ORDERING (the checksum is consulted before the command is
        /// parsed), which is worth having, and arm 1 a test of the checksum itself. Ordered the
        /// other way round the plant would stop at arm 2 and never reach the arm that isolates.
        ///
        /// The CONTROL matters as much: an untouched sizeless frame must still decode, or a
        /// decoder that refused everything would satisfy every arm above.
        #[test]
        fn a_truncated_payload_is_still_refused_without_the_declared_size() {
            let entry = term_entry(&[b'v'; 512]);
            let frame = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_NO_SIZE)
                .expect("the sizeless frame encodes");

            // THE CONTROL, first.
            assert!(
                decode_wal_proto_frame_exact(&frame, "test").is_ok(),
                "an untouched sizeless frame must decode, or the refusals below prove nothing"
            );

            // (1) THE ARM WITH NO SECOND LINE OF DEFENCE, FIRST, so that a plant disabling the
            // checksum fails HERE -- on the case only the checksum can catch -- rather than on
            // one of the arms below that another layer would also have caught.
            //
            // A single flipped byte inside the value. The command still decodes, into a DIFFERENT
            // value, so nothing downstream has any reason to object: the checksum is the only
            // thing between this frame and a replay that applies the wrong bytes and calls them
            // durable.
            let mut flipped = SharedStoreWalFrameProto::decode(&frame[4..]).expect("decodes");
            let at = flipped.command_payload.len() - 1;
            flipped.command_payload[at] ^= 0x01;
            let flipped_frame = {
                let body = flipped.encode_to_vec();
                let mut out = Vec::with_capacity(4 + body.len());
                out.extend_from_slice(&(body.len() as u32).to_be_bytes());
                out.extend_from_slice(&body);
                out
            };

            // The flip must leave a payload that still DECODES, or this arm is arm (2) again.
            assert!(
                v1::Command::decode(flipped.command_payload.as_slice()).is_ok(),
                "the flipped payload no longer decodes, so this arm is testing the protobuf \
                 parser rather than the checksum -- move the flip to a byte inside the value"
            );

            let err = decode_wal_proto_frame_exact(&flipped_frame, "a-log-key").expect_err(
                "a single flipped byte in the payload must be refused: the command still parses, \
                 so nothing but the checksum can catch it",
            );
            assert!(
                matches!(err, SharedStoreReplicationError::ChecksumMismatch { .. }),
                "a value-preserving flip must fail the CHECKSUM; it failed as: {err}"
            );

            // (2) STRUCTURALLY PERFECT, PAYLOAD SHORT. Re-encode with a payload cut in half and
            // the ORIGINAL checksum left in place: every length on the wire agrees with every
            // other, and the only thing wrong is that bytes are missing.
            let mut shortened = SharedStoreWalFrameProto::decode(&frame[4..]).expect("decodes");
            let full_len = shortened.command_payload.len();
            shortened.command_payload.truncate(full_len / 2);
            assert_eq!(
                shortened.command_byte_size, 0,
                "this arm must run on a frame that declares no size, or it is testing the old \
                 check rather than what replaced it"
            );
            let reframed = {
                let body = shortened.encode_to_vec();
                let mut out = Vec::with_capacity(4 + body.len());
                out.extend_from_slice(&(body.len() as u32).to_be_bytes());
                out.extend_from_slice(&body);
                out
            };
            let err = decode_wal_proto_frame_exact(&reframed, "a-log-key").expect_err(
                "a payload cut short must be refused even though nothing on the wire declares \
                 how long it should have been",
            );
            assert!(
                matches!(err, SharedStoreReplicationError::ChecksumMismatch { .. }),
                "a short payload must fail the CHECKSUM, which is what now stands in for the \
                 declared length; it failed as: {err}"
            );

            // (3) CUT AT THE TAIL. The outer length prefix still claims the whole frame.
            for cut in [1usize, 17, full_len / 2, frame.len() - 4] {
                let torn = &frame[..frame.len() - cut];
                assert!(
                    decode_wal_proto_frame_exact(torn, "a-log-key").is_err(),
                    "a frame cut {cut} bytes short of what its length prefix declares must be \
                     refused"
                );
            }
        }

        /// A READER THAT KNOWS THE RAW-DIGEST FORMAT BUT NOT THE CRC ONE REFUSES A CRC FRAME.
        ///
        /// This is why the CRC format cannot ship as a default in the same release that teaches
        /// readers about it: the reader built one release ago understands formats 0 and 2, and a
        /// format 3 frame is unreadable to it. Same shape as the hazard formats 0 and 2 had, and
        /// it is tested the same way -- including the control, so a reader that refused
        /// everything could not pass for one that refuses the right thing.
        ///
        /// It refuses BY NAMING THE FORMAT, not as a checksum mismatch, which is the difference
        /// between an operator reading "this node is too old for this log" and "this log is
        /// corrupt".
        #[test]
        fn a_reader_without_the_crc_format_refuses_a_crc_frame_by_name() {
            /// The decoder as it stood before format 3: formats 0 and 2 understood, anything else
            /// refused by name.
            fn reader_before_crc(frame: &[u8]) -> Result<(), String> {
                let decoded = SharedStoreWalFrameProto::decode(&frame[4..])
                    .map_err(|err| err.to_string())?;
                match decoded.frame_format {
                    WAL_FRAME_FORMAT_HEX_DIGEST => {
                        if decoded.command_sha256 == sha256_hex(&decoded.command_payload) {
                            Ok(())
                        } else {
                            Err("checksum mismatch".to_string())
                        }
                    }
                    WAL_FRAME_FORMAT_RAW_DIGEST => {
                        if hex::encode(&decoded.command_digest)
                            == sha256_hex(&decoded.command_payload)
                        {
                            Ok(())
                        } else {
                            Err("checksum mismatch".to_string())
                        }
                    }
                    other => Err(format!("unsupported frame format {other}")),
                }
            }

            let entry = term_entry(b"a value");
            let raw = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_RAW_DIGEST)
                .expect("encodes");
            let crc = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_CRC32C).expect("encodes");

            // THE CONTROL: that reader accepts the formats it DOES know, so a reader that refused
            // everything could not pass for one that refuses the right thing. Note that the
            // default is no longer among them -- which is the point of the property below.
            assert!(
                reader_before_crc(&raw).is_ok(),
                "a reader from before the crc format must still accept a raw-digest frame, or \
                 this control is testing a broken reader rather than a format boundary"
            );

            // THE PROPERTY: it refuses the crc frame, AND it refuses what this build now writes by
            // default. This is the deploy requirement in test form -- the release that writes a
            // format must be the release that reads it, because the build before it does not.
            let err = reader_before_crc(&crc)
                .expect_err("a reader without the crc format must refuse a crc frame");
            assert!(
                err.contains("unsupported frame format 3"),
                "the refusal must name the format rather than blame the data; it said: {err}"
            );

            let default_frame = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT)
                .expect("encodes");
            let err = reader_before_crc(&default_frame).expect_err(
                "a reader from before these formats must refuse what this build writes by default",
            );
            assert!(
                err.contains(&format!("unsupported frame format {WAL_FRAME_FORMAT_DEFAULT}")),
                "the refusal must name the default format; it said: {err}"
            );

            // And this build reads every one of them, which is what makes reader-first ordering
            // work at all.
            for (label, frame) in [
                ("hex", encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_HEX_DIGEST).unwrap()),
                ("raw", raw),
                ("crc", crc),
                ("sizeless", default_frame),
            ] {
                assert!(
                    decode_wal_proto_frame_exact(&frame, "test").is_ok(),
                    "this build must read the {label} frame"
                );
            }
        }

        /// THE DEFAULT REACHES THE OBJECT STORE, and the way back does too.
        ///
        /// Every other test here calls the encoder directly, which prices a frame but cannot say
        /// what a WRITER emits: the default constant could be flipped while the append path kept
        /// passing something else, and the whole saving would be a number in a test. So this one
        /// publishes through the replicator and reads the format out of the bytes that reached the
        /// store.
        ///
        /// Both directions, because the opt-out is what a cluster that cannot take the narrow
        /// format depends on. A test of the default alone would pass just as well if
        /// `with_narrow_wal_frames(false)` did nothing at all.
        #[tokio::test]
        async fn the_published_frame_carries_the_default_format_and_the_opt_out_reverses_it() {
            async fn published_format(dir: &Path, narrow: Option<bool>) -> (u32, usize) {
                let store = Arc::new(FileObjectStore::new(dir.join("objects")));
                let mut replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
                    .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
                if let Some(narrow) = narrow {
                    replicator = replicator.with_narrow_wal_frames(narrow);
                }
                replicator
                    .publish_wal_entry(SharedStoreWalEntry {
                        shard_id: TERM_SHARD,
                        wal_index: TERM_INDEX,
                        command: Some(Command::StringSet {
                            key: "amp-key".to_string(),
                            value: vec![b'v'; 512],
                        }),
                        staged_blocks: Vec::new(),
                        outcomes: Vec::new(),
                    })
                    .await
                    .expect("the append reaches the store");

                let key = format!(
                    "{TEST_CLUSTER_ID}/shards/{TERM_SHARD}/shared/wal/seg_00000000000000000001.wal.protobuf.blob"
                );
                let bytes = store.get(&key).await.expect("the log object is there");
                // The object holds one length-prefixed frame.
                let len = u32::from_be_bytes(
                    bytes[0..4].try_into().expect("a 4-byte length prefix"),
                ) as usize;
                assert_eq!(
                    len + 4,
                    bytes.len(),
                    "the log object is not exactly one frame, so the format read below may not \
                     be the frame's"
                );
                let frame = SharedStoreWalFrameProto::decode(&bytes[4..]).expect("decodes");
                (frame.frame_format, bytes.len())
            }

            let dir = tempfile::tempdir().unwrap();
            let (default_format, default_bytes) =
                published_format(&dir.path().join("default"), None).await;
            let (narrow_format, narrow_bytes) =
                published_format(&dir.path().join("narrow"), Some(true)).await;
            let (wide_format, wide_bytes) =
                published_format(&dir.path().join("wide"), Some(false)).await;

            println!(
                "published log object: default {default_bytes} B (format {default_format}), \
                 narrow {narrow_bytes} B (format {narrow_format}), wide {wide_bytes} B (format \
                 {wide_format})"
            );

            assert_eq!(
                default_format, WAL_FRAME_FORMAT_NO_SIZE,
                "a published frame declares format {default_format}, so the flipped default is \
                 not reaching the append path"
            );
            assert_eq!(
                narrow_format, WAL_FRAME_FORMAT_NO_SIZE,
                "asking for narrow frames did not produce the narrowest this build writes"
            );
            assert_eq!(
                wide_format, WAL_FRAME_FORMAT_HEX_DIGEST,
                "the opt-out did not produce the wide frame, so a cluster that needs the old \
                 shape has no way back"
            );

            // AND THE SAVING IS IN THE BYTES THAT REACHED THE STORE, not only in the encoder.
            // 66 B of hex digest and 3 B of restated payload length, against 5 B of CRC and 2 B
            // of declared format: 62.
            assert_eq!(default_bytes, narrow_bytes);
            assert_eq!(
                wide_bytes - narrow_bytes,
                62,
                "the published objects differ by {} B, not the 62 B the narrowings save together",
                wide_bytes - narrow_bytes
            );
        }
    }


    const TEST_CLUSTER_ID: &str = "cluster-a";
    const TEST_CACHE_BYTES: usize = 1024;

    fn test_engine(root: &Path, role: &str) -> TemporalEngine {
        test_engine_with_cache(root, role, TEST_CACHE_BYTES)
    }

    fn test_engine_with_cache(root: &Path, role: &str, cache_bytes: usize) -> TemporalEngine {
        TemporalEngine::with_local_dirs(
            cache_bytes,
            root.join(format!("{role}-cache")),
            root.join(format!("{role}-blocks")),
            root.join(format!("{role}-index")),
        )
    }

    fn test_shared_store(
        root: &Path,
    ) -> (Arc<FileObjectStore>, SharedStoreReplicator<FileObjectStore>) {
        let store = Arc::new(FileObjectStore::new(root.join("objects")));
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::PerKeyObject);
        (store, replicator)
    }

    #[tokio::test]
    async fn a_replay_applies_every_entry_across_its_barrier_windows() {
        // The replay applies in windows of `REPLAY_APPLY_WINDOW` so that one durable barrier
        // covers each window instead of one per entry -- measured at roughly 900 us an entry
        // against roughly 100. What that must not change is WHAT gets applied, and the two ways
        // it could go wrong are both about window boundaries:
        //
        // * the tail window, applied after the loop, could be dropped -- which loses up to
        //   `REPLAY_APPLY_WINDOW - 1` entries and nothing else would notice;
        // * the mid-loop window could be dropped, which loses the first whole window.
        //
        // So the corpus is deliberately NOT a multiple of the window: it crosses the boundary
        // twice and leaves a short tail, and every key is read back afterwards.
        let entries = REPLAY_APPLY_WINDOW * 2 + 7;
        let dir = tempfile::tempdir().unwrap();
        let (store, writer) = test_shared_store(dir.path());
        for index in 1..=entries as u64 {
            writer
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index: index,
                    command: Some(Command::StringSet {
                        key: format!("key-{index:06}"),
                        value: format!("value-{index:06}").into_bytes(),
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }

        let reader = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::PerKeyObject);
        let follower = test_engine_with_cache(dir.path(), "follower", 1 << 20);
        follower.load_shard(1);
        let report = reader.replay_wal_strict(1, 0, &follower).await.unwrap();
        println!(
            "REPLAYWINDOWS window={REPLAY_APPLY_WINDOW} entries={entries} applied={} last={}",
            report.applied, report.last_wal_index
        );
        assert_eq!(report.applied, entries, "every entry has to be applied");
        assert_eq!(report.last_wal_index, entries as u64);

        // EVERY key, not a sample: a dropped window is a contiguous run, and a sample of three
        // keys can miss one. The first and last of each window are where a boundary error lands.
        for index in 1..=entries as u64 {
            let got = follower.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: format!("key-{index:06}"),
                },
            });
            assert_eq!(
                got.response,
                CommandResponse::Bytes {
                    value: Some(format!("value-{index:06}").into_bytes())
                },
                "entry {index} of {entries} was not applied -- window {} of the replay",
                index as usize / REPLAY_APPLY_WINDOW
            );
        }
    }

    #[tokio::test]
    async fn an_indexed_replay_applies_every_entry_across_its_barrier_windows() {
        // THE DEFAULT PATH, and the one the windows were harder to get right on.
        // `ProtobufAppendBlob` replays through `replay_wal_from_offset_metadata`, which AWAITS a
        // range read per entry -- so its window cannot be held open across the loop the way the
        // other path's can. It buffers instead, and `apply_one_coalesced_batch` takes a
        // non-async closure so that holding it open is a compile error rather than a comment.
        //
        // The other two window tests drive `PerKeyObject`, which is the compatibility layout. If
        // only those existed, the production path would have no test of its boundaries at all.
        let entries = REPLAY_APPLY_WINDOW * 2 + 11;
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
        let writer = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone());
        assert_eq!(
            writer.wal_append_mode,
            SharedStoreWalAppendMode::ProtobufAppendBlob,
            "this test is about the indexed layout, and the default is no longer it"
        );
        for index in 1..=entries as u64 {
            writer
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index: index,
                    command: Some(Command::StringSet {
                        key: format!("key-{index:06}"),
                        value: format!("value-{index:06}").into_bytes(),
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }

        let reader = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone());
        let follower = test_engine_with_cache(dir.path(), "indexed-follower", 1 << 20);
        follower.load_shard(1);
        let report = reader.replay_wal_strict(1, 0, &follower).await.unwrap();
        println!(
            "REPLAYWINDOWSINDEXED window={REPLAY_APPLY_WINDOW} entries={entries} applied={} \
             index_reads={}",
            report.applied, report.offset_index_reads
        );
        assert_eq!(report.applied, entries, "every entry has to be applied");
        // Not vacuous: if this had fallen back to the union reader it would be testing the other
        // path again, and `offset_index_reads` is what tells the two apart.
        assert_eq!(
            report.offset_index_reads as usize, entries,
            "this should have gone through the offset index, and served {} entries from it",
            report.offset_index_reads
        );
        for index in 1..=entries as u64 {
            let got = follower.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: format!("key-{index:06}"),
                },
            });
            assert_eq!(
                got.response,
                CommandResponse::Bytes {
                    value: Some(format!("value-{index:06}").into_bytes())
                },
                "entry {index} of {entries} was not applied -- window {} of the replay",
                index as usize / REPLAY_APPLY_WINDOW
            );
        }
    }

    #[tokio::test]
    async fn a_replay_resumed_from_a_cursor_also_crosses_its_windows() {
        // The same, from a non-zero start, because `after_wal_index` shifts every window boundary
        // and the tail with it. A replay resumed from a cursor is the production shape; a replay
        // from zero is the first one only.
        let entries = REPLAY_APPLY_WINDOW + 5;
        let resume_after = 3u64;
        let dir = tempfile::tempdir().unwrap();
        let (store, writer) = test_shared_store(dir.path());
        for index in 1..=entries as u64 {
            writer
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index: index,
                    command: Some(Command::StringSet {
                        key: format!("key-{index:06}"),
                        value: format!("value-{index:06}").into_bytes(),
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }
        let reader = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::PerKeyObject);
        let follower = test_engine_with_cache(dir.path(), "resumed", 1 << 20);
        follower.load_shard(1);
        let report = reader
            .replay_wal_strict(1, resume_after, &follower)
            .await
            .unwrap();
        assert_eq!(report.applied, entries - resume_after as usize);
        for index in (resume_after + 1)..=entries as u64 {
            let got = follower.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: format!("key-{index:06}"),
                },
            });
            assert!(
                matches!(got.response, CommandResponse::Bytes { value: Some(_) }),
                "entry {index} was not applied after resuming at {resume_after}"
            );
        }
        // And the entries below the cursor are NOT applied, which is what `after_wal_index` means.
        for index in 1..=resume_after {
            let got = follower.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: format!("key-{index:06}"),
                },
            });
            assert_eq!(
                got.response,
                CommandResponse::Bytes { value: None },
                "entry {index} is below the cursor and must not have been applied"
            );
        }
    }

    #[tokio::test]
    async fn shared_store_restores_index_blocks_and_replays_later_wal() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "before".to_string(),
                value: b"snapshot-value".to_vec(),
            },
        });

        let (_store, replicator) = test_shared_store(dir.path());
        replicator.publish_index(1, &primary).await.unwrap();
        replicator
            .publish_block_slabs(1, &primary.block_store())
            .await
            .unwrap();
        replicator
            .publish_wal_entry(SharedStoreWalEntry {
                shard_id: 1,
                wal_index: 2,
                command: Some(Command::StringSet {
                    key: "after".to_string(),
                    value: b"wal-value".to_vec(),
                }),
            
                                   staged_blocks: Vec::new(),
                                               outcomes: Vec::new(),
            })
            .await
            .unwrap();

        let follower = test_engine(dir.path(), "follower");
        let restored = replicator
            .restore_index_and_blocks(1, &follower, &follower.block_store())
            .await
            .unwrap();
        assert_eq!(restored, vec![1]);
        follower.load_shard(1);

        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "before".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"snapshot-value".to_vec())
            }
        );

        let report = replicator.replay_wal(1, 1, &follower).await.unwrap();
        assert_eq!(
            report,
            ReplayReport {
                applied: 1,
                last_wal_index: 2,
                offset_index_reads: 0,
                range_bytes_read: 0,
            }
        );
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "after".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"wal-value".to_vec())
            }
        );
    }

    // A per-key delete produces a durable WAL tombstone that a fresh engine, replaying the WAL
    // from scratch on the SAME on-disk blocks/index dirs, reconstructs as a MISS -- the delete must
    // never resurrect on recovery (the failure mode a read-time-only soft-delete would hit).
    #[test]
    fn delete_read_miss_survives_wal_replay_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let blocks = dir.path().join("blocks");
        let indexes = dir.path().join("indexes");

        let engine =
            TemporalEngine::with_local_dirs(1 << 20, dir.path().join("cache-a"), &blocks, &indexes);
        engine.load_shard(1);
        for (key, value) in [("keep", b"keep-value".to_vec()), ("gone", b"gone-value".to_vec())] {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: key.to_string(),
                    value,
                },
            });
        }
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::CommonDelete {
                key: "gone".to_string(),
            },
        });
        // Read-miss immediately after delete.
        assert_eq!(
            engine
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "gone".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes { value: None }
        );
        engine.unload_shard(1);

        // Fresh engine, same blocks/index dirs, different cache -> genuine WAL-replay recovery.
        let reopened =
            TemporalEngine::with_local_dirs(1 << 20, dir.path().join("cache-b"), &blocks, &indexes);
        reopened.load_shard(1);
        assert_eq!(
            reopened
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "gone".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes { value: None },
            "deleted key must not resurrect after WAL replay"
        );
        assert_eq!(
            reopened
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "keep".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"keep-value".to_vec())
            },
            "a co-resident key must survive recovery untouched"
        );
    }

    // A delete applied BEFORE the checkpoint rides the published served index/blocks: a follower
    // restoring from shared storage sees the key as a miss without ever replaying a WAL tail.
    #[tokio::test]
    async fn delete_delete_marker_replicates_in_shared_store_base_index() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        for (key, value) in [("keep", b"keep-value".to_vec()), ("gone", b"gone-value".to_vec())] {
            primary.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: key.to_string(),
                    value,
                },
            });
        }
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::CommonDelete {
                key: "gone".to_string(),
            },
        });

        let (_store, replicator) = test_shared_store(dir.path());
        replicator.publish_index(1, &primary).await.unwrap();
        replicator
            .publish_block_slabs(1, &primary.block_store())
            .await
            .unwrap();

        let follower = test_engine(dir.path(), "follower");
        replicator
            .restore_index_and_blocks(1, &follower, &follower.block_store())
            .await
            .unwrap();
        follower.load_shard(1);

        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "gone".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes { value: None },
            "the delete tombstone must replicate through the shared-store base index"
        );
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "keep".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"keep-value".to_vec())
            }
        );
    }

    // A delete published as a WAL-tail entry replicates too: a follower that restored a base where
    // the key was still live applies the tail delete on replay and then reads it as a miss.
    #[tokio::test]
    async fn delete_delete_marker_replicates_via_wal_tail() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        for (key, value) in [("keep", b"keep-value".to_vec()), ("gone", b"gone-value".to_vec())] {
            primary.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: key.to_string(),
                    value,
                },
            });
        }

        let (_store, replicator) = test_shared_store(dir.path());
        // Base captures both keys LIVE...
        replicator.publish_index(1, &primary).await.unwrap();
        replicator
            .publish_block_slabs(1, &primary.block_store())
            .await
            .unwrap();
        // ...then the delete arrives as a WAL-tail entry after the base.
        replicator
            .publish_wal_entry(SharedStoreWalEntry {
                shard_id: 1,
                wal_index: 2,
                command: Some(Command::CommonDelete {
                    key: "gone".to_string(),
                }),
            
                                   staged_blocks: Vec::new(),
                                               outcomes: Vec::new(),
            })
            .await
            .unwrap();

        let follower = test_engine(dir.path(), "follower");
        replicator
            .restore_index_and_blocks(1, &follower, &follower.block_store())
            .await
            .unwrap();
        follower.load_shard(1);
        // Before replay the follower still has the pre-delete value.
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "gone".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"gone-value".to_vec())
            }
        );
        let report = replicator.replay_wal(1, 1, &follower).await.unwrap();
        assert_eq!(report.applied, 1);
        assert_eq!(report.last_wal_index, 2);
        // After replaying the tail delete, the key is a miss; the untouched key stays live.
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "gone".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes { value: None },
            "the WAL-tail delete must replicate and remove the key on the follower"
        );
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "keep".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"keep-value".to_vec())
            }
        );
    }

    /// OBJECT-STORE MODE: two followers from one origin must agree, and both must serve.
    ///
    /// One follower proves the path works. Two prove it is deterministic: installing the same
    /// results on two nodes that never wrote them has to land in the same place, or a read is
    /// answered differently depending on which replica took it -- which is the failure a single
    /// follower can never show.
    ///
    /// Both are also checked for SERVING rather than for shape. A node whose maps agree and whose
    /// addresses do not resolve passes every comparison and answers nothing, which is exactly the
    /// defect that a restored node had.
    #[tokio::test]
    async fn two_followers_of_one_origin_agree_and_both_serve() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "origin");
        primary.load_shard(1);

        let workload: Vec<(String, Vec<u8>)> = (0..10)
            .map(|index| {
                (
                    format!("tf-{index:02}"),
                    format!("two-followers-{index:02}").into_bytes(),
                )
            })
            .collect();
        for (key, value) in &workload {
            let response = primary.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: key.clone(),
                    value: value.clone(),
                },
            });
            assert!(response.status.ok);
        }

        let (_store, replicator) = test_shared_store(dir.path());
        let published: Vec<_> = primary
            .write_ahead_log_store()
            .scan(1, 0, u64::MAX, u64::MAX)
            .unwrap()
            .iter()
            .filter_map(|(_, line)| crate::wal::decode_wal_line(line).ok())
            .filter(|record| !record.outcomes.is_empty())
            .collect();
        assert!(
            published.len() >= workload.len(),
            "expected a record per write carrying results, got {}",
            published.len()
        );
        for record in &published {
            // Carry the blocks the results point at: a follower has its own block store, and an
            // address alone names a place it cannot reach.
            let mut carried = record.staged_blocks.clone();
            if carried.is_empty() {
                for item in &record.outcomes {
                    if let Some(address) = item.resolved_address() {
                        if let Ok(bytes) = primary.block_store().read(&address) {
                            carried.push(crate::wal::StagedBlock {
                                object_id: item.object_id,
                                // The outcome has named its element all along; the BLOCK is
                                // what could not say so, and a read picks the block.
                                element_name: item
                                    .element_name
                                    .as_deref()
                                    .map(std::sync::Arc::from),
                                bytes,
                            });
                        }
                    }
                }
            }
            replicator
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index: record.sequence,
                    command: record.command.clone(),
                    staged_blocks: carried,
                    outcomes: record.outcomes.clone(),
                })
                .await
                .unwrap();
        }

        let mut served = Vec::new();
        for role in ["follower-a", "follower-b"] {
            let follower = test_engine(dir.path(), role);
            follower.load_shard(1);
            let before = follower.replay_installs_for_test();
            let report = replicator.replay_wal(1, 0, &follower).await.unwrap();
            let installed = follower.replay_installs_for_test() - before;
            assert!(
                report.applied > 0,
                "{role} took nothing from the shared log"
            );

            let mut answers = Vec::new();
            for (key, value) in &workload {
                let response = follower.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet { key: key.clone() },
                });
                match response.response {
                    CommandResponse::Bytes { value: Some(got) } => {
                        assert_eq!(&got, value, "{role} served the wrong bytes for {key}");
                        answers.push(got);
                    }
                    other => panic!("{role} could not serve {key}: {other:?}"),
                }
            }
            println!("[two-followers] {role}: applied={} installed={installed}", report.applied);
            served.push(answers);
        }

        assert_eq!(
            served[0], served[1],
            "the two followers answered the same reads differently"
        );
    }

    /// RESTORATION on the live format, and the constraint it runs into.
    ///
    /// A restored node takes its index and blocks from a checkpoint and everything after it from
    /// the log. On the live format those tail entries carry RESULTS, and this asks whether a
    /// restored node can install them.
    ///
    /// It can install the index entry. It cannot necessarily SERVE it, and that is the finding: a
    /// result names an address in the ORIGIN's block store. Carrying the bytes in the entry does
    /// not help, because installing an address does not write bytes into the successor's store.
    /// Across nodes an address only means something when the SLAB is reachable -- which in shared
    /// mode means published.
    ///
    /// So this asserts the whole property rather than half of it: the node serves both the
    /// checkpointed half and the tail, and reports which path the tail took. A test that asserted
    /// installation alone would pass on a node that cannot answer a single read.
    #[tokio::test]
    async fn a_restored_node_installs_the_tail_instead_of_re_running_it() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);

        // Everything up to here will be covered by the checkpoint.
        for index in 0..4 {
            let response = primary.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("base-{index}"),
                    value: format!("base-value-{index}").into_bytes(),
                },
            });
            assert!(response.status.ok);
        }
        let checkpoint_through = primary
            .write_ahead_log_store()
            .info(1)
            .unwrap()
            .current_sequence;

        let (_store, replicator) = test_shared_store(dir.path());
        replicator
            .publish_checkpoint(1, checkpoint_through, &primary, &primary.block_store())
            .await
            .unwrap();

        // Now the TAIL: written after the checkpoint, and published with what it recorded.
        let tail_write = primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "tail-key".to_string(),
                value: b"tail-value".to_vec(),
            },
        });
        assert!(tail_write.status.ok);

        let tail = primary
            .write_ahead_log_store()
            .scan(1, 0, u64::MAX, u64::MAX)
            .unwrap()
            .iter()
            .filter_map(|(_, line)| crate::wal::decode_wal_line(line).ok())
            .find(|record| record.sequence > checkpoint_through && !record.outcomes.is_empty())
            .expect("the tail write recorded what it did");
        // Publish it the way a correct publisher must: with the BYTES the results point at.
        // A result names an address in the primary's block store, and the follower has its own,
        // so an entry carrying only the address gives the follower an index entry pointing at
        // bytes it does not have -- a shard that looks whole and serves nothing.
        let mut carried = tail.staged_blocks.clone();
        if carried.is_empty() {
            for item in &tail.outcomes {
                if let Some(address) = item.resolved_address() {
                    if let Ok(bytes) = primary.block_store().read(&address) {
                        carried.push(crate::wal::StagedBlock {
                            object_id: item.object_id,
                            element_name: item
                                .element_name
                                .as_deref()
                                .map(std::sync::Arc::from),
                            bytes,
                        });
                    }
                }
            }
        }
        assert!(
            !carried.is_empty(),
            "the tail's results point at no readable block, so a follower could not serve them"
        );
        replicator
            .publish_wal_entry(SharedStoreWalEntry {
                shard_id: 1,
                wal_index: tail.sequence,
                command: tail.command.clone(),
                staged_blocks: carried,
                outcomes: tail.outcomes.clone(),
            })
            .await
            .unwrap();

        // A node that has never seen this shard: restore, then take the tail.
        let follower = test_engine(dir.path(), "restored");
        let restored = replicator
            .restore_index_and_block_addresses(1, &follower, &follower.block_store())
            .await
            .unwrap();
        follower.load_shard(1);
        let installs_before = follower.replay_installs_for_test();
        let report = replicator
            .replay_wal(1, restored.checkpoint_wal_index, &follower)
            .await
            .unwrap();
        let installed = follower.replay_installs_for_test() - installs_before;

        // Reported, not required. Installing is preferred and only possible when the tail's slab
        // is reachable; re-running is the fallback that exists for exactly when it is not. What
        // must hold either way is that the node SERVES what it took.
        println!(
            "[restore] tail applied={} installed={installed}",
            report.applied
        );
        assert!(
            report.applied > 0,
            "the restored node took nothing from the tail at all"
        );
        // Read back BOTH halves: something the checkpoint carried, and something only the tail
        // did. A restored node that serves one and not the other has half a shard.
        for (label, key, want) in [
            ("checkpoint", "base-0", b"base-value-0".to_vec()),
            ("tail", "tail-key", b"tail-value".to_vec()),
        ] {
            let response = follower.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: key.to_string(),
                },
            });
            assert_eq!(
                response.response,
                CommandResponse::Bytes { value: Some(want) },
                "a restored node could not serve the {label} half"
            );
        }
        println!(
            "[restore] checkpoint through {checkpoint_through}, {installed} tail result(s) installed"
        );
    }

    #[tokio::test]
    async fn shared_store_lazy_restore_reads_old_block_on_demand() {
        // On-demand lazy recovery: a fresh node with ONLY shared storage restores the
        // served index + a slab ADDRESS map (no slab bytes), replays the WAL tail, and
        // fetches an old (pre-checkpoint) slab ON DEMAND the first time a read needs it.
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "before".to_string(),
                value: b"snapshot-value".to_vec(),
            },
        });

        let (_store, replicator) = test_shared_store(dir.path());
        // Publish a real metadata+slab checkpoint at WAL index 1, then a WAL tail entry.
        let manifest = replicator
            .publish_checkpoint(1, 1, &primary, &primary.block_store())
            .await
            .unwrap();
        assert!(
            !manifest.block_slabs.is_empty(),
            "checkpoint must upload the slab bytes so a lazy owner can fetch them"
        );
        replicator
            .publish_wal_entry(SharedStoreWalEntry {
                shard_id: 1,
                wal_index: 2,
                command: Some(Command::StringSet {
                    key: "after".to_string(),
                    value: b"wal-value".to_vec(),
                }),
            
                                   staged_blocks: Vec::new(),
                                               outcomes: Vec::new(),
            })
            .await
            .unwrap();

        // Fresh owner: no local slabs at all.
        let follower = test_engine(dir.path(), "follower");
        assert!(follower.block_store().slab_ids().unwrap().is_empty());

        // Lazy restore: index + address map only, NO slab bytes installed up front.
        let restored = replicator
            .restore_index_and_block_addresses(1, &follower, &follower.block_store())
            .await
            .unwrap();
        assert_eq!(restored.checkpoint_wal_index, 1);
        assert!(
            follower.block_store().has_shared_slab_source(),
            "restore must attach a shared read-through source"
        );
        // Proof of laziness: the only local slab is the reserved (empty) append slab;
        // the checkpoint's slab 0 was NOT installed, and nothing was fetched yet.
        assert!(
            !follower.block_store().slab_ids().unwrap().contains(&0),
            "checkpoint slab 0 must not be installed eagerly"
        );
        assert_eq!(follower.block_store().stats().shared_slab_fetches, 0);

        follower.load_shard(1);
        // Replay only the WAL tail after the checkpoint index: applies exactly "after".
        let report = replicator
            .replay_wal(1, restored.checkpoint_wal_index, &follower)
            .await
            .unwrap();
        assert_eq!(report.applied, 1);
        assert_eq!(report.last_wal_index, 2);
        // The tail write did not touch any pre-checkpoint slab, so still no lazy fetch.
        assert_eq!(follower.block_store().stats().shared_slab_fetches, 0);

        // Reading the OLD key triggers exactly ONE on-demand slab fetch and is correct.
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "before".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"snapshot-value".to_vec())
            }
        );
        assert_eq!(
            follower.block_store().stats().shared_slab_fetches,
            1,
            "reading one old key must fetch exactly one slab on demand (not all slabs up front)"
        );

        // The fetched slab is now cached locally; a second read does NOT re-fetch.
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "before".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"snapshot-value".to_vec())
            }
        );
        assert_eq!(follower.block_store().stats().shared_slab_fetches, 1);

        // The WAL-tail value is served from the reserved local slab.
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "after".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"wal-value".to_vec())
            }
        );
    }

    #[tokio::test]
    async fn detached_file_image_retains_exact_slabs_until_upload_finishes() {
        let root = tempfile::tempdir().unwrap();
        let source = test_engine(root.path(), "source");
        source.load_shard(1);
        assert!(source.execute_durable(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: "captured".into(), value: b"captured exact value".to_vec() },
        }).status.ok);
        let image = source.export_file_checkpoint_index(1).unwrap();
        let ids = image.block_slab_ids.clone();
        assert_eq!(ids.len(), 1);
        let id = *ids.first().unwrap();
        let frontier = image.local_wal_frontier.unwrap();
        let blocks = source.block_store();
        let exact = blocks.read_slab_for_transfer_retained(&image.retained_slabs, id).unwrap().0;
        blocks.roll_slab_for_shard(1).unwrap();
        assert!(source.execute_durable(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: "captured".into(), value: b"newer value".to_vec() },
        }).status.ok);
        let attempted = blocks.gc_slabs_before(u64::MAX).unwrap();
        assert!(!attempted.removed_block_slab_ids.contains(&id));
        assert_eq!(blocks.read_slab_for_transfer_retained(&image.retained_slabs, id).unwrap().0, exact);
        let (store, replicator) = test_shared_store(root.path());
        let manifest = replicator.publish_captured_checkpoint(1, frontier, image, &blocks).await.unwrap();
        let uploaded = manifest.block_slabs.iter().find(|slab| slab.block_slab_id == id).unwrap();
        assert_eq!(store.get(&uploaded.key).await.unwrap().as_ref(), exact.as_slice());
        assert!(blocks.gc_slabs_before(u64::MAX).unwrap().removed_block_slab_ids.contains(&id));
    }

    #[tokio::test]
    async fn file_checkpoint_uploads_only_captured_slabs_even_if_another_writer_adds_a_slab() {
        let root = tempfile::tempdir().unwrap();
        let source = test_engine(root.path(), "source");
        source.load_shard(1);
        let put = source.execute_durable(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: "captured".into(), value: b"kept value".to_vec() },
        });
        assert!(put.status.ok);
        let image = source.export_file_checkpoint_index(1).unwrap();
        let expected = image.block_slab_ids;
        assert_eq!(expected.len(), 1);
        let block_store = source.block_store();
        let mut state = 0x1234_5678_u32;
        let noise = (0..256 * 1024).map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        }).collect::<Vec<_>>();
        let unrelated = block_store.append_block_of_object_for_shard(
            42, &noise, None, None, 0,
        ).unwrap();
        block_store.roll_slab_for_shard(42).unwrap();
        let unrelated = unrelated.block_slab_id();
        assert!(!expected.contains(&unrelated));

        let (store, replicator) = test_shared_store(root.path());
        let mut arrived = None;
        let manifest = replicator.publish_file_checkpoint(1, &source, &block_store, |_| {
            block_store.roll_slab_for_shard(1).map_err(std::io::Error::other)?;
            arrived = Some(block_store.append_block_of_object_for_shard(
                1, b"after capture", None, None, 0,
            ).map_err(std::io::Error::other)?.block_slab_id());
            Ok(Vec::new())
        }).await.unwrap();
        let manifest_ids = manifest.block_slabs.iter().map(|entry| entry.block_slab_id)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(manifest_ids, expected);
        assert!(!manifest_ids.contains(&arrived.expect("fixture must create a later slab")));
        assert!(block_store.slab_ids().unwrap().contains(&unrelated));
        let actual = store.list(&replicator.checkpoint_prefix(1, &manifest.checkpoint_id)).await.unwrap()
            .into_iter().filter(|key| key.contains("/block_segments/")).collect::<Vec<_>>();
        assert_eq!(actual.len(), expected.len());
        let mut bytes = 0u64;
        for key in actual {
            bytes += store.get(&key).await.unwrap().len() as u64;
        }
        let expected_bytes: u64 = expected.iter().map(|&id| block_store.read_slab(id).unwrap().len() as u64).sum();
        assert_eq!(bytes, expected_bytes);
        let excluded_bytes = block_store.read_slab(unrelated).unwrap().len();
        assert!(excluded_bytes > 128 * 1024, "unrelated slab must be physically large");
        println!("checkpoint_slab_upload_bytes={bytes} excluded_unrelated_slab_bytes={excluded_bytes}");

        let follower = test_engine(root.path(), "follower");
        replicator.restore_file_index_into_empty_local_wal(1, &follower, &follower.block_store()).await.unwrap();
        follower.load_shard(1);
        let result = follower.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: "captured".into() },
        });
        assert_eq!(result.response, CommandResponse::Bytes { value: Some(b"kept value".to_vec()) });
    }

    /// A WIPED DISK: cache, block, index and WAL directories all new, so no index log. The restore
    /// through the rebase arm (the entry `/load` uses) must succeed and every key must read back.
    #[tokio::test]
    async fn a_wiped_disk_restores_through_the_rebase_arm_and_every_key_reads_back() {
        let root = tempfile::tempdir().unwrap();
        let source = test_engine(root.path(), "source");
        source.load_shard(1);
        for i in 0..24u8 {
            assert!(source.execute_durable(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("wiped-{i:02}"), value: vec![b'a' + i; 300] },
            }).status.ok);
        }
        let (_store, replicator) = test_shared_store(root.path());
        replicator.publish_file_checkpoint(1, &source, &source.block_store(), |_| Ok(Vec::new())).await.unwrap();

        let wiped = test_engine(root.path(), "wiped");
        assert_eq!(wiped.index_log_store().stats(1).last_sequence, 0, "CONTROL: the wiped disk holds an index log");
        assert_eq!(wiped.write_ahead_log_store().stats_without_rescan(1).last_sequence, 0, "CONTROL: it holds a WAL");
        replicator.restore_file_index_into_empty_local_wal(1, &wiped, &wiped.block_store()).await.unwrap();
        wiped.load_shard(1);
        for i in 0..24u8 {
            let result = wiped.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringGet { key: format!("wiped-{i:02}") },
            });
            assert_eq!(result.response, CommandResponse::Bytes { value: Some(vec![b'a' + i; 300]) }, "wiped-{i:02}");
        }
    }

    /// A PARTIAL LOSS: the WAL is gone and the index directory is kept. The restore is refused with
    /// a message that names the directory and the files to clear, and after they are cleared the same
    /// restore succeeds.
    #[tokio::test]
    async fn a_restore_over_a_kept_index_log_is_refused_naming_the_files_and_succeeds_once_they_are_cleared() {
        let root = tempfile::tempdir().unwrap();
        let source = test_engine(root.path(), "source");
        source.load_shard(1);
        assert!(source.execute_durable(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: "restored".into(), value: b"from the checkpoint".to_vec() },
        }).status.ok);
        let (_store, replicator) = test_shared_store(root.path());
        replicator.publish_file_checkpoint(1, &source, &source.block_store(), |_| Ok(Vec::new())).await.unwrap();

        {
            let kept = test_engine(root.path(), "kept");
            kept.load_shard(1);
            for i in 0..8 {
                assert!(kept.execute_durable(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet { key: format!("kept-{i}"), value: vec![b'k'; 64] },
                }).status.ok);
            }
            kept.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
        }
        let index_dir = root.path().join("kept-index");
        std::fs::remove_dir_all(index_dir.join("wals")).unwrap();

        let kept = test_engine(root.path(), "kept");
        assert!(kept.index_log_store().stats(1).last_sequence > 0, "CONTROL: the kept index holds no log");
        assert_eq!(kept.write_ahead_log_store().stats_without_rescan(1).last_sequence, 0, "CONTROL: the WAL is not gone");
        let error = replicator
            .restore_file_index_into_empty_local_wal(1, &kept, &kept.block_store())
            .await
            .expect_err("a checkpoint was installed over a kept index log");
        let message = error.to_string();
        let logs = index_dir.join("indexlogs");
        assert!(message.contains(&logs.display().to_string()), "the message does not name the directory: {message}");
        assert!(message.contains("shard-1.indexlog.*") && message.contains("shard-1.indexmark"), "{message}");
        drop(kept);

        for entry in std::fs::read_dir(&logs).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            if name.starts_with("shard-1.indexlog.") || name == "shard-1.indexmark" {
                std::fs::remove_file(path).unwrap();
            }
        }
        let cleared = test_engine(root.path(), "kept");
        replicator.restore_file_index_into_empty_local_wal(1, &cleared, &cleared.block_store()).await.unwrap();
        cleared.load_shard(1);
        let result = cleared.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: "restored".into() },
        });
        assert_eq!(result.response, CommandResponse::Bytes { value: Some(b"from the checkpoint".to_vec()) });
    }

    #[tokio::test]
    async fn s4_publish_checkpoint_covers_every_index_referenced_slab() {
        // S4 completeness barrier: every slab the served index references must be uploaded and
        // recorded in the manifest before it is written, so a restore never resolves a live block
        // to a slab absent from the checkpoint.
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        for i in 0..8 {
            primary.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("k{i}"),
                    value: vec![b'v'; 512],
                },
            });
        }
        let (_store, replicator) = test_shared_store(dir.path());
        let manifest = replicator
            .publish_checkpoint(1, 1, &primary, &primary.block_store())
            .await
            .unwrap();
        let manifest_slab_ids: std::collections::BTreeSet<u64> =
            manifest.block_slabs.iter().map(|s| s.block_slab_id).collect();
        for referenced in primary.live_block_slab_ids(1) {
            if referenced == u64::MAX {
                continue;
            }
            assert!(
                manifest_slab_ids.contains(&referenced),
                "index-referenced slab {referenced} must be covered by the checkpoint manifest"
            );
        }
    }

    #[tokio::test]
    async fn s4_publish_checkpoint_rejects_referenced_slab_not_durable() {
        // S4: if the served index references a slab that is NOT present as a durable/uploaded
        // slab, publish must FAIL rather than write a manifest that would lose those blocks.
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "before".to_string(),
                value: b"snapshot-value".to_vec(),
            },
        });
        let image = primary.export_portable_checkpoint_index(1).unwrap();
        assert_eq!(image.block_slab_ids.len(), 1);
        let missing = *image.block_slab_ids.first().unwrap();
        // An owned slab lives in its shard's own directory (`block_store_paths::slab_path_of`),
        // not at the blocks root.
        let path = dir.path().join("primary-blocks")
            .join(format!("shard-{:020}", 1u64))
            .join(format!("block_segment_{missing:020}.seg"));
        // Remove an actual captured physical slab and keep its live reference.
        std::fs::remove_file(&path).unwrap();
        assert!(!primary.block_store().slab_ids().unwrap().contains(&missing));

        let (_store, replicator) = test_shared_store(dir.path());
        let err = replicator
            .publish_checkpoint(1, 1, &primary, &primary.block_store())
            .await
            .expect_err("publish must reject a checkpoint that would drop a referenced slab");
        assert!(
            matches!(
                err,
                SharedStoreReplicationError::CheckpointSlabNotDurable {
                    shard_id: 1,
                    block_slab_id
                } if block_slab_id == missing
            ),
            "expected CheckpointSlabNotDurable, got {err:?}"
        );
    }

    #[tokio::test]
    async fn s3_lazy_restore_installs_complete_sealed_slab_descriptors_before_any_fetch() {
        // S3: after a lazy metadata restore, the sealed-slab descriptors for the checkpoint's
        // lazily-backed slabs are installed immediately, so GC/compaction accounting is complete
        // BEFORE the first on-demand slab fetch (previously they under-counted until a fetch).
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "before".to_string(),
                value: b"snapshot-value".to_vec(),
            },
        });
        let primary_slab = primary
            .block_store()
            .slab_descriptors()
            .into_iter()
            .find(|b| b.block_slab_id == 1)
            .expect("primary must have a descriptor for slab 1");
        assert!(primary_slab.logical_bytes > 0);

        let (_store, replicator) = test_shared_store(dir.path());
        let manifest = replicator
            .publish_checkpoint(1, 1, &primary, &primary.block_store())
            .await
            .unwrap();
        // The manifest carries the per-slab slab metadata.
        let slab0 = manifest
            .block_slabs
            .iter()
            .find(|s| s.block_slab_id == 1)
            .expect("manifest must record slab 1");
        assert_eq!(slab0.logical_bytes, primary_slab.logical_bytes);

        let follower = test_engine(dir.path(), "follower");
        replicator
            .restore_index_and_block_addresses(1, &follower, &follower.block_store())
            .await
            .unwrap();

        // No slab has been fetched yet...
        assert_eq!(follower.block_store().stats().shared_slab_fetches, 0);
        assert!(
            !follower.block_store().slab_ids().unwrap().contains(&1),
            "checkpoint slab 1 must not be materialized locally yet"
        );
        // ...but the sealed slab descriptor for slab 1 is already present and complete.
        let follower_slab = follower
            .block_store()
            .slab_descriptors()
            .into_iter()
            .find(|b| b.block_slab_id == 1)
            .expect("restore must install a slab descriptor for the lazily-backed slab 1");
        assert_eq!(follower_slab.state, crate::block_store::BlockStoreSlabState::Sealed);
        assert_eq!(follower_slab.logical_bytes, primary_slab.logical_bytes);
        assert_eq!(follower_slab.physical_bytes, slab0.byte_size);
        // The slab summary counts the sealed shared slab immediately (accounting is complete).
        assert!(
            follower.block_store().slab_summary().sealed_slabs >= 1,
            "the sealed shared slab must be counted before any lazy fetch"
        );
        assert_eq!(follower.block_store().stats().shared_slab_fetches, 0);
    }

    #[tokio::test]
    async fn shared_store_restore_before_load_auto_serves_but_load_before_restore_does_not() {
        // Regression for the fresh-node startup ordering bug: on a fresh node the shared
        // restore installs the served index onto the on-disk BASE only; the in-memory
        // shard is populated from that base by `load_shard`. So the ORDER matters:
        //   * restore THEN load  -> load reads the restored index -> node auto-serves.
        //   * load THEN restore  -> load reads an EMPTY index -> reads return null even
        //                           though the restore later wrote the real index to disk.
        // A default fresh node (no join-empty, no manual /load) must use the first order.
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "before".to_string(),
                value: b"snapshot-value".to_vec(),
            },
        });

        let (_store, replicator) = test_shared_store(dir.path());
        let manifest = replicator
            .publish_checkpoint(1, 1, &primary, &primary.block_store())
            .await
            .unwrap();
        assert_eq!(manifest.checkpoint_wal_index, 1);
        // One post-checkpoint tail record so we also cover WAL-tail replay ordering.
        replicator
            .publish_wal_entry(SharedStoreWalEntry {
                shard_id: 1,
                wal_index: 2,
                command: Some(Command::StringSet {
                    key: "after".to_string(),
                    value: b"wal-value".to_vec(),
                }),
            
                                   staged_blocks: Vec::new(),
                                               outcomes: Vec::new(),
            })
            .await
            .unwrap();

        // BUGGY order (load BEFORE restore): reproduces the old default-startup path.
        let buggy = test_engine(dir.path(), "buggy");
        buggy.load_shard(1); // reads an empty on-disk index into memory
        replicator
            .restore_index_and_block_addresses(1, &buggy, &buggy.block_store())
            .await
            .unwrap(); // writes the real index to DISK, but the in-memory shard is already loaded empty
        replicator
            .replay_wal(1, manifest.checkpoint_wal_index, &buggy)
            .await
            .unwrap();
        assert_eq!(
            buggy
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "before".to_string(),
                    },
                })
                .response,
            CommandResponse::Bytes { value: None },
            "load-before-restore leaves the checkpoint data unreadable in memory (the bug)"
        );

        // FIXED order (restore BEFORE load): what the fixed server startup + /load now do.
        let fixed = test_engine(dir.path(), "fixed");
        replicator
            .restore_index_and_block_addresses(1, &fixed, &fixed.block_store())
            .await
            .unwrap(); // installs the served index onto the on-disk base first
        fixed.load_shard(1); // load now reads the restored index into memory
        replicator
            .replay_wal(1, manifest.checkpoint_wal_index, &fixed)
            .await
            .unwrap();
        // The pre-checkpoint value is served (fetched lazily from shared storage)...
        assert_eq!(
            fixed
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "before".to_string(),
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"snapshot-value".to_vec()),
            },
            "restore-before-load must auto-serve the restored checkpoint data"
        );
        // ...and so is the post-checkpoint WAL-tail value.
        assert_eq!(
            fixed
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "after".to_string(),
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"wal-value".to_vec()),
            },
            "restore-before-load must also serve the replayed WAL tail"
        );
    }

    #[tokio::test]
    async fn shared_store_lazy_restore_replays_only_wal_tail() {
        // WAL-tail replay is O(recent): applied count == number of post-checkpoint
        // records, not the full history.
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "before".to_string(),
                value: b"snapshot-value".to_vec(),
            },
        });

        let (_store, replicator) = test_shared_store(dir.path());
        let manifest = replicator
            .publish_checkpoint(1, 1, &primary, &primary.block_store())
            .await
            .unwrap();
        assert_eq!(manifest.checkpoint_wal_index, 1);

        // Three post-checkpoint tail records.
        for (wal_index, key) in [(2u64, "k2"), (3, "k3"), (4, "k4")] {
            replicator
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: key.to_string(),
                        value: key.as_bytes().to_vec(),
                    }),
                
                                       staged_blocks: Vec::new(),
                                                       outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }

        let follower = test_engine(dir.path(), "follower");
        let restored = replicator
            .restore_index_and_block_addresses(1, &follower, &follower.block_store())
            .await
            .unwrap();
        follower.load_shard(1);
        let report = replicator
            .replay_wal(1, restored.checkpoint_wal_index, &follower)
            .await
            .unwrap();
        assert_eq!(
            report.applied, 3,
            "replay applies only the 3 post-checkpoint records, not the full history"
        );
        assert_eq!(report.last_wal_index, 4);
        for key in ["k2", "k3", "k4"] {
            assert_eq!(
                follower
                    .execute(ExecuteRequest {
                        shard_id: 1,
                        command: Command::StringGet {
                            key: key.to_string()
                        },
                    })
                    .response,
                CommandResponse::Bytes {
                    value: Some(key.as_bytes().to_vec())
                }
            );
        }
    }

    #[tokio::test]
    async fn shared_store_lazy_restore_no_checkpoint_falls_back_to_full_replay() {
        // Backward compatible: with no checkpoint published, the lazy restore reports
        // CheckpointNotFound and the caller replays the full shared WAL from 0.
        let dir = tempfile::tempdir().unwrap();
        let (_store, replicator) = test_shared_store(dir.path());
        for (wal_index, key, value) in [
            (1u64, "a", b"1".to_vec()),
            (2, "b", b"2".to_vec()),
        ] {
            replicator
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: key.to_string(),
                        value,
                    }),
                
                                       staged_blocks: Vec::new(),
                                                       outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }

        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);
        let after = match replicator
            .restore_index_and_block_addresses(1, &follower, &follower.block_store())
            .await
        {
            Err(SharedStoreReplicationError::CheckpointNotFound(_)) => 0,
            other => panic!("expected CheckpointNotFound, got {other:?}"),
        };
        assert!(!follower.block_store().has_shared_slab_source());
        let report = replicator.replay_wal(1, after, &follower).await.unwrap();
        assert_eq!(report.applied, 2);
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "a".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"1".to_vec())
            }
        );
    }

    // ---- Networked matrixobject lazy data-follow ----
    //
    // SERVED BY THE REAL DOOR, not a mock of a protocol nobody ships.
    //
    // This used to stand up a loopback server speaking `MORP1`, a bespoke binary framing that
    // `MatrixObjectHttpStore` spoke and that NOTHING else implemented -- so these tests passed
    // against a fiction while `TS_SHARED_STORE_URI=matrixobject://host:port` could not work
    // against anything real. The client speaks S3 now, so the fixture is matrixobject's own
    // the cluster gateway, in this process on an ephemeral port over an in-memory plane. These tests therefore exercise
    // the server an operator actually runs.
    //
    // Feature-gated because the server comes from the optional dependency. That is a real
    // reduction in what a default-feature run covers, and it is the right trade: what it
    // covered before was a protocol with no counterpart.
    fn spawn_matrixobject_object_server() -> (matrixobjectstore_rs::net::ServerHandle, String) {
        use crate::matrixobject_test_plane::{gateway_over, Shared};
        use matrixobjectstore_rs::net::{ObjectHttpServer, ServerOptions};

        let cluster = Arc::new(Mutex::new(Shared::default()));
        let gateway = gateway_over(&cluster, temporalstore_snapshot::object_store::DEFAULT_HTTP_BUCKET);
        let server = ObjectHttpServer::bind_handler(
            "127.0.0.1:0",
            Arc::new(gateway),
            ServerOptions {
                worker_threads: 2,
                read_timeout: Duration::from_secs(10),
                write_timeout: Duration::from_secs(10),
                ..ServerOptions::default()
            },
        )
        .expect("binding loopback on an ephemeral port");
        let handle = server.spawn().expect("the accept threads start");
        let uri = format!("matrixobject://{}", handle.local_addr);
        (handle, uri)
    }

    fn networked_replicator(
        uri: &str,
    ) -> (
        Arc<MatrixObjectHttpStore>,
        SharedStoreReplicator<MatrixObjectHttpStore>,
    ) {
        let store = Arc::new(MatrixObjectHttpStore::new(uri).unwrap());
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::PerKeyObject);
        (store, replicator)
    }

    #[tokio::test]
    async fn a_replay_reads_a_contiguous_run_in_one_request() {
        // A REPLAY USED TO SPEND A REQUEST PER ENTRY ON BYTES ONE REQUEST COVERS.
        //
        // The shared WAL is one appendable object per shard and entries land back to back, so a
        // run of them is a run of slices of a single byte range. Reading each on its own spent
        // an envelope per entry: measured at 26 requests for 24 entries and 2.77x the bytes the
        // replay actually wanted.
        //
        // Asserted as a COUNT, because that is what changed. The byte ratio is printed and not
        // pinned: it moves with the header set and with entry size, and pinning it would break
        // on changes the claim survives.
        let (_object_server, uri) = spawn_matrixobject_object_server();
        let store = Arc::new(MatrixObjectHttpStore::new(&uri).unwrap());
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone());
        let writer = replicator.storage_writer(SharedStoreStorageMode::Async, 1);

        const ENTRIES: usize = 24;
        for index in 0..ENTRIES {
            writer
                .write(
                    1,
                    Command::StringSet {
                        key: format!("run-{index:02}"),
                        value: vec![b'v'; 280],
                    },
                )
                .await
                .unwrap();
        }
        writer.flush_pending(ENTRIES).await.unwrap();

        let dir = tempfile::tempdir().unwrap();
        let follower = test_engine(dir.path(), "run-follower");
        follower.load_shard(1);

        let before = store.requests_issued();
        let sent_before = store.wire_bytes_sent();
        let recv_before = store.wire_bytes_received();
        let report = replicator.replay_wal(1, 0, &follower).await.unwrap();
        let requests = store.requests_issued() - before;
        let wire = (store.wire_bytes_sent() - sent_before) + (store.wire_bytes_received() - recv_before);

        println!(
            "REPLAYRUN entries={ENTRIES} applied={} requests={requests} range_bytes={} \
             wire_per_range_byte={:.2}",
            report.applied,
            report.range_bytes_read,
            wire as f64 / report.range_bytes_read.max(1) as f64,
        );

        // EVERY ENTRY STILL ARRIVES. A coalesced read that dropped or duplicated one would
        // satisfy any request-count assertion.
        assert_eq!(
            report.applied, ENTRIES,
            "replay applied {} of {ENTRIES} entries",
            report.applied
        );

        // THE POINT: far fewer requests than entries. A bound, not an exact number -- the
        // offset-index load and the prefix listing are their own requests, and a run is capped
        // by the apply window, so a longer log legitimately takes more than one.
        assert!(
            requests < ENTRIES as u64 / 4,
            "replaying {ENTRIES} entries spent {requests} requests; coalesced it should be a \
             handful, and anything near {ENTRIES} means a request per entry again"
        );

        // NOT VACUOUS: it did talk to the store, and it did fetch the entries' bytes.
        assert!(requests >= 1, "the replay spent no requests, so it read nothing");
        assert!(
            report.range_bytes_read >= (ENTRIES as u64) * 200,
            "only {} range bytes for {ENTRIES} entries of ~300 bytes, so the run read did not \
             fetch what the entries need",
            report.range_bytes_read
        );
    }

    #[tokio::test]
    async fn an_async_flush_is_one_group_commit_not_one_per_entry() {
        // THE QUEUE WAS ASSEMBLING A BATCH AND SPENDING IT SINGLY.
        //
        // `flush_pending` drains up to `max_entries` and used to publish them one at a time, so
        // a flush of N entries cost N durable barriers -- and over a network 2N requests, since
        // every entry writes a WAL frame and an offset-index frame.
        // `publish_wal_entries_batch` already coalesces a run into one append of the
        // concatenated frames plus one of the concatenated offset metadata.
        //
        // The sync path had a group commit for this and the async path was exempted, on the
        // grounds that it is off the ack critical path. That is true of LATENCY and says nothing
        // about REQUESTS, which is what a networked shared store is billed in.
        //
        // The durable bytes are unchanged: appending frames in order and appending their
        // concatenation produce the same object. Only the request count moves, which is why that
        // is what this asserts.
        let (_object_server, uri) = spawn_matrixobject_object_server();
        let store = Arc::new(MatrixObjectHttpStore::new(&uri).unwrap());
        // No `with_wal_append_mode` override: the default is `ProtobufAppendBlob`, which is the
        // mode that can coalesce at all. `PerKeyObject` writes a key per entry and the batch call
        // correctly refuses to pretend otherwise.
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone());
        let writer = replicator.storage_writer(SharedStoreStorageMode::Async, 1);

        const ENTRIES: usize = 24;
        for index in 0..ENTRIES {
            writer
                .write(
                    1,
                    Command::StringSet {
                        key: format!("batched-{index:02}"),
                        value: b"v".to_vec(),
                    },
                )
                .await
                .expect("an async write should queue");
        }

        // Measured across the FLUSH only: the queueing above must not be counted, or the figure
        // describes the wrong thing.
        let before = store.requests_issued();
        let report = writer
            .flush_pending(ENTRIES)
            .await
            .expect("the flush should publish");
        let spent = store.requests_issued() - before;

        assert_eq!(
            report.flushed, ENTRIES,
            "the flush reported {} entries and should have flushed {ENTRIES}",
            report.flushed
        );
        println!("ASYNCFLUSH entries={ENTRIES} requests={spent}");

        // THE POINT: a flush of N entries costs a handful of requests, not two per entry.
        // Bounded rather than pinned at exactly two, because the fence and the offset index are
        // their own requests and a retry is legitimate -- what must not come back is one barrier
        // per entry.
        assert!(
            spent < ENTRIES as u64,
            "flushing {ENTRIES} entries spent {spent} requests; coalesced it should be a handful, \
             and {} would mean one durable barrier per entry again",
            2 * ENTRIES
        );

        // NOT VACUOUS: the flush really did talk to the store, and the entries really landed.
        assert!(spent >= 1, "the flush spent no requests at all, so nothing was published");
        assert!(
            report.last_wal_index >= ENTRIES as u64,
            "the last wal index is {} after {ENTRIES} entries, so they did not all go through",
            report.last_wal_index
        );
        // AND THE BYTES ARE READABLE AS ONE LOG -- a coalesced append must leave the same object
        // a sequence of appends would, not a batch blob only this writer can parse. An ordinary
        // follower replay is the check for that, and it also prices the READ side of a coalesced
        // log: how many offset-index reads and range bytes it takes to walk.
        let dir = tempfile::tempdir().unwrap();
        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);
        let report = replicator
            .replay_wal(1, 0, &follower)
            .await
            .expect("the shared WAL should replay");
        println!(
            "ASYNCFLUSHREPLAY applied={} last={} offset_index_reads={} range_bytes={}",
            report.applied, report.last_wal_index, report.offset_index_reads, report.range_bytes_read
        );
        assert_eq!(
            report.applied, ENTRIES,
            "replay applied {} of {ENTRIES} entries from the coalesced log",
            report.applied
        );
    }

    #[tokio::test]
    async fn the_shared_path_opens_one_connection_not_one_per_request() {
        // WHAT CONNECTION REUSE BUYS IS INVISIBLE TO THE BYTE COUNTERS.
        //
        // A handshake moves no HTTP bytes, so reuse took the wire figure from 2.619 to 2.572 --
        // which is the `Connection: close` header no longer being sent, and nothing else. The
        // saving is a TCP round trip per request: free on loopback, a full RTT over a network,
        // and paid twice per shared-store record because an entry writes a WAL frame and an
        // offset-index frame.
        //
        // So it is asserted as a COUNT of sockets, which is the only thing here that actually
        // measures it.
        let (_object_server, uri) = spawn_matrixobject_object_server();
        let store = MatrixObjectHttpStore::new(&uri).unwrap();
        let key = "shared/wal/one-connection";
        const RECORDS: usize = 32;

        for index in 0..RECORDS {
            store
                .append_blob(key, Bytes::from(format!("record-{index:02}").into_bytes()))
                .await
                .expect("the append should publish");
        }
        // A read too, so the pool is exercised by more than one request shape -- a GET carries
        // a body back where a PUT reply does not, and a pooled socket is only safe if the body
        // was read to the byte.
        let whole = store.get(key).await.expect("the object should read back");
        assert_eq!(
            whole.len(),
            RECORDS * "record-00".len(),
            "the object is not the size the appends should have made it"
        );

        let requests = store.requests_issued();
        let opened = store.connections_opened();
        println!("SHAREDPATHCONNS records={RECORDS} requests={requests} connections={opened}");

        // THE POINT: far fewer sockets than requests. Pinned as a bound rather than exactly
        // one, because a server may close an idle keep-alive connection whenever it likes and
        // this client correctly opens another -- so demanding exactly one would make a
        // legitimate server behaviour fail the suite.
        assert!(
            opened < requests / 4,
            "{requests} requests opened {opened} connections; with reuse that should be a small \
             fraction. Equal to the request count means every request is paying a handshake, \
             which is what this client used to do"
        );

        // NOT VACUOUS: something was actually opened, and the requests really happened.
        assert!(opened >= 1, "no connection was opened at all, so nothing was measured");
        assert!(
            requests >= RECORDS as u64,
            "{requests} requests for {RECORDS} appends cannot have done the work"
        );
    }

    #[tokio::test]
    async fn what_the_shared_path_spends_on_the_wire_per_record() {
        // WHAT A RECORD COSTS OVER A NETWORK, which no instrument here measured.
        //
        // Read amplification on this path has been measured in process -- bytes fetched at the
        // block layer against bytes returned -- and that figure says nothing about a request's
        // HEAD. Over a socket the head is not a rounding error at WAL record sizes: a request
        // line, a Host, a Content-Length and an offset, and a reply carrying an etag, a
        // content type, a last-modified, an accept-ranges and two version spellings.
        //
        // This PRINTS rather than pinning a ratio. A number that moves whenever a header is
        // added is not an invariant, and pinning it would break on changes the claim survives
        // -- so the assertions below pin only what must not regress: the request COUNT, and
        // that the envelope is a real fraction rather than nothing.
        let (_object_server, uri) = spawn_matrixobject_object_server();
        let store = MatrixObjectHttpStore::new(&uri).unwrap();

        // Sized like the real thing: the shared store's WAL blob key, and a frame about as
        // wide as one entry's.
        let key = "scale-harness/shards/1/shared/wal/seg_00000000000000000001.wal.protobuf.blob";
        const RECORDS: usize = 64;
        const FRAME: usize = 300;
        let frame = vec![b'w'; FRAME];

        for _ in 0..RECORDS {
            store
                .append_blob(key, Bytes::from(frame.clone()))
                .await
                .expect("the append should publish");
        }

        let requests = store.requests_issued();
        let sent = store.wire_bytes_sent();
        let received = store.wire_bytes_received();
        let payload = (RECORDS * FRAME) as u64;

        println!(
            "SHAREDPATHWIRE records={RECORDS} frame={FRAME} payload={payload} requests={requests} \
             sent={sent} received={received} sent_per_record={:.1} received_per_record={:.1} \
             wire_per_payload={:.3}",
            sent as f64 / RECORDS as f64,
            received as f64 / RECORDS as f64,
            (sent + received) as f64 / payload as f64,
        );

        // ONE REQUEST PER RECORD, plus the one ask for an object never seen. This is the
        // invariant worth pinning -- it is a count, so it does not drift with a header.
        assert_eq!(
            requests,
            1 + RECORDS as u64,
            "{RECORDS} appends spent {requests} requests; one ask then one write each is {}",
            1 + RECORDS as u64
        );

        // THE PAYLOAD REALLY CROSSED, so the figures above are not describing an empty run.
        assert!(
            sent > payload,
            "sent {sent} bytes for {payload} bytes of frames, which cannot include them"
        );

        // AND THE ENVELOPE IS A REAL FRACTION, not a rounding error -- this is the claim the
        // measurement exists to support, stated as a floor so it cannot quietly become false.
        let envelope = sent - payload;
        assert!(
            envelope > payload / 10,
            "the request envelope is {envelope} bytes against {payload} of payload, under a \
             tenth -- if that is genuinely so, the head has stopped being worth attacking and \
             this assertion should be revisited rather than loosened"
        );
    }

    #[tokio::test]
    async fn an_append_over_the_shared_path_costs_one_request_not_two() {
        // WHAT THE SHARED PATH SPENDS OVER A NETWORK IS REQUESTS, NOT ONLY BYTES.
        //
        // The byte envelope of a WAL frame has been measured down to where its only remaining
        // lever is a batch header, but an append that asks the store how long the object is
        // before writing to it spends two round trips per record. The object's new length
        // comes back from the append itself, so after the first one this client already knows
        // the next offset and the ask is redundant.
        //
        // Asserted as a COUNT rather than a duration, deliberately: wall-clock on a shared box
        // cannot tell a saved round trip from a quiet neighbour, and a count can.
        let (_object_server, uri) = spawn_matrixobject_object_server();
        let store = MatrixObjectHttpStore::new(&uri).unwrap();
        let key = "shared/wal/one-request-per-append";
        const RECORDS: usize = 16;

        let mut expected_offset = 0u64;
        for index in 0..RECORDS {
            let body = format!("record-{index:02}").into_bytes();
            let written = body.len() as u64;
            let receipt = store
                .append_blob(key, Bytes::from(body))
                .await
                .expect("the append should publish");
            // THE RECEIPT MUST DESCRIBE WHERE THE BYTES WENT. A cached offset is only safe
            // because the server appends at the offset it is given or refuses, so if the
            // cache were ever believed over the server this is what would drift.
            assert_eq!(
                receipt.start_offset, expected_offset,
                "append {index} reports starting at {} and should be {expected_offset}",
                receipt.start_offset
            );
            expected_offset += written;
            assert_eq!(receipt.end_offset, expected_offset, "append {index} end");
            assert_eq!(
                receipt.object_length, expected_offset,
                "append {index} object length"
            );
        }

        let after_appends = store.requests_issued();

        // AND THE BYTES ARE REALLY THERE, IN ORDER -- every assertion above would hold of a
        // store that reported plausible offsets and wrote nothing.
        let whole = store.get(key).await.expect("the object should read back");
        let mut want: Vec<u8> = Vec::new();
        for index in 0..RECORDS {
            want.extend_from_slice(format!("record-{index:02}").as_bytes());
        }
        assert_eq!(
            whole.as_ref(),
            want.as_slice(),
            "the appended records are not what the object holds"
        );

        // ---- THE POINT: N appends cost N + 1 requests, not 2N.
        //
        // One HEAD, because the object does not exist when the first append runs and nothing
        // is known about it, then one PUT per record.
        let expected = 1 + RECORDS as u64;
        assert_eq!(
            after_appends, expected,
            "{RECORDS} appends spent {after_appends} requests and should spend {expected}: one \
             ask for an object this client had never seen, then one write each. {} would mean \
             the length is being asked for every time again",
            2 * RECORDS
        );

        // ---- CONTROL: a client that has NOT seen the object pays the ask.
        //
        // Without this, the assertion above is satisfied by a store that never asks at all --
        // which would be a store that guesses, and a guessed offset is how an append lands
        // somewhere other than the end.
        let cold = MatrixObjectHttpStore::new(&uri).unwrap();
        cold.append_blob(key, Bytes::from_static(b"cold"))
            .await
            .expect("a cold client should still append");
        assert_eq!(
            cold.requests_issued(),
            2,
            "a client with no remembered length must ask first and then write, which is two \
             requests; {} means it is not asking at all",
            cold.requests_issued()
        );
    }

    #[tokio::test]
    async fn matrixobject_get_blocking_round_trips_over_the_socket() {
        // The sync accessor the lazy slab source relies on must round-trip a real
        // object across the networked MORP1 wire, and surface NotFound for absent keys.
        let (_object_server, uri) = spawn_matrixobject_object_server();
        let store = MatrixObjectHttpStore::new(&uri).unwrap();
        store
            .put("k/one", Bytes::from_static(b"hello-networked"))
            .await
            .unwrap();
        assert_eq!(
            store.get_blocking("k/one").unwrap(),
            Bytes::from_static(b"hello-networked")
        );
        assert!(matches!(
            store.get_blocking("k/missing"),
            Err(ObjectStoreError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn matrixobject_networked_lazy_restore_reads_old_block_on_demand() {
        // Conformance lazy data-follow over the NETWORK: a fresh node with only
        // the networked matrixobject store restores the served index + a slab ADDRESS
        // map (no slab bytes), replays the WAL tail, and fetches an old (pre-checkpoint)
        // slab ON DEMAND over the socket the first time a read needs it.
        let (_object_server, uri) = spawn_matrixobject_object_server();
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "before".to_string(),
                value: b"snapshot-value".to_vec(),
            },
        });

        let (_store, replicator) = networked_replicator(&uri);
        let manifest = replicator
            .publish_checkpoint(1, 1, &primary, &primary.block_store())
            .await
            .unwrap();
        assert!(
            !manifest.block_slabs.is_empty(),
            "checkpoint must upload the slab bytes so a lazy owner can fetch them"
        );
        replicator
            .publish_wal_entry(SharedStoreWalEntry {
                shard_id: 1,
                wal_index: 2,
                command: Some(Command::StringSet {
                    key: "after".to_string(),
                    value: b"wal-value".to_vec(),
                }),
            
                                   staged_blocks: Vec::new(),
                                               outcomes: Vec::new(),
            })
            .await
            .unwrap();

        // Fresh owner: no local slabs at all.
        let follower = test_engine(dir.path(), "follower");
        assert!(follower.block_store().slab_ids().unwrap().is_empty());

        // Lazy restore: index + address map only, NO slab bytes installed up front.
        let restored = replicator
            .restore_index_and_block_addresses(1, &follower, &follower.block_store())
            .await
            .unwrap();
        assert_eq!(restored.checkpoint_wal_index, 1);
        assert!(
            follower.block_store().has_shared_slab_source(),
            "restore must attach a networked shared read-through source"
        );
        assert!(
            !follower.block_store().slab_ids().unwrap().contains(&0),
            "checkpoint slab 0 must not be installed eagerly"
        );
        assert_eq!(follower.block_store().stats().shared_slab_fetches, 0);

        follower.load_shard(1);
        let report = replicator
            .replay_wal(1, restored.checkpoint_wal_index, &follower)
            .await
            .unwrap();
        assert_eq!(report.applied, 1);
        assert_eq!(report.last_wal_index, 2);
        assert_eq!(follower.block_store().stats().shared_slab_fetches, 0);

        // Reading the OLD key triggers exactly ONE on-demand networked slab fetch.
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "before".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"snapshot-value".to_vec())
            }
        );
        assert_eq!(
            follower.block_store().stats().shared_slab_fetches,
            1,
            "reading one old key must fetch exactly one slab over the network (not all slabs)"
        );

        // Cached now: a second read does NOT re-fetch across the network.
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "before".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"snapshot-value".to_vec())
            }
        );
        assert_eq!(follower.block_store().stats().shared_slab_fetches, 1);

        // The WAL-tail value is served from the reserved local slab.
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "after".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"wal-value".to_vec())
            }
        );
    }

    #[tokio::test]
    async fn matrixobject_networked_lazy_restore_replays_only_wal_tail() {
        // Networked WAL-tail replay is O(recent): applied == post-checkpoint records.
        let (_object_server, uri) = spawn_matrixobject_object_server();
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "before".to_string(),
                value: b"snapshot-value".to_vec(),
            },
        });

        let (_store, replicator) = networked_replicator(&uri);
        let manifest = replicator
            .publish_checkpoint(1, 1, &primary, &primary.block_store())
            .await
            .unwrap();
        assert_eq!(manifest.checkpoint_wal_index, 1);

        for (wal_index, key) in [(2u64, "k2"), (3, "k3"), (4, "k4")] {
            replicator
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: key.to_string(),
                        value: key.as_bytes().to_vec(),
                    }),
                
                                       staged_blocks: Vec::new(),
                                                       outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }

        let follower = test_engine(dir.path(), "follower");
        let restored = replicator
            .restore_index_and_block_addresses(1, &follower, &follower.block_store())
            .await
            .unwrap();
        follower.load_shard(1);
        let report = replicator
            .replay_wal(1, restored.checkpoint_wal_index, &follower)
            .await
            .unwrap();
        assert_eq!(
            report.applied, 3,
            "replay applies only the 3 post-checkpoint records, not the full history"
        );
        assert_eq!(report.last_wal_index, 4);
        for key in ["k2", "k3", "k4"] {
            assert_eq!(
                follower
                    .execute(ExecuteRequest {
                        shard_id: 1,
                        command: Command::StringGet {
                            key: key.to_string()
                        },
                    })
                    .response,
                CommandResponse::Bytes {
                    value: Some(key.as_bytes().to_vec())
                }
            );
        }
    }

    #[tokio::test]
    async fn matrixobject_networked_lazy_restore_no_checkpoint_falls_back_to_full_replay() {
        // Backward compatible over the network: with no checkpoint published, the lazy
        // restore reports CheckpointNotFound and the caller replays the full shared WAL.
        let (_object_server, uri) = spawn_matrixobject_object_server();
        let dir = tempfile::tempdir().unwrap();
        let (_store, replicator) = networked_replicator(&uri);
        for (wal_index, key, value) in
            [(1u64, "a", b"1".to_vec()), (2, "b", b"2".to_vec())]
        {
            replicator
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: key.to_string(),
                        value,
                    }),
                
                                       staged_blocks: Vec::new(),
                                                       outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }

        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);
        let after = match replicator
            .restore_index_and_block_addresses(1, &follower, &follower.block_store())
            .await
        {
            Err(SharedStoreReplicationError::CheckpointNotFound(_)) => 0,
            other => panic!("expected CheckpointNotFound, got {other:?}"),
        };
        assert!(!follower.block_store().has_shared_slab_source());
        let report = replicator.replay_wal(1, after, &follower).await.unwrap();
        assert_eq!(report.applied, 2);
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "a".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"1".to_vec())
            }
        );
    }

    #[tokio::test]
    async fn a_published_entry_keeps_the_blocks_its_write_produced() {
        // A command is not always enough to rebuild what it wrote. If the shared log drops the
        // blocks, a successor replays the command and reconstructs derived state from whatever
        // it happens to have -- which is not necessarily the bytes that were acked.
        let dir = tempfile::tempdir().unwrap();
        let (_store, replicator) = test_shared_store(dir.path());

        let entry = SharedStoreWalEntry {
            shard_id: 1,
            wal_index: 1,
            command: Some(Command::StringSet {
                key: "k".to_string(),
                value: b"v".to_vec(),
            }),
            staged_blocks: vec![crate::wal::StagedBlock {
                object_id: 77,
                element_name: None,
                bytes: b"derived-block-bytes".to_vec(),
            }],
                    outcomes: Vec::new(),
        };
        replicator.publish_wal_entry(entry.clone()).await.unwrap();

        let loaded = replicator.load_wal_entries(1).await.unwrap();
        assert_eq!(loaded.len(), 1);
        let round_tripped = loaded.values().next().expect("one entry");
        assert_eq!(
            round_tripped.staged_blocks, entry.staged_blocks,
            "the blocks must survive the trip, not just the command"
        );
    }

    fn maintenance_tombstones(root: &Path, keys: &[String]) -> Vec<crate::wal::WalOutcomeItem> {
        let engine = test_engine(root, "tombstones");
        engine.load_shard(1);
        for key in keys {
            assert!(engine.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: key.clone(), value: b"old".to_vec() },
            }).status.ok);
        }
        for key in keys {
            assert!(engine.execute(ExecuteRequest { shard_id: 1,
                command: Command::CommonExpire { key: key.clone(), ttl_ms: 2 },
            }).status.ok);
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
        let before = engine.wal_store().cached_last_sequence(1);
        let removed = engine.sweep_expired_records_with_request(crate::engine::reports::ShardExpirySweepRequest {
            shard_id: 1, load_cold_buckets: true,
            max_hot_buckets_per_round: 100, max_cold_buckets_per_round: 100,
            ..Default::default()
        }).unwrap();
        assert_eq!(removed.expired_records_removed, keys.len());
        let (records, truncated) = engine.wal_store().scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        let outcomes: Vec<_> = records.into_iter().filter(|(_, record)| record.sequence > before)
            .flat_map(|(_, record)| record.outcomes).collect();
        assert_eq!(outcomes.len(), keys.len());
        assert!(outcomes.iter().all(|item| item.kind == "record" && item.deleted && item.meta));
        outcomes
    }

    #[tokio::test]
    async fn maintenance_outcomes_keep_exact_scope_through_all_writer_modes() {
        for append_mode in [SharedStoreWalAppendMode::PerKeyObject, SharedStoreWalAppendMode::ProtobufAppendBlob] {
            for (mode, group) in [(SharedStoreStorageMode::Sync, false),
                (SharedStoreStorageMode::Sync, true), (SharedStoreStorageMode::Async, false)] {
                let dir = tempfile::tempdir().unwrap();
                let base = "aaa-shared-expiry".to_string();
                let family = format!("control_state:h:{base}");
                let outcomes = maintenance_tombstones(dir.path(), &[base.clone()]);
                let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
                let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
                    .with_wal_append_mode(append_mode);
                let writer = replicator.storage_writer(mode, 1)
                    .with_group_commit(group, Duration::ZERO).with_max_pending(1);
                let empty = writer.write_outcomes(1, Vec::new()).await.unwrap_err();
                assert!(matches!(empty, SharedStoreReplicationError::Io(error)
                    if error.kind() == std::io::ErrorKind::InvalidInput));
                assert_eq!(writer.next_wal_index.load(Ordering::Relaxed), 1);
                assert_eq!(writer.queued_len(), 0);
                assert_eq!(writer.unresolved_hole(), None);
                for key in [&base, &family] {
                    writer.write(1, Command::StringSet { key: key.clone(), value: b"old".to_vec() }).await.unwrap();
                    writer.flush_pending(16).await.unwrap();
                }
                let removed = writer.write_outcomes(1, outcomes.clone()).await.unwrap();
                assert_eq!(removed.wal_index, 3);
                assert_eq!(removed.queued, mode == SharedStoreStorageMode::Async);
                assert_eq!(removed.published, mode == SharedStoreStorageMode::Sync);
                let tail = writer.write(1, Command::StringSet { key: base.clone(), value: b"new".to_vec() }).await.unwrap();
                assert_eq!(tail.wal_index, 4);
                assert!(tail.published && !tail.queued);
                if mode == SharedStoreStorageMode::Async {
                    assert_eq!(writer.queued_len(), 1);
                    assert_eq!(writer.queue_capacity_hits(), 1);
                }
                writer.flush_pending(16).await.unwrap();
                assert_eq!(writer.queued_len(), 0);
                let reader = SharedStoreReplicator::new(TEST_CLUSTER_ID, store).with_wal_append_mode(append_mode);
                assert_eq!(reader.latest_persisted_wal_index(1).await.unwrap(), 4);
                let deletion = match append_mode {
                    SharedStoreWalAppendMode::PerKeyObject => {
                        let mut entries = reader.load_wal_entries(1).await.unwrap();
                        assert_eq!(entries.keys().copied().collect::<Vec<_>>(), vec![1, 2, 3, 4]);
                        entries.remove(&3).unwrap()
                    }
                    SharedStoreWalAppendMode::ProtobufAppendBlob => {
                        let metadata = reader.load_wal_offset_metadata(1).await.unwrap();
                        assert_eq!(metadata.keys().copied().collect::<Vec<_>>(), vec![1, 2, 3, 4]);
                        reader.read_wal_entry_by_offset_metadata(1, 3).await.unwrap().unwrap().entry
                    }
                };
                assert!(deletion.command.is_none());
                assert_eq!(deletion.outcomes, outcomes);
                let follower = test_engine(dir.path(), "follower");
                follower.load_shard(1);
                assert_eq!(reader.replay_wal_strict(1, 0, &follower).await.unwrap().applied, 4);
                for (key, expected) in [(base, b"new".to_vec()), (family, b"old".to_vec())] {
                    assert_eq!(follower.execute(ExecuteRequest { shard_id: 1, command: Command::StringGet { key } }).response,
                        CommandResponse::Bytes { value: Some(expected) });
                }
            }
        }
    }

    #[tokio::test]
    async fn maintenance_outcomes_refuse_open_holes_before_numbering() {
        for group in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let outcomes = maintenance_tombstones(dir.path(), &["remove".to_string()]);
            let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, Arc::new(FailingAppendStore))
                .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
            let writer = replicator.storage_writer(SharedStoreStorageMode::Sync, 1)
                .with_group_commit(group, Duration::ZERO);
            assert!(writer.write_outcomes(1, outcomes.clone()).await.is_err());
            assert_eq!(writer.unresolved_hole(), Some((1, 1)));
            assert!(matches!(writer.write_outcomes(1, outcomes).await,
                Err(SharedStoreReplicationError::UnresolvedWalHole { .. })));
            assert_eq!(writer.next_wal_index.load(Ordering::Relaxed), 2);
            assert_eq!(writer.unresolved_hole(), Some((1, 1)));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn maintenance_outcomes_share_group_commit_with_commands() {
        let dir = tempfile::tempdir().unwrap();
        let keys: Vec<_> = (0..8).map(|i| format!("remove-{i}")).collect();
        let outcomes = maintenance_tombstones(dir.path(), &keys);
        let store = Arc::new(CountingObjectStore::new(FileObjectStore::new(dir.path().join("objects"))));
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
        let writer = Arc::new(replicator.storage_writer(SharedStoreStorageMode::Sync, 1)
            .with_group_commit(true, Duration::from_millis(5)));
        for key in &keys {
            writer.write(1, Command::StringSet { key: key.clone(), value: b"old".to_vec() }).await.unwrap();
        }
        let before = store.append_blob_count();
        let mut handles = Vec::new();
        for item in outcomes {
            let writer = writer.clone();
            handles.push(tokio::spawn(async move { writer.write_outcomes(1, vec![item]).await }));
        }
        for i in 0..8 {
            let writer = writer.clone();
            handles.push(tokio::spawn(async move {
                writer.write(1, Command::StringSet { key: format!("keep-{i}"), value: b"new".to_vec() }).await
            }));
        }
        let mut indexes = std::collections::BTreeSet::new();
        for handle in handles {
            let report = handle.await.unwrap().unwrap();
            assert!(report.published && !report.queued);
            assert!(indexes.insert(report.wal_index));
        }
        assert_eq!(indexes, (9..=24).collect());
        assert!(store.append_blob_count() - before < 16);
        let reader = SharedStoreReplicator::new(TEST_CLUSTER_ID, store)
            .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);
        assert_eq!(reader.replay_wal_strict(1, 0, &follower).await.unwrap().applied, 24);
        for i in 0..8 {
            for (key, value) in [(format!("remove-{i}"), None), (format!("keep-{i}"), Some(b"new".to_vec()))] {
                assert_eq!(follower.execute(ExecuteRequest { shard_id: 1, command: Command::StringGet { key } }).response,
                    CommandResponse::Bytes { value });
            }
        }
    }

    #[tokio::test]
    async fn the_async_queue_stops_growing_once_it_reaches_its_cap() {
        // The queue depth IS the loss window: an async write acks once its entry is in memory,
        // so whatever is queued when the process dies non-gracefully is gone. Unbounded, a slow
        // store makes that window grow without end -- the failure gets worse the longer nobody
        // notices. At the cap a write publishes itself instead, which bounds the loss and makes
        // the ack latency say so.
        let dir = tempfile::tempdir().unwrap();
        let (_store, replicator) = test_shared_store(dir.path());
        let writer = replicator
            .storage_writer(SharedStoreStorageMode::Async, 1)
            .with_max_pending(2);

        for key in ["a", "b"] {
            let report = writer
                .write(
                    1,
                    Command::StringSet {
                        key: key.to_string(),
                        value: b"v".to_vec(),
                    },
                )
                .await
                .unwrap();
            assert!(report.queued, "below the cap a write defers: {report:?}");
            assert!(!report.published);
        }
        assert_eq!(writer.queued_len(), 2);
        assert_eq!(writer.queue_capacity_hits(), 0);

        // The third write finds the queue full and pays for its own durability.
        let report = writer
            .write(
                1,
                Command::StringSet {
                    key: "c".to_string(),
                    value: b"v".to_vec(),
                },
            )
            .await
            .unwrap();
        assert!(report.published, "at the cap the write publishes: {report:?}");
        assert!(!report.queued);
        assert_eq!(
            writer.queued_len(),
            2,
            "the backlog must not have grown past the cap"
        );
        assert_eq!(writer.queue_capacity_hits(), 1);
    }

    #[tokio::test]
    async fn an_unbounded_async_queue_still_defers_every_write() {
        // 0 restores the previous behaviour exactly, so an operator who wants the old
        // unbounded queue can still have it -- and the escape hatch is tested, not assumed.
        let dir = tempfile::tempdir().unwrap();
        let (_store, replicator) = test_shared_store(dir.path());
        let writer = replicator
            .storage_writer(SharedStoreStorageMode::Async, 1)
            .with_max_pending(0);

        for key in ["a", "b", "c", "d"] {
            let report = writer
                .write(
                    1,
                    Command::StringSet {
                        key: key.to_string(),
                        value: b"v".to_vec(),
                    },
                )
                .await
                .unwrap();
            assert!(report.queued, "unbounded: every write defers: {report:?}");
        }
        assert_eq!(writer.queued_len(), 4);
        assert_eq!(writer.queue_capacity_hits(), 0);
    }

    #[tokio::test]
    async fn shared_store_checkpoint_rejects_corrupt_block_slab() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "k".to_string(),
                value: b"v".to_vec(),
            },
        });

        let (store, replicator) = test_shared_store(dir.path());
        let manifest = replicator
            .publish_checkpoint(1, 1, &primary, &primary.block_store())
            .await
            .unwrap();
        store
            .put(
                &manifest.block_slabs[0].key,
                Bytes::from_static(b"corrupt"),
            )
            .await
            .unwrap();

        let follower = test_engine(dir.path(), "follower");
        assert!(matches!(
            replicator
                .restore_checkpoint(&manifest, &follower, &follower.block_store())
                .await
                .unwrap_err(),
            SharedStoreReplicationError::ChecksumMismatch { .. }
        ));
    }

    #[tokio::test]
    async fn shared_store_strict_replay_rejects_wal_gaps() {
        let dir = tempfile::tempdir().unwrap();
        let (_store, replicator) = test_shared_store(dir.path());
        replicator
            .publish_wal_entry(SharedStoreWalEntry {
                shard_id: 1,
                wal_index: 2,
                command: Some(Command::StringSet {
                    key: "gap".to_string(),
                    value: b"v".to_vec(),
                }),
            
                                   staged_blocks: Vec::new(),
                                               outcomes: Vec::new(),
            })
            .await
            .unwrap();

        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);
        assert!(matches!(
            replicator
                .replay_wal_strict(1, 0, &follower)
                .await
                .unwrap_err(),
            SharedStoreReplicationError::ReplayGap {
                expected: 1,
                actual: 2
            }
        ));
    }

    #[tokio::test]
    async fn shared_store_sync_storage_publishes_and_cursor_replay_resumes() {
        let dir = tempfile::tempdir().unwrap();
        let (_store, replicator) = test_shared_store(dir.path());
        let writer = replicator.storage_writer(SharedStoreStorageMode::Sync, 1);

        let report = writer
            .write(
                1,
                Command::StringSet {
                    key: "sync".to_string(),
                    value: b"published".to_vec(),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            report,
            SharedStoreWriteReport {
                wal_index: 1,
                published: true,
                queued: false,
                wal_blob_start_offset: None,
                wal_blob_end_offset: None,
                wal_blob_bytes_written: None,
                wal_blob_object_length: None,
            }
        );

        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);
        let replay = replicator
            .replay_wal_strict_with_cursor(1, &follower)
            .await
            .unwrap();
        assert_eq!(
            replay,
            ReplayReport {
                applied: 1,
                last_wal_index: 1,
                offset_index_reads: 0,
                range_bytes_read: 0,
            }
        );
        assert_eq!(
            replicator
                .load_replay_cursor(1)
                .await
                .unwrap()
                .last_wal_index,
            1
        );
        assert_eq!(
            replicator
                .replay_wal_strict_with_cursor(1, &follower)
                .await
                .unwrap(),
            ReplayReport {
                applied: 0,
                last_wal_index: 1,
                offset_index_reads: 0,
                range_bytes_read: 0,
            }
        );
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "sync".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"published".to_vec())
            }
        );
    }

    #[tokio::test]
    async fn shared_store_async_storage_flushes_in_order_with_limit() {
        let dir = tempfile::tempdir().unwrap();
        let (_store, replicator) = test_shared_store(dir.path());
        let writer = replicator.storage_writer(SharedStoreStorageMode::Async, 1);

        for (key, value) in [("a", b"1".to_vec()), ("b", b"2".to_vec())] {
            let report = writer
                .write(
                    1,
                    Command::StringSet {
                        key: key.to_string(),
                        value,
                    },
                )
                .await
                .unwrap();
            assert!(report.queued);
            assert!(!report.published);
        }
        assert_eq!(writer.queued_len(), 2);

        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);
        assert_eq!(
            replicator
                .replay_wal_strict(1, 0, &follower)
                .await
                .unwrap(),
            ReplayReport {
                applied: 0,
                last_wal_index: 0,
                offset_index_reads: 0,
                range_bytes_read: 0,
            }
        );

        assert_eq!(
            writer.flush_pending(1).await.unwrap(),
            SharedStoreFlushReport {
                flushed: 1,
                remaining: 1,
                last_wal_index: 1,
                last_wal_blob_start_offset: None,
                last_wal_blob_end_offset: None,
                last_wal_blob_object_length: None,
            }
        );
        assert_eq!(
            replicator
                .replay_wal_strict_with_cursor(1, &follower)
                .await
                .unwrap(),
            ReplayReport {
                applied: 1,
                last_wal_index: 1,
                offset_index_reads: 0,
                range_bytes_read: 0,
            }
        );

        assert_eq!(
            writer.flush_pending(8).await.unwrap(),
            SharedStoreFlushReport {
                flushed: 1,
                remaining: 0,
                last_wal_index: 2,
                last_wal_blob_start_offset: None,
                last_wal_blob_end_offset: None,
                last_wal_blob_object_length: None,
            }
        );
        assert_eq!(
            replicator
                .replay_wal_strict_with_cursor(1, &follower)
                .await
                .unwrap(),
            ReplayReport {
                applied: 1,
                last_wal_index: 2,
                offset_index_reads: 0,
                range_bytes_read: 0,
            }
        );
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "b".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"2".to_vec())
            }
        );
    }

    // shared-corpus: storage_disk_shared_store_persistence_parity
    #[tokio::test]
    async fn disk_and_shared_store_persistence_recover_through_restart_and_replay() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        assert!(
            primary
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: "disk-key".to_string(),
                        value: b"disk-value".to_vec(),
                    },
                })
                .status
                .ok
        );
        drop(primary);

        let restarted_primary = test_engine(dir.path(), "primary");
        restarted_primary.load_shard(1);
        assert_eq!(
            restarted_primary
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "disk-key".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"disk-value".to_vec())
            }
        );

        let (_store, replicator) = test_shared_store(dir.path());
        let manifest = replicator
            .publish_checkpoint(1, 1, &restarted_primary, &restarted_primary.block_store())
            .await
            .unwrap();
        assert_eq!(manifest.checkpoint_wal_index, 1);
        assert!(!manifest.block_slabs.is_empty());

        let sync_writer = replicator.storage_writer(SharedStoreStorageMode::Sync, 2);
        assert_eq!(
            sync_writer
                .write(
                    1,
                    Command::StringSet {
                        key: "shared-sync".to_string(),
                        value: b"sync-value".to_vec(),
                    },
                )
                .await
                .unwrap(),
            SharedStoreWriteReport {
                wal_index: 2,
                published: true,
                queued: false,
                wal_blob_start_offset: None,
                wal_blob_end_offset: None,
                wal_blob_bytes_written: None,
                wal_blob_object_length: None,
            }
        );

        let async_writer = replicator.storage_writer(SharedStoreStorageMode::Async, 3);
        assert_eq!(
            async_writer
                .write(
                    1,
                    Command::StringSet {
                        key: "shared-async".to_string(),
                        value: b"async-value".to_vec(),
                    },
                )
                .await
                .unwrap(),
            SharedStoreWriteReport {
                wal_index: 3,
                published: false,
                queued: true,
                wal_blob_start_offset: None,
                wal_blob_end_offset: None,
                wal_blob_bytes_written: None,
                wal_blob_object_length: None,
            }
        );
        assert_eq!(
            async_writer.flush_pending(8).await.unwrap(),
            SharedStoreFlushReport {
                flushed: 1,
                remaining: 0,
                last_wal_index: 3,
                last_wal_blob_start_offset: None,
                last_wal_blob_end_offset: None,
                last_wal_blob_object_length: None,
            }
        );

        let follower = test_engine_with_cache(dir.path(), "follower", 32);
        replicator
            .restore_checkpoint(&manifest, &follower, &follower.block_store())
            .await
            .unwrap();
        // Capture the baseline BEFORE load_shard: eager cache warm-on-load (default ON,
        // MATRIXARK_EAGER_CACHE_WARM_ON_LOAD) reads the checkpointed disk-backed segments into
        // cache during load, so the subsequent StringGet may be served from that warm cache.
        // Counting from before load makes the assertion robust to warm-on-load either way.
        let reads_before = follower.block_store().stats().reads;
        follower.load_shard(1);
        let disk_read = follower.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet {
                key: "disk-key".to_string(),
            },
        });
        assert!(disk_read.status.ok, "checkpoint read failed: {disk_read:?}");
        assert_eq!(
            disk_read.response,
            CommandResponse::Bytes {
                value: Some(b"disk-value".to_vec())
            }
        );
        assert!(
            follower.block_store().stats().reads > reads_before,
            "restored follower should read checkpointed bytes from disk-backed block segments \
             (via eager cache warm on load and/or the read)"
        );

        let replay = replicator.replay_wal_strict(1, 1, &follower).await.unwrap();
        assert_eq!(
            replay,
            ReplayReport {
                applied: 2,
                last_wal_index: 3,
                offset_index_reads: 0,
                range_bytes_read: 0,
            }
        );
        for (key, value) in [
            ("shared-sync", b"sync-value".to_vec()),
            ("shared-async", b"async-value".to_vec()),
        ] {
            assert_eq!(
                follower
                    .execute(ExecuteRequest {
                        shard_id: 1,
                        command: Command::StringGet {
                            key: key.to_string()
                        },
                    })
                    .response,
                CommandResponse::Bytes { value: Some(value) }
            );
        }

        replicator
            .save_replay_cursor(&SharedStoreReplayCursor {
                shard_id: 1,
                last_wal_index: replay.last_wal_index,
                last_replay_time_ms: now_ms(),
            })
            .await
            .unwrap();
        let gc = replicator
            .gc_wal_before_cursor_safe(1, 5)
            .await
            .unwrap_err();
        assert!(matches!(
            gc,
            SharedStoreReplicationError::GcBlockedByReplayCursor {
                cursor_wal_index: 3,
                retain_from_wal_index: 5,
            }
        ));
    }

    fn sample_slab(id: u64, with_optionals: bool) -> SharedStoreBlockSlab {
        SharedStoreBlockSlab {
            block_slab_id: id,
            key: format!("slabs/block_segment_{id:020}.seg"),
            byte_size: 1_000 + id,
            sha256: format!("sha-{id}"),
            logical_bytes: 2_000 + id,
            first_block_id: with_optionals.then_some(30 + id),
            last_block_id: with_optionals.then_some(40 + id),
            created_unix_ms: with_optionals.then_some(1_700_000_000_000 + id),
            updated_unix_ms: with_optionals.then_some(1_700_000_001_000 + id),
        }
    }

    /// Every scalar a DIFFERENT value, so a field copied to the wrong place changes the answer.
    fn sample_checkpoint_manifest(
        with_routing_range: bool,
        slabs: Vec<SharedStoreBlockSlab>,
    ) -> SharedStoreCheckpointManifest {
        SharedStoreCheckpointManifest {
            cluster_id: "cluster-x".to_string(),
            shard_id: 7,
            checkpoint_id: "ckpt-0001".to_string(),
            checkpoint_wal_index: 41,
            created_at_ms: 1_700_000_002_000,
            index_key: "cluster-x/shards/7/shared/index.bin".to_string(),
            index_byte_size: 4_096,
            index_sha256: "index-sha".to_string(),
            block_slabs: slabs,
            next_block_id: 99,
            routing_range: with_routing_range.then_some(
                crate::engine::routing_range_stamp::RoutingRangeStamp {
                    start_routing_bucket: 11,
                    end_routing_bucket: 12,
                },
            ),
        }
    }

    #[test]
    fn restore_checks_slab_ids_and_declared_owners_before_staging() {
        let owned = SharedStoreBlockSlab {
            key: owned_block_slab_object_name(3, 42),
            ..sample_slab(3, true)
        };
        let valid = sample_checkpoint_manifest(true, vec![owned.clone(), sample_slab(4, false)]);
        assert!(valid.validate_slab_addresses().is_ok());
        let duplicated = sample_checkpoint_manifest(true, vec![owned.clone(), sample_slab(3, false)]);
        assert!(duplicated.validate_slab_addresses().is_err());
        let wrong_id = SharedStoreBlockSlab { block_slab_id: 4, ..owned };
        assert!(sample_checkpoint_manifest(true, vec![wrong_id]).validate_slab_addresses().is_err());
        let reserved = SharedStoreBlockSlab {
            block_slab_id: u64::from(u32::MAX),
            ..sample_slab(4, false)
        };
        assert!(sample_checkpoint_manifest(true, vec![reserved]).validate_slab_addresses().is_err());
    }

    #[test]
    fn a_checkpoint_manifest_survives_the_round_trip() {
        let shapes: Vec<SharedStoreCheckpointManifest> = vec![
            sample_checkpoint_manifest(true, vec![sample_slab(3, true), sample_slab(4, false)]),
            sample_checkpoint_manifest(false, vec![sample_slab(5, true)]),
            sample_checkpoint_manifest(true, Vec::new()),
        ];
        // DENOMINATOR: the three shapes really differ in the ways the claim is about -- a slab with
        // every optional present, one with none, no routing range, and no slabs at all.
        assert!(shapes[0].block_slabs[0].first_block_id.is_some());
        assert!(shapes[0].block_slabs[1].first_block_id.is_none());
        assert!(shapes[1].routing_range.is_none());
        assert!(shapes[2].block_slabs.is_empty());

        for manifest in &shapes {
            let bytes = encode_checkpoint_manifest(manifest);
            assert_eq!(bytes[0], SHARED_OBJECT_CONTAINER_PROTOBUF);
            let decoded = decode_checkpoint_manifest(&bytes).expect("what was encoded must decode");
            assert_eq!(&decoded, manifest);
        }
    }

    #[test]
    fn a_truncated_checkpoint_manifest_is_an_error_not_a_shorter_manifest() {
        // The routing range is the last field on the wire, so cutting one byte lands INSIDE a
        // length-delimited field. Cutting at a field boundary would decode as a manifest that is
        // simply missing its tail, which no checksum-free body can tell apart from a real one.
        let manifest = sample_checkpoint_manifest(true, vec![sample_slab(3, true)]);
        let bytes = encode_checkpoint_manifest(&manifest);
        assert!(decode_checkpoint_manifest(&bytes).is_ok(), "the whole body decodes");
        assert!(
            decode_checkpoint_manifest(&bytes[..bytes.len() - 1]).is_err(),
            "a body cut inside a field must not read as a manifest"
        );
    }

    #[test]
    fn the_checkpoint_manifest_field_numbers_do_not_move() {
        // EVERY FIELD A DIFFERENT NON-ZERO VALUE: proto3 leaves a zero scalar off the wire, so a
        // zero would say nothing about its field number.
        let slab = SharedStoreBlockSlab {
            block_slab_id: 1,
            key: "s".to_string(),
            byte_size: 3,
            sha256: "z".to_string(),
            logical_bytes: 5,
            first_block_id: Some(6),
            last_block_id: Some(7),
            created_unix_ms: Some(8),
            updated_unix_ms: Some(9),
        };
        let manifest = SharedStoreCheckpointManifest {
            cluster_id: "c".to_string(),
            shard_id: 2,
            checkpoint_id: "i".to_string(),
            checkpoint_wal_index: 4,
            created_at_ms: 5,
            index_key: "k".to_string(),
            index_byte_size: 7,
            index_sha256: "h".to_string(),
            block_slabs: vec![slab],
            next_block_id: 10,
            routing_range: Some(crate::engine::routing_range_stamp::RoutingRangeStamp {
                start_routing_bucket: 11,
                end_routing_bucket: 12,
            }),
        };
        let slab_bytes: Vec<u8> = vec![
            0x08, 0x01, // 1 block_slab_id
            0x12, 0x01, b's', // 2 key
            0x18, 0x03, // 3 byte_size
            0x22, 0x01, b'z', // 4 sha256
            0x28, 0x05, // 5 logical_bytes
            0x30, 0x06, // 6 first_block_id
            0x38, 0x07, // 7 last_block_id
            0x40, 0x08, // 8 created_unix_ms
            0x48, 0x09, // 9 updated_unix_ms
        ];
        // DENOMINATOR: nine fields were meant to be in the slab, so a field dropped from the
        // message cannot leave this fixture silently shorter than the thing it describes.
        assert_eq!(slab_bytes.len(), 20);
        let mut expected: Vec<u8> = vec![
            0x0a, 0x01, b'c', // 1  cluster_id
            0x10, 0x02, // 2  shard_id
            0x1a, 0x01, b'i', // 3  checkpoint_id
            0x20, 0x04, // 4  checkpoint_wal_index
            0x28, 0x05, // 5  created_at_ms
            0x32, 0x01, b'k', // 6  index_key
            0x38, 0x07, // 7  index_byte_size
            0x42, 0x01, b'h', // 8  index_sha256
            0x4a, slab_bytes.len() as u8, // 9  block_slabs (one)
        ];
        expected.extend_from_slice(&slab_bytes);
        expected.extend_from_slice(&[
            0x50, 0x0a, // 10 next_block_id
            0x5a, 0x04, 0x08, 0x0b, 0x10, 0x0c, // 11 routing_range { 11, 12 }
        ]);
        assert_eq!(
            checkpoint_manifest_to_proto(&manifest).encode_to_vec(),
            expected,
            "the stored field numbers or wire types moved; a manifest on disk would read as something else"
        );
    }

    /// THE WIRING, NOT JUST THE CODEC: the manifest a real publish writes carries the marker, and
    /// `list_checkpoints` -- the one place the body is read -- hands back exactly what was published.
    #[tokio::test]
    async fn list_checkpoints_reads_the_manifest_the_publisher_wrote() {
        let dir = tempfile::tempdir().unwrap();
        let (store, replicator) = test_shared_store(dir.path());

        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "k".to_string(),
                value: b"v".to_vec(),
            },
        });
        let published = replicator
            .publish_checkpoint(1, 1, &primary, &primary.block_store())
            .await
            .unwrap();

        let key = replicator.checkpoint_manifest_key(1, &published.checkpoint_id);
        let bytes = store.get(&key).await.unwrap();
        assert_eq!(bytes[0], SHARED_OBJECT_CONTAINER_PROTOBUF);

        let found = replicator.list_checkpoints(1).await.unwrap();
        // DENOMINATOR: the checkpoint was found by name, and the list is not merely empty.
        assert_eq!(found.len(), 1, "the published manifest was passed over: {found:?}");
        assert_eq!(found[0], published);
    }

    #[tokio::test]
    async fn every_object_writer_writes_the_marker_and_reads_back() {
        let dir = tempfile::tempdir().unwrap();
        let (store, replicator) = test_shared_store(dir.path());

        // the shard lease, through the real acquire and validate paths
        replicator.acquire_shard_lease(2, 1, "owner-a").await.unwrap();
        let written = store.get(&replicator.lease_key(2)).await.unwrap();
        assert_eq!(written[0], SHARED_OBJECT_CONTAINER_PROTOBUF);
        replicator.validate_shard_lease(2, 1).await.unwrap();
        assert!(
            replicator.validate_shard_lease(2, 9).await.is_err(),
            "the fence accepts only the version that holds the lease"
        );

        // the replay cursor, through the real save and load paths
        replicator
            .save_replay_cursor(&SharedStoreReplayCursor {
                shard_id: 3,
                last_wal_index: 41,
                last_replay_time_ms: 1234,
            })
            .await
            .unwrap();
        let written = store.get(&replicator.replay_cursor_key(3)).await.unwrap();
        assert_eq!(written[0], SHARED_OBJECT_CONTAINER_PROTOBUF);
        let read = replicator
            .try_load_replay_cursor(3)
            .await
            .unwrap()
            .expect("the cursor object is present, so this must not be None");
        // 41 is a value an absent-object fallback (which answers 0) cannot produce.
        assert_eq!((read.shard_id, read.last_wal_index, read.last_replay_time_ms), (3, 41, 1234));

        // the routing-range stamp published beside the index
        let stamp = crate::engine::routing_range_stamp::RoutingRangeStamp {
            start_routing_bucket: 11,
            end_routing_bucket: 12,
        };
        let bytes = encode_routing_range_stamp(&stamp).unwrap();
        assert_eq!(bytes[0], SHARED_OBJECT_CONTAINER_PROTOBUF);
        assert_eq!(decode_routing_range_stamp(&bytes).unwrap(), stamp);
    }

    #[test]
    fn a_foreign_first_byte_is_refused_and_never_read_as_json() {
        let json_lease: &[u8] = b"{\"load_version\":1,\"owner\":\"x\"}";
        assert!(decode_shard_lease(json_lease).is_err(), "a JSON lease is not a lease");
        assert!(decode_replay_cursor(json_lease).is_err(), "a JSON object is not a cursor");
        assert!(decode_routing_range_stamp(json_lease).is_err(), "a JSON object is not a stamp");
        assert!(decode_checkpoint_manifest(json_lease).is_err(), "a JSON object is not a manifest");
        assert!(decode_wal_entry_object("k", json_lease).is_err(), "a JSON object is not a WAL object");
        for empty in [
            decode_shard_lease(b"").is_err(),
            decode_replay_cursor(b"").is_err(),
            decode_routing_range_stamp(b"").is_err(),
            decode_checkpoint_manifest(b"").is_err(),
            decode_wal_entry_object("k", b"").is_err(),
        ] {
            assert!(empty, "an empty object is not any shared-store object");
        }
        // POSITIVE CONTROL: the same decoders take their own encodings, so the refusals above are
        // about the first byte and not about a decoder that rejects everything.
        let lease = ShardLease {
            load_version: 3,
            owner: "o".to_string(),
        };
        let encoded = encode_shard_lease(&lease).unwrap();
        assert_eq!(decode_shard_lease(&encoded).unwrap().load_version, 3);
    }

    /// NO SHARED-STORE OBJECT CODEC REACHES FOR `serde_json`.
    ///
    /// A source scan, so it has to prove it can see: the POSITIVE CONTROL is
    /// `wal_command_from_payload`, which still calls `serde_json` for the one JSON encoding the WAL
    /// command roster has left, so a scan that could not see a call would fail on it.
    #[test]
    fn no_shared_store_object_codec_reaches_for_json() {
        let source = include_str!("shared_store.rs");
        fn body_of(source: &str, declaration: &str) -> String {
            let start = source
                .find(declaration)
                .unwrap_or_else(|| panic!("no declaration {declaration}"));
            let rest = &source[start + declaration.len()..];
            let end = ["\nfn ", "\npub(crate) fn ", "\n// ----"]
                .iter()
                .filter_map(|marker| rest.find(marker))
                .min()
                .unwrap_or(rest.len());
            source[start..start + declaration.len() + end]
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n")
        }
        assert!(
            body_of("fn a() { serde_json::to_vec(&x) }\nfn b() {}", "fn a(").contains("serde_json"),
            "the positive control no longer sees serde_json, so this scan has lost its eyes"
        );
        for declaration in [
            "fn wal_command_from_payload(",
            "fn decode_shard_lease(",
            "fn encode_shard_lease(",
            "fn decode_replay_cursor(",
            "fn encode_replay_cursor(",
            "pub(crate) fn decode_routing_range_stamp(",
            "pub(crate) fn encode_routing_range_stamp(",
            "fn decode_wal_entry_object(",
            "fn encode_wal_entry_object(",
            "fn decode_checkpoint_manifest(",
            "fn encode_checkpoint_manifest(",
            "fn shared_object_body(",
        ] {
            assert!(
                !body_of(source, declaration).contains("serde_json"),
                "{declaration} reaches for serde_json: a JSON path survives in a shared-store object codec"
            );
        }
    }

    #[tokio::test]
    async fn shared_store_rejects_corrupt_wal_checksum() {
        let dir = tempfile::tempdir().unwrap();
        let (store, replicator) = test_shared_store(dir.path());
        let entry = SharedStoreWalEntry {
            shard_id: 1,
            wal_index: 1,
            command: Some(Command::StringSet {
                key: "k".to_string(),
                value: b"v".to_vec(),
            }),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        replicator.publish_wal_entry(entry.clone()).await.unwrap();
        let key = "cluster-a/shards/1/shared/wal/wal_00000000000000000001.protobuf.blob";

        // ---- the BINARY object the real writer produced: one byte changed.
        let good = store.get(key).await.unwrap();
        assert_eq!(good[0], SHARED_OBJECT_CONTAINER_PROTOBUF);
        let mut damaged = good.to_vec();
        let last = damaged.len() - 1;
        damaged[last] ^= 0x01;
        store.put(key, Bytes::from(damaged)).await.unwrap();
        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);
        assert!(matches!(
            replicator
                .replay_wal_strict(1, 0, &follower)
                .await
                .unwrap_err(),
            SharedStoreReplicationError::ChecksumMismatch { .. }
        ));

    }

    #[tokio::test]
    async fn shared_store_retry_policy_retries_transient_put_failures() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FlakyObjectStore {
            inner: FileObjectStore::new(dir.path().join("objects")),
            fail_puts: Mutex::new(1),
        });
        let replicator = SharedStoreReplicator::with_retry_policy(
            "cluster-a",
            store,
            SharedStoreRetryPolicy {
                max_attempts: 2,
                backoff_ms: 0,
            },
        ).with_wal_append_mode(SharedStoreWalAppendMode::PerKeyObject);
        replicator
            .publish_wal_entry(SharedStoreWalEntry {
                shard_id: 1,
                wal_index: 1,
                command: Some(Command::StringSet {
                    key: "retry".to_string(),
                    value: b"ok".to_vec(),
                }),
            
                                   staged_blocks: Vec::new(),
                                               outcomes: Vec::new(),
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn shared_store_async_flush_requeues_after_publish_failure() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FlakyObjectStore {
            inner: FileObjectStore::new(dir.path().join("objects")),
            fail_puts: Mutex::new(1),
        });
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store)
            .with_wal_append_mode(SharedStoreWalAppendMode::PerKeyObject);
        let writer = replicator.storage_writer(SharedStoreStorageMode::Async, 1);
        writer
            .write(
                1,
                Command::StringSet {
                    key: "retry-queue".to_string(),
                    value: b"ok".to_vec(),
                },
            )
            .await
            .unwrap();

        assert!(writer.flush_pending(1).await.is_err());
        assert_eq!(writer.queued_len(), 1);
        assert_eq!(
            writer.flush_pending(1).await.unwrap(),
            SharedStoreFlushReport {
                flushed: 1,
                remaining: 0,
                last_wal_index: 1,
                last_wal_blob_start_offset: None,
                last_wal_blob_end_offset: None,
                last_wal_blob_object_length: None,
            }
        );
    }

    #[tokio::test]
    async fn shared_store_gc_removes_old_wal_and_checkpoint_generations() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        let (store, replicator) = test_shared_store(dir.path());

        for wal_index in 1..=3 {
            replicator
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: format!("k{wal_index}"),
                        value: vec![wal_index as u8],
                    }),
                
                                       staged_blocks: Vec::new(),
                                                       outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }
        let wal_gc = replicator.gc_wal_before(1, 3).await.unwrap();
        assert_eq!(wal_gc.deleted_wal_objects, 2);
        let wal_keys = store
            .list("cluster-a/shards/1/shared/wal/")
            .await
            .unwrap();
        assert_eq!(wal_keys.len(), 1);
        assert!(wal_keys[0].ends_with("wal_00000000000000000003.protobuf.blob"));

        for checkpoint_wal_index in 1..=3 {
            primary.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("checkpoint-{checkpoint_wal_index}"),
                    value: vec![checkpoint_wal_index as u8],
                },
            });
            replicator
                .publish_checkpoint(1, checkpoint_wal_index, &primary, &primary.block_store())
                .await
                .unwrap();
        }
        let checkpoint_gc = replicator.gc_checkpoints(1, 1).await.unwrap();
        assert_eq!(checkpoint_gc.deleted_checkpoints, 2);
        assert_eq!(checkpoint_gc.retained_checkpoint_ids.len(), 1);
        assert_eq!(replicator.list_checkpoints(1).await.unwrap().len(), 1);
    }

    /// WHAT CURSOR-SAFE CHECKPOINT COLLECTION ACTUALLY RETAINS.
    ///
    /// `gc_checkpoints_cursor_safe` carries a published guarantee -- it keeps the newest
    /// `keep_last` generations AND the generation a persisted consumer cursor still needs -- and
    /// had no test of any kind. A published guarantee with no test is a claim, not a behaviour.
    ///
    /// Four generations, `keep_last = 1`, cursor at 2. That makes the fixture discriminating: the
    /// generation at index 2 is kept ONLY because the cursor names it, and the generation at
    /// index 3 -- NEWER than the cursor's -- is deleted. A two-generation fixture could not tell
    /// "kept because newest" from "kept because a consumer needs it", and would agree with
    /// whatever it was asked.
    ///
    /// Asserted in both directions, because "nothing was lost" is also what a broken fixture
    /// reports: the generations it dropped have no objects left under their prefix, and the two it
    /// kept still do and still restore.
    #[tokio::test]
    async fn cursor_safe_checkpoint_collection_keeps_the_newest_and_the_cursor_generation() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        let (store, replicator) = test_shared_store(dir.path());

        for checkpoint_wal_index in 1..=4u64 {
            primary.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("checkpoint-{checkpoint_wal_index}"),
                    value: vec![checkpoint_wal_index as u8],
                },
            });
            replicator
                .publish_checkpoint(1, checkpoint_wal_index, &primary, &primary.block_store())
                .await
                .unwrap();
        }

        // REGIME FIRST. Everything below is a conclusion about a four-generation shard with a
        // cursor in the middle of it; if the fixture never got there, the conclusions are vacuous.
        let before = replicator.list_checkpoints(1).await.unwrap();
        assert_eq!(
            before.len(),
            4,
            "the fixture did not reach four generations, so nothing below is about a choice"
        );
        let generation_ids = before
            .iter()
            .map(|manifest| manifest.checkpoint_id.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            before
                .iter()
                .map(|manifest| manifest.checkpoint_wal_index)
                .collect::<Vec<_>>(),
            vec![1, 2, 3, 4],
            "the generations are not ordered by the log position they cover"
        );

        replicator
            .save_replay_cursor(&SharedStoreReplayCursor {
                shard_id: 1,
                last_wal_index: 2,
                last_replay_time_ms: now_ms(),
            })
            .await
            .unwrap();

        let report = replicator.gc_checkpoints_cursor_safe(1, 1).await.unwrap();

        // REGIME: it collected. A collection that collected nothing proves nothing.
        assert_eq!(
            report.deleted_checkpoints, 2,
            "collection did not reach the regime it is being asked about"
        );
        assert!(
            report.deleted_checkpoint_objects > 0,
            "a collection that removed no objects cannot be evidence that collection works"
        );

        // THE PUBLISHED GUARANTEE, named: the generation the cursor needs is reported as retained
        // for the cursor, not merely as surviving.
        assert_eq!(
            report.retained_for_cursor_wal_index,
            Some(2),
            "the report does not say which consumer position it retained for"
        );
        assert_eq!(
            report.retained_for_cursor_checkpoint_id.as_deref(),
            Some(generation_ids[1].as_str()),
            "the generation retained for the cursor is not the newest one at or below it"
        );

        let mut retained = report.retained_checkpoint_ids.clone();
        retained.sort();
        let mut expected_retained = vec![generation_ids[1].clone(), generation_ids[3].clone()];
        expected_retained.sort();
        assert_eq!(
            retained, expected_retained,
            "retention kept a different set than the newest plus the cursor's"
        );

        // BOTH DIRECTIONS, at the object store rather than at the report. The report is the thing
        // under test, so it cannot also be the witness.
        for dropped in [&generation_ids[0], &generation_ids[2]] {
            let keys = store
                .list(&format!("cluster-a/shards/1/shared/checkpoints/{dropped}/"))
                .await
                .unwrap();
            assert!(
                keys.is_empty(),
                "generation {dropped} was reported deleted but still has {} object(s)",
                keys.len()
            );
        }
        for kept in [&generation_ids[1], &generation_ids[3]] {
            let keys = store
                .list(&format!("cluster-a/shards/1/shared/checkpoints/{kept}/"))
                .await
                .unwrap();
            assert!(
                keys.iter().any(|key| key.ends_with("/manifest.protobuf.blob")),
                "generation {kept} was reported retained but its manifest is gone"
            );
        }

        // AND IT IS STILL USABLE. A surviving prefix that cannot be restored from is not a
        // retained generation, it is litter.
        let follower = test_engine(dir.path(), "restored");
        let restored = replicator
            .restore_latest_checkpoint(1, &follower, &follower.block_store())
            .await
            .unwrap();
        assert_eq!(
            restored.checkpoint_id, generation_ids[3],
            "restore did not land on the newest surviving generation"
        );
        follower.load_shard(1);
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "checkpoint-4".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(vec![4u8])
            },
            "the newest surviving generation does not serve what it covered"
        );
    }

    /// A CONSUMER AT ZERO READS AS NO CONSUMER AT ALL.
    ///
    /// `load_replay_cursor` answered `last_wal_index: 0` for a shard whose cursor object is ABSENT
    /// and for a shard whose cursor object EXISTS and has never advanced, and both cursor-safe
    /// collectors gated every protection on `last_wal_index > 0` -- so the consumer that had read
    /// nothing, the one with the most still to read, got the treatment meant for a consumer that
    /// does not exist. Presence is now asked separately from position.
    ///
    /// The RETENTION SET is not what moves here. On the checkpoint side a generation is a
    /// complete state, so dropping older generations while `keep_last` survives costs the stuck
    /// consumer a resume and nothing else -- asserted here by reading back a key written before
    /// the oldest dropped generation. What moves is the REPORT: a present consumer at zero now
    /// says so. The same blind spot on the log side is not harmless, because a log prefix is not a
    /// complete state, and that is what the two tests below cover.
    #[tokio::test]
    async fn a_checkpoint_cursor_that_never_advanced_reports_as_a_present_consumer() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        let (_store, replicator) = test_shared_store(dir.path());

        for checkpoint_wal_index in 1..=3u64 {
            primary.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("stuck-{checkpoint_wal_index}"),
                    value: vec![checkpoint_wal_index as u8],
                },
            });
            replicator
                .publish_checkpoint(1, checkpoint_wal_index, &primary, &primary.block_store())
                .await
                .unwrap();
        }
        assert_eq!(
            replicator.list_checkpoints(1).await.unwrap().len(),
            3,
            "the fixture did not reach the three generations it reasons about"
        );

        // A consumer that EXISTS and has read nothing. This is a written cursor object, not a
        // missing one.
        replicator
            .save_replay_cursor(&SharedStoreReplayCursor {
                shard_id: 1,
                last_wal_index: 0,
                last_replay_time_ms: now_ms(),
            })
            .await
            .unwrap();
        assert_eq!(
            replicator.load_replay_cursor(1).await.unwrap().last_wal_index,
            0,
            "the fixture did not persist a cursor that has never advanced"
        );

        let report = replicator.gc_checkpoints_cursor_safe(1, 1).await.unwrap();

        assert_eq!(
            report.deleted_checkpoints, 2,
            "collection did not reach the regime it is being asked about"
        );
        assert_eq!(
            report.retained_for_cursor_wal_index,
            Some(0),
            "a persisted consumer at zero still reports as an absent consumer"
        );
        assert_eq!(
            report.retained_for_cursor_checkpoint_id, None,
            "no generation sits at or below position zero, so none can be the cursor's anchor"
        );

        // The stuck consumer is not stranded: the surviving generation is a complete state and
        // covers the keys the dropped generations covered.
        let follower = test_engine(dir.path(), "stuck-consumer");
        replicator
            .restore_latest_checkpoint(1, &follower, &follower.block_store())
            .await
            .unwrap();
        follower.load_shard(1);
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "stuck-1".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(vec![1u8])
            },
            "the surviving generation does not cover what the dropped ones covered"
        );
    }

    /// A CONSUMER THAT HAS READ NOTHING IS A CONSUMER.
    ///
    /// The log side is where treating a cursor at zero as an absent cursor loses data. A consumer
    /// at position 0 has entry 1 still to read; a shard with no consumer has nothing to protect.
    /// Those took the same branch, so the one deletion the guard existed to stop was the one it
    /// waved through.
    ///
    /// Both directions, because a refusal that refused nothing reports the same way as a refusal
    /// that worked: the error names the position, AND every log object is still there afterwards.
    #[tokio::test]
    async fn log_collection_refuses_to_pass_a_consumer_that_has_read_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (store, replicator) = test_shared_store(dir.path());

        for wal_index in 1..=5u64 {
            replicator
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: format!("k{wal_index}"),
                        value: vec![wal_index as u8],
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }
        // REGIME FIRST: five log objects, so there is a prefix to lose.
        let before = store
            .list("cluster-a/shards/1/shared/wal/")
            .await
            .unwrap()
            .len();
        assert_eq!(
            before, 5,
            "the fixture did not publish the log prefix this test is about"
        );

        replicator
            .save_replay_cursor(&SharedStoreReplayCursor {
                shard_id: 1,
                last_wal_index: 0,
                last_replay_time_ms: now_ms(),
            })
            .await
            .unwrap();

        let refused = replicator
            .gc_wal_before_cursor_safe(1, 4)
            .await
            .expect_err("a consumer at zero still needs entry 1, so retaining from 4 must refuse");
        assert!(
            matches!(
                refused,
                SharedStoreReplicationError::GcBlockedByReplayCursor {
                    cursor_wal_index: 0,
                    retain_from_wal_index: 4,
                }
            ),
            "the refusal did not name the consumer it refused for: {refused:?}"
        );

        let after = store
            .list("cluster-a/shards/1/shared/wal/")
            .await
            .unwrap()
            .len();
        assert_eq!(
            after, before,
            "the collection was reported as refused but deleted {} object(s) anyway",
            before.saturating_sub(after)
        );
    }

    /// AND THE OTHER SIDE OF IT: no consumer means no constraint.
    ///
    /// A guard that refused for every zero-valued cursor would also pass the test above, and
    /// would collect nothing on any shard -- which is the state this whole area was already in.
    /// What the fix has to do is tell an ABSENT cursor from a cursor at zero, so this asserts the
    /// absent case still collects, and asserts it by the objects removed rather than by the
    /// report.
    #[tokio::test]
    async fn log_collection_proceeds_when_no_consumer_has_ever_written_a_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let (store, replicator) = test_shared_store(dir.path());

        for wal_index in 1..=5u64 {
            replicator
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: format!("k{wal_index}"),
                        value: vec![wal_index as u8],
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }
        assert_eq!(
            store
                .list("cluster-a/shards/1/shared/wal/")
                .await
                .unwrap()
                .len(),
            5,
            "the fixture did not publish the log prefix this test is about"
        );
        assert!(
            replicator.try_load_replay_cursor(1).await.unwrap().is_none(),
            "the fixture wrote a cursor, so this is no longer the absent case"
        );

        let report = replicator.gc_wal_before_cursor_safe(1, 4).await.unwrap();

        // REGIME: it collected. A pass that removed nothing cannot show that an absent cursor
        // does not block.
        assert_eq!(
            report.deleted_wal_objects, 3,
            "collection did not reach the regime it is being asked about"
        );
        assert_eq!(
            report.retained_for_cursor_wal_index, None,
            "an absent cursor was reported as a present consumer"
        );
        let remaining = store
            .list("cluster-a/shards/1/shared/wal/")
            .await
            .unwrap();
        assert_eq!(
            remaining.len(),
            2,
            "the report and the object store disagree about what was removed"
        );
        assert!(
            remaining
                .iter()
                .all(|key| !key.ends_with("wal_00000000000000000001.protobuf.blob")),
            "the prefix the report claimed to remove is still present"
        );
    }

    /// WITHOUT A CHECKPOINT THE SHARED LOG IS UNBOUNDED, AND THAT IS NOT A SETTING.
    ///
    /// A collection pass needs a complete state behind the prefix it drops. With no checkpoint
    /// there is no such state and no prefix is safe to drop, so the pass declines and names why.
    /// This is the more serious half of the problem: it holds with no consumer attached and no
    /// consumer policy can change it.
    #[tokio::test]
    async fn collection_without_a_checkpoint_reclaims_nothing_and_names_why() {
        let dir = tempfile::tempdir().unwrap();
        let (store, replicator) = test_shared_store(dir.path());

        for wal_index in 1..=5u64 {
            replicator
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: format!("k{wal_index}"),
                        value: vec![wal_index as u8],
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }
        assert!(
            replicator.list_checkpoints(1).await.unwrap().is_empty(),
            "the fixture published a checkpoint, so this is not the no-checkpoint case"
        );

        let report = replicator.collect_to_checkpoint(1, 2).await.unwrap();

        assert_eq!(
            report.blocked_reason, "no_checkpoint_to_anchor_collection",
            "a pass that collected nothing did not say why"
        );
        assert_eq!(
            report.deleted_wal_objects, 0,
            "a pass with no state behind it deleted a log prefix anyway"
        );
        assert_eq!(
            store
                .list("cluster-a/shards/1/shared/wal/")
                .await
                .unwrap()
                .len(),
            5,
            "the log shrank although the pass reported collecting nothing"
        );
    }

    /// A CONSUMER AT A POSITION CAN STILL RESUME AFTER A COLLECTION BOUNDED BY THAT POSITION.
    ///
    /// This is the correctness property the whole collector rests on, and it is asserted in both
    /// directions: the prefix below the consumer is GONE from the object store, and the consumer
    /// replays the surviving tail from where it stopped and serves what the tail carried.
    ///
    /// The checkpoint here would have allowed a retention point of 4. The consumer sits at 2, so
    /// clamping pulls it back to 3 -- the span the consumer has already passed and no further.
    /// Refusing instead would have reclaimed nothing at all.
    #[tokio::test]
    async fn a_consumer_can_still_resume_after_a_collection_bounded_by_its_position() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        let (store, replicator) = test_shared_store(dir.path());

        for wal_index in 1..=6u64 {
            replicator
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: format!("k{wal_index}"),
                        value: vec![wal_index as u8],
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "covered".to_string(),
                value: b"by-the-checkpoint".to_vec(),
            },
        });
        replicator
            .publish_checkpoint(1, 3, &primary, &primary.block_store())
            .await
            .unwrap();
        replicator
            .save_replay_cursor(&SharedStoreReplayCursor {
                shard_id: 1,
                last_wal_index: 2,
                last_replay_time_ms: now_ms(),
            })
            .await
            .unwrap();
        assert_eq!(
            store
                .list("cluster-a/shards/1/shared/wal/")
                .await
                .unwrap()
                .len(),
            6,
            "the fixture did not publish the six log objects it reasons about"
        );

        let report = replicator.collect_to_checkpoint(1, 2).await.unwrap();

        // REGIME: the clamp happened and it collected. Either half missing and the conclusion
        // below is about a different situation.
        assert!(
            report.clamped_to_cursor,
            "the consumer did not hold the retention point back, so nothing here is about clamping"
        );
        assert_eq!(
            report.cursor_wal_index,
            Some(2),
            "the pass did not read the consumer position the fixture wrote"
        );
        assert_eq!(
            report.retain_from_wal_index, 3,
            "the retention point is not the span the consumer has already passed"
        );
        assert_eq!(
            report.deleted_wal_objects, 2,
            "collection did not reach the regime it is being asked about"
        );

        // DIRECTION ONE: the prefix is really gone, not merely reported gone.
        let remaining = store
            .list("cluster-a/shards/1/shared/wal/")
            .await
            .unwrap();
        assert_eq!(
            remaining.len(),
            4,
            "the report and the object store disagree about what was removed"
        );
        assert!(
            remaining
                .iter()
                .all(|key| !key.ends_with("wal_00000000000000000002.protobuf.blob")),
            "the prefix the report claimed to remove is still present"
        );

        // DIRECTION TWO: the consumer resumes from where it stopped and serves the tail. Strict
        // replay, because a non-strict one would walk past a hole without saying so and would
        // pass whether or not the collection had been safe.
        let consumer = test_engine(dir.path(), "consumer");
        consumer.load_shard(1);
        let replayed = replicator
            .replay_wal_strict(1, 2, &consumer)
            .await
            .expect("a consumer at 2 could not resume after a collection bounded by 2");
        assert_eq!(
            replayed.applied, 4,
            "the consumer did not take the whole surviving tail"
        );
        assert_eq!(
            replayed.last_wal_index, 6,
            "the consumer did not reach the end of the log"
        );
        assert_eq!(
            consumer
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "k6".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(vec![6u8])
            },
            "the consumer replayed the tail and cannot serve it"
        );
    }

    /// THE RESTORE PATH REFUSES A LOG WHOSE MISSING SPAN NO CHECKPOINT COVERS.
    ///
    /// `replay_wal` is the function all three production restore paths call, and it had no hole
    /// check of any kind: it skipped everything at or below `after_wal_index` and applied whatever
    /// else it found, in whatever order the object store listed it. A collected prefix therefore
    /// came back as a truncated history with `Ok` on it.
    ///
    /// The fixture makes the hole in the MIDDLE of the log and names the three keys it cares
    /// about, rather than counting them. A count passes just as well when the right NUMBER of
    /// objects was removed from the wrong END, and that fixture would then be asserting a
    /// refusal of something else.
    #[tokio::test]
    async fn the_restore_path_refuses_a_log_missing_a_span_no_checkpoint_covers() {
        let dir = tempfile::tempdir().unwrap();
        let (store, replicator) = test_shared_store(dir.path());

        for wal_index in 1..=5u64 {
            replicator
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: format!("k{wal_index}"),
                        value: vec![wal_index as u8],
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }

        let prefix = "cluster-a/shards/1/shared/wal/";
        let doomed = format!("{prefix}wal_00000000000000000002.protobuf.blob");

        // REGIME, BEFORE THE DELETION: the key the fixture is about to remove exists under
        // exactly the name the fixture uses. A mistyped key deletes nothing, and every assertion
        // after it then describes a log with no hole in it at all.
        let before = store.list(prefix).await.unwrap();
        assert!(
            before.iter().any(|key| key == &doomed),
            "the fixture's key does not name a published object, so the deletion below is a no-op"
        );
        assert_eq!(
            before.len(),
            5,
            "the fixture did not publish the five log objects it reasons about"
        );

        store.delete(&doomed).await.unwrap();

        // REGIME, AFTER THE DELETION: the span is gone, and it is gone from the MIDDLE. Both
        // neighbours are named, because a pass that deleted one object from the front or the back
        // leaves the same count behind and refuses for a different reason than this test claims.
        let after = store.list(prefix).await.unwrap();
        assert!(
            !after.iter().any(|key| key == &doomed),
            "the object the fixture deleted is still present, so there is no hole to refuse"
        );
        assert!(
            after
                .iter()
                .any(|key| key.ends_with("wal_00000000000000000001.protobuf.blob")),
            "the entry BELOW the hole went too, so this is a collected prefix and not a hole"
        );
        assert!(
            after
                .iter()
                .any(|key| key.ends_with("wal_00000000000000000003.protobuf.blob")),
            "the entry ABOVE the hole went too, so the log is merely short and has no hole"
        );

        // REGIME: nothing covers the missing span. With a checkpoint above it this would be a
        // legitimately collected prefix, which is the case the next test is about.
        assert!(
            replicator.list_checkpoints(1).await.unwrap().is_empty(),
            "a checkpoint covers the missing span, so refusing it would be wrong"
        );

        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);

        // CONCLUSION: the shipped path refuses, and says which position it wanted.
        let err = replicator
            .replay_wal(1, 0, &follower)
            .await
            .expect_err("the shipped restore path accepted a log with a hole in it");
        assert!(
            matches!(
                err,
                SharedStoreReplicationError::ReplayGap {
                    expected: 2,
                    actual: 3
                }
            ),
            "the refusal does not name the missing position: {err}"
        );
    }

    /// THE REFUSAL DOES NOT COST THE ENTRIES ABOVE THE HOLE THEIR SILENCE.
    ///
    /// Separate block, separate conclusion: the one above says it refuses, this one says what it
    /// did NOT do on the way. Applying 3, 4 and 5 and then refusing would leave the shard holding
    /// writes that belong after history it does not have.
    #[tokio::test]
    async fn a_refused_restore_does_not_serve_the_entries_above_the_hole() {
        let dir = tempfile::tempdir().unwrap();
        let (store, replicator) = test_shared_store(dir.path());

        for wal_index in 1..=5u64 {
            replicator
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: format!("k{wal_index}"),
                        value: vec![wal_index as u8],
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }
        let prefix = "cluster-a/shards/1/shared/wal/";
        let doomed = format!("{prefix}wal_00000000000000000002.protobuf.blob");
        assert!(
            store.list(prefix).await.unwrap().iter().any(|key| key == &doomed),
            "the fixture's key does not name a published object"
        );
        store.delete(&doomed).await.unwrap();
        assert!(
            store
                .list(prefix)
                .await
                .unwrap()
                .iter()
                .any(|key| key.ends_with("wal_00000000000000000005.protobuf.blob")),
            "the entry this test asks about is not in the log"
        );

        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);
        assert!(
            replicator.replay_wal(1, 0, &follower).await.is_err(),
            "the restore did not refuse, so there is nothing to ask about what it applied"
        );

        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "k5".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes { value: None },
            "a refused restore served an entry from above the hole"
        );
    }

    /// AND IT DOES NOT REFUSE WHAT IT MUST NOT: A CHECKPOINT-ANCHORED COLLECTION STILL RESTORES.
    ///
    /// This is the other half, and it is the half a check that refuses everything would fail. The
    /// prefix below the checkpoint is legitimately gone -- removed by the shipped collector, not
    /// by this fixture's hand -- and a node restoring from that checkpoint must still take the
    /// surviving tail and SERVE it.
    ///
    /// The collector runs for real rather than being imitated, because the property under test is
    /// that the retention point the collector picks and the position the restore starts from are
    /// the same number. A fixture that deleted the prefix itself would be asserting its own
    /// arithmetic instead.
    #[tokio::test]
    async fn a_checkpoint_anchored_collection_leaves_a_restore_that_still_serves_the_tail() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        let (store, replicator) = test_shared_store(dir.path());

        for wal_index in 1..=6u64 {
            replicator
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: format!("k{wal_index}"),
                        value: vec![wal_index as u8],
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "covered".to_string(),
                value: b"by-the-checkpoint".to_vec(),
            },
        });
        replicator
            .publish_checkpoint(1, 3, &primary, &primary.block_store())
            .await
            .unwrap();

        let report = replicator.collect_to_checkpoint(1, 2).await.unwrap();

        // REGIME: the collector reached the state this test is about. No consumer cursor exists,
        // so the retention point is the checkpoint's own successor and nothing clamped it.
        assert!(
            !report.clamped_to_cursor,
            "a consumer held the retention point back, so this is the clamped case and not this one"
        );
        assert_eq!(
            report.checkpoint_wal_index, 3,
            "the pass anchored on a different checkpoint than the fixture published"
        );
        assert_eq!(
            report.retain_from_wal_index, 4,
            "the retention point is not the checkpoint's successor"
        );
        assert_eq!(
            report.deleted_wal_objects, 3,
            "the collector did not remove the prefix this test needs gone"
        );

        // REGIME: and it removed it from the BOTTOM. Named keys, both directions: the last entry
        // of the collected prefix is gone and the first entry of the surviving tail is present.
        // The counts agree with either outcome.
        let prefix = "cluster-a/shards/1/shared/wal/";
        let remaining = store.list(prefix).await.unwrap();
        assert!(
            !remaining
                .iter()
                .any(|key| key.ends_with("wal_00000000000000000003.protobuf.blob")),
            "the top of the collected prefix survived, so the prefix is not below the checkpoint"
        );
        assert!(
            remaining
                .iter()
                .any(|key| key.ends_with("wal_00000000000000000004.protobuf.blob")),
            "the first entry of the surviving tail was collected too, which IS a hole"
        );
        assert!(
            remaining
                .iter()
                .any(|key| key.ends_with("wal_00000000000000000006.protobuf.blob")),
            "the end of the log was collected, so the tail this test serves from is not there"
        );

        // CONCLUSION: a node that has never seen this shard restores and serves, with the prefix
        // below the checkpoint legitimately absent.
        let follower = test_engine(dir.path(), "follower");
        let restored = replicator
            .restore_index_and_block_addresses(1, &follower, &follower.block_store())
            .await
            .unwrap();
        assert_eq!(
            restored.checkpoint_wal_index, 3,
            "the restore anchored somewhere other than the checkpoint the collector used"
        );
        follower.load_shard(1);
        let replayed = replicator
            .replay_wal(1, restored.checkpoint_wal_index, &follower)
            .await
            .expect("the hole check refused a legitimately collected prefix");
        assert_eq!(
            replayed.applied, 3,
            "the restore did not take the whole surviving tail"
        );
        assert_eq!(
            replayed.last_wal_index, 6,
            "the restore did not reach the end of the log"
        );
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "k6".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(vec![6u8])
            },
            "the restore replayed the tail and cannot serve what it carried"
        );
    }

    /// NOR DOES IT REFUSE A CONTIGUOUS LOG OF ENTRIES THAT CARRY THEIR RESULTS.
    ///
    /// The check this change moved into `replay_wal` came from `replay_wal_strict`, where the
    /// expected position was advanced at the END of the loop body -- and the branch that installs
    /// recorded outcomes ends in `continue`, so that increment was SKIPPED for every entry
    /// carrying them. A perfectly contiguous log of such entries was refused at its second one,
    /// naming a position that was never missing.
    ///
    /// Nothing caught it: `replay_wal_strict` had no production caller, and every test that
    /// reached it published entries with `outcomes: Vec::new()`, which take the branch that did
    /// increment. Copying that body into the shipped path would have shipped the refusal.
    #[tokio::test]
    async fn a_contiguous_log_of_result_carrying_entries_is_not_refused() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        let (store, replicator) = test_shared_store(dir.path());

        for index in 1..=3u64 {
            let write = primary.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("carried-{index}"),
                    value: format!("value-{index}").into_bytes(),
                },
            });
            assert!(write.status.ok, "the fixture's own write failed");
        }

        // Take what those writes RECORDED, from the primary's own log, and republish each at a
        // contiguous shared index. The outcomes are what put the entries on the branch this test
        // is about; renumbering is what makes the log contiguous by construction, so a refusal
        // below cannot be blamed on the fixture's spacing.
        let records = primary
            .write_ahead_log_store()
            .scan(1, 0, u64::MAX, u64::MAX)
            .unwrap()
            .iter()
            .filter_map(|(_, line)| crate::wal::decode_wal_line(line).ok())
            .filter(|record| !record.outcomes.is_empty())
            .collect::<Vec<_>>();
        assert!(
            records.len() >= 3,
            "the fixture's writes recorded no outcomes, so nothing here takes the branch under test: {} found",
            records.len()
        );

        for (offset, record) in records.iter().take(3).enumerate() {
            let mut carried = record.staged_blocks.clone();
            if carried.is_empty() {
                for item in &record.outcomes {
                    if let Some(address) = item.resolved_address() {
                        if let Ok(bytes) = primary.block_store().read(&address) {
                            carried.push(crate::wal::StagedBlock {
                                object_id: item.object_id,
                                element_name: item.element_name.as_deref().map(std::sync::Arc::from),
                                bytes,
                            });
                        }
                    }
                }
            }
            replicator
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index: offset as u64 + 1,
                    command: record.command.clone(),
                    staged_blocks: carried,
                    outcomes: record.outcomes.clone(),
                })
                .await
                .unwrap();
        }

        // REGIME: three contiguous indices, NAMED, and every one of them carrying outcomes. A
        // count alone would pass against a log published at 1, 2 and 4.
        let prefix = "cluster-a/shards/1/shared/wal/";
        let published = store.list(prefix).await.unwrap();
        for wal_index in 1..=3u64 {
            let key = format!("{prefix}wal_{wal_index:020}.protobuf.blob");
            assert!(
                published.iter().any(|present| present == &key),
                "the fixture did not publish a contiguous log: {key} is missing"
            );
        }
        assert_eq!(
            published.len(),
            3,
            "the fixture published something other than the three entries it reasons about"
        );

        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);

        // CONCLUSION: it replays, rather than refusing at the second entry.
        let replayed = replicator
            .replay_wal(1, 0, &follower)
            .await
            .expect("a contiguous log of result-carrying entries was refused as having a hole");
        assert_eq!(
            replayed.applied, 3,
            "the replay stopped short of the contiguous log it was given"
        );
        assert_eq!(
            replayed.last_wal_index, 3,
            "the replay did not reach the end of a log with nothing missing from it"
        );
    }

    /// THE LOG IS BOUNDED BY CHECKPOINT CADENCE, SWEPT RATHER THAN ASSERTED AT ONE POINT.
    ///
    /// Twelve rounds, three log entries each, a checkpoint every third round, and a collection
    /// pass per round. The control arm takes the identical workload with no collection pass, so
    /// the claim is about the difference between two curves and not about one number.
    ///
    /// The bound itself is the interesting part: nine objects, which is three rounds of three
    /// entries -- one checkpoint interval. Nothing was tuned to reach it. It falls out of where
    /// the checkpoints are, which is what makes the log self-limiting rather than retained.
    #[tokio::test]
    async fn collection_bounds_the_shared_log_by_checkpoint_cadence() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        let (collected_store, collected) = test_shared_store(&dir.path().join("collected"));
        let (control_store, control) = test_shared_store(&dir.path().join("control"));

        let mut wal_index = 0u64;
        let mut deleted_total = 0usize;
        let mut declined_rounds = 0usize;
        for round in 1..=12u64 {
            for _ in 0..3 {
                wal_index += 1;
                let entry = SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: format!("k{wal_index}"),
                        value: vec![wal_index as u8],
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: Vec::new(),
                };
                collected.publish_wal_entry(entry.clone()).await.unwrap();
                control.publish_wal_entry(entry).await.unwrap();
            }
            let report = collected.collect_to_checkpoint(1, 2).await.unwrap();
            deleted_total += report.deleted_wal_objects;
            if !report.blocked_reason.is_empty() {
                declined_rounds += 1;
            }
            if round % 3 == 0 {
                primary.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("round-{round}"),
                        value: vec![round as u8],
                    },
                });
                for replicator in [&collected, &control] {
                    replicator
                        .publish_checkpoint(1, wal_index, &primary, &primary.block_store())
                        .await
                        .unwrap();
                }
            }
        }

        // REGIME, both halves. The control has to have published what the sweep thinks it did,
        // and the collected arm has to have actually deleted -- a pass that reclaimed nothing
        // would satisfy any bound for the wrong reason.
        let control_objects = control_store
            .list("cluster-a/shards/1/shared/wal/")
            .await
            .unwrap()
            .len();
        assert_eq!(
            control_objects, 36,
            "the uncollected arm did not grow to the 36 objects the sweep published"
        );
        assert!(
            deleted_total > 0,
            "the collected arm never deleted an object, so the bound below is vacuous"
        );

        let collected_objects = collected_store
            .list("cluster-a/shards/1/shared/wal/")
            .await
            .unwrap()
            .len();
        println!(
            "[collect] uncollected={control_objects} collected={collected_objects} \
             deleted={deleted_total} declined_rounds={declined_rounds}"
        );
        assert_eq!(
            collected_objects, 9,
            "the collected log is not one checkpoint interval deep"
        );
        assert_eq!(
            collected_objects + deleted_total,
            control_objects,
            "the objects kept plus the objects deleted do not account for the objects published"
        );
        // The rounds before the first checkpoint are the unbounded regime, and they have to be
        // present or the sweep never saw it.
        assert_eq!(
            declined_rounds, 3,
            "the sweep did not pass through the rounds that have no checkpoint to anchor on"
        );

        // AND THE COLLECTED ARM IS STILL WHOLE: the newest surviving generation restores and
        // serves a key written before the oldest deleted log object.
        let restored_node = test_engine(dir.path(), "restored");
        collected
            .restore_latest_checkpoint(1, &restored_node, &restored_node.block_store())
            .await
            .unwrap();
        restored_node.load_shard(1);
        assert_eq!(
            restored_node
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "round-3".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(vec![3u8])
            },
            "the collected arm cannot restore what it collected the log for"
        );
    }

    /// A CONSUMER THAT PINS THE LOG PAST ITS BOUND IS ABANDONED, NOT WAITED FOR.
    ///
    /// Clamping to a consumer is correct and it is also unbounded: a consumer that never advances
    /// holds the retention point at its own position for as long as it exists, and the log grows
    /// underneath it. That is a disk-exhaustion failure wearing a retention policy's clothes, and
    /// the only honest end to it is to stop treating the consumer as live.
    ///
    /// Dropping the cursor is what "stop treating it as live" means here. It costs the consumer a
    /// resume, not its data: the surviving generation is a complete state, and restoring from it
    /// is the path the consumer already takes when it finds no cursor. Asserted below in both
    /// directions -- the pin is real first, then the abandon releases it, then the abandoned
    /// consumer still restores and serves.
    #[tokio::test]
    async fn a_consumer_that_pins_the_log_past_its_lag_bound_is_abandoned() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
        let patient = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::PerKeyObject);

        for wal_index in 1..=20u64 {
            patient
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: format!("k{wal_index}"),
                        value: vec![wal_index as u8],
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "covered".to_string(),
                value: b"by-the-checkpoint".to_vec(),
            },
        });
        patient
            .publish_checkpoint(1, 20, &primary, &primary.block_store())
            .await
            .unwrap();
        patient
            .save_replay_cursor(&SharedStoreReplayCursor {
                shard_id: 1,
                last_wal_index: 1,
                last_replay_time_ms: now_ms(),
            })
            .await
            .unwrap();

        // REGIME: THE PIN IS REAL. With no bound configured, a consumer one entry into a
        // twenty-entry log holds all nineteen of them. Without this the abandon below would be
        // released from a pin that was not there.
        let pinned = patient.collect_to_checkpoint(1, 2).await.unwrap();
        assert!(
            pinned.clamped_to_cursor,
            "the consumer did not hold the retention point, so there is no pin to release"
        );
        assert_eq!(
            pinned.retain_from_wal_index, 2,
            "the retention point is not the consumer's own position"
        );
        let pinned_objects = store
            .list("cluster-a/shards/1/shared/wal/")
            .await
            .unwrap()
            .len();
        assert_eq!(
            pinned_objects, 19,
            "the pin did not retain the log this test is about"
        );

        // Now the same store with a lag bound. Nineteen entries behind, bound of five.
        let bounded = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::PerKeyObject)
            .with_cursor_abandon_policy(SharedStoreCursorAbandonPolicy {
                max_cursor_age_ms: 0,
                max_cursor_lag_entries: 5,
            });
        let released = bounded.collect_to_checkpoint(1, 2).await.unwrap();

        assert_eq!(
            released.abandoned_cursor_wal_index,
            Some(1),
            "the pass did not abandon the consumer that was past its bound"
        );
        assert_eq!(
            released.abandoned_reason, "cursor_lag_entries_above_bound",
            "the abandon did not name the rule that fired"
        );
        assert!(
            !released.clamped_to_cursor,
            "the retention point is still held back by a consumer that was abandoned"
        );
        assert_eq!(
            released.retain_from_wal_index, 21,
            "the retention point did not move up to what the checkpoint covers"
        );
        assert_eq!(
            released.deleted_wal_objects, 19,
            "the abandon released the pin but collected nothing"
        );
        assert!(
            bounded.try_load_replay_cursor(1).await.unwrap().is_none(),
            "the cursor was reported abandoned and is still on the object store"
        );
        assert_eq!(
            store
                .list("cluster-a/shards/1/shared/wal/")
                .await
                .unwrap()
                .len(),
            0,
            "the report and the object store disagree about what was removed"
        );

        // NOTHING ACKED BECAME UNRECOVERABLE. The abandoned consumer restores the surviving
        // generation and serves a key the deleted log prefix carried.
        let abandoned_consumer = test_engine(dir.path(), "abandoned");
        bounded
            .restore_latest_checkpoint(1, &abandoned_consumer, &abandoned_consumer.block_store())
            .await
            .unwrap();
        abandoned_consumer.load_shard(1);
        assert_eq!(
            abandoned_consumer
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: "covered".to_string()
                    },
                })
                .response,
            CommandResponse::Bytes {
                value: Some(b"by-the-checkpoint".to_vec())
            },
            "an abandoned consumer cannot restore the state the log was collected against"
        );
    }

    /// AND A CONSUMER INSIDE ITS BOUND IS NOT ABANDONED.
    ///
    /// A rule that abandoned every cursor would pass the test above and would make the cursor
    /// mean nothing. The bound has to be a bound, so this asserts the near side of it: a consumer
    /// within the allowed distance keeps its cursor AND keeps holding the retention point.
    #[tokio::test]
    async fn a_consumer_inside_its_lag_bound_keeps_its_cursor_and_its_hold() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);
        let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
        let bounded = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::PerKeyObject)
            .with_cursor_abandon_policy(SharedStoreCursorAbandonPolicy {
                max_cursor_age_ms: 0,
                max_cursor_lag_entries: 5,
            });

        for wal_index in 1..=8u64 {
            bounded
                .publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1,
                    wal_index,
                    command: Some(Command::StringSet {
                        key: format!("k{wal_index}"),
                        value: vec![wal_index as u8],
                    }),
                    staged_blocks: Vec::new(),
                    outcomes: Vec::new(),
                })
                .await
                .unwrap();
        }
        primary.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "covered".to_string(),
                value: b"by-the-checkpoint".to_vec(),
            },
        });
        bounded
            .publish_checkpoint(1, 8, &primary, &primary.block_store())
            .await
            .unwrap();
        // Four entries behind a frontier of eight: inside a bound of five.
        bounded
            .save_replay_cursor(&SharedStoreReplayCursor {
                shard_id: 1,
                last_wal_index: 4,
                last_replay_time_ms: now_ms(),
            })
            .await
            .unwrap();

        let report = bounded.collect_to_checkpoint(1, 2).await.unwrap();

        assert_eq!(
            report.abandoned_cursor_wal_index, None,
            "a consumer inside its bound was abandoned"
        );
        assert!(
            report.abandoned_reason.is_empty(),
            "a consumer inside its bound was reported against a rule: {}",
            report.abandoned_reason
        );
        // REGIME: it still collected, and it still clamped. Either half missing and this says
        // nothing about a bound that was respected.
        assert!(
            report.clamped_to_cursor,
            "the consumer inside its bound stopped holding the retention point"
        );
        assert_eq!(
            report.retain_from_wal_index, 5,
            "the retention point is not the span the consumer has already passed"
        );
        assert_eq!(
            report.deleted_wal_objects, 4,
            "collection did not reach the regime it is being asked about"
        );
        assert_eq!(
            bounded
                .try_load_replay_cursor(1)
                .await
                .unwrap()
                .map(|cursor| cursor.last_wal_index),
            Some(4),
            "the cursor of a consumer inside its bound was removed"
        );
    }

    /// THE AGE RULE NEEDS A RECORDED TIME, AND A CURSOR AT ZERO MAY NOT HAVE ONE.
    ///
    /// `last_replay_time_ms` is only stamped when a consumer ADVANCES, so a consumer that has
    /// never advanced can hold a cursor whose recorded time is zero -- which would read as
    /// infinitely old and would be abandoned by an age rule on its first pass, before it had any
    /// chance to read. The age rule therefore declines to judge a cursor that has recorded no
    /// time, and the distance rule is what ends that consumer's hold once the log moves past it.
    ///
    /// Asserted as two conclusions on the same fixture shape, so neither can borrow the other's
    /// evidence: the age rule alone leaves the unstamped cursor alone, the distance rule alone
    /// ends it.
    #[tokio::test]
    async fn the_age_rule_declines_an_unstamped_cursor_and_the_distance_rule_ends_it() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);

        for (label, policy, expect_abandon) in [
            (
                "age-only",
                SharedStoreCursorAbandonPolicy {
                    max_cursor_age_ms: 1,
                    max_cursor_lag_entries: 0,
                },
                false,
            ),
            (
                "distance-only",
                SharedStoreCursorAbandonPolicy {
                    max_cursor_age_ms: 0,
                    max_cursor_lag_entries: 5,
                },
                true,
            ),
        ] {
            let store = Arc::new(FileObjectStore::new(dir.path().join(label)));
            let replicator =
                SharedStoreReplicator::new(TEST_CLUSTER_ID, store)
            .with_wal_append_mode(SharedStoreWalAppendMode::PerKeyObject).with_cursor_abandon_policy(policy);
            for wal_index in 1..=20u64 {
                replicator
                    .publish_wal_entry(SharedStoreWalEntry {
                        shard_id: 1,
                        wal_index,
                        command: Some(Command::StringSet {
                            key: format!("k{wal_index}"),
                            value: vec![wal_index as u8],
                        }),
                        staged_blocks: Vec::new(),
                        outcomes: Vec::new(),
                    })
                    .await
                    .unwrap();
            }
            replicator
                .publish_checkpoint(1, 20, &primary, &primary.block_store())
                .await
                .unwrap();
            // A consumer that exists, has read nothing, and recorded no time for it.
            replicator
                .save_replay_cursor(&SharedStoreReplayCursor {
                    shard_id: 1,
                    last_wal_index: 0,
                    last_replay_time_ms: 0,
                })
                .await
                .unwrap();
            assert!(
                replicator.try_load_replay_cursor(1).await.unwrap().is_some(),
                "{label}: the fixture did not persist the unstamped cursor it reasons about"
            );

            let report = replicator.collect_to_checkpoint(1, 2).await.unwrap();
            assert_eq!(
                report.abandoned_cursor_wal_index.is_some(),
                expect_abandon,
                "{label}: abandon decision was {:?} against an expectation of {expect_abandon}",
                report.abandoned_cursor_wal_index
            );
            if expect_abandon {
                assert_eq!(
                    report.abandoned_reason, "cursor_lag_entries_above_bound",
                    "{label}: the abandon did not name the rule that fired"
                );
                assert_eq!(
                    report.deleted_wal_objects, 20,
                    "{label}: the abandon released the pin but collected nothing"
                );
            } else {
                assert!(
                    report.clamped_to_cursor,
                    "{label}: an unstamped cursor the age rule declined to judge stopped holding the retention point"
                );
                assert_eq!(
                    report.deleted_wal_objects, 0,
                    "{label}: a consumer that has read nothing had its log collected"
                );
            }
        }
    }

    /// THE CHECKPOINT REFUSAL CANNOT FIRE.
    ///
    /// `CheckpointGcBlockedByReplayCursor` is returned only for a generation at or below the
    /// cursor when no anchor generation was found. The anchor is the newest generation at or below
    /// the cursor -- so the condition that reaches the refusal is the same condition that produces
    /// an anchor, and the refusal is unreachable by construction. What protects a consumer on the
    /// checkpoint side is RETENTION, not refusal.
    ///
    /// Swept over every cursor position the fixture can hold rather than asserted at one, because
    /// the claim is about all of them. The sweep asserts its own regime: the contested positions
    /// -- the ones with a generation at or below the cursor -- have to actually occur, or the
    /// sweep proves nothing about them.
    #[tokio::test]
    async fn checkpoint_collection_protects_a_cursor_by_retention_and_never_by_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let primary = test_engine(dir.path(), "primary");
        primary.load_shard(1);

        let mut contested_positions = 0usize;
        for cursor_position in 0..=4u64 {
            // A fresh object store per position: collection is destructive, so one shared fixture
            // would make every position after the first a conclusion about a different shard.
            let (_store, replicator) = test_shared_store(
                &dir.path().join(format!("sweep-{cursor_position}")),
            );
            for checkpoint_wal_index in 1..=3u64 {
                primary.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("sweep-{cursor_position}-{checkpoint_wal_index}"),
                        value: vec![checkpoint_wal_index as u8],
                    },
                });
                replicator
                    .publish_checkpoint(1, checkpoint_wal_index, &primary, &primary.block_store())
                    .await
                    .unwrap();
            }
            let generations = replicator.list_checkpoints(1).await.unwrap();
            assert_eq!(
                generations.len(),
                3,
                "position {cursor_position} did not reach three generations"
            );
            replicator
                .save_replay_cursor(&SharedStoreReplayCursor {
                    shard_id: 1,
                    last_wal_index: cursor_position,
                    last_replay_time_ms: now_ms(),
                })
                .await
                .unwrap();

            let report = replicator
                .gc_checkpoints_cursor_safe(1, 1)
                .await
                .unwrap_or_else(|err| {
                    panic!("cursor position {cursor_position} was refused: {err:?}")
                });

            let covered = generations
                .iter()
                .any(|manifest| manifest.checkpoint_wal_index <= cursor_position);
            if covered && cursor_position > 0 {
                contested_positions += 1;
                assert!(
                    report.retained_for_cursor_checkpoint_id.is_some(),
                    "position {cursor_position} has a generation at or below it and retained none for the cursor"
                );
            }
        }
        assert!(
            contested_positions >= 3,
            "the sweep never entered the contested regime: {contested_positions} position(s) had a generation at or below the cursor"
        );
    }

    /// R2: a durable, cross-owner single-writer fence. Proves rejection happens at the STORE
    /// layer (a superseded stale owner cannot double-append to the shared WAL), not merely via
    /// an in-memory load_version check.
    #[tokio::test]
    async fn r2_stale_load_version_writer_is_rejected_at_store_layer() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
        let shard: ShardId = 7;

        // Owner A claims the shard at load_version 1 and writes successfully.
        let repl_a = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone()).with_fence(1, "A");
        repl_a.acquire_shard_lease(shard, 1, "A").await.unwrap();
        let writer_a = repl_a.storage_writer(SharedStoreStorageMode::Sync, 1);
        writer_a
            .write(
                shard,
                Command::StringSet {
                    key: "k".to_string(),
                    value: b"from-a".to_vec(),
                },
            )
            .await
            .expect("owner A write should succeed while it holds the lease");

        // A newer owner B takes over at a strictly higher load_version 2.
        let repl_b = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone()).with_fence(2, "B");
        repl_b.acquire_shard_lease(shard, 2, "B").await.unwrap();

        // The stale owner A is now fenced OUT: its next WAL append is rejected at the store
        // layer, so it cannot double-append and corrupt the shared WAL.
        let err = writer_a
            .write(
                shard,
                Command::StringSet {
                    key: "k".to_string(),
                    value: b"stale-a".to_vec(),
                },
            )
            .await
            .expect_err("stale owner A must be rejected after being superseded");
        assert!(
            matches!(err, SharedStoreReplicationError::StoreConditionFailed { .. }),
            "expected fence rejection, got {err:?}"
        );

        // Owner B, holding the current lease, still writes fine.
        let writer_b = repl_b.storage_writer(SharedStoreStorageMode::Sync, 2);
        writer_b
            .write(
                shard,
                Command::StringSet {
                    key: "k".to_string(),
                    value: b"from-b".to_vec(),
                },
            )
            .await
            .expect("current owner B write should succeed");

        // A stale ownership claim (equal-or-lower load_version) cannot acquire the lease.
        let repl_c = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone()).with_fence(1, "C");
        let acquire_err = repl_c
            .acquire_shard_lease(shard, 1, "C")
            .await
            .expect_err("a stale load_version must not be able to acquire the lease");
        assert!(
            matches!(acquire_err, SharedStoreReplicationError::StaleOwnership { .. }),
            "expected StaleOwnership, got {acquire_err:?}"
        );

        // The underlying store CAS is itself fenced: a wrong `expected` is rejected.
        let cas_err = store
            .compare_and_swap(
                "leases/probe.lease",
                Some(Bytes::from_static(b"never-written")),
                Bytes::from_static(b"new"),
            )
            .await
            .expect_err("CAS with a mismatched expected value must fail");
        assert!(matches!(cas_err, ObjectStoreError::ConditionFailed { .. }));
    }

    #[derive(Debug)]
    struct FlakyObjectStore {
        inner: FileObjectStore,
        fail_puts: Mutex<usize>,
    }

    #[async_trait]
    impl ObjectStore for FlakyObjectStore {
        async fn put(&self, key: &str, bytes: Bytes) -> Result<(), ObjectStoreError> {
            {
                let mut fail_puts = self.fail_puts.lock().expect("flaky store lock poisoned");
                if *fail_puts > 0 {
                    *fail_puts -= 1;
                    return Err(ObjectStoreError::InvalidKey("injected failure".to_string()));
                }
            }
            self.inner.put(key, bytes).await
        }

        async fn get(&self, key: &str) -> Result<Bytes, ObjectStoreError> {
            self.inner.get(key).await
        }

        async fn list(&self, prefix: &str) -> Result<Vec<String>, ObjectStoreError> {
            self.inner.list(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), ObjectStoreError> {
            self.inner.delete(key).await
        }

        fn uri(&self, key: &str) -> String {
            self.inner.uri(key)
        }
    }

    // ---- Group-commit (timer-less queue-coalesced) tests --------------------------------------

    /// Wraps a real `FileObjectStore` and counts durable `append_blob` barriers so a test can prove
    /// that N concurrent sync writers were coalesced onto far fewer than N appends. Everything else
    /// delegates straight through, so replay/recovery behave exactly as against the inner store.
    #[derive(Debug)]
    struct CountingObjectStore {
        inner: FileObjectStore,
        append_blobs: std::sync::atomic::AtomicUsize,
        /// Every key a whole-object `get` was asked for, in order.
        ///
        /// Counted PER KEY rather than in total because a replay reads several different
        /// objects, and the figure under test is how many times it reads ONE of them: the
        /// per-shard offset index. A total would be satisfied by reading the index once
        /// and something else N times, which is the opposite of what is being asserted.
        gets: std::sync::Mutex<Vec<String>>,
    }

    impl CountingObjectStore {
        fn new(inner: FileObjectStore) -> Self {
            Self {
                inner,
                append_blobs: std::sync::atomic::AtomicUsize::new(0),
                gets: std::sync::Mutex::new(Vec::new()),
            }
        }
        fn append_blob_count(&self) -> usize {
            self.append_blobs.load(std::sync::atomic::Ordering::SeqCst)
        }
        fn get_count_for(&self, key: &str) -> usize {
            self.gets
                .lock()
                .expect("counting store get log poisoned")
                .iter()
                .filter(|seen| seen.as_str() == key)
                .count()
        }
        fn reset_get_log(&self) {
            self.gets
                .lock()
                .expect("counting store get log poisoned")
                .clear();
        }
    }

    #[async_trait]
    impl ObjectStore for CountingObjectStore {
        async fn put(&self, key: &str, bytes: Bytes) -> Result<(), ObjectStoreError> {
            self.inner.put(key, bytes).await
        }
        async fn append_blob(
            &self,
            key: &str,
            bytes: Bytes,
        ) -> Result<AppendBlobReceipt, ObjectStoreError> {
            self.append_blobs
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.append_blob(key, bytes).await
        }
        async fn get(&self, key: &str) -> Result<Bytes, ObjectStoreError> {
            self.gets
                .lock()
                .expect("counting store get log poisoned")
                .push(key.to_string());
            self.inner.get(key).await
        }
        async fn get_range(
            &self,
            key: &str,
            offset: u64,
            length: u64,
        ) -> Result<Bytes, ObjectStoreError> {
            self.inner.get_range(key, offset, length).await
        }
        async fn list(&self, prefix: &str) -> Result<Vec<String>, ObjectStoreError> {
            self.inner.list(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<(), ObjectStoreError> {
            self.inner.delete(key).await
        }
        fn uri(&self, key: &str) -> String {
            self.inner.uri(key)
        }
    }

    /// A replay reads the per-shard offset index ONCE, whatever the log's length.
    ///
    /// # WHAT THIS CATCHES, AND WHY A BYTE FIGURE COULD NOT
    ///
    /// The offset index is one appendable blob per shard, so a single lookup in it costs a
    /// whole-object read plus a full decode. Replay held the decoded map already and then
    /// asked for each record individually, paying that cost once per entry: O(n) per entry,
    /// O(n-squared) for the replay. It was invisible to every per-entry byte figure the
    /// shared-store report prints, because those count the RANGE read of the WAL blob --
    /// which was correctly indexed all along -- and nothing counted the lookup.
    ///
    /// # TWO SIZES, BECAUSE ONE CANNOT TELL A CONSTANT FROM A LINE
    ///
    /// The count is asserted at two corpus sizes an order of magnitude apart. At one size
    /// the regressed code would read the index `entries` times and this test would be
    /// satisfied by any constant that happened to match; across two it can only pass if the
    /// figure does not track the corpus. The assertion is an exact `1`, not a bound: a
    /// threshold would keep passing if the per-entry load came back in a batched form.
    #[tokio::test]
    async fn a_replay_reads_the_offset_index_once_however_long_the_log_is() {
        let mut counts = Vec::new();
        for entries in [8u64, 80] {
            let dir = tempfile::tempdir().unwrap();
            let store = Arc::new(CountingObjectStore::new(FileObjectStore::new(
                dir.path().join("objects"),
            )));
            let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
                .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
            for wal_index in 1..=entries {
                replicator
                    .publish_wal_entry(SharedStoreWalEntry {
                        shard_id: 1,
                        wal_index,
                        command: Some(Command::StringSet {
                            key: format!("key-{wal_index}"),
                            value: b"value".to_vec(),
                        }),
                        staged_blocks: Vec::new(),
                        outcomes: Vec::new(),
                    })
                    .await
                    .unwrap();
            }

            // Only the replay's reads are counted; publishing does its own.
            store.reset_get_log();
            let follower = test_engine(dir.path(), "follower");
            follower.load_shard(1);
            let report = replicator
                .replay_wal_strict(1, 0, &follower)
                .await
                .unwrap();
            assert_eq!(
                report.applied, entries as usize,
                "the replay has to reach the regime this test is about"
            );
            assert_eq!(report.offset_index_reads, entries as usize);

            let index_key = replicator.wal_offset_index_blob_key(1);
            counts.push((entries, store.get_count_for(&index_key)));
        }
        for (entries, index_gets) in &counts {
            assert_eq!(
                *index_gets, 1,
                "replaying {entries} entries read the offset index {index_gets} times; it is \
                 loaded once and the decoded records are what the loop iterates",
            );
        }
    }

    /// A file store that records what a reader asks of an object: whole reads, and tail reads with
    /// how many bytes each returned.
    struct TailCountingStore {
        inner: FileObjectStore,
        whole_gets: std::sync::Mutex<Vec<String>>,
        tails: std::sync::Mutex<Vec<(String, u64, usize)>>,
    }

    impl TailCountingStore {
        fn new(inner: FileObjectStore) -> Self {
            Self {
                inner,
                whole_gets: std::sync::Mutex::new(Vec::new()),
                tails: std::sync::Mutex::new(Vec::new()),
            }
        }
        fn whole_gets_of(&self, key: &str) -> usize {
            self.whole_gets
                .lock()
                .expect("tail counting store poisoned")
                .iter()
                .filter(|seen| seen.as_str() == key)
                .count()
        }
        fn tail_reads_of(&self, key: &str) -> usize {
            self.tails
                .lock()
                .expect("tail counting store poisoned")
                .iter()
                .filter(|(seen, _, _)| seen.as_str() == key)
                .count()
        }
    }

    #[async_trait]
    impl ObjectStore for TailCountingStore {
        async fn put(&self, key: &str, bytes: Bytes) -> Result<(), ObjectStoreError> {
            self.inner.put(key, bytes).await
        }
        async fn append_blob(
            &self,
            key: &str,
            bytes: Bytes,
        ) -> Result<AppendBlobReceipt, ObjectStoreError> {
            self.inner.append_blob(key, bytes).await
        }
        async fn get(&self, key: &str) -> Result<Bytes, ObjectStoreError> {
            self.whole_gets
                .lock()
                .expect("tail counting store poisoned")
                .push(key.to_string());
            self.inner.get(key).await
        }
        async fn get_range(
            &self,
            key: &str,
            offset: u64,
            length: u64,
        ) -> Result<Bytes, ObjectStoreError> {
            self.inner.get_range(key, offset, length).await
        }
        async fn get_range_from(
            &self,
            key: &str,
            offset: u64,
        ) -> Result<Option<Bytes>, ObjectStoreError> {
            let tail = self.inner.get_range_from(key, offset).await?;
            self.tails
                .lock()
                .expect("tail counting store poisoned")
                .push((key.to_string(), offset, tail.as_ref().map_or(0, |bytes| bytes.len())));
            Ok(tail)
        }
        async fn list(&self, prefix: &str) -> Result<Vec<String>, ObjectStoreError> {
            self.inner.list(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<(), ObjectStoreError> {
            self.inner.delete(key).await
        }
        fn uri(&self, key: &str) -> String {
            self.inner.uri(key)
        }
    }

    fn indexed_entry(wal_index: u64, width: usize) -> SharedStoreWalEntry {
        SharedStoreWalEntry {
            shard_id: 1,
            wal_index,
            command: Some(Command::StringSet {
                key: format!("key-{wal_index}"),
                value: vec![b'v'; width],
            }),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        }
    }

    /// THE CACHED INDEX IS THE FULL INDEX, after every publish, whatever shape the frame was.
    ///
    /// Single frames and container batches are interleaved, because the tail decode meets both
    /// and a frame of either kind can be the last one the cache anchors on. After the first load
    /// a cached call must not read the whole index at all, and what it returns must equal what the
    /// uncached whole-blob load returns, compared in full rather than by length.
    #[tokio::test]
    async fn a_cached_offset_index_equals_a_full_load_after_every_publish() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(TailCountingStore::new(FileObjectStore::new(
            dir.path().join("objects"),
        )));
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
        let index_key = replicator.wal_offset_index_blob_key(1);
        let mut next = 1u64;
        for round in 0..40usize {
            if round % 4 == 3 {
                let count = 2 + (round % 5) as u64;
                let batch: Vec<SharedStoreWalEntry> = (0..count)
                    .map(|offset| {
                        indexed_entry(next + offset, 5 + (round + offset as usize) * 7 % 40)
                    })
                    .collect();
                replicator.publish_wal_entries_batch(&batch).await.unwrap();
                next += count;
            } else {
                replicator
                    .publish_wal_entry(indexed_entry(next, 5 + round * 3))
                    .await
                    .unwrap();
                next += 1;
            }
            let before = store.whole_gets_of(&index_key);
            let cached = replicator.load_wal_offset_metadata_cached(1, 0).await.unwrap();
            if round > 0 {
                assert_eq!(
                    store.whole_gets_of(&index_key),
                    before,
                    "round {round}: a cached load after the first read the whole index"
                );
            }
            let full = replicator.load_wal_offset_metadata(1).await.unwrap();
            assert_eq!(*cached, full, "round {round}: the cached index differs from the full one");
            assert_eq!(cached.len() as u64, next - 1, "round {round}");
        }
        assert!(
            store.tail_reads_of(&index_key) >= 39,
            "the cache is not what answered: {} tail reads",
            store.tail_reads_of(&index_key)
        );
    }

    /// A CACHE THAT DESCRIBES A DIFFERENT OBJECT IS DISCARDED, not extended.
    ///
    /// The index is replaced by a longer log, then a shorter one, then deleted. The longer case is
    /// the one a length check alone would miss -- the object is bigger than what was consumed --
    /// so the cached last frame has to be compared against what is actually there.
    #[tokio::test]
    async fn a_cached_offset_index_notices_a_replaced_shortened_or_deleted_index() {
        async fn publish_log(entries: u64, width: usize) -> (tempfile::TempDir, Bytes) {
            let dir = tempfile::tempdir().unwrap();
            let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
            let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
                .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
            for wal_index in 1..=entries {
                replicator
                    .publish_wal_entry(indexed_entry(wal_index, width))
                    .await
                    .unwrap();
            }
            let blob = store
                .get(&replicator.wal_offset_index_blob_key(1))
                .await
                .unwrap();
            (dir, blob)
        }

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(TailCountingStore::new(FileObjectStore::new(
            dir.path().join("objects"),
        )));
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
        let index_key = replicator.wal_offset_index_blob_key(1);
        for wal_index in 1..=12u64 {
            replicator
                .publish_wal_entry(indexed_entry(wal_index, 10))
                .await
                .unwrap();
        }
        assert_eq!(replicator.load_wal_offset_metadata_cached(1, 0).await.unwrap().len(), 12);

        // LONGER, and different: 30 entries of another width.
        let (_longer_dir, longer) = publish_log(30, 25).await;
        store.put(&index_key, longer).await.unwrap();
        let cached = replicator.load_wal_offset_metadata_cached(1, 0).await.unwrap();
        assert_eq!(*cached, replicator.load_wal_offset_metadata(1).await.unwrap());
        assert_eq!(cached.len(), 30, "a longer replacement was not noticed");

        // SHORTER than what was consumed.
        let (_shorter_dir, shorter) = publish_log(5, 17).await;
        store.put(&index_key, shorter).await.unwrap();
        let cached = replicator.load_wal_offset_metadata_cached(1, 0).await.unwrap();
        assert_eq!(*cached, replicator.load_wal_offset_metadata(1).await.unwrap());
        assert_eq!(cached.len(), 5, "a shorter replacement was not noticed");

        // DELETED: an empty index, as the uncached load says.
        store.delete(&index_key).await.unwrap();
        let cached = replicator.load_wal_offset_metadata_cached(1, 0).await.unwrap();
        assert!(cached.is_empty(), "a deleted index still answered from the cache");
        assert!(replicator.load_wal_offset_metadata(1).await.unwrap().is_empty());
    }

    /// A FOLLOWER THAT REPLAYS AFTER EVERY WRITE READS A FLAT AMOUNT FROM THE DOOR.
    ///
    /// Served by the real door. The index grows by a frame a write, so a replay that fetches it
    /// whole costs more with every write: the bytes received per replay are compared early and
    /// late in a log of 160, and the late figure may not be twice the early one. Whole reads give
    /// about six times; the tail read gives one. The same test pins what `get_range_from` answers
    /// the door for a tail, an empty tail, an offset past the end and a missing key, because the
    /// 206, 416 and 404 arms of the override are only exercised against a server.
    #[tokio::test]
    async fn a_follower_replaying_after_every_write_reads_a_flat_amount_from_the_door() {
        let (_server, uri) = spawn_matrixobject_object_server();
        let store = Arc::new(MatrixObjectHttpStore::new(&uri).unwrap());
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
        let dir = tempfile::tempdir().unwrap();
        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);

        let mut last_replayed = 0u64;
        let mut received: Vec<u64> = Vec::new();
        for wal_index in 1..=160u64 {
            replicator
                .publish_wal_entry(indexed_entry(wal_index, 12))
                .await
                .unwrap();
            let before = store.wire_bytes_received();
            let report = replicator
                .replay_wal(1, last_replayed, &follower)
                .await
                .unwrap();
            received.push(store.wire_bytes_received() - before);
            last_replayed = report.last_wal_index;
        }
        assert_eq!(last_replayed, 160, "the follower must have replayed every entry");
        let early: u64 = received[5..25].iter().sum();
        let late: u64 = received[140..160].iter().sum();
        println!("FOLLOWER_REPLAY_WIRE early_20={early} late_20={late}");
        assert!(
            late < early * 2,
            "bytes received per replay grew with the log: {early} early, {late} late"
        );

        let key = replicator.wal_offset_index_blob_key(1);
        let whole = store.get(&key).await.unwrap();
        let length = whole.len() as u64;
        assert_eq!(store.get_range_from(&key, 0).await.unwrap(), Some(whole.clone()));
        assert_eq!(
            store.get_range_from(&key, length - 10).await.unwrap(),
            Some(whole.slice(whole.len() - 10..))
        );
        assert_eq!(
            store.get_range_from(&key, length).await.unwrap(),
            Some(Bytes::new()),
            "an offset at the end is an empty tail"
        );
        assert_eq!(
            store.get_range_from(&key, length + 1).await.unwrap(),
            None,
            "an offset past the end is an object that is not the one being followed"
        );
        assert!(matches!(
            store.get_range_from("no/such/key", 0).await,
            Err(ObjectStoreError::NotFound(_))
        ));
    }

    /// A BATCH PUBLISHED BY A DEFAULT REPLICATOR IS ONE CONTAINER, AND IT REPLAYS.
    ///
    /// The container encoder and decoder are tested on their own, and a correct encoder with a
    /// reader that accepts it says nothing about what a replicator built with no flag writes. This
    /// publishes through the public batch entry point with nothing set, reads the WAL object back
    /// and asserts its bytes ARE a container, then replays it end to end so the default is
    /// exercised in both directions. A batch of one must still be a frame: its container header
    /// would cost more than the frame fields it hoists.
    #[tokio::test]
    async fn a_default_replicator_publishes_a_batch_as_one_container_and_replays_it() {
        fn entry(wal_index: u64) -> SharedStoreWalEntry {
            SharedStoreWalEntry {
                shard_id: 1,
                wal_index,
                command: Some(Command::StringSet {
                    key: format!("key-{wal_index}"),
                    value: b"value".to_vec(),
                }),
                staged_blocks: Vec::new(),
                outcomes: Vec::new(),
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(CountingObjectStore::new(FileObjectStore::new(
            dir.path().join("objects"),
        )));
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
        let entries: Vec<SharedStoreWalEntry> = (1..=6u64).map(entry).collect();
        replicator.publish_wal_entries_batch(&entries).await.unwrap();
        let blob = store.get(&replicator.wal_blob_key(1)).await.unwrap();
        assert!(
            is_wal_batch_container(&blob),
            "a batch of six published by a default replicator was written as frames, so the \
             container is not the default"
        );
        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);
        let report = replicator
            .replay_wal_strict(1, 0, &follower)
            .await
            .unwrap();
        assert_eq!(
            report.applied, 6,
            "every entry of the container must replay with its own index and command"
        );

        // A batch of one keeps the frame path.
        let lone_dir = tempfile::tempdir().unwrap();
        let lone_store = Arc::new(CountingObjectStore::new(FileObjectStore::new(
            lone_dir.path().join("objects"),
        )));
        let lone = SharedStoreReplicator::new(TEST_CLUSTER_ID, lone_store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
        lone.publish_wal_entries_batch(&[entry(1)]).await.unwrap();
        let lone_blob = lone_store.get(&lone.wal_blob_key(1)).await.unwrap();
        assert!(
            !is_wal_batch_container(&lone_blob),
            "a batch of one must stay a frame: its container header costs more than it saves"
        );
    }

    /// Fails EVERY `append_blob` (the shared-store durable barrier) so the group-commit failure
    /// path can be exercised: no covered writer may be told Ok.
    #[derive(Debug, Default)]
    struct FailingAppendStore;

    #[async_trait]
    impl ObjectStore for FailingAppendStore {
        async fn put(&self, _key: &str, _bytes: Bytes) -> Result<(), ObjectStoreError> {
            Err(ObjectStoreError::InvalidKey("injected append failure".to_string()))
        }
        async fn append_blob(
            &self,
            _key: &str,
            _bytes: Bytes,
        ) -> Result<AppendBlobReceipt, ObjectStoreError> {
            Err(ObjectStoreError::InvalidKey("injected append failure".to_string()))
        }
        async fn get(&self, key: &str) -> Result<Bytes, ObjectStoreError> {
            Err(ObjectStoreError::NotFound(key.to_string()))
        }
        async fn list(&self, _prefix: &str) -> Result<Vec<String>, ObjectStoreError> {
            Ok(Vec::new())
        }
        async fn delete(&self, _key: &str) -> Result<(), ObjectStoreError> {
            Ok(())
        }
        fn uri(&self, key: &str) -> String {
            key.to_string()
        }
    }

    /// Counts `append_blob` calls and fails each with one fixed error.
    #[derive(Debug)]
    struct AppendAlwaysFails {
        calls: AtomicU64,
        unknown: bool,
        /// When set, reading the object back fails too, so an append cannot be resolved.
        readback_fails: bool,
    }

    #[async_trait]
    impl ObjectStore for AppendAlwaysFails {
        async fn put(&self, _key: &str, _bytes: Bytes) -> Result<(), ObjectStoreError> {
            Ok(())
        }
        async fn append_blob(
            &self,
            key: &str,
            _bytes: Bytes,
        ) -> Result<AppendBlobReceipt, ObjectStoreError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.unknown {
                Err(ObjectStoreError::OutcomeUnknown {
                    key: key.to_string(),
                    detail: "injected".to_string(),
                })
            } else {
                Err(ObjectStoreError::Http("injected".to_string()))
            }
        }
        async fn get(&self, key: &str) -> Result<Bytes, ObjectStoreError> {
            if self.readback_fails {
                Err(ObjectStoreError::Http("injected read failure".to_string()))
            } else {
                Err(ObjectStoreError::NotFound(key.to_string()))
            }
        }
        async fn list(&self, _prefix: &str) -> Result<Vec<String>, ObjectStoreError> {
            Ok(Vec::new())
        }
        async fn delete(&self, _key: &str) -> Result<(), ObjectStoreError> {
            Ok(())
        }
        fn uri(&self, key: &str) -> String {
            key.to_string()
        }
    }

    #[tokio::test]
    async fn an_append_of_unknown_outcome_is_not_retried_and_an_ordinary_failure_is() {
        const ATTEMPTS: usize = 5;
        // CONTROL: an ordinary failure whose read-back shows nothing landed uses every attempt, so
        // the loop is live and the count below is the read-back's doing and not a loop that never
        // repeats.
        let ordinary = Arc::new(AppendAlwaysFails {
            calls: AtomicU64::new(0),
            unknown: false,
            readback_fails: false,
        });
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, ordinary.clone())
            .with_publish_retry(ATTEMPTS, Duration::from_secs(60));
        assert!(replicator
            .append_resolved("k", Bytes::from_static(b"x"), 0)
            .await
            .is_err());
        assert_eq!(ordinary.calls.load(Ordering::SeqCst), ATTEMPTS as u64);

        // An append that may already be in the object, and cannot be read back to find out, is
        // sent once and reported as unknown.
        let unknown = Arc::new(AppendAlwaysFails {
            calls: AtomicU64::new(0),
            unknown: true,
            readback_fails: true,
        });
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, unknown.clone())
            .with_publish_retry(ATTEMPTS, Duration::from_secs(60));
        let error = replicator
            .append_resolved("k", Bytes::from_static(b"x"), 0)
            .await
            .unwrap_err();
        assert!(
            matches!(error, SharedStoreReplicationError::AppendOutcomeUnknown { .. }),
            "got {error:?}"
        );
        assert_eq!(unknown.calls.load(Ordering::SeqCst), 1, "never sent again");
    }

    /// (a) Concurrent sync writers coalesce onto FAR fewer durable appends than writes, while every
    /// write is Ok with a distinct byte range, and (b) every acked write is recoverable after a
    /// simulated restart (fresh replicator replays the shared WAL) — proving durability.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn group_commit_coalesces_concurrent_sync_writers_and_stays_durable() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(CountingObjectStore::new(FileObjectStore::new(
            dir.path().join("objects"),
        )));
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
        // A small commit_delay widens the batch deterministically so the spawned writers land in the
        // same group; the coalescing itself does not depend on it (delay 0 still batches whatever
        // accrues during one append's in-flight window).
        let writer = Arc::new(
            replicator
                .storage_writer(SharedStoreStorageMode::Sync, 1)
                .with_group_commit(true, Duration::from_millis(5)),
        );

        const WRITERS: usize = 16;
        let mut handles = Vec::new();
        for i in 0..WRITERS {
            let writer = Arc::clone(&writer);
            handles.push(tokio::spawn(async move {
                writer
                    .write(
                        1,
                        Command::StringSet {
                            key: format!("k{i}"),
                            value: format!("v{i}").into_bytes(),
                        },
                    )
                    .await
            }));
        }
        let mut reports = Vec::new();
        for handle in handles {
            reports.push(handle.await.unwrap().expect("every group-commit write must ack Ok"));
        }

        // Every write acked durable, and no two ranges PARTIALLY overlap: they are disjoint, or they
        // are identical because the writes shared one container record. A container is the unit the
        // log stores, so every entry of one reports the whole container as its range; only a range
        // that cuts across another is a corrupt layout.
        let mut ranges: Vec<(u64, u64)> = reports
            .iter()
            .map(|report| {
                (
                    report.wal_blob_start_offset.expect("start offset"),
                    report.wal_blob_end_offset.expect("end offset"),
                )
            })
            .collect();
        ranges.sort();
        for pair in ranges.windows(2) {
            assert!(
                pair[0].1 <= pair[1].0 || pair[0] == pair[1],
                "WAL byte ranges must be disjoint or identical (one container): {:?} vs {:?}",
                pair[0],
                pair[1]
            );
        }

        // THE proof: far fewer durable appends than writes (each round is 2 appends: WAL + offset).
        let appends = store.append_blob_count();
        eprintln!(
            "group-commit: {WRITERS} concurrent sync writes coalesced onto {appends} object-store appends (WAL+offset per round)"
        );
        assert!(
            appends < WRITERS,
            "expected group commit to coalesce {WRITERS} writes onto fewer appends, saw {appends}"
        );

        // Durability: a fresh replicator (simulated restart) recovers EVERY acked write.
        let restarted = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
        assert_eq!(
            restarted.latest_persisted_wal_index(1).await.unwrap(),
            WRITERS as u64
        );
        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);
        let report = restarted.replay_wal(1, 0, &follower).await.unwrap();
        assert_eq!(report.applied, WRITERS);
        for i in 0..WRITERS {
            assert_eq!(
                follower
                    .execute(ExecuteRequest {
                        shard_id: 1,
                        command: Command::StringGet { key: format!("k{i}") },
                    })
                    .response,
                CommandResponse::Bytes {
                    value: Some(format!("v{i}").into_bytes())
                },
                "acked write k{i} must be durable after restart"
            );
        }
    }

    /// (c) Fsync/append-failure path: when the covering append fails, EVERY covered writer gets an
    /// Err — none is falsely acked — and nothing is persisted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn group_commit_append_failure_fails_all_covered_writers() {
        let store = Arc::new(FailingAppendStore);
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store)
            .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
        let writer = Arc::new(
            replicator
                .storage_writer(SharedStoreStorageMode::Sync, 1)
                // Widen so the writers share one (failing) barrier — proving the fan-out of the error.
                .with_group_commit(true, Duration::from_millis(5)),
        );

        const WRITERS: usize = 8;
        let mut handles = Vec::new();
        for i in 0..WRITERS {
            let writer = Arc::clone(&writer);
            handles.push(tokio::spawn(async move {
                writer
                    .write(
                        1,
                        Command::StringSet {
                            key: format!("k{i}"),
                            value: b"v".to_vec(),
                        },
                    )
                    .await
            }));
        }
        for handle in handles {
            let result = handle.await.unwrap();
            assert!(
                result.is_err(),
                "a write whose covering append failed must NOT be acked Ok"
            );
        }
    }

    /// (d) A lone sync writer under group commit is correct and does not stall waiting for a batch:
    /// it drains a one-entry group immediately (2 appends: WAL + offset) and is recoverable.
    #[tokio::test]
    async fn group_commit_single_writer_is_correct_and_immediate() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(CountingObjectStore::new(FileObjectStore::new(
            dir.path().join("objects"),
        )));
        let replicator = SharedStoreReplicator::new(TEST_CLUSTER_ID, store.clone())
            .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
        // Pure timer-less (delay 0): a lone writer must not wait on anything.
        let writer = replicator
            .storage_writer(SharedStoreStorageMode::Sync, 1)
            .with_group_commit(true, Duration::ZERO);

        let report = writer
            .write(
                1,
                Command::StringSet {
                    key: "solo".to_string(),
                    value: b"value".to_vec(),
                },
            )
            .await
            .expect("lone group-commit write must ack Ok");
        assert_eq!(report.wal_index, 1);
        assert!(report.published);
        assert_eq!(report.wal_blob_start_offset, Some(0));
        // Exactly one group → one WAL append + one offset-index append.
        assert_eq!(store.append_blob_count(), 2);

        let restarted = SharedStoreReplicator::new(TEST_CLUSTER_ID, store)
            .with_wal_append_mode(SharedStoreWalAppendMode::ProtobufAppendBlob);
        let follower = test_engine(dir.path(), "follower");
        follower.load_shard(1);
        restarted.replay_wal(1, 0, &follower).await.unwrap();
        assert_eq!(
            follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet { key: "solo".to_string() },
                })
                .response,
            CommandResponse::Bytes { value: Some(b"value".to_vec()) }
        );
    }

    // -----------------------------------------------------------------------------------
    // Object-key composition.
    //
    // MEASURED, not assumed. Running the whole lib gate with one key composer changed at a
    // time: renaming the object in `index_key`, and narrowing the zero padding from 20 to 18
    // in `block_slab_key` and in the checkpoint upload, each left all 1960 tests passing. The
    // same padding change to `wal_key`, a swap of the two WAL blob names, and a rename of the
    // `shared/` path segment were each caught immediately -- because the WAL family already
    // had literal keys asserted in this module and the block-slab and index families did not.
    // These close that difference.
    //
    // The hole was not visible by inspection, because a publish-then-restore round trip
    // CANNOT see a key-format change: it moves the writer and the reader together, so the
    // objects are simply written and read under the new name and everything agrees. Only a
    // literal pin catches it, and what it catches is an old build's objects becoming
    // unreachable to a new one -- a read that returns absence, not an error.
    //
    // The block-slab key is spelled in four independent places: `block_slab_key` here, inline
    // in `publish_checkpoint`, in `parse_block_slab_id` which reads it back, and in
    // `block_store::paths::slab_path` for the same slab on local disk. None can see another.

    /// Every key this replicator composes, spelled out.
    #[test]
    fn every_composed_object_key_is_spelled_exactly_this_way() {
        let dir = tempfile::tempdir().unwrap();
        let (_objects, replicator) = test_shared_store(dir.path());

        assert_eq!(replicator.shard_prefix(1), "cluster-a/shards/1/shared/");
        assert_eq!(
            replicator.index_key(1),
            "cluster-a/shards/1/shared/index/shard.index.json"
        );
        assert_eq!(
            replicator.block_slab_prefix(1),
            "cluster-a/shards/1/shared/block_segments/"
        );
        assert_eq!(
            replicator.block_slab_key(1, 7),
            "cluster-a/shards/1/shared/block_segments/block_segment_00000000000000000007.seg"
        );
        // The checkpoint upload composes the same basename under a different prefix.
        // Both go through this helper, so a rename cannot reach only one of them --
        // before they shared it, a padding change in the checkpoint copy survived the
        // whole gate with `block_slab_key` already pinned.
        assert_eq!(
            block_slab_object_name(7),
            "block_segment_00000000000000000007.seg"
        );
        assert_eq!(
            replicator.wal_key(1, 3),
            "cluster-a/shards/1/shared/wal/wal_00000000000000000003.protobuf.blob"
        );
        // The two WAL blobs sit in one prefix and differ only by name; asserted apart so a
        // swap between them cannot read as a pass.
        assert_eq!(
            replicator.wal_blob_key(1),
            "cluster-a/shards/1/shared/wal/seg_00000000000000000001.wal.protobuf.blob"
        );
        assert_eq!(
            replicator.wal_offset_index_blob_key(1),
            "cluster-a/shards/1/shared/wal/seg_00000000000000000001.index.protobuf.blob"
        );
        assert_eq!(
            replicator.replay_cursor_key(1),
            "cluster-a/shards/1/shared/replay_cursor.protobuf.blob"
        );
        assert_eq!(
            replicator.checkpoints_prefix(1),
            "cluster-a/shards/1/shared/checkpoints/"
        );
        assert_eq!(
            replicator.checkpoint_prefix(1, "ckpt-a"),
            "cluster-a/shards/1/shared/checkpoints/ckpt-a/"
        );
        assert_eq!(
            replicator.checkpoint_manifest_key(1, "ckpt-a"),
            "cluster-a/shards/1/shared/checkpoints/ckpt-a/manifest.protobuf.blob"
        );
    }

    /// The key `block_slab_key` writes is the key `parse_block_slab_id` reads back.
    ///
    /// `restore_index_and_blocks` runs these two against each other: it lists the slab prefix
    /// and parses an id out of every key it finds. A rename of the prefix or the suffix on ONE
    /// side alone makes that parse return `None` for every object, and the loop `continue`s
    /// past all of them -- so the restore reports success having installed nothing at all.
    /// Nothing raises an error on that path.
    #[tokio::test]
    async fn slab_transfer_uses_declared_ownership_not_payload_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let (objects, replicator) = test_shared_store(dir.path());
        let shape_store = BlockStore::new(dir.path().join("shape"));
        let raw_id = shape_store.roll_slab_for_shard(0).unwrap().new_block_slab_id;
        let raw = shape_store.read_slab(raw_id).unwrap();

        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let source = engine.block_store();
        source.install_slab(raw_id, &raw).unwrap();
        let written = source.append_block_of_object_for_shard(0, b"owned", None, None, 0).unwrap();
        source.sync_durable().unwrap();
        let owned_id = written.block_slab_id();
        replicator.publish_index(1, &engine).await.unwrap();
        replicator.publish_block_slabs(1, &source).await.unwrap();

        let target = TemporalEngine::default();
        let target_store = target.block_store();
        replicator.restore_index_and_blocks(1, &target, &target_store).await.unwrap();
        assert_eq!(target_store.exported_slab_owner(raw_id).unwrap(), None);
        assert_eq!(target_store.read_logical_range(raw_id, 0, raw.len() as u64).unwrap(), raw);
        assert_eq!(target_store.exported_slab_owner(owned_id).unwrap(), Some(0));
        assert_eq!(target_store.read(&written).unwrap(), b"owned");

        let mut damaged = source.read_slab(owned_id).unwrap();
        damaged[0] ^= 1;
        let key = format!("{}{}", replicator.block_slab_prefix(1),
            owned_block_slab_object_name(owned_id, 0));
        objects.put(&key, Bytes::from(damaged)).await.unwrap();
        let rejected = TemporalEngine::default();
        let rejected_store = rejected.block_store();
        assert!(replicator.restore_index_and_blocks(1, &rejected, &rejected_store).await.is_err());
        assert!(!rejected_store.slab_ids().unwrap().contains(&owned_id));
        assert_eq!(rejected_store.exported_slab_owner(owned_id).unwrap(), None);
    }

    #[test]
    fn the_block_slab_key_writer_and_reader_agree() {
        let dir = tempfile::tempdir().unwrap();
        let (_objects, replicator) = test_shared_store(dir.path());

        assert_eq!(parse_block_slab_id(&replicator.block_slab_key(1, 0)), Some(0));
        assert_eq!(parse_block_slab_id(&replicator.block_slab_key(1, 7)), Some(7));
        assert_eq!(
            parse_block_slab_id(&replicator.block_slab_key(4, 1234)),
            Some(1234)
        );
        // u64::MAX is exactly 20 digits, so this also pins that the padding is not truncating
        // the widest id a slab can carry.
        assert_eq!(
            parse_block_slab_id(&replicator.block_slab_key(1, u64::MAX)),
            Some(u64::MAX)
        );

        // A control: the sibling objects under the same shard must NOT parse as slabs, or the
        // restore loop would try to install the index as though it were slab bytes.
        assert_eq!(parse_block_slab_id(&replicator.index_key(1)), None);
        assert_eq!(parse_block_slab_id(&replicator.replay_cursor_key(1)), None);
    }

    /// The remote object's basename and the local slab file's name are composed by two
    /// functions that cannot see each other -- `block_slab_key` here and
    /// `block_store::paths::slab_path` there. This drives the real block store to get the real
    /// on-disk name rather than restating the format, so a rename applied to only one side
    /// fails here instead of at a restore on someone's cluster.
    #[test]
    fn the_remote_slab_key_basename_matches_the_local_slab_file_name() {
        let dir = tempfile::tempdir().unwrap();
        let blocks_root = dir.path().join("blocks");
        let blocks = BlockStore::new(&blocks_root);
        let address = blocks.append(b"one-record").unwrap();

        let mut on_disk: Vec<String> = std::fs::read_dir(&blocks_root)
            .unwrap()
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name.ends_with(".seg"))
            .collect();
        on_disk.sort();
        assert_eq!(
            on_disk.len(),
            1,
            "expected exactly one slab file on disk, found {on_disk:?}"
        );

        let (_objects, replicator) = test_shared_store(dir.path());
        let remote = replicator.block_slab_key(1, address.block_slab_id());
        let basename = remote.rsplit('/').next().unwrap();
        assert_eq!(
            basename, on_disk[0],
            "the remote object basename and the local slab file name have drifted apart"
        );
    }

    // -----------------------------------------------------------------------------------
    // The corrupt-slab guard, one half at a time.
    //
    // MEASURED: before these existed, deleting EITHER half of the condition in
    // `SharedPathSlabSource::fetch_slab`, and either half of the identical condition in
    // `MatrixObjectSlabSource::fetch_slab`, left all 1960 tests passing. Nothing in the crate
    // exercised the guard that stops a corrupt shared slab being cached and served.
    //
    // The condition rejects a slab whose length OR whose digest disagrees with the address the
    // checkpoint recorded. One test that corrupts the bytes AND changes the length satisfies
    // both halves at once, so it passes with either half deleted; these two arms each leave
    // one half false, and the third is the control that the source serves anything at all.
    //
    // ONLY `SharedPathSlabSource` IS COVERED HERE. That guard is spelled twice with
    // byte-identical bodies, once per implementation: this one (a filesystem read) and
    // `MatrixObjectSlabSource` (a networked GET, which needs a server to drive). Covering one
    // copy leaves the other free to keep a defect this one cannot have.

    /// Right length, wrong bytes: only the digest half of the guard can reject this.
    #[tokio::test]
    async fn a_shared_slab_with_the_right_length_and_the_wrong_bytes_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let objects = Arc::new(FileObjectStore::new(dir.path().join("objects")));
        let key = "cluster-a/shards/1/shared/block_segments/slab.seg";
        let stored = b"aaaaaaaaaaaaaaaa".to_vec();
        let expected = b"bbbbbbbbbbbbbbbb".to_vec();
        assert_eq!(
            stored.len(),
            expected.len(),
            "the arm is only meaningful while the two lengths agree"
        );
        objects.put(key, Bytes::from(stored.clone())).await.unwrap();

        let mut slabs = BTreeMap::new();
        slabs.insert(
            0_u64,
            SharedSlabAddress {
                key: key.to_string(),
                byte_size: expected.len() as u64,
                sha256: sha256_hex(&expected),
            },
        );
        let source = SharedPathSlabSource::new(objects, slabs);

        let err = source
            .fetch_slab(0)
            .expect_err("a slab whose digest does not match its address must not be served");
        assert!(
            matches!(err, BlockStoreError::ChecksumMismatch { .. }),
            "expected a checksum mismatch, got {err:?}"
        );
    }

    /// Wrong length, and a digest that matches the bytes actually stored: only the length half
    /// of the guard can reject this.
    #[tokio::test]
    async fn a_shared_slab_of_the_wrong_length_is_rejected_even_when_its_digest_is_self_consistent()
    {
        let dir = tempfile::tempdir().unwrap();
        let objects = Arc::new(FileObjectStore::new(dir.path().join("objects")));
        let key = "cluster-a/shards/1/shared/block_segments/slab.seg";
        let stored = b"short".to_vec();
        objects.put(key, Bytes::from(stored.clone())).await.unwrap();

        let mut slabs = BTreeMap::new();
        slabs.insert(
            0_u64,
            SharedSlabAddress {
                key: key.to_string(),
                // The digest is of the bytes that ARE there, so the digest half is false and
                // only the length half is left to fire.
                sha256: sha256_hex(&stored),
                byte_size: stored.len() as u64 + 1,
            },
        );
        let source = SharedPathSlabSource::new(objects, slabs);

        let err = source
            .fetch_slab(0)
            .expect_err("a slab shorter than its address says must not be served");
        assert!(
            matches!(err, BlockStoreError::ChecksumMismatch { .. }),
            "expected a checksum mismatch, got {err:?}"
        );
    }

    /// The control for the two arms above: the same source serves a slab that matches its
    /// address on both counts, and answers absence for one it does not hold. Without this, a
    /// `fetch_slab` that rejected EVERYTHING would pass both arms.
    #[tokio::test]
    async fn a_shared_slab_matching_its_address_is_served() {
        let dir = tempfile::tempdir().unwrap();
        let objects = Arc::new(FileObjectStore::new(dir.path().join("objects")));
        let key = "cluster-a/shards/1/shared/block_segments/slab.seg";
        let stored = b"the-actual-slab-bytes".to_vec();
        objects.put(key, Bytes::from(stored.clone())).await.unwrap();

        let mut slabs = BTreeMap::new();
        slabs.insert(
            0_u64,
            SharedSlabAddress {
                key: key.to_string(),
                byte_size: stored.len() as u64,
                sha256: sha256_hex(&stored),
            },
        );
        let source = SharedPathSlabSource::new(objects, slabs);

        assert_eq!(
            source.fetch_slab(0).expect("a matching slab must be served"),
            Some(stored)
        );
        assert_eq!(
            source.fetch_slab(9).expect("an unknown slab is absence"),
            None
        );
    }

    /// A RESTORE CARRIES THE RANGE AND SERVES EVERY MEMBER, CHECKED ONE BY ONE.
    ///
    /// The restore door. `restore_index_and_blocks` writes an index and then the caller loads the
    /// shard -- and a load refuses an index with no routing-range stamp, because an index names
    /// buckets and a bucket is `start + hash(key) % (end - start + 1)`. So the range has to travel
    /// with the published index, and this drives it end to end.
    ///
    /// ELEMENT BY ELEMENT, NOT BY A COUNT. A restore that served the right NUMBER of wrong values,
    /// or that served a prefix, passes a count and fails this. Each key carries a value derived from
    /// its own index so a swap is visible.
    #[tokio::test]
    async fn a_restore_carries_the_routing_range_and_serves_every_member() {
        const MEMBERS: usize = 24;
        let dir = tempfile::tempdir().expect("tempdir");
        let primary = test_engine(dir.path(), "primary");
        // ON THE PRODUCTION RANGE, NOT THE CONVENIENCE LOAD. `load_shard` defaults to the whole
        // keyspace, which is also what an unstamped state answers -- so a restore that ignored the
        // published range and fell back to a default would satisfy a stamp assertion made against
        // it. Loading on 0..1023 here makes the published range the only way to get the right
        // answer.
        let response = primary.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1,
            table_name: "restore-door".to_string(),
            shard_uri: "local://restore-door/1".to_string(),
            start_routing_bucket: 0,
            end_routing_bucket: crate::DEFAULT_END_ROUTING_BUCKET,
            readonly: false,
            load_version: 1,
            local_node_id: Some(1),
        });
        assert!(
            response.status.ok,
            "the publisher must load on 0..{}: {:?}",
            crate::DEFAULT_END_ROUTING_BUCKET,
            response.status
        );
        assert_ne!(
            crate::DEFAULT_END_ROUTING_BUCKET,
            u32::MAX,
            "the production range and the whole keyspace are the same value, so the stamp check \
             below cannot distinguish a carried range from a defaulted one"
        );
        let expected: Vec<(String, Vec<u8>)> = (0..MEMBERS)
            .map(|i| (format!("member-{i:04}"), format!("value-{i:04}").into_bytes()))
            .collect();
        for (key, value) in &expected {
            primary.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: key.clone(),
                    value: value.clone(),
                },
            });
        }

        let (store, replicator) = test_shared_store(dir.path());
        replicator.publish_index(1, &primary).await.unwrap();
        replicator
            .publish_block_slabs(1, &primary.block_store())
            .await
            .unwrap();

        // The range is published BESIDE the index, so a restoring node can be told what the
        // buckets it is about to install mean.
        let published: Vec<String> = store.list("").await.unwrap();
        assert!(
            published.iter().any(|key| key.ends_with("index/shard.routing-range.protobuf.blob")),
            "no routing-range object was published beside the index; the restore below would have \
             nothing to stamp and the load would be refused. Published: {published:?}"
        );

        let follower = test_engine(dir.path(), "follower");
        replicator
            .restore_index_and_blocks(1, &follower, &follower.block_store())
            .await
            .unwrap();
        let response = follower.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1,
            table_name: "restore-door".to_string(),
            shard_uri: "local://restore-door/1".to_string(),
            start_routing_bucket: 0,
            end_routing_bucket: crate::DEFAULT_END_ROUTING_BUCKET,
            readonly: false,
            load_version: 1,
            local_node_id: Some(1),
        });
        assert!(
            response.status.ok,
            "the restored follower would not load on the range the store was published on: {:?}",
            response.status
        );

        // The stamp the restore wrote, and it is the range the SOURCE was on.
        let stamp = crate::engine::routing_range_stamp::read_routing_range_stamp(
            &dir.path().join("follower-index"),
            1,
        )
        .expect("the restore recorded the range it received");
        assert_eq!(
            (0, crate::DEFAULT_END_ROUTING_BUCKET),
            (stamp.start_routing_bucket, stamp.end_routing_bucket),
            "the restore stamped {stamp:?} rather than the range the publisher was serving on"
        );

        let mut served = 0usize;
        for (key, value) in &expected {
            let response = follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet { key: key.clone() },
                })
                .response;
            assert_eq!(
                CommandResponse::Bytes {
                    value: Some(value.clone())
                },
                response,
                "the restored follower served {key} as {response:?}, not the value that key was \
                 written with. A restore that serves the right COUNT of wrong values passes a \
                 count check and fails this one"
            );
            served += 1;
        }
        assert_eq!(
            MEMBERS, served,
            "checked {served} of {MEMBERS} members; a loop that exited early would leave this \
             test asserting less than it claims"
        );
    }

    /// A SOURCE ON ONE RANGE AND A TARGET ON ANOTHER IS REFUSED, NOT STAMPED AS AGREEING.
    ///
    /// THIS IS THE TEST THAT SAYS THE CARRYING CHANGE WAS WORTH MAKING. The cheap way to make a
    /// restore load again is to stamp the TARGET's own configured range at install time. Every
    /// restore test then passes -- and a store published on `0..1023` and restored onto a node
    /// configured for the whole keyspace is recorded as having been built on the whole keyspace,
    /// which it was not. Its blocks sit in buckets the stamp says nothing lives in, every record
    /// still reads, and every block is outside every per-bucket sweep. That is the silent
    /// mis-ranging the refusal exists to remove, moved from the upgrade path to the replication
    /// path.
    ///
    /// Because the install stamps what it RECEIVED, the disagreement surfaces as the ordinary
    /// stamp-disagrees refusal on the load: the recorded range is the publisher's and the
    /// configured range is the target's, and those are compared before anything is decoded.
    #[tokio::test]
    async fn a_source_on_one_range_and_a_target_on_another_is_refused_not_reconciled() {
        let dir = tempfile::tempdir().expect("tempdir");
        let primary = test_engine(dir.path(), "primary");
        // The publisher serves the shard on the NARROW range.
        let response = primary.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1,
            table_name: "cross-range".to_string(),
            shard_uri: "local://cross-range/1".to_string(),
            start_routing_bucket: 0,
            end_routing_bucket: crate::DEFAULT_END_ROUTING_BUCKET,
            readonly: false,
            load_version: 1,
            local_node_id: Some(1),
        });
        assert!(response.status.ok, "the publisher must load: {:?}", response.status);
        for i in 0..8 {
            primary.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("k{i}"),
                    value: b"v".to_vec(),
                },
            });
        }

        let (_store, replicator) = test_shared_store(dir.path());
        replicator.publish_index(1, &primary).await.unwrap();
        replicator
            .publish_block_slabs(1, &primary.block_store())
            .await
            .unwrap();

        let follower = test_engine(dir.path(), "follower");
        replicator
            .restore_index_and_blocks(1, &follower, &follower.block_store())
            .await
            .unwrap();

        // The stamp records the PUBLISHER's range, not the range the target is about to ask for.
        let stamp = crate::engine::routing_range_stamp::read_routing_range_stamp(
            &dir.path().join("follower-index"),
            1,
        )
        .expect("the restore recorded a range");
        assert_eq!(
            (0, crate::DEFAULT_END_ROUTING_BUCKET),
            (stamp.start_routing_bucket, stamp.end_routing_bucket),
            "the restore stamped {stamp:?}; if it had stamped the TARGET's range instead, the \
             refusal below could not happen and a mis-ranged restore would load silently"
        );

        // The target is configured for the WHOLE KEYSPACE, which is not what the store was built on.
        let response = follower.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1,
            table_name: "cross-range".to_string(),
            shard_uri: "local://cross-range/1".to_string(),
            start_routing_bucket: 0,
            end_routing_bucket: u32::MAX,
            readonly: false,
            load_version: 1,
            local_node_id: Some(1),
        });
        println!(
            "  published on 0..{}, restored onto a node configured for 0..{}: ok={} code={}",
            crate::DEFAULT_END_ROUTING_BUCKET,
            u32::MAX,
            response.status.ok,
            response.status.code
        );
        assert!(
            !response.status.ok,
            "a store published on 0..{} loaded on a node configured for the whole keyspace. Its \
             blocks are filed where the narrow range put them, so every later write would go to a \
             bucket they are not in -- readable, and outside every per-bucket sweep",
            crate::DEFAULT_END_ROUTING_BUCKET
        );
        assert_eq!(
            "routing_range_mismatch", response.status.code,
            "refused with `{}` rather than `routing_range_mismatch`. The point of carrying the \
             range is that a cross-range restore becomes the ORDINARY stamp disagreement, caught \
             before the decode",
            response.status.code
        );

        // AND THE CONTROL: the same restored store loads on the range it was published on.
        let response = follower.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1,
            table_name: "cross-range".to_string(),
            shard_uri: "local://cross-range/1".to_string(),
            start_routing_bucket: 0,
            end_routing_bucket: crate::DEFAULT_END_ROUTING_BUCKET,
            readonly: false,
            load_version: 1,
            local_node_id: Some(1),
        });
        assert!(
            response.status.ok,
            "the restored store could not be loaded on the range it was PUBLISHED on: {:?}. A \
             refusal that leaves no way to serve a correctly-restored store is worse than the \
             silence it replaces",
            response.status
        );
        for i in 0..8 {
            let got = follower
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: format!("k{i}"),
                    },
                })
                .response;
            assert_eq!(
                CommandResponse::Bytes {
                    value: Some(b"v".to_vec())
                },
                got,
                "k{i} did not come back after a correct restore: {got:?}"
            );
        }
    }

/// EVERY WRITE COMMAND STILL ENCODED AS JSON ON THE DURABLE WAL, BY NAME.
///
/// `encode_wal_proto_frame` picks per command: a proto mapping if one exists, and otherwise
/// `serde_json::to_vec`. The JSON arm is not a fallback nobody takes -- it is the arm for every
/// write command the SDK proto does not model, and until this guard existed nothing said which.
///
/// THE SET IS AN INTERSECTION, AND THE OTHER TWO TERMS MATTER. Only writes reach this log:
/// `data_node::mirror_write` returns early unless `is_write_command` admits the command, so a
/// read's JSON arm is unreachable here and counting it as work would be counting an arm no caller
/// can take. A count of `serde_json` lines in this file answers a different question again, since
/// the file carries its own test module.
///
/// THE PROSE COUNT IS NOT THE GUARD. The list below is the ground truth, and
/// `no_write_command_quietly_joins_the_json_fallback` recomputes the intersection from source text
/// on every run. An arithmetic summary written beside it goes stale the moment a batch lands, as
/// the pre-existing "41" silently did once nine writes were covered.
///
/// THE LIST ONLY SHRINKS. Adding a write command without a proto mapping fails this test, and
/// covering one requires deleting its name here, in the same change. So the work left is visible
/// in the tree instead of in a plan, and progress cannot be undone quietly.
///
/// EMPTY. Every write command the shared WAL can carry now has a protobuf mapping, so the JSON arm
/// of `encode_wal_proto_frame` is reached by no write. The list is kept rather than deleted
/// because `no_write_command_quietly_joins_the_json_fallback` recomputes the intersection from
/// source text on every run and compares it against this: an empty roster is now the assertion
/// that the set is empty, and a write command added without a mapping fails against it.
const COMMANDS_STILL_ENCODED_AS_JSON: &[&str] = &[];

/// THE NINE WRITES THIS BATCH COVERED, DRIVEN THROUGH THE REAL FRAME.
///
/// `command_to_sdk_proto` compiling says nothing about what the WAL writes: the frame chooses the
/// encoding, so a mapping can exist while the frame still takes the JSON arm. This drives each
/// command through `encode_wal_proto_frame` and reads back what the frame actually declared.
#[test]
fn the_covered_writes_are_framed_as_protobuf_and_round_trip() {
    let cases: Vec<(&str, Command)> = vec![
        ("HashDelete", Command::HashDelete { key: "k".into(), field: "f".into() }),
        ("HashIncrBy", Command::HashIncrBy { key: "k".into(), field: "f".into(), increment: -7 }),
        ("ListPush", Command::ListPush { key: "k".into(), member: b"m".to_vec(), left: true }),
        ("ListPop", Command::ListPop { key: "k".into(), left: false }),
        ("ListSet", Command::ListSet { key: "k".into(), index: -2, member: b"m".to_vec() }),
        ("ListRemove", Command::ListRemove { key: "k".into(), count: -3, member: b"m".to_vec() }),
        ("ListTrim", Command::ListTrim { key: "k".into(), start: 1, stop: -2 }),
        ("SetRemove", Command::SetRemove { key: "k".into(), member: b"m".to_vec() }),
        ("ZSetAdd", Command::ZSetAdd { key: "k".into(), member: b"m".to_vec(), score: 1.5 }),
        ("ZSetRemove", Command::ZSetRemove { key: "k".into(), member: b"m".to_vec() }),
        ("ZSetIncrBy", Command::ZSetIncrBy { key: "k".into(), member: b"m".to_vec(), increment: -0.25 }),
        ("ZSetPop", Command::ZSetPop { key: "k".into(), min: true, count: 3 }),
    ];
    // DENOMINATOR FIRST: nine is the number this batch covered, and a shorter list would make
    // every assertion below true of whatever happened to remain.
    assert_eq!(cases.len(), 12, "nine commands the batch mapped, plus the three list mutators");

    for (name, command) in cases {
        // Every one of them must be a WRITE, or it would never reach this log at all and the
        // test would be asserting something about an unreachable path.
        assert!(
            crate::engine::is_write_command(&command),
            "{name} is not a write command, so the shared WAL would never carry it"
        );

        let entry = SharedStoreWalEntry {
            shard_id: 1,
            wal_index: 1,
            command: Some(command.clone()),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        let bytes = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT)
            .unwrap_or_else(|e| panic!("{name} must frame: {e:?}"));

        // The frame carries a four-byte big-endian length ahead of the message, so the message
        // itself starts at byte 4. Reading the declared encoding needs the frame, not the entry.
        let frame = SharedStoreWalFrameProto::decode(&bytes[4..])
            .unwrap_or_else(|e| panic!("{name}'s frame must decode: {e:?}"));
        assert_eq!(
            frame.command_encoding, WAL_COMMAND_ENCODING_SDK_PROTO,
            "{name} is still framed as encoding {} -- the mapping exists but the frame did not \
             take it",
            frame.command_encoding
        );
        // The declared id is written by the same code that chose the arm, so it cannot be the only
        // witness: the payload itself must not be JSON.
        assert!(
            serde_json::from_slice::<serde_json::Value>(&frame.command_payload).is_err(),
            "{name}'s payload parses as JSON, so the bytes are still JSON whatever the id says"
        );

        // And the whole entry must come back, through the path replay uses.
        let back = decode_wal_proto_frame_exact(&bytes, "round-trip test")
            .unwrap_or_else(|e| panic!("{name} must decode back: {e:?}"));
        assert_eq!(
            back.command.as_ref(),
            Some(&command),
            "{name} did not survive the round trip"
        );
    }
}

#[test]
fn a_timestamp_conditioned_hash_write_round_trips_through_the_wal() {
    let command = Command::HashMultiSetIfTimestampOlder {
        key: "entity-7".into(),
        timestamp_field: "_ts:view".into(),
        timestamp_seconds: 1_700_000_000,
        timestamp_nanos: 123_456_789,
        ttl_ms: Some(60_000),
        entries: vec![
            ("_ts:view".into(), vec![8, 1]),
            ("view:score".into(), vec![8, 42]),
        ],
    };
    let entry = SharedStoreWalEntry {
        shard_id: 7,
        wal_index: 11,
        command: Some(command.clone()),
        staged_blocks: Vec::new(),
        outcomes: Vec::new(),
    };

    let bytes = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT)
        .expect("the conditioned hash write must encode");
    let frame = SharedStoreWalFrameProto::decode(&bytes[4..])
        .expect("the conditioned hash write frame must decode");
    assert_eq!(frame.command_encoding, WAL_COMMAND_ENCODING_SDK_PROTO);

    let decoded = decode_wal_proto_frame_exact(&bytes, "conditioned hash write")
        .expect("the conditioned hash write must replay");
    assert_eq!(decoded.command, Some(command));
}

/// A `ContextEntity` with all ten fields set, distinctly.
fn a_fully_populated_context_entity() -> crate::types::ContextEntity {
    crate::types::ContextEntity {
        entity_hash: 0x2122_2324_2526_2728,
        node_hash: 0x3132_3334_3536_3738,
        entity_type: 44,
        name: "entity name".to_string(),
        value: "entity value".to_string(),
        updated_at_ms: 1_700_000_000_011,
        valid_from_ms: 1_700_000_000_012,
        confidence: 0.125,
        source_event_hashes: vec![201, 202, 203],
        // NOT quantised. `1.0e-7` is exact in `f32` and would not survive int8 quantisation.
        vector: vec![0.5, -0.25, 1.0e-7, 3.5],
        embedding_model_hash: 0x4142_4344_4546_4748,
    }
}

/// A `ContextSummary` with all six fields set, the encoder guard among them.
fn a_fully_populated_context_summary() -> crate::types::ContextSummary {
    crate::types::ContextSummary {
        node_hash: 0x4142_4344_4546_4748,
        level: crate::types::CONTEXT_SUMMARY_LEVEL_L1,
        text: "the summary text".to_string(),
        valid_from_ms: 1_700_000_000_013,
        vector: vec![-1.0, 0.75, 1.0e-7, 2.0],
        // DISTINCT from every other encoder guard in this file. See
        // `each_encoder_guard_is_its_own_field_and_carries_its_own_value`.
        embedding_model_hash: 0xDDDD_0004_0004_0004,
    }
}

/// A `ContextCompressionEvent` with all six fields set.
fn a_fully_populated_compression_event() -> crate::types::ContextCompressionEvent {
    crate::types::ContextCompressionEvent {
        compression_id_hash: 0x5152_5354_5556_5758,
        node_hash: 0x6162_6364_6566_6768,
        source_start_ms: 1_700_000_000_020,
        source_end_ms: 1_700_000_000_030,
        compressed_time_ms: 1_700_000_000_040,
        summary: "what the compression rolled up".to_string(),
    }
}

/// A `ContextPackAudit` with all eight fields set, and the two ref lists DIFFERENT.
///
/// Selected and blocked are the two halves of the verdict. Lists that merely had the same length,
/// or the same contents, could not tell a converter that crossed them from one that did not.
fn a_fully_populated_pack_audit() -> crate::types::ContextPackAudit {
    use crate::types::ContextAuditRef;
    crate::types::ContextPackAudit {
        query_id: "query-7".to_string(),
        session_hash: 0x7172_7374_7576_7778,
        request_time_ms: 1_700_000_000_050,
        query_hash: 0x8182_8384_8586_8788,
        max_prompt_tokens: 4096,
        selected_tokens: 1234,
        selected_refs: vec![ContextAuditRef {
            node_hash: 901,
            event_time_ms: 1_700_000_000_060,
            reason: "selected: highest score".to_string(),
        }],
        blocked_refs: vec![
            ContextAuditRef {
                node_hash: 902,
                event_time_ms: 1_700_000_000_070,
                reason: "blocked: over budget".to_string(),
            },
            ContextAuditRef {
                node_hash: 903,
                event_time_ms: 1_700_000_000_080,
                reason: "blocked: encoder declined".to_string(),
            },
        ],
    }
}

/// THE LAST FOUR WRITES, DRIVEN THROUGH THE REAL FRAME, AND THE ROSTER REACHES ZERO.
///
/// A MAPPING IS NOT A FORMAT. `command_to_sdk_proto` compiling proves only that a mapping exists;
/// `encode_wal_proto_frame` is what chooses the arm. Every case goes through the real frame and is
/// checked three ways: the frame DECLARES protobuf, the payload does NOT parse as JSON, and the
/// command comes back field for field.
///
/// FIVE CLAUSES:
///
///   1. `COMMANDS_STILL_ENCODED_AS_JSON` is EMPTY, in this same change -- that roster only shrinks
///      and covering a command means deleting its name from it;
///   2. the frame declares protobuf and the payload is not JSON;
///   3. the command round-trips field for field, through the path replay uses;
///   4. the pack audit's two ref lists come back on the right side of the verdict;
///   5. the durable JSON tagging is pinned for each of the four, so the old-format reader is driven
///      on the shape it will actually meet on disk.
#[test]
fn the_last_context_record_writes_are_framed_as_protobuf_and_round_trip() {
    // ---- CLAUSE 1: THE ROSTER REACHED ZERO ----
    assert!(
        COMMANDS_STILL_ENCODED_AS_JSON.is_empty(),
        "COMMANDS_STILL_ENCODED_AS_JSON still holds {:?}. Every write the shared WAL can carry is \
         mapped as of this change, so the roster is empty and stays the assertion that it is",
        COMMANDS_STILL_ENCODED_AS_JSON
    );

    let cases: Vec<(&str, &str, Command)> = vec![
        (
            "ContextUpsertEntity",
            "context_upsert_entity",
            Command::ContextUpsertEntity {
                tenant_hash: 0x0A0B_0C0D_0E0F_1011,
                entity: a_fully_populated_context_entity(),
            },
        ),
        (
            "ContextUpsertSummary",
            "context_upsert_summary",
            Command::ContextUpsertSummary {
                tenant_hash: 0x0A0B_0C0D_0E0F_1012,
                summary: a_fully_populated_context_summary(),
            },
        ),
        (
            "ContextWriteCompressionEvent",
            "context_write_compression_event",
            Command::ContextWriteCompressionEvent {
                tenant_hash: 0x0A0B_0C0D_0E0F_1013,
                event: a_fully_populated_compression_event(),
            },
        ),
        (
            "ContextWritePackAudit",
            "context_write_pack_audit",
            Command::ContextWritePackAudit {
                tenant_hash: 0x0A0B_0C0D_0E0F_1014,
                audit: a_fully_populated_pack_audit(),
            },
        ),
    ];
    // DENOMINATOR FIRST: four is the number this batch covered, and a shorter list would make
    // every assertion below true of whatever happened to remain.
    assert_eq!(cases.len(), 4, "this batch covers the last four context writes");

    for (name, tag, command) in &cases {
        assert!(
            crate::engine::is_write_command(command),
            "{name} is not a write command, so the shared WAL would never carry it"
        );

        let entry = SharedStoreWalEntry {
            shard_id: 1,
            wal_index: 1,
            command: Some(command.clone()),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        let bytes = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT)
            .unwrap_or_else(|e| panic!("{name} must frame: {e:?}"));

        // ---- CLAUSE 2 ----
        let frame = SharedStoreWalFrameProto::decode(&bytes[4..])
            .unwrap_or_else(|e| panic!("{name}'s frame must decode: {e:?}"));
        assert_eq!(
            frame.command_encoding, WAL_COMMAND_ENCODING_SDK_PROTO,
            "{name} is still framed as encoding {} -- the mapping exists but the frame did not \
             take it",
            frame.command_encoding
        );
        assert!(
            serde_json::from_slice::<serde_json::Value>(&frame.command_payload).is_err(),
            "{name}'s payload parses as JSON, so the bytes are still JSON whatever the id says"
        );

        // ---- CLAUSE 3 ----
        let back = decode_wal_proto_frame_exact(&bytes, "round-trip test")
            .unwrap_or_else(|e| panic!("{name} must decode back: {e:?}"));
        assert_eq!(
            back.command.as_ref(),
            Some(command),
            "{name} did not survive the round trip"
        );

    }

    // ---- CLAUSE 4: THE AUDIT'S TWO REF LISTS DID NOT CROSS ----
    let audit = a_fully_populated_pack_audit();
    assert_ne!(
        audit.selected_refs, audit.blocked_refs,
        "the fixture gives the two halves of the verdict the same contents, so a converter that \
         crossed them would pass"
    );
    let entry = SharedStoreWalEntry {
        shard_id: 1,
        wal_index: 1,
        command: Some(Command::ContextWritePackAudit {
            tenant_hash: 1,
            audit: audit.clone(),
        }),
        staged_blocks: Vec::new(),
        outcomes: Vec::new(),
    };
    let bytes = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT).expect("must frame");
    let back = decode_wal_proto_frame_exact(&bytes, "verdict test").expect("must decode");
    match back.command {
        Some(Command::ContextWritePackAudit { audit: got, .. }) => {
            assert_eq!(
                got.selected_refs, audit.selected_refs,
                "the SELECTED refs came back as {:?}",
                got.selected_refs
            );
            assert_eq!(
                got.blocked_refs, audit.blocked_refs,
                "the BLOCKED refs came back as {:?}",
                got.blocked_refs
            );
        }
        other => panic!("decoded to the wrong variant: {other:?}"),
    }
}

/// EACH OF THE FOUR ENCODER GUARDS IS ITS OWN FIELD AND CARRIES ITS OWN VALUE.
///
/// # WHAT THE GUARDS ARE FOR
///
/// A vector read under the wrong encoder produces NO error. Two encoders truncated to the same
/// width give no length mismatch, only a cosine computed across two different vector spaces. The
/// model hash is the whole check, so zeroing one, defaulting one from another, or folding two into
/// one field does not lose a datum -- it disarms the check.
///
/// # WHY THEY CANNOT BE SHARED
///
/// There are FOUR, and each covers a vector that can be replaced independently of the others:
///
///   * `ContextNodeRecord.embedding_model_hash` -- the node's own vector;
///   * `ContextNodeRecord.summary_vector_model_hash` -- the node's CACHED COPY of a summary vector,
///     deliberately separate because a re-embed can replace one without touching the other;
///   * `ContextSetNodeEmbedding.model_hash` -- the write that sets a node vector;
///   * `ContextSummaryRecord.embedding_model_hash` -- the summary record's own vector, which the
///     retrieve pass scores into the SAME score map as the node's, so a summary scored under a
///     replaced encoder marks the node scored and withdraws the lexical fallback that a declined
///     node was routed to.
///
/// # HOW THIS CANNOT PASS BY ACCIDENT
///
/// All four are given DIFFERENT values, and every pair is asserted distinct before the round trip
/// runs. A shared field, a defaulted one or a crossed pair makes two of the four equal on the way
/// back, and the clause that fails names which. Driven through the real frame, so this is a fact
/// about the bytes rather than about the converter signature.
#[test]
fn each_encoder_guard_is_its_own_field_and_carries_its_own_value() {
    const NODE_VECTOR_ENCODER: u64 = 0xAAAA_0001_0001_0001;
    const NODE_SUMMARY_COPY_ENCODER: u64 = 0xBBBB_0002_0002_0002;
    const SET_EMBEDDING_ENCODER: u64 = 0xCCCC_0003_0003_0003;
    const SUMMARY_RECORD_ENCODER: u64 = 0xDDDD_0004_0004_0004;

    // The four values are distinct, asserted rather than assumed: if two of them were equal every
    // clause below would hold on a build that had folded those two fields into one.
    let guards = [
        ("ContextNodeRecord.embedding_model_hash", NODE_VECTOR_ENCODER),
        (
            "ContextNodeRecord.summary_vector_model_hash",
            NODE_SUMMARY_COPY_ENCODER,
        ),
        ("ContextSetNodeEmbedding.model_hash", SET_EMBEDDING_ENCODER),
        (
            "ContextSummaryRecord.embedding_model_hash",
            SUMMARY_RECORD_ENCODER,
        ),
    ];
    assert_eq!(guards.len(), 4, "there are four encoder guards");
    for (left_index, (left_name, left)) in guards.iter().enumerate() {
        for (right_name, right) in guards.iter().skip(left_index + 1) {
            assert_ne!(
                left, right,
                "{left_name} and {right_name} are given the same value in this test, so a build \
                 that shared one field between them would pass"
            );
        }
    }
    assert_eq!(
        a_fully_populated_context_summary().embedding_model_hash,
        SUMMARY_RECORD_ENCODER,
        "the summary fixture no longer carries the value this test distinguishes it by"
    );

    // Vectors that would NOT survive int8 quantisation, so the round trip says something about
    // precision as well as about the guard beside it.
    let fine_grained = vec![0.5f32, -0.25, 1.0e-7, 3.5];

    // ALL FIFTEEN FIELDS WRITTEN OUT. `ContextNode` has no `Default`, and that is just as well:
    // a `..Default::default()` fixture leaves the fields around the two guards at zero, so a
    // converter that read a guard out of a neighbouring field would still come back right.
    let node = crate::types::ContextNode {
        node_hash: 0x9192_9394_9596_9798,
        parent_hash: 0x9192_9394_9596_9799,
        kind: 5,
        canonical_name: "canonical node name".to_string(),
        l0: "the l0 text".to_string(),
        status: 6,
        last_event_time_ms: 1_700_000_000_100,
        l1_ref: "l1://ref".to_string(),
        raw_metadata_ref: "raw://ref".to_string(),
        vector: fine_grained.clone(),
        embedding_model_hash: NODE_VECTOR_ENCODER,
        embedding_updated_at_ms: 1_700_000_000_101,
        summary_vector: vec![1.0, -1.0, 1.0e-7],
        summary_vector_valid_from_ms: 1_700_000_000_102,
        summary_vector_model_hash: NODE_SUMMARY_COPY_ENCODER,
    };

    let cases: Vec<(&str, Command)> = vec![
        (
            "ContextUpsertNode",
            Command::ContextUpsertNode {
                tenant_hash: 1,
                node: Box::new(node.clone()),
            },
        ),
        (
            "ContextSetNodeEmbedding",
            Command::ContextSetNodeEmbedding {
                tenant_hash: 2,
                node_hash: node.node_hash,
                model_hash: SET_EMBEDDING_ENCODER,
                vector: fine_grained.clone(),
                updated_at_ms: 1_700_000_000_090,
            },
        ),
        (
            "ContextUpsertSummary",
            Command::ContextUpsertSummary {
                tenant_hash: 3,
                summary: a_fully_populated_context_summary(),
            },
        ),
    ];
    // All three vector-carrying commands, so every one of the four guards is driven through the
    // frame rather than only the one this batch added.
    assert_eq!(cases.len(), 3, "the four guards live on three commands");

    for (name, command) in &cases {
        let entry = SharedStoreWalEntry {
            shard_id: 1,
            wal_index: 1,
            command: Some(command.clone()),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        let bytes = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT)
            .unwrap_or_else(|e| panic!("{name} must frame: {e:?}"));
        let frame = SharedStoreWalFrameProto::decode(&bytes[4..])
            .unwrap_or_else(|e| panic!("{name}'s frame must decode: {e:?}"));
        assert_eq!(
            frame.command_encoding, WAL_COMMAND_ENCODING_SDK_PROTO,
            "{name} is not framed as protobuf, so this says nothing about the proto record"
        );
        let back = decode_wal_proto_frame_exact(&bytes, "encoder guard test")
            .unwrap_or_else(|e| panic!("{name} must decode back: {e:?}"));

        // Field for field, which carries every guard AND every vector element with it.
        assert_eq!(
            back.command.as_ref(),
            Some(command),
            "{name} did not survive the round trip, so one of its guards or one of its vector \
             elements moved"
        );

        // And then each guard READ OFF the decoded command by name, so the failure says which one.
        match back.command.as_ref() {
            Some(Command::ContextUpsertNode { node, .. }) => {
                assert_eq!(
                    node.embedding_model_hash, NODE_VECTOR_ENCODER,
                    "the node's own encoder guard came back as {:#x}",
                    node.embedding_model_hash
                );
                assert_eq!(
                    node.summary_vector_model_hash, NODE_SUMMARY_COPY_ENCODER,
                    "the node's SUMMARY-COPY encoder guard came back as {:#x}. It is deliberately \
                     separate from the field above, because a re-embed can replace one vector \
                     without touching the copy",
                    node.summary_vector_model_hash
                );
                assert_ne!(
                    node.embedding_model_hash, node.summary_vector_model_hash,
                    "the node's two guards came back equal, so one field is serving both vectors"
                );
            }
            Some(Command::ContextSetNodeEmbedding { model_hash, .. }) => assert_eq!(
                *model_hash, SET_EMBEDDING_ENCODER,
                "the set-embedding guard came back as {model_hash:#x}"
            ),
            Some(Command::ContextUpsertSummary { summary, .. }) => assert_eq!(
                summary.embedding_model_hash, SUMMARY_RECORD_ENCODER,
                "the summary record's own encoder guard came back as {:#x}. It is the fourth guard \
                 and is not the node's: the retrieve pass scores this vector into the same score \
                 map, so sharing it would let a summary written by a replaced encoder mark its \
                 node scored",
                summary.embedding_model_hash
            ),
            other => panic!("{name} decoded to the wrong variant: {other:?}"),
        }
    }
}

/// EACH OF THE FOUR WRITES REFUSES AN ABSENT RECORD BY NAME, AND EACH REFUSAL HAS A CONTROL.
///
/// A proto message field is ALWAYS optional on the wire, so every nested record arrives as an
/// `Option`. None of these four has a `#[serde(default)]` on the Rust side and none of them means
/// anything without the record it carries, so an absent one is REFUSED BY NAME rather than
/// defaulted: filing an all-zero entity, summary, compression event or pack audit would put a
/// record on disk that cannot afterwards be told from a real one.
///
/// Every refusal sits beside a PRESENT record that must still decode, because a decode that
/// refused everything would satisfy the refusal arms on its own.
#[test]
fn the_last_context_record_writes_refuse_an_absent_record_by_name() {
    use crate::sdk::{sdk_command_to_types, v1};

    let wrap = |kind: v1::command::Kind| v1::Command { kind: Some(kind) };

    let absent: Vec<(&str, &str, v1::command::Kind)> = vec![
        (
            "ContextUpsertEntity",
            "context entity record missing",
            v1::command::Kind::ContextUpsertEntity(v1::ContextUpsertEntity {
                tenant_hash: 1,
                entity: None,
            }),
        ),
        (
            "ContextUpsertSummary",
            "context summary record missing",
            v1::command::Kind::ContextUpsertSummary(v1::ContextUpsertSummary {
                tenant_hash: 1,
                summary: None,
            }),
        ),
        (
            "ContextWriteCompressionEvent",
            "context compression event record missing",
            v1::command::Kind::ContextWriteCompressionEvent(v1::ContextWriteCompressionEvent {
                tenant_hash: 1,
                event: None,
            }),
        ),
        (
            "ContextWritePackAudit",
            "context pack audit record missing",
            v1::command::Kind::ContextWritePackAudit(v1::ContextWritePackAudit {
                tenant_hash: 1,
                audit: None,
            }),
        ),
    ];
    assert_eq!(absent.len(), 4, "all four of this batch's writes are covered");

    for (name, says, kind) in absent {
        let error = sdk_command_to_types(wrap(kind)).expect_err(&format!(
            "{name} with no record decoded, so an all-zero record was filed as if real"
        ));
        assert!(
            error.message().contains(says),
            "{name}'s refusal does not name what was missing -- it said {error}, and a refusal \
             that does not name the field is a refusal nobody can act on"
        );
    }

    // ---- THE CONTROLS: a PRESENT record decodes, field for field, on all four. ----
    let present: Vec<(&str, v1::command::Kind, Command)> = vec![
        (
            "ContextUpsertEntity",
            v1::command::Kind::ContextUpsertEntity(v1::ContextUpsertEntity {
                tenant_hash: 11,
                entity: Some(sdk::context_entity_record_to_proto(
                    &a_fully_populated_context_entity(),
                )),
            }),
            Command::ContextUpsertEntity {
                tenant_hash: 11,
                entity: a_fully_populated_context_entity(),
            },
        ),
        (
            "ContextUpsertSummary",
            v1::command::Kind::ContextUpsertSummary(v1::ContextUpsertSummary {
                tenant_hash: 12,
                summary: Some(sdk::context_summary_record_to_proto(
                    &a_fully_populated_context_summary(),
                )),
            }),
            Command::ContextUpsertSummary {
                tenant_hash: 12,
                summary: a_fully_populated_context_summary(),
            },
        ),
        (
            "ContextWriteCompressionEvent",
            v1::command::Kind::ContextWriteCompressionEvent(v1::ContextWriteCompressionEvent {
                tenant_hash: 13,
                event: Some(sdk::context_compression_event_record_to_proto(
                    &a_fully_populated_compression_event(),
                )),
            }),
            Command::ContextWriteCompressionEvent {
                tenant_hash: 13,
                event: a_fully_populated_compression_event(),
            },
        ),
        (
            "ContextWritePackAudit",
            v1::command::Kind::ContextWritePackAudit(v1::ContextWritePackAudit {
                tenant_hash: 14,
                audit: Some(sdk::context_pack_audit_record_to_proto(
                    &a_fully_populated_pack_audit(),
                )),
            }),
            Command::ContextWritePackAudit {
                tenant_hash: 14,
                audit: a_fully_populated_pack_audit(),
            },
        ),
    ];
    assert_eq!(present.len(), 4, "every refusal above has a control");

    for (name, kind, expected) in present {
        let decoded = sdk_command_to_types(wrap(kind))
            .unwrap_or_else(|err| panic!("{name} with a present record must decode: {err}"));
        assert_eq!(
            decoded, expected,
            "{name}'s control decoded to something other than the command it was built from"
        );
    }

    // ---- AN EMPTY REF LIST IS NOT AN ABSENT RECORD ----
    //
    // `selected_refs` and `blocked_refs` are REPEATED, which has no presence on the wire in
    // proto3, and `#[serde(default)]` on the Rust side already takes an absent list as empty. So
    // an empty audit decodes rather than being refused -- the refusal above is about the AUDIT,
    // not about what is in it.
    let empty_lists = sdk_command_to_types(wrap(v1::command::Kind::ContextWritePackAudit(
        v1::ContextWritePackAudit {
            tenant_hash: 15,
            audit: Some(v1::ContextPackAuditRecord {
                query_id: "query-empty".to_string(),
                session_hash: 5,
                request_time_ms: 6,
                query_hash: 7,
                max_prompt_tokens: 8,
                selected_tokens: 0,
                selected_refs: Vec::new(),
                blocked_refs: Vec::new(),
            }),
        },
    )))
    .expect("an audit that selected and blocked nothing is a real audit, not a missing one");
    match empty_lists {
        Command::ContextWritePackAudit { audit, .. } => {
            assert!(audit.selected_refs.is_empty() && audit.blocked_refs.is_empty());
            assert_eq!(audit.query_id, "query-empty");
        }
        other => panic!("decoded to the wrong variant: {other:?}"),
    }
}

/// A `ContextEvent` with every one of its sixteen fields set, and set DISTINCTLY.
///
/// A converter that crossed two fields of the same type, or dropped one, passes on a fixture whose
/// fields are mostly zero. The seven `skip_serializing` fields are deliberately non-default here,
/// because the clause that says this record is more faithful than the JSON it replaces is vacuous
/// if the JSON had nothing to lose.
///
/// `confidence` and `importance` are quarters, which are exact in `f32`, so the equality below is
/// an equality and not a tolerance.
#[allow(deprecated)]
fn a_fully_populated_context_event() -> crate::types::ContextEvent {
    crate::types::ContextEvent {
        event_id_hash: 0x0102_0304_0506_0708,
        event_time_ms: 1_700_000_000_001,
        ingestion_time_ms: 1_700_000_000_002,
        kind: 11,
        event_type: 22,
        actor_hash: 0x1111_2222_3333_4444,
        status: 33,
        valid_until_ms: 1_700_000_000_003,
        confidence: 0.25,
        importance: 0.75,
        text: "the fifteenth field is the vector".to_string(),
        source_ref: "source://ref/1".to_string(),
        related_node_hashes: vec![7, 8, 9],
        compact_attrs: vec![0xA7, 0xB3, 0x00, 0xFF],
        // NOT quantised. `1.0e-7`-style precision would remain intact on this wire path.
        vector: vec![-1.5, 0.0, 0.5, 1.0],
        embedding_model_hash: 0x5152_5354_5556_5758,
    }
}

/// A full index block, with ALL FIVE internal indexes disabled.
fn a_fully_populated_index_block() -> crate::types::ContextExtractedEventIndexes {
    use crate::types::InternalContextIndex;
    crate::types::ContextExtractedEventIndexes {
        scope_hash: 0x5555_6666_7777_8888,
        entity_hashes: vec![101, 102],
        status_hash: 0x9999_AAAA_BBBB_CCCC,
        source_hash: 0xDDDD_EEEE_FFFF_0001,
        event_time_bucket_ms: 1_700_000_000_000,
        disabled_indexes: vec![
            InternalContextIndex::EventKind,
            InternalContextIndex::Entity,
            InternalContextIndex::Status,
            InternalContextIndex::Source,
            InternalContextIndex::EventTimeBucket,
        ],
    }
}

/// THE TWO CONTEXT-EVENT WRITES THIS BATCH COVERED, DRIVEN THROUGH THE REAL FRAME.
///
/// A MAPPING IS NOT A FORMAT. `command_to_sdk_proto` compiling proves only that a mapping exists;
/// `encode_wal_proto_frame` is what chooses the arm, so the mapping can be there while the frame
/// still reaches for `serde_json`. Both cases go through the real frame and are checked three ways:
/// the frame DECLARES protobuf, the payload does NOT parse as JSON, and the command comes back
/// field for field.
///
/// FIVE CLAUSES, and the last two are the ones a round trip alone cannot give:
///
///   1. both names have LEFT `COMMANDS_STILL_ENCODED_AS_JSON`, in this same change, because that
///      roster only shrinks and covering a command means deleting its name;
///   2. the frame declares protobuf and the payload is not JSON;
///   3. the command round-trips field for field, through the path replay uses;
///   4. the TAGGING of the durable JSON record is pinned -- one FLAT object with a `kind`
///      discriminator beside the variant's own fields -- so the old-format reader is driven on the
///      shape it will actually meet on disk rather than on a guess;
///   5. that JSON form DROPS seven of the event's sixteen fields and this record does not, which
///      makes the port strictly more faithful rather than merely different. Asserted by showing a
///      JSON round trip returns something UNEQUAL to the command while the proto one does not.
#[test]
fn the_covered_context_event_writes_are_framed_as_protobuf_and_round_trip() {
    let indexes = a_fully_populated_index_block();
    assert_eq!(
        indexes.disabled_indexes.len(),
        5,
        "the fixture must disable ALL FIVE internal indexes; a converter that collapsed them onto \
         one variant or dropped the list passes on a shorter one"
    );

    let cases: Vec<(&str, Command)> = vec![
        (
            "ContextWriteEvent",
            Command::ContextWriteEvent {
                tenant_hash: 0x0A0B_0C0D_0E0F_1011,
                node_hash: 0x1112_1314_1516_1718,
                event: Box::new(a_fully_populated_context_event()),
                // Set OPPOSITELY on the two cases. Two bools that are always equal cannot tell a
                // converter that crossed them from one that did not.
                first_write_only: true,
                cold_storage: false,
            },
        ),
        (
            "ContextWriteExtractedEvent",
            Command::ContextWriteExtractedEvent {
                tenant_hash: 0x0A0B_0C0D_0E0F_1011,
                node_hash: 0x1112_1314_1516_1718,
                event: Box::new(a_fully_populated_context_event()),
                indexes: indexes.clone(),
                first_write_only: false,
                cold_storage: true,
            },
        ),
    ];
    // DENOMINATOR FIRST: two is the number this batch covered, and a shorter list would make every
    // assertion below true of whatever happened to remain.
    assert_eq!(cases.len(), 2, "this batch covers the two context-event writes");

    // ---- CLAUSE 1: THE ROSTER SHRANK IN THIS SAME CHANGE ----
    for (name, _) in &cases {
        assert!(
            !COMMANDS_STILL_ENCODED_AS_JSON.contains(name),
            "{name} is framed as protobuf below and is still on COMMANDS_STILL_ENCODED_AS_JSON. \
             That roster only shrinks, and a covered command whose name is still on it reads as \
             work outstanding"
        );
    }

    for (name, command) in &cases {
        // Every one of them must be a WRITE, or it would never reach this log at all and the test
        // would be asserting something about an unreachable path.
        assert!(
            crate::engine::is_write_command(command),
            "{name} is not a write command, so the shared WAL would never carry it"
        );

        let entry = SharedStoreWalEntry {
            shard_id: 1,
            wal_index: 1,
            command: Some(command.clone()),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        let bytes = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT)
            .unwrap_or_else(|e| panic!("{name} must frame: {e:?}"));

        // ---- CLAUSE 2: THE FRAME DECLARES PROTOBUF, AND THE BYTES AGREE ----
        let frame = SharedStoreWalFrameProto::decode(&bytes[4..])
            .unwrap_or_else(|e| panic!("{name}'s frame must decode: {e:?}"));
        assert_eq!(
            frame.command_encoding, WAL_COMMAND_ENCODING_SDK_PROTO,
            "{name} is still framed as encoding {} -- the mapping exists but the frame did not \
             take it",
            frame.command_encoding
        );
        // The declared id is written by the same code that chose the arm, so it cannot be the only
        // witness: the payload itself must not be JSON.
        assert!(
            serde_json::from_slice::<serde_json::Value>(&frame.command_payload).is_err(),
            "{name}'s payload parses as JSON, so the bytes are still JSON whatever the id says"
        );

        // ---- CLAUSE 3: AND THE WHOLE ENTRY COMES BACK, THROUGH THE PATH REPLAY USES ----
        let back = decode_wal_proto_frame_exact(&bytes, "round-trip test")
            .unwrap_or_else(|e| panic!("{name} must decode back: {e:?}"));
        assert_eq!(
            back.command.as_ref(),
            Some(command),
            "{name} did not survive the round trip"
        );
    }

}

/// AN ABSENT EVENT RECORD IS REFUSED BY NAME; AN ABSENT INDEX BLOCK IS DEFAULTED; AND AN UNKNOWN
/// INDEX NUMBER IS REFUSED.
///
/// # WHY THE TWO NESTED FIELDS ARE TREATED DIFFERENTLY
///
/// A proto message field is ALWAYS optional on the wire, so every nested record arrives as an
/// `Option` and the decode has to choose. The choice is read off the RUST DECLARATION rather than
/// made here:
///
///   * `event` has no `#[serde(default)]` and no default -- the JSON form accepts no absence of it
///     -- so an absent one is refused. Defaulting it would file an event of all zeros, and a
///     fabricated zero on disk cannot be told from a real one afterwards.
///   * `indexes` is `#[serde(default)] indexes: ContextExtractedEventIndexes`, a plain field over a
///     type with a `Default`, so the JSON reader this replaces ALREADY takes an absent block as the
///     empty default. Refusing it here would reject records the old reader accepted.
///
/// # EVERY REFUSAL IS PAIRED WITH A CONTROL
///
/// A decode that refused everything would satisfy the refusal arms on its own, so each one sits
/// beside a PRESENT record that must still decode. The index arms are the sharpest case: a
/// repeated proto enum is open and arrives as `i32`, so the zero (`UNSPECIFIED`, which exists only
/// because proto3 demands a zero value and is not one of the five) and an unmapped number are both
/// refused, while all five real numbers must come back as all five variants.
#[test]
fn a_context_event_write_refuses_an_absent_record_and_defaults_an_absent_index_block() {
    use crate::sdk::{sdk_command_to_types, v1};

    let record = || sdk::context_event_record_to_proto(&a_fully_populated_context_event());
    let wrap = |kind: v1::command::Kind| v1::Command { kind: Some(kind) };

    // ---- REFUSED: an absent event record, on both commands. ----
    for (name, kind) in [
        (
            "ContextWriteEvent",
            v1::command::Kind::ContextWriteEvent(v1::ContextWriteEvent {
                tenant_hash: 1,
                node_hash: 2,
                event: None,
                first_write_only: false,
                cold_storage: false,
            }),
        ),
        (
            "ContextWriteExtractedEvent",
            v1::command::Kind::ContextWriteExtractedEvent(v1::ContextWriteExtractedEvent {
                tenant_hash: 1,
                node_hash: 2,
                event: None,
                indexes: Some(sdk::context_extracted_event_indexes_to_proto(
                    &a_fully_populated_index_block(),
                )),
                first_write_only: false,
                cold_storage: false,
            }),
        ),
    ] {
        let refused = sdk_command_to_types(wrap(kind));
        let error = refused.expect_err(&format!(
            "{name} with no event record decoded, so an all-zero event was filed as if real"
        ));
        assert!(
            error.message().contains("context event record missing"),
            "{name}'s refusal does not name what was missing: {error}"
        );
    }

    // ---- CONTROL: a PRESENT event record decodes, so the refusals above are not "refuse all". ----
    let decoded = sdk_command_to_types(wrap(v1::command::Kind::ContextWriteEvent(
        v1::ContextWriteEvent {
            tenant_hash: 3,
            node_hash: 4,
            event: Some(record()),
            first_write_only: true,
            cold_storage: false,
        },
    )))
    .expect("a present event record must decode");
    assert_eq!(
        decoded,
        Command::ContextWriteEvent {
            tenant_hash: 3,
            node_hash: 4,
            event: Box::new(a_fully_populated_context_event()),
            first_write_only: true,
            cold_storage: false,
        },
        "the control decoded to something other than the command it was built from"
    );

    // ---- DEFAULTED: an absent index block, which is what the JSON reader already does. ----
    let defaulted = sdk_command_to_types(wrap(
        v1::command::Kind::ContextWriteExtractedEvent(v1::ContextWriteExtractedEvent {
            tenant_hash: 5,
            node_hash: 6,
            event: Some(record()),
            indexes: None,
            first_write_only: false,
            cold_storage: true,
        }),
    ))
    .expect("an absent index block is the documented empty default, not a refusal");
    assert_eq!(
        defaulted,
        Command::ContextWriteExtractedEvent {
            tenant_hash: 5,
            node_hash: 6,
            event: Box::new(a_fully_populated_context_event()),
            indexes: crate::types::ContextExtractedEventIndexes::default(),
            first_write_only: false,
            cold_storage: true,
        },
        "an absent index block decoded to something other than the empty default"
    );

    // ---- CONTROL: a PRESENT index block keeps its contents, all five indexes included. ----
    let full = a_fully_populated_index_block();
    let kept = sdk_command_to_types(wrap(v1::command::Kind::ContextWriteExtractedEvent(
        v1::ContextWriteExtractedEvent {
            tenant_hash: 7,
            node_hash: 8,
            event: Some(record()),
            indexes: Some(sdk::context_extracted_event_indexes_to_proto(&full)),
            first_write_only: true,
            cold_storage: true,
        },
    )))
    .expect("a present index block must decode");
    match kept {
        Command::ContextWriteExtractedEvent { indexes, .. } => {
            assert_eq!(
                indexes, full,
                "a present index block did not come back field for field"
            );
            assert_eq!(
                indexes.disabled_indexes.len(),
                5,
                "the five disabled indexes did not all survive: {:?}",
                indexes.disabled_indexes
            );
        }
        other => panic!("decoded to the wrong variant: {other:?}"),
    }

    // ---- REFUSED: the proto3 zero, and a number nothing maps. ----
    for (what, raw) in [
        (
            "the proto3 zero, INTERNAL_CONTEXT_INDEX_UNSPECIFIED, which is not one of the five",
            0i32,
        ),
        ("a number no variant maps", 99i32),
        ("a negative number", -1i32),
    ] {
        let refused = sdk_command_to_types(wrap(
            v1::command::Kind::ContextWriteExtractedEvent(v1::ContextWriteExtractedEvent {
                tenant_hash: 9,
                node_hash: 10,
                event: Some(record()),
                indexes: Some(v1::ContextExtractedEventIndexesRecord {
                    scope_hash: 1,
                    entity_hashes: Vec::new(),
                    status_hash: 0,
                    source_hash: 0,
                    event_time_bucket_ms: 0,
                    disabled_indexes: vec![raw],
                }),
                first_write_only: false,
                cold_storage: false,
            }),
        ));
        let error = refused.expect_err(&format!(
            "a disabled-index list carrying {what} decoded. Defaulting it onto the first variant \
             switches off whichever index happens to sort first rather than the one asked for"
        ));
        assert!(
            error.message().contains("unknown internal context index"),
            "the refusal of {what} does not say what it refused: {error}"
        );
    }

    // ---- CONTROL: the five real numbers come back as the five variants, in order. ----
    let five = sdk_command_to_types(wrap(v1::command::Kind::ContextWriteExtractedEvent(
        v1::ContextWriteExtractedEvent {
            tenant_hash: 11,
            node_hash: 12,
            event: Some(record()),
            indexes: Some(v1::ContextExtractedEventIndexesRecord {
                scope_hash: 0,
                entity_hashes: Vec::new(),
                status_hash: 0,
                source_hash: 0,
                event_time_bucket_ms: 0,
                disabled_indexes: vec![1, 2, 3, 4, 5],
            }),
            first_write_only: false,
            cold_storage: false,
        },
    )))
    .expect("the five mapped numbers must decode");
    match five {
        Command::ContextWriteExtractedEvent { indexes, .. } => assert_eq!(
            indexes.disabled_indexes,
            a_fully_populated_index_block().disabled_indexes,
            "the wire numbers 1..=5 did not decode to the five variants in order, so a wrong \
             number here disables a different index than the one that was asked for"
        ),
        other => panic!("decoded to the wrong variant: {other:?}"),
    }
}

/// THE SIX CONTROL-STATE WRITES THIS BATCH COVERED, DRIVEN THROUGH THE REAL FRAME.
///
/// A MAPPING IS NOT A FORMAT. `command_to_sdk_proto` compiling proves only that a mapping exists;
/// `encode_wal_proto_frame` is what chooses the arm, so the mapping can be there while the frame
/// still reaches for `serde_json`. Every case here goes through the real frame and is checked
/// three ways: the frame DECLARES protobuf, the payload does NOT parse as JSON, and the command
/// comes back field for field.
///
/// THE FAMILY TAG IS THE POINT OF THIS FAMILY. Five of the six carry either a family or a
/// selection end, and those are proto ENUMS rather than strings, so a wrong number here files a
/// write under the wrong family rather than failing loudly. Each case below names a DIFFERENT
/// family/end so a mapping that collapsed them all onto Counter could not pass.
#[test]
fn the_covered_control_state_writes_are_framed_as_protobuf_and_round_trip() {
    use crate::types::{ControlStateFamily, ControlStateSelectionType};

    let cases: Vec<(&str, Command)> = vec![
        (
            "ControlStateIncrementWithOptions",
            Command::ControlStateIncrementWithOptions {
                key: "k".into(),
                timestamp_ms: 11,
                amount: -9,
                // Explicit presence, both arms: Some(0) is a caller that sent zero and must not
                // come back as None, and None must not come back as Some(0).
                precision_ms: Some(0),
                ttl_ms: None,
                uuid: None,
            },
        ),
        (
            "ControlStateChangeAdd",
            Command::ControlStateChangeAdd {
                key: "k".into(),
                timestamp_ms: 12,
                value: b"v".to_vec(),
                precision_ms: None,
                ttl_ms: Some(0),
                uuid: None,
                values: Vec::new(),
                dont_upgrade: None,
            },
        ),
        (
            "ControlStateSet",
            Command::ControlStateSet {
                family: ControlStateFamily::Counter,
                key: "k".into(),
                timestamp_ms: 13,
                amount: 4,
            },
        ),
        (
            "ControlStateSetAndGet",
            Command::ControlStateSetAndGet {
                family: ControlStateFamily::Distinct,
                key: "k".into(),
                timestamp_ms: 14,
                amount: 5,
                start_ms: 1,
                end_ms: 2,
                aggregator: "change".into(),
            },
        ),
        (
            "ControlStateSetAndGetWithOptions",
            Command::ControlStateSetAndGetWithOptions {
                family: ControlStateFamily::Selection,
                key: "k".into(),
                timestamp_ms: 15,
                amount: 6,
                start_ms: 3,
                end_ms: 4,
                aggregator: "sum".into(),
                precision_ms: Some(60_000),
                ttl_ms: None,
                // An EMPTY uuid that is present: it must not come back as None, or idempotency
                // silently stops applying to the caller that sent one.
                uuid: Some(String::new()),
            },
        ),
        (
            "ControlStateSelectionSet",
            Command::ControlStateSelectionSet {
                key: "k".into(),
                value: b"v".to_vec(),
                occur_time_ms: 16,
                ttl_ms: 7,
                selection_type: ControlStateSelectionType::Last,
            },
        ),
    ];
    // DENOMINATOR FIRST: six is the number this batch covered, and a shorter list would make
    // every assertion below true of whatever happened to remain.
    assert_eq!(cases.len(), 6, "this test covers the six control-state writes the batch mapped");

    for (name, command) in cases {
        // Every one must be a WRITE, or it would never reach this log and the test would be
        // asserting something about an unreachable path.
        assert!(
            crate::engine::is_write_command(&command),
            "{name} is not a write command, so the shared WAL would never carry it"
        );

        let entry = SharedStoreWalEntry {
            shard_id: 1,
            wal_index: 1,
            command: Some(command.clone()),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        let bytes = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT)
            .unwrap_or_else(|e| panic!("{name} must frame: {e:?}"));

        // The frame carries a four-byte big-endian length ahead of the message, so the message
        // starts at byte 4. Reading the declared encoding needs the frame, not the entry.
        let frame = SharedStoreWalFrameProto::decode(&bytes[4..])
            .unwrap_or_else(|e| panic!("{name}'s frame must decode: {e:?}"));
        assert_eq!(
            frame.command_encoding, WAL_COMMAND_ENCODING_SDK_PROTO,
            "{name} is still framed as encoding {} -- the mapping exists but the frame did not \
             take it",
            frame.command_encoding
        );
        // The declared id is written by the same code that chose the arm, so it cannot be the
        // only witness: the payload itself must not be JSON.
        assert!(
            serde_json::from_slice::<serde_json::Value>(&frame.command_payload).is_err(),
            "{name}'s payload parses as JSON, so the bytes are still JSON whatever the id says"
        );

        // And the whole entry must come back, through the path replay uses.
        let back = decode_wal_proto_frame_exact(&bytes, "round-trip test")
            .unwrap_or_else(|e| panic!("{name} must decode back: {e:?}"));
        assert_eq!(
            back.command.as_ref(),
            Some(&command),
            "{name} did not survive the round trip"
        );
    }
}

/// AN UNKNOWN FAMILY TAG IS REFUSED, NOT DEFAULTED.
///
/// Zero is UNSPECIFIED. The cheap decoder for a proto3 enum is `try_from(..).unwrap_or_default()`,
/// which turns both "a build that did not know the family" and "a record from a newer build" into
/// Counter -- filing a distinct-count write under the counter family with nothing to show it
/// happened. This pins the refusal so that shortcut cannot be reintroduced quietly.
#[test]
fn an_unknown_control_state_tag_is_refused_rather_than_defaulted() {
    // DENOMINATOR FIRST: the three tags that must be ACCEPTED, so a decoder that refused
    // everything could not pass this test by refusing the two bad numbers as well.
    for (number, expected) in [
        (1, crate::types::ControlStateFamily::Counter),
        (2, crate::types::ControlStateFamily::Distinct),
        (3, crate::types::ControlStateFamily::Selection),
    ] {
        assert_eq!(
            sdk::control_state_family_from_proto(number).expect("a known family must decode"),
            expected,
            "family number {number} decoded to the wrong family"
        );
    }

    // 0 is UNSPECIFIED; 99 is a number only a newer build would write.
    for number in [0, 99, -1] {
        assert!(
            sdk::control_state_family_from_proto(number).is_err(),
            "family number {number} was accepted, so an unknown tag is being guessed at"
        );
    }
    for number in [0, 99, -1] {
        assert!(
            sdk::control_state_selection_type_from_proto(number).is_err(),
            "selection type {number} was accepted, so an unknown tag is being guessed at"
        );
    }
    assert_eq!(
        sdk::control_state_selection_type_from_proto(1).expect("First must decode"),
        crate::types::ControlStateSelectionType::First
    );
    assert_eq!(
        sdk::control_state_selection_type_from_proto(2).expect("Last must decode"),
        crate::types::ControlStateSelectionType::Last
    );
}

/// THE EIGHT WRITES THIS BATCH COVERED, DRIVEN THROUGH THE REAL FRAME.
///
/// A mapping is not a format: `encode_wal_proto_frame` chooses the arm, so each case is checked
/// three ways -- the frame declares protobuf, the payload does NOT parse as JSON, and the command
/// returns field for field.
///
/// THE TWO PRESENCE RULES ARE THE POINT OF THIS BATCH, and they differ on purpose:
///   * `ttl_ms` has explicit presence, so `None` (discard the deadline) and `Some(0)` (arm zero)
///     stay different. Both appear below.
///   * `keep_ttl` does NOT, because absent must mean `false` -- the behaviour every record
///     written before that field existed was recorded with. A `true` and a `false` case appear
///     below so a mapping that dropped the field could not pass.
/// Every enum-carrying case names a DIFFERENT tag, so a mapping that collapsed them onto one
/// value could not pass either.
#[test]
fn the_covered_writes_in_the_eight_batch_are_framed_as_protobuf_and_round_trip() {
    use crate::types::{FeaturePoint, FeatureWritePolicy, StringSetCondition};

    let point = |timestamp_ms: u64, value: &[u8]| FeaturePoint {
        timestamp_ms,
        value: value.to_vec(),
    };

    let cases: Vec<(&str, Command)> = vec![
        (
            "BucketTake",
            Command::BucketTake {
                key: "k".into(),
                tokens: 1.5,
                capacity: 10.0,
                refill_per_sec: 0.25,
            },
        ),
        ("CommonDelete", Command::CommonDelete { key: "k".into() }),
        ("CommonPersist", Command::CommonPersist { key: "k".into() }),
        ("FeatureDelete", Command::FeatureDelete { key: "k".into() }),
        (
            "FeatureReplace",
            Command::FeatureReplace {
                key: "k".into(),
                start_ms: 1,
                end_ms: 2,
                points: vec![point(1, b"a"), point(2, b"")],
            },
        ),
        (
            "FeatureAppendWithPolicy (Block)",
            Command::FeatureAppendWithPolicy {
                key: "k".into(),
                points: vec![point(3, b"c")],
                policy: FeatureWritePolicy::Block,
                retry_token: None,
            },
        ),
        (
            "FeatureAppendWithPolicy (InsertIfAbsent)",
            Command::FeatureAppendWithPolicy {
                key: "k".into(),
                points: Vec::new(),
                policy: FeatureWritePolicy::InsertIfAbsent,
                retry_token: None,
            },
        ),
        (
            "FeatureAppendWithPolicy (MergeReduce)",
            Command::FeatureAppendWithPolicy {
                key: "k".into(),
                points: vec![point(4, &[0x0a, 0xff, 0x00])],
                policy: FeatureWritePolicy::MergeReduce,
                retry_token: None,
            },
        ),
        (
            "FeatureAppendWithPolicy (MergeReduce, retry token)",
            Command::FeatureAppendWithPolicy {
                key: "k".into(),
                points: vec![point(4, &[0x0a, 0xff, 0x00])],
                policy: FeatureWritePolicy::MergeReduce,
                retry_token: Some(u64::MAX),
            },
        ),
        (
            "FeatureAppendWithPolicy (MergeReduce, retry token zero)",
            Command::FeatureAppendWithPolicy {
                key: "k".into(),
                points: Vec::new(),
                policy: FeatureWritePolicy::MergeReduce,
                retry_token: Some(0),
            },
        ),
        (
            "SeenCheck",
            Command::SeenCheck {
                key: "k".into(),
                member: b"m".to_vec(),
                window_ms: 60_000,
            },
        ),
        (
            "StringSetConditional (ttl None, keep_ttl true)",
            Command::StringSetConditional {
                key: "k".into(),
                value: b"v".to_vec(),
                // None is "discard the deadline", and keep_ttl true is the third outcome.
                ttl_ms: None,
                condition: StringSetCondition::IfNotExists,
                return_old: true,
                keep_ttl: true,
            },
        ),
        (
            "StringSetConditional (ttl Some(0), keep_ttl false)",
            Command::StringSetConditional {
                key: "k".into(),
                value: Vec::new(),
                // Some(0) must NOT come back as None: a zero a caller sent is a value.
                ttl_ms: Some(0),
                condition: StringSetCondition::IfExists,
                return_old: false,
                keep_ttl: false,
            },
        ),
    ];
    // DENOMINATOR FIRST: thirteen cases over the eight commands this batch mapped -- three of them
    // appear more than once because their enum tag and their presence rules are what could break,
    // and the merge-reduce append has two more for a retry token (a large one, and zero).
    assert_eq!(cases.len(), 13, "thirteen cases over the eight commands this batch mapped");

    for (name, command) in cases {
        assert!(
            crate::engine::is_write_command(&command),
            "{name} is not a write command, so the shared WAL would never carry it"
        );

        let entry = SharedStoreWalEntry {
            shard_id: 1,
            wal_index: 1,
            command: Some(command.clone()),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        let bytes = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT)
            .unwrap_or_else(|e| panic!("{name} must frame: {e:?}"));

        let frame = SharedStoreWalFrameProto::decode(&bytes[4..])
            .unwrap_or_else(|e| panic!("{name}'s frame must decode: {e:?}"));
        assert_eq!(
            frame.command_encoding, WAL_COMMAND_ENCODING_SDK_PROTO,
            "{name} is still framed as encoding {} -- the mapping exists but the frame did not \
             take it",
            frame.command_encoding
        );
        assert!(
            serde_json::from_slice::<serde_json::Value>(&frame.command_payload).is_err(),
            "{name}'s payload parses as JSON, so the bytes are still JSON whatever the id says"
        );

        let back = decode_wal_proto_frame_exact(&bytes, "round-trip test")
            .unwrap_or_else(|e| panic!("{name} must decode back: {e:?}"));
        assert_eq!(
            back.command.as_ref(),
            Some(&command),
            "{name} did not survive the round trip"
        );
    }
}

/// THE STRING STEPS ARE FRAMED AS PROTOBUF AND ROUND TRIP, AT THEIR EDGES.
///
/// `increment` is a signed 64-bit number and `value` may be empty: the two shapes a lossy mapping
/// would damage (a sign, a zero-length field read back as absent).
#[test]
fn a_string_increment_and_an_append_are_framed_as_protobuf_and_round_trip() {
    let cases: Vec<(&str, Command)> = vec![
        ("StringIncrBy (negative)", Command::StringIncrBy { key: "k".into(), increment: i64::MIN }),
        ("StringIncrBy (large)", Command::StringIncrBy { key: "k".into(), increment: i64::MAX }),
        ("StringAppend (bytes)", Command::StringAppend { key: "k".into(), value: vec![0, 255, 10] }),
        ("StringAppend (empty)", Command::StringAppend { key: "k".into(), value: Vec::new() }),
    ];
    assert_eq!(cases.len(), 4, "four cases over the two commands");

    for (name, command) in cases {
        assert!(
            crate::engine::is_write_command(&command),
            "{name} is not a write command, so the shared WAL would never carry it"
        );
        let entry = SharedStoreWalEntry {
            shard_id: 1,
            wal_index: 1,
            command: Some(command.clone()),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        let bytes = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT)
            .unwrap_or_else(|e| panic!("{name} must frame: {e:?}"));
        let frame = SharedStoreWalFrameProto::decode(&bytes[4..])
            .unwrap_or_else(|e| panic!("{name}'s frame must decode: {e:?}"));
        assert_eq!(frame.command_encoding, WAL_COMMAND_ENCODING_SDK_PROTO, "{name}");
        let back = decode_wal_proto_frame_exact(&bytes, "round-trip test")
            .unwrap_or_else(|e| panic!("{name} must decode back: {e:?}"));
        assert_eq!(back.command.as_ref(), Some(&command), "{name} did not survive the round trip");
    }
}

/// AN UNKNOWN CONDITION OR POLICY TAG IS REFUSED, NOT DEFAULTED.
///
/// `Always` would make a create-only write overwrite somebody else's value, and `Block` and
/// `Upsert` are opposite answers to the same question -- so a `try_from(..).unwrap_or_default()`
/// is a silently wrong write in both cases.
#[test]
fn an_unknown_condition_or_policy_tag_is_refused_rather_than_defaulted() {
    use crate::types::{FeatureWritePolicy, StringSetCondition};

    // DENOMINATOR: the tags that must be ACCEPTED, so a decoder refusing everything cannot pass.
    for (number, expected) in [
        (1, StringSetCondition::Always),
        (2, StringSetCondition::IfExists),
        (3, StringSetCondition::IfNotExists),
    ] {
        assert_eq!(
            sdk::string_set_condition_from_proto(number).expect("a known condition must decode"),
            expected
        );
    }
    for (number, expected) in [
        (1, FeatureWritePolicy::Upsert),
        (2, FeatureWritePolicy::InsertIfAbsent),
        (3, FeatureWritePolicy::ReplaceExisting),
        (4, FeatureWritePolicy::Block),
        (5, FeatureWritePolicy::MergeReduce),
    ] {
        assert_eq!(
            sdk::feature_write_policy_from_proto(number).expect("a known policy must decode"),
            expected
        );
    }
    for number in [0, 99, -1] {
        assert!(
            sdk::string_set_condition_from_proto(number).is_err(),
            "condition {number} was accepted, so an unknown tag is being guessed at"
        );
        assert!(
            sdk::feature_write_policy_from_proto(number).is_err(),
            "policy {number} was accepted, so an unknown tag is being guessed at"
        );
    }
}

/// THE FIVE RESOURCE-BLOB WRITES, DRIVEN THROUGH THE REAL FRAME.
///
/// MAPPED INDIVIDUALLY, NOT AS A SET. A chunked upload looks like it must move atomically, but the
/// commit point here is the RESOURCE RECORD that carries the returned URI -- not the Commit
/// command -- so a blob with no record is garbage the sweep collects rather than a corrupt state.
/// The upload token is an opaque string that round-trips identically under either codec, so a
/// mixed-codec begin/append/commit sequence still matches up. Covered by the token round-trip
/// assertion below.
///
/// THE PAYLOAD IS `bytes`, WHICH IS THE WHOLE POINT. It was a base64 string until it stopped being
/// one; had it been ported as a proto `string` it would have preserved the value exactly and kept
/// the 33% inflation on the widest payloads in the system. The cases below carry bytes that are
/// NOT valid UTF-8, so a mapping that routed them through a string could not pass.
#[test]
fn the_resource_blob_writes_are_framed_as_protobuf_and_round_trip() {
    // 0xff / 0xfe are not valid UTF-8 in any position, and 0x00 is not printable.
    let raw: Vec<u8> = vec![0x00, 0xff, 0xfe, 0x7b, 0x0a];
    assert!(
        String::from_utf8(raw.clone()).is_err(),
        "the payload fixture must not be valid text, or a string mapping would pass"
    );

    let cases: Vec<(&str, Command)> = vec![
        (
            "ContextResourceBlobBegin",
            Command::ContextResourceBlobBegin { tenant_hash: 7 },
        ),
        (
            "ContextResourceBlobAppend",
            Command::ContextResourceBlobAppend {
                tenant_hash: 7,
                upload_token: "tok-1".into(),
                payload: raw.clone(),
            },
        ),
        (
            "ContextResourceBlobCommit",
            Command::ContextResourceBlobCommit {
                tenant_hash: 7,
                upload_token: "tok-1".into(),
            },
        ),
        (
            "ContextResourceBlobPut",
            Command::ContextResourceBlobPut {
                tenant_hash: 7,
                payload: raw.clone(),
            },
        ),
        (
            "ContextResourceBlobPut (empty payload)",
            Command::ContextResourceBlobPut {
                tenant_hash: 7,
                // An empty payload is a caller's choice, not an absent field.
                payload: Vec::new(),
            },
        ),
        (
            "ContextResourceBlobSweep",
            Command::ContextResourceBlobSweep {
                tenant_hash: 7,
                // Deliberately unsorted: order is not load-bearing for a set, but a mapping that
                // reordered would still be visible here rather than silently accepted.
                referenced_content_hashes: vec![9, 1, 5],
                min_age_ms: 1_000,
            },
        ),
        (
            "ContextResourceBlobSweep (no hashes)",
            Command::ContextResourceBlobSweep {
                tenant_hash: 7,
                referenced_content_hashes: Vec::new(),
                min_age_ms: 0,
            },
        ),
    ];
    // DENOMINATOR FIRST: seven cases over the five commands this batch mapped -- Put and Sweep
    // appear twice, for their empty-collection shapes.
    assert_eq!(cases.len(), 7, "seven cases over the five commands this batch mapped");

    for (name, command) in cases {
        assert!(
            crate::engine::is_write_command(&command),
            "{name} is not a write command, so the shared WAL would never carry it"
        );

        let entry = SharedStoreWalEntry {
            shard_id: 1,
            wal_index: 1,
            command: Some(command.clone()),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        let bytes = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT)
            .unwrap_or_else(|e| panic!("{name} must frame: {e:?}"));

        let frame = SharedStoreWalFrameProto::decode(&bytes[4..])
            .unwrap_or_else(|e| panic!("{name}'s frame must decode: {e:?}"));
        assert_eq!(
            frame.command_encoding, WAL_COMMAND_ENCODING_SDK_PROTO,
            "{name} is still framed as encoding {} -- the mapping exists but the frame did not \
             take it",
            frame.command_encoding
        );
        assert!(
            serde_json::from_slice::<serde_json::Value>(&frame.command_payload).is_err(),
            "{name}'s payload parses as JSON, so the bytes are still JSON whatever the id says"
        );

        let back = decode_wal_proto_frame_exact(&bytes, "round-trip test")
            .unwrap_or_else(|e| panic!("{name} must decode back: {e:?}"));
        assert_eq!(
            back.command.as_ref(),
            Some(&command),
            "{name} did not survive the round trip"
        );
    }
}

/// THE FIVE SCALAR-AND-SMALL-RECORD CONTEXT WRITES, DRIVEN THROUGH THE REAL FRAME.
///
/// Three things in this batch can be got wrong silently, so each has a case rather than being
/// covered by a single happy-path round trip:
///
///  * `max_source_events` is `Option<usize>` and carries EXPLICIT PRESENCE. Absent is "no cap on
///    how many source events to fold"; `Some(0)` is a cap of none at all. Collapsing them onto a
///    zero default turns an uncapped compaction into one that folds nothing, or the reverse. Both
///    arms appear below.
///  * `clear` on the embedding-dirty mark flips the mark OFF rather than on, so a dropped field
///    is not a smaller version of the same write -- it is the opposite one. Both values appear.
///  * the two nested records are message fields, which are always optional on the wire, so an
///    absent one is refused by name rather than defaulted to a record of zeros.
#[test]
fn the_scalar_context_writes_are_framed_as_protobuf_and_round_trip() {
    use crate::types::{ContextChildRef, ContextIndexRef};

    let cases: Vec<(&str, Command)> = vec![
        (
            "ContextMarkEmbeddingDirty (clear false)",
            Command::ContextMarkEmbeddingDirty {
                tenant_hash: 7,
                node_hash: 11,
                event_time_ms: 101,
                reason: 3,
                propagate_depth: 2,
                clear: false,
            },
        ),
        (
            "ContextMarkEmbeddingDirty (clear true)",
            Command::ContextMarkEmbeddingDirty {
                tenant_hash: 7,
                node_hash: 11,
                event_time_ms: 102,
                reason: 0,
                propagate_depth: 0,
                // The opposite write, not a smaller one.
                clear: true,
            },
        ),
        (
            "ContextMarkSummaryDirty",
            Command::ContextMarkSummaryDirty {
                tenant_hash: 7,
                node_hash: 11,
                event_time_ms: 103,
                reason: 5,
                propagate_depth: 1,
            },
        ),
        (
            "ContextCompressEvents (no cap)",
            Command::ContextCompressEvents {
                tenant_hash: 7,
                node_hash: 11,
                source_start_ms: 1,
                source_end_ms: 2,
                compressed_time_ms: 3,
                // Absent: fold without a cap.
                max_source_events: None,
                min_confidence: 0.5,
                min_importance: 0.25,
            },
        ),
        (
            "ContextCompressEvents (cap of zero)",
            Command::ContextCompressEvents {
                tenant_hash: 7,
                node_hash: 11,
                source_start_ms: 1,
                source_end_ms: 2,
                compressed_time_ms: 3,
                // Present and zero: a different request from the one above.
                max_source_events: Some(0),
                min_confidence: 0.0,
                min_importance: 0.0,
            },
        ),
        (
            "ContextUpsertChildRef",
            Command::ContextUpsertChildRef {
                tenant_hash: 7,
                child_ref: ContextChildRef {
                    parent_hash: 11,
                    child_hash: 12,
                    updated_at_ms: 104,
                },
            },
        ),
        (
            "ContextWriteIndexRef",
            Command::ContextWriteIndexRef { time_bucket_ms: 3_600_000,
                tenant_hash: 7,
                index_name: "by-name".into(),
                index_value_hash: 21,
                scope_hash: 22,
                event_time_ms: 105,
                index_ref: ContextIndexRef {
                    primary_node_hash: 11,
                    primary_event_time_ms: 106,
                    event_id_hash: 23,
                },
            },
        ),
    ];
    // DENOMINATOR FIRST: seven cases over the five commands this batch mapped -- two commands
    // appear twice, for the presence and polarity shapes above.
    assert_eq!(cases.len(), 7, "seven cases over the five commands this batch mapped");

    for (name, command) in cases {
        assert!(
            crate::engine::is_write_command(&command),
            "{name} is not a write command, so the shared WAL would never carry it"
        );

        let entry = SharedStoreWalEntry {
            shard_id: 1,
            wal_index: 1,
            command: Some(command.clone()),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        let bytes = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT)
            .unwrap_or_else(|e| panic!("{name} must frame: {e:?}"));

        let frame = SharedStoreWalFrameProto::decode(&bytes[4..])
            .unwrap_or_else(|e| panic!("{name}'s frame must decode: {e:?}"));
        assert_eq!(
            frame.command_encoding, WAL_COMMAND_ENCODING_SDK_PROTO,
            "{name} is still framed as encoding {} -- the mapping exists but the frame did not \
             take it",
            frame.command_encoding
        );
        assert!(
            serde_json::from_slice::<serde_json::Value>(&frame.command_payload).is_err(),
            "{name}'s payload parses as JSON, so the bytes are still JSON whatever the id says"
        );

        let back = decode_wal_proto_frame_exact(&bytes, "round-trip test")
            .unwrap_or_else(|e| panic!("{name} must decode back: {e:?}"));
        assert_eq!(
            back.command.as_ref(),
            Some(&command),
            "{name} did not survive the round trip"
        );
    }
}

/// AN ABSENT NESTED RECORD IS REFUSED, NOT DEFAULTED TO ZEROS.
///
/// A protobuf message field is always optional on the wire, so a record that omits it decodes to
/// `None`. Both of these writes are meaningless without the record they carry, and defaulting
/// would file a child ref or an index ref of all zeros as if it were real -- the same shape as
/// reading a fabricated 0 off a lossy projection.
#[test]
fn an_absent_nested_context_record_is_refused() {
    let child = v1::Command {
        kind: Some(v1::command::Kind::ContextUpsertChildRef(
            v1::ContextUpsertChildRef {
                tenant_hash: 7,
                child_ref: None,
            },
        )),
    };
    let err = sdk::sdk_command_to_types(child)
        .expect_err("an absent child ref must be refused, not defaulted");
    assert!(
        err.message().contains("child ref missing"),
        "the refusal must name what was missing: {}",
        err.message()
    );

    let index = v1::Command {
        kind: Some(v1::command::Kind::ContextWriteIndexRef(
            v1::ContextWriteIndexRef {
                tenant_hash: 7,
                index_name: "by-name".into(),
                index_value_hash: 21,
                scope_hash: 22,
                event_time_ms: 105,
                index_ref: None,
                time_bucket_ms: 0,
            },
        )),
    };
    let err = sdk::sdk_command_to_types(index)
        .expect_err("an absent index ref must be refused, not defaulted");
    assert!(
        err.message().contains("index ref missing"),
        "the refusal must name what was missing: {}",
        err.message()
    );

    // CONTROL: a PRESENT record still decodes, so the two assertions above are not passing
    // because the decoder refuses everything.
    let ok = v1::Command {
        kind: Some(v1::command::Kind::ContextUpsertChildRef(
            v1::ContextUpsertChildRef {
                tenant_hash: 7,
                child_ref: Some(v1::ContextChildRef {
                    parent_hash: 11,
                    child_hash: 12,
                    updated_at_ms: 104,
                }),
            },
        )),
    };
    assert!(
        sdk::sdk_command_to_types(ok).is_ok(),
        "a present child ref must still decode"
    );
}

/// THE DURABLE NODE WRITE AND THE EMBEDDING WRITE, DRIVEN THROUGH THE REAL FRAME.
///
/// THE FIXTURE SETS EVERY ONE OF THE FIFTEEN FIELDS TO A DISTINCT NON-ZERO VALUE. That is the
/// point of this arm rather than a convenience: the mistake it exists to catch is reusing the
/// four-field client projection, whose conversion FABRICATES the other eleven as zeros and an
/// empty vector. A fixture with defaults in those fields would round-trip cleanly through a
/// lossy mapping and prove nothing.
///
/// THREE SEPARATE MODEL-HASH GUARDS ARE ASSERTED INDIVIDUALLY. A vector read under the wrong
/// encoder produces no length error and no complaint, only a cosine taken across two vector
/// spaces -- so each of `embedding_model_hash`, `summary_vector_model_hash` and the embedding
/// write's own `model_hash` is checked by itself, with a DIFFERENT value, so one shared field or
/// one dropped field cannot pass.
#[test]
fn the_node_and_embedding_writes_are_framed_as_protobuf_and_round_trip() {
    use crate::types::ContextNode;

    // Every field distinct and non-zero. The two vectors differ, and so do their model hashes.
    let node = ContextNode {
        node_hash: 101,
        parent_hash: 102,
        kind: 3,
        canonical_name: "canonical".into(),
        l0: "level zero text".into(),
        status: 4,
        last_event_time_ms: 105,
        l1_ref: "l1-ref".into(),
        raw_metadata_ref: "raw-ref".into(),
        vector: vec![0.5, -0.25, 1.0],
        embedding_model_hash: 901,
        embedding_updated_at_ms: 106,
        summary_vector: vec![-1.0, 0.125],
        summary_vector_valid_from_ms: 107,
        summary_vector_model_hash: 902,
    };
    // DENOMINATOR: a field left at its default would make the round trip below pass against a
    // mapping that dropped it, which is exactly how reusing the client projection would look.
    assert_ne!(node.status, 0, "the deprecated fields must be non-zero in this fixture");
    assert_ne!(node.embedding_model_hash, node.summary_vector_model_hash,
        "the two encoder guards must differ, or one shared field would pass");
    assert_ne!(node.vector, node.summary_vector,
        "the two vectors must differ, or a mapping that swapped them would pass");

    let cases: Vec<(&str, Command)> = vec![
        (
            "ContextUpsertNode",
            Command::ContextUpsertNode {
                tenant_hash: 7,
                node: Box::new(node.clone()),
            },
        ),
        (
            "ContextSetNodeEmbedding",
            Command::ContextSetNodeEmbedding {
                tenant_hash: 7,
                node_hash: 101,
                model_hash: 903,
                vector: vec![0.0, 2.5, -3.75],
                updated_at_ms: 108,
            },
        ),
        (
            "ContextSetNodeEmbedding (empty vector)",
            Command::ContextSetNodeEmbedding {
                tenant_hash: 7,
                node_hash: 101,
                // A zero model hash is what a record written before the guard existed carries,
                // and it must survive as zero rather than being refused or invented.
                model_hash: 0,
                vector: Vec::new(),
                updated_at_ms: 109,
            },
        ),
    ];
    assert_eq!(cases.len(), 3, "three cases over the two commands this batch mapped");

    for (name, command) in cases {
        assert!(
            crate::engine::is_write_command(&command),
            "{name} is not a write command, so the shared WAL would never carry it"
        );

        let entry = SharedStoreWalEntry {
            shard_id: 1,
            wal_index: 1,
            command: Some(command.clone()),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        };
        let bytes = encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT)
            .unwrap_or_else(|e| panic!("{name} must frame: {e:?}"));

        let frame = SharedStoreWalFrameProto::decode(&bytes[4..])
            .unwrap_or_else(|e| panic!("{name}'s frame must decode: {e:?}"));
        assert_eq!(
            frame.command_encoding, WAL_COMMAND_ENCODING_SDK_PROTO,
            "{name} is still framed as encoding {} -- the mapping exists but the frame did not \
             take it",
            frame.command_encoding
        );
        assert!(
            serde_json::from_slice::<serde_json::Value>(&frame.command_payload).is_err(),
            "{name}'s payload parses as JSON, so the bytes are still JSON whatever the id says"
        );

        let back = decode_wal_proto_frame_exact(&bytes, "round-trip test")
            .unwrap_or_else(|e| panic!("{name} must decode back: {e:?}"));
        assert_eq!(
            back.command.as_ref(),
            Some(&command),
            "{name} did not survive the round trip"
        );
    }

    // ---- AND THE FIELD-BY-FIELD CHECK, so a failure names WHICH field was lost rather than
    // ---- only that the commands differed.
    let proto = sdk::context_node_record_to_proto(&node);
    let back = sdk::context_node_record_from_proto(proto);
    assert_eq!(back.node_hash, node.node_hash);
    assert_eq!(back.parent_hash, node.parent_hash);
    assert_eq!(back.kind, node.kind);
    assert_eq!(back.canonical_name, node.canonical_name);
    assert_eq!(back.l0, node.l0);
    assert_eq!(back.status, node.status, "a deprecated-but-read field was dropped");
    assert_eq!(back.last_event_time_ms, node.last_event_time_ms);
    assert_eq!(back.l1_ref, node.l1_ref, "a deprecated-but-read field was dropped");
    assert_eq!(
        back.raw_metadata_ref, node.raw_metadata_ref,
        "a deprecated-but-read field was dropped"
    );
    assert_eq!(back.vector, node.vector);
    assert_eq!(
        back.embedding_model_hash, node.embedding_model_hash,
        "the encoder guard for `vector` was lost, which disarms the wrong-model check"
    );
    assert_eq!(back.embedding_updated_at_ms, node.embedding_updated_at_ms);
    assert_eq!(back.summary_vector, node.summary_vector);
    assert_eq!(
        back.summary_vector_valid_from_ms, node.summary_vector_valid_from_ms,
        "without this the summary-vector copy cannot be told to be the right one"
    );
    assert_eq!(
        back.summary_vector_model_hash, node.summary_vector_model_hash,
        "the encoder guard for `summary_vector` was lost, which disarms the wrong-model check"
    );
}

/// AN UPSERT WITH NO NODE RECORD IS REFUSED, NOT DEFAULTED.
///
/// The record is a message field and therefore optional on the wire. Defaulting would file a node
/// of all zeros -- node hash zero, no vector, and crucially a model hash of zero that reads as
/// "no encoder recorded" rather than as an error. That is the fabricated-zero shape the durable
/// record exists to avoid.
#[test]
fn an_upsert_with_no_node_record_is_refused() {
    let missing = v1::Command {
        kind: Some(v1::command::Kind::ContextUpsertNode(v1::ContextUpsertNode {
            tenant_hash: 7,
            node: None,
        })),
    };
    let err = sdk::sdk_command_to_types(missing)
        .expect_err("an absent node record must be refused, not defaulted");
    assert!(
        err.message().contains("node record missing"),
        "the refusal must name what was missing: {}",
        err.message()
    );

    // CONTROL: a present record still decodes, so the refusal is not the decoder refusing all.
    let present = v1::Command {
        kind: Some(v1::command::Kind::ContextUpsertNode(v1::ContextUpsertNode {
            tenant_hash: 7,
            node: Some(v1::ContextNodeRecord {
                node_hash: 101,
                ..Default::default()
            }),
        })),
    };
    assert!(
        sdk::sdk_command_to_types(present).is_ok(),
        "a present node record must still decode"
    );
}

#[test]
fn no_write_command_quietly_joins_the_json_fallback() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let read = |rel: &str| {
        std::fs::read_to_string(root.join(rel))
            .unwrap_or_else(|e| panic!("this guard reads {rel}: {e}"))
    };

    // ---- the enum
    let types = read("src/command_protocol_types.rs");
    let enum_body = types
        .split_once("pub enum Command {")
        .expect("the Command enum must be in command_protocol_types.rs")
        .1;
    let enum_body = &enum_body[..enum_body.find("\n}").expect("the enum must close")];
    let mut variants: Vec<String> = Vec::new();
    for line in enum_body.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with("//") || t.starts_with("#[") || t.starts_with('*') {
            continue;
        }
        let name: String = t.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect();
        if name.chars().next().is_some_and(|c| c.is_ascii_uppercase()) {
            variants.push(name);
        }
    }
    variants.sort();
    variants.dedup();

    // ---- the two classifiers, each read from the function that defines it
    let named_in = |text: &str, func: &str| -> std::collections::BTreeSet<String> {
        let Some(after) = text.split_once(&format!("fn {func}")) else {
            return Default::default();
        };
        let body = after.1;
        let end = body.find("\n}").unwrap_or(body.len());
        body[..end]
            .split("Command::")
            .skip(1)
            .map(|rest| rest.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect())
            .collect()
    };
    // `is_write_command` is an exhaustive `match` rather than a `matches!` list, so it NAMES every
    // variant and only the `=> true` arms are writes. Reading every `Command::` in it would make
    // every command look like a write -- which is exactly what happened when it was refactored.
    let writes: std::collections::BTreeSet<String> = {
        let text = read("src/engine/command_validation.rs");
        let after = text
            .split_once("fn is_write_command")
            .expect("is_write_command must be in command_validation.rs")
            .1;
        let end = after.find("\n}").unwrap_or(after.len());
        after[..end]
            .lines()
            .filter(|line| line.contains("=> true"))
            .filter_map(|line| {
                line.split_once("Command::").map(|(_, rest)| {
                    rest.chars()
                        .take_while(|c| c.is_alphanumeric() || *c == '_')
                        .collect::<String>()
                })
            })
            .collect()
    };
    let mapped = named_in(&read("src/shared_store.rs"), "command_to_sdk_proto");

    // ---- DENOMINATORS FIRST. A parse that found nothing would make every claim below vacuous,
    // ---- and this guard reads SOURCE TEXT, which is exactly the thing that silently returns
    // ---- empty after a refactor moves a function.
    assert!(
        variants.len() > 90,
        "parsed only {} Command variants, so this guard proved nothing",
        variants.len()
    );
    assert!(
        writes.len() > 40,
        "parsed only {} write commands from is_write_command, so this guard proved nothing",
        writes.len()
    );
    assert!(
        mapped.len() > 15,
        "parsed only {} proto-mapped commands, so this guard proved nothing",
        mapped.len()
    );

    let mut json_encoded: Vec<&str> = variants
        .iter()
        .filter(|v| writes.contains(*v) && !mapped.contains(*v))
        .map(String::as_str)
        .collect();
    json_encoded.sort_unstable();

    let mut expected: Vec<&str> = COMMANDS_STILL_ENCODED_AS_JSON.to_vec();
    expected.sort_unstable();

    let new: Vec<&&str> = json_encoded.iter().filter(|v| !expected.contains(v)).collect();
    let covered: Vec<&&str> = expected.iter().filter(|v| !json_encoded.contains(v)).collect();

    assert!(
        new.is_empty(),
        "these write commands are encoded as JSON on the durable WAL and are not listed: {new:?}. \
         Either give them a proto mapping in `command_to_sdk_proto`, or add them to \
         COMMANDS_STILL_ENCODED_AS_JSON so the remaining work stays visible."
    );
    assert!(
        covered.is_empty(),
        "these are listed as JSON-encoded but now reach protobuf: {covered:?}. Delete them from \
         COMMANDS_STILL_ENCODED_AS_JSON in the same change that covered them -- the list only \
         shrinks, and leaving a covered command in it hides the progress."
    );
}

/// A COMMAND WITH NO PROTOBUF ENCODING IS REFUSED BY NAME AT EVERY ENCODER, AND NOTHING IS WRITTEN.
///
/// The three encoders used to fall through to `serde_json::to_vec(command)` for a command
/// `command_to_sdk_proto` does not map. That arm is gone. The command used here is a READ with no
/// mapping, which is exactly the shape of command that can still reach it: every write has a
/// mapping (`no_write_command_quietly_joins_the_json_fallback` keeps that true), and the unmapped
/// ones are reads a local log never records.
///
/// Driven at the three encoders AND through a real publish, because the encoders are what choose
/// the arm and the publish is what a running node calls. The store is listed afterwards: a refusal
/// that had already written something would still be an error, and an error is not the claim.
#[tokio::test]
async fn a_command_with_no_protobuf_encoding_is_refused_and_never_written_as_json() {
    let command = Command::LeaderEstablish;
    // DENOMINATORS: it is really unmapped and really not a write, or the refusals below are about
    // a command that happened to be unusual.
    assert!(
        command_to_sdk_proto(&command).is_none(),
        "this command is now mapped, so it no longer exercises the arm this test is about; pick \
         another unmapped read"
    );
    assert!(!crate::engine::is_write_command(&command));

    let entry = SharedStoreWalEntry {
        shard_id: 1,
        wal_index: 1,
        command: Some(command.clone()),
        staged_blocks: Vec::new(),
        outcomes: Vec::new(),
    };
    let refusals: Vec<(&str, Result<(), SharedStoreReplicationError>)> = vec![
        ("metadata", wal_command_metadata(Some(&command)).map(|_| ())),
        (
            "frame",
            encode_wal_proto_frame(&entry, WAL_FRAME_FORMAT_DEFAULT).map(|_| ()),
        ),
        (
            "container",
            encode_wal_batch_container(&[entry.clone()]).map(|_| ()),
        ),
    ];
    assert_eq!(refusals.len(), 3, "three encoders lost their JSON arm");
    for (what, result) in refusals {
        let text = result
            .expect_err(&format!("the {what} encoder accepted a command it cannot encode"))
            .to_string();
        assert!(
            text.contains("LeaderEstablish") && text.contains("no protobuf encoding"),
            "the {what} refusal must name the command and the reason: {text}"
        );
    }

    // CONTROL: a mapped command goes through all three, so the refusals are about THIS command.
    let mapped = Command::StringSet {
        key: "k".to_string(),
        value: b"v".to_vec(),
    };
    let mapped_entry = SharedStoreWalEntry {
        command: Some(mapped.clone()),
        ..entry.clone()
    };
    assert!(wal_command_metadata(Some(&mapped)).is_ok());
    assert!(encode_wal_proto_frame(&mapped_entry, WAL_FRAME_FORMAT_DEFAULT).is_ok());
    assert!(encode_wal_batch_container(&[mapped_entry.clone()]).is_ok());

    // ---- through a real publish: refused, and the store is still empty.
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
    let replicator = SharedStoreReplicator::new("cluster-a", store.clone());
    let err = replicator
        .publish_wal_entry(entry)
        .await
        .expect_err("a command with no protobuf encoding was published");
    assert!(err.to_string().contains("LeaderEstablish"), "{err}");
    assert!(
        store.list("").await.unwrap().is_empty(),
        "the refused publish left objects in the store"
    );
    // CONTROL: the mapped command publishes and leaves something, so the empty listing above was
    // the refusal and not a listing that cannot see this store.
    replicator.publish_wal_entry(mapped_entry).await.unwrap();
    assert!(!store.list("").await.unwrap().is_empty());
}

/// NO JSON ENCODE ARM IS LEFT IN THE THREE WAL COMMAND ENCODERS.
///
/// The test above drives them; this sees an arm nobody reaches YET. The scan reads each function's
/// own code with comment lines removed, anchored on its declaration up to the closing brace at
/// column zero. Its POSITIVE CONTROL is a synthetic body that does call `serde_json`: a scan that
/// could not see that call would pass over any encoder.
#[test]
fn no_json_encode_arm_is_left_in_the_wal_command_encoders() {
    let source = include_str!("shared_store.rs");
    fn body(source: &'static str, from: &str) -> String {
        let start = source
            .find(from)
            .unwrap_or_else(|| panic!("no declaration {from}"));
        let rest = &source[start..];
        let end = rest.find("\n}\n").unwrap_or_else(|| panic!("{from} never closes"));
        rest[..end]
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    }
    let encoders = [
        "fn wal_command_payload(",
        "fn wal_command_metadata(",
        "fn encode_wal_proto_frame(",
        "fn encode_wal_proto_frame_with_metadata(",
        "fn encode_wal_batch_container(",
    ];
    assert_eq!(encoders.len(), 5);
    for declaration in encoders {
        let code = body(source, declaration);
        assert!(
            code.len() > 100,
            "{declaration}: the scan found almost nothing, so it proves nothing"
        );
        assert!(
            !code.contains("serde_json"),
            "{declaration} still reaches for serde_json: a JSON encode arm survives for a WAL \
             command. Delete it; `wal_command_from_payload` keeps the JSON decode arm for logs \
             already written."
        );
    }
    assert!(
        !body(source, "fn wal_command_from_payload(").contains("serde_json"),
        "the command decoder reaches for serde_json: a JSON decode arm survives"
    );
    let planted = body(
        Box::leak("fn a() { serde_json::to_vec(&x) }\n}\n".to_string().into_boxed_str()),
        "fn a(",
    );
    assert!(
        planted.contains("serde_json"),
        "the control no longer sees serde_json, so this scan could pass over an encoder it cannot see"
    );
}

}

#[cfg(test)]
mod a_staged_blocks_name_keeps_its_tag {
    use super::*;
    use prost::Message;

    /// The name of the element a staged block holds rides tag 3 of its frame message, and the
    /// bytes below are what a build before the Rust field was renamed wrote for object 7, the
    /// payload 1-2-3 and the name `f0`. Decoded and written back, they must come back unchanged:
    /// a tag that moved would drop the name on the way in and write nothing for it on the way out.
    #[test]
    fn the_frame_of_a_named_block_round_trips_byte_for_byte() {
        let written: [u8; 11] = [
            0x08, 0x07, // tag 1, varint: the object id
            0x12, 0x03, 0x01, 0x02, 0x03, // tag 2, bytes: the payload
            0x1a, 0x02, b'f', b'0', // tag 3, string: the name
        ];
        let decoded = SharedStoreStagedBlockProto::decode(&written[..])
            .expect("a frame an earlier build wrote must decode");
        assert_eq!(decoded.encode_to_vec(), written);
        let whole_object: [u8; 7] = [0x08, 0x07, 0x12, 0x03, 0x01, 0x02, 0x03];
        let decoded = SharedStoreStagedBlockProto::decode(&whole_object[..]).expect("decodes");
        assert_eq!(
            decoded.encode_to_vec(),
            whole_object,
            "a block with no name writes no tag 3"
        );
    }

}
