// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! DURABLE LOGS: NAMED, APPEND-ONLY, ON MATRIXOBJECT OR LOCAL FILES.
//!
//! Every durable byte family of a shard (the WAL, the index log, one log per slab) is meant to
//! open through here by name, on the one store its node's mode allows (see [`resolve_log_root`]):
//!
//! * SHARED-STORE mode (the default): `matrixobject://host:port[/bucket]`, a MatrixObject
//!   cluster, and nothing else;
//! * LOCAL (raft) mode: `file:///path`, local files written `O_SYNC` and fenced by `flock` plus a
//!   data compare, and nothing else.
//!
//! Two things, top to bottom:
//!
//! * [`DurableLogs`] -- every log under one root: open or delete one by name, and the
//!   single-writer fence.
//! * [`DurableLog`] -- one log. A record's id is its BYTE OFFSET. `append_parts` frames a record
//!   into a buffer; `commit` is the durability barrier; `truncate_before` raises a mark and whole
//!   sealed segments are deleted later, behind age and distance gates. The bytes are the 128 KiB
//!   block layout of [`crate::stream_format`]. A log is stored as SEGMENTS; the newest segment's
//!   header lists every live and obsolete earlier one, so there is no separate manifest.
//!
//! Under both sits [`SegmentStorage`], the place segments are kept: [`FileSegments`] or
//! [`ObjectSegments`].
//!
//! NOT WIRED YET. Nothing in the engine opens a log here; the byte families move one per change.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use prost::Message;
use temporalstore_snapshot::object_store::{MatrixObjectHttpStore, ObjectStore, ObjectStoreError};

use crate::stream_format::{
    footer_bytes, header_block, read_varint32, record_header, stream_crc, BlobHeader, BlobInfo,
    BlockFooter, BLOCK_SIZE, FOOTER_SIZE, MAGIC, PROTO_HEADER_SIZE, VERSION,
};

#[path = "durable_log_buffer.rs"]
mod pending_buffer;
use pending_buffer::PendingBytes;





/// The largest fence a store accepts. A fence is a small owner record, not data.
pub const FENCE_MAX_BYTES: usize = 4096;

/// What a log write or read can fail with.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LogError {
    #[error("io error on {what}: {detail}")]
    Io { what: String, detail: String },
    /// The fence no longer holds the bytes this writer was opened with: another owner took it.
    /// The log is stale; nothing more is written through it.
    #[error("fence {name} rejected the operation: {detail}")]
    Fenced { name: String, detail: String },
    #[error("corrupt log {what}: {detail}")]
    Corrupt { what: String, detail: String },
    #[error("offset {offset} is outside the readable range {first}..{end}")]
    OutOfRange { offset: u64, first: u64, end: u64 },
    #[error("the log is closed")]
    Closed,
    #[error("the log is stale and accepts no more writes")]
    Stale,
    #[error("the log was opened read-only")]
    ReadOnly,
    #[error("unsupported log root {0}")]
    UnsupportedRoot(String),
}

pub type LogResult<T> = Result<T, LogError>;

/// The single-writer fence. An empty `name` means "no fence", exactly as an empty condition.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogFence {
    pub name: String,
    pub data: Vec<u8>,
}

/// The tunables of one log, with their defaults.
#[derive(Debug, Clone)]
pub struct LogOptions {
    pub read_only: bool,
    /// Written into every block footer: which writer produced the block.
    pub writer_token: Vec<u8>,
    /// A segment is sealed and the next one started before it would pass this size.
    pub max_segment_bytes: u64,
    /// A sealed segment is deleted only once it is at least this old ...
    pub reclaim_min_age: Duration,
    /// ... and the truncation mark is at least this far past its end.
    pub reclaim_min_gap: u64,
    /// Buffered records are flushed this often (`None` disables the periodic timer).
    pub flush_interval: Option<Duration>,
    /// An append schedules a flush once the first record-delimited prefix reaches this size.
    pub flush_batch_bytes: usize,
}

impl Default for LogOptions {
    fn default() -> Self {
        Self {
            read_only: false,
            writer_token: Vec::new(),
            max_segment_bytes: 1 << 30,
            reclaim_min_age: Duration::from_secs(24 * 3600),
            reclaim_min_gap: 10 << 30,
            flush_interval: Some(Duration::from_millis(2)),
            flush_batch_bytes: 512 * 1024,
        }
    }
}

/// A log's sizes. `first_live_offset` is the truncation mark.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LogStats {
    pub first_live_offset: u64,
    pub usage_bytes: u64,
    pub length: u64,
    pub durable_length: u64,
}

/// Every durable log under one root, on the store the root's uri names.
pub struct DurableLogs {
    storage: Arc<SegmentStorage>,
}

impl DurableLogs {
    /// Use an explicitly configured shared backend with the existing segment and log code.
    /// This does not change environment selection or the local Raft storage path.
    pub fn with_shared_object_store(store: Arc<dyn ObjectStore>, prefix: &str) -> Self {
        Self::new(SegmentStorage::SharedObject(ObjectSegments::new(store, prefix)))
    }

    pub fn new(storage: SegmentStorage) -> Self {
        Self { storage: Arc::new(storage) }
    }

    /// The logs under the root a uri names (see [`LogRoot`]).
    pub fn open(root: &str) -> LogResult<Self> {
        let storage = match LogRoot::parse(root)? {
            LogRoot::LocalFile(path) => SegmentStorage::Files(FileSegments::new(path)),
            LogRoot::MatrixObject(uri) => {
                let store = MatrixObjectHttpStore::new(&uri).map_err(|error| LogError::Io {
                    what: uri.clone(),
                    detail: error.to_string(),
                })?;
                SegmentStorage::MatrixObject(ObjectSegments::new(Arc::new(store) as Arc<dyn ObjectStore>, ""))
            }
        };
        Ok(Self::new(storage))
    }

    pub fn storage(&self) -> &SegmentStorage {
        &self.storage
    }

    /// Install `data` as the fence `name` iff it currently holds `expected` (or nothing).
    pub fn set_fence(&self, expected: &LogFence, name: &str, data: &[u8]) -> LogResult<()> {
        self.storage.set_fence(expected, name, data)
    }

    pub fn get_fence(&self, name: &str) -> LogResult<Option<Vec<u8>>> {
        self.storage.get_fence(name)
    }

    /// Open (and, for a writer, load and continue) the log `name`, a directory-like name ending
    /// in `/`. A writer seals the previous tail segment and starts a new one, every time.
    pub fn open_log(&self, fence: &LogFence, name: &str, options: LogOptions) -> LogResult<Arc<DurableLog>> {
        open_log(Arc::clone(&self.storage), fence.clone(), name.to_string(), options)
    }

    /// Delete every segment of the log `name`, under the fence. A segment already gone is fine.
    /// Copy every installed segment of the log `from` into `target` under `to`, byte for byte, and
    /// answer how many bytes were copied. Ids are logical offsets, so a copy keeps every id: a log
    /// opened at `to` reads the same records at the same ids, and a writer opened there continues
    /// after them. The copy may be to another store (files to objects, or back). `fence` must be
    /// the fence for `to`. A source still being written is copied up to the length it has now; an
    /// unfinished record at its end is a torn tail like any other, which opening `to` ends.
    pub fn copy_log_to(&self, from: &str, target: &DurableLogs, fence: &LogFence, to: &str) -> LogResult<u64> {
        let mut ids = Vec::new();
        for name in self.storage().list(from)? {
            if let Some((id, false)) = parse_segment(&name) {
                ids.push(id);
            }
        }
        ids.sort_unstable();
        let mut copied = 0_u64;
        for id in ids {
            let source = format!("{from}{}", segment_name(id));
            let destination = format!("{to}{}", segment_name(id));
            let length = self.storage().len(&source)?;
            let first = length.min(COPY_CHUNK_BYTES);
            let head = self.storage().read(&source, 0, first as usize)?;
            target.storage().install(fence, &destination, &head)?;
            let mut at = first;
            while at < length {
                let take = (length - at).min(COPY_CHUNK_BYTES);
                let chunk = self.storage().read(&source, at, take as usize)?;
                target.storage().append(&destination, &chunk)?;
                at += take;
            }
            // As a load does: a seal that is refused does not stop the copy; a lost fence does.
            if let Err(error) = target.storage().seal(fence, &destination) {
                if matches!(error, LogError::Fenced { .. }) {
                    return Err(error);
                }
            }
            copied += length;
        }
        Ok(copied)
    }

    pub fn delete_log(&self, fence: &LogFence, name: &str) -> LogResult<()> {
        for segment in self.storage.list(name)? {
            self.storage.delete(fence, &format!("{name}{segment}"))?;
        }
        Ok(())
    }
}

/// The names a shard's logs take under a volume root, one per byte family.
pub struct ShardLogNames {
    prefix: String,
}

impl ShardLogNames {
    pub fn new(shard_id: u64) -> Self {
        Self { prefix: format!("shard-{shard_id:020}") }
    }
    pub fn fence(&self) -> String {
        format!("{}-fence", self.prefix)
    }
    pub fn wal(&self) -> String {
        format!("{}-wal/", self.prefix)
    }
    pub fn index(&self) -> String {
        format!("{}-index/", self.prefix)
    }
    pub fn slab(&self, slab_id: u64) -> String {
        format!("{}-slab{slab_id}/", self.prefix)
    }
}

/// A parsed log root: local files or MatrixObject.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogRoot {
    LocalFile(std::path::PathBuf),
    MatrixObject(String),
}

impl LogRoot {
    pub fn parse(root: &str) -> LogResult<Self> {
        if let Some(path) = root.strip_prefix("file://") {
            return Ok(Self::LocalFile(path.into()));
        }
        if root.starts_with("matrixobject://") {
            return Ok(Self::MatrixObject(root.to_string()));
        }
        Err(LogError::UnsupportedRoot(root.to_string()))
    }
}

/// How a node keeps its durable state. Each mode has exactly one kind of store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageMode {
    /// Every log on MatrixObject, and nothing local. The default.
    SharedStore,
    /// Every log in local files, each raft replica keeping its own.
    Local,
}

impl StorageMode {
    /// `TS_STORAGE_BACKEND=raft` is local; anything else, or nothing, is the shared store.
    pub fn from_backend(backend: Option<&str>) -> Self {
        match backend.map(str::trim) {
            Some(value) if value.eq_ignore_ascii_case("raft") => Self::Local,
            _ => Self::SharedStore,
        }
    }
}

/// THE ONE PLACE THAT CHOOSES WHERE A NODE'S LOGS LIVE, and it never mixes the two modes.
///
/// * Local (raft) mode: local files only. `TS_LOG_ROOT` may name a `file://` root; the default
///   is `file://<data dir>/local-streams`. A MatrixObject root is refused.
/// * Shared-store mode (the default): MatrixObject only. `TS_LOG_ROOT` may name a
///   `matrixobject://` root; otherwise `TS_SHARED_STORE_URI`, then `TS_MATRIXOBJECT_ENDPOINT`. A
///   `file://` root is refused, and with no endpoint there is no local fallback: the error says
///   to configure one or to run in raft mode.
pub fn resolve_log_root(
    get: impl Fn(&str) -> Option<String>,
    data_dir: &Path,
) -> LogResult<String> {
    let set = |key: &str| get(key).map(|value| value.trim().to_string()).filter(|v| !v.is_empty());
    let mode = StorageMode::from_backend(set("TS_STORAGE_BACKEND").as_deref());
    let explicit = set("TS_LOG_ROOT");
    match mode {
        StorageMode::Local => match explicit {
            Some(root) => match LogRoot::parse(&root)? {
                LogRoot::LocalFile(_) => Ok(root),
                LogRoot::MatrixObject(_) => Err(LogError::UnsupportedRoot(format!(
                    "raft mode keeps its logs in local files only; TS_LOG_ROOT={root} is not a file:// root"
                ))),
            },
            None => Ok(format!("file://{}", data_dir.join("local-streams").display())),
        },
        StorageMode::SharedStore => {
            if let Some(root) = explicit {
                return match LogRoot::parse(&root)? {
                    LogRoot::MatrixObject(_) => Ok(root),
                    LogRoot::LocalFile(_) => Err(LogError::UnsupportedRoot(format!(
                        "shared-store mode keeps its logs on MatrixObject only; TS_LOG_ROOT={root} is \
                         a local root (set TS_STORAGE_BACKEND=raft for local files)"
                    ))),
                };
            }
            for key in ["TS_SHARED_STORE_URI", "TS_MATRIXOBJECT_ENDPOINT"] {
                if let Some(value) = set(key) {
                    return Ok(if value.starts_with("matrixobject://") {
                        value
                    } else {
                        format!("matrixobject://{value}")
                    });
                }
            }
            Err(LogError::UnsupportedRoot(
                "shared-store mode needs a MatrixObject endpoint (TS_SHARED_STORE_URI or \
                 TS_MATRIXOBJECT_ENDPOINT); set TS_STORAGE_BACKEND=raft to keep the logs in local files"
                    .to_string(),
            ))
        }
    }
}

/// [`resolve_log_root`] over the process environment.
pub fn log_root_from_env(data_dir: &Path) -> LogResult<String> {
    resolve_log_root(|key| std::env::var(key).ok(), data_dir)
}

// ============================================================================================
// One log: buffer, commit barrier, segments, tail scan
// ============================================================================================

const BS: u64 = BLOCK_SIZE as u64;
const FS: u64 = FOOTER_SIZE as u64;
/// Attempts at one flush, each on a fresh segment after the first fails.
const FLUSH_ATTEMPTS: usize = 3;
/// How much of a segment `copy_log_to` reads and writes at a time.
const COPY_CHUNK_BYTES: u64 = 4 << 20;

#[cfg(test)]
thread_local! {
    static FULL_TAIL_SNAPSHOT_FOR_PLANT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The largest slab target, in payload bytes, whose records still have ids that fit in 32 bits.
///
/// A block address keeps its offset in the low 32 bits of a 64-bit word. On a log the offset is
/// the record's id, which counts the 128-byte footer that ends every 128 KiB block, so a log of
/// `n` payload bytes has ids up to about `n * 131072 / 130944`. This is the target at which the
/// last id still fits, with one block to spare for the padding a record header that does not fit
/// leaves.
pub const fn max_slab_log_target_bytes() -> u64 {
    let blocks = (u32::MAX as u64) / BS - 1;
    blocks * (BS - FS)
}

/// Test-only switch: opening a log ends it quietly at damage, as it did before damage failed the
/// open. Off unless a test arms it.
#[cfg(test)]
thread_local! {
    pub(crate) static SILENT_END_ON_DAMAGE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

fn segment_name(id: u64) -> String {
    format!("segment-{id:010}{SEGMENT_SUFFIX}")
}

fn parse_segment(name: &str) -> Option<(u64, bool)> {
    let rest = name.strip_prefix("segment-")?;
    if let Some(id) = rest.strip_suffix(SEGMENT_SUFFIX) {
        return id.parse().ok().map(|id| (id, false));
    }
    rest.strip_suffix(SEGMENT_TMP_SUFFIX)?.parse().ok().map(|id| (id, true))
}

fn corrupt(what: impl Into<String>, detail: impl Into<String>) -> LogError {
    LogError::Corrupt { what: what.into(), detail: detail.into() }
}

/// One segment as a reader needs it: where its log bytes sit in the segment and where they end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogSegment {
    pub id: u64,
    /// Log offset of the segment's first data byte.
    pub start_offset: u64,
    /// Segment offset of that byte (the header block's size).
    pub data_start: u64,
    /// Log offset one past the segment's last readable byte (`u64::MAX`: still being written).
    pub end_offset: u64,
}

/// What a follower needs to read a writer's log: its live segments and its durable length.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogTail {
    pub segments: Vec<LogSegment>,
    pub durable_length: u64,
    pub truncated_offset: u64,
}

/// The write position state, recovered by a tail scan and carried across segments.
#[derive(Debug, Clone, Copy, Default)]
struct Position {
    length: u64,
    block_crc: u32,
    sequence: u64,
    truncated: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CloseState {
    Open,
    Draining,
    Retryable,
    Closed,
}

struct State {
    close_state: CloseState,
    stale: bool,
    /// A failed append may have written a prefix. Retry only on a fresh segment.
    roll_required: bool,
    /// The newest segment's header (the log's manifest) and the segment being appended to.
    header: BlobHeader,
    segment_key: String,
    segment_physical: u64,
    /// Everything appended so far, and the part of it on the store.
    incoming: Position,
    durable: Position,
    /// Bytes at the FRONT of `buffer` that one flush is writing to the store right now, with the
    /// position the log reaches once they are durable. They stay in `buffer` until published, so
    /// `buffer` always starts at `durable.length`. Zero: no flush in flight.
    inflight: usize,
    inflight_end: Position,
    /// Reserves the sole flusher while its continuation is queued on the executor.
    continuation_scheduled: Option<Position>,
    buffer: PendingBytes,
    delimiters: std::collections::VecDeque<Position>,
    /// Published together; readers retain the immutable directory without copying every entry.
    segments: Arc<[LogSegment]>,
}

impl State {
    fn flush_end(&self) -> Position {
        self.delimiters.front().copied().unwrap_or(self.incoming)
    }

    fn flush_size(&self) -> usize {
        usize::try_from(self.flush_end().length - self.durable.length)
            .expect("a flush prefix belongs to the buffered address range")
    }
}

struct InstalledSegment {
    header: BlobHeader,
    key: String,
    physical: u64,
    segments: Arc<[LogSegment]>,
}

struct RollInput {
    header: BlobHeader,
    key: String,
    durable: Position,
    data_start: u64,
}

struct Inner {
    storage: Arc<SegmentStorage>,
    fence: LogFence,
    name: String,
    options: LogOptions,
    state: Mutex<State>,
    /// Mirrors `state.stale`, so that a caller can ask without the state lock. Set where `stale` is set and
    /// never cleared: a log that has stopped accepting writes stays that way until it is opened again.
    fenced: std::sync::atomic::AtomicBool,
    /// Signalled when a flush in flight ends, so a commit that rides it can look again.
    flushed: Condvar,
    /// A test holds the storage append open here, outside the state lock.
    #[cfg(test)]
    append_gate: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    continuation_gate: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    roll_gate: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    waiting_flushes: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    waiting_closes: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    append_failure: Mutex<Option<LogError>>,
    #[cfg(test)]
    tail_snapshot_bytes: std::sync::atomic::AtomicUsize,
}

pub struct DurableLog {
    inner: Arc<Inner>,
}

fn open_log(
    storage: Arc<SegmentStorage>,
    fence: LogFence,
    name: String,
    options: LogOptions,
) -> LogResult<Arc<DurableLog>> {
    let read_only = options.read_only;
    let interval = options.flush_interval;
    let inner = Arc::new(Inner {
        storage,
        fence,
        name,
        options,
        fenced: std::sync::atomic::AtomicBool::new(false),
        state: Mutex::new(State {
            close_state: CloseState::Open,
            stale: false,
            roll_required: false,
            header: BlobHeader::default(),
            segment_key: String::new(),
            segment_physical: 0,
            incoming: Position::default(),
            durable: Position::default(),
            inflight: 0,
            inflight_end: Position::default(),
            continuation_scheduled: None,
            buffer: PendingBytes::default(),
            delimiters: std::collections::VecDeque::new(),
            segments: Arc::from([]),
        }),
        flushed: Condvar::new(),
        #[cfg(test)]
        append_gate: Mutex::new(None),
        #[cfg(test)]
        continuation_gate: Mutex::new(None),
        #[cfg(test)]
        roll_gate: Mutex::new(None),
        #[cfg(test)]
        waiting_flushes: std::sync::atomic::AtomicUsize::new(0),
        #[cfg(test)]
        waiting_closes: std::sync::atomic::AtomicUsize::new(0),
        #[cfg(test)]
        append_failure: Mutex::new(None),
        #[cfg(test)]
        tail_snapshot_bytes: std::sync::atomic::AtomicUsize::new(0),
    });
    if read_only {
        inner.load_read_only()?;
    } else {
        inner.load_writer()?;
        // Initialize the existing executor outside stream state and storage guards.
        let _ = object_runtime();
        if let Some(interval) = interval {
            spawn_flush_loop(Arc::downgrade(&inner), interval);
        }
    }
    Ok(Arc::new(DurableLog { inner }))
}

/// Buffered records are flushed this often even if nobody commits, so a record nobody
/// commits is periodically offered to storage. It ends when the log is dropped or closed.
fn spawn_flush_loop(inner: Weak<Inner>, interval: Duration) {
    object_runtime().spawn(async move {
        loop {
            tokio::time::sleep(interval).await;
            {
                let Some(inner) = inner.upgrade() else { return };
                let state = match inner.state.try_lock() {
                    Ok(state) => state,
                    Err(std::sync::TryLockError::WouldBlock) => continue,
                    Err(std::sync::TryLockError::Poisoned(_)) => panic!("log state poisoned"),
                };
                if state.close_state != CloseState::Open {
                    return;
                }
                if state.buffer.len() > state.inflight && !state.stale && state.inflight == 0
                    && state.continuation_scheduled.is_none() {
                    inner.schedule_ready_flush(state);
                }
            }
        }
    });
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("log state poisoned")
    }

    fn key(&self, segment: &str) -> String {
        format!("{}{segment}", self.name)
    }

    fn append_to_storage(&self, key: &str, bytes: &[u8]) -> LogResult<u64> {
        #[cfg(test)]
        if let Some(error) = self.append_failure.lock().expect("fault lock poisoned").clone() {
            return Err(error);
        }
        self.storage.append(key, bytes)
    }

    /// The installed segments, oldest first; half-installed ones are reported separately.
    fn list_segments(&self) -> LogResult<(Vec<u64>, Vec<u64>)> {
        let mut data = Vec::new();
        let mut tmp = Vec::new();
        for name in self.storage.list(&self.name)? {
            match parse_segment(&name) {
                Some((id, false)) => data.push(id),
                Some((id, true)) => tmp.push(id),
                None => {}
            }
        }
        data.sort_unstable();
        Ok((data, tmp))
    }

    fn read_header(&self, key: &str) -> LogResult<(BlobHeader, u64)> {
        let head = self.storage.read(key, 0, PROTO_HEADER_SIZE)?;
        let proto_size = u32::from_le_bytes(head[0..4].try_into().unwrap()) as usize;
        let stored = u32::from_le_bytes(head[4..8].try_into().unwrap());
        let proto = self.storage.read(key, PROTO_HEADER_SIZE as u64, proto_size)?;
        if stream_crc(0, &proto) != stored {
            return Err(corrupt(key, "the segment header checksum does not match"));
        }
        let header = BlobHeader::decode(proto.as_slice()).map_err(|e| corrupt(key, e.to_string()))?;
        if header.magic != MAGIC {
            return Err(corrupt(key, format!("segment magic {:#x}", header.magic)));
        }
        let data_start = crate::stream_format::header_block_size(proto_size, header.start_offset) as u64;
        Ok((header, data_start))
    }

    fn segment_from_info(info: &BlobInfo) -> LogSegment {
        LogSegment {
            id: info.blob_id,
            start_offset: info.start_offset,
            data_start: info.blob_start_offset,
            end_offset: info.end_offset,
        }
    }

    fn load_writer(&self) -> LogResult<()> {
        let (data, tmp) = self.list_segments()?;
        for id in tmp {
            self.storage.delete(&self.fence, &self.key(&format!("segment-{id:010}{SEGMENT_TMP_SUFFIX}")))?;
        }
        let mut state = self.lock();
        let (mut live, obsolete, position, next_id) = match data.last() {
            None => (Vec::new(), Vec::new(), Position::default(), 1),
            Some(&last) => {
                let key = self.key(&segment_name(last));
                // Sealing can fail (the store may refuse a second seal); the scan below is what
                // decides where the log ends, so the seal's outcome is not.
                if let Err(error) = self.storage.seal(&self.fence, &key) {
                    if matches!(error, LogError::Fenced { .. }) {
                        return Err(error);
                    }
                }
                let (header, data_start) = self.read_header(&key)?;
                let position = self.scan_tail(&key, &header, data_start)?;
                let mut live = header.data_blobs.clone();
                live.push(BlobInfo {
                    blob_id: last,
                    start_offset: header.start_offset,
                    blob_start_offset: data_start,
                    blob_end_offset: data_start + (position.length - header.start_offset),
                    end_record_sequence: position.sequence,
                    freeze_ms: now_ms(),
                    end_offset: position.length,
                    truncated_offset: position.truncated,
                });
                (live, header.obsolete_blobs.clone(), position, last + 1)
            }
        };
        state.incoming = position;
        state.durable = position;
        self.start_segment(&mut state, next_id, live, obsolete)
    }

    fn load_read_only(&self) -> LogResult<()> {
        let (data, _) = self.list_segments()?;
        let mut state = self.lock();
        let Some(&last) = data.last() else { return Ok(()) };
        let key = self.key(&segment_name(last));
        let (header, data_start) = self.read_header(&key)?;
        let position = self.scan_tail(&key, &header, data_start)?;
        let mut segments: Vec<LogSegment> = header.data_blobs.iter().map(Self::segment_from_info).collect();
        segments.push(LogSegment {
            id: last,
            start_offset: header.start_offset,
            data_start,
            end_offset: position.length,
        });
        state.header = header;
        state.segment_key = key;
        state.segments = segments.into();
        state.incoming = position;
        state.durable = position;
        Ok(())
    }

    /// Seal nothing; write a new segment `id` whose header lists `live` and `obsolete`, after moving
    /// what may go from `live` to obsolete and deleting what was already obsolete.
    fn start_segment(
        &self,
        state: &mut State,
        id: u64,
        live: Vec<BlobInfo>,
        obsolete: Vec<BlobInfo>,
    ) -> LogResult<()> {
        match self.install_segment(state.durable, id, live, obsolete) {
            Ok(installed) => {
                Self::publish_segment(state, installed);
                Ok(())
            }
            Err(error) => {
                if matches!(error, LogError::Fenced { .. }) {
                    state.stale = true;
                    self.fenced.store(true, std::sync::atomic::Ordering::Relaxed);
                }
                Err(error)
            }
        }
    }

    fn install_segment(
        &self,
        durable: Position,
        id: u64,
        live: Vec<BlobInfo>,
        obsolete: Vec<BlobInfo>,
    ) -> LogResult<InstalledSegment> {
        let (live, obsolete) = self.reclaim(durable.truncated, live, obsolete);
        let key = self.key(&segment_name(id));
        let header = BlobHeader {
            blob_id: id,
            blob_name: segment_name(id).into_bytes(),
            timestamp_ms: now_ms(),
            start_record_sequence: durable.sequence,
            client_token: self.options.writer_token.clone(),
            data_blobs: live.clone(),
            start_offset: durable.length,
            prev_block_crc32c: durable.block_crc,
            truncated_offset: durable.truncated,
            obsolete_blobs: obsolete,
            ..BlobHeader::default()
        };
        let head = header_block(header.clone());
        let data_start = head.len() as u64;
        self.storage.install(&self.fence, &key, &head)?;
        let mut segments: Vec<LogSegment> = live.iter().map(Self::segment_from_info).collect();
        segments.push(LogSegment { id, start_offset: header.start_offset, data_start, end_offset: u64::MAX });
        Ok(InstalledSegment { header, key, physical: data_start, segments: segments.into() })
    }

    fn publish_segment(state: &mut State, installed: InstalledSegment) {
        state.header = installed.header;
        state.segment_key = installed.key;
        state.segment_physical = installed.physical;
        state.segments = installed.segments;
    }

    /// The reclaim rule: from the oldest, a sealed segment becomes obsolete only if it
    /// is old enough, its end is at least the minimum distance behind the truncation mark, and two
    /// blocks behind it (a reader starting at the mark reads the previous block's footer). The
    /// first segment that fails stops the walk. Segments already obsolete are deleted now; one that
    /// fails to delete stays obsolete for the next try.
    fn reclaim(
        &self,
        truncated: u64,
        live: Vec<BlobInfo>,
        obsolete: Vec<BlobInfo>,
    ) -> (Vec<BlobInfo>, Vec<BlobInfo>) {
        let now = now_ms();
        let min_age_ms = self.options.reclaim_min_age.as_millis() as u64;
        let mut new_obsolete = Vec::new();
        let mut keep = Vec::new();
        let mut walking = true;
        for info in live {
            let eligible = walking
                && info.freeze_ms != 0
                && info.freeze_ms + min_age_ms <= now
                && info.end_offset + self.options.reclaim_min_gap <= truncated
                && info.end_offset + 2 * BS <= truncated;
            if eligible {
                new_obsolete.push(info);
            } else {
                walking = false;
                keep.push(info);
            }
        }
        for info in obsolete {
            let key = self.key(&segment_name(info.blob_id));
            if self.storage.delete(&self.fence, &key).is_err() {
                new_obsolete.push(info);
            }
        }
        new_obsolete.sort_by_key(|info| info.blob_id);
        (keep, new_obsolete)
    }

    /// Install a successor from the durable cut captured by the sole in-flight writer.
    fn install_roll(&self, input: RollInput) -> LogResult<InstalledSegment> {
        #[cfg(test)]
        {
            let gate = self.roll_gate.lock().expect("gate poisoned").clone();
            if let Some(gate) = gate {
                gate();
            }
        }
        let current = input.header;
        if let Err(error) = self.storage.seal(&self.fence, &input.key) {
            if matches!(error, LogError::Fenced { .. }) {
                return Err(error);
            }
        }
        let data_start = input.data_start;
        let mut live = current.data_blobs.clone();
        live.push(BlobInfo {
            blob_id: current.blob_id,
            start_offset: current.start_offset,
            blob_start_offset: data_start,
            blob_end_offset: data_start + (input.durable.length - current.start_offset),
            end_record_sequence: input.durable.sequence,
            freeze_ms: now_ms(),
            end_offset: input.durable.length,
            truncated_offset: input.durable.truncated,
        });
        self.install_segment(input.durable, current.blob_id + 1, live, current.obsolete_blobs)
    }

    /// Make everything up to log offset `target` durable and return the state guard again.
    ///
    /// ONE FLUSH IS IN FLIGHT AT A TIME, AND IT RUNS WITHOUT THE STATE LOCK. The leader takes the
    /// bytes buffered so far, marks them in flight, releases the lock for the storage append, and
    /// relocks to publish `durable` and drop exactly the bytes it wrote. A writer that only wants
    /// to buffer takes the lock, frames, and returns; a commit that finds a flush in flight waits
    /// for it and looks again, and leads the next one if its bytes were not covered. The bytes in
    /// flight stay at the front of `buffer` until published, so a reader of the tail still sees
    /// them. Sealing and installing a successor uses the same in-flight reservation off-lock.
    fn flush<'a>(self: &'a Arc<Self>, state: MutexGuard<'a, State>, target: u64) -> (MutexGuard<'a, State>, LogResult<()>) {
        self.flush_until(state, target, false, None)
    }

    fn schedule_ready_flush(self: &Arc<Self>, mut state: MutexGuard<'_, State>) {
        state.continuation_scheduled = Some(state.flush_end());
        let inner = Arc::clone(self);
        let owner = ScheduledFlushGuard { inner: Arc::clone(self), armed: true };
        drop(state);
        // One task drains the ready tail. It owns the reservation even while queued;
        // no thread is created per commit, and object futures run on the async workers.
        object_runtime().spawn_blocking(move || {
            let mut owner = owner;
            #[cfg(test)]
            {
                let gate = inner.continuation_gate.lock().expect("gate poisoned").clone();
                if let Some(gate) = gate { gate(); }
            }
            let mut state = inner.lock();
            let end = state.continuation_scheduled.take().expect("the worker owns its queued prefix");
            if state.stale || state.close_state == CloseState::Closed {
                owner.armed = false;
                inner.flushed.notify_all();
                return;
            }
            let (_state, _result) = inner.flush_until(state, end.length, true, Some(end));
            owner.armed = false;
            inner.flushed.notify_all();
        });
    }

    fn flush_until<'a>(self: &'a Arc<Self>, mut state: MutexGuard<'a, State>, mut target: u64,
        drain_ready: bool, mut reserved_end: Option<Position>) -> (MutexGuard<'a, State>, LogResult<()>) {
        let mut failures = 0_usize;
        loop {
            if state.durable.length >= target {
                if !drain_ready && !state.stale && state.close_state == CloseState::Open && state.inflight == 0
                    && state.continuation_scheduled.is_none() && !state.buffer.is_empty()
                    && state.flush_size() >= self.options.flush_batch_bytes {
                    self.schedule_ready_flush(state);
                    return (self.lock(), Ok(()));
                }
                return (state, Ok(()));
            }
            if state.stale {
                return (state, Err(LogError::Stale));
            }
            if state.buffer.is_empty() {
                return (state, Ok(()));
            }
            if state.inflight > 0 || state.continuation_scheduled.is_some() {
                #[cfg(test)]
                self.waiting_flushes.fetch_add(1, std::sync::atomic::Ordering::Release);
                state = self.flushed.wait(state).expect("log state poisoned");
                #[cfg(test)]
                self.waiting_flushes.fetch_sub(1, std::sync::atomic::Ordering::Release);
                continue;
            }
            let end = reserved_end.take().unwrap_or_else(|| state.flush_end());
            let size = usize::try_from(end.length - state.durable.length)
                .expect("the reserved prefix belongs to the buffered address range");
            let data_start = state.segments.last().map(|p| p.data_start).unwrap_or(0);
            let written_since_header = state.segment_physical - data_start;
            let roll = (state.roll_required || failures > 0 || (written_since_header > 0
                && state.segment_physical + size as u64 > self.options.max_segment_bytes))
                .then(|| RollInput {
                    header: state.header.clone(), key: state.segment_key.clone(),
                    durable: state.durable, data_start,
                });
            state.inflight = size;
            state.inflight_end = end;
            let key = state.segment_key.clone();
            let physical_start = state.segment_physical;
            let bytes = state.buffer.copy_range(0, size)
                .expect("the selected flush prefix remains buffered");
            drop(state);
            // If the append panics, the flush in flight must still end, or every waiter hangs.
            let in_flight = InflightGuard { inner: self, armed: true };
            let installed = match roll {
                Some(input) => match self.install_roll(input) {
                    Ok(installed) => Some(installed),
                    Err(error) => {
                        let mut in_flight = in_flight;
                        state = self.lock();
                        state.inflight = 0;
                        if matches!(error, LogError::Fenced { .. }) {
                            state.stale = true;
                            self.fenced.store(true, std::sync::atomic::Ordering::Relaxed);
                        } else {
                            state.roll_required = true;
                        }
                        in_flight.armed = false;
                        self.flushed.notify_all();
                        return (state, Err(error));
                    }
                },
                None => None,
            };
            let key = installed.as_ref().map(|segment| segment.key.as_str()).unwrap_or(&key);
            #[cfg(test)]
            {
                let gate = self.append_gate.lock().expect("gate poisoned").clone();
                if let Some(gate) = gate {
                    gate();
                }
            }
            let physical_start = installed.as_ref().map_or(physical_start, |segment| segment.physical);
            let result = match physical_start.checked_add(size as u64) {
                Some(expected_end) => self.append_to_storage(key, &bytes).and_then(|actual_end| {
                    if actual_end == expected_end {
                        Ok(actual_end)
                    } else {
                        Err(fenced(key, format!(
                            "append ended at {actual_end}, not the reserved physical end {expected_end}")))
                    }
                }),
                None => Err(fenced(key, "the reserved physical append range overflows")),
            };
            let mut in_flight = in_flight;
            in_flight.armed = false;
            state = self.lock();
            if let Some(installed) = installed {
                Self::publish_segment(&mut state, installed);
                state.roll_required = false;
            }
            state.inflight = 0;
            match result {
                Ok(actual_end) => {
                    state.roll_required = false;
                    let end = state.inflight_end;
                    let crossed = state.durable.length / BS != end.length / BS;
                    let truncated = if crossed { end.truncated } else { state.durable.truncated };
                    state.durable = Position { truncated, ..end };
                    state.segment_physical = actual_end;
                    state.buffer.consume(size);
                    while state.delimiters.front().is_some_and(|point| point.length <= end.length) {
                        state.delimiters.pop_front();
                    }
                    failures = 0;
                    // Only the background owner extends its drain. A commit retains
                    // its captured endpoint even when a later prefix is ready.
                    if drain_ready && state.flush_size() >= self.options.flush_batch_bytes {
                        target = target.max(state.flush_end().length);
                    }
                    self.flushed.notify_all();
                }
                Err(error @ LogError::Fenced { .. }) => {
                    state.stale = true;
                    self.fenced.store(true, std::sync::atomic::Ordering::Relaxed);
                    self.flushed.notify_all();
                    return (state, Err(error));
                }
                Err(error) => {
                    state.roll_required = true;
                    reserved_end = Some(state.inflight_end);
                    self.flushed.notify_all();
                    failures += 1;
                    if failures >= FLUSH_ATTEMPTS {
                        return (state, Err(error));
                    }
                }
            }
        }
    }

    /// Frame one record into the buffer: the fast path when it fits in the
    /// current block, otherwise header and payload spread over blocks with a footer each.
    fn frame(&self, state: &mut State, parts: &[&[u8]]) -> u64 {
        let size: usize = parts.iter().map(|p| p.len()).sum();
        let mut record_crc = 0_u32;
        for part in parts {
            record_crc = stream_crc(record_crc, part);
        }
        let header = record_header(size, record_crc);
        let block_offset = (state.incoming.length % BS) as usize;
        let framed = header.len() + size;
        let padding = if block_offset + header.len() + FOOTER_SIZE > BLOCK_SIZE {
            BLOCK_SIZE - block_offset
        } else {
            0
        };
        let room = if padding > 0 {
            BLOCK_SIZE - FOOTER_SIZE
        } else {
            BLOCK_SIZE - FOOTER_SIZE - block_offset
        };
        let footers = framed.saturating_sub(room).div_ceil(BLOCK_SIZE - FOOTER_SIZE);
        state.buffer.start_record(padding + framed + footers * FOOTER_SIZE);
        let id;
        if header.len() + size + block_offset <= BLOCK_SIZE - FOOTER_SIZE {
            id = state.incoming.length;
            let mut crc = stream_crc(state.incoming.block_crc, &header);
            state.buffer.extend_from_slice(&header);
            for part in parts {
                crc = stream_crc(crc, part);
                state.buffer.extend_from_slice(part);
            }
            state.incoming.block_crc = crc;
            state.incoming.length += (header.len() + size) as u64;
        } else {
            let mut all: Vec<&[u8]> = Vec::with_capacity(parts.len() + 1);
            all.push(&header);
            all.extend_from_slice(parts);
            id = self.frame_across_blocks(state, &all, header.len() + size);
        }
        state.incoming.sequence += 1;
        let previous = state.delimiters.back().map_or(state.durable.length, |point| point.length);
        if state.incoming.length - previous >= BS {
            let point = state.incoming;
            state.delimiters.push_back(point);
        }
        id
    }

    fn frame_across_blocks(&self, state: &mut State, parts: &[&[u8]], size: usize) -> u64 {
        let header_len = parts[0].len();
        let mut id = state.incoming.length;
        let mut block_offset = (state.incoming.length % BS) as usize;
        let mut block_end = block_offset;
        if block_offset + header_len + FOOTER_SIZE > BLOCK_SIZE {
            let pad = BLOCK_SIZE - block_offset - FOOTER_SIZE;
            state.buffer.append_zeros(pad);
            state.incoming.length += pad as u64;
            block_offset = BLOCK_SIZE - FOOTER_SIZE;
            id = state.incoming.length.div_ceil(BS) * BS;
        }
        let mut index = 0;
        let mut within = 0;
        let mut left = size;
        while left > 0 {
            if block_offset + FOOTER_SIZE == BLOCK_SIZE {
                let footer = BlockFooter {
                    magic: MAGIC,
                    version: VERSION,
                    timestamp_ms: now_ms(),
                    block_crc: state.incoming.block_crc,
                    block_number: state.incoming.length / BS,
                    block_end: block_end as u32,
                    last_record_offset: state.incoming.length,
                    last_record_left_size: if left < size { left as u32 } else { 0 },
                    last_record_sequence: state.incoming.sequence,
                    client_token: self.options.writer_token.clone(),
                    truncated_offset: state.incoming.truncated,
                };
                state.buffer.extend_from_slice(&footer_bytes(&footer));
                state.incoming.length += FS;
                block_offset = 0;
                block_end = 0;
                state.incoming.block_crc = 0;
                continue;
            }
            let part = parts[index];
            let take = (part.len() - within).min(BLOCK_SIZE - FOOTER_SIZE - block_offset);
            let chunk = &part[within..within + take];
            state.incoming.block_crc = stream_crc(state.incoming.block_crc, chunk);
            state.buffer.extend_from_slice(chunk);
            state.incoming.length += take as u64;
            within += take;
            block_offset += take;
            block_end += take;
            left -= take;
            if within == part.len() {
                index += 1;
                within = 0;
            }
        }
        id
    }

    // ------------------------------------------------------------------ reading

    /// Raw log bytes `[offset, offset + len)` from the segments, bounded by `limit`.
    fn read_raw(&self, segments: &[LogSegment], limit: u64, offset: u64, len: usize) -> LogResult<Vec<u8>> {
        let first = segments.first().map(|p| p.start_offset).unwrap_or(0);
        let end = offset.checked_add(len as u64).unwrap_or(u64::MAX);
        if offset < first || end > limit {
            return Err(LogError::OutOfRange { offset, first, end: limit });
        }
        let mut out = Vec::with_capacity(len);
        let mut at = offset;
        while at < end {
            let segment = segments
                .iter()
                .rev()
                .find(|p| p.start_offset <= at)
                .ok_or(LogError::OutOfRange { offset: at, first, end: limit })?;
            let segment_end = segment.end_offset.min(limit);
            if at >= segment_end {
                return Err(LogError::OutOfRange { offset: at, first, end: limit });
            }
            let take = (end.min(segment_end) - at) as usize;
            let physical = segment.data_start + (at - segment.start_offset);
            out.extend(self.storage.read(&self.key(&segment_name(segment.id)), physical, take)?);
            at += take as u64;
        }
        Ok(out)
    }

    /// As `read_raw`, over the durable segments and then the writer's unflushed `tail` (which starts
    /// at `tail_start`), up to `limit`.
    fn read_raw_with_tail(
        &self,
        segments: &[LogSegment],
        limit: u64,
        tail: &[u8],
        tail_start: u64,
        offset: u64,
        len: usize,
    ) -> LogResult<Vec<u8>> {
        if tail.is_empty() {
            return self.read_raw(segments, limit, offset, len);
        }
        let first = segments.first().map(|p| p.start_offset).unwrap_or(0);
        let end = offset.checked_add(len as u64).unwrap_or(u64::MAX);
        if offset < first || end > limit {
            return Err(LogError::OutOfRange { offset, first, end: limit });
        }
        let mut out = Vec::with_capacity(len);
        if offset < tail_start {
            let stored_end = end.min(tail_start);
            out.extend(self.read_raw(segments, tail_start, offset, (stored_end - offset) as usize)?);
        }
        if end > tail_start {
            let from = offset.max(tail_start);
            out.extend_from_slice(&tail[(from - tail_start) as usize..(end - tail_start) as usize]);
        }
        Ok(out)
    }

    /// The footer of the block holding `block_start - 1`, if it is readable.
    fn footer_before(&self, segments: &[LogSegment], limit: u64, block_start: u64) -> Option<BlockFooter> {
        let slot = self.read_raw(segments, limit, block_start - FS, FOOTER_SIZE).ok()?;
        decode_footer(&slot).ok()
    }

    /// The records with `start <= id <= end` among the readable bytes.
    fn records_in(
        &self,
        segments: &[LogSegment],
        limit: u64,
        start: u64,
        end: u64,
    ) -> LogResult<Vec<(u64, Vec<u8>)>> {
        let first = segments.first().map(|p| p.start_offset).unwrap_or(0);
        let start = start.max(first);
        // Find where a record begins at or before `start`: the start of the segment holding it, or
        // the first record of `start`'s block, which the previous block's footer locates.
        let segment_start = segments.iter().rev().find(|p| p.start_offset <= start).map(|p| p.start_offset).unwrap_or(first);
        let block = start / BS * BS;
        let mut at = segment_start;
        if block > segment_start {
            if let Some(footer) = self.footer_before(segments, limit, block) {
                let mut left = u64::from(footer.last_record_left_size);
                let mut position = block;
                while left > BS - FS {
                    left -= BS - FS;
                    position += BS;
                }
                at = (position + left).max(segment_start);
            }
        }
        let mut out = Vec::new();
        let mut reader = RecordReader {
            log: self, segments, limit, tail: &[], tail_start: limit,
            scan_windows: Some(Default::default()),
        };
        while at < limit {
            match reader.next(at)? {
                Some((id, payload, next)) => {
                    if id > end {
                        break;
                    }
                    if id >= start {
                        out.push((id, payload));
                    }
                    at = next;
                }
                None => break,
            }
        }
        Ok(out)
    }

    /// Walk the newest segment from its start to its last whole record and return the position
    /// there. Footers are checked, and so is every record's checksum; the first thing that does
    /// not check ends the log.
    fn scan_tail(&self, key: &str, header: &BlobHeader, data_start: u64) -> LogResult<Position> {
        let physical_len = self.storage.len(key)?;
        let limit = header.start_offset + physical_len.saturating_sub(data_start);
        let segment = LogSegment {
            id: header.blob_id,
            start_offset: header.start_offset,
            data_start,
            end_offset: limit,
        };
        let segments = [segment];
        let mut position = Position {
            length: header.start_offset,
            block_crc: header.prev_block_crc32c,
            sequence: header.start_record_sequence,
            truncated: header.truncated_offset,
        };
        let mut reader = RecordReader {
            log: self, segments: &segments, limit, tail: &[], tail_start: limit,
            scan_windows: Some(Default::default()),
        };
        loop {
            match reader.next_checked(&mut position) {
                Ok(true) => continue,
                // A record or footer that stops short is the tail a crash left, and the log ends
                // before it. Anything whole that does not check is damage, and the open fails.
                Ok(false) => break,
                Err(error) => {
                    #[cfg(test)]
                    if SILENT_END_ON_DAMAGE.with(std::cell::Cell::get) {
                        break;
                    }
                    return Err(error);
                }
            }
        }
        Ok(position)
    }
}

/// Ends a flush in flight if the storage call unwinds, so waiters see a failure and not a hang.
struct InflightGuard<'a> {
    inner: &'a Inner,
    armed: bool,
}

struct ScheduledFlushGuard {
    inner: Arc<Inner>,
    armed: bool,
}

impl Drop for ScheduledFlushGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut state = self.inner.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.continuation_scheduled = None;
            state.stale = true;
            self.inner.fenced.store(true, std::sync::atomic::Ordering::Relaxed);
            self.inner.flushed.notify_all();
        }
    }
}

struct CloseGuard<'a> {
    inner: &'a Inner,
    armed: bool,
}

impl Drop for CloseGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut state = self.inner.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.close_state == CloseState::Draining {
                state.close_state = CloseState::Retryable;
            }
            self.inner.flushed.notify_all();
        }
    }
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut state = self.inner.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.inflight = 0;
            // Storage may have accepted bytes or a successor before unwinding. Only reopen can
            // recover that boundary; another append must not guess which segment is writable.
            state.stale = true;
            self.inner.fenced.store(true, std::sync::atomic::Ordering::Relaxed);
            self.inner.flushed.notify_all();
        }
    }
}

fn decode_footer(slot: &[u8]) -> LogResult<BlockFooter> {
    let n = slot.len();
    let proto_len = u32::from_le_bytes(slot[n - 8..n - 4].try_into().unwrap()) as usize;
    let stored = u32::from_le_bytes(slot[n - 4..].try_into().unwrap());
    if proto_len + PROTO_HEADER_SIZE > FOOTER_SIZE {
        return Err(corrupt("footer", format!("claims {proto_len} bytes")));
    }
    let proto = &slot[n - PROTO_HEADER_SIZE - proto_len..n - PROTO_HEADER_SIZE];
    if stream_crc(0, proto) != stored {
        return Err(corrupt("footer", "checksum does not match"));
    }
    let footer = BlockFooter::decode(proto).map_err(|e| corrupt("footer", e.to_string()))?;
    if footer.magic != MAGIC {
        return Err(corrupt("footer", format!("magic {:#x}", footer.magic)));
    }
    Ok(footer)
}

/// Reads records forward over a set of segments, stepping over padding and footers.
struct RecordReader<'a> {
    log: &'a Inner,
    segments: &'a [LogSegment],
    limit: u64,
    /// Bytes past the store's end that the writer has framed and not yet flushed, starting at
    /// `tail_start`. Empty for every read that must see only what is durable.
    tail: &'a [u8],
    tail_start: u64,
    scan_windows: Option<[ReadWindow; 2]>,
}

#[derive(Default)]
struct ReadWindow {
    start: u64,
    bytes: Vec<u8>,
}

impl ReadWindow {
    fn get(&self, at: u64, len: usize) -> Option<&[u8]> {
        let start = usize::try_from(at.checked_sub(self.start)?).ok()?;
        self.bytes.get(start..start.checked_add(len)?)
    }
}

impl RecordReader<'_> {
    fn read(&mut self, at: u64, len: usize) -> LogResult<Vec<u8>> {
        if let Some(windows) = &mut self.scan_windows {
            if let Some(bytes) = windows[0].get(at, len) {
                return Ok(bytes.to_vec());
            }
            if let Some(bytes) = windows[1].get(at, len) {
                let result = bytes.to_vec();
                windows.swap(0, 1);
                return Ok(result);
            }
            // A forward scan reads headers, payloads and block footers from the same window.
            // Align the read so a footer lookup also fetches the preceding data in its block.
            // Stay in this segment so a problem in the next one appears only when reached.
            // A footer and its record can live in different segments of the same block.
            if let Some(segment) = self.segments.iter().rev().find(|p| p.start_offset <= at) {
                let block_start = at / BS * BS;
                let start = block_start.max(segment.start_offset);
                let end = self.limit.min(segment.end_offset).min(block_start.saturating_add(BS));
                if at.checked_add(len as u64).is_some_and(|requested| requested <= end) {
                    let bytes = self.log.read_raw(self.segments, self.limit, start, (end - start) as usize)?;
                    windows.swap(0, 1);
                    windows[0] = ReadWindow { start, bytes };
                    if let Some(bytes) = windows[0].get(at, len) {
                        return Ok(bytes.to_vec());
                    }
                }
            }
        }
        self.log.read_raw_with_tail(self.segments, self.limit, self.tail, self.tail_start, at, len)
    }

    /// Where data stops in the block holding `at`: the footer's `block_end` if the block is
    /// complete, else the data area's end.
    fn block_data_end(&mut self, at: u64) -> LogResult<Option<u64>> {
        let block = at / BS * BS;
        let footer_at = block + BS - FS;
        if footer_at + FS > self.limit {
            return Ok(None);
        }
        let footer = decode_footer(&self.read(footer_at, FOOTER_SIZE)?)?;
        Ok(Some(block + u64::from(footer.block_end)))
    }

    /// Move `at` to where the next record header can start: over a footer, or over the padding
    /// a complete block leaves after its last record.
    fn settle(&mut self, mut at: u64) -> LogResult<u64> {
        loop {
            let in_block = at % BS;
            if in_block == BS - FS {
                if at + FS > self.limit {
                    return Ok(at);
                }
                decode_footer(&self.read(at, FOOTER_SIZE)?)?;
                at += FS;
                continue;
            }
            if let Some(data_end) = self.block_data_end(at)? {
                if at >= data_end {
                    at = at / BS * BS + BS - FS;
                    continue;
                }
            }
            return Ok(at);
        }
    }

    /// Read `len` payload bytes starting at `at`, skipping footers; returns the bytes and the
    /// offset after them and greatest truncation mark in the checked footers.
    fn read_spanning(&mut self, mut at: u64, len: usize) -> LogResult<(Vec<u8>, u64, u64)> {
        let mut out = Vec::with_capacity(len);
        let mut truncated = 0;
        while out.len() < len {
            if at % BS == BS - FS {
                let footer = decode_footer(&self.read(at, FOOTER_SIZE)?)?;
                truncated = truncated.max(footer.truncated_offset);
                at += FS;
                continue;
            }
            let room = (BS - FS - at % BS) as usize;
            let take = room.min(len - out.len());
            out.extend(self.read(at, take)?);
            at += take as u64;
        }
        Ok((out, at, truncated))
    }

    fn header_at(&mut self, at: u64) -> LogResult<Option<(u32, u32, u64)>> {
        let room = (BS - FS - at % BS).min(self.limit.saturating_sub(at)) as usize;
        if room == 0 {
            return Ok(None);
        }
        let probe = self.read(at, room.min(9))?;
        let Some((length, after)) = read_varint32(&probe, 0) else { return Ok(None) };
        if after + 4 > probe.len() {
            return Ok(None);
        }
        let crc = u32::from_le_bytes(probe[after..after + 4].try_into().unwrap());
        Ok(Some((length, crc, at + (after + 4) as u64)))
    }

    /// The record at or after `at`: `(id, payload, next)`, or `None` at the end.
    fn next(&mut self, at: u64) -> LogResult<Option<(u64, Vec<u8>, u64)>> {
        let at = self.settle(at)?;
        if at >= self.limit {
            return Ok(None);
        }
        let Some((length, crc, body)) = self.header_at(at)? else { return Ok(None) };
        if body + u64::from(length) > self.limit {
            return Ok(None);
        }
        let (payload, next, _) = self.read_spanning(body, length as usize)?;
        if stream_crc(0, &payload) != crc {
            return Err(corrupt(format!("record at {at}"), "checksum does not match"));
        }
        Ok(Some((at, payload, next)))
    }

    /// One step of the tail scan: advance `position` over one whole, checked record (and the
    /// footers and padding before it). `false` at the end.
    fn next_checked(&mut self, position: &mut Position) -> LogResult<bool> {
        let mut at = position.length;
        // Footers and padding first, folding their state into the position.
        loop {
            let in_block = at % BS;
            if in_block == BS - FS {
                if at + FS > self.limit {
                    return Ok(false);
                }
                let footer = decode_footer(&self.read(at, FOOTER_SIZE)?)?;
                position.truncated = position.truncated.max(footer.truncated_offset);
                at += FS;
                position.length = at;
                position.block_crc = 0;
                continue;
            }
            if let Some(data_end) = self.block_data_end(at)? {
                if at >= data_end {
                    at = at / BS * BS + BS - FS;
                    continue;
                }
            }
            break;
        }
        let Some((length, crc, body)) = self.header_at(at)? else { return Ok(false) };
        if body + u64::from(length) > self.limit {
            return Ok(false);
        }
        let header_bytes = self.read(at, (body - at) as usize)?;
        let (payload, next, truncated) = self.read_spanning(body, length as usize)?;
        if stream_crc(0, &payload) != crc {
            return Err(corrupt(format!("record at {at}"), "checksum does not match"));
        }
        // Recompute the block checksum the way the writer kept it: every record byte in the
        // block, footers excluded, reset at each block boundary.
        let mut block_crc = stream_crc(position.block_crc, &header_bytes);
        let mut cursor = body;
        let mut rest: &[u8] = &payload;
        while !rest.is_empty() {
            if cursor % BS == BS - FS {
                cursor += FS;
                block_crc = 0;
                continue;
            }
            let take = ((BS - FS - cursor % BS) as usize).min(rest.len());
            block_crc = stream_crc(block_crc, &rest[..take]);
            rest = &rest[take..];
            cursor += take as u64;
        }
        position.block_crc = block_crc;
        position.truncated = position.truncated.max(truncated);
        position.length = next;
        position.sequence += 1;
        Ok(true)
    }
}

impl DurableLog {
    /// `append_parts` of one part, then `commit`.
    pub fn append_durable(&self, bytes: &[u8]) -> LogResult<u64> {
        let id = self.append_parts(&[bytes])?;
        self.commit()?;
        Ok(id)
    }

    /// True once this writer has stopped accepting writes for good: its fence was taken by another
    /// owner, or an operation unwound and left the tail unknown. Never clears; open the log again to
    /// write. Reads do not need it and keep working. One relaxed load, no lock.
    pub fn is_fenced(&self) -> bool {
        self.inner.fenced.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Buffer a record and schedule any ready prefix without waiting for storage.
    /// `commit` is the durability and asynchronous-error boundary.
    pub fn append_parts(&self, parts: &[&[u8]]) -> LogResult<u64> {
        if self.inner.options.read_only {
            return Err(LogError::ReadOnly);
        }
        let mut state = self.inner.lock();
        if state.close_state != CloseState::Open {
            return Err(LogError::Closed);
        }
        if state.stale {
            return Err(LogError::Stale);
        }
        let id = self.inner.frame(&mut state, parts);
        if state.flush_size() >= self.inner.options.flush_batch_bytes && state.inflight == 0
            && state.continuation_scheduled.is_none() {
            self.inner.schedule_ready_flush(state);
        }
        Ok(id)
    }

    pub fn commit(&self) -> LogResult<()> {
        if self.inner.options.read_only {
            return Ok(());
        }
        let state = self.inner.lock();
        if state.close_state != CloseState::Open {
            return Err(LogError::Closed);
        }
        if state.stale {
            return Err(LogError::Stale);
        }
        let target = state.incoming.length;
        self.inner.flush(state, target).1
    }

    pub fn truncate_before(&self, offset: u64) -> LogResult<()> {
        if self.inner.options.read_only {
            return Err(LogError::ReadOnly);
        }
        let mut state = self.inner.lock();
        let length = state.incoming.length;
        state.incoming.truncated = offset.max(state.incoming.truncated).min(length);
        Ok(())
    }

    pub fn read_at(&self, offset: u64, len: usize) -> LogResult<Vec<u8>> {
        let (segments, limit) = {
            let state = self.inner.lock();
            (state.segments.clone(), state.durable.length)
        };
        self.inner.read_raw(&segments, limit, offset, len)
    }

    /// The payload of the record `append_parts` returned `id` for, checked against its CRC.
    ///
    /// Unlike `read_at` and `records` this also reads a record the writer has framed and not yet
    /// flushed: the writer reads its own appends. A record is readable until its segment is
    /// reclaimed, whatever the truncation mark says. An `id` that is not the start of a record is
    /// an error, not the next record.
    pub fn read_record(&self, id: u64) -> LogResult<Vec<u8>> {
        let (segments, limit, tail, tail_start, incoming) = {
            let state = self.inner.lock();
            let first = state.segments.first().map(|segment| segment.start_offset).unwrap_or(0);
            let incoming = state.incoming.length;
            if id < first || id >= incoming {
                return Err(LogError::OutOfRange { offset: id, first, end: incoming });
            }
            let durable = state.durable.length;
            if id < durable {
                (Arc::clone(&state.segments), durable, Vec::new(), durable, incoming)
            } else {
                let start = usize::try_from(id - durable)
                    .map_err(|_| corrupt(&self.inner.name, "record offset does not fit in memory"))?;
                let available_len = state.buffer.len().checked_sub(start)
                    .ok_or_else(|| corrupt(&self.inner.name, "buffered record offset is absent"))?;
                let mut probe = [0_u8; 9];
                let probe_len = available_len.min(probe.len());
                if !state.buffer.copy_into(start, &mut probe[..probe_len]) {
                    return Err(corrupt(&self.inner.name, "buffered record header is absent"));
                }
                let (length, _) = read_varint32(&probe[..probe_len], 0)
                    .ok_or_else(|| corrupt(&self.inner.name, "record length is incomplete"))?;
                // This is only a copy bound. The existing reader still checks framing and CRC
                // off-lock. Include header, every possible crossed footer, and the final block's
                // footer/padding even when the requested record ends before them.
                let length = u64::from(length);
                let span = length + 9 + (length / (BS - FS) + 2) * FS + BS;
                #[cfg(test)]
                let full = FULL_TAIL_SNAPSHOT_FOR_PLANT.with(std::cell::Cell::get);
                #[cfg(not(test))]
                let full = false;
                let (offset, available_len, tail_start) = if full {
                    (0, state.buffer.len(), durable)
                } else { (start, available_len, id) };
                let copied = if full { available_len } else { available_len.min(usize::try_from(span).unwrap_or(usize::MAX)) };
                let tail = state.buffer.copy_range(offset, copied)
                    .ok_or_else(|| corrupt(&self.inner.name, "buffered record span is absent"))?;
                #[cfg(test)]
                self.inner.tail_snapshot_bytes.fetch_add(tail.len(), std::sync::atomic::Ordering::Relaxed);
                (Arc::clone(&state.segments), tail_start + copied as u64, tail, tail_start, incoming)
            }
        };
        let first = segments.first().map(|p| p.start_offset).unwrap_or(0);
        let mut reader = RecordReader {
            log: &self.inner, segments: &segments, limit, tail: &tail, tail_start,
            scan_windows: None,
        };
        match reader.next(id)? {
            Some((at, payload, _)) if at == id => Ok(payload),
            Some((at, _, _)) => Err(corrupt(
                &self.inner.name,
                format!("offset {id} does not start a record (the next one starts at {at})"),
            )),
            None => Err(LogError::OutOfRange { offset: id, first, end: incoming }),
        }
    }

    pub fn records(&self, start: u64, end: u64) -> LogResult<Vec<(u64, Vec<u8>)>> {
        let (segments, limit) = {
            let state = self.inner.lock();
            (state.segments.clone(), state.durable.length)
        };
        if start > end {
            return Ok(Vec::new());
        }
        self.inner.records_in(&segments, limit, start, end)
    }

    pub fn stats(&self) -> LogStats {
        let state = self.inner.lock();
        LogStats {
            first_live_offset: state.incoming.truncated,
            usage_bytes: state.durable.length - state.durable.truncated.min(state.durable.length),
            length: state.incoming.length,
            durable_length: state.durable.length,
        }
    }

    pub fn export_tail(&self) -> LogTail {
        let state = self.inner.lock();
        LogTail {
            segments: state.segments.to_vec(),
            durable_length: state.durable.length,
            truncated_offset: state.durable.truncated,
        }
    }

    pub fn import_tail(&self, tail: &LogTail) -> LogResult<()> {
        if !self.inner.options.read_only {
            return Err(corrupt(&self.inner.name, "a writer does not adopt another writer's tail"));
        }
        let last = match tail.segments.last() {
            Some(last) => last,
            None if tail.durable_length == 0 && tail.truncated_offset == 0 => return Ok(()),
            None => return Err(corrupt(&self.inner.name, "a nonempty tail needs a segment")),
        };
        let cached = {
            let state = self.inner.lock();
            if tail.durable_length < state.durable.length {
                return Ok(());
            }
            (state.header.blob_id == last.id).then(|| (state.header.clone(),
                state.segments.last().map(|segment| segment.data_start).unwrap_or(0)))
        };
        // A new segment's header is immutable. Opening it must not hold the reader's state lock.
        let key = self.inner.key(&segment_name(last.id));
        let (header, data_start) = match cached {
            Some(cached) => cached,
            None => self.inner.read_header(&key)?,
        };
        let mut state = self.inner.lock();
        if tail.durable_length < state.durable.length {
            return Ok(());
        }
        if tail.truncated_offset < state.durable.truncated || tail.truncated_offset > tail.durable_length {
            return Err(corrupt(&self.inner.name, "the imported truncation coordinate is invalid"));
        }
        if header.blob_id != last.id || header.blob_name.as_slice() != segment_name(last.id).as_bytes()
            || header.start_offset != last.start_offset || data_start != last.data_start
            || last.start_offset > tail.durable_length
            || (last.end_offset != u64::MAX && last.end_offset != tail.durable_length)
            || tail.segments.len() != header.data_blobs.len() + 1
        {
            return Err(corrupt(&self.inner.name, "the imported tail does not match its segment header"));
        }
        let mut previous = None;
        for (segment, info) in tail.segments.iter().zip(&header.data_blobs) {
            if *segment != Inner::segment_from_info(info)
                || segment.start_offset > segment.end_offset
                || previous.is_some_and(|(id, end)| id >= segment.id || end != segment.start_offset)
            {
                return Err(corrupt(&self.inner.name, "the imported segment history is inconsistent"));
            }
            previous = Some((segment.id, segment.end_offset));
        }
        if previous.is_some_and(|(id, end)| id >= last.id || end != last.start_offset) {
            return Err(corrupt(&self.inner.name, "the imported tail is disconnected from its history"));
        }
        if state.header.blob_id == header.blob_id {
            if state.header != header {
                return Err(corrupt(&self.inner.name, "the current segment header changed"));
            }
        } else {
            if header.blob_id <= state.header.blob_id
                || header.start_record_sequence < state.header.start_record_sequence
            {
                return Err(corrupt(&self.inner.name, "the imported segment header regresses"));
            }
            let skipped = header.data_blobs.first().map_or(0, |first|
                state.header.data_blobs.partition_point(|info| info.blob_id < first.blob_id));
            let overlap = &state.header.data_blobs[skipped..];
            if !header.data_blobs.starts_with(overlap) {
                return Err(corrupt(&self.inner.name, "the imported header replaces existing history"));
            }
        }
        let physical = data_start.checked_add(tail.durable_length - last.start_offset)
            .ok_or_else(|| corrupt(&self.inner.name, "the imported segment extent overflows"))?;
        state.header = header;
        state.segment_key = key;
        state.segment_physical = physical;
        state.segments = tail.segments.clone().into();
        state.durable.length = tail.durable_length;
        state.durable.truncated = tail.truncated_offset;
        state.incoming = state.durable;
        Ok(())
    }

    pub fn close(&self) -> LogResult<()> {
        let mut state = self.inner.lock();
        loop {
            match state.close_state {
                CloseState::Closed => return Ok(()),
                CloseState::Draining => {
                    #[cfg(test)]
                    self.inner.waiting_closes.fetch_add(1, std::sync::atomic::Ordering::Release);
                    state = self.inner.flushed.wait(state).expect("log state poisoned");
                    #[cfg(test)]
                    self.inner.waiting_closes.fetch_sub(1, std::sync::atomic::Ordering::Release);
                }
                CloseState::Open | CloseState::Retryable => break,
            }
        }
        state.close_state = CloseState::Draining;
        let mut close = CloseGuard { inner: &self.inner, armed: true };
        let result = if self.inner.options.read_only || state.stale {
            Ok(())
        } else {
            let target = state.incoming.length;
            let (guard, result) = self.inner.flush(state, target);
            state = guard;
            result
        };
        state.close_state = if result.is_ok() { CloseState::Closed } else { CloseState::Retryable };
        close.armed = false;
        self.inner.flushed.notify_all();
        result
    }
}

impl Drop for DurableLog {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

// ============================================================================================
// Segment storage: local files or MatrixObject
// ============================================================================================

/// The suffix of an installed segment and of one being written.
const SEGMENT_SUFFIX: &str = ".log";
const SEGMENT_TMP_SUFFIX: &str = ".tmp";

/// Where a log's segments live: local files or MatrixObject. Each segment is created whole,
/// appended to, read, sealed and deleted; every step but the append is checked against the fence.
pub enum SegmentStorage {
    Files(FileSegments),
    MatrixObject(ObjectSegments),
    SharedObject(ObjectSegments),
}

macro_rules! each_storage {
    ($self:ident, $store:ident => $call:expr) => {
        match $self {
            SegmentStorage::Files($store) => $call,
            SegmentStorage::MatrixObject($store) => $call,
            SegmentStorage::SharedObject($store) => $call,
        }
    };
}

impl SegmentStorage {
    /// The segment names directly under the log `dir` (which ends in `/`), without the prefix.
    pub fn list(&self, dir: &str) -> LogResult<Vec<String>> {
        each_storage!(self, s => s.list(dir))
    }
    /// Create the segment `key` holding exactly `head`, atomically, under the fence.
    pub fn install(&self, fence: &LogFence, key: &str, head: &[u8]) -> LogResult<()> {
        each_storage!(self, s => s.install(fence, key, head))
    }
    /// Append `bytes` to `key`, durably; returns the segment's length afterwards.
    pub fn append(&self, key: &str, bytes: &[u8]) -> LogResult<u64> {
        each_storage!(self, s => s.append(key, bytes))
    }
    pub fn read(&self, key: &str, offset: u64, len: usize) -> LogResult<Vec<u8>> {
        each_storage!(self, s => s.read(key, offset, len))
    }
    pub fn len(&self, key: &str) -> LogResult<u64> {
        each_storage!(self, s => s.len(key))
    }
    /// Make `key` immutable, under the fence.
    pub fn seal(&self, fence: &LogFence, key: &str) -> LogResult<()> {
        each_storage!(self, s => s.seal(fence, key))
    }
    /// Remove `key`, under the fence. A segment already gone is not an error.
    pub fn delete(&self, fence: &LogFence, key: &str) -> LogResult<()> {
        each_storage!(self, s => s.delete(fence, key))
    }
    pub fn set_fence(&self, expected: &LogFence, name: &str, data: &[u8]) -> LogResult<()> {
        each_storage!(self, s => s.set_fence(expected, name, data))
    }
    pub fn get_fence(&self, name: &str) -> LogResult<Option<Vec<u8>>> {
        each_storage!(self, s => s.get_fence(name))
    }
}

fn io_error(what: impl Into<String>, error: impl std::fmt::Display) -> LogError {
    LogError::Io { what: what.into(), detail: error.to_string() }
}

fn fenced(name: &str, detail: impl Into<String>) -> LogError {
    LogError::Fenced { name: name.to_string(), detail: detail.into() }
}

/// The fence holds if it is empty or holds exactly the expected bytes.
fn fence_matches(current: &[u8], expected: &[u8]) -> bool {
    current.is_empty() || current == expected
}

// ---------------------------------------------------------------------------------------------
// Files
// ---------------------------------------------------------------------------------------------

#[cfg(target_os = "linux")]
const O_SYNC: i32 = 0o4010000;

#[derive(Default)]
struct StreamFileWriter {
    current: Option<(String, File)>,
    /// A segment rename still awaiting its containing-directory barrier.
    directory_dirty: bool,
}

type StreamFileWriterSlot = Mutex<StreamFileWriter>;

#[cfg(test)]
thread_local! {
    static BEFORE_IDLE_FILE_WRITER_RETIRE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

pub struct FileSegments {
    root: PathBuf,
    /// One current segment per stream. The directory never covers file I/O.
    writer: Mutex<HashMap<PathBuf, Arc<StreamFileWriterSlot>>>,
    #[cfg(test)]
    directory_sync_failures: std::sync::atomic::AtomicUsize,
}

/// Held for the duration of one fenced operation.
struct FenceGuard {
    #[allow(dead_code)]
    file: Option<File>,
}

impl FileSegments {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into(), writer: Mutex::new(HashMap::new()),
            #[cfg(test)]
            directory_sync_failures: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn path(&self, key: &str) -> PathBuf {
        self.root.join(key)
    }

    fn writer_slot(&self, key: &str) -> LogResult<(PathBuf, Arc<StreamFileWriterSlot>)> {
        let path = Path::new(key);
        if path.file_name().is_none() || path.components().any(|part| matches!(part,
            std::path::Component::ParentDir | std::path::Component::RootDir | std::path::Component::Prefix(_)))
        {
            return Err(io_error(key, "a segment key must be relative and contain no parent traversal"));
        }
        let stream: PathBuf = path.parent().unwrap_or_else(|| Path::new("")).components()
            .filter(|part| matches!(part, std::path::Component::Normal(_))).collect();
        let slot = self.writer.lock().expect("segment writer map poisoned")
            .entry(stream.clone()).or_insert_with(|| Arc::new(Mutex::new(StreamFileWriter::default()))).clone();
        Ok((stream, slot))
    }

    /// All operation aliases are counted under the same directory lock. A waiter keeps its
    /// slot installed; an idle closer drops the last cached descriptor after unlocking.
    fn retire_idle_writer(&self, stream: &Path, slot: Arc<StreamFileWriterSlot>) {
        #[cfg(test)]
        BEFORE_IDLE_FILE_WRITER_RETIRE.with(|cell| {
            let hook = cell.borrow_mut().take();
            if let Some(hook) = hook { hook(); }
        });
        let mut writers = self.writer.lock().expect("segment writer map poisoned");
        if writers.get(stream).is_some_and(|current| Arc::ptr_eq(current, &slot)) {
            if Arc::strong_count(&slot) != 2 {
                // The directory and another operation still own this slot. Release this
                // disposable alias before a second finisher can inspect the count.
                drop(slot);
                return;
            }
            // Idleness was sampled before releasing the operation guard. A later
            // operation may have installed a writer or left a directory barrier owed.
            let idle = slot.try_lock().map(|writer| {
                writer.current.is_none() && !writer.directory_dirty
            }).unwrap_or(false);
            if !idle {
                drop(slot);
                return;
            }
            let retired = writers.remove(stream);
            drop(writers);
            drop(retired);
            drop(slot);
            return;
        }
        drop(writers);
        drop(slot);
    }

    fn settle_writer_directory(&self, key: &str, writer: &mut StreamFileWriter) -> LogResult<()> {
        if writer.directory_dirty {
            self.sync_dir(&self.path(key))?;
            writer.directory_dirty = false;
        }
        Ok(())
    }

    fn lock(&self, file: &File) -> LogResult<()> {
        #[cfg(target_os = "linux")]
        {
            rustix::fs::flock(file, rustix::fs::FlockOperation::LockExclusive)
                .map_err(|error| io_error("fence lock", error))?;
        }
        #[cfg(not(target_os = "linux"))]
        let _ = file;
        Ok(())
    }

    /// Check the fence and keep it locked until the guard drops.
    fn check_fence(&self, fence: &LogFence) -> LogResult<FenceGuard> {
        if fence.name.is_empty() {
            return Ok(FenceGuard { file: None });
        }
        let path = self.path(&fence.name);
        let mut file = match File::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(fenced(&fence.name, "the fence does not exist"));
            }
            Err(error) => return Err(io_error(path.display().to_string(), error)),
        };
        self.lock(&file)?;
        let mut current = Vec::new();
        file.read_to_end(&mut current).map_err(|error| io_error(&fence.name, error))?;
        if !fence_matches(&current, &fence.data) {
            return Err(fenced(&fence.name, "the fence holds another owner's bytes"));
        }
        Ok(FenceGuard { file: Some(file) })
    }

    fn sync_dir(&self, path: &Path) -> LogResult<()> {
        #[cfg(test)]
        if self.directory_sync_failures.fetch_update(
            std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst,
            |remaining| remaining.checked_sub(1),
        ).is_ok() {
            return Err(io_error("directory barrier", "injected stream directory sync failure"));
        }
        if let Some(parent) = path.parent() {
            File::open(parent)
                .and_then(|dir| dir.sync_all())
                .map_err(|error| io_error(parent.display().to_string(), error))?;
        }
        Ok(())
    }

    fn open_append(path: &Path) -> std::io::Result<File> {
        let mut options = OpenOptions::new();
        options.append(true);
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(O_SYNC);
        }
        options.open(path)
    }
}

impl FileSegments {
    pub fn list(&self, dir: &str) -> LogResult<Vec<String>> {
        let path = self.path(dir);
        let entries = match fs::read_dir(&path) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(io_error(path.display().to_string(), error)),
        };
        let mut names = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|error| io_error(path.display().to_string(), error))?;
            if let Some(name) = entry.file_name().to_str() {
                names.push(name.to_string());
            }
        }
        names.sort();
        Ok(names)
    }

    pub fn install(&self, fence: &LogFence, key: &str, head: &[u8]) -> LogResult<()> {
        let _guard = self.check_fence(fence)?;
        let (stream, slot) = self.writer_slot(key)?;
        let mut writer = slot.lock().expect("stream file writer poisoned");
        let path = self.path(key);
        let result = (|| {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent).map_err(|error| io_error(parent.display().to_string(), error))?;
            }
            let tmp = path.with_extension(SEGMENT_TMP_SUFFIX.trim_start_matches('.'));
            let mut file = File::create(&tmp).map_err(|error| io_error(tmp.display().to_string(), error))?;
            file.write_all(head)
                .and_then(|()| file.sync_all())
                .map_err(|error| io_error(tmp.display().to_string(), error))?;
            // A cached descriptor must not survive replacement of its path.
            if writer.current.as_ref().is_some_and(|(current, _)| current == key) {
                writer.current.take();
            }
            fs::rename(&tmp, &path).map_err(|error| io_error(path.display().to_string(), error))?;
            writer.directory_dirty = true;
            self.settle_writer_directory(key, &mut writer)
        })();
        let idle = writer.current.is_none() && !writer.directory_dirty;
        drop(writer);
        if idle { self.retire_idle_writer(&stream, slot); }
        result
    }

    pub fn append(&self, key: &str, bytes: &[u8]) -> LogResult<u64> {
        let path = self.path(key);
        let (stream, slot) = self.writer_slot(key)?;
        let mut open = slot.lock().expect("stream file writer poisoned");
        let result = (|| {
            self.settle_writer_directory(key, &mut open)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let metadata = fs::metadata(&path).map_err(|error| io_error(path.display().to_string(), error))?;
                if metadata.permissions().mode() & 0o200 == 0 {
                    return Err(io_error(path.display().to_string(), "the segment is sealed"));
                }
            }
            if open.current.as_ref().map_or(true, |(current, _)| current != key) {
                let file = Self::open_append(&path).map_err(|error| io_error(path.display().to_string(), error))?;
                open.current = Some((key.to_string(), file));
            }
            let file = &mut open.current.as_mut().expect("just inserted").1;
            let result = file.write_all(bytes).and_then(|()| file.metadata().map(|meta| meta.len()));
            match result {
                Ok(len) => Ok(len),
                Err(error) => {
                    open.current.take();
                    Err(io_error(path.display().to_string(), error))
                }
            }
        })();
        if result.is_err() && open.current.as_ref().is_some_and(|(current, _)| current == key) {
            open.current.take();
        }
        let idle = open.current.is_none() && !open.directory_dirty;
        drop(open);
        if idle { self.retire_idle_writer(&stream, slot); }
        result
    }

    pub fn read(&self, key: &str, offset: u64, len: usize) -> LogResult<Vec<u8>> {
        use std::os::unix::fs::FileExt;
        let path = self.path(key);
        let file = File::open(&path).map_err(|error| io_error(path.display().to_string(), error))?;
        let mut buf = vec![0_u8; len];
        file.read_exact_at(&mut buf, offset)
            .map_err(|error| io_error(format!("{} @{offset}+{len}", path.display()), error))?;
        Ok(buf)
    }

    pub fn len(&self, key: &str) -> LogResult<u64> {
        let path = self.path(key);
        fs::metadata(&path)
            .map(|meta| meta.len())
            .map_err(|error| io_error(path.display().to_string(), error))
    }

    pub fn seal(&self, fence: &LogFence, key: &str) -> LogResult<()> {
        use std::os::unix::fs::PermissionsExt;
        let _guard = self.check_fence(fence)?;
        let (stream, slot) = self.writer_slot(key)?;
        let mut writer = slot.lock().expect("stream file writer poisoned");
        if writer.current.as_ref().is_some_and(|(current, _)| current == key) { writer.current.take(); }
        let path = self.path(key);
        let result = self.settle_writer_directory(key, &mut writer).and_then(|()| {
            fs::set_permissions(&path, fs::Permissions::from_mode(0o444))
                .map_err(|error| io_error(path.display().to_string(), error))
        });
        let idle = writer.current.is_none() && !writer.directory_dirty;
        drop(writer);
        if idle { self.retire_idle_writer(&stream, slot); }
        result
    }

    pub fn delete(&self, fence: &LogFence, key: &str) -> LogResult<()> {
        let _guard = self.check_fence(fence)?;
        let (stream, slot) = self.writer_slot(key)?;
        let mut writer = slot.lock().expect("stream file writer poisoned");
        if writer.current.as_ref().is_some_and(|(current, _)| current == key) { writer.current.take(); }
        let path = self.path(key);
        let result = self.settle_writer_directory(key, &mut writer).and_then(|()| {
            match fs::remove_file(&path) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(io_error(path.display().to_string(), error)),
            }
        });
        let idle = writer.current.is_none() && !writer.directory_dirty;
        drop(writer);
        if idle { self.retire_idle_writer(&stream, slot); }
        result
    }

    pub fn set_fence(&self, expected: &LogFence, name: &str, data: &[u8]) -> LogResult<()> {
        if data.len() > FENCE_MAX_BYTES {
            return Err(fenced(name, "fence data is too large"));
        }
        let path = self.path(name);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|error| io_error(parent.display().to_string(), error))?;
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(|error| io_error(path.display().to_string(), error))?;
        self.lock(&file)?;
        let mut current = Vec::new();
        file.read_to_end(&mut current).map_err(|error| io_error(name, error))?;
        if !fence_matches(&current, &expected.data) {
            return Err(fenced(name, "the fence holds another owner's bytes"));
        }
        file.set_len(0)
            .and_then(|()| file.write_all_at_start(data))
            .and_then(|()| file.sync_all())
            .map_err(|error| io_error(name, error))?;
        self.sync_dir(&path)
    }

    pub fn get_fence(&self, name: &str) -> LogResult<Option<Vec<u8>>> {
        let path = self.path(name);
        match fs::read(&path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io_error(path.display().to_string(), error)),
        }
    }
}

trait WriteAtStart {
    fn write_all_at_start(&mut self, data: &[u8]) -> std::io::Result<()>;
}

impl WriteAtStart for File {
    fn write_all_at_start(&mut self, data: &[u8]) -> std::io::Result<()> {
        use std::os::unix::fs::FileExt;
        self.write_all_at(data, 0)
    }
}

// ---------------------------------------------------------------------------------------------
// An object store (MatrixObject)
// ---------------------------------------------------------------------------------------------

/// The runtime the synchronous log calls into the asynchronous object store on. Its own, so a
/// caller on any thread -- inside another runtime or none -- can wait on it.
fn object_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("log-volume-io")
            .enable_all()
            .build()
            .expect("the log volume's object runtime starts")
    })
}

pub(crate) fn wait<F>(future: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    object_runtime().spawn(async move {
        let _ = send.send(future.await);
    });
    receive.recv().expect("the object runtime dropped a request")
}

pub struct ObjectSegments {
    store: Arc<dyn ObjectStore>,
    prefix: String,
}

impl ObjectSegments {
    /// Segments live under `prefix` (empty, or ending in `/`) in `store`.
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str) -> Self {
        Self { store, prefix: prefix.to_string() }
    }

    fn key(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }

    fn object_error(key: &str, error: ObjectStoreError) -> LogError {
        match error {
            ObjectStoreError::ConditionFailed { key, detail } => LogError::Fenced { name: key, detail },
            other => io_error(key, other),
        }
    }

    fn check_fence(&self, fence: &LogFence) -> LogResult<()> {
        if fence.name.is_empty() {
            return Ok(());
        }
        match self.get_fence(&fence.name)? {
            None => Err(fenced(&fence.name, "the fence does not exist")),
            Some(current) if fence_matches(&current, &fence.data) => Ok(()),
            Some(_) => Err(fenced(&fence.name, "the fence holds another owner's bytes")),
        }
    }
}

impl ObjectSegments {
    pub fn list(&self, dir: &str) -> LogResult<Vec<String>> {
        let prefix = self.key(dir);
        let store = Arc::clone(&self.store);
        let owned = prefix.clone();
        let keys = wait(async move { store.list(&owned).await })
            .map_err(|error| Self::object_error(&prefix, error))?;
        let mut names: Vec<String> = keys
            .into_iter()
            .filter_map(|key| key.strip_prefix(&prefix).map(str::to_string))
            .filter(|name| !name.is_empty() && !name.contains('/'))
            .collect();
        names.sort();
        names.dedup();
        Ok(names)
    }

    pub fn install(&self, fence: &LogFence, key: &str, head: &[u8]) -> LogResult<()> {
        self.check_fence(fence)?;
        let full = self.key(key);
        let store = Arc::clone(&self.store);
        let bytes = Bytes::copy_from_slice(head);
        let owned = full.clone();
        wait(async move { store.put(&owned, bytes).await }).map_err(|error| Self::object_error(&full, error))
    }

    pub fn append(&self, key: &str, bytes: &[u8]) -> LogResult<u64> {
        let full = self.key(key);
        let store = Arc::clone(&self.store);
        let bytes = Bytes::copy_from_slice(bytes);
        let owned = full.clone();
        let receipt = wait(async move { store.append_blob(&owned, bytes).await })
            .map_err(|error| Self::object_error(&full, error))?;
        Ok(receipt.object_length.max(receipt.end_offset))
    }

    pub fn read(&self, key: &str, offset: u64, len: usize) -> LogResult<Vec<u8>> {
        let full = self.key(key);
        let store = Arc::clone(&self.store);
        let owned = full.clone();
        let bytes = wait(async move { store.get_range(&owned, offset, len as u64).await })
            .map_err(|error| Self::object_error(&full, error))?;
        Ok(bytes.to_vec())
    }

    pub fn len(&self, key: &str) -> LogResult<u64> {
        let full = self.key(key);
        let store = Arc::clone(&self.store);
        let owned = full.clone();
        wait(async move { store.object_length(&owned).await })
            .map_err(|error| Self::object_error(&full, error))
    }

    /// The object store keeps no per-object mode: a sealed segment is immutable because its end is
    /// recorded in the next segment's header and nothing appends to it again.
    pub fn seal(&self, fence: &LogFence, _key: &str) -> LogResult<()> {
        self.check_fence(fence)
    }

    pub fn delete(&self, fence: &LogFence, key: &str) -> LogResult<()> {
        self.check_fence(fence)?;
        let full = self.key(key);
        let store = Arc::clone(&self.store);
        let owned = full.clone();
        match wait(async move { store.delete(&owned).await }) {
            Ok(()) | Err(ObjectStoreError::NotFound(_)) => Ok(()),
            Err(error) => Err(Self::object_error(&full, error)),
        }
    }

    pub fn set_fence(&self, expected: &LogFence, name: &str, data: &[u8]) -> LogResult<()> {
        if data.len() > FENCE_MAX_BYTES {
            return Err(fenced(name, "fence data is too large"));
        }
        let current = self.get_fence(name)?;
        let precondition = match current {
            None => None,
            Some(current) if fence_matches(&current, &expected.data) => Some(Bytes::from(current)),
            Some(_) => return Err(fenced(name, "the fence holds another owner's bytes")),
        };
        let full = self.key(name);
        let store = Arc::clone(&self.store);
        let new = Bytes::copy_from_slice(data);
        let owned = full.clone();
        wait(async move { store.compare_and_swap(&owned, precondition, new).await })
            .map_err(|error| Self::object_error(&full, error))
    }

    pub fn get_fence(&self, name: &str) -> LogResult<Option<Vec<u8>>> {
        let full = self.key(name);
        let store = Arc::clone(&self.store);
        let owned = full.clone();
        match wait(async move { store.get(&owned).await }) {
            Ok(bytes) => Ok(Some(bytes.to_vec())),
            Err(ObjectStoreError::NotFound(_)) => Ok(None),
            Err(error) => Err(Self::object_error(&full, error)),
        }
    }
}

#[cfg(test)]
#[path = "durable_log_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "durable_log_length_tests.rs"]
mod length_tests;
