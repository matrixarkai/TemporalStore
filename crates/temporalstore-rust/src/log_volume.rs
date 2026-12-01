// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! NAMED DURABLE LOGS, OPENED BY URI, ON WHICHEVER STORE THE URI NAMES.
//!
//! Every durable byte family of a shard (the WAL, the index log, one log per slab) is meant to
//! open through this layer by name, the way the design this engine follows opens all of a
//! shard's durable state through one storage layer. The uri scheme of the volume root picks the
//! store, once, for every log under it:
//!
//! * `matrixobject://host:port[/bucket]` -- a MatrixObject cluster (the default for tests and
//!   for a node, see [`resolve_log_root`]);
//! * `file:///path` -- local files written `O_SYNC`, fenced by `flock` plus a data compare;
//! * `shared:///path` (also `shared-file://`, `efs://`, `nfs://`) -- the same files on a shared
//!   mount, fenced by the data compare alone because `flock` is not reliable there.
//!
//! A log ([`DurableLog`]) is logically infinite. A record's id is its BYTE OFFSET in the log.
//! `append_pieces` only frames a record into the buffer; `commit` is the durability barrier;
//! `truncate_before` only raises a mark, and whole sealed pieces are deleted when a later piece
//! is started, behind age and distance gates. The bytes are the 128 KiB-block layout of
//! [`crate::stream_format`]. A log is stored as pieces: the newest piece's header lists every
//! live and obsolete earlier piece, so there is no separate manifest.
//!
//! NOT WIRED YET. Nothing in the engine opens a log here; the byte families move one per change.

mod durable_log;
mod piece_store;
#[cfg(test)]
mod tests;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use temporalstore_snapshot::object_store::{MatrixObjectHttpStore, ObjectStore};

pub use durable_log::{LogPiece, LogTail};
pub use piece_store::{FilePieceStore, ObjectPieceStore, PieceStore};

/// Native's inline condition blob is 64 bytes; ours is not fixed-width, but a fence is small.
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

/// The tunables of one log, each with the default the followed design ships.
#[derive(Debug, Clone)]
pub struct LogOptions {
    pub read_only: bool,
    /// Written into every block footer: which writer produced the block.
    pub writer_token: Vec<u8>,
    /// A piece is sealed and the next one started before it would pass this size.
    pub max_piece_bytes: u64,
    /// A sealed piece is deleted only once it is at least this old ...
    pub reclaim_min_age: Duration,
    /// ... and the truncation mark is at least this far past its end.
    pub reclaim_min_gap: u64,
    /// Buffered records are flushed by a background loop this often (`None`: commit only).
    pub flush_interval: Option<Duration>,
    /// An append flushes inline once this much is buffered.
    pub flush_batch_bytes: usize,
}

impl Default for LogOptions {
    fn default() -> Self {
        Self {
            read_only: false,
            writer_token: Vec::new(),
            max_piece_bytes: 1 << 30,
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

/// One named, append-only, durable log.
pub trait DurableLog: Send + Sync {
    /// Frame ONE record from `pieces` into the buffer and return its offset. Not durable.
    fn append_pieces(&self, pieces: &[&[u8]]) -> LogResult<u64>;
    /// Returns once every record appended before the call is durable.
    fn commit(&self) -> LogResult<()>;
    /// `append_pieces` of one piece, then `commit`.
    fn append_durable(&self, bytes: &[u8]) -> LogResult<u64> {
        let id = self.append_pieces(&[bytes])?;
        self.commit()?;
        Ok(id)
    }
    /// Raise the truncation mark (monotone, never past the length). Space comes back later,
    /// a whole sealed piece at a time.
    fn truncate_before(&self, offset: u64) -> LogResult<()>;
    /// Raw log bytes at `offset`, footers included, from the durable part of the log.
    fn read_at(&self, offset: u64, len: usize) -> LogResult<Vec<u8>>;
    /// The durable records whose offset `o` satisfies `start <= o <= end`.
    fn records(&self, start: u64, end: u64) -> LogResult<Vec<(u64, Vec<u8>)>>;
    fn stats(&self) -> LogStats;
    /// The pieces and durable length, for a reader that follows this log.
    fn export_tail(&self) -> LogTail;
    /// A read-only log adopts a writer's tail; a writer refuses.
    fn import_tail(&self, tail: &LogTail) -> LogResult<()>;
    /// Flush, stop the background flush, refuse further writes.
    fn close(&self) -> LogResult<()>;
}

/// A store of named logs and fences under one root.
pub struct LogVolume {
    store: Arc<dyn PieceStore>,
}

impl LogVolume {
    pub fn new(store: Arc<dyn PieceStore>) -> Self {
        Self { store }
    }

    /// Open the volume a root uri names.
    pub fn open(root: &str) -> LogResult<Self> {
        let store: Arc<dyn PieceStore> = match LogRoot::parse(root)? {
            LogRoot::LocalFile(path) => Arc::new(FilePieceStore::local(path)),
            LogRoot::SharedFile(path) => Arc::new(FilePieceStore::shared(path)),
            LogRoot::MatrixObject(uri) => {
                let store = MatrixObjectHttpStore::new(&uri).map_err(|error| LogError::Io {
                    what: uri.clone(),
                    detail: error.to_string(),
                })?;
                Arc::new(ObjectPieceStore::new(Arc::new(store) as Arc<dyn ObjectStore>, ""))
            }
        };
        Ok(Self { store })
    }

    pub fn store(&self) -> &Arc<dyn PieceStore> {
        &self.store
    }

    /// Install `data` as the fence `name` iff it currently holds `expected` (or nothing).
    pub fn set_fence(&self, expected: &LogFence, name: &str, data: &[u8]) -> LogResult<()> {
        self.store.set_fence(expected, name, data)
    }

    pub fn get_fence(&self, name: &str) -> LogResult<Option<Vec<u8>>> {
        self.store.get_fence(name)
    }

    /// Open (and, for a writer, load and continue) the log `name` (a directory-like name ending
    /// in `/`). A writer seals the previous tail piece and starts a new one, every time.
    pub fn open_log(
        &self,
        fence: &LogFence,
        name: &str,
        options: LogOptions,
    ) -> LogResult<Arc<dyn DurableLog>> {
        durable_log::open(Arc::clone(&self.store), fence.clone(), name.to_string(), options)
    }

    /// Delete every piece of the log `name`, under the fence. A piece already gone is fine.
    pub fn delete_log(&self, fence: &LogFence, name: &str) -> LogResult<()> {
        for piece in self.store.list(name)? {
            self.store.delete(fence, &format!("{name}{piece}"))?;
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

/// A parsed volume root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogRoot {
    LocalFile(std::path::PathBuf),
    SharedFile(std::path::PathBuf),
    MatrixObject(String),
}

impl LogRoot {
    pub fn parse(root: &str) -> LogResult<Self> {
        if let Some(path) = root.strip_prefix("file://") {
            return Ok(Self::LocalFile(path.into()));
        }
        for scheme in ["shared-file://", "shared://", "efs://", "nfs://"] {
            if let Some(path) = root.strip_prefix(scheme) {
                return Ok(Self::SharedFile(path.into()));
            }
        }
        if root.starts_with("matrixobject://") {
            return Ok(Self::MatrixObject(root.to_string()));
        }
        Err(LogError::UnsupportedRoot(root.to_string()))
    }
}

/// THE ONE PLACE THAT CHOOSES WHERE A NODE'S LOGS LIVE.
///
/// In order:
/// 1. `TS_LOG_ROOT` names the root outright. A timed run pins `file:///...` here.
/// 2. `TS_STORAGE_BACKEND=raft` puts them in local files under the data dir, as raft replicas
///    each keep their own.
/// 3. Otherwise MatrixObject: `TS_SHARED_STORE_URI`, then `TS_MATRIXOBJECT_ENDPOINT`.
///
/// With none of these there is no default to fall back to: the error says how to opt out.
pub fn resolve_log_root(
    get: impl Fn(&str) -> Option<String>,
    data_dir: &Path,
) -> LogResult<String> {
    let set = |key: &str| get(key).map(|value| value.trim().to_string()).filter(|v| !v.is_empty());
    if let Some(root) = set("TS_LOG_ROOT") {
        LogRoot::parse(&root)?;
        return Ok(root);
    }
    if set("TS_STORAGE_BACKEND").is_some_and(|backend| backend.eq_ignore_ascii_case("raft")) {
        return Ok(format!("file://{}", data_dir.join("local-streams").display()));
    }
    for key in ["TS_SHARED_STORE_URI", "TS_MATRIXOBJECT_ENDPOINT"] {
        if let Some(value) = set(key) {
            let uri = if value.starts_with("matrixobject://") {
                value
            } else {
                format!("matrixobject://{value}")
            };
            return Ok(uri);
        }
    }
    Err(LogError::UnsupportedRoot(
        "no MatrixObject endpoint is configured (TS_SHARED_STORE_URI or TS_MATRIXOBJECT_ENDPOINT); \
         set TS_LOG_ROOT=file:///<dir> to keep the logs in local files instead"
            .to_string(),
    ))
}

/// [`resolve_log_root`] over the process environment.
pub fn log_root_from_env(data_dir: &Path) -> LogResult<String> {
    resolve_log_root(|key| std::env::var(key).ok(), data_dir)
}
