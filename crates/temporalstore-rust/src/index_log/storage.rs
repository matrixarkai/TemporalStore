// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! WHERE THE INDEX LOG'S BYTES ARE KEPT: EVERY STORAGE OPERATION THE INDEX LOG PERFORMS, IN ONE
//! PLACE.
//!
//! The index log keeps each shard's records in pieces: an active piece that is appended to, and
//! sealed pieces whose names carry the span they hold. Everything the log does to those pieces --
//! open, append, read, measure, list, seal by rename, rewrite through a temporary, truncate,
//! remove, sync a directory -- is a call into this module. Nothing else in `index_log` touches the
//! filesystem; `the_index_log_reaches_storage_only_through_this_module` holds that.
//!
//! The operations themselves are `crate::served_storage`'s, shared with the block store: a root
//! is the local filesystem unless `serve_index_log_from_object_store` names it, in which case its
//! pieces are objects on MatrixObject. Raft mode keeps the index log in local files; shared-store
//! mode serves it from MatrixObject. The rest of the index log is the same code either way.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use temporalstore_snapshot::object_store::ObjectStore;

use crate::types::ShardId;

pub(super) use crate::served_storage::{
    create, create_dir_all, exists, list, metadata, open_read, open_read_write, open_write, remove, rename,
    symlink_metadata, MaintenanceOwner, StorageFile, StorageMetadata,
};

/// Serve the index log rooted at `root` from `store`, under `prefix` (empty, or ending in `/`).
///
/// Nothing is written under `root` on disk from here on; see `served_storage` for how files map
/// onto objects. A new owner seals every file a previous owner may still be appending to, so an
/// append that owner makes afterwards is refused.
pub fn serve_index_log_from_object_store(root: &Path, store: Arc<dyn ObjectStore>, prefix: &str) -> io::Result<()> {
    crate::served_storage::serve_root_from_object_store(root, store, prefix)
}

/// Stop serving `root` from an object store. Its pieces stay where they are.
pub fn stop_serving_index_log(root: &Path) {
    crate::served_storage::stop_serving_root(root)
}

// ---------------------------------------------------------------------------------------------
// What a piece is called, what its name says it holds, and how two handles are known to be the
// same piece. The index log asks for these; it does not spell names or compare inodes itself.
// ---------------------------------------------------------------------------------------------

/// Whether two handles name the same stored piece (on unix: same device and inode; on an object
/// store: the same object).
pub(super) fn same_piece(a: &StorageMetadata, b: &StorageMetadata) -> bool {
    a.identity() == b.identity()
}

/// The suffix an index log is written with.
///
/// Its records are binary -- the same framing the write-ahead log uses, a frame magic then a
/// payload -- and have been since the log stopped encoding JSON. A store written before this
/// carries the older name, which claimed a format it no longer held.
pub(super) const INDEX_LOG_SUFFIX: &str = "bin";

/// What the same file used to be called. Still read, never written.
///
/// Dropping it rather than keeping it would find no index log where one exists, which reads as an
/// empty log rather than an error -- and an empty index log is a silently emptier shard.
pub(super) const LEGACY_INDEX_LOG_SUFFIX: &str = "jsonl";

/// Where a shard's truncation mark is kept: beside its log, under a name no piece parser reads.
pub(crate) fn truncation_mark_path(root: &Path, shard_id: ShardId) -> PathBuf {
    root.join(format!("shard-{shard_id}.indexmark"))
}

/// The shard's truncation mark as last written, or 0 when none was.
pub(super) fn read_truncation_mark(root: &Path, shard_id: ShardId) -> u64 {
    crate::served_storage::read(truncation_mark_path(root, shard_id))
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .and_then(|text| text.trim().parse().ok())
        .unwrap_or(0)
}

/// A local rename or a served directory swap publishes one complete mark.
pub(super) fn write_truncation_mark(
    owner: &MaintenanceOwner, root: &Path, shard_id: ShardId, mark: u64,
) -> io::Result<()> {
    owner.replace_index_mark(&truncation_mark_path(root, shard_id), mark.to_string())
}

pub(super) fn logged_shards(root: &Path) -> io::Result<std::collections::BTreeSet<ShardId>> {
    let mut ids = std::collections::BTreeSet::new();
    let entries = match list(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(ids),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let path = entry?.path();
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else { continue };
        let Some((id, suffix)) = name.strip_prefix("shard-")
            .and_then(|name| name.split_once(".indexlog.")) else { continue };
        let Ok(id) = id.parse::<ShardId>() else { continue };
        if matches!(suffix, INDEX_LOG_SUFFIX | LEGACY_INDEX_LOG_SUFFIX)
            || sealed_index_log_span(&path, id).is_some() {
            ids.insert(id);
        }
    }
    Ok(ids)
}

pub(super) fn index_log_path(root: &Path, shard_id: ShardId) -> PathBuf {
    // Counted here as well as in `active_index_log`, and BEFORE the branches, so the probe is
    // "how many times was the active piece resolved, by any route" rather than "by the new
    // route". A change that put the append back on this function would otherwise read as free.
    #[cfg(test)]
    super::probe::APPEND_PATH_PROBES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let renamed = root.join(format!("shard-{shard_id}.indexlog.{INDEX_LOG_SUFFIX}"));
    if exists(&renamed) {
        return renamed;
    }
    // An existing store keeps the name it already has, so one shard's log is never split across
    // two names. A store with neither is new, and starts under the current one.
    let legacy = root.join(format!("shard-{shard_id}.indexlog.{LEGACY_INDEX_LOG_SUFFIX}"));
    if exists(&legacy) {
        return legacy;
    }
    renamed
}

/// The file the shard's log is being written to, AND how many bytes are in it, in ONE probe.
///
/// [`index_log_path`] answers the first question with `exists()`, and the roll then asked
/// `metadata()` for the second -- of the same path, a syscall later. `Path::exists()` IS
/// `metadata().is_ok()`, so the existence answer was already inside the length answer and the
/// append was buying it twice. This asks once and returns both.
///
/// The three-way answer is [`index_log_path`]'s, unchanged: the current name when it is there,
/// the legacy name when only that is, and the current name when neither is -- so one shard's
/// log is still never split across two names.
///
/// A length of 0 means an empty file OR no file, and both are "nothing to seal", which is the
/// only thing the caller asks the length for.
pub(super) fn active_index_log(root: &Path, shard_id: ShardId) -> (PathBuf, u64) {
    #[cfg(test)]
    super::probe::APPEND_PATH_PROBES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let renamed = root.join(format!("shard-{shard_id}.indexlog.{INDEX_LOG_SUFFIX}"));
    if let Ok(metadata) = metadata(&renamed) {
        return (renamed, metadata.len());
    }
    let legacy = root.join(format!("shard-{shard_id}.indexlog.{LEGACY_INDEX_LOG_SUFFIX}"));
    if let Ok(metadata) = metadata(&legacy) {
        return (legacy, metadata.len());
    }
    (renamed, 0)
}

/// What a sealed piece of the index log holds -- read from its NAME, not from the file.
///
/// Reclaim decides entirely from these three numbers, so deciding costs a `read_dir` entry rather
/// than a pass over the piece. They are written when the piece is sealed, which happens after a
/// complete append, so each one is final.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct IndexSegmentSpan {
    /// The first sequence in the piece.
    pub(super) start: u64,
    /// One PAST the last sequence in the piece: the piece holds `start..end`.
    ///
    /// NOT the record count, though it used to be. Sequences are assigned `last + 1` with no
    /// holes, but the post-dump sweep rewrites the piece being WRITTEN and keeps an interior
    /// subset of it, so once that piece is sealed its span is wider than its contents. `end -
    /// start` is therefore an UPPER BOUND on how many records the piece holds -- see the note on
    /// the two sweeps that report it.
    pub(super) end: u64,
    /// The highest WAL anchor the dumped base must reach before this whole piece is reflected.
    ///
    /// Normally the highest anchor any record in the piece carries. [`INDEX_SEGMENT_UNREFLECTED`]
    /// when some record in the piece carries NO anchor and still carries content the fold would
    /// apply: no dump reflects such a record, so no anchor makes the piece droppable and the
    /// piece must say so in the one number the sweep reads.
    pub(super) max_applied_wal: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CapturedPieceIdentity {
    pub(super) len: u64,
    pub(super) modified: std::time::SystemTime,
    #[cfg(unix)]
    pub(super) device: u64,
    #[cfg(unix)]
    pub(super) inode: u64,
}

impl CapturedPieceIdentity {
    pub(super) fn permits_append(&self, after: &Self) -> bool {
        #[cfg(unix)]
        {
            self.device == after.device && self.inode == after.inode && after.len >= self.len
        }
        #[cfg(not(unix))]
        {
            after.len >= self.len
        }
    }

    pub(super) fn of(metadata: &StorageMetadata) -> std::io::Result<Self> {
        Ok(Self {
            len: metadata.len(),
            modified: metadata.modified()?,
            #[cfg(unix)]
            device: metadata.identity().0,
            #[cfg(unix)]
            inode: metadata.identity().1,
        })
    }
}

/// The anchor a piece names when nothing can prove the dumped base reflects it.
///
/// A SATURATED anchor rather than a fourth field in the name, and the difference is a
/// compatibility window. `max_applied_wal` has exactly one consumer -- the `>` in
/// the reflected sweep -- and `u64::MAX` is 20 digits, which is what `{:020}`
/// already writes, so the name keeps its shape, its length and its three-field parse. A binary
/// that predates this reads the name, finds the piece, folds it, and asks the SAME comparison,
/// so it declines to unlink it too. A fourth field would instead make the piece fail
/// [`sealed_index_log_span`]'s `if parts.next().is_some()` check on such a binary, and a piece
/// that does not parse is not stale -- it is INVISIBLE, which loses more than the hole this
/// closes. The saturation is safe in the other direction as well: a piece that named this by
/// some other route is merely retained.
pub(super) const INDEX_SEGMENT_UNREFLECTED: u64 = u64::MAX;

pub(super) fn sealed_index_log_path(root: &Path, shard_id: ShardId, span: IndexSegmentSpan) -> PathBuf {
    // Zero-padded so the names sort into log order, which is the order the pieces are read in.
    root.join(format!(
        "shard-{shard_id}.indexlog.{:020}-{:020}-{:020}.{INDEX_LOG_SUFFIX}",
        span.start, span.end, span.max_applied_wal
    ))
}

/// Whether this file is a sealed piece of the given shard's index log, and what it holds.
///
/// The piece being written has no numbers in its name, so it is not one of these.
pub(super) fn sealed_index_log_span(path: &Path, shard_id: ShardId) -> Option<IndexSegmentSpan> {
    let name = path.file_name()?.to_str()?;
    // Match the canonical shard spelling without formatting it for every
    // directory entry. The three span fields still accept old unpadded names.
    let (shard, piece) = name.strip_prefix("shard-")?.split_once(".indexlog.")?;
    if shard.starts_with('+') || (shard.len() > 1 && shard.starts_with('0'))
        || shard.parse::<ShardId>().ok()? != shard_id
    {
        return None;
    }
    let (middle, suffix) = piece.rsplit_once('.')?;
    if suffix != INDEX_LOG_SUFFIX && suffix != LEGACY_INDEX_LOG_SUFFIX {
        return None;
    }
    let mut parts = middle.split('-');
    let start = parts.next()?.parse().ok()?;
    let end = parts.next()?.parse().ok()?;
    let max_applied_wal = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some(IndexSegmentSpan {
        start,
        end,
        max_applied_wal,
    })
}

pub(super) fn index_candidates(
    root: &Path, shard_id: ShardId,
) -> std::io::Result<std::vec::IntoIter<std::io::Result<crate::served_storage::StorageEntry>>> {
    crate::served_storage::list_candidates(root, &format!("shard-{shard_id}.indexlog."))
}

pub(super) fn index_log_segment_paths(root: &Path, shard_id: ShardId) -> Vec<PathBuf> {
    #[cfg(test)]
    super::probe::DIR_LISTINGS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut sealed = index_candidates(root, shard_id)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.into_path())
        .filter_map(|path| sealed_index_log_span(&path, shard_id).map(|span| (span.start, path)))
        .collect::<Vec<_>>();
    sealed.sort_by_key(|(start, _)| *start);
    let mut paths = sealed.into_iter().map(|(_, path)| path).collect::<Vec<_>>();
    paths.push(index_log_path(root, shard_id));
    #[cfg(test)]
    super::probe::PIECE_PATHS.fetch_add(paths.len() as u64, std::sync::atomic::Ordering::Relaxed);
    paths
}

/// Bytes of every piece of this shard's index log, sealed pieces included.
pub(super) fn index_log_total_bytes(root: &Path, shard_id: ShardId) -> u64 {
    index_log_segment_paths(root, shard_id)
        .into_iter()
        .filter_map(|path| metadata(&path).ok())
        .map(|metadata| metadata.len())
        .sum()
}

pub(super) fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    sync_parent_dir_observed(path).map(|_| ())
}

pub(super) fn sync_parent_dir_observed(path: &Path) -> std::io::Result<bool> {
    if let Some(parent) = path.parent() {
        // A DIRECTORY handle, opened only to `fsync` it: no byte is ever read through it, so
        // it takes no tally. Spelled in full for the same reason the two creates above are.
        if let Ok(dir) = open_read(parent) {
            crate::durability_metrics::record_barrier("engine_index_log_dir");
            dir.sync_all()?;
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    #[test]
    fn sealed_span_parser_preserves_numeric_fields_and_rejects_shard_aliases() {
        use super::*;
        let root = Path::new("logs");
        for shard in [0, 7, 70, u64::MAX] {
            let span = IndexSegmentSpan { start: 1, end: 12, max_applied_wal: u64::MAX };
            let canonical = sealed_index_log_path(root, shard, span);
            assert_eq!(sealed_index_log_span(&canonical, shard), Some(span));
            assert_eq!(sealed_index_log_span(&canonical, shard.wrapping_add(1)), None);
            for suffix in [INDEX_LOG_SUFFIX, LEGACY_INDEX_LOG_SUFFIX] {
                let leaf = format!("shard-{shard}.indexlog.1-12-{}.{suffix}", u64::MAX);
                assert_eq!(sealed_index_log_span(&root.join(&leaf), shard), Some(span));
                let padded = canonical.with_extension(suffix);
                assert_eq!(sealed_index_log_span(&padded, shard), Some(span));
                for invalid in [
                    format!("shard-0{shard}.indexlog.1-12-3.{suffix}"),
                    format!("shard-+{shard}.indexlog.1-12-3.{suffix}"),
                    format!("shard-{shard}.indexlog.{suffix}"),
                    format!("shard-{shard}.indexlog.1-12.{suffix}"),
                    format!("shard-{shard}.indexlog.1-12-3-4.{suffix}"),
                    format!("shard-{shard}.indexlog.1-12-18446744073709551616.{suffix}"),
                    format!("{leaf}.tmp"),
                ] {
                    assert_eq!(sealed_index_log_span(&root.join(&invalid), shard), None, "{invalid}");
                }
            }
        }
    }

    /// No file outside this one opens, lists, measures, renames or removes anything on its own.
    ///
    /// Reads the production part of each index-log source (everything before its test module),
    /// with comments stripped so a sentence about the filesystem is not mistaken for a call, and
    /// fails naming the line that reaches storage directly.
    #[test]
    fn the_index_log_reaches_storage_only_through_this_module() {
        let sources = [
            ("index_log.rs", include_str!("../index_log.rs")),
            ("index_log/catalog_prefix_gc.rs", include_str!("catalog_prefix_gc.rs")),
            ("index_log/background_flush.rs", include_str!("background_flush.rs")),
            ("index_log/apply_mode.rs", include_str!("apply_mode.rs")),
        ];
        let forbidden = ["std::fs", "fs::", "OpenOptions", "File::", ".exists()"];
        let mut offenders = Vec::new();
        let mut lines_checked = 0;
        for (name, source) in sources {
            let production = source.split("\n#[cfg(test)]\nmod tests").next().unwrap_or(source);
            for (number, line) in production.lines().enumerate() {
                // The unix extension traits read a handle already opened here; importing them is not a call.
                let code = line.split("//").next().unwrap_or("").replace("std::os::unix::fs::", "");
                lines_checked += 1;
                if let Some(token) = forbidden.iter().find(|token| code.contains(*token)) {
                    offenders.push(format!("{name}:{}: `{token}` in `{}`", number + 1, line.trim()));
                }
            }
        }
        assert!(lines_checked > 5_000, "the guard read only {lines_checked} lines; it is not reading the sources");
        assert!(offenders.is_empty(), "storage reached outside index_log/storage.rs:\n{}", offenders.join("\n"));
    }

    /// Naming and identity live here too: the rest of the index log never spells a piece's name,
    /// parses one, or compares two handles by device and inode. That is what lets the same
    /// questions be answered by a store whose pieces have no file names at all.
    #[test]
    fn the_index_log_leaves_piece_names_and_identity_to_this_module() {
        let sources = [
            ("index_log.rs", include_str!("../index_log.rs")),
            ("index_log/catalog_prefix_gc.rs", include_str!("catalog_prefix_gc.rs")),
        ];
        let forbidden = ["indexlog.{", "MetadataExt", ".ino()", ".dev()", "fn index_log_path(", "fn sealed_index_log_span("];
        let mut offenders = Vec::new();
        for (name, source) in sources {
            let production = source.split("\n#[cfg(test)]\nmod tests").next().unwrap_or(source);
            for (number, line) in production.lines().enumerate() {
                let code = line.split("//").next().unwrap_or("");
                if let Some(token) = forbidden.iter().find(|token| code.contains(*token)) {
                    offenders.push(format!("{name}:{}: `{token}` in `{}`", number + 1, line.trim()));
                }
            }
        }
        assert!(offenders.is_empty(), "piece naming or identity outside index_log/storage.rs:\n{}", offenders.join("\n"));
        let own = include_str!("storage.rs");
        assert!(own.contains("fn sealed_index_log_span(") && own.contains("fn same_piece("), "the guard is looking for the wrong things");
    }

    /// The guard is armed: a line it must refuse is refused.
    #[test]
    fn the_storage_guard_refuses_a_direct_call() {
        let line = "        let file = std::fs::File::open(path)?;";
        let code = line.split("//").next().unwrap();
        assert!(["std::fs", "fs::", "OpenOptions", "File::", ".exists()"].iter().any(|token| code.contains(token)));
        let comment = "        // std::fs::File::open would not be counted";
        let code = comment.split("//").next().unwrap();
        assert!(!["std::fs", "fs::", "OpenOptions", "File::", ".exists()"].iter().any(|token| code.contains(token)));
    }
}
