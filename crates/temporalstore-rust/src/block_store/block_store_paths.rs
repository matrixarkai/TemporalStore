// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Every directory fsync this module issues, counted for the life of the process.
///
/// COUNTED RATHER THAN TIMED. What an fsync costs depends on the device, on the page cache and on
/// what else the box is doing; how MANY of them a round issues is the shape itself, and it reads
/// the same number on a loaded machine as on an idle one.
///
/// THE COUNTER SITS ON THE PRIMITIVE, NOT ON THE CALL SITE. A count taken inside
/// `move_slab_to_delayed_destroy` would stop seeing the fsyncs the moment they moved out of it --
/// which is exactly the change this exists to measure, so the instrument would go blind on the
/// one edit it is watching for. At `sync_dir`/`sync_parent_dir` it cannot: every directory fsync
/// the block store performs goes through one of these two functions, wherever it is called from.
///
/// `wal.rs`, `index_log.rs` and `engine.rs` each keep their own private `sync_parent_dir`, so this
/// counts block-store directory fsyncs and nothing else.
static DIRECTORY_FSYNCS: AtomicU64 = AtomicU64::new(0);

pub(super) fn note_directory_sync() { DIRECTORY_FSYNCS.fetch_add(1, Ordering::Relaxed); }

/// Directory fsyncs issued by the block store so far.
///
/// A caller measuring a stage must take a delta across it, never an absolute: this is
/// process-global and every store in the process contributes.
pub(crate) fn directory_fsyncs() -> u64 {
    DIRECTORY_FSYNCS.load(Ordering::Relaxed)
}

/// The file of slab `block_slab_id`, owned by shard `owner`. An owned slab lives in its shard's
/// own directory; a slab no shard owns (the legacy shared writer's, checkpoint and imported slabs)
/// lives at the store root.
pub(super) fn slab_path_of(root: &Path, owner: Option<u64>, block_slab_id: u64) -> PathBuf {
    let name = format!("block_segment_{block_slab_id:020}.seg");
    match owner {
        Some(shard) => shard_dir(root, shard).join(name),
        None => root.join(name),
    }
}

const SHARD_DIR_PREFIX: &str = "shard-";

/// The directory holding the slab files shard `shard` owns.
pub(super) fn shard_dir(root: &Path, shard: u64) -> PathBuf {
    root.join(format!("{SHARD_DIR_PREFIX}{shard:020}"))
}

/// The shard a directory entry under the store root names, if it is a shard directory.
pub(super) fn shard_of_dir_name(name: &str) -> Option<u64> {
    name.strip_prefix(SHARD_DIR_PREFIX)?.parse().ok()
}

/// Every shard directory under the store root. A missing root has none.
pub(super) fn shard_dirs(root: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut dirs = Vec::new();
    let entries = match crate::served_storage::list(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(dirs),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let entry = entry?;
        let is_shard = entry.file_name().to_str().and_then(shard_of_dir_name).is_some();
        if is_shard && entry.file_type()?.is_dir() {
            dirs.push(entry.path());
        }
    }
    dirs.sort();
    Ok(dirs)
}

/// The root-level file of slab `block_slab_id`, for tests that address a root-level file
/// directly. Production code names the owner through `slab_path_of`.
#[cfg(test)]
pub(super) fn slab_path(root: &Path, block_slab_id: u64) -> PathBuf {
    slab_path_of(root, None, block_slab_id)
}

pub(super) fn slab_manifest_path(root: &Path) -> PathBuf {
    root.join("slab_manifest.pb")
}

pub(super) fn delayed_destroy_dir(root: &Path) -> PathBuf {
    root.join(".block_segment_trash")
}

pub(super) fn delayed_destroy_path(root: &Path, block_slab_id: u64) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    delayed_destroy_dir(root).join(format!(
        "block_segment_{block_slab_id:020}.seg.deleted.{nanos}"
    ))
}

pub(super) fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        if let Ok(dir) = crate::served_storage::open_read(parent) {
            dir.sync_all()?;
            DIRECTORY_FSYNCS.fetch_add(1, Ordering::Relaxed);
        }
    }
    Ok(())
}

/// Creates the directory a slab file at `path` lives in when it is missing, and makes the new
/// directory durable in the store root before any slab is named inside it. A root-level path
/// needs nothing.
pub(super) fn ensure_slab_dir(root: &Path, path: &Path) -> std::io::Result<()> {
    let Some(parent) = path.parent() else { return Ok(()) };
    if parent == root || crate::served_storage::try_exists(parent)? {
        return Ok(());
    }
    crate::served_storage::create_dir_all(parent)?;
    sync_required_dir(root)
}

pub(super) fn sync_dir(path: &Path) -> std::io::Result<()> {
    if let Ok(dir) = crate::served_storage::open_read(path) {
        dir.sync_all()?;
        DIRECTORY_FSYNCS.fetch_add(1, Ordering::Relaxed);
    }
    Ok(())
}

pub(super) fn sync_required_dir(path: &Path) -> std::io::Result<()> {
    let dir = crate::served_storage::open_read(path)?;
    if !dir.metadata()?.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "required directory barrier does not name a directory",
        ));
    }
    dir.sync_all()?;
    DIRECTORY_FSYNCS.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

pub(super) fn now_unix_ms() -> u64 {
    #[cfg(test)]
    if let Some(clock) = crate::test_clock::now_ms() { return clock; }
    system_time_unix_ms(std::time::SystemTime::now()).unwrap_or_default()
}

pub(super) fn file_created_unix_ms(path: &Path) -> Option<u64> {
    crate::served_storage::metadata(path)
        .ok()
        .and_then(|metadata| metadata.created().ok())
        .and_then(system_time_unix_ms)
}

pub(super) fn file_modified_unix_ms(path: &Path) -> Option<u64> {
    crate::served_storage::metadata(path)
        .ok()
        .and_then(|metadata| metadata.modified().ok())
        .and_then(system_time_unix_ms)
}

pub(super) fn system_time_unix_ms(time: std::time::SystemTime) -> Option<u64> {
    time.duration_since(std::time::UNIX_EPOCH)
        .ok()
        .map(|duration| duration.as_millis() as u64)
}

