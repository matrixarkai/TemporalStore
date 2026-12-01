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
//! Today every operation is the local filesystem, exactly as before. The point of having one place
//! is the next step: the same operations served by a durable log on the store a node's mode
//! names (local files in raft mode, MatrixObject in shared-store mode), without the rest of the
//! index log changing.

use std::fs::{self, File, OpenOptions, ReadDir};
use std::io;
use std::path::Path;

/// A piece (or directory) the index log holds open.
pub(super) type StorageFile = File;
/// What the store reports about a piece: its length and, on unix, its identity.
pub(super) type StorageMetadata = fs::Metadata;

pub(super) fn create_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    fs::create_dir_all(path)
}

/// Open a piece to read it. Also opens a directory so it can be synced.
pub(super) fn open_read(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    File::open(path)
}

/// Open the active piece to read its tail and truncate a torn end.
pub(super) fn open_read_write(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    OpenOptions::new().read(true).write(true).open(path)
}

/// Open the active piece to append to it, creating it if it is new.
pub(super) fn open_append(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    OpenOptions::new().create(true).append(true).open(path)
}

/// Open an existing piece to sync it before it is sealed.
pub(super) fn open_write(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    OpenOptions::new().write(true).open(path)
}

/// Create (or empty) a temporary piece that a rewrite fills and then renames into place.
pub(super) fn create(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    File::create(path)
}

pub(super) fn metadata(path: impl AsRef<Path>) -> io::Result<StorageMetadata> {
    fs::metadata(path)
}

/// Metadata without following a link: an inventory refuses a sealed name that is not a file.
pub(super) fn symlink_metadata(path: impl AsRef<Path>) -> io::Result<StorageMetadata> {
    fs::symlink_metadata(path)
}

pub(super) fn exists(path: impl AsRef<Path>) -> bool {
    path.as_ref().exists()
}

/// The entries of the directory a shard's pieces live in.
pub(super) fn list(dir: impl AsRef<Path>) -> io::Result<ReadDir> {
    fs::read_dir(dir)
}

pub(super) fn remove(path: impl AsRef<Path>) -> io::Result<()> {
    fs::remove_file(path)
}

/// Seal a piece under its span-bearing name, or install a rewritten piece over the active one.
pub(super) fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    fs::rename(from, to)
}

#[cfg(test)]
mod tests {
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
