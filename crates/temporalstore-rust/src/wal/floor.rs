// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A per-shard truncation floor for the write-ahead log.
//!
//! A reclaim pass that removes records from the piece being written copies every record it keeps
//! into a new file, takes a barrier and renames it over the old one. The floor is the other way
//! to remove them: a mark kept beside the log that every reader honours, so the records below it
//! are gone for the reader while the bytes stay on disk until the piece is sealed and a later
//! pass unlinks it whole. Moving the mark is a small file write, not a rewrite.
//!
//! The floor is a PAIR, because the log is read two ways. Position readers (`read_at_log_id`,
//! `locate_log_id`, `read_range`, the restore residual) name a log id; sequence readers
//! (`scan` from a sequence, `scan_decoded_window`, `record_count`, `replay_start_after_sequence`)
//! name a sequence. A log id cannot clamp a sequence reader without reading, so both halves are
//! stored and each reader clamps by its own.
//!
//! STAGE A: this module and its readers exist and honour the floor, and NOTHING moves it. Every
//! shard's floor is [`WalFloor::NONE`], which clamps nothing, so a log reads exactly as it did
//! before. The reclaim pass that moves it is a later change.
//!
//! The format stays plain decimal on purpose: a rename without a data barrier can leave a
//! truncated file after a crash, and every prefix of a decimal number is smaller or equal, so a
//! truncated pair reads as a LOWER floor (more records), never a higher one.
//!
//! The mark is written by rename with no barrier. A record is truncated only once a dump reflects
//! it, and replay filters by sequence before anything else, so a lost mark can only make the log
//! longer, never shorter. A mark that cannot be parsed reads as [`WalFloor::NONE`] for the same
//! reason: it shows more records, never fewer.

use std::io;
use std::path::{Path, PathBuf};

use crate::types::ShardId;

#[cfg(test)]
thread_local! {
    /// Makes every reader ignore the floor, so a test can require that a hidden record reappears.
    /// The planted fault for the guard that reads honour it.
    pub(crate) static WAL_FLOOR_IGNORED_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

fn ignored_for_plant() -> bool {
    #[cfg(test)]
    {
        WAL_FLOOR_IGNORED_FOR_PLANT.with(std::cell::Cell::get)
    }
    #[cfg(not(test))]
    {
        false
    }
}

/// Where a shard's records start, for the reader: everything below it is gone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct WalFloor {
    /// The log id (a position in the log's whole history) of the first record that is still live.
    pub(crate) log_id: u64,
    /// The sequence of that record.
    pub(crate) first_sequence: u64,
}

impl WalFloor {
    /// No floor: clamps nothing. What every shard has until something moves it.
    pub(crate) const NONE: WalFloor = WalFloor { log_id: 0, first_sequence: 0 };

    pub(crate) fn is_none(self) -> bool {
        self == Self::NONE
    }

    /// Where a position reader asked to start, after the floor.
    pub(crate) fn clamp_log_id(self, start: u64) -> u64 {
        if ignored_for_plant() {
            return start;
        }
        start.max(self.log_id)
    }

    /// Where a sequence reader asked to start, after the floor.
    pub(crate) fn clamp_sequence(self, from: u64) -> u64 {
        if ignored_for_plant() {
            return from;
        }
        from.max(self.first_sequence)
    }

    /// Whether a position reader must treat this log id as gone: the answer a record that was
    /// physically removed gives, so a reader below the floor is told it is behind the log.
    pub(crate) fn hides_log_id(self, log_id: u64) -> bool {
        !ignored_for_plant() && log_id < self.log_id
    }

    /// Whether a sequence reader must treat this sequence as gone.
    pub(crate) fn hides_sequence(self, sequence: u64) -> bool {
        !ignored_for_plant() && sequence < self.first_sequence
    }

    /// How many bytes at the start of a piece that begins at log id `piece_base` the floor hides.
    /// Callers pass a sealed piece's FILE length as the body: for a piece wholly below the floor
    /// that hides the whole file, which is wanted; for a floor inside a piece the answer is
    /// `log_id - piece_base`, body bytes only, so the header stays counted as visible. That is
    /// negligible and deliberate: do not "fix" it.
    /// Zero for a piece wholly at or above the floor, the whole span for one wholly below it.
    /// Every figure derived from a file's length subtracts this, or a log whose prefix is hidden
    /// reads as bigger than it is.
    pub(crate) fn hidden_prefix_bytes(self, piece_base: u64, piece_body_len: u64) -> u64 {
        if ignored_for_plant() || self.log_id <= piece_base {
            return 0;
        }
        (self.log_id - piece_base).min(piece_body_len)
    }
}

/// Where a shard's floor is kept: beside its log, under a name no piece parser reads.
pub(crate) fn floor_path(root: &Path, shard_id: ShardId) -> PathBuf {
    root.join(format!("shard-{shard_id}.wal.floor"))
}

/// The shard's floor as last written, or [`WalFloor::NONE`] when none was or it cannot be read.
pub(crate) fn read_floor(root: &Path, shard_id: ShardId) -> WalFloor {
    let Ok(bytes) = crate::served_storage::read(floor_path(root, shard_id)) else {
        return WalFloor::NONE;
    };
    let Ok(text) = String::from_utf8(bytes) else {
        return WalFloor::NONE;
    };
    let mut parts = text.split_whitespace();
    let log_id = parts.next().and_then(|part| part.parse::<u64>().ok());
    let first_sequence = parts.next().and_then(|part| part.parse::<u64>().ok());
    match (log_id, first_sequence, parts.next()) {
        (Some(log_id), Some(first_sequence), None) => WalFloor { log_id, first_sequence },
        _ => WalFloor::NONE,
    }
}

/// Moves the shard's floor up to `floor`. A floor that does not rise (its log id is not above the
/// one on disk) is not written: the floor never moves down. Returns whether it was written.
///
/// The caller computes the retention inputs under the publication hold and passes them here, so a
/// call that forgets them cannot compile: `retention_floor_sequence` is the lowest sequence any
/// retained manifest or registered live value still needs, and `durable_ceiling` is the highest
/// sequence a dump reflects. A floor whose `first_sequence` is above
/// `min(retention_floor_sequence, durable_ceiling + 1)` would hide a record something still reads,
/// and is refused. `floor` must be the pair (log id of the START of the record at that sequence,
/// that sequence): both halves must rise together and agree.
///
/// Written by rename, so a reader sees the old floor or the new one, never half of one, and with
/// no barrier: see the module doc for why a lost floor is safe.
pub(crate) fn raise_floor(
    root: &Path,
    shard_id: ShardId,
    floor: WalFloor,
    retention_floor_sequence: u64,
    durable_ceiling: u64,
) -> io::Result<bool> {
    let on_disk = read_floor(root, shard_id);
    if floor.log_id <= on_disk.log_id {
        return Ok(false);
    }
    let allowed = retention_floor_sequence.min(durable_ceiling.saturating_add(1));
    if floor.first_sequence == 0
        || (on_disk.log_id > 0 && floor.first_sequence <= on_disk.first_sequence)
        || floor.first_sequence > allowed
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the WAL floor must rise on both halves and stay within what is retained and dumped",
        ));
    }
    let path = floor_path(root, shard_id);
    let temp = temp_path(root, shard_id);
    {
        use std::io::Write as _;
        crate::served_storage::create(&temp)?
            .write_all(format!("{} {}", floor.log_id, floor.first_sequence).as_bytes())?;
    }
    crate::served_storage::rename(&temp, &path)?;
    Ok(true)
}

/// Drops a temp file a crash left behind. Called once, when a shard's writer is made (store open),
/// never on a read: a second store opening the same root while a raise sits between its create
/// and its rename must not delete the temp out from under it.
pub(crate) fn remove_stale_temp(root: &Path, shard_id: ShardId) {
    let _ = crate::served_storage::remove(&temp_path(root, shard_id));
}

fn temp_path(root: &Path, shard_id: ShardId) -> PathBuf {
    floor_path(root, shard_id).with_extension("floor.tmp")
}

/// Raises with no retention bound, for tests that write a floor to read it back.
#[cfg(test)]
pub(crate) fn raise_floor_unchecked(root: &Path, shard_id: ShardId, floor: WalFloor) -> io::Result<bool> {
    raise_floor(root, shard_id, floor, u64::MAX, u64::MAX)
}
