// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Write-command classification for the data node, extracted from data_node.rs.
//!
//! The data node keeps no dirty state of its own. A successful write is filed dirty by the
//! engine, per routing bucket, in its claim-ordered dirty set
//! ([`TemporalEngine::dirty_bucket_count`]); that set is the only dirty state a dump consults,
//! and the runtime's dirty reports read it from there.

use super::*;
use crate::types::{Command, ExecuteResponse};

pub(super) fn command_was_applied(command: &Command, response: &ExecuteResponse) -> bool {
    response.status.ok
        && (!matches!(
            command,
            Command::HashMultiSetIfTimestampOlder { .. }
                | Command::StringSetConditional { return_old: false, .. }
        ) || matches!(&response.response, CommandResponse::Integer { value } if *value > 0))
        && is_write_command(command)
}

// Delegate to the engine's authoritative write-command classifier (the same one that gates WAL
// persistence). The data_node lifecycle write-barrier MUST use it so the two can never drift: a
// stale subset here mis-classified context / control-state (change/selection) /
// conditional-string writes as READS, letting them bypass the lifecycle write gate (execute
// against a shard being torn down).
pub(super) fn is_write_command(command: &Command) -> bool {
    crate::engine::is_write_command(command)
}

#[cfg(test)]
thread_local! {
    /// How many per-key dirty marks the write path made on this thread. The data node keeps no
    /// per-key dirty set, so on the shipped path this never moves.
    pub(super) static DIRTY_MARKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// PLANT: when set, a successful write records a per-key dirty mark again -- the shape this
    /// module used to have -- so the guard that asserts no mark is made can be shown to fire.
    pub(super) static WRITE_MARKS_A_DIRTY_SET_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(super) fn note_dirty_mark() {
    DIRTY_MARKS.with(|marks| marks.set(marks.get() + 1));
}

/// Called once on the successful-write path. Does nothing unless the plant is set.
#[cfg(test)]
pub(super) fn note_planted_dirty_mark(successful_write: bool) {
    if successful_write && WRITE_MARKS_A_DIRTY_SET_FOR_PLANT.with(std::cell::Cell::get) {
        note_dirty_mark();
    }
}

#[cfg(test)]
#[path = "dirty_mark_guard_tests.rs"]
mod dirty_mark_guard_tests;
