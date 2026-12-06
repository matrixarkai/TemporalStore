// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Whether a log a shard writes has lost its fence, for the maintenance loop.

use super::*;

impl BlockStore {
    /// True when a log that backs `shard_id`'s writers has lost its fence for good: another owner holds
    /// it and this process may write nothing more through it. A tick loop that sees `true` has nothing
    /// left to do until the shard is loaded again. False for a store whose slabs are files, and for a
    /// shard with no fenced log. Takes no state lock and opens nothing.
    ///
    /// Today the slabs are the only family on durable logs, and one store holds one fence for all its
    /// shards, so `shard_id` does not narrow the answer yet; the argument is the stable name the loop
    /// calls, and the answer narrows behind it when the WAL and the index log are per-shard logs.
    pub fn shard_log_is_fenced(&self, _shard_id: u64) -> bool {
        self.read_view.slab_log.as_ref().is_some_and(|backend| backend.any_writer_fenced())
    }
}
