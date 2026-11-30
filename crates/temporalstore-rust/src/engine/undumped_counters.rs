// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! HOW MUCH LOG A SHARD HAS NOT DUMPED, READ FROM ONE NUMBER PER SHARD.
//!
//! The dump gate asks how many log bytes sit above the oldest write no dump has captured. The
//! plan answers it from the dirty buckets' claims, which it reads under the shard guard. A caller
//! that only needs the figure (the maintenance loop deciding whether the dump stage is due) should
//! not take that guard. So the oldest claim is kept here, one atomic per shard, stored by whoever
//! maintains the ordered dirty set after it drops the shard guard, and read with plain loads.
//!
//! A shard nobody has noted reads as UNKNOWN, and the figures fall back to the claims-based answer
//! the plan uses today, so nothing changes until the ordered dirty set feeds this.
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use super::ShardId;

use super::TemporalEngine;

/// Never noted: fall back to the claims.
const UNKNOWN: u64 = 0;
/// Noted with no dirty bucket: nothing is undumped.
const NONE_DIRTY: u64 = u64::MAX;

#[derive(Debug, Default)]
pub(crate) struct OldestDirtyClaims {
    by_shard: RwLock<HashMap<ShardId, Arc<AtomicU64>>>,
}

impl OldestDirtyClaims {
    fn slot(&self, shard_id: ShardId) -> Option<Arc<AtomicU64>> {
        self.by_shard.read().expect("oldest dirty claims poisoned").get(&shard_id).cloned()
    }

    fn slot_or_insert(&self, shard_id: ShardId) -> Arc<AtomicU64> {
        if let Some(slot) = self.slot(shard_id) {
            return slot;
        }
        Arc::clone(
            self.by_shard
                .write()
                .expect("oldest dirty claims poisoned")
                .entry(shard_id)
                .or_insert_with(|| Arc::new(AtomicU64::new(UNKNOWN))),
        )
    }

    /// What was last noted: `None` when never noted, `Some(None)` when noted with no dirty bucket.
    fn read(&self, shard_id: ShardId) -> Option<Option<u64>> {
        match self.slot(shard_id)?.load(Ordering::Acquire) {
            UNKNOWN => None,
            NONE_DIRTY => Some(None),
            claim => Some(Some(claim)),
        }
    }
}

// Read by the maintenance loop and fed by the ordered dirty set, both landing separately.
#[cfg_attr(not(test), allow(dead_code))]
impl TemporalEngine {
    /// Record the shard's oldest dirty claim: the lowest `first_dirty_wal_sequence` of any dirty
    /// bucket, or `None` when no bucket is dirty. Call after the shard guard is released; a claim
    /// of 0 (a dirty bucket with no claim) must be passed as unknown by not calling at all.
    pub(crate) fn note_oldest_dirty_claim(&self, shard_id: ShardId, oldest: Option<u64>) {
        let value = match oldest {
            None => NONE_DIRTY,
            Some(UNKNOWN) | Some(NONE_DIRTY) => return,
            Some(claim) => claim,
        };
        self.oldest_dirty_claims.slot_or_insert(shard_id).store(value, Ordering::Release);
    }

    /// Log bytes above the oldest undumped write, from the noted claim; the plan's claims-based
    /// answer when the shard was never noted or the log's byte marks do not reach the claim.
    pub(crate) fn undumped_wal_bytes(&self, shard_id: ShardId) -> u64 {
        match self.oldest_dirty_claims.read(shard_id) {
            Some(None) => 0,
            Some(Some(claim)) => self
                .wal_store
                .appended_len_since_sequence(shard_id, claim)
                .unwrap_or_else(|| self.undumped_wal_bytes_above_oldest_dirty(shard_id)),
            None => self.undumped_wal_bytes_above_oldest_dirty(shard_id),
        }
    }

    /// Log records at and above the oldest undumped write, from the noted claim; when never noted,
    /// the records since the newest dump, as the plan counts them.
    pub(crate) fn undumped_wal_records(&self, shard_id: ShardId) -> u64 {
        let last = self.wal_store.stats_without_rescan(shard_id).last_sequence;
        match self.oldest_dirty_claims.read(shard_id) {
            Some(None) => 0,
            Some(Some(claim)) => last.saturating_add(1).saturating_sub(claim),
            None => last.saturating_sub(self.storage_dump_wal_sequence(shard_id).unwrap_or(0)),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::TemporalEngine;
    use crate::engine::{Command, ExecuteRequest};

    fn open(dir: &std::path::Path) -> TemporalEngine {
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.join("cache"),
            dir.join("blocks"),
            dir.join("indexes"),
        );
        engine.load_shard(1);
        engine
    }

    /// Unknown falls back to the plan's answer; a noted claim is read without the shard guard and
    /// agrees with the log's byte marks; a noted "nothing dirty" reads zero.
    #[test]
    fn the_noted_oldest_claim_answers_the_undumped_figures() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        for item in 0..200 {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("undumped-{item:04}"), value: vec![7; 200] },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
        engine.write_ahead_log_store().flush(1).unwrap();
        let last = engine.write_ahead_log_store().stats_without_rescan(1).last_sequence;
        // NON-VACUITY: the log holds records.
        assert!(last >= 200, "last sequence {last}");

        // Never noted: the plan's claims-based answer.
        assert_eq!(engine.undumped_wal_bytes(1), engine.undumped_wal_bytes_above_oldest_dirty(1));

        // Noted: records from the claim, bytes from the marks.
        let claim = last / 2;
        engine.note_oldest_dirty_claim(1, Some(claim));
        assert_eq!(engine.undumped_wal_records(1), last + 1 - claim);
        let expected = engine.write_ahead_log_store().appended_len_since_sequence(1, claim)
            .unwrap_or_else(|| engine.undumped_wal_bytes_above_oldest_dirty(1));
        assert_eq!(engine.undumped_wal_bytes(1), expected);
        assert!(engine.undumped_wal_bytes(1) > 0);

        // A later, older claim moves the figure up; "nothing dirty" reads zero.
        engine.note_oldest_dirty_claim(1, Some(1));
        assert_eq!(engine.undumped_wal_records(1), last);
        engine.note_oldest_dirty_claim(1, None);
        assert_eq!(engine.undumped_wal_records(1), 0);
        assert_eq!(engine.undumped_wal_bytes(1), 0);

        // A claim of 0 is not a claim and leaves the last noted value.
        engine.note_oldest_dirty_claim(1, Some(0));
        assert_eq!(engine.undumped_wal_bytes(1), 0);
    }
}
