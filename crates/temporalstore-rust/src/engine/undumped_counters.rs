// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! HOW MUCH LOG A SHARD HAS NOT DUMPED, READ FROM THE SHARD'S GAUGES.
//!
//! The dump gate asks how many log bytes sit above the oldest write no dump has captured. The
//! plan answers it from the dirty buckets' claims, which it reads under the shard guard. A caller
//! that only needs the figure (the maintenance loop deciding whether the dump stage is due) should
//! not take that guard. The shard already publishes, on every write, how many buckets are dirty
//! and the oldest claim among them; these figures are read from those two gauges and the log's
//! byte marks, with plain loads.
//!
//! When a bucket is dirty but the oldest-claim gauge has nothing to say (a dirty bucket with no
//! claim), the figures fall back to the plan's claims-based answer, so they never read low.
use super::ShardId;
use super::TemporalEngine;

/// What the gauges say about a shard's undumped log.
enum Undumped {
    /// No bucket is dirty: nothing is undumped.
    Nothing,
    /// Undumped from this log sequence on.
    From(u64),
    /// Dirty, but the gauges cannot say from where: ask the claims.
    Unknown,
}

// Read by the log stage's dump gate (`reclaim_wal`), every round.
impl TemporalEngine {
    pub(crate) fn records_from_claim(last: u64, claim: u64) -> u64 {
        last.checked_sub(claim).map_or(0, |delta| delta.saturating_add(1))
    }

    #[cfg(test)]
    pub(crate) fn clear_claim_gauge_for_test(&self, shard_id: ShardId) {
        self.shards.published_gauges(shard_id).unwrap()
            .oldest_dirty_claim.store(0, std::sync::atomic::Ordering::Relaxed);
    }

    fn undumped_by_gauges(&self, shard_id: ShardId) -> Undumped {
        if self.dirty_bucket_count(shard_id) == 0 {
            return Undumped::Nothing;
        }
        match self.oldest_dirty_claim(shard_id) {
            #[cfg(test)]
            Some(claim) if std::env::var_os("TS_PLANT_UNDUMPED_OFF_BY_ONE").is_some() => {
                Undumped::From(claim.saturating_add(1))
            }
            Some(claim) => Undumped::From(claim),
            None => Undumped::Unknown,
        }
    }

    /// Log bytes above the oldest undumped write, from the gauges and the log's byte marks; the
    /// plan's claims-based answer when the gauges cannot say or the marks do not reach the claim.
    pub(crate) fn undumped_wal_bytes(&self, shard_id: ShardId) -> u64 {
        match self.undumped_by_gauges(shard_id) {
            Undumped::Nothing => 0,
            // FROM the claim, its own record included, as the plan counts it (#3660): a claim names
            // the first undumped record, not the last dumped one.
            Undumped::From(claim) => self
                .wal_store
                .appended_len_from_sequence(shard_id, claim)
                .unwrap_or_else(|| self.undumped_wal_bytes_above_oldest_dirty(shard_id)),
            Undumped::Unknown => self.undumped_wal_bytes_above_oldest_dirty(shard_id),
        }
    }

    /// Log records at and above the oldest undumped write, from the gauges; when they cannot say,
    /// the records since the newest dump, as the plan counts them.
    pub(crate) fn undumped_wal_records(&self, shard_id: ShardId) -> u64 {
        let last = self.wal_store.stats_without_rescan(shard_id).last_sequence;
        match self.undumped_by_gauges(shard_id) {
            Undumped::Nothing => 0,
            Undumped::From(claim) => Self::records_from_claim(last, claim),
            Undumped::Unknown => last.saturating_sub(self.storage_dump_wal_sequence(shard_id).unwrap_or(0)),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::TemporalEngine;
    use crate::engine::{Command, ExecuteRequest};

    #[test]
    fn inclusive_claim_count_at_the_last_sequence() {
        let count = TemporalEngine::records_from_claim;
        assert_eq!(count(4, 5), 0);
        assert_eq!(count(5, 5), 1);
        assert_eq!(count(u64::MAX, u64::MAX), 1);
        assert_eq!(count(u64::MAX, u64::MAX - 1), 2);
        assert_eq!(count(u64::MAX, 1), u64::MAX);
    }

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

    /// The figures read from the gauges equal the plan's claims-based answer, which reads the
    /// shard under its guard: nothing on an untouched shard, and after writes, the bytes and
    /// records from the oldest dirty claim. The planted switch `TS_PLANT_UNDUMPED_OFF_BY_ONE` reads
    /// one record past the claim and must turn this red.
    #[test]
    fn the_gauges_answer_the_undumped_figures_as_the_claims_do() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        assert_eq!(engine.undumped_wal_bytes(1), 0, "an untouched shard has nothing undumped");
        assert_eq!(engine.undumped_wal_records(1), 0);
        assert_eq!(engine.undumped_wal_bytes(1), engine.undumped_wal_bytes_above_oldest_dirty(1));

        for item in 0..200 {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("undumped-{item:04}"), value: vec![7; 200] },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
        engine.write_ahead_log_store().flush(1).unwrap();
        let last = engine.write_ahead_log_store().stats_without_rescan(1).last_sequence;
        // NON-VACUITY: the writes dirtied buckets and published a claim the figures can use.
        assert!(last >= 200, "last sequence {last}");
        assert!(engine.dirty_bucket_count(1) > 0, "the writes left no dirty bucket");
        let claim = engine.oldest_dirty_claim(1).expect("the writes published no oldest claim");
        assert!(claim >= 1 && claim <= last, "claim {claim} outside the log 1..={last}");

        let bytes = engine.undumped_wal_bytes(1);
        assert!(bytes > 0);
        assert_eq!(bytes, engine.undumped_wal_bytes_above_oldest_dirty(1),
            "the gauges and the claims disagree on the undumped bytes");
        assert_eq!(engine.undumped_wal_records(1), last + 1 - claim);
    }
}
