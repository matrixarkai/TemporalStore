// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE RECLAIM_WAL STAGE RETIRES THE MANIFESTS ITS OWN DUMP SUPERSEDED.
//!
//! A new dump is the only event that makes an older manifest prunable: the newest manifest is
//! always retained, and an older one goes once a newer one covers what it covered. Every dump the
//! loop takes is this stage's capped dump, so the prune runs here, right after that dump, and the
//! roll-forward of an interrupted install runs beside it.
//!
//! Both need the shard's compaction pass lock, which a compaction slice or an install can hold
//! for a long time. This stage never waits for it: when the lock is held the round skips both and
//! counts the skip. A superseded manifest left one round longer only holds its disk, and an
//! interrupted install is found again by the next round, so skipping loses nothing.
use super::*;

impl DataNodeRuntime {
    /// Roll interrupted installs forward, then, in a round that dumped, prune what the dump
    /// superseded. Returns whether any manifest was removed.
    ///
    /// ROLL-FORWARD FIRST: the prune drops install markers, and an interrupted install recovers
    /// from its marker, so a marker must be acted on before a prune may remove it.
    ///
    /// The prune runs only after a dump. An advancing follower or raft-snapshot cursor can also
    /// make a manifest prunable; such a manifest waits for the next dump. Cursors only ever hold
    /// more, never less, so the wait keeps a manifest longer and never drops one early.
    pub(super) fn prune_manifests_after_wal_stage_dump(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
        dumped: bool,
    ) -> bool {
        #[cfg(test)]
        if std::env::var_os("TS_PLANT_WAL_STAGE_LEAVES_MANIFESTS").is_some() {
            return false;
        }
        let engine = &self.inner.engine;
        let mut busy = false;
        let mut rolled_forward = 0u64;
        match engine.try_roll_forward_bucket_dump_installs(shard_id) {
            Some(reports) => {
                rolled_forward = reports
                    .iter()
                    .filter(|report| report.completed_install || report.completed_commit)
                    .count() as u64;
            }
            None => busy = true,
        }
        let mut pruned = 0u64;
        if dumped {
            match engine.try_apply_bucket_dump_manifest_prune_with_retention_refs(
                shard_id,
                &options.follower_replay_cursors,
                &options.raft_snapshot_refs,
            ) {
                Some(report) => pruned = report.removed_manifest_ids.len() as u64,
                None => busy = true,
            }
        }
        let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
        stats.storage_manager_wal_stage_manifests_pruned =
            stats.storage_manager_wal_stage_manifests_pruned.saturating_add(pruned);
        stats.storage_manager_wal_stage_installs_rolled_forward =
            stats.storage_manager_wal_stage_installs_rolled_forward.saturating_add(rolled_forward);
        if busy {
            stats.storage_manager_wal_stage_manifest_work_skipped_busy += 1;
        }
        pruned > 0
    }
}
