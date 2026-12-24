// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Index/manifest persistence + load/flush helper methods for TemporalEngine, split from engine.rs.
use super::*;
use crate::index_log::{CatalogIndexGc, CatalogPrefixStep, IndexPrefixCut, PreparedCatalogPrefix};

/// PROCESS-WIDE, as the drain plant is: an install may run on a thread other than the test's.
#[cfg(test)]
static INSTALL_KEEPS_SENDER_LOG_IDS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
static INSTALL_STAMPS_FRONTIER_ABOVE_ANCHOR: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// TEST ONLY: the install leaves the sender's log ids in the placements instead of rewriting them.
#[cfg(test)]
pub(crate) fn install_keeps_sender_log_ids_for_test(keep: bool) {
    INSTALL_KEEPS_SENDER_LOG_IDS.store(keep, std::sync::atomic::Ordering::SeqCst);
}

/// TEST ONLY: the install stamps the applied frontier one above the last record shipped.
#[cfg(test)]
pub(crate) fn install_stamps_frontier_above_anchor_for_test(above: bool) {
    INSTALL_STAMPS_FRONTIER_ABOVE_ANCHOR.store(above, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(all(test, unix))]
#[path = "active_index_validation_tests.rs"]
mod active_validation_controls;

/// Zero changes from the conditional fold is cleanup proof only when every
/// input has a known replay domain and the captured physical source is absent.
/// Unknown models, unhydrated owners and malformed element names stay pinned.
fn snapshot_relocation_inputs_are_known(shard: &ShardState, record: &crate::index_log::IndexDeltaRecord) -> bool {
    use crate::index_log::IndexItemKind;
    if record.relocated_from.len() != record.items.len()
        || record.relocated_from.len() != record.relocated_elements.len() { return false; }
    record.relocated_from.iter().zip(&record.items).zip(&record.relocated_elements).all(|((old, new), element)| {
        if old.kind != IndexItemKind::Block || new.kind != IndexItemKind::Block
            || old.deleted || new.deleted || old.entry.is_none() || new.entry.is_none()
            || old.model_id != new.model_id || old.object_key != new.object_key
            || old.object_id != new.object_id || old.routing_bucket != new.routing_bucket
            || shard.bucket_index.released_buckets.contains(&old.routing_bucket)
            || relocation_source_is_current(&shard.bucket_index, old) { return false; }
        match old.model_id.as_str() {
            "string" | "hash" | "control_state" | "context_node"
                | "feature" | "context_event" | "context_index" | "context_audit"
                | "context_child" | "context_summary" | "context_compression" => true,
            "set" | "zset" => container_blocks::member_from_element_name(element).is_some(),
            "list" => u64::from_str_radix(element, 16).is_ok(),
            "context_entity" => old.object_key.rsplit_once(':').is_some_and(|(_, entity)|
                entity.parse::<u64>().is_ok_and(|value| value.to_string() == entity)),
            _ => false,
        }
    })
}

// Only an owned durable image, before it is served or its WAL suffix is replayed.
// Locators, deletion authority, generations, model maps and deadlines remain intact.
pub(super) fn clear_durable_image_dirty_flags(shard: &mut ShardState) {
    // Release markers are transient, but ObjectRecord page bits survive encoding.
    // Clear every covered String's retained dirt before a rebuild can restore it.
    for slot in shard.strings_mut().values_mut() {
        let (_, deleted) = slot.record.retained_page_state();
        slot.record.retain_page_state(false, deleted);
    }
    for bucket in shard.bucket_index.bucket_map.values_mut() {
        bucket.set_dirty(false);
        for block in bucket.block_index.blocks_mut_unaccounted() {
            block.set_dirty(false);
        }
    }
}


#[cfg(test)]
#[path = "catalog_checkpoint_retirement_tests.rs"]
mod catalog_checkpoint_retirement_tests;

#[cfg(test)]
thread_local! {
    static CATALOG_PREFIX_BUDGET_FOR_TEST: std::cell::Cell<Option<usize>> = const {
        std::cell::Cell::new(None)
    };
}

#[cfg(test)]
#[path = "ordered_restore_tests.rs"]
mod ordered_restore_tests;

#[cfg(test)]
mod ppm_ratio_tests {
    use super::TemporalEngine;

    #[test]
    fn equal_maximum_counters_report_one_million_ppm() {
        assert_eq!(TemporalEngine::ppm_ratio(u64::MAX, u64::MAX), 1_000_000);
    }

    #[test]
    fn multi_tib_numerators_keep_precision_beyond_u64_multiply_limit() {
        const TIB: u64 = 1_099_511_627_776;
        assert_eq!(u64::MAX / 1_000_000, 18_446_744_073_709);
        assert_eq!(TemporalEngine::ppm_ratio(18_446_744_073_710, 18_446_744_073_710), 1_000_000);
        assert_eq!(TemporalEngine::ppm_ratio(20 * TIB, 16 * TIB), 1_250_000);
        assert_eq!(TemporalEngine::ppm_ratio(32 * TIB, 16 * TIB), 2_000_000);
        assert_eq!(TemporalEngine::ppm_ratio(20 * TIB + 1, 16 * TIB), 1_250_000);
    }

    #[test]
    fn noninteger_ratios_floor_without_floating_point() {
        assert_eq!(TemporalEngine::ppm_ratio(1, 3), 333_333);
        assert_eq!(TemporalEngine::ppm_ratio(7, 6), 1_166_666);
        assert_eq!(TemporalEngine::ppm_ratio(0, 7), 0);
    }

    #[test]
    fn zero_denominator_remains_zero() {
        assert_eq!(TemporalEngine::ppm_ratio(0, 0), 0);
        assert_eq!(TemporalEngine::ppm_ratio(1, 0), 0);
        assert_eq!(TemporalEngine::ppm_ratio(u64::MAX, 0), 0);
    }

    #[test]
    fn only_final_ppm_result_clips_to_u64_maximum() {
        assert_eq!(TemporalEngine::ppm_ratio(18_446_744_073_709, 1), 18_446_744_073_709_000_000);
        assert_eq!(TemporalEngine::ppm_ratio(18_446_744_073_710, 1), u64::MAX);
        assert_eq!(TemporalEngine::ppm_ratio(u64::MAX, 1_000_000), u64::MAX);
        assert_eq!(TemporalEngine::ppm_ratio(u64::MAX, 999_999), u64::MAX);
        assert_eq!(TemporalEngine::ppm_ratio(u64::MAX, 1), u64::MAX);
    }
}

/// WHICH WAY A LOAD OF THE PERSISTED INDEX WENT.
///
/// # WHY THIS IS NOT TEST SCAFFOLDING
///
/// A reload that silently rebuilds from the WAL and one that read the index correctly END IN THE SAME
/// STATE: both leave `index_format_version` at the current constant, both serve the right answers, and
/// nothing afterwards distinguishes them. So "the reload worked" has never been a statement about
/// which code ran, and a change that moves the index's MEANING cannot otherwise say whether the path
/// it cares about was exercised at all.
///
/// A stamp bump makes EVERY EXISTING STORE'S INDEX UNREADABLE ON ITS FIRST LOAD: the container header
/// names another struct version, `decode_index_bytes` refuses it, and the shard rebuilds from the
/// log. That is correct -- it is the whole purpose of the stamp -- and it is the largest operational
/// consequence of a bump, costing whatever a full replay costs on a large store. The refusal is a
/// `return Ok(None)` that the caller cannot tell from an absent index, so it is COUNTED, as
/// `Undecodable`, and `a_reload_after_the_stamp_bump_replays_rather_than_reading_the_index` turns
/// that counter into a proof and asserts the membership is right on BOTH paths -- a counter saying
/// "replayed" beside a wrong answer would be worse than no counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexLoadPath {
    /// The file was there, decoded, and its stamp was current. The index was USED.
    Accepted,
    /// There is no index file. A crash before the first compaction looks like this.
    Absent,
    /// The file was there and was refused: it could not be decoded at all, or it carries another
    /// struct version. The caller replays.
    Undecodable,
}

static INDEX_LOADS_ACCEPTED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static INDEX_LOADS_ABSENT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static INDEX_LOADS_UNDECODABLE: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Count one load of the persisted index, by the way it went.
///
/// Counted so a refusal is distinguishable from an absence: the doors that read an index answer
/// their caller with the same "no usable index" they would give for a missing file, so without the
/// counter nothing downstream can tell "refused" from "there was nothing there".
pub(super) fn note_index_load(path: IndexLoadPath) {
    let counter = match path {
        IndexLoadPath::Accepted => &INDEX_LOADS_ACCEPTED,
        IndexLoadPath::Absent => &INDEX_LOADS_ABSENT,
        IndexLoadPath::Undecodable => &INDEX_LOADS_UNDECODABLE,
    };
    counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// (accepted, absent, undecodable) since the last reset.
///
/// A TUPLE AND NOT A SUM. A guard that only had the total could not tell a store that read its index
/// from one that replayed, which is the entire distinction this exists to draw.
pub fn index_load_path_counts() -> (u64, u64, u64) {
    (
        INDEX_LOADS_ACCEPTED.load(std::sync::atomic::Ordering::Relaxed),
        INDEX_LOADS_ABSENT.load(std::sync::atomic::Ordering::Relaxed),
        INDEX_LOADS_UNDECODABLE.load(std::sync::atomic::Ordering::Relaxed),
    )
}

/// Forget the counts, so a test measures its own loads rather than the suite before it.
pub fn reset_index_load_path_counts() {
    INDEX_LOADS_ACCEPTED.store(0, std::sync::atomic::Ordering::Relaxed);
    INDEX_LOADS_ABSENT.store(0, std::sync::atomic::Ordering::Relaxed);
    INDEX_LOADS_UNDECODABLE.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// The counters above are process-global, so a test that resets and reads them shares its
/// window with every other thread in the suite that loads an index at the same moment --
/// three tests were found asserting a denominator of one and getting two, failing only in a
/// full suite run (issue #2062). Take this for the whole reset-to-read window rather than
/// serializing on the counters themselves, which would still let a sibling's load land
/// between this lock's release and the assertion.
#[cfg(test)]
pub(crate) fn index_load_path_counts_test_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
thread_local! {
    // Report an ambiguous error after the real durable writer has already published.
    static FAIL_CLOSED_INSTALL_AFTER_RENAME: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(super) fn fail_closed_install_after_rename_for_test() {
    FAIL_CLOSED_INSTALL_AFTER_RENAME.with(|fail| fail.set(true));
}

impl TemporalEngine {
    /// Admit a Raft image transfer before it can change any physical slabs.
    /// Hold the target's lifecycle reservation through the Index installation;
    /// the subsequent shard load takes that reservation again.
    pub(crate) fn with_pristine_snapshot_destination(
        &self,
        shard_id: ShardId,
        install: impl FnOnce() -> Result<(), std::io::Error>,
    ) -> Result<(), std::io::Error> {
        let slot = self.pass_slot(shard_id);
        let _lifecycle = slot.lock().expect("compaction pass lock poisoned");
        if self.shards.handle(shard_id).is_some()
            || self.wal_store.stats_without_rescan(shard_id).last_sequence != 0
        {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput,
                "a snapshot requires an unloaded shard and an empty local WAL"));
        }
        self.refuse_an_install_over_an_index_log(shard_id)?;
        // Physical proofs and the original empty-Index check still run during install.
        self.block_store.defer_snapshot_slab_catalog(shard_id);
        install()?;
        self.block_store.publish_snapshot_slab_catalog(shard_id).map_err(std::io::Error::other)
    }

    /// Raft state images move materialized state into a fresh engine-WAL namespace.
    /// The source engine's sequence does not identify any record in that new log.
    pub(crate) fn install_index_bytes_in_empty_wal(
        &self,
        shard_id: ShardId,
        bytes: &[u8],
        routing_range: crate::engine::routing_range_stamp::RoutingRangeStamp,
    ) -> Result<(), std::io::Error> {
        if self.shards.handle(shard_id).is_some()
            || self.wal_store.stats_without_rescan(shard_id).last_sequence != 0
        {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput,
                "a rebased index requires an unloaded shard and an empty local WAL"));
        }
        self.refuse_an_install_over_an_index_log(shard_id)?;
        let mut snapshot = decode_index_bytes(bytes)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        if snapshot.bucket_index.bucket_map.values().any(|bucket| {
            bucket.block_index.values().any(|block| crate::wal_record::is_wal_resident(block.address.block_slab_id()))
        }) {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData,
                "an imported physical image cannot depend on source WAL frames"));
        }
        snapshot.applied_wal_sequence = Some(0);
        snapshot.wal_resident_blocks.clear();
        self.install_index_bytes(shard_id, &serialize_index(&snapshot), routing_range)
    }

    /// Install an index that may name log-resident values, together with the log records those values
    /// live in. With no records this is [`Self::install_index_bytes_in_empty_wal`], which refuses an
    /// index that depends on log frames.
    ///
    /// With records: each is appended to this (empty) log at the sequence the sender gave it, the log
    /// is made durable, and the index is installed with
    ///   * its placements REWRITTEN to this log: a placement is a log id and a sequence, and the log id
    ///     is a position in the sender's log, which this log does not share (it starts at the first
    ///     record shipped). The sequence is shared, so each placement takes the log id this log gave
    ///     the record at its sequence. A placement for a sequence the tail does not hold is refused.
    ///   * its applied frontier set to the last record shipped, which the sender guarantees is its
    ///     anchor: records after it are replayed on load, and this log numbers its next write after it.
    pub(crate) fn install_index_bytes_with_log_tail(
        &self,
        shard_id: ShardId,
        bytes: &[u8],
        routing_range: crate::engine::routing_range_stamp::RoutingRangeStamp,
        log_tail: &[Vec<u8>],
    ) -> Result<(), std::io::Error> {
        if log_tail.is_empty() {
            return self.install_index_bytes_in_empty_wal(shard_id, bytes, routing_range);
        }
        let invalid = |message: String| std::io::Error::new(std::io::ErrorKind::InvalidData, message);
        if self.shards.handle(shard_id).is_some()
            || self.wal_store.stats_without_rescan(shard_id).last_sequence != 0
        {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput,
                "an index with a log tail requires an unloaded shard and an empty local WAL"));
        }
        // Before the tail is appended: a refusal after the append would leave the records behind.
        self.refuse_an_install_over_an_index_log(shard_id)?;
        let mut snapshot = decode_index_bytes(bytes).map_err(|err| invalid(err.to_string()))?;
        let mut log_id_of_sequence = std::collections::BTreeMap::<u64, u64>::new();
        let mut last_sequence = 0u64;
        for line in log_tail {
            let record = crate::wal::decode_wal_line(line).map_err(|err| invalid(err.to_string()))?;
            if record.shard_id != shard_id {
                return Err(invalid(format!(
                    "a log tail record belongs to shard {}, not shard {shard_id}", record.shard_id
                )));
            }
            if record.sequence <= last_sequence {
                return Err(invalid(format!(
                    "the log tail is not in increasing sequence order: {} after {last_sequence}", record.sequence
                )));
            }
            let sequence = record.sequence;
            let report = self.wal_store.append_replayed_record(record).map_err(std::io::Error::other)?;
            if !report.appended {
                return Err(invalid(format!("the log tail record at sequence {sequence} was not appended")));
            }
            last_sequence = sequence;
        }
        // The tail is the only copy of the log-resident values on this node: durable before it serves.
        self.wal_store.flush(shard_id).map_err(std::io::Error::other)?;
        // WHERE EACH RECORD LANDED, READ BACK FROM THIS LOG. The append report's offset is a position in
        // the active FILE (header included), not a log id, and the log id of a record is what a
        // placement names; asking the log itself for its (log id, record) pairs is the one way the
        // placements are built from the same numbers a load will use.
        let (landed, truncated) = self.wal_store
            .scan_decoded(shard_id, 0, u64::MAX, u64::MAX)
            .map_err(std::io::Error::other)?;
        if truncated || landed.len() != log_tail.len() {
            return Err(invalid(format!(
                "the log tail was appended as {} records and read back as {}", log_tail.len(), landed.len()
            )));
        }
        for (log_id, record) in &landed {
            log_id_of_sequence.insert(record.sequence, *log_id);
        }
        #[cfg(test)]
        let keep_sender_log_ids = INSTALL_KEEPS_SENDER_LOG_IDS.load(std::sync::atomic::Ordering::SeqCst);
        #[cfg(not(test))]
        let keep_sender_log_ids = false;
        for placement in snapshot.wal_resident_blocks.values_mut() {
            if keep_sender_log_ids {
                continue;
            }
            let Some(log_id) = log_id_of_sequence.get(&placement.sequence) else {
                return Err(invalid(format!(
                    "the index places a block at sequence {}, which the log tail does not hold", placement.sequence
                )));
            };
            placement.log_id = *log_id;
        }
        #[cfg(test)]
        let last_sequence = if INSTALL_STAMPS_FRONTIER_ABOVE_ANCHOR.load(std::sync::atomic::Ordering::SeqCst) {
            last_sequence + 1
        } else {
            last_sequence
        };
        snapshot.applied_wal_sequence = Some(last_sequence);
        // The check was made before the tail was appended; asking again would find the tail.
        self.write_installed_index_bytes(shard_id, &serialize_index(&snapshot), routing_range)
    }

    // The image and watermark share one guarded view. Encode the owned snapshot only
    // after releasing the guard, so serialization and sync do not block serving reads.
    pub(super) fn capture_shard_checkpoint(
        &self,
        shard_id: ShardId,
    ) -> Option<(ShardState, checkpoint_publication::CheckpointPublication)> {
        self.capture_shard_checkpoint_with(shard_id, ShardState::capture_for_checkpoint, false)
            .map(|(snapshot, publication, _)| (snapshot, publication))
    }

    pub(super) fn capture_bucket_dump_checkpoint(
        &self,
        shard_id: ShardId,
    ) -> Option<(ShardState, checkpoint_publication::CheckpointPublication)> {
        self.capture_shard_checkpoint_with(shard_id, ShardState::capture_for_bucket_dump_checkpoint, false)
            .map(|(snapshot, publication, _)| (snapshot, publication))
    }

    pub(super) fn capture_bucket_dump_checkpoint_with_wal_growth(
        &self,
        shard_id: ShardId,
    ) -> Option<(ShardState, checkpoint_publication::CheckpointPublication, Option<crate::wal::WalDumpFence>)> {
        self.capture_shard_checkpoint_with(shard_id, ShardState::capture_for_bucket_dump_checkpoint, true)
    }

    pub(super) fn capture_bucket_dump_checkpoint_for_owner_with_wal_growth(
        &self,
        owner: &shard_guard::ShardHandle,
    ) -> Option<(ShardState, checkpoint_publication::CheckpointPublication, Option<crate::wal::WalDumpFence>)> {
        self.capture_shard_checkpoint_from_owner(owner, ShardState::capture_for_bucket_dump_checkpoint, true)
    }

    fn capture_shard_checkpoint_with(
        &self,
        shard_id: ShardId,
        copy: fn(&ShardState) -> state::checkpoint_capture::ShardCheckpointCapture,
        capture_growth: bool,
    ) -> Option<(ShardState, checkpoint_publication::CheckpointPublication, Option<crate::wal::WalDumpFence>)> {
        let owner = self.shards.handle(shard_id)?;
        self.capture_shard_checkpoint_from_owner(&owner, copy, capture_growth)
    }

    fn capture_shard_checkpoint_from_owner(
        &self,
        owner: &shard_guard::ShardHandle,
        copy: fn(&ShardState) -> state::checkpoint_capture::ShardCheckpointCapture,
        capture_growth: bool,
    ) -> Option<(ShardState, checkpoint_publication::CheckpointPublication, Option<crate::wal::WalDumpFence>)> {
        let shard_id = owner.shard_id();
        let (captured, anchor, publication, growth) = self.shards.with_handle_state(owner, |shard| {
            let shard = shard?;
            let anchor = shard.checkpoint_wal_sequence()?;
            let publication = self.checkpoint_publications.capture(shard_id);
            let growth = capture_growth.then(|| self.wal_store.capture_dump_fence(shard_id, anchor)).flatten();
            Some((copy(shard), anchor, publication, growth))
        })?;
        let mut snapshot = captured.finish();
        snapshot.applied_wal_sequence = Some(anchor);
        // Release markers are memory-only. Persist complete block indexes in the owned
        // image without undoing eviction in the live shard or holding its read guard.
        storage_bucket_internals::restore_released_buckets_in_checkpoint(&mut snapshot, shard_id);
        Some((snapshot, publication, growth))
    }

    pub(super) fn index_path(&self, shard_id: ShardId) -> PathBuf {
        routing_range_stamp::base_checkpoint_path(&self.index_dir, shard_id)
    }

    /// Bytes of base index a dump of this shard would have to write, as the last completed dump
    /// left it on disk.
    ///
    /// A `stat`, not a serialize. The cadence is asked on every background round -- the embedded
    /// proxy's reclaim thread asks it once a second -- and what it needs is a SCALE, not a current
    /// answer. The file lags the live index by exactly the accrual the cadence is about to weigh,
    /// which is the quantity being bounded, and a shard that has never dumped has no file and
    /// reports 0, which leaves the configured floor deciding on its own.
    pub(super) fn base_index_bytes_on_disk(&self, shard_id: ShardId) -> u64 {
        crate::served_storage::metadata(self.index_path(shard_id))
            .map(|meta| meta.len())
            .unwrap_or(0)
    }

    /// The accrual this shard's next threshold dump must have to show for itself.
    ///
    /// The ONE place a production cadence check gets its threshold, which is what makes
    /// `every_production_dump_cadence_check_reads_the_store_for_its_threshold` able to say so by
    /// reading this file: every production caller passes this, and the deployment's configured
    /// value is read here and nowhere else.
    pub(super) fn index_dump_threshold_bytes(&self, shard_id: ShardId) -> u64 {
        // The configured value is a FLOOR. Raise it so a dump does not write more than
        // INDEX_DUMP_BASE_FRACTION_DIVISOR bytes of base index per byte of index log it frees.
        crate::index_log::effective_index_dump_threshold_bytes(
            crate::storage_config::index_dump_wal_gap_bytes(),
            self.base_index_bytes_on_disk(shard_id),
            crate::index_log::INDEX_DUMP_BASE_FRACTION_DIVISOR,
        )
    }

    /// The single funnel through which every consumer reads the COMPLETE served index for
    /// a shard. It always returns a full, current `serialize_index`-shaped byte image of
    /// the `ShardState`, so callers never see a partial or stale index.
    ///
    /// - Shard loaded, not bulk: serialize the LIVE in-memory shard. This is the
    ///   authoritative current state and is what makes deferring the per-write base rewrite
    ///   safe -- readers reconstruct from memory rather than from the on-disk base.
    /// - Otherwise: read the on-disk base `shard-{id}.index.json`. This is the correct source
    ///   in bulk mode, where the base is deliberately frozen at the last flush anchor while
    ///   the WAL tail races ahead (serving the live tail would over-advance the manifest
    ///   replay watermark), and for a shard not currently loaded.
    pub(super) fn load_served_index_bytes(
        &self,
        shard_id: ShardId,
    ) -> Result<Vec<u8>, std::io::Error> {
        if !bulk_ingest_mode() {
            // Encode resident indexes under the owner read lock. A released image
            // needs reconstruction, which can run on an owned copy after unlocking.
            enum ServedIndex {
                Bytes(Vec<u8>),
                Released(state::checkpoint_capture::ShardCheckpointCapture),
            }
            let served = self.shards.with_state(shard_id, |shard| {
                let Some(shard) = shard else { return Ok(None); };
                if shard.checkpoint_wal_sequence().is_none() {
                    return Err(std::io::Error::new(std::io::ErrorKind::InvalidData,
                        "checkpoint state has an unapplied WAL prefix"));
                }
                let image = if shard.bucket_index.released_buckets.is_empty() {
                    ServedIndex::Bytes(serialize_index(shard))
                } else {
                    ServedIndex::Released(shard.capture_for_checkpoint())
                };
                Ok(Some(image))
            })?;
            match served {
                Some(ServedIndex::Bytes(bytes)) => return Ok(bytes),
                Some(ServedIndex::Released(captured)) => {
                    let mut snapshot = captured.finish();
                    storage_bucket_internals::restore_released_buckets_in_checkpoint(
                        &mut snapshot, shard_id,
                    );
                    return Ok(serialize_index(&snapshot));
                }
                None => {}
            }
        }
        crate::served_storage::read(self.index_path(shard_id))
    }

    pub(super) fn persist_bucket_dump_manifest(
        &self,
        manifest: &BucketDumpManifest,
    ) -> Result<(), std::io::Error> {
        self.persist_bucket_dump_manifest_metadata(manifest, false).map(|_| ())
    }

    pub(super) fn persist_bucket_dump_manifest_metadata(
        &self,
        manifest: &BucketDumpManifest,
        capture_metadata: bool,
    ) -> Result<Option<fs::Metadata>, std::io::Error> {
        self.block_store.check_standalone_export_mutation()?;
        let path =
            bucket_dump_manifest_path(&self.index_dir, manifest.shard_id, &manifest.manifest_id);
        // A bare protobuf body. This document carries one summary per bucket -- thousands of
        // them -- and the whole-shard index image, and it is machine-read on load and on install
        // preflight (`decode_bucket_dump_manifest`).
        let bytes = encode_bucket_dump_manifest(manifest);
        note_manifest_file_write(bytes.len());
        // The manifest is the durable reclaim watermark (wal_sequence) + recovery
        // index; WAL reclaim durably truncates the WAL based on it. It MUST be written
        // durably and atomically -- a bare fs::write left it in the page cache, so a
        // crash after the (durable) WAL reclaim but before the manifest reached disk
        // lost the records in between (the dumped index must be committed before
        // advancing the dumped-log id; both are waited on together). Atomic temp+rename
        // also prevents a torn manifest from hiding the whole listing on load.
        let capture_local_identity = capture_metadata && !crate::served_storage::is_served(&path);
        atomic_write_bytes_synced_metadata(&path, &bytes, true, capture_local_identity)
    }

    pub(super) fn persist_bucket_dump_install_marker(
        &self,
        manifest: &BucketDumpManifest,
        phase: &str,
    ) -> Result<(), std::io::Error> {
        self.persist_bucket_dump_install_marker_by_fields(
            manifest.shard_id,
            &manifest.manifest_id,
            phase,
            manifest.wal_sequence,
            manifest.index_log_sequence,
        )
    }

    pub(super) fn persist_bucket_dump_install_marker_by_fields(
        &self,
        shard_id: ShardId,
        manifest_id: &str,
        phase: &str,
        wal_sequence: u64,
        index_log_sequence: u64,
    ) -> Result<(), std::io::Error> {
        self.block_store.check_standalone_export_mutation()?;
        write_bucket_dump_install_marker(
            &self.index_dir,
            &BucketDumpInstallMarker {
                shard_id,
                manifest_id: manifest_id.to_string(),
                phase: phase.to_string(),
                wal_sequence,
                index_log_sequence,
                created_unix_ms: now_ms(),
            },
        )
    }

    pub(super) fn validate_bucket_dump_generation_for_install(
        &self,
        manifest: &BucketDumpManifest,
    ) -> Result<(), Status> {
        if manifest.dump_generation_id.is_empty() {
            return Ok(());
        }
        let requested_buckets = manifest.bucket_ids.iter().copied().collect::<BTreeSet<_>>();
        let source_manifest_ids = manifest
            .source_manifest_ids
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>();
        for existing in self.list_bucket_dump_manifests(manifest.shard_id) {
            if existing.manifest_id == manifest.manifest_id
                || source_manifest_ids.contains(&existing.manifest_id)
                || existing.dump_generation_id.is_empty()
                || existing.dump_generation_id == manifest.dump_generation_id
            {
                continue;
            }
            let existing_buckets = existing.bucket_ids.iter().copied().collect::<BTreeSet<_>>();
            let overlaps = requested_buckets.is_empty()
                || existing_buckets.is_empty()
                || !requested_buckets.is_disjoint(&existing_buckets);
            if overlaps
                && existing.index_log_sequence >= manifest.index_log_sequence
                && existing.wal_sequence >= manifest.wal_sequence
            {
                return Err(Status::error(
                    "slot_dump_generation_conflict",
                    format!(
                        "manifest generation {} conflicts with installed generation {} for overlapping slots",
                        manifest.dump_generation_id, existing.dump_generation_id
                    ),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn load_index(&self, shard_id: ShardId, warm_cache: bool) -> Option<ShardState> {
        // Tolerant wrapper for probe/report callers (manifest-anchor probe, recovery reports):
        // a corrupt index-log delta yields None here. The authoritative load path
        // (`load_shard_with`) calls `load_index_checked` instead so it can REFUSE the load on
        // corruption rather than silently serving a base-only prefix.
        self.load_index_inner(shard_id, warm_cache, true)
            .ok()
            .flatten()
    }

    /// Fold-aware load that surfaces a corrupt served-index delta as `Err` so the caller can
    /// refuse the load. Used by the authoritative recovery path.
    pub(super) fn load_index_checked(
        &self,
        shard_id: ShardId,
        warm_cache: bool,
    ) -> Result<Option<ShardState>, Status> {
        self.load_index_inner(shard_id, warm_cache, true)
    }

    /// Load ONLY the durable base snapshot (materialized at the last dump/unload), WITHOUT
    /// folding the served-index delta. Used by single-barrier recovery: the delta-log fdatasync
    /// is deferred, so the delta tail (and the anchor it advances) may reference blocks that were
    /// never fsync'd -- trusting it could skip WAL replay and leave dangling references. The base
    /// is a durable checkpoint at its own watermark (flush_shard_index fsyncs every block before
    /// advancing that watermark); the WAL tail beyond it is re-derived by replaying each record
    /// exactly once (no delta fold means no double-apply of non-idempotent commands).
    pub(super) fn load_index_base_only(
        &self,
        shard_id: ShardId,
        warm_cache: bool,
    ) -> Option<ShardState> {
        // base_only never folds the delta log, so this never fails on delta corruption.
        self.load_index_inner(shard_id, warm_cache, false)
            .ok()
            .flatten()
    }

    fn load_index_inner(
        &self,
        shard_id: ShardId,
        warm_cache: bool,
        fold_deltas: bool,
    ) -> Result<Option<ShardState>, Status> {
        let Some((mut shard, base_present)) = self.read_index_base(shard_id)? else {
            return Ok(None);
        };
        if base_present {
            qualified_empty_owners::reconcile_covered_image(&mut shard);
        }
        if fold_deltas {
            self.fold_index_log_deltas(shard_id, &mut shard, false)?;
        } else {
            self.fold_relocation_records(shard_id, &mut shard, true);
        }
        Ok(self.finish_index_load(shard_id, shard, base_present, warm_cache))
    }

    fn read_index_base(&self, shard_id: ShardId) -> Result<Option<(ShardState, bool)>, Status> {
        self.read_index_base_with(shard_id, crate::engine::decode_index_bytes)
    }

    fn read_index_base_with(
        &self,
        shard_id: ShardId,
        decode: fn(&[u8]) -> Result<ShardState, String>,
    ) -> Result<Option<(ShardState, bool)>, Status> {
        let path = self.index_path(shard_id);
        let shared = crate::served_storage::is_served(&path);
        let read = crate::served_storage::read(&path);
        let base_present = read.is_ok();
        // The base snapshot is materialized only at compaction/unload, so a crash before the
        // first compaction leaves no base -- start empty and rebuild from the index-log
        // deltas below.
        let shard = match read {
            Ok(bytes) => match decode(&bytes) {
                Ok(mut shard) => {
                    clear_durable_image_dirty_flags(&mut shard);
                    note_index_load(IndexLoadPath::Accepted);
                    shard
                }
                // AN INDEX WRITTEN IN AN OLDER ON-DISK SHAPE IS HERE TOO. A stale index decodes
                // CLEANLY -- the types are unchanged -- while a field's meaning has moved under
                // it, so trusting it serves wrong data with no error anywhere. The concrete case:
                // before version 2, context_events was keyed by timeline_key; it is keyed by
                // event_id_hash now, so a v1 index yields timeline keys in the event-id slot and
                // every time-windowed read silently returns nothing. The container header names the
                // struct version and `decode_index_bytes` refuses any that is not this binary's
                // before it reads the payload, so a stale image never decodes at all.
                //
                // Refusing is treated exactly like a corrupt or absent index: the caller falls
                // back to WAL replay, which rebuilds the maps correctly. Slower, and correct. It
                // is COUNTED, because all three outcomes return the same `Ok(None)`-or-default and
                // a caller cannot tell a refusal from an absence. See `index_load_path_counts`.
                Err(error) => {
                    note_index_load(IndexLoadPath::Undecodable);
                    if shared {
                        return Err(Status::error("shared_checkpoint_unreadable", error));
                    }
                    return Ok(None);
                }
            },
            Err(error) if shared && error.kind() != std::io::ErrorKind::NotFound => {
                return Err(Status::error("shared_checkpoint_unreadable", error.to_string()));
            }
            Err(_) => {
                note_index_load(IndexLoadPath::Absent);
                ShardState::default()
            }
        };
        Ok(Some((shard, base_present)))
    }

    fn finish_index_load(
        &self,
        shard_id: ShardId,
        mut shard: ShardState,
        base_present: bool,
        warm_cache: bool,
    ) -> Option<ShardState> {
        // object_*_lookup is a derived serving accelerator and is no longer persisted -- and it
        // is MAINTAINED now rather than rebuilt here. The decoder files each block as it decodes,
        // and the delta fold above files what it places and un-files what it drops, so by this
        // line the lookup already describes the index and the whole-shard rebuild that stood here
        // had nothing left to discover.
        //
        // THE DEBUG CROSS-CHECK THAT STOOD HERE IS SPENT WITH ITS SCAFFOLD. It compared the
        // object lookup against the blocks' OWN copies of the identity, and the blocks have none;
        // `engine_storage_state.rs` carries why a version of it over one source would compare that source with
        // itself. What licensed removing the whole-shard rebuild from this path is that every
        // producer files as it places and un-files as it drops, and that obligation sits at the
        // producers rather than in a pass after them.
        // No base and nothing to fold -> genuinely nothing persisted yet.
        if !base_present
            && shard.bucket_index.bucket_map.is_empty()
            && shard.applied_wal_sequence.is_none()
        {
            return None;
        }
        // A LOAD FILLS NO CACHE: the blocks the views are rebuilt from are read and dropped. A
        // restart's load (warm_cache) names the shard it serves, which the reconcile resolves its
        // layout against; a probe that only needs the index leaves the state's own.
        if warm_cache && shard.shard_id().is_none() {
            shard.set_shard_id(shard_id);
        }
        if shard.wal_resident_blocks.is_empty() {
            reconcile_secondary_views_from_bucket_index(&self.block_store, &mut shard);
        } else {
            storage_bucket_internals::reconcile_secondary_views(
                &self.block_store, &mut shard, Some((&self.wal_store, shard_id)),
            );
        }
        // Reloaded data is durable, hence clean: clear the transient per-block/bucket
        // dirty flags that were persisted before unload (the durable dirty_generation
        // identity is preserved). refresh_bucket_runtime_flags below then recomputes
        // dirty purely from the live (empty on load) dirty_objects set. This follows
        // the clear-dirty-on-load contract and keeps `bucket.dirty |= ...` from
        // resurrecting a stale persisted dirty flag.
        clear_durable_image_dirty_flags(&mut shard);
        refresh_bucket_runtime_flags(&mut shard);
        Some(shard)
    }

    pub(super) fn load_durable_index_with_catalog(
        &self,
        shard_id: ShardId,
        warm_cache: bool,
    ) -> Result<(Option<ShardState>, u64, Option<crate::index_log::MetaItem>,
                 Option<super::dump_wal_dependencies::VerifiedDumpWal>), Status> {
        self.load_durable_index_with_prepared_catalog(shard_id, warm_cache, |_| Ok(()))
    }

    pub(super) fn load_durable_index_with_prepared_catalog(
        &self,
        shard_id: ShardId,
        warm_cache: bool,
        prepare_catalog: impl FnOnce(Option<&crate::index_log::MetaItem>) -> Result<(), Status>,
    ) -> Result<(Option<ShardState>, u64, Option<crate::index_log::MetaItem>,
                 Option<super::dump_wal_dependencies::VerifiedDumpWal>), Status> {
        let base = self.read_index_base_with(shard_id, crate::engine::decode_index_bytes_inner)?;
        // THE BASE IMAGE IS WHERE A LOAD STARTS, and its anchor is where the log replay starts. A dump
        // makes this image durable and records a frontier no higher than its anchor, and the log is
        // never truncated past that frontier, so whichever version of this file survives a crash
        // finds every record it needs. Dump manifests are not installed.
        let watermark = base.as_ref().and_then(|(state, _)| state.applied_wal_sequence).unwrap_or(0);
        let selected = base.map(|(state, present)| (state, present, false));
        let wal_proof = None;
        let Some((mut state, present, from_manifest)) = selected else {
            let catalog = self.index_log_store.recover_delta_records(shard_id, |_| {}).ok().flatten();
            prepare_catalog(catalog.as_ref())?;
            return Ok((None, watermark, catalog, None));
        };
        if present {
            crate::engine::state::repack_decoded_btrees(&mut state);
            qualified_empty_owners::reconcile_covered_image(&mut state);
        }
        // THE BUCKET DUMP RECORDS ABOVE THE BASE, in log order, before the relocations: each one is
        // the keyed snapshot of the keys one dump captured dirty in one bucket, so they apply
        // cumulatively. A relocation applies only where the old address is still current, so it is
        // safe after them. What each bucket was folded through is kept for the replay, which passes
        // over a record those keys already reflect.
        let bucket_dumped = self.fold_bucket_dump_records(shard_id, &mut state)?;
        // Replay starts at the recorded dumped WAL sequence when it is above the base: every write
        // at or below it is in the base or in a bucket record folded above.
        let recorded = self
            .index_log_store
            .dumped_wal_sequence(shard_id)
            .ok()
            .flatten()
            .map_or(0, |(wal_sequence, _)| wal_sequence);
        let watermark = watermark.max(recorded);
        stash_bucket_dumped_at_load(shard_id, bucket_dumped);
        let catalog = self.fold_relocations_and_catalog(shard_id, &mut state);
        prepare_catalog(catalog.as_ref())?;
        let mut loaded = if from_manifest {
            clear_durable_image_dirty_flags(&mut state);
            rebuild_unserialized_model_maps_from_bucket_index(&mut state);
            rebuild_bucket_block_ownership(shard_id, &mut state, 0, u32::MAX);
            if state.source_owner_range != Some((0, u32::MAX)) {
                state.source_owner_range = None;
            }
            Some(state)
        } else {
            self.finish_index_load(shard_id, state, present, warm_cache)
        };
        if let Some(state) = loaded.as_mut() {
            // The folded durable prefix is also the starting application anchor.
            // With no replay suffix, no replay callback advances it for the next write.
            if watermark > state.applied_wal_sequence.unwrap_or(0) {
                state.applied_wal_sequence = Some(watermark);
            }
        }
        Ok((loaded, watermark, catalog, wal_proof))
    }

    pub(super) fn load_index_checked_with_catalog(
        &self,
        shard_id: ShardId,
        warm_cache: bool,
    ) -> Result<(Option<ShardState>, Option<crate::index_log::MetaItem>), Status> {
        self.load_index_with_prepared_catalog(shard_id, warm_cache, |_| Ok(()))
    }

    pub(super) fn load_index_with_prepared_catalog(
        &self,
        shard_id: ShardId,
        warm_cache: bool,
        prepare_catalog: impl FnOnce(Option<&crate::index_log::MetaItem>) -> Result<(), Status>,
    ) -> Result<(Option<ShardState>, Option<crate::index_log::MetaItem>), Status> {
        let Some((mut state, present)) = self.read_index_base(shard_id)? else {
            let catalog = self.index_log_store.recover_delta_records(shard_id, |_| {}).ok().flatten();
            prepare_catalog(catalog.as_ref())?;
            return Ok((None, catalog));
        };
        if present {
            qualified_empty_owners::reconcile_covered_image(&mut state);
        }
        let catalog = self.fold_index_log_deltas(shard_id, &mut state, true)?;
        prepare_catalog(catalog.as_ref())?;
        Ok((self.finish_index_load(shard_id, state, present, warm_cache), catalog))
    }

    /// Fold every bucket dump record whose dumped WAL sequence is above the base's anchor, oldest
    /// first, and return, per KEY a record names, the highest dumped WAL sequence folded for it.
    ///
    /// A record reflects only the keys it names: a bucket stamped dumped through a sequence says
    /// nothing about a key in it that was clean when the dump ran, such as a string still held in
    /// the log. The replay therefore passes over a log record only for a key a folded record
    /// named, never for a whole bucket.
    ///
    /// Each record is an authoritative replace of the keys it names: their blocks and per-key
    /// state as the dump captured them, a key with no blocks left being removed. A record at or
    /// below the base's anchor is already in the base and is passed over. A corrupt log refuses
    /// the load, as the delta fold does: a record skipped here would be recovered from nothing.
    fn fold_bucket_dump_records(
        &self,
        shard_id: ShardId,
        shard: &mut ShardState,
    ) -> Result<FoldedBucketDumps, Status> {
        let base_anchor = shard.applied_wal_sequence.unwrap_or(0);
        let mut dumped = FoldedBucketDumps::default();
        let mut carried_container_elements: Vec<serde_json::Value> = Vec::new();
        let mut above_base: Vec<(u32, u64, u64)> = Vec::new();
        #[cfg(test)]
        let ignore = IGNORE_BUCKET_RECORDS_AT_LOAD.with(std::cell::Cell::get);
        #[cfg(not(test))]
        let ignore = false;
        // The supersede below (a record's element rows replace an older record's) is right only
        // oldest first, which is the order the log hands them over in.
        let mut last_sequence: Option<u64> = None;
        let read = self.index_log_store.for_each_bucket_dump_record(shard_id, |record| {
            debug_assert!(
                last_sequence.map_or(true, |last| record.sequence > last),
                "bucket dump records must fold oldest first: {} after {:?}",
                record.sequence,
                last_sequence,
            );
            last_sequence = Some(record.sequence);
            if ignore || record.dumped_wal_sequence <= base_anchor {
                return;
            }
            above_base.push((record.routing_bucket, record.sequence, record.dumped_wal_sequence));
            let mut covered: std::collections::BTreeSet<String> = record
                .key_states
                .iter()
                .filter_map(|blob| blob.get("key").and_then(|value| value.as_str()))
                .map(str::to_string)
                .collect();
            for item in &record.items {
                covered.insert(item.object_key.to_string());
            }
            let Some(mode) =
                crate::index_log::IndexDeltaApplyMode::keyed_snapshots(covered.iter().cloned().collect())
            else {
                return;
            };
            fold_planned_index_delta(&mut shard.bucket_index, &covered, &record.items, &mode);
            apply_key_states(shard, &record.key_states);
            // A RECORD'S ELEMENT ROWS REPLACE AN OLDER RECORD'S FOR THE SAME KEY. They are the key's
            // whole element set at that dump, so a row an older record carried for a key this one
            // names is an element removed in between: kept, it would come back on load whenever its
            // block is still live for the elements that stayed.
            #[cfg(test)]
            let keep_superseded = KEEP_SUPERSEDED_ELEMENT_ROWS.with(std::cell::Cell::get);
            #[cfg(not(test))]
            let keep_superseded = false;
            if !keep_superseded {
                carried_container_elements.retain(|blob| {
                    blob.get("key").and_then(|value| value.as_str()).map_or(true, |key| !covered.contains(key))
                });
            }
            let mut carried_keys = std::collections::BTreeSet::new();
            for blob in &record.key_states {
                if let Some(key) = blob.get("key").and_then(|value| value.as_str()) {
                    carried_keys.insert(key.to_string());
                    carried_container_elements.push(blob.clone());
                }
            }
            // An item-only or blockless key still replaces any base container membership.
            for key in covered.difference(&carried_keys) {
                carried_container_elements.push(serde_json::json!({"key": key}));
            }
            dumped.note(&covered, record.routing_bucket, record.dumped_wal_sequence);
        });
        if let Err(err) = read {
            return Err(Status::error(
                "index_log_bucket_dump_corruption",
                format!("bucket dump records for shard {shard_id} are unreadable; refusing load: {err}"),
            ));
        }
        // What the collector must keep from here: every record this fold needed.
        self.index_log_store.note_bucket_dumps_above_base(shard_id, above_base);
        if dumped.by_key.is_empty() {
            return Ok(dumped);
        }
        // The same finish the delta fold runs, once over the whole fold: the carried elements
        // against the settled block index, the row refs adopted then pruned, the layouts redrawn.
        // The old-row plant must also bypass the completing-key replacement boundary;
        // retaining obsolete input alone is now caught by that independent boundary.
        #[cfg(test)]
        let fold_carried_container_elements_with_mode =
            |state: &mut ShardState, rows: &[serde_json::Value], replace: bool| {
                crate::engine::fold_carried_container_elements_with_mode(
                    state,
                    rows,
                    replace && !KEEP_SUPERSEDED_ELEMENT_ROWS.with(std::cell::Cell::get),
                );
            };
        fold_carried_container_elements_with_mode(shard, &carried_container_elements, true);
        let _ = crate::engine::recorded_map::adopt_every_lookup_ref_into_its_row(shard);
        let _ = crate::engine::recorded_map::prune_row_refs_to_the_blocks_the_index_holds(shard);
        let index = &mut shard.bucket_index;
        let keys = crate::engine::state::BlockKeysByPosition::from_homes(
            &index.objects, &index.object_block_lookup,
            &index.hashes, &index.sets, &index.zsets, &index.lists,
        );
        for bucket in index.bucket_map.values_mut() {
            update_bucket_layout(shard_id, bucket, &keys);
        }
        Ok(dumped)
    }

    fn fold_relocations_and_catalog(
        &self,
        shard_id: ShardId,
        shard: &mut ShardState,
    ) -> Option<crate::index_log::MetaItem> {
        let base_anchor = shard.applied_wal_sequence.unwrap_or(0);
        let mut applied = 0;
        let result = self.index_log_store.recover_delta_records(shard_id, |record| {
            if !record.relocated_from.is_empty()
                && !crate::index_log::delta_record_is_reflected_by(record, base_anchor)
            {
                applied += fold_relocation_record(shard, &record.relocated_from,
                    &record.items, &record.relocated_elements, true);
            }
        });
        if applied > 0 {
            self.refresh_relocated_layouts(shard_id, shard);
        }
        // A valid base remains usable after a failed optional relocation scan. Never install
        // a catalog recovered from only a prefix of a corrupt stream.
        result.ok().flatten()
    }

    /// Apply the durable relocation records above the base to a state loaded from the base image
    /// alone. See `IndexDeltaRecord::relocated_from` and `fold_relocation_record`.
    ///
    /// NEVER FAILS THE LOAD. A relocation only repoints a block the base already names, so skipping
    /// one (a corrupt or holed log, a record that does not pair its items) leaves the base's own
    /// address, which is where the block was when the base was cut and stays readable while the old
    /// slab is pinned. Refusing the load instead would throw away a good base over a log it does not
    /// need.
    pub(super) fn fold_relocation_records(
        &self,
        shard_id: ShardId,
        shard: &mut ShardState,
        repoint_blocks: bool,
    ) {
        let base_anchor = shard.applied_wal_sequence.unwrap_or(0);
        let mut applied = 0usize;
        let _ = self
            .index_log_store
            .for_each_delta_record_above_anchor(shard_id, 0, base_anchor, |record| {
                if record.relocated_from.is_empty() {
                    return;
                }
                applied += fold_relocation_record(
                    shard,
                    &record.relocated_from,
                    &record.items,
                    &record.relocated_elements,
                    repoint_blocks,
                );
            });
        if applied == 0 {
            return;
        }
        self.refresh_relocated_layouts(shard_id, shard);
    }

    fn refresh_relocated_layouts(&self, shard_id: ShardId, shard: &mut ShardState) {
        let index = &mut shard.bucket_index;
        let keys = crate::engine::state::BlockKeysByPosition::from_homes(
            &index.objects,
            &index.object_block_lookup,
            &index.hashes,
            &index.sets,
            &index.zsets,
            &index.lists,
        );
        for bucket in index.bucket_map.values_mut() {
            update_bucket_layout(shard_id, bucket, &keys);
        }
    }

    /// Fold the append-only index-log deltas onto a (possibly empty) base `ShardState`,
    /// reconstructing the served index for the delta path. Only deltas with a WAL anchor
    /// beyond the base snapshot's own anchor are applied -- deltas already captured by the
    /// base are skipped (their blocks may have been relocated/reclaimed by the compaction
    /// that produced the base). Each delta's block items are re-attached at their ORIGINAL
    /// addresses (authoritative replace per covered key) and its per-key non-block state is
    /// applied, then the reconstructed anchor advances so WAL replay re-executes only the
    /// uncaptured (e.g. async) tail rather than relocating the blocks the deltas already pin.
    fn fold_index_log_deltas(
        &self,
        shard_id: ShardId,
        shard: &mut ShardState,
        recover_catalog: bool,
    ) -> Result<Option<crate::index_log::MetaItem>, Status> {
        // Propagate a corrupt/holed delta stream instead of silently folding a prefix. A
        // silently-skipped delta advances the reconstructed anchor past a removal/eviction that
        // lives ONLY in the delta (not the WAL), so it is recovered from neither source -- a
        // silent loss / dangling ref. The caller (load_shard_with) refuses the load on Err.
        let base_anchor = shard.applied_wal_sequence.unwrap_or(0);
        let mut max_anchor = base_anchor;
        let mut applied = false;
        // Every carried container-element blob this fold meets, applied once at the end. Only the
        // blobs that carry one are kept, so a fold of records that predate the carry holds nothing.
        let mut carried_container_elements: Vec<serde_json::Value> = Vec::new();
        // STREAM the records rather than collecting them.
        //
        // `read_delta_records` decodes the whole log into a vector and hands it over. This caller
        // folds each record into `shard` and drops it, so that vector was the ENTIRE DECODED LOG
        // held live for the length of the fold -- which is larger than the file, because a
        // decoded record carries its items as owned values. `for_each_delta_record` was written
        // for this caller and its own note says the folding caller is the load path; it simply
        // was never wired to it. Measured over 10,000 one-item records, the collecting shape
        // leaves the whole log outstanding and the streaming shape leaves one record; see
        // `index_log_scale::what_the_two_fold_shapes_hold_at_two_corpus_sizes`.
        //
        // Nothing else moves. The walk, the decode, the per-record integrity check and the
        // sequence-continuity refusal are the same code either way -- `read_delta_records` is
        // that same walk with a vector on top -- so a corrupt or holed stream is still refused
        // here, below, exactly as it was.
        //
        // The old `records.is_empty()` early return is gone rather than translated: with no
        // record the closure never runs, `applied` stays false, and the block below is skipped.
        //
        // ONE DIFFERENCE IS REAL AND IS WHY THIS IS SAFE HERE RATHER THAN IN GENERAL. Collecting
        // first meant a corrupt stream was refused before a single record had been folded;
        // streaming folds records into `shard` as it goes and can be refused part-way through, so
        // `shard` may be half-folded when the error is returned. It never escapes: `shard` is a
        // local of `load_shard_with`, the `?` at that call site returns before it is published,
        // and the load then falls back to replay exactly as a refusal always did. A caller that
        // folded into something it did not own would not have this property.
        let mut fold_record = |record: &crate::index_log::IndexDeltaRecord| {
                // A present base already reflects everything at/below its anchor; fold only
                // the suffix. An absent base (anchor 0) folds the whole log. This read
                // `applied_wal_sequence.unwrap_or(0) <= base_anchor` inline, which made a
                // MISSING anchor into anchor 0 -- at or below every anchor -- and skipped every
                // anchor-less record. That is the reading #1832 took out of the post-dump record
                // walk and #1842 out of the piece name, surviving at the third site: #1842 holds
                // a piece of anchor-less deltas OPEN so this fold can see them, and this fold
                // then dropped them. `delta_record_is_reflected_by` is the predicate all three
                // now ask, so they cannot disagree about a record again.
                if crate::index_log::delta_record_is_reflected_by(&record, base_anchor) {
                    return;
                }
                // A RELOCATION RECORD IS NOT AN UPSERT OF ITS ITEMS. Folded as one it would file the new
                // block beside the old (the upsert supersedes the block at the NEW address, which does
                // not exist yet), so it goes through the conditional relocation fold, in log order
                // with the ordinary records around it.
                if !record.relocated_from.is_empty() {
                    if fold_relocation_record(
                        shard,
                        &record.relocated_from,
                        &record.items,
                        &record.relocated_elements,
                        true,
                    ) > 0
                    {
                        applied = true;
                    }
                    return;
                }
                let covered = delta_record_covered_keys(&record);
                fold_planned_index_delta(
                    &mut shard.bucket_index,
                    &covered,
                    &record.items,
                    &record.upsert,
                );
                // An upsert can append feature points without a full key-state snapshot.
                // Recover those points before applying this record's explicit drops and edits.
                if record.upsert.legacy_upsert() != Some(false) {
                    for item in &record.items {
                        if item.kind != crate::index_log::IndexItemKind::Block
                            || item.deleted
                            || item.model_id != "feature"
                        {
                            continue;
                        }
                        if let Some(address) = &item.entry {
                            storage_bucket_internals::insert_timestamped_secondary_view(
                                &self.block_store,
                                None,
                                shard.features_mut(),
                                item.object_key.to_string(),
                                address.clone(),
                                None,
                            );
                        }
                    }
                }
                apply_key_states(shard, &record.key_states);
                // The carried container elements are COLLECTED here and applied once the fold has
                // finished, not folded in as they arrive. A fold replays a suffix of the log, so one
                // fold can both add an element and take its block away again; applying per record
                // would leave the element in the durable map, and `fill_absent_elements` would then
                // serve it after it was deleted. `fold_carried_container_elements` states the whole
                // argument, including why matching the record's tombstones does not substitute.
                for blob in &record.key_states {
                    if CARRIED_CONTAINER_FIELDS
                        .iter()
                        .any(|field| blob.get(field).is_some())
                    {
                        carried_container_elements.push(blob.clone());
                    }
                }
                // A MISSING anchor takes no part in this max, and must not be given one. The
                // reconstructed anchor is where WAL replay starts ABOVE, so a record that says
                // nothing about the WAL must not move it -- in either direction. (`unwrap_or(0)`
                // happened to be harmless here; `unwrap_or(u64::MAX)`, the shape #1842 chose for
                // a piece NAME, would suppress replay of the entire tail.)
                if let Some(anchor) = record.applied_wal_sequence {
                    max_anchor = max_anchor.max(anchor);
                }
                #[cfg(test)]
                crate::index_log::probe::note_fold_applied(shard_id, record.sequence);
                applied = true;
            };
        let read = if recover_catalog {
            self.index_log_store.recover_delta_records(shard_id, &mut fold_record)
        } else {
            self.index_log_store.for_each_delta_record_above_anchor(shard_id, 0, base_anchor,
                |record| fold_record(&record)).map(|_| None)
        };
        drop(fold_record);
        let catalog = match read {
            Ok(catalog) => catalog,
            Err(err) => {
                return Err(Status::error(
                    "index_log_delta_corruption",
                    format!(
                        "served-index delta log for shard {shard_id} is corrupt; refusing load: {err}"
                    ),
                ));
            }
        };
        if applied {
            // THE LOOKUP IS REBUILT BEFORE THE LAYOUT PASS NOW, NOT AFTER IT.
            //
            // The pass below derives each bucket's live object set from the identity held beside
            // its blocks, and the lookup IS that identity -- so it has to describe the index AS
            // FOLDED. It does: the fold files what it places and un-files what it drops, in that
            // order, so there is no window between the fold and this pass in which a position
            // names a block that has gone or a block has no position. A whole-shard rebuild stood
            // here to close that window and is no longer closing anything.
            //
            // AND THE DEBUG CROSS-CHECK IS SPENT TOO, for the reason `engine_storage_state.rs` records: it read
            // the blocks' own copies of the identity, which are gone.
            // THE INVERSION IS HOISTED, AND THE TWO BORROWS ARE SPLIT BY NAMING THE FIELDS. The derive
            // reads the object lookup while this loop holds the bucket map mutably, and both are fields of
            // one index -- so the split has to be written where the places are named, rather than inside a
            // method that would borrow the whole index. Built ONCE above a whole-shard pass, which is the
            // order that pass already pays; built per bucket it would be that order per bucket.
            // AFTER the block index has settled, because this asks of every carried element whether
            // the fold left a block at its address -- a question only the finished index can answer.
            fold_carried_container_elements(shard, &carried_container_elements);
            // THE ROW HOME, WHICH THE FOLD ITSELF COULD NOT REACH.
            //
            // `fold_delta_block_items` un-files refs through `CoreIndex` alone, and the carried
            // container elements just applied may have CREATED rows for objects whose refs the
            // fold filed into the lookup. A `RecordedMap` is a sibling of `bucket_index`, so
            // neither step can touch a row.
            //
            // ONE SWEEP AFTER THE WHOLE FOLD, NOT ONE PER RECORD. A fold replays a suffix of the
            // log, so only the final state is meaningful -- the same argument
            // `fold_carried_container_elements` makes for collecting blobs and applying them once
            // -- and a per-record sweep would cost O(rows) per record.
            //
            // Adopt before prune, which is the order the index's own install uses: the prune is
            // the step that knows which blocks survived.
            let _ = crate::engine::recorded_map::adopt_every_lookup_ref_into_its_row(shard);
            let _ = crate::engine::recorded_map::prune_row_refs_to_the_blocks_the_index_holds(shard);
            let index = &mut shard.bucket_index;
            let keys = crate::engine::state::BlockKeysByPosition::from_homes(
                &index.objects, &index.object_block_lookup,
                &index.hashes, &index.sets, &index.zsets, &index.lists,
            );
            for bucket in index.bucket_map.values_mut() {
                update_bucket_layout(shard_id, bucket, &keys);
            }
            shard.applied_wal_sequence = Some(max_anchor);
        }
        Ok(catalog)
    }

    /// Persist the in-memory shard index to disk once (used by bulk backfill
    /// after driving many extract_context calls under MATRIXARK_BULK_INGEST=1,
    /// which skips per-record persistence). Also refreshes the index-log tail.
    pub fn flush_shard_index(&self, shard_id: ShardId) {
        let index_cut = self.index_log_store.cached_catalog_gc_capture_sequence(shard_id);
        // Read OUTSIDE the shards write lock. `shard_routing_range` takes `infos.read()`, copies
        // the two numbers out and drops the guard before it returns, so no path ever HOLDS one of
        // these locks while acquiring the other.
        let (start_routing_bucket, end_routing_bucket) = self.shard_routing_range(shard_id);
        let Some(owner) = self.shards.handle(shard_id) else { return; };
        let Some((captured, previous_anchor, anchor, publication)) =
            self.shards.with_handle_state_mut(&owner, |shard| {
            // Reconstruct everything the per-command bulk path deferred: promote
            // model-map blocks into bucket_index, rebuild the secondary views, refresh
            // runtime flags, then clone for encoding outside the write lock.
            match shard {
                Some(shard) => {
                    let applied_anchor = shard.checkpoint_wal_sequence()?;
                    if promote_model_maps_to_bucket_index_authority(
                        shard_id,
                        shard,
                        start_routing_bucket,
                        end_routing_bucket,
                    ) {
                        reconcile_secondary_views_from_bucket_index(&self.block_store, shard);
                    }
                    rebuild_bucket_first_index(
                        shard_id,
                        shard,
                        start_routing_bucket,
                        end_routing_bucket,
                    );
                    refresh_bucket_runtime_flags(shard);
                    // Anchor the flushed index to the WAL sequence it reflects so a
                    // later load replays only records written after this flush. A
                    // local-context backfill can run beside live hook/proxy writers;
                    // in that mode the batch process may not have applied records
                    // written by the live process, so it pins the anchor to the WAL
                    // sequence observed before the batch began and lets restart
                    // replay the interleaved tail.
                    let default_anchor = applied_anchor;
                    let anchor = std::env::var("MATRIXARK_BULK_INGEST_REPLAY_FROM_SEQUENCE")
                        .ok()
                        .and_then(|value| value.trim().parse::<u64>().ok())
                        .map(|start_sequence| {
                            let expected_tail =
                                std::env::var("MATRIXARK_BULK_INGEST_EXPECTED_WAL_COMMANDS")
                                    .ok()
                                    .and_then(|value| value.trim().parse::<u64>().ok())
                                    .and_then(|written| start_sequence.checked_add(written));
                            if expected_tail == Some(default_anchor) {
                                default_anchor
                            } else {
                                start_sequence.min(default_anchor)
                            }
                        })
                        .unwrap_or(default_anchor);
                    let publication = self.checkpoint_publications.capture(shard_id);
                    Some((shard.capture_for_checkpoint(), shard.applied_wal_sequence, anchor, publication))
                }
                None => None,
            }
        }) else { return; };
        let mut snapshot = captured.finish();
        snapshot.applied_wal_sequence = Some(anchor);
        // Full-base coverage must include released physical indexes just as the
        // ordinary checkpoint producer does. Rehydrate only the owned capture.
        storage_bucket_internals::restore_released_buckets_in_checkpoint(&mut snapshot, shard_id);
        let mut relocated = 0;
        let mut placements_qualified = true;
        let Ok(relocations) = self.index_log_store.capture_checkpoint_relocations(shard_id, anchor, |record| {
            placements_qualified &= snapshot_relocation_inputs_are_known(&snapshot, &record);
            relocated += fold_relocation_record(&mut snapshot, &record.relocated_from, &record.items,
                &record.relocated_elements, true);
        }) else { return; };
        let relocations = Arc::new(relocations);
        if relocated > 0 { self.refresh_relocated_layouts(shard_id, &mut snapshot); }
        snapshot.captured_relocation_sequence = relocations.through_sequence();
        let index_bytes = serialize_index(&snapshot);
        drop(snapshot);
        // The barrier must cover the captured image, not an earlier state. Keep the live
        // anchor unchanged until publication succeeds, and never overwrite a newer writer's.
        // The log barrier covers what the image holds -- every record applied when it was
        // captured -- and no more: records after that are replayed from the log, and syncing the
        // whole tail under the group-commit lock stalled every writer on the shard.
        let image_covers = previous_anchor.unwrap_or(0).max(anchor);
        if self.block_store.sync_durable().is_err()
            || self.wal_store.commit_barrier(shard_id, image_covers).is_err()
        {
            return;
        }
        // Write the served shard index directly, bypassing the bulk-mode gate.
        let published = self.checkpoint_publications.publish_with_catalog_prefix(&publication, || {
            fs::create_dir_all(&self.index_dir)?;
            atomic_write_bytes(&self.index_path(shard_id), &index_bytes)?;
            let prefix = index_cut.and_then(|cut| crate::index_log::CatalogIndexGc::published_base(
                &self.index_log_store, shard_id, self.index_path(shard_id), anchor, cut,
            )).map(|prefix| if relocated == 0 && placements_qualified {
                prefix.with_consumed_relocations(Arc::clone(&relocations))
            } else { prefix });
            Ok(((), prefix))
        });
        if !matches!(published, Ok(Some(()))) {
            return;
        }
        self.shards.with_handle_state_mut(&owner, |shard| {
            if let Some(shard) = shard {
                if shard.applied_wal_sequence == previous_anchor {
                    shard.applied_wal_sequence = Some(anchor);
                }
            }
        });
    }

    /// MANIFEST-CONFORMANCE FOLD threshold check: dump the index catalog when the undumped index-log
    /// gap has crossed `index_dump_wal_gap_bytes` (the index-meta dump gap
    /// cadence) AND `index_dump_min_interval_ms` has passed since this shard last dumped.
    /// Returns whether a dump fired.
    ///
    /// This caller has no cadence of its own -- it checks on every background round it runs --
    /// so without the interval, a burst that keeps crossing the gap gets a whole-index
    /// serialize every time it does.
    pub fn maybe_dump_index_catalog(&self, shard_id: ShardId) -> bool {
        let gap = self.index_dump_threshold_bytes(shard_id);
        let undumped = self.index_log_store.undumped_len_since_dump(shard_id);
        if !crate::index_log::should_dump_index_catalog_now(
            undumped,
            gap,
            self.index_log_store.ms_since_catalog_dump(shard_id),
            crate::storage_config::index_dump_min_interval_ms(),
        ) {
            return false;
        }
        self.dump_index_catalog(shard_id)
    }

    /// Test-only variant of `maybe_dump_index_catalog` taking an explicit gap, so a test can drive
    /// both the below-threshold (no dump) and above-threshold (dump) branches deterministically
    /// without mutating the process-wide gap env mid-test.
    #[cfg(test)]
    pub fn maybe_dump_index_catalog_with_gap_for_test(
        &self,
        shard_id: ShardId,
        gap_bytes: u64,
        min_interval_ms: u64,
    ) -> bool {
        let undumped = self.index_log_store.undumped_len_since_dump(shard_id);
        if !crate::index_log::should_dump_index_catalog_now(
            undumped,
            gap_bytes,
            self.index_log_store.ms_since_catalog_dump(shard_id),
            min_interval_ms,
        ) {
            return false;
        }
        self.dump_index_catalog(shard_id)
    }

    /// MANIFEST-CONFORMANCE FOLD dump: materialize the durable base index, fold the slab catalog
    /// into an index-log anchor (the durable slab catalog, conformance), and
    /// advance the dumped watermark -- the batched, threshold-driven replacement for the per-write
    /// slab-manifest persist. No-op with the gate off. Ordering is single-barrier safe: blocks +
    /// WAL are fsynced, then the base index is written durably, then the folded anchor is fsync'd,
    /// and only THEN is the dumped watermark advanced. A crash at any earlier point leaves the
    /// watermark unadvanced, so the next cycle re-dumps rather than trusting a partial dump -- the
    /// catalog is never lost, only (harmlessly) re-materialized. Returns whether a dump completed.
    pub fn dump_index_catalog(&self, shard_id: ShardId) -> bool {
        self.dump_index_catalog_anchored(shard_id).is_some()
    }

    /// [`dump_index_catalog`] returning the dump's coordinates on success: the WAL anchor the
    /// durable base index reflects, and the index-log sequence its folded catalog anchor landed
    /// at. Post-dump log reclaim needs both: everything the base reflects (WAL records at or
    /// below the anchor, index-log records whose own anchor is at or below it) is redundant,
    /// while the folded anchor record itself must survive.
    pub(super) fn dump_index_catalog_anchored(&self, shard_id: ShardId) -> Option<(u64, u64)> {
        self.dump_index_catalog_with_relocations(shard_id, false)
            .map(|(anchor, meta_sequence, _, _, _)| (anchor, meta_sequence))
    }

    fn dump_index_catalog_with_relocations(
        &self,
        shard_id: ShardId,
        prepare_bounded_gc: bool,
    ) -> Option<(
        u64, u64, Arc<crate::index_log::CapturedRelocations>,
        checkpoint_publication::CheckpointPublication, Option<CatalogIndexGc>,
    )> {
        // A dump for a shard this engine does not serve is a no-op; check BEFORE the durability
        // barrier so a background caller polling an unloaded shard does not pay (or issue) an
        // fsync for nothing.
        if self.shards.handle(shard_id).is_none() {
            return None;
        }
        // Sample Index before the image capture. A detached update can append at
        // the same WAL anchor after capture, so the later relocation scan cannot
        // define the ordinary delta cutoff.
        let image_cut = self.index_log_store.cached_catalog_gc_capture_sequence(shard_id);
        let reclaim_cut = prepare_bounded_gc.then_some(image_cut).flatten();
        // Capture an immutable image and its anchor before syncing their backing storage.
        // Writers during the barrier belong to the next checkpoint, not to this image.
        let (mut snapshot, publication) = self.capture_shard_checkpoint(shard_id)?;
        let anchor = snapshot.applied_wal_sequence.unwrap_or(0);
        let mut relocated = 0;
        let mut placements_qualified = true;
        let relocations = self.index_log_store.capture_checkpoint_relocations(
            shard_id,
            anchor,
            |record| {
                placements_qualified &= snapshot_relocation_inputs_are_known(&snapshot, &record);
                relocated += fold_relocation_record(
                    &mut snapshot,
                    &record.relocated_from,
                    &record.items,
                    &record.relocated_elements,
                    true,
                );
            },
        ).ok()?;
        let relocations = Arc::new(relocations);
        if relocated > 0 {
            self.refresh_relocated_layouts(shard_id, &mut snapshot);
        }
        snapshot.captured_relocation_sequence = relocations.through_sequence();
        // Folding can change the owned image without changing the served state. Such a capture
        // is not proof that the served state stopped using its registrations.
        let retirements = if relocated == 0
            && block_in_wal::has_registrations(&self.block_store, shard_id)
        {
            let mut retained_objects = std::collections::HashSet::new();
            let mut described_wal_blocks = 0;
            visit_live_block_entries(&snapshot, |entry| {
                if crate::wal_record::is_wal_resident(entry.address.block_slab_id()) {
                    retained_objects.insert(expected_live_block_object_id(shard_id, &entry));
                    if !snapshot.bucket_index.released_buckets.contains(&entry.filed_routing_bucket) {
                        described_wal_blocks += 1;
                    }
                }
            });
            self.prepare_checkpoint_wal_retirements(
                shard_id, &mut snapshot, retained_objects, described_wal_blocks,
            )
        } else {
            Vec::new()
        };
        let index_bytes = serialize_index(&snapshot);
        drop(snapshot);
        // The log barrier covers the image's anchor, not the tail: see `flush_shard_index`.
        self.wal_store.request_commit_barrier(shard_id, anchor);
        let pages = self.block_store.sync_durable();
        let wal = self.wal_store.commit_barrier(shard_id, anchor);
        if pages.is_err() || wal.is_err() {
            return None;
        }
        // 3. Fold the slab catalog into a MetaItem anchor and append it durably to the
        //    index-log. This is this design's "dump the slab catalog into the index log" step:
        //    after it, the slab catalog is recoverable from the durable log, so the per-write
        //    slab-manifest file stops being the source of truth.
        let (meta_sequence, catalog_gc) = self.checkpoint_publications.publish_with_catalog_prefix(&publication, || {
            fs::create_dir_all(&self.index_dir)?;
            atomic_write_bytes(&self.index_path(shard_id), &index_bytes)?;
            let slabs = self.block_store.shard_meta_slab_catalog(shard_id, anchor);
            let meta = crate::index_log::MetaItem {
                version: 1,
                start_wal_sequence: anchor,
                timestamp_ms: now_ms(),
                slab_version: anchor,
                slabs,
                dumped_wal_sequence: 0,
                dumped_index_sequence: 0,
            };
            let result = if let Some(cut) = reclaim_cut {
                self.index_log_store.append_catalog_for_gc(
                    shard_id, meta, cut.min(relocations.through_sequence()),
                )
            } else {
                self.index_log_store.append_delta(
                    shard_id, Vec::new(), Vec::new(), Some(anchor), Some(meta), false, true,
                ).map(|sequence| (sequence, None))
            }.map_err(|err| std::io::Error::new(std::io::ErrorKind::Other, err.to_string()))?;
            self.index_log_store.mark_catalog_dumped(shard_id);
            let prefix = image_cut.and_then(|cut| CatalogIndexGc::published_base(
                &self.index_log_store, shard_id, self.index_path(shard_id), anchor, cut,
            )).map(|prefix| if relocated == 0 && placements_qualified {
                prefix.with_consumed_relocations(Arc::clone(&relocations))
            } else { prefix });
            Ok((result, prefix))
        }).ok()??;
        self.finish_checkpoint_wal_retirements(shard_id, &publication, anchor, retirements);
        Some((anchor, meta_sequence, relocations, publication, catalog_gc))
    }

    /// Embedded-path log maintenance: when the undumped index-log gap has crossed
    /// `index_dump_wal_gap_bytes`, dump the catalog and then RECLAIM what the dump made
    /// redundant. This is what keeps an engine with no background storage-manager cycle (the
    /// gateway proxy embeds the engine directly; only the server/data-node run cycles) from
    /// growing its WAL and index-log without bound: the dump durably captures everything at or
    /// below its anchor, so the logs below it can go. No-op (returning `None`) with the fold
    /// gate off, below the threshold, or when the dump could not complete.
    pub fn maybe_dump_and_reclaim_index_logs(
        &self,
        shard_id: ShardId,
    ) -> Option<super::reports::CatalogDumpReclaimReport> {
        if let Some(pending) = self.checkpoint_publications.current_catalog_prefix(shard_id)
            .filter(|pending| !pending.authority.is_manifest())
        {
            let reclaim = self.run_catalog_prefix_step(shard_id, &pending).ok()?;
            let CatalogPrefixStep::Removed(reclaim) = reclaim else { return None };
            return Some(super::reports::CatalogDumpReclaimReport {
                shard_id,
                wal_anchor: pending.authority.wal_anchor(),
                index_log_records_removed: reclaim.records_removed,
                index_log_bytes_before: reclaim.bytes_before,
                index_log_bytes_after: reclaim.bytes_after,
                index_log_rewrite_skipped: true,
                wal_rewrite_skipped: true,
                wal_retention_floor: self.wal_store.block_retention_floor(shard_id),
                ..Default::default()
            });
        }
        let gap = self.index_dump_threshold_bytes(shard_id);
        let undumped = self.index_log_store.undumped_len_since_dump(shard_id);
        if !crate::index_log::should_dump_index_catalog_now(
            undumped,
            gap,
            self.index_log_store.ms_since_catalog_dump(shard_id),
            crate::storage_config::index_dump_min_interval_ms(),
        ) {
            return None;
        }
        self.dump_and_reclaim_catalog_inner(
            shard_id, crate::storage_config::index_gc_min_reclaimable_bytes(), true,
        )
    }

    fn run_catalog_prefix_step(
        &self,
        shard_id: ShardId,
        pending: &checkpoint_publication::PublishedCatalogPrefix,
    ) -> Result<CatalogPrefixStep, crate::index_log::IndexLogError> {
        let max_entries = super::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND;
        #[cfg(test)]
        let max_entries = CATALOG_PREFIX_BUDGET_FOR_TEST.with(|budget| budget.get()).unwrap_or(max_entries);
        self.run_index_prefix_step(
            shard_id, pending, pending.authority.cut(),
            max_entries,
        )
    }

    fn run_published_catalog_prefix(
        &self,
        shard: ShardId,
        pending: &checkpoint_publication::PublishedCatalogPrefix,
    ) -> (Option<crate::index_log::IndexLogGcReport>, Result<CatalogPrefixStep, crate::index_log::IndexLogError>) {
        let remaining = super::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND;
        #[cfg(test)]
        let remaining = CATALOG_PREFIX_BUDGET_FOR_TEST.with(|budget| budget.get()).unwrap_or(remaining);
        let mut remaining = remaining;
        let mut progress = None::<crate::index_log::IndexLogGcReport>;
        loop {
            let mut frames_read = 0;
            let step = self.run_index_prefix_step_metered(
                shard, pending, pending.authority.cut(), remaining, &mut frames_read,
            );
            let Ok(CatalogPrefixStep::Removed(piece)) = step else {
                return (progress, step);
            };
            if let Some(total) = progress.as_mut() {
                total.records_removed = total.records_removed.saturating_add(piece.records_removed);
                total.bytes_after = piece.bytes_after;
                total.dropped_segments = total.dropped_segments.saturating_add(piece.dropped_segments);
                total.dropped_segment_bytes =
                    total.dropped_segment_bytes.saturating_add(piece.dropped_segment_bytes);
            } else {
                progress = Some(piece);
            }
            // Charge every scanned frame, including non-record frames, across piece boundaries.
            remaining = remaining.saturating_sub(frames_read.max(1));
            if remaining == 0 {
                return (progress, Ok(CatalogPrefixStep::Pending));
            }
        }
    }

    pub(super) fn start_periodic_index_prefix(
        &self,
        plan: &super::reports::StorageWalReclaimPlan,
        max_entries: usize,
    ) -> Result<Option<CatalogPrefixStep>, crate::index_log::IndexLogError> {
        if max_entries == 0 || !plan.safe_to_reclaim {
            return Ok(None);
        }
        let Some(candidate) = self.checkpoint_publications.current_catalog_prefix(plan.shard_id)
            .filter(|candidate| candidate.authority.is_periodic_root()) else {
            return Ok(None);
        };
        let certified = IndexPrefixCut {
            wal_through: plan.durable_bucket_generation_frontier_wal_sequence,
            retain_index_from: plan.durable_bucket_generation_frontier_index_log_sequence.saturating_add(1),
        };
        let Some(pending) = self.checkpoint_publications.admit_periodic_prefix(candidate, certified)
        else { return Ok(Some(CatalogPrefixStep::Stale)) };
        let limit = IndexPrefixCut {
            wal_through: plan.retain_from_wal_sequence.saturating_sub(1),
            retain_index_from: plan.retain_from_index_log_sequence,
        };
        self.run_index_prefix_step(plan.shard_id, &pending, limit, max_entries).map(Some)
    }

    /// Whether a periodic index-prefix cut is published and waiting to be resumed. Reads the
    /// checkpoint publication map; takes no shard guard.
    pub(crate) fn periodic_index_prefix_pending(&self, shard_id: ShardId) -> bool {
        self.checkpoint_publications
            .current_catalog_prefix(shard_id)
            .is_some_and(|pending| pending.periodic_cut.is_some())
    }

    pub(crate) fn index_gc_image_marker(&self, shard: ShardId) -> Option<(u64, u64)> {
        self.checkpoint_publications.current_image_marker(shard)
    }

    pub(crate) fn resume_periodic_index_prefix(
        &self,
        shard_id: ShardId,
        max_entries: usize,
        followers: &[super::reports::BucketDumpFollowerReplayCursor],
        snapshots: &[super::reports::BucketDumpRaftSnapshotRef],
    ) -> Result<Option<CatalogPrefixStep>, crate::index_log::IndexLogError> {
        if max_entries == 0 {
            return Ok(None);
        }
        let Some(pending) = self.checkpoint_publications.current_catalog_prefix(shard_id)
        else { return Ok(None) };
        let Some(mut limit) = pending.periodic_cut else { return Ok(None) };
        for (wal, index) in followers.iter().filter(|item| item.shard_id == shard_id)
            .map(|item| (item.wal_sequence, item.index_log_sequence))
            .chain(snapshots.iter().filter(|item| item.shard_id == shard_id)
                .map(|item| (item.wal_sequence, item.index_log_sequence)))
        {
            limit.wal_through = limit.wal_through.min(wal);
            limit.retain_index_from = limit.retain_index_from.min(index.saturating_add(1));
        }
        self.run_index_prefix_step(shard_id, &pending, limit, max_entries).map(Some)
    }

    fn run_index_prefix_step(
        &self,
        shard_id: ShardId,
        pending: &checkpoint_publication::PublishedCatalogPrefix,
        limit: IndexPrefixCut,
        max_entries: usize,
    ) -> Result<CatalogPrefixStep, crate::index_log::IndexLogError> {
        let mut frames_read = 0;
        self.run_index_prefix_step_metered(shard_id, pending, limit, max_entries, &mut frames_read)
    }

    fn run_index_prefix_step_metered(
        &self,
        shard_id: ShardId,
        pending: &checkpoint_publication::PublishedCatalogPrefix,
        limit: IndexPrefixCut,
        max_entries: usize,
        frames_read: &mut usize,
    ) -> Result<CatalogPrefixStep, crate::index_log::IndexLogError> {
        // Periodic roots need per-record survivor classification, including a
        // partially retained first sealed piece. Do not scan it once in the
        // all-or-nothing prefix walker and again in the survivor continuation.
        if pending.authority.is_periodic_root() {
            return self.run_active_index_step(shard_id, pending, limit, max_entries);
        }
        let prepared = self.index_log_store.prepare_index_prefix_gc(
            &pending.authority, limit, max_entries,
        );
        let round = match prepared {
            Ok(PreparedCatalogPrefix::Scan(round)) => round,
            Ok(PreparedCatalogPrefix::Ineligible) if pending.authority.is_periodic_root() => {
                return self.run_active_index_step(shard_id, pending, limit, max_entries);
            }
            Ok(other) => {
                let step = match other {
                    PreparedCatalogPrefix::Ineligible => CatalogPrefixStep::Ineligible,
                    PreparedCatalogPrefix::Pinned => CatalogPrefixStep::Pinned,
                    PreparedCatalogPrefix::NeedsRelocationProof => CatalogPrefixStep::NeedsRelocationProof,
                    _ => CatalogPrefixStep::Blocked,
                };
                let keep = matches!(&step, CatalogPrefixStep::Pinned);
                return Ok(self.checkpoint_publications.with_catalog_prefix(
                    pending, || (step, keep),
                ).unwrap_or(CatalogPrefixStep::Stale));
            }
            Err(error) => {
                self.checkpoint_publications.with_catalog_prefix(pending, || ((), false));
                return Err(error);
            }
        };
        *frames_read = round.frames_read;
        let slot = self.pass_slot(shard_id);
        // Installation owns the same reservation from prepare through publication.
        let Ok(_install) = slot.try_lock() else { return Ok(CatalogPrefixStep::Pending) };
        let outcome = self.checkpoint_publications.with_catalog_prefix(pending, || {
            let result = if super::bucket_dump_io::interrupted_bucket_dump_installs_at(
                &self.index_dir, shard_id,
            ).is_ok_and(|markers| markers.is_empty()) {
                self.index_log_store.adopt_catalog_prefix_gc(&pending.authority, round)
            } else {
                Ok(CatalogPrefixStep::Stale)
            };
            let keep = matches!(&result,
                Ok(CatalogPrefixStep::Pending | CatalogPrefixStep::Removed(_)));
            (result, keep)
        });
        outcome.unwrap_or(Ok(CatalogPrefixStep::Stale))
    }

    fn run_active_index_step(
        &self, shard_id: ShardId, pending: &checkpoint_publication::PublishedCatalogPrefix,
        limit: IndexPrefixCut, max_entries: usize,
    ) -> Result<CatalogPrefixStep, crate::index_log::IndexLogError> {
        use crate::index_log::{ActiveValidationStep as Step, PreparedActiveValidation as Prepared};
        if max_entries == 0 { return Ok(CatalogPrefixStep::Active(Step::Blocked)); }
        let prepared = self.index_log_store.prepare_active_validation(Arc::clone(&pending.authority), limit)?;
        let mut round = match prepared {
            Prepared::Scan(round) => round,
            Prepared::Step(step) => {
                let keep = matches!(step, Step::Pending { .. } | Step::Busy);
                return Ok(self.checkpoint_publications.with_catalog_prefix(pending,
                    || (CatalogPrefixStep::Active(step), keep)).unwrap_or(CatalogPrefixStep::Stale));
            }
        };
        if let Err(error) = round.scan(max_entries) {
            self.checkpoint_publications.with_catalog_prefix(pending, || ((), false));
            return Err(error);
        }
        if let Err(error) = round.commit_survivors() {
            self.checkpoint_publications.with_catalog_prefix(pending, || ((), false));
            return Err(error);
        }
        let slot = self.pass_slot(shard_id);
        let Ok(install) = slot.try_lock() else {
            // Save validated progress only. No mark may publish without installation ownership.
            let outcome = self.checkpoint_publications.with_catalog_prefix(pending, || {
                let result = self.index_log_store.adopt_active_validation(&mut round, limit, false);
                let keep = matches!(&result, Ok(Step::Pending { .. }));
                (result.map(CatalogPrefixStep::Active), keep)
            }).unwrap_or(Ok(CatalogPrefixStep::Stale));
            drop(round);
            return outcome;
        };
        let outcome = self.checkpoint_publications.with_catalog_prefix(pending, || {
            let result = if super::bucket_dump_io::interrupted_bucket_dump_installs_at(
                &self.index_dir, shard_id,
            ).is_ok_and(|markers| markers.is_empty()) {
                self.index_log_store.adopt_active_validation(&mut round, limit, true)
            } else { Ok(Step::Stale) };
            let keep = matches!(&result, Ok(Step::Pending { .. } | Step::Busy));
            (result.map(CatalogPrefixStep::Active), keep)
        }).unwrap_or(Ok(CatalogPrefixStep::Stale));
        drop(install);
        drop(round);
        outcome
    }

    #[cfg(test)]
    pub(crate) fn publish_active_validation_base_for_test(&self, shard: ShardId) -> Result<(), Status> {
        self.create_bucket_dump_manifest_and_clear(shard, [], true).map(|_| ())
    }

    #[cfg(test)]
    pub(crate) fn start_periodic_index_prefix_for_test(
        &self,
        plan: &super::reports::StorageWalReclaimPlan,
        max_entries: usize,
    ) -> Result<Option<CatalogPrefixStep>, crate::index_log::IndexLogError> {
        self.start_periodic_index_prefix(plan, max_entries)
    }

    #[cfg(test)]
    pub(crate) fn index_survivor_between_for_test(&self, shard: ShardId) -> Option<(u64, usize)> {
        self.checkpoint_publications.current_catalog_prefix(shard)
            .and_then(|pending| pending.authority.survivor_between_pieces_for_test())
    }

    #[cfg(test)]
    pub(crate) fn seed_active_validation_for_test(root: &std::path::Path) -> Self {
        let engine = Self::with_local_dirs(1 << 20, root.join("cache"), root.join("blocks"), root.join("indexes"));
        engine.seed_active_validation_shard_for_test(1);
        engine
    }

    #[cfg(test)]
    pub(crate) fn seed_active_validation_shard_for_test(&self, shard: ShardId) {
        self.load_shard(shard);
        assert!(self.set_config(crate::control::SetConfigRequest {
            shard_id: shard, config: crate::control::Config { version: 2, async_storage: false, ..Default::default() },
        }).ok);
        {
            let _placement = crate::engine::value_once_in_test(false);
            for i in 0..32 {
                let response = self.execute(ExecuteRequest {
                    shard_id: shard, command: Command::StringSet { key: format!("active-{i}"), value: vec![i as u8; 96] },
                });
                assert!(response.status.ok, "{response:?}");
            }
        }
        self.create_bucket_dump_manifest_and_clear(shard, [], true).unwrap();
        assert!(self.checkpoint_publications.current_catalog_prefix(shard).unwrap().authority.is_periodic_root());
    }

    /// Unconditional (past the threshold check) dump + reclaim. See
    /// [`maybe_dump_and_reclaim_index_logs`](Self::maybe_dump_and_reclaim_index_logs).
    pub fn dump_and_reclaim_index_logs(
        &self,
        shard_id: ShardId,
    ) -> Option<super::reports::CatalogDumpReclaimReport> {
        self.dump_and_reclaim_index_logs_with_min_reclaimable(
            shard_id,
            crate::storage_config::index_gc_min_reclaimable_bytes(),
        )
    }

    /// [`dump_and_reclaim_index_logs`](Self::dump_and_reclaim_index_logs) with the index-log
    /// sweep's threshold given rather than read from configuration.
    ///
    /// A threshold that only ever comes from the environment cannot be varied by a test without
    /// writing to the environment of the whole process, which is shared with every other test in
    /// the binary. Passing it makes "this test is not exercising the threshold" something the
    /// test says rather than something it assumes.
    pub(crate) fn dump_and_reclaim_index_logs_with_min_reclaimable(
        &self,
        shard_id: ShardId,
        min_reclaimable_bytes: u64,
    ) -> Option<super::reports::CatalogDumpReclaimReport> {
        self.dump_and_reclaim_catalog_inner(shard_id, min_reclaimable_bytes, false)
    }

    fn dump_and_reclaim_catalog_inner(
        &self,
        shard_id: ShardId,
        min_reclaimable_bytes: u64,
        prepare_bounded_gc: bool,
    ) -> Option<super::reports::CatalogDumpReclaimReport> {
        let (wal_anchor, meta_sequence, relocations, publication, catalog_gc) =
            self.dump_index_catalog_with_relocations(shard_id, prepare_bounded_gc)?;
        let (prefix_progress, bounded) = if let Some(authority) = catalog_gc {
            match self.checkpoint_publications.remember_catalog_prefix(&publication, authority) {
                Some(pending) => {
                    let (progress, step) = self.run_published_catalog_prefix(shard_id, &pending);
                    (progress, Some(step))
                }
                None => (None, Some(Ok(CatalogPrefixStep::Stale))),
            }
        } else {
            (None, None)
        };
        // Only canonical relocations request the captured-piece sweep. A general
        // refusal (including a zero budget or stale origin) must not escalate work.
        let legacy_sweep = matches!(
            &bounded,
            None | Some(Ok(CatalogPrefixStep::NeedsRelocationProof))
        ) || (prefix_progress.is_none() && matches!(&bounded, Some(Ok(CatalogPrefixStep::Ineligible))));
        let index_gc = match bounded {
            Some(Ok(CatalogPrefixStep::Ineligible)) if prefix_progress.is_some() => prefix_progress,
            Some(Ok(CatalogPrefixStep::Removed(report))) => Some(report),
            Some(Ok(CatalogPrefixStep::Pending | CatalogPrefixStep::Stale
                | CatalogPrefixStep::Pinned | CatalogPrefixStep::Blocked)) => {
                prefix_progress.or_else(|| {
                    let bytes = self.index_log_store.log_len_bytes(shard_id);
                    Some(crate::index_log::IndexLogGcReport {
                        shard_id, bytes_before: bytes, bytes_after: bytes, rewrite_skipped: true,
                        ..Default::default()
                    })
                })
            }
            Some(Ok(CatalogPrefixStep::Active(_))) => None,
            Some(Err(_)) => None,
            None | Some(Ok(CatalogPrefixStep::Ineligible | CatalogPrefixStep::NeedsRelocationProof)) => {
                // Keep the existing certificate for relocation and active-piece work.
                self.index_log_store.gc_reflected_after_relocations(
                    shard_id, wal_anchor, meta_sequence, min_reclaimable_bytes, &relocations,
                ).ok().map(|mut report| {
                    if let Some(prefix) = prefix_progress {
                        report.records_removed = report.records_removed.saturating_add(prefix.records_removed);
                        report.dropped_segments = report.dropped_segments.saturating_add(prefix.dropped_segments);
                        report.dropped_segment_bytes =
                            report.dropped_segment_bytes.saturating_add(prefix.dropped_segment_bytes);
                        report.bytes_before = prefix.bytes_before;
                        report.rewrite_skipped &= prefix.rewrite_skipped;
                    }
                    report
                })
            }
        };
        // The sweep rewrote (shrank) the log file; re-mark the dumped watermark so the next
        // threshold measures growth from the POST-reclaim length. Without this the gap signal
        // would read `current - pre_reclaim_length`, saturating to zero until the file regrew
        // past its old size -- silently suspending the cadence right after its first success.
        if legacy_sweep {
            self.index_log_store.mark_catalog_dumped(shard_id);
        }
        // Publishing an index does not relocate WAL-backed values. Keep their locators
        // until materialization or registration retirement makes the records unnecessary.
        // Pin the WAL floor to the lowest sequence a live block-in-WAL registration still
        // depends on: such a record holds the ONLY copy of a block the served index points at
        // (the write was acked off a synthetic address), so truncating it turns an acked write
        // into a MISSING read while the process is still serving.
        //
        // AND THE LOWEST SEQUENCE A PERSISTED IMAGE STILL NAMES. The registrations are the live
        // process's view; a restart loads the served index or a dump manifest, and each can name a
        // placement whose registration has since moved. This used to set the floor from the
        // registrations alone, which also replaced the richer floor the reclaim stage had set, and
        // the truncation below then freed a record a loadable image still needs. An image that
        // cannot be read leaves the log untouched.
        let floor_refreshed = self.refresh_wal_retention_floor(shard_id);
        // WAL prefix below the anchor: the durable base reflects those records, replay-on-load
        // starts above the anchor, and gc itself additionally retains the highest-sequence
        // record (sequence continuity) and everything at or above the floor just set.
        // The dump above wrote the base served index durably and fsynced the folded catalog
        // anchor on top of it, so the durable index reflects everything at or below
        // `wal_anchor`. That completed work IS the proof this reclaim needs.
        let durable_index =
            crate::wal::DurableIndexAnchor::proven_durable_through(shard_id, wal_anchor);
        let wal_gc = if floor_refreshed.is_err() {
            None
        } else {
            self.wal_store
                .gc_before_sequence(shard_id, wal_anchor.saturating_add(1), &durable_index)
                .ok()
        };
        Some(super::reports::CatalogDumpReclaimReport {
            shard_id,
            wal_anchor,
            index_log_records_removed: index_gc
                .as_ref()
                .map(|report| report.records_removed)
                .unwrap_or_default(),
            index_log_bytes_before: index_gc
                .as_ref()
                .map(|report| report.bytes_before)
                .unwrap_or_default(),
            index_log_bytes_after: index_gc
                .as_ref()
                .map(|report| report.bytes_after)
                .unwrap_or_default(),
            index_log_rewrite_skipped: index_gc
                .as_ref()
                .map(|report| report.rewrite_skipped)
                .unwrap_or_default(),
            index_log_sweep_failed: index_gc.is_none(),
            wal_records_removed: wal_gc
                .as_ref()
                .map(|report| report.records_removed)
                .unwrap_or_default(),
            wal_bytes_before: wal_gc
                .as_ref()
                .map(|report| report.bytes_before)
                .unwrap_or_default(),
            wal_bytes_after: wal_gc
                .as_ref()
                .map(|report| report.bytes_after)
                .unwrap_or_default(),
            wal_segments_dropped: wal_gc
                .as_ref()
                .map(|report| report.dropped_segments)
                .unwrap_or_default(),
            wal_segment_bytes_dropped: wal_gc
                .as_ref()
                .map(|report| report.dropped_segment_bytes)
                .unwrap_or_default(),
            wal_bytes_copied: wal_gc
                .as_ref()
                .map(|report| report.bytes_copied)
                .unwrap_or_default(),
            wal_rewrite_skipped: wal_gc
                .as_ref()
                .map(|report| report.skipped_not_worth_rewrite)
                .unwrap_or_default(),
            // The `.ok()` above is kept -- a failed sweep must not fail the dump, which has
            // already completed and is what bounds the index log. What changes is that the
            // failure is now SAID rather than rendered as three zeros indistinguishable from an
            // empty log.
            wal_sweep_failed: wal_gc.is_none(),
            wal_retention_floor: self.wal_store.block_retention_floor(shard_id),
        })
    }

    /// Test-only variant of `maybe_dump_and_reclaim_index_logs` taking an explicit gap, so a
    /// test can drive the below-threshold (no-op) and above-threshold (dump + reclaim) branches
    /// deterministically without mutating the process-wide gap env mid-test.
    ///
    /// The value it takes is used as given, with the relative term disabled -- which is what
    /// "an explicit threshold" has always meant here and what every existing caller relies on. A
    /// test that wants the shipped cadence, floor and relative term together, says so by calling
    /// [`maybe_dump_and_reclaim_with_threshold_and_divisor_for_test`] with a divisor.
    #[cfg(test)]
    pub fn maybe_dump_and_reclaim_with_gap_for_test(
        &self,
        shard_id: ShardId,
        gap_bytes: u64,
        min_interval_ms: u64,
        min_reclaimable_bytes: u64,
    ) -> Option<super::reports::CatalogDumpReclaimReport> {
        self.maybe_dump_and_reclaim_with_threshold_and_divisor_for_test(
            shard_id,
            gap_bytes,
            min_interval_ms,
            min_reclaimable_bytes,
            0,
        )
    }

    /// [`maybe_dump_and_reclaim_with_gap_for_test`] with the relative term's divisor given too,
    /// so ONE test can drive the fixed cadence (divisor 0) and the shipped relative one against
    /// the same fixture and say by its argument which of the two it is measuring.
    #[cfg(test)]
    pub fn maybe_dump_and_reclaim_with_threshold_and_divisor_for_test(
        &self,
        shard_id: ShardId,
        threshold_bytes: u64,
        min_interval_ms: u64,
        min_reclaimable_bytes: u64,
        base_fraction_divisor: u64,
    ) -> Option<super::reports::CatalogDumpReclaimReport> {
        let threshold = crate::index_log::effective_index_dump_threshold_bytes(
            threshold_bytes,
            self.base_index_bytes_on_disk(shard_id),
            base_fraction_divisor,
        );
        let undumped = self.index_log_store.undumped_len_since_dump(shard_id);
        if !crate::index_log::should_dump_index_catalog_now(
            undumped,
            threshold,
            self.index_log_store.ms_since_catalog_dump(shard_id),
            min_interval_ms,
        ) {
            return None;
        }
        self.dump_and_reclaim_index_logs_with_min_reclaimable(shard_id, min_reclaimable_bytes)
    }

    pub(super) fn persist_captured_index_bytes(
        &self,
        shard_id: ShardId,
        bytes: &[u8],
        publication: &checkpoint_publication::CheckpointPublication,
    ) -> Result<bool, std::io::Error> {
        if bulk_ingest_mode() {
            return Ok(false);
        }
        self.checkpoint_publications.publish(publication, || {
            fs::create_dir_all(&self.index_dir)?;
            atomic_write_bytes_synced(&self.index_path(shard_id), bytes, !wal_only_sync())?;
            self.index_log_store.append_index_bytes(shard_id, bytes)
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::Other, err.to_string()))?;
            Ok(())
        }).map(|published| published.is_some())
    }

    pub(super) fn persist_index_bytes(
        &self,
        shard_id: ShardId,
        bytes: &[u8],
    ) -> Result<(), std::io::Error> {
        // Bulk backfill defers the served-index rewrite to flush_shard_index()
        // (turns O(n^2) per-record persistence into one write per batch).
        if bulk_ingest_mode() {
            return Ok(());
        }
        // Ack-path served-index checkpoint. Under the single-barrier default the durable barrier
        // is deferred (content + rename still issued): the WAL is durably synced before ack
        // and replay-on-load rebuilds the served index from it, so a stale-on-crash index
        // only costs a longer WAL replay, never an acked write. This is the served-index
        // fsync removed from the write critical path.
        self.checkpoint_publications.publish_current(shard_id, || {
            fs::create_dir_all(&self.index_dir)?;
            atomic_write_bytes_synced(&self.index_path(shard_id), bytes, !wal_only_sync())
        })
    }

    /// Unconditional (bulk-gate-bypassing) index write for recovery-critical paths such as
    /// manifest install-on-load. `persist_index_bytes` is deliberately a no-op under bulk
    /// mode to avoid O(n^2) per-record writes, but install is a one-shot recovery step: if
    /// it skips the write, `load_index()` reads the stale pre-manifest index while the
    /// returned watermark advances past the records the manifest embeds -- and replay only
    /// applies records beyond the watermark, so those records (already WAL-GC'd, living only
    /// in the manifest) are permanently lost. Always materialize the restored index here.
    pub(super) fn persist_index_bytes_durable(
        &self,
        shard_id: ShardId,
        bytes: &[u8],
    ) -> Result<(), std::io::Error> {
        self.checkpoint_publications.publish_current(shard_id, || {
            fs::create_dir_all(&self.index_dir)?;
            atomic_write_bytes(&self.index_path(shard_id), bytes)
        })
    }

    // The caller owns the shard lifecycle reservation. A drained token proves
    // the old publishers have quiesced and no new one can enter this incarnation.
    pub(super) fn persist_index_bytes_during_close(
        &self,
        bytes: &[u8],
        drained: &checkpoint_publication::DrainedPublication,
    ) -> Result<(), std::io::Error> {
        if !self.checkpoint_publications.is_current_close(drained) {
            return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock,
                "checkpoint publication changed during shard install"));
        }
        fs::create_dir_all(&self.index_dir)?;
        atomic_write_bytes(&self.index_path(drained.shard_id()), bytes)?;
        #[cfg(test)]
        if FAIL_CLOSED_INSTALL_AFTER_RENAME.with(|fail| fail.replace(false)) {
            return Err(std::io::Error::other("injected failure after served index rename"));
        }
        Ok(())
    }

    pub(crate) fn validate_load_version(
        &self,
        shard_id: ShardId,
        load_version: u64,
    ) -> Result<(), Status> {
        let infos = self.infos.read().expect("info lock poisoned");
        let Some(info) = infos.get(&shard_id) else {
            return Err(Status::error(
                "shard_not_loaded",
                "shard is not loaded on this server",
            ));
        };
        if !info.loaded {
            return Err(Status::error(
                "shard_not_loaded",
                "shard is not loaded on this server",
            ));
        }
        if info.load_version != load_version {
            return Err(Status::error(
                "load_version_mismatch",
                format!(
                    "request load_version {} does not match loaded version {}",
                    load_version, info.load_version
                ),
            ));
        }
        Ok(())
    }

    /// A ratio in PARTS PER MILLION, or 0 when the denominator is 0.
    ///
    /// # WHY PPM AND WHY ZERO
    ///
    /// Parts per million keeps a ratio in an integer field: 1.0x is 1_000_000, and a report carries
    /// no float. Zero for a zero denominator is the convention already in this tree -- the slab
    /// descriptor's utilisation is documented as "or 0 when the slab has no logical bytes" -- and it
    /// is the honest answer for a fresh store, where 1_000_000 would read as "no amplification
    /// measured" when nothing has been measured at all.
    ///
    /// Widen before multiplication so multi-TiB counters retain precision. Only
    /// the final floored ppm value is capped to the public u64 field's range.
    fn ppm_ratio(numerator: u64, denominator: u64) -> u64 {
        if denominator == 0 {
            return 0;
        }
        let ppm = (u128::from(numerator) * 1_000_000) / u128::from(denominator);
        ppm.min(u128::from(u64::MAX)) as u64
    }

    pub(super) fn shard_stats(&self, shard_id: ShardId) -> Option<ShardStats> {
        self.shard_stats_with_block_store(shard_id, None)
    }

    pub(super) fn shard_stats_with_block_store(
        &self,
        shard_id: ShardId,
        captured: Option<(
            crate::block_store::BlockStoreStats,
            crate::block_store::BlockStoreSlabSummary,
            matrixcache::CacheStats,
        )>,
    ) -> Option<ShardStats> {
        // THE BLOCK STORE IS ASKED BEFORE THE SHARD TABLE IS TAKEN. Both reads take the store's
        // mutex; asked from inside the shard guard, every scrape nested that mutex in the shard
        // lock and a writer (which takes them in the same order) queued behind both.
        let info = self
            .infos
            .read()
            .expect("info lock poisoned")
            .get(&shard_id)
            .cloned();
        let (block_store, block_store_slabs, cache) = captured.unwrap_or_else(|| {
            (self.block_store.stats(), self.block_store.slab_summary(), self.cache.stats())
        });
        let write_ahead_log = self.wal_store.stats_without_rescan(shard_id);
        let resident_visits_before = crate::engine::storage_bucket_internals::bucket_index_resident_bytes_visits();
        self.shards.with_shard(shard_id, |state, visited| state.map(|state| {
            let string_records = state.strings().len();
            let hash_records = state.bucket_index.hashes.len();
            let set_records = state.bucket_index.sets.len();
            let list_records = state.bucket_index.lists.len();
            let _ = list_records;
            let zset_records = state.bucket_index.zsets.len();
            let _ = zset_records;
            let feature_records = state.features().len();
            // ZERO BY CONSTRUCTION, AND THAT IS WHAT IT ALWAYS MEASURED. This read the length
            // of `ShardState::sequences`, a map no production path ever wrote: Sequence rows
            // live in `features` and are counted by `feature_records` above. The map is gone;
            // the PUBLISHED field stays, because `control.rs` exposes it and
            // `prometheus_metrics.rs` scrapes it as `temporalstore_shard_records{kind="sequence"}`
            // -- deleting it would compile cleanly and silently drop a metric. A shard that
            // served a non-zero here never existed.
            let sequence_records = 0usize;
            let control_state_records =
                state.control_state().len() + state.control_state_changes.len();
            let loaded = info.as_ref().map(|info| info.loaded).unwrap_or(true);
            let readonly = info.as_ref().map(|info| info.readonly).unwrap_or(false);
            let load_version = info
                .as_ref()
                .map(|info| info.load_version)
                .unwrap_or_default();
            let table_name = info
                .as_ref()
                .map(|info| info.table_name.clone())
                .unwrap_or_default();
            let shard_uri = info
                .as_ref()
                .map(|info| info.shard_uri.clone())
                .unwrap_or_default();
            let start_routing_bucket = info
                .as_ref()
                .map(|info| info.start_routing_bucket)
                .unwrap_or_default();
            let end_routing_bucket = info
                .as_ref()
                .map(|info| info.end_routing_bucket)
                .unwrap_or(u32::MAX);
            let object_manager =
                object_manager_stats(state, start_routing_bucket, end_routing_bucket);
            let secondary_view_total_records = string_records
                + hash_records
                + set_records
                + feature_records
                + sequence_records
                + control_state_records;
            let total_records = if state.bucket_index.bucket_map.is_empty() {
                secondary_view_total_records
            } else {
                object_manager.object_count
            };
            let shard_stat_info = ShardStatInfo {
                shard_id,
                loaded,
                readonly,
                load_version,
                table_name,
                shard_uri,
                start_routing_bucket,
                end_routing_bucket,
                total_records,
                storage_bytes: block_store.bytes_written,
                object_manager: object_manager.clone(),
            };
            // THE BLOCK-GRANULAR LIVE BYTES, which is a different quantity from the slab summary's
            // `live_physical_bytes` and the only one a write-amplification ratio can use.
            //
            // `summarize_slabs` adds a slab's WHOLE `physical_bytes` to `live_physical_bytes` when
            // the slab is Active or Sealed, so "live" there means "in a slab that is not awaiting
            // destruction". A slab counts fully live however many of its blocks are dead, which
            // makes that figure track `bytes_written` to the byte under rewrite: measured at 2,000
            // keys overwritten five times, both read 2,680,000 B and every ratio over them is
            // pinned at 1.000x while four fifths of the stored bytes are dead.
            //
            // `block_slab_live` sums `BlockAddress::length` over the blocks the INDEX still points
            // at, and a block leaves the tally when its index entry does -- so an overwrite retires
            // the block it displaced. On the same corpus this stays at 536,000 B across all five
            // rounds, which is the live set's true size, and the ratio moves 1.000x -> 5.000x as it
            // should. O(slabs), not O(objects).
            //
            // ZERO WHEN NOT READY, which reports 0 ppm through `ppm_ratio` rather than a wrong
            // number: the tally is seeded wherever the index is rebuilt wholesale, and until then
            // `is_ready` is false and it holds nothing.
            let index_live_bytes = if state.bucket_index.block_slab_live.is_ready() {
                state
                    .bucket_index
                    .block_slab_live
                    .iter()
                    .map(|(_, tally)| tally.bytes)
                    .fold(0u64, |total, bytes| total.saturating_add(bytes))
            } else {
                0
            };
            // FILES STILL ON DISK: every slab the manifest knows about, less the ones whose
            // files a purge has already deleted. `total_known_physical_bytes` alone keeps counting
            // a purged slab, which is what makes the older space ratio unable to see a purge.
            let non_purged_physical_bytes = block_store_slabs
                .total_known_physical_bytes
                .saturating_sub(block_store_slabs.purged_physical_bytes);
            // THE RETIRED SET BESIDE THE LIVE ONE, read from the same structure for the same
            // reason: it is maintained on the index's own mutation path, so reading it here is a
            // walk of the slabs this shard has retired a block from and not of its objects.
            //
            // READ UNCONDITIONALLY, unlike `index_live_bytes` above, and that is deliberate.
            // `is_ready` says whether the LIVE half has been derived from the index it counts; the
            // retired half is not derived from anything -- it is appended to as blocks retire -- so
            // an unready live tally makes the ratio below report zero while the byte counts
            // themselves stay exactly what was recorded.
            let stale = state.bucket_index.block_slab_live.stale_summary();
            let storage = crate::control::ShardCanonicalStorageStats {
                // Live refs, NOT `block_store.writes`: that counter only ever increases, so
                // publishing it as an entry count meant the number could never fall after a GC
                // or a compaction reclaimed anything. The page-spelled twin that sat on the line
                // above is retired, and it carried this same expression.
                block_index_entries: object_manager.block_ref_count as u64,
                object_index_entries: object_manager.object_count as u64,
                bucket_entries: object_manager.routing_bucket_count as u64,
                // `bucket_entries` above is the routing RANGE (the hash modulus), which is
                // u32::MAX on a default shard and says nothing about how many buckets exist.
                // The resident count is the map's length.
                // Taken from the same function `bucket_index_resident_bytes` uses for its own
                // node term, so the published floor cannot drift away from being a floor of the
                // published total.
                bucket_index_resident_bytes_floor:
                    crate::engine::storage_bucket_internals::bucket_index_node_bytes(state),
                // The MOVING companion to the floor above: nodes plus per-block entries, the same
                // quantity the eviction gate reads. Computed here, under the shard lock the stats
                // path already holds, so the heartbeat does not take it a second time per shard.
                bucket_index_resident_bytes:
                    crate::engine::storage_bucket_internals::bucket_index_resident_bytes(state),
                bucket_index_resident_entries: state.bucket_index.bucket_map.len() as u64,
                storage_slab_count: block_store_slabs
                    .active_slabs
                    .saturating_add(block_store_slabs.sealed_slabs)
                    .saturating_add(block_store_slabs.delayed_destroy_slabs)
                    .saturating_add(block_store_slabs.purged_slabs),
                active_storage_slabs: block_store_slabs.active_slabs,
                sealed_storage_slabs: block_store_slabs.sealed_slabs,
                stream_slab_count: block_store_slabs
                    .active_slabs
                    .saturating_add(block_store_slabs.sealed_slabs)
                    .saturating_add(block_store_slabs.delayed_destroy_slabs)
                    .saturating_add(block_store_slabs.purged_slabs),
                storage_slab_total_bytes: block_store_slabs.total_known_physical_bytes,
                // THE FOUR AMPLIFICATION RATIOS, in parts per million. Every division is guarded
                // the way the slab descriptor's own ratio is -- zero denominator reports 0, not a
                // panic and not a misleading 1.0 -- and both numerators and denominators are
                // counters that already existed, so none of them costs anything on a write path.
                // THE SAME VALUE UNDER BOTH SPELLINGS, which is the point: the older name says
                // "logical" and computes the storage-write ratio, and re-pointing it would move a
                // serde key that travels to the meta server. See the field notes in `control.rs`.
                logical_write_amplification_ppm: Self::ppm_ratio(
                    block_store.bytes_written,
                    block_store.logical_bytes_written,
                ),
                storage_write_amplification_ppm: Self::ppm_ratio(
                    block_store.bytes_written,
                    block_store.logical_bytes_written,
                ),
                // UNIT-MATCHED AND BLOCK-GRANULAR: stored bytes on both sides, so the
                // compression factor cancels rather than dividing in; and the denominator is the
                // index's own live tally rather than the slab summary's, which cannot fall under
                // rewrite. See `index_live_bytes` above for the measurement that decided it.
                lifetime_write_amplification_ppm: Self::ppm_ratio(
                    block_store.bytes_written,
                    index_live_bytes,
                ),
                // THE SAME RATIO OVER A WINDOW THAT CLOSES AT EACH CONSOLIDATION. Saturating,
                // because the baseline can only have been recorded at or below the current
                // `bytes_written` -- but a saturating subtraction means a reordered or restored
                // snapshot reports 0 rather than a huge wrapped figure.
                write_amplification_since_compaction_ppm: Self::ppm_ratio(
                    block_store
                        .bytes_written
                        .saturating_sub(block_store.bytes_written_at_last_compaction),
                    index_live_bytes,
                ),
                bytes_written_since_compaction: block_store
                    .bytes_written
                    .saturating_sub(block_store.bytes_written_at_last_compaction),
                // USER BYTES ON BOTH SIDES, so the codec cancels instead of appearing in the
                // quotient. The denominator is the shard's maintained class total; see the field
                // note for its accuracy and its coverage caveat.
                user_write_amplification_ppm: Self::ppm_ratio(
                    block_store.logical_bytes_written,
                    state.live_user_bytes,
                ),
                live_user_bytes: state.live_user_bytes,
                live_objects_with_logical_size: state.live_objects_with_logical_size,
                // AMPLIFICATION IN ITEMS, which is the one space figure here that can move:
                // both terms are counts, so neither rounds to a slab the way the byte
                // denominator below does.
                item_space_amplification_ppm: Self::ppm_ratio(
                    state.durable_items,
                    state.live_objects_with_logical_size,
                ),
                space_amplification_ppm: Self::ppm_ratio(
                    block_store_slabs.total_known_physical_bytes,
                    block_store_slabs.live_physical_bytes,
                ),
                // THE SAME QUESTION, ASKED OF TERMS THAT CAN FALL. The field above is pinned near
                // 1.0x because a live slab contributes its whole file and a purged one keeps
                // contributing after its files are gone; this divides non-purged file bytes by the
                // index's own live tally, so a purge moves the numerator and an overwrite moves the
                // denominator. Published beside rather than instead -- see the field notes in
                // `control.rs` for why the older key is frozen.
                block_space_amplification_ppm: Self::ppm_ratio(
                    non_purged_physical_bytes,
                    index_live_bytes,
                ),
                // THE RECORDED-STALENESS GROUP, from the record the write path keeps rather than
                // from a derivation a cycle has to publish first. `control.rs` carries what the
                // window is and how this group relates to the ratio just above.
                //
                // Taken under the shard lock the stats path already holds, and costing the number
                // of slabs the shard has retired a block from -- bounded at 512 by the record
                // itself -- so nothing here grows with the number of objects.
                stale_bytes_recorded: stale.stale_bytes,
                pending_discard_bytes: stale.pending_discard_bytes,
                discard_backlog_ppm: stale.discard_backlog_ppm,
                discard_candidate_bytes: stale.discard_candidate_bytes,
                discard_candidate_slabs: stale.discard_candidate_slabs,
                merged_discard_range_count: stale.merged_discard_range_count,
                fragmented_range_count: stale.fragmented_range_count,
                compaction_candidate_bytes: stale.compaction_candidate_bytes,
                compaction_candidate_slabs: stale.compaction_candidate_slabs,
                compaction_recommended: stale.compaction_recommended(),
                stale_bytes_by_overwrite: stale.overwrite_bytes,
                // UNIT-MATCHED ON BOTH SIDES AND BLOCK-GRANULAR ON BOTH SIDES. The numerator is the
                // live set plus what the index has retired and not yet had collected; the
                // denominator is the live set. Guarded by `ppm_ratio` the same way the three ratios
                // above are, and zero when the tally is not ready, because `index_live_bytes` is
                // then a provisional zero rather than a measurement.
                recorded_space_amplification_ppm: Self::ppm_ratio(
                    stale.logical_image_bytes(index_live_bytes),
                    index_live_bytes,
                ),
                // THE REST OF WHAT THE RECORD ALREADY COMPUTED. These were derived in
                // `stale_summary()` and not carried here, so two partitions that hold inside the
                // engine -- pending + discarded, and the three causes -- could not be checked from
                // the published status, each missing a term. `dropped_discard_range_count` is the
                // one that is not merely detail: it says whether the placement figures beside it
                // are exact or lower bounds, and an unpublished caveat is one nobody can act on.
                stale_bytes_discarded: stale.discarded_bytes,
                pending_discard_block_refs: stale.pending_discard_block_refs,
                compaction_candidate_range_count: stale.compaction_candidate_range_count,
                best_compaction_candidate_bytes: stale.best_compaction_candidate_bytes,
                best_compaction_candidate_ratio_ppm: stale.best_compaction_candidate_ratio_ppm,
                dropped_discard_range_count: stale.dropped_range_count,
                stale_slabs_tracked: stale.slabs_tracked,
                stale_slabs_pruned: stale.slabs_pruned,
                stale_bytes_by_removal: stale.removed_bytes,
                stale_bytes_by_sweep: stale.swept_bytes,
                storage_slab_used_bytes: block_store_slabs.live_physical_bytes,
                storage_slab_stale_bytes: block_store_slabs.reclaimable_physical_bytes,
                block_reads: block_store.reads,
                block_writes: block_store.writes,
                bytes_read: block_store.bytes_read,
                bytes_written: block_store.bytes_written,
                // THE DENOMINATORS OF THE RATIOS ABOVE, published so they can be checked. Both
                // are already in hand here: the storage-write ratio divides by the first and the
                // lifetime ratio divides by the second, so publishing them costs nothing beyond
                // the field.
                logical_bytes_written: block_store.logical_bytes_written,
                // THE SAME VALUE `index_live_bytes` ALREADY HOLDS, taken from the variable rather
                // than folded a second time. Two copies of one fold is two places a readiness check
                // or a saturation can drift, and what the identity arm checks is that the ratio
                // divides by the counter beside it -- which is true by construction here and was
                // true by coincidence before.
                //
                // BOTH SIDES OF THIS REBASE REMOVED THE SAME DUPLICATED FOLD, independently, which
                // is why the base section of that conflict held it and neither side kept it.
                live_block_bytes: index_live_bytes,
                non_purged_physical_bytes,
                // A PARTITION OF THE BYTES ON DISK, not two more ratios: both are over
                // `non_purged_physical_bytes`, so they sum to 1_000_000 within floor rounding and a
                // term computed over the wrong whole shows up in the published numbers alone. The
                // stale side is DERIVED from the same two terms rather than counted, so it cannot
                // disagree with them.
                live_bytes_ppm: Self::ppm_ratio(index_live_bytes, non_purged_physical_bytes),
                stale_bytes_ppm: Self::ppm_ratio(
                    non_purged_physical_bytes.saturating_sub(index_live_bytes),
                    non_purged_physical_bytes,
                ),
                append_watermark: block_store.writes,
                compaction_watermark: block_store_slabs.reclaimable_physical_bytes,
            };
            let stats = ShardStats {
                shard_id,
                loaded,
                readonly,
                load_version,
                total_records,
                string_records,
                hash_records,
                set_records,
                feature_records,
                sequence_records,
                control_state_records,
                storage_bytes: block_store.bytes_written,
                object_manager,
                shard_stat_info,
                storage,
                cache,
                block_store_compat: block_store.clone(),
                block_store_slabs_compat: block_store_slabs.clone(),
                block_store,
                block_store_slabs,
                // WITHOUT THE FULL-FILE SCAN. `stats` answers `last_sequence` by scanning the
                // whole log, which `what_one_stats_read_allocates` measures at 99.3% of everything
                // this function allocates -- and this function is what a node answers a stats
                // request with, so it was paid on every read. See `stats_without_rescan`.
                write_ahead_log,
            };
            // What this hold walked: the slab tally (O(slabs)) plus the bucket nodes the resident
            // bytes term had to visit when its cached total was cold.
            visited.add(state.bucket_index.block_slab_live.iter().count() as u64);
            visited.add(
                crate::engine::storage_bucket_internals::bucket_index_resident_bytes_visits()
                    .saturating_sub(resident_visits_before),
            );
            stats
        }))
    }
}

#[cfg(test)]
#[test]
#[ignore = "manifest-era: it asserts that a load selects a durable manifest (watermark equal to the manifest sequence); a dump writes no manifest and a load installs none, so the load starts at the recorded frontier. Run by hand with --ignored. Follow-up: rewrite it against the bucket records and the recorded frontier (the load is clean before it replays a real suffix, and the suffix claims are its own records)"]
fn selected_durable_manifest_load_is_clean_before_replaying_a_real_suffix() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    let indexes = dir.path().join("indexes");
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024, dir.path().join("cache-a"), &blocks, &indexes,
    );
    engine.load_shard(1);
    assert!(engine.set_config(crate::control::SetConfigRequest {
        shard_id: 1,
        config: crate::control::Config {
            version: 2,
            async_storage: true,
            ..Default::default()
        },
    }).ok);
    for command in [
        Command::SetAdd { key: "removed".into(), member: b"member".to_vec() },
        Command::SetRemove { key: "removed".into(), member: b"member".to_vec() },
        Command::SetAdd { key: "survivor".into(), member: b"kept".to_vec() },
    ] {
        let result = engine.execute(ExecuteRequest { shard_id: 1, command });
        assert!(result.status.ok, "{:?}", result.status);
    }
    let manifest = engine.create_bucket_dump_manifest(1, []).unwrap();
    assert_eq!(manifest.wal_sequence, 3);
    let captured = decode_index_bytes(installable_image(&manifest).unwrap()).unwrap();
    assert!(captured.bucket_index.bucket_map.values().any(|node| node.dirty()));
    let generations = captured.bucket_index.bucket_map.iter()
        .map(|(&id, node)| (id, node.dirty_generation))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(super::storage_lifecycle_methods::wal_floor_of_index_image(&captured), Some(2));
    let result = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::SetAdd { key: "suffix".into(), member: b"late".to_vec() },
    });
    assert!(result.status.ok, "{:?}", result.status);
    let result = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::SetAdd { key: "survivor".into(), member: b"new".to_vec() },
    });
    assert!(result.status.ok, "{:?}", result.status);
    let (records, truncated) = engine.wal_store.scan_decoded(1, 0, u64::MAX, 1 << 20).unwrap();
    assert!(!truncated);
    assert_eq!(records.iter().filter(|(_, record)| record.sequence > manifest.wal_sequence).count(), 2);
    let mut suffix = Vec::new();
    for (key, member, sequence) in [
        ("suffix", b"late".as_slice(), 4),
        ("survivor", b"new".as_slice(), 5),
    ] {
        let matching: Vec<_> = records.iter().filter(|(_, record)| record.sequence == sequence).collect();
        assert_eq!(matching.len(), 1);
        let (log_id, record) = matching[0];
        let object_id = stable_block_object_id(1, "set", key);
        let name = super::execute_on_shard::set_element_name(member);
        let outcomes: Vec<_> = record.outcomes.iter().filter(|item| {
            item.kind == "set" && item.object_key == key && item.object_id == object_id && !item.deleted
        }).collect();
        assert_eq!(outcomes.len(), 1);
        let address = outcomes[0].resolved_address().expect("actual accepted suffix address");
        assert!(crate::wal_record::is_wal_resident(address.block_slab_id()));
        let staged: Vec<_> = record.staged_blocks.iter().filter(|block| {
            block.object_id == object_id && block.element_name.as_deref() == Some(name.as_str())
        }).collect();
        assert_eq!(staged.len(), 1);
        let folded = super::block_in_wal::wal_resident_key(object_id, Some(&name));
        suffix.push((key, sequence, *log_id, object_id, name, folded, address, staged[0].bytes.clone()));
    }
    assert_eq!(engine.wal_store.stats_without_rescan(1).last_sequence, 5);
    drop(engine);

    let restarted = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024, dir.path().join("cache-b"), &blocks, &indexes,
    );
    // An exported manifest is not automatically selected during a normal open.
    // Install it through the real durable API before observing the base and suffix.
    restarted.install_bucket_dump_manifest(&manifest).expect("install the captured durable image");
    let (loaded, watermark, _, _) = restarted.load_durable_index_with_catalog(1, false)
        .expect("load selected durable catalog image");
    assert_eq!(watermark, manifest.wal_sequence, "must read the explicitly installed durable image, not replay the whole WAL");
    let loaded = loaded.expect("selected manifest image");
    assert_eq!(loaded.applied_wal_sequence, Some(3));
    assert!(loaded.dirty_objects.is_empty());
    for (&id, node) in loaded.bucket_index.bucket_map.iter() {
        assert!(!node.dirty(), "covered owner {id} is not pending work");
        assert!(node.block_index.values().all(|block| !block.dirty()));
        assert_eq!(Some(&node.dirty_generation), generations.get(&id));
    }
    assert_eq!(super::storage_lifecycle_methods::wal_floor_of_index_image(&loaded), Some(2));
    assert!(collect_live_block_entries(&loaded).iter().any(|entry| {
        entry.kind.as_str() == "set" && entry.object_key.as_ref() == "removed" && entry.deleted
    }));
    restarted.load_shard(1);
    let assert_suffix_records = |engine: &TemporalEngine| {
        for (key, sequence, log_id, object_id, name, folded, address, bytes) in &suffix {
            engine.shards.with_state(1, |state| {
                let state = state.unwrap();
                assert_eq!(state.wal_resident_blocks.get(folded).map(|p| (p.log_id, p.sequence)), Some((*log_id, *sequence)));
                assert!(collect_live_block_entries(state).iter().any(|entry| {
                    entry.kind.as_str() == "set" && entry.object_key.as_ref() == *key && entry.address == *address
                }));
            });
            let frame = engine.wal_store.read_frame_at_log_id(1, *log_id).unwrap().expect("real suffix frame retained");
            let record = crate::wal::decode_wal_line(&frame).unwrap();
            assert_eq!(record.sequence, *sequence);
            assert!(record.outcomes.iter().any(|item| item.object_key == *key && item.resolved_address().as_ref() == Some(address)));
            assert_eq!(super::block_in_wal::read_block_at(&engine.block_store, 1, *object_id, Some(name.as_str()), address), Some(bytes.to_vec()));
        }
    };
    assert_suffix_records(&restarted);
    let suffix_buckets = suffix.iter().map(|(key, _, _, _, _, _, _, _)|
        restarted.routing_bucket_for_key(1, key)).collect::<Vec<_>>();
    assert_eq!(suffix_buckets.iter().copied().collect::<std::collections::BTreeSet<_>>().len(), 2);
    restarted.shards.with_state(1, |state| {
        let state = state.unwrap();
        assert_eq!(state.applied_wal_sequence, Some(5));
        let dirty = state.bucket_index.bucket_map.dirty_buckets();
        for ((key, sequence, _, _, _, _, address, _), &bucket) in suffix.iter().zip(&suffix_buckets) {
            let node = state.bucket_index.bucket_map.get(&bucket).expect("actual replayed owner");
            assert!(node.dirty() && !node.deleted() && dirty.contains(&bucket));
            assert!(node.dirty_generation > generations.get(&bucket).copied().unwrap_or_default());
            assert!(node.block_index.values().any(|block| block.address == *address && block.dirty()));
            // Recorded-outcome replay states the claim of the record it replays: the key is
            // pending (logically dirty) and its owner's first-log claim is that record's sequence,
            // the earliest actual tail write (the image loaded clean, so nothing earlier holds
            // it). These records produced no IndexLog receipt, so that claim stays 0, and a
            // replayed owner without a manifest still cannot count as covered: the plan below
            // must refuse until the tail is dumped. `a_durable_manifest_is_cleaned_before_its_
            // real_wal_suffix_is_replayed` (reclaim_dump.rs) pins the same claims.
            assert!(state.dirty_objects.contains(*key), "{key} replayed but not pending");
            assert_eq!(node.first_dirty_wal_sequence, *sequence, "{key}: claim is not its own record");
            assert_eq!(node.first_dirty_index_log_sequence, 0);
        }
    });
    assert_eq!(restarted.index_log_store.stats_without_rescan(1).last_sequence, 0);
    let before_publication = restarted.storage_wal_reclaim_plan(1, [], []);
    assert!(!before_publication.safe_to_reclaim, "{before_publication:?}");
    assert!(before_publication.blocker_reasons.iter().any(|reason| reason == "slot_generation_without_durable_dump"));
    assert!(before_publication.retain_from_wal_sequence <= 4);
    assert!(!restarted.apply_storage_wal_reclaim(before_publication).applied);
    assert_suffix_records(&restarted);
    for (key, members) in [
        ("removed", Vec::new()),
        ("survivor", vec![b"kept".to_vec(), b"new".to_vec()]),
        ("suffix", vec![b"late".to_vec()]),
    ] {
        let result = restarted.execute(ExecuteRequest {
            shard_id: 1, command: Command::SetMembers { key: key.into() },
        });
        assert!(result.status.ok, "{:?}", result.status);
        assert_eq!(result.response, CommandResponse::Members { members });
    }
    let completed = restarted.create_bucket_dump_manifest(1, []).unwrap();
    assert_eq!(completed.wal_sequence, 5);
    restarted.store_bucket_dump_manifest(&completed).expect("store the exported suffix image durably");
    let persisted = bucket_dump_io::list_bucket_dump_manifests_shared_at(&indexes, 1).unwrap()
        .into_iter().find(|held| held.manifest_id == completed.manifest_id).expect("actual durable suffix publication");
    assert!(!persisted.checksum.is_empty());
    assert_eq!(bucket_dump_io::bucket_dump_manifest_checksum(&persisted).unwrap(), persisted.checksum);
    let image = decode_index_bytes(installable_image(&persisted).unwrap()).unwrap();
    assert_eq!(image.applied_wal_sequence, Some(5));
    assert_eq!(super::storage_lifecycle_methods::wal_floor_of_index_image(&image), Some(2));
    restarted.clear_dumped_bucket_dirty_state(1, &persisted);
    restarted.shards.with_state(1, |state| {
        let state = state.unwrap();
        let pending = state.bucket_index.bucket_map.dirty_buckets();
        for bucket in &suffix_buckets {
            assert!(!pending.contains(bucket));
            assert!(!state.bucket_index.bucket_map.get(bucket).unwrap().dirty());
        }
    });
    let after_publication = restarted.storage_wal_reclaim_plan(1, [], []);
    assert!(after_publication.safe_to_reclaim, "{after_publication:?}");
    let reclaimed = restarted.apply_storage_wal_reclaim(after_publication);
    assert!(reclaimed.applied && reclaimed.wal_records_removed > 0, "{reclaimed:?}");
    assert_eq!(restarted.wal_store.block_retention_floor(1), Some(2));
    assert_suffix_records(&restarted);
    drop(restarted);
    let reopened = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024, dir.path().join("cache-c"), &blocks, &indexes,
    );
    reopened.load_shard(1);
    assert_suffix_records(&reopened);
    for (key, members) in [
        ("removed", Vec::new()),
        ("survivor", vec![b"kept".to_vec(), b"new".to_vec()]),
        ("suffix", vec![b"late".to_vec()]),
    ] {
        let result = reopened.execute(ExecuteRequest {
            shard_id: 1, command: Command::SetMembers { key: key.into() },
        });
        assert!(result.status.ok, "{:?}", result.status);
        assert_eq!(result.response, CommandResponse::Members { members });
    }
}

/// What the load folded from bucket dump records: for each key a folded record NAMED, the highest
/// dumped WAL sequence of a record that named it. A log record for such a key at or below that
/// sequence is already reflected in the index and the replay passes over it. A key no record named
/// is replayed whatever its bucket was stamped with, because a bucket stamp covers only the keys
/// its dump captured.
#[derive(Default)]
pub(super) struct FoldedBucketDumps {
    by_key: std::collections::HashMap<String, u64>,
    /// Plant only: the highest dumped sequence per routing bucket, which the replay once treated as
    /// covering every key in the bucket.
    #[cfg(test)]
    by_bucket: std::collections::BTreeMap<u32, u64>,
}

impl FoldedBucketDumps {
    fn note(&mut self, named: &std::collections::BTreeSet<String>, routing_bucket: u32, dumped_wal_sequence: u64) {
        for key in named {
            let folded = self.by_key.entry(key.clone()).or_insert(0);
            *folded = (*folded).max(dumped_wal_sequence);
        }
        #[cfg(test)]
        {
            let folded = self.by_bucket.entry(routing_bucket).or_insert(0);
            *folded = (*folded).max(dumped_wal_sequence);
        }
        #[cfg(not(test))]
        let _ = routing_bucket;
    }

    /// The dumped WAL sequence through which a folded record reflects this key, if one names it.
    pub(super) fn reflected_through(&self, key: &str, bucket_of: &impl Fn(&str) -> u32) -> Option<u64> {
        #[cfg(test)]
        if WHOLE_BUCKET_REPLAY_SKIP_FOR_PLANT.with(std::cell::Cell::get) {
            return self.by_bucket.get(&bucket_of(key)).copied();
        }
        #[cfg(not(test))]
        let _ = bucket_of;
        self.by_key.get(key).copied()
    }
}

thread_local! {
    /// What the load just folded from bucket dump records, handed to the WAL replay that follows it
    /// on the same thread. Taken (and so cleared) by the replay; keyed by shard so a replay never
    /// reads another shard's map.
    static BUCKET_DUMPED_AT_LOAD: std::cell::RefCell<Option<(ShardId, FoldedBucketDumps)>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// PLANT: the replay passes over a log record for ANY key in a bucket a folded record stamped
    /// at or past it, named or not, as it once did. The reopen tests in
    /// `a_reopen_after_rounds_with_deadlines_serves_every_key_and_list_element` require every key
    /// back with it off and the strings and hash fields lost with it on.
    pub(crate) static WHOLE_BUCKET_REPLAY_SKIP_FOR_PLANT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    /// Plant: the load folds no bucket dump record.
    pub(crate) static IGNORE_BUCKET_RECORDS_AT_LOAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Plant: an older record's element rows survive a newer record that names the same key.
    pub(crate) static KEEP_SUPERSEDED_ELEMENT_ROWS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    /// Plant: the replay applies every record above its watermark, folded bucket or not.
    pub(crate) static NO_BUCKET_REPLAY_SKIP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    /// Outcome items the last replay on this thread passed over because a folded bucket record
    /// already reflected them.
    pub(crate) static BUCKET_REPLAY_SKIPPED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

fn stash_bucket_dumped_at_load(shard_id: ShardId, dumped: FoldedBucketDumps) {
    BUCKET_DUMPED_AT_LOAD.with(|cell| *cell.borrow_mut() = Some((shard_id, dumped)));
}

/// What the load folded for this shard, or nothing.
pub(super) fn take_bucket_dumped_at_load(shard_id: ShardId) -> FoldedBucketDumps {
    let taken = BUCKET_DUMPED_AT_LOAD.with(|cell| cell.borrow_mut().take());
    #[cfg(test)]
    BUCKET_REPLAY_SKIPPED.with(|skipped| skipped.set(0));
    #[cfg(test)]
    if NO_BUCKET_REPLAY_SKIP.with(std::cell::Cell::get) {
        return FoldedBucketDumps::default();
    }
    match taken {
        Some((stashed_for, dumped)) if stashed_for == shard_id => dumped,
        _ => FoldedBucketDumps::default(),
    }
}
