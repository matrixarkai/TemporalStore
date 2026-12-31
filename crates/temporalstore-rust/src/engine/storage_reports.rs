// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Storage readiness / compatibility / cache-warmup / recovery-boundary reports for TemporalEngine, split from engine.rs.
use super::*;

fn summarize_cache_buckets(entries: &[CacheEntryInfo]) -> BTreeMap<u32, StorageCacheBucketSummary> {
    let mut buckets = BTreeMap::<u32, StorageCacheBucketSummary>::new();
    for entry in entries {
        let Some(routing_bucket) = cache_entry_routing_bucket(entry) else { continue; };
        let summary = buckets.entry(routing_bucket).or_insert_with(|| StorageCacheBucketSummary {
            routing_bucket,
            ..Default::default()
        });
        summary.entry_count = summary.entry_count.saturating_add(1);
        summary.memory_bytes = summary.memory_bytes.saturating_add(entry.memory_bytes);
        summary.disk_bytes = summary.disk_bytes.saturating_add(entry.disk_bytes);
        if entry.pinned {
            summary.pinned_entries = summary.pinned_entries.saturating_add(1);
            summary.pinned_bytes = summary.pinned_bytes.saturating_add(entry.memory_bytes);
        }
    }
    buckets
}

#[derive(Default)]
pub(super) struct MetricsCursor {
    pub(super) after: Option<u32>,
    large: std::collections::VecDeque<(std::sync::Weak<BucketNode>, BucketGauge)>,
    #[cfg(test)]
    scans: usize,
}

impl MetricsCursor {
    #[cfg(test)]
    fn large_gauge(&mut self, bucket: u32, node: &Arc<BucketNode>) -> BucketGauge {
        self.lookup(bucket, node).unwrap_or_else(|| self.scan_gauge(bucket, node, None))
    }

    fn lookup(&self, bucket: u32, node: &Arc<BucketNode>) -> Option<BucketGauge> {
        // The map mutates via Arc::make_mut. A write dissociates weak
        // handles even when the map is the sole strong owner. The weak
        // allocation prevents address reuse without keeping block lists alive.
        self.large.iter().find(|(identity, gauge)| {
            gauge.routing_bucket == bucket && identity.as_ptr() == Arc::as_ptr(node)
        }).map(|(_, gauge)| gauge.clone())
    }

    fn scan_gauge(
        &mut self,
        bucket: u32,
        node: &Arc<BucketNode>,
        visited: Option<&super::shard_guard::EntriesVisited>,
    ) -> BucketGauge {
        #[cfg(test)]
        { self.scans += 1; }
        if let Some(counter) = visited {
            counter.add(node.block_index.len() as u64);
        }
        let gauge = bucket_gauge(bucket, node);
        self.large.retain(|(identity, old)| {
            old.routing_bucket != bucket && identity.strong_count() != 0
        });
        // A FIFO misses every bucket on a cyclic sweep just over capacity.
        // Retain the most expensive scans, with a stable tie break across wraps.
        if self.large.len() == 16 {
            let (slot, cost) = self.large.iter().enumerate()
                .map(|(slot, (_, old))| (slot, (old.block_count, old.routing_bucket)))
                .min_by_key(|(_, cost)| *cost)
                .expect("full gauge cache");
            if (gauge.block_count, bucket) <= cost {
                return gauge;
            }
            self.large.swap_remove_back(slot);
        }
        self.large.push_back((Arc::downgrade(node), gauge.clone()));
        gauge
    }
}

fn bucket_gauge(routing_bucket: u32, node: &BucketNode) -> BucketGauge {
    BucketGauge {
        routing_bucket,
        object_count: node.object_index.object_count() as u64,
        block_count: node.block_index.len() as u64,
        block_bytes: node.block_index.gauge_live_bytes(),
    }
}

fn read_bucket_gauges(
    shard: Option<&ShardState>,
    after: Option<u32>,
    max: usize,
    mut block_limit: usize,
    mut cache: Option<&mut MetricsCursor>,
    visited: &super::shard_guard::EntriesVisited,
) -> (BucketGaugeSweep, Option<(u32, Arc<BucketNode>)>) {
    let Some(shard) = shard else {
        return (BucketGaugeSweep::default(), None);
    };
    let buckets = &shard.bucket_index.bucket_map;
    let mut sweep = BucketGaugeSweep {
        buckets_total: buckets.len(),
        ..BucketGaugeSweep::default()
    };
    let mut remaining = buckets.shared_nodes_after(after);
    // Keep scan windows identical on hits and misses. Only consult
    // the cache for buckets consuming at least 1/16 of a full window.
    let threshold = block_limit.div_ceil(16).max(1);
    let mut deferred = None;
    for (routing_bucket, node) in remaining.by_ref().take(max) {
        let blocks = node.block_index.len();
        visited.add(1);
        if blocks > block_limit {
            if let Some(last) = sweep.gauges.last() {
                // The next sweep starts with this bucket, even at the end of the map.
                sweep.next_after = Some(last.routing_bucket);
                return (sweep, None);
            }
            // Preserve the single-bucket window on a hit without holding
            // the node past the guard or forcing a concurrent writer to copy.
            if let Some(gauge) = cache.as_deref().and_then(|c| c.lookup(*routing_bucket, node)) {
                sweep.gauges.push(gauge);
            } else {
                deferred = Some((*routing_bucket, Arc::clone(node)));
            }
            break;
        }
        block_limit -= blocks;
        if blocks >= threshold {
            if let Some(cursor) = cache.as_deref_mut() {
                let gauge = cursor.lookup(*routing_bucket, node)
                    .unwrap_or_else(|| cursor.scan_gauge(*routing_bucket, node, Some(visited)));
                sweep.gauges.push(gauge);
                continue;
            }
        }
        visited.add(blocks as u64);
        sweep.gauges.push(bucket_gauge(*routing_bucket, node));
    }
    if remaining.next().is_some() {
        sweep.next_after = deferred.as_ref().map(|(bucket, _)| *bucket)
            .or_else(|| sweep.gauges.last().map(|gauge| gauge.routing_bucket));
    }
    (sweep, deferred)
}

#[cfg(test)]
#[path = "owner_metrics_cursor_tests.rs"]
mod owner_metrics_cursor_tests;

impl TemporalEngine {
    /// A BOUNDED, RESUMABLE SWEEP OF PER-BUCKET GAUGES: at most `max` buckets after `after`, in
    /// routing order. Each gauge counts all indexed blocks and sums the bytes occupied by
    /// non-deleted blocks.
    ///
    /// The caller sets a bucket count. The maintenance path also limits
    /// the block entries examined under the shard guard.
    pub fn bucket_gauge_sweep(
        &self,
        shard_id: ShardId,
        after: Option<u32>,
        max: usize,
    ) -> BucketGaugeSweep {
        self.shards.with_shard(shard_id, |shard, visited| read_bucket_gauges(shard, after, max, usize::MAX, None, visited).0)
    }

    /// The cursor belongs to the captured owner, never a reusable shard ID. Its
    /// mutex serializes gauge scans only; commands and unrelated shards do not take it.
    pub(crate) fn bucket_gauge_sweep_for_maintenance(&self, shard_id: ShardId, max: usize) -> BucketGaugeSweep {
        self.maintenance_gauges_with_limit(shard_id, max, 4096)
    }

    fn maintenance_gauges_with_limit(
        &self,
        shard_id: ShardId,
        max: usize,
        block_limit: usize,
    ) -> BucketGaugeSweep {
        if max == 0 {
            return BucketGaugeSweep::default();
        }
        let Some(owner) = self.shards.handle(shard_id) else {
            return BucketGaugeSweep::default();
        };
        let mut cursor = owner.lock_metrics_reap_after();
        let (mut sweep, deferred) = self.shards.with_handle_shard(&owner, |shard, visited| {
            let result = read_bucket_gauges(shard, cursor.after, max, block_limit, Some(&mut *cursor), visited);
            if shard.is_some() {
                cursor.after = result.0.next_after;
            }
            result
        });
        if let Some((bucket, node)) = deferred {
            // The node is immutable for this sample. Release the shard guard
            // before summing an unusually large bucket, then drop it immediately.
            sweep.gauges.push(cursor.scan_gauge(bucket, &node, None));
        }
        sweep
    }

    #[cfg(test)]
    pub(crate) fn metrics_reap_cursor_for_test(&self, shard_id: ShardId) -> Option<u32> {
        let owner = self.shards.handle(shard_id)?;
        let after = owner.lock_metrics_reap_after().after;
        after
    }

    /// WHAT THE SERVED HASH READ HAS SEEN OF ITS TWO SOURCES, read off the counters the read
    /// path keeps.
    ///
    /// The numbers are process-wide and monotonic for the life of the process, so two calls
    /// subtract into "what happened in between" -- which is how a trend is read off them. There
    /// is no reset on the production surface, because a counter a reader can zero is a counter
    /// whose history a reader can lose.
    ///
    /// See [`HashReadDivergenceReport`] for what a zero does and does not mean. It is a statement
    /// about the routes traffic took and NOT a proof of completeness on the routes it did not.
    pub fn hash_read_divergence_report(&self) -> HashReadDivergenceReport {
        let (reads_served, index_named_fields_the_container_lacked, divergences_logged, last) =
            super::execute_on_shard::hash_read_divergence::snapshot();
        HashReadDivergenceReport {
            reads_served,
            index_named_fields_the_container_lacked,
            divergences_logged,
            last_divergence: last
                .map(|(object_key, field)| HashReadDivergenceSample { object_key, field }),
        }
    }
    /// WHAT THE BUCKET MAINTENANCE SCAN HAS SEEN of the blocks and the object list.
    ///
    /// Process-wide and monotonic for the life of the process, with no reset on the production
    /// surface: a counter a reader can zero is a counter whose history a reader can lose. Two calls
    /// subtract into what happened in between.
    ///
    /// See [`ObjectIndexDivergenceReport`] for what a zero does and does not mean -- it is a
    /// statement about the buckets the scan reached, and `rebuilds` is the denominator that says
    /// how many that was.
    pub fn object_index_divergence_report(&self) -> ObjectIndexDivergenceReport {
        let counts = super::storage_bucket_internals::object_index_divergence::snapshot();
        ObjectIndexDivergenceReport {
            rebuilds: counts.rebuilds,
            reconstructs: counts.reconstructs,
            blocks_named_an_object_the_list_lacked: counts.blocks_named_an_object_the_list_lacked,
            list_held_an_object_no_block_names: counts.list_held_an_object_no_block_names,
            divergences_logged: counts.divergences_logged,
            stored_slots_repeated_an_id: super::state::stored_slots_repeated_an_id(),
            last_divergence: counts
                .last
                .map(|(what, object_id)| ObjectIndexDivergenceSample {
                    what: what.to_string(),
                    object_id,
                }),
        }
    }

    pub fn run_storage_manager_loop(
        &self,
        mut request: StorageManagerLoopRequest,
    ) -> StorageManagerLoopReport {
        request.lifecycle.shard_id = request.shard_id;
        let lifecycle = if request.apply {
            self.apply_storage_lifecycle(request.lifecycle.clone())
        } else {
            let plan = self.storage_lifecycle_plan(request.lifecycle.clone());
            StorageLifecycleReport {
                shard_id: request.shard_id,
                plan,
                object_lifecycle: self.storage_object_lifecycle_snapshot(request.shard_id),
                ..StorageLifecycleReport::default()
            }
        };

        let mut phases = Vec::new();
        phases.push(StorageManagerLoopPhaseReport {
            phase: "prepare".to_string(),
            attempted: true,
            applied: true,
            evidence: vec![
                "built storage lifecycle plan from dirty slots, live/stale segments, delayed destroy inventory, and manifest/index-log state".to_string(),
            ],
            blockers: Vec::new(),
        });

        phases.push(StorageManagerLoopPhaseReport {
            phase: "reclaim".to_string(),
            attempted: true,
            applied: request.apply
                && (!lifecycle.delayed_destroy_purged_slabs.is_empty()
                    || !lifecycle.plan.reclaim_candidates.is_empty()),
            evidence: vec![
                "ranked reclaim candidates by stale bytes, live density, delayed-destroy pressure, and utility score".to_string(),
            ],
            blockers: Vec::new(),
        });

        let expiry_sweep = if request.expire_records {
            self.sweep_expired_records(request.shard_id)
                .unwrap_or_else(|_| ShardExpirySweepReport {
                    shard_id: request.shard_id,
                    expired_records_removed: 0,
                    ..ShardExpirySweepReport::default()
                })
        } else {
            ShardExpirySweepReport {
                shard_id: request.shard_id,
                expired_records_removed: 0,
                ..ShardExpirySweepReport::default()
            }
        };
        phases.push(StorageManagerLoopPhaseReport {
            phase: "expire".to_string(),
            attempted: request.expire_records,
            applied: expiry_sweep.expired_records_removed > 0,
            evidence: vec![
                "expiry phase sweeps loaded shard TTL metadata and persists removals through index-log".to_string(),
            ],
            blockers: Vec::new(),
        });

        let compaction = if request.compact_blocks {
            match self.compact_shard_blocks(request.shard_id) {
                Ok(report) => Some(report),
                Err(err) => {
                    phases.push(StorageManagerLoopPhaseReport {
                        phase: "compact".to_string(),
                        attempted: true,
                        applied: false,
                        evidence: vec![
                            "compaction phase attempted live-block rewrite and model-layout/tombstone validation".to_string(),
                        ],
                        blockers: vec![err.message],
                    });
                    None
                }
            }
        } else {
            None
        };
        if let Some(report) = &compaction {
            phases.push(StorageManagerLoopPhaseReport {
                phase: "compact".to_string(),
                attempted: true,
                applied: report.model_layout_compaction_ready,
                evidence: report.model_layout_compaction_evidence.clone(),
                blockers: report.model_layout_compaction_blockers.clone(),
            });
        } else if !request.compact_blocks {
            phases.push(StorageManagerLoopPhaseReport {
                phase: "compact".to_string(),
                attempted: false,
                applied: false,
                evidence: vec![
                    "compaction phase can call compact_shard_pages when enabled".to_string()
                ],
                blockers: Vec::new(),
            });
        }

        phases.push(StorageManagerLoopPhaseReport {
            phase: "index_gc".to_string(),
            attempted: request.lifecycle.prune_bucket_dump_manifests
                || request.lifecycle.roll_forward_bucket_dump_installs,
            applied: lifecycle.manifest_prune_report.is_some()
                || !lifecycle.install_roll_forward_reports.is_empty(),
            evidence: vec![
                "index-GC phase prunes slot dump manifests and rolls forward interrupted installs using follower cursor retention".to_string(),
            ],
            blockers: Vec::new(),
        });

        let blockers = phases
            .iter()
            .flat_map(|phase| {
                phase
                    .blockers
                    .iter()
                    .map(|blocker| format!("{}: {blocker}", phase.phase))
            })
            .collect::<Vec<_>>();
        let attempted = phases.iter().filter(|phase| phase.attempted).count();
        let loop_ready = blockers.is_empty()
            && attempted >= 5
            && phases
                .iter()
                .any(|phase| phase.phase == "prepare" && phase.applied)
            && phases.iter().any(|phase| phase.phase == "reclaim")
            && phases.iter().any(|phase| phase.phase == "expire")
            && phases
                .iter()
                .any(|phase| phase.phase == "compact" && phase.attempted)
            && phases.iter().any(|phase| phase.phase == "index_gc");
        StorageManagerLoopReport {
            shard_id: request.shard_id,
            loop_ready,
            phases,
            lifecycle,
            expiry_sweep,
            compaction,
            evidence: vec![
                "StorageManager loop executes prepare/reclaim/evict/expire/compact/index-GC phases through existing durable storage paths".to_string(),
                "loop report keeps per-phase evidence and blockers so readiness fails closed".to_string(),
            ],
            blockers,
        }
    }

    pub fn storage_production_readiness_report(
        &self,
        shard_id: ShardId,
    ) -> StorageProductionReadinessReport {
        self.storage_production_readiness_report_with_policy(
            shard_id,
            StorageProductionReadinessPolicy::default(),
        )
    }

    pub fn storage_production_readiness_report_with_policy(
        &self,
        shard_id: ShardId,
        policy: StorageProductionReadinessPolicy,
    ) -> StorageProductionReadinessReport {
        let boundary = self.storage_recovery_boundary_report(shard_id);
        let recovery = self.storage_recovery_report_without_boundary(shard_id);
        let slab_integrity = storage_slab_integrity_report(shard_id, &recovery, &boundary);
        let plan = self.storage_lifecycle_plan(StorageLifecycleRequest {
            item_amplification_full_dump_ppm: 0,
            shard_id,
            selected_dump_buckets: Vec::new(),
            max_dump_buckets_per_round: 0,
                max_dump_objects_per_round: 0,
            min_undumped_wal_records: 0,
            min_undumped_wal_bytes: 0,
            purge_delayed_destroy: false,
            purge_delayed_destroy_slab_ids: None,
            prune_bucket_dump_manifests: false,
            roll_forward_bucket_dump_installs: false,
            follower_replay_cursors: Vec::new(),
            block_gc_shared_store_cursors: Vec::new(),
            block_gc_raft_snapshot_refs: Vec::new(),
            block_gc_checkpoint_floor_slab_id: None,
            block_gc_raft_install_floor_slab_id: None,
            block_gc_delayed_destroy_grace_ms: 0,
            warm_cache: false,
        });
        let stats = self.shard_stats(shard_id);
        let cache = stats
            .as_ref()
            .map(|stats| stats.cache.clone())
            .unwrap_or_else(|| self.cache.stats());
        let block_store = stats
            .as_ref()
            .map(|stats| stats.block_store_compat.clone())
            .unwrap_or_else(|| self.block_store.stats());
        let log_compatibility = self.storage_log_compatibility_report(shard_id);
        let block_format_compatibility = self.storage_block_format_compatibility_report(shard_id);
        let interrupted_bucket_dump_install_count = boundary.interrupted_bucket_dump_installs.len();
        let undumped_wal_records = boundary
            .latest_safe_wal_sequence
            .saturating_sub(boundary.latest_dump_wal_sequence);
        let mut blockers = Vec::new();
        if !boundary.stale_index_block_refs.is_empty() {
            blockers.push("stale_index_block_refs".to_string());
        }
        if !boundary.corrupt_block_slab_ids.is_empty() {
            blockers.push("corrupt_block_segments".to_string());
        }
        if boundary.unreadable_block_bytes > 0 || !recovery.all_live_blocks_readable {
            blockers.push("unreadable_live_block_refs".to_string());
        }
        if !boundary.owner_mismatch_block_refs.is_empty() {
            blockers.push("owner_mismatch_page_refs".to_string());
        }
        if boundary.object_lifecycle.missing_owner_block_refs > 0 {
            blockers.push("missing_owner_page_refs".to_string());
        }
        if boundary.object_lifecycle.reused_object_id_conflicts > 0 {
            blockers.push("reused_object_id_conflicts".to_string());
        }
        if interrupted_bucket_dump_install_count > 0 {
            blockers.push("interrupted_slot_dump_installs".to_string());
        }
        if !slab_integrity.integrity_ok
            && !blockers
                .iter()
                .any(|blocker| blocker == "storage_segment_integrity_failed")
        {
            blockers.push("storage_segment_integrity_failed".to_string());
        }
        if recovery.feature_block_layout.has_errors() {
            blockers.push("feature_block_layout_mismatch".to_string());
        }

        let mut warnings = Vec::new();
        if plan.dirty_bucket_count > 0 {
            warnings.push("dirty_slots_pending_dump".to_string());
        }
        if !plan.stale_block_slab_ids.is_empty() {
            warnings.push("stale_block_segments_pending_gc".to_string());
        }
        if !boundary.orphan_block_slab_ids.is_empty() {
            warnings.push("orphan_block_segments_pending_gc".to_string());
        }
        if policy
            .max_dirty_buckets
            .map(|limit| plan.dirty_bucket_count > limit)
            .unwrap_or(false)
        {
            blockers.push("dirty_slots_exceed_policy".to_string());
        }
        if policy
            .max_stale_block_slabs
            .map(|limit| plan.stale_block_slab_ids.len() > limit)
            .unwrap_or(false)
        {
            blockers.push("stale_block_segments_exceed_policy".to_string());
        }
        if policy
            .max_orphan_block_slabs
            .map(|limit| boundary.orphan_block_slab_ids.len() > limit)
            .unwrap_or(false)
        {
            blockers.push("orphan_block_segments_exceed_policy".to_string());
        }
        if policy
            .max_undumped_wal_records
            .map(|limit| undumped_wal_records > limit)
            .unwrap_or(false)
        {
            blockers.push("undumped_wal_records_exceed_policy".to_string());
        }
        if policy.block_on_warnings && !warnings.is_empty() {
            blockers.push("warnings_exceed_policy".to_string());
        }

        StorageProductionReadinessReport {
            shard_id,
            policy,
            production_ready: blockers.is_empty(),
            blockers,
            warnings,
            dirty_bucket_count: plan.dirty_bucket_count,
            stale_block_slab_count: plan.stale_block_slab_ids.len(),
            orphan_block_slab_count: boundary.orphan_block_slab_ids.len(),
            undumped_wal_records,
            corrupt_block_slab_count: boundary.corrupt_block_slab_ids.len(),
            unreadable_block_ref_count: recovery.unreadable_block_refs.len(),
            owner_mismatch_block_ref_count: boundary.owner_mismatch_block_refs.len(),
            missing_owner_block_ref_count: boundary.object_lifecycle.missing_owner_block_refs,
            reused_object_id_conflict_count: boundary.object_lifecycle.reused_object_id_conflicts,
            interrupted_bucket_dump_install_count,
            prepared_bucket_dump_install_count: boundary.prepared_bucket_dump_install_count,
            installed_bucket_dump_install_count: boundary.installed_bucket_dump_install_count,
            unknown_bucket_dump_install_count: boundary.unknown_bucket_dump_install_count,
            cache_memory_bytes: cache.memory_bytes,
            cache_disk_bytes: cache.disk_bytes,
            block_store_bytes_written: block_store.bytes_written,
            boundary,
            object_lifecycle: recovery.object_lifecycle,
            slab_integrity,
            log_compatibility,
            block_format_compatibility,
            feature_block_layout_mismatch_count: recovery.feature_block_layout.mismatch_count(),
            corrupt_feature_block_count: recovery
                .feature_block_layout
                .corrupt_packed_feature_blocks
                .len(),
            feature_block_layout: recovery.feature_block_layout,
        }
    }

    /// The log figures the maintenance round reads, with no walk of either log.
    ///
    /// `stats()` answers both of these from the piece headers and the accumulated counters, which
    /// is work proportional to the number of PIECES. `storage_log_compatibility_report` answers
    /// them too, and counts the records on the way -- which is work proportional to the log's
    /// BYTES, decoded. The pressure sites want only what is here, so this is what they ask for.
    ///
    /// Taken from the same `stats()` calls as the full report, so the two cannot drift about what
    /// the log holds.
    pub fn storage_log_pressure_report(&self, shard_id: ShardId) -> StorageLogPressureReport {
        // Not `stats`: that reads the active piece of each log back, record by record, to learn a
        // sequence the appenders already keep. This report is taken at the top of every round.
        let wal_stats = self.wal_store.stats_without_rescan(shard_id);
        // THE INDEX LOG IS READ WITHOUT FINISHING ITS QUEUE. Its flushed reads encode and write
        // every queued record under the stream lock before answering, so this gauge did the
        // writers' batch I/O, twice per call, and appenders waited behind it: 27 ms a call on
        // average over a long 100k-key run, 2.7 s at worst. A gauge needs the length the log
        // has, not the length it will have once the queue is written.
        StorageLogPressureReport {
            shard_id,
            wal_last_sequence: wal_stats.last_sequence,
            index_log_last_sequence: self.index_log_store.last_sequence_unflushed(shard_id),
            // What each log holds NOW, not what it has ever been handed. `bytes_written` is a
            // lifetime counter that no reclaim lowers, so reading it here made both figures --
            // and the pressure score they feed -- rise for ever on a shard whose logs are
            // truncated every round.
            wal_bytes: wal_stats.persistent_bytes,
            index_log_bytes: self.index_log_store.log_len_bytes_unflushed(shard_id),
        }
    }

    pub fn storage_log_compatibility_report(
        &self,
        shard_id: ShardId,
    ) -> StorageLogCompatibilityReport {
        let wal_stats = self.wal_store.stats(shard_id);
        let index_log_stats = self.index_log_store.stats(shard_id);
        // Counted, not collected -- the twin of the pair in the recovery report. This one is
        // reached through `storage_manager_pressure_snapshot`, so it is on the SAME maintenance
        // round as that pair: fixing only the other would have left every round still reading
        // both logs in full, from a second site.
        let wal_records = self.wal_store.record_count(shard_id).unwrap_or_default();
        let index_log_records = self
            .index_log_store
            .record_count(shard_id)
            .unwrap_or_default();
        StorageLogCompatibilityReport {
            shard_id,
            wal_format: "rust-protobuf-wal-v1".to_string(),
            index_log_format: "rust-jsonl-shard-index-v1".to_string(),
            compatibility_mode: "rust_native_migration_only".to_string(),
            migration_required: true,
            native_reader_supported: false,
            native_writer_supported: false,
            golden_conversion_required: true,
            rust_native_replay_safe: true,
            native_binary_compatible: false,
            wal_last_sequence: wal_stats.last_sequence,
            index_log_last_sequence: index_log_stats.last_sequence,
            wal_records,
            index_log_records,
            wal_bytes: wal_stats.persistent_bytes,
            index_log_bytes: self.index_log_store.log_len_bytes(shard_id),
            compatibility_gaps: vec![
                "compatibility mode is migration-only; direct mixed-format binary log serving is not supported"
                    .to_string(),
                "binary/protobuf index-log reader and writer are not implemented".to_string(),
                "golden log conversion/replay suite is required before migration".to_string(),
            ],
        }
    }

    pub fn storage_block_format_compatibility_report(
        &self,
        shard_id: ShardId,
    ) -> StorageBlockFormatCompatibilityReport {
        let stats = self.block_store.stats();
        let summary = self.block_store.slab_summary();
        StorageBlockFormatCompatibilityReport {
            shard_id,
            block_format: "rust-block-envelope-v6".to_string(),
            rust_envelope_version: 6,
            compatibility_mode: "rust_envelope_migration_only".to_string(),
            migration_required: true,
            native_block_header_reader_supported: false,
            native_block_header_writer_supported: false,
            golden_conversion_required: true,
            rust_native_read_safe: true,
            native_block_header_compatible: false,
            checksum_protected: true,
            object_ids_embedded: true,
            routing_buckets_embedded: true,
            compression_supported: true,
            active_slabs: summary.active_slabs,
            sealed_slabs: summary.sealed_slabs,
            delayed_destroy_slabs: summary.delayed_destroy_slabs,
            live_physical_bytes: summary.live_physical_bytes,
            reclaimable_physical_bytes: summary.reclaimable_physical_bytes,
            block_store_writes: stats.writes,
            block_store_bytes_written: stats.bytes_written,
            logical_bytes_written: stats.logical_bytes_written,
            compressed_records_written: stats.compressed_records_written,
            compatibility_gaps: vec![
                "compatibility mode is migration-only; direct mixed mixed-format block-header serving is not supported"
                    .to_string(),
                "binary protobuf page header reader and writer are not implemented".to_string(),
                "slot/block layout and block-id allocation are not byte-compatible".to_string(),
                "golden page conversion/replay suite is required before migration".to_string(),
            ],
        }
    }

    pub fn warm_cache_from_block_index(
        &self,
        shard_id: ShardId,
        selected_buckets: impl IntoIterator<Item = u32>,
    ) -> usize {
        self.storage_cache_warmup_report(shard_id, selected_buckets)
            .warmed_block_refs
    }

    pub fn storage_cache_warmup_report(
        &self,
        shard_id: ShardId,
        selected_buckets: impl IntoIterator<Item = u32>,
    ) -> StorageCacheWarmupReport {
        let selected_buckets = selected_buckets.into_iter().collect::<BTreeSet<_>>();
        let mut report = StorageCacheWarmupReport {
            shard_id,
            selected_buckets: selected_buckets.iter().copied().collect(),
            ..StorageCacheWarmupReport::default()
        };
        // THE ADDRESSES ARE CHOSEN UNDER THE GUARD; THE READS HAPPEN AFTER IT DROPS.
        //
        // This stage used to hold the shard-table READ guard across the whole loop below -- one
        // block-store read and one cache insert PER LIVE BLOCK, with no per-round budget of any
        // kind. A read guard admits other readers, so this looks cheap and is not: it excludes
        // every WRITER on the shard for as long as the I/O takes, which on a warm of the whole
        // shard is every block in the store. The rest of the maintenance round is among the
        // writers it blocks.
        //
        // Nothing in the loop needs the shard. `collect_live_block_entries` already MATERIALIZES
        // the whole set into a Vec, and after that the body touches only `entry.address` and
        // `entry.object_key`, both owned by the Vec; `routing_bucket_for_key` reads `infos`, a
        // different lock. So the guard was being held for the producer's sake and paid for by
        // the consumer.
        //
        // WHAT A STALE ADDRESS MAKES THIS DO. Between the walk and the read a writer can delete
        // the block this entry names. The consequence is bounded in both directions: a read that
        // no longer resolves returns Err and is counted as `failed_page_refs`, which the loop
        // already handles, and a block that IS read populates the cache under
        // `CacheKey::page_with_slot` -- keyed by slab id, offset and length, i.e. by the physical
        // location whose bytes do not change while the slab is live. The entry is a cached copy
        // of bytes that are still on disk, not a claim that the block is live, and nothing reads
        // the cache to decide what is live. This is a REPORT and a cache fill; it decides no
        // reclaim, so a stale answer costs at most one wasted cache slot.
        //
        // A WARM-UP IS A RUN OF CLIENT READS, AND FILLS ONLY THE BLOCK CACHE. Each block is read
        // through `read_block_cached`, so a block lands in the block cache by the one fill it has -- a
        // read that missed -- and never in the engine cache, which holds resident values only.
        // With no block cache there is nothing a read would leave behind, so nothing is read.
        let block_cache = self.block_store.block_cache().cloned();
        let store = self.block_store.store_id();
        let warm = |report: &mut StorageCacheWarmupReport, plan: Vec<(CacheKey, ElementEntry)>| {
            let Some(block_cache) = block_cache.as_ref() else { return };
            for (_, address) in plan {
                let key = crate::block_store::block_cache::BlockCache::key(
                    store,
                    shard_id,
                    address.block_slab_id(),
                    address.offset(),
                    address.length(),
                );
                if block_cache.contains(&key) {
                    report.already_cached_block_refs =
                        report.already_cached_block_refs.saturating_add(1);
                    report.warmed_block_refs = report.warmed_block_refs.saturating_add(1);
                } else if let Ok(bytes) = self.read_block_cached_counted(shard_id, &address) {
                    report.page_store_reads = report.page_store_reads.saturating_add(1);
                    report.block_store_reads = report.block_store_reads.saturating_add(1);
                    report.warmed_block_refs = report.warmed_block_refs.saturating_add(1);
                    report.warmed_bytes = report.warmed_bytes.saturating_add(bytes.len() as u64);
                } else {
                    report.failed_block_refs = report.failed_block_refs.saturating_add(1);
                }
            }
        };
        let plan = self.shards.with_state(shard_id, |shard| {
            let mut plan = Vec::new();
            let Some(shard) = shard else { return plan };
            for entry in collect_live_block_entries(shard) {
                let routing_bucket = self.routing_bucket_for_key(shard_id, &entry.object_key);
                // A log locator has no slab frame to admit into the block cache.
                if crate::wal_record::is_wal_resident(entry.address.block_slab_id())
                    || (!selected_buckets.is_empty() && !selected_buckets.contains(&routing_bucket))
                {
                    report.skipped_block_refs = report.skipped_block_refs.saturating_add(1);
                    continue;
                }
                report.considered_block_refs = report.considered_block_refs.saturating_add(1);
                let key = CacheKey::page_with_slot(
                    shard_id,
                    entry.address.block_slab_id(),
                    entry.address.offset(),
                    entry.address.length(),
                    Some(routing_bucket),
                );
                plan.push((key, entry.address));
            }
            // Positive control for the existing guard-scope fixture.
            if self.warm_cache_under_shard_guard.load(std::sync::atomic::Ordering::Relaxed) {
                warm(&mut report, std::mem::take(&mut plan));
            }
            plan
        });
        warm(&mut report, plan);
        report
    }

    pub fn storage_cache_inspection_report(
        &self,
        shard_id: ShardId,
    ) -> StorageCacheInspectionReport {
        STORAGE_CACHE_INSPECTION_LISTINGS.with(|cell| cell.set(cell.get().saturating_add(1)));
        let entries = self.cache.entries_for_shard(shard_id);
        STORAGE_CACHE_INSPECTION_LISTING_ENTRIES
            .with(|cell| cell.set(cell.get().saturating_add(entries.len() as u64)));
        let bucket_summaries = summarize_cache_buckets(&entries);
        StorageCacheInspectionReport {
            shard_id,
            stats: self.cache.stats(),
            entries,
            bucket_summaries: bucket_summaries.into_values().collect(),
        }
    }

    pub(super) fn storage_cache_summaries_for_buckets(
        &self,
        shard_id: ShardId,
        buckets: &BTreeSet<u32>,
    ) -> BTreeMap<u32, StorageCacheBucketSummary> {
        if buckets.is_empty() {
            return BTreeMap::new();
        }
        STORAGE_CACHE_INSPECTION_LISTINGS.with(|cell| cell.set(cell.get().saturating_add(1)));
        let entries = self.cache.entries_for_shard_matching(shard_id, |key| {
            key.selector.strip_prefix("slot-").and_then(|suffix| suffix.split(':').next())
                .and_then(|slot| slot.parse::<u32>().ok())
                .is_some_and(|slot| buckets.contains(&slot))
        });
        STORAGE_CACHE_INSPECTION_LISTING_ENTRIES
            .with(|cell| cell.set(cell.get().saturating_add(entries.len() as u64)));
        summarize_cache_buckets(&entries)
    }

    pub fn invalidate_storage_cache_bucket(
        &self,
        request: StorageCacheInvalidateBucketRequest,
    ) -> Result<CacheGcReport, Status> {
        self.cache
            .invalidate_slot(request.shard_id, request.routing_bucket)
            .map_err(|err| Status::error("cache_slot_invalidation_failed", err.to_string()))
    }

    /// The boundary report, checking EVERY live block for readability.
    ///
    /// What the diagnostic endpoint and the harnesses want: the whole store looked at. The
    /// maintenance cycle calls the sampled form instead -- see
    /// `storage_recovery_report_without_boundary_sampled` for why.
    pub fn storage_recovery_boundary_report(
        &self,
        shard_id: ShardId,
    ) -> StorageRecoveryBoundaryReport {
        self.storage_recovery_boundary_report_sampled(shard_id, 0)
    }

    /// The same report, reading at most `readable_probe_limit` live blocks. 0 means no bound.
    pub fn storage_recovery_boundary_report_sampled(
        &self,
        shard_id: ShardId,
        readable_probe_limit: usize,
    ) -> StorageRecoveryBoundaryReport {
        // THE DUMPED FRONTIER IS THE ONE THE DUMP RECORDS IN THE INDEX LOG: `(wal, index_log)`,
        // durable across a reopen. 0 when no dump has been recorded, or the log cannot be read --
        // the same answer a shard that never dumped gives, so undumped is then the whole WAL.
        let (latest_dump_wal_sequence, latest_dump_index_log_sequence) = self
            .index_log_store
            .dumped_wal_sequence(shard_id)
            .ok()
            .flatten()
            .unwrap_or((0, 0));
        let latest_safe_wal_sequence = self.wal_store.stats(shard_id).last_sequence;
        let latest_safe_index_log_sequence = self.index_log_store.stats(shard_id).last_sequence;
        let live_block_slab_ids = self
            .live_block_slab_ids(shard_id)
            .into_iter()
            .collect::<BTreeSet<_>>();
        let all_slab_ids = self
            .block_store
            .slab_ids()
            .unwrap_or_default()
            .into_iter()
            .collect::<BTreeSet<_>>();
        let orphan_block_slab_ids = all_slab_ids
            .difference(&live_block_slab_ids)
            .copied()
            .collect::<Vec<_>>();
        // A dump clears the flag of every bucket it captures, so a dirty bucket is exactly one the
        // newest dump does not cover; no bucket list is carried beside the frontier.
        let latest_dump_buckets = BTreeSet::new();
        // WHICH BUCKETS THE NEWEST DUMP DOES NOT COVER: a dirty-BUCKET question, so it is asked of
        // the bucket's own flag rather than derived from a count of dirty OBJECTS. See
        // `dirty_bucket_nodes`. A bucket with no node reads the same either way, because the set
        // loop contributes no count to one.
        let missing_dump_bucket_ids =
            self.recovery_missing_dump_bucket_ids(shard_id, &latest_dump_buckets);
        let interrupted_bucket_dump_installs = self.interrupted_bucket_dump_installs(shard_id);
        let (
            prepared_bucket_dump_install_count,
            installed_bucket_dump_install_count,
            unknown_bucket_dump_install_count,
        ) = bucket_dump_install_phase_counts(&interrupted_bucket_dump_installs);
        let recovery =
            self.storage_recovery_report_without_boundary_sampled(shard_id, readable_probe_limit);
        let corrupt_block_slab_ids = recovery
            .block_slab_reports
            .iter()
            .filter(|report| report.has_corruption)
            .map(|report| report.block_slab_id)
            .collect::<Vec<_>>();
        let unreadable_block_bytes = recovery
            .unreadable_block_refs
            .iter()
            .map(|error| error.length)
            .sum();
        let object_lifecycle = recovery.object_lifecycle.clone();
        StorageRecoveryBoundaryReport {
            shard_id,
            latest_safe_wal_sequence,
            latest_safe_index_log_sequence,
            latest_dump_wal_sequence,
            latest_dump_index_log_sequence,
            selected_replay_wal_sequence: latest_dump_wal_sequence.min(latest_safe_wal_sequence),
            selected_replay_index_log_sequence: latest_dump_index_log_sequence
                .min(latest_safe_index_log_sequence),
            orphan_block_slab_ids,
            missing_dump_bucket_ids,
            stale_index_block_refs: recovery.unreadable_block_refs,
            interrupted_bucket_dump_installs,
            prepared_bucket_dump_install_count,
            installed_bucket_dump_install_count,
            unknown_bucket_dump_install_count,
            owner_mismatch_block_refs: recovery.owner_mismatch_block_refs,
            missing_owner_block_refs: recovery.missing_owner_block_refs,
            object_lifecycle,
            corrupt_block_slab_ids,
            unreadable_block_bytes,
        }
    }

    fn recovery_missing_dump_bucket_ids(
        &self,
        shard_id: ShardId,
        latest_dump_buckets: &BTreeSet<u32>,
    ) -> Vec<u32> {
        self.shards.with_state(shard_id, |shard| {
            let Some(shard) = shard else { return Vec::new() };
            // Dirty nodes always receive summaries, including nodes without live blocks.
            shard.bucket_index.bucket_map.dirty_buckets()
                .difference(latest_dump_buckets).copied().collect()
        })
    }
}

/// Full or selected-bucket cache inspection calls made on this thread.
///
/// WHY THIS IS COUNTED AND NOT TIMED. The listing is `MultiLayerCache::entries_for_shard`, which
/// materialises and SORTS one entry per cached record for the shard and falls through to a
/// filesystem `metadata()` for every entry the disk index does not hold. So its cost is a function
/// of the shard's cache occupancy, and a COUNT of listings is the load-independent way to say
/// whether a round paid it. A wall-clock figure on this box moves with whatever else is building.
///
/// WHY THREAD-LOCAL AND NOT A GLOBAL ATOMIC. The guard that reads this asserts a count of ZERO, and
/// a process-global counter cannot attribute a zero across concurrent `#[test]`s: any other test
/// taking an inspection report between the reset and the read would add to it, so a correct tree
/// would fail whenever `cargo test` was run without `--test-threads=1`. A thread-local cell counts
/// only the work the reading thread did. The cost of that choice is that a listing made on ANOTHER
/// thread is invisible, which could make a zero vacuous -- so the guard carries a positive arm that
/// drives a listing through the same round on the same thread and asserts the counter SEES it,
/// rather than trusting that it would.
thread_local! {
    static STORAGE_CACHE_INSPECTION_LISTINGS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Entries those listings RETURNED, the upper bound on their `metadata()` syscalls.
    static STORAGE_CACHE_INSPECTION_LISTING_ENTRIES: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

/// Full or selected-bucket cache listings ON THIS THREAD since the last reset.
pub fn storage_cache_inspection_listings() -> u64 {
    STORAGE_CACHE_INSPECTION_LISTINGS.with(|cell| cell.get())
}

/// Entries returned by those listings on this thread since the last reset.
pub fn storage_cache_inspection_listing_entries() -> u64 {
    STORAGE_CACHE_INSPECTION_LISTING_ENTRIES.with(|cell| cell.get())
}

/// Reset both listing counters for this thread. Pairs with the two accessors above.
pub fn reset_storage_cache_inspection_listings() {
    STORAGE_CACHE_INSPECTION_LISTINGS.with(|cell| cell.set(0));
    STORAGE_CACHE_INSPECTION_LISTING_ENTRIES.with(|cell| cell.set(0));
}

#[cfg(test)]
#[path = "recovery_dirty_bucket_tests.rs"]
mod recovery_dirty_bucket_tests;

#[cfg(test)]
#[path = "selected_cache_inspection_tests.rs"]
mod selected_cache_inspection_tests;

#[cfg(test)]
#[path = "readiness_selected_owner_tests.rs"]
mod readiness_selected_owner_tests;
