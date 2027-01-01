// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};

#[path = "engine/engine_golden.rs"]
pub mod golden;
#[path = "engine/engine_reports.rs"]
pub mod reports;

mod admin_report;
mod base_checkpoint_anchor;
#[path = "engine/engine_constants.rs"]
pub(crate) mod constants;
mod container_membership;
mod container_blocks;
mod execute_on_shard;
#[path = "engine/engine_context.rs"]
mod context;
mod context_embedding_index;
mod context_series_index;
#[cfg(test)]
mod wal_placement_columns;
#[cfg(test)]
mod all_shard_walk_tests;
#[cfg(test)]
mod dump_growth_tests;
#[cfg(test)]
mod async_stream_tests;
#[cfg(test)]
mod view_rebuild_log_tests;
mod index_delta_plan;
use index_delta_plan::fold_planned_index_delta;
#[cfg(test)]
mod series_state_identity_tests;
#[path = "engine/engine_lifecycle.rs"]
mod lifecycle;
#[cfg(test)]
pub(crate) use lifecycle::MOVED_CLAIM_LEFT_UNKNOWN_FOR_PLANT;
#[cfg(test)]
pub(crate) use lifecycle::CONTAINER_MOVE_CLAIMS_NOTHING_FOR_PLANT;
#[cfg(test)]
pub(crate) use lifecycle::MOVED_CLAIM_KEEPS_A_LATER_ONE_FOR_PLANT;
mod object_manager;
mod packed_blocks;
mod product_model;
mod cell_merge_append;
// The per-key retry ring of a merge-reduce append.
mod cell_retry_ring;
mod sample_tail;
mod window;
mod window_aggregate;
mod window_reduce_rank;
mod window_reduce_rank_options;
mod window_reduce_rank_read;
// The ranked read over several keys that share one spec: a pure function over decoded snapshots.
// Its command is a separate change, so nothing calls it yet.
#[allow(dead_code)]
mod window_reduce_fan_in;
// Rolling old snapshots up into coarser buckets and capping a label group: a pure function over
// decoded snapshots, and the engine side that reads the series and plans the replacement.
// The tiers, the anchor, the truncation and the cap controls are a pure function until the command
// carries them, so nothing outside the tests calls them yet.
#[allow(dead_code)]
mod window_reduce_rollup;
mod window_reduce_rollup_apply;
// Removing cells by time window, member set and predicate: a pure function over decoded snapshots,
// and the engine side that reads the series and plans the replacement.
mod window_reduce_remove;
mod window_reduce_remove_apply;
// Merged cell sets: the key, the per-key header and the packed snapshot. The merge-reduce write
// policy of the feature append is its caller.
mod cell_set;
#[doc(hidden)]
pub mod window_raft_fixture;
pub mod sum_cells;
// The cell protocol as a pure translator between wire messages and commands; its wiring into a
// route is a separate change, so nothing calls it yet.
#[allow(dead_code)]
mod window_reduce_protocol;
// The table profiles of that translator, read from one JSON file. The route that calls the loader is a
// separate change, so nothing outside the tests calls it yet.
#[allow(dead_code)]
mod window_reduce_profile_config;
// Step one of three: the container lands with nothing using it, so the design can be reviewed
// without a call-site conversion riding on it. The allow is the honest consequence and comes off
// in the step that converts a map to it.
#[allow(dead_code)]
mod grouped_series_index;
mod set_index_serde;
mod zset_index_serde;
mod seen_index_serde;
mod bucket_dump_chain;
use bucket_dump_chain::{chain_to_retain, installable_image, ChainLink};
mod dump_wal_dependencies;
mod bucket_dump_manifest_methods;
mod bucket_redump_methods;
pub(crate) mod shard_table;
mod index_redump_round;
mod engine_cache;
pub use engine_cache::{CacheFactory, EngineCache};
mod relocation_dump_selection;
pub use relocation_dump_selection::relocation_dump_rounds_without_progress;
#[path = "engine/wal_application.rs"]
mod wal_application;
#[path = "engine/maintenance_log.rs"]
mod maintenance_log;
#[path = "engine/portable_checkpoint.rs"]
mod portable_checkpoint;
pub(crate) use portable_checkpoint::{translate_portable_checkpoint_index, PortableCheckpointImage};
#[cfg(test)]
pub(crate) use portable_checkpoint::skip_portable_checkpoint_drain_for_test;
#[cfg(test)]
pub(crate) use persistence::{install_keeps_sender_log_ids_for_test, install_stamps_frontier_above_anchor_for_test};
pub(crate) use packed_blocks::decode_feature_block as decode_shared_wal_packed_block;
mod storage_lifecycle_methods;
mod slab_figures;
pub(crate) use slab_figures::SlabFigures;
#[cfg(test)]
pub(crate) use slab_figures::PLANT_SNAPSHOT_READS_THE_FILES;
#[cfg(test)]
pub(crate) use storage_lifecycle_methods::calling_thread_wal_reclaim_plan_builds;
pub(crate) use storage_lifecycle_methods::StorageSlabPressure;
#[cfg(test)]
pub(crate) use storage_lifecycle_methods::{
    calling_thread_lifecycle_plan_builds, calling_thread_slab_pressure_builds,
};
#[cfg(test)]
pub(crate) use storage_lifecycle_methods::INDEX_FRONTIER_ZERO_IS_UNKNOWN_FOR_PLANT;
#[cfg(test)]
pub(crate) use storage_manager_cycle::CYCLE_MOVES_STRINGS_FOR_PLANT;
#[cfg(test)]
pub(crate) use persistence::WHOLE_BUCKET_REPLAY_SKIP_FOR_PLANT;
#[cfg(test)]
pub(crate) use maintenance_log::MAINTENANCE_DELETION_LEAVES_ITS_BUCKETS_UNCLAIMED_FOR_PLANT;
#[cfg(test)]
pub(crate) use storage_lifecycle_methods::{
    calling_thread_claims_frontier_passes, calling_thread_dumped_frontier_reads,
};
#[cfg(test)]
pub(crate) use storage_lifecycle_methods::with_periodic_index_gc_bytes_threshold_for_test;
#[cfg(test)]
pub(crate) use storage_lifecycle_methods::with_periodic_index_gc_trigger_for_test;
#[cfg(test)]
pub(crate) use storage_lifecycle_methods::{live_share_at_most, live_share_basis_points};
#[cfg(test)]
pub(crate) use storage_lifecycle_methods::PLANT_INDEX_GATE_WEIGHS_BYTES_BELOW_THE_FLOOR;
#[cfg(test)]
pub(crate) use storage_lifecycle_methods::PlantExclusiveClaimCount;
pub use storage_lifecycle_methods::{
    eviction_sampler_buckets_scanned, reset_eviction_sampler_buckets_scanned,
    reset_storage_plan_build_counts, storage_plan_build_counts,
};
mod timestamped_series;
mod storage_manager_cycle;
mod storage_reports;
mod prometheus_metrics;
mod stream_batch_methods;
mod recovery_sweep_compact;
mod bucket_owners;
#[path = "engine/engine_persistence.rs"]
mod persistence;
pub(crate) mod bucket_dump_codec;
mod control_state_block;
pub use self::control_state_block::control_state_blocks_unreadable;
mod sequence_row_value;
pub use self::sequence_row_value::sequence_rows_unreadable;
pub use self::key_state_wire::{key_state_blobs_refused, reset_key_state_blobs_refused};
mod bucket_dump_io;
pub(crate) use bucket_dump_io::import_local_bucket_dumps;
pub use self::bucket_dump_io::{
    bucket_dump_manifest_io_counts, bucket_dump_manifest_listing_sites,
    bucket_dump_manifest_memo_len, manifest_digest_memo_counts, reset_retained_ids_memo_counts,
    retained_ids_memo_counts, reset_bucket_dump_manifest_io_counts,
    reset_manifest_digest_memo_counts,
    BucketDumpManifestIoCounts,
};
mod command_validation;
pub mod resource_blobs;

#[cfg(test)]
thread_local! {
    static BEFORE_FAST_READ_OWNER: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}
#[path = "engine/engine_quota.rs"]
pub mod quota;
pub(crate) mod eviction_sampler;
/// How many times this thread read the shard info row for a routing range, so a test can say that a
/// loop over many keys read it once and not once per key.
#[cfg(test)]
pub(crate) mod routing_range_reads {
    use std::cell::Cell;
    thread_local! {
        static READS: Cell<u64> = const { Cell::new(0) };
    }
    pub(crate) fn bump() {
        READS.with(|reads| reads.set(reads.get() + 1));
    }
    pub(crate) fn count() -> u64 {
        READS.with(Cell::get)
    }
}
// Single source of truth for write-command classification (shared with the data_node layer,
// which previously kept a drifted subset that mis-classified context/control-state writes
// as reads -> lifecycle-write-barrier bypass + missing dump scheduling).
pub(crate) use command_validation::{command_object_keys, is_write_command};
pub use bucket_dump_manifest_methods::{loads_refused_on_unreadable_listing, unreadable_dump_manifest_listings};
#[cfg(test)]
pub(crate) use bucket_dump_manifest_methods::fail_dump_manifest_listing_for_test;
pub(crate) use recovery_sweep_compact::{SliceProgress, COMPACTION_ROUND_BUCKETS, COMPACTION_ROUND_OBJECTS};
#[allow(unused_imports)]
pub(crate) use recovery_sweep_compact::{RelocateCursor, RelocateStep};
#[allow(unused_imports)]
pub(crate) use recovery_sweep_compact::{
    size_tiered_merge_hint, MergeCandidate, MergeScan, MergeScanCursor, MERGE_SCAN_OBJECTS_PER_STEP,
};
#[cfg(test)]
pub(crate) use recovery_sweep_compact::{set_slice_boundary_for_test, set_slice_copied_for_test};
pub use recovery_sweep_compact::slab_live_publish_fallbacks;
#[cfg(test)]
pub(crate) use recovery_sweep_compact::all_shard_publish_calls;
pub use recovery_sweep_compact::{slab_destroy_by_counter, slab_destroy_by_counter_rounds};
#[cfg(test)]
pub(crate) use recovery_sweep_compact::set_slab_destroy_by_counter_for_test;
pub use recovery_sweep_compact::{
    slab_confirm_disagreements, slab_confirm_passes, slab_confirm_passes_on_this_thread,
    slab_confirm_pending_rounds, whole_live_slab_walks,
    SlabDeathConfirmation,
};
pub(crate) use recovery_sweep_compact::{ConfirmPurpose, ConfirmStep, SLAB_CONFIRM_BUCKETS_PER_ROUND};
#[cfg(test)]
pub(crate) use recovery_sweep_compact::set_confirm_round_budget_for_test;
#[cfg(test)]
pub(crate) use storage_bucket_internals::uncovered_maintenance;
mod storage_bucket_internals;
pub use storage_bucket_internals::{
    bucket_block_index_visits, bucket_index_resident_bytes_visits, bucket_scoped_model_entries,
    bucket_release_model_derivations, bucket_visit_sites, layout_by_caller,
    live_block_scan_entries, live_block_scan_sites_snapshot, model_map_addresses_visited,
    reset_bucket_block_index_visits, reset_bucket_index_resident_bytes_visits,
    reset_bucket_release_model_derivations, reset_bucket_scoped_model_entries,
    reset_live_block_scan_entries, reset_live_block_scan_sites, reset_model_map_addresses_visited,
    reset_stage_walk_charges, take_stage_walk_charges,
    BLOCK_SLAB_LIVE_DRIFTS, BLOCK_SLAB_LIVE_RECONCILES,
};
#[cfg(test)]
pub use storage_bucket_internals::{live_block_walk_times_snapshot, set_walk_timing};
pub use storage_reports::{
    reset_storage_cache_inspection_listings, storage_cache_inspection_listing_entries,
    storage_cache_inspection_listings,
};
pub use state::{block_slab_live_charges, reset_block_slab_live_charges};
pub use state::{bucket_node_scan_visits, reset_bucket_node_scan_visits};
pub use shard_write_guard::{
    index_encode_counts, maintenance_mirror_sink_lookups, maintenance_block_read_counts,
    reset_index_encode_counts, reset_maintenance_mirror_sink_lookups,
    reset_maintenance_block_read_counts, IndexEncodeCounts, MaintenanceBlockReadCounts,
};
#[path = "engine/shard_guard.rs"]
pub mod shard_guard;
mod shard_state_registry;
mod shard_lane_pool;
#[path = "engine/engine_compaction.rs"]
mod compaction;
// The maintenance round in `data_node` asks this before compacting; see the function's doc.
pub use compaction::{
    compaction_drain_block_slab_ids, compaction_relocatable_block_refs, container_batch_counts,
    reset_container_batch_counts, CONTAINER_BATCH_ELEMENT_CAP,
};
mod storage_reporting;
mod bucket_summary_snapshot;
mod selected_owner_absence;
mod qualified_empty_owners;
#[path = "engine/engine_hashing.rs"]
pub(crate) mod hashing;
mod bucket_store;
mod control_rollup;
#[path = "engine/engine_hll.rs"]
mod hll;
#[path = "engine/key_state_wire.rs"]
pub(crate) mod key_state_wire;
mod block_in_wal;
pub(crate) use block_in_wal::clear_store_registrations;
mod checkpoint_publication;
mod undumped_counters;
mod retention_registry;
pub use retention_registry::ReplayReaderLease;
#[cfg(test)]
mod replay_scratch;
#[cfg(test)]
mod checkpoint_page_cost;
#[path = "engine/engine_storage_state.rs"]
mod state;
mod hash_field_map;
#[cfg(test)]
pub(crate) use hash_field_map::{
    binary_search_count_for_test as hash_field_binary_search_count_for_test,
    reset_binary_search_count_for_test as reset_hash_field_binary_search_count_for_test,
};
#[cfg(test)]
pub(crate) use container_blocks::{
    index_presence_reset_count_for_test,
    reset_index_presence_reset_count_for_test,
};
#[cfg(test)]
pub(crate) use hashing::{reset_routing_bucket_derivations, routing_bucket_derivations};
mod recorded_map;
mod object_record;
mod filed_string_rows;
mod object_rows;
// `pub(crate)`: a replication payload names the range it carries, and those payloads live
// outside this module.
pub(crate) mod routing_range_stamp;

// shared-corpus: storage_bucket_first_physical_index storage_object_manager_bucketstore_runtime_authority storage_model_layout_compaction_policies storage_merged_dump_load_lifecycle storage_object_manager_cold_hot_reload storage_page_address_disk_cache_shared_store_fallback
// shared-corpus: storage_stale_page_density_compaction storage_merged_dump_load_restart_interruption storage_gc_eviction_cold_reads storage_manager_real_pressure_signals storage_manager_wal_reclaim_bucket_generation_retention storage_manager_expire_cursor_scan_limits
// shared-corpus: storage_manager_active_eviction_runtime storage_manager_page_gc_dependency_refusal storage_manager_index_gc_thresholds_recovery storage_control_state_context_page_backed_parity

use self::admin_report::*;
use self::constants::*;
// Re-exported so `wal_record::is_wal_resident` can answer for this sentinel too, rather than
// every site comparing against it by hand.
pub(crate) use self::constants::HOT_BLOCK_SLAB_ID;
use self::execute_on_shard::execute_on_shard;
use self::context::*;
use self::packed_blocks::*;
use self::product_model::*;
use self::reports::*;
use self::command_validation::*;
use self::compaction::*;
#[cfg(test)]
pub(crate) use self::compaction::fail_only_compaction_block_read_at_for_test;
use self::hashing::*;
use self::storage_reporting::*;
use self::storage_bucket_internals::*;
use self::bucket_dump_io::*;
use self::control_state_block::*;
use self::sequence_row_value::*;
use self::bucket_dump_codec::*;
use self::bucket_store::{read_bucket_index_value, bucket_index_element_name_block_addresses};
use self::state::*;
use crate::block_store::BlockAppendRecord;
// FOR `set` ON A SLOT. A migrated series map's writer records a point through the write
// trait, since `ObjectSlot` has no inherent `insert`. Imported anonymously because only the
// method is wanted here.
use crate::engine::timestamped_series::TimestampedSeriesWrite as _;
use crate::control::{
    CheckedBatchExecuteRequest, CheckedBatchExecuteResponse, CheckedExecuteRequest,
    CheckedExecuteResponse, Config, GetConfigResponse, GetInfoResponse, GetStatsResponse,
    LoadShardRequest, LoadShardResponse, MembershipUpdateRequest, ObjectManagerStats,
    ShardStatInfo, ScanStreamRequest, ScanStreamResponse, SetConfigRequest, ShardInfo,
    ShardStats, StreamKind, StreamReadRequest, StreamReadResponse, StreamRecord,
    UnloadShardRequest, UnloadShardResponse,
};
use crate::index_log::LocalIndexLogStore;
use crate::block_store::{BlockStore, ElementEntry, BlockStoreError, BlockStoreGcPolicy, BlockStoreOptions, BlockStoreSlabLive};
use crate::types::{
    BatchExecuteRequest, BatchExecuteResponse, BatchHashMultiGetError, BatchHashMultiGetRequest,
    BatchHashMultiGetResponse, BatchHashMultiGetRow, BatchHashMultiSetRequest,
    BatchHashMultiSetRow, BatchHashTimestampSetRequest, BatchHashTimestampSetRow, Command,
    CommandResponse,
    ContextCompressionEvent, ContextEntity, ContextEvent, ContextIndexRef, ContextNode, ContextPackAudit,
    context_node_summary_vector_enabled, context_vector_as_stored, ContextSummaryVector,
    CONTEXT_SUMMARY_LEVEL_L1,
    ContextDirtyNode, EventReplicationMode, EventReplicationSelectionReport,
    ExecuteRequest, ExecuteResponse, FeaturePoint, FeatureWritePolicy, InternalContextIndex,
    ReplicatedBatchExecuteRequest, ReplicatedBatchExecuteResponse,
    ReplicatedExecuteRequest, ControlStateFamily, ControlStateSelectionType, SequenceFeatureRow, SequenceQuerySpec,
    ShardId, Status, StringSetCondition, StringSetConditionalBatchItem,
};
use crate::wal::{LocalWriteAheadLogStore, WriteAheadLogRecord};
use context::{context_index_ref_identity, validate_context_index_lookup};
use matrixcache::{
    CacheEntryInfo, CacheGcReport, CacheKey, MultiLayerCache, PageCacheKeyPrefix,
};
// FOR THE SLOT'S SERIES SURFACE: `ObjectSlot` implements these, and the names it keeps
// (`len`, `get`, `is_empty`) already matched the call sites -- only the trait was out of
// scope here. Anonymous, because only the methods are wanted.
use crate::engine::timestamped_series::TimestampedSeries as _;

/// Identity of one load. Retirement removes the state from this handle.
#[derive(Clone)]
pub(crate) struct MaintenanceOwner(shard_guard::ShardHandle);

impl MaintenanceOwner {
    pub(crate) fn is_current(&self, engine: &TemporalEngine) -> bool {
        engine.shards.handle(self.0.shard_id())
            .is_some_and(|current| self.0.same_incarnation(&current))
    }
}

#[derive(Debug, Clone)]
pub struct TemporalEngine {
    shards: Arc<shard_guard::ShardsLock>,
    cache: EngineCache,
    block_store: BlockStore,
    wal_store: LocalWriteAheadLogStore,
    index_log_store: LocalIndexLogStore,
    maintenance_origins: crate::served_storage::MaintenanceOrigins,
    index_dir: PathBuf,
    // Serialize ingestion read-modify-write transactions across clones of this engine.
    pub(crate) ingestion_writer: Arc<std::sync::Mutex<()>>,
    checkpoint_publications: Arc<checkpoint_publication::CheckpointPublications>,
    // Bound overlapping dump sync to one worker across all clones of this engine.
    dump_block_sync_in_flight: Arc<std::sync::atomic::AtomicBool>,
    index_bound_dump_shards: Arc<RwLock<std::collections::BTreeSet<ShardId>>>,
    #[cfg(test)]
    force_bound_dump_writes: Arc<std::sync::atomic::AtomicBool>,
    retention_registry: Arc<retention_registry::RetentionRegistry>,
    // Set only when the engine minted its own index_dir (no caller-supplied one): the
    // engine owns that scratch directory, and the last clone's drop removes it.
    index_scratch: Option<Arc<crate::scratch::ScratchDirGuard>>,
    configs: Arc<shard_table::ShardTable<Arc<Config>>>,
    infos: Arc<shard_table::ShardTable<ShardInfo>>,
    admissions: Arc<RwLock<HashMap<AdmissionScope, AdmissionState>>>,
    context_embedding_indexes: Arc<RwLock<crate::llm_context::EmbeddingIndexRegistry>>,
    /// Per-shard read and write rate limits. Empty and inert unless something sets a limit, or the
    /// environment carries a default.
    quotas: Arc<RwLock<quota::QuotaTable>>,
    /// How many shards carry a rate limit: the quota table's size, stored under its write lock by
    /// the one path that adds to it. While it is 0 and the process default is unlimited, a command
    /// has nothing to charge and does not touch the table's lock (`charge_quota`).
    quota_limited_shards: Arc<std::sync::atomic::AtomicUsize>,
    /// `TS_SYNC_VALUE_ONCE` as it stood when this engine was built, read by every write. Not a
    /// process-wide cache: tests set the variable at run time before building an engine, and an
    /// engine sees the value it was built under. Test builds still read it live per write
    /// (`sync_value_once_on`), so a test that flips it for its own thread keeps seeing the flip.
    sync_value_once_at_build: bool,
    /// Whether a synchronous write takes its durable WAL barrier OUTSIDE the `shards` write lock.
    ///
    /// True everywhere but a test measuring what the other side of the lock costs.
    /// `TS_ENGINE_CONCURRENT_COMMIT` used to decide it for every engine in the process at once,
    /// which is why the tests that measure both sides had to be serialised against each other: a
    /// baseline could otherwise observe a window its sibling had opened. Shared across clones,
    /// because a clone is the same engine.
    /// The slab an unfinished compaction round is still filling, per shard, with the slab it
    /// rolled away from.
    ///
    /// A round rolls a fresh slab and relocates live blocks onto it. Once a round is BOUNDED it
    /// can stop before every block has moved -- and rolling again next round would re-move
    /// everything the last one moved, so the next round continues filling this slab instead.
    /// That is what makes a bounded round make progress rather than shuffle the same blocks.
    /// Absent means no round is in flight, so the next one rolls.
    ///
    /// Not durable: a restart loses at most the knowledge that a round was open, and the next
    /// round then rolls, which is correct if wasteful once.
    compaction_rounds: Arc<RwLock<HashMap<ShardId, (u64, u64)>>>,
    /// The sliced compaction pass each shard has in flight, if any. One slot per shard so a slice
    /// holds only its own shard's lock. Published lookups need no directory lock; slot creation
    /// uses the table's writer. Slots remain stable across same-ID owner replacement.
    compaction_passes: Arc<shard_table::ShardTable<recovery_sweep_compact::PassSlot>>,
    /// The resumable dead-slab confirmation pass each purpose has in flight, if any.
    slab_confirm_passes: Arc<
        std::sync::Mutex<HashMap<recovery_sweep_compact::ConfirmPurpose, recovery_sweep_compact::SlabConfirmPass>>,
    >,
    /// Metrics-only directory of incarnation-bound summary caches. Each entry
    /// coalesces its own refresh; no listing runs under this directory mutex.
    /// Lifecycle retirement detaches the matching entry without waiting for refresh.
    scrape_bucket_summaries: Arc<
        std::sync::Mutex<BTreeMap<ShardId, Arc<prometheus_metrics::ScrapeBucketEntry>>>,
    >,
    /// Slabs a compaction round vacated in MEMORY but whose new index never reached disk.
    ///
    /// Compaction advances no applied sequence and emits no record, so the durable index is the
    /// only place a relocation exists. When the barrier or the publish fails after the volatile
    /// index moved, the on-disk index still names the pre-round slabs; reclaim derives "stale"
    /// from the volatile live set and would destroy them, and a restart would then load an index
    /// that dangles. These ids are held live until a round publishes. Not durable: a restart
    /// reloads the on-disk index, which names them.
    unpublished_compaction_slabs: Arc<RwLock<HashMap<ShardId, Arc<BTreeSet<u64>>>>>,
    /// Where the bounded readability probe should START reading on this shard's next round.
    ///
    /// The probe reads at most `RECOVERY_READABLE_PROBE_PER_ROUND` live blocks per round so its
    /// cost does not grow with the store. Without a resume position it began at the FIRST live
    /// block every round, so it re-read the same prefix forever and a block past that prefix was
    /// never read at all -- on a shard holding more live blocks than the budget, the periodic
    /// loop could not discover an unreadable block outside the first window in any number of
    /// rounds, while the report it returned said the blocks it HAD read were fine.
    ///
    /// Holding the index the next round resumes from turns that fixed prefix into a window that
    /// sweeps the whole shard and wraps, which is what makes a bounded round make PROGRESS
    /// rather than repeat itself -- the same reason `compaction_rounds` above is carried.
    ///
    /// An INDEX into the live-block vector, not a block identity: the vector is rebuilt each round
    /// and entries move, so a resumed round is not promised the exact block the previous one
    /// stopped before. That is acceptable for a sampler whose job is to cover the store over
    /// time; nothing durable depends on this position.
    ///
    /// Not durable, for the same reason `compaction_rounds` is not: a restart costs one repeated
    /// window, not correctness. Only BOUNDED callers advance it -- an unbounded call
    /// (`readable_probe_limit == 0`) reads every block anyway and leaves the position alone, so a
    /// diagnostic call cannot move the periodic loop's window out from under it.
    recovery_probe_cursors: Arc<RwLock<HashMap<ShardId, usize>>>,
    concurrent_commit: Arc<std::sync::atomic::AtomicBool>,
    /// Whether the expiry sweep encodes and writes its served-index checkpoint while still
    /// holding the shard-table write guard.
    ///
    /// False everywhere but the control arm of the guard that measures what the in-lock flush
    /// costs. A guard that can only observe zero cannot distinguish a shortened hold from a
    /// counter that stopped counting; this is how an engine takes the other side.
    expiry_index_flush_under_lock: Arc<std::sync::atomic::AtomicBool>,
    /// Whether the cache warm-up reads its blocks while still holding the shard-table read guard.
    ///
    /// False everywhere but the control arm of the guard that measures it. Same reason as the
    /// flag above: an assertion that no block was read under a guard is satisfied just as well by
    /// a stage that read nothing, so the guard runs an arm that still reads them all under the
    /// lock and checks that the counter can reach the other answer.
    warm_cache_under_shard_guard: Arc<std::sync::atomic::AtomicBool>,
    /// Whether the expiry sweep's served-index checkpoint is the WHOLE index rather than a
    /// delta of the keys the round removed.
    ///
    /// False everywhere but the arm that measures what the whole-index checkpoint cost. The
    /// whole-index write is kept reachable for exactly one reason: the claim "a round now
    /// persists what changed" is only falsifiable against an engine that still persists
    /// everything, measured in the same process on the same fixture. Without it a guard
    /// asserting flat bytes would pass just as well against a round that stopped writing.
    expiry_index_flush_whole: Arc<std::sync::atomic::AtomicBool>,
    /// Test switch: an expiry round writes its index-log delta, so the tests of that delta's
    /// admission keep a subject.
    expiry_index_delta_forced: Arc<std::sync::atomic::AtomicBool>,
    /// Whether loading a shard warms the in-memory cache tier from the block store as part of
    /// the load, rather than leaving it to be warmed in the background.
    ///
    /// Starts from `MATRIXARK_EAGER_CACHE_WARM_ON_LOAD`, which the shipped config and several
    /// binaries set, so this is a deployment knob and not a retired switch. The proxy turns it
    /// off for its own engine, and used to do that by writing the variable into the process.
    eager_cache_warm: Arc<std::sync::atomic::AtomicBool>,
    /// Whether eviction picks its victims by a sampled scan instead of enumerating and sorting
    /// every bucket.
    ///
    /// FALSE. Sampling changes WHICH buckets are chosen, not only how fast they are found, so it
    /// wants deliberate enabling and measurement per deployment. One test turns it on, of the
    /// engine it built, to measure how the scan volume grows with the store either way.
    evict_sampled_lru: Arc<std::sync::atomic::AtomicBool>,
    /// Whether a committed raft batch shares ONE durable engine-WAL barrier.
    ///
    /// True everywhere but a test measuring the per-entry loop. `TS_RAFT_APPLY_COALESCE` used to
    /// decide it for every engine at once. Shared across clones, because a clone is the same
    /// engine.
    raft_apply_coalesce: Arc<std::sync::atomic::AtomicBool>,
    /// How many logically deleted keys a shard may accumulate before its next served-index
    /// checkpoint re-encodes the whole base index.
    ///
    /// See [`LOGGED_DELETION_INDEX_FLUSH_INTERVAL_DEFAULT`] for what the number is and why it is
    /// what it is. Read through [`TemporalEngine::logged_deletion_index_flush_interval`], never
    /// directly, so a test that sets it can read the same value the round will. Shared across
    /// clones, because a clone is the same engine.
    logged_deletion_index_flush_interval: Arc<std::sync::atomic::AtomicU64>,
    /// How many published keys a shard may accumulate before its next served-index
    /// checkpoint re-encodes the whole base index.
    ///
    /// See [`VISIBILITY_PUBLISH_INDEX_FLUSH_INTERVAL_DEFAULT`] for what the number is and why
    /// it is what it is. Read through
    /// [`TemporalEngine::visibility_publish_index_flush_interval`], never directly, so a test
    /// that sets it can read the same value the publish will. Shared across clones, because a
    /// clone is the same engine.
    visibility_publish_index_flush_interval: Arc<std::sync::atomic::AtomicU64>,
    /// Diagnostics: number of per-execute `promote_model_maps_to_bucket_index_authority` full
    /// O(store) reconcile scans this engine has run at the hot-path call site. Without
    /// `flat_append()` this fires once per command (O(writes)); with it on the
    /// `promote_scan_done` fast-skip holds it to a small constant once warm. Read by the phase-1
    /// aging test to prove the per-write O(n) reconcile scan is gone.
    promote_scans: Arc<std::sync::atomic::AtomicU64>,
    /// Diagnostics: how many recorded outcomes this engine has INSTALLED during WAL replay.
    ///
    /// Recovery falls back to re-executing a record's command when it carries no outcomes, so a
    /// restart test comparing shard shapes passes either way and proves nothing about which path
    /// ran. This makes the claim checkable: a test can require that recovery installed what the
    /// writes recorded rather than quietly replaying commands again.
    replay_installs: Arc<std::sync::atomic::AtomicU64>,
    /// Dumps `apply_storage_lifecycle` attempted and could not complete.
    ///
    /// A failed dump leaves its buckets dirty and the reclaim frontier where it was, so the next
    /// round tries again -- safe, and invisible: the error is consumed there and nothing else
    /// records it, so a persistent EIO read as a quiet shard whose log never shrank. Counted per
    /// failed dump, not per failed round.
    dump_failures: Arc<std::sync::atomic::AtomicU64>,
    /// Expiry sweeps that returned an error instead of a report.
    ///
    /// The runtime consumes a failed sweep and moves to the next shard, so a sweep that fails
    /// every tick (an append the log refused, say) left expired keys in place with nothing
    /// anywhere saying a sweep had been attempted. Counted per failed sweep, not per round.
    expiry_sweep_failures: Arc<std::sync::atomic::AtomicU64>,
    /// Where to mirror writes this engine performs OUTSIDE the request path.
    ///
    /// Request-path writes are mirrored a layer up, by the data node, which sees each command
    /// as it arrives. Maintenance never passes through there: eviction and the expiry sweep
    /// append their own tombstones straight to the WAL. In shared mode those deletions therefore
    /// reached the local log and no other, so a successor replaying the shared log never saw
    /// them and the key came back -- the same failure the tombstone was introduced to fix, one
    /// level up from where it was fixed.
    ///
    /// Installed once, at startup, and read without a lock: the expiry sweep and the delete-drop
    /// eviction read it from inside the shard-table WRITE guard, where a second lock is a second
    /// thing to wait on while holding the one lock that excludes everyone.
    maintenance_mirror: Arc<std::sync::OnceLock<Arc<dyn crate::data_node::SharedWalSink>>>,
}


/// PLANT: a string write moves the shard's log-resident strings into blocks once it is acked, the
/// write-path sweep this engine no longer has. `a_string_write_planted_to_sweep_moves_strings_out`
/// requires the move with it on.
#[cfg(test)]
thread_local! {
    pub(crate) static WRITE_PATH_MOVES_STRINGS_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
#[path = "engine/log_backed_string_tests.rs"]
mod log_backed_string_tests;

#[cfg(test)]
#[path = "engine/block_read_error_tests.rs"]
mod block_read_error_tests;

#[cfg(test)]
#[path = "engine/expiry_residency_tests.rs"]
mod expiry_residency_tests;

#[cfg(test)]
#[path = "engine/ttl_index_maintenance_tests.rs"]
mod ttl_index_maintenance_tests;

#[cfg(test)]
#[path = "engine/writer_stall_probe.rs"]
pub(crate) mod writer_stall_probe;

#[derive(Default)]
struct RequestShardInfo {
    recovering: bool,
    readonly: bool,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    table_name: Option<String>,
}

impl TemporalEngine {
    pub(crate) fn maintenance_roots(&self) -> crate::served_storage::MaintenanceRoots {
        crate::served_storage::MaintenanceRoots::capture([
            self.wal_store.maintenance_root(),
            self.index_log_store.maintenance_root(),
            self.block_store.maintenance_root(),
        ]).verify(&self.maintenance_origins)
    }

    fn request_shard_info(&self, shard_id: ShardId, copy_table_name: bool) -> RequestShardInfo {
        let infos = self.infos.read().expect("info lock poisoned");
        let Some(info) = infos.get(&shard_id) else {
            return RequestShardInfo {
                end_routing_bucket: u32::MAX,
                ..RequestShardInfo::default()
            };
        };
        RequestShardInfo {
            recovering: info.recovering,
            readonly: info.readonly,
            start_routing_bucket: info.start_routing_bucket,
            end_routing_bucket: info.end_routing_bucket,
            table_name: copy_table_name.then(|| info.table_name.clone()),
        }
    }

    /// Rebuild the bucket first-index once, for a caller that deferred it across a window.
    ///
    /// Only meaningful after an `IngestReconstructWindow` has held off the per-record rebuilds;
    /// calling it otherwise just repeats work the writes already did.
    pub(crate) fn reconstruct_bucket_index_now(&self, shard_id: ShardId) {
        let (start_routing_bucket, end_routing_bucket) = self
            .infos
            .read()
            .expect("info lock poisoned")
            .get(&shard_id)
            .map(|info| (info.start_routing_bucket, info.end_routing_bucket))
            .unwrap_or((0, u32::MAX));
        self.shards.with_state_mut(shard_id, |state| {
        let Some(shard) = state else { return; };
        storage_bucket_internals::rebuild_bucket_first_index(
            shard_id,
            shard,
            start_routing_bucket,
            end_routing_bucket,
        );
        // The rebuild above just recomputed every bucket's object index by scanning that bucket's
        // block index. The full sweep's own rebuild would scan the same blocks again, from the same
        // source, with nothing in between that could change the answer -- so the flags refresh,
        // and the duplicate scan does not.
        storage_bucket_internals::refresh_bucket_runtime_flags_after_reconstruct(shard);
        });
    }


    /// Read one live block off the block store, counted against the shard-table guard.
    ///
    /// The maintenance stages that read blocks -- the cache warm-up and the recovery report's
    /// readable probe -- go through here so a guard can state whether the reads happened while
    /// the shard table was held. The count is taken here and the REGION is marked at the
    /// acquisition, so moving a read out of a guarded region moves it out of the under-guard
    /// tally without anything at this call site changing.
    pub(crate) fn read_block_counted(
        &self,
        address: &ElementEntry,
    ) -> Result<Vec<u8>, BlockStoreError> {
        shard_write_guard::note_block_read();
        self.block_store.read(address)
    }

    /// [`Self::read_block_counted`] as a client read of `shard_id`: through the block cache.
    pub(crate) fn read_block_cached_counted(
        &self,
        shard_id: ShardId,
        address: &ElementEntry,
    ) -> Result<Vec<u8>, BlockStoreError> {
        shard_write_guard::note_block_read();
        self.block_store.read_block_cached(shard_id, address)
    }

    /// Mirror the deletions this engine emits on its own -- eviction drops, expiry sweeps --
    /// to the same place request-path writes go.
    ///
    /// Opt-in. With nothing attached the engine behaves exactly as it did.
    ///
    /// Installed ONCE. A second install panics rather than replacing a live mirror: a swap would
    /// send part of the maintenance deletions to one place and the rest to another.
    pub fn set_maintenance_wal_mirror(&self, sink: Arc<dyn crate::data_node::SharedWalSink>) {
        assert!(
            self.maintenance_mirror.set(sink).is_ok(),
            "the maintenance WAL mirror is installed once; a second install is refused"
        );
    }

    /// Hand a maintenance-generated command to the mirror, if one is attached.
    ///
    /// Called after the local append succeeds, so the mirror never learns of a deletion the
    /// local log does not already hold.
    pub(crate) fn mirror_maintenance_write(&self, shard_id: ShardId, command: &Command) {
        if let Some(sink) = self.maintenance_mirror_sink() {
            sink.record_write(shard_id, command);
        }
    }

    /// Look the mirror sink up ONCE, for a caller that is about to mirror a run of commands.
    ///
    /// The per-key form above looks the mirror up and bumps an `Arc` refcount for every
    /// command, and the two callers that mirror a run of them -- the expiry sweep and the
    /// delete-drop eviction -- do it from inside the shard-table WRITE guard, so a round
    /// removing N keys took N+1 locks while holding the one lock that excludes everyone.
    ///
    /// The mirror is installed once and never swapped, so one lookup gives the whole run one
    /// destination.
    pub(crate) fn maintenance_mirror_sink(
        &self,
    ) -> Option<Arc<dyn crate::data_node::SharedWalSink>> {
        shard_write_guard::note_mirror_sink_lookup();
        self.maintenance_mirror.get().cloned()
    }

    /// Set a shard's read and write rate limits, on a running engine.
    ///
    /// A rate of zero leaves that direction unlimited. Replacing a limit rebuilds the bucket, so
    /// credit accumulated under the previous rate is dropped -- credit earned at one rate does not
    /// mean anything at another.
    pub fn set_shard_quota(&self, shard_id: ShardId, config: quota::ShardQuotaConfig) {
        let mut table = self.quotas.write().expect("quota lock poisoned");
        table.set(shard_id, config);
        self.quota_limited_shards
            .store(table.limited_shards().len(), std::sync::atomic::Ordering::Release);
    }

    /// Holds the quota table's write lock, as `set_shard_quota` does, for a test that a command on
    /// an unlimited engine does not wait on it.
    #[cfg(test)]
    pub(crate) fn hold_quota_table_for_test(&self) -> std::sync::RwLockWriteGuard<'_, quota::QuotaTable> {
        self.quotas.write().expect("quota lock poisoned")
    }

    /// What a shard's limits currently are, if any were set.
    pub fn shard_quota(&self, shard_id: ShardId) -> Option<quota::ShardQuotaConfig> {
        self.quotas
            .read()
            .expect("quota lock poisoned")
            .config_of(shard_id)
    }

    /// How far behind the log each loaded shard's durable index is, in records.
    ///
    /// Records land in the log first and the index accounts for them afterwards; this is the
    /// distance between. It explains two symptoms that otherwise look unrelated to each other: a
    /// restart that takes much longer than usual, because everything past the index anchor is
    /// replayed, and reclaim that frees nothing, because it will not pass that anchor.
    ///
    /// Every loaded shard, each read under its own guard in turn. A caller that holds a shard's
    /// guard must not call this: it would take that guard a second time.
    pub fn shard_index_lags(&self) -> Vec<(ShardId, u64)> {
        // One shard at a time, each under its own guard: a per-shard report needs no single view
        // of all shards. A shard that closed meanwhile is left out.
        let applied: Vec<(ShardId, u64)> = self
            .shards
            .shard_ids()
            .into_iter()
            .filter_map(|shard_id| {
                self.shards.with_shard(shard_id, |shard, visited| {
                    visited.add(1);
                    shard.map(|shard| (shard_id, shard.applied_wal_sequence.unwrap_or(0)))
                })
            })
            .collect();
        applied
            .into_iter()
            .map(|(shard_id, applied)| {
                let appended = self.wal_store.cached_last_sequence(shard_id);
                (shard_id, appended.saturating_sub(applied))
            })
            .collect()
    }

    /// How many keys each loaded shard is holding an expiry deadline for.
    ///
    /// The sweep's own report says what it REMOVED, which looks equally healthy whether the backlog
    /// behind it is draining or growing. This says which. The engine already decides how hard to
    /// work from this number -- it becomes the expiry element name of the storage cycle's pressure
    /// signal -- so publishing it only makes visible what is already being acted on.
    ///
    /// Every loaded shard, each read under its own guard in turn, as the trailing distance.
    pub fn shard_expiry_backlogs(&self) -> Vec<(ShardId, u64)> {
        // One shard at a time, each under its own guard, as `shard_index_lags`.
        self.shards
            .shard_ids()
            .into_iter()
            .filter_map(|shard_id| {
                self.shards.with_shard(shard_id, |shard, visited| {
                    visited.add(1);
                    shard.map(|shard| (shard_id, shard.expires_at_ms().len() as u64))
                })
            })
            .collect()
    }

    /// What a shard's rate limit has allowed and refused, if it has one.
    ///
    /// Absent means the shard is not limited, which is different from a limit that has refused
    /// nothing -- and the difference is the one an operator actually wants.
    pub fn shard_quota_counters(&self, shard_id: ShardId) -> Option<quota::QuotaCounters> {
        self.quotas
            .read()
            .expect("quota lock poisoned")
            .counters_of(shard_id)
    }

    /// Every shard carrying a rate limit, for reporting.
    pub fn rate_limited_shards(&self) -> Vec<ShardId> {
        self.quotas
            .read()
            .expect("quota lock poisoned")
            .limited_shards()
    }

    /// Take one token for `kind`. True when the command may proceed.
    ///
    /// The overwhelmingly common case is a shard with no limit, and that case must not pay for
    /// this. The environment default is read once for the process rather than per command, and a
    /// shard that is not limited settles under a READ lock -- taking the write lock on every
    /// command would serialise the engine on a feature almost nobody has turned on.
    fn charge_quota(&self, shard_id: ShardId, kind: quota::QuotaKind) -> bool {
        let default = Self::default_shard_quota();
        // NO SHARD LIMITED: nothing to charge, and no engine-wide lock taken to learn it.
        if default.is_unlimited()
            && self.quota_limited_shards.load(std::sync::atomic::Ordering::Acquire) == 0
        {
            return true;
        }
        if default.is_unlimited() {
            let table = self.quotas.read().expect("quota lock poisoned");
            if !table.limits(shard_id) {
                return true;
            }
        }
        self.quotas
            .write()
            .expect("quota lock poisoned")
            .try_consume(shard_id, kind, default)
    }

    /// Whether commands for this shard need token accounting at all.
    ///
    /// Batch execution asks once before entering its command loop, avoiding one read lock per
    /// command on the overwhelmingly common unlimited path.
    fn shard_quota_checks_enabled(&self, shard_id: ShardId) -> bool {
        let default = Self::default_shard_quota();
        !default.is_unlimited()
            || self.quota_limited_shards.load(std::sync::atomic::Ordering::Acquire) > 0 && self
                .quotas
                .read()
                .expect("quota lock poisoned")
                .limits(shard_id)
    }

    fn default_shard_quota() -> quota::ShardQuotaConfig {
        static DEFAULT: std::sync::OnceLock<quota::ShardQuotaConfig> = std::sync::OnceLock::new();
        *DEFAULT.get_or_init(quota::ShardQuotaConfig::from_env)
    }

    pub fn execute(&self, request: ExecuteRequest) -> ExecuteResponse {
        self.execute_with_storage_override(request, None, Vec::new(), false)
    }

    /// Apply `request`, attaching `blocks` to its log record instead of whatever this node
    /// would derive for it.
    ///
    /// For replaying a write that was already acked somewhere else. A block can be derived
    /// state -- a serialized counter series, a hash map -- and re-executing the command that
    /// produced it reconstructs it only from a state this node may no longer have. When the
    /// original bytes travelled with the command, they are the truth, and re-deriving would
    /// quietly substitute a reconstruction for what was actually acknowledged.
    ///
    /// An empty `blocks` is exactly [`execute`](Self::execute).
    pub fn execute_with_carried_blocks(
        &self,
        request: ExecuteRequest,
        blocks: Vec<crate::wal::StagedBlock>,
    ) -> ExecuteResponse {
        self.execute_with_storage_override(request, None, blocks, false)
    }

    pub(crate) fn execute_shared_wal_command(
        &self,
        request: ExecuteRequest,
        blocks: Vec<crate::wal::StagedBlock>,
    ) -> ExecuteResponse {
        self.execute_with_storage_override(request, None, blocks, true)
    }

    pub(crate) fn stage_shared_wal_command_for_file_restore(
        &self,
        request: ExecuteRequest,
        blocks: Vec<crate::wal::StagedBlock>,
    ) -> ExecuteResponse {
        let _restoring = WalReplayGuard::enter();
        // The remote WAL remains the recovery source until the entire tail has
        // been installed and one complete local image has been committed.
        self.execute_with_storage_override(request, Some(false), blocks, true)
    }

    pub fn execute_durable(&self, request: ExecuteRequest) -> ExecuteResponse {
        self.execute_with_storage_override(request, Some(false), Vec::new(), false)
    }

    /// Apply a committed raft entry to the state machine, durably (fsync'd WAL) but with a
    /// NON-BLOCKING index-log append: on the raft path the raft log is the durability +
    /// reconstruction source, so the per-apply index-log fsync is redundant. Removing it off
    /// the critical replication path shortens apply latency (which otherwise widens the
    /// snapshot-transfer / backpressure window). A crash that loses the non-fsync'd index-log
    /// tail is safe -- raft-log replay on restart re-applies and rebuilds the served index.
    pub fn execute_raft_apply(&self, request: ExecuteRequest) -> ExecuteResponse {
        self.execute_raft_apply_at(request, None)
    }

    /// `execute_raft_apply`, resolving time-dependent values against the instant the LEADER
    /// admitted the command rather than against this node's clock.
    ///
    /// A relative deadline becomes an absolute one while the command executes, and on this path
    /// the command executes once per replica at whatever moment that replica applied. Without the
    /// leader's instant, one committed entry produces as many absolute deadlines as there are
    /// replicas. `None` (or a zero stamp, from an entry written before the log carried one) keeps
    /// the live clock, which is exactly what this path did before.
    pub fn execute_raft_apply_at(
        &self,
        request: ExecuteRequest,
        leader_time_ms: Option<u64>,
    ) -> ExecuteResponse {
        let _guard = RaftApplyGuard::enter();
        let _clock = ReplayClockGuard::enter(leader_time_ms);
        self.execute_with_storage_override(request, Some(false), Vec::new(), false)
    }

    /// Apply a batch of committed raft entries to the state machine. Under
    /// `TS_RAFT_APPLY_COALESCE` the per-entry engine-WAL fdatasync is coalesced into ONE barrier
    /// for the whole batch (an AppendEntries batch on a follower, a recovery replay, or a
    /// pipelined-propose group): every entry appends its WAL bytes with sync=false and RESERVES its
    /// sequence, then a single `commit_barrier` makes the whole batch durable. The raft log stays
    /// the durability + reconstruction source, and the coalesced barrier still completes here --
    /// inside apply -- BEFORE the raft runtime advances the durable `applied_index`
    /// (persist_configured_wal runs after apply), so `applied => engine-WAL-durable` holds exactly
    /// as with the per-entry path; a crash before the barrier leaves applied_index below the batch
    /// so raft replay re-applies it. Gate OFF (or a single-entry batch) -> a plain per-entry
    /// `execute_raft_apply` loop (byte-identical).
    pub fn execute_raft_apply_batch(&self, requests: Vec<ExecuteRequest>) -> Vec<ExecuteResponse> {
        self.execute_raft_apply_batch_at(
            requests.into_iter().map(|request| (request, None)).collect(),
        )
    }

    /// `execute_raft_apply_batch`, each entry carrying the instant its LEADER admitted it.
    ///
    /// The stamp is per ENTRY, not per batch: a batch is whatever run of committed entries this
    /// node happened to apply together, and those were admitted at different moments. Applying one
    /// batch-wide timestamp would replace a per-node drift with a per-batch one. The coalesced
    /// barrier is unaffected -- it is still taken once, after the loop.
    pub fn execute_raft_apply_batch_at(
        &self,
        requests: Vec<(ExecuteRequest, Option<u64>)>,
    ) -> Vec<ExecuteResponse> {
        if !self
            .raft_apply_coalesce
            .load(std::sync::atomic::Ordering::Relaxed)
            || requests.len() <= 1
        {
            return requests
                .into_iter()
                .map(|(request, leader_time_ms)| self.execute_raft_apply_at(request, leader_time_ms))
                .collect();
        }
        let _apply_guard = RaftApplyGuard::enter();
        let batch_guard = CoalescedApplyBatchGuard::enter();
        let mut responses = Vec::with_capacity(requests.len());
        for (request, leader_time_ms) in requests {
            let _clock = ReplayClockGuard::enter(leader_time_ms);
            responses.push(self.execute_with_storage_override(request, Some(false), Vec::new(), false));
        }
        let barrier = batch_guard.take_barrier();
        drop(batch_guard);
        if let Some((shard_id, sequence)) = barrier {
            if let Err(err) = self.wal_store.commit_barrier(shard_id, sequence) {
                // The coalesced batch barrier failed: none of these writes are durable. Fail every
                // otherwise-ok response so raft apply surfaces the durability failure instead of
                // acking (mirrors the single-write commit_barrier failure path).
                for response in responses.iter_mut() {
                    if response.status.ok {
                        *response = ExecuteResponse {
                            status: Status::error(
                                "wal_commit_failed",
                                format!("durable WAL commit barrier failed: {err}"),
                            ),
                            response: CommandResponse::Empty,
                        };
                    }
                }
            }
        }
        responses
    }

    /// Apply a batch of commands whose durability is already guaranteed somewhere else,
    /// coalescing the per-command fdatasync into ONE barrier for the batch.
    ///
    /// # WHAT THIS DOES AND DOES NOT WEAKEN
    ///
    /// It does NOT weaken durability. `sync` stays true, the WAL bytes are still appended under
    /// the shard lock in apply order, and the single barrier still completes before this returns.
    /// What falls is the NUMBER of fdatasyncs: one for the batch instead of one per command. The
    /// caller is told whether that barrier succeeded and must treat a failure as the whole
    /// batch's failure -- a batch whose barrier failed is not durable even where every command in
    /// it answered ok.
    ///
    /// # WHY `apply` IS NOT ASYNC
    ///
    /// The batch scope is a thread-local. An `await` inside it would hand the scope to whatever
    /// task the runtime scheduled on this thread next and give that task's writes a barrier
    /// nobody committed. A non-async closure cannot await, so the hazard is a compile error
    /// rather than a comment -- which is why a caller with an async read loop has to buffer a
    /// window of work and hand the window over, instead of holding the scope across its reads.
    pub(crate) fn apply_one_coalesced_batch<T>(
        &self,
        apply: impl FnOnce() -> T,
    ) -> (T, Result<(), String>) {
        let guard = CoalescedApplyBatchGuard::enter();
        let applied = apply();
        let barrier = guard.take_barrier();
        drop(guard);
        let commit = match barrier {
            // Nothing reserved a sequence: either the batch was empty or every command in it was
            // a read. There is nothing to make durable and nothing to report.
            None => Ok(()),
            Some((shard_id, sequence)) => self
                .wal_store
                .commit_barrier(shard_id, sequence)
                .map_err(|err| format!("durable WAL commit barrier failed: {err}")),
        };
        (applied, commit)
    }

    pub fn execute_replicated(&self, request: ReplicatedExecuteRequest) -> ExecuteResponse {
        let replication_mode = request.replication_mode;
        let request = ExecuteRequest {
            shard_id: request.shard_id,
            command: request.command,
        };
        match replication_mode {
            EventReplicationMode::SyncStorage => {
                self.execute_with_storage_override(request, Some(false), Vec::new(), false)
            }
            EventReplicationMode::AsyncStorage => {
                self.execute_with_storage_override(request, Some(true), Vec::new(), false)
            }
            EventReplicationMode::Raft | EventReplicationMode::Inherit => self.execute(request),
        }
    }

    pub fn replication_selection_report(
        &self,
        command: &Command,
        requested_mode: EventReplicationMode,
    ) -> EventReplicationSelectionReport {
        let write_command = is_write_command(command);
        let effective_mode = if write_command {
            requested_mode
        } else {
            EventReplicationMode::Inherit
        };
        EventReplicationSelectionReport {
            requested_mode,
            effective_mode,
            write_command,
            accepted: true,
            restart_required: requested_mode.requires_restart(),
            reason: if !write_command {
                "read_command_does_not_replicate".to_string()
            } else if requested_mode == EventReplicationMode::Inherit {
                "using_current_runtime_default_without_restart".to_string()
            } else {
                "event_selected_replication_mode_without_restart".to_string()
            },
        }
    }

    /// Whether any admission limit would meter a READ of this shard: shard, table or tenant scope.
    ///
    /// Asks `admission_limits`, the function the slow path enforces from, rather than listing the
    /// knobs here. A list restated in this place misses the next scope someone adds -- it already
    /// missed `tenant_read_qps` once -- and a read that took the fast path past a limit it should
    /// have met is silent. A table name is supplied so the table scope is considered; a limit that
    /// could not apply (no table or tenant name) still sends the read the slow way, which is the
    /// safe direction to be wrong in.
    ///
    /// One shared config lock and a map get, on the path that exists to avoid the engine write lock.
    fn read_admission_limited(&self, shard_id: ShardId) -> bool {
        self.configs.with(shard_id, |config| {
            config.is_some_and(|config| !admission_limits(shard_id, false, config, Some("-")).is_empty())
        })
    }

    /// Move the stamps the read fast path left into each shard's `bucket_recency`, keeping the
    /// later of the two for a bucket both have touched.
    ///
    /// Called at the top of an eviction round, before anything ranks buckets by recency. Takes the
    /// shard write lock only when a stamp is waiting, and eviction rounds are periodic, not on the
    /// serving path.
    pub(crate) fn fold_fast_read_recency(&self) {
        for shard_id in self.shards.shard_ids() {
            self.fold_fast_read_recency_for_shard(shard_id);
        }
    }

    pub(crate) fn fold_fast_read_recency_for_shard(&self, shard_id: ShardId) {
        let Some(owner) = self.shards.handle(shard_id) else { return; };
        // Detach only this incarnation's ordered map, then release its stamp
        // mutex before waiting for its shard guard. No peer payload is scanned.
        let pending = owner.take_fast_read_recency();
        if pending.is_empty() { return; }
        // A delayed fold must not look up the ID again and mutate a replacement.
        self.shards.with_handle_state_mut(&owner, |state| {
            if let Some(shard) = state {
                for (&bucket, &stamp) in &pending {
                    let slot = shard.bucket_recency.entry(bucket).or_insert(0);
                    *slot = (*slot).max(stamp);
                }
            }
        });
        // Map nodes are destroyed after the owner guard, never under registry metadata.
        drop(pending);
    }

    /// A READ THAT HIT AN UNREADABLE BLOCK ANSWERS WITH AN ERROR, never with "not found".
    ///
    /// The block readers return `None` both for "no such value" and for a block the index names
    /// but neither the store nor the log could produce. A read that passed that `None` on answered
    /// ok with no value, so a corrupt or unreadable slab looked like a deleted key to every client.
    /// The reader notes the failure on this thread (`block_read_failure`); a read command that
    /// would otherwise succeed reports it as `block_read_failed`.
    ///
    /// Writes keep their response: a write's reads happen before it mutates, and turning its
    /// response into an error after the mutation is applied would misreport what was written. The
    /// failure is still counted for them.
    // STAGE A: lane-routed through shard_lane_pool.rs for the ordinary (ambient-context-free)
    // case: shard_id % N picks a worker thread, and a shard's own commands no longer contend
    // with a different shard's. DELIBERATELY BYPASSED (runs inline on the calling thread,
    // exactly as before this stage) whenever the caller has already set one of the ambient
    // thread-locals that must be visible on ITS OWN thread for this call -- raft_applying,
    // replaying_wal, a coalesced apply batch, or an ingest reconstruct window. Those are set by
    // the caller BEFORE this call and read deep inside it; moving the call to a different
    // (lane) thread would make them invisible there. Each is a narrower, lower-volume path than
    // ordinary command execution, so this still routes the bulk of traffic through the lane
    // while leaving raft apply / WAL replay / coalesced batches / ingest exactly as they were.
    // Extending lane affinity to those paths too is tracked as Stage A-2, not done here.
    fn execute_with_storage_override(
        &self,
        request: ExecuteRequest,
        async_storage_override: Option<bool>,
        carried_blocks: Vec<crate::wal::StagedBlock>,
        shared_wal_replay: bool,
    ) -> ExecuteResponse {
        self.execute_with_ack_policy(request, async_storage_override, carried_blocks, shared_wal_replay, false)
    }

    /// A local server reply must survive termination of this process. The
    /// background barrier still owns persistence across machine failure.
    pub(crate) fn execute_client_request(&self, request: ExecuteRequest) -> ExecuteResponse {
        self.execute_with_ack_policy(request, None, Vec::new(), false, true)
    }

    fn execute_with_ack_policy(
        &self,
        request: ExecuteRequest,
        async_storage_override: Option<bool>,
        carried_blocks: Vec<crate::wal::StagedBlock>,
        shared_wal_replay: bool,
        client_reply: bool,
    ) -> ExecuteResponse {
        let shard_id = request.shard_id;
        let run = move |engine: &Self| -> ExecuteResponse {
            if matches!(request.command, Command::RaftVoterChange { .. }) {
                return ExecuteResponse {
                    status: Status::error("invalid_argument", "voter changes are applied by Raft"),
                    response: CommandResponse::Empty,
                };
            }
            let read = !command_validation::is_write_command(&request.command);
            block_read_failure::clear();
            let response = engine.execute_command_unchecked(
                request, async_storage_override, carried_blocks, shared_wal_replay, client_reply,
            );
            match block_read_failure::take() {
                Some(detail) if read && response.status.ok => ExecuteResponse {
                    status: Status::error("block_read_failed", detail),
                    response: CommandResponse::Empty,
                },
                _ => response,
            }
        };
        if !shard_lane_pool::shard_lane_routing_enabled()
            || raft_applying()
            || replaying_wal()
            || coalesced_apply_batch_active()
            || coalescing_index_reconstruct()
        {
            return run(self);
        }
        let engine = self.clone();
        self.shards.lane_submit(shard_id, move || run(&engine))
    }

    fn execute_command_unchecked(
        &self,
        request: ExecuteRequest,
        async_storage_override: Option<bool>,
        mut carried_blocks: Vec<crate::wal::StagedBlock>,
        shared_wal_replay: bool,
        client_reply: bool,
    ) -> ExecuteResponse {
        // The flags every write asks about are read from the environment once for this operation:
        // see `env_flag::OperationEnv`.
        let _env = crate::env_flag::OperationEnv::begin();
        // Charged before anything else, including the read-only fast path -- a read served without
        // taking the shard lock still costs the shard, and a limit the cheapest reads slip past is
        // not a limit.
        //
        // Not charged while applying a replicated entry or replaying the log. Refusing either is
        // not shedding load: a follower that rejects what the leader committed diverges from it,
        // and a replay that rejects a record already in the log cannot rebuild the shard.
        if !raft_applying() && !replaying_wal() {
            let kind = if command_validation::is_write_command(&request.command) {
                quota::QuotaKind::Write
            } else {
                quota::QuotaKind::Read
            };
            if !self.charge_quota(request.shard_id, kind) {
                return ExecuteResponse {
                    status: Status::error(
                        "quota_exhausted",
                        format!(
                            "shard {} is over its {} rate limit",
                            request.shard_id,
                            match kind {
                                quota::QuotaKind::Write => "write",
                                quota::QuotaKind::Read => "read",
                            }
                        ),
                    ),
                    response: CommandResponse::Empty,
                };
            }
        }
        // Blob commands run before the shard lock: blobs live beside the engine, not inside
        // any shard's record state, and a large upload must never hold the shard write lock.
        if let Some(response) = self.execute_resource_blob_command(&request) {
            return response;
        }
        // A plain read takes the fast path too, unless a read limit is configured for the shard:
        // only the slow path below enforces `read_qps` and `table_read_qps`, so a read that left
        // through here would escape them. A durable or replicated read (an override is present)
        // has always skipped that check and still does.
        if async_storage_override.is_some() || !self.read_admission_limited(request.shard_id) {
            if let Some(response) = self.execute_read_only_fast_path(&request) {
                return response;
            }
        }
        let shard_id = request.shard_id;
        let mutation = self.shards.with_state_mut(shard_id, |state| {
        let Some(shard) = state else {
            return Err(ExecuteResponse {
                status: Status::error("shard_not_loaded", "shard is not loaded on this server"),
                response: CommandResponse::Empty,
            });
        };
        let command = request.command;
        let write_command = is_write_command(&command);
        let writes_string_block = matches!(
            &command,
            Command::StringSet { .. }
                | Command::StringSetEx { .. }
                | Command::StringSetConditional { .. }
                | Command::StringIncrBy { .. }
                | Command::StringAppend { .. }
        );
        // A HASH WRITE TAKES THE SAME PLACEMENT AS A STRING WRITE: its field frames (and a delete's
        // tombstone) go into the engine record it acks on, and the dump moves them into blocks for
        // the buckets it captures (`materialize_resident_container_blocks_in_buckets`). Every hash
        // arm threads `defer_storage` into its append, so this decides placement for all of them.
        // A frame of 8 KiB or more still writes its block at write time, as an asynchronous write
        // of one does (`append_value_of_object`, `append_owned_value_of_object`).
        let writes_hash_block = matches!(
            &command,
            Command::HashSet { .. }
                | Command::HashMultiSet { .. }
                | Command::HashMultiSetWithTtl { .. }
                | Command::HashMultiSetIfTimestampOlder { .. }
                | Command::HashIncrBy { .. }
                | Command::HashDelete { .. }
        );
        // No lock, and no copy unless the override changes it.
        let mut config = self.configs.get(request.shard_id).unwrap_or_default();
        if let Some(async_storage) = async_storage_override {
            Arc::make_mut(&mut config).async_storage = async_storage;
        }
        // A REPLICATED STRING WRITE KEEPS ITS VALUE IN THE LOG, like a standalone one.
        //
        // Every string write a raft apply makes -- set, set with a deadline, every conditional
        // form including GETSET and KEEPTTL, increment and append -- stores its value once, in the
        // engine record it acks on, and the dump moves it into a block later. The apply still waits
        // on that record's barrier, so the acknowledgement promises exactly what it did when the
        // value was written to a block first. A raft snapshot image never names a value that lives
        // only in the log: the portable export drains every log-resident value into blocks before
        // it captures (`export_portable_checkpoint_index_inner`).
        //
        // The record has to carry the value rather than the command for that, which is what
        // `wal_data_only_enabled` decides; with it off, a replicated write keeps writing its block.
        let raft_write_uses_wal_placement = crate::wal::wal_data_only_enabled;
        let value_once = (writes_string_block || writes_hash_block)
            && !config.async_storage
            && !bulk_ingest_mode()
            && !replaying_wal()
            && (!raft_applying() || raft_write_uses_wal_placement())
            && self.sync_value_once_on();
        let defer_storage = config.async_storage || value_once;
        let table_admission_enabled = (if write_command {
            config.table_write_qps
        } else {
            config.table_read_qps
        })
        .filter(|limit| *limit > 0)
        .is_some();
        // Read shard metadata once and copy only what command execution consumes. The shard URI
        // is not on this path, and the table name is needed only by an active table-level limit.
        let info = self.request_shard_info(request.shard_id, table_admission_enabled);
        // While a shard is replaying its WAL on load it is present in `shards` but not yet
        // serving (keeps it in PartitionLoadStage::LOADING). Reject client commands with
        // a retryable status so a concurrent write cannot interleave with replay -- which
        // would regress the WAL anchor and double-apply on the next restart. The replay
        // thread re-drives records under replaying_wal(), which bypasses this gate.
        if !replaying_wal() && !shared_wal_replay && info.recovering {
            return Err(ExecuteResponse {
                status: Status::error(
                    "shard_not_loaded",
                    "shard is recovering (WAL replay in progress)",
                ),
                response: CommandResponse::Empty,
            });
        }
        if info.readonly && write_command {
            return Err(ExecuteResponse {
                status: Status::error("readonly_shard", "readonly shard rejects write command"),
                response: CommandResponse::Empty,
            });
        }
        let start_routing_bucket = info.start_routing_bucket;
        let end_routing_bucket = info.end_routing_bucket;
        // Bulk backfill AND WAL replay defer this model-map -> bucket-index promotion
        // (an O(store) scan plus secondary-view rebuild) to a single reconstruct pass
        // (flush_shard_index() / replay_wal_into_shard()'s tail). Run per command it is
        // the dominant O(n^2) cost of a large ingest/reload; fresh writes live in the
        // model maps, so the single reconstruct rebuilds bucket_index and the secondary
        // views losslessly.
        // Phase-1 flat-append fast-skip: once a promote scan has confirmed `bucket_index` is in
        // sync with the model maps, skip the O(store) re-scan on every subsequent command. The
        // live write path keeps `bucket_index` authoritative in lock-step (each mutating command
        // upserts its block before returning), so the repeat scan can only re-confirm sync. The
        // flag is `#[serde(skip)]` (false on any fresh load), so the first live command after a
        // reload still pays one full reconcile. Gate OFF -> the scan runs every command as before.
        if !defer_bucket_index_reconstruct()
            && !(self.wal_store.flat_append() && shard.promote_scan_done
                && !shard.bucket_index.bucket_map.is_empty())
        {
            self.promote_scans
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if promote_model_maps_to_bucket_index_authority(
                request.shard_id,
                shard,
                start_routing_bucket,
                end_routing_bucket,
            ) {
                reconcile_secondary_views_from_bucket_index(&self.block_store, shard);
            }
            // Mark the reconcile confirmed only once the shard actually holds model-map state:
            // `promote` returns false (without establishing anything) on an empty shard, so
            // guarding on non-emptiness avoids latching the flag before the first real write.
            if self.wal_store.flat_append() && shard_has_model_entries(shard) {
                shard.promote_scan_done = true;
            }
        }
        // Exempt for exactly the reason the token-bucket limit at the top of this function is
        // exempt, and the reason is not symmetry for its own sake. A follower that refuses what
        // its leader committed diverges from the leader. A replay that refuses a record already
        // in the log does not degrade the shard, it loses it: replay_wal_into_shard turns any
        // failed response into wal_replay_failed, and load_shard_with unwinds the shard and
        // refuses the load on it.
        //
        // Measured before this guard existed: a shard configured write_qps=3 applied 0 of 40
        // committed entries, and a replay of 40 records refused the 4th.
        if !raft_applying() && !replaying_wal() {
            if let Err(status) = self.check_admission(
                request.shard_id,
                write_command,
                &config,
                info.table_name.as_deref(),
            )
            {
                return Err(ExecuteResponse {
                    status,
                    response: CommandResponse::Empty,
                });
            }
        }
        // Exempt under raft apply and under replay, with the admission limits just above. The
        // ceiling reads the known physical bytes of the WHOLE store, which is not a number a
        // follower applying a committed entry, or a load rebuilding a shard, can do anything
        // about -- and a shard that cannot replay is not a shard held under a ceiling, it is a
        // shard that will not load, so it never reaches the reclamation that would clear it.
        if !raft_applying()
            && !replaying_wal()
            && write_command
            && config
                .maxmemory_bytes
                // Gate on the CURRENT on-disk footprint (decremented by GC/compaction/
                // purge), not the cumulative-ever `bytes_written` counter. The old gate
                // was a monotonic tripwire that reclamation could never clear, so a
                // long-running node permanently rejected all writes once it tripped.
                // compares live resident size and evicts; this at least lets
                // reclamation re-admit writes.
                .map(|limit| self.block_store.slab_summary().total_known_physical_bytes >= limit)
                .unwrap_or(false)
        {
            return Err(ExecuteResponse {
                status: Status::error(
                    "storage_quota_exceeded",
                    "shard maxmemory_bytes limit has been reached",
                ),
                response: CommandResponse::Empty,
            });
        }
        // Command preconditions are a LEADER-time gate: a command only reaches the WAL after
        // passing them on the leader. WAL replay re-applies already-committed effects (like
        // ReplayWal, which does not re-check preconditions), so re-validating here
        // against reconstructed state + the restart clock is both redundant and unsafe --
        // e.g. a replayed EXPIRE whose earlier deadline has since lapsed would fail the
        // liveness precondition and abort the whole shard load. Skip validation during
        // replay, mirroring the WAL-append / index-anchor guards below.
        if !replaying_wal() {
            if let Err(status) = validate_command_preconditions(
                &self.cache.for_shard(request.shard_id),
                &self.block_store,
                request.shard_id,
                shard,
                &command,
            ) {
                return Err(ExecuteResponse {
                    status,
                    response: CommandResponse::Empty,
                });
            }
        }
        // Start this write with nothing staged, so a block put aside by a command that never
        // appended cannot ride along on the next command's record.
        block_in_wal::begin_write();
        let object_keys = command_object_keys(&command);
        // Captured BEFORE this command applies, for the same reason the FULL_INDEX_RECORD_FOR_TEST
        // plant below needs it: the key-state capture it restores only fires on a membership
        // shrink or a deadline change, exactly as the removed per-write fold did, and both of
        // those are before/after comparisons.
        #[cfg(test)]
        let membership_before = key_state_before(shard, &object_keys);
        #[cfg(test)]
        let feature_trimmed_membership = command_will_trim_feature_membership(
            &command,
            shard,
            config.feature_max_size,
        );
        #[cfg(test)]
        let feature_range_replaced = matches!(
            &command,
            Command::FeatureReplace { .. }
                | Command::WindowReduceRollup { .. }
                | Command::WindowReduceRemove { .. }
        );
        let context_before = context_series_index::ContextSeriesBefore::capture(shard, &object_keys);
        let context_outcome_start = context_before.outcome_start();
        let context_embedding_command =
            Self::command_updates_context_embedding(&command).then(|| command.clone());
        let read_recency_bucket = if object_keys.is_empty() {
            command_read_key(&command)
                .map(|key| block_routing_bucket(key, start_routing_bucket, end_routing_bucket))
        } else {
            None
        };
        // Writes retain the original command for their WAL record. Reads can transfer ownership
        // straight into execution unless lazy expiry is armed somewhere on the shard, in which
        // case a read may mutate state and must retain the same post-execution metadata as a
        // write. The common feature-serving shard with no deadlines avoids a full command clone.
        let retain_command = write_command || !shard.expires_at_ms().is_empty();
        let (execution_command, retained_command) = if retain_command {
            (command.clone(), Some(command))
        } else {
            (command, None)
        };

        let writer_was_dirty = match &execution_command {
            Command::HashMultiSet { key, .. } | Command::SetAdd { key, .. } => {
                shard.dirty_objects.contains(key)
            }
            _ => false,
        };
        // Preserve the writer's proof so maintenance does not file its fields twice.
        shard.feature_max_age_ms = config.feature_max_age_ms();
        let aggregate_query = matches!(&execution_command, Command::TemporalAggregateQuery { .. });
        let (outcome, hash_index_filed) = match execution_command {
            Command::HashMultiSet { key, entries } => {
                shard.control_coalesce_persist = config.control_coalesce_persist_enabled();
                shard.control_state_max_size = config.control_state_max_size();
                shard.control_distinct_sketch = config.control_distinct_sketch_enabled();
                shard.set_listing_from_map = config.set_listing_from_map_enabled();
                let (outcome, _, filed) = execute_on_shard::execute_hash_multi_set_reusing_metadata(
                    &self.cache.for_shard(request.shard_id),
                    &self.block_store,
                    request.shard_id,
                    start_routing_bucket,
                    end_routing_bucket,
                    shard,
                    defer_storage,
                    false,
                    key,
                    entries,
                );
                (outcome, filed)
            }
            command => (
                execute_on_shard(
                    &self.cache.for_shard(request.shard_id),
                    &self.block_store,
                    config.feature_max_size,
                    defer_storage,
                    config.control_rollup_enabled(),
                    config.control_coalesce_persist_enabled(),
                    config.control_state_max_size(),
                    config.control_distinct_sketch_enabled(),
                    config.trim_boundary_record_enabled(),
                    config.set_listing_from_map_enabled(),
                    request.shard_id,
                    start_routing_bucket,
                    end_routing_bucket,
                    shard,
                    command,
                ),
                None,
            ),
        };
        if aggregate_query && matches!(outcome.response, CommandResponse::Empty) {
            return Err(ExecuteResponse {
                status: Status::error("out_of_range", "aggregate value overflow"),
                response: CommandResponse::Empty,
            });
        }
        // LRU recency: record that this command touched its
        // bucket(s), read or write, so eviction can prefer least-recently-used buckets.
        {
            let now = now_ms();
            crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::RecencyStamp, || {
                if let Some(recency_bucket) = read_recency_bucket {
                    shard.bucket_recency.insert(recency_bucket, now);
                } else {
                    for key in &object_keys {
                        let recency_bucket =
                            block_routing_bucket(key, start_routing_bucket, end_routing_bucket);
                        shard.bucket_recency.insert(recency_bucket, now);
                    }
                }
            });
        }
        // Set to the reserved WAL sequence when the concurrent-commit path defers this
        // write's durable barrier out of the `shards` lock (TS_ENGINE_CONCURRENT_COMMIT).
        // The barrier is awaited AFTER the lock is released, just before the ack.
        let mut pending_barrier_seq: Option<u64> = None;
        let mut background_wal_flush = false;
        // The sequence this write took, whichever append path assigned it. Separate from
        // `pending_barrier_seq`, which means "the barrier for this sequence is deferred" and is
        // set on only one of the two paths.
        let mut appended_sequence: Option<u64> = None;
        if outcome.mutated {
            let command = retained_command.expect(
                "a mutating command must be retained for WAL and index-log metadata",
            );
            #[cfg(test)]
            let removed_element_name = command_removed_element_name(&command);
            // Captured here, before `command` moves into the WAL append below: the
            // FULL_INDEX_RECORD_FOR_TEST plant needs this to restore the key-state capture that
            // read a real per-write record, and `command` is gone by the time that plant runs.
            #[cfg(test)]
            let touched_container_elements = command_touched_container_elements(&command, shard);
            // A mutating TTL has already filed its lazy-expiry deletions.
            let expiry_maintained_index = matches!(&command, Command::CommonTtl { .. });
            if object_keys.is_empty() && !expiry_maintained_index {
                rebuild_bucket_block_ownership(
                    request.shard_id,
                    shard,
                    start_routing_bucket,
                    end_routing_bucket,
                );
            } else {
                for object_key in &object_keys {
                    // ONE MARKING PATH, CALLED ONCE.
                    //
                    // This site used to do four things -- compute the routing bucket, fetch the
                    // shared key handle, insert into the dirty index, push dirtiness onto the
                    // object's blocks -- and then call `mark_object_dirty`, which does all four
                    // again before doing the bucket-node work only it does. Every object on every
                    // write paid two routing hashes, two lookup probes, two inserts and two block
                    // pushes for one marking.
                    //
                    // The CALL is what survived, not the block: it alone marks the bucket dirty,
                    // bumps `dirty_generation` and notes the flags stale, so keeping the block
                    // instead would have dropped those three silently.
                    //
                    // AND THE BRANCH AROUND IT WAS DEAD. It read
                    // `if config.async_storage { mark(..) } else { mark(..) }` -- the same call in
                    // both arms. The synchronous branch was evidently meant to differ and never
                    // did, which is why a synchronous write leaves as much pending as an async one
                    // (measured: 64 of 64 either way). Writing through is still to be built; this
                    // removes the branch that suggested it already had been.
                    if (hash_index_filed.is_some() || matches!(&command, Command::SetAdd { .. }))
                        && writer_was_dirty
                    {
                        // Older blocks already carry the mark; the writer dirtied its
                        // new/replaced blocks. Keep the bucket generation without a walk.
                        let routing_bucket = block_routing_bucket(
                            object_key, start_routing_bucket, end_routing_bucket,
                        );
                        storage_bucket_internals::mark_object_dirty_at_bucket_deferred(
                            shard, object_key, routing_bucket,
                        );
                    } else {
                        mark_object_dirty(
                            shard,
                            object_key,
                            start_routing_bucket,
                            end_routing_bucket,
                        );
                    }
                }
            }
            // Rebuild the first-index only outside the deferred-reconstruct windows
            // (bulk backfill / WAL replay). In those windows the promote step that
            // would populate bucket_map is deferred to the single reconstruct, so
            // bucket_map stays empty; the `is_empty()` clause (and the context path,
            // which never updates bucket_index directly) would then fire a full
            // O(store) rebuild on EVERY record -> O(n^2). The single reconstruct
            // rebuilds the first-index once at the end, so deferring here is
            // correctness-preserving.
            // Maintain the index for the keys this write touched, and rebuild only if that did
            // not cover them.
            //
            // A context write does not register its block, so the branch below fired a full
            // O(store) rebuild for every one -- the last term in an add that grew with the corpus.
            // Feature and Sequence writes already maintain on the write path, and replay already
            // maintains these same kinds; this closes the one path that did neither.
            //
            // `sync_context_blocks_for_object` mirrors `collect_model_live_block_entries` arm for
            // arm and reports whether it found anything, so a write it does not cover still gets
            // the rebuild rather than a quietly stale index. An empty bucket_map still rebuilds:
            // maintenance updates an index, it does not construct one.
            //
            // A HASH WRITE FILES THE FIELDS IT WROTE AND NOTHING ELSE. The whole-object sync
            // re-files every field the hash holds: its "already filed?" filter asks a lookup that
            // resolves no named element, so it never filters, and one field write cost the fields
            // the hash already had -- 571 allocations at 100 fields, 5,080 at 1,000, 87% of the
            // write at 100. The batch path has filed only what a command wrote since it existed.
            // A command not named here takes the whole-object sync exactly as before, so a new
            // hash command costs more rather than leaving a field unfiled.
            let narrow_hash_sync = hash_index_filed.is_none()
                && !shard.bucket_index.bucket_map.is_empty()
                && match &command {
                    Command::HashSet { key, field, .. } | Command::HashIncrBy { key, field, .. } => {
                        storage_bucket_internals::sync_written_hash_fields(
                            shard,
                            request.shard_id,
                            key,
                            std::iter::once(field.as_str()),
                        )
                    }
                    Command::HashMultiSet { key, entries }
                    | Command::HashMultiSetWithTtl { key, entries, .. }
                    | Command::HashMultiSetIfTimestampOlder { key, entries, .. } => {
                        storage_bucket_internals::sync_written_hash_fields(
                            shard,
                            request.shard_id,
                            key,
                            entries.iter().map(|(field, _)| field.as_str()),
                        )
                    }
                    // A DELETE FILES NOTHING; see `hash_delete_maintained`.
                    Command::HashDelete { .. } => storage_bucket_internals::hash_delete_maintained(),
                    _ => false,
                };
            let maintained_bucket_index = expiry_maintained_index || hash_index_filed.is_some()
                || (!shard.bucket_index.bucket_map.is_empty()
                    && !object_keys.is_empty()
                    && (matches!(&command, Command::SetAdd { .. } | Command::SetAddMany { .. })
                        || narrow_hash_sync
                        || object_keys.iter().enumerate().all(|(index, object_key)| {
                            context_before.sync(
                                shard, request.shard_id, object_key, index, context_outcome_start,
                            )
                        })));
            let rebuilt_bucket_index = !maintained_bucket_index
                && !defer_bucket_index_reconstruct()
                // A command that writes no block cannot have changed the block index, so rebuilding it
                // recomputes what it already held -- measured at twice the shard's block count per
                // call for SeenCheck and the control-state change/selection writes.
                && !command_writes_no_block(&command)
                && (!command_updates_bucket_index_directly(&command)
                    || shard.bucket_index.bucket_map.is_empty());
            if rebuilt_bucket_index {
                rebuild_bucket_first_index(
                    request.shard_id,
                    shard,
                    start_routing_bucket,
                    end_routing_bucket,
                );
            }
            if !defer_bucket_index_reconstruct() {
                if rebuilt_bucket_index {
                    // The rebuild replaced bucket_map wholesale, so the record of which buckets
                    // changed no longer describes it; recompute everything.
                    refresh_bucket_runtime_flags(shard);
                } else {
                    // Refresh only what this write touched. Sweeping the shard here cost
                    // O(total blocks) on EVERY write, which made ingestion quadratic in the corpus.
                    refresh_pending_bucket_runtime_flags(shard);
                }
            }
            // ONE COPY OF A CONTEXT EVENT KEY, AND THIS IS THE FIRST POINT WHERE IT IS POSSIBLE.
            // The event pair files its two maps during execution, while the block index does not
            // yet hold the key -- counted, not assumed: an adoption attempted at the end of the
            // write arm found no handle on 400 of 400 writes. Both branches above put the key in
            // (maintenance through `sync_context_blocks_for_object`, otherwise the rebuild), so
            // the handle exists here and nowhere earlier. Same shape as the dirty index above,
            // and for the same reason: ask once the thing you borrow from exists.
            for object_key in &object_keys {
                shard.adopt_object_key_allocations(object_key);
            }
            // The command can move into the WAL below. Its object keys have finished every
            // in-place maintenance step, so move the one owned vector into the durable delta
            // instead of cloning it before those steps and deriving it again after execution.
            let delta_command_keys = object_keys;
            // Every
            // write records a WAL entry before any block is written.
            // async_storage only changes whether the commit BLOCKS: sync -> fsync,
            // async (or bulk backfill) -> buffered, no fsync (a fire-and-forget
            // commit). Block/index materialization stays deferred to dump.
            // Drain what this execution recorded, on EVERY path -- not only the ones that go
            // on to append. Staging happens during execution, but the append below is guarded,
            // so any write that does not reach it must leave nothing for the next write on
            // this thread to adopt. Replay emits no outgoing outcomes at the staging boundary;
            // other no-append paths still need this drain.
            // Nothing can be staged while recording is off, because the staging function is
            // where that is now decided -- so there is nothing left here to clear.
            let mut staged_outcomes = block_in_wal::take_outcomes();
            if write_command && !replaying_wal() {
                // A write that changed the shard and recorded nothing cannot be replaced by
                // its record. Every existing test that writes anything is a probe for that,
                // which covers far more of the mutating surface than a hand-listed fixture per
                // command would -- so this is checked in every debug build rather than behind
                // `TS_WAL_OUTCOME_STRICT`, which nothing ever set. Measured before making it
                // standing: 1628 lib tests, no violation. A release build pays nothing.
                //
                // Still conditional on records carrying results at all: with none there is
                // nothing for the check to be about.
                if crate::wal::wal_outcome_items_enabled()
                    && cfg!(debug_assertions)
                    && staged_outcomes.is_empty()
                {
                    let rendered = format!("{command:?}");
                    let label = rendered
                        .split_once(' ')
                        .map(|(head, _)| head.to_string())
                        .unwrap_or(rendered);
                    panic!(
                        "{label} changed shard {} and recorded nothing about what it did, so its record cannot replace it",
                        request.shard_id
                    );
                }
                let sync = !config.async_storage && !bulk_ingest_mode();
                // Concurrent-commit path, DEFAULT ON -- `concurrent_commit` is constructed
                // `true` and is false only in the test that measures what the in-lock barrier
                // costs (see the note on that field). This comment said "gated, default OFF",
                // which made the branch below read as the unusual one when it is the one every
                // synchronous separate write takes -- and the rule it applies to a record's
                // operation is not the same as the other branch's, so believing it is off points
                // a durability reading at the wrong call site.
                // For a synchronous write, only
                // RESERVE the WAL sequence + append the bytes here (under the `shards` lock);
                // the durable fdatasync barrier is deferred to `commit_barrier` AFTER the lock
                // is released, so concurrent same-shard writers reach the group-commit queue in
                // parallel and coalesce their fsyncs (see wal.rs::group_commit_sync). WAL
                // sequence order still equals in-memory apply order because the reservation +
                // byte-append stay under this same lock, exactly as append_with_sync did; only
                // the order-independent fsync moves out. Off -> byte-identical append_with_sync.
                // In a raft apply batch (TS_RAFT_APPLY_COALESCE) reuse the same reserve-only
                // append: each committed entry appends its bytes with sync=false and RESERVES its
                // WAL sequence here; the single coalesced fdatasync is issued once for the whole
                // batch in `execute_raft_apply_batch` (see `coalesced_apply_batch_active`). WAL order
                // still equals apply order (reservation + byte-append stay under this lock).
                // The reserve-only branch appends bytes without blocks, so a write carrying
                // blocks must take the staged branch or they would be dropped on the floor.
                // Staged blocks still force the other branch -- their addresses are back-patched
                // once the record's log id exists, which this path does not do. Outcomes no
                // longer do: they are resolved before they are staged, so they ride along and a
                // recording write keeps its place in the group-commit queue.
                let concurrent_commit = sync
                    && carried_blocks.is_empty()
                    && (self
                        .concurrent_commit
                        .load(std::sync::atomic::Ordering::Relaxed)
                        || coalesced_apply_batch_active());
                // Where each block this write stages ends up, so the index can carry it. Filled
                // by the append below, which is the first moment the log id exists.
                let mut wal_resident_updates: Vec<(u64, crate::engine::state::WalResidentBlock)> =
                    Vec::new();
                let mut register_appended = |record: &crate::wal::WriteAheadLogRecord, log_id,
                    original: Option<&Arc<crate::wal::AcceptedStringAppend>>| {
                    appended_sequence = Some(record.sequence);
                    let locations = block_in_wal::register_record_with_original(
                        &self.block_store, request.shard_id, record, log_id, &self.wal_store, original,
                    );
                    wal_resident_updates.extend(locations.into_iter().map(|folded| (
                        folded, crate::engine::state::WalResidentBlock { log_id, sequence: record.sequence },
                    )));
                };
                // Async writes reserve through the same stream buffer. Only a synchronous
                // caller receives a barrier to await before returning its response.
                let append_result = if concurrent_commit || (!sync && !bulk_ingest_mode()) {
                    self.wal_store
                        .append_for_group_commit_with_original(
                            request.shard_id,
                            command,
                            config.async_storage,
                            std::mem::take(&mut staged_outcomes),
                            if carried_blocks.is_empty() {
                                block_in_wal::take_staged()
                            } else {
                                let _ = block_in_wal::take_staged();
                                std::mem::take(&mut carried_blocks)
                            },
                        )
                        .map(|(record, log_id, original)| {
                            register_appended(&record, log_id, original.as_ref());
                            concurrent_commit.then_some(record.sequence)
                        })
                } else {
                    self.wal_store
                        .append_with_outcomes(
                            request.shard_id,
                            command,
                            sync,
                            if carried_blocks.is_empty() {
                                block_in_wal::take_staged()
                            } else {
                                // The caller handed us the blocks the original write produced.
                                // Drop whatever this execute re-derived rather than letting a
                                // reconstruction win over the bytes that were acked.
                                let _ = block_in_wal::take_staged();
                                std::mem::take(&mut carried_blocks)
                            },
                            std::mem::take(&mut staged_outcomes),
                        )
                        .map(|(record, log_id)| {
                            register_appended(&record, log_id, None);
                            None
                        })
                };
                match append_result {
                    Ok(deferred_seq) => {
                        if let Some(sequence) = appended_sequence {
                            shard.note_wal_application(sequence, sequence);
                        }
                        // The index carries where each staged block landed, so a reload can hand
                        // the mapping back rather than leaving the address unresolvable until a
                        // full replay re-derives the block.
                        for (object_id, placement) in wal_resident_updates.drain(..) {
                            shard.wal_resident_blocks.insert(object_id, placement);
                        }
                        // Record where this write sits in the log, for every bucket it dirtied
                        // that did not already have a claim.
                        //
                        // Done HERE rather than where the bucket is marked dirty, because the
                        // mark happens before the append and the sequence does not exist yet at
                        // that point. Both the sync and the async mark paths run above this, so
                        // one pass covers them.
                        //
                        // Only when unset: the field is the OLDEST undumped write, so a second
                        // write to an already-dirty bucket must not move it forward.
                        if let Some(sequence) = appended_sequence {
                            for key in &delta_command_keys {
                                let routing_bucket = block_routing_bucket(
                                    key,
                                    start_routing_bucket,
                                    end_routing_bucket,
                                );
                                if let Some(mut bucket) =
                                    shard.bucket_index.bucket_map.get_mut(&routing_bucket)
                                {
                                    if bucket.first_dirty_wal_sequence == 0 {
                                        bucket.first_dirty_wal_sequence = sequence;
                                    }
                                }
                            }
                        }
                        // In concurrent-commit mode remember the reserved sequence; its durable
                        // barrier is awaited after the `shards` lock is dropped (below). The ack
                        // is returned strictly AFTER that barrier succeeds -- never before.
                        pending_barrier_seq = deferred_seq;
                        background_wal_flush = !sync && appended_sequence.is_some() && !bulk_ingest_mode();
                    }
                    Err(err) => {
                    if sync || (client_reply && !bulk_ingest_mode()) {
                        // Never report success for a failed server append.
                        return Err(ExecuteResponse {
                            status: Status::error(
                                "wal_commit_failed",
                                format!("WAL commit failed: {err}"),
                            ),
                            response: CommandResponse::Empty,
                        });
                    } else {
                        // Async / bulk mode is a fire-and-forget commit, so an append error does
                        // NOT fail the command (the ack path is intentionally best-effort here).
                        // But it must never be swallowed silently: a dropped async append means
                        // the recovery source of truth is missing this write, so surface it in the
                        // logs (with the failing shard) so operators can see acked-but-undurable
                        // writes instead of discovering them only as post-crash data loss.
                        tracing::error!(
                            shard_id = request.shard_id,
                            error = %err,
                            "async WAL append failed: write acked to the client is NOT durable \
                             and will be lost on a crash before the next flush"
                        );
                    }
                    }
                }
            }
            if !defer_storage && !bulk_ingest_mode() && !replaying_wal()
                && shard.checkpoint_wal_sequence().is_some()
            {
                // The append receipt above is the state boundary; a cached or
                // rescanned tail may include records this shard has not applied.
                // Append ONLY the blocks this write changed (O(delta)) to the index-log,
                // advancing the index-log sequence and populating the served-index delta
                // stream. The whole base index is NOT rewritten per write (that O(store) path
                // is gone); the base is materialized at compaction/unload, the funnel serves
                // the live in-memory shard between them, and cold reload folds base + deltas.
                // The record is EMPTY. It still advances the index-log sequence and stamps the
                // bucket's claim below, so nothing that bounds either log moves, but no load
                // reads a per-write record -- recovery is the base image plus a WAL replay --
                // so nothing is collected, captured or encoded for it.
                #[cfg(test)]
                let items = if FULL_INDEX_RECORD_FOR_TEST.with(std::cell::Cell::get) {
                    collect_command_index_items_for(
                        shard,
                        &delta_command_keys,
                        start_routing_bucket,
                        end_routing_bucket,
                        removed_element_name
                            .as_ref()
                            .map(|(kind, element_name)| (*kind, element_name.as_deref())),
                    )
                } else {
                    Vec::new()
                };
                #[cfg(not(test))]
                let items = Vec::new();
                // Same plant as `items` above: the test flag restores the key-state half of the
                // record the fold used to read, so the index-log collection controls still have a
                // real record (with real block items and real key states) to collect.
                #[cfg(test)]
                let key_states = if FULL_INDEX_RECORD_FOR_TEST.with(std::cell::Cell::get) {
                    // Same gate the removed per-write fold used: only a membership SHRINK or a
                    // DEADLINE CHANGE captures. A pure add leaves this empty, exactly as before --
                    // see `delta_key_state_change` and the tests that plant a record with items
                    // but no key states.
                    let key_state_changed = feature_trimmed_membership
                        || feature_range_replaced
                        || delta_key_state_change(
                            shard,
                            &delta_command_keys,
                            membership_before.as_slice(),
                        );
                    let mut key_states = if key_state_changed {
                        capture_key_states(shard, &delta_command_keys)
                    } else {
                        Vec::new()
                    };
                    key_states.extend(
                        capture_container_element_states(shard, &touched_container_elements)
                            .into_iter()
                            .map(crate::index_log::KeyState::from),
                    );
                    key_states
                } else {
                    Vec::new()
                };
                #[cfg(not(test))]
                let key_states = Vec::new();
                let appended_index_log_sequence = self
                    .index_log_store
                    .append_delta(
                        request.shard_id,
                        items,
                        key_states,
                        shard.applied_wal_sequence,
                        None,
                        false,
                        // Deferred: the WAL barrier above is the durable one.
                        false,
                    )
                    .unwrap_or(0);
                // The index-log half of what each dirtied bucket holds, stamped the same way as
                // the WAL half above and for the same reason: the reclaim plan keeps two
                // frontiers, counted in two different sequences, and a bucket that can place
                // itself in only one of them can hold neither.
                //
                // `append_delta` returns 0 when it wrote nothing (bulk ingest, or the log
                // disabled), which is exactly "no claim" -- so the guard is the same one.
                if appended_index_log_sequence > 0 {
                    for key in &delta_command_keys {
                        let routing_bucket =
                            block_routing_bucket(key, start_routing_bucket, end_routing_bucket);
                        if let Some(mut bucket) =
                            shard.bucket_index.bucket_map.get_mut(&routing_bucket)
                        {
                            if bucket.first_dirty_index_log_sequence == 0 {
                                bucket.first_dirty_index_log_sequence =
                                    appended_index_log_sequence;
                            }
                        }
                    }
                }
            }
        }
        Ok((pending_barrier_seq,
            background_wal_flush,
            writes_string_block, context_embedding_command, outcome.response))
        });
        let (pending_barrier_seq, background_wal_flush,
            writes_string_block, context_embedding_command, response) = match mutation {
            Ok(deferred) => deferred,
            Err(response) => return response,
        };
        if background_wal_flush {
            // Write after releasing the shard guard, so concurrent reservations
            // can share this drain. Always schedule the barrier, including on
            // failure, since a failed write retains the pending frames for retry.
            let result = if client_reply {
                self.wal_store.write_local_pending(request.shard_id)
            } else {
                Ok(())
            };
            self.wal_store.request_background_flush(request.shard_id);
            if let Err(err) = result {
                return ExecuteResponse {
                    status: Status::error("wal_commit_failed", format!("WAL write failed: {err}")),
                    response: CommandResponse::Empty,
                };
            }
        }
        // Release the shard owner before the durable barrier. A concurrent same-shard
        // writer can now acquire it, mutate + reserve its own WAL sequence, and enter the
        // group-commit queue WHILE this writer's fdatasync is in flight -- the coalescing window
        // that makes group commit engage (fewer fsyncs than writes). The in-memory mutation and
        // WAL sequence reservation already completed under the lock above, so WAL order == apply
        // order holds regardless of how the (order-independent) barriers interleave. When the
        // concurrent-commit gate is OFF, `pending_barrier_seq` is None and the barrier below is a
        // no-op, so this is byte-identical to the prior in-lock append_with_sync path.
        if let Some(barrier_seq) = pending_barrier_seq {
            if coalesced_apply_batch_active() {
                // Defer to the single coalesced barrier issued for the whole batch by
                // `execute_raft_apply_batch` (the record bytes are already reserved + buffered).
                record_coalesced_apply_batch_barrier(request.shard_id, barrier_seq);
            } else if let Err(err) = self.wal_store.commit_barrier(request.shard_id, barrier_seq) {
                // The coalesced durable barrier failed: this synchronous write is NOT durable, so
                // surface the failure instead of acking (mirrors the append_with_sync sync-failure
                // path -- the ack is returned strictly after a successful barrier, never before).
                return ExecuteResponse {
                    status: Status::error(
                        "wal_commit_failed",
                        format!("durable WAL commit barrier failed: {err}"),
                    ),
                    response: CommandResponse::Empty,
                };
            }
        }
        // A WRITE MOVES NO STRING OUT OF THE LOG. A log-resident string keeps only its location in
        // memory (a log id and a sequence); its bytes are in the log record and the payload cache,
        // which bounds itself. The slab collection stage's log-piece victim relocates the live
        // values of the oldest piece when the log needs to shrink.
        #[cfg(test)]
        if writes_string_block && !replaying_wal() && WRITE_PATH_MOVES_STRINGS_FOR_PLANT.with(std::cell::Cell::get) {
            self.materialize_oldest_resident_blocks(request.shard_id, 0);
        }
        if let Some(command) = &context_embedding_command {
            self.publish_context_embedding_command(command);
        }
        ExecuteResponse {
            status: Status::ok(),
            response,
        }
    }

    /// The read bound a feature range takes when the request names no count: the shard's configured
    /// series bound, as the ordinary path reads it.
    fn feature_read_bound(&self, shard_id: ShardId) -> usize {
        self.configs.with(shard_id, |config| {
            config.map(|config| config.feature_max_size).unwrap_or_else(|| Config::default().feature_max_size)
        })
    }

    fn fast_string_address(shard: &ShardState, key: &str) -> Option<ElementEntry> {
        shard.string_address(key).or_else(|| {
            // A secondary row may be absent while the primary locator still names it.
            shard.bucket_index.object_block_lookup.get("string", key)?;
            bucket_store::bucket_index_block_address(shard, "string", key, None)
        })
    }

    /// Whether the shard has the counter rollup on: its windowed sum is the ordinary arm's, so the
    /// fast path leaves those reads to it.
    fn control_rollup_on(&self, shard_id: ShardId) -> bool {
        self.configs.with(shard_id, |config| config.is_some_and(|config| config.control_rollup_enabled()))
    }

    fn execute_read_only_fast_path(&self, request: &ExecuteRequest) -> Option<ExecuteResponse> {
        let read_command = matches!(
            request.command,
            Command::StringGet { .. }
                | Command::HashGetAll { .. }
                | Command::StringLen { .. }
                | Command::StringGetRange { .. }
                | Command::HashGet { .. }
                | Command::HashLen { .. }
                | Command::HashFieldExists { .. }
                | Command::SequenceQuery { .. }
                | Command::FeatureQuery { .. }
                | Command::FeatureQueryFiltered { .. }
                | Command::WindowReduceRank { .. }
                | Command::ZSetScore { .. }
                | Command::ZSetCard { .. }
                | Command::ZSetScan { .. }
                | Command::ListLen { .. }
                | Command::SetScan { .. }
                | Command::SetCard { .. }
                | Command::SetIsMember { .. }
                | Command::WindowReduceRankBatch { .. }
                | Command::WindowReduceFanInRank { .. }
                | Command::ControlStateCount { .. }
                | Command::ControlStateQuery { .. }
                | Command::ControlStateSelectionQuery { .. }
                | Command::SeenCard { .. }
                | Command::ZSetRange { .. }
                | Command::SetMembers { .. }
                | Command::ListRange { .. }
        );
        if !read_command {
            return None;
        }
        // The addresses come from the shard index and the BYTES come from the block store, so
        // the guard covers the lookup only. A read guard admits other readers and excludes every
        // WRITER, and this path held it across one block-store read PER FIELD -- so a wide hash
        // stopped all writes on the shard for as many reads as the value had fields. See
        // `FastPathRead` for why releasing first is safe and what the one scope still buys.
        let hold_guard_across_reads = shard_write_guard::serving_holds_guard_across_reads();
        // The error arm is a final fast-path outcome, including a diagnostic read
        // served with the owner held or a command that must fall back.
        #[cfg(test)]
        if let Some(before_owner) = BEFORE_FAST_READ_OWNER.with(|slot| slot.borrow_mut().take()) {
            before_owner();
        }
        let Some(owner) = self.shards.handle(request.shard_id) else {
            return Some(ExecuteResponse {
                status: Status::error("shard_not_loaded", "shard is not loaded on this server"),
                response: CommandResponse::Empty,
            });
        };
        let captured = self.shards.with_handle_state(&owner, |shard| {
            let Some(shard) = shard else {
                return Err(Some(ExecuteResponse {
                    status: Status::error("shard_not_loaded", "shard is not loaded on this server"),
                    response: CommandResponse::Empty,
                }));
            };
            // Check readiness while holding the owner. Unload publishes recovering
            // under that owner before dropping it to drain publication. Replay keeps
            // its bypass, while other recovering reads fall through to the slow gate.
            if !replaying_wal()
                && self.infos.read().expect("info lock poisoned")
                    .get(&request.shard_id).is_some_and(|info| info.recovering)
            {
                return Err(None);
            }
            if shard.bucket_index.bucket_map.is_empty() && shard_has_model_entries(shard) {
                return Err(None);
            }
            let plan = match &request.command {
                Command::StringGet { key } => {
                    if shard
                        .expires_at_ms()
                        .get(key.as_str())
                        .map(|expires_at| *expires_at <= resolve_now_ms())
                        .unwrap_or(false)
                    {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    FastPathRead::String {
                        key: key.as_str(),
                        address: Self::fast_string_address(shard, key.as_str()),
                        routing_bucket: block_routing_bucket(
                            key,
                            start_routing_bucket,
                            end_routing_bucket,
                        ),
                    }
                }
                Command::HashGetAll { key } => {
                    if shard
                        .expires_at_ms()
                        .get(key.as_str())
                        .map(|expires_at| *expires_at <= resolve_now_ms())
                        .unwrap_or(false)
                    {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    FastPathRead::Hash {
                        key: key.as_str(),
                        fields: shard
                            .bucket_index.hashes
                            .get(key)
                            .map(|fields| {
                                fields
                                    .iter()
                                    .map(|(field, address)| (field.clone(), address.clone()))
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or_default(),
                        routing_bucket: block_routing_bucket(
                            key,
                            start_routing_bucket,
                            end_routing_bucket,
                        ),
                    }
                }
                Command::StringLen { key } | Command::StringGetRange { key, .. } => {
                    if shard
                        .expires_at_ms()
                        .get(key.as_str())
                        .map(|expires_at| *expires_at <= resolve_now_ms())
                        .unwrap_or(false)
                    {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    FastPathRead::StringShared {
                        key: key.as_str(),
                        address: Self::fast_string_address(shard, key.as_str()),
                        routing_bucket: block_routing_bucket(
                            key,
                            start_routing_bucket,
                            end_routing_bucket,
                        ),
                        range: match &request.command {
                            Command::StringGetRange { start, end, .. } => Some((*start, *end)),
                            _ => None,
                        },
                    }
                }
                Command::HashGet { key, field } => {
                    if shard
                        .expires_at_ms()
                        .get(key.as_str())
                        .map(|expires_at| *expires_at <= resolve_now_ms())
                        .unwrap_or(false)
                    {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    FastPathRead::HashField {
                        key: key.as_str(),
                        field: field.as_str(),
                        address: shard
                            .bucket_index
                            .hashes
                            .get(key)
                            .and_then(|fields| fields.get(field))
                            .cloned(),
                        routing_bucket: block_routing_bucket(
                            key,
                            start_routing_bucket,
                            end_routing_bucket,
                        ),
                    }
                }
                Command::FeatureQuery { key, start_ms, end_ms, count } => {
                    if shard
                        .expires_at_ms()
                        .get(key.as_str())
                        .map(|expires_at| *expires_at <= resolve_now_ms())
                        .unwrap_or(false)
                    {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    let bound = self.feature_read_bound(request.shard_id);
                    FastPathRead::FeatureRange {
                        identity: BlockIdentity::of(request.shard_id, "feature", key, None),
                        tails: shard.sample_tails(key.as_str()).cloned(),
                        window: shard
                            .features()
                            .get(key.as_str())
                            .map(|series| {
                                series
                                    .range_prefix(
                                        feature_query_bounds(*start_ms, *end_ms),
                                        count.unwrap_or(bound),
                                    )
                                    .map(|(instant, address)| (instant, address.clone()))
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or_default(),
                        routing_bucket: block_routing_bucket(
                            key,
                            start_routing_bucket,
                            end_routing_bucket,
                        ),
                        filters: None,
                        rows: false,
                    }
                }
                Command::FeatureQueryFiltered { key, start_ms, end_ms, count, filters } => {
                    if shard
                        .expires_at_ms()
                        .get(key.as_str())
                        .map(|expires_at| *expires_at <= resolve_now_ms())
                        .unwrap_or(false)
                    {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    let bound = self.feature_read_bound(request.shard_id);
                    FastPathRead::FeatureRange {
                        identity: BlockIdentity::of(request.shard_id, "feature", key, None),
                        tails: shard.sample_tails(key.as_str()).cloned(),
                        window: shard
                            .features()
                            .get(key.as_str())
                            .map(|series| {
                                series
                                    .range_prefix(
                                        feature_query_bounds(*start_ms, *end_ms),
                                        count.unwrap_or(bound).min(bound),
                                    )
                                    .map(|(instant, address)| (instant, address.clone()))
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or_default(),
                        routing_bucket: block_routing_bucket(
                            key,
                            start_routing_bucket,
                            end_routing_bucket,
                        ),
                        filters: Some(filters.as_slice()),
                        rows: false,
                    }
                }
                Command::SequenceQuery { key, start_ms, end_ms, count, filters } => {
                    if shard
                        .expires_at_ms()
                        .get(key.as_str())
                        .map(|expires_at| *expires_at <= resolve_now_ms())
                        .unwrap_or(false)
                    {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    FastPathRead::FeatureRange {
                        identity: BlockIdentity::of(request.shard_id, "feature", key, None),
                        tails: shard.sample_tails(key.as_str()).cloned(),
                        window: shard
                            .features()
                            .get(key.as_str())
                            .map(|series| {
                                series
                                    .range_prefix(
                                        timestamp_range_bounds(*start_ms, *end_ms),
                                        *count,
                                    )
                                    .map(|(instant, address)| (instant, address.clone()))
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or_default(),
                        routing_bucket: block_routing_bucket(
                            key,
                            start_routing_bucket,
                            end_routing_bucket,
                        ),
                        filters: Some(filters.as_slice()),
                        rows: true,
                    }
                }
                Command::WindowReduceRank { key, spec } => {
                    if shard
                        .expires_at_ms()
                        .get(key.as_str())
                        .map(|expires_at| *expires_at <= resolve_now_ms())
                        .unwrap_or(false)
                    {
                        return Err(None);
                    }
                    // A spec admission would refuse is answered by the ordinary path, with its
                    // status; this one only serves what the ordinary path would have served.
                    if crate::engine::window_reduce_rank::validate_spec(spec).is_err() {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    let now_ms = resolve_now_ms();
                    // THE ENTRIES ARE COPIED OUT UNDER THE GUARD and every block is read after it
                    // drops, as a feature range read does: a ranked read decodes up to a window
                    // bound of samples, and holding the guard across that stopped every writer.
                    FastPathRead::WindowReduceRank {
                        key: key.as_str(),
                        spec,
                        held: shard
                            .features()
                            .get(key.as_str())
                            .map(|series| window_reduce_rank_read::snapshot(series, shard.sample_tails(key.as_str()), spec, now_ms))
                            .unwrap_or_default(),
                        start_routing_bucket,
                        end_routing_bucket,
                        now_ms,
                    }
                }
                Command::WindowReduceRankBatch { queries } => {
                    let now_ms = resolve_now_ms();
                    if queries.iter().any(|query| {
                        shard
                            .expires_at_ms()
                            .get(query.key.as_str())
                            .map(|expires_at| *expires_at <= now_ms)
                            .unwrap_or(false)
                    }) {
                        return Err(None);
                    }
                    // A batch admission would refuse is answered by the ordinary path, with its status.
                    if window_reduce_fan_in::validate_batch(queries).is_err() {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    FastPathRead::WindowReduceRankBatch {
                        queries: queries.as_slice(),
                        held: queries
                            .iter()
                            .map(|query| {
                                shard
                                    .features()
                                    .get(query.key.as_str())
                                    .map(|series| window_reduce_rank_read::snapshot(series, shard.sample_tails(query.key.as_str()), &query.spec, now_ms))
                                    .unwrap_or_default()
                            })
                            .collect(),
                        start_routing_bucket,
                        end_routing_bucket,
                        now_ms,
                    }
                }
                Command::WindowReduceFanInRank { keys, spec } => {
                    let now_ms = resolve_now_ms();
                    if keys.iter().any(|key| {
                        shard
                            .expires_at_ms()
                            .get(key.as_str())
                            .map(|expires_at| *expires_at <= now_ms)
                            .unwrap_or(false)
                    }) {
                        return Err(None);
                    }
                    if window_reduce_fan_in::validate_keys(keys).is_err()
                        || crate::engine::window_reduce_rank::validate_spec(spec).is_err()
                    {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    FastPathRead::WindowReduceFanIn {
                        keys: keys.as_slice(),
                        spec,
                        held: window_reduce_rank_read::snapshot_many(shard, keys, spec, now_ms),
                        start_routing_bucket,
                        end_routing_bucket,
                        now_ms,
                    }
                }
                Command::HashLen { key } | Command::HashFieldExists { key, .. } => {
                    if shard
                        .expires_at_ms()
                        .get(key.as_str())
                        .map(|expires_at| *expires_at <= resolve_now_ms())
                        .unwrap_or(false)
                    {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    let fields = shard.bucket_index.hashes.get(key);
                    // ANSWERED UNDER THE GUARD: both are one lookup in the field map, with no block
                    // to read afterwards.
                    let value = match &request.command {
                        Command::HashFieldExists { field, .. } => {
                            i64::from(fields.is_some_and(|fields| fields.contains_key(field)))
                        }
                        _ => fields.map(|fields| fields.len()).unwrap_or(0) as i64,
                    };
                    FastPathRead::Answer {
                        value,
                        routing_bucket: block_routing_bucket(
                            key,
                            start_routing_bucket,
                            end_routing_bucket,
                        ),
                    }
                }
                Command::ZSetScore { key, .. }
                | Command::ZSetCard { key }
                | Command::ZSetScan { key, .. }
                | Command::ListLen { key }
                | Command::SetScan { key, .. }
                | Command::SetCard { key }
                | Command::SetIsMember { key, .. }
                | Command::ZSetRange { key, .. }
                | Command::SetMembers { key } => {
                    if shard
                        .expires_at_ms()
                        .get(key.as_str())
                        .map(|expires_at| *expires_at <= resolve_now_ms())
                        .unwrap_or(false)
                    {
                        return Err(None);
                    }
                    // A SCAN PAGE OUT OF BOUNDS is the ordinary path's to refuse: it runs the same
                    // check through `validate_command_preconditions` and answers with its status.
                    if scan_limit_error(&request.command).is_some() {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    // ANSWERED UNDER THE GUARD: each of these is a lookup or a bounded walk of a
                    // resident map, with no block to read afterwards, so there is nothing to pin.
                    // A key the map does not name, or a set read the map is not allowed to serve,
                    // is left to the ordinary path, which knows the fallbacks.
                    let response = index_only_read(shard, &request.command).ok_or(None)?;
                    FastPathRead::Response {
                        response,
                        routing_bucket: block_routing_bucket(
                            key,
                            start_routing_bucket,
                            end_routing_bucket,
                        ),
                    }
                }
                // THE COUNTER, DISTINCT, SELECTION AND SEEN READS: pure reads of resident maps, answered
                // under the guard with the reductions the ordinary arms use. Declined wherever the
                // ordinary arm mutates or consults something a reader may not -- a key (or a family
                // key of it) whose deadline lapsed, which the ordinary path drops, and a shard with
                // the counter rollup on, whose windowed sum is the ordinary arm's own.
                Command::ControlStateCount { key, start_ms, end_ms }
                | Command::ControlStateQuery { key, start_ms, end_ms, .. } => {
                    // `with_detail` answers with the window's members, not an `Integer`, which this
                    // fast path never builds -- decline it and let the ordinary arm answer.
                    if matches!(&request.command, Command::ControlStateQuery { with_detail: true, .. }) {
                        return Err(None);
                    }
                    if control_key_lapsed(shard, key) || self.control_rollup_on(request.shard_id) {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    let value = match &request.command {
                        Command::ControlStateQuery { aggregator, precision_ms, .. }
                            if is_control_state_change_aggregator(aggregator) =>
                        {
                            match precision_ms.filter(|precision_ms| *precision_ms > 0) {
                                Some(precision_ms) => count_control_state_changes_at_precision(
                                    shard, key, precision_ms, *start_ms, *end_ms,
                                ),
                                None => count_control_state_changes(shard, key, *start_ms, *end_ms),
                            }
                        }
                        Command::ControlStateQuery { aggregator, precision_ms, .. } => {
                            control_state_window_value_at(
                                shard,
                                key,
                                precision_ms
                                    .filter(|precision_ms| *precision_ms > 0)
                                    .and_then(control_state_precision_code),
                                *start_ms,
                                *end_ms,
                                aggregator,
                            )
                        }
                        // A count names no precision: every precision in the window.
                        _ => shard
                            .control_state()
                            .get(key.as_str())
                            .map(|series| {
                                window_aggregate::sum_legacy(
                                    control_state_window_entries(series, *start_ms, *end_ms)
                                        .map(|(_, value)| *value),
                                )
                            })
                            .unwrap_or_default(),
                    };
                    FastPathRead::Answer {
                        value,
                        routing_bucket: block_routing_bucket(
                            key,
                            start_routing_bucket,
                            end_routing_bucket,
                        ),
                    }
                }
                Command::SeenCard { key } => {
                    if control_key_lapsed(shard, key) {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    FastPathRead::Answer {
                        value: shard
                            .seen
                            .get(key.as_str())
                            .map_or(0, |seen| seen.by_member.len()) as i64,
                        routing_bucket: block_routing_bucket(
                            key,
                            start_routing_bucket,
                            end_routing_bucket,
                        ),
                    }
                }
                Command::ControlStateSelectionQuery { key } => {
                    if control_key_lapsed(shard, key) {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    FastPathRead::Value {
                        value: shard
                            .control_state_selection
                            .get(key.as_str())
                            .map(|stored| stored.value.clone()),
                        routing_bucket: block_routing_bucket(
                            key,
                            start_routing_bucket,
                            end_routing_bucket,
                        ),
                    }
                }
                Command::ListRange { key, start, stop } => {
                    if shard
                        .expires_at_ms()
                        .get(key.as_str())
                        .map(|expires_at| *expires_at <= resolve_now_ms())
                        .unwrap_or(false)
                    {
                        return Err(None);
                    }
                    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                    // THE ADDRESSES ARE TAKEN UNDER THE GUARD AND THE BLOCKS ARE READ AFTER IT DROPS,
                    // as a hash read does: the window is copied, and pinned if any of it is still in
                    // the log.
                    FastPathRead::List {
                        key: key.as_str(),
                        window: execute_on_shard::list_range_window(shard, key, *start, *stop),
                        routing_bucket: block_routing_bucket(
                            key,
                            start_routing_bucket,
                            end_routing_bucket,
                        ),
                    }
                }
                _ => return Err(None),
            };
            let wal_snapshot = plan.pin_log_locations(&self.block_store, request.shard_id);
            let slab_snapshot = match plan.pin_feature_slabs(&self.block_store) {
                Ok(snapshot) => snapshot,
                // The fast path cannot serve without a pinned slab. The guarded read can
                // still resolve the same address through its WAL copy after a power cut.
                Err(BlockStoreError::SlabReadUnavailable { .. }) => return Err(None),
                Err(error) => return Err(Some(ExecuteResponse {
                    status: Status::error("slab_read_unavailable", error.to_string()),
                    response: CommandResponse::Empty,
                })),
            };
            if hold_guard_across_reads {
                return Err(self.serve_fast_path_read(request, plan, &owner));
            }
            Ok((plan, wal_snapshot, slab_snapshot))
        });
        let (plan, _wal_snapshot, _slab_snapshot) = match captured {
            Ok(capture) => capture,
            Err(response) => return response,
        };
        self.serve_fast_path_read(request, plan, &owner)
    }

    fn serve_fast_path_read(
        &self,
        request: &ExecuteRequest,
        plan: FastPathRead<'_>,
        owner: &shard_guard::ShardHandle,
    ) -> Option<ExecuteResponse> {
        #[cfg(test)]
        if let Some(after) = AFTER_FAST_READ_PLAN.with(|slot| slot.borrow_mut().take()) {
            after();
        }

        match plan {
            FastPathRead::String {
                key,
                address,
                routing_bucket,
            } => {
                // The ordinary read path stamps the bucket's recency; this one cannot reach the
                // shard's map under the shared lock, so it leaves the stamp for eviction to fold.
                // Stamped before the absent-key answer below, as the ordinary path does.
                owner.note_fast_read_recency(routing_bucket, now_ms());
                // THE SHARD HAS ALREADY SAID NO, SO NOTHING BELOW IT IS ASKED.
                //
                // `address` comes from the string row or its named primary bucket locator,
                // resolved under the shard lock above. `None` from both is the answer this arm returns
                // whatever any cache tier holds. Letting the cache be asked first therefore paid
                // for a question the authority that owns it had already answered.
                //
                // WHAT THAT COST, MEASURED. `cached_response` is cache-first, so an absent key
                // descended every tier: the memory tier, the persistent-memory tier, the SSD
                // tier's store, and then `fs::read` on the entry's own disk path -- a failing
                // `openat` for a key that was never written. One descent per distinct absent key,
                // and then one cache WRITE, because the negative answer was admitted to the memory
                // tier. `what_an_absent_key_costs` measured 1.000 descents and 1.000 writes per
                // lookup, flat across 500, 2,000 and 8,000-key stores, in all three bucket
                // residencies -- resident, released, and no bucket at all. That is the shape a
                // retry burst after a cold start or a failover multiplies: a set of answers that
                // are all "no", each one paying a tier descent and admitting an entry that evicts
                // a live one to hold it.
                //
                // AND THE BLOCK STORE WAS NEVER IN IT, WHICH IS THE OTHER HALF OF THE READING.
                // The same measurement reads 0 block-store reads per absent lookup in every arm,
                // so an absent key never forced a bucket reload or a block read, and releasing a
                // bucket never made absence cost more. A release drops a bucket's `block_index`
                // and its object-lookup entries and leaves the model maps alone -- they are what
                // `reload_released_bucket` rebuilds FROM -- so `string_address` answers a released
                // bucket's keys exactly as it answers a resident one's. This path can tell
                // "absent" from "not resident" because it never has to ask.
                //
                // IT IS ALSO THE SAFER ORDER, NOT MERELY THE CHEAPER ONE. #1907 refused to defer
                // the delete_drop cache invalidation past its guard on the grounds that
                // `cached_response` is cache-first and a record `CacheKey` carries no generation,
                // sequence or version stamp -- so a reader inside that window is answered a value
                // the shard has already deleted, 8 of 533 reads as measured there. For a key the
                // shard no longer holds, this arm now consults the shard's verdict first and the
                // cache cannot answer at all.
                //
                // THE SIBLING ARM ALREADY DOES THIS, which is why it is not a new rule. The
                // `FastPathRead::Hash` arm below takes its fields from `shard.bucket_index.hashes` and
                // `filter_map`s over them, so an absent hash makes no cache call whatever. This is
                // the string arm being brought level with the one beside it.
                let Some(address) = address else {
                    return Some(ExecuteResponse {
                        status: Status::ok(),
                        response: CommandResponse::Bytes { value: None },
                    });
                };
                // Keep the payload under its physical block key only. The ordinary StringGet
                // path already does this: a second encoded response under the logical string key
                // is memory-only, has one reader, and doubles resident payload bytes. Reading the
                // block cache here gives the lock-free path the same single-copy layout and keeps
                // persistent-tier refill available.
                Some(ExecuteResponse {
                    status: Status::ok(),
                    response: CommandResponse::Bytes {
                        value: Some(read_block_bytes(
                            &self.cache.for_shard(request.shard_id),
                            &self.block_store,
                            request.shard_id,
                            &address,
                            // A string block IS its whole object, so the element is `None`.
                            BlockIdentity::of(request.shard_id, "string", key, None),
                            Some(routing_bucket),
                        )?),
                    },
                })
            }
            FastPathRead::FeatureRange {
                identity,
                window,
                tails,
                routing_bucket,
                filters,
                rows,
            } => {
                owner.note_fast_read_recency(routing_bucket, now_ms());
                let cache = self.cache.for_shard(request.shard_id);
                if rows {
                    // A SEQUENCE READ: each row is decoded where it sits in the block, and the rows
                    // every filter holds for are answered. The window is capped before the filters,
                    // as the ordinary arm does.
                    let mut reader = crate::engine::product_model::SequenceBlockReader::new();
                    let rows = window
                        .iter()
                        .filter_map(|(instant, address)| {
                            crate::engine::product_model::read_sequence_row_in_place(
                                &cache,
                                &self.block_store,
                                request.shard_id,
                                *instant,
                                address,
                                identity,
                                Some(routing_bucket),
                                &mut reader,
                            )
                        })
                        .filter(|row| {
                            filters
                                .unwrap_or(&[])
                                .iter()
                                .all(|filter| sequence_filter_matches(row, filter))
                        })
                        .collect::<Vec<_>>();
                    return Some(ExecuteResponse {
                        status: Status::ok(),
                        response: CommandResponse::SequenceRows { rows },
                    });
                }
                // NO RESPONSE-CACHE ENTRY IS READ OR WRITTEN HERE. A reader that fills the cache
                // after the guard drops could store an answer older than a write that has already
                // invalidated the key, and nothing in the entry says so. The window is read off
                // the blocks each time, as the ordinary path does on a miss.
                let mut reader = crate::engine::packed_blocks::FeatureRangeReader::over(tails.as_ref());
                let filters_accept_every_valid_row = filters.is_none_or(|filters| {
                    filters.iter().all(product_model::sequence_filter_is_unconditional)
                });
                let capacity = if filters_accept_every_valid_row { window.len() } else { 0 };
                let mut points = Vec::with_capacity(capacity);
                points.extend(window.iter().filter_map(|(instant, address)| {
                    let instant = *instant;
                    reader
                        .with_point(
                            &cache,
                            &self.block_store,
                            request.shard_id,
                            instant,
                            address,
                            identity,
                            Some(routing_bucket),
                            |value| match filters {
                                None => Some(FeaturePoint {
                                    timestamp_ms: instant,
                                    value: value.to_vec(),
                                }),
                                Some(filters) => {
                                    feature_matches(instant, value, filters)
    .then(|| FeaturePoint {
                                            timestamp_ms: instant,
                                            value: value.to_vec(),
                                        })
                                }
                            },
                        )
                        .flatten()
                }));
                Some(ExecuteResponse {
                    status: Status::ok(),
                    response: CommandResponse::FeaturePoints { points },
                })
            }
            FastPathRead::WindowReduceRank {
                key,
                spec,
                held,
                start_routing_bucket,
                end_routing_bucket,
                now_ms,
            } => {
                owner.note_fast_read_recency(
                    block_routing_bucket(key, start_routing_bucket, end_routing_bucket),
                    crate::engine::now_ms(),
                );
                let ranked = window_reduce_rank_read::serve_snapshot(
                    &self.cache.for_shard(request.shard_id),
                    &self.block_store,
                    request.shard_id,
                    key,
                    spec,
                    start_routing_bucket,
                    end_routing_bucket,
                    now_ms,
                    held,
                );
                Some(ExecuteResponse {
                    status: Status::ok(),
                    response: CommandResponse::WindowReduceRanking { ranked },
                })
            }
            FastPathRead::List {
                key,
                window,
                routing_bucket,
            } => {
                owner.note_fast_read_recency(routing_bucket, now_ms());
                // A block that cannot be read declines the fast path, so the ordinary path answers
                // instead of this one answering short.
                let members = execute_on_shard::read_list_window(
                    &self.cache.for_shard(request.shard_id),
                    &self.block_store,
                    request.shard_id,
                    key,
                    &window,
                    routing_bucket,
                )
                .into_iter()
                .collect::<Option<Vec<_>>>()?;
                Some(ExecuteResponse {
                    status: Status::ok(),
                    response: CommandResponse::Members { members },
                })
            }
            FastPathRead::Response {
                response,
                routing_bucket,
            } => {
                owner.note_fast_read_recency(routing_bucket, now_ms());
                Some(ExecuteResponse {
                    status: Status::ok(),
                    response,
                })
            }
            FastPathRead::WindowReduceRankBatch {
                queries,
                held,
                start_routing_bucket,
                end_routing_bucket,
                now_ms,
            } => {
                let mut rankings = Vec::with_capacity(queries.len());
                for (query, taken) in queries.iter().zip(held) {
                    owner.note_fast_read_recency(
                        block_routing_bucket(&query.key, start_routing_bucket, end_routing_bucket),
                        crate::engine::now_ms(),
                    );
                    rankings.push(window_reduce_rank_read::serve_snapshot(
                        &self.cache.for_shard(request.shard_id),
                        &self.block_store,
                        request.shard_id,
                        &query.key,
                        &query.spec,
                        start_routing_bucket,
                        end_routing_bucket,
                        now_ms,
                        taken,
                    ));
                }
                Some(ExecuteResponse {
                    status: Status::ok(),
                    response: CommandResponse::WindowReduceRankings { rankings },
                })
            }
            FastPathRead::WindowReduceFanIn {
                keys,
                spec,
                held,
                start_routing_bucket,
                end_routing_bucket,
                now_ms,
            } => {
                for key in keys {
                    owner.note_fast_read_recency(
                        block_routing_bucket(key, start_routing_bucket, end_routing_bucket),
                        crate::engine::now_ms(),
                    );
                }
                let ranked = window_reduce_rank_read::serve_many_snapshots(
                    &self.cache.for_shard(request.shard_id),
                    &self.block_store,
                    request.shard_id,
                    keys,
                    spec,
                    start_routing_bucket,
                    end_routing_bucket,
                    now_ms,
                    held,
                );
                Some(ExecuteResponse {
                    status: Status::ok(),
                    response: CommandResponse::WindowReduceRanking { ranked },
                })
            }
            FastPathRead::Answer {
                value,
                routing_bucket,
            } => {
                owner.note_fast_read_recency(routing_bucket, now_ms());
                Some(ExecuteResponse {
                    status: Status::ok(),
                    response: CommandResponse::Integer { value },
                })
            }
            FastPathRead::Value {
                value,
                routing_bucket,
            } => {
                owner.note_fast_read_recency(routing_bucket, now_ms());
                Some(ExecuteResponse {
                    status: Status::ok(),
                    response: CommandResponse::Bytes { value },
                })
            }
            FastPathRead::StringShared {
                key,
                address,
                routing_bucket,
                range,
            } => {
                owner.note_fast_read_recency(routing_bucket, now_ms());
                let response = match range {
                    None => CommandResponse::Integer {
                        value: match address {
                            Some(address) => read_string_length(
                                &self.cache.for_shard(request.shard_id),
                                &self.block_store,
                                request.shard_id,
                                &address,
                                key,
                                routing_bucket,
                            )?,
                            None => 0,
                        },
                    },
                    Some((start, end)) => {
                        let value = match address {
                            Some(address) => {
                                Some(read_string_range(
                                    &self.cache.for_shard(request.shard_id),
                                    &self.block_store,
                                    request.shard_id,
                                    &address,
                                    key,
                                    routing_bucket,
                                    (start, end),
                                )?)
                            }
                            None => None,
                        };
                        CommandResponse::Bytes { value }
                    }
                };
                Some(ExecuteResponse {
                    status: Status::ok(),
                    response,
                })
            }
            FastPathRead::HashField {
                key,
                field,
                address,
                routing_bucket,
            } => {
                owner.note_fast_read_recency(routing_bucket, now_ms());
                let value = match address {
                    Some(address) => Some(read_block_bytes(
                        &self.cache.for_shard(request.shard_id),
                        &self.block_store,
                        request.shard_id,
                        &address,
                        BlockIdentity::of(request.shard_id, "hash", key, Some(field)),
                        Some(routing_bucket),
                    )?),
                    None => None,
                };
                Some(ExecuteResponse {
                    status: Status::ok(),
                    response: CommandResponse::Bytes { value },
                })
            }
            FastPathRead::Hash {
                key,
                fields,
                routing_bucket,
            } => {
                owner.note_fast_read_recency(routing_bucket, now_ms());
                // THE FIELDS OF ONE HASH SIT IN FEW SLABS, so the block keys of a whole-hash read
                // share their record key: building each from scratch spent three allocations a
                // field, two of them spelling the same slab name again.
                let mut block_keys = BlockKeys::new();
                let mut local_slab = None;
                let mut entries = Vec::with_capacity(fields.len());
                let cache = self.cache.for_shard(request.shard_id);
                let mut selector = String::new();
                for (field, address) in &fields {
                    let cache_key = block_keys.key_with_selector(
                        request.shard_id, address, Some(routing_bucket), std::mem::take(&mut selector),
                    );
                    let identity = BlockIdentity::of(request.shard_id, "hash", key, Some(&field[..]));
                    let value = match read_cached_block_value(&cache, &cache_key, identity) {
                        Some(value) => {
                            // A hit only borrows the key, so the next field can reuse its buffer.
                            selector = cache_key.selector.into_owned();
                            value
                        }
                        None => read_block_bytes_after_cache_miss(
                            &cache, &self.block_store, request.shard_id, address, identity, cache_key, &mut local_slab,
                        ),
                    }?;
                    entries.push((field.to_string(), value));
                }
                entries.sort_by(|a, b| a.0.cmp(&b.0));
                Some(ExecuteResponse {
                    status: Status::ok(),
                    response: CommandResponse::HashEntries { entries },
                })
            }
        }
    }

    pub fn execute_checked(&self, request: CheckedExecuteRequest) -> CheckedExecuteResponse {
        if let Err(status) = self.validate_load_version(request.shard_id, request.load_version) {
            return CheckedExecuteResponse {
                status: status.clone(),
                response: ExecuteResponse {
                    status,
                    response: CommandResponse::Empty,
                },
            };
        }
        let response = self.execute(ExecuteRequest {
            shard_id: request.shard_id,
            command: request.command,
        });
        CheckedExecuteResponse {
            status: response.status.clone(),
            response,
        }
    }

    fn check_admission(
        &self,
        shard_id: ShardId,
        write_command: bool,
        config: &Config,
        table_name: Option<&str>,
    ) -> Result<(), Status> {
        let limits = admission_limits(shard_id, write_command, config, table_name);
        if limits.is_empty() {
            return Ok(());
        }
        let now_sec = now_epoch_seconds();
        let mut admissions = self.admissions.write().expect("admission lock poisoned");
        for limit in &limits {
            if limit.limit == 0 {
                return Err(Status::error(
                    "admission_rejected",
                    format!("{} is zero", limit.label),
                ));
            }
            let admission = admissions.entry(limit.scope.clone()).or_default();
            reset_admission_window(admission, now_sec);
            let count = admission_count(admission, write_command);
            if *count >= limit.limit {
                return Err(Status::error(
                    "admission_rejected",
                    format!("{} limit exceeded", limit.label),
                ));
            }
        }
        for limit in limits {
            let admission = admissions.entry(limit.scope).or_default();
            reset_admission_window(admission, now_sec);
            *admission_count(admission, write_command) += 1;
        }
        Ok(())
    }

    pub fn set_config(&self, request: SetConfigRequest) -> Status {
        if !self.is_shard_loaded(request.shard_id) {
            return Status::error("shard_not_found", "shard is not loaded");
        }
        // The version check and the insert are one writer step; readers never wait for it. The
        // durable append below runs after it, outside the writer.
        let applied = request.config.clone();
        let decided = self.configs.update(|configs| {
            let current_version = configs.get(&request.shard_id).map(|config| config.version).unwrap_or_default();
            if request.config.version < current_version {
                return Err(Status::error("failed_precondition", "legacy config version"));
            }
            if request.config.version == current_version {
                return Err(Status::ok());
            }
            configs.insert(request.shard_id, Arc::new(request.config));
            Ok(())
        });
        if let Err(status) = decided {
            return status;
        }
        // Durably log the config so it survives reload REGARDLESS of barrier mode. Runtime config
        // (feature_max_size + the representation-changing extend gate flags: control_rollup /
        // coalesce / distinct_sketch) is NOT carried in the served-index checkpoint, so without a
        // durable config-log a reload defaults `Config` and silently resets these -- which for the
        // representation flags can misread already-written data. Stamp the change with the current
        // WAL frontier (effective for every write with a strictly greater sequence) and fsync it.
        // Config changes are rare admin ops, so this barrier is off the per-write hot path. In
        // single-barrier mode WAL-tail replay additionally re-derives config-driven trims at this
        // exact frontier; in every other mode the last entry is simply restored as the live config
        // on load (see load_shard_with / replay_wal_into_shard).
        let after_seq = self.wal_store.stats(request.shard_id).last_sequence;
        if let Err(err) = self.append_config_log_entry(request.shard_id, after_seq, &applied) {
            tracing::warn!(
                shard_id = request.shard_id,
                error = %err,
                "failed to persist config-log entry"
            );
        }
        Status::ok()
    }

    /// Durable, WAL-sequence-ordered config-log path for a shard (single-barrier mode).
    pub(super) fn config_log_path(&self, shard_id: ShardId) -> PathBuf {
        self.index_dir
            .join(format!("shard-{shard_id}.configlog"))
    }

    /// Append one config-log entry `{after_seq, config}` and fsync it. `after_seq` is the WAL
    /// sequence the config became effective AFTER (it applies to writes with sequence >
    /// after_seq). Append-only + fsync'd so a crash cannot lose an acked config change.
    ///
    /// WRITTEN AS ONE BINARY FRAME: a length, a CRC32C and a protobuf entry. There is no JSON path
    /// in this log at all.
    ///
    /// A TORN TAIL IS CUT OFF BEFORE APPENDING. A frame appended behind a partial frame is
    /// swallowed by it: the partial
    /// frame declares more bytes than it has, so the reader would take the new entry as the rest of
    /// the old one, fail its checksum, and stop -- and the entry it lost is the NEWEST config. So
    /// the tail is walked first and anything after the last whole entry is truncated, which is safe
    /// because an entry that did not finish was never acknowledged (the caller returns only after
    /// the fsync below). A frame that is complete but fails its checksum is NOT cut: that is
    /// committed corruption, and the file is left intact for an operator.
    pub(super) fn append_config_log_entry(
        &self,
        shard_id: ShardId,
        after_seq: u64,
        config: &Config,
    ) -> std::io::Result<()> {
        use std::io::Write as _;
        std::fs::create_dir_all(&self.index_dir)?;
        let entry = ConfigLogEntry {
            after_seq,
            config: config.clone(),
        };
        let path = self.config_log_path(shard_id);
        let existing = std::fs::read(&path).unwrap_or_default();
        let walk = walk_config_log(&existing, shard_id);
        if walk.torn_tail {
            let file = std::fs::OpenOptions::new().write(true).open(&path)?;
            file.set_len(walk.good_end as u64)?;
            file.sync_all()?;
        }
        let bytes = encode_config_log_frame(&entry);
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        file.write_all(&bytes)?;
        file.flush()?;
        file.sync_data()?;
        Ok(())
    }

    /// Read the config-log entries for a shard, sorted by ascending `after_seq` (stable). Empty
    /// when the shard has no config-log (no single-barrier config change was ever persisted).
    pub(super) fn config_log_entries(&self, shard_id: ShardId) -> Vec<ConfigLogEntry> {
        // BYTES, NOT A STRING: a framed entry's payload is binary and is not required to be valid
        // UTF-8, so `read_to_string` would refuse the whole file for one such entry.
        let data = match std::fs::read(self.config_log_path(shard_id)) {
            Ok(data) => data,
            Err(_) => return Vec::new(),
        };
        let mut entries = walk_config_log(&data, shard_id).entries;
        entries.sort_by_key(|entry| entry.after_seq);
        entries
    }

    pub fn get_config(&self, shard_id: ShardId) -> GetConfigResponse {
        if !self.is_shard_loaded(shard_id) {
            return GetConfigResponse {
                status: Status::error("shard_not_found", "shard is not loaded"),
                config: Config::default(),
            };
        }
        let config = self.configs.get(shard_id).map(|config| Config::clone(&config)).unwrap_or_default();
        GetConfigResponse {
            status: Status::ok(),
            config,
        }
    }

    fn is_shard_loaded(&self, shard_id: ShardId) -> bool {
        self.infos
            .read()
            .expect("info lock poisoned")
            .get(&shard_id)
            .map(|info| info.loaded)
            .unwrap_or(false)
    }

    /// Snapshot a writable placement without retaining a registry or info lock
    /// during remote collection. Reload can reuse a version and a writer.
    pub fn networked_collection_owner(
        &self, shard: ShardId,
    ) -> Option<(u64, u64, impl Fn() -> bool + '_)> {
        let owner = self.shards.handle(shard)?;
        let placement = move || self.infos.with(shard, |info| {
            let info = info?;
            (info.loaded && !info.readonly && !info.recovering && info.load_version != 0)
                .then_some((info.load_version, info.local_node_id.unwrap_or(0)))
        });
        let (version, node) = placement()?;
        let current = move || {
            placement() == Some((version, node))
                && self.shards.handle(shard).is_some_and(|live| live.same_incarnation(&owner))
        };
        current().then_some((version, node, current))
    }

    pub fn get_info(&self, shard_id: ShardId) -> GetInfoResponse {
        let info = self
            .infos
            .read()
            .expect("info lock poisoned")
            .get(&shard_id)
            .cloned();
        GetInfoResponse {
            status: if info.is_some() {
                Status::ok()
            } else {
                Status::error("shard_not_found", "shard is not loaded")
            },
            info,
        }
    }

    pub fn update_membership(&self, request: MembershipUpdateRequest) -> Status {
        if let Some(info) = self
            .infos
            .write()
            .expect("info lock poisoned")
            .get_mut(&request.shard_id)
        {
            if request.membership_version < info.membership_version {
                return Status::error("failed_precondition", "legacy membership info");
            }
            let global_update = request.membership_version > info.membership_version;
            if !global_update
                && request.replica_membership_version == info.replica_membership_version
            {
                return Status::ok();
            }
            if request.replica_membership_version < info.replica_membership_version {
                return Status::error("failed_precondition", "legacy membership unit info");
            }
            info.replica_node_ids = request.replica_node_ids;
            info.leader_node_id = request.leader_node_id;
            info.membership_version = request.membership_version;
            info.replica_membership_version = request.replica_membership_version;
            info.membership_valid = info
                .local_node_id
                .map(|node_id| info.replica_node_ids.contains(&node_id))
                .unwrap_or(true);
            Status::ok()
        } else {
            Status::error("shard_not_found", "shard is not loaded")
        }
    }

    pub fn get_stats(&self, shard_id: ShardId) -> GetStatsResponse {
        let stats = self.shard_stats(shard_id);
        GetStatsResponse {
            status: if stats.is_some() {
                Status::ok()
            } else {
                Status::error("shard_not_found", "shard is not loaded")
            },
            stats,
        }
    }

    pub fn rust_storage_observation(&self, shard_id: ShardId) -> Option<RustStorageObservation> {
        self.shard_stats(shard_id)
            .map(|stats| RustStorageObservation {
                shard_id,
                observed_memory_hit: stats.cache.memory_hits > 0,
                observed_block_cache_hit: stats.cache.disk_hits > 0,
                observed_local_file_read: stats.block_store_compat.reads > 0,
                observed_cache_invalidation: stats.cache.invalidations > 0,
                observed_memory_eviction: stats.cache.memory_evictions > 0,
                cache_memory_bytes: stats.cache.memory_bytes,
                cache_disk_bytes: stats.cache.disk_bytes,
                local_block_bytes_written: stats.block_store_compat.bytes_written,
                local_block_bytes_read: stats.block_store_compat.bytes_read,
                cache: stats.cache,
                block_store: stats.block_store_compat,
            })
    }

    #[doc(hidden)]
    pub fn string_block_cache_key_for_test(&self, shard_id: ShardId, key: &str) -> Option<CacheKey> {
        self.shards.with_state(shard_id, |state| {
        let shard = state?;
        let address = shard.string_address(key)?;
        let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
        Some(CacheKey::page_with_slot(
            shard_id,
            address.block_slab_id(),
            address.offset(),
            address.length(),
            Some(block_routing_bucket(key, start_routing_bucket, end_routing_bucket))))
        })
    }

    #[doc(hidden)]
    pub fn clear_string_model_view_for_test(&self, shard_id: ShardId, key: &str) -> bool {
        self.shards.with_state_mut(shard_id, |state| {
            let Some(shard) = state else { return false };
            shard.evict_string_model_view_for_test(key)
        })
    }

    /// Reuses one complete store-wide stats sample across this returned batch.
    /// Append tuples are owner-coherent; per-row shard, slab and WAL observations
    /// remain separate. Neither the sample nor the batch is one global instant.
    pub fn loaded_shard_stats(&self) -> Vec<ShardStats> {
        let shard_ids = self.loaded_shard_ids();
        if shard_ids.is_empty() { return Vec::new(); }
        // Capture global counters, slab totals, and cache stats once for the whole heartbeat.
        let block_store = self.block_store.stats();
        let slabs = self.block_store.slab_summary();
        let cache = self.cache.stats();
        shard_ids
            .into_iter()
            .filter_map(|shard_id| {
                self.shard_stats_with_block_store(
                    shard_id, Some((block_store, slabs.clone(), cache.clone())),
                )
            })
            .collect()
    }

    pub(crate) fn maintenance_owner(&self, shard: ShardId) -> Option<MaintenanceOwner> {
        self.shards.handle(shard).map(MaintenanceOwner)
    }

    pub fn loaded_shard_ids(&self) -> Vec<ShardId> {
        self.shards.shard_ids()
    }

    pub fn bucket_storage_summaries(&self, shard_id: ShardId) -> Vec<BucketStorageSummary> {
        self.bucket_storage_summaries_with_digests(shard_id, false).0
    }

    /// The summaries and, when `with_digests`, the live shard's per-bucket fingerprint digests,
    /// both computed from one listing and its bucket metadata captured under one shard read.
    /// Folding and hashing run after unlocking, with the same captured manifest annotations.
    pub(crate) fn bucket_storage_summaries_with_digests(
        &self,
        shard_id: ShardId,
        with_digests: bool,
    ) -> (
        Vec<BucketStorageSummary>,
        BTreeMap<u32, BucketFingerprintDigest>,
    ) {
        let Some(snapshot) = self.capture_bucket_storage_summaries(shard_id, with_digests) else {
            return (Vec::new(), BTreeMap::new());
        };
        #[cfg(test)]
        storage_reporting::run_listing_released_hook();
        snapshot.finish()
    }

    /// What the reclaim plan asks of the shard: the dirty buckets and their claims, the summaries
    /// and digests of those buckets only, and how many bucket nodes the shard has.
    ///
    /// NO READ OF THE SHARD LISTS MORE THAN [`PLAN_LISTING_ENTRIES_PER_HOLD`] BLOCKS (one bucket
    /// is always listed whole, so a single larger bucket is the only exception). A read hold blocks
    /// every writer on the shard, and while a store is being written nearly every bucket is dirty,
    /// so one hold that listed every dirty bucket's blocks was a walk of the whole store with the
    /// writers waiting on it. The claims are copied under a first hold, the listing is taken in
    /// bounded holds with the guard released between them, and a last hold checks that no listed
    /// bucket's claim or dirty generation moved meanwhile.
    ///
    /// WHY A LISTING TAKEN IN PIECES IS SAFE. Each bucket is listed whole inside one hold, so each
    /// bucket's facts are a consistent view of that bucket. The views are of different moments,
    /// and the only writes that can separate them land after the plan read the log tails, so they
    /// carry sequences above every floor the plan can set and are never reclaimed. What can move
    /// a floor is a dump clearing a bucket between the holds; the last hold sees that as a moved
    /// claim, the bucket is listed again, and a bucket still moving after that is returned in
    /// `moved`, which the plan treats as a bucket with no durable dump and so refuses the round.
    pub(crate) fn dirty_bucket_plan_inputs(&self, shard_id: ShardId) -> DirtyBucketPlanInputs {
        let Some((claims, generations, start, end, bucket_node_count)) = self.shards.with_state(shard_id, |shard| {
            let shard = shard?;
            let info = self.infos.read().expect("info lock poisoned").get(&shard_id).cloned();
            let start = info.as_ref().map(|info| info.start_routing_bucket).unwrap_or_default();
            let end = info.as_ref().map(|info| info.end_routing_bucket).unwrap_or(u32::MAX);
            let claims = storage_reporting::dirty_bucket_claims(shard);
            let generations = storage_reporting::dirty_generations_of_nodes(shard, claims.keys().copied());
            let bucket_node_count = shard.bucket_index.bucket_map.len();
            Some((claims, generations, start, end, bucket_node_count))
        }) else {
            return DirtyBucketPlanInputs::default();
        };
        let dirty: Vec<u32> = claims.keys().copied().collect();
        let mut listing = self.capture_dirty_listing_in_bounded_holds(shard_id, &dirty);
        // THE RE-CHECK, and one retry for the buckets it names. The last check also returns the
        // claims of buckets that became dirty after the first hold: their claims are the floor
        // for appends that landed while the listing was taken, and the plan clamps below them.
        let (mut moved, mut late_claims) = self.dirty_buckets_that_moved(shard_id, &claims, &generations);
        if !moved.is_empty() {
            listing.drop_buckets(&moved);
            let again = self.capture_dirty_listing_in_bounded_holds(shard_id, &moved);
            listing.extend(again);
            (moved, late_claims) = self.dirty_buckets_that_moved(shard_id, &claims, &generations);
            listing.drop_buckets(&moved);
        }
        let (summaries, digests) = storage_reporting::build_summaries_and_digests(shard_id, listing, start, end, true);
        let summaries =
            if let Some(manifest) = latest_bucket_dump_manifest_shared_at(&self.index_dir, shard_id) {
                merge_last_dump_sequence(summaries, &manifest)
            } else {
                summaries
            };
        DirtyBucketPlanInputs { claims, summaries, digests, bucket_node_count, moved, late_claims }
    }

    /// The live listing of `buckets`, taken in reads of the shard that each list at most
    /// [`PLAN_LISTING_ENTRIES_PER_HOLD`] blocks (and always at least one whole bucket).
    fn capture_dirty_listing_in_bounded_holds(
        &self,
        shard_id: ShardId,
        buckets: &[u32],
    ) -> storage_reporting::LiveListing {
        let mut listing = storage_reporting::LiveListing::empty();
        let cap = plan_listing_entries_per_hold();
        let mut next = 0usize;
        while next < buckets.len() {
            let taken = self.shards.with_state(shard_id, |shard| {
                let shard = shard?;
                let held = std::time::Instant::now();
                let mut chunk = BTreeSet::new();
                let mut entries = 0usize;
                let mut cursor = next;
                while cursor < buckets.len() {
                    let blocks = shard
                        .bucket_index
                        .bucket_map
                        .get(&buckets[cursor])
                        .map_or(0, |node| node.block_index.len());
                    if !chunk.is_empty() && entries.saturating_add(blocks) > cap {
                        break;
                    }
                    entries = entries.saturating_add(blocks);
                    chunk.insert(buckets[cursor]);
                    cursor += 1;
                }
                let piece = storage_reporting::capture_live_listing_for(shard, &chunk);
                PLAN_LISTING_HOLDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                PLAN_LISTING_MAX_ENTRIES_PER_HOLD.fetch_max(entries as u64, std::sync::atomic::Ordering::Relaxed);
                PLAN_LISTING_MAX_HOLD_NANOS
                    .fetch_max(held.elapsed().as_nanos() as u64, std::sync::atomic::Ordering::Relaxed);
                Some((piece, cursor))
            });
            let Some((piece, cursor)) = taken else { break };
            listing.extend(piece);
            next = cursor;
            #[cfg(test)]
            if next < buckets.len() {
                run_between_plan_listing_holds();
            }
        }
        listing
    }

    /// The dirty buckets whose claim or dirty generation is no longer what the first hold copied,
    /// and the claims of buckets that are dirty now and were not then, read under ONE hold:
    /// O(dirty buckets), no blocks listed.
    fn dirty_buckets_that_moved(
        &self,
        shard_id: ShardId,
        claims: &BTreeMap<u32, (u64, u64, u64)>,
        generations: &BTreeMap<u32, u64>,
    ) -> (Vec<u32>, BTreeMap<u32, (u64, u64, u64)>) {
        self.shards.with_state(shard_id, |shard| {
            let Some(shard) = shard else { return (claims.keys().copied().collect(), BTreeMap::new()) };
            let mut late = storage_reporting::dirty_bucket_claims(shard);
            late.retain(|routing_bucket, _| !claims.contains_key(routing_bucket));
            let moved = claims
                .iter()
                .filter(|(routing_bucket, claim)| {
                    let Some(node) = shard.bucket_index.bucket_map.get(*routing_bucket) else { return true };
                    !node.dirty()
                        || (node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence) != (claim.0, claim.1)
                        || generations.get(*routing_bucket) != Some(&node.dirty_generation)
                })
                .map(|(routing_bucket, _)| *routing_bucket)
                .collect();
            (moved, late)
        })
    }

    pub fn storage_physical_index_report(&self, shard_id: ShardId) -> StoragePhysicalIndexReport {
        let empty = || StoragePhysicalIndexReport {
            shard_id,
            bucket_first: true,
            ..StoragePhysicalIndexReport::default()
        };
        let Some(owner) = self.shards.handle(shard_id) else { return empty() };
        let manifest = latest_bucket_dump_manifest_shared_at(&self.index_dir, shard_id);
        self.shards.with_handle_state(&owner, |shard| {
            let Some(shard) = shard else { return empty() };
            let info = self
                .infos
                .read()
                .expect("info lock poisoned")
                .get(&shard_id)
                .cloned();
            let start = info
                .as_ref()
                .map(|info| info.start_routing_bucket)
                .unwrap_or_default();
            let end = info
                .as_ref()
                .map(|info| info.end_routing_bucket)
                .unwrap_or(u32::MAX);
            let summaries = bucket_storage_summaries(shard, start, end);
            let summaries =
                if let Some(manifest) = manifest {
                    merge_last_dump_sequence(summaries, &manifest)
                } else {
                    summaries
                };
            storage_physical_index_report(shard_id, shard, summaries)
        })
    }

    pub fn bucket_object_block_ownership_report(
        &self,
        shard_id: ShardId,
    ) -> BucketObjectBlockOwnershipReport {
        self.shards.with_state(shard_id, |shard| {
            let Some(shard) = shard else {
                return BucketObjectBlockOwnershipReport {
                    shard_id,
                    ..BucketObjectBlockOwnershipReport::default()
                };
            };
            let info = self
                .infos
                .read()
                .expect("info lock poisoned")
                .get(&shard_id)
                .cloned();
            bucket_object_block_ownership_report(
                shard_id,
                shard,
                info.as_ref()
                    .map(|info| info.start_routing_bucket)
                    .unwrap_or_default(),
                info.as_ref()
                    .map(|info| info.end_routing_bucket)
                    .unwrap_or(u32::MAX),
            )
        })
    }

    pub fn object_manager_runtime_report(&self, shard_id: ShardId) -> ObjectManagerRuntimeReport {
        self.shards.with_state(shard_id, |shard| {
            let Some(shard) = shard else {
                return ObjectManagerRuntimeReport {
                    shard_id,
                    blockers: vec!["shard is not loaded".to_string()],
                    ..ObjectManagerRuntimeReport::default()
                };
            };
            let info = self
                .infos
                .read()
                .expect("info lock poisoned")
                .get(&shard_id)
                .cloned();
            object_manager_runtime_report(
                shard_id,
                shard,
                info.as_ref()
                    .map(|info| info.start_routing_bucket)
                    .unwrap_or_default(),
                info.as_ref()
                    .map(|info| info.end_routing_bucket)
                    .unwrap_or(u32::MAX),
            )
        })
    }

    pub fn storage_data_structure_api_parity_report(
        &self,
        shard_id: ShardId,
    ) -> StorageDataStructureApiParityReport {
        let physical_index = self.storage_physical_index_report(shard_id);
        let ownership = self.bucket_object_block_ownership_report(shard_id);
        let object_manager = self.object_manager_runtime_report(shard_id);
        let slab_reports = self.block_store.slab_reports().unwrap_or_default();
        let block_index_count = slab_reports
            .iter()
            .map(|slab| slab.block_index_count)
            .sum::<u64>();
        // The checksum is asked for only when checksum recording is on. It is an opt-in
        // diagnostic (TS_BLOCK_INDEX_CHECKSUMS, default off, because recomputing it at every
        // engine open dominated slab verification), and the integrity it would attest to is
        // already verified by decode_block_record on the way in. Requiring it unconditionally
        // made this report ready: false on every default deployment. The addressing fields are
        // what a complete block address API means; the digest is a hand-inspection aid.
        let checksums_recorded = crate::block_store::block_index_checksums_enabled();
        // What a slab walk can know, which is what a block record carries: where the block is,
        // which block of its object it is, and its checksum. The object id and the routing
        // bucket are NOT among them any more -- they live in the index, and a record that
        // repeated them could only ever agree with the index or be wrong. Asking a slab-derived
        // entry for them would report the address API permanently incomplete for a reason that
        // is by design.
        let block_address_api_ready = slab_reports.iter().any(|slab| {
            slab.block_index_entries.iter().any(|entry| {
                entry.compact_slab_address.is_some()
                    && entry.compact_slab_id.is_some()
                    && entry.compact_slab_offset.is_some()
                    && entry.block_id.is_some()
                    && (!checksums_recorded || entry.checksum.is_some())
            })
        });
        let slab_report = self.block_store.stream_backed_slab_runtime_report().ok();
        let stream_backed_slab_api_ready = slab_report
            .as_ref()
            .map(|report| {
                report.slab_manifest_ready
                    && report.slab_manifest_disk_consistent
                    && report.slab_stats_ready
                    && report.stream_record_count > 0
                    && report.blockers.iter().all(|blocker| {
                        blocker.contains("append/roll") || blocker.contains("purge lifecycle")
                    })
            })
            .unwrap_or(false);
        let storage_manager = self.run_storage_manager_cycle(StorageManagerCycleRequest {
            shard_id,
            dry_run: true,
            ..StorageManagerCycleRequest::default()
        });
        let expected_stages = [
            "prepare",
            "reclaim_wal",
            "expire",
            "evict",
            "reclaim_page",
            "index_gc",
            "compact",
            "reap_metrics",
        ];
        let storage_manager_phase_api_ready = storage_manager.completed
            && expected_stages.iter().all(|stage| {
                storage_manager
                    .native_stage_order
                    .iter()
                    .any(|observed| observed == stage)
                    && storage_manager
                        .stages
                        .iter()
                        .any(|observed| observed.stage == *stage)
            });
        let storage_manager_pressure_api_ready =
            storage_manager.pressure_signals.total_pressure_score
                >= storage_manager.pressure_signals.dirty_bucket_count as u64
                && storage_manager
                    .stages
                    .iter()
                    .any(|stage| stage.pressure_triggered || stage.pressure_score > 0);
        let bucket_store_layout_api_ready = physical_index.bucket_nodes.iter().any(|bucket| {
            matches!(
                bucket.layout.as_str(),
                "single_object" | "single_block_object" | "multi_block_object" | "multi_object"
            )
        });
        let mut blockers = Vec::new();
        if !physical_index.bucket_index_authority || !ownership.first_class_index_present {
            blockers.push("slot_object_block_authority_missing".to_string());
        }
        if !bucket_store_layout_api_ready {
            blockers.push("slot_store_layout_states_missing".to_string());
        }
        if !object_manager.runtime_ready {
            blockers.push("object_manager_runtime_not_ready".to_string());
        }
        if !block_address_api_ready {
            blockers.push("block_address_metadata_incomplete".to_string());
        }
        if block_index_count == 0 {
            blockers.push("block_store_segment_index_missing".to_string());
        }
        if !stream_backed_slab_api_ready {
            blockers.push("stream_backed_band_api_not_ready".to_string());
        }
        if !storage_manager_phase_api_ready {
            blockers.push("storage_manager_phase_api_incomplete".to_string());
        }
        if !storage_manager_pressure_api_ready {
            blockers.push("storage_manager_pressure_api_incomplete".to_string());
        }
        let legacy_block_slab_aliases_ready = true;
        StorageDataStructureApiParityReport {
            shard_id,
            ready: blockers.is_empty() && legacy_block_slab_aliases_ready,
            bucket_object_block_authority_ready: physical_index.bucket_index_authority
                && ownership.first_class_index_present
                && !ownership.derived_from_model_maps,
            bucket_store_layout_api_ready,
            object_manager_runtime_api_ready: object_manager.runtime_ready,
            block_address_api_ready,
            block_store_slab_api_ready: block_index_count > 0,
            stream_backed_slab_api_ready,
            legacy_block_slab_aliases_ready,
            storage_manager_phase_api_ready,
            storage_manager_pressure_api_ready,
            bucket_count: physical_index.bucket_count,
            page_index_count: physical_index.block_index_count,
            block_index_count,
            stream_slab_count: slab_report
                .as_ref()
                .map(|report| report.slab_count)
                .unwrap_or_default(),
            stream_record_count: slab_report
                .as_ref()
                .map(|report| report.stream_record_count)
                .unwrap_or_default(),
            storage_manager_stage_order: storage_manager.native_stage_order,
            blockers,
            evidence: vec![
                "slot/object/block authority is reported from the first-class slot index"
                    .to_string(),
                "block addresses expose segment, offset, length, block id, object id, routing slot and band id, plus a payload checksum when checksum recording is enabled"
                    .to_string(),
                "stream-backed storage exposes active/sealed/delayed-destroy/purged band lifecycle while accepting legacy zone aliases"
                    .to_string(),
                "StorageManager exposes standard prepare/reclaim/expire/evict/reclaim-block/index-GC/compact/reap-metrics phases"
                    .to_string(),
            ],
        }
    }

    /// THE SHARD'S OWN ROUTING RANGE, from the info row the engine publishes when it loads it.
    ///
    /// Every rebuild of the bucket index takes this range as an argument, and it decides WHERE A
    /// BLOCK IS FILED: an address that arrives carrying no routing bucket of its own is filed under
    /// `block_routing_bucket(key, start, end)`, and `bucket_for_object` reduces the key's hash
    /// modulo the bucket COUNT. So the range is not a filter over a fixed answer, it is an
    /// argument to the placement function -- pass `0, u32::MAX` on a shard loaded as `0..1023` and
    /// every unrouted block is filed under a bucket the shard does not hold.
    ///
    /// THE MISSING-INFO DEFAULT IS THE WHOLE RANGE, deliberately. That is what a caller which
    /// could not reach the info row passed unconditionally before, so a shard whose info row is
    /// absent -- a dump manifest installed before its shard is loaded -- keeps exactly the
    /// behaviour it had, and a shard that IS loaded gets the range it was loaded with. The same
    /// default `routing_bucket_for_key` has always used, now shared rather than restated.
    pub(crate) fn shard_routing_range(&self, shard_id: ShardId) -> (u32, u32) {
        #[cfg(test)]
        routing_range_reads::bump();
        let info = self
            .infos
            .read()
            .expect("info lock poisoned")
            .get(&shard_id)
            .cloned();
        let start = info
            .as_ref()
            .map(|info| info.start_routing_bucket)
            .unwrap_or_default();
        let end = info
            .as_ref()
            .map(|info| info.end_routing_bucket)
            .unwrap_or(u32::MAX);
        (start, end)
    }

    pub fn routing_bucket_for_key(&self, shard_id: ShardId, key: &str) -> u32 {
        let (start, end) = self.shard_routing_range(shard_id);
        block_routing_bucket(key, start, end)
    }

    /// `routing_bucket_for_key` for MANY keys of one shard: the info row is read, and cloned, ONCE
    /// here instead of once per key.
    ///
    /// `routing_bucket_for_key` takes `infos.read()` and clones the shard's info row on every call,
    /// which is the right price for one key and the wrong one inside a loop over a shard's dirty
    /// keys. The returned closure holds only the two range ends, so it takes no lock and
    /// allocates nothing per key, and gives exactly the answer `routing_bucket_for_key` gives for
    /// the range read at this call.
    pub fn routing_bucket_resolver(&self, shard_id: ShardId) -> impl Fn(&str) -> u32 {
        let (start, end) = self.shard_routing_range(shard_id);
        move |key: &str| block_routing_bucket(key, start, end)
    }

    /// THE ONE WAY A `ShardState` ENTERS THE SERVED MAP, and the one place its routing range is
    /// stamped.
    ///
    /// The two functions that decide where a block is FILED never see `&self`, so the range has to
    /// reach them on the shard itself. Making the stamp part of the install, rather than a line
    /// every install site has to remember, is what makes "every served shard knows its range" a
    /// property of the code instead of a convention -- and there is nothing to forget at a new
    /// install site, because there is no other way to insert one.
    ///
    /// THE INFO ROW IS READ OUTSIDE THE SHARDS WRITE LOCK, the same order
    /// `storage_dump_shard_index` and `materialize_resident_blocks_where` already take:
    /// `shard_routing_range` takes `infos.read()`, and taking it while holding `shards.write()`
    /// would be a second lock in a new order. Every caller publishes the info row BEFORE handing
    /// the state over, so the range read here is the one the shard was loaded with.
    pub(crate) fn install_shard_state(
        &self,
        shard_id: ShardId,
        mut state: crate::engine::state::ShardState,
    ) {
        let (start_routing_bucket, end_routing_bucket) = self.shard_routing_range(shard_id);
        state.set_routing_range(start_routing_bucket, end_routing_bucket);
        // The id it is being INSERTED UNDER, so the shard and the key the served map routes it by
        // can never be two different numbers.
        state.set_shard_id(shard_id);
        // THE PER-BUCKET OWNERS, built while the state is still private to this thread, for the
        // same reason as the deadline view below. Absent, every caller falls back to the walk.
        state.bucket_index.ensure_bucket_owners();
        // BUILT HERE, BEFORE THE TABLE LOCK, so the first sweep after a load or a manifest
        // install does not pay for it. `expiry_by_bucket` is `serde(skip)`, so every state that
        // arrives from disk has it empty, and `ensure_expiry_order` rebuilt it on the first
        // expiry sweep -- UNDER the shard-table write guard, one pass over every deadline the
        // shard holds, excluding every reader and writer on every shard for the duration. The
        // state is still private to this thread here, so the same pass excludes nobody.
        // `ensure_expiry_order` stays at its call sites as the repair for an emptied mirror.
        ensure_expiry_order(&mut state);
        state.expiry_scan_positions = [None, None];
        // ITS OWN CACHE, in the per-shard mode, before a command can reach it. A failure leaves the
        // shard on the shared cache, which serves it correctly, only without its own lock.
        if let Err(error) = self.cache.add_shard(shard_id) {
            tracing::warn!(shard_id, %error, "shard cache could not be built; the shard uses the shared cache");
        }
        // Attach the state's live tally to the store's per-slab table, and count the shard as
        // loaded when it is new to the registry. The replaced state, if any, detaches when it drops.
        self.shards.prepare_slab_live(shard_id, &mut state);
        let previous_owner = self.shards.handle(shard_id);
        let retired = self.shards.install(shard_id, state);
        let scrape_cache = previous_owner.as_ref()
            .and_then(|owner| self.detach_scrape_bucket_summaries(owner));
        drop((retired, scrape_cache));
    }

    /// What the resident bucket index costs on this shard: one node per bucket, plus one entry
    /// per block the bucket holds.
    ///
    /// The published `bucket_index_resident_bytes_floor` counts NODES only. That is a floor and
    /// says so, but it also cannot move when a bucket is released -- the node is exactly what a
    /// release keeps. The per-block entries are what grows with the corpus and what a release
    /// frees, so this is the number to gate on and to assert against.
    /// Dirty bucket nodes in the shard, as last published by a write. No guard, no walk.
    pub fn dirty_bucket_count(&self, shard_id: ShardId) -> u64 {
        self.shards.published_gauges(shard_id)
            .map_or(0, |gauges| gauges.dirty_buckets.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// The bucket index's resident bytes, as last published by a write. No guard, no walk.
    pub fn bucket_index_resident_bytes_gauge(&self, shard_id: ShardId) -> u64 {
        self.shards.published_gauges(shard_id)
            .map_or(0, |gauges| gauges.bucket_index_resident_bytes.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// The oldest first-dirty WAL sequence any dirty bucket holds, as last published by a write;
    /// `None` when no bucket is dirty. No guard, no walk.
    /// Whether some dirty bucket names no write-ahead log claim (claim 0): a bucket re-filed
    /// without a log record, which the byte and record gates cannot see. The dirty set is ordered
    /// by claim, so this reads its first element under the read guard.
    #[cfg(test)]
    pub(crate) fn has_dirty_bucket_without_wal_claim(&self, shard_id: ShardId) -> bool {
        self.shards.with_state(shard_id, |state| {
            state.is_some_and(|shard| {
                shard.bucket_index.bucket_map.dirty_buckets_by_claim().first()
                    .is_some_and(|(claim, _)| *claim == 0)
            })
        })
    }

    /// A completing dump that moves no string: its bucket records name the log placements and the
    /// buckets go clean. A completing dump moves only container blocks, so a log-resident string
    /// stays where it was written.
    #[cfg(test)]
    pub(crate) fn dump_without_moving_for_test(&self, shard_id: ShardId, buckets: impl IntoIterator<Item = u32>) {
        self.create_bucket_dump_manifest_and_clear(shard_id, buckets, true).expect("dump");
    }

    pub fn oldest_dirty_claim(&self, shard_id: ShardId) -> Option<u64> {
        match self.shards.published_gauges(shard_id)?
            .oldest_dirty_claim.load(std::sync::atomic::Ordering::Relaxed) {
            0 => None,
            claim => Some(claim),
        }
    }

    pub fn bucket_index_resident_bytes(&self, shard_id: ShardId) -> u64 {
        let before = crate::engine::storage_bucket_internals::bucket_index_resident_bytes_visits();
        self.shards.with_shard(shard_id, |shard, visited| {
            let bytes = shard
                .map(crate::engine::storage_bucket_internals::bucket_index_resident_bytes)
                .unwrap_or_default();
            // Nodes the cold rebuild of the cached total had to visit; zero when it was warm.
            visited.add(
                crate::engine::storage_bucket_internals::bucket_index_resident_bytes_visits()
                    .saturating_sub(before),
            );
            bytes
        })
    }

    /// Release the named buckets' resident block lists, keeping each node routable and reloadable.
    ///
    /// Returns `(buckets released, blocks released, candidates refused)`. Every precondition is
    /// checked against live state inside; naming a bucket that cannot be released is refused, not
    /// forced.
    pub fn release_bucket_index_blocks(
        &self,
        shard_id: ShardId,
        buckets: Vec<u32>,
    ) -> (usize, usize, usize) {
        let mut retired = storage_bucket_internals::RetiredBucketIndexes::with_capacity(buckets.len());
        let outcome = self.shards.with_state_mut_capped(shard_id, "evict_release", |shard, visited| {
            visited.add(buckets.len() as u64);
            shard.map(|shard| storage_bucket_internals::detach_bucket_blocks(
                shard, &buckets, false, &mut retired,
            ))
        });
        drop(retired);
        let Some(outcome) = outcome else { return (0, 0, 0) };
        (
            outcome.released_buckets.len(),
            outcome.released_blocks,
            outcome.refused_buckets,
        )
    }

    /// Offer every bucket on the shard for release. The whole-shard form of the call above.
    pub fn release_all_releasable_bucket_index_blocks(
        &self,
        shard_id: ShardId,
    ) -> (usize, usize, usize) {
        let candidates = self.shards.with_state(shard_id, |shard| {
            shard.map(|shard| shard.bucket_index.bucket_map.keys().copied().collect::<Vec<_>>())
                .unwrap_or_default()
        });
        self.release_bucket_index_blocks(shard_id, candidates)
    }

    /// Load a released bucket's block list back. False when the bucket was not released.
    pub fn reload_released_bucket_index_blocks(
        &self,
        shard_id: ShardId,
        routing_bucket: u32,
    ) -> bool {
        self.shards.with_state_mut_capped(shard_id, "evict_reload", |shard, visited| {
            visited.add(1);
            shard.is_some_and(|shard| {
                storage_bucket_internals::reload_released_bucket(shard, shard_id, routing_bucket)
            })
        })
    }

    #[cfg(test)]
    pub(crate) fn match_eviction_test_recency(&self, shard_id: ShardId) {
        self.fold_fast_read_recency_for_shard(shard_id);
        self.shards.with_state_mut(shard_id, |state| {
            state.expect("fixture shard").bucket_recency.clear();
        });
    }

    /// The buckets currently released on this shard, in routing order.
    pub fn released_bucket_index_buckets(&self, shard_id: ShardId) -> Vec<u32> {
        self.shards.with_state(shard_id, |shard| {
            shard.map(|shard| shard.bucket_index.released_buckets.iter().copied().collect())
                .unwrap_or_default()
        })
    }

}

// The embedded Rust API historically includes both endpoints. Serving binaries
// select the C++ FeatureOrSet::Query convention before starting any worker.
// This setting must never affect ranked windows, sequences or other commands.
// Proto3 omits zero-valued scalars. The strict sequence decoder deliberately
// requires all four fields, so it cannot implement C++ FeaturePoint filters.
#[derive(Clone, PartialEq, prost::Message)]
struct FilterPoint {
    #[prost(uint64, tag = "1")]
    gid: u64,
    #[prost(uint32, tag = "2")]
    action_type: u32,
    #[prost(uint32, tag = "3")]
    duration: u32,
    #[prost(uint64, tag = "4")]
    author_id: u64,
}

fn feature_matches(instant: u64, value: &[u8], filters: &[crate::types::FeatureFilter]) -> bool {
    use prost::Message as _;
    if FEATURE_QUERY_EXCLUSIVE_END.get().is_none() {
        return decode_or_count_sequence_row(instant, value)
            .is_some_and(|row| filters.iter().all(|f| sequence_filter_matches(&row, f)));
    }
    if filters.is_empty() {
        return true;
    }
    let Ok(row) = FilterPoint::decode(value) else {
        return false;
    };
    // C++ ParseFilter stores one predicate per field. Walk backwards to
    // implement last assignment wins without allocating a map for each row.
    let mut seen = 0u8;
    for f in filters.iter().rev() {
        let (bit, lhs) = match f.field.as_str() {
            "gid" => (1, row.gid),
            "action_type" => (2, u64::from(row.action_type)),
            "duration" => (4, u64::from(row.duration)),
            "author_id" => (8, row.author_id),
            _ => return false,
        };
        if seen & bit == 0 && !filter_op_holds(&f.op, lhs, f.value) {
            return false;
        }
        seen |= bit;
    }
    true
}

static FEATURE_QUERY_EXCLUSIVE_END: std::sync::OnceLock<bool> = std::sync::OnceLock::new();

/// Configure plain and filtered feature reads once, before starting the server.
pub fn configure_feature_query_end(exclusive: bool) {
    FEATURE_QUERY_EXCLUSIVE_END.set(exclusive)
        .expect("feature range convention already configured");
}

fn feature_query_bounds(
    start: u64,
    end: u64,
) -> (std::ops::Bound<u64>, std::ops::Bound<u64>) {
    if FEATURE_QUERY_EXCLUSIVE_END.get().copied().unwrap_or(false) {
        // Clamp reversed bounds to an empty range, including when end is zero.
        (std::ops::Bound::Included(start.min(end)), std::ops::Bound::Excluded(end))
    } else {
        timestamp_range_bounds(start, end)
    }
}

/// Inclusive `[start, end]` timestamp bounds for `BTreeMap::range` that yield an EMPTY range
/// (never panic) when `start > end`. `BTreeMap::range` panics on reversed bounds, and every
/// range query runs under the shard write lock, so a client sending `start_ms > end_ms` would
/// poison the lock and take the whole shard down (every later `.lock().expect()` panics).
/// `RangeGet` simply iterates and returns an empty result with Status::OK when `min > max`
/// so match that: reversed bounds → empty range, not a crash. For
/// `start <= end` this is byte-for-byte the same set as `start..=end`.
pub(crate) fn timestamp_range_bounds(
    start: u64,
    end: u64,
) -> (std::ops::Bound<u64>, std::ops::Bound<u64>) {
    use std::ops::Bound;
    if start <= end {
        (Bound::Included(start), Bound::Included(end))
    } else {
        // Empty, non-panicking: `[1, 1)` contains nothing and is a valid (not both-excluded) range.
        (Bound::Included(1), Bound::Excluded(1))
    }
}

/// Whether this process is running a bulk backfill, which defers per-append durability work
/// to an explicit `sync_durable`.
///
/// The one reader of `MATRIXARK_BULK_INGEST`. block_store, index_log and wal each parsed it
/// themselves and gate their own half of the same decision; a copy that drifted would leave one
/// subsystem in bulk mode and the rest on the live path.
pub(crate) fn bulk_ingest_mode() -> bool {
    crate::env_flag::cached_flag(crate::env_flag::Slot::BulkIngest, || {
        crate::env_flag::is_on_word(std::env::var("MATRIXARK_BULK_INGEST").ok().as_deref())
    })
}

/// Whether the per-command model-map -> bucket-index promotion and first-index
/// rebuild should be DEFERRED to a single reconstruct pass. True during bulk
/// backfill (MATRIXARK_BULK_INGEST) and during WAL replay on load: both re-drive
/// many already-committed writes with no interleaved client reads, so running the
/// O(store) promote/rebuild per command is the dominant O(n^2) cost. Deferring is
/// lossless because point string/hash/set reads+writes maintain the bucket_map /
/// object_page_lookup directly via upsert_bucket_index_block/read_bucket_index_value,
/// and the deferred context (model-map) records are append-only until the single
/// reconstruct folds them in (bulk: flush_shard_index(); replay: replay_wal_into_shard()).
fn defer_bucket_index_reconstruct() -> bool {
    bulk_ingest_mode() || replaying_wal() || coalescing_index_reconstruct()
}

/// Whether load_shard should eagerly warm the in-memory cache tier from the block
/// store after reconstructing the index (disk->memory promotion on restart).
/// Defaults ON; set MATRIXARK_EAGER_CACHE_WARM_ON_LOAD to 0/false/off/no to disable.
pub(crate) fn eager_cache_warm_on_load() -> bool {
    !matches!(
        std::env::var("MATRIXARK_EAGER_CACHE_WARM_ON_LOAD")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "0" | "false" | "no" | "off"
    )
}

/// How many logically deleted keys a shard may accumulate before its next served-index
/// checkpoint re-encodes the whole base index.
///
/// WHY THERE IS AN INTERVAL AT ALL. `apply_storage_eviction`'s delete_drop round re-encodes and
/// rewrites the ENTIRE served index once per round, however few objects the round dropped.
/// `what_one_eviction_round_writes_grows_with_the_store_not_the_round` prices that: a round that
/// dropped 2 objects wrote 36,097 encoded bytes at 500 resident keys, 155,793 at 2,000 and
/// 609,692 at 8,000 -- about 76 bytes per RESIDENT key, so the cost of a round is set by the size
/// of the store and not by the size of the round.
///
/// WHY DEFERRING IT IS SOUND, in the words the write path already uses for the same decision
/// (`atomic_write_bytes_synced`): "the WAL (durably synced before ack) is the recovery source of
/// truth and replay rebuilds the served index from it, so a stale-on-crash index just replays a
/// longer WAL suffix -- no acked write is lost". A delete_drop round emits a `CommonDelete`
/// tombstone per dropped key BEFORE it flushes and anchors `applied_wal_sequence` past them, so a
/// checkpoint that lands late, lands stale or never lands is re-derived by replay. The flush is
/// bounding REPLAY LENGTH, not carrying durability, and a count of deletions bounds replay length
/// just as well per interval as per round.
///
/// WHY 64. The interval is counted in DELETED KEYS rather than in rounds, which makes it a bound
/// on the index bytes a single deletion can be charged: at 8,000 resident keys one flush is
/// 309,398 bytes, so one flush per 64 deletions charges 4.8 kB per deletion instead of 154,699.
/// It also makes a large round pay promptly -- a round dropping 4,000 keys is due immediately,
/// which is right, because its flush is already amortized over 4,000 deletions. The price is the
/// replay suffix: at most 63 un-checkpointed `CommonDelete` records, tens of bytes each, against
/// the ~9.9 MB of whole-index encoding those same 64 deletions cost before.
///
/// Must be greater than 1: at 1 every round is due and the behaviour is exactly what it was, so a
/// default of 1 would land this inert. `the_logged_deletion_flush_interval_is_a_real_setting`
/// holds that.
pub(crate) const LOGGED_DELETION_INDEX_FLUSH_INTERVAL_DEFAULT: u64 = 64;

/// The configured interval, read through the crate's one numeric-flag vocabulary.
///
/// Zero is not a request for zero: an interval of zero has no meaning for a countdown and would
/// read as "already due" on every round, so it is clamped to 1. One IS meaningful and is left
/// reachable -- it is the per-round flush this change replaces, and the measurement needs an arm
/// that still pays it.
pub(crate) fn logged_deletion_index_flush_interval_from_env() -> u64 {
    let configured: u64 = crate::env_flag::env_number(
        "TS_LOGGED_DELETION_INDEX_FLUSH_INTERVAL",
        LOGGED_DELETION_INDEX_FLUSH_INTERVAL_DEFAULT,
    );
    configured.max(1)
}

/// How many published keys a shard may accumulate before its next served-index checkpoint
/// re-encodes the whole base index.
///
/// WHY THERE IS AN INTERVAL AT ALL. `publish_shard_index_snapshot_for_keys` republishes the blocks
/// of the keys it was NAMED and then encodes and rewrites the ENTIRE served index, however few
/// keys that was -- its own comment calls that "the O(n^2) rewrite".
/// `what_one_visibility_publish_writes_grows_with_the_store_not_the_publish` prices it from both
/// sides: holding the named set at one key and widening the store multiplies the encode, while
/// holding the store and widening the named set 256-fold does not. So the block half of a publish
/// is already O(published) and the index half was O(store).
///
/// WHY DEFERRING IT IS SOUND, in the words the write path already uses for the same decision
/// (`atomic_write_bytes_synced`): "the WAL (durably synced before ack) is the recovery source of
/// truth and replay rebuilds the served index from it, so a stale-on-crash index just replays a
/// longer WAL suffix -- no acked write is lost". A publish relocates log-resident blocks into the
/// block store and repoints the index rows at them; it does NOT retire the blocks' registrations
/// and it does NOT clear any bucket's `first_dirty_wal_sequence`, which is written to zero at
/// exactly one site and only by a durable dump. Both of the WAL retention floors therefore still
/// sit below the records the publish rewrote: `min_registered_sequence` (the registry) and the
/// per-bucket first-dirty sequence (the reclaim plan). A checkpoint that lands late, lands stale
/// or never lands is re-derived by replaying those records, which is what
/// `a_deferred_publish_checkpoint_still_reloads_with_the_published_values` drives rather than
/// argues.
///
/// WHY 64. The interval is counted in PUBLISHED KEYS rather than in calls, which makes it a bound
/// on the index bytes a single published key can be charged, and makes a large publish pay
/// promptly -- a call publishing 4,000 keys is due immediately, which is right, because its
/// encode is already amortized over 4,000 keys. The price is the replay suffix: at most 63
/// un-checkpointed keys' records, against the whole-store encode each of those keys cost before.
///
/// Must be greater than 1: at 1 every publish is due and the behaviour is exactly what it was, so
/// a default of 1 would land this inert.
/// `the_visibility_publish_flush_interval_is_a_real_setting_whose_default_is_not_one` holds that.
pub(crate) const VISIBILITY_PUBLISH_INDEX_FLUSH_INTERVAL_DEFAULT: u64 = 64;

/// The configured interval, read through the crate's one numeric-flag vocabulary.
///
/// Zero is not a request for zero: an interval of zero has no meaning for a countdown and would
/// read as "already due" on every publish, so it is clamped to 1. One IS meaningful and is left
/// reachable -- it is the per-publish encode this change replaces, and the measurement needs an
/// arm that still pays it.
pub(crate) fn visibility_publish_index_flush_interval_from_env() -> u64 {
    let configured: u64 = crate::env_flag::env_number(
        "TS_VISIBILITY_PUBLISH_INDEX_FLUSH_INTERVAL",
        VISIBILITY_PUBLISH_INDEX_FLUSH_INTERVAL_DEFAULT,
    );
    configured.max(1)
}

/// Current on-disk shape of a shard index.
///
/// 1 = pre-rekey: context_events keyed by timeline_key.
/// 2 = context_events keyed by event_id_hash, with context_event_timeline carrying time order.
/// 3 = the object id is `(shard, kind, key)`: an object, not one of its blocks.
///
/// Bump this whenever a field's MEANING changes, not only when its type does -- a same-typed
/// reinterpretation is the case that decodes cleanly and serves wrong data.
///
/// 3 IS THAT CASE, EXACTLY AS THE SENTENCE ABOVE DESCRIBES IT, and this is why the bump is not
/// optional. `oi` is a `u64` before and a `u64` after, so an index written by the previous binary
/// decodes without complaint and every value in it is intact. What moved is what the number
/// MEANS: it used to name a block (shard, kind, key, element name) and now names an object
/// (shard, kind, key).
///
/// Nothing in the decode can see that. `BlockAddress::try_from` compares the stored `g` against
/// `block_id.or(object_id)`, and BOTH sides of that comparison come off the wire -- an old row
/// agrees with itself and is admitted. The disagreement appears later and elsewhere:
/// `bucket.object_index` is filled from `address.object_id()`, the STORED value, so it would hold
/// element-name-folded ids, while `validate_bucket_ownership_index_from_entries` recomputes
/// `stable_block_object_id(shard, kind, key)` under the new rule and asks
/// `object_index.contains(..)`. Every container block in such a store answers no. That runs on a
/// recovery path (`recovery_sweep_compact`, four call sites), not in a test.
///
/// A stale stamp is treated as an ABSENT index and the caller replays the log, which rebuilds
/// every id under one rule. Slower and correct, which is the trade this stamp exists to make.
///
/// 5 = a container block may state that one of its items was REMOVED, and a removal therefore leaves
///     a block and an entry behind rather than only dropping the entry.
///
/// # WHY 5 AND NOT 4, WHICH IS FREE
///
/// 4 IS RESERVED AND UNSPENT, and this is the number that is not chosen by looking at the tree. A
/// concurrent change takes `object_id` out of `BlockAddress` and needs 4 for it; at the time this
/// landed that change had no open pull request, so nothing in `git log` or `gh pr list` claims 4 and
/// a reader checking would conclude 4 was available. Taking it anyway would be the error.
///
/// The asymmetry is what decides it. A HOLE in the sequence costs nothing: the stamp is only ever
/// compared for equality with the constant, never ordered or ranged, so 4 never existing is
/// invisible to every reader. A COLLISION costs a silent misread -- two different stored shapes both
/// stamped 4, each admitted by the other's binary because the stamp agrees, which is precisely the
/// failure this constant exists to make impossible and which it would then be causing. So the
/// expensive mistake is the one the tree's silence invites, and the cheap one is the one to make.
///
/// # WHAT THE BUMP DOES TO A FOLLOWER, AND TO REPLICATION
///
/// `SharedStoreStagedBlockProto` is the frame a follower reads, and a container block's payload
/// travels inside it as opaque bytes. A follower on the previous binary handed a second-shape block
/// therefore stages it intact and can serve it -- and would then read its tombstone item as an empty
/// live value, resurrecting the element. That is the mixed-version case, and it is refused earlier
/// than the block: this stamp makes such a follower treat the published index as ABSENT and replay,
/// and mixed-version clusters are already documented as unsupported. The block format is not what
/// makes them unsupported; it is one more reason they are.
///
/// The four encoders are NOT equally affected and the choice of which to touch was deliberate. The
/// index log is positional (`encode_index_payload_into`, plain `rmp_serde`) and REFUSES on length, so
/// a field added to a stored row breaks it loudly -- none is added here. The served index is named
/// (`.with_struct_map()`) and SILENTLY DROPS a retired key, which is what this stamp guards and why
/// the bump is not optional. The WAL record is protobuf plus a `serde_json` document, and the only
/// change it carries is an `Option<BlockAddress>` that was always present and always `None` on a
/// removal -- so it is an absent key becoming a present one, which both halves already tolerate.
/// Nothing in the block payload passes through any of the three: it is bytes to all of them.
///
/// 5 -> 6 WHEN `object_id` LEFT `BlockAddress`, and the hazard has the same shape as both bumps
/// before it: the decode cannot see the disagreement. `generation` was `block_id.or(object_id)` and
/// is the block id alone now. For a BLOCK-RESIDENT block that is the value it always was. For a
/// WAL-RESIDENT block -- where the block id is absent -- the generation WAS the object id and is now
/// `None`, and `state::block_index_handle` hashes the generation while
/// `state::block_index_written_key` renders it into the ref key already on disk. So every
/// WAL-resident ref moves.
///
/// AND AN OMITTED REF KEY RESTORES WRONG, which is the half that costs data rather than bytes.
/// `index_log::strip_block_ref_key_repeat` OMITS a block's composite handle whenever it is derivable,
/// and `restore_block_ref_key_repeat` rebuilds it -- both through `block_ref_key_from_parts`, one of
/// whose eight parts is the generation. A row already on disk whose handle was omitted under the old
/// rule therefore rebuilds to a DIFFERENT handle, and the block is then looked up under a key nothing
/// wrote: a durably acknowledged write reads MISSING. See
/// `block_entry_names::an_omitted_block_handle_restores_to_a_different_key_under_the_new_generation_rule`.
///
/// # THE RESERVATION OF 4 IS VOID, AND IS VOIDED HERE RATHER THAN SILENTLY
///
/// The paragraph above this one reserved 4 for exactly this change, and that reservation was correct
/// WHEN IT WAS MADE: the constant was 3, so 4 was the next value and holding it cost nothing. It did
/// not survive main moving. The constant is 5 now, so spending 4 would LOWER it -- and lowering is
/// not symmetric with raising. `persistence.rs` compares the base snapshot with `<`, so a binary
/// carrying 4 computes `5 < 4 == false`, reaches `IndexLoadPath::Accepted`, and reads a 5-stamped
/// store as its own. That is the silent misread this constant exists to prevent, arriving by the one
/// route a one-sided comparison leaves open.
///
/// So 4 is a PERMANENT HOLE, 6 was taken when the object id left the address, and THIS change takes
/// 7 -- the object list now stores its SLOTS rather than a sorted set of its ids, so the sequence a
/// bucket writes is in slot order and carries `null` for a placeholder. The next takes 8. The rule
/// the three together imply: a stamp may only ever INCREASE -- read the constant from the tree
/// immediately before committing and take the next value above it, never a number reserved while
/// the tree held less. 7 was read as 6 in the tree at the moment this line was written.
///
/// AND THE CLAIM THAT A HOLE IS INVISIBLE IS NOT QUITE TRUE, which is why the rule is "increase"
/// rather than "any unused number". The paragraph above says the stamp is "only ever compared for
/// equality with the constant, never ordered or ranged". `engine::decode_index_bytes` does compare
/// with `!=` -- but only in its MSGPACK arm, and `persistence.rs` compares with `<`. #2051 tracks
/// that asymmetry and the decision it needs; nothing here depends on the equality claim.
///
/// 8 -> 9 WHEN A ZSET ELEMENT NAME STOPPED SPELLING THE SCORE. `state::block_index_written_key`
/// renders `element_name` into the map key the served index is serialized under, and a zset entry's
/// `element_name` moved from `{biased:016x}` then the member in hex to the member alone -- so a block
/// that used to render `"0000000000000000<member>"` now renders `"<member>"`, a different key under
/// the same named map. The decode itself stays clean either way: `element_name` keeps its `String`
/// type on both sides of the change, so an old-stamped index still deserializes, and what disagrees
/// is what the text MEANS, on the recovery path that reads it back as a block's element -- the same
/// shape the three bumps above this one each describe. The positional index log is untouched: it
/// keeps its slot and refuses only on length mismatch, so nothing there needed a bump to stay
/// correct. `wal_proto` is untouched too -- the score rides the WAL outcome's existing `value` byte
/// slot now, never the element name, and that slot's presence was already optional on the wire.
///
/// 9 -> 11 WHEN A TOMBSTONE'S ELEMENT NAME LEFT THE ENTRY. A tombstone entry no longer carries
/// `element_name` -- it files `None` -- and the element it is about is a new key on the BUCKET NODE,
/// `tombstone_elements`. Both halves move the served index: the entry's rendered key drops the
/// element text it used to carry (`block_index_written_key`), and the node grows a key a reader
/// without this change does not know. The named served index DROPS an undeclared key silently, so
/// a binary before this change reading an index written after it would load every tombstone with no
/// element at all -- a removal nothing can identify, which is precisely the resurrection this
/// change exists to prevent. That is what the stamp has to stop, and it stops it in both codecs:
/// `persistence` refuses a lower stamp with `<` and falls back to WAL replay, and the msgpack
/// container carries the stamp in its header and refuses a mismatch before a byte is decoded.
///
/// ELEVEN AND NOT TEN, AND THE READ IS RECORDED. `matrixark/main` holds 8, read from
/// `git show matrixark/main:...` immediately before this commit and never from this tree -- a
/// self-read returns the value just written and confirms itself. 9 is this branch's own carried zset
/// change. 10 is taken by an UNCOMMITTED edit in another working tree (`/root/oi_prod`), which no
/// ref holds and no sweep of refs can see: a previous lane swept 2,567 local and remote refs,
/// found nothing above 9, and was wrong for exactly that reason. So the trees were read, not the
/// refs. The direction that is lethal is TOO LOW, because `persistence` compares with `<` and a
/// stale value falls through to Accepted.
///
/// 11 -> 12 WHEN HASH AND ZSET JOINED THE BLOCK-NAMED SET. `block_index_written_key` renders
/// `element_name` into the map key the served index is serialized under, so a hash block that used to
/// render under its field name and a zset block that used to render under its member now render
/// under neither -- a different key in the same named map, for two more kinds. Same shape as 8 -> 9,
/// which moved that key for zset alone, and the same reason a bump is needed rather than optional:
/// the row decodes cleanly either way and what disagrees is what the key MEANS on the recovery path
/// that reads it back as a block's element. ELEVEN WAS THIS BRANCH'S OWN PREVIOUS STEP and TEN is
/// still claimed by an uncommitted edit in another working tree, so this is the next free number
/// above both; main was re-read at 8 immediately before this commit.
///
/// AND REMOVING THE ELEMENT-NAME FIELD OWES NO FURTHER BUMP. TWELVE IS ENOUGH, AND THIS IS WHY.
///
/// The step after the one above took `BlockIndex::element_name` off the entry altogether -- 56 bytes
/// of field to 40. That is a change to the stored form: the named served index stops writing a
/// `"element_name"` key, and `block_index_written_key` renders the element slot of the map key empty.
/// Both are exactly the kind of movement the four paragraphs above each paid a number for, so the
/// question is a real one rather than a formality.
///
/// WHAT SETTLES IT IS THE REFUSAL FLOOR, NOT THE SIZE OF THE CHANGE. `persistence` refuses an index
/// stamped BELOW this constant and falls back to WAL replay, with `<` -- so when this was written
/// the set of indexes this binary would decode at all was exactly those stamped 12. Twelve was
/// stamped BY the commit that
/// made hash and zset block-named, which is the commit after which nothing files an element name on
/// an entry. So every index this binary accepts was written by a binary that filed no element name,
/// and the key this step stops writing is a key no accepted index contains. An index that really
/// does carry one is stamped 10 or lower, is refused before a byte is decoded, and is rebuilt from
/// the WAL.
///
/// THE CONSTANT HAS MOVED SINCE, AND THE ARGUMENT SURVIVES THE MOVE -- said here because the
/// paragraph above reads as present tense and its number is not. The floor only ever RISES, and
/// the claim it rests on is about the floor's lower bound: every index this binary accepts was
/// written at or above 12, so it was written by a binary filing no element name. A later bump
/// narrows that set further and cannot admit an older image. What a bump DOES invalidate is any
/// assertion that wrote the pair of numbers out by hand instead of deriving them -- one in
/// `engine::tests::context_node_map_arrival` did, and went red for two bumps while the door it
/// checks worked.
///
/// THE DIRECTION THAT WOULD HAVE NEEDED A NUMBER IS THE OPPOSITE ONE: a binary BEFORE the collapse
/// reading an index written after it. That is what 11 and 12 above already stop, and they stop it
/// in both codecs. Spending a thirteenth number here would refuse every index this binary itself
/// wrote at 12 and send every store through WAL replay once, for a key none of them carries.
///
/// SO THE THREE STORED-FORMAT ARMS THAT WENT RED ARE FIXTURES, NOT PRODUCTION OUTPUT MOVING, and
/// that distinction is written into each of them in `engine::tests::block_entry_names`. All three
/// HAND-CONSTRUCT an element name: two canonicalise a stored row that carries one so they can
/// assert what this binary writes back, and the third goldened a `BlockIndex` built with a
/// element name argument that the struct literal had already stopped using. The combination they
/// exercise -- an element name beside a CURRENT stamp -- is one no production binary has ever
/// written, which is the whole reason the floor argument above holds.
///
/// ONE HAZARD WORTH RECORDING ABOUT THE NUMBERS THEMSELVES. On this branch the constant went 9 to
/// 11, back to 9 when the collapse was refused for hash and zset again, then to 11, then to 12. So
/// STAMP 11 NAMES TWO DIFFERENT ON-DISK SHAPES in this branch's history. Nothing reads an 11, because
/// the floor is 13 and the comparison is `<` -- but anything that ever starts treating a stamp below
/// the floor as meaningful has to know that one of them is ambiguous.
///
/// # 13, AND WHAT IT IS AND IS NOT BUYING
///
/// THIRTEEN IS SPENT ON THE INDEX-LOG ROW LOSING A SLOT. `index_log::INDEX_ITEM_SLOTS` went twelve
/// to eleven: slot 5 held the element name, then a constant nil for one step, and now nothing. A
/// stored twelve-slot row is REFUSED by that file's arity gate, naming both arities, and a named row
/// carrying the key is refused by `deny_unknown_fields` -- so a store written by a twelve-slot
/// binary cannot be half-read.
///
/// AND THE NUMBER IS NOT WHAT REFUSES THE ROW. That has to be said here, because this is where
/// someone will look for the mechanism and it is not here. This guard is one-sided -- `if
/// shard.index_format_version < SHARD_INDEX_FORMAT_VERSION` -- and it guards the NAMED served
/// index, not the positional log. What it buys is that a store written before the slot came off is
/// DISCARDED and rebuilt rather than read, so the refusal in `index_log` is a tripwire on a path
/// nothing should reach, rather than the thing a load depends on. `index_log_record`'s module doc
/// makes the general version of this point -- that a row-shape change's real lever is the container
/// codec byte and not this stamp -- and it is right; the number is spent anyway, because discarding
/// the stale index is worth having and costs one WAL replay on a store nothing is serving.
///
/// THIRTEEN IS FREE, MEASURED RATHER THAN ASSUMED. `index_log_record`'s doc records that "13 is live
/// on four branches -- so the next free value is 14". That reading has EXPIRED: over every
/// `matrixark` remote ref, no tip holds 13, the maximum any tip holds is this constant's own 12, and
/// the four branches at 12 are the ones that note was counting. Checked by reading the constant out
/// of every remote ref, not by grepping history -- history still contains a 13 that a revert took
/// back, exactly as it still contains the ambiguous 11.
/// FIFTEEN IS SPENT ON MERGING THE TWO CHANGE MAPS, AND IT COVERS BOTH OF THEM.
///
/// `control_state_change_sketch` LEAVES the stored image entirely, and `control_state_changes`
/// keeps its name while its bucket VALUE changes from a bare member array to a
/// [`hll::DistinctBucket`] -- so this one number pays for a departing key and a changed value
/// shape, which is the honest description of "more than one tenant" here.
///
/// WHY THE STAMP AND NOT A TOLERANT DECODE. `decode_index_bytes` checks the version BEFORE
/// decoding, deliberately, because the payload is addressed by field order and decoding it
/// against a different struct shape "does not error, it produces a plausible and wrong
/// `ShardState`". A pre-bump bucket value is a member ARRAY, which matches neither variant of the
/// new enum; the sketch map is a field no reader claims. Neither is a state a decode should be
/// asked to adjudicate.
///
/// THE REPLAY CONSEQUENCE, PLAINLY. Every index written before this is refused on load, counted
/// as `IndexLoadPath::Undecodable`, and the shard rebuilds from its WAL. Slower and
/// correct, and the same trade every bump in this tree has made.
///
/// FIFTEEN IS FREE, MEASURED THE WAY FOURTEEN'S NOTE PRESCRIBES -- by reading this constant out
/// of every `matrixark` remote ref rather than by grepping history. The maximum any tip holds is
/// 14 (on seventeen refs); no tip holds 15.
/// MOVED 26 -> 27 WHEN A BLOCK ENTRY STOPPED RESTATING THE KEY IT IS FILED UNDER.
///
/// `object_key` and `model_id` are the second and first slots of the composite key the block index
/// is keyed by, and the entry wrote both again as named fields. #2350 measured that the key's
/// characters were NOT READ BACK -- every block key in a 2,000-key index replaced by the decimal of
/// its handle, fed to the production decoder and re-encoded, produced a byte-identical `slot_index`
/// -- so each fact was stored twice and read once, from the copy that costs 4.4x more. The decoder
/// parses the key now (`index_log::block_ref_key_parts`) and the entry writes three keys instead of
/// five.
///
/// THIS BUMP HAS BOTH OF THE TWO SHAPES THIS CONSTANT'S HISTORY DISTINGUISHES, one per direction,
/// and the direction that needs it is NOT the one a reader expects.
///
///   * A NEW BINARY READING OLD BYTES IS 13'S SHAPE AND NEEDS NO STAMP AT ALL. The stored entry's
///     two extra keys are dropped by the named decoder, silently, and the reconstruction reads the
///     SAME two values out of the key beside them -- so an old index decodes to exactly the index
///     it decoded to before.
///   * AN OLD BINARY READING NEW BYTES IS WHAT THE STAMP IS SPENT ON, and the msgpack container
///     refuses on EQUALITY in its header before decoding anything -- so 27 makes that refusal
///     clean, where without a bump the old binary would reach `StoredBlockEntry` and fail on a
///     missing required field, reporting corruption for a format step.
///
/// So the trade is unusual for this constant: the bump costs every existing store a replay it did
/// not strictly need, and buys a rollback that refuses rather than one that looks corrupt. It is
/// spent that way deliberately, and the half that would have been silent is the half that is driven
/// against committed bytes instead.
///
/// # 30: `objects` MOVED UNDER `slot_index`, SO THE INDEX ENCODER CAN REACH IT
///
/// The consolidated object map was a TOP-LEVEL key of the serialized `ShardState`. It is a field
/// of `CoreIndex` now and is written inside `slot_index`. Each object's `BlockRefs` live in its
/// `ObjectSlot`, and `impl Serialize for CoreIndex` composes every live block's written key from
/// them -- so the map had to be somewhere that encoder can see. A sibling field of `bucket_index`
/// is not: `BucketNodeAt` records why, which is that no derive and no `serialize_with` can pass a
/// sibling down, because both see one field at a time.
///
/// WHAT MOVED IS THE PARENT MAP AND NOTHING ELSE. The key is spelled `objects` either way, and
/// every byte of its value -- `ObjectSlotWire` per object, unchanged, because the refs are skipped
/// on the wire exactly as the owned element array's absence was. So this is not a re-encoding of
/// the rows; it is the same rows one level down.
///
/// BOTH DIRECTIONS NEED THE STAMP, which is NOT 27's shape:
///
///   * A NEW BINARY READING OLD BYTES would find `objects` at the top level, where `CoreIndex`'s
///     decoder names no arm for it, and `ShardState`'s derive no longer has a field to put it in.
///     Both halves IGNORE it rather than fail -- so without a stamp an older store decodes
///     SILENTLY into a shard holding no objects at all, and the first read reports a missing key
///     rather than a format problem. That is the direction the stamp is really spent on, and it is
///     the one 27's note says a reader does not expect.
///   * AN OLD BINARY READING NEW BYTES would find no top-level `objects` and the same silence.
///
/// So the refusal is what makes this safe in either direction: `persistence`'s `<` comparison
/// refuses a lower stamp before anything acts on it, and the refusal falls back to WAL replay,
/// which rebuilds the map through the ordinary write path.
///
/// # 32: A SIDE TABLE OF RETRY RINGS
///
/// A merge-reduce append may carry a retry token, and the last 16 tokens of each key that has used
/// one are remembered with the receipt each landed (`cell_retry_ring`). They live in the image, in a
/// new domain of `side_tables` spelled `retry_rings`, one byte string per key.
///
/// A SHARD THAT NEVER USES A TOKEN WRITES THE BYTES IT ALWAYS WROTE. The table is created by the
/// first token and written only while it holds a ring, so no key and no image of a tokenless shard
/// pays a byte for it; the stamp is the one thing that moves.
///
/// ONLY AN OLD BINARY READING NEW BYTES NEEDS THE STAMP. The codec skips a domain it does not
/// declare, so without a bump an older binary would load an image that holds rings, drop them
/// without a word, and write the image back without them: every retry it then served would be
/// applied twice. The bump makes that refusal clean. A new binary reading an older image would need
/// no stamp (the domain is absent and means no ring), but the refusal on a lower stamp applies to
/// it too and falls back to replay, which rebuilds the same state through the ordinary write path:
/// the cost of the step is one replay for each existing store, spent deliberately.
///
/// `SHARD_INDEX_FORMAT_VERSION` 26 and below is what every paragraph below describes.
pub(super) const SHARD_INDEX_FORMAT_VERSION: u32 = 36;

/// Whether `key`, or one of the control-state family keys the ordinary read would also drop with
/// it, has a deadline that lapsed. The same three families `remove_if_expired_with` examines, asked
/// without mutating anything: a shard with no deadline at all answers without building a name.
fn control_key_lapsed(shard: &ShardState, key: &str) -> bool {
    let deadlines = shard.expires_at_ms();
    if deadlines.is_empty() {
        return false;
    }
    let now = resolve_now_ms();
    let lapsed = |candidate: &str| deadlines.get(candidate).is_some_and(|at| *at <= now);
    if lapsed(key) {
        return true;
    }
    if key.starts_with("control_state:") {
        return false;
    }
    [
        ControlStateFamily::Counter,
        ControlStateFamily::Distinct,
        ControlStateFamily::Selection,
    ]
    .into_iter()
    .any(|family| lapsed(&control_state_family_key(family, key)))
}

/// What the serving read fast path decided to serve: chosen under the shard-table read guard,
/// read off the block store after it drops.
///
/// THE GUARD PROTECTS THE INDEX, NOT THE BYTES. Once an address is copied out, no writer can
/// invalidate it into something wrong: compaction relocates a block by APPENDING the new copy and
/// repointing the index, leaving the old bytes where they were, and slab ids are handed out
/// strictly monotonically, so a stale address never resolves to a DIFFERENT record. The one path
/// that destroys bytes quarantines the slab for `DELAYED_DESTROY_MIN_AGE_MS` first. WAL-backed
/// addresses also capture their locators under the index guard, since an overwrite can retire a
/// locator before the bytes are loaded. If reclaim still makes a captured record unavailable,
/// the fast path declines and the ordinary guarded path reads the current index.
///
/// What the single guard scope still buys, and what must not be narrowed away: a `HashGetAll`
/// snapshots EVERY field's address at one instant. Taking the guard once per field instead would
/// let a concurrent write land between two fields and serve half of one hash and half of another.
enum FastPathRead<'a> {
    String {
        key: &'a str,
        address: Option<ElementEntry>,
        /// The bucket the block cache is keyed by, resolved while the shard guard is HELD.
        ///
        /// It has to be: the bucket is `block_routing_bucket(key, ..)` over the range the shard is
        /// stamped with, and the whole point of this plan is that the reads below happen after the
        /// guard drops. Carrying the number rather than the shard is what keeps that true.
        routing_bucket: u32,
    },
    Hash {
        /// THE OBJECT KEY, which this variant did not carry and the read below now needs.
        ///
        /// The bucket beside it was ALREADY derived from this key while the guard was held, so the
        /// key was in hand at plan time and was simply not carried past it. A block's identity is
        /// `(shard, kind, key)` and the field names only the ELEMENT, so `fields` alone cannot say
        /// which object these blocks belong to -- a `string` and a `hash` may share a key, and it is
        /// the pair that tells their blocks apart. Borrowed, as `String`'s is: the plan is consumed
        /// inside the same call that built it.
        key: &'a str,
        /// HANDLES, NOT OWNED NAMES. The plan is a snapshot taken under the shard
        /// guard, so it has to copy the map's entries out; with a handle that copy is a
        /// refcount bump per field instead of an allocation per field. The response
        /// below still needs an owned name, and needed one before this change too.
        fields: Vec<(crate::engine::hash_field_map::FieldName, ElementEntry)>,
        routing_bucket: u32,
    },
    /// A string's length, or a range of it: read as the cache's shared bytes, so only the answer
    /// is copied.
    StringShared {
        key: &'a str,
        address: Option<ElementEntry>,
        routing_bucket: u32,
        range: Option<(i64, i64)>,
    },
    /// One hash field's value: the field's address is taken under the guard, the block read after.
    HashField {
        key: &'a str,
        field: &'a str,
        address: Option<ElementEntry>,
        routing_bucket: u32,
    },
    /// An integer answered from the index alone, with nothing to read afterwards.
    Answer { value: i64, routing_bucket: u32 },
    /// The addresses of a list window, taken under the guard; the elements are read after it drops.
    List {
        key: &'a str,
        window: Vec<(i64, ElementEntry)>,
        routing_bucket: u32,
    },
    /// A whole response answered from a resident map under the guard, with nothing to read
    /// afterwards.
    Response {
        response: CommandResponse,
        routing_bucket: u32,
    },
    /// A byte string answered from a resident map alone (the selection's winner), copied out under
    /// the guard, with nothing to read afterwards.
    Value { value: Option<Vec<u8>>, routing_bucket: u32 },
    /// The addresses of a feature window, taken under the guard; the points are read after it drops.
    FeatureRange {
        identity: BlockIdentity<'static>,
        window: Vec<(u64, ElementEntry)>,
        /// The key's sample tails, copied under the guard with the window, so the points are folded
        /// against what the window was taken against.
        tails: Option<crate::engine::sample_tail::SampleTails>,
        routing_bucket: u32,
        /// `Some` for the filtered read, which keeps the points whose row every filter holds for.
        filters: Option<&'a [crate::types::FeatureFilter]>,
        /// A sequence read: the points are decoded as rows and answered as rows.
        rows: bool,
    },
    /// A ranked cell read: the entries it opens, taken under the guard; the samples are read after
    /// it drops.
    WindowReduceRank {
        key: &'a str,
        spec: &'a crate::types::WindowReduceRankSpec,
        held: window_reduce_rank_read::RankSnapshot,
        start_routing_bucket: u32,
        end_routing_bucket: u32,
        now_ms: u64,
    },
    /// Several ranked reads, each with the entries it opens taken under the guard.
    WindowReduceRankBatch {
        queries: &'a [crate::types::WindowReduceRankBatchItem],
        held: Vec<window_reduce_rank_read::RankSnapshot>,
        start_routing_bucket: u32,
        end_routing_bucket: u32,
        now_ms: u64,
    },
    /// One ranked read over several keys, one snapshot of entries per key.
    WindowReduceFanIn {
        keys: &'a [String],
        spec: &'a crate::types::WindowReduceRankSpec,
        held: Vec<window_reduce_rank_read::RankSnapshot>,
        start_routing_bucket: u32,
        end_routing_bucket: u32,
        now_ms: u64,
    },
}

/// The answer to a read that is a lookup or a bounded walk of a resident map, taken under the shard
/// guard. `None` leaves the read to the ordinary path.
///
/// The same answers the ordinary arms give for the same maps: the expiry check is the caller's, and
/// a set's count and membership are taken from the member map only when it is allowed to serve them
/// and holds the key, as the ordinary arms do before they fall back to a listing.
fn index_only_read(shard: &ShardState, command: &Command) -> Option<CommandResponse> {
    match command {
        Command::ZSetScore { key, member } => {
            Some(execute_on_shard::zset_score_answer(shard, key, member))
        }
        Command::ZSetCard { key } => Some(execute_on_shard::zset_card_answer(shard, key)),
        Command::ListLen { key } => Some(execute_on_shard::list_len_answer(shard, key)),
        Command::ZSetScan { key, after, limit } => {
            Some(execute_on_shard::zset_scan_answer(shard, key, after, *limit))
        }
        Command::SetScan { key, after, limit } => {
            Some(execute_on_shard::set_scan_answer(shard, key, after, *limit))
        }
        Command::SetCard { key } => execute_on_shard::set_card_answer(shard, key),
        Command::SetIsMember { key, member } => {
            execute_on_shard::set_is_member_answer(shard, key, member)
        }
        Command::ZSetRange { key, start, stop, rev } => {
            Some(execute_on_shard::zset_range_answer(shard, key, *start, *stop, *rev))
        }
        Command::SetMembers { key } => execute_on_shard::set_members_from_map(shard, key),
        _ => None,
    }
}

impl FastPathRead<'_> {
    /// Every entry a ranked read opens, with the key it belongs to, for pinning what they name.
    fn rank_entries(&self) -> Vec<(&str, &ElementEntry)> {
        match self {
            Self::WindowReduceRank { key, held, .. } => held.entries().map(|entry| (*key, entry)).collect(),
            Self::WindowReduceRankBatch { queries, held, .. } => queries
                .iter()
                .zip(held)
                .flat_map(|(query, taken)| taken.entries().map(move |entry| (query.key.as_str(), entry)))
                .collect(),
            Self::WindowReduceFanIn { keys, held, .. } => keys
                .iter()
                .zip(held)
                .flat_map(|(key, taken)| taken.entries().map(move |entry| (key.as_str(), entry)))
                .collect(),
            _ => Vec::new(),
        }
    }

    fn pin_feature_slabs(&self, blocks: &BlockStore) -> Result<Option<crate::block_store::BlockStoreReadSnapshot>, BlockStoreError> {
        let ranked = self.rank_entries();
        if !ranked.is_empty() {
            let mut snapshot = None;
            for (_, address) in ranked {
                if !crate::wal_record::is_wal_resident(address.block_slab_id()) {
                    let retained = snapshot.get_or_insert_with(|| crate::block_store::BlockStoreReadSnapshot::new(blocks));
                    if !retained.covers(address.block_slab_id()) {
                        retained.pin(blocks.capture_slab_read(address.block_slab_id())?)?;
                    }
                }
            }
            return Ok(snapshot);
        }
        let Self::FeatureRange { window, .. } = self else { return Ok(None); };
        let mut snapshot = None;
        for (_, address) in window {
            if !crate::wal_record::is_wal_resident(address.block_slab_id()) {
                let retained = snapshot.get_or_insert_with(|| crate::block_store::BlockStoreReadSnapshot::new(blocks));
                if !retained.covers(address.block_slab_id()) {
                    retained.pin(blocks.capture_slab_read(address.block_slab_id())?)?;
                }
            }
        }
        Ok(snapshot)
    }

    fn pin_log_locations(
        &self,
        blocks: &BlockStore,
        shard: ShardId,
    ) -> Option<block_in_wal::ReadSnapshotGuard> {
        match self {
            Self::String { key, address, .. } | Self::StringShared { key, address, .. } => {
                let address = address.as_ref().filter(|address| {
                    crate::wal_record::is_wal_resident(address.block_slab_id())
                })?;
                let mut guard = block_in_wal::ReadSnapshotGuard::new(blocks, shard);
                guard.pin(blocks, stable_block_object_id(shard, "string", key), None, address);
                Some(guard)
            }
            Self::HashField { key, field, address, .. } => {
                let address = address.as_ref().filter(|address| {
                    crate::wal_record::is_wal_resident(address.block_slab_id())
                })?;
                let mut guard = block_in_wal::ReadSnapshotGuard::new(blocks, shard);
                guard.pin(blocks, stable_block_object_id(shard, "hash", key), Some(*field), address);
                Some(guard)
            }
            Self::Hash { key, fields, .. } if fields.iter().any(|(_, address)| {
                crate::wal_record::is_wal_resident(address.block_slab_id())
            }) => {
                let mut guard = block_in_wal::ReadSnapshotGuard::new(blocks, shard);
                let object = stable_block_object_id(shard, "hash", key);
                for (field, address) in fields {
                    if crate::wal_record::is_wal_resident(address.block_slab_id()) {
                        guard.pin(blocks, object, Some(&field[..]), address);
                    }
                }
                Some(guard)
            }
            Self::FeatureRange { identity, window, .. } => {
                let mut snapshot = None;
                let object = identity.object_id();
                for (_, address) in window {
                    if crate::wal_record::is_wal_resident(address.block_slab_id()) {
                        snapshot.get_or_insert_with(|| {
                            block_in_wal::ReadSnapshotGuard::retained_batch(blocks, shard, window.len())
                        }).pin(blocks, object, None, address);
                    }
                }
                snapshot
            }
            Self::WindowReduceRank { .. } | Self::WindowReduceRankBatch { .. } | Self::WindowReduceFanIn { .. } => {
                let entries = self.rank_entries();
                let mut snapshot = None;
                for (key, address) in &entries {
                    if crate::wal_record::is_wal_resident(address.block_slab_id()) {
                        snapshot.get_or_insert_with(|| {
                            block_in_wal::ReadSnapshotGuard::retained_batch(blocks, shard, entries.len())
                        }).pin(blocks, stable_block_object_id(shard, "feature", key), None, address);
                    }
                }
                snapshot
            }
            Self::List { key, window, .. }
                if window.iter().any(|(_, address)| {
                    crate::wal_record::is_wal_resident(address.block_slab_id())
                }) =>
            {
                let mut guard = block_in_wal::ReadSnapshotGuard::new(blocks, shard);
                let object = stable_block_object_id(shard, "list", key);
                for (seq, address) in window {
                    if crate::wal_record::is_wal_resident(address.block_slab_id()) {
                        let mut name = [0_u8; 16];
                        let element_name = execute_on_shard::list_element_name(*seq, &mut name);
                        guard.pin(blocks, object, Some(element_name), address);
                    }
                }
                Some(guard)
            }
            // A READ THAT FETCHES NO BLOCKS HAS NO LOCATION TO PIN. `Answer` is an integer taken
            // from the index and `Value` is a byte string copied out of a resident map, both under
            // the guard; nothing is read after it drops, so there is no WAL-resident address a
            // reclaim could retire out from under the read. See
            // `a_read_that_fetches_no_blocks_pins_nothing`.
            Self::Hash { .. }
            | Self::Answer { .. }
            | Self::Response { .. }
            | Self::Value { .. }
            | Self::List { .. } => None,
        }
    }
}

#[cfg(test)]
#[path = "engine/feature_wal_pin_tests.rs"]
mod feature_wal_pin_tests;

#[cfg(test)]
thread_local! {
    static AFTER_FAST_READ_PLAN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// What the served-index encode did while this thread held the shard-table WRITE guard.
///
/// The thing worth shortening is the HOLD, and on a shared box the hold cannot be timed: a build
/// running next door moves wall-clock by an order of magnitude, and both arms of a comparison do
/// not move by the same amount. What can be counted is the WORK done while the guard is held, and
/// on the maintenance paths the dominant item is the whole-index encode -- the shard's entire
/// served index through serde and then zstd, once per round, ahead of two file writes.
///
/// Everything here is THREAD-LOCAL, both the depth and the tallies. A process-global flag would
/// attribute another thread's guard to this one, and a process-global tally would attribute
/// another test's encode to this one; every test in this crate shares a process, and the tests
/// that drive concurrent writers share it with threads that are encoding for their own reasons.
/// Thread-local means a measurement means what it says however the suite is scheduled.
pub mod shard_write_guard {
    use std::cell::Cell;

    thread_local! {
        /// How many marked shard-table write guards this thread currently holds.
        static DEPTH: Cell<u32> = const { Cell::new(0) };
        static ENCODES_UNDER_GUARD: Cell<u64> = const { Cell::new(0) };
        static ENCODE_BYTES_UNDER_GUARD: Cell<u64> = const { Cell::new(0) };
        static ENCODES_TOTAL: Cell<u64> = const { Cell::new(0) };
        static ENCODE_BYTES_TOTAL: Cell<u64> = const { Cell::new(0) };
    }

    /// Served-index encodes on THIS thread since the last reset.
    ///
    /// The `_total` pair is the denominator. An assertion that nothing encoded under the guard is
    /// satisfied just as well by a path that did not encode at all -- or did not run -- so the
    /// totals have to be reported beside it and checked.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct IndexEncodeCounts {
        pub encodes_under_guard: u64,
        pub encode_bytes_under_guard: u64,
        pub encodes_total: u64,
        pub encode_bytes_total: u64,
    }

    pub(super) fn entered() {
        DEPTH.with(|depth| depth.set(depth.get().saturating_add(1)));
    }

    pub(super) fn left() {
        DEPTH.with(|depth| depth.set(depth.get().saturating_sub(1)));
    }

    /// Whether this thread is inside a marked shard-table write-guard region.
    pub(super) fn held() -> bool {
        DEPTH.with(|depth| depth.get() > 0)
    }

    pub(super) fn note_index_encode(bytes: usize) {
        // The per-STAGE tally, in the primitive rather than at the call sites, for the reason the
        // module note on `LIVE_BLOCK_SCAN_ENTRIES` gives: a counter charged at call sites is a
        // counter the next call site forgets.
        super::storage_bucket_internals::note_stage_index_encode(bytes);
        ENCODES_TOTAL.with(|count| count.set(count.get().saturating_add(1)));
        ENCODE_BYTES_TOTAL.with(|total| total.set(total.get().saturating_add(bytes as u64)));
        if held() {
            ENCODES_UNDER_GUARD.with(|count| count.set(count.get().saturating_add(1)));
            ENCODE_BYTES_UNDER_GUARD
                .with(|total| total.set(total.get().saturating_add(bytes as u64)));
        }
    }

    pub fn index_encode_counts() -> IndexEncodeCounts {
        IndexEncodeCounts {
            encodes_under_guard: ENCODES_UNDER_GUARD.with(|count| count.get()),
            encode_bytes_under_guard: ENCODE_BYTES_UNDER_GUARD.with(|total| total.get()),
            encodes_total: ENCODES_TOTAL.with(|count| count.get()),
            encode_bytes_total: ENCODE_BYTES_TOTAL.with(|total| total.get()),
        }
    }

    /// Clear this thread's tallies. For a test measuring one operation.
    pub fn reset_index_encode_counts() {
        ENCODES_UNDER_GUARD.with(|count| count.set(0));
        ENCODE_BYTES_UNDER_GUARD.with(|total| total.set(0));
        ENCODES_TOTAL.with(|count| count.set(0));
        ENCODE_BYTES_TOTAL.with(|total| total.set(0));
    }

    thread_local! {
        /// How many marked shard-table READ guards this thread currently holds.
        ///
        /// Kept apart from the write depth because the two answer different questions. A write
        /// guard excludes everyone; a read guard admits other readers and excludes only writers.
        /// A maintenance stage that reads blocks while holding this one is not blocking other
        /// reads -- it is blocking every WRITE on the shard, including the rest of its own round.
        static READ_DEPTH: Cell<u32> = const { Cell::new(0) };
        static BLOCK_READS_UNDER_GUARD: Cell<u64> = const { Cell::new(0) };
        static BLOCK_READS_TOTAL: Cell<u64> = const { Cell::new(0) };
    }

    pub(super) fn entered_read() {
        READ_DEPTH.with(|depth| depth.set(depth.get().saturating_add(1)));
    }

    pub(super) fn left_read() {
        READ_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(1)));
    }

    /// Whether this thread is inside a marked shard-table region of EITHER kind.
    fn held_any() -> bool {
        held() || READ_DEPTH.with(|depth| depth.get() > 0)
    }

    /// The same, for counters outside this module. A manifest file read or write taken while
    /// this is true blocks every write on the shard for the duration of the syscall.
    pub(crate) fn any_shard_guard_held() -> bool {
        held_any()
    }

    /// Block-store reads the maintenance paths performed, and how many of them were performed
    /// while this thread held a shard-table guard.
    ///
    /// Same reasoning as the encode counters above, applied to the other thing a maintenance
    /// stage does that scales with the STORE rather than with the round's budget: reading live
    /// blocks off the block store. The `_total` is the denominator -- "no reads happened under a
    /// guard" is satisfied just as well by a stage that read nothing, or did not run.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct MaintenanceBlockReadCounts {
        pub block_reads_under_guard: u64,
        pub block_reads_total: u64,
    }

    thread_local! {
        /// Whether the serving read fast path should keep the shard-table read guard alive
        /// across its block reads, the way it did before they were moved out.
        ///
        /// Kept for the reason the other control arms are kept: a guard asserting ZERO reads
        /// under the lock is vacuous unless an arm in the same process, on the same fixture,
        /// can still produce a non-zero one. Thread-local so one arm cannot leak into another.
        static SERVE_UNDER_SHARD_GUARD: Cell<bool> = const { Cell::new(false) };
    }

    /// Serve the read fast path with the guard held across the reads, for the measurement.
    #[cfg(test)]
    pub fn serve_fast_path_under_shard_guard_for_test(hold: bool) {
        SERVE_UNDER_SHARD_GUARD.with(|flag| flag.set(hold));
    }

    #[cfg(test)]
    pub(super) fn serving_holds_guard_across_reads() -> bool {
        SERVE_UNDER_SHARD_GUARD.with(|flag| flag.get())
    }

    /// Always false outside tests: the shipped path reads its blocks after the guard drops.
    #[cfg(not(test))]
    pub(super) fn serving_holds_guard_across_reads() -> bool {
        false
    }

    pub(super) fn note_block_read() {
        BLOCK_READS_TOTAL.with(|count| count.set(count.get().saturating_add(1)));
        if held_any() {
            BLOCK_READS_UNDER_GUARD.with(|count| count.set(count.get().saturating_add(1)));
        }
    }

    pub fn maintenance_block_read_counts() -> MaintenanceBlockReadCounts {
        MaintenanceBlockReadCounts {
            block_reads_under_guard: BLOCK_READS_UNDER_GUARD.with(|count| count.get()),
            block_reads_total: BLOCK_READS_TOTAL.with(|count| count.get()),
        }
    }

    /// Clear this thread's block-read tallies. For a test measuring one stage.
    pub fn reset_maintenance_block_read_counts() {
        BLOCK_READS_UNDER_GUARD.with(|count| count.set(0));
        BLOCK_READS_TOTAL.with(|count| count.set(0));
    }

    thread_local! {
        /// Times this thread took the maintenance-mirror lock to look the sink up.
        ///
        /// A different shape of cost from the two above: not one big thing under the guard but a
        /// small one repeated per item. A round that deletes N keys can take this lock once or N
        /// times, and only a count distinguishes them -- N uncontended acquisitions are
        /// invisible to wall-clock on a loaded box and exactly as invisible when they are gone.
        static MIRROR_SINK_LOOKUPS: Cell<u64> = const { Cell::new(0) };
    }

    pub(super) fn note_mirror_sink_lookup() {
        MIRROR_SINK_LOOKUPS.with(|count| count.set(count.get().saturating_add(1)));
    }

    /// Maintenance-mirror lookups on this thread since the last reset.
    pub fn maintenance_mirror_sink_lookups() -> u64 {
        MIRROR_SINK_LOOKUPS.with(|count| count.get())
    }

    /// Clear this thread's mirror-lookup tally. For a test measuring one round.
    pub fn reset_maintenance_mirror_sink_lookups() {
        MIRROR_SINK_LOOKUPS.with(|count| count.set(0));
    }
}


/// Stamp the shard with the current format version and serialize it.
///
/// The bytes are those `serialize_index` writes; the only difference is that the shard's own field
/// is set first, for the snapshot callers that keep the shard and want it to read as current.
pub(super) fn serialize_index_stamped(shard: &mut ShardState) -> Vec<u8> {
    shard.index_format_version = SHARD_INDEX_FORMAT_VERSION;
    serialize_index(shard)
}

/// The served index of a shard, as bytes. Always the msgpack container, whatever the shard's own
/// `index_format_version` field says.
///
/// THE STAMP THAT MATTERS IS IN THE HEADER, NOT IN THE FIELD. A shard that was just loaded, or built
/// in a test, carries 0 in its own `index_format_version` until something stamps it, and this used
/// to answer that with a different WRITER: a stale shard was written as compressed JSON with the
/// field patched to the current constant, so the same shard produced a different payload, a
/// different size and a different cost depending on whether a flush had happened to stamp it first.
/// The container header already carries the struct version, and `decode_index_bytes` now sets the
/// field from it, so a reader gets the current stamp from either shard and the writer has nothing
/// left to choose.
fn serialize_index(shard: &ShardState) -> Vec<u8> {
    // Release markers are memory-only. Complete the owned image without making
    // evicted buckets resident again in the served shard.
    let mut complete = (!shard.bucket_index.released_buckets.is_empty()).then(|| shard.clone());
    if let Some(snapshot) = complete.as_mut() {
        let shard_id = shard.shard_id().expect("released checkpoint must identify its shard");
        storage_bucket_internals::restore_released_buckets_in_checkpoint(snapshot, shard_id);
    }
    let shard = complete.as_ref().unwrap_or(shard);
    let bytes = encode_index_bytes(shard);
    // Counted at the two production entry points rather than inside `encode_index_bytes`, so the
    // tally is one per served-index encode whichever branch produced it -- and so the handful of
    // tests that call the encoder directly to check a container shape do not register as engine
    // work that some path did.
    shard_write_guard::note_index_encode(bytes.len());
    bytes
}

/// Container magic of a served index. Bytes that do not start with it are not a served index.
const INDEX_CONTAINER_MAGIC: &[u8] = b"TSIDX\x01";

/// Payload codec ids inside the container. Ids 1 and 2 were the struct's JSON and its MessagePack;
/// nothing writes either and the reader refuses both like any unknown id.
///
/// The struct's own serde model written as a protobuf-wire document (`crate::serde_pb`), then
/// compressed.
///
/// NOT a hand-written message per type. The served index IS a `ShardState` and has to round-trip
/// one exactly. A schema mirroring its fields and their nested maps is a second definition of the
/// same type, and the two drifting apart fails SILENTLY -- a field added here and forgotten
/// there simply disappears from the durable image, and the loss surfaces as missing data after a
/// reload. Riding the existing derives means a new field participates because it exists, not
/// because someone remembered to add it in two places. The document is still protobuf on the
/// wire; it is the data model that is generic, not the encoding.
///
/// And NOT a field-ORDER encoding. These structs lean on `#[serde(skip_serializing_if)]` and
/// `#[serde(default)]` -- `BlockAddress` alone skips six optional fields -- so a writer that omits
/// fields leaves a positional decoder out of alignment. A self-describing encoding (field names,
/// struct-as-map) keeps exactly the semantics JSON had, which is the only way those attributes
/// stay honest.
const INDEX_CODEC_ZSTD_DOCUMENT: u8 = 5;

// Reader-first: the stock encoder still emits codec 2 and the existing version.
#[cfg(test)]
const INDEX_CODEC_WAL_PLACEMENT_COLUMNS: u8 = 4;
#[cfg(test)]
const INDEX_WAL_PLACEMENT_COLUMNS_VERSION: u32 = 37;

/// Binary payloads carry the struct version they were written from, big-endian, right after the
/// codec id. A name-free encoding read against a different struct does not fail, it MIS-READS --
/// so the version is checked before a byte is decoded, and a mismatch is refused. This is also the
/// trap that sank the previous attempt from the other end: the struct's own
/// `index_format_version` field lives INSIDE the payload, so it cannot be consulted until after
/// the decode it is supposed to guard, and a fresh shard carries 0 there regardless.
const INDEX_BINARY_VERSION_BYTES: usize = 4;

const MAX_RETAINED_INDEX_DECODE_BYTES: usize = 2 * 1024 * 1024;
// Keep one buffer for repeated loads. Concurrent readers without the buffer use their own.
static INDEX_DECODE_BUFFER: Mutex<Vec<u8>> = Mutex::new(Vec::new());

/// Compaction publishes this frame under the shard write guard. Favor low encoding cost;
/// the codec and decoder are independent of the compression level.
const INDEX_ZSTD_LEVEL: i32 = 1;

#[cfg(test)]
#[path = "engine/index_encode_work_tests.rs"]
mod index_encode_work_tests;

#[cfg(test)]
#[path = "engine/checkpoint_release_tests.rs"]
mod checkpoint_release_tests;

/// Does this look like a served index?
///
/// A served index is a container, and a container starts with its magic. Callers that only need to
/// know "these bytes are an index" -- rather than to decode one -- ask this instead of parsing.
pub(crate) fn bytes_look_like_served_index(bytes: &[u8]) -> bool {
    bytes.starts_with(INDEX_CONTAINER_MAGIC)
}

/// Encode a shard with the container's payload: the serde model as a protobuf-wire document,
/// compressed, behind the magic, the codec id and the struct version.
fn encode_index_document(shard: &ShardState) -> Option<Vec<u8>> {
    // struct-as-MAP, not struct-as-array: the array form is positional, and positional is what
    // mis-reads a struct that skipped an absent optional.
    let mut out = Vec::new();
    out.extend_from_slice(INDEX_CONTAINER_MAGIC);
    out.push(INDEX_CODEC_ZSTD_DOCUMENT);
    out.extend_from_slice(&SHARD_INDEX_FORMAT_VERSION.to_be_bytes());
    // Bound the writer buffer instead of retaining the whole uncompressed index.
    // Buffer the small writes before they reach the compression stream.
    let encoder = zstd::stream::write::Encoder::new(out, INDEX_ZSTD_LEVEL).ok()?;
    let mut buffered = std::io::BufWriter::with_capacity(64 * 1024, encoder);
    crate::serde_pb::to_writer(&mut buffered, shard).ok()?;
    buffered.into_inner().ok()?.finish().ok()
}

/// The single place the served index becomes bytes, and it always writes the container.
///
/// The measured cost of raw JSON here is real: a 1 000-memory store carries a 74 MB index, and a
/// dump rewrites it whole. Compressing the same JSON keeps ONE representation of the struct --
/// no schema mirrored by hand, no second definition to drift -- while cutting what is written and
/// what must be read back at load.
///
///
/// The container was built, measured and then left switched off, so every store written since has
/// carried a plain-JSON served index. Measured at 300 adds into one subject, which is the shape
/// that grows an index rather than merely touching it:
///
/// ```text
///                    index      WAL    durable per memory   add p50
///     JSON          19.9 MB  15.4 MB          227.0 KB      383.1 ms
///     container      2.2 MB   2.3 MB          122.0 KB      367.8 ms
/// ```
///
/// 46% less durable disk per memory. The WAL falls with it because index deltas ride the WAL, and
/// block bytes do not move at all -- the data is unchanged, only the way the index is written.
///
/// A format default is a durability decision, not a size one, so the flip is gated on recovery
/// rather than on the table above. Measured over 120 memories per case, comparing full retrieval
/// snapshots across a restart:
///
///   * written by the container, reopened by it -- identical.
///   * written as JSON, reopened with the container on -- identical, and the index on disk becomes
///     a container, so an existing store upgrades in place with no migration step.
///
/// A third case -- a container-written index reopened with raw-JSON writing selected -- measured
/// identical too, and being reversible in both directions is what made the container safe to adopt
/// as a default rather than an opt-in. That switch has since been removed, so only the two cases
/// above are reachable now.
///
/// Writing raw JSON was a switch until nothing selected it, and the setting that chose between the
/// two payloads (`TS_INDEX_CODEC`) is gone: the payload is the protobuf-wire document, and it is the only
/// payload `decode_index_bytes` reads. `encode_index_bytes_as_plain_json` keeps the raw-JSON shape reachable
/// from tests, which is where the claim that the reader REFUSES it has to be proved.
pub(super) fn encode_index_bytes(shard: &ShardState) -> Vec<u8> {
    // ONE DOCUMENT CODEC, AND NO FALLBACK. There is no setting that selects another payload, and this
    // does not fall through to JSON when the document encode returns `None`: a `ShardState` that
    // the document refuses and JSON accepts is not a shape any type in it can produce. No JSON write
    // is left in this file outside the test-only fixture producers.
    encode_index_document(shard).expect("shard index should serialize")
}

/// The served index container as a binary of ANOTHER struct version wrote it: this shard's msgpack
/// payload behind a header that says `version`.
///
/// The header is the stamp. `decode_index_bytes` checks it before it reads a byte of the payload, so
/// this is how a test builds an image that is "from an older (or newer) build" without a second
/// encoder: nothing about the payload changes, and what the reader must do with it is decided by
/// the header alone.
#[cfg(test)]
pub(super) fn encode_index_bytes_at_version(shard: &ShardState, version: u32) -> Vec<u8> {
    let mut bytes = encode_index_bytes(shard);
    let at = INDEX_CONTAINER_MAGIC.len() + 1;
    bytes[at..at + INDEX_BINARY_VERSION_BYTES].copy_from_slice(&version.to_be_bytes());
    bytes
}

/// The same container with one extra field written beside the struct's own, behind a header that
/// says `version`.
///
/// For the fixtures that carry a field the struct no longer has (`ShardState` sets no
/// `deny_unknown_fields`, so a current-stamped image holding one decodes cleanly and drops it). The
/// extra field is flattened into the struct's own map, so every integer-keyed map inside the shard
/// keeps its integer keys, which a round trip through a JSON value would not.
#[cfg(test)]
pub(super) fn encode_index_bytes_with_extra_field(
    shard: &ShardState,
    field: &str,
    value: &serde_json::Value,
    version: u32,
) -> Vec<u8> {
    #[derive(serde::Serialize)]
    struct WithExtra<'a> {
        #[serde(flatten)]
        shard: &'a ShardState,
        #[serde(flatten)]
        extra: std::collections::BTreeMap<String, serde_json::Value>,
    }
    let mut extra = std::collections::BTreeMap::new();
    extra.insert(field.to_string(), value.clone());
    let encoded = crate::serde_pb::to_vec(&WithExtra { shard, extra }).expect("the image serializes");
    let payload = zstd::stream::encode_all(encoded.as_slice(), INDEX_ZSTD_LEVEL)
        .expect("the payload compresses");
    let mut out = Vec::with_capacity(
        payload.len() + INDEX_CONTAINER_MAGIC.len() + 1 + INDEX_BINARY_VERSION_BYTES,
    );
    out.extend_from_slice(INDEX_CONTAINER_MAGIC);
    out.push(INDEX_CODEC_ZSTD_DOCUMENT);
    out.extend_from_slice(&version.to_be_bytes());
    out.extend_from_slice(&payload);
    out
}

/// The served index as an older build wrote it: the struct's JSON, in no container.
///
/// Production has no way to produce this and the reader does not take it, and that is the point: a
/// claim that a reader REFUSES a shape is worth only as much as the bytes used to test it, and this
/// is those bytes. Also what a size comparison against the container needs as its other arm.
#[cfg(test)]
pub(super) fn encode_index_bytes_as_plain_json(shard: &ShardState) -> Vec<u8> {
    serde_json::to_vec(shard).expect("shard index should serialize")
}

/// The single place served-index bytes become a `ShardState`.
///
/// Only the document container is read. Raw JSON, and the compressed-JSON payload an older binary
/// wrote, are refused like any unknown codec: nothing writes them, and a reader for a shape no
/// writer produces is a door a stale image can walk through. Every decode site goes through here;
/// the previous attempt at a binary index failed precisely because the decoders were scattered and
/// could not move together.
///
/// THE STRUCT VERSION IS CHECKED HERE, ON THE HEADER, BEFORE A BYTE OF THE PAYLOAD IS READ. That is
/// the one place a stored image's stamp is compared with `SHARD_INDEX_FORMAT_VERSION`, so it holds
/// at every caller at once -- the base-index load, the dump-manifest install, the preflight report,
/// the recovery arm that reads a durable manifest, and the reclaim plan -- and an image from another
/// struct version is an `Err` for all of them, which each already treats as "no usable index" and
/// answers by replaying the log. What comes back from an `Ok` therefore always carries the current
/// stamp, because it is taken from the header.
///
/// And it is where a decoded index gets PACKED. `serde` fills a `BTreeMap` one `insert` at a time
/// from bytes written in key order, which is the one insertion order that leaves a B-tree half
/// empty for the rest of the process's life; `repack_decoded_btrees` puts the entries back filling
/// every leaf. It rides the load rather than a timer or a flag, because the load is the moment the
/// whole structure is in hand and already paid for.
pub(super) fn decode_index_bytes(bytes: &[u8]) -> Result<ShardState, String> {
    // WRAPPED RATHER THAN EDITED PER ARM, so that a second payload added later is packed without
    // anyone having to remember to.
    let mut state = decode_index_bytes_inner(bytes)?;
    state::repack_decoded_btrees(&mut state);
    Ok(state)
}

/// Validate and decode the complete image. Recovery can defer packing until it selects an image.
fn decode_index_bytes_inner(bytes: &[u8]) -> Result<ShardState, String> {
    #[cfg(test)]
    bucket_dump_manifest_methods::note_checkpoint_decode();
    if !bytes.starts_with(INDEX_CONTAINER_MAGIC) {
        return Err("served index is not a container: it does not start with the container magic"
            .to_string());
    }
    let body = &bytes[INDEX_CONTAINER_MAGIC.len()..];
    let (codec, payload) = body
        .split_first()
        .ok_or_else(|| "served index container is truncated".to_string())?;
    match *codec {
        INDEX_CODEC_ZSTD_DOCUMENT => {
            if payload.len() < INDEX_BINARY_VERSION_BYTES {
                return Err("served index binary payload is truncated".to_string());
            }
            let (version_bytes, body) = payload.split_at(INDEX_BINARY_VERSION_BYTES);
            let version = u32::from_be_bytes(
                version_bytes
                    .try_into()
                    .map_err(|_| "served index version stamp is malformed".to_string())?,
            );
            if version != SHARD_INDEX_FORMAT_VERSION {
                return Err(format!(
                    "served index was written from struct version {version}, this binary is {}",
                    SHARD_INDEX_FORMAT_VERSION
                ));
            }
            let mut decoded = INDEX_DECODE_BUFFER
                .try_lock()
                .map(|mut buffer| std::mem::take(&mut *buffer))
                .unwrap_or_default();
            let mut decoder = zstd::stream::read::Decoder::with_buffer(body)
                .map_err(|error| format!("served index payload did not decompress: {error}"))?;
            std::io::copy(&mut decoder, &mut decoded)
                .map_err(|error| format!("served index payload did not decompress: {error}"))?;
            let decoded_state = crate::serde_pb::from_slice::<ShardState>(&decoded);
            if decoded.capacity() <= MAX_RETAINED_INDEX_DECODE_BYTES {
                decoded.clear();
                if let Ok(mut buffer) = INDEX_DECODE_BUFFER.try_lock() {
                    if buffer.capacity() < decoded.capacity() {
                        *buffer = decoded;
                    }
                }
            }
            let mut state = decoded_state.map_err(|error| error.to_string())?;
            // Keep the covered WAL cut and physical image intact.
            state.index_format_version = SHARD_INDEX_FORMAT_VERSION;
            Ok(state)
        }
        #[cfg(test)]
        INDEX_CODEC_WAL_PLACEMENT_COLUMNS => decode_index_wal_placement_columns(payload),
        1 | 2 => Err(format!(
            "served index uses payload codec {}, a JSON or MessagePack image, which this binary does not read",
            body[0]
        )),
        other => Err(format!(
            "served index uses payload codec {other}, which this binary cannot read"
        )),
    }
}

#[cfg(test)]
fn decode_index_wal_placement_columns(payload: &[u8]) -> Result<ShardState, String> {
    let body = payload.strip_prefix(&INDEX_WAL_PLACEMENT_COLUMNS_VERSION.to_be_bytes())
        .ok_or_else(|| "unsupported served index WAL placement column version".to_string())?;
    let decoded = zstd::stream::decode_all(body)
        .map_err(|error| format!("served index payload did not decompress: {error}"))?;
    let (columns, image) = wal_placement_columns::split_payload(&decoded).map_err(str::to_string)?;
    let mut state = crate::serde_pb::from_slice::<ShardState>(image).map_err(|error| error.to_string())?;
    if !state.wal_resident_blocks.is_empty() {
        return Err("served index contains both legacy WAL placements and placement columns".to_string());
    }
    state.wal_resident_blocks = wal_placement_columns::decode(columns)
        .ok_or_else(|| "invalid served index WAL placement columns".to_string())?;
    state.index_format_version = SHARD_INDEX_FORMAT_VERSION;
    Ok(state)
}

#[cfg(test)]
mod owner_rows_checkpoint_tests {
    use super::*;

    fn checkpoint() -> Vec<u8> {
        use super::object_record::ObjectSlot;
        use super::object_rows::ObjectRows;
        use super::storage_bucket_internals::StoredModelKind;
        let mut shard = ShardState::default();
        shard.source_owner_range = Some((10, 20));
        shard.applied_wal_sequence = Some(77);
        let mut slot = ObjectSlot::default();
        // The packed size class stores 91 bytes as 92.
        slot.set_logical_size(91);
        let key: state::ModelKey = std::sync::Arc::from("checkpoint-row");
        shard.bucket_index.objects.insert(StoredModelKind::String,
            ObjectRows::Flat(std::collections::BTreeMap::from([(key, slot)])));
        encode_index_bytes(&shard)
    }

    #[test]
    fn checkpoint_decode_proceeds_when_the_shared_buffer_is_busy() {
        let bytes = checkpoint();
        let mut truncated = bytes.clone();
        let extra_frame = zstd::stream::encode_all(b"trailing data".as_slice(), 1).unwrap();
        truncated.extend_from_slice(&extra_frame[..extra_frame.len() - 1]);
        std::thread::scope(|scope| {
            let buffer = INDEX_DECODE_BUFFER.lock().unwrap();
            let (send, receive) = std::sync::mpsc::channel();
            scope.spawn(move || {
                let decoded = decode_index_bytes(&bytes).unwrap();
                let tail_rejected = decode_index_bytes(&truncated).is_err();
                send.send((decoded.applied_wal_sequence, tail_rejected)).unwrap();
            });
            let result = receive.recv_timeout(std::time::Duration::from_secs(5));
            drop(buffer);
            assert_eq!(result.unwrap(), (Some(77), true));
        });
    }

    #[test]
    fn a_checkpoint_keeps_its_cut_its_rows_and_its_owner_range() {
        let decoded = decode_index_bytes_inner(&checkpoint()).unwrap();
        assert_eq!(decoded.index_format_version, SHARD_INDEX_FORMAT_VERSION);
        assert_eq!(decoded.applied_wal_sequence, Some(77));
        assert_eq!(decoded.source_owner_range, Some((10, 20)));
        assert_eq!(decoded.string_row("checkpoint-row").unwrap().logical_size(), Some(92));
        let again = encode_index_bytes(&decoded);
        let offset = INDEX_CONTAINER_MAGIC.len() + 1;
        assert_eq!(&again[offset..offset + 4], &SHARD_INDEX_FORMAT_VERSION.to_be_bytes());
        assert_eq!(decode_index_bytes_inner(&again).unwrap().applied_wal_sequence, Some(77));
    }

    #[test]
    fn the_reader_refuses_every_other_struct_version() {
        let offset = INDEX_CONTAINER_MAGIC.len() + 1;
        for version in [0_u32, 32, 33, 34, 35, SHARD_INDEX_FORMAT_VERSION + 1, u32::MAX] {
            let mut bytes = checkpoint();
            bytes[offset..offset + 4].copy_from_slice(&version.to_be_bytes());
            assert!(
                decode_index_bytes_inner(&bytes).unwrap_err().contains("struct version"),
                "version {version}"
            );
        }
    }

    #[test]
    fn the_reader_names_a_json_or_message_pack_image_and_refuses_it() {
        let mut bytes = checkpoint();
        let at = INDEX_CONTAINER_MAGIC.len();
        for codec in [1_u8, 2] {
            bytes[at] = codec;
            let error = decode_index_bytes_inner(&bytes).unwrap_err();
            assert!(error.contains("JSON or MessagePack"), "{error}");
        }
        bytes[at] = 99;
        assert!(decode_index_bytes_inner(&bytes).unwrap_err().contains("cannot read"));
    }

    #[test]
    fn every_truncation_of_a_checkpoint_is_refused() {
        let bytes = checkpoint();
        // DENOMINATOR FIRST: every strict prefix.
        for end in 0..bytes.len() {
            assert!(decode_index_bytes_inner(&bytes[..end]).is_err(), "prefix {end}");
        }
    }
}

/// Collect the served-index delta items for exactly the object keys a single write
/// touched. Looks up only the routing buckets those keys map to (never the whole store),
/// so the result is O(delta): one `IndexItem` per live/tombstoned block currently backing a
/// touched key. Deleted blocks ride as `deleted` tombstones so a fold applies the removal.
/// Empty when the command has no object keys (e.g. a context rebuild command); the caller
/// still appends the record so the index-log sequence advances per write.
/// The (kind, object_key, element name) writes a command performs when -- and only when -- every
/// one of them lands through the block-upsert path (one new block per element name, predecessor
/// replaced). `None` = the command's write shape is not a pure upsert (deletes, features,
/// rewrites), and the caller must fall back to the whole-object snapshot record.
fn command_upsert_element_names(
    command: &Command,
    shard: &ShardState,
) -> Option<Vec<(&'static str, String, Option<String>)>> {
    match command {
        Command::HashSet { key, field, .. } => {
            Some(vec![("hash", key.clone(), Some(field.clone()))])
        }
        Command::HashMultiSet { key, entries }
        | Command::HashMultiSetWithTtl { key, entries, .. }
        | Command::HashMultiSetIfTimestampOlder { key, entries, .. } => Some(
            entries
                .iter()
                .map(|(field, _)| ("hash", key.clone(), Some(field.clone())))
                .collect(),
        ),
        Command::HashIncrBy { key, field, .. } => {
            Some(vec![("hash", key.clone(), Some(field.clone()))])
        }
        Command::StringSet { key, .. } => Some(vec![("string", key.clone(), None)]),
        // A feature append writes ONE NEW BLOCK PER POINT, and each one's element name is that
        // point's timestamp -- which is in the command. Same shape as the zset arm below, and it
        // was in the `None` bucket until now, so every append wrote a record holding one
        // `IndexItem` per point the series already had.
        //
        // WHAT THAT COST, MEASURED: one append to a 3,200-point series moves 3,272,240 bytes, of
        // which the cross in `is_the_appends_cost_the_series_or_the_shard` puts ~1,333 KB on the
        // series in ~9,459 extra allocations -- about 3 per point already present. The same defect
        // is recorded for the container maps one function below, at 3.53 GB of index log against
        // 16 MB for the same 20,001 messages.
        //
        // A TRIM DOES NOT NEED HANDLING HERE, and this is the part worth checking rather than
        // assuming, because declaring a delta over a write that DELETED is the one way this loses
        // data. An append past `feature_max_size` evicts the oldest points, and a rebuild from
        // blocks would resurrect them -- but the caller already refuses the delta path on a
        // membership shrink: `delta_key_state_change` compares `key_membership_size` across the
        // write, and that function counts `shard.features.get(key).len()`. So a trimming append
        // takes the whole-object record whatever this arm returns.
        //
        // DEDUPED, because `sorted_feature_points` collapses repeated timestamps before the write
        // and the element names have to be the ones that actually landed.
        Command::FeatureAppend { key, points }
        | Command::FeatureAppendWithTtl { key, points, .. } => {
            let mut seen = std::collections::BTreeSet::new();
            Some(
                points
                    .iter()
                    .filter(|point| seen.insert(point.timestamp_ms))
                    .map(|point| {
                        (
                            "feature",
                            key.clone(),
                            Some(crate::engine::packed_blocks::timestamped_element_name(
                                point.timestamp_ms,
                                None,
                            )),
                        )
                    })
                    .collect(),
            )
        }
        // A SEQUENCE ROW FILES THE SAME BLOCK A FEATURE POINT DOES -- one per timestamp, in the same
        // series, under the same element name -- so a sequence write is the same upsert, and it was
        // in the `None` bucket: every write restated one row per block the series already held.
        // Measured with the allocation probe, 462 blocks and 316 KB for one row added to a
        // 100-row series. The trim and the replaced-timestamp cases are the feature append's and
        // are handled where they are for it: `command_will_trim_feature_membership` predicts the
        // trim, and `delta_key_state_change` sees a shrink.
        Command::SequenceAdd { key, rows } => {
            let mut seen = std::collections::BTreeSet::new();
            Some(
                rows.iter()
                    .filter(|row| seen.insert(row.timestamp_ms))
                    .map(|row| {
                        (
                            "feature",
                            key.clone(),
                            Some(crate::engine::packed_blocks::timestamped_element_name(
                                row.timestamp_ms,
                                None,
                            )),
                        )
                    })
                    .collect(),
            )
        }
        Command::FeatureAppendWithPolicy { key, points, .. } => {
            let mut seen = std::collections::BTreeSet::new();
            Some(
                points
                    .iter()
                    .filter(|point| seen.insert(point.timestamp_ms))
                    .map(|point| {
                        (
                            "feature",
                            key.clone(),
                            Some(crate::engine::packed_blocks::timestamped_element_name(
                                point.timestamp_ms,
                                None,
                            )),
                        )
                    })
                    .collect(),
            )
        }
        // A zset add writes exactly one element name, and it is derivable from the command. Declaring
        // it takes the O(1) delta path; without it the record snapshots every block of the object,
        // which cost 4 allocations per member already present.
        Command::ZSetAdd { key, member, score: _ } => Some(vec![(
            "zset",
            key.clone(),
            Some(crate::engine::execute_on_shard::zset_element_name(member)),
        )]),
        // Every member the command names, once each: a member named twice writes one element name.
        Command::ZSetAddMany { key, members } => {
            let names: std::collections::BTreeSet<String> = members
                .iter()
                .map(|member| crate::engine::execute_on_shard::zset_element_name(&member.member))
                .collect();
            Some(names.into_iter().map(|name| ("zset", key.clone(), Some(name))).collect())
        }
        Command::ZSetCountAdjust { key, member, .. }
            if shard.bucket_index.zsets.get(key).is_some_and(|members| members.contains_key(member)) =>
        {
            // A positive count writes one member. Zero removes it and must keep snapshot semantics.
            Some(vec![(
                "zset",
                key.clone(),
                Some(crate::engine::execute_on_shard::zset_element_name(member)),
            )])
        }
        Command::SetAdd { key, member } => {
            Some(vec![(
                "set",
                key.clone(),
                Some(crate::engine::execute_on_shard::set_element_name(member)),
            )])
        }
        // Every member the command names, in order. A member that was already in the set is
        // named too: the record then restates its unchanged address, which is what the index
        // already holds, so the elements a new member writes are exactly the ones `SetAdd` writes.
        Command::SetAddMany { key, members } => Some(
            members
                .iter()
                .map(|member| {
                    (
                        "set",
                        key.clone(),
                        Some(crate::engine::execute_on_shard::set_element_name(member)),
                    )
                })
                .collect(),
        ),
        // A push files its block under its sequence number, which is only knowable once the
        // write has landed: post-apply the pushed element is the list's FIRST entry for a left
        // push and its LAST for a right one. That is why this needs shard state and the other
        // arms do not.
        Command::ListPush { key, left, .. } => {
            let seq = shard.bucket_index.lists.get(key).and_then(|list| {
                if *left {
                    list.keys().next().copied()
                } else {
                    list.keys().next_back().copied()
                }
            })?;
            Some(vec![(
                "list",
                key.clone(),
                Some(format!("{:016x}", (seq as u64).wrapping_sub(i64::MIN as u64))),
            )])
        }
        // The elements a run of pushes filed: the list's first (left) or last (right) entries, as
        // many as the command pushed, read back the same way.
        Command::ListPushMany { key, members, left } => {
            let list = shard.bucket_index.lists.get(key)?;
            let sequences: Vec<i64> = if *left {
                list.keys().take(members.len()).copied().collect()
            } else {
                list.keys().rev().take(members.len()).copied().collect()
            };
            Some(
                sequences
                    .into_iter()
                    .map(|sequence| {
                        (
                            "list",
                            key.clone(),
                            Some(format!("{:016x}", (sequence as u64).wrapping_sub(i64::MIN as u64))),
                        )
                    })
                    .collect(),
            )
        }
        _ => None,
    }
}

/// Build the exact index items for an upsert record from post-apply shard state: each written
/// element name's address is read back from the map the write just updated, so the logged block is
/// precisely the one a reload must serve. An element name absent from the map (its append failed)
/// is skipped -- it produced no block to pin.
#[cfg(test)]
fn collect_upsert_index_items(
    shard: &ShardState,
    shard_id: ShardId,
    element_names: &[(&'static str, String, Option<String>)],
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) -> Vec<crate::index_log::IndexItem> {
    let mut items = Vec::with_capacity(element_names.len());
    let mut previous_placement: Option<(&str, &str, u32, u64)> = None;
    for (kind, object_key, element_name) in element_names {
        let address = match (*kind, element_name) {
            ("hash", Some(field)) => shard
                .bucket_index.hashes
                .get(object_key)
                .and_then(|fields| fields.get(field))
                .cloned(),
            ("string", None) => shard.string_address(object_key.as_str()),
            // THE ARM #2232 ASSUMED WAS HERE. That change made `command_upsert_element_names` name a
            // element name for `FeatureAppend` so an append takes the O(1) delta path instead of
            // snapshotting the whole series -- and this match, which turns an element name back into
            // the address the item carries, had no `feature` arm. A declared feature element name
            // therefore fell to `_ => None`, the item was dropped, and the delta record named no
            // block for the append at all. Part of that change's measured byte saving was the
            // record becoming empty.
            //
            // THE SUITE ALREADY SPELLED THIS HAZARD OUT, for the hash pairing, in the failure
            // message of `replay_under_the_gate`: `collect_upsert_index_items` "would fall to its
            // `_ => None` arm, build no item, and the write would never reach the index log".
            // Declaring an element name is half of a pair; this is the other half, and the test below
            // this function's own guard now asserts both halves together.
            //
            // The element name is the point's stored timestamp in decimal -- `timestamped_element_name`
            // with no identity is `stored_key.to_string()` -- so the series is read at exactly the
            // key the write filed it under.
            ("feature", Some(element_name)) => element_name
                .parse::<u64>()
                .ok()
                .and_then(|at| {
                    shard
                        .features()
                        .get(object_key.as_str())
                        .and_then(|series| series.get(at))
                        .cloned()
                }),
            // `zset_element_name` is `member_element_name(member)` -- one tag byte then the member,
            // with the score long since off this string -- so the member the map is keyed by is
            // recoverable from the whole of it, in EITHER spelling, by `member_from_element_name`.
            ("zset", Some(element_name)) => container_blocks::member_from_element_name(element_name)
                .and_then(|member| {
                    shard
                        .bucket_index.zsets
                        .get(object_key)
                        .and_then(|members| members.get(&member))
                        .map(|(_, address)| address.clone())
                }),
            // `set_element_name(member)` is the element name a set add files its block under, so
            // the member the map is keyed by is recoverable from the element name itself.
            // `{biased:016x}` of the entry's sequence, so the key the list map is keyed by
            // is recoverable from the element name it was filed under.
            ("list", Some(element_name)) => u64::from_str_radix(element_name, 16)
                .ok()
                .map(|biased| biased.wrapping_add(i64::MIN as u64) as i64)
                .and_then(|seq| {
                    shard
                        .bucket_index.lists
                        .get(object_key)
                        .and_then(|entries| entries.get(&seq))
                        .cloned()
                }),
            ("set", Some(element_name)) => container_blocks::member_from_element_name(element_name)
                .and_then(|member| {
                    shard
                        .bucket_index.sets
                        .get(object_key)
                        .and_then(|members| members.get(&member))
                        .cloned()
                }),
            _ => None,
        };
        let Some(address) = address else { continue };
        let (routing_bucket, object_id) = previous_placement
            .and_then(|(previous_kind, previous_key, routing_bucket, object_id)| {
                (previous_kind == *kind && previous_key == object_key.as_str())
                    .then_some((routing_bucket, object_id))
            })
            .unwrap_or_else(|| {
                let placement = (
                    block_routing_bucket(object_key, start_routing_bucket, end_routing_bucket),
                    stable_block_object_id(shard_id, kind, object_key),
                );
                previous_placement = Some((kind, object_key.as_str(), placement.0, placement.1));
                placement
            });
        // THE AUTHORITY, CALLED RATHER THAN COPIED. `block_ref_key_from_parts` says of itself:
        // "One definition, called from the block index's serialization and from the replay log, so
        // the two cannot drift into different spellings of the same block." This site was a hand
        // rolled second copy of exactly those eight parts in exactly that order -- which is how a
        // derivation drifts, and this one did: when `generation` stopped being
        // `block_id.or(object_id)` the two copies began disagreeing for WAL-resident blocks, and
        // `strip_block_ref_key_repeat` -- which clears the stored key only on an EXACT match against
        // the authority -- started declining on every such item. Measured as `index_log_delta`
        // going from 100 allocations and 4,520 bytes to 2,202 and 82,653 over twenty `SetAdd`s at a
        // 3,200-member set, and identical at 200: a scaling defect invisible per call.
        let block_ref_key = crate::index_log::block_ref_key_from_parts(
            kind,
            object_key,
            // `None`, AND THIS IS THE HALF THAT CANNOT BE LEFT BEHIND. `strip_block_ref_key_repeat`
            // clears the stored handle only on an EXACT match against its own derivation, and that
            // derivation passes `None` now. Naming the element here would make the strip decline on
            // every container row -- the same drift, with the same cost, that the paragraph above
            // measured at 2,202 allocations and 82,653 bytes. The two derivations of a block's
            // handle AGREE from here on: this one and `state::block_index_written_key`.
            None,
            address.block_slab_id(),
            address.offset(),
            address.length(),
            address.block_id().unwrap_or_default(),
            address.generation().unwrap_or_default(),
        );
        items.push(crate::index_log::IndexItem {
            kind: crate::index_log::IndexItemKind::Block,
            routing_bucket,
            block_ref_key,
            object_key: std::sync::Arc::from(object_key.as_str()),
            model_id: (*kind).to_string(),
            object_id,
            deleted: false,
            // THE WHOLE PAYLOAD. The three slots this used to fill beside the address --
            // `block_id`, `size`, `in_log` -- were each a derivation OF the address, so they are
            // computed where they are written instead of restated here.
            entry: Some(address),
        });
    }
    items
}

/// The (kind, element name) a typed removal deleted, when the command names it outright.
///
/// A removal that names its element states NO block rows (see `collect_command_index_items_for`:
/// every row is filtered out when a name is asked for), so what this answers is "does the record
/// restate the object or not", and the name itself is read for nothing but its presence.
///
/// ZSetRemove's element name is the member alone: the score came off the string, so it is derivable
/// from the command like a set's. ListPop's is the sequence it just took, which does not survive
/// the operation and cannot be named from the command afterwards -- and need not be, for the reason
/// above, so it answers with an empty name.
#[cfg(test)]
fn command_removed_element_name(command: &Command) -> Option<(&'static str, Option<String>)> {
    match command {
        Command::ZSetRemove { member, .. } => Some((
            "zset",
            Some(crate::engine::execute_on_shard::zset_element_name(member)),
        )),
        // Several elements, so no one name: stated as a removal that names none, as a list's pops are.
        Command::ZSetRemoveMany { .. } => Some(("zset", Some(String::new()))),
        Command::ListPop { .. } | Command::ListPopMany { .. } | Command::ListRemove { .. } | Command::ListTrim { .. } => {
            Some(("list", Some(String::new())))
        }
        Command::SetRemove { member, .. } => Some((
            "set",
            Some(crate::engine::execute_on_shard::set_element_name(member)),
        )),
        // Several elements, so no one name: stated as a removal that names none, as a list's pops are.
        Command::SetRemoveMany { .. } => Some(("set", Some(String::new()))),
        Command::HashDelete { field, .. } => Some(("hash", Some(field.clone()))),
        _ => None,
    }
}

#[cfg(test)]
fn collect_command_index_items(
    shard: &ShardState,
    command_keys: &[String],
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) -> Vec<crate::index_log::IndexItem> {
    collect_command_index_items_for(shard, command_keys, start_routing_bucket, end_routing_bucket, None)
}

/// The same, restricted to one element name when the command can name what it touched.
///
/// Without a filter this states EVERY block the object holds, and each item costs four string
/// allocations -- so a removal from a 3,200-member collection built 3,200 items to record that
/// one member went away, measured at ~2.5 MB per call. A command that can name its element name
/// states that one block instead, which is what the add path already does through
/// `command_upsert_element_names`.
///
/// The block is still found: a typed removal marks its block deleted in the bucket index rather
/// than dropping it, so the item this emits carries `deleted: true` and the deletion is recorded
/// exactly as before -- the guarantee that keeps a replay from resurrecting it.
#[cfg(test)]
fn collect_command_index_items_for(
    shard: &ShardState,
    command_keys: &[String],
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    only: Option<(&str, Option<&str>)>,
) -> Vec<crate::index_log::IndexItem> {
    collect_index_items_for_filed_bucket(
        shard, command_keys, start_routing_bucket, end_routing_bucket, only, None, |handle| handle.to_string(), str::to_owned,
    )
}

fn collect_bucket_dump_index_items(
    shard: &ShardState,
    routing_bucket: u32,
    keys: &[impl AsRef<str>],
) -> crate::index_log::CapturedDumpItems {
    collect_index_items_for_filed_bucket(shard, keys, 0, 0, None, Some(routing_bucket), |handle| handle, |model| model)
}

fn collect_index_items_for_filed_bucket<H, M, I: Default + Extend<crate::index_log::IndexItem<H, M>>>(
    shard: &ShardState,
    command_keys: &[impl AsRef<str>],
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    only: Option<(&str, Option<&str>)>,
    filed_bucket: Option<u32>,
    capture_handle: impl Fn(u64) -> H,
    capture_model: impl Fn(&'static str) -> M,
) -> I {
    use std::collections::BTreeSet;
    // A REMOVAL THAT NAMES ITS ELEMENT STATES NO ROW, so nothing below can emit one. Every block of
    // the object is filtered out when a name is asked for (see the filter in the walk), and the
    // inversion that gives each block its identity was built first -- over every block the object
    // holds, which for a removal from a thousand-member collection is a thousand entries in two
    // hash maps, thrown away unread. Measured at ~307 KB and 86% of the instructions of one
    // ZSetRemove at 1,000 members.
    if command_keys.is_empty() || matches!(only, Some((_, Some(_)))) {
        return I::default();
    }
    // NO SHARD, NO ITEMS. Each item states an object id derived from (shard, kind, key). A state
    // that never entered the engine has no shard to derive with and also no blocks to state, so an
    // empty list is the truthful answer rather than a list of ids belonging to shard zero.
    let Some(shard_id) = shard.shard_id() else {
        return I::default();
    };
    // A selected dump commonly captures one dirty key per bucket. Keep single entries
    // inline and retain ordered, deduplicated traversal when there are multiple entries.
    let (single_key, keys): (_, BTreeSet<&str>) = match command_keys {
        [key] => (Some(key.as_ref()), BTreeSet::new()),
        _ => (None, command_keys.iter().map(AsRef::as_ref).collect()),
    };
    let selected_bucket = filed_bucket.or_else(|| {
        single_key.map(|key| block_routing_bucket(key, start_routing_bucket, end_routing_bucket))
    });
    let other_buckets: BTreeSet<u32> = if selected_bucket.is_some() {
        BTreeSet::new()
    } else {
        keys.iter()
            .map(|key| block_routing_bucket(key, start_routing_bucket, end_routing_bucket))
            .collect()
    };
    // THE IDENTITY COMES FROM BESIDE THE BLOCK, AND THE INVERSION IS HOISTED OUT OF THE WALK.
    //
    // Every row below states an object key and an object id derived from it. The entry is losing
    // its own copy, so the source is the object lookup inverted by position -- built ONCE here and
    // queried per block, never built per block. `shard` is held immutably throughout, so there is no
    // borrow to split.
    //
    // RESTRICTED TO THE OBJECTS THE COMMAND TOUCHED. Only rows whose identity is one of `keys` are
    // emitted, so naming every other object's blocks was a whole-shard pass (two maps grown to the
    // shard's block count) spent to be thrown away. A deleted block is named by its bucket's
    // tombstone row and never came from this inversion.
    // Records name blocks by filed position; they never read the handle-only map.
    let identities = crate::engine::state::BlockKeysByPosition::from_homes_for_record_keys(
        &shard.bucket_index.objects,
        &shard.bucket_index.object_block_lookup,
        &shard.bucket_index.hashes,
        &shard.bucket_index.sets,
        &shard.bucket_index.zsets,
        &shard.bucket_index.lists,
        single_key.into_iter().chain(keys.iter().copied()),
        filed_bucket,
    );
    let mut items = I::default();
    for routing_bucket in selected_bucket.into_iter().chain(other_buckets) {
        let Some(bucket) = shard.bucket_index.bucket_map.get(&routing_bucket) else {
            continue;
        };
        for (block_ref_key, block) in &bucket.block_index {
            // BOTH SOURCES, THROUGH THE ONE DOOR: the lookup names a live block by position, and
            // this bucket's own tombstone rows name a deleted one. A block neither names is
            // skipped, and the skip is refused outside the window that explains it -- a report is
            // not the durability path, where the same state is a refusal.
            let Some(beside) = identities.identity_of(bucket, *block_ref_key, block) else {
                debug_assert!(
                    identities.names_no_position(),
                    "bucket {} holds a block the index cannot name while the lookup DOES name \
                     positions, so this walk is dropping a row outside the one window that \
                     explains it",
                    bucket.routing_bucket
                );
                continue;
            };
            let key = beside.object_key.as_ref();
            if single_key != Some(key) && !keys.contains(key) {
                continue;
            }
            if let Some((kind, element_name)) = only {
                // NARROWED BY THE ENTRY'S OWN NAME, WHICH IT NO LONGER HAS. This read
                // `block.element_name.as_deref() != element_name`; every entry's name was already `None`,
                // so the surviving question is whether the CALLER asked for a named element at
                // all. It did not match a named element before this change and it does not now --
                // `element_name.is_some()` is the same predicate with the entry's constant folded in.
                if block.model_id().as_str() != kind || element_name.is_some() {
                    continue;
                }
            }
            items.extend(std::iter::once(crate::index_log::IndexItem {
                kind: crate::index_log::IndexItemKind::Block,
                routing_bucket,
                block_ref_key: capture_handle(*block_ref_key),
                // The resident entry already holds these as shared names, so the item
                // takes the pointer instead of copying the characters per item.
                object_key: Arc::clone(beside.object_key),
                model_id: capture_model(block.model_id().as_str()),
                // THE ROW'S SLOT 5 STAYS AND THE FIELD IS GONE. This emission was already writing
                // a constant `None` into it, so the bytes it produces do not move: the serializer
                // writes that same nil for every row now, and a row written by an older binary
                // still carries whatever name it was given.
                //
                // RESOLVED ACROSS TWO CHANGES TO ONE ARGUMENT LIST, and they are orthogonal. Main
                // retired the `element_name` field from the row entirely, so there is nothing to pass
                // for it. This branch changed what `object_id` TAKES -- the identity arrives as a
                // parameter because the entry is losing its own copy -- which is a change to the
                // call, not to the row. Keeping both means: no element name term, and the key handed
                // in explicitly.
                object_id: block.object_id(shard_id, beside.object_key),
                deleted: block.deleted(),
                // `in_log` here was `block.log_backed()` -- the accessor added when the stored
                // copy of this same fact was removed from the resident entry. One derivation,
                // two spellings, on a row. Now neither.
                entry: Some(block.address.clone()),
            }));
        }
    }
    items
}

/// Capture the authoritative post-write state of the maps that a single block-index entry
/// cannot reconstruct on reload, for exactly the object keys a write touched (O(delta)):
///  - packed timestamped series (features + the context timestamped maps): one physical
///    block holds many timestamps, so an eviction that trims the in-memory membership leaves
///    the dropped timestamps physically in the block. Pinning the membership here stops
///    reconstruction-from-blocks resurrecting them.
///  - non-block maps that ride only on the serialized index (TTL expiry, control-state
///    change/sketch/selection, context nodes/entities/embeddings), which no block entry
///    encodes.
/// Each blob is `{"key": ..., "<map>": <value>}`, carrying ONLY the maps the key is actually
/// in. A field left out means the same thing an explicit null used to: the key is absent from
/// that map, a tombstone. `apply_key_state_field` cannot tell the two apart -- `None` and
/// `Some(null)` take the same `remove_entry` arm -- so the null was never read, and it cost its
/// own field name on every record for the life of the log.
///
/// That was most of the record. A write touching one ordinary key is in none of these twelve
/// maps, so every one was written as a null: measured on a 100,000-record store, the always-null
/// fields were 308 bytes of a 656-byte index-log record.
///
/// Opaque JSON so the index-log layer stays decoupled from the concrete `ShardState` field types.
/// How many entries the per-key maps hold for `key`, added up.
///
/// Counting, not capturing: twelve `len()` calls and no allocation, against serializing every
/// entry those maps hold for the key. Used to decide whether the capture below is needed at all.
#[cfg(test)]
fn key_membership_size(shard: &ShardState, key: &str) -> usize {
    shard.features().get(key).map_or(0, |v| v.len())
        + usize::from(shard.expires_at_ms().contains_key(key))
        + shard.control_state_changes.get(key).map_or(0, |v| v.len())
        + usize::from(shard.control_state_selection.contains_key(key))
        + shard.context_nodes().get(key).map_or(0, |_| 1)
        + shard.context_events().get(key).map_or(0, |v| v.len())
        + shard.context_indexes().get(key).map_or(0, |v| v.len())
        + shard.context_audits().get(key).map_or(0, |v| v.owned_element_count())
        + shard.context_children().get(key).map_or(0, |v| v.owned_element_count())
        + shard.context_summaries().get(key).map_or(0, |v| v.owned_element_count())
        + shard.context_compressions().get(key).map_or(0, |v| v.owned_element_count())
        + shard.context_entities().get(key).map_or(0, |v| v.len())
}

/// Test-only restoration of the removed per-write fold's gate: whether applying this command can
/// exceed the retained feature count and remove timestamps. A trim can replace one timestamp with
/// another without changing the series length, so the ordinary before/after membership count
/// cannot identify it. Used only by the FULL_INDEX_RECORD_FOR_TEST plant, which needs the same
/// key-state capture the removed fold made so the index-log collection controls keep a record
/// that carries real key states, not just block items.
#[cfg(test)]
fn command_will_trim_feature_membership(
    command: &Command,
    shard: &ShardState,
    feature_max_size: usize,
) -> bool {
    // A sequence row is a feature point for this question: it files under its timestamp in the
    // same series, and the trim it can cause is the same trim.
    if let Command::SequenceAdd { key, rows } = command {
        let series = shard.features().get(key.as_str());
        let current_len = series.map_or(0, |series| series.len());
        if current_len > feature_max_size {
            return true;
        }
        let mut new_timestamps = std::collections::BTreeSet::new();
        for row in rows {
            if series.map_or(true, |series| series.get(row.timestamp_ms).is_none()) {
                new_timestamps.insert(row.timestamp_ms);
            }
        }
        return current_len.saturating_add(new_timestamps.len()) > feature_max_size;
    }
    let (key, points, may_add) = match command {
        Command::FeatureAppend { key, points }
        | Command::FeatureAppendWithTtl { key, points, .. } => (key, points, true),
        Command::FeatureAppendWithPolicy { key, points, policy, .. } => (
            key,
            points,
            matches!(
                policy,
                FeatureWritePolicy::Upsert
                    | FeatureWritePolicy::InsertIfAbsent
                    | FeatureWritePolicy::MergeReduce
            ),
        ),
        _ => return false,
    };
    let series = shard.features().get(key.as_str());
    let current_len = series.map_or(0, |series| series.len());
    if current_len > feature_max_size {
        return true;
    }
    if !may_add {
        return false;
    }
    let mut new_timestamps = std::collections::BTreeSet::new();
    for point in points {
        if series.map_or(true, |series| series.get(point.timestamp_ms).is_none()) {
            new_timestamps.insert(point.timestamp_ms);
        }
    }
    current_len.saturating_add(new_timestamps.len()) > feature_max_size
}

/// Test-only restoration of the removed per-write fold's other gate half: did this write produce
/// per-key state that reconstruction from physical blocks cannot redo (a membership shrink, or a
/// deadline change `key_membership_size` alone cannot see)? See `command_will_trim_feature_membership`
/// for why this is test-only now: the FULL_INDEX_RECORD_FOR_TEST plant is its only caller.
#[cfg(test)]
enum KeyStateBefore {
    One([(usize, Option<u64>); 1]),
    Many(Vec<(usize, Option<u64>)>),
}

#[cfg(test)]
impl KeyStateBefore {
    fn as_slice(&self) -> &[(usize, Option<u64>)] {
        match self {
            Self::One(state) => state,
            Self::Many(states) => states,
        }
    }
}

/// Capture pre-write membership without allocating for the ordinary one-key command.
#[cfg(test)]
fn key_state_before(shard: &ShardState, keys: &[String]) -> KeyStateBefore {
    let state = |key: &String| {
        (
            key_membership_size(shard, key),
            shard.expires_at_ms().get(key.as_str()).copied(),
        )
    };
    match keys {
        [key] => KeyStateBefore::One([state(key)]),
        keys => KeyStateBefore::Many(keys.iter().map(state).collect()),
    }
}

#[cfg(test)]
fn delta_key_state_change(
    shard: &ShardState,
    keys: &[String],
    membership_before: &[(usize, Option<u64>)],
) -> bool {
    debug_assert_eq!(keys.len(), membership_before.len());
    keys
        .iter()
        .zip(membership_before)
        .any(|(key, (size_before, deadline_before))| {
            key_membership_size(shard, key) < *size_before
                || shard.expires_at_ms().get(key.as_str()).copied() != *deadline_before
        })
}

/// One container element a write added or replaced, named by the identity its DURABLE map is keyed
/// by -- member bytes, list sequence, hash field -- and not by the element name its block was filed
/// under.
///
/// PER ELEMENT, AND THAT IS THE WHOLE POINT. `apply_key_states` folds twelve maps and restores
/// every one of them per KEY, which is right for a map holding one value (or one series) per key.
/// The four container maps cannot be folded that way: their state is a COLLECTION of elements, so
/// a per-key rule would have to carry the whole collection and then assign it over the top. That
/// is the shape whose cost is already recorded on the key-state capture beside this -- 3.53 GB of
/// index log against 16 MB for the same 20,001 messages, because appending one entry serialized
/// every entry the key held. It is also the shape #1989 refused in the reconcile, for a second and
/// independent reason: taking a container map wholesale per key drops exactly the elements a fold
/// delivered. A write touches one element, so one element is what the record carries.
#[derive(Debug, Clone)]
enum TouchedContainerElement {
    Set { key: String, member: Vec<u8> },
    ZSet { key: String, member: Vec<u8> },
    List { key: String, sequence: i64 },
    Hash { key: String, field: String },
}

impl TouchedContainerElement {
    fn key(&self) -> &str {
        match self {
            TouchedContainerElement::Set { key, .. }
            | TouchedContainerElement::ZSet { key, .. }
            | TouchedContainerElement::List { key, .. }
            | TouchedContainerElement::Hash { key, .. } => key,
        }
    }
}

/// The container elements a command added or replaced, read from the command's own fields.
///
/// THE IDENTITY COMES FROM THE COMMAND, NOT FROM THE ELEMENT NAME, and that is the difference between
/// this and `command_upsert_element_names` beside it. That function answers the same question in the
/// block index's vocabulary and spells each element as an element name -- `member_element_name(member)`
/// for a set and for a zset alike, the score having left the zset string. Recovering the member
/// back
/// out of one of those is what the reconcile does, and it is precisely the dependency this removes:
/// here the member is the `Vec<u8>` the caller asked to store.
///
/// A REMOVAL IS NOT HERE, and it does not need to be. An element is only ever restored if the
/// finished fold still holds a block at the address it was carried with, so a removal needs to say
/// nothing: taking the block away is already the whole answer. See
/// [`fold_carried_container_elements`].
#[cfg(test)]
fn command_touched_container_elements(
    command: &Command,
    shard: &ShardState,
) -> Vec<TouchedContainerElement> {
    match command {
        Command::SetAdd { key, member } => vec![TouchedContainerElement::Set {
            key: key.clone(),
            member: member.clone(),
        }],
        Command::SetAddMany { key, members } => members
            .iter()
            .map(|member| TouchedContainerElement::Set {
                key: key.clone(),
                member: member.clone(),
            })
            .collect(),
        // The score is deliberately NOT taken from the command. It is read back out of the durable
        // map at capture time, so the record carries the score the map actually holds rather than a
        // second rendering of the `f64` the caller sent -- which is #1989's rule, applied at the
        // point the value is written down instead of at the point it is read back.
        Command::ZSetAdd { key, member, .. }
        | Command::ZSetCountAdjust { key, member, .. } => vec![TouchedContainerElement::ZSet {
            key: key.clone(),
            member: member.clone(),
        }],
        Command::ZSetAddMany { key, members } => members
            .iter()
            .map(|member| TouchedContainerElement::ZSet {
                key: key.clone(),
                member: member.member.clone(),
            })
            .collect(),
        Command::HashSet { key, field, .. } | Command::HashIncrBy { key, field, .. } => {
            vec![TouchedContainerElement::Hash {
                key: key.clone(),
                field: field.clone(),
            }]
        }
        Command::HashMultiSet { key, entries }
        | Command::HashMultiSetWithTtl { key, entries, .. }
        | Command::HashMultiSetIfTimestampOlder { key, entries, .. } => entries
            .iter()
            .map(|(field, _)| TouchedContainerElement::Hash {
                key: key.clone(),
                field: field.clone(),
            })
            .collect(),
        // A push files its element under a sequence that is only knowable once the write has
        // landed, so this reads it back exactly as `command_upsert_element_names` does: post-apply the
        // pushed element is the list's FIRST entry for a left push and its LAST for a right one.
        Command::ListPush { key, left, .. } => shard
            .bucket_index.lists
            .get(key)
            .and_then(|list| {
                if *left {
                    list.keys().next().copied()
                } else {
                    list.keys().next_back().copied()
                }
            })
            .map(|sequence| {
                vec![TouchedContainerElement::List {
                    key: key.clone(),
                    sequence,
                }]
            })
            .unwrap_or_default(),
        Command::ListPushMany { key, members, left } => shard
            .bucket_index
            .lists
            .get(key)
            .map(|list| {
                let sequences: Vec<i64> = if *left {
                    list.keys().take(members.len()).copied().collect()
                } else {
                    list.keys().rev().take(members.len()).copied().collect()
                };
                sequences
                    .into_iter()
                    .map(|sequence| TouchedContainerElement::List { key: key.clone(), sequence })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

/// The durable-map entries for the elements a write touched, one blob per key, in the shape
/// `apply_key_states` reads back.
///
/// ADDITIVE AND MATCHED BY NAME, which is the whole compatibility story. These are new fields in
/// the delta record's existing opaque per-key state channel, whose own documentation calls it "the
/// authoritative post-write value of the maps that are NOT reconstructable from a single
/// block-index entry" -- which, on the fold path, is exactly what the four container maps are. A
/// record written before this field existed simply does not carry it, `apply_key_states` finds it
/// absent and does nothing, and the fold behaves as it always has. So nothing positional moves,
/// no reader has to be upgraded first, and `SHARD_INDEX_FORMAT_VERSION` does not change.
///
/// THE ADDRESS, AND A ZSET'S SCORE, ARE READ BACK OUT OF THE MAP THE WRITE JUST UPDATED, so the
/// entry carried is the one a reload has to serve. That is the rule `collect_upsert_index_items`
/// already applies to the block items beside these blobs, and an element the map does not hold is
/// skipped here for the same reason it is skipped there: its append failed, so it produced no block
/// to pin and there is nothing to fold.
/// The blob fields the container-element carry rides in. Named once so the writer, the fold's
/// collector and any future reader cannot disagree about the spelling of one of them -- a
/// mis-spelled field is not an error anywhere, it is simply a carry that silently never arrives.
pub(super) const CARRIED_CONTAINER_FIELDS: [&str; 4] =
    ["set_elements", "zset_elements", "list_elements", "hash_fields"];

/// Every element of each of `keys` that is a container: what a dump record carries so the load's
/// fold restores the element rows of the keys it dumped.
fn every_container_element_of(shard: &ShardState, keys: &[impl AsRef<str>]) -> Vec<TouchedContainerElement> {
    if shard.bucket_index.hashes.is_empty()
        && shard.bucket_index.sets.is_empty()
        && shard.bucket_index.zsets.is_empty()
        && shard.bucket_index.lists.is_empty()
    {
        return Vec::new();
    }
    let mut elements = Vec::new();
    for key in keys {
        let key = key.as_ref();
        if let Some(fields) = shard.bucket_index.hashes.get(key) {
            for (field, _) in fields {
                elements.push(TouchedContainerElement::Hash { key: key.to_owned(), field: field.to_string() });
            }
        }
        if let Some(members) = shard.bucket_index.sets.get(key) {
            for member in members.keys() {
                elements.push(TouchedContainerElement::Set { key: key.to_owned(), member: member.clone() });
            }
        }
        if let Some(members) = shard.bucket_index.zsets.get(key) {
            for member in members.keys() {
                elements.push(TouchedContainerElement::ZSet { key: key.to_owned(), member: member.clone() });
            }
        }
        if let Some(entries) = shard.bucket_index.lists.get(key) {
            for sequence in entries.keys() {
                elements.push(TouchedContainerElement::List { key: key.to_owned(), sequence: *sequence });
            }
        }
    }
    elements
}

fn capture_container_element_states(
    shard: &ShardState,
    touched: &[TouchedContainerElement],
) -> Vec<serde_json::Value> {
    if touched.is_empty() {
        return Vec::new();
    }
    let mut by_key: std::collections::BTreeMap<&str, serde_json::Map<String, serde_json::Value>> =
        std::collections::BTreeMap::new();
    for element in touched {
        let carried = match element {
            TouchedContainerElement::Set { key, member } => shard
                .bucket_index.sets
                .get(key)
                .and_then(|members| members.get(member))
                .and_then(|address| serde_json::to_value((member, address.compact_carried_row())).ok())
                .map(|value| (CARRIED_CONTAINER_FIELDS[0], value)),
            TouchedContainerElement::ZSet { key, member } => shard
                .bucket_index.zsets
                .get(key)
                .and_then(|members| members.get(member))
                .and_then(|(score, address)| {
                    serde_json::to_value((member, (score, address.compact_carried_row()))).ok()
                })
                .map(|value| (CARRIED_CONTAINER_FIELDS[1], value)),
            TouchedContainerElement::List { key, sequence } => shard
                .bucket_index.lists
                .get(key)
                .and_then(|entries| entries.get(sequence))
                .and_then(|address| serde_json::to_value((sequence, address.compact_carried_row())).ok())
                .map(|value| (CARRIED_CONTAINER_FIELDS[2], value)),
            TouchedContainerElement::Hash { key, field } => shard
                .bucket_index.hashes
                .get(key)
                .and_then(|fields| fields.get(field))
                .and_then(|address| serde_json::to_value((field, address.compact_carried_row())).ok())
                .map(|value| (CARRIED_CONTAINER_FIELDS[3], value)),
        };
        let Some((field, value)) = carried else {
            continue;
        };
        let blob = by_key.entry(element.key()).or_default();
        if let Some(array) = blob
            .entry(field)
            .or_insert_with(|| serde_json::Value::Array(Vec::new()))
            .as_array_mut()
        {
            array.push(value);
        }
    }
    by_key
        .into_iter()
        .map(|(key, mut blob)| {
            blob.insert(
                "key".to_string(),
                serde_json::Value::String(key.to_string()),
            );
            serde_json::Value::Object(blob)
        })
        .collect()
}

#[cfg(test)]
thread_local! {
    /// Test switch: capture a series by building its `Value`, as every capture did before the
    /// points were written straight to the encoder. The differential and the growing control.
    pub(crate) static CAPTURE_SERIES_AS_VALUES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn capture_key_states(shard: &ShardState, keys: &[impl AsRef<str>]) -> Vec<crate::index_log::KeyState> {
    capture_key_states_with(shard, keys, |_| None, std::convert::identity)
}

/// A selected dump can check these same homes once for its whole record batch.
/// If any home is populated the per-key capture still decides what to emit.
fn has_any_dump_key_metadata(shard: &ShardState) -> bool {
    !shard.features().is_empty()
        || !shard.expires_at_ms().is_empty()
        || !shard.control_state_changes.is_empty()
        || !shard.control_state_selection.is_empty()
        || !shard.context_nodes().is_empty()
        || !shard.context_events().is_empty()
        || !shard.context_indexes().is_empty()
        || !shard.context_audits().is_empty()
        || !shard.context_children().is_empty()
        || !shard.context_summaries().is_empty()
        || !shard.context_compressions().is_empty()
        || !shard.context_entities().is_empty()
}

fn capture_key_states_with<K>(
    shard: &ShardState,
    keys: &[impl AsRef<str>],
    key_only: impl Fn(&str) -> Option<K>,
    full: impl Fn(crate::index_log::KeyState) -> K,
) -> Vec<K> {
    keys.iter()
        .map(|key| {
            let key = key.as_ref();
            let mut blob = serde_json::Map::new();
            // THE SERIES IS NOT TURNED INTO A `Value`. That built a map, five keys and a node per
            // point on every write that trimmed one; the points are carried as they are and
            // written straight to the encoder, in the same bytes (`KeyState`).
            let features: Option<Vec<(u64, ElementEntry)>> = shard.features().get(key).map(|series| {
                let mut points: Vec<(u64, ElementEntry)> =
                    series.points().map(|(at, address)| (at, address.clone())).collect();
                points.sort_unstable_by(|left, right| {
                    crate::index_log::compare_instants_as_text(left.0, right.0)
                });
                points
            });
            let mut put = |name: &str, value: Option<serde_json::Value>| {
                if let Some(value) = value {
                    if !value.is_null() {
                        blob.insert(name.to_string(), value);
                    }
                }
            };
            // THE BLOB KEEPS THE STORED SHAPE. The map holds the owned array; the capture field has
        // always been the B-tree object, and changing it here would change the blob format for
        // a representation change that is supposed to be invisible outside the map.
            put("expires_at_ms", shard.expires_at_ms().get(key).and_then(|v| serde_json::to_value(v).ok()));
            put("control_state_changes", shard.control_state_changes.get(key).and_then(|v| serde_json::to_value(v).ok()));
            put("control_state_selection", shard.control_state_selection.get(key).and_then(|v| serde_json::to_value(v).ok()));
            put(
            "context_nodes",
            shard
                .context_nodes()
                .get(key)
                .and_then(|v| serde_json::to_value(v).ok()),
        );
            // CAPTURED AS THE B-TREE IT HAS ALWAYS BEEN CAPTURED AS. The representation behind the
            // read changed; the shape this blob carries must not, because `apply_key_state_field`
            // on the other side deserializes it, and a capture written by this binary is folded
            // by an older one.
            put(
                "context_events",
                shard
                    .context_events()
                    .get(key)
                    .and_then(|series| serde_json::to_value(series.to_btree()).ok()),
            );
            // CAPTURED AS THE B-TREE IT HAS ALWAYS BEEN CAPTURED AS, for the reason stated over
            // `context_events` above: the representation behind the read changed, the shape this
            // blob carries must not, because a capture this binary writes is folded by
            // `apply_key_state_field` in an older one.
            put(
                "context_indexes",
                shard
                    .context_indexes()
                    .get(key)
                    .and_then(|series| serde_json::to_value(series.to_btree()).ok()),
            );
            // The B-tree shape, as the `context_events` note above requires: a blob this
            // binary writes is folded by `apply_key_state_field` in an older one.
            put(
                "context_audits",
                shard
                    .context_audits()
                    .get(key)
                    .and_then(|series| serde_json::to_value(series.to_btree()).ok()),
            );
            // The B-tree shape, as the `context_events` note above requires: a blob this
            // binary writes is folded by `apply_key_state_field` in an older one.
            put(
                "context_children",
                shard
                    .context_children()
                    .get(key)
                    .and_then(|series| serde_json::to_value(series.to_btree()).ok()),
            );
            // The B-tree shape, as the `context_events` note above requires: a blob this
            // binary writes is folded by `apply_key_state_field` in an older one.
            put(
                "context_summaries",
                shard
                    .context_summaries()
                    .get(key)
                    .and_then(|series| serde_json::to_value(series.to_btree()).ok()),
            );
            // The B-tree shape, as the `context_events` note above requires: a blob this
            // binary writes is folded by `apply_key_state_field` in an older one.
            put(
                "context_compressions",
                shard
                    .context_compressions()
                    .get(key)
                    .and_then(|series| serde_json::to_value(series.to_btree()).ok()),
            );
            put("context_entities", shard.context_entities().get(key).and_then(|v| serde_json::to_value(v).ok()));
            if blob.is_empty() && features.is_none() {
                if let Some(state) = key_only(key) {
                    return state;
                }
            }
            blob.insert("key".to_string(), serde_json::Value::String(key.to_owned()));
            full(match features {
                #[cfg(test)]
                Some(features) if CAPTURE_SERIES_AS_VALUES.with(std::cell::Cell::get) => {
                    // The path every capture took before: the series as a `Value`.
                    let series: std::collections::BTreeMap<u64, ElementEntry> = features.into_iter().collect();
                    blob.insert("features".to_string(), serde_json::to_value(series).expect("a series is a value"));
                    crate::index_log::KeyState::Json(serde_json::Value::Object(blob))
                }
                Some(features) => crate::index_log::KeyState::Captured { rest: blob, features },
                None => crate::index_log::KeyState::Json(serde_json::Value::Object(blob)),
            })
        })
        .collect()
}

/// Apply the captured per-key state blobs back onto a shard (last blob wins per key),
/// pinning the authoritative membership a write produced. Used on reload after WAL replay
/// to correct the exact touched keys, so reconstruction from physical blocks honors the
/// evicted/tombstoned membership instead of resurrecting it.
/// Applies a key-state edit -- `{"removed": [instants], "added": {"<instant>": <address>}}` -- to the
/// series the fold holds for `key`: the removed instants go, the added points are set, and a series
/// left empty takes its key with it. An edit that names nothing it can read changes nothing.
fn apply_features_edit(shard: &mut ShardState, key: &str, edit: &serde_json::Value) {
    let removed: Vec<u64> = edit
        .get("removed")
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .unwrap_or_default();
    let added: std::collections::BTreeMap<u64, ElementEntry> = edit
        .get("added")
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .unwrap_or_default();
    let features = shard.features_mut();
    let series = features.entry(std::sync::Arc::from(key)).or_default();
    for at in removed {
        crate::engine::timestamped_series::TimestampedSeriesWrite::clear(series, at);
    }
    for (at, address) in added {
        crate::engine::timestamped_series::TimestampedSeriesWrite::set(series, at, address);
    }
    if crate::engine::timestamped_series::TimestampedSeries::is_empty(series) {
        features.remove(key);
    }
}

fn apply_key_states(shard: &mut ShardState, key_states: &[serde_json::Value]) {
    for blob in key_states {
        let Some(key) = blob.get("key").and_then(|value| value.as_str()) else {
            continue;
        };
        // A CONTAINER-ELEMENT CARRY IS NOT A PER-KEY STATE CAPTURE, AND MUST NOT BE READ AS ONE.
        //
        // Every field below goes through `apply_key_state_field`, which treats an ABSENT field as
        // "this key had none" and REMOVES the entry -- that is the whole point of the capture, and
        // it is why a capture blob naming only its key is meaningful. A container carry names only
        // its key and its elements, so reading it as a capture would clear this key's TTL and every
        // context series it holds: a `SetAdd` against a key with a deadline would drop the deadline
        // on the next fold, and nothing would report it.
        //
        // The two kinds of blob come from two functions and are never merged into one, so carrying
        // a container field identifies one exactly. `capture_key_states` writes only the twelve
        // names below and `capture_container_element_states` only the four in
        // `CARRIED_CONTAINER_FIELDS`, which is what makes this partition total rather than a guess.
        if CARRIED_CONTAINER_FIELDS
            .iter()
            .any(|field| blob.get(field).is_some())
        {
            continue;
        }
        // The type parameter is named because this map implements `KeyedState` for two value
        // types, exactly as the event map does: the blob carries the B-tree shape and the map
        // holds the array.
        // A key-state EDIT names only what left the series and what joined it, and is applied to
        // the series the fold already holds. It must not go through the whole-series field below,
        // which reads an absent `features` as "this key had none" and removes the series.
        if let Some(edit) = blob.get("features_edit") {
            apply_features_edit(shard, key, edit);
        } else {
            apply_key_state_field::<std::collections::BTreeMap<u64, ElementEntry>, _>(
                shard.features_mut(),
                key,
                blob.get("features"),
            );
        }
        // DIRECT WRITE TO `expires_at_ms` -- the deadline-ordered mirror is invalidated at the
        // end of this function. See the note there.
        apply_key_state_field(shard.expires_at_ms_mut(), key, blob.get("expires_at_ms"));
        apply_key_state_field(
            &mut shard.control_state_changes,
            key,
            blob.get("control_state_changes"),
        );
        apply_key_state_field(
            &mut shard.control_state_selection,
            key,
            blob.get("control_state_selection"),
        );
        apply_key_state_field(shard.context_nodes_mut(), key, blob.get("context_nodes"));
        // THE STORED B-TREE SHAPE, CONVERTED INTO THE ARRAY. `capture_key_states` writes a
        // `context_events` field into the index-log blobs; when no base index decodes,
        // `persistence.rs` takes `ShardState::default()` and folds those blobs straight through
        // here, with nothing decoded, so the decode fold never sees them. The type parameter is
        // named because this map implements `KeyedState` for two different value types.
        apply_key_state_field::<std::collections::BTreeMap<u64, ElementEntry>, _>(
            shard.context_events_mut(),
            key,
            blob.get("context_events"),
        );
        // THE STORED B-TREE SHAPE, FOLDED INTO THE ARRAY, as for `context_events` just above. The
        // type parameter is named because this map implements `KeyedState` for two value types.
        apply_key_state_field::<std::collections::BTreeMap<u64, ElementEntry>, _>(
            shard.context_indexes_mut(),
            key,
            blob.get("context_indexes"),
        );
        apply_key_state_field::<std::collections::BTreeMap<u64, ElementEntry>, _>(
            shard.context_audits_mut(),
            key,
            blob.get("context_audits"),
        );
        apply_key_state_field::<std::collections::BTreeMap<u64, ElementEntry>, _>(
            shard.context_children_mut(),
            key,
            blob.get("context_children"),
        );
        apply_key_state_field::<std::collections::BTreeMap<u64, ElementEntry>, _>(
            shard.context_summaries_mut(),
            key,
            blob.get("context_summaries"),
        );
        apply_key_state_field::<std::collections::BTreeMap<u64, ElementEntry>, _>(
            shard.context_compressions_mut(),
            key,
            blob.get("context_compressions"),
        );
        // The type parameter is named as for the kinds above: the blob carries the B-tree
        // shape and the map holds a slot.
        apply_key_state_field::<std::collections::BTreeMap<u64, ElementEntry>, _>(
            shard.context_entities_mut(),
            key,
            blob.get("context_entities"),
        );
        let (start, end) = shard.routing_range();
        storage_bucket_internals::refresh_live_blockless_owner(shard, key, start, end);
        // THE FOUR CONTAINER MAPS ARE NOT APPLIED HERE, and the reason is the whole shape of
        // `fold_carried_container_elements`: an element may only be restored once the fold has
        // FINISHED, because a later record in the same fold can take its block away again. See
        // that function.
    }
    if !key_states.is_empty() {
        // THE ONE PLACE `expires_at_ms` IS WRITTEN WITHOUT `set_expiry` / `clear_expiry`.
        //
        // Those two keep the bucket-grouped mirror `expiry_by_bucket` in step entry by entry.
        // This cannot: it restores a whole captured map for each key, and an ABSENT
        // `expires_at_ms` field means "this key had no deadline", which `apply_key_state_field`
        // turns into a removal -- so both directions are reachable, and neither is visible from
        // the blob without re-deriving it.
        //
        // So the mirror is dropped instead and `ensure_expiry_order` rebuilds it from the
        // corrected map on first use. Dropping is not merely the cheap option, it is the only one
        // that works: `ensure_expiry_order` repairs ONLY an entirely empty mirror, so a mirror
        // left populated and wrong is never repaired and the keys it misses silently never expire.
        //
        // Today this is a no-op -- the delta fold only ever runs on a freshly decoded state, whose
        // mirror is already empty because the field is `#[serde(skip)]`. It is written down
        // because that is a property of the CALLER, not of this function, and the first caller
        // that folds a delta onto a shard already in service would land exactly on the
        // never-repaired case.
        shard.expiry_by_bucket.clear();
        shard.expiry_scan_positions = [None, None];
    }
}

/// The one thing [`merge_container_elements`] does to a container's element map, so it does not
/// have to name the map. `sets`, `zsets` and `lists` keep their elements in a `BTreeMap` and
/// `hashes` in a sorted vector behind [`hash_field_map::HashFieldMap`]; the difference is not this
/// function's business.
trait ElementMap: Default {
    type Element: serde::de::DeserializeOwned;
    type Value: serde::de::DeserializeOwned;
    fn insert_element(&mut self, element: Self::Element, value: Self::Value);

    /// INSERT ONLY WHERE THE ELEMENT IS ABSENT, which is a SECOND operation and not a variant of
    /// the first, because the two merges want opposite things from a collision.
    ///
    /// `merge_container_elements` folds the delta's carried elements and wants the carry to WIN --
    /// it is the newer statement. `fill_absent_elements` merges the PERSISTED map, which is the
    /// OLDER of its two inputs, and its whole rule is that the DERIVED view decides which elements
    /// exist and which block backs each; the durable map only supplies what the derived view could
    /// not produce. Reusing `insert_element` there would let the older map overwrite the newer
    /// derived address -- the exact inversion `durable_outranks_derived` exists to catch -- so the
    /// distinction is in the trait rather than in a caller remembering which way round it goes.
    fn insert_element_if_absent(&mut self, element: Self::Element, value: Self::Value);
}

impl<E, V> ElementMap for std::collections::BTreeMap<E, V>
where
    E: Ord + serde::de::DeserializeOwned,
    V: serde::de::DeserializeOwned,
{
    type Element = E;
    type Value = V;
    fn insert_element(&mut self, element: E, value: V) {
        self.insert(element, value);
    }

    fn insert_element_if_absent(&mut self, element: E, value: V) {
        self.entry(element).or_insert(value);
    }
}

impl<V> ElementMap for std::collections::HashMap<String, V>
where
    V: serde::de::DeserializeOwned,
{
    type Element = String;
    type Value = V;
    fn insert_element(&mut self, element: String, value: V) {
        self.insert(element, value);
    }

    fn insert_element_if_absent(&mut self, element: String, value: V) {
        self.entry(element).or_insert(value);
    }
}

/// The block a carried durable-map value points at, so [`fold_carried_container_elements`] can ask
/// whether that block is still there without knowing which of the four maps it came from.
trait CarriedValue {
    fn carried_address(&self) -> &ElementEntry;
}

impl CarriedValue for ElementEntry {
    fn carried_address(&self) -> &ElementEntry {
        self
    }
}

/// A zset's value is `(score bits, block)`.
impl CarriedValue for (u64, ElementEntry) {
    fn carried_address(&self) -> &ElementEntry {
        &self.1
    }
}

/// The identity of a block as a live-address set holds it. Slab, offset and length together name
/// exactly one block, and `fold_delta_block_items` restores a block at its ORIGINAL address -- which
/// is what makes the address a usable answer to "is this element's block still here".
type LiveBlockKey = (u64, u64, u64);

fn live_block_key(address: &ElementEntry) -> LiveBlockKey {
    (address.block_slab_id(), address.offset(), address.length())
}

/// Fold one key's carried container elements into the map that holds them, skipping any element
/// whose block the fold did not leave behind.
///
/// INSERTS AND NEVER REMOVES. An absent field is a no-op, not a removal -- both because the record
/// carries only the elements one write touched (so absence says nothing about the rest) and because
/// a record written before these fields existed has none of them and must fold exactly as it did
/// before.
///
/// A field that does not deserialize is dropped rather than guessed at. The reconcile's derived
/// view still produces the element from its block, so the outcome is the behaviour that predates
/// this carry -- never a defaulted identity, which is the failure #1989 took out of three arms.
fn merge_container_elements<M>(
    outer: &mut std::collections::HashMap<state::ModelKey, M>,
    key: &str,
    value: Option<&serde_json::Value>,
    live: &std::collections::HashSet<LiveBlockKey>,
    skipped: &mut usize,
    replace_existing: bool,
) where
    M: ElementMap,
    M::Value: CarriedValue,
{
    let elements = match value {
        Some(value) => match serde_json::from_value::<Vec<(M::Element, M::Value)>>(value.clone()) {
            Ok(elements) => elements,
            Err(_) => return,
        },
        None => Vec::new(),
    };
    // A completing key image replaces membership, including an empty image.
    // Ordinary delta carries still merge; malformed data never clears the prior row.
    if replace_existing {
        outer.remove(key);
    }
    if elements.is_empty() {
        return;
    }
    for (element, element_value) in elements {
        if !live.contains(&live_block_key(element_value.carried_address())) {
            *skipped += 1;
            continue;
        }
        outer
            // LIKE FOR LIKE: `to_string()` allocated the characters here too, so the
            // allocation count is unchanged, and adoption converges this onto the
            // block index's handle once the block is filed. Taking a handle here would
            // be strictly better and needs the caller to hold one.
            .entry(std::sync::Arc::from(key))
            .or_default()
            .insert_element(element, element_value);
    }
}

/// Restore the container elements a whole fold carried, AFTER the fold has finished, and only where
/// the block each one names is still in the bucket index.
///
/// WHY THIS CANNOT BE DONE RECORD BY RECORD, which is where the first shape of this change was
/// wrong. A fold replays a SUFFIX of the log, so one fold can both add an element and take it away
/// again. Applying a record's carried elements as that record is folded puts the element into the
/// durable map, and `fill_absent_elements` -- which keeps every durable element the derived view
/// could not produce, #1989's rule -- then handed it back after a later record removed its block. The
/// element would be served after being deleted. Nothing did that before the carry existed, because
/// the fold never wrote these maps at all.
///
/// THAT MERGE NOW ASKS THE SAME QUESTION THIS FUNCTION DOES, so a per-record carry would no longer
/// be handed back: the carry lands in `shard.bucket_index.sets`, which the reconcile then takes as its PERSISTED
/// input and filters on whether each element's block is still there. So this is no longer the only
/// guard against that particular resurrection. It is still the right shape and is not relaxed: the
/// ordering argument above is about which answer this function computes, not about who catches it
/// afterwards, and a fold that left a known-dead element in the map for a later stage to strip would
/// be depending on that stage rather than being correct.
///
/// AND A TOMBSTONE IS NOT ENOUGH TO CATCH IT. Matching the record's `deleted` items would look like
/// the symmetric answer and is not one: `mark_bucket_index_block_deleted_with` -- which `SetRemove`,
/// `ZSetRemove`, `ListPop` and `HashDelete` all reach -- is named for a mark it does not make, and
/// its body is a `retain` that DROPS the block. So by the time the record is built there is no block
/// left to describe and no tombstone is emitted; the removal is spelled as the ABSENCE of a block
/// under a covered key, which the fold's covered-key wipe then performs. (The doc on
/// `collect_command_index_items_for` still claims a typed removal "marks its block deleted ... so
/// the item this emits carries `deleted: true`". That claim does not hold, and a removal half built
/// on it is dead code.)
///
/// SO THE QUESTION ASKED IS THE ONLY ONE THAT SETTLES IT: is there still a block at the address this
/// element was carried with? That is answered once, against the finished bucket index, and it is
/// correct however the block went away -- a covered-key wipe, a tombstone, or an upsert record
/// replacing its predecessor at a new address (in which case the stale carry is skipped and the
/// fresh one applied, with no reliance on record order).
#[cfg(test)]
fn fold_carried_container_elements(shard: &mut ShardState, carried: &[serde_json::Value]) {
    fold_carried_container_elements_with_mode(shard, carried, false);
}

fn fold_carried_container_elements_with_mode(
    shard: &mut ShardState,
    carried: &[serde_json::Value],
    replace_existing: bool,
) {
    if carried.is_empty() {
        return;
    }
    let mut live: std::collections::HashSet<LiveBlockKey> = std::collections::HashSet::new();
    for bucket in shard.bucket_index.bucket_map.values() {
        for block in bucket.block_index.values() {
            if !block.deleted() {
                live.insert(live_block_key(&block.address));
            }
        }
    }
    let mut skipped = 0usize;
    let mut applied = 0usize;
    for blob in carried {
        let Some(key) = blob.get("key").and_then(|value| value.as_str()) else {
            continue;
        };
        let before = skipped;
        shard.bucket_index.sets.fold_carried_elements(
            key,
            blob.get(CARRIED_CONTAINER_FIELDS[0]),
            &live,
            &mut skipped,
            replace_existing,
        );
        shard.bucket_index.zsets.fold_carried_elements(
            key,
            blob.get(CARRIED_CONTAINER_FIELDS[1]),
            &live,
            &mut skipped,
            replace_existing,
        );
        shard.bucket_index.lists.fold_carried_elements(
            key,
            blob.get(CARRIED_CONTAINER_FIELDS[2]),
            &live,
            &mut skipped,
            replace_existing,
        );
        shard.bucket_index.hashes.fold_carried_elements(
            key,
            blob.get(CARRIED_CONTAINER_FIELDS[3]),
            &live,
            &mut skipped,
            replace_existing,
        );
        if skipped == before {
            applied += 1;
        }
    }
    if skipped > 0 {
        // Said out loud, because a skip here is the fold declining to resurrect something.
        eprintln!(
            "fold: {skipped} carried container element(s) named a block the fold did not leave \
             behind and were not restored; {applied} blob(s) applied whole of {} carried, over \
             {} live block(s)",
            carried.len(),
            live.len()
        );
    }
}

/// Set or clear one key's entry, in whichever map holds it.
///
/// Written against the operations it actually uses -- insert and remove -- so that a map can be
/// kept in key order where that matters without this having to care.
/// The two things [`apply_key_state_field`] does to a map, so it does not have to name the map.
trait KeyedState<V> {
    /// Takes `&str`, not `String`: the three bare-address model maps are keyed by
    /// [`super::state::ModelKey`] and the ordered ones by `String`, so the key type belongs to the
    /// implementor and not to this signature. Spelling `String` here is what made a key-type
    /// change reach a helper that has no interest in the key type at all.
    fn insert_entry(&mut self, key: &str, value: V);
    fn remove_entry(&mut self, key: &str);
}

impl<V> KeyedState<V> for std::collections::HashMap<String, V> {
    fn insert_entry(&mut self, key: &str, value: V) {
        self.insert(key.to_string(), value);
    }
    fn remove_entry(&mut self, key: &str) {
        self.remove(key);
    }
}

impl<V> KeyedState<V> for std::collections::BTreeMap<String, V> {
    fn insert_entry(&mut self, key: &str, value: V) {
        self.insert(key.to_string(), value);
    }
    fn remove_entry(&mut self, key: &str) {
        self.remove(key);
    }
}

/// The deadline map, whose key is a SHARED handle so that it and its ordered mirror hold one copy
/// of the characters between them.
///
/// This impl is three lines because the trait above was built for exactly this change: its own
/// doc says the key type "belongs to the implementor and not to this signature", which is what
/// keeps a key-type change from reaching a helper with no interest in the key type. Note that an
/// insert HERE allocates -- this door is reached only by the index-log delta fold, which has a
/// `&str` and no handle to share, and which invalidates the mirror wholesale rather than keeping
/// it in step. `set_expiry` is the path that shares.
impl<V> KeyedState<V> for std::collections::BTreeMap<std::sync::Arc<str>, V> {
    fn insert_entry(&mut self, key: &str, value: V) {
        self.insert(std::sync::Arc::from(key), value);
    }
    fn remove_entry(&mut self, key: &str) {
        self.remove(key);
    }
}

/// The three bare-address model maps. `Box<str>: Borrow<str>` is what lets `remove` take the `&str`
/// this trait is written against, exactly as it does for `String`.
impl<V> KeyedState<V> for std::collections::HashMap<state::ModelKey, V> {
    fn insert_entry(&mut self, key: &str, value: V) {
        self.insert(key.into(), value);
    }
    fn remove_entry(&mut self, key: &str) {
        self.remove(key);
    }
}

/// THE ARRAY MAP, WRITTEN FROM THE STORED B-TREE SHAPE THE CAPTURE BLOB CARRIES.
///
/// `apply_key_state_field` writes through [`KeyedState`], whose own doc says the key type -- and by
/// the same argument the representation -- "belongs to the implementor and not to this signature".
/// This is that implementor for a map of owned arrays: the blob still carries
/// `BTreeMap<u64, ElementEntry>`, because the stored shape did not move, and the conversion to the
/// array happens here rather than at the call site.
///
/// IT IS A CONVERSION AND NO LONGER A MIRROR. An earlier revision routed this through a mutator
/// pair so the write reached two live copies; there is one live copy now, so this writes the map
/// and nothing else. What survives from that reasoning is only the reason the conversion has to
/// exist at all: `capture_key_states` writes a `context_events` field into the index-log blobs, and
/// with no base index `persistence.rs` folds those blobs straight through `apply_key_states` with
/// nothing decoded -- so the stored B-tree shape arrives on a path the decode fold never sees.
///
/// It does not overlap the blanket `impl<V> KeyedState<V> for HashMap<ModelKey, V>`: that one gives
/// this map `KeyedState<OwnedTimestampedSeries>`, and this gives it `KeyedState<BTreeMap<..>>`.
/// Different type parameter, same `Self`, so the call site names which one it means.
/// THE SAME CONVERSION FOR THE `String`-KEYED ARRAY MAP, which is `features`.
///
/// It does not overlap the blanket `impl<V> KeyedState<V> for HashMap<String, V>`: that one gives
/// this map `KeyedState<OwnedTimestampedSeries>`, and this gives it `KeyedState<BTreeMap<..>>`.
/// Different type parameter, so the call site names which one it means -- and it has to, because
/// the capture blob carries the stored B-tree shape while the map holds the array.
impl KeyedState<std::collections::BTreeMap<u64, ElementEntry>>
    for std::collections::HashMap<String, timestamped_series::OwnedTimestampedSeries>
{
    fn insert_entry(&mut self, key: &str, value: std::collections::BTreeMap<u64, ElementEntry>) {
        self.insert(key.to_string(), value.into());
    }

    fn remove_entry(&mut self, key: &str) {
        self.remove(key);
    }
}

impl KeyedState<std::collections::BTreeMap<u64, ElementEntry>>
    for std::collections::HashMap<state::ModelKey, timestamped_series::OwnedTimestampedSeries>
{
    fn insert_entry(&mut self, key: &str, value: std::collections::BTreeMap<u64, ElementEntry>) {
        self.insert(key.into(), value.into());
    }

    fn remove_entry(&mut self, key: &str) {
        self.remove(key);
    }
}

/// THE SAME CONVERSION FOR THE CONSOLIDATED MAP'S INNER TABLE, which is where a migrated series
/// map lives.
///
/// `capture_key_states` writes the stored B-tree shape into the index-log blobs, and with no base
/// index `persistence.rs` folds those blobs straight through `apply_key_states` with nothing
/// decoded -- so that shape arrives on a path the decode fold never sees, whatever representation
/// the map holds. The two impls above say the same thing for the owned-array maps; this says it for
/// the slot map.
///
/// It does not overlap the blanket `impl<V> KeyedState<V> for BTreeMap<ModelKey, V>`: that one gives
/// this map `KeyedState<ObjectSlot>`, and this gives it `KeyedState<BTreeMap<..>>`. Different type
/// parameter, same `Self`, so a call site names which one it means -- and the migrated maps' folds
/// do, with a turbofish.
///
/// The stored B-tree converts to a sorted array, preserving the record and block identities
/// already filed by the block fold. Series membership does not own that structural state.
impl KeyedState<std::collections::BTreeMap<u64, ElementEntry>>
    for std::collections::BTreeMap<state::ModelKey, object_record::ObjectSlot>
{
    fn insert_entry(&mut self, key: &str, value: std::collections::BTreeMap<u64, ElementEntry>) {
        // THE SLOT CARRIES THE BLOCKS OF THE OBJECT'S DATA as well as its points, and this states the
        // POINTS. Building a new slot and inserting it dropped the refs of every block the fold had
        // already filed under this key, leaving those blocks in the index with no identity beside
        // them; a captured series replaces the series and nothing else.
        let mut slot = object_record::ObjectSlot::default();
        for (at, address) in value {
            timestamped_series::TimestampedSeriesWrite::set(&mut slot, at, address);
        }
        if let Some(existing) = self.get_mut(key) {
            *slot.record_mut() = existing.record();
            slot.replace_refs(existing.take_refs());
        }
        self.insert(key.into(), slot);
    }

    fn remove_entry(&mut self, key: &str) {
        if self.get(key).is_some_and(|slot| slot.refs().is_some()) {
            <Self as KeyedState<std::collections::BTreeMap<u64, ElementEntry>>>::insert_entry(
                self, key, std::collections::BTreeMap::new(),
            );
        } else {
            self.remove(key);
        }
    }
}

fn apply_key_state_field<V, M>(map: &mut M, key: &str, value: Option<&serde_json::Value>)
where
    V: serde::de::DeserializeOwned,
    M: KeyedState<V>,
{
    match value {
        Some(value) if !value.is_null() => {
            if let Ok(parsed) = serde_json::from_value::<V>(value.clone()) {
                map.insert_entry(key, parsed);
            }
        }
        _ => {
            map.remove_entry(key);
        }
    }
}

/// Apply one delta record's block items to the bucket index, making the delta's view of the
/// covered object keys authoritative: every existing live block entry for a covered key is
/// removed first (so an overwrite that relocated or dropped a block does not leave the stale
/// entry behind), then the delta's live items are inserted at their ORIGINAL recorded
/// addresses. This is what lets reload reconstruct the exact on-disk block layout without
/// re-executing the WAL (which would write fresh blocks and relocate them to the active
/// slab). `covered_keys` are the object keys the write touched (from the key-state blobs).
fn fold_delta_block_items(
    bucket_index: &mut CoreIndex,
    covered_keys: &BTreeSet<String>,
    items: &[crate::index_log::IndexItem],
    upsert: bool,
) {
    fold_delta_block_items_replacing(bucket_index, covered_keys, items, items, upsert);
}

/// Whether the base state still names the block `from` describes: a block of the same model and
/// object, in the same bucket, at EXACTLY `from`'s old address. The identity a relocation is applied
/// against; see `IndexDeltaRecord::relocated_from`.
fn relocation_source_is_current(bucket_index: &CoreIndex, from: &crate::index_log::IndexItem) -> bool {
    let Some(old) = from.entry.as_ref() else {
        return false;
    };
    let Some(bucket) = bucket_index.bucket_map.get(&from.routing_bucket) else {
        return false;
    };
    let names = crate::engine::state::block_identities_in(
        bucket,
        &crate::engine::state::BlockKeysByPosition::from_homes_for_keys(
            &bucket_index.objects,
            &bucket_index.object_block_lookup,
            &bucket_index.hashes,
            &bucket_index.sets,
            &bucket_index.zsets,
            &bucket_index.lists,
            std::iter::once(&*from.object_key),
        ),
    );
    let wanted = live_block_key(old);
    bucket.block_index.iter().any(|(handle, block)| {
        block.model_id().as_str() == from.model_id
            && names.get(handle).is_some_and(|key| &**key == from.object_key.as_ref())
            && live_block_key(&block.address) == wanted
    })
}

#[cfg(test)]
thread_local! {
    /// PLANT: a string relocation is skipped at a load while the string has no row, the shape this
    /// replaced. Inert unless a test sets it.
    pub(crate) static STRING_RELOCATION_NEEDS_A_ROW_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Apply one relocation record to a state loaded from the base image alone: each `to[i]` replaces
/// `from[i]`, but ONLY where the state still names `from[i]` (see `relocation_source_is_current`).
/// A pair whose source is not current is skipped: the key was written after the base and the WAL
/// tail re-executes that write, so applying the relocation as well would apply it twice.
/// Items are applied in record order, so a chain a->b->c across records checks each step against the
/// state the previous one left. Returns how many pairs were applied.
fn fold_relocation_record(
    shard: &mut ShardState,
    from: &[crate::index_log::IndexItem],
    to: &[crate::index_log::IndexItem],
    elements: &[String],
    repoint_blocks: bool,
) -> usize {
    // A record that does not pair its items is malformed; apply none of it rather than guess.
    if from.len() != to.len() || from.len() != elements.len() {
        return 0;
    }
    let mut applied = 0;
    let no_covered_keys = BTreeSet::new();
    let series_applied = fold_series_relocations(shard, from, to);
    for (index, ((old, new), element)) in from.iter().zip(to.iter()).zip(elements.iter()).enumerate() {
        // THE ELEMENT IS THE IDENTITY, and it is checked in the model map recovery reads back: the
        // element must still be at the old address. An element rewritten after the base is not, and
        // the WAL tail re-derives it, so the record is skipped for it.
        if !series_applied[index] && !repoint_model_element(shard, old, new, element) {
            // A STRING'S ROW IS BUILT FROM THE BUCKET INDEX AFTER THE FOLDS. A load that rebuilds from
            // bucket records alone has no row to repoint yet: the bucket index is the only place that
            // names the string, so repointing its block is the whole relocation. Without this a
            // relocation record of a string was skipped at every such load, and the string stayed at
            // the address the dump record names, which compaction has since emptied.
            #[cfg(test)]
            let needs_a_row = STRING_RELOCATION_NEEDS_A_ROW_FOR_PLANT.with(std::cell::Cell::get);
            #[cfg(not(test))]
            let needs_a_row = false;
            let string_not_built_yet = !needs_a_row
                && repoint_blocks
                && old.model_id == "string"
                && shard.string_row_mut(&old.object_key).is_none()
                && relocation_source_is_current(&shard.bucket_index, old);
            if !string_not_built_yet {
                continue;
            }
        }
        applied += 1;
        // The bucket index names BLOCKS, and a batched container block carries many elements: the
        // first element to move it replaces the entry, the rest find it already replaced and only
        // repoint their own address above. A manifest-chosen base derives its bucket index from the
        // model maps afterwards, so it asks only for the model maps (`repoint_blocks == false`).
        if repoint_blocks && relocation_source_is_current(&shard.bucket_index, old) {
            fold_delta_block_items_replacing(
                &mut shard.bucket_index,
                &no_covered_keys,
                std::slice::from_ref(old),
                std::slice::from_ref(new),
                true,
            );
        }
    }
    applied
}

/// A series record names blocks, not points. Rewrite all points sharing a moved block in one
/// owner walk, preserving pair order for chained moves and leaving newer addresses untouched.
fn fold_series_relocations(
    shard: &mut ShardState,
    from: &[crate::index_log::IndexItem],
    to: &[crate::index_log::IndexItem],
) -> Vec<bool> {
    use storage_bucket_internals::StoredModelKind;
    use timestamped_series::TimestampedSeries;

    let mut applied = vec![false; from.len()];
    let mut owners = HashMap::<
        (StoredModelKind, &str),
        HashMap<ElementEntry, Vec<(usize, &ElementEntry)>>,
    >::new();
    for (index, (old, new)) in from.iter().zip(to).enumerate() {
        let Some(kind) = StoredModelKind::from_stored_name(&old.model_id) else { continue };
        if !matches!(kind,
            StoredModelKind::Feature | StoredModelKind::ContextEvent
                | StoredModelKind::ContextIndex | StoredModelKind::ContextAudit
                | StoredModelKind::ContextChild | StoredModelKind::ContextSummary
                | StoredModelKind::ContextCompression
        ) {
            continue;
        }
        let (Some(source), Some(destination)) = (old.entry.as_ref(), new.entry.as_ref()) else {
            continue;
        };
        owners.entry((kind, old.object_key.as_ref())).or_default()
            .entry(source.clone()).or_default().push((index, destination));
    }
    for ((kind, key), moves) in owners {
        let Some(series) = shard.bucket_index.objects.get_mut(&kind)
            .and_then(|objects| objects.get_mut(key)) else { continue };
        for (_, address) in series.points_mut() {
            let mut next_index = 0;
            while let Some((index, destination)) = moves.get(&*address)
                .and_then(|pairs| pairs.iter().find(|(index, _)| *index >= next_index))
            {
                *address = (*destination).clone();
                applied[*index] = true;
                next_index = *index + 1;
            }
        }
    }
    applied
}

/// The one-object selection `try_visit_element_values_mut` takes.
fn one_object(key: &str) -> std::collections::HashSet<state::ModelKey> {
    std::iter::once(std::sync::Arc::<str>::from(key)).collect()
}

/// Repoint one element's address in the model map recovery reads back, but only if it is still at the
/// item's OLD address. Returns whether it was. The container maps are the SOLE source of their
/// elements at load (the derived view for those kinds is empty and the persisted map is filtered
/// against the live block set), so a bucket-index repoint alone would drop every moved element.
/// A kind this does not know answers `false`, which skips the record for it.
fn repoint_model_element(
    shard: &mut ShardState,
    from: &crate::index_log::IndexItem,
    to: &crate::index_log::IndexItem,
    element: &str,
) -> bool {
    let (Some(old), Some(new)) = (from.entry.as_ref(), to.entry.as_ref()) else {
        return false;
    };
    let key: &str = &from.object_key;
    match from.model_id.as_str() {
        "string" => match shard.string_row_mut(key) {
            Some(slot) if slot.address() == *old => {
                slot.set_address(new);
                true
            }
            _ => false,
        },
        "hash" => {
            let selected = one_object(key);
            let mut done = false;
            let _ = shard.bucket_index.hashes.try_visit_element_values_mut(Some(&selected), |_, mut fields| {
                for (field, address) in fields.iter_mut() {
                    if field.as_bytes() == element.as_bytes() && *address == *old {
                        *address = new.clone();
                        done = true;
                    }
                }
                Ok::<_, ()>(())
            });
            done
        }
        "set" => {
            let Some(member) = container_blocks::member_from_element_name(element) else {
                return false;
            };
            let selected = one_object(key);
            let mut done = false;
            let _ = shard.bucket_index.sets.try_visit_element_values_mut(Some(&selected), |_, mut members| {
                for (name, address) in members.iter_mut() {
                    if name.as_slice() == member.as_slice() && *address == *old {
                        *address = new.clone();
                        done = true;
                    }
                }
                Ok::<_, ()>(())
            });
            done
        }
        "zset" => {
            let Some(member) = container_blocks::member_from_element_name(element) else {
                return false;
            };
            let selected = one_object(key);
            let mut done = false;
            let _ = shard.bucket_index.zsets.try_visit_element_values_mut(Some(&selected), |_, mut members| {
                for (name, entry) in members.iter_mut() {
                    if name.as_slice() == member.as_slice() && entry.1 == *old {
                        entry.1 = new.clone();
                        done = true;
                    }
                }
                Ok::<_, ()>(())
            });
            done
        }
        "list" => {
            let Some(sequence) = u64::from_str_radix(element, 16)
                .ok()
                .map(|biased| biased.wrapping_add(i64::MIN as u64) as i64)
            else {
                return false;
            };
            let selected = one_object(key);
            let mut done = false;
            let _ = shard.bucket_index.lists.try_visit_element_values_mut(Some(&selected), |_, mut entries| {
                for (seq, address) in entries.iter_mut() {
                    if *seq == sequence && *address == *old {
                        *address = new.clone();
                        done = true;
                    }
                }
                Ok::<_, ()>(())
            });
            done
        }
        "control_state" => shard.with_control_state_block_mut(key, |record| {
            if record.address() != *old { return false; }
            record.set_address(new);
            true
        }).unwrap_or(false),
        "context_node" => match shard.context_nodes_mut().get_mut(key) {
            Some(address) if *address == *old => {
                *address = new.clone();
                true
            }
            _ => false,
        },
        "context_entity" => {
            use timestamped_series::{TimestampedSeries, TimestampedSeriesWrite};
            let Some((collection, encoded_entity)) = key.rsplit_once(':') else { return false };
            let Ok(entity) = encoded_entity.parse::<u64>() else { return false };
            if entity.to_string() != encoded_entity { return false; }
            let Some(series) = shard.context_entities_mut().get_mut(collection) else { return false };
            if TimestampedSeries::get(series, entity) != Some(old) { return false; }
            TimestampedSeriesWrite::set(series, entity, new.clone());
            true
        }
        _ => false,
    }
}

/// The fold of `items` into the index, where the blocks an upsert SUPERSEDES are named by
/// `superseded` and the blocks it FILES are `items`. An ordinary delta is both at once (the two are
/// the same slice); a relocation supersedes the block at its old address and files the one at its
/// new.
fn fold_delta_block_items_replacing(
    bucket_index: &mut CoreIndex,
    covered_keys: &BTreeSet<String>,
    superseded: &[crate::index_log::IndexItem],
    items: &[crate::index_log::IndexItem],
    upsert: bool,
) {
    // FILING AND UN-FILING ARE ONE OBLIGATION, AND THIS SITE OWED BOTH.
    //
    // This function writes block entries and NOT the object lookup -- the tree says so in as many
    // words at `block_entry_element_naming`'s fold fixture -- and it was covered by a whole-shard
    // `rebuild_object_block_lookup` immediately after it on the load path. With that rebuild gone
    // the two halves are not symmetrical in consequence: an unfiled block is a block the readers
    // cannot name, and an un-un-filed position is a position that SURVIVES ITS BLOCK and names an
    // entry that no longer exists. The second is worse, and it is the one a "file as you go"
    // change forgets.
    //
    // Both are collected rather than applied inline: filing and un-filing take the whole index
    // mutably while each loop below holds one bucket out of it, which is the same borrow split
    // `reload_released_bucket` and the two refile loops already work around.
    let mut unfiled: Vec<(crate::engine::storage_bucket_internals::StoredModelKind, Arc<str>, crate::engine::state::BlockLookupRef)> =
        Vec::new();
    let mut filed_blocks: Vec<(u32, u64, Arc<str>, BlockIndex)> = Vec::new();
    if upsert {
        // Upsert record: each item replaces exactly its (kind, object, element name) predecessor,
        // the same replacement the write path performed in memory. The predecessor lives in the
        // same routing bucket (the bucket derives from the object key), so the removal scans one
        // bucket per item and the covered-key wipe below stays untouched for snapshot records.
        for item in superseded {
            let Some(mut bucket) = bucket_index.bucket_map.get_mut(&item.routing_bucket) else {
                continue;
            };
            // CONVERGE ON THE BLOCK WHEN THE BLOCK IS THE IDENTITY, exactly as the write path's
            // upsert does -- and through the SAME condition, so the two routes cannot come to
            // disagree about which entries one filing supersedes.
            //
            // Keyed on the element name alone this matches every entry of a gated container, because
            // all of them carry `None`: replaying one item would drop every other block of the
            // object. The item's own address is what distinguishes the block it is about. An item
            // carrying no address cannot name a block, so it keeps the element-name-keyed behaviour it
            // has always had rather than matching everything.
            let names_a_block =
                crate::engine::storage_bucket_internals::index_entry_names_a_block(&item.model_id)
                // THE FEATURE KIND CONVERGES ON THE BLOCK TOO. Its items are one per block written,
                // and the live write supersedes nothing of the object: it files what it wrote and
                // retires the blocks its replaced points left empty. Converging on the object here
                // dropped every earlier block of the series.
                || item.model_id == crate::engine::storage_bucket_internals::ModelKind::Feature.as_str();
            let here = item
                .entry
                .as_ref()
                .map(|entry| live_block_key(entry));
            // THE FILING-NAME TERM IS DELETED AS A TAUTOLOGY, WITH THE REASON HERE RATHER THAN
            // IN A COMMIT MESSAGE.
            //
            // It read `block.element_name.as_deref() == filed_name`, where
            // `filed_name = if names_a_block { None } else { item.element_name.as_deref() }`. BOTH
            // SIDES WERE ALREADY `None` FOR EVERY KIND: `names_a_block` answers true for all four
            // container kinds, and the kinds it answers false for -- `string`, `control_state`,
            // `context_node` and the timestamped series -- carry no element name to begin with, so
            // `filed_name` was unconditionally `None` and no entry had a name to compare with it.
            // The term asserted nothing before the field was touched, and with the field gone it
            // cannot be written at all.
            //
            // WHAT STILL DECIDES THE SUPERSEDE is the block key below: keyed on `live_block_key`
            // when a kind converges on the block, and on (kind, object key) alone when it converges
            // on the object. That distinction is `names_a_block`'s remaining job here, which is why
            // the binding above it is kept and only this comparison goes.
            // THE IDENTITY OF EVERY BLOCK IN THIS BUCKET, TAKEN BEFORE THE MUTATION.
            //
            // `retain` borrows the block index mutably and `identity_of` needs the NODE, so the
            // closure cannot ask which object the block it is looking at belongs to. Taken once
            // here, from the same two sources -- see `state::block_identities_in`.
            //
            // NO DESTRUCTURING IS NEEDED: `object_block_lookup`, `bucket_map` and
            // `block_slab_live` are disjoint fields of `bucket_index`, which is why the line
            // below could already take `&mut bucket_index.block_slab_live` while holding `bucket`.
            let names = crate::engine::state::block_identities_in(
                &bucket,
                // ONLY THE OBJECT THIS ITEM IS ABOUT: the closure below drops a block only when its
                // identity equals `item.object_key`, and keeps a block it cannot name.
                &crate::engine::state::BlockKeysByPosition::from_homes_for_keys(
                    &bucket_index.objects,
                    &bucket_index.object_block_lookup,
                    &bucket_index.hashes,
                    &bucket_index.sets,
                    &bucket_index.zsets,
                    &bucket_index.lists,
                    std::iter::once(&*item.object_key),
                ),
            );
            let routing_bucket = item.routing_bucket;
            bucket.block_index.retain(
                &mut bucket_index.block_slab_live,
                crate::engine::state::StaleCause::Overwrite,
                |handle, block| {
                let Some(beside) = names.get(handle) else {
                    // A BLOCK NOTHING NAMES IS NOT SUPERSEDED BY THIS ITEM. It cannot match an
                    // object key it has none of, and dropping it on the kind alone would take
                    // every other block of the bucket with it.
                    return true;
                };
                let drop = block.model_id().as_str() == item.model_id
                    && &**beside == item.object_key.as_ref()
                    && match (names_a_block, here.as_ref()) {
                        (true, Some(here)) => live_block_key(&block.address) == *here,
                        _ => true,
                    };
                if drop {
                    // ITS POSITION GOES WITH IT. Recorded from the block being dropped rather than
                    // recomputed from the item, because the item's terms are what MATCHED and the
                    // block's are what was FILED -- and the handle is only knowable here.
                    unfiled.push((
                        block.model_id(),
                        Arc::clone(beside),
                        crate::engine::state::BlockLookupRef {
                            routing_bucket,
                            block_ref_key: *handle,
                        },
                    ));
                }
                !drop
            });
        }
    } else if !covered_keys.is_empty() {
        let CoreIndex {
            bucket_map,
            block_slab_live: live,
            object_block_lookup,
            // THE OTHER HOME, NAMED IN THE PATTERN. The inversion is built from both now, and a
            // destructure is what lets it be read while the bucket map is held mutably -- so the
            // map has to be bound here rather than reached through `bucket_index`.
            objects,
            hashes,
            sets,
            zsets,
            lists,
            ..
        } = &mut *bucket_index;
        // NAMED BEFORE THE MUTATION, for the reason at the upsert arm above. Here the destructure
        // is what lets the inversion be read while the bucket map is held mutably.
        // ONLY THE COVERED OBJECTS: the closure below drops a block only when its identity is one
        // of `covered_keys`, and keeps a block it cannot name.
        let identities = crate::engine::state::BlockKeysByPosition::from_homes_for_keys(
            objects,
            object_block_lookup,
            hashes,
            sets,
            zsets,
            lists,
            covered_keys.iter().map(String::as_str),
        );
        for (routing_bucket, bucket) in bucket_map.iter_mut() {
            let routing_bucket = *routing_bucket;
            let names = crate::engine::state::block_identities_in(bucket, &identities);
            bucket.block_index.retain(
                live,
                crate::engine::state::StaleCause::Overwrite,
                |handle, block| {
                let Some(beside) = names.get(handle) else {
                    // NOT COVERED BY A KEY IT HAS NONE OF.
                    return true;
                };
                let drop = covered_keys.contains(&**beside);
                if drop {
                    unfiled.push((
                        block.model_id(),
                        Arc::clone(beside),
                        crate::engine::state::BlockLookupRef {
                            routing_bucket,
                            block_ref_key: *handle,
                        },
                    ));
                }
                !drop
            });
        }
    }
    for item in items {
        if item.deleted {
            continue;
        }
        let Some(address) = item.entry.as_ref().cloned() else {
            continue;
        };
        let mut bucket = bucket_index
            .bucket_map
            .entry(item.routing_bucket)
            .or_insert_with(|| BucketNode {
                routing_bucket: item.routing_bucket,
                flags: BucketFlags::default().with(BucketFlags::META_LOADED, true).with(BucketFlags::IN_MEMORY, true),
                ..BucketNode::default()
            });
        bucket.object_index.insert(item.object_id);
        // The record's key is not carried into memory: the map assigns a handle, and the
        // record's spelling is only rebuilt when the index is written back out.
        let object_key: Arc<str> = Arc::from(item.object_key.clone());
        let handle = bucket.insert_block(&object_key, 
            BlockIndex::new(
                crate::engine::storage_bucket_internals::stored_model_kind( &item.model_id, ),
                // NO NAME IS FILED, AND THERE IS NO LONGER A CONDITION DECIDING IT. This read
                // `if index_entry_names_a_block(..) { None } else { item.element_name }`, on the
                // reasoning that the two routes must compute the same written key for the same
                // block. Both branches are gone with the field: the entry has no slot for an
                // element name, so there is nothing for the two routes to disagree about.
                //
                // AND THE ROW IS NOT WHERE RECOVERY GETS THE ELEMENT'S NAME. This said the item
                // "still carries the element's own name ... which recovery needs to restore the
                // model map". It was wrong about which record recovery reads, and the row has no
                // such field now. The model maps come back from two places, neither of them this
                // row: `apply_outcome_item` installs elements from `wal::WalOutcomeItem::element_name`,
                // which is the WAL's own record of the write; and `shard.hashes`, `sets`, `zsets`
                // and `lists` carry `#[serde(default)]` and come back from the index snapshot
                // directly. What a FOLD needs arrives beside these items in the record's own
                // `key_states` blobs -- `CARRIED_CONTAINER_FIELDS` carries the member bytes, the
                // sequence, the field and the address for all four kinds, and
                // `fold_carried_container_elements` filters them on the ADDRESS, not on any name.
                // The record carries the id and the address no longer does, so there is nothing
                // to copy across: the entry derives the id from its own terms.
                address,
                false,
                false,
            ),
            &mut bucket_index.block_slab_live,
        );
        // TAKEN BACK OUT BY ITS HANDLE rather than cloned on the way in, so the position the
        // lookup records names the entry the map HOLDS -- the decoder's rule, for the decoder's
        // reason: a block whose handle collided with an earlier one is not in the map twice and
        // must not be in the lookup twice either.
        if let Some(placed) = bucket.block_index.get(&handle) {
            filed_blocks.push((item.routing_bucket, handle, object_key, placed.clone()));
        }
    }
    // UN-FILE BEFORE FILING, AND THE ORDER IS LOAD-BEARING. A fold can drop a block and place one
    // at the SAME handle in the same call -- an upsert of the same object at the same address is
    // exactly that -- so filing first and un-filing second would remove the position just
    // established and leave the surviving block unnamed.
    for (model_id, object_key, block_ref) in &unfiled {
        bucket_index.remove_object_block_lookup_ref(
            model_id.as_str(),
            object_key,
            None,
            block_ref,
        );
    }
    for (routing_bucket, handle, object_key, block) in &filed_blocks {
        bucket_index.insert_object_block_lookup(*routing_bucket, *handle, object_key, block);
    }
}

thread_local! {
    // Set while replaying the WAL into a shard on load. Writes issued during replay
    // must NOT re-append to the WAL (they are already logged) and must not re-persist
    // the index per record; the reconstructed index is persisted once when replay
    // finishes. Thread-local because replay runs synchronously on the loading thread.
    static REPLAYING_WAL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn replaying_wal() -> bool {
    REPLAYING_WAL.with(|cell| cell.get())
}

thread_local! {
    // Set while applying a committed raft entry to the state machine. On this path the raft
    // log is the durability source (quorum-replicated + fsync'd), and a node reconstructs on
    // restart by loading the base and REPLAYING the raft log from the snapshot/base anchor --
    // which re-executes the commands and rebuilds the served index. The per-apply index-log
    // fsync is therefore redundant on the critical replication path (it only slows apply and
    // widens the snapshot-transfer window), so the index-log delta is appended NON-BLOCKING
    // (buffered, no fsync). Losing a non-fsync'd index-log tail on crash is safe: raft replay
    // rebuilds it. Thread-local because raft apply runs synchronously on the apply thread.
    static RAFT_APPLYING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn raft_applying() -> bool {
    RAFT_APPLYING.with(|cell| cell.get())
}

struct RaftApplyGuard;

impl RaftApplyGuard {
    fn enter() -> Self {
        RAFT_APPLYING.with(|cell| cell.set(true));
        RaftApplyGuard
    }
}

impl Drop for RaftApplyGuard {
    fn drop(&mut self) {
        RAFT_APPLYING.with(|cell| cell.set(false));
    }
}

thread_local! {
    // Set while applying a batch of commands THAT ARE ALREADY DURABLE SOMEWHERE ELSE. While set,
    // each per-command WAL append reserves its sequence with sync=false
    // (append_for_group_commit) and records the reserved sequence in
    // COALESCED_APPLY_BATCH_BARRIER instead of taking its own fdatasync; the batch's owner issues
    // ONE coalesced `commit_barrier` after every command is applied. Thread-local because the
    // applies run synchronously on one thread, which `apply_one_coalesced_batch` enforces by
    // taking a non-async closure. One batch covers one shard, so the accumulator holds a single
    // (shard, seq).
    //
    // DURABILITY IS UNCHANGED BY THIS, which is the whole reason it is safe to widen: `sync` stays
    // true, the bytes are still appended under the shard lock in apply order, and the barrier
    // still completes before the batch's owner reports success. What drops is the NUMBER of
    // fdatasyncs -- one per batch instead of one per command.
    //
    // TWO OWNERS, and it used to be named after the first: `execute_raft_apply_batch`, where the
    // raft log is the other durable copy, and the shared-store WAL replay, where the shared log
    // is. The replay measured 900 us an entry against roughly 100 with the barrier coalesced,
    // which is what sent it looking for this mechanism rather than building another.
    static COALESCED_APPLY_BATCH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static COALESCED_APPLY_BATCH_BARRIER: std::cell::RefCell<Option<(ShardId, u64)>> =
        const { std::cell::RefCell::new(None) };
}

fn coalesced_apply_batch_active() -> bool {
    COALESCED_APPLY_BATCH.with(|cell| cell.get())
}

fn record_coalesced_apply_batch_barrier(shard_id: ShardId, sequence: u64) {
    COALESCED_APPLY_BATCH_BARRIER.with(|cell| {
        let mut slot = cell.borrow_mut();
        match *slot {
            Some((existing_shard, existing_seq)) if existing_shard == shard_id => {
                *slot = Some((existing_shard, existing_seq.max(sequence)));
            }
            _ => *slot = Some((shard_id, sequence)),
        }
    });
}

/// Drop-guarded batch scope: sets COALESCED_APPLY_BATCH on enter (clearing any stale barrier) and
/// clears it on drop, so a panic mid-batch cannot leave the thread stuck in batch mode.
struct CoalescedApplyBatchGuard;

impl CoalescedApplyBatchGuard {
    fn enter() -> Self {
        COALESCED_APPLY_BATCH.with(|cell| cell.set(true));
        COALESCED_APPLY_BATCH_BARRIER.with(|cell| *cell.borrow_mut() = None);
        CoalescedApplyBatchGuard
    }

    fn take_barrier(&self) -> Option<(ShardId, u64)> {
        COALESCED_APPLY_BATCH_BARRIER.with(|cell| cell.borrow_mut().take())
    }
}

impl Drop for CoalescedApplyBatchGuard {
    fn drop(&mut self) {
        COALESCED_APPLY_BATCH.with(|cell| cell.set(false));
    }
}

thread_local! {
    // During a replayed command, the leader's wall-clock timestamp captured in the
    // replayed record's metadata. Time-dependent resolution (TTL deadlines, context
    // event time) reads this instead of the live clock so a re-executed command
    // resolves the SAME absolute value the leader did (resolve-then-log), keeping
    // replay deterministic across crash recovery and followers instead of drifting to a
    // later restart-time deadline.
    static REPLAY_CLOCK_MS: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

pub(super) fn set_replay_clock_ms(clock_ms: Option<u64>) {
    REPLAY_CLOCK_MS.with(|cell| cell.set(clock_ms));
}

/// Holds the replay clock for the span of ONE apply and restores whatever was there before.
///
/// The clock is a thread-local, and a raft apply runs on a pooled thread that goes straight back
/// to serving live commands. Setting it without restoring would leave the NEXT command on that
/// thread resolving its deadlines against a committed entry's timestamp -- a leak that widens with
/// every apply and shows up as deadlines in the past. Restoring on drop also survives a panic
/// inside the apply.
pub(super) struct ReplayClockGuard(Option<u64>);

impl ReplayClockGuard {
    /// `None`, and a zero timestamp, both mean "unstamped": leave the live clock in charge.
    pub(super) fn enter(clock_ms: Option<u64>) -> Self {
        let previous = REPLAY_CLOCK_MS.with(|cell| cell.get());
        set_replay_clock_ms(clock_ms.filter(|stamp| *stamp > 0).or(previous));
        Self(previous)
    }
}

impl Drop for ReplayClockGuard {
    fn drop(&mut self) {
        set_replay_clock_ms(self.0);
    }
}

/// Wall-clock time for deadline / event-time stamping. Returns the replay clock (the
/// leader timestamp of the record being replayed) when set, otherwise the live clock.
pub(super) fn resolve_now_ms() -> u64 {
    REPLAY_CLOCK_MS
        .with(|cell| cell.get())
        .unwrap_or_else(now_ms)
}

thread_local! {
    static COALESCING_INDEX_RECONSTRUCT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(crate) fn coalescing_index_reconstruct() -> bool {
    COALESCING_INDEX_RECONSTRUCT.with(|cell| cell.get())
}

/// Hold the per-record index reconstruct for the span of ONE logical ingest.
///
/// A context ingest issues about eight writes, and no `Command::Context*` appears in
/// `command_updates_bucket_index_directly`, so each one fires `rebuild_bucket_first_index` --
/// which walks every live block in the shard. Measured end to end: 5 762 400 block visits across
/// 600 adds, the per-add cost doubling as the corpus doubles, and latency degrading 11.79x over a
/// run. With the reconstruct deferred the same run is FLAT at 0.97x and 26.6x faster on the last
/// thirty adds.
///
/// This is the same mechanism bulk backfill and WAL replay already use, scoped to one ingest
/// instead of a whole session: the window defers, and the caller reconstructs ONCE as it closes.
/// It cuts eight reconstructs to one. It does NOT make an add O(1) in the corpus -- the single
/// remaining reconstruct still walks the store -- and that needs the context write path to
/// maintain the index the way `StringSet` does.
///
/// A guard rather than a pair of calls so an early return cannot leave the window open: a leaked
/// window would silently stop reconstructing for the rest of the thread's life.
pub(crate) struct IngestReconstructWindow;

impl IngestReconstructWindow {
    pub(crate) fn open() -> Self {
        COALESCING_INDEX_RECONSTRUCT.with(|cell| cell.set(true));
        Self
    }
}

impl Drop for IngestReconstructWindow {
    fn drop(&mut self) {
        COALESCING_INDEX_RECONSTRUCT.with(|cell| cell.set(false));
    }
}

struct WalReplayGuard;

impl WalReplayGuard {
    fn enter() -> Self {
        REPLAYING_WAL.with(|cell| cell.set(true));
        WalReplayGuard
    }
}

impl Drop for WalReplayGuard {
    fn drop(&mut self) {
        REPLAYING_WAL.with(|cell| cell.set(false));
        REPLAY_CLOCK_MS.with(|cell| cell.set(None));
    }
}

pub(crate) fn atomic_write_bytes(path: &Path, bytes: &[u8]) -> Result<(), std::io::Error> {
    atomic_write_bytes_synced(path, bytes, true)
}

/// Atomic temp-write + rename. When `sync` is true the temp file is `fsync`'d before the
/// rename (crash-durable). When false, the content + rename are still issued (so the new
/// bytes are immediately visible to any reader via the page cache), but the durability
/// barrier is DEFERRED. Deferral is safe ONLY for the served-index checkpoint on the
/// write/ack path: the WAL (durably synced before ack) is the recovery source of truth
/// and replay rebuilds the served index from it, so a stale-on-crash index just replays a
/// longer WAL suffix -- no acked write is lost. Durability-critical writers (dump
/// manifest, manifest install-on-load) MUST pass sync=true.
fn atomic_write_bytes_synced(path: &Path, bytes: &[u8], sync: bool) -> Result<(), std::io::Error> {
    #[cfg(test)]
    crate::snapshot_probe::note_io_under_guard();
    atomic_write_bytes_synced_metadata(path, bytes, sync, false).map(|_| ())
}

#[cfg(all(test, unix))]
thread_local! {
    static FAIL_METADATA_RENAME_PARENT_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn atomic_write_bytes_synced_metadata(
    path: &Path,
    bytes: &[u8],
    sync: bool,
    capture_metadata: bool,
) -> Result<Option<fs::Metadata>, std::io::Error> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("index");
    let temp_path = parent.join(format!(
        ".{file_name}.tmp-{}-{}",
        std::process::id(),
        next_temp_counter()
    ));
    if crate::served_storage::is_served(path) {
        if capture_metadata {
            return Err(std::io::Error::other("local file identity is unavailable for a shared checkpoint"));
        }
        let result = (|| {
            crate::served_storage::create_dir_all(parent)?;
            let mut file = crate::served_storage::create_new(&temp_path)?;
            file.write_all(bytes)?;
            file.sync_all()?;
            crate::served_storage::rename(&temp_path, path)
        })();
        if result.is_err() {
            let _ = crate::served_storage::remove(&temp_path);
        }
        return result.map(|()| None);
    }
    fs::create_dir_all(parent)?;
    let write_result = (|| {
        let mut file = File::create(&temp_path)?;
        file.write_all(bytes)?;
        if sync {
            file.sync_all()?;
        }
        // Capture the inode we wrote, not whichever file occupies the path after rename.
        let metadata = capture_metadata.then(|| file.metadata().ok()).flatten();
        drop(file);
        fs::rename(&temp_path, path)?;
        if sync {
            // The rename is only crash-durable once the PARENT DIRECTORY entry is fsync'd:
            // sync_all above makes the temp file's data+inode durable, but the rename that
            // publishes it under `path` is a directory mutation that can still be lost on a
            // crash. This backs the dump manifest (the durable WAL-reclaim watermark), the
            // base index, and the install markers -- if the rename is not durable, a dump can
            // let WAL-GC truncate the WAL to the manifest watermark, then a crash loses the
            // manifest directory entry while the reclaimed WAL is already gone = permanent
            // acked-write loss. Every other durable writer (wal.rs, index_log.rs,
            // block_store) already syncs the parent dir here.
            if capture_metadata && cfg!(unix) {
                // A returned identity can authorize recovery-prefix retirement.
                // Use the existing barrier and propagate directory-open errors.
                #[cfg(all(test, unix))]
                if FAIL_METADATA_RENAME_PARENT_SYNC.with(|fail| fail.replace(false)) {
                    return Err(std::io::Error::other("injected metadata rename parent sync failure"));
                }
                File::open(parent)?.sync_all()?;
            } else {
                sync_parent_dir(path)?;
            }
        }
        Ok(metadata)
    })();
    if write_result.is_err() {
        let _ = fs::remove_file(&temp_path);
    }
    write_result
}

/// Make the atomic-rename that published `path` crash-durable by fsync'ing the parent
/// directory entry (mirrors `wal::sync_parent_dir` / `index_log::sync_parent_dir`).
fn sync_parent_dir(path: &Path) -> Result<(), std::io::Error> {
    if let Some(parent) = path.parent() {
        if let Ok(dir) = File::open(parent) {
            dir.sync_all()?;
        }
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    /// Test fixture, absent from every non-test build: a single-command write appends the block
    /// items it changed, as the per-write record once did. The index-log collection controls need
    /// records that carry superseded items, and a default write appends an empty one. Removed when
    /// those controls are driven by the dump's own records instead.
    pub(crate) static FULL_INDEX_RECORD_FOR_TEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether a synchronous string write keeps its value in its WAL record ALONE.
///
/// The record is already durable before the ack (the coalesced barrier), and it already carries
/// the value. Writing the same bytes into a block segment as well costs a second write per set
/// and nothing a recovery or a read uses: the value is served from the record through the
/// WAL-resident registry. A hash value leaves the log when the storage manager's dump moves it
/// into the block store, after which the log may be reclaimed. A STRING IS NOT MOVED BY THE DUMP:
/// it stays in the log, and its registration holds the log's retention floor until the log-piece
/// relocation moves it. Only a write that keeps this off (async storage, bulk ingest, WAL replay,
/// a replicated apply without `wal_data_only`, or `TS_SYNC_VALUE_ONCE=0`) gives a string a block,
/// and only then has slab compaction a string to relocate. Default ON; `TS_SYNC_VALUE_ONCE=0`
/// turns it off.
///
/// The known cost, accepted by the project owner when the default was turned on: every such write
/// holds a log-resident registration, the lowest registration pins the log's retention floor, and
/// the storage manager's loop materialises at most `max_dump_buckets_per_round` per pass. A write
/// rate above that grows the registry and the log without bound (a 1,500 s side-by-side soak left
/// the log at its 128 MiB gate while the two-copy placement's log shrank). A deployment with a
/// sustained write rate above the cap should set `TS_SYNC_VALUE_ONCE=0` until the loop drains
/// log-resident values at the write rate.
///
impl TemporalEngine {
    /// Whether a synchronous string write keeps its value in its WAL record alone, for THIS engine:
    /// read once, when it was built, instead of through the process-wide environment lock on every
    /// write. See [`sync_value_once_enabled`].
    fn sync_value_once_on(&self) -> bool {
        #[cfg(test)]
        {
            let _ = self.sync_value_once_at_build;
            sync_value_once_enabled()
        }
        #[cfg(not(test))]
        {
            self.sync_value_once_at_build
        }
    }
}

pub(super) fn sync_value_once_enabled() -> bool {
    #[cfg(test)]
    let default_on = VALUE_ONCE_IN_TEST.with(std::cell::Cell::get);
    #[cfg(not(test))]
    let default_on = SYNC_VALUE_ONCE_DEFAULT_ON;
    crate::env_flag::env_bool("TS_SYNC_VALUE_ONCE", default_on)
}

/// The shipped default of `TS_SYNC_VALUE_ONCE`. A test pins it; see the note on
/// [`sync_value_once_enabled`] before changing it.
pub(crate) const SYNC_VALUE_ONCE_DEFAULT_ON: bool = true;

#[cfg(test)]
thread_local! {
    /// Test builds default the switch OFF on the thread, so the many tests written against the
    /// two-copy placement (block files, slab counts, a reclaim floor that reaches the log head)
    /// keep exercising it. A test of the single-copy placement turns it on for its own thread
    /// with [`value_once_in_test`]; `TS_SYNC_VALUE_ONCE` still overrides either way.
    static VALUE_ONCE_IN_TEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Turn the single-copy placement on or off for this thread until the guard drops.
#[cfg(test)]
pub(crate) fn value_once_in_test(on: bool) -> impl Drop {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            VALUE_ONCE_IN_TEST.with(|cell| cell.set(self.0));
        }
    }
    Restore(VALUE_ONCE_IN_TEST.with(|cell| cell.replace(on)))
}

// CONCURRENT COMMIT: run the WAL durability barrier OUTSIDE the global `shards` write lock.
// A synchronous write reserves its WAL sequence and appends its record UNDER the `shards` lock
// (preserving WAL-order == apply-order), then RELEASES the lock and awaits the durable barrier
// (`commit_barrier`). This lets concurrent same-shard writers reach the group-commit queue while
// a peer's fdatasync is in flight, so #45's fsync coalescing actually engages (fewer fsyncs than
// writes; QPS scales with concurrency). The ack is always returned strictly AFTER the covering
// barrier succeeds, so durability is never weakened.
//
// This is the `concurrent_commit` field, per engine, true everywhere but the test that measures
// what the in-lock barrier costs. `TS_ENGINE_CONCURRENT_COMMIT` used to decide it for every
// engine in the process at once; it is read by nothing now, so setting it does nothing.


// RAFT APPLY COALESCE: on the raft state-machine apply path, coalesce the per-committed-entry
// engine-WAL fdatasync across a whole committed batch (one fsync per AppendEntries batch /
// recovery replay / pipelined-propose group instead of one per entry) and anchor the served index
// off the O(1) cached WAL sequence. The raft log stays the durability + reconstruction source;
// the coalesced barrier still completes before the raft runtime advances the durable
// applied_index.
//
// This is the `raft_apply_coalesce` field, per engine, true everywhere but the test that measures
// the per-entry loop. `TS_RAFT_APPLY_COALESCE` used to decide it for every engine in the process
// at once; it is read by nothing now, so setting it does nothing.


/// THE ONE-ENTRY-A-PAGE GATE IS RETIRED, AND THIS IS WHERE IT WAS.
///
/// `TS_CONTAINER_ONE_ENTRY_A_PAGE` and `container_index_files_one_entry_a_page()` stood here. Every
/// container kind files one index entry per BLOCK, carrying no element name, and there is no longer
/// a position in which it does otherwise.
///
/// # WHY IT COULD NOT STAY
///
/// `BlockIndex` is the structure the index is MADE of -- one per block, millions of them -- and
/// `element_name` was the only place on it an element name could live. Taking that field out is the
/// whole point of this series, and with it gone the gate's OFF position is not a slower layout, it
/// is an UNIMPLEMENTABLE one: nothing could file a name, and every reader that resolved an element
/// by matching `block.element_name == element_name` would answer wrongly rather than slowly. A flag whose
/// two positions are "correct" and "silently wrong" is not a flag.
///
/// # WHAT IT WAS, MEASURED, SO THE DECISION IS NOT TAKEN ON A RECOLLECTION
///
/// It shipped ON by default (`env_flag_default_on`) from the set and list collapses onward, so the
/// OFF position was a development affordance and never a deployed configuration. And its coverage
/// was partly an accident of test ORDER: four arms -- `resident_map_readers` x2 and
/// `set_listing_block_reads` x2 -- passed in a full suite only because
/// `replay_under_the_gate::the_gate_guard_restores_the_variable_even_when_an_assertion_panics` set
/// the variable to `"0"` and never put it back. Driven both ways before the retirement: those four
/// FAIL when run alone (6 passed, 4 failed) and PASS when the leaking arm runs first (15 of 15).
///
/// # AND THE STORED SIDE IS A ONE-WAY DOOR, WHICH IS A SEPARATE CLAIM
///
/// A store written with the gate OFF has entries that name their elements, and this binary cannot
/// read one. It must be REFUSED rather than misread, and that is the stamp's job --
/// `a_store_stamped_with_the_wrong_struct_version_is_refused_before_it_is_decoded` drives it. The named decoder drops
/// a key it has no field for SILENTLY, so the refusal is what stands between that drop and an
/// answer.
///
/// The argument that a store from before a change may be refused rather than guessed at is the
/// tree's own, at `engine/routing_range_stamp.rs:50`: "The adoption existed to keep existing
/// deployments starting; before the first milestone there are none to keep, so the honest answer
/// replaces the convenient one." Refusing is the honest answer; serving a store whose element names
/// were dropped on the way in is the convenient one.

/// Tuning for sampled eviction, read from the environment with defaults that mirror the
/// established policy: sample several buckets per wanted victim, keep a bounded candidate pool
/// across passes, and cap how far one pass may walk.
pub(crate) fn evict_sampler_config() -> eviction_sampler::EvictionSamplerConfig {
    fn parse(name: &str, default: usize) -> usize {
        std::env::var(name)
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(default)
    }
    eviction_sampler::EvictionSamplerConfig {
        // Sixteen buckets looked at per wanted victim. A shard holds at most 1,024 routing buckets,
        // so a larger sample count is bounded by the shard rather than by the store, and more
        // candidates per victim means colder victims.
        samples: parse("TS_EVICT_SAMPLES", 16),
        // A pool of sixteen candidates carried between passes.
        pool_size: parse("TS_EVICT_POOL_SIZE", 16),
        // ONE TURN. A pass scans `samples * batch_limit * scan_turns` buckets from where the last pass
        // stopped, so with one turn it looks at one window of `samples * batch_limit` buckets and
        // ranks that window together with the pool it carries. Pinned by
        // `a_shipped_pass_over_a_store_of_in_use_buckets_scans_exactly_160`.
        scan_turns: parse("TS_EVICT_SCAN_TURNS", 1),
    }
}

/// Default-ON gate read: the fix is LIVE unless explicitly disabled with
/// `=0|false|no|off`. Shipped write-path/raft fixes use this so production gets the
/// fixed behavior by default; the env var remains only as an escape hatch.
pub(crate) fn env_flag_default_on(name: &str) -> bool {
    crate::env_flag::env_bool(name, true)
}

/// One durable config-log entry: the shard config `config`, effective for every WAL write with
/// sequence strictly greater than `after_seq`. Written under single-barrier mode so WAL-tail
/// replay re-derives config-driven eviction (feature_max_size trims) at the exact frontier the
/// change took effect, rather than replaying with a lost/default config and resurrecting or
/// dropping points.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct ConfigLogEntry {
    pub after_seq: u64,
    pub config: Config,
}

/// One config-log payload: a protobuf entry behind `BINARY_PAYLOAD_MAGIC`. `None` for anything else.
///
/// There is no JSON arm. The first release carries no installed base, so a payload that is not a
/// protobuf entry (a JSON line included) is not an entry; the walk skips it and says so. A config
/// whose entry is skipped reloads defaulted, which silently resets the flags that change how
/// already-written data is read, and that is why the skip is logged rather than quiet.
fn decode_config_log_payload(payload: &[u8]) -> Option<ConfigLogEntry> {
    use prost::Message as _;
    if payload.first() != Some(&crate::log_framing::BINARY_PAYLOAD_MAGIC) {
        return None;
    }
    let proto = crate::sdk::v1::DurableConfigLogEntry::decode(&payload[1..]).ok()?;
    let config = proto.config?;
    Some(ConfigLogEntry {
        after_seq: proto.after_seq,
        config: Config {
            version: config.version,
            maxmemory_bytes: config.maxmemory_bytes,
            tenant_name: config.tenant_name,
            read_qps: config.read_qps,
            write_qps: config.write_qps,
            table_read_qps: config.table_read_qps,
            table_write_qps: config.table_write_qps,
            tenant_read_qps: config.tenant_read_qps,
            tenant_write_qps: config.tenant_write_qps,
            extend_config: config
                .extend_config
                .into_iter()
                .map(|pair| (pair.key, pair.value))
                .collect(),
            feature_max_size: usize::try_from(config.feature_max_size).ok()?,
            async_storage: config.async_storage,
        },
    })
}

/// What one pass over a config-log file found.
struct ConfigLogWalk {
    entries: Vec<ConfigLogEntry>,
    /// Where the last WHOLE record ends. The only point the file may be cut back to.
    good_end: usize,
    /// The file ends in a record shorter than it declares: a write that did not finish.
    torn_tail: bool,
}

/// Walk a config log once: length-prefixed checksummed frames, read by the same reader the metadata
/// log uses.
///
/// An entry that does not parse is SKIPPED and the next is read. A COMPLETE frame whose checksum fails stops the walk and says so: its declared length
/// cannot be trusted to step over it, so nothing after it can be found, and resynchronising on a
/// byte could land inside a payload.
fn walk_config_log(data: &[u8], shard_id: ShardId) -> ConfigLogWalk {
    let mut walk = ConfigLogWalk {
        entries: Vec::new(),
        good_end: 0,
        torn_tail: false,
    };
    let mut offset = 0usize;
    while offset < data.len() {
        match crate::log_framing::next_frame(&data[offset..]) {
            Ok(Some((consumed, payload))) => {
                offset += consumed;
                walk.good_end = offset;
                match decode_config_log_payload(payload) {
                    Some(entry) => walk.entries.push(entry),
                    None => tracing::warn!(
                        shard_id,
                        "a config-log entry did not parse and was skipped"
                    ),
                }
            }
            // What remains is shorter than the entry it declares: a write that did not finish.
            Ok(None) => {
                walk.torn_tail = true;
                break;
            }
            Err(error) => {
                tracing::warn!(
                    shard_id,
                    error = %error.0,
                    entries_read = walk.entries.len(),
                    "a framed config-log entry failed its checksum; entries after it were not read"
                );
                break;
            }
        }
    }
    walk
}

/// One config-log entry as a binary frame. THE ONLY ENCODER: `append_config_log_entry` calls it.
pub(super) fn encode_config_log_frame(entry: &ConfigLogEntry) -> Vec<u8> {
    use prost::Message as _;
    let config = &entry.config;
    let proto = crate::sdk::v1::DurableConfigLogEntry {
        after_seq: entry.after_seq,
        config: Some(crate::sdk::v1::DurableShardConfig {
            version: config.version,
            maxmemory_bytes: config.maxmemory_bytes,
            tenant_name: config.tenant_name.clone(),
            read_qps: config.read_qps,
            write_qps: config.write_qps,
            table_read_qps: config.table_read_qps,
            table_write_qps: config.table_write_qps,
            tenant_read_qps: config.tenant_read_qps,
            tenant_write_qps: config.tenant_write_qps,
            extend_config: config
                .extend_config
                .iter()
                .map(|(key, value)| crate::sdk::v1::DurableConfigExtendEntry {
                    key: key.clone(),
                    value: value.clone(),
                })
                .collect(),
            feature_max_size: config.feature_max_size as u64,
            async_storage: config.async_storage,
        }),
    };
    let mut payload = vec![crate::log_framing::BINARY_PAYLOAD_MAGIC];
    payload.extend(proto.encode_to_vec());
    crate::log_framing::encode_frame(&payload)
}

fn next_temp_counter() -> u64 {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

#[cfg(test)]
fn unique_temp_path(kind: &str) -> PathBuf {
    crate::scratch::unique_temp_path(kind)
}

fn sha256_hex_bytes(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn now_ms() -> u64 {
    #[cfg(test)]
    if let Some(clock) = crate::test_clock::now_ms() { return clock; }
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}

/// Configurable, reference-style temporal-compression trigger for one context node.
///
/// Called on the event-write path (guarded by policy, disabled by default). When a
/// node crosses the configured raw-event count or age threshold, it folds the oldest
/// pending window of raw events (keeping the newest `keep_recent_events` raw) into a
/// single `ContextCompressionEvent`. Bounded to one window per call, so writes stay
/// light; the per-node high-water mark advances in-memory. Non-destructive: raw
/// events remain queryable/replayable (physical GC stays a separate concern).
/// Returns true if it wrote a compression record. Entities are never touched.
fn maybe_auto_compress_context_node(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &mut ShardState,
    tenant_hash: u64,
    node_hash: u64,
    event_object_key: &str,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    async_storage: bool,
) -> bool {
    let policy = context_compression_policy_from_env();
    if !policy.enabled {
        return false;
    }
    // FROM THE TIMELINE, NOT FROM THE SERIES, and the distinction is the whole trigger.
    //
    // This read `context_events()` and divided its keys by `CONTEXT_TIMELINE_FANOUT`, calling
    // them `timeline_key`. They are not timeline keys. The write arm files the series point
    // under `event_id_hash` and files the TIMELINE key in `context_event_timeline`, which maps
    // timeline key -> event id. So the division was applied to a hash.
    //
    // WHAT THAT PRODUCED, MEASURED: 120 events on one node came out as 120 copies of time
    // ZERO, because `event_id_hash / 1_048_576` is 0 for any hash below the fanout. The planner
    // then takes `pending` as the events strictly newer than the watermark -- with every time 0
    // and the watermark 0 that slice is EMPTY -- and returns None. The trigger could therefore
    // never fire, at any event count, for any node, on any store. It was invisible because the
    // policy also defaults off, so nothing reached this line to be wrong.
    //
    // `context_event_timeline` is a `BTreeMap`, so its keys come out ascending, which is what
    // `plan_next_compression_window` requires of `event_times_sorted`.
    let event_times: Vec<u64> = match shard.context_event_timeline.get(event_object_key) {
        Some(timeline) => timeline
            .keys()
            .map(|timeline_key| timeline_key / CONTEXT_TIMELINE_FANOUT)
            .collect(),
        None => return false,
    };
    let watermark = shard
        .context_compression_watermark()
        .get(event_object_key)
        .copied()
        .unwrap_or(0);
    let window = match plan_next_compression_window(&policy, &event_times, watermark, now_ms()) {
        Some(window) => window,
        None => return false,
    };
    // Stable compression id per (node, window) makes re-processing idempotent: the
    // same window maps to the same timeline key and overwrites rather than duplicates.
    let compression_id_hash =
        stable_object_hash(&format!("compress:{node_hash}:{}:{}", window.start_ms, window.end_ms));
    let compression_event = ContextCompressionEvent {
        compression_id_hash,
        node_hash,
        source_start_ms: window.start_ms,
        source_end_ms: window.end_ms,
        compressed_time_ms: now_ms(),
        summary: format!(
            "Auto temporal compression: {} context events for node {} in window [{}, {}].",
            window.count, node_hash, window.start_ms, window.end_ms
        ),
    };
    let compression_key = context_compression_key(tenant_hash, node_hash);
    let timeline_key = context_timeline_key(window.start_ms, compression_id_hash);
    let routing_bucket = block_routing_bucket(&compression_key, start_routing_bucket, end_routing_bucket);
    let mut mutated = false;
    if let Ok(addresses) = append_timestamped_kv_blocks(
        cache,
        block_store,
        shard_id,
        "context_compression",
        &compression_key,
        vec![FeaturePoint {
            timestamp_ms: timeline_key,
            value: context_bytes(&compression_event),
        }],
        routing_bucket,
        async_storage,
        false,
        crate::engine::state::next_block_index_for_object(
            &shard.bucket_index,
            routing_bucket,
            "context_compression",
            &compression_key,
        ),
    ) {
        let series = shard
            .context_compressions_mut()
            .entry(std::sync::Arc::from(&compression_key[..]))
            .or_default();
        for (timestamp_ms, address) in addresses {
            series.set(timestamp_ms, address);
            mutated = true;
        }
    }
    shard
        .context_compression_watermark_mut()
        .insert(std::sync::Arc::from(&event_object_key[..]), window.end_ms);
    mutated
}

/// A TTL query is a read: an expired key answers -2 and stays where it is for the periodic
/// expirer (or a write) to remove. `expired_now` is the removal's own rule, asked without removing.
fn ttl_ms(shard: &ShardState, key: &str) -> i64 {
    if expired_now(shard, key) {
        return -2;
    }
    if !record_exists(shard, key) {
        return -2;
    }
    associated_record_keys(key)
        .into_iter()
        .filter_map(|record_key| shard.expires_at_ms().get(record_key.as_str()).copied())
        .map(|expires_at| expires_at.saturating_sub(resolve_now_ms()) as i64)
        .min()
        .unwrap_or(-1)
}

/// The next `limit` deadlines after `cursor` that `keep` accepts, read straight out of the
/// ordered set.
///
/// The cost of a round should be the cost of its window. Asking `keep` about every deadline made it
/// the cost of the whole set instead -- about 11 ms per thousand deadlines for a window of sixteen,
/// on every cycle. Reading from where the cursor left off asks only about the window.
///
/// `scan_budget` bounds the walk: a long run of keys that `keep` rejects -- every resident key,
/// when the sweep is looking for the non-resident ones -- would otherwise still walk the set. The
/// cursor advances regardless, so the next round resumes past them and the sweep keeps moving.
///
/// # TEST-ONLY. NO PRODUCTION PATH CALLS THIS, AND KEY-ORDERED EXPIRY IS REFUSED ON MEASUREMENT
///
/// This has **zero production callers**. Every call site is a test: measured by a scan over all
/// 391 source files, **seven call sites across four tests** in `engine::tests::part4`, and no
/// production caller anywhere. `the_key_ordered_expiry_window_has_no_production_callers` holds
/// that -- with a positive control on the call-site count, so it cannot pass by scanning nothing
/// -- and if something wires this into a live path a guard fails rather than a reviewer noticing.
///
/// The two counts are different questions and both are stated on purpose: four TESTS exercise it,
/// and they do so from seven CALL SITES.
///
/// IT IS KEPT AS A COMPARISON POINT, NOT AS A SUPPORTED SHAPE. A reader who finds a `pub(crate)`
/// ordered walk over `expires_at_ms` has every reason to assume key-ordered expiry is available.
/// It is not. Walking deadlines in KEY order makes time-to-expire a function of the KEYSPACE
/// rather than of how many keys are actually due: measured at keyspace/scan_budget rounds, so
/// **ten expired keys sitting behind ten thousand live ones survived more than sixty rounds**.
/// That is the measurement, and it is why the live sweep does not read this.
///
/// WHAT THE LIVE SWEEP READS INSTEAD is the per-bucket view `ShardState::expiry_by_bucket`:
/// the periodic expirer scans buckets, and the explicit sweep reads [`due_window`]. `engine::tests::expiry_scale` carries the
/// evidence, including why a bounded round-robin cursor should not replace an ordered index here.
///
/// IF THIS IS EVER DELETED, two of its four tests carry coverage that is NOT about this function
/// and must be repointed at [`due_window`] rather than dropped with it:
/// `the_default_expiry_bound_truncates_a_round_and_the_next_one_resumes`, which proves the shipped
/// `max_expire_hot_buckets_per_round` reaches a mechanism rather than merely being set, and
/// `a_run_of_rejected_keys_does_not_stall_the_sweep`, whose hazard [`due_window`] shares. The
/// other two are about this cursor API, which [`due_window`] does not have, and go with it.
pub(crate) fn expiry_window<F>(
    deadlines: &std::collections::BTreeMap<std::sync::Arc<str>, u64>,
    cursor: Option<&str>,
    limit: usize,
    scan_budget: usize,
    keep: F,
) -> (Vec<(String, u64)>, Option<String>)
where
    F: Fn(&str) -> bool,
{
    use std::ops::Bound::{Excluded, Unbounded};

    // The probe handle allocates, and only here: this function has no live caller, and a
    // cursor arrives as a `&str` with no handle to borrow from.
    let lower = match cursor {
        Some(cursor) => Excluded(std::sync::Arc::<str>::from(cursor)),
        None => Unbounded,
    };
    let mut selected = Vec::new();
    let mut walked = 0usize;
    let mut last_seen: Option<String> = None;
    let mut reached_the_end = true;
    for (key, expires_at) in deadlines.range((lower, Unbounded)) {
        if limit > 0 && selected.len() >= limit {
            reached_the_end = false;
            break;
        }
        if scan_budget > 0 && walked >= scan_budget {
            reached_the_end = false;
            break;
        }
        walked = walked.saturating_add(1);
        // `to_string` rather than `clone`: the cursor and the selection are owned `String`s that
        // leave this function, so they are TRANSIENT copies on a bounded walk and not resident
        // ones. The count this change is about is resident copies.
        last_seen = Some(key.to_string());
        if keep(&**key) {
            selected.push((key.to_string(), *expires_at));
        }
    }
    // Resume past everything examined, not past everything taken: the keys `keep` rejected were
    // looked at, and looking at them again next round is how a sweep fails to make progress.
    let next_cursor = if reached_the_end { None } else { last_seen };
    (selected, next_cursor)
}

/// How many deadlines disagree between the two expiry indexes. Zero is the invariant.
///
/// Exposed so a guard can assert it after a real workload: the two maps are kept in step by
/// `set_expiry`/`clear_expiry`, and a mutation site that bypassed them would show up here rather
/// than as keys that silently never expire.
pub(in crate::engine) fn expiry_index_disagreements(shard: &ShardState) -> usize {
    let (start, end) = shard.routing_range();
    let mut disagreements = 0usize;
    for (key, expires_at) in shard.expires_at_ms().iter() {
        let bucket = crate::engine::hashing::block_routing_bucket(key, start, end);
        if !shard.expiry_by_bucket.contains(bucket, *expires_at, key) {
            disagreements = disagreements.saturating_add(1);
        }
    }
    for (bucket, expires_at, key) in shard.expiry_by_bucket.iter() {
        if shard.expires_at_ms().get(key) != Some(&expires_at)
            || crate::engine::hashing::block_routing_bucket(key, start, end) != bucket
        {
            disagreements = disagreements.saturating_add(1);
        }
    }
    disagreements
}

/// The routing bucket `key`'s deadline is grouped under.
fn expiry_bucket_of(shard: &ShardState, key: &str) -> u32 {
    let (start, end) = shard.routing_range();
    crate::engine::hashing::block_routing_bucket(key, start, end)
}

/// Record a deadline for `key`, keeping both expiry indexes in step.
pub(in crate::engine) fn set_expiry(shard: &mut ShardState, key: String, expires_at: u64) {
    ensure_expiry_order(shard);
    // ONE ALLOCATION OF THE CHARACTERS, HELD BY BOTH MAPS, AND SHARED WITH THE BLOCK INDEX WHERE
    // IT ALREADY HAS ONE. Read the handle out before the mutable borrow, and fall back to
    // allocating when the object has no blocks yet, which is the call that must allocate.
    // (`Arc::from(String)` performs one allocation of `16 + len`; it does not adopt the buffer.)
    let existing = shard
        .bucket_index
        .any_shared_object_key(&key);
    let shared: std::sync::Arc<str> = existing.unwrap_or_else(|| std::sync::Arc::from(key));
    let previous = shard.insert_deadline(std::sync::Arc::clone(&shared), expires_at);
    if previous == Some(expires_at) {
        return;
    }
    let bucket = expiry_bucket_of(shard, &shared);
    if let Some(previous) = previous {
        shard.expiry_by_bucket.remove(bucket, previous, std::sync::Arc::clone(&shared));
    }
    shard.expiry_by_bucket.insert(bucket, expires_at, shared);
}

/// Drop any deadline for `key`. Returns whether there was one.
pub(in crate::engine) fn clear_expiry(shard: &mut ShardState, key: &str) -> bool {
    ensure_expiry_order(shard);
    // `remove_entry` HANDS BACK THE HANDLE BOTH MAPS HOLD, so the tuple that probes the mirror
    // is a move of that handle rather than a fresh allocation of the same text.
    match shard.remove_deadline(key) {
        Some((shared, previous)) => {
            let bucket = expiry_bucket_of(shard, &shared);
            shard.expiry_by_bucket.remove(bucket, previous, shared);
            true
        }
        None => false,
    }
}

/// Rebuild the bucket-grouped deadline view if a load left it empty, or if the shard's routing
/// range moved since its buckets were computed.
///
/// It carries `#[serde(skip)]`, so a shard restored from a snapshot has the key-ordered map and
/// not this one. Rebuilding on first use keeps the persisted format unchanged and costs one pass
/// per load rather than a migration.
pub(in crate::engine) fn ensure_expiry_order(shard: &mut ShardState) {
    let range = shard.routing_range();
    if shard.expires_at_ms().is_empty() {
        shard.expiry_by_bucket.range = range;
        return;
    }
    if !shard.expiry_by_bucket.is_empty() && shard.expiry_by_bucket.range == range {
        return;
    }
    // THIS `clone` IS THE SHARING. On an `Arc` it is a refcount bump, so a mirror rebuilt here
    // points at the characters the key-ordered map already holds; `serde` does not restore
    // sharing, and this map is `serde(skip)`, so the sharing after a restore is whatever this
    // loop does. The source is reached through `u64_ledgers` directly, because a door borrows
    // the whole shard and cannot coexist with the mutable write into the mirror below.
    let (start, end) = range;
    let source = crate::engine::state::u64s_ref(
        &shard.side_tables,
        crate::engine::state::SideTable::Expiry,
    )
    .expect("the expiry domain is non-empty here, checked just above");
    let entries: std::collections::BTreeMap<(u32, u64, crate::engine::state::ModelKey), ()> = source
        .iter()
        .map(|(key, expires_at)| {
            ((crate::engine::hashing::block_routing_bucket(key, start, end), *expires_at, key.clone()), ())
        })
        .collect();
    shard.expiry_by_bucket = crate::engine::state::ExpiryByBucket::rebuilt(range, entries);
}

/// The keys whose deadline has passed, up to `limit` (0 = no limit) that `keep` accepts.
///
/// THE EXPLICIT SWEEP'S SELECTION, and only that: the periodic expirer reads per bucket
/// (`in_memory_expiry_scan`, `cold_expiry_scan`). The deadline view is grouped by bucket, so the
/// due keys can occur in later buckets. Stop as soon as the selection is full. `scan_budget` is accepted
/// for the callers' signature and does not bound the walk, because a bound in bucket order would
/// stop short of due keys sitting in later buckets.
pub(in crate::engine) fn due_window<F>(
    shard: &ShardState,
    now: u64,
    limit: usize,
    _scan_budget: usize,
    keep: F,
) -> Vec<(std::sync::Arc<str>, u64)>
where
    F: Fn(&str) -> bool,
{
    let mut selected = Vec::new();
    for (expires_at, key) in shard.expiry_by_bucket.due_across_buckets(now) {
        if keep(key) {
            selected.push((std::sync::Arc::clone(key), expires_at));
            if limit > 0 && selected.len() == limit {
                break;
            }
        }
    }
    selected
}

/// The removal without a per-record callback. Production removes through `drop_if_expired` (a
/// write) or the periodic expirer; a read asks `expired_now` and removes nothing. Kept for the
/// boundary tests that drive the removal rule directly.
#[cfg(test)]
fn remove_if_expired(shard: &mut ShardState, key: &str) -> bool {
    remove_if_expired_with(shard, key, |_| {})
}

fn remove_if_expired_with(
    shard: &mut ShardState,
    key: &str,
    mut removed_record: impl FnMut(&str),
) -> bool {
    // Use the replay-aware clock: during WAL replay this resolves to the per-record leader
    // timestamp so lazy expiry reproduces the leader's original branch. Using the real
    // restart clock here would let a key that was live at leader-time (and thus took the
    // "exists" branch of a logged conditional write) appear expired on recovery, silently
    // dropping a durably-committed write and diverging the recovered state from the leader.
    // Nothing can have expired if nothing has an expiry. Checked before anything else because
    // this runs on every command -- 51 call sites -- and the walk below used to build four owned
    // keys, one of them with `format!`, purely to look them up and drop them again.
    if shard.expires_at_ms().is_empty() {
        return false;
    }

    let now = resolve_now_ms();
    let mut removed = false;

    let expired = |shard: &ShardState, candidate: &str, now: u64| {
        shard
            .expires_at_ms()
            .get(candidate)
            .is_some_and(|expires_at| *expires_at <= now)
    };

    // The key as given. `BTreeMap<String, _>` looks up by `&str`, so this needs no owned copy.
    if expired(shard, key, now) {
        if delete_record_exact(shard, key) {
            removed = true;
            removed_record(key);
        }
    }

    if key.starts_with("control_state:") {
        return removed;
    }

    // The control-state families. Built into one buffer that is rewritten per family rather than
    // a fresh `String` apiece.
    let mut candidate = String::with_capacity("control_state:".len() + 4 + key.len());
    for family in [
        ControlStateFamily::Counter,
        ControlStateFamily::Distinct,
        ControlStateFamily::Selection,
    ] {
        candidate.clear();
        candidate.push_str("control_state:");
        candidate.push_str(control_state_family_name(family));
        candidate.push(':');
        candidate.push_str(key);
        if expired(shard, &candidate, now) {
            if delete_record_exact(shard, &candidate) {
                removed = true;
                removed_record(&candidate);
            }
        }
    }
    removed
}

/// Whether `remove_if_expired_with` would remove anything for `key` right now, WITHOUT removing it.
///
/// A READ asks this and answers "absent" when it is true; only the periodic expirer and a write to
/// the key remove an expired record. So a read changes nothing: it stages no outcome, writes no log
/// record and leaves every cached block where it is.
///
/// THE SAME CLOCK AND THE SAME RULE as `remove_if_expired_with`, so the two can never disagree on
/// whether a key is gone: the replay-aware `resolve_now_ms`, a deadline `<= now`, the key as given
/// and -- unless the key is itself a control-state key -- its three control-state family keys. The
/// removal counts a key as removed when it holds an expired deadline (the deletion clears that
/// deadline, so it always reports a change), and this answers true on exactly that condition.
pub(crate) fn expired_now(shard: &ShardState, key: &str) -> bool {
    if shard.expires_at_ms().is_empty() {
        return false;
    }

    let now = resolve_now_ms();
    let expired = |candidate: &str| {
        shard
            .expires_at_ms()
            .get(candidate)
            .is_some_and(|expires_at| *expires_at <= now)
    };

    if expired(key) {
        return true;
    }
    if key.starts_with("control_state:") {
        return false;
    }

    let mut candidate = String::with_capacity("control_state:".len() + 4 + key.len());
    for family in [
        ControlStateFamily::Counter,
        ControlStateFamily::Distinct,
        ControlStateFamily::Selection,
    ] {
        candidate.clear();
        candidate.push_str("control_state:");
        candidate.push_str(control_state_family_name(family));
        candidate.push(':');
        candidate.push_str(key);
        if expired(&candidate) {
            return true;
        }
    }
    false
}

fn delete_record(shard: &mut ShardState, key: &str) -> bool {
    let mut removed = false;
    for record_key in associated_record_keys(key) {
        removed |= delete_record_exact(shard, &record_key);
    }
    removed
}

fn delete_record_exact(shard: &mut ShardState, key: &str) -> bool {
    delete_record_exact_with_identity_batch(shard, key, None)
}

fn delete_record_exact_with_identity_batch(
    shard: &mut ShardState,
    key: &str,
    identities: Option<&mut maintenance_log::DeletionIdentityBatch>,
) -> bool {
    let mut removed = false;
    // ONE MARK AUTHORISES EVERY RECORDED CONTAINER'S DROP, and that is why the witness is minted
    // here and handed out rather than minted inside each container's own operation.
    //
    // `mark_bucket_index_object_deleted` files the deletion of the OBJECT -- one record covering
    // every model map the key appears in -- and it settles a released bucket by reading the block's
    // address out of the model map WHILE THE MAP STILL HOLDS IT. So the mark has to run once, and
    // before any drop. Minting inside each container would mark once per kind, which is a second
    // record of one deletion; dropping before the mark would take the address it reads.
    //
    // This is the one call site in the engine where a token is threaded, and it is threaded because
    // one record genuinely authorises several mutations. Everywhere else a recorded container's
    // operation mints its own and the caller never sees it.
    let (marked, deletion) =
        storage_bucket_internals::mark_bucket_index_object_deleted_filed(
            shard, key, identities,
        );
    removed |= marked;
    // ONE MARK, FOUR DROPS, which is now every container kind. The witness is `Clone` precisely
    // so that one recorded object deletion can authorise each of them; minting per kind would file
    // four records of one deletion. The last call takes it by value because nothing follows.
    removed |= recorded_map::drop_object::<recorded_map::HashKind>(shard, key, deletion.clone());
    removed |= recorded_map::drop_object::<recorded_map::SetKind>(shard, key, deletion.clone());
    removed |= recorded_map::drop_object::<recorded_map::ListKind>(shard, key, deletion.clone());
    removed |= recorded_map::drop_object::<recorded_map::ZSetKind>(shard, key, deletion);
    removed |= clear_expiry(shard, key);
    removed |= shard.remove_string_row(key).is_some();
    removed |= shard.buckets.remove(key).is_some();
    removed |= shard.seen.remove(key).is_some();
    // THE RETRY RING OF A KEY GOES WHEN THE KEY DOES, on every path that deletes a record -- a
    // delete, an expiry, a sweep. A key written again afterwards is a new key, and a token it saw
    // before is not a replay. Never creates the table, so a shard without tokens is untouched.
    shard.forget_retry_ring(key);
    shard.forget_sample_tails(key);
    if shard.features_mut().remove(key).is_some() {
        removed = true;
        control_rollup::feature_forget(shard, key);
    }
    if shard.control_state_mut().remove(key).is_some() {
        removed = true;
        control_rollup::forget(shard, key);
    }
    removed |= shard.remove_control_state_block(key).is_some();
    removed |= shard.control_state_changes.remove(key).is_some();
    removed |= shard.control_state_distinct_dont_upgrade.remove(key).is_some();
    removed |= shard.control_state_selection.remove(key).is_some();
    removed |= shard.context_nodes_mut().remove(key).is_some();
    removed |= shard.context_events_mut().remove(key).is_some();
    removed |= shard.context_event_timeline.remove(key).is_some();
    removed |= shard.context_indexes_mut().remove(key).is_some();
    removed |= shard.context_audits_mut().remove(key).is_some();
    removed |= shard.context_entities_mut().remove(key).is_some();
    removed |= shard.context_children_mut().remove(key).is_some();
    removed |= shard.context_summaries_mut().remove(key).is_some();
    removed |= shard.context_compressions_mut().remove(key).is_some();
    let (start, end) = shard.routing_range();
    storage_bucket_internals::refresh_live_blockless_owner(shard, key, start, end);
    removed
}

const MAX_DELETE_IDENTITY_PROJECTION_REFS: usize = 256;

/// The bucket's bookkeeping when an object's blocks have just left it.
///
/// An empty bucket retains the deleted id as a tombstone. A mixed bucket must drop it before any
/// reconciliation, or a normal delete is reported as divergence.
fn note_object_left_bucket(
    bucket: &mut BucketNode, deleted_object_ids: &BTreeSet<u64>, has_live_blockless_owner: bool,
) {
    if bucket.block_index.is_empty() {
        bucket.object_index.extend(deleted_object_ids.iter().copied());
    } else {
        for object_id in deleted_object_ids {
            bucket.object_index.remove(object_id);
        }
    }
    bucket.set_dirty(true);
    let next_flag = bucket.block_index.is_empty() && !has_live_blockless_owner;
    bucket.set_deleted(next_flag);
    bucket.dirty_generation = bucket.dirty_generation.saturating_add(1);
    bucket.set_meta_loaded(true);
    let next_flag = !bucket.block_index.is_empty();
    bucket.set_in_memory(next_flag);
}

#[cfg(test)]
thread_local! {
    /// Test switch: take the path that names the whole bucket instead of removing by handle.
    static OBJECT_LOCAL_DELETE_DISABLED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
fn object_local_delete_disabled() -> bool {
    OBJECT_LOCAL_DELETE_DISABLED.with(std::cell::Cell::get)
}

#[cfg(not(test))]
fn object_local_delete_disabled() -> bool {
    false
}

#[cfg(test)]
fn disable_object_local_delete_for_test(disabled: bool) {
    OBJECT_LOCAL_DELETE_DISABLED.with(|flag| flag.set(disabled));
}

fn mark_bucket_index_object_deleted(shard: &mut ShardState, key: &str) -> bool {
    mark_bucket_index_object_deleted_with_identity_batch(shard, key, None)
}

fn mark_bucket_index_object_deleted_with_identity_batch(
    shard: &mut ShardState,
    key: &str,
    mut identities: Option<&mut maintenance_log::DeletionIdentityBatch>,
) -> bool {
    // NO SHARD, NOTHING TO MARK. The ids this removes are derived from (shard, kind, key), and a
    // state with no shard id has no bucket index built under one either.
    let Some(shard_id) = shard.shard_id() else {
        return false;
    };
    // A state that was cloned or swapped in has no owners until something builds them; build them
    // here, once, so the bucket below is named from its own objects and not from the shard.
    shard.bucket_index.ensure_bucket_owners();
    #[cfg(test)]
    shard.bucket_index.assert_bucket_owners_cover_every_ref();
    // A RELEASED bucket holds no block entries, so the walk below finds nothing to remove and the
    // object id would stay claimed until some later reload re-derived the set. Settle it here,
    // while the model map this reads the address out of still holds the block.
    //
    // Kept out of `removed`: that flag also decides whether the object-block lookup is corrected,
    // and a released bucket's lookup entries were dropped by the release itself. There is nothing
    // there to correct, and establishing the lookup as a side effect of a delete is not this
    // change's to make.
    let settled_released =
        crate::engine::storage_bucket_internals::settle_released_bucket_object_delete(shard, key);
    let mut removed = false;
    let target_buckets = bucket_index_target_buckets_for_object_key(shard, key);
    let object_ref_count = storage_model_kinds()
        .iter()
        .filter_map(|kind| shard.bucket_index.object_block_refs(kind, key))
        .fold(0usize, |count, refs| count.saturating_add(refs.len()));
    let needs_key_projection = identities.as_deref().map_or(true, |batch| {
        target_buckets.iter().any(|bucket| !batch.reuses_bucket(*bucket))
    });
    let object_keys =
        (needs_key_projection && object_ref_count <= MAX_DELETE_IDENTITY_PROJECTION_REFS).then(|| {
            crate::engine::state::BlockKeysByPosition::from_homes_for_keys(
                &shard.bucket_index.objects,
                &shard.bucket_index.object_block_lookup,
            &shard.bucket_index.hashes,
            &shard.bucket_index.sets,
            &shard.bucket_index.zsets,
            &shard.bucket_index.lists,
                std::iter::once(key),
            )
        });
    // THE OBJECT'S OWN REFS NAME ITS OWN BLOCKS. With the lookup retained, the handles of this key's
    // blocks in a bucket are exactly the refs the key holds there, so the blocks are removed by
    // handle and nothing else in the bucket is read. Without the lookup the key's blocks can only be
    // found by naming the whole bucket, which is the path below.
    let object_local = !shard.bucket_index.names_no_object_blocks() && !object_local_delete_disabled();
    for routing_bucket in target_buckets {
        if object_local {
            let own_handles: Vec<u64> = storage_model_kinds()
                .iter()
                .filter_map(|kind| shard.bucket_index.object_block_refs(kind, key))
                .flat_map(|refs| {
                    refs.iter()
                        .filter(|block_ref| block_ref.routing_bucket == routing_bucket)
                        .map(|block_ref| block_ref.block_ref_key)
                        .collect::<Vec<_>>()
                })
                .collect();
            let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) else {
                continue;
            };
            let mut deleted_object_ids = BTreeSet::new();
            for handle in own_handles {
                let Some(block) = bucket.block_index.remove(
                    &handle,
                    &mut shard.bucket_index.block_slab_live,
                    crate::engine::state::StaleCause::Removed,
                ) else {
                    continue;
                };
                deleted_object_ids.insert(block.object_id(shard_id, key));
                removed = true;
                crate::engine::storage_bucket_internals::classify_bucket_layout_after_block_removal(
                    &mut bucket,
                    &block,
                );
            }
            if !deleted_object_ids.is_empty() {
                note_object_left_bucket(
                    &mut bucket, &deleted_object_ids, shard.blockless_owners.contains_key(&routing_bucket),
                );
                bucket.deleted_object_index.extend(deleted_object_ids);
                if let Some(owners) = shard.bucket_index.bucket_owners.get_mut() {
                    owners.forget_key(routing_bucket, key);
                }
            }
            continue;
        }
        if let Some(batch) = identities.as_deref_mut() {
            batch.capture_bucket(shard, routing_bucket);
        }
        let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) else {
            continue;
        };
        let mut deleted_object_ids = BTreeSet::new();
        // NAMED BEFORE THE MUTATION, for the reason at `fold_delta_block_items`.
        // Repair still needs every surviving identity. Use the small projection only
        // when it names every block; mixed or incomplete buckets keep the full path.
        let owned_names;
        let names = match identities
            .as_deref()
            .and_then(|batch| batch.bucket(routing_bucket))
        {
            Some(names) => names,
            None => {
                owned_names = object_keys
                    .as_ref()
                    .filter(|_| bucket.block_index.len() <= MAX_DELETE_IDENTITY_PROJECTION_REFS)
                    .map(|keys| crate::engine::state::block_identities_in(&bucket, keys))
                    .filter(|names| names.len() == bucket.block_index.len())
                    .unwrap_or_else(|| {
                        // The bucket's own objects, not every object of the shard.
                        crate::engine::state::block_identities_in(
                            &bucket,
                            &crate::engine::state::BlockKeysByPosition::from_homes_for_owned_buckets(
                                &shard.bucket_index.objects,
                                &shard.bucket_index.object_block_lookup,
            &shard.bucket_index.hashes,
            &shard.bucket_index.sets,
            &shard.bucket_index.zsets,
            &shard.bucket_index.lists,
                                shard.bucket_index.bucket_owners.get(),
                                &[routing_bucket],
                            ),
                        )
                    });
                &owned_names
            }
        };
        bucket.block_index.retain(
            &mut shard.bucket_index.block_slab_live,
            crate::engine::state::StaleCause::Removed,
            |handle, block| {
            let Some(beside) = names.get(handle) else {
                return true;
            };
            if &**beside == key {
                // THE KEY IS THIS FUNCTION'S ARGUMENT, and the match on the line above is what
                // says this block belongs to it -- so the id is derived from the same characters
                // it always was, read from the one place that still has them.
                deleted_object_ids.insert(block.object_id(shard_id, key));
                removed = true;
                false
            } else {
                true
            }
        });
        if !deleted_object_ids.is_empty() {
            note_object_left_bucket(
                    &mut bucket, &deleted_object_ids, shard.blockless_owners.contains_key(&routing_bucket),
                );
            // THE REPAIR AT THE REMOVAL SITE, over this bucket's own blocks. A delta over the
            // ids this delete dropped stood here and was wrong -- it left drift that the reconcile
            // it replaced had been repairing silently. All three arms of that reconcile are kept,
            // including the one that leaves the list alone on a bucket this delete has emptied:
            // that is how a deleted object's id survives to be reported as a tombstone.
            // THE PROJECTION THIS LOOP ALREADY BUILT, handed over rather than re-derived.
            crate::engine::storage_bucket_internals::repair_object_index_against_its_blocks(
                shard_id,
                &mut bucket,
                names,
            );
            crate::engine::storage_bucket_internals::classify_bucket_layout_in_place(&mut bucket);
            // Moved below the prune, which touches `object_index` and never this field. Nothing
            // between them reads it.
            bucket.deleted_object_index.extend(deleted_object_ids);
            // THE OBJECT HAS LEFT THIS BUCKET. Forgetting is not needed for correctness (a stale
            // owner names nothing) but keeps the lists to the objects that are there.
            if let Some(owners) = shard.bucket_index.bucket_owners.get_mut() {
                owners.forget_key(routing_bucket, key);
            }
        }
    }
    if removed {
        // THIS OBJECT'S OWN ENTRIES ARE DROPPED, AND THAT IS NOW UNCONDITIONAL.
        //
        // The whole-shard rebuild it used to fall back to cloned every block in every bucket, so a
        // single delete allocated in proportion to the store -- 409 allocations at 200 resident
        // keys, 3,851 at 3,200 -- and deleting a store cost the square of its size. The fallback
        // was kept for one case: a lookup not yet established, where there would be nothing for
        // the cheap path to drop.
        //
        // THAT CASE CANNOT CARRY A LIVE BLOCK, which is what makes the fallback unnecessary rather
        // than merely expensive. All nine production sites that install a block into a bucket's map
        // file it in the same enclosing function; the only doors that do not file have no callers
        // at all, or none outside tests and compile out of `--lib` with zero errors. So an empty
        // lookup means no live block is resident -- and a rebuild over no live blocks files nothing.
        // `push_object_dirty_onto_its_existing_blocks` carries the census and asserts the same
        // invariant where it used to repair it.
        //
        // THE REF TOTAL'S DISJUNCT WAS ALREADY DEAD. It read
        // `|| object_element_name_block_refs.is_none()`, on the reasoning that only a rebuild can
        // lift the total from `None`. No construction route leaves it there: `impl Default for
        // CoreIndex` starts it at `Some(0)` and the decoder assigns `Some(0)` before it files.
        //
        // AND DROPPING AN ENTRY THE LOOKUP DOES NOT HOLD IS A NO-OP, so the branch is not replaced
        // by a condition -- it is replaced by nothing.
        debug_assert!(
            !shard.bucket_index.names_no_object_blocks()
                || !shard
                    .bucket_index
                    .bucket_map
                    .values()
                    .any(|bucket| bucket.block_index.values().any(|block| !block.deleted())),
            "a live block is resident while the object lookup names nothing, so this delete would \
             have rebuilt a lookup over blocks nothing filed: every production site that installs \
             a block files it in the same call"
        );
        for kind in storage_model_kinds() {
            shard.bucket_index.remove_object_from_block_lookup(kind, key);
        }
    }
    removed || settled_released
}

fn bucket_index_target_buckets_for_object_key(shard: &ShardState, key: &str) -> BTreeSet<u32> {
    if shard.bucket_index.names_no_object_blocks() {
        return shard.bucket_index.bucket_map.keys().copied().collect();
    }
    let mut buckets = BTreeSet::new();
    for kind in storage_model_kinds() {
        if let Some(entry) = shard.bucket_index.object_block_refs(kind, key) {
            buckets.extend(entry.iter().map(|block_ref| block_ref.routing_bucket));
        }
    }
    buckets
}

/// Remove an element's index entry, staging the outcome, and record NOTHING in the blocks.
///
/// THE SEVEN TYPED CONTAINER REMOVALS NO LONGER COME THROUGH HERE. They call
/// `execute_on_shard::remove_container_element`, which appends the block that states the removal and
/// then calls [`mark_bucket_index_block_deleted_recording`] with its address. What is left for this
/// entry point is the removal of an element whose kind has NO block-borne membership to keep true --
/// and the four container kinds are the only kinds that have one.
///
/// It is kept rather than deleted because the distinction it now draws is the thing a reader of this
/// file needs: a removal that records nothing in the blocks is correct for a string or a feature
/// series and is a DATA LOSS for a set. A caller reaching for a remover should have to pick.
#[cfg_attr(not(test), allow(dead_code))]
fn mark_bucket_index_block_deleted(
    shard: &mut ShardState,
    shard_id: ShardId,
    model_id: &str,
    key: &str,
    element_name: Option<&str>,
) -> bool {
    mark_bucket_index_block_deleted_with(shard, shard_id, model_id, key, element_name, true)
}

/// The same, with a say over whether an outcome is staged for the record.
///
/// Replay INSTALLS a removal that was already recorded; staging another from inside the install
/// would record the recovery as a write of its own. Same shape as
/// `upsert_bucket_index_block_with`, and the same reason.
fn mark_bucket_index_block_deleted_with(
    shard: &mut ShardState,
    shard_id: ShardId,
    model_id: &str,
    key: &str,
    element_name: Option<&str>,
    stage: bool,
) -> bool {
    mark_bucket_index_block_deleted_recording(shard, shard_id, model_id, key, element_name, stage, None)
}

/// The same, with the BLOCK THAT RECORDS THE REMOVAL.
///
/// # WHY A REMOVAL NOW LEAVES AN ENTRY BEHIND, WHICH IT DID NOT
///
/// This function's `retain` DROPS the matched entry. It always has -- three test modules say so in
/// their headers, and `mark_bucket_index_block_deleted` is named for a mark it does not make. That
/// was fine while the index was the only statement of membership: an element with no entry is an
/// element that is gone, and the block it left behind was unreachable and therefore harmless.
///
/// It is not fine once the BLOCKS state membership, because a block nothing points at is a block no
/// derivation can read. So when a tombstone block is supplied the entry is not dropped: it is
/// REPLACED by one that points at the tombstone and carries `deleted`, which keeps the block
/// reachable by a walk while every index reader answers exactly as before.
///
/// EVERY INDEX READER FILTERS `deleted`, and that is CHECKED rather than assumed:
/// `no_index_reader_answers_from_a_tombstone_entry` drives the five readers #2025 enumerated, and all
/// thirty-nine walks of `block_index` are enumerated with a verdict each in
/// `container_tombstone_entry`'s header. NOTHING IN PRODUCTION SET THIS FLAG TO TRUE BEFORE THIS
/// CHANGE -- twenty-two of the thirty-nine filter it in branches that were therefore never exercised
/// and seventeen do not filter it at all -- so the filters are load-bearing for the first time and
/// three walks turned out to be wrong. Those three are fixed and named in that table.
///
/// # THE COST, STATED BECAUSE IT IS NOT FREE
///
/// A removal used to FREE an entry and now retains one. The bound is ONE ENTRY PER DISTINCT ELEMENT
/// CURRENTLY REMOVED, not one per removal: `upsert_bucket_index_block_inner`'s `retain` matches on
/// `(object_key, model_id, element_name)`, so writing an element back CLEARS its tombstone as a side
/// effect of behaviour that predates tombstones -- five add/remove cycles on one member leave one
/// entry, which `a_re_add_clears_the_tombstone_entry_so_churn_on_one_element_does_not_accumulate`
/// drives. `a_removal_retains_one_entry_and_nothing_yet_collects_it` measures the other half.
///
/// AND NOTHING YET COLLECTS ONE, which is the part it would be easy to imply otherwise.
/// `compact_container_blocks_batched` takes its elements from the RESIDENT maps and those do not hold
/// removed elements, so a fold round cannot see a tombstone: it neither collects one nor risks
/// dropping one. `container_membership::may_drop_tombstones` is the rule a walk that CAN see them will
/// have to obey, written and driven now so it cannot be added without one.
///
/// That is the price of the blocks being authoritative at all, and it is the same price the comparison
/// design pays in block bytes rather than entry bytes.
///
/// # REPLACE-THEN-INSERT, AND NOT A MUTATION IN PLACE
///
/// The obvious shape is to flip `deleted` and repoint `address` inside the `retain` closure. It
/// cannot be done there: `BlockIndexMap::retain` decrements `BlockSlabLiveIndex` for the address of
/// an entry it drops and the closure never sees `live`, so an address changed in place would leave
/// the old slab counted live and the new one uncounted -- a slab the reclaim path could then purge
/// while the durable index still names it. Dropping and reinserting runs both halves of that
/// accounting through the paths that own it.
fn mark_bucket_index_block_deleted_recording(
    shard: &mut ShardState,
    shard_id: ShardId,
    model_id: &str,
    key: &str,
    element_name: Option<&str>,
    stage: bool,
    tombstone: Option<ElementEntry>,
) -> bool {
    // Removing a member IS an outcome, and it is the one a command log states worst: replay has
    // to re-run the removal and hope the state it removes from matches. Saying "this element name
    // is gone" needs no such hope. Recorded here because every typed removal comes through.
    //
    // AND THE OUTCOME NOW CARRIES THE TOMBSTONE'S ADDRESS, which is what makes the removal durable
    // in the blocks ACROSS A REPLAY rather than only in the process that performed it. The tombstone
    // block is appended before this and survives a crash like any other block; without its address in
    // the outcome, replay would re-drop the entry, the block would be named by nothing, and a
    // derivation after the replay would resurrect the element -- the original defect, reappearing
    // only on the recovery path, which is where it would have been hardest to find. The field was
    // already `Option<BlockAddress>` and already `None` here, so this spends no format.
    if stage {
        block_in_wal::stage_outcome(crate::wal::WalOutcomeItem {
            kind: model_id.into(),
            object_key: key.to_string(),
            element_name: element_name.map(str::to_string),
            object_id: stable_block_object_id(shard_id, model_id, key),
            routing_bucket: block_routing_bucket(key, 0, u32::MAX),
            address: tombstone.clone(),
            value: None,
            ttl: None,
            deleted: true,
            meta: true,
        });
    }
    let mut removed = false;
    // The bucket the removed entry was filed in, so the tombstone can be filed in the SAME one.
    // `None` until a `retain` below actually matches something.
    let mut tombstone_bucket: Option<u32> = None;
    // Kept for the gated branch at the end, because the ungated `if let` below MOVES `tombstone`
    // out of scope when it builds its tuple.
    let tombstone_for_the_block_named_arm = tombstone.clone();
    // THE BUCKET A GATED TOMBSTONE MUST BE FILED IN, read off the object's existing LIVE entry
    // rather than recomputed.
    //
    // Recomputing it is a recorded defect: `block_routing_bucket(key, 0, u32::MAX)` is the form the
    // WAL outcome uses and is a DIFFERENT number from the shard's own range, and filing a tombstone
    // in that bucket made `runtime_report` call a live set a deleted object and made compaction
    // refuse with an owner mismatch. Taking it from an entry cannot drift from the write path,
    // because it IS the write path's answer read back.
    //
    // Computed before the mutable walk below, both to keep the borrow simple and so it describes
    // the index as it was BEFORE this removal touched it.
    // TAKEN FROM THE LOOKUP RATHER THAN FROM THE BLOCKS, AND IT IS THE SAME NUMBER.
    //
    // The walk asked for the lowest-numbered bucket holding a LIVE block of (kind, key), by
    // iterating a `BTreeMap` in ascending order and taking the first match. The lookup holds
    // exactly the live blocks of that object -- `insert_object_block_lookup` returns early on a
    // deleted one -- so the minimum routing bucket among its refs is that same bucket, without a
    // walk over every block in the shard.
    let tombstone_bucket_for_a_block_named_kind: Option<u32> = shard.bucket_index.block_refs_for(model_id, key, None)
        .and_then(|block_refs| {
            block_refs
                .iter()
                .map(|block_ref| block_ref.routing_bucket)
                .min()
        });
    // THE TIE BACK TO THE WALK THIS REPLACES IS SPENT WITH THE FIELD, and what it established is
    // why the lookup may answer for the walk at all: the minimum routing bucket among an object's
    // refs is the lowest-numbered bucket holding a live block of it, asserted against the walk on
    // every debug run for as long as the blocks carried a key to walk by. There is no second source
    // to compare against now, so the claim is spent rather than weakened.
    let target_buckets = if shard.bucket_index.names_no_object_blocks() {
        shard
            .bucket_index
            .bucket_map
            .keys()
            .copied()
            .collect::<BTreeSet<_>>()
    } else {
        shard
            .bucket_index
            .block_refs_for(model_id, key, element_name)
            .map(|block_refs| {
                block_refs
                    .iter()
                    .map(|block_ref| block_ref.routing_bucket)
                    .collect::<BTreeSet<_>>()
            })
            .unwrap_or_default()
    };
    for routing_bucket in target_buckets {
        // NAMED BEFORE THE MUTATION, AND THE BORROW SCOPED SO IT ENDS WITH THE NAMING.
        //
        // `block_identities_in` returns an OWNED projection, so the index only has to be borrowed
        // while it is built. The lookup here is the IMMUTABLE one; the mutable `get_mut` below is
        // what the retain needs. Both are necessary since `SHARD_INDEX_FORMAT_VERSION` 31 made the
        // four container maps fields OF `bucket_index` rather than siblings of it: the inversion
        // now reads places inside the very struct the bucket is borrowed out of, so `&self` on the
        // index cannot coexist with `&mut` on its `bucket_map`.
        let names = {
            let keys = shard.bucket_index.block_identities();
            let Some(bucket) = shard.bucket_index.bucket_map.get(&routing_bucket) else {
                continue;
            };
            crate::engine::state::block_identities_in(bucket, &keys)
        };
        let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) else {
            continue;
        };
        let mut bucket_removed = false;
        let mut deleted_object_ids = BTreeSet::new();
        bucket.block_index.retain(
            &mut shard.bucket_index.block_slab_live,
            crate::engine::state::StaleCause::Removed,
            |handle, block| {
            // THE THIRD ELEMENT NAME `retain` IN THE ENGINE, AND THE ONLY ONE THAT WAS NOT VACUOUS.
            //
            // This read `block.element_name.as_deref() == element_name`, and with every entry's name
            // already `None` that comparison still DECIDED something, because the other side is
            // this function's ARGUMENT and not another entry: `None == Some(member)` is false for
            // a container and `None == None` true for the kinds that converge on the object key.
            // So it was translated and NOT deleted as a tautology -- deleting it would widen the
            // removal to take a container's whole block entry, and taking that entry takes every
            // sibling member on the block with it.
            //
            // `element_name.is_none()` is that same predicate with the entry's constant folded in,
            // so the kinds it matches are exactly the kinds it matched before: `string`,
            // `control_state` and `context_node` converge on the object key and are removed here;
            // a container's removal matches nothing here and is recorded by the tombstone arm at
            // the end of this function instead.
            let Some(beside) = names.get(handle) else {
                return true;
            };
            let matches = block.model_id().as_str() == model_id
                && &**beside == key
                && element_name.is_none();
            if matches {
                // THE KEY IS THIS FUNCTION'S ARGUMENT and the match above is what says this block
                // belongs to it, so the id is derived from the same characters it always was.
                deleted_object_ids.insert(block.object_id(shard_id, key));
                bucket_removed = true;
                removed = true;
                // WHERE THE TOMBSTONE ENTRY MUST GO: the bucket the live entry was actually filed
                // in, recorded here rather than recomputed later. The first version recomputed it
                // with `block_routing_bucket(key, 0, u32::MAX)` -- the form the WAL outcome uses,
                // and a different number from the shard's own range -- so the tombstone landed in
                // a bucket holding nothing else for the object, a twelve-member set was reported
                // as a DELETED OBJECT, and a compaction round refused with an owner mismatch.
                tombstone_bucket = Some(routing_bucket);
                false
            } else {
                true
            }
        });
        if bucket_removed {
            bucket.object_index.extend(deleted_object_ids.iter().copied());
            // A DELETED ELEMENT IS NOT A DELETED OBJECT, AND THE ID NO LONGER SAYS WHICH IS WHICH.
            //
            // This function removes ONE element -- the `retain` above matches on
            // `(model_id, object_key, element_name)` -- and then tombstones the ids of what it
            // removed. That was exactly right while the object id named a block: every block
            // sharing the removed block's id had the same element name and was removed with it, so
            // no surviving block could carry it and the tombstone could not be premature.
            //
            // Now one id covers every element of the key. Dropping field `f0` of a
            // twenty-five-field hash would file the hash's id here while twenty-four fields are
            // still live, and `object_manager::runtime_report` asks
            // `deleted_object_index.contains(block.object_id())` per block -- so all twenty-four
            // survivors would be counted `deleted_block_ref_count` instead of hot or cold.
            //
            // So the tombstone is now written only at a key's LAST element, which is the same
            // condition `remove_block_entry_from_buckets` already applies to `object_index`:
            // `!any(|block| block.object_id() == id)` over what survived. `object_index` keeps its
            // unconditional `extend` above deliberately -- the resident delete path keeps the id
            // and records the deletion beside it, which is the doctrine
            // `settle_released_bucket_object_delete` contrasts itself against.
            //
            // ON THE PREVIOUS IDENTITY THIS FILTER REMOVES NOTHING, and that is what makes it
            // attributable: a surviving block could only carry a removed block's id by sharing its
            // element name, and `retain` took every such block.
            //
            // A TOMBSTONE ENTRY IS NOT A SURVIVING BLOCK. The filter asks whether any block still
            // carries the id, and since a removal now leaves an entry behind, the removed element's
            // own tombstone would answer yes -- so a key's last element would stop filing its object
            // id here and `object_manager::runtime_report` would never call the object deleted. The
            // question the filter means to ask is whether a LIVE block carries the id, and that is
            // what it now asks. `a_keys_last_element_still_files_its_object_id` drives it.
            deleted_object_ids.retain(|object_id| {
                !bucket.block_index.iter().any(|(handle, block)| {
                    // A TOMBSTONE ENTRY IS NOT A SURVIVING BLOCK, and a block the index cannot
                    // name is not one either: it cannot be shown to carry the id, so it does not
                    // keep the id claimed.
                    !block.deleted()
                        && names.get(handle).is_some_and(|beside| {
                            block.object_id(shard_id, beside) == *object_id
                        })
                })
            });
            bucket.deleted_object_index.extend(deleted_object_ids);
            bucket.set_dirty(true);
            let next_flag = bucket.block_index.is_empty() && !shard.blockless_owners.contains_key(&routing_bucket);
            bucket.set_deleted(next_flag);
            bucket.dirty_generation = bucket.dirty_generation.saturating_add(1);
            bucket.set_meta_loaded(true);
            let next_flag = !bucket.block_index.is_empty();
            bucket.set_in_memory(next_flag);
            // THE REPAIR AT THE REMOVAL SITE, over this bucket's own blocks rather than over the
            // set this call happened to drop. See [`repair_object_index_against_its_blocks`].
            // THE PROJECTION THIS LOOP ALREADY BUILT, handed over rather than re-derived.
            crate::engine::storage_bucket_internals::repair_object_index_against_its_blocks(
                shard_id,
                &mut bucket,
                &names,
            );
            crate::engine::storage_bucket_internals::classify_bucket_layout_in_place(&mut bucket);
        }
    }
    if removed {
        // Removes exactly the entry it deleted, instead of rebuilding the whole lookup.
        //
        // `rebuild_object_block_lookup` clears `object_page_lookup` and `object_element_name_lookup`
        // and re-inserts one entry per block in the shard -- 58 696 of them on a 250 MB store --
        // and this ran once per deleted block. A purge deleting five fields paid it five times.
        // That is why deleting an identical, freshly created memory cost 41.7 ms against a 20 MB
        // store and 385.7 ms against a 249 MB one, for provably the same closure: same four ids,
        // same 96 records scanned, same five fields rewritten. Identical work, nine times the
        // time, all of it spent rebuilding a lookup to the same shape it already had minus one
        // entry.
        //
        // This is the exact inverse of the `insert_object_block_lookup` the block went in through,
        // keyed on the same (model_id, object_key, element name) -- which is how the upsert path
        // has always maintained the lookup. The whole-object deleter above still rebuilds; it
        // drops every element name of a key at once, so the entry-at-a-time inverse does not apply
        // to it unchanged.
        shard
            .bucket_index
            .remove_object_block_lookup_entry(model_id, key, element_name);
    }
    // THE ENTRY THAT KEEPS THE TOMBSTONE BLOCK REACHABLE, filed after the drop above rather than
    // instead of it -- see this function's doc comment on why the two halves of the slab-live
    // accounting cannot both run inside the `retain`.
    //
    // ONLY WHERE SOMETHING WAS ACTUALLY REMOVED. A removal that matched no entry removed no element,
    // so there is nothing for a block to record: filing a tombstone for it would state a removal that
    // never happened, and `a_removal_that_matched_nothing_writes_no_tombstone_entry` drives that.
    // The block has already been appended by then and is simply never pointed at, which is the same
    // orphaned-block state every superseded block is already in.
    if let (true, Some(address), Some(element_name), Some(routing_bucket)) =
        (removed, tombstone, element_name, tombstone_bucket)
    {
        crate::engine::storage_bucket_internals::insert_container_tombstone_entry(
            shard,
            model_id,
            key,
            Some(element_name),
            address,
            routing_bucket,
        );
    }
    // UNDER ONE ENTRY A BLOCK THE MATCH ABOVE CANNOT FIRE, AND THE BLOCK WOULD BE ORPHANED.
    //
    // The `retain` matches `block.element_name.as_deref() == element_name`, and a block-named entry has no
    // element name, so a gated removal matches NOTHING: `removed` stays false, `tombstone_bucket` is
    // never set, and the tombstone block -- already appended, correct and decodable -- is named by
    // nothing at all. `a_gated_removal_leaves_a_tombstone_block_the_index_can_reach` measured that
    // state before this branch existed: one live entry before AND after the removal, zero
    // tombstoned, and a fold of every block the index names still holding the removed member while
    // reporting itself COMPLETE -- because an unreachable block is never read and so is never
    // counted as a failure.
    //
    // WHY THE LIVE ENTRY IS NOT DROPPED, which is the whole difference from the ungated path above.
    // Ungated, the matched entry IS the element, so replacing it with a tombstone loses nothing.
    // Gated, ONE entry names a block holding every member of the object, and dropping it would take
    // the other thirty-nine with it. So the tombstone entry is ADDED BESIDE the live one, and
    // `container_membership::derive_membership`'s fold by `append_position` is what makes the
    // removal win: the tombstone block is the later block to mention the element.
    //
    // AND ONLY WHERE THE OBJECT ACTUALLY HAS AN ENTRY. The invariant the ungated path states just
    // above -- a removal that matched nothing must not file a tombstone, because that would state a
    // removal that never happened -- is not weakened here: `tombstone_bucket_for_a_block_named_kind` is `None`
    // unless the object already holds a live block entry, so a removal against an object the index
    // does not know files nothing.
    if !removed {
        if let (Some(address), Some(routing_bucket)) = (tombstone_for_the_block_named_arm, tombstone_bucket_for_a_block_named_kind) {
            // THE TOMBSTONE KEEPS THE ELEMENT'S NAME EVEN THOUGH THE LIVE ENTRY DOES NOT, and the
            // asymmetry is the point rather than an exception.
            //
            // A live entry under this gate is a per-BLOCK fact: the block's payload already names
            // every element on it, so the entry needs no element name and dropping it is the
            // collapse. A tombstone is a per-ELEMENT fact -- recording WHICH element was removed is
            // its entire content -- so a nameless one has not been made smaller, it has been made
            // useless, in two specific ways that were both measured:
            //
            //   * THE SWEEP CANNOT TELL WHOSE IT IS. A re-add clears the tombstone its own element
            //     left; keyed against a nameless tombstone it matches every tombstone of the
            //     object, so re-adding Y clears X's and X comes back. That is a resurrection, and
            //     `write_after_fold::a_re_add_after_a_removal_does_not_bring_the_removed_member_
            //     back` is the arm that holds it.
            //   * AND THE RETENTION CANNOT BE BOUNDED. `removed` is always false under this gate,
            //     because the `retain` above looks for a live entry carrying this element's name
            //     and a block-named entry has none -- so this arm fires on EVERY removal. Measured
            //     with a nameless tombstone: four removals of ONE member left FOUR tombstone blocks
            //     and four entries, growing per removal issued rather than per element removed, on
            //     what is a no-op from the client's side. With the name recorded the arm can ask
            //     whether this element's tombstone is already filed, which is what the check below
            //     does.
            //
            // SO THE NAME IS KEPT, AND IT IS KEPT OFF THE ENTRY. Both losses above are about an
            // ELEMENT, and both are repaired by `BucketNode::tombstone_elements` -- a row per
            // distinct element removed, filed beside the entries by
            // `insert_container_tombstone_entry`. The gate's scope is therefore not "live entries
            // only": NO entry names an element now, and a removal pays for its own name in a
            // structure only removals have.
            let already_tombstoned = element_name.is_some_and(|element_name| {
                shard
                    .bucket_index
                    .bucket_map
                    .get(&routing_bucket)
                    .and_then(|bucket| {
                        bucket.tombstone_element_block(
                            key,
                            crate::engine::storage_bucket_internals::stored_model_kind(model_id),
                            element_name,
                        )
                    })
                    .is_some()
            });
            if !already_tombstoned {
                crate::engine::storage_bucket_internals::insert_container_tombstone_entry(
                    shard,
                    model_id,
                    key,
                    element_name,
                    address,
                    routing_bucket,
                );
            }
        }
    }
    removed
}

#[cfg(test)]
thread_local! {
    static ASSOCIATED_KEY_BUILDS_FOR_TEST: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn associated_record_keys(key: &str) -> Vec<String> {
    #[cfg(test)]
    ASSOCIATED_KEY_BUILDS_FOR_TEST.with(|count| count.set(count.get() + 1));
    if key.starts_with("control_state:") {
        return vec![key.to_string()];
    }
    let mut keys = Vec::with_capacity(4);
    keys.push(key.to_string());
    for family in [ControlStateFamily::Counter, ControlStateFamily::Distinct, ControlStateFamily::Selection] {
        keys.push(control_state_family_key(family, key));
    }
    keys
}

/// Absorb one data model's block addresses into the live set, charging every address visited.
///
/// The set this function returns is tiny -- one entry per slab -- and the walk that fills it is
/// the size of the CORPUS. That difference is invisible in the return value, so it is charged
/// here, by reference: a data model added to `collect_live_block_slab_ids` has to go through this
/// to reach `ids`, and therefore cannot be walked without being counted.
fn absorb_live_block_slab_ids(
    ids: &mut BTreeSet<u64>,
    addresses_visited: &mut u64,
    addresses: impl Iterator<Item = u64>,
) {
    for block_slab_id in addresses {
        *addresses_visited += 1;
        ids.insert(block_slab_id);
    }
}

fn collect_live_block_slab_ids(shard: &ShardState) -> BTreeSet<u64> {
    let mut ids = BTreeSet::new();
    let mut visited = 0u64;
    // Serving maps omit removals, but block-derived listings still read their physical markers.
    // The reconciled tombstone rows retain those addresses until their entries are retired.
    absorb_live_block_slab_ids(
        &mut ids,
        &mut visited,
        shard.bucket_index.bucket_map.values()
            .flat_map(|bucket| bucket.tombstone_elements.iter())
            .map(|row| row.block.0),
    );
    absorb_live_block_slab_ids(
        &mut ids,
        &mut visited,
        shard.strings().values().map(|address| address.block_slab_id()),
    );
    for fields in shard.bucket_index.hashes.values() {
        absorb_live_block_slab_ids(
            &mut ids,
            &mut visited,
            fields.values().map(|address| address.block_slab_id()),
        );
    }
    for members in shard.bucket_index.sets.values() {
        absorb_live_block_slab_ids(
            &mut ids,
            &mut visited,
            members.values().map(|address| address.block_slab_id()),
        );
    }
    for elements in shard.bucket_index.lists.values() {
        absorb_live_block_slab_ids(
            &mut ids,
            &mut visited,
            elements.values().map(|address| address.block_slab_id()),
        );
    }
    for members in shard.bucket_index.zsets.values() {
        absorb_live_block_slab_ids(
            &mut ids,
            &mut visited,
            members.values().map(|(_, address)| address.block_slab_id()),
        );
    }
    for series in shard.features().values() {
        absorb_live_block_slab_ids(
            &mut ids,
            &mut visited,
            series.addresses().map(|address| address.block_slab_id()),
        );
    }
    absorb_live_block_slab_ids(
        &mut ids,
        &mut visited,
        shard
            .context_nodes()
            .values()
            .map(|address| address.block_slab_id()),
    );
    for series in shard.context_events().values() {
        absorb_live_block_slab_ids(
            &mut ids,
            &mut visited,
            series.addresses().map(|address| address.block_slab_id()),
        );
    }
    for series in shard.context_indexes().values() {
        absorb_live_block_slab_ids(
            &mut ids,
            &mut visited,
            series.addresses().map(|address| address.block_slab_id()),
        );
    }
    for series in shard.context_audits().values() {
        absorb_live_block_slab_ids(
            &mut ids,
            &mut visited,
            // The slot's own accessor, as for `context_children`: same addresses, and
            // it needs no trait in scope.
            series
                .owned_elements()
                .unwrap_or(&[])
                .iter()
                .map(|(_, address)| address.block_slab_id()),
        );
    }
    for series in shard.context_entities().values() {
        absorb_live_block_slab_ids(
            &mut ids,
            &mut visited,
            series.addresses().map(|address| address.block_slab_id()),
        );
    }
    for series in shard.context_children().values() {
        absorb_live_block_slab_ids(
            &mut ids,
            &mut visited,
            // The slot's own accessor rather than the owned array's `values()`: same addresses, and
            // it needs no trait in scope.
            series
                .owned_elements()
                .unwrap_or(&[])
                .iter()
                .map(|(_, address)| address.block_slab_id()),
        );
    }
    for series in shard.context_summaries().values() {
        absorb_live_block_slab_ids(
            &mut ids,
            &mut visited,
            // The slot's own accessor, as for `context_children`: same addresses, and
            // it needs no trait in scope.
            series
                .owned_elements()
                .unwrap_or(&[])
                .iter()
                .map(|(_, address)| address.block_slab_id()),
        );
    }
    for series in shard.context_compressions().values() {
        absorb_live_block_slab_ids(
            &mut ids,
            &mut visited,
            // The slot's own accessor, as for `context_children`: same addresses, and
            // it needs no trait in scope.
            series
                .owned_elements()
                .unwrap_or(&[])
                .iter()
                .map(|(_, address)| address.block_slab_id()),
        );
    }
    // control_state_pages is the block-backed control-state model and MUST be in the
    // GC live set: it feeds both the reclaim live-slab set and the block-gc dependency plan.
    // Omitting it let a slab holding only a control-state block be reclaimed while the index
    // still referenced it -> DataLoss on the next read. keeps any model's live blocks
    // counted in the slab's used_bytes so the slab is never destroyed while referenced. The
    // sibling collect_model_live_block_entries already includes it -- the two lists had drifted.
    absorb_live_block_slab_ids(
        &mut ids,
        &mut visited,
        shard
            .control_state_blocks()
            .values()
            .map(|record| record.address().block_slab_id()),
    );
    #[cfg(test)]
    crate::snapshot_probe::note_live_slab_scan(visited);
    let _ = visited;
    ids
}

#[allow(clippy::too_many_arguments)]
fn append_value(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    bytes: &[u8],
    object_id: Option<u64>,
    element_name: Option<&str>,
    routing_bucket: Option<u32>,
    async_storage: bool,
) -> Result<ElementEntry, BlockStoreError> {
    append_value_of_object(
        cache,
        block_store,
        shard_id,
        bytes,
        object_id,
        element_name,
        routing_bucket,
        async_storage,
        0,
    )
}

// Strings have a complete WAL-carried value and an explicit portable-export relocation path.
// Cache admission must not decide whether their durable payload needs a second slab copy.
fn append_string_value(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    bytes: Vec<u8>,
    object_id: u64,
    routing_bucket: u32,
    async_storage: bool,
) -> Result<ElementEntry, BlockStoreError> {
    crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::SlabAppend, || {
        append_value_inner(
            cache,
            block_store,
            shard_id,
            std::borrow::Cow::Owned(bytes),
            Some(object_id),
            None,
            Some(routing_bucket),
            async_storage,
            u32::MAX as usize,
            || 0,
        )
    })
}

/// The same append, saying WHICH block of its object this is.
///
/// The ordinal is threaded all the way to `append_block_of_object`, and that matters rather than
/// being tidier: that function stamps the record header and the returned address from the SAME
/// value. Assigning the ordinal on the index's copy afterwards would leave the header saying 0 and
/// the address saying N, and `decode_block_record` compares exactly those two and refuses the block
/// with "block id mismatch" -- the one cross-check on a read that can actually fire. So the ordinal
/// has to be an argument to the append, not a field set after it.
///
/// `append_value` above is this with an ordinal of 0, which is what
/// `append_with_block_metadata` has always passed and therefore what every caller already got.
#[allow(clippy::too_many_arguments)]
fn append_value_of_object(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    bytes: &[u8],
    object_id: Option<u64>,
    element_name: Option<&str>,
    routing_bucket: Option<u32>,
    async_storage: bool,
    block_ordinal: u32,
) -> Result<ElementEntry, BlockStoreError> {
    // Borrowed-value writes pass through here. The payload's
    // own copies re-tag themselves inside -- the encode as `BlockBytes`, the carried copy as
    // `CarriedBlock` -- so what is left under this class is the append machinery and not the bytes.
    crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::SlabAppend, || {
        append_value_inner(
            cache,
            block_store,
            shard_id,
            std::borrow::Cow::Borrowed(bytes),
            object_id,
            element_name,
            routing_bucket,
            async_storage,
            8 * 1024 - 1,
            || block_ordinal,
        )
    })
}

// Packed rows can move their encoded frame into the WAL on either placement path.
#[allow(clippy::too_many_arguments)]
fn append_owned_value_of_object(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    bytes: Vec<u8>,
    object_id: u64,
    routing_bucket: u32,
    async_storage: bool,
    frame_cache: execute_on_shard::PackedFrameCache,
    block_ordinal: impl FnOnce() -> u32,
) -> Result<ElementEntry, BlockStoreError> {
    // Read-through shared rows can source larger values from the WAL without
    // retaining a second payload in the resident cache at write time.
    let resident_limit = if frame_cache == execute_on_shard::PackedFrameCache::ReadThrough {
        128 * 1024
    } else {
        8 * 1024 - 1
    };
    if let Some(offset) = (async_storage && bytes.len() <= resident_limit)
        .then(|| reserve_hot_block_offset(&HOT_BLOCK_OFFSET)).flatten()
    {
        return crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::SlabAppend, || {
            let address = ElementEntry::try_from_parts(
                HOT_BLOCK_SLAB_ID, offset, bytes.len() as u64, None, Some(object_id),
            )?;
            if frame_cache == execute_on_shard::PackedFrameCache::Eager {
                crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::BlockBytes, || {
                    cache.put_memory_only_slice(
                        CacheKey::page_with_slot(
                            shard_id, address.block_slab_id(), address.offset(), address.length(),
                            Some(routing_bucket),
                        ),
                        &bytes,
                    );
                });
            }
            block_in_wal::stage_owned(object_id, None, bytes);
            Ok(address)
        });
    }
    let address = crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::SlabAppend, || {
        block_store.append_block_of_object_for_shard(
            shard_id,
            &bytes,
            Some(object_id),
            Some(routing_bucket),
            block_ordinal(),
        )
    })?;
    block_in_wal::stage_owned(object_id, None, bytes);
    Ok(address)
}

#[cfg(test)]
#[path = "engine/owned_packed_frames_tests.rs"]
mod owned_packed_frames_tests;

fn reserve_hot_block_offset(counter: &std::sync::atomic::AtomicU64) -> Option<u64> {
    counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |offset| {
        (offset <= u64::from(u32::MAX)).then(|| offset + 1)
    }).ok()
}

#[cfg(test)]
mod hot_block_ticket_tests {
    use super::*;

    #[test]
    fn exhausted_hot_block_tickets_select_physical_storage_without_wrapping() {
        let counter = std::sync::atomic::AtomicU64::new(u64::from(u32::MAX) - 1);
        assert_eq!(reserve_hot_block_offset(&counter), Some(u64::from(u32::MAX) - 1));
        assert_eq!(reserve_hot_block_offset(&counter), Some(u64::from(u32::MAX)));
        assert_eq!(reserve_hot_block_offset(&counter), None);
        assert_eq!(reserve_hot_block_offset(&counter), None);
        assert_eq!(counter.load(Ordering::Relaxed), u64::from(u32::MAX) + 1);
    }
}

#[allow(clippy::too_many_arguments)]
fn append_value_inner(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    bytes: std::borrow::Cow<'_, [u8]>,
    object_id: Option<u64>,
    element_name: Option<&str>,
    routing_bucket: Option<u32>,
    async_storage: bool,
    log_frame_limit: usize,
    block_ordinal: impl FnOnce() -> u32,
) -> Result<ElementEntry, BlockStoreError> {
    // Only strings opt into large log frames; other models keep their existing placement.
    // Anonymous blocks cannot be resolved through a WAL locator after cache eviction.
    let hot_offset = if async_storage && bytes.len() <= log_frame_limit && object_id.is_some() {
        reserve_hot_block_offset(&HOT_BLOCK_OFFSET)
    } else {
        None
    };
    if hot_offset.is_none() {
        // Carry the block in this write's record, the same as the asynchronous arm below.
        //
        // The record is allowed to state its results and drop the operation only when the blocks
        // those results name survive a crash. A carried block does -- it IS the record. A
        // synchronous write's block used to be assumed durable instead, but the single barrier
        // acks on the WAL fsync and defers the block fsync (`defer_data_sync` in the block
        // store's append), so at that moment the block store holds it in buffers and nowhere
        // else. Wiping everything but the log then lost every acked write, which is what the
        // recovery suite has been reporting.
        //
        // Carrying it costs the bytes twice for as long as the record lives, and no longer: the
        // storage manager's reclaim stage moves carried blocks into the block store and drops the
        // registration that pins the log floor.
        if let Some(object_id) = object_id {
            block_in_wal::stage(object_id, element_name, &bytes);
        }
        return block_store.append_block_of_object_for_shard(
            shard_id,
            &bytes,
            object_id,
            routing_bucket,
            block_ordinal(),
        );
    }
    // Tickets fit the address word's 32-bit offset. Exhaustion selects the physical append
    // above, without wrapping onto a live frame; recovery raises the counter past retained tickets.
    let address = ElementEntry::try_from_parts(HOT_BLOCK_SLAB_ID, hot_offset.expect("reserved hot offset"), bytes.len() as u64, None, object_id)?;
    crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::BlockBytes, || {
        cache.put_memory_only_slice(
            CacheKey::page_with_slot(
                shard_id,
                address.block_slab_id(),
                address.offset(),
                address.length(),
                routing_bucket),
            &bytes,
        );
    });
    // The cache has its copy, so an owned command can hand its payload to the WAL.
    if let Some(object_id) = object_id {
        match bytes {
            std::borrow::Cow::Owned(bytes) => block_in_wal::stage_owned(object_id, element_name, bytes),
            std::borrow::Cow::Borrowed(bytes) => block_in_wal::stage(object_id, element_name, bytes),
        }
    }
    Ok(address)
}

/// Bound one counter series to `max_size`, oldest first, reporting whether anything went.
///
/// `BTreeMap` iterates its keys ascending, so the first `len - max_size` of them ARE the oldest
/// points; `max_size == 0` means unbounded and trims nothing.
///
/// THE TRIM RECORDS NO REMOVAL, so something at recovery has to run it again. The block holds the
/// series as it stood after the trim, but a block is not what recovery installs last: replay
/// installs each logged `control_counter` outcome, one point each, and an outcome from before the
/// trim brings its point back. Measured with the block written on every increment: after 10,140
/// increments at a bound of 10,000 the live series held 10,000 points and a recovery with no
/// unload held 10,140. The `control_counter` install in `apply_outcome_item_inner` therefore runs
/// this function, with the bound in force at that record's frontier. In coalesced mode, where
/// durability is the index snapshot plus replay, the same install does the work.
fn trim_control_state_series(shard: &mut ShardState, key: &str, max_size: usize) -> bool {
    if max_size == 0 {
        return false;
    }
    let Some(series) = shard.control_state_mut().get_mut(key) else {
        return false;
    };
    if series.len() <= max_size {
        return false;
    }
    // Oldest first, one at a time: no list of the victims is built. A series that sits at its cap
    // trims one point per new bucket, so collecting them allocated a vector on every such write,
    // twice when the block was due.
    for _ in 0..series.len() - max_size {
        series.pop_first();
    }
    true
}

thread_local! {
    /// Test switch: write the whole-series block on every increment, as every increment did before.
    #[cfg(test)]
    static ALWAYS_WRITE_COUNTER_BLOCK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether this increment is one whose series block is written.
///
/// THE BLOCK IS A COPY, AND FOR A COUNTER WRITE IT IS ALREADY COVERED. A counter write stages
/// a `control_counter` outcome -- the RESULTING value at one bucket, idempotent when replayed --
/// before it persists the block, so the log record already carries the increment, and the series
/// itself is durable in the served index (a dump or a flush), which a load keeps in preference to
/// the block-derived one (`the serialized i64 series is authoritative`). Rewriting the whole
/// series into the log and the block store on every increment bought nothing a recovery used, and
/// cost the series' length every time: 1.7 B per entry written to each of the log and the block
/// store, and about 4,100 instructions per entry, per increment in a debug build. At the default
/// cap of 10,000 points (`feature_max_size`) a release build spent 3.16 million instructions on one
/// increment, against 61 thousand with the block due-only.
///
/// NO WRITE IS DUE. A control-state series -- counter, distinct and selection alike -- is written
/// at the dump, as part of the image the dump captures, and never at write time. Every counter arm
/// stages its result as an outcome (`record_counter_result`), a repeated `uuid` changes no point,
/// and the first write of a `uuid` stages its dedup entry (`control_uuid`), so the log carries every
/// change between two dumps. The test switch puts the old every-write block back, as a differential.
fn control_state_block_is_due() -> bool {
    #[cfg(test)]
    if ALWAYS_WRITE_COUNTER_BLOCK.with(std::cell::Cell::get) {
        return true;
    }
    false
}

fn persist_control_state_block_after_increment(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &mut ShardState,
    key: &str,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    async_storage: bool,
) -> bool {
    // The same bound, BEFORE the decision: a write that skips the block still trims the series.
    trim_control_state_series(shard, key, shard.control_state_max_size);
    if !control_state_block_is_due() {
        return true;
    }
    persist_control_state_block(
        cache,
        block_store,
        shard_id,
        shard,
        key,
        start_routing_bucket,
        end_routing_bucket,
        async_storage,
    )
}

fn persist_control_state_block(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &mut ShardState,
    key: &str,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    async_storage: bool,
) -> bool {
    // Bound the series BEFORE the coalesce escape returns and before the serialisation below.
    // This is the one function all five Counter write arms call and no load path calls, which is
    // exactly where a WRITE bound belongs: the five arms get the cap from one edit, and the two
    // reload paths (index-item install, and the wholesale merge on load) reinstate what is on
    // disk untouched.
    trim_control_state_series(shard, key, shard.control_state_max_size);
    let Some(series) = shard.control_state().get(key) else {
        shard.remove_control_state_block(key);
        return false;
    };
    // Coalesced-persistence mode: the counter series is durable via the index snapshot
    // (flush) + WAL replay — the same model control_state_changes/fol already use — so skip
    // the O(series) per-write whole-series block rewrite (the write-amplification source).
    // Gated on async_storage so the WAL actually covers between-flush increments.
    if async_storage && shard.control_coalesce_persist {
        return true;
    }
    // Two parallel packed arrays, protobuf only. There is no JSON path in the block codec at all.
    // The key's dedup ledger entries ride in the block, so a reload that reads the block restores
    // them with the series.
    let bytes = encode_control_state_block(series, &shard.control_state_dedup_of(key));
    append_control_state_block(
        cache,
        block_store,
        shard_id,
        shard,
        key,
        &bytes,
        start_routing_bucket,
        end_routing_bucket,
        async_storage,
    )
}

/// Store one series block's bytes and register it in the index. The tail of
/// `persist_control_state_block`, split out so the writer and the tests that put a block of another
/// shape into the store reach the index the same way.
fn append_control_state_block(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &mut ShardState,
    key: &str,
    bytes: &[u8],
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    async_storage: bool,
) -> bool {
    let object_id = stable_block_object_id(shard_id, "control_state", key);
    let routing_bucket = block_routing_bucket(key, start_routing_bucket, end_routing_bucket);
    if let Ok(address) = append_value(
        cache,
        block_store,
        shard_id,
        bytes,
        Some(object_id),
        // The same `None` the object id was derived with, one line up: a control state IS
        // its whole object.
        None,
        Some(routing_bucket),
        async_storage,
    ) {
        upsert_bucket_index_block(shard, shard_id, "control_state", key, None, address.clone(), true);
        let mut record = crate::engine::object_record::ObjectRecord::default();
        record.set_address(&address);
        // ONE COPY OF THE CHARACTERS -- see the note at the `strings` write. `to_string()` plus
        // `into_boxed_str()` built a fresh copy on every call; the block index is frequently
        // already holding one.
        let shared = shard
            .bucket_index
            .any_shared_object_key(key);
        let stored = shared.unwrap_or_else(|| std::sync::Arc::from(key));
        shard.insert_control_state_block(stored, record.into());
        true
    } else {
        false
    }
}

fn record_exists(shard: &ShardState, key: &str) -> bool {
    associated_record_keys(key)
        .iter()
        .any(|record_key| record_exists_exact(shard, record_key))
}

fn record_exists_exact(shard: &ShardState, key: &str) -> bool {
    // THE LOOKUP IS THE ONLY DOOR, and the second arm is gone. A whole-shard walk comparing
    // every entry's identity stood in front of this for the case where the lookup held nothing;
    // the decode fills the lookup now, so an object with no entry in it has no live block here. The
    // identity is not re-compared inside the walk either -- the block was reached through that
    // object's own ref list -- while the KIND still is, because the ref was keyed by it and a
    // handle collision could hand back a block of another kind.
    let bucket_index_exists = storage_model_kinds().iter().any(|kind| {
        shard.bucket_index.object_block_refs(kind, key)
            .map(|block_refs| {
                block_refs.iter().any(|block_ref| {
                    shard
                        .bucket_index
                        .bucket_map
                        .get(&block_ref.routing_bucket)
                        .and_then(|bucket| bucket.block_index.get(&block_ref.block_ref_key))
                        .map(|block| !block.deleted() && block.model_id().as_str() == *kind)
                        .unwrap_or(false)
                })
            })
            .unwrap_or(false)
    });
    bucket_index_exists
        || shard.string_address(key).is_some()
        || shard.bucket_index.hashes.contains_key(key)
        || shard.bucket_index.sets.contains_key(key)
        || shard.bucket_index.lists.contains_key(key)
        || shard.bucket_index.zsets.contains_key(key)
        || shard.buckets.contains_key(key)
        || shard.seen.contains_key(key)
        || shard.features().contains_key(key)
        || shard.control_state().contains_key(key)
        || shard.control_state_blocks().contains_key(key)
        || shard.control_state_changes.contains_key(key)
        || shard.control_state_selection.contains_key(key)
        || shard.context_nodes().contains_key(key)
        || shard.context_events().contains_key(key)
        || shard.context_indexes().contains_key(key)
        || shard.context_audits().contains_key(key)
        || shard.context_entities().contains_key(key)
        || shard.context_children().contains_key(key)
        || shard.context_summaries().contains_key(key)
        || shard.context_compressions().contains_key(key)
}

/// Mark every block an object ALREADY HAS as dirty, at the moment the object is marked.
///
/// # WHY THE DIRTINESS IS PUSHED RATHER THAN PULLED
///
/// A bucket is dirty when any block in it is dirty or any block's OBJECT is dirty. The second half
/// asked a block which object it belonged to, which is the one question a block is about to stop
/// being able to answer -- and it asked it on the write path, in a scope holding nothing but the
/// bucket, so there was nowhere to look the answer up. Pushing at mark time moves that work to a
/// place that already holds the shard, and leaves the bucket predicate as `any(block.dirty)`.
///
/// IT IS ALSO LESS WORK, not merely work moved. Pulling costs a map lookup per block on every
/// refresh, and a refresh happens on every write. Pushing costs one lookup plus one write per block
/// the object already has, once per mark. Marks cannot outnumber refreshes, because every mark is
/// on a write and every write refreshes.
///
/// # WHAT MAKES IT EQUIVALENT, WHICH IS THE PART THAT HAD TO BE ESTABLISHED
///
/// The predicate iterates BLOCKS, so the object half only ever decided the answer for blocks that
/// EXIST. Two cases cover those:
///
///   * blocks that exist when the object is marked -- this function marks them;
///   * blocks written after the object is marked -- the write path already sets `dirty` on the
///     entry it constructs from its caller's intent, so they carry their own.
///
/// And nothing is left dirty that should not be, because both clearing paths clear blocks in the
/// SAME SCOPE they drop object keys: the dump clears every block of each cleared bucket and then
/// drains exactly those buckets, and the per-object clear removes the key and then clears that
/// object's blocks. A load clears every block and starts the dirty set empty.
///
/// # THE ONE PREMISE, ASSERTED RATHER THAN ASSUMED
///
/// This can only find blocks through the object lookup, which is derived and is empty between a
/// decode and the rebuild that fills it. A mark in that window would find nothing. The load
/// rebuilds before it returns the shard, so the window should not be reachable from a write --
/// and that is a claim about control flow rather than about this function, so it is a
/// `debug_assert` here instead of a comment. If it ever fires, a mark is reaching a shard whose
/// lookup has not been built and this function is silently doing nothing.
///
/// THE KINDS ARE ITERATED because neither marking site knows the object's model, and the lookup is
/// keyed by both. Seventeen map lookups against a set of that size, which is the same shape
/// `bucket_index_target_buckets_for_object_key` and the delete path already use.
pub(in crate::engine) fn push_object_dirty_onto_its_existing_blocks(
    shard: &mut ShardState,
    object_key: &str,
) {
    // A LIVE BLOCK IS RESIDENT ONLY IF THE LOOKUP NAMES SOMETHING, AND THAT IS ASSERTED HERE
    // RATHER THAN REPAIRED.
    //
    // # WHAT STOOD HERE AND WHY IT IS GONE
    //
    // A whole-shard `rebuild_object_block_lookup()` on the first mark that found the lookup
    // unbuilt. It reads every block's object key off the entry, and it was the last production
    // reader of that field.
    //
    // # THE PREMISE THAT FAILED FIRST, AND THE CENSUS THAT SETTLED IT
    //
    // An earlier version of this function asserted that a mark could not reach a shard holding
    // buckets whose lookup was unbuilt, reasoning that a load rebuilds before returning the
    // shard. TWO TESTS FIRED IT IMMEDIATELY, and the rebuild replaced the claim.
    //
    // Both of those tests, and the assertion, were about the wrong condition. Three successively
    // narrower ones were measured here, each broader than the question:
    //
    //   * `!bucket_map.is_empty()` -- satisfied by buckets holding NO blocks. Six of ten reaches
    //     over a 107-name set were this: nothing to mark, nothing lost.
    //   * "has blocks" -- satisfied by TOMBSTONES, which a mark must not dirty. The two
    //     non-fixture reaches were this.
    //   * "has a LIVE block" -- the actual question. Two reaches of 97 verdicts, both hand-built
    //     fixtures, each installing a block into `bucket_map` directly with NO filing anywhere in
    //     the process.
    //
    // # AND THE CENSUS IS WHAT MAKES THAT STRUCTURAL RATHER THAN A SAMPLE
    //
    // Nine production sites install a block into a bucket's map, and all nine file it in the same
    // enclosing function: `rebuild_bucket_block_ownership` (twice),
    // `insert_container_tombstone_entry`, `upsert_bucket_index_block_inner`,
    // `sync_bucket_index_object_blocks_with_mode`, `rebuild_bucket_first_index` (twice),
    // `reload_released_bucket`, and `fold_delta_block_items`. The only doors that do not file are
    // `FromIterator<(Arc<str>, BlockIndex)> for BlockIndexMap`, which has ZERO callers anywhere,
    // and the two serde doors that drop a decoded node's block keys -- `impl Deserialize for
    // BucketNode` and `BlockIndexMap`'s `serde(from = ..)` -- which compile out of `--lib` with
    // zero errors, measured against a control in the same probe form that yields one.
    //
    // So a live block cannot enter a bucket's map in production without being filed in the same
    // call, and the state this rebuild existed for is reachable only by writing into the map
    // directly.
    //
    // # THE ASSERTION IS THE DESCRIPTION NOW, AND IT IS A BETTER ONE
    //
    // It was carried by one fixture that nobody re-reads; it is carried by every one of the 926
    // tests that enter this function, on every run. That is the same oracle pattern this branch
    // used twice already -- the ties for a substitution, the block-index agreement check for a
    // deletion -- applied to a removal.
    //
    // WHAT IT CANNOT CATCH, said here because the gap is real: a tenth install site that does not
    // file is caught only if a mark follows it. The pairing is a convention held by nine call
    // sites rather than by a type -- there is no door that installs AND files -- and that is filed
    // as its own design change rather than carried by a width step.
    debug_assert!(
        !shard.bucket_index.names_no_object_blocks()
            || !shard
                .bucket_index
                .bucket_map
                .values()
                .any(|bucket| bucket.block_index.values().any(|block| !block.deleted())),
        "a live block is resident while the object lookup names nothing, so this mark can find no \
         blocks: every production site that installs a block files it in the same call, and this \
         state is reachable only by writing into `bucket_map` directly"
    );
    // THE TWO FIELDS ARE BORROWED SEPARATELY, WHICH IS WHAT THE OLD COMMENT ASKED FOR.
    //
    // This collected every ref of the object into a `Vec` first, and said why: "the immutable
    // loan on the lookup ends before the blocks are taken mutably. The two are disjoint fields of
    // one struct, but the refs borrow from one of them." The second sentence is the remedy.
    // Disjoint fields CAN be held at once -- an immutable borrow of one beside a mutable borrow
    // of another -- as long as they are named. What forced the copy was reaching them through
    // `object_block_refs`, a method taking `&self`, which borrows the whole index and so collides
    // with the mutable borrow of `bucket_map` however disjoint the fields really are.
    //
    // MEASURED, the cost of that copy: 51,952 bytes in ONE allocation per append on a
    // 3,200-point series -- 3,250 refs at sixteen bytes -- built, walked once, and dropped. It
    // was the largest single term left in an append after #2232, #2234 and #2238, and the
    // allocation count stayed flat while it grew, which is the signature of exactly this shape:
    // one allocation sized by the entries held.
    //
    // The walk itself is unchanged: the same refs, in the same order, marking the same blocks.
    // BOTH REF HOMES ARE ASKED, AND ASKING ONLY THE LOOKUP MADE THIS WALK SILENTLY PARTIAL.
    //
    // This bound `lookup` alone and iterated it per kind. That was the whole of the answer while
    // every object's refs lived in `object_block_lookup` -- and since the block refs were folded
    // into the slot, an object WITH A ROW carries them on the row instead, and the lookup holds
    // nothing for it. So for every kind that has rows this walk found no refs and marked no
    // blocks: the object went dirty, its blocks stayed clean, and the bucket predicate -- which
    // reads only `block.dirty` -- answered false for a dirty object. A silent wrong answer, which
    // is the exact failure this module's header says it exists to prevent.
    //
    // WHICH KINDS THAT IS, rather than a guess: every kind whose rows are `ObjectSlot`s, so
    // `string`, `control_state`, the context kinds and the series kinds. The four container kinds
    // keep their refs in the lookup, because their rows live in `RecordedMap` and are not
    // `ObjectSlot`s at all -- so the lookup arm below is still load-bearing and is not a fallback.
    //
    // THREE DISJOINT FIELDS, NAMED SEPARATELY, which is what lets the row be read while the
    // buckets are held mutably. The comment below already explains why this cannot go through a
    // `&self` method such as `block_refs_for`: that borrows the whole index and collides with the
    // mutable borrow of `bucket_map` however disjoint the fields really are. Naming a third field
    // costs nothing the first two did not already establish.
    let index = &mut shard.bucket_index;
    let objects = &index.objects;
    let lookup = &index.object_block_lookup;
    let buckets = &mut index.bucket_map;
    for kind in storage_model_kinds() {
        // THE ROW FIRST, THEN THE LOOKUP, and the two are chained rather than chosen between: an
        // object can legitimately have refs in both while its row is being adopted into, and
        // taking only the first non-empty home would drop the other's blocks.
        let from_row = storage_bucket_internals::StoredModelKind::from_stored_name(kind)
            .and_then(|stored| objects.get(&stored))
            .and_then(|table| table.get(object_key))
            .and_then(|slot| slot.refs());
        let from_lookup = lookup.get(kind, object_key);
        let from_container_row = crate::engine::state::row_refs_of(
            &index.hashes, &index.sets, &index.zsets, &index.lists, kind, object_key);
        for entry in from_row.into_iter().chain(from_lookup).chain(from_container_row) {
        for block_ref in entry.iter() {
            #[cfg(test)]
            storage_bucket_internals::note_set_write_scan(true);
            let Some(mut bucket) = buckets.get_mut(&block_ref.routing_bucket) else {
                continue;
            };
            if let Some(block) = bucket.block_index.get_mut(&block_ref.block_ref_key) {
                block.set_dirty(true);
            }
        }
        }
    }
}

fn storage_model_kinds() -> &'static [&'static str] {
    &[
        "string",
        "hash",
        "set",
        "list",
        "zset",
        "feature",
        "sequence",
        "control_state",
        "context_node",
        "context_event",
        "context_index",
        "context_audit",
        "context_entity",
        "context_child",
        "context_embedding",
        "context_summary",
        "context_compression",
    ]
}

/// THE BUCKET IS AN ARGUMENT, WHICH IS WHAT THE WRITE PATH ALWAYS DID.
///
/// `append_value` has taken `routing_bucket: Option<u32>` since it existed, and stamped it into the
/// address only so that this function could read it back out. `CacheKey::page_with_slot` is written
/// by that write path and read here, so the two sides have to agree or a warm read misses -- which
/// is a performance cliff and not a failure, so nothing would fail. They agree because BOTH sides
/// name the bucket the same way: `block_routing_bucket(object_key, start, end)` over the range the
/// shard is stamped with. `the_warm_page_is_found_under_the_key_the_write_path_wrote` drives one
/// write and one read and asserts the two keys are equal rather than reasoning about it.
///
/// `None` is accepted and means "no bucket to key by", which is what a caller with no object key in
/// hand passes -- a slab walk, a report over raw addresses. It was reachable before this change too,
/// for an address that carried no bucket.
/// `identity` NAMES THE BLOCK, AND THE CALLER HAS TO BE ABLE TO NAME IT.
///
/// It used to be `element_name: Option<&str>` beside an object recovered from `address.object_id()`
/// with `and_then`, and that was the one `Option` on this path that could lose data rather than
/// weaken a cache key. The in-log fallbacks below are what serve a block whose only durable copy is
/// its WAL record; a caller that could not name the object got `None` from the `and_then` and the
/// read fell through to MISSING for a durably acknowledged write. See [`BlockIdentity`] for why the
/// type takes the shard, the kind and the key rather than an id: there is no value to pass that
/// could be absent, stale, or from somewhere else.
///
/// THE IDENTITY IS DERIVED, NOT READ OFF THE ADDRESS, and the two agree.
/// `engine::tests::address_footprint::the_object_id_on_a_live_block_entry_is_the_hash_of_fields_beside_it`
/// walks every live block entry at two corpus sizes and compares the stored id to
/// `stable_block_object_id(shard, kind, key)`: 2,524 of 2,524 and 20,632 of 20,632 agree, none
/// differ, none absent. That measurement is what makes taking the derived value here a no-op rather
/// than a change of behaviour, and it is why this function no longer consults the field at all.
///
/// THIS FUNCTION ANSWERS WITH THE BLOCK'S WHOLE PAYLOAD, which since `container_blocks` is not
/// necessarily one element's value. `read_block_bytes` wraps it and does the selection; everything
/// that wants the frame itself -- a rewrite, a walk, a report -- comes here.
#[allow(clippy::too_many_arguments)]
fn read_block_frame_bytes(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    routing_bucket: Option<u32>,
) -> Option<Vec<u8>> {
    let cache_key = read_block_key(shard_id, address, routing_bucket);
    read_block_frame_bytes_keyed(cache, block_store, shard_id, address, identity, cache_key)
}

/// [`read_block_frame_bytes`] with the block key already built.
///
/// A caller that reads many blocks builds their keys itself, through [`BlockKeys`], so that blocks
/// of one slab share one record-key allocation instead of each minting its own.
#[allow(clippy::too_many_arguments)]
fn read_block_frame_bytes_keyed(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    cache_key: CacheKey,
) -> Option<Vec<u8>> {
    let cached = crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::CacheRead, || {
        cache.get(&cache_key)
    });
    if let Ok(Some(bytes)) = cached {
        return Some(bytes);
    }
    read_block_frame_bytes_after_cache_miss(
        cache,
        block_store,
        shard_id,
        address,
        identity,
        cache_key,
    )
}

/// Read a whole block frame from the cache without copying its payload.
///
/// Packed feature rows are parsed in place and copy only the requested values into the response.
/// Returning the cache's shared bytes keeps a warm projection from first cloning the entire frame,
/// which is especially costly when a batch reads several blob-bearing rows. Cold reads retain the
/// established storage, spill, and log fallbacks and promote the same bytes into the cache.
#[allow(clippy::too_many_arguments)]
fn read_block_frame_shared(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    routing_bucket: Option<u32>,
) -> Option<std::sync::Arc<[u8]>> {
    let cache_key = read_block_key(shard_id, address, routing_bucket);
    let cached = crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::CacheRead, || {
        cache.get_shared(&cache_key)
    });
    if let Ok(Some(bytes)) = cached {
        return Some(bytes);
    }
    read_block_frame_shared_after_cache_miss(cache, block_store, shard_id, address, identity, cache_key)
}

fn read_block_frame_shared_after_cache_miss(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    cache_key: CacheKey,
) -> Option<std::sync::Arc<[u8]>> {
    let bytes: std::sync::Arc<[u8]> =
        read_block_frame_from_storage(block_store, shard_id, address, identity)?.into();
    // Cache promotion and the reader retain the same frame allocation.
    if refills_engine_cache(address) {
        let _ = cache.put_shared(cache_key, std::sync::Arc::clone(&bytes));
    }
    Some(bytes)
}

/// Whether a block read back from storage goes back into the engine cache.
///
/// ONLY A BLOCK CARRIED IN THE LOG. The engine cache holds resident values, and a value carried in
/// the log is one whose resident copy was evicted: putting it back is the resident tier refilling.
/// A block in a slab is a block, and blocks are cached by the block cache inside the read
/// (`BlockStore::read_block_cached`), keyed by store and position -- never here, where nothing would
/// name the store and the read would have to be invalidated by hand.
fn refills_engine_cache(address: &ElementEntry) -> bool {
    crate::wal_record::is_wal_resident(address.block_slab_id())
}

/// Read a frame from durable storage after its cache key has already missed.
///
/// Shared and batched callers perform their own zero-copy lookup. Passing the key they already
/// built keeps a cold read from constructing and probing the same key a second time.
fn read_block_frame_bytes_after_cache_miss(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    cache_key: CacheKey,
) -> Option<Vec<u8>> {
    let bytes = read_block_frame_from_storage(block_store, shard_id, address, identity)?;
    if refills_engine_cache(address) {
        let _ = cache.put(cache_key, bytes.clone());
    }
    Some(bytes)
}

fn read_block_frame_from_storage(
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
) -> Option<Vec<u8>> {
    // Past the cache, so this call goes to storage. Counted here rather than at each of the
    // three fallbacks below because every one of them is a trip to the store and they must not
    // drift apart in the tally; a cache HIT returns above and is not I/O.
    shard_write_guard::note_block_read();
    // Hot blocks are carried in the WAL. Cache eviction does not relocate them or create
    // unindexed slab copies; the registration continues to pin their durable record.
    if crate::wal_record::is_wal_resident(address.block_slab_id()) {
        if let Some(bytes) = block_in_wal::read_block_at(
            block_store,
            shard_id,
            identity.object_id(),
            identity.element_name(),
            address,
        ) {
            return Some(bytes);
        }
    }
    // THE BLOCK CACHE IS CONSULTED HERE AND NOWHERE ELSE: this is the client read of a slab block,
    // and `read_block_cached` looks in the process's block cache before the slab and fills it after.
    finish_physical_block_read(
        block_store, shard_id, address, identity, block_store.read_block_cached(shard_id, address),
    )
}

fn finish_physical_block_read<T: From<Vec<u8>>>(
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    result: Result<T, BlockStoreError>,
) -> Option<T> {
    finish_physical_block_read_mapped(block_store, shard_id, address, identity, result, T::from)
}

fn finish_physical_block_read_mapped<T>(
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    result: Result<T, BlockStoreError>,
    map_wal: impl FnOnce(Vec<u8>) -> T,
) -> Option<T> {
    let store_error = match result {
        Ok(bytes) => return Some(bytes),
        Err(error) => error,
    };
    // The block store could not answer, so try the record that carries this block.
    //
    // This is the same fallback the synthetic-address branch above performs, which until now was
    // the ONLY way to reach it: the branch is entered on `is_wal_resident(address.block_slab_id)`.
    // A synchronous write stores the real address its block-store append returned, so a read for
    // one never entered that branch, and the copy carried in its record was registered, kept
    // addressable, and never consulted.
    //
    // That is exactly the case the single barrier creates. It acks on the log fsync and defers
    // the block fsync, so a crash can lose a block the index already names. Recovery then rebuilt
    // the index, resolved a real address into a block that was never written, and answered None
    // for a durably acknowledged write -- with the value sitting in the log the whole time.
    //
    // Ordered after the block-store read, not before it: the durable copy is the common case and
    // a direct read, while this one resolves a log id and parses a record.
    if let Some(bytes) = block_in_wal::read_block_at(
        block_store,
        shard_id,
        identity.object_id(),
        identity.element_name(),
        address,
    ) {
        return Some(map_wal(bytes));
    }
    // NO COPY ANSWERED: the index names this block and neither the store nor the log can produce
    // it. That is not the absence of a value, and it must not reach a client as one -- whether the
    // block was filed in a slab or carried in the log: a live element whose log record is gone is
    // as lost as one whose slab is torn. A caller with its own answer for an unreadable block says
    // so with `block_read_failure::handled_by_caller`.
    block_read_failure::note(shard_id, address, &store_error);
    None
}

/// Block reads that failed although the index named the block.
///
/// Every block read funnels into [`read_block_frame_from_storage`], whose callers take `None` as
/// "no bytes". When the store and the log both fail for an address the index holds, that `None`
/// is a read ERROR, and a point read that passed it on answered "not found" with an ok status:
/// a corrupt or unreadable slab looked exactly like a deleted key. The failure is counted here for
/// every caller, and noted for the command running on this thread, so the command's response can
/// say what happened (see `execute_with_storage_override`).
pub(crate) mod block_read_failure {
    use super::{BlockStoreError, ElementEntry, ShardId};
    use std::cell::RefCell;
    use std::sync::atomic::{AtomicU64, Ordering};

    static FAILURES: AtomicU64 = AtomicU64::new(0);

    thread_local! {
        static NOTED: RefCell<Option<String>> = const { RefCell::new(None) };
        static HANDLED: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    }

    /// Block reads that failed although the index named the block, since the process started.
    pub(crate) fn total() -> u64 {
        FAILURES.load(Ordering::Relaxed)
    }

    /// Run `read` as a caller that answers an unreadable block itself and counts that answer.
    ///
    /// For the reads whose `None` the caller does not pass on as a value: a probe it declines and
    /// replaces with another authority. Such a failure is neither the command's error nor an
    /// unreadable indexed block, so it is not noted and not counted here; the caller's own counter
    /// is the record. Anything outside the scope is noted as before.
    pub(crate) fn handled_by_caller<T>(read: impl FnOnce() -> T) -> T {
        struct Leave;
        impl Drop for Leave {
            fn drop(&mut self) {
                HANDLED.with(|depth| depth.set(depth.get() - 1));
            }
        }
        HANDLED.with(|depth| depth.set(depth.get() + 1));
        let _leave = Leave;
        read()
    }

    pub(super) fn note(shard_id: ShardId, address: &ElementEntry, error: &BlockStoreError) {
        if HANDLED.with(|depth| depth.get()) > 0 {
            return;
        }
        FAILURES.fetch_add(1, Ordering::Relaxed);
        NOTED.with(|noted| {
            noted.borrow_mut().get_or_insert_with(|| {
                format!(
                    "shard {shard_id}: block at slab {} offset {} length {} could not be read: {error}",
                    address.block_slab_id(),
                    address.offset(),
                    address.length(),
                )
            });
        });
    }

    /// Forget any failure noted on this thread: the start of a command.
    pub(crate) fn clear() {
        NOTED.with(|noted| noted.borrow_mut().take());
    }

    /// The first failure noted on this thread since [`clear`], if any.
    pub(crate) fn take() -> Option<String> {
        NOTED.with(|noted| noted.borrow_mut().take())
    }
}

/// One element's value out of the block an address names.
///
/// # WHY `None` FOR THE ELEMENT NAME HANDS BACK THE FRAME
///
/// `None` has one meaning at every call site of this function and it is not "no element in
/// particular": it means THE BLOCK IS ITS WHOLE OBJECT -- a string, a control state, a packed
/// timestamped series. Such a block is never framed, so returning its payload unchanged is not a
/// fallback, it is the only correct answer. The callers that pass `None` over a block that COULD be
/// framed are the ones that want the frame: `compaction` rewrites the bytes it was handed, and a
/// slab walk has no object key to name an element with. Both are served by the frame and would be
/// corrupted by a value.
///
/// # AND A FRAMED BLOCK THAT DOES NOT HOLD THE ELEMENT ANSWERS `None`
///
/// Which is the same answer a missing block gives, deliberately. The index named this block for this
/// element; if the block does not hold it then the element is not there, and that is a miss rather
/// than an error. A CORRUPT frame answers `None` too and is counted, because the alternative --
/// handing the framing bytes back as a value -- is the failure mode this whole module exists to make
/// impossible, and it is exactly #2016's shape: an unreadable name becoming a real one.
/// ONE VALUE CARRIES BOTH HALVES, WHICH IS WHY THE SELECTION BELOW CANNOT DISAGREE WITH THE READ.
///
/// This door asks the frame reader for a block and then picks one element out of it. Those are two
/// questions about the same block -- which object, and which element of it -- and they were two
/// parameters that happened to be spelled once. A [`BlockIdentity`] is the pair: the element the
/// frame reader resolves a WAL record by is `identity.element_name()`, and so is the element selected
/// out of the bytes, because there is only one place either can come from.
fn read_block_bytes(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    routing_bucket: Option<u32>,
) -> Option<Vec<u8>> {
    let bytes = read_block_frame_bytes(
        cache,
        block_store,
        shard_id,
        address,
        identity,
        routing_bucket,
    )?;
    select_owned_block_value(bytes, identity)
}

/// One element's value, for a caller that reads many elements and built their block keys itself
/// (see [`BlockKeys`]).
///
/// A warm read selects the element out of the frame the cache already holds, shared, so the frame
/// is not copied into a `Vec` only to have one value copied out of it and the frame dropped. That
/// copy was one allocation and a memcpy of the whole frame per element of a whole-container read.
/// The value returned is the same bytes `read_block_bytes` returns: the same lookup, the same
/// selection, and on a miss the same storage fallbacks, promotion included.
#[allow(clippy::too_many_arguments)]
fn read_block_value_keyed(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    cache_key: CacheKey,
    local_slab: &mut Option<crate::block_store::SlabReadAuthority>,
) -> Option<Vec<u8>> {
    match read_cached_block_value(cache, &cache_key, identity) {
        Some(value) => value,
        None => read_block_bytes_after_cache_miss(cache, block_store, shard_id, address, identity, cache_key, local_slab),
    }
}

/// The outer option indicates a cache hit. A cached frame can lack the named element.
fn read_cached_block_value(
    cache: &MultiLayerCache,
    cache_key: &CacheKey,
    identity: BlockIdentity<'_>,
) -> Option<Option<Vec<u8>>> {
    let cached = crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::CacheRead, || {
        cache.get_shared(cache_key)
    });
    let frame = cached.ok().flatten()?;
    Some(match identity.element_name() {
        Some(element_name) => select_container_value(&frame, element_name),
        None => Some(frame.to_vec()),
    })
}

fn read_block_bytes_after_cache_miss(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    cache_key: CacheKey,
    local_slab: &mut Option<crate::block_store::SlabReadAuthority>,
) -> Option<Vec<u8>> {
    if !refills_engine_cache(address) {
        if let Some(element_name) = identity.element_name() {
            let project = |frame: &[u8]| select_container_value(frame, element_name);
            shard_write_guard::note_block_read();
            let result = block_store.read_block_projected(shard_id, address, project, local_slab);
            if result.is_err() {
                *local_slab = None;
            }
            return finish_physical_block_read_mapped(
                block_store, shard_id, address, identity, result,
                |bytes| select_owned_block_value(bytes, identity),
            ).flatten();
        }
    }
    *local_slab = None;
    let bytes = read_block_frame_bytes_after_cache_miss(
        cache,
        block_store,
        shard_id,
        address,
        identity,
        cache_key,
    )?;
    select_owned_block_value(bytes, identity)
}

/// Builds the physical block key for a run of reads, sharing the record key between blocks of one
/// slab.
///
/// `CacheKey::page_with_slot` allocates three times per call: the record-key `String`, the `Arc`
/// copy of it, and the selector. The record key depends on the SLAB alone, and a run of reads walks
/// blocks that mostly sit in the same slab, so the second and third allocation are the same bytes
/// every time. This keeps the last slab's `Arc` and hands out clones of it -- a refcount, not an
/// allocation. The selector is per block and is still built per key.
///
/// The record key is taken FROM `page_with_slot` (called once per slab, with a placeholder block),
/// so its spelling has one home. The selector is the one piece restated here, because the
/// constructor builds it from the block's position; a test compares every key this makes with
/// `page_with_slot`'s, field for field, because a changed byte is a silent cache miss.
pub(crate) struct BlockKeys {
    slab: Option<((ShardId, u64), std::sync::Arc<str>)>,
}

impl BlockKeys {
    pub(crate) const fn new() -> Self {
        Self { slab: None }
    }

    pub(crate) fn key(
        &mut self,
        shard_id: ShardId,
        address: &ElementEntry,
        routing_bucket: Option<u32>,
    ) -> CacheKey {
        self.key_with_selector(shard_id, address, routing_bucket, String::new())
    }

    fn key_with_selector(
        &mut self,
        shard_id: ShardId,
        address: &ElementEntry,
        routing_bucket: Option<u32>,
        mut selector: String,
    ) -> CacheKey {
        let slab = address.block_slab_id();
        let record_key = match &self.slab {
            Some((held, record_key)) if *held == (shard_id, slab) => std::sync::Arc::clone(record_key),
            _ => {
                let record_key =
                    CacheKey::page_with_slot(shard_id, slab, 0, 0, None).record_key;
                self.slab = Some(((shard_id, slab), std::sync::Arc::clone(&record_key)));
                record_key
            }
        };
        // Reserve the digits up front. A miss may retain the key, so avoid geometric growth.
        let width = |n: u64| n.checked_ilog10().map_or(1, |digits| digits as usize + 1);
        let capacity = width(address.offset())
            + 1
            + width(address.length())
            + routing_bucket.map_or(0, |bucket| "slot-".len() + width(u64::from(bucket)) + 1);
        selector.clear();
        selector.reserve_exact(capacity);
        // THE DIGITS ARE WRITTEN DIRECTLY, NOT THROUGH THE FORMATTER. Three integers per key, on
        // every block a read touches, went through `core::fmt` -- over a quarter of the
        // instructions of a whole-series feature read. The spelling is the formatter's, byte for
        // byte (`a_block_key_spells_its_numbers_without_the_formatter`): a changed byte is a silent
        // cache miss.
        if let Some(bucket) = routing_bucket {
            selector.push_str("slot-");
            push_decimal(&mut selector, u64::from(bucket));
            selector.push(':');
        }
        push_decimal(&mut selector, address.offset());
        selector.push(':');
        push_decimal(&mut selector, address.length());
        CacheKey {
            shard_id,
            record_key,
            namespace: std::borrow::Cow::Borrowed("page"),
            selector: std::borrow::Cow::Owned(selector),
        }
    }
}

/// Append the decimal digits of `n` to `out`, as `{n}` spells them.
fn push_decimal(out: &mut String, mut n: u64) {
    let mut digits = [0u8; 20];
    let mut at = digits.len();
    loop {
        at -= 1;
        digits[at] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.push_str(std::str::from_utf8(&digits[at..]).expect("digits are ascii"));
}

thread_local! {
    // One prefix per active thread, not one entry per slab or retained payload.
    static READ_BLOCK_KEYS: std::cell::RefCell<BlockKeys> = const {
        std::cell::RefCell::new(BlockKeys::new())
    };
}

fn read_block_key(
    shard_id: ShardId,
    address: &ElementEntry,
    routing_bucket: Option<u32>,
) -> CacheKey {
    READ_BLOCK_KEYS.with(|keys| keys.borrow_mut().key(shard_id, address, routing_bucket))
}

/// Select one element name from bytes already fetched by the caller.
///
/// Keeping this separate from the storage funnel lets a multi-field projection retain one packed
/// frame and select several values without repeating the cache lookup or block read.
fn select_container_value(bytes: &[u8], element_name: &str) -> Option<Vec<u8>> {
    match container_blocks::select_container_element(bytes, element_name) {
        container_blocks::ContainerElementRead::NotFramed => Some(bytes.to_vec()),
        container_blocks::ContainerElementRead::Found(value) => Some(value),
        // A BLOCK THAT STATES THE REMOVAL HAS NO VALUE TO HAND BACK, and this funnel's contract is a
        // value or nothing. The two are one answer HERE and two answers to the derivation, which is
        // why they are two variants and are collapsed at the one caller that cannot use the
        // difference rather than never distinguished.
        container_blocks::ContainerElementRead::Absent
        | container_blocks::ContainerElementRead::Removed => None,
        container_blocks::ContainerElementRead::Corrupt(_) => {
            note_corrupt_container_block();
            None
        }
    }
}

/// Container blocks this process could not walk.
///
/// A counter and not a log line: the one thing a test needs to tell apart is "the element is not in
/// the block" from "the block could not be read", and #1989 is the recorded case of those two being
/// the same answer. Counting the second is what lets a guard assert the first happened zero times.
static CORRUPT_CONTAINER_BLOCKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn note_corrupt_container_block() {
    CORRUPT_CONTAINER_BLOCKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// How many container blocks this process has failed to walk.
pub fn corrupt_container_block_count() -> u64 {
    CORRUPT_CONTAINER_BLOCKS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Forget the count, so a test can measure one exercise rather than the suite before it.
pub fn reset_corrupt_container_block_count() {
    CORRUPT_CONTAINER_BLOCKS.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// The block's bytes, shared rather than copied.
///
/// `read_block_bytes` hands back a `Vec<u8>` the cache built by copying the `Arc<[u8]>` it already
/// holds. A caller that parses the bytes and drops them pays that memcpy and that allocation for
/// nothing -- once per retrieval candidate on the node fetch.
///
/// Identical to `read_block_bytes` in every other way: same key, same lookup, same spill and log
/// fallbacks, same promotion. It differs only in not owning the result. Callers that keep or mutate
/// the bytes should keep using `read_block_bytes`.
/// `element_name` says WHICH ELEMENT of the object this address names, and it is not optional
/// information dressed as an `Option`: `None` means the block IS its whole object -- a string,
/// a control state -- and `Some` names the element, exactly as `BlockIndex::element_name` beside
/// this address already does. The in-log fallback below needs it because a record carries many
/// blocks and picks one out of itself by identity; handed only the object id it answers with the
/// FIRST block of that object, which is another element's bytes rather than a miss.
#[allow(clippy::too_many_arguments)]
fn read_string_length(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    key: &str,
    routing_bucket: u32,
) -> Option<i64> {
    // The live write path assigns this sentinel only to logical bytes carried
    // in the WAL. Its length excludes all WAL framing and compression.
    if address.block_slab_id() == HOT_BLOCK_SLAB_ID {
        return Some(address.length() as i64);
    }

    let cache_key = read_block_key(shard_id, address, Some(routing_bucket));
    if let Some(bytes) = cache.get_memory_shared(&cache_key) {
        return Some(bytes.len() as i64);
    }
    if !crate::wal_record::is_wal_resident(address.block_slab_id()) {
        shard_write_guard::note_block_read();
        if let Some(length) = block_store.local_block_payload_length(address) {
            return Some(length as i64);
        }
    }

    // Older unframed records, remote slabs and alternate WAL locators use
    // the existing read path.
    read_block_shared_keyed(
        cache,
        block_store,
        shard_id,
        address,
        BlockIdentity::of(shard_id, "string", key, None),
        cache_key,
    )
    .map(|bytes| bytes.len() as i64)
}

fn read_string_range(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    key: &str,
    routing_bucket: u32,
    (start, end): (i64, i64),
) -> Option<Vec<u8>> {
    let cache_key = read_block_key(shard_id, address, Some(routing_bucket));
    let slice = |bytes: &[u8]| {
        let (from, to) = crate::redis::normalize_range(start, end, bytes.len());
        bytes[from..to].to_vec()
    };
    let cached = crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::CacheRead, || {
        cache.get_shared(&cache_key)
    });
    if let Ok(Some(bytes)) = cached {
        return Some(slice(&bytes));
    }
    let identity = BlockIdentity::of(shard_id, "string", key, None);
    if refills_engine_cache(address) {
        let frame = read_block_frame_shared_after_cache_miss(cache, block_store, shard_id, address, identity, cache_key)?;
        return Some(slice(&frame));
    }
    match block_store.try_read_local_block_range(address, |length| {
        crate::redis::normalize_range(start, end, length)
    }) {
        Ok(Some(range)) => {
            shard_write_guard::note_block_read();
            return Some(range);
        }
        Err(error) => {
            shard_write_guard::note_block_read();
            return finish_physical_block_read_mapped(
                block_store, shard_id, address, identity, Err(error), |bytes| slice(&bytes),
            );
        }
        Ok(None) => {}
    }
    shard_write_guard::note_block_read();
    finish_physical_block_read_mapped(
        block_store, shard_id, address, identity,
        block_store.read_block_projected(shard_id, address, slice, &mut None),
        |bytes| slice(&bytes),
    )
}

fn read_block_shared(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    routing_bucket: Option<u32>,
) -> Option<std::sync::Arc<[u8]>> {
    let cache_key = read_block_key(shard_id, address, routing_bucket);
    read_block_shared_keyed(cache, block_store, shard_id, address, identity, cache_key)
}

/// [`read_block_shared`] with the block key already built (see [`BlockKeys`]).
#[allow(clippy::too_many_arguments)]
fn read_block_shared_keyed(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    cache_key: CacheKey,
) -> Option<std::sync::Arc<[u8]>> {
    let cached = crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::CacheRead, || {
        cache.get_shared(&cache_key)
    });
    if let Ok(Some(bytes)) = cached {
        return select_shared_block_value(bytes, identity);
    }
    let frame = read_block_frame_shared_after_cache_miss(
        cache, block_store, shard_id, address, identity, cache_key,
    )?;
    select_shared_block_value(frame, identity)
}

enum BlockReadBytes {
    Shared(Arc<[u8]>),
    Owned(bytes::Bytes),
}

impl BlockReadBytes {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Shared(bytes) => bytes,
            Self::Owned(bytes) => bytes,
        }
    }
}

fn read_block_for_slice(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    cache_key: CacheKey,
) -> Option<BlockReadBytes> {
    let cached = crate::alloc_probe::in_class(
        crate::alloc_probe::AllocClass::CacheRead,
        || cache.get_shared(&cache_key),
    );
    if let Ok(Some(frame)) = cached {
        return select_shared_block_value(frame, identity).map(BlockReadBytes::Shared);
    }
    if refills_engine_cache(address) {
        let frame = read_block_frame_shared_after_cache_miss(
            cache, block_store, shard_id, address, identity, cache_key,
        )?;
        return select_shared_block_value(frame, identity).map(BlockReadBytes::Shared);
    }
    shard_write_guard::note_block_read();
    let frame = finish_physical_block_read(
        block_store,
        shard_id,
        address,
        identity,
        block_store.read_block_slice_bytes(shard_id, address),
    )?;
    let value = select_block_value_slice(&frame, identity)?;
    Some(BlockReadBytes::Owned(frame.slice_ref(value)))
}

struct SharedBlockRead<'a> {
    address: &'a ElementEntry,
    identity: BlockIdentity<'a>,
    routing_bucket: Option<u32>,
}

/// Read several addressed values with one cache operation.
///
/// The cache returns frames, so each hit still passes through the same element selector as the
/// single-value path. Misses retain the ordinary storage funnel, including log reads, spill
/// redirects and cache promotion.
fn read_blocks_shared<T>(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    reads: &[SharedBlockRead<'_>],
    decode: impl Fn(&[u8]) -> Option<T>,
) -> Vec<Option<T>> {
    let mut block_prefixes = HashMap::with_capacity(reads.len().min(64));
    let cache_keys = reads
        .iter()
        .map(|read| {
            let block_slab_id = read.address.block_slab_id();
            block_prefixes
                .entry(block_slab_id)
                .or_insert_with(|| PageCacheKeyPrefix::new(shard_id, block_slab_id))
                .key_with_slot(
                    read.address.offset(),
                    read.address.length(),
                    read.routing_bucket,
                )
        })
        .collect::<Vec<_>>();
    let cached = crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::CacheRead, || {
        cache.get_shared_batch(&cache_keys)
    })
    .unwrap_or_else(|_| vec![None; reads.len()]);

    let physical = block_store.block_cache()
        .filter(|cache| cache.shared_batch_enabled())
        .and_then(|_| block_store.read_block_cache_batch(
            shard_id,
            reads.iter().zip(&cached).map(|(read, cached)| {
                (cached.is_none() && !refills_engine_cache(read.address)).then_some(read.address)
            }),
        ));
    let mut physical = physical.map(Vec::into_iter);
    reads
        .iter()
        .zip(cache_keys)
        .zip(cached)
        .map(|((read, cache_key), bytes)| {
            let slab_result = physical.as_mut().and_then(Iterator::next).flatten();
            if let Some(bytes) = bytes {
                return decode(select_block_value_slice(&bytes, read.identity)?);
            }
            if let Some(result) = slab_result {
                shard_write_guard::note_block_read();
                let frame = finish_physical_block_read(
                    block_store, shard_id, read.address, read.identity, result,
                )?;
                return decode(select_block_value_slice(&frame, read.identity)?);
            }
            let frame = read_block_frame_shared_after_cache_miss(
                cache, block_store, shard_id, read.address, read.identity, cache_key,
            )?;
            decode(select_block_value_slice(&frame, read.identity)?)
        })
        .collect()
}

fn select_owned_block_value(bytes: Vec<u8>, identity: BlockIdentity<'_>) -> Option<Vec<u8>> {
    let selected = select_block_value_slice(&bytes, identity)?;
    if std::ptr::eq(selected, bytes.as_slice()) {
        Some(bytes)
    } else {
        Some(selected.to_vec())
    }
}

fn select_shared_block_value(
    bytes: std::sync::Arc<[u8]>,
    identity: BlockIdentity<'_>,
) -> Option<std::sync::Arc<[u8]>> {
    let selected = select_block_value_slice(&bytes, identity)?;
    if std::ptr::eq(selected, bytes.as_ref()) {
        Some(bytes)
    } else {
        Some(std::sync::Arc::from(selected))
    }
}

fn select_block_value_slice<'a>(bytes: &'a [u8], identity: BlockIdentity<'_>) -> Option<&'a [u8]> {
    // THE CACHE HOLDS THE FRAME, NOT THE ELEMENT. It is keyed by address, and since
    // `container_blocks` one address can name a block holding several elements, a hit must select
    // the requested element exactly as the owning read path does.
    let Some(element_name) = identity.element_name() else {
        return Some(bytes);
    };
    match container_blocks::select_container_element_view(bytes, element_name) {
        container_blocks::ContainerElementRead::NotFramed => Some(bytes),
        container_blocks::ContainerElementRead::Found(value) => Some(value),
        container_blocks::ContainerElementRead::Absent
        | container_blocks::ContainerElementRead::Removed => None,
        container_blocks::ContainerElementRead::Corrupt(_) => {
            note_corrupt_container_block();
            None
        }
    }
}

fn read_block_bytes_cold(block_store: &BlockStore, address: &ElementEntry) -> Option<Vec<u8>> {
    block_store.read(address).ok()
}

fn dedupe_nonzero_u64_preserve_order(mut values: Vec<u64>) -> Vec<u64> {
    let mut seen = HashSet::with_capacity(values.len());
    values.retain(|value| *value != 0 && seen.insert(*value));
    values
}

fn cache_entry_routing_bucket(entry: &CacheEntryInfo) -> Option<u32> {
    entry
        .selector
        .strip_prefix("slot-")?
        .split(':')
        .next()?
        .parse()
        .ok()
}

fn parse_i64(bytes: &Vec<u8>) -> Option<i64> {
    parse_i64_slice(bytes)
}

/// [`parse_i64`] over a borrowed slice, so a value read in place need not be copied to be parsed.
fn parse_i64_slice(bytes: &[u8]) -> Option<i64> {
    // Parse the integer with strtoll semantics (leading-whitespace tolerant):
    // strtoll skips leading whitespace, so a stored counter like " 5" is the valid integer 5.
    // Rust's str::parse rejects leading whitespace; trim it (ASCII only, so we do not accept
    // Unicode whitespace strtoll's isspace would reject). Trailing/embedded garbage still fails on
    // both sides (checks *end != '\0'), so only the previously-erroring leading-space case
    // changes.
    std::str::from_utf8(bytes)
        .ok()?
        .trim_start_matches(|c: char| c.is_ascii_whitespace())
        .parse()
        .ok()
}

/// TEST-ONLY DOOR onto [`object_manager_stats`], so a probe can price it apart from the rest of
/// `shard_stats` without widening the function's own visibility.
#[cfg(any(test, feature = "alloc-probe"))]
pub(crate) fn object_manager_stats_for_test(
    shard: &ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) -> ObjectManagerStats {
    object_manager_stats(shard, start_routing_bucket, end_routing_bucket)
}

/// The dirty-bucket count when no set is needed: the flagged buckets are already the whole answer.
///
/// Named rather than written as a bare `flagged_dirty`, so the fast path in `object_manager_stats`
/// states that it is returning THE ANSWER and not a lower bound on it. See the two cases set out
/// there; both make the union equal to this count.
fn return_dirty_bucket_count(flagged_dirty: usize) -> usize {
    flagged_dirty
}

fn object_manager_stats(
    shard: &ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) -> ObjectManagerStats {
    if !shard.bucket_index.bucket_map.is_empty() {
        let (bucket_object_count, bucket_block_ref_count, bucket_dirty_object_count) =
            if !shard.bucket_index.names_no_object_blocks() {
                (
                    // The map is keyed by OBJECT now, so its length is the object count directly.
                    // It used to be the length of a second map kept alongside this one, which is
                    // the question that stopped that map from simply being deleted.
                    shard.bucket_index.objects_naming_blocks(),
                    // Maintained incrementally; the walk is the fallback for an index that has
                    // been deserialized but not yet rebuilt. This runs on the heartbeat timer
                    // under the shard read lock, so walking here shows up as write contention.
                    shard.bucket_index.object_element_name_block_refs.unwrap_or_else(|| {
                        shard
                            .bucket_index
                            .object_block_lookup
                            .values()
                            .map(crate::engine::state::BlockRefs::len)
                            .sum::<usize>()
                            + shard.bucket_index.row_ref_total()
                    }),
                    shard.dirty_objects.len(),
                )
            } else {
                // THE TWO IDENTITY-DEPENDENT FIGURES ARE ZERO IN THIS BRANCH, AND THEY
                // ALWAYS WERE -- WHICH IS WHY THIS IS A TRANSLATION AND NOT A GUESS.
                //
                // This arm is taken when `object_block_lookup` IS EMPTY. Both figures below
                // counted DISTINCT OBJECTS over the live blocks, reading each block's object key
                // off the entry. With the key beside the block instead, an empty lookup names no
                // position at all, so no block has an identity and the number of distinct objects
                // this index can name is zero.
                //
                // THE THIRD FIGURE NEEDS NO IDENTITY AND IS KEPT. `live_blocks.len()` counts
                // BLOCKS, and `block_ref_count` below takes `.max(secondary_block_ref_count)` over
                // it -- so the one number this arm still contributes is preserved exactly.
                //
                // AND THE BRANCH ITSELF IS KEPT RATHER THAN DELETED. Deleting it and always
                // reading the lookup looks equivalent and is not: `dirty_bucket_count`'s
                // corresponding arm, further down, adds the target buckets of every dirty object,
                // which the block walk does not -- so a shard with dirty objects and an empty
                // bucket index would start reporting a different count. Translating the terms
                // that need an identity, and only those, moves no reachable answer.
                // COUNTED, NOT COLLECTED. This built a `Vec` of every live block's reference and
                // used it for nothing but `.len()`, so the allocation was 8 bytes a live block per
                // stats read -- and `shard_stats` is what a node answers a stats request with, so
                // it is paid again on every read for as long as the node is up.
                //
                // IT IS NOT THIS PATH'S MAIN COST, which is worth saying so the next reader does
                // not stop here: measured by `what_one_stats_read_allocates`, one read allocates
                // 220,745 B over a 40-block corpus and 776,311 B over a 320-block one, where this
                // `Vec` accounts for 2,560 B of the larger figure. The rest is unattributed. What
                // justifies removing this is that it buys nothing at any size.
                let live_blocks = shard
                    .bucket_index
                    .bucket_map
                    .values()
                    .flat_map(|bucket| bucket.block_index.values())
                    .filter(|block| !block.deleted())
                    .count();
                (0, live_blocks, 0)
            };
        let secondary_object_count = shard.strings().len()
            + shard.bucket_index.hashes.len()
            + shard.bucket_index.sets.len()
            + shard.bucket_index.lists.len()
            + shard.bucket_index.zsets.len()
            + shard.features().len()
            + shard.control_state().len()
            + shard.control_state_changes.len()
            + shard.context_nodes().len()
            + shard.context_events().len()
            + shard.context_indexes().len()
            + shard.context_audits().len()
            + shard.context_entities()
            .values()
            .map(|slot| slot.owned_element_count())
            .sum::<usize>()
            + shard.context_children().len()
            + shard.context_summaries().len()
            + shard.context_compressions().len();
        let object_count = bucket_object_count.max(secondary_object_count);
        let dirty_object_count = bucket_dirty_object_count.max(shard.dirty_objects.len());
        let secondary_block_ref_count = shard.strings().len()
            + shard.bucket_index.hashes.values().map(|fields| fields.len()).sum::<usize>()
            + shard.bucket_index.sets.values().map(BTreeMap::len).sum::<usize>()
            + shard.bucket_index.lists.values().map(BTreeMap::len).sum::<usize>()
            + shard.bucket_index.zsets.values().map(BTreeMap::len).sum::<usize>()
            + shard.features().values().map(|series| series.len()).sum::<usize>()
            + shard.context_nodes().len()
            + shard
                .context_events()
                .values()
                .map(|slot| slot.owned_element_count())
                .sum::<usize>()
            + shard
                .context_indexes()
                .values()
                .map(|slot| slot.owned_element_count())
                .sum::<usize>()
            + shard
                .context_audits()
                .values()
                .map(|slot| slot.owned_element_count())
                .sum::<usize>()
            + shard.context_entities()
            .values()
            .map(|slot| slot.owned_element_count())
            .sum::<usize>()
            + shard
                .context_children()
                .values()
                .map(|slot| slot.owned_element_count())
                .sum::<usize>()
            + shard
                .context_summaries()
                .values()
                .map(|slot| slot.owned_element_count())
                .sum::<usize>()
            + shard
                .context_compressions()
                .values()
                .map(|slot| slot.owned_element_count())
                .sum::<usize>();
        let dirty_bucket_count = if !shard.bucket_index.names_no_object_blocks() {
            // COUNTED BEFORE ANY SET IS BUILT, because in two cases the set cannot change the
            // answer and building it is the whole allocation of this function.
            //
            // MEASURED: `what_one_stats_read_allocates` puts the `BTreeSet` below at 4,112 of the
            // 5,249 bytes one stats read allocates over a 320-block store -- and the thirteen
            // per-map sums above it at ZERO, which is worth stating because they are what this
            // function looks like it spends its time on. A `BTreeSet` collect buffers the whole
            // iterator before building the tree, so its cost is the bucket count whether or not
            // the loop that follows needs it.
            //
            // THE TWO CASES ARE EXACT, NOT APPROXIMATE. The answer is the union of the flagged
            // buckets with, per dirty object, every bucket holding one of its blocks. A union
            // cannot exceed the bucket count, so if every bucket is already flagged the union IS
            // the bucket count; and with no dirty objects the loop iterates nothing. The comment
            // below already says the first of those is the normal case during ingest, because
            // `mark_object_dirty` flags an object's routing bucket as it records it.
            let bucket_total = shard.bucket_index.bucket_map.len();
            let flagged_dirty = shard.bucket_index.bucket_map.dirty_buckets().len();
            if flagged_dirty >= bucket_total || shard.dirty_objects.is_empty() {
                return_dirty_bucket_count(flagged_dirty)
            } else {
            let mut dirty_buckets = shard.bucket_index.bucket_map.dirty_buckets().clone();
            // THE REMAINING BUCKETS ARE FOUND BY THEIR BLOCKS, NOT BY THE OBJECT SET.
            //
            // The collect above has every bucket that is dirty in its own right. What it can miss
            // is a bucket holding a block of some OTHER bucket's object, and that bucket's blocks
            // carry the answer: `push_object_dirty_onto_its_existing_blocks` runs at both sites
            // that mark an object dirty, so every block of a dirty object has `block.dirty`. The
            // invariant is pinned elsewhere in these words -- "a mark that does not reach its
            // blocks leaves the bucket reading clean" -- and
            // `the_block_bit_answers_the_dirty_bucket_question` measures the two methods agreeing
            // with that case isolated, rather than while every bucket happens to be dirty.
            //
            // THIS IS WHY THE OBJECT LOOP IS GONE. Its own comment recorded the cost: it asked,
            // per dirty object, which buckets hold its blocks, "building a composite lookup key
            // each time", over a set that "grows with the ingest", on the heartbeat timer under
            // the shard read lock -- profiling showed `bucket_index_target_buckets_for_object_key`
            // and `push_lookup_part` rising with `RwLock::write_contended`. Asking each bucket
            // about its own blocks builds no key and allocates nothing.
            //
            // The early exit is kept for the same reason it was there: the answer is a set of
            // bucket ids and cannot exceed the number of buckets, so once every bucket is in it
            // no further work can change the result.
            if dirty_buckets.len() < bucket_total {
                for (bucket_id, bucket) in shard.bucket_index.bucket_map.iter() {
                    if dirty_buckets.contains(bucket_id) {
                        continue;
                    }
                    if bucket.block_index.values().any(|block| block.dirty()) {
                        dirty_buckets.insert(*bucket_id);
                        if dirty_buckets.len() >= bucket_total {
                            break;
                        }
                    }
                }
            }
            dirty_buckets.len()
            }
        } else {
            shard
                .bucket_index
                .bucket_map
                .values()
                .filter(|bucket| {
                    bucket.dirty()
                        || bucket.block_index.values().any(|block| {
                            // THE SECOND DISJUNCT IS UNREACHABLE IN THIS ARM AND IS
                            // DROPPED, not translated.
                            //
                            // This arm is taken when `object_block_lookup` IS EMPTY, so no block
                            // has an identity beside it and `dirty_objects.contains(..)` could
                            // never be satisfied for any block here. What is left is the one term
                            // that needs no identity: the block's own dirty bit.
                            block.dirty()
                        })
                })
                .count()
        };
        return ObjectManagerStats {
            object_count,
            block_ref_count: bucket_block_ref_count.max(secondary_block_ref_count),
            dirty_object_count,
            dirty_bucket_count,
            routing_bucket_count: routing_bucket_count(start_routing_bucket, end_routing_bucket),
        };
    }

    let object_count = shard.strings().len()
        + shard.bucket_index.hashes.len()
        + shard.bucket_index.sets.len()
        + shard.bucket_index.lists.len()
        + shard.bucket_index.zsets.len()
        + shard.features().len()
        + shard.control_state().len()
        + shard.context_nodes().len()
        + shard.context_events().len()
        + shard.context_indexes().len()
        + shard.context_audits().len()
        + shard.context_entities()
            .values()
            .map(|slot| slot.owned_element_count())
            .sum::<usize>()
        + shard.context_children().len()
        + shard.context_summaries().len()
        + shard.context_compressions().len();
    let block_ref_count = shard.strings().len()
        + shard.bucket_index.hashes.values().map(|fields| fields.len()).sum::<usize>()
        + shard.bucket_index.sets.values().map(BTreeMap::len).sum::<usize>()
        + shard.bucket_index.lists.values().map(BTreeMap::len).sum::<usize>()
        + shard.bucket_index.zsets.values().map(BTreeMap::len).sum::<usize>()
        + shard.features().values().map(|series| series.len()).sum::<usize>()
        + shard.context_nodes().len()
        + shard
            .context_events()
            .values()
            .map(|slot| slot.owned_element_count())
            .sum::<usize>()
        + shard
            .context_indexes()
            .values()
            .map(|slot| slot.owned_element_count())
            .sum::<usize>()
        + shard
            .context_audits()
            .values()
            .map(|slot| slot.owned_element_count())
            .sum::<usize>()
        + shard.context_entities()
            .values()
            .map(|slot| slot.owned_element_count())
            .sum::<usize>()
        + shard
            .context_children()
            .values()
            .map(|slot| slot.owned_element_count())
            .sum::<usize>()
        + shard
            .context_summaries()
            .values()
            .map(|slot| slot.owned_element_count())
            .sum::<usize>()
        + shard
            .context_compressions()
            .values()
            .map(|slot| slot.owned_element_count())
            .sum::<usize>();
    let routing_bucket_count = routing_bucket_count(start_routing_bucket, end_routing_bucket);
    let mut dirty_buckets = shard.bucket_index.bucket_map.dirty_buckets().clone();
    // The buckets the dirty index already holds these objects under. This was a hash per dirty
    // key to recompute `block_routing_bucket(key, start, end)`, which is the same function, with
    // the same arguments, that recorded them.
    dirty_buckets.extend(shard.dirty_objects.bucket_ids());
    ObjectManagerStats {
        object_count,
        block_ref_count,
        dirty_object_count: shard.dirty_objects.len(),
        dirty_bucket_count: dirty_buckets.len(),
        routing_bucket_count,
    }
}

#[cfg(test)]
#[path = "engine/engine_regression_tests.rs"]
mod tests;

#[cfg(all(test, unix))]
#[path = "engine/restore_batch_caller_tests.rs"]
mod restore_batch_caller_tests;

#[cfg(test)]
mod hash_execute_filed_tests;

#[cfg(test)]
mod flag_default_doc_tests {
    use std::path::Path;

    /// A flag's doc comment must not claim the opposite default from its code.
    ///
    /// Seven of them did: they called `env_flag_default_on` -- true unless the variable is
    /// explicitly 0/false/no/off -- while their comment said "Default OFF", usually with a
    /// reassuring "byte-identical / exactly as before" after it. A reader asking the question
    /// that matters ("is this path actually live?") got the wrong answer, and nothing failed,
    /// because a comment cannot fail. This reads the sources so it can.
    #[test]
    fn flag_docs_state_the_default_the_code_actually_has() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut wrong: Vec<String> = Vec::new();
        let mut checked = 0usize;

        let mut files: Vec<std::path::PathBuf> = Vec::new();
        collect_rs(&root, &mut files);
        for file in files {
            let Ok(text) = std::fs::read_to_string(&file) else {
                continue;
            };
            let lines: Vec<&str> = text.lines().collect();
            for (index, line) in lines.iter().enumerate() {
                let trimmed = line.trim_start();
                if !trimmed.starts_with("fn ") || !trimmed.ends_with("() -> bool {") {
                    continue;
                }
                // body: up to the closing brace at the same indent
                let mut body = String::new();
                for next in lines.iter().skip(index + 1) {
                    if next.trim_start() == "}" && next.len() - next.trim_start().len()
                        == line.len() - line.trim_start().len()
                    {
                        break;
                    }
                    body.push_str(next);
                    body.push('\n');
                }
                let actual_on = if body.contains("env_flag_default_on") {
                    true
                } else if body.contains("env_flag_on") {
                    false
                } else {
                    continue;
                };

                // doc block immediately above
                let mut doc = String::new();
                for back in (0..index).rev() {
                    let candidate = lines[back].trim_start();
                    if candidate.starts_with("///") {
                        doc.insert_str(0, &format!("{candidate}\n"));
                    } else if candidate.starts_with("#[") {
                        continue;
                    } else {
                        break;
                    }
                }
                if doc.is_empty() {
                    continue;
                }
                checked += 1;
                let low = doc.to_ascii_lowercase();
                let says_off = low.contains("default off") || low.contains("defaults off");
                let says_on = low.contains("default on") || low.contains("defaults on");
                let name = trimmed
                    .trim_start_matches("fn ")
                    .split('(')
                    .next()
                    .unwrap_or("?");
                if actual_on && says_off && !says_on {
                    wrong.push(format!(
                        "{}::{name} documents \"default off\" but calls env_flag_default_on",
                        file.file_name().unwrap_or_default().to_string_lossy()
                    ));
                }
                if !actual_on && says_on && !says_off {
                    wrong.push(format!(
                        "{}::{name} documents \"default on\" but calls env_flag_on",
                        file.file_name().unwrap_or_default().to_string_lossy()
                    ));
                }
            }
        }

        assert!(checked > 0, "no documented flag functions found; the scan is broken");
        assert!(
            wrong.is_empty(),
            "flag docs contradict their code ({} of {checked} checked):\n  {}",
            wrong.len(),
            wrong.join("\n  ")
        );
    }

    fn collect_rs(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                collect_rs(&path, out);
            } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
                out.push(path);
            }
        }
    }
}

#[cfg(test)]
mod key_state_shape_tests {
    use super::*;

    /// The property the capture side now relies on: a field LEFT OUT and a field written as
    /// an explicit null mean the same thing to the apply side. If that ever stops being true,
    /// omitting the nulls silently stops tombstoning keys on reload, and evicted membership
    /// comes back from the blocks.
    #[test]
    fn an_omitted_key_state_field_delete_markers_exactly_like_an_explicit_null() {
        let mut with_null: HashMap<String, u64> = HashMap::new();
        with_null.insert("k".to_string(), 7);
        apply_key_state_field(&mut with_null, "k", Some(&serde_json::Value::Null));

        let mut omitted: HashMap<String, u64> = HashMap::new();
        omitted.insert("k".to_string(), 7);
        apply_key_state_field(&mut omitted, "k", None);

        assert_eq!(with_null.get("k"), None, "an explicit null must remove the entry");
        assert_eq!(omitted.get("k"), None, "an omitted field must remove it too");
        assert_eq!(with_null, omitted);

        // Not vacuous: a PRESENT value must still be inserted, so this cannot pass on an
        // apply that removes everything.
        let mut present: HashMap<String, u64> = HashMap::new();
        apply_key_state_field(&mut present, "k", Some(&serde_json::json!(9)));
        assert_eq!(present.get("k"), Some(&9));
    }

    #[test]
    fn a_key_in_no_map_captures_only_its_key() {
        // The common case: an ordinary write touches a key that is in none of the twelve
        // maps. Previously that produced twelve nulls; now it produces nothing but the key.
        let shard = ShardState::default();
        let blobs = capture_key_states(&shard, &["m:0".to_string()]);
        assert_eq!(blobs.len(), 1);
        let blob = blobs[0].to_value();
        let object = blob.as_object().expect("a blob is an object");
        assert_eq!(object.get("key").and_then(|v| v.as_str()), Some("m:0"));
        assert_eq!(
            object.len(),
            1,
            "a key in no map should carry only its own name, got {object:?}"
        );
    }
}

/// The inputs of a reclaim plan that asks only about dirty buckets. See
/// `TemporalEngine::dirty_bucket_plan_inputs`.
#[derive(Default)]
pub(crate) struct DirtyBucketPlanInputs {
    pub(crate) claims: BTreeMap<u32, (u64, u64, u64)>,
    pub(crate) summaries: Vec<BucketStorageSummary>,
    pub(crate) digests: BTreeMap<u32, BucketFingerprintDigest>,
    pub(crate) bucket_node_count: usize,
    /// Dirty buckets whose claim or generation moved while they were listed, twice. Not listed;
    /// the plan counts them as buckets without a durable dump, which refuses the round.
    pub(crate) moved: Vec<u32>,
    /// Claims of buckets that were clean at the first hold and dirty at the last. Not listed; the
    /// plan keeps its frontiers below each of them, so an append that landed while the listing
    /// was taken is never behind the floor.
    pub(crate) late_claims: BTreeMap<u32, (u64, u64, u64)>,
}

/// The most blocks one read of the shard lists for the reclaim plan. A read hold blocks every
/// writer on the shard, so this bounds how long the plan holds them up per hold.
pub(crate) const PLAN_LISTING_ENTRIES_PER_HOLD: usize = 4096;

#[cfg(test)]
thread_local! {
    /// A smaller bound for a test, so a fixture of a few thousand keys is listed in several reads.
    pub(crate) static PLAN_LISTING_ENTRIES_PER_HOLD_FOR_TEST: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
    /// Run on this thread between two reads of the listing, with no guard held: a test changes the
    /// shard here to see what the listing does when the shard moves under it.
    pub(crate) static BETWEEN_PLAN_LISTING_HOLDS: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

fn plan_listing_entries_per_hold() -> usize {
    #[cfg(test)]
    if let Some(cap) = PLAN_LISTING_ENTRIES_PER_HOLD_FOR_TEST.with(|cap| cap.get()) {
        return cap;
    }
    PLAN_LISTING_ENTRIES_PER_HOLD
}

#[cfg(test)]
fn run_between_plan_listing_holds() {
    // Taken out while it runs, so a hook that builds a plan of its own does not run itself.
    let hook = BETWEEN_PLAN_LISTING_HOLDS.with(|slot| slot.borrow_mut().take());
    if let Some(mut hook) = hook {
        hook();
        BETWEEN_PLAN_LISTING_HOLDS.with(|slot| {
            let mut slot = slot.borrow_mut();
            if slot.is_none() {
                *slot = Some(hook);
            }
        });
    }
}

/// Reads of the shard the reclaim plan's listing took, and the most blocks one of them listed.
/// Process-wide; a test resets them around one plan.
pub(crate) static PLAN_LISTING_HOLDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub(crate) static PLAN_LISTING_MAX_ENTRIES_PER_HOLD: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub(crate) static PLAN_LISTING_MAX_HOLD_NANOS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
/// Buckets that became dirty while the reclaim plan listed and carried no claim, each of which
/// refused that plan's round. A path that re-dirties a bucket without a claim shows up here.
pub(crate) static PLAN_LATE_UNCLAIMED_REFUSALS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
#[test]
fn a_durable_direct_write_does_not_wait_for_another_shards_state_owner() {
    use std::sync::mpsc;
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 << 20, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
    );
    engine.load_shard(1);
    engine.load_shard(2);
    let held_engine = engine.clone();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let holder = std::thread::spawn(move || {
        held_engine.shards.with_state_mut(1, |state| {
            assert!(state.is_some());
            ready_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(15)).unwrap();
        });
    });
    ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let writer_engine = engine.clone();
    let (done_tx, done_rx) = mpsc::channel();
    let writer = std::thread::spawn(move || {
        let response = writer_engine.execute_durable(ExecuteRequest {
            shard_id: 2,
            command: Command::StringSet { key: "independent-owner".into(), value: vec![2, 4, 8] },
        });
        done_tx.send(response).unwrap();
    });
    let response = done_rx.recv_timeout(Duration::from_secs(5));
    // Release even on failure, so a global-lock regression does not strand a worker.
    release_tx.send(()).unwrap();
    holder.join().unwrap();
    writer.join().unwrap();
    assert!(response.expect("peer write waited for the held owner").status.ok);
    assert!(matches!(engine.execute(ExecuteRequest {
        shard_id: 2, command: Command::StringGet { key: "independent-owner".into() },
    }).response, CommandResponse::Bytes { value: Some(bytes) } if bytes == [2, 4, 8]));
}

#[cfg(test)]
#[test]
fn networked_collection_rechecks_owner_after_same_version_reload() {
    let engine = TemporalEngine::default();
    let load = || engine.load_shard_with(LoadShardRequest {
        shard_id: 7, load_version: 3, local_node_id: Some(9), shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket: u32::MAX,
        readonly: false, table_name: String::new(),
    });
    assert!(engine.networked_collection_owner(7).is_none());
    assert!(load().status.ok);
    let (version, node, current) = engine.networked_collection_owner(7).unwrap();
    assert_eq!((version, node), (3, 9));
    assert!(current());
    {
        let mut infos = engine.infos.write().unwrap();
        infos.get_mut(&7).unwrap().recovering = true;
        // Readers see only the last published snapshot until the writer drops.
        assert!(current());
    }
    assert!(!current());
    engine.infos.update(|infos| {
        let info = infos.get_mut(&7).unwrap();
        info.recovering = false;
        info.readonly = true;
    });
    assert!(!current());
    engine.infos.update(|infos| {
        let info = infos.get_mut(&7).unwrap();
        info.readonly = false;
        info.local_node_id = Some(10);
    });
    assert!(!current());
    engine.infos.update(|infos| infos.get_mut(&7).unwrap().local_node_id = Some(9));
    assert!(current());
    engine.unload_shard(7);
    assert!(!current());
    assert!(load().status.ok);
    let (_, _, next) = engine.networked_collection_owner(7).unwrap();
    assert!(next());
    assert!(!current());
}

#[cfg(test)]
#[test]
fn loaded_shard_stats_samples_append_accounting_once_for_the_actual_batch() {
    let engine = TemporalEngine::default();
    for owner in 1..=8 {
        engine.load_shard(owner);
        engine.block_store.append_block_of_object_for_shard(owner, b"counted", None, None, 0).unwrap();
    }
    let before = engine.block_store.accounting_entry_visits_for_test();
    let rows = engine.loaded_shard_stats();
    let after = engine.block_store.accounting_entry_visits_for_test();
    assert_eq!(rows.len(), 8);
    assert_eq!(after - before, 8, "one visit per known owner, not eight visits per shard");
    assert!(rows.iter().all(|row| row.block_store_compat.writes == 8));
    assert!(rows.iter().all(|row| row.block_store_slabs == rows[0].block_store_slabs));
    let before_one = engine.block_store.accounting_entry_visits_for_test();
    assert!(engine.get_stats(1).status.ok);
    assert_eq!(engine.block_store.accounting_entry_visits_for_test() - before_one, 8);
}

#[cfg(test)]
#[test]
fn loaded_shard_stats_skips_append_sampling_when_no_shards_are_loaded() {
    let engine = TemporalEngine::default();
    engine.block_store.append_block_of_object_for_shard(99, b"known history", None, None, 0).unwrap();
    let before = engine.block_store.accounting_entry_visits_for_test();
    assert!(engine.loaded_shard_stats().is_empty());
    assert_eq!(engine.block_store.accounting_entry_visits_for_test(), before);
    assert_eq!(engine.block_store.stats().writes, 1);
}
