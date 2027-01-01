// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
#[cfg(test)]
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::control::{
    CheckedBatchExecuteRequest, CheckedBatchExecuteResponse, CheckedExecuteRequest,
    CheckedExecuteResponse, LoadShardRequest, LoadShardResponse, UnloadShardRequest,
    UnloadShardResponse,
};
use crate::engine::reports::{
    default_storage_cache_contract, default_storage_cache_contract_empty,
    default_storage_cache_layers, default_storage_cache_semantics,
    default_storage_cold_scan_contract, default_storage_cold_scan_contract_empty,
    default_storage_cold_scan_sequence, default_storage_gc_snapshot,
    default_storage_index_contract, default_storage_index_contract_empty,
    default_storage_index_snapshot, default_storage_lifecycle_metrics,
    default_storage_lifecycle_phases, default_storage_manager_contract,
    default_storage_manager_contract_empty, default_storage_read_contract,
    default_storage_read_contract_empty, default_storage_read_sequence,
    default_storage_reclaim_contract, default_storage_reclaim_contract_empty,
    default_storage_reclaim_scope, default_storage_reclaim_semantics,
    default_storage_safety_snapshot, default_storage_topology_snapshot,
    default_storage_watermark_snapshot, default_storage_write_contract,
    default_storage_write_contract_empty, default_storage_write_sequence,
    effective_storage_tuning_from_env, storage_gc_snapshot_from_metrics,
    storage_index_snapshot_from_metrics, storage_safety_snapshot_from_metrics,
    storage_topology_snapshot_from_metrics, storage_watermark_snapshot_from_metrics,
    PublicStorageContract, PublicStorageFeatureShapes, ShardCompactionModelLayoutReport,
    ShardCompactionUtilityReport, BucketDumpFollowerReplayCursor, BucketDumpManifest,
    BucketDumpRaftSnapshotRef, StorageContractValue, StorageGcSnapshot,
    StorageIndexSnapshot, StorageLifecyclePlan, StorageLifecycleReport, StorageLifecycleRequest,
    StorageManagerCycleReport, StorageManagerCycleRequest, StorageManagerStageReport,
    StorageProductionReadinessPolicy, StorageProductionReadinessReport, StorageReclaimScope,
    StorageSafetySnapshot, StorageTopologySnapshot, StorageWatermarkSnapshot,
};
use crate::engine::TemporalEngine;
use crate::meta::{
    ServerHeartbeatResponse, ServerRuntimeLoad, ServerShardServingState, ShardCacheBudget,
    TableTopologyResponse,
};
use crate::rebalance::SchedulerLifecycleToken;
use crate::types::{
    BatchConditionalWriteResponse, BatchExecuteRequest, BatchExecuteResponse,
    BatchHashMultiGetRequest, BatchHashMultiGetResponse, BatchHashMultiSetRequest,
    BatchHashTimestampSetRequest, BatchWriteError,
    BatchWriteResponse, Command, CommandResponse, ExecuteRequest, ExecuteResponse, ShardId, Status,
};

#[path = "data_node/data_node_lifecycle.rs"]
mod lifecycle;
mod dirty_tracking;
mod borrowed_hash_rows;
mod shard_lifecycle;
mod task_execution;
mod stage_lock_measurements;
mod runtime_reports;
mod runtime_storage;
mod stage_io_probe;
mod compaction_stage;
mod round_budget;
mod slow_requests;
mod heartbeat_timeout;
mod task_output;
#[path = "data_node/data_node_worker.rs"]
mod worker;
mod storage_manager_runtime;
use self::dirty_tracking::*;
use self::shard_lifecycle::*;
use self::task_execution::*;
use self::task_output::*;
use self::worker::*;
use self::storage_manager_runtime::*;

enum SharedWriteExecution {
    Compact(BatchConditionalWriteResponse),
    Expanded(BatchExecuteResponse),
}

pub use lifecycle::{decode_lifecycle_snapshot_file, encode_lifecycle_snapshot_file};
pub use round_budget::storage_manager_tick_ms;
pub use heartbeat_timeout::{server_heartbeat_timeout_ms, DEFAULT_SERVER_HEARTBEAT_TIMEOUT_MS};
pub use slow_requests::{
    slow_request_log_sample_count, slow_request_threshold_us, slow_request_threshold_us_in_force,
    slow_requests_total, DEFAULT_SLOW_REQUEST_LOG_SAMPLE_COUNT, DEFAULT_SLOW_REQUEST_THRESHOLD_US,
};
use lifecycle::{
    final_loaded_lifecycle_state, lifecycle_persistence_report_for_path, lifecycle_snapshot_inner,
    lifecycle_snapshot_path_from_env, persist_lifecycle_snapshot_inner,
    record_lifecycle_state_inner, restore_lifecycle_snapshot_from_path_inner,
    restore_lifecycle_snapshot_inner, shard_has_queued_or_running_work,
    validate_foreground_write_allowed_inner, validate_lifecycle_token_inner,
};
#[cfg(test)]
use lifecycle::{count_read_pause, lifecycle_state_blocks_writes};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataNodeRuntimeOptions {
    pub worker_threads: usize,
    pub max_queue_depth: usize,
    pub max_background_queue_depth: usize,
}

impl Default for DataNodeRuntimeOptions {
    fn default() -> Self {
        Self {
            worker_threads: 4,
            max_queue_depth: 1024,
            max_background_queue_depth: 128,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct RequestController {
    pub timeout_ms: u64,
}

impl Default for RequestController {
    fn default() -> Self {
        Self { timeout_ms: 200 }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum DataNodeTaskKind {
    Load,
    Reload,
    Unload,
    Execute,
    CheckedExecute,
    Dump,
    Compact,
    Gc,
    StorageManager,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum DataNodeTaskOutput {
    Load(LoadShardResponse),
    Reload(LoadShardResponse),
    Unload(UnloadShardResponse),
    Execute(ExecuteResponse),
    CheckedExecute(CheckedExecuteResponse),
    Dump(DumpShardResponse),
    Compact(CompactionResponse),
    Gc(GcResponse),
    StorageManager(StorageManagerResponse),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DataNodeTaskStatus {
    pub job_id: u64,
    pub kind: DataNodeTaskKind,
    pub status: Status,
    pub output: Option<DataNodeTaskOutput>,
    pub submitted_at_ms: u64,
    pub finished_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataNodeRuntimeStats {
    pub worker_threads: usize,
    pub max_queue_depth: usize,
    pub max_background_queue_depth: usize,
    pub submitted_total: u64,
    pub completed_total: u64,
    pub rejected_total: u64,
    pub rejected_background_total: u64,
    pub timed_out_total: u64,
    pub canceled_total: u64,
    pub queue_depth: usize,
    pub background_queue_depth: usize,
    pub queued_shard_count: usize,
    pub running_shard_count: usize,
    pub dirty_object_count: usize,
    pub dirty_shard_count: usize,
    pub expiry_sweeps: u64,
    pub expired_records_removed: u64,
    pub dump_runs: u64,
    pub compaction_runs: u64,
    pub gc_runs: u64,
    #[serde(default)]
    pub storage_lifecycle_runs: u64,
    #[serde(default)]
    pub storage_manager_runs: u64,
    #[serde(default)]
    pub storage_manager_loops: u64,
    /// The shard the last maintenance round ran for.
    ///
    /// `storage_manager_loops` counts rounds and cannot say WHICH shard a round chose, so a
    /// server whose loop only ever reached one of its shards looked identical to one reaching
    /// them all. That is a thing an operator needs to be able to tell, and it is also the only
    /// way to test the all-shards loop -- a counter that climbs with the interval proves nothing
    /// about coverage.
    #[serde(default)]
    pub storage_manager_last_shard_id: Option<ShardId>,
    #[serde(default)]
    pub storage_manager_prepare_runs: u64,
    /// Failed attempts across ticks and whole rounds. A tick stops on failure. A whole round continues.
    #[serde(default)]
    pub storage_manager_prepare_failures: u64,
    #[serde(rename = "storage_manager_reclaim_wal_runs", default)]
    pub storage_manager_reclaim_wal_runs: u64,
    #[serde(default)]
    pub storage_manager_expire_runs: u64,
    #[serde(default)]
    pub storage_manager_reclaim_block_runs: u64,
    #[serde(default)]
    pub storage_manager_compact_runs: u64,
    #[serde(default)]
    pub storage_manager_index_gc_runs: u64,
    /// Superseded dump manifests the reclaim_wal stage removed, right after one of its dumps.
    #[serde(default)]
    pub storage_manager_wal_stage_manifests_pruned: u64,
    /// Interrupted dump installs the reclaim_wal stage rolled forward.
    #[serde(default)]
    pub storage_manager_wal_stage_installs_rolled_forward: u64,
    /// reclaim_wal rounds whose manifest prune or install roll-forward found the shard's
    /// compaction pass lock held and skipped instead of waiting for it.
    #[serde(default)]
    pub storage_manager_wal_stage_manifest_work_skipped_busy: u64,
    /// Buckets with no write-ahead log claim (claim 0) that the reclaim_wal stage's dumps took.
    #[serde(default)]
    pub storage_manager_dump_unclaimed_buckets: u64,
    /// The same count for the last round that dumped.
    #[serde(default)]
    pub storage_manager_dump_unclaimed_buckets_last_round: u64,
    #[serde(default)]
    pub storage_manager_evict_runs: u64,
    /// Buckets the evict stage released, summed over every round that ran it.
    #[serde(default)]
    pub storage_manager_evict_buckets_released: u64,
    /// Blocks those releases dropped from memory.
    #[serde(default)]
    pub storage_manager_evict_blocks_released: u64,
    /// Victim buckets a release refused (dirty, mixed owners and so on).
    #[serde(default)]
    pub storage_manager_evict_release_refused: u64,
    /// Victim buckets the stage took, one object per bucket, whether or not their release went through.
    #[serde(default)]
    pub storage_manager_evict_objects: u64,
    /// Gauge: the resident-index bound the last round that ran the stage was held to (0 when none).
    #[serde(default)]
    pub storage_manager_evict_limit_bytes_last: u64,
    /// Records deleted during eviction, including cache-budget deletes. Releasing blocks alone adds zero.
    #[serde(default)]
    pub storage_manager_evict_dropped_objects: u64,
    /// Gauge: the shard's resident bucket index bytes after the last round that ran the evict stage.
    #[serde(default)]
    pub storage_manager_evict_resident_bytes_last: u64,
    /// Dumps that failed and were left for a later round. `dump_runs` counts the ones that
    /// completed, so a node whose dump keeps failing showed no dumps and no error.
    #[serde(default)]
    pub storage_dump_failures: u64,
    /// Expiry sweeps that failed. `expiry_sweeps` counts the rounds that ran, whatever each
    /// shard's sweep returned, so a node whose sweep keeps failing showed rounds and no error.
    #[serde(default)]
    pub expiry_sweep_failures: u64,
    /// Rounds that ended with a non-ok status (a compaction or block-GC stage reported failure).
    /// The all-shards scheduler used to drop the round report, so this was visible nowhere.
    #[serde(default)]
    pub storage_manager_failed_rounds: u64,
    /// Stages a round declined to run (disabled, no pressure, not leading, nothing to relocate),
    /// summed over rounds, so a stage that never runs shows up as a number and not as silence.
    #[serde(default)]
    pub storage_manager_stage_skips: u64,
    /// `storage_manager_stage_skips` by reason (`reclaim_wal_no_pressure`,
    /// `compact_pages_nothing_to_relocate`, ...), summed over rounds, so a stage that never runs
    /// says which gate kept it out.
    #[serde(default)]
    pub storage_manager_stage_skip_reasons: std::collections::BTreeMap<String, u64>,
    /// Rounds that took longer than the loop interval, so the loop never idled.
    #[serde(default)]
    pub storage_manager_overrun_rounds: u64,
    /// Times the tick republished the per-slab live tally, and what that cost in total and at most.
    #[serde(default)]
    pub storage_manager_slab_tally_publishes: u64,
    #[serde(default)]
    pub storage_manager_slab_tally_publish_us_total: u64,
    #[serde(default)]
    pub storage_manager_slab_tally_publish_us_max: u64,
    /// The memory stage as one figure: expire, then evict, timed together on each tick where
    /// either is switched on, idle calls included. Not a row of `storage_manager_stage_timing`,
    /// whose rows tile the tick and already hold `expire` and `evict` apart; summing those rows
    /// does not count this twice. The cache-budget stage that shares the memory slot is left out.
    #[serde(default)]
    pub storage_manager_reclaim_memory_runs: u64,
    #[serde(default)]
    pub storage_manager_reclaim_memory_us_total: u64,
    #[serde(default)]
    pub storage_manager_reclaim_memory_us_max: u64,
    /// Times the tick read slab collection's directory-listing inputs.
    #[serde(default)]
    pub storage_manager_slab_listing_reads: u64,
    /// How many of the loop's retention-owner inputs (shared-store cursors, snapshot refs, a
    /// checkpoint floor, an install floor) were non-empty on the last round. A gauge, not a
    /// counter: 0 means the loop was told of no owner, so nothing but the live set and the retained
    /// manifests holds a slab back on this server.
    #[serde(default)]
    pub storage_manager_retention_owners_configured: u64,
    /// Wall time spent inside rounds, and the longest single round, in microseconds.
    #[serde(default)]
    pub storage_manager_round_us_total: u64,
    #[serde(default)]
    pub storage_manager_round_us_max: u64,
    /// Rounds counted in the two figures above: one per tick on the tick loop (an idle tick
    /// included), one per whole round on the whole-round loop.
    #[serde(default)]
    pub storage_manager_round_runs: u64,
    /// The slowest single TICK of the tick loop, and who owned it: the longest timed piece of that
    /// tick (a stage or a periodic step, by its row name), that piece's time, and the part of the
    /// tick that no row timed. Empty and zero until a tick has run. A whole-round loop does not
    /// write these.
    #[serde(default)]
    pub storage_manager_slowest_tick_us: u64,
    #[serde(default)]
    pub storage_manager_slowest_tick_owner: String,
    #[serde(default)]
    pub storage_manager_slowest_tick_owner_us: u64,
    #[serde(default)]
    pub storage_manager_slowest_tick_unattributed_us: u64,
    /// Per stage, summed over rounds: how many rounds ran it, the time in it, the longest. The
    /// per-round report carries these, and the scheduler drops the report, so a running server
    /// could not say which stage its round time went to.
    #[serde(default)]
    pub storage_manager_stage_timing: std::collections::BTreeMap<String, StorageManagerStageTiming>,
    /// What the loop's dumps wrote, summed over rounds: the buckets they covered, the logical bytes
    /// of those buckets, and the time inside the dump call (total and longest single dump, in
    /// microseconds). The reclaim stage's time includes the dump; this is the dump alone.
    #[serde(default)]
    pub storage_manager_dump_buckets: u64,
    #[serde(default)]
    pub storage_manager_dump_logical_bytes: u64,
    #[serde(default)]
    pub storage_manager_dump_us_total: u64,
    #[serde(default)]
    pub storage_manager_dump_us_max: u64,
    /// The loop's own backlog reading from the last round it ran: the log above the oldest
    /// undumped write, the records since the last dump, the dirty buckets and the index log's size.
    /// The on-demand cycle report carries the same signals and a running server never runs one.
    #[serde(default)]
    pub storage_manager_loop_wal_bytes: u64,
    #[serde(default)]
    pub storage_manager_loop_undumped_wal_records: u64,
    #[serde(default)]
    pub storage_manager_loop_dirty_buckets: u64,
    #[serde(default)]
    pub storage_manager_loop_index_log_bytes: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct StorageManagerStageTiming {
    pub rounds_executed: u64,
    pub total_us: u64,
    pub max_us: u64,
    /// Summed over the rounds that ran this stage. Read these only when
    /// `allocations_were_counted` is true -- see the note on the span's own fields.
    #[serde(default)]
    pub alloc_calls: u64,
    #[serde(default)]
    pub alloc_bytes: u64,
    #[serde(default)]
    pub allocations_were_counted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataNodePreflightReport {
    pub status: Status,
    pub stats: DataNodeRuntimeStats,
    #[serde(default)]
    pub lifecycle: DataNodeLifecycleReport,
    #[serde(default)]
    pub lifecycle_persistence: DataNodeLifecyclePersistenceReport,
    pub metaserver: DataNodeMetaHeartbeatReport,
    pub topology_validation: DataNodeTopologyValidationReport,
    pub queued_workers: Vec<ShardWorkerInfo>,
    pub dirty_shards: Vec<ShardId>,
    /// Per-shard dirty routing-bucket counts (see [`DataNodeRuntime::dirty_objects`]).
    pub dirty_objects: Vec<DirtyShardInfo>,
    pub degraded_reasons: Vec<String>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataNodeLifecyclePersistenceReport {
    pub enabled: bool,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub last_restore_status: Option<Status>,
    pub last_restore_at_ms: u64,
    pub restore_success_total: u64,
    pub restore_failure_total: u64,
    #[serde(default)]
    pub last_persist_status: Option<Status>,
    pub last_persist_at_ms: u64,
    pub persist_success_total: u64,
    pub persist_failure_total: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataNodeLifecycleReport {
    #[serde(default)]
    pub public_storage_contract: PublicStorageContract,
    #[serde(default)]
    pub public_storage_feature_shapes: PublicStorageFeatureShapes,
    #[serde(default = "effective_storage_tuning_from_env")]
    pub effective_storage_tuning: BTreeMap<String, StorageContractValue>,
    #[serde(default = "default_storage_lifecycle_metrics")]
    pub storage_lifecycle_metrics: BTreeMap<String, u64>,
    #[serde(default = "default_storage_write_contract_empty")]
    pub storage_write_contract: BTreeMap<String, StorageContractValue>,
    #[serde(default = "default_storage_read_contract_empty")]
    pub storage_read_contract: BTreeMap<String, StorageContractValue>,
    #[serde(default = "default_storage_cold_scan_contract_empty")]
    pub storage_cold_scan_contract: BTreeMap<String, StorageContractValue>,
    #[serde(default = "default_storage_manager_contract_empty")]
    pub storage_manager_contract: BTreeMap<String, StorageContractValue>,
    #[serde(default = "default_storage_index_contract_empty")]
    pub storage_index_contract: BTreeMap<String, StorageContractValue>,
    #[serde(default = "default_storage_cache_contract_empty")]
    pub storage_cache_contract: BTreeMap<String, StorageContractValue>,
    #[serde(default = "default_storage_reclaim_contract_empty")]
    pub storage_reclaim_contract: BTreeMap<String, StorageContractValue>,
    #[serde(default = "default_storage_safety_snapshot")]
    pub storage_safety_snapshot: StorageSafetySnapshot,
    #[serde(default = "default_storage_watermark_snapshot")]
    pub storage_watermark_snapshot: StorageWatermarkSnapshot,
    #[serde(default = "default_storage_gc_snapshot")]
    pub storage_gc_snapshot: StorageGcSnapshot,
    #[serde(default = "default_storage_index_snapshot")]
    pub storage_index_snapshot: StorageIndexSnapshot,
    #[serde(default = "default_storage_topology_snapshot")]
    pub storage_topology_snapshot: StorageTopologySnapshot,
    #[serde(default = "default_storage_write_sequence")]
    pub storage_write_sequence: Vec<String>,
    #[serde(default = "default_storage_read_sequence")]
    pub storage_read_sequence: Vec<String>,
    #[serde(default = "default_storage_cold_scan_sequence")]
    pub storage_cold_scan_sequence: Vec<String>,
    #[serde(default = "default_storage_lifecycle_phases")]
    pub storage_lifecycle_phases: Vec<String>,
    #[serde(default = "default_storage_cache_layers")]
    pub storage_cache_layers: Vec<String>,
    #[serde(default = "default_storage_cache_semantics")]
    pub storage_cache_semantics: Vec<String>,
    #[serde(default = "default_storage_reclaim_semantics")]
    pub storage_reclaim_semantics: Vec<String>,
    #[serde(default = "default_storage_reclaim_scope")]
    pub storage_reclaim_scope: StorageReclaimScope,
    pub loaded_shard_count: usize,
    pub serving_count: usize,
    pub readonly_count: usize,
    pub queued_count: usize,
    pub running_count: usize,
    pub unloading_count: usize,
    pub failed_count: usize,
    pub max_load_version: u64,
    pub shards: Vec<ServerShardServingState>,
    #[serde(default)]
    pub transitions: Vec<DataNodeShardLifecycleState>,
}

impl Default for DataNodeLifecycleReport {
    fn default() -> Self {
        Self {
            public_storage_contract: PublicStorageContract::default(),
            public_storage_feature_shapes: PublicStorageFeatureShapes::default(),
            effective_storage_tuning: effective_storage_tuning_from_env(),
            storage_lifecycle_metrics: default_storage_lifecycle_metrics(),
            storage_write_contract: default_storage_write_contract_empty(),
            storage_read_contract: default_storage_read_contract_empty(),
            storage_cold_scan_contract: default_storage_cold_scan_contract_empty(),
            storage_manager_contract: default_storage_manager_contract_empty(),
            storage_index_contract: default_storage_index_contract_empty(),
            storage_cache_contract: default_storage_cache_contract_empty(),
            storage_reclaim_contract: default_storage_reclaim_contract_empty(),
            storage_safety_snapshot: default_storage_safety_snapshot(),
            storage_watermark_snapshot: default_storage_watermark_snapshot(),
            storage_gc_snapshot: default_storage_gc_snapshot(),
            storage_index_snapshot: default_storage_index_snapshot(),
            storage_topology_snapshot: default_storage_topology_snapshot(),
            storage_write_sequence: default_storage_write_sequence(),
            storage_read_sequence: default_storage_read_sequence(),
            storage_cold_scan_sequence: default_storage_cold_scan_sequence(),
            storage_lifecycle_phases: default_storage_lifecycle_phases(),
            storage_cache_layers: default_storage_cache_layers(),
            storage_cache_semantics: default_storage_cache_semantics(),
            storage_reclaim_semantics: default_storage_reclaim_semantics(),
            storage_reclaim_scope: default_storage_reclaim_scope(),
            loaded_shard_count: 0,
            serving_count: 0,
            readonly_count: 0,
            queued_count: 0,
            running_count: 0,
            unloading_count: 0,
            failed_count: 0,
            max_load_version: 0,
            shards: Vec::new(),
            transitions: Vec::new(),
        }
    }
}

fn data_node_storage_lifecycle_metrics(stats: &DataNodeRuntimeStats) -> BTreeMap<String, u64> {
    let mut metrics = default_storage_lifecycle_metrics();
    metrics.insert(
        "storage_manager_prepare_count".to_string(),
        stats.storage_manager_prepare_runs,
    );
    metrics.insert(
        "storage_manager_reclaim_count".to_string(),
        stats
            .storage_manager_reclaim_wal_runs
            .saturating_add(stats.storage_manager_reclaim_block_runs),
    );
    metrics.insert(
        "storage_manager_evict_count".to_string(),
        stats.storage_manager_evict_runs,
    );
    metrics.insert(
        "storage_manager_expire_count".to_string(),
        stats.storage_manager_expire_runs,
    );
    metrics.insert(
        "storage_manager_page_gc_count".to_string(),
        stats
            .storage_manager_reclaim_block_runs
            .saturating_add(stats.gc_runs),
    );
    metrics.insert(
        "storage_manager_block_gc_count".to_string(),
        stats
            .storage_manager_reclaim_block_runs
            .saturating_add(stats.gc_runs),
    );
    metrics.insert(
        "storage_manager_compaction_count".to_string(),
        stats
            .storage_manager_compact_runs
            .saturating_add(stats.compaction_runs),
    );
    metrics.insert(
        "storage_manager_index_gc_count".to_string(),
        stats.storage_manager_index_gc_runs,
    );
    metrics.insert(
        "storage_manager_wal_stage_manifests_pruned_count".to_string(),
        stats.storage_manager_wal_stage_manifests_pruned,
    );
    metrics.insert(
        "storage_manager_wal_stage_installs_rolled_forward_count".to_string(),
        stats.storage_manager_wal_stage_installs_rolled_forward,
    );
    metrics.insert(
        "storage_manager_wal_stage_manifest_work_skipped_busy_count".to_string(),
        stats.storage_manager_wal_stage_manifest_work_skipped_busy,
    );
    metrics.insert(
        "storage_manager_dump_unclaimed_bucket_count".to_string(),
        stats.storage_manager_dump_unclaimed_buckets,
    );
    metrics.insert(
        "storage_manager_dump_unclaimed_buckets_last_round".to_string(),
        stats.storage_manager_dump_unclaimed_buckets_last_round,
    );
    metrics.insert(
        "storage_manager_delayed_destroy_count".to_string(),
        stats.storage_manager_reclaim_block_runs,
    );
    metrics.insert(
        "storage_manager_follower_cursor_safety_count".to_string(),
        stats.storage_manager_reclaim_block_runs,
    );
    metrics.insert(
        "storage_manager_watermark_progress_count".to_string(),
        stats
            .storage_lifecycle_runs
            .saturating_add(stats.storage_manager_loops),
    );
    metrics.insert("cache_refills".to_string(), stats.load_safe_count_hint());
    metrics.insert(
        "cache_invalidations".to_string(),
        stats.dirty_object_count as u64,
    );
    metrics.insert(
        "cache_writeback_queue_depth".to_string(),
        stats.background_queue_depth as u64,
    );
    metrics.insert(
        "cache_writeback_rejections".to_string(),
        stats.rejected_background_total,
    );
    metrics.insert(
        "tombstone_records".to_string(),
        stats.expired_records_removed,
    );
    metrics.insert(
        "stale_page_tombstones".to_string(),
        stats.storage_manager_reclaim_block_runs,
    );
    metrics.insert(
        "stale_block_tombstones".to_string(),
        stats.storage_manager_reclaim_block_runs,
    );
    metrics.insert("stale_pages_rewritten".to_string(), stats.compaction_runs);
    metrics.insert("stale_blocks_rewritten".to_string(), stats.compaction_runs);
    metrics.insert("append_watermark".to_string(), stats.completed_total);
    metrics.insert(
        "compaction_watermark".to_string(),
        stats
            .storage_manager_compact_runs
            .saturating_add(stats.compaction_runs),
    );
    metrics
}

fn apply_shard_storage_metrics(
    metrics: &mut BTreeMap<String, u64>,
    shards: &[ServerShardServingState],
) {
    fn add(metrics: &mut BTreeMap<String, u64>, name: &str, value: u64) {
        let entry = metrics.entry(name.to_string()).or_insert(0);
        *entry = entry.saturating_add(value);
    }

    for shard in shards {
        let storage = &shard.storage;
        // ONE VARIABLE WHERE THERE WERE TWO, because the page-spelled stat the first one read
        // is retired and both were reading one quantity under two names.
        let block_entries = storage
            .block_index_entries
            .max(shard.total_records as u64);
        let object_entries = storage.object_index_entries.max(shard.total_records as u64);
        // NOT `storage.bucket_entries`: that is the routing RANGE, so this metric reported
        // u32::MAX per shard -- summed across shards -- regardless of the real index size.
        let bucket_entries = storage
            .bucket_index_resident_entries
            .max(shard.dirty_bucket_count);
        add(metrics, "object_index_entry_count", object_entries);
        add(metrics, "slot_index_entry_count", bucket_entries);
        add(metrics, "slot_object_ref_count", object_entries);
        add(metrics, "slot_page_ref_count", block_entries);
        add(metrics, "page_index_entry_count", block_entries);
        add(metrics, "block_index_entry_count", block_entries);
        add(metrics, "page_address_count", block_entries);
        add(metrics, "block_reads", storage.block_reads);
        add(
            metrics,
            "block_writes",
            storage.block_writes.max(block_entries),
        );
        add(metrics, "bytes_read", storage.bytes_read);
        add(
            metrics,
            "bytes_written",
            storage.bytes_written.max(shard.block_store_bytes_written),
        );
        add(metrics, "append_watermark", shard.wal_sequence);
        add(
            metrics,
            "compaction_watermark",
            storage.compaction_watermark,
        );
        add(metrics, "storage_zone_count", storage.storage_slab_count);
        add(
            metrics,
            "active_storage_zones",
            storage.active_storage_slabs,
        );
        add(
            metrics,
            "sealed_storage_zones",
            storage.sealed_storage_slabs,
        );
        add(
            metrics,
            "stream_segment_count",
            storage.stream_slab_count,
        );
        // THE SPACE AND STALENESS TERMS, which were on the RPC status and reachable by nothing
        // that scrapes. Every one is a byte or a count, so `add`'s cross-shard sum is the right
        // aggregation for it.
        //
        // AND DELIBERATELY NO RATIOS. `add` sums across shards, and a parts-per-million figure does
        // not sum -- ten shards at 1.000x would export 10,000,000 ppm. The scar three lines above
        // is the same shape: a per-shard constant summed into nonsense, and its note says "Nothing
        // asserted it, which is why it stayed that way". So the terms go out and the consumer
        // divides, which is also why the status publishes them:
        //
        //     block_space_amplification = non_purged_physical_bytes / live_block_bytes
        //     live / stale shares       = live_block_bytes / non_purged_physical_bytes
        //     discard backlog           = pending_discard_bytes / stale_bytes_recorded
        //     recorded space            = (live + pending_discard) / live
        //
        // `a_ratio_is_never_exported_as_a_summed_metric` asserts the absence, because an absence is
        // the one thing a reader of this list cannot check by looking.
        add(metrics, "storage_live_block_bytes", storage.live_block_bytes);
        add(
            metrics,
            "storage_non_purged_physical_bytes",
            storage.non_purged_physical_bytes,
        );
        add(metrics, "storage_logical_bytes_written", storage.logical_bytes_written);
        add(metrics, "storage_stale_bytes_recorded", storage.stale_bytes_recorded);
        add(metrics, "storage_stale_bytes_discarded", storage.stale_bytes_discarded);
        add(metrics, "storage_pending_discard_bytes", storage.pending_discard_bytes);
        add(
            metrics,
            "storage_pending_discard_block_refs",
            storage.pending_discard_block_refs,
        );
        // THE THREE CAUSES, which sum to the recorded total. Published separately because the same
        // total means rewrite pressure or a shrinking live set depending on which it is, and a
        // scrape that only has the total cannot tell those apart.
        add(
            metrics,
            "storage_stale_bytes_by_overwrite",
            storage.stale_bytes_by_overwrite,
        );
        add(metrics, "storage_stale_bytes_by_removal", storage.stale_bytes_by_removal);
        add(metrics, "storage_stale_bytes_by_sweep", storage.stale_bytes_by_sweep);
        add(
            metrics,
            "storage_discard_candidate_bytes",
            storage.discard_candidate_bytes,
        );
        add(
            metrics,
            "storage_discard_candidate_zones",
            storage.discard_candidate_slabs,
        );
        add(
            metrics,
            "storage_compaction_candidate_bytes",
            storage.compaction_candidate_bytes,
        );
        add(
            metrics,
            "storage_compaction_candidate_zones",
            storage.compaction_candidate_slabs,
        );
        add(
            metrics,
            "storage_compaction_candidate_range_count",
            storage.compaction_candidate_range_count,
        );
        // THE BEST CANDIDATE'S BYTES, AND NOT ITS RATIO. A byte figure sums across shards; the
        // ratio beside it on the status does not, and this exporter sums -- so the ratio stays
        // where it is per-shard and means something. Same rule as the amplification figures.
        add(
            metrics,
            "storage_best_compaction_candidate_bytes",
            storage.best_compaction_candidate_bytes,
        );
        // NODE-LEVEL RECLAIM COUNTS, WHERE THE PARTICIPANT IS A SHARD.
        //
        // The surface this follows counts participants under reclaim pressure, participants
        // offering a candidate, and so on -- and its participant is a chunk server. OURS IS A
        // SHARD: a node owns many, each with its own slabs, its own stale record and its own
        // reclaim decision. So these are real counts here, not degenerate ones, and this loop is
        // already walking the population they count over.
        //
        // Each is a count of shards, so `add`'s cross-shard sum is exactly right. What is NOT here
        // is any notion of WHICH shard holds the best candidate: that is an identity, and an
        // identity has no sum, so it would be the same category error as exporting a ppm ratio
        // through a summing aggregator. `a_ratio_is_never_exported_as_a_summed_metric` covers both.
        if storage.compaction_recommended {
            add(metrics, "storage_shards_recommending_compaction", 1);
        }
        if storage.compaction_candidate_slabs > 0 {
            add(metrics, "storage_shards_offering_a_compaction_candidate", 1);
        }
        // THE PLACEMENT CAVEAT, COUNTED. Per shard it says whether that shard's WHERE figures are
        // exact; across a node what an operator needs is how many shards are affected, because a
        // dashboard built on the candidate counts is wrong by an unknown amount on exactly those.
        if storage.dropped_discard_range_count > 0 {
            add(metrics, "storage_shards_with_truncated_placement", 1);
        }
        add(
            metrics,
            "storage_merged_discard_range_count",
            storage.merged_discard_range_count,
        );
        add(metrics, "storage_fragmented_range_count", storage.fragmented_range_count);
        // THE PLACEMENT CAVEAT, and the reason it belongs in a scrape rather than only in the RPC:
        // non-zero means the per-slab cap truncated the range attribution, so every WHERE figure
        // above is a lower bound. A dashboard built on the candidate counts needs to know that, and
        // only this key can tell it.
        add(
            metrics,
            "storage_dropped_discard_range_count",
            storage.dropped_discard_range_count,
        );
        add(metrics, "storage_stale_zones_tracked", storage.stale_slabs_tracked);
        add(metrics, "storage_stale_zones_pruned", storage.stale_slabs_pruned);
        add(
            metrics,
            "storage_zone_total_bytes",
            storage.storage_slab_total_bytes,
        );
        add(
            metrics,
            "storage_zone_used_bytes",
            storage.storage_slab_used_bytes,
        );
        add(
            metrics,
            "storage_zone_stale_bytes",
            storage.storage_slab_stale_bytes,
        );
    }
}

trait DataNodeRuntimeStatsHints {
    fn load_safe_count_hint(&self) -> u64;
}

impl DataNodeRuntimeStatsHints for DataNodeRuntimeStats {
    fn load_safe_count_hint(&self) -> u64 {
        self.dump_runs
            .saturating_add(self.storage_lifecycle_runs)
            .saturating_add(self.storage_manager_runs)
    }
}

fn data_node_storage_contracts_from_metrics(
    metrics: &BTreeMap<String, u64>,
) -> (
    BTreeMap<String, StorageContractValue>,
    BTreeMap<String, StorageContractValue>,
    BTreeMap<String, StorageContractValue>,
    BTreeMap<String, StorageContractValue>,
    BTreeMap<String, StorageContractValue>,
    BTreeMap<String, StorageContractValue>,
    BTreeMap<String, StorageContractValue>,
) {
    (
        default_storage_write_contract(metrics),
        default_storage_read_contract(metrics),
        default_storage_cold_scan_contract(metrics),
        default_storage_manager_contract(metrics),
        default_storage_index_contract(metrics),
        default_storage_cache_contract(metrics),
        default_storage_reclaim_contract(metrics),
    )
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataNodeGrpcStreamingContract {
    pub service_name: String,
    pub execute_stream_method: String,
    pub lifecycle_callback_stream_method: String,
    pub job_status_stream_method: String,
    pub bidirectional_streaming: bool,
    pub callback_ack_required: bool,
    pub tonic_surface_ready: bool,
}

impl Default for DataNodeGrpcStreamingContract {
    fn default() -> Self {
        Self {
            service_name: "temporalstore.v1.DataNodeService".to_string(),
            execute_stream_method: "ExecuteStream".to_string(),
            lifecycle_callback_stream_method: "LifecycleCallbacks".to_string(),
            job_status_stream_method: "WatchJobStatus".to_string(),
            bidirectional_streaming: true,
            callback_ack_required: true,
            tonic_surface_ready: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DistributedAdmissionPeerSnapshot {
    pub node_id: String,
    pub shard_id: ShardId,
    pub topology_version: u64,
    pub window_start_ms: u64,
    pub read_count: u64,
    pub write_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DistributedAdmissionDecision {
    pub shard_id: ShardId,
    pub status: Status,
    pub topology_version: u64,
    pub participating_nodes: usize,
    pub aggregate_read_count: u64,
    pub aggregate_write_count: u64,
    pub read_budget: u64,
    pub write_budget: u64,
    pub read_allowed: bool,
    pub write_allowed: bool,
    pub reasons: Vec<String>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MultiProcessLifecycleValidationReport {
    pub node_count: usize,
    pub load_validated: bool,
    pub reload_validated: bool,
    pub unload_validated: bool,
    pub restart_restore_validated: bool,
    pub all_nodes_have_persistence: bool,
    pub passed: bool,
    pub blockers: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataNodeLifecycleSnapshot {
    pub format_version: u32,
    #[serde(default)]
    pub transitions: Vec<DataNodeShardLifecycleState>,
    #[serde(default)]
    pub tokens: Vec<SchedulerLifecycleToken>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataNodeShardLifecycleState {
    pub shard_id: ShardId,
    pub state: String,
    pub operation: String,
    pub load_version: u64,
    pub updated_at_ms: u64,
    #[serde(default)]
    pub last_status: Option<Status>,
    #[serde(default)]
    pub scheduler_task_id: Option<u64>,
    #[serde(default)]
    pub scheduler_generation: Option<u64>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataNodeTopologyValidationReport {
    pub loaded_shard_count: usize,
    pub loaded_shards: Vec<ShardId>,
    pub last_meta_topology_version: u64,
    #[serde(default)]
    pub authoritative_topology_version: u64,
    #[serde(default)]
    pub validated_against_metaserver: bool,
    #[serde(default)]
    pub mismatch_count: usize,
    #[serde(default)]
    pub missing_in_meta: Vec<ShardId>,
    #[serde(default)]
    pub mismatches: Vec<DataNodeTopologyMismatch>,
    pub validation_limited: bool,
    pub limitation_reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataNodeTopologyMismatch {
    pub shard_id: ShardId,
    pub kind: String,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataNodeMetaHeartbeatReport {
    pub last_heartbeat_at_ms: u64,
    pub last_status: Status,
    pub last_topology_version: u64,
    pub last_server_state: String,
    pub forbid_auto_register: bool,
    pub consecutive_failures: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cache_budgets: Vec<ShardCacheBudget>,
}

impl Default for DataNodeMetaHeartbeatReport {
    fn default() -> Self {
        Self {
            last_heartbeat_at_ms: 0,
            last_status: Status::ok(),
            last_topology_version: 0,
            last_server_state: String::new(),
            forbid_auto_register: false,
            consecutive_failures: 0,
            cache_budgets: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardWorkerInfo {
    pub shard_id: ShardId,
    pub worker_index: usize,
    pub worker_threads: usize,
}

/// One loaded shard's dirty routing-bucket count, read from the engine's dirty set.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DirtyShardInfo {
    pub shard_id: ShardId,
    pub dirty_buckets: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DumpShardRequest {
    pub shard_id: ShardId,
    #[serde(default)]
    pub selected_routing_buckets: Vec<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DumpShardResponse {
    pub status: Status,
    pub shard_id: ShardId,
    pub index_bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket_dump_manifest: Option<BucketDumpManifest>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CompactionRequest {
    pub shard_id: ShardId,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CompactionResponse {
    pub status: Status,
    pub shard_id: ShardId,
    pub compacted_objects: usize,
    /// Bytes the round copied onto the fresh slab, verbatim.
    ///
    /// `compacted_objects` beside it is the round's relocation COUNT (it carries the shard
    /// report's `rewritten_block_refs`); this is what those relocations moved. Two rounds with
    /// the same count can differ by orders of magnitude here, which is why the count alone
    /// cannot say what a round cost.
    #[serde(default)]
    pub relocated_bytes: u64,
    #[serde(default)]
    pub rewritten_object_blocks: usize,
    #[serde(default)]
    #[serde(rename = "tombstoned_object_ids_before")]
    pub delete_marked_object_ids_before: u64,
    #[serde(default)]
    #[serde(rename = "tombstoned_object_ids_after")]
    pub delete_marked_object_ids_after: u64,
    #[serde(default)]
    pub model_layouts: Vec<ShardCompactionModelLayoutReport>,
    #[serde(default)]
    pub previous_block_slab_id: u64,
    #[serde(default)]
    pub compacted_block_slab_id: u64,
    #[serde(default)]
    pub stale_block_slab_ids: Vec<u64>,
    #[serde(default)]
    pub before: ShardCompactionUtilityReport,
    #[serde(default)]
    pub after: ShardCompactionUtilityReport,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GcRequest {
    pub shard_id: ShardId,
    #[serde(rename = "retain_wal_from_sequence", default)]
    pub retain_wal_from_sequence: Option<u64>,
    #[serde(default)]
    pub retain_index_log_from_sequence: Option<u64>,
    #[serde(default)]
    pub retain_block_slabs_from_id: Option<u64>,
    /// Move reclaimed slabs into quarantine instead of unlinking them there and then.
    ///
    /// Defaults to false, which is what this RPC has always done. The storage-manager cycle
    /// quarantines, and the periodic loop now asks for the same thing; an operator collecting by
    /// hand keeps the immediate unlink, because the space is usually why they called.
    #[serde(default)]
    pub block_gc_delayed_destroy: bool,
    /// Drop the resident copies the round's removed slabs could have (the loop's setting).
    ///
    /// False no longer drops the shard's cache: a collection drops nothing either way, because a
    /// block is keyed by an address a rewrite never reuses. Kept for the request's wire shape.
    #[serde(default)]
    pub block_gc_invalidate_removed_slabs_only: bool,
    /// Retention owners the dependency plan holds a slab for. The loop fills them from its
    /// options; an operator reclaim leaves them empty, which asks nothing beyond the live set and
    /// the retained manifests it has always honoured.
    ///
    /// Any owner present narrows the slabs offered for quarantine to the ones the dependency plan
    /// calls reclaimable, so a slab one of them still names is never set aside. Quarantine renames
    /// the slab out of the store, so holding the purge back is not enough: a reader of the pinned
    /// slab would find it gone for the whole grace.
    #[serde(default)]
    pub block_gc_shared_store_cursors: Vec<crate::engine::reports::StorageBlockGcReplayCursor>,
    #[serde(default)]
    pub block_gc_raft_snapshot_refs: Vec<crate::engine::reports::BucketDumpRaftSnapshotRef>,
    #[serde(default)]
    pub block_gc_checkpoint_floor_slab_id: Option<u64>,
    #[serde(default)]
    pub block_gc_raft_install_floor_slab_id: Option<u64>,
    /// Candidate slabs this collection examines before it yields. 0 examines every candidate.
    #[serde(default)]
    pub block_gc_max_scan_slabs_per_round: usize,
    /// Examine only candidates with a slab id above this one: where the previous bounded
    /// collection stopped.
    #[serde(default)]
    pub block_gc_scan_after_slab_id: Option<u64>,
    /// Build the shard's lifecycle plan after the reclaim and return it in the response.
    ///
    /// Off by default. The plan is a survey of the whole shard, and building it at the end of every
    /// round put a pass over every index entry after work that had often found nothing to do. The
    /// periodic loop surveys the shard once per round for its own decisions and does not read this
    /// one; an operator who wants the post-reclaim picture asks for it.
    #[serde(default)]
    pub include_lifecycle_plan: bool,
    /// Slabs one round may destroy. 0 means NO BOUND.
    ///
    /// THREE BOUNDS THAT EXISTED ONLY ON THE OTHER PIPELINE. `StorageManagerCycleRequest` has
    /// carried all three, and `run_storage_manager_cycle` passes them into `BlockStoreGcPolicy` --
    /// but that pipeline runs on an inbound `TaskRequest::StorageManager`. The PERIODIC loop a
    /// server starts (`start_storage_manager_scheduler_for_all_shards` ->
    /// `run_storage_manager_once`) builds THIS request instead, and it had no field for any of
    /// them, so its block-GC stage reached `gc_slabs_before_with_live_refs` and its
    /// delayed-destroy sibling -- the two entries that take no policy at all. A bound reachable
    /// only from the other pipeline bounds nothing on this one, which is the same reason
    /// `eviction_count_limit` and `index_resident_limit_bytes` had to be added to
    /// `StorageManagerOptions`.
    ///
    /// 0 IS THE DECODE DEFAULT, so an operator reclaim RPC selects exactly the slabs it selected
    /// before -- exactly, not approximately: under an all-zero policy `gc_policy_plan` admits
    /// every candidate it is offered, and its candidate predicate (`gc_utility_candidates`:
    /// below the retention floor, not current, not live) is the removal predicate in
    /// `gc_slabs_before_with_live_refs_selected` minus the live-bytes tally, which that function
    /// still applies afterwards. So the selected set it hands back is the set the unpoliced entry
    /// would have removed.
    #[serde(default)]
    pub block_gc_max_destroy_slabs_per_round: usize,
    /// Physical bytes one round may destroy. 0 means NO BOUND.
    ///
    /// A SPENDING bound when set: `gc_policy_plan` asks whether the budget has already been spent,
    /// never whether this candidate would overshoot it, so the first candidate of a round is
    /// always admitted and no value here can switch the stage off.
    #[serde(default)]
    pub block_gc_max_destroy_physical_bytes_per_round: u64,
    /// Garbage floor in basis points. 0 collects every eligible slab.
    ///
    /// Inert at any setting today, and recorded here rather than left out so the two pipelines
    /// build the same policy from the same three fields: a collector candidate is a slab no live
    /// block points at, so it reads 10,000 bp of garbage and clears every floor.
    /// `can_the_block_gc_garbage_floor_bind` is what fails if something starts offering this
    /// stage a partially live slab.
    #[serde(default)]
    pub block_gc_min_slab_garbage_basis_points: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GcResponse {
    pub status: Status,
    pub shard_id: ShardId,
    pub collected_objects: usize,
    pub cache_entries_removed: usize,
    pub cache_disk_bytes_removed: u64,
    #[serde(rename = "wal_records_removed")]
    pub wal_records_removed: usize,
    pub index_log_records_removed: usize,
    pub block_slabs_removed: usize,
    #[serde(default)]
    pub block_slabs_removed_physical_bytes: u64,
    #[serde(default)]
    pub block_slabs_retained_physical_bytes: u64,
    #[serde(default)]
    pub block_slabs_retained_live: usize,
    #[serde(default)]
    pub block_slabs_retained_live_physical_bytes: u64,
    /// The reclaims below were bounded by a durable-index proof: bucket dumps covering every
    /// live generation. False means the requested sequences were taken on trust, which is what
    /// this endpoint has always done and what a never-dumped shard still gets.
    #[serde(default)]
    pub gc_durable_index_backed: bool,
    /// That proof narrowed the WAL reclaim -- records the caller asked to drop are still held,
    /// because the durable index does not yet reflect them.
    #[serde(default)]
    pub wal_gc_clamped_by_durable_index: bool,
    /// That proof narrowed the index-log reclaim, for the same reason. These records carry the
    /// addresses a served index is rebuilt from, so a premature drop loses where data lives.
    #[serde(default)]
    pub index_log_gc_clamped_by_durable_index: bool,
    /// Candidate slabs this collection examined.
    #[serde(default)]
    pub block_gc_scan_examined_slabs: usize,
    /// The highest candidate slab id it examined, when it examined any.
    #[serde(default)]
    pub block_gc_scan_last_block_slab_id: Option<u64>,
    /// Every candidate above the starting point was examined. False means a bounded
    /// collection stopped with more to look at.
    #[serde(default = "default_true")]
    pub block_gc_scan_complete: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle_plan: Option<StorageLifecyclePlan>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StorageManagerOptions {
    #[serde(default = "default_storage_manager_max_dump_buckets_per_round")]
    pub max_dump_buckets_per_round: usize,
    /// How many dirty objects a dump round takes before it stops selecting more buckets, once
    /// its bucket count has not already stopped it. A bucket is still taken whole -- this only
    /// bounds how many MORE buckets are added after the first -- so a round over dense buckets
    /// stops on its objects before its bucket cap runs out, the same property
    /// gives compaction (COMPACTION_ROUND_OBJECTS). 0 means unbounded.
    #[serde(default = "default_storage_manager_max_dump_objects_per_round")]
    pub max_dump_objects_per_round: u64,
    /// How much log must be undumped before a dump is worth taking.
    ///
    /// A bucket is dumped, dirtied again by the next write, and dumped again -- so writing one key
    /// repeatedly cost one block write per write. Waiting lets those writes merge into a single
    /// dump. What the wait buys back is a longer log to replay after a restart, and nothing else:
    /// the records are durable in the log either way.
    #[serde(
        rename = "min_undumped_wal_records",
        default = "default_storage_manager_min_undumped_wal_records"
    )]
    pub min_undumped_wal_records: u64,
    /// Durable write-ahead log bytes that release the dump whatever the record count says.
    #[serde(default = "default_storage_manager_min_undumped_wal_bytes")]
    pub min_undumped_wal_bytes: u64,
    #[serde(default)]
    pub stale_block_slab_pressure: usize,
    #[serde(default)]
    pub reclaimable_physical_bytes_pressure: u64,
    /// Compaction runs only while the store's space utility -- live bytes over the bytes of every
    /// sealed slab -- is strictly below this, in basis points. Half by default. 0 switches the gate
    /// off, so compaction is always due.
    #[serde(default = "default_storage_manager_compaction_space_utility_threshold_basis_points")]
    pub compaction_space_utility_threshold_basis_points: u64,
    #[serde(default = "default_storage_manager_stage_enabled")]
    pub enable_prepare: bool,
    /// Publish dirty-slot dumps. Physical log retirement is controlled by `enable_block_gc`.
    #[serde(rename = "enable_wal_reclaim", default = "default_storage_manager_stage_enabled")]
    pub enable_wal_reclaim: bool,
    #[serde(default = "default_storage_manager_stage_enabled")]
    pub enable_expire: bool,
    /// Collect page-store garbage and published log prefixes, subject to retention fences.
    #[serde(default = "default_storage_manager_stage_enabled")]
    pub enable_block_gc: bool,
    #[serde(default = "default_storage_manager_stage_enabled")]
    pub enable_block_compaction: bool,
    #[serde(default = "default_storage_manager_stage_enabled")]
    pub enable_index_gc: bool,
    #[serde(default = "default_storage_manager_stage_enabled")]
    pub enable_metrics_reap: bool,
    /// How many buckets one reap reads gauges for. The sweep resumes where the last round
    /// stopped, so a shard of any size is covered over several rounds at a fixed cost per round.
    /// Zero turns the per-bucket gauges off and leaves the rest of the reap running.
    #[serde(default = "default_reap_metrics_max_buckets_per_round")]
    pub reap_metrics_max_buckets_per_round: usize,
    /// Enable pressure-driven eviction. With no nonzero memory limit configured, it does no work.
    #[serde(default = "default_storage_manager_stage_enabled")]
    pub enable_evict: bool,
    /// Resident-index bytes above which eviction acts. Zero disables this limit.
    ///
    /// THE QUANTITY IS `bucket_index_resident_bytes(shard_id)`, and nothing else. One term, and it
    /// belongs to the shard this setting is gating. `StorageManagerPressureSnapshot::\
    /// eviction_memory_pressure_bytes` publishes exactly it, so the reported signal and the real
    /// decision are the same number.
    ///
    /// IT USED TO BE A NODE-WIDE NUMBER WEARING A PER-SHARD NAME: cache memory + cache disk + the
    /// async writeback queue's bytes and depth + the index term, with the four cache terms taken
    /// from `MultiLayerCache::stats()`, which folds every cache partition and takes no shard
    /// argument. `data_node::tests::evict_live::the_evict_gates_cache_terms_are_process_wide\
    /// _not_per_shard` measures a ten-key shard whose gate read 1,745,200 B of which 1,744,000 B --
    /// 99.93% -- was an eight-thousand-key shard's cache, against 1,200 B of its own index. So a
    /// value set here was not a property of the shard it gated: raising it to stop an idle shard
    /// evicting also stopped a fat one, and lowering it to catch a fat one made idle shards evict
    /// whenever the node's cache was warm. `the_evict_gate_reads_only_this_shards_own_bytes` is the
    /// gate that keeps the node-wide terms out.
    #[serde(default)]
    pub eviction_memory_pressure_threshold: u64,
    /// Victims per batch. Zero selects no victims and performs no eviction work.
    #[serde(default = "default_storage_manager_eviction_batch_limit")]
    pub eviction_batch_limit: usize,
    /// Dump fallback for dirty owners whose exact page state cannot be retained inline.
    /// Single-page string owners retain their address and flags without a checkpoint. Other
    /// dirty owners require a dump before release. Defaults TRUE.
    #[serde(default = "default_storage_manager_stage_enabled")]
    pub eviction_dump_before_evict: bool,
    // `eviction_delete_drop` WAS HERE, AND IT IS RETIRED RATHER THAN DEFAULTED AWAY. An operator
    // config that still sets it parses and is ignored, which is the right answer, because the
    // behaviour it selected is gone.
    //
    // WHAT IT SELECTED. It was passed straight into `apply_storage_eviction`'s `delete_drop`
    // parameter, and that arm calls `delete_record` on every live object in its victim buckets --
    // dirty or clean, dumped or not. That removes the key from every model map, from the bucket
    // index and from the expiry and seen maps (`engine.rs`, `delete_record_exact`), and the
    // model-map entry is the ONLY thing pointing at the payload block the read path resolves
    // through (`engine.rs`, the `FastPathRead::String` arm: `shard.string_address(key)` and then
    // `read_block_bytes`). The arm then writes a `CommonDelete` tombstone per dropped key and
    // anchors `applied_wal_sequence` past them, so replay observes the deletion rather than the
    // earlier write. Both of those are durability work: it did not drop a resident copy, it
    // destroyed the only reachable copy and then made the removal stick.
    //
    // ITS DOCUMENTED RISK WAS AN UNDERSTATEMENT. It said "the arm that can lose unflushed state".
    // Measured on 600 ACKNOWLEDGED keys with the dump ON -- the arm's most favourable setting, so
    // nothing it touched was unflushed -- every object in its 16 victim buckets was deleted, those
    // keys read MISSING cold, and they were still missing after a reload on a fresh engine over the
    // same directories, while keys that were never written read absent in both halves.
    //
    // AND IT HAD NO SAFE MEANING TO BE GIVEN INSTEAD, which is why it is gone rather than
    // reinterpreted. A record's resident cost splits in two. The DERIVED half -- a bucket's
    // `block_index` and object-block lookup entries -- is droppable, because
    // `reload_released_bucket` rebuilds it FROM the model maps, so a read after the drop loads it
    // back. The AUTHORITATIVE half is the model-map entry itself, and nothing can rebuild one on
    // demand: there is no per-bucket durable address map to fault in, because the persisted index
    // is written whole from a clone of the entire shard. Reclaiming the first is dump-then-drop and
    // is what `eviction_dump_before_evict` above already asks for; reclaiming the second is a
    // deletion however it is spelled. ON THE GATE'S OWN QUANTITY the deletion buys nothing either:
    // measured on one matched corpus, the releasing round and the deleting round each took the
    // resident index from 70,672 to 70,080 B -- the same 592 B -- and the deleting one also made 18
    // acknowledged keys unreachable.
    //
    // `data_node::tests::evict_dump_drop` holds both measurements, and
    // `the_memory_pressure_stage_cannot_route_into_the_arm_that_deletes` is what FAILS if a route
    // to that arm is wired back. A retired default is a value; a missing route is a property.
    /// Maximum victims across all batches of one eviction stage. Zero permits no victim work.
    #[serde(default = "default_storage_manager_eviction_count_limit")]
    pub eviction_count_limit: usize,
    /// Resident bucket-index limit in bytes. Zero disables this limit.
    /// Requires `enable_evict`; the lower nonzero memory limit controls the stage.
    #[serde(default = "default_storage_manager_index_resident_limit")]
    pub index_resident_limit_bytes: u64,
    /// Maximum in-memory buckets per expiry slice. Zero disables the hot scan.
    #[serde(default = "default_hot_expiry_limit")]
    pub max_expire_hot_buckets_per_round: usize,
    /// Maximum stored buckets per expiry slice. Zero disables the cold scan.
    #[serde(default = "default_cold_expiry_limit")]
    pub max_expire_cold_buckets_per_round: usize,
    /// Soft time budget in microseconds for expiry in the whole-round maintenance API.
    /// Each slice retains the hot/cold bounds above, with zero disabling that class.
    /// Zero takes one slice; positive budgets repeat productive slices until elapsed.
    /// A running slice is not interrupted, so one slice may exceed the time budget.
    /// The tick scheduler and direct bounded sweep remain single-slice operations.
    #[serde(default = "default_expire_round_budget_micros")]
    pub expire_round_budget_micros: u64,
    /// How many index-log records one round may reclaim.
    ///
    /// `apply_periodic_index_gc` built the cycle's request internally, so this loop could not
    /// tune it: it was fixed at the cycle's 256. That is a value chosen for an on-demand call,
    /// and a periodic loop racing live ingest is a different workload -- #1514 measured 2,000
    /// records arriving per round against 256 removed.
    ///
    /// Defaults to the cycle's constant, so the shipped behaviour is unchanged and this only
    /// makes the knob reachable.
    #[serde(default = "default_storage_manager_index_gc_max_entries_per_round")]
    pub index_gc_max_entries_per_round: usize,
    /// The live-share a round must be AT OR UNDER before it collects, in basis points
    /// (10,000ths). Zero disables the check (the shipped default): every round that clears the
    /// byte floor below collects regardless of live share, the behavior this field did not
    /// change from.
    ///
    /// The tick-driven index-log reclaim stage gated purely on an absolute unflushed-byte floor,
    /// unlike its sibling block-reclaim stage (`block_gc_min_slab_garbage_basis_points`), which
    /// also requires the garbage fraction to clear a floor before reclaiming. A ratio-aware
    /// variant of this gate already existed (`storage_index_gc_report`), wired to a different
    /// driver (`run_storage_manager_cycle`) than the per-shard tick. This field reaches the same
    /// [`crate::index_log::live_share`] computation from the tick path too, for a caller that
    /// wants it -- `0` keeps every existing fixture and deployment byte-only, exactly as before.
    #[serde(default = "default_storage_manager_index_gc_usage_ratio_trigger_basis_points")]
    pub index_gc_usage_ratio_trigger_basis_points: u64,
    /// How many dirty buckets the reclaim_index stage may dump in one round. 0 = unbounded.
    ///
    /// This stage dumps the WHOLE dirty set, and that is ~68% of a maintenance round: measured at
    /// 14,579 ms of a 21,365 ms round on a 32,000-record log. It is unbounded because capping it
    /// was tried in #1500 and stopped index-log reclaim dead -- 16,000 records before a round and
    /// 16,000 after -- since `wal_plan.safe_to_reclaim` needs a durable manifest for every live
    /// generation and the whole-dirty-set dump is what produced one.
    ///
    /// #1516 has since fixed the frozen reclaim frontier, which is the mechanism that made a
    /// bounded dump fail to advance the floor, and a capped dump does now reclaim:
    /// `a_capped_index_dump_still_reclaims` retains 2,854 of 32,000 records against 0 for the
    /// unbounded arm, both far under the 16,000 that would mean reclaim had stopped.
    ///
    /// SO THE #1500 CONSTRAINT NO LONGER HOLDS, AND THE CAP IS STILL OFF, for a different
    /// reason that was measured rather than assumed. Arming it at 200 and A/B-ing one binary
    /// over two runs an arm, at 100,000 keys with every stage gate open:
    ///
    ///   cap=0    reclaim_page DID NOT RUN      whole round  8.6 s / 17.4 s
    ///   cap=200  reclaim_page 45.6 s / 44.4 s  whole round 45.8 s / 44.6 s
    ///
    /// The cap's effect on the stages it bounds is inside the noise -- `reclaim_index` -9%
    /// against a 27% spread between repeats of the same arm, `reclaim_wal` -35% against a 65%
    /// spread. What it does reproducibly is make `reclaim_page` ELIGIBLE, and that stage costs
    /// 45 seconds, so the round gets three to five times worse. Bounding this dump leaves state
    /// behind that brings a far more expensive stage due: the work moves, it does not shrink.
    ///
    /// Do not arm this without first making `reclaim_page` cheap. It builds a SECOND whole
    /// lifecycle plan for the round, with every budget at zero, which is where its time goes.
    #[serde(default)]
    pub index_gc_max_dump_buckets_per_round: usize,
    /// What a reader elsewhere has still to consume from this shard's two logs.
    ///
    /// THE POINT OF THIS FIELD IS THAT IT EXISTS. The engine has honoured retention cursors for
    /// some time -- they clamp the reclaim frontier in `storage_wal_reclaim_plan` and they keep a
    /// lagging reader's anchor manifest in `bucket_dump_manifest_prune_plan_at` -- but they arrive
    /// as arguments, and this loop had nowhere to receive them. `StorageManagerCycleRequest`
    /// carries both lists; `StorageManagerOptions` carried neither, and
    /// `start_storage_manager_scheduler_for_all_shards` is the loop a shipped server actually
    /// starts (server.rs, unconditionally, every 30 s). So the one entry point that runs by
    /// default was the one that could not be told about a reader at all, and every call site under
    /// it passed `Vec::new()` because there was nothing else to pass.
    ///
    /// WHAT THE EMPTY LIST COSTS, which is not what the reclaim floor's own safety argument
    /// covers. That argument (#1648) is about the LOCAL load path: the frontier is a minimum over
    /// retained manifests and `load_shard_with` replays from a member of that same set, so the
    /// floor can never pass the local replay point. It says nothing about a reader that is not
    /// this process. Two ways the difference bites: the frontier can sit ABOVE a cursor and still
    /// be a legitimate minimum (`storage_wal_index_gc_reclaim_requires_durable_generation_and_retention_release`
    /// builds exactly that -- frontier at the child manifest, cursor at the parent), and on a shard
    /// whose buckets are all clean no manifest holds the floor at all, so it falls through to the
    /// CURRENT log position and the whole prefix below it is reclaimable.
    ///
    /// Empty by default, so every existing deployment reclaims exactly what it reclaimed before.
    /// This makes the knob reachable; it does not decide policy for anyone.
    #[serde(default)]
    pub follower_replay_cursors: Vec<BucketDumpFollowerReplayCursor>,
    /// Raft snapshot refs pinning the same two logs, on the same terms as the cursors above.
    ///
    /// A separate list because they are separate objects, but ONE question: both plan and prune
    /// take their floor as a minimum across the two together, so feeding one and not the other
    /// would let the fed half advance past the starved one.
    #[serde(default)]
    pub raft_snapshot_refs: Vec<BucketDumpRaftSnapshotRef>,
    /// Slabs the block-GC stage may destroy in one round. 0 means no bound.
    ///
    /// The cycle request's three block-GC bounds, which this loop had no field for. See the
    /// matching fields on `GcRequest` for what each one does and why the loop was the unbounded
    /// side of the pair.
    #[serde(default = "default_storage_manager_block_gc_max_destroy_slabs_per_round")]
    pub block_gc_max_destroy_slabs_per_round: usize,
    /// Physical bytes the block-GC stage may destroy in one round. 0 means no bound.
    #[serde(default = "default_storage_manager_block_gc_max_destroy_physical_bytes_per_round")]
    pub block_gc_max_destroy_physical_bytes_per_round: u64,
    /// Garbage floor for the block-GC stage, in basis points. 0 collects every eligible slab.
    #[serde(default = "default_storage_manager_block_gc_min_slab_garbage_basis_points")]
    pub block_gc_min_slab_garbage_basis_points: u64,
    /// Candidate slabs one periodic block-GC round examines before it yields; the next round
    /// resumes behind it. 0 examines every candidate in one round.
    #[serde(default = "default_storage_manager_block_gc_max_scan_slabs_per_round")]
    pub block_gc_max_scan_slabs_per_round: usize,
    /// Set by the stage for the one round it is about to run; never configured.
    #[serde(skip)]
    pub block_gc_scan_window: Option<BlockGcScanWindow>,
    /// Shared-store readers whose replay position still names block slabs. A slab at or above a
    /// cursor's `retain_from_block_slab_id` is neither set aside nor destroyed by the loop. Empty
    /// means no such reader, which is the behaviour before this field existed.
    #[serde(default)]
    pub block_gc_shared_store_cursors: Vec<crate::engine::reports::StorageBlockGcReplayCursor>,
    /// A checkpoint image reads slabs from this id up; the loop neither sets them aside nor destroys
    /// them. `None` means no checkpoint floor.
    #[serde(default)]
    pub block_gc_checkpoint_floor_slab_id: Option<u64>,
    /// A Raft snapshot install reads slabs from this id up; the loop neither sets them aside nor
    /// destroys them. `None` means no install in flight.
    #[serde(default)]
    pub block_gc_raft_install_floor_slab_id: Option<u64>,
}

/// Victims one evict stage may take in total, across repeated batches.
///
/// Matches the value the design being followed uses for the same budget.
pub const DEFAULT_EVICTION_COUNT_LIMIT: usize = 100;

fn default_storage_manager_eviction_count_limit() -> usize {
    DEFAULT_EVICTION_COUNT_LIMIT
}

fn default_storage_manager_eviction_batch_limit() -> usize {
    crate::engine::reports::DEFAULT_EVICTION_BATCH_LIMIT
}

fn default_storage_manager_index_gc_max_entries_per_round() -> usize {
    crate::engine::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND
}

fn default_storage_manager_index_gc_usage_ratio_trigger_basis_points() -> u64 {
    0
}

/// `min_undumped_wal_records` value that takes the record count out of the dump gate entirely.
///
/// NOT ZERO, and that is the whole reason this constant exists rather than a bare literal. The
/// gate reads `min_undumped_wal_records > 0 && undumped < threshold`, so zero makes the record
/// arm say "do not wait" and RELEASES a dump on every single round -- the opposite of off. Several
/// call sites pass zero for exactly that effect (`data_node_worker.rs`, `task_execution.rs`, the
/// string-delete and migration corpora), so zero is taken and cannot be reused to mean "off".
///
/// A threshold no log can reach is what means "this trigger does not fire", and `u64::MAX` is that
/// value without ambiguity: `undumped_wal_records` is `last_sequence - last_dumped_sequence`, a
/// difference between two sequence numbers that are themselves `u64`, so it cannot reach it. The
/// tree already used a large value this way before this constant named it -- see the
/// `min_undumped_wal_records: 1_000_000` fixtures in `maintenance_and_lifecycle_recovery.rs`,
/// commented as "far out of reach, so only the byte one can release the dump".
pub const WAL_DUMP_RECORD_TRIGGER_OFF: u64 = u64::MAX;

/// Records that must be undumped before the RECORD COUNT releases a dump. **Ships off.**
///
/// So the shipped gate decides on BYTES alone: `min_undumped_wal_bytes`, 128 MiB of undumped log.
///
/// # WHY IT SHIPS OFF
///
/// It was 1,000 records, and it was the arm that actually fired. A shard taking ordinary traffic
/// crosses a thousand undumped records continuously, so the byte threshold beside it never got a
/// turn and every maintenance round took a dump -- and the dump is where the round spends its
/// time, because it re-serializes the selected buckets' index. The record arm was therefore not a
/// cadence at all on a shard that is being written to: it was a permanent release.
///
/// # WHAT IS GIVEN UP, SAID PLAINLY
///
/// The log is what a restart replays, and only a dump advances the point replay starts from. With
/// the record arm off, the worst-case replay window is set by the byte threshold alone: up to
/// `min_undumped_wal_bytes` of log, 128 MiB, where before it was whichever of 1,000 records and
/// 128 MiB came first -- a few hundred kilobytes on a small-record workload. So a restart can
/// have up to roughly 128 MiB of log to replay instead of a few hundred kilobytes, and a crash
/// leaves correspondingly more work before the shard serves again. Nothing is less durable: every
/// record is in the log either way, and the byte threshold still bounds the window.
///
/// # IT IS STILL CONFIGURABLE
///
/// The field is read exactly as it was. Set it to any positive value and the record count releases
/// the dump again, which is the setting to reach for when a short replay window matters more than
/// round cost; `WAL_DUMP_RECORD_TRIGGER_OFF` is the value that means off. The guard
/// `the_shipped_dump_gate_decides_on_bytes_and_the_record_trigger_is_still_configurable` pins both
/// halves of that sentence.
fn default_storage_manager_min_undumped_wal_records() -> u64 {
    WAL_DUMP_RECORD_TRIGGER_OFF
}

/// Durable write-ahead log bytes that release the dump. **The only trigger in the shipped gate.**
///
/// 128 MiB. A log allowed to reach that size before anything reclaims it is a large share of the
/// budget on a box with a measured capacity wall near a 400 MB store.
///
/// It is now the whole gate on a default deployment: `min_undumped_wal_records` ships at
/// `WAL_DUMP_RECORD_TRIGGER_OFF`, so this value alone decides both when a dump is taken and how
/// much log a restart can face -- raising it lengthens the replay window and lowers the round
/// cost, lowering it does the reverse. It bounds the quantity that actually matters: a record
/// count says nothing about how many bytes those records are.
fn default_storage_manager_min_undumped_wal_bytes() -> u64 {
    128 * 1024 * 1024
}

fn default_storage_manager_compaction_space_utility_threshold_basis_points() -> u64 {
    crate::block_store::DEFAULT_RECLAIM_UTILITY_THRESHOLD_BASIS_POINTS
}

impl StorageManagerOptions {
    /// How many of the retention-owner inputs are non-empty.
    pub fn retention_owner_input_count(&self) -> usize {
        usize::from(!self.block_gc_shared_store_cursors.is_empty())
            + usize::from(!self.raft_snapshot_refs.is_empty())
            + usize::from(self.block_gc_checkpoint_floor_slab_id.is_some())
            + usize::from(self.block_gc_raft_install_floor_slab_id.is_some())
    }
}

fn default_storage_manager_index_resident_limit() -> u64 {
    crate::engine::reports::DEFAULT_INDEX_RESIDENT_LIMIT_BYTES
}

fn default_hot_expiry_limit() -> usize {
    crate::engine::reports::DEFAULT_MAX_EXPIRE_HOT_BUCKETS_PER_ROUND
}

fn default_cold_expiry_limit() -> usize {
    crate::engine::reports::DEFAULT_MAX_EXPIRE_COLD_BUCKETS_PER_ROUND
}

fn default_expire_round_budget_micros() -> u64 {
    crate::engine::reports::DEFAULT_EXPIRE_ROUND_BUDGET_MICROS
}

impl Default for StorageManagerOptions {
    fn default() -> Self {
        Self {
            max_dump_buckets_per_round: default_storage_manager_max_dump_buckets_per_round(),
            max_dump_objects_per_round: default_storage_manager_max_dump_objects_per_round(),
            min_undumped_wal_records: default_storage_manager_min_undumped_wal_records(),
            min_undumped_wal_bytes: default_storage_manager_min_undumped_wal_bytes(),
            stale_block_slab_pressure: 1,
            reclaimable_physical_bytes_pressure: 1,
            compaction_space_utility_threshold_basis_points:
                default_storage_manager_compaction_space_utility_threshold_basis_points(),
            enable_prepare: true,
            enable_wal_reclaim: true,
            enable_expire: true,
            enable_block_gc: true,
            enable_block_compaction: true,
            enable_index_gc: true,
            enable_metrics_reap: true,
            reap_metrics_max_buckets_per_round: default_reap_metrics_max_buckets_per_round(),
            // ON, with every stage above it, and the ninth of nine to get there. See the field
            // doc. This flag and `index_resident_limit_bytes` below are ONE decision: alone, at
            // the threshold of 0 on the next line, this is an always-open gate, and the bound is
            // what closes it.
            enable_evict: true,
            // STILL 0, and still meaning "evicts whenever it runs" -- but no longer the bar the
            // shipped round is compared against, because the bound below is higher and the loop
            // takes the higher of the two. Left at 0 rather than raised because a constant
            // threshold on this signal is a separate decision with its own evidence, and the bound
            // is the one that can be derived (`reports.rs`).
            eviction_memory_pressure_threshold: 0,
            // The CYCLE's value, not 0. Both pipelines run the same stages, and where they
            // disagree on a bound the periodic one -- the loop a server actually starts -- was
            // the unbounded side. 0 here was mine (#1467) and I justified it as "preserve current
            // behaviour", which was the weaker reading: the choice was never change-vs-no-change,
            // it was between a considered value that already existed next door and an accidental
            // one. Reached on every shipped round now that the stage is on, where it used to be
            // reachable only by an operator turning `enable_evict` on by hand.
            eviction_batch_limit: crate::engine::reports::DEFAULT_EVICTION_BATCH_LIMIT,
            // ON, and the one of the two objections to `enable_evict` that measurement settles.
            //
            // A release requires every block in the bucket clean and undeleted, and a bucket written
            // and not yet dumped is dirty, so WITHOUT a dump first the actuator refuses every
            // candidate: `what_the_dump_costs_and_which_half_recovers_the_index` measures 16 of 16
            // refused and 0 buckets released on a freshly seeded store, against 4 released with the
            // dump on. So `enable_evict: true, eviction_dump_before_evict: false` is not a cheaper
            // eviction policy -- it is a round that pays the whole-store release walk to give back
            // nothing, which is what `evict_scale.rs` records as "WHAT THE ACTUATOR RELEASES AT THE
            // SHIPPED SETTINGS: nothing". Defaulting the dump on is what makes the stage do the
            // thing its name claims when anyone turns it on.
            //
            // NO LONGER INERT. When this was set, `enable_evict` above was still false and no
            // shipped round's behaviour moved; it changed only what an operator got from turning
            // the stage on by hand. The stage now ships on, so this is the setting every shipped
            // round carries -- and it is the half that recovers anything, which is why the stage
            // being on is worth having.
            //
            // It does not reach the arm the shipped default actually takes: `apply_index_resident_bound`
            // releases with the dump on and the drop off unconditionally. Both match these
            // defaults, so the shipped round behaves the same either way; this matters to an
            // operator who lowers the bound below the threshold and lands on the wide arm.
            eviction_dump_before_evict: true,
            // `eviction_delete_drop: false` WAS HERE. The field is retired, so there is no longer a
            // default to get right: the arm it selected DELETED acknowledged records to reclaim
            // memory, and no setting reaches it now. See the retirement note on the struct.
            eviction_count_limit: DEFAULT_EVICTION_COUNT_LIMIT,
            // THE CYCLE REQUEST'S VALUE, not 0, and the other half of the `enable_evict` decision
            // above. 0 meant DISABLED, and with the stage now on, disabled would leave the wide
            // gate at a threshold of 0 as the only bar -- an always-open gate on every loaded
            // shard. 64 MiB of this shard's own resident index is roughly 1.7 M keys in one shard;
            // see the field doc for the derivation and the fixtures it moved.
            index_resident_limit_bytes: crate::engine::reports::DEFAULT_INDEX_RESIDENT_LIMIT_BYTES,
            max_expire_hot_buckets_per_round: default_hot_expiry_limit(),
            max_expire_cold_buckets_per_round: default_cold_expiry_limit(),
            expire_round_budget_micros: crate::engine::reports::DEFAULT_EXPIRE_ROUND_BUDGET_MICROS,
            index_gc_max_entries_per_round:
                crate::engine::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND,
            index_gc_usage_ratio_trigger_basis_points: 0,
            index_gc_max_dump_buckets_per_round: 0,
            // Empty, which is what every call site under this loop already passed. The change is
            // that the value is now the caller's to set rather than a literal in six places --
            // four lifecycle requests and both reclaim plans in `run_storage_manager_once`.
            follower_replay_cursors: Vec::new(),
            raft_snapshot_refs: Vec::new(),
            // THE CYCLE'S VALUES, not 0, and for the reason every bound above it carries the
            // cycle's value: both pipelines run the same stages, and where they disagreed on a
            // bound the periodic one -- the loop a server actually starts -- was the unbounded
            // side. 500 slabs and one slab-target of bytes per round, with the byte ceiling a
            // SPENDING bound so the first candidate always goes through.
            block_gc_max_destroy_slabs_per_round:
                crate::engine::reports::DEFAULT_BLOCK_GC_MAX_DESTROY_SLABS_PER_ROUND,
            block_gc_max_destroy_physical_bytes_per_round:
                crate::engine::reports::DEFAULT_BLOCK_GC_MAX_DESTROY_PHYSICAL_BYTES_PER_ROUND,
            block_gc_min_slab_garbage_basis_points:
                crate::engine::reports::DEFAULT_BLOCK_GC_MIN_SLAB_GARBAGE_BASIS_POINTS,
            block_gc_max_scan_slabs_per_round:
                crate::engine::reports::DEFAULT_BLOCK_GC_MAX_SCAN_SLABS_PER_ROUND,
            block_gc_scan_window: None,
            block_gc_shared_store_cursors: Vec::new(),
            block_gc_checkpoint_floor_slab_id: None,
            block_gc_raft_install_floor_slab_id: None,
        }
    }
}

/// How many dirty buckets one round may dump. 0 means all of them.
///
/// A cap bounds the work one round does. It was turned OFF in mx#1439 because a cap did not slow
/// reclaim down, it stopped it: a dirty bucket with no durable dump manifest was captured
/// nowhere, so it held the reclaim floor at 0, and a capped round always leaves such buckets
/// behind. The floor never moved and the log grew for ever while every round reported success.
///
/// mx#1444 removed that: a bucket now records the write-ahead-log and index-log sequences of its
/// oldest undumped write, so an undumped bucket holds the logs from ITS OWN oldest write instead
/// of from zero. Measured over 12 rounds of 500 dirty buckets, 6,000 writes:
///
///   cap    records behind the head    wal bytes
///     0                          0      262,144 (one preallocated segment)
///    64                        436       35,238
///   128                        372       30,054
///   256                        244       19,742
///
/// So a cap now costs a bounded lag behind the head rather than all reclaim, and buys a bounded
/// dump per round. The two columns are RECORDS and BYTES, not milliseconds: a higher cap leaves
/// LESS behind, 436 records and 35,238 bytes at 64 against 244 and 19,742 at 256, because a round
/// that dumps more buckets advances the reclaim floor further. 200 sits in that range, bounding
/// the dump while keeping the lag and the retained log near their lowest measured values.
///
/// THE CAP IS NOT ONLY A COST, IT IS A GATE ON ANOTHER STAGE. The dump advances the index-log
/// retain floor, so the ceiling decides how many index-log records are REMOVABLE before any
/// index-GC bound is consulted -- and the usage-ratio trigger is a ratio over that set.
/// `a_capped_dump_throttles_what_index_gc_can_remove` measures it: a ceiling of 0 leaves 20,001
/// records removable at 10,000 bp and the sweep applies; 200 leaves 200 at 99 bp and the sweep
/// declines entirely. Lowering this value therefore throttles index reclaim as well as the dump,
/// which is the shape mx#1439 hit, arriving through the ratio gate rather than through a stuck
/// floor at 0.
fn default_storage_manager_max_dump_buckets_per_round() -> usize {
    crate::engine::reports::DEFAULT_MAX_DUMP_BUCKETS_PER_ROUND
}

fn default_storage_manager_max_dump_objects_per_round() -> u64 {
    crate::engine::reports::DEFAULT_MAX_DUMP_OBJECTS_PER_ROUND
}

fn default_storage_manager_stage_enabled() -> bool {
    true
}

fn default_reap_metrics_max_buckets_per_round() -> usize {
    500
}

fn default_storage_manager_block_gc_max_destroy_slabs_per_round() -> usize {
    crate::engine::reports::DEFAULT_BLOCK_GC_MAX_DESTROY_SLABS_PER_ROUND
}

fn default_storage_manager_block_gc_max_destroy_physical_bytes_per_round() -> u64 {
    crate::engine::reports::DEFAULT_BLOCK_GC_MAX_DESTROY_PHYSICAL_BYTES_PER_ROUND
}

fn default_storage_manager_block_gc_max_scan_slabs_per_round() -> usize {
    crate::engine::reports::DEFAULT_BLOCK_GC_MAX_SCAN_SLABS_PER_ROUND
}

/// The candidate window one bounded block-GC round examines.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BlockGcScanWindow {
    pub after_block_slab_id: Option<u64>,
    pub max_slabs: usize,
}

fn default_storage_manager_block_gc_min_slab_garbage_basis_points() -> u64 {
    crate::engine::reports::DEFAULT_BLOCK_GC_MIN_SLAB_GARBAGE_BASIS_POINTS
}

fn storage_manager_pressure_signal(
    name: &str,
    observed: u64,
    threshold: u64,
) -> StorageManagerPressureSignal {
    StorageManagerPressureSignal {
        name: name.to_string(),
        observed,
        threshold,
        over_threshold: observed >= threshold.max(1),
    }
}

fn storage_manager_trigger_reasons(signals: &[(bool, &str)]) -> Vec<String> {
    signals
        .iter()
        .filter_map(|(active, reason)| active.then(|| (*reason).to_string()))
        .collect()
}

fn storage_manager_skip_reason(
    enabled: bool,
    pressure_active: bool,
    stage: &str,
) -> Option<String> {
    if !enabled {
        Some(format!("{stage}_disabled"))
    } else if !pressure_active {
        Some(format!("{stage}_no_pressure"))
    } else {
        None
    }
}

fn storage_manager_pressure_decision(
    stage: &str,
    enabled: bool,
    pressure_active: bool,
    executed: bool,
    signals: Vec<StorageManagerPressureSignal>,
    trigger_reasons: Vec<String>,
    skip_reason: Option<String>,
) -> StorageManagerPressureDecision {
    StorageManagerPressureDecision {
        stage: stage.to_string(),
        enabled,
        pressure_active,
        executed,
        signals,
        trigger_reasons,
        skip_reason,
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StorageManagerPressureSnapshot {
    pub shard_id: ShardId,
    pub dirty_bucket_count: usize,
    pub selected_dirty_bucket_count: usize,
    #[serde(rename = "undumped_wal_records")]
    pub undumped_wal_records: u64,
    #[serde(default)]
    pub wal_bytes: u64,
    #[serde(default)]
    pub index_log_bytes: u64,
    pub stale_block_slab_count: usize,
    pub reclaim_candidate_count: usize,
    pub reclaimable_physical_bytes: u64,
    #[serde(default)]
    pub block_slab_stale_density_basis_points: u64,
    /// The CACHE's resident bytes, and only the cache's.
    ///
    /// Deliberately not widened to include the bucket index, even though `total_pressure_score`
    /// below now does. It is an observation and gates no stage: the round's memory relief is
    /// expire and then evict, and the index term belongs to `evict`, the stage that can release it.
    pub cache_memory_bytes: u64,
    pub cache_disk_bytes: u64,
    /// Resident bucket-index bytes: nodes PLUS per-block entries, the moving number, the same one
    /// `apply_storage_eviction` gates on and the same one `ShardLoad.memory_bytes` reports.
    ///
    /// Not the node-only `bucket_index_resident_bytes_floor`. The floor cannot move when a bucket
    /// is released, so a gate reading it would see eviction free nothing and re-fire for ever;
    /// this one falls when a bucket is released, which is what lets the loop converge.
    #[serde(default)]
    pub bucket_index_resident_bytes: u64,
    /// Exactly the quantity `apply_storage_eviction` compares against
    /// `eviction_memory_pressure_threshold`, which is now ONE term:
    /// `bucket_index_resident_bytes` above, for THIS shard.
    ///
    /// It used to be that term plus cache memory, cache disk and the async writeback queue's bytes
    /// and depth. Those four come from `MultiLayerCache::stats()`, which takes no shard argument,
    /// so this field published a node-wide number under a per-shard name and the gate decided on
    /// it. See the field doc on `StorageManagerOptions::eviction_memory_pressure_threshold`.
    ///
    /// Published so an operator reading a skipped evict stage can see the number that skipped it.
    /// Before this the evict decision reported its own THRESHOLD as the observed value, so the
    /// signal read `over_threshold` on every round whatever the shard was doing.
    #[serde(default)]
    pub eviction_memory_pressure_bytes: u64,
    /// The node's memory occupancy as the cache reports it, plus this shard's resident index:
    /// cache memory + cache disk + the async writeback queue's bytes and depth +
    /// `bucket_index_resident_bytes`.
    ///
    /// NOT the evict gate's input, and no longer an alias of `eviction_memory_pressure_bytes`
    /// above. The two were the same field while the gate read the wide number; they separated when
    /// the gate narrowed. This one stays wide: it is the node's occupancy for an operator to read,
    /// and gates no stage.
    #[serde(default)]
    pub memory_cache_pressure_score: u64,
    /// See `engine::reports::StorageManagerPressureSnapshot::live_block_summaries_measured`:
    /// false means the debt beside it was never counted this round, not that it is zero.
    #[serde(default)]
    pub live_block_summaries_measured: bool,
    #[serde(default)]
    pub expired_bucket_object_scan_debt: usize,
    #[serde(default)]
    pub delayed_destroy_slab_count: usize,
    #[serde(default)]
    pub delayed_destroy_bytes: u64,
    #[serde(default)]
    pub follower_cursor_retention_blockers: usize,
    #[serde(default)]
    pub raft_snapshot_retention_blockers: usize,
    #[serde(default)]
    pub compaction_debt_model_count: usize,
    #[serde(default)]
    pub compaction_debt_score: u64,
    #[serde(default)]
    pub total_pressure_score: u64,
    pub background_queue_depth: usize,
    pub foreground_queue_depth: usize,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StorageManagerPressureSignal {
    pub name: String,
    pub observed: u64,
    pub threshold: u64,
    pub over_threshold: bool,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StorageManagerPressureDecision {
    pub stage: String,
    pub enabled: bool,
    pub pressure_active: bool,
    pub executed: bool,
    pub signals: Vec<StorageManagerPressureSignal>,
    pub trigger_reasons: Vec<String>,
    pub skip_reason: Option<String>,
}

/// What a metrics reap actually collected.
///
/// The stage used to push the string "reap_metrics" onto the executed list and stop there, so a
/// cycle reported the stage as having run while nothing was gathered and nothing published. The
/// WAL's own counters are the clearest example of the cost: they are incremented on every append
/// and barrier and were never read by anything outside the module that owns them.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct StorageMetricsReapReport {
    /// Durability barriers taken, by the call site that took them.
    #[serde(default)]
    pub durability_barriers: std::collections::BTreeMap<std::borrow::Cow<'static, str>, u64>,
    #[serde(default)]
    pub durability_barriers_total: u64,
    /// This shard's write-ahead log counters at the moment of the reap.
    #[serde(default)]
    pub wal: crate::wal::WriteAheadLogStats,
    /// WAL records no dump covers yet: the distance between the log and what the index has made
    /// durable.
    #[serde(default)]
    pub undumped_wal_records: u64,
    /// Bytes the write-ahead log and the index log hold now.
    #[serde(default)]
    pub wal_bytes: u64,
    #[serde(default)]
    pub index_log_bytes: u64,
    /// Memory the cache and the bucket index hold.
    #[serde(default)]
    pub cache_memory_bytes: u64,
    #[serde(default)]
    pub bucket_index_resident_bytes: u64,
    /// One bounded slice of the per-bucket gauges, where the next round resumes, and how many
    /// buckets the shard has in all.
    #[serde(default)]
    pub bucket_gauges: Vec<crate::BucketGauge>,
    #[serde(default)]
    pub bucket_sweep_next_after: Option<u32>,
    #[serde(default)]
    pub buckets_total: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StorageManagerLoopReport {
    pub shard_id: ShardId,
    pub pressure: StorageManagerPressureSnapshot,
    pub executed_stages: Vec<String>,
    pub skipped_stages: Vec<String>,
    #[serde(default)]
    pub pressure_decisions: Vec<StorageManagerPressureDecision>,
    pub lifecycle_plan: StorageLifecyclePlan,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle_report: Option<StorageLifecycleReport>,
    #[serde(default)]
    pub expired_records_removed: usize,
    /// Present when the reap stage ran. `None` means it was disabled, not that it found
    /// nothing -- a reap that gathers nothing still reports zeros.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics_reap: Option<StorageMetricsReapReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_report: Option<CompactionResponse>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gc_report: Option<GcResponse>,
    /// What the evict stage did, when it ran.
    ///
    /// Every other stage reports itself here. This one computed a full report -- the victims it
    /// picked, the pressure before and after, whether the round relieved anything at all -- and
    /// the loop dropped it on the floor, keeping only "did it run" for `executed_stages`. So the
    /// one stage whose whole purpose is relieving memory was also the one stage an operator could
    /// not see the result of, and `cooldown` (pressure_after >= pressure_before, i.e. the round
    /// freed nothing) reached nobody.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eviction: Option<crate::engine::reports::StorageEvictionReport>,
    pub status: Status,
    /// One row per stage the loop reached, in the order it reached them, led by the
    /// `pressure_snapshot` row for the plan the round computes before any stage. Skipped stages
    /// get a row too (`executed: false`), so a stage that costs something while declining shows
    /// up rather than vanishing. Empty on a report built before this field existed.
    #[serde(default)]
    pub stage_spans: Vec<StorageManagerLoopStageSpan>,
    /// The whole call in microseconds. The span rows are intervals of this same clock, so their
    /// sum never exceeds it; the remainder is the bookkeeping after the last stage.
    #[serde(default)]
    pub duration_us: u64,
    /// What the WAL reclaim stage did this round, as the loop knew it. All zero when the stage did
    /// not run or answered from the quiet-reclaim memo, which is the loop's own statement that a
    /// previous round found nothing and nothing it reads has moved since.
    #[serde(default)]
    pub wal_reclaim_round: StorageManagerWalReclaimRound,
    /// Physical log collection performed by the page stage, including its retention fences.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_log_reclaim: Option<crate::engine::reports::StorageWalReclaimReport>,
}

/// The three things a WAL reclaim round does, named so a round that stays busy on an idle shard
/// says which of them keeps it busy.
#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StorageManagerWalReclaimRound {
    /// The round took a bucket dump.
    pub dumped: bool,
    /// Blocks moved out of WAL records into the block store.
    pub moved_blocks: usize,
    /// Records retired by this stage. Physical page-stage retirement is reported separately.
    pub wal_records_removed: u64,
}

/// What one stage of the periodic loop cost: how long its work took and how much of the store
/// that work walked. Same units and the same read-and-clear walk counters as the cycle's stage
/// rows, so the two reports can be read side by side.
///
/// The walk counters are process-wide: a round that shares the process with another round, or
/// with a test that is walking a shard, is charged for both.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageManagerLoopStageSpan {
    pub stage: String,
    pub executed: bool,
    /// Where this row's interval begins, in microseconds after the start of the round, on the same
    /// clock as `duration_us`. The rows tile the round, so row `i` covers
    /// `[start_offset_us, start_offset_us + duration_us)` and the next row starts where it ends. A
    /// reader who knows when the round began can place any other timestamped event, such as a
    /// writer's acknowledgement, inside the stage that was running.
    #[serde(default)]
    pub start_offset_us: u64,
    #[serde(default)]
    pub duration_us: u64,
    #[serde(default)]
    pub walk: crate::engine::reports::StageWalkCharges,
    /// Allocation calls and requested bytes charged to this stage.
    ///
    /// Zero here means one of two different things, and `allocations_were_counted` is what
    /// tells them apart: the stage allocated nothing, or this build was not counting. Without
    /// that flag an uninstrumented build reports a table of zeros that reads exactly like a
    /// stage which allocates nothing -- the failure mode `counted_now` exists to prevent.
    #[serde(default)]
    pub alloc_calls: u64,
    #[serde(default)]
    pub alloc_bytes: u64,
    #[serde(default)]
    pub allocations_were_counted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StorageLifecycleResponse {
    pub status: Status,
    pub report: StorageLifecycleReport,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StorageManagerResponse {
    pub status: Status,
    pub report: StorageManagerCycleReport,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StorageManagerRuntimeOptions {
    pub interval_ms: u64,
    pub jitter_percent: u8,
    pub initial_backoff_ms: u64,
    pub max_backoff_ms: u64,
    pub request: StorageManagerCycleRequest,
    pub controller: RequestController,
}

impl Default for StorageManagerRuntimeOptions {
    fn default() -> Self {
        Self {
            interval_ms: 1_000,
            jitter_percent: 20,
            initial_backoff_ms: 250,
            max_backoff_ms: 5_000,
            request: StorageManagerCycleRequest {
                // The ceiling the RUNNING LOOP uses, which is the only one that decides what a
                // production round dumps. It was 16 while the decode default and
                // `StorageManagerOptions` both said 200 -- three defaults for one bound, and the
                // lowest of the three was the live one.
                //
                // 16 is not a smaller 200 on this bound. The dump ceiling and the index-log sweep
                // are IN SERIES: the dump advances the index-log retain floor, so the ceiling
                // decides how many records are removable before any index-GC bound is consulted,
                // and the usage-ratio trigger is a RATIO. Measured in
                // `a_capped_dump_throttles_what_index_gc_can_remove`: a ceiling of 0 leaves
                // 20,001 records removable at 10,000 bp and the sweep applies; a ceiling of 200
                // leaves 200 at 99 bp and the sweep DECLINES ENTIRELY. A ceiling of 16 holds that
                // share lower still. A cap on the dump does not slow index reclaim down, it stops
                // it, for as many rounds as the dirty set stays ahead of the ceiling.
                max_dump_buckets_per_round:
                    crate::engine::reports::DEFAULT_MAX_DUMP_BUCKETS_PER_ROUND,
                // A maintenance round reads no block to warm a cache: blocks enter the block cache
                // only when a client read misses.
                warm_cache: false,
                ..StorageManagerCycleRequest::default()
            },
            controller: RequestController { timeout_ms: 30_000 },
        }
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StorageManagerRuntimeReport {
    pub running: bool,
    pub paused: bool,
    pub stopped: bool,
    pub interval_ms: u64,
    pub jitter_percent: u8,
    pub current_backoff_ms: u64,
    pub last_delay_ms: u64,
    pub rounds_attempted: u64,
    pub rounds_submitted: u64,
    pub rounds_skipped_paused: u64,
    pub rounds_skipped_pending: u64,
    pub submit_failures: u64,
    pub last_job_id: Option<u64>,
    pub last_status: Option<Status>,
    pub phase_prepare_enabled: bool,
    pub phase_wal_reclaim_enabled: bool,
    pub phase_expire_enabled: bool,
    pub phase_evict_enabled: bool,
    pub phase_block_gc_enabled: bool,
    pub phase_compaction_enabled: bool,
    pub phase_index_gc_enabled: bool,
    pub bounded_max_dump_buckets_per_round: usize,
    #[serde(default)]
    pub configured_follower_cursor_count: usize,
    #[serde(default)]
    pub configured_raft_snapshot_ref_count: usize,
    #[serde(default)]
    pub configured_block_gc_raft_install_floor_slab_id: Option<u64>,
    #[serde(default)]
    pub last_completed_cycle: Option<StorageManagerCycleReport>,
    #[serde(default)]
    pub last_pressure_snapshot: Option<StorageManagerPressureSnapshot>,
    #[serde(default)]
    pub last_phase_reports: Vec<StorageManagerStageReport>,
    #[serde(default)]
    pub last_selected_buckets: Vec<u32>,
    #[serde(default)]
    pub last_skipped_reasons: Vec<String>,
    #[serde(default)]
    pub last_bytes_reclaimed: u64,
    #[serde(default)]
    pub last_pressure_before: u64,
    #[serde(default)]
    pub last_pressure_after: u64,
    #[serde(default)]
    pub last_wal_floor_sequence: u64,
    #[serde(default)]
    pub last_index_log_floor_sequence: u64,
    #[serde(default)]
    pub last_retention_blockers: usize,
    #[serde(default)]
    pub last_phase_blockers: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct DataNodeRuntime {
    inner: Arc<DataNodeRuntimeInner>,
}

#[derive(Debug)]
pub struct ExpirySweepScheduler {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

#[derive(Debug)]
pub struct StorageLifecycleScheduler {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

#[derive(Debug)]
pub struct StorageManagerScheduler {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

#[derive(Debug)]
pub struct StorageManagerRuntime {
    stop: Arc<AtomicBool>,
    paused: Arc<AtomicBool>,
    report: Arc<Mutex<StorageManagerRuntimeReport>>,
    handle: Option<JoinHandle<()>>,
}

impl ExpirySweepScheduler {
    pub fn stop(mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for ExpirySweepScheduler {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl StorageLifecycleScheduler {
    pub fn stop(self) {
        drop(self);
    }
}

impl Drop for StorageLifecycleScheduler {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            handle.thread().unpark();
            let _ = handle.join();
        }
    }
}

impl StorageManagerScheduler {
    pub fn stop(mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for StorageManagerScheduler {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl StorageManagerRuntime {
    pub fn pause(&self) {
        self.paused.store(true, Ordering::Relaxed);
        self.report
            .lock()
            .expect("runtime report lock poisoned")
            .paused = true;
    }

    pub fn resume(&self) {
        self.paused.store(false, Ordering::Relaxed);
        self.report
            .lock()
            .expect("runtime report lock poisoned")
            .paused = false;
    }

    pub fn report(&self) -> StorageManagerRuntimeReport {
        self.report
            .lock()
            .expect("runtime report lock poisoned")
            .clone()
    }

    pub fn stop(mut self) -> StorageManagerRuntimeReport {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        self.report()
    }
}

impl Drop for StorageManagerRuntime {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// Durable shared-storage sink for successfully-applied write commands.
///
/// When a datanode is configured with a shared-storage backend (e.g.
/// matrixobject), an implementor is attached to the runtime via
/// [`DataNodeRuntime::set_shared_wal_sink`]. Every write command that the local
/// engine accepts is then mirrored to shared storage, so the data survives the
/// loss of this node's local dirs and can be replayed on restart. The call is
/// made synchronously after the local write succeeds; implementors decide their
/// own durability mode (sync publish vs. queued) and error handling.
pub trait SharedWalSink: std::fmt::Debug + Send + Sync {
    /// Record a single successfully-applied write `command` for `shard_id`.
    fn record_write(&self, shard_id: ShardId, command: &Command);

    fn record_owned_write(&self, shard_id: ShardId, command: Command) {
        self.record_write(shard_id, &command);
    }

    fn record_owned_writes(&self, shard_id: ShardId, commands: Vec<Command>) {
        for command in commands {
            self.record_owned_write(shard_id, command);
        }
    }

    /// Report whether the serving path confirmed publication of an applied command.
    fn publish_owned_write(&self, shard_id: ShardId, command: Command) -> bool {
        self.record_owned_write(shard_id, command);
        true
    }

    /// On failure, return the confirmed prefix length within this request.
    fn publish_owned_writes(&self, shard_id: ShardId, commands: Vec<Command>) -> Result<(), usize> {
        self.record_owned_writes(shard_id, commands);
        Ok(())
    }

    /// Record one successfully applied maintenance frame without widening its record scope.
    fn record_outcomes(&self, shard_id: ShardId, outcomes: &[crate::wal::WalOutcomeItem]);
}

fn mark_shared_write_unconfirmed(response: &mut ExecuteResponse) {
    response.status = Status::error(
        "write_durability_unconfirmed",
        "Write applied locally but shared WAL publication was not confirmed",
    );
    response.response = CommandResponse::Empty;
}

/// What this node knows about its own role for one shard. THREE states, not two.
///
/// The third one is the point. A maintenance stage that asks "am I the leader" and gets a
/// `bool` has already lost the distinction that matters: a node with no consensus attached --
/// standalone, shared-storage, or simply a node whose raft runtime has not been constructed yet
/// -- is not a follower, it is a node with nobody to follow. Collapsing that onto `false` would
/// disable the stage on EVERY such deployment, which is the shipped default here, and that is a
/// far worse outcome than the waste the check exists to remove.
///
/// So `Unknown` is a real answer with its own deliberate behaviour, and every caller has to say
/// what it does with it rather than letting an `Option`'s default decide.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShardLeadership {
    /// Consensus is attached and reports this node as the leader for the shard.
    Leading,
    /// Consensus is attached and reports some OTHER node as the leader for the shard.
    NotLeading,
    /// Nobody can answer: no source attached, no leader elected yet, or the shard is not one
    /// this node's consensus covers.
    Unknown,
}

impl ShardLeadership {
    /// The name a stage report carries, so an operator reading a skipped stage can see which of
    /// the three states produced it.
    pub fn as_str(self) -> &'static str {
        match self {
            ShardLeadership::Leading => "leading",
            ShardLeadership::NotLeading => "not_leading",
            ShardLeadership::Unknown => "unknown",
        }
    }

    /// True only for the one state that is EVIDENCE this node does not lead.
    ///
    /// Written as a positive test on `NotLeading` rather than `!= Leading` on purpose: the
    /// negation would fold `Unknown` in with the followers, which is exactly the mistake this
    /// enum exists to prevent, and it would do it silently.
    pub fn is_known_not_leading(self) -> bool {
        matches!(self, ShardLeadership::NotLeading)
    }
}

/// Answers [`ShardLeadership`] for a shard. Attached to a runtime by whoever owns consensus.
///
/// The runtime cannot ask raft directly, and deliberately so: the server constructs the storage
/// maintenance scheduler roughly eighty lines BEFORE it constructs the raft runtime, so at the
/// moment the scheduler starts there is nothing to ask. A source installed later is picked up by
/// the next round, and every round before that sees `Unknown`.
pub trait ShardLeadershipSource: std::fmt::Debug + Send + Sync {
    fn shard_leadership(&self, shard_id: ShardId) -> ShardLeadership;

    /// A consensus-backed server routes foreground tasks to its real replica.
    /// Return None only for a source that does not own command execution.
    fn execute_consensus(&self, _shard_id: ShardId, _command: &Command) -> Option<ExecuteResponse> {
        None
    }

    fn shard_storage_engine(&self, _shard_id: ShardId) -> Option<TemporalEngine> {
        None
    }

    fn reclaim_cache_budget(
        &self,
        _budget: ShardCacheBudget,
        _limit: usize,
        _authorized: &dyn Fn() -> bool,
    ) -> Option<(u64, usize)> {
        None
    }
}

const SHARD_GENERATION_LOCKS: usize = 64;

fn lock_shared_wal_order<'a>(
    inner: &'a DataNodeRuntimeInner,
    shard_id: ShardId,
    commands: &[Command],
) -> Option<std::sync::MutexGuard<'a, ()>> {
    if commands.iter().any(is_write_command) {
        // Keep local application and publication in the same order. The shared writer's
        // publication lock alone can order requests differently after they apply locally.
        let shard = shard_id as usize % SHARD_GENERATION_LOCKS;
        return Some(inner.shared_wal_order[shard].lock().expect("shared WAL order lock poisoned"));
    }
    None
}

fn execute_mirrored(
    inner: &DataNodeRuntimeInner,
    request: ExecuteRequest,
    sink: Option<&Arc<dyn SharedWalSink>>,
) -> ExecuteResponse {
    if let Some(response) = inner.shard_leadership.get()
        .and_then(|source| source.execute_consensus(request.shard_id, &request.command))
    {
        return response;
    }
    let Some(sink) = sink else {
        return inner.engine.execute(request);
    };
    let Some(_order) = lock_shared_wal_order(inner, request.shard_id, std::slice::from_ref(&request.command)) else {
        return inner.engine.execute(request);
    };
    let mut response = inner.engine.execute(request.clone());
    if command_was_applied(&request.command, &response)
        && !sink.publish_owned_write(request.shard_id, request.command)
    {
        mark_shared_write_unconfirmed(&mut response);
    }
    response
}

fn execute_checked_mirrored(
    inner: &DataNodeRuntimeInner,
    request: CheckedExecuteRequest,
) -> CheckedExecuteResponse {
    if let Some(source) = inner.shard_leadership.get() {
        // Both the worker and the synchronous caller hold the generation guard.
        if let Err(status) = inner.engine.validate_load_version(request.shard_id, request.load_version) {
            return CheckedExecuteResponse {
                status: status.clone(),
                response: ExecuteResponse { status, response: CommandResponse::Empty },
            };
        }
        if let Some(response) = source.execute_consensus(request.shard_id, &request.command) {
            return CheckedExecuteResponse { status: response.status.clone(), response };
        }
    }
    let Some(sink) = inner.shared_wal_sink.get() else {
        return inner.engine.execute_checked(request);
    };
    let Some(_order) = lock_shared_wal_order(inner, request.shard_id, std::slice::from_ref(&request.command)) else {
        return inner.engine.execute_checked(request);
    };
    let mut response = inner.engine.execute_checked(request.clone());
    if response.status.ok
        && command_was_applied(&request.command, &response.response)
        && !sink.publish_owned_write(request.shard_id, request.command)
    {
        mark_shared_write_unconfirmed(&mut response.response);
        response.status = response.response.status.clone();
    }
    response
}

#[derive(Debug)]
struct DataNodeRuntimeInner {
    engine: TemporalEngine,
    options: DataNodeRuntimeOptions,
    queue: Mutex<RuntimeQueues>,
    queue_signal: Condvar,
    jobs: Mutex<HashMap<u64, DataNodeTaskStatus>>,
    /// Notified whenever ANY job is marked finished (the `jobs` insert in `worker_loop`).
    /// Measurement-only for now: `submit_and_wait` is the only reader, and nothing on the
    /// production `execute`/`execute_checked`/`batch_execute` path calls it.
    job_signal: Condvar,
    /// `runtime_queue_worker_pinning_enabled()`, read once at construction -- NOT re-checked on
    /// every `submit()` call. The generic `submit` path is the single choke point for every
    /// queued op (Load/Dump/Compact/Gc/StorageManager/Execute/CheckedExecute), including the hot
    /// loops several stress/corpus integration tests drive through it; a `std::env::var` lookup
    /// on every call there was cheap enough in isolation but measurably slowed those loops down,
    /// tripping their own timing-sensitive assertions. `worker_loop` already reads the flag once
    /// per worker thread the same way; this mirrors that for the push side.
    pinned_submit: bool,
    canceled: Mutex<BTreeSet<u64>>,
    stats: Mutex<MutableRuntimeStats>,
    meta_heartbeat: Mutex<DataNodeMetaHeartbeatReport>,
    lifecycle: Mutex<HashMap<ShardId, DataNodeShardLifecycleState>>,
    /// How many shards in `lifecycle` are in a state that refuses foreground writes (loading,
    /// reloading, unloading). Changed only while the `lifecycle` lock is held, so it always agrees
    /// with the map once that lock is released. A write reads it without a lock: zero means no
    /// shard is in such a state and the write goes ahead without taking the `lifecycle` lock.
    lifecycle_blocking_writes: AtomicUsize,
    shard_generation_locks: [RwLock<()>; SHARD_GENERATION_LOCKS],
    shared_wal_order: [Mutex<()>; SHARD_GENERATION_LOCKS],
    /// What the loop's WAL-reclaim stage saw the last time it found nothing to reclaim, per shard.
    ///
    /// A quiet shard asks the same question every round and gets the same answer; this is how the
    /// next round knows the inputs have not moved. Live-path only and never persisted: a restart
    /// starts empty, so the first round after one asks the question once.
    ///
    /// The flag is whether the shard WAS reclaimable when it was remembered. A reclaimable shard
    /// that has nothing to free still counts as having run the stage, so the stage list keeps
    /// saying maintenance is alive; one that is not reclaimable stays skipped, as it always was.
    quiet_wal_reclaim: Mutex<HashMap<ShardId, (runtime_storage::QuietWalReclaimKey, bool)>>,
    /// Where each shard's whole-round merge scan left off, so a round resumes instead of starting
    /// over at the first bucket. Live-path state, never persisted.
    merge_scan_cursors: Mutex<HashMap<ShardId, crate::engine::MergeScanCursor>>,
    lifecycle_tokens: Mutex<HashMap<(ShardId, String), SchedulerLifecycleToken>>,
    lifecycle_snapshot_path: Option<PathBuf>,
    lifecycle_persistence: Mutex<DataNodeLifecyclePersistenceReport>,
    last_storage_manager_cycle: Mutex<Option<StorageManagerCycleReport>>,
    next_job_id: AtomicU64,
    /// Optional durable shared-storage sink; when set, accepted writes are
    /// mirrored to shared storage for cross-restart / local-loss recovery.
    /// A read guard spans unmirrored execution so attachment cannot race a moved request.
    shared_wal_sink: std::sync::OnceLock<Arc<dyn SharedWalSink>>,
    /// Who answers "do I lead this shard". Unset means nobody has been told to answer, which
    /// reads as [`ShardLeadership::Unknown`] and NOT as "not the leader".
    ///
    /// Installed once and read without a lock: every maintenance round asks it, per stage, and a
    /// `Mutex` made those readers queue behind one another.
    shard_leadership: std::sync::OnceLock<Arc<dyn ShardLeadershipSource>>,
}

impl DataNodeRuntimeInner {
    /// Whether the control plane has assigned this shard a cache budget. Reads the heartbeat
    /// under its own mutex; takes no shard lock.
    fn has_cache_budget(&self, shard_id: ShardId) -> bool {
        self.meta_heartbeat
            .lock()
            .expect("meta heartbeat lock poisoned")
            .cache_budgets
            .iter()
            .any(|budget| budget.shard_id == shard_id)
    }

    fn reclaim_cache_budget(
        &self,
        shard_id: ShardId,
        limit: usize,
    ) -> Option<(ShardCacheBudget, u64, usize)> {
        let budget = self
            .meta_heartbeat
            .lock()
            .expect("meta heartbeat lock poisoned")
            .cache_budgets
            .iter()
            .find(|budget| budget.shard_id == shard_id)
            .copied()?;
        let leadership = self.shard_leadership.get()?;
        let _generation = self
            .shard_generation_lock(shard_id)
            .read()
            .expect("shard generation lock poisoned");
        self.engine.validate_load_version(shard_id, budget.load_version).ok()?;
        let authorized = || {
            let heartbeat = self.meta_heartbeat.lock().expect("meta heartbeat lock poisoned");
            heartbeat.last_status.ok
                && now_ms().saturating_sub(heartbeat.last_heartbeat_at_ms) <= 10_000
                && heartbeat.cache_budgets.contains(&budget)
        };
        let (bytes, reclaimed) = leadership.reclaim_cache_budget(budget, limit, &authorized)?;
        Some((budget, bytes, reclaimed))
    }

    fn storage_engine(&self, shard_id: ShardId) -> TemporalEngine {
        self.shard_leadership
            .get()
            .and_then(|source| source.shard_storage_engine(shard_id))
            .unwrap_or_else(|| self.engine.clone())
    }
}

#[derive(Debug, Default)]
struct MutableRuntimeStats {
    submitted_total: u64,
    completed_total: u64,
    rejected_total: u64,
    rejected_background_total: u64,
    timed_out_total: u64,
    canceled_total: u64,
    expiry_sweeps: u64,
    expired_records_removed: u64,
    dump_runs: u64,
    compaction_runs: u64,
    gc_runs: u64,
    storage_lifecycle_runs: u64,
    storage_manager_runs: u64,
    storage_manager_loops: u64,
    storage_manager_last_shard_id: Option<ShardId>,
    storage_manager_prepare_runs: u64,
    storage_manager_prepare_failures: u64,
    storage_manager_reclaim_wal_runs: u64,
    storage_manager_expire_runs: u64,
    storage_manager_reclaim_block_runs: u64,
    storage_manager_compact_runs: u64,
    storage_manager_index_gc_runs: u64,
    storage_manager_wal_stage_manifests_pruned: u64,
    storage_manager_wal_stage_installs_rolled_forward: u64,
    storage_manager_wal_stage_manifest_work_skipped_busy: u64,
    storage_manager_dump_unclaimed_buckets: u64,
    storage_manager_dump_unclaimed_buckets_last_round: u64,
    storage_manager_evict_runs: u64,
    storage_manager_evict_buckets_released: u64,
    storage_manager_evict_blocks_released: u64,
    storage_manager_evict_release_refused: u64,
    storage_manager_evict_objects: u64,
    storage_manager_evict_limit_bytes_last: u64,
    storage_manager_evict_dropped_objects: u64,
    storage_manager_evict_resident_bytes_last: u64,
    storage_manager_failed_rounds: u64,
    storage_manager_stage_skips: u64,
    storage_manager_stage_skip_reasons: std::collections::BTreeMap<String, u64>,
    storage_manager_overrun_rounds: u64,
    storage_manager_slab_tally_publishes: u64,
    storage_manager_slab_tally_publish_us_total: u64,
    storage_manager_slab_tally_publish_us_max: u64,
    storage_manager_reclaim_memory_runs: u64,
    storage_manager_reclaim_memory_us_total: u64,
    storage_manager_reclaim_memory_us_max: u64,
    storage_manager_slab_listing_reads: u64,
    storage_manager_retention_owners_configured: u64,
    storage_manager_round_us_total: u64,
    storage_manager_round_us_max: u64,
    storage_manager_round_runs: u64,
    storage_manager_slowest_tick_us: u64,
    storage_manager_slowest_tick_owner: String,
    storage_manager_slowest_tick_owner_us: u64,
    storage_manager_slowest_tick_unattributed_us: u64,
    storage_manager_stage_timing: std::collections::BTreeMap<String, StorageManagerStageTiming>,
    storage_manager_dump_buckets: u64,
    storage_manager_dump_logical_bytes: u64,
    storage_manager_dump_us_total: u64,
    storage_manager_dump_us_max: u64,
    storage_manager_loop_wal_bytes: u64,
    storage_manager_loop_undumped_wal_records: u64,
    storage_manager_loop_dirty_buckets: u64,
    storage_manager_loop_index_log_bytes: u64,
}

#[derive(Debug)]
struct QueuedTask {
    job_id: u64,
    kind: DataNodeTaskKind,
    deadline: Instant,
    submitted_at_ms: u64,
    request: TaskRequest,
}

#[derive(Debug, Default)]
struct RuntimeQueues {
    by_shard: HashMap<ShardId, ShardTaskQueues>,
    ready_shards: VecDeque<ShardId>,
    ready_background_shards: VecDeque<ShardId>,
    running_shards: BTreeSet<ShardId>,
    queued_total: usize,
    background_queued_total: usize,
}

#[derive(Debug, Default)]
struct ShardTaskQueues {
    foreground: VecDeque<QueuedTask>,
    background: VecDeque<QueuedTask>,
}

#[derive(Debug)]
enum TaskRequest {
    Load(LoadShardRequest),
    Reload(LoadShardRequest),
    Unload(UnloadShardRequest),
    Execute(ExecuteRequest),
    CheckedExecute(CheckedExecuteRequest),
    Dump(DumpShardRequest),
    Compact(CompactionRequest),
    Gc(GcRequest),
    StorageManager(StorageManagerCycleRequest),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TaskPriority {
    Foreground,
    Background,
}

impl TaskRequest {
    fn shard_id(&self) -> ShardId {
        match self {
            TaskRequest::Load(request) => request.shard_id,
            TaskRequest::Reload(request) => request.shard_id,
            TaskRequest::Unload(request) => request.shard_id,
            TaskRequest::Execute(request) => request.shard_id,
            TaskRequest::CheckedExecute(request) => request.shard_id,
            TaskRequest::Dump(request) => request.shard_id,
            TaskRequest::Compact(request) => request.shard_id,
            TaskRequest::Gc(request) => request.shard_id,
            TaskRequest::StorageManager(request) => request.shard_id,
        }
    }

    fn priority(&self) -> TaskPriority {
        match self {
            TaskRequest::Load(_)
            | TaskRequest::Reload(_)
            | TaskRequest::Unload(_)
            | TaskRequest::Execute(_)
            | TaskRequest::CheckedExecute(_) => TaskPriority::Foreground,
            TaskRequest::Dump(_)
            | TaskRequest::Compact(_)
            | TaskRequest::Gc(_)
            | TaskRequest::StorageManager(_) => TaskPriority::Background,
        }
    }
}

/// `TS_RUNTIME_QUEUE_WORKER_PINNING`: off by default. With this unset, `worker_loop` calls
/// `pop_ready` exactly as before -- any worker may take any ready shard's task, and a push wakes
/// one waiting worker (`notify_one`), since any of them can service it. Set to `1` to opt in: each
/// worker then only ever takes shards mapping to its own index (`shard_id % worker_threads`), and
/// a push must wake every worker (`notify_all`), since only one of them is the right one for a
/// given shard and `notify_one` could wake a worker that has nothing for itself, leaving the task
/// unserved until some other, unrelated push happens to wake the right worker.
pub(crate) fn runtime_queue_worker_pinning_enabled() -> bool {
    std::env::var("TS_RUNTIME_QUEUE_WORKER_PINNING")
        .ok()
        .is_some_and(|value| value.trim() == "1")
}

impl RuntimeQueues {
    fn push(&mut self, task: QueuedTask) {
        let shard_id = task.request.shard_id();
        let priority = task.request.priority();
        let queue = self.by_shard.entry(shard_id).or_default();
        match priority {
            TaskPriority::Foreground => queue.foreground.push_back(task),
            TaskPriority::Background => {
                queue.background.push_back(task);
                self.background_queued_total += 1;
            }
        }
        self.queued_total += 1;
        if self.running_shards.contains(&shard_id) {
            return;
        }
        match priority {
            TaskPriority::Foreground => {
                self.ready_background_shards
                    .retain(|ready_shard_id| *ready_shard_id != shard_id);
                if !self.ready_shards.contains(&shard_id) {
                    self.ready_shards.push_back(shard_id);
                }
            }
            TaskPriority::Background => {
                if queue.foreground.is_empty()
                    && !self.ready_shards.contains(&shard_id)
                    && !self.ready_background_shards.contains(&shard_id)
                {
                    self.ready_background_shards.push_back(shard_id);
                }
            }
        }
    }

    fn pop_ready(&mut self) -> Option<QueuedTask> {
        if let Some(task) = self.pop_from_ready_queue(TaskPriority::Foreground) {
            return Some(task);
        }
        self.pop_from_ready_queue(TaskPriority::Background)
    }

    fn pop_from_ready_queue(&mut self, priority: TaskPriority) -> Option<QueuedTask> {
        while let Some(shard_id) = match priority {
            TaskPriority::Foreground => self.ready_shards.pop_front(),
            TaskPriority::Background => self.ready_background_shards.pop_front(),
        } {
            if self.running_shards.contains(&shard_id) {
                continue;
            }
            let Some(queue) = self.by_shard.get_mut(&shard_id) else {
                continue;
            };
            let task = match priority {
                TaskPriority::Foreground => queue.foreground.pop_front(),
                TaskPriority::Background => queue.background.pop_front(),
            };
            let Some(task) = task else {
                continue;
            };
            self.queued_total = self.queued_total.saturating_sub(1);
            if priority == TaskPriority::Background {
                self.background_queued_total = self.background_queued_total.saturating_sub(1);
            }
            self.running_shards.insert(shard_id);
            return Some(task);
        }
        None
    }

    /// `pop_ready`, but only a shard whose id maps to `worker_index` (`shard_id % worker_count`)
    /// is eligible -- the production counterpart of the validated prototype in
    /// `feat/runtime-queues-worker-pinning-prototype`. A non-matching ready shard is left in
    /// place for its own worker, found by scanning for the first match rather than `pop_front`,
    /// since skipping a non-matching entry must not remove it from the queue.
    fn pop_ready_for_worker(&mut self, worker_index: usize, worker_count: usize) -> Option<QueuedTask> {
        if let Some(task) = self.pop_from_ready_queue_for_worker(TaskPriority::Foreground, worker_index, worker_count) {
            return Some(task);
        }
        self.pop_from_ready_queue_for_worker(TaskPriority::Background, worker_index, worker_count)
    }

    fn pop_from_ready_queue_for_worker(
        &mut self, priority: TaskPriority, worker_index: usize, worker_count: usize,
    ) -> Option<QueuedTask> {
        let ready = match priority {
            TaskPriority::Foreground => &mut self.ready_shards,
            TaskPriority::Background => &mut self.ready_background_shards,
        };
        let position = ready.iter().position(|shard_id| {
            (*shard_id as usize) % worker_count.max(1) == worker_index
                && !self.running_shards.contains(shard_id)
        })?;
        let shard_id = *ready.get(position)?;
        let Some(queue) = self.by_shard.get_mut(&shard_id) else {
            ready.remove(position);
            return None;
        };
        let task = match priority {
            TaskPriority::Foreground => queue.foreground.pop_front(),
            TaskPriority::Background => queue.background.pop_front(),
        };
        let Some(task) = task else {
            return None;
        };
        ready.remove(position);
        self.queued_total = self.queued_total.saturating_sub(1);
        if priority == TaskPriority::Background {
            self.background_queued_total = self.background_queued_total.saturating_sub(1);
        }
        self.running_shards.insert(shard_id);
        Some(task)
    }

    /// Hands the shard's slot to work run off the worker pool (a scheduled maintenance round).
    /// False when a worker task or another round already holds it. `finish_shard` gives it back.
    fn try_claim_shard(&mut self, shard_id: ShardId) -> bool {
        self.running_shards.insert(shard_id)
    }

    fn finish_shard(&mut self, shard_id: ShardId) {
        self.running_shards.remove(&shard_id);
        let Some(queue) = self.by_shard.get(&shard_id) else {
            return;
        };
        if !queue.foreground.is_empty() {
            self.ready_shards.push_back(shard_id);
        } else if !queue.background.is_empty() {
            self.ready_background_shards.push_back(shard_id);
        } else {
            self.by_shard.remove(&shard_id);
        }
    }

    fn remove_job(&mut self, job_id: u64) -> bool {
        for (shard_id, queue) in self.by_shard.iter_mut() {
            let foreground_before = queue.foreground.len();
            queue.foreground.retain(|task| task.job_id != job_id);
            if queue.foreground.len() != foreground_before {
                self.queued_total = self
                    .queued_total
                    .saturating_sub(foreground_before - queue.foreground.len());
                if queue.is_empty() && !self.running_shards.contains(shard_id) {
                    self.ready_shards
                        .retain(|ready_shard_id| ready_shard_id != shard_id);
                    self.ready_background_shards
                        .retain(|ready_shard_id| ready_shard_id != shard_id);
                }
                return true;
            }
            let background_before = queue.background.len();
            queue.background.retain(|task| task.job_id != job_id);
            if queue.background.len() != background_before {
                let removed = background_before - queue.background.len();
                self.queued_total = self.queued_total.saturating_sub(removed);
                self.background_queued_total = self.background_queued_total.saturating_sub(removed);
                if queue.is_empty() && !self.running_shards.contains(shard_id) {
                    self.ready_shards
                        .retain(|ready_shard_id| ready_shard_id != shard_id);
                    self.ready_background_shards
                        .retain(|ready_shard_id| ready_shard_id != shard_id);
                }
                return true;
            }
        }
        false
    }

    fn has_pending_storage_manager(&self, shard_id: ShardId) -> bool {
        self.by_shard
            .get(&shard_id)
            .map(|queue| {
                queue
                    .background
                    .iter()
                    .any(|task| matches!(task.request, TaskRequest::StorageManager(_)))
            })
            .unwrap_or(false)
    }
}

impl ShardTaskQueues {
    fn is_empty(&self) -> bool {
        self.foreground.is_empty() && self.background.is_empty()
    }
}

impl DataNodeRuntime {
    pub fn new(engine: TemporalEngine, options: DataNodeRuntimeOptions) -> Self {
        Self::new_with_optional_lifecycle_snapshot_path(
            engine,
            options,
            lifecycle_snapshot_path_from_env(),
        )
    }

    pub fn new_with_lifecycle_snapshot_path(
        engine: TemporalEngine,
        options: DataNodeRuntimeOptions,
        path: impl Into<PathBuf>,
    ) -> Self {
        Self::new_with_optional_lifecycle_snapshot_path(engine, options, Some(path.into()))
    }

    fn new_with_optional_lifecycle_snapshot_path(
        engine: TemporalEngine,
        options: DataNodeRuntimeOptions,
        lifecycle_snapshot_path: Option<PathBuf>,
    ) -> Self {
        let inner = Arc::new(DataNodeRuntimeInner {
            engine,
            options: DataNodeRuntimeOptions {
                worker_threads: options.worker_threads.max(1),
                max_queue_depth: options.max_queue_depth.max(1),
                max_background_queue_depth: options.max_background_queue_depth.max(1),
            },
            queue: Mutex::default(),
            queue_signal: Condvar::new(),
            jobs: Mutex::default(),
            job_signal: Condvar::new(),
            pinned_submit: runtime_queue_worker_pinning_enabled(),
            canceled: Mutex::default(),
            stats: Mutex::default(),
            meta_heartbeat: Mutex::default(),
            lifecycle: Mutex::default(),
            lifecycle_blocking_writes: AtomicUsize::new(0),
            shard_generation_locks: std::array::from_fn(|_| RwLock::new(())),
            shared_wal_order: std::array::from_fn(|_| Mutex::new(())),
            quiet_wal_reclaim: Mutex::default(),
            merge_scan_cursors: Mutex::default(),
            lifecycle_tokens: Mutex::default(),
            lifecycle_persistence: Mutex::new(lifecycle_persistence_report_for_path(
                lifecycle_snapshot_path.as_ref(),
            )),
            lifecycle_snapshot_path,
            last_storage_manager_cycle: Mutex::default(),
            next_job_id: AtomicU64::new(1),
            shared_wal_sink: std::sync::OnceLock::new(),
            shard_leadership: std::sync::OnceLock::new(),
        });
        restore_lifecycle_snapshot_from_path_inner(&inner);
        let worker_threads = inner.options.worker_threads.max(1);
        for worker_index in 0..worker_threads {
            let worker = Arc::clone(&inner);
            thread::spawn(move || worker_loop(worker, worker_index, worker_threads));
        }
        Self { inner }
    }

    pub fn engine(&self) -> TemporalEngine {
        self.inner.engine.clone()
    }

    /// Attach a durable shared-storage sink. Once set, every write command the
    /// local engine accepts is also mirrored to shared storage (see
    /// [`SharedWalSink`]). Opt-in: with no sink attached the runtime behaves
    /// exactly as before.
    /// Attach the thing that answers "do I lead this shard".
    ///
    /// Opt-in. Until it is called -- and on every deployment that never calls it -- the
    /// `shard_leadership` answers `Unknown` and every stage that consults it runs exactly as it
    /// did before.
    ///
    /// Installed ONCE. A second install panics rather than replacing a live source, so one
    /// round cannot ask two different sources who leads.
    pub fn set_shard_leadership_source(&self, source: Arc<dyn ShardLeadershipSource>) {
        assert!(
            self.inner.shard_leadership.set(source).is_ok(),
            "the shard leadership source is installed once; a second install is refused"
        );
    }

    /// What this node knows about its role for `shard_id`, as one of three states.
    ///
    /// No source attached -> `Unknown`. That is the answer during the window between the
    /// maintenance scheduler starting and consensus being constructed, and it is the permanent
    /// answer for a standalone node, which is the shipped default.
    pub fn shard_leadership(&self, shard_id: ShardId) -> ShardLeadership {
        match self.inner.shard_leadership.get() {
            Some(source) => source.shard_leadership(shard_id),
            None => ShardLeadership::Unknown,
        }
    }

    pub fn set_shared_wal_sink(&self, sink: Arc<dyn SharedWalSink>) {
        // SET ONCE, READ WITHOUT A LOCK. The sink used to sit behind an `RwLock`, and every write
        // command held its READ guard across the whole engine call -- including the durable
        // barrier -- so the one setter at startup could queue behind a write in flight and every
        // later reader queued behind that setter. The sink is installed at startup and never
        // replaced; a second install is a defect, so it is refused rather than swapped.
        //
        // The engine emits deletions of its own -- eviction drops, expiry sweeps -- that never
        // pass through this layer. Give it the same sink, or those deletions reach the local
        // log alone and a successor replaying the shared log resurrects the keys.
        self.inner.engine.set_maintenance_wal_mirror(Arc::clone(&sink));
        assert!(
            self.inner.shared_wal_sink.set(sink).is_ok(),
            "the shared WAL sink is installed once"
        );
    }

    fn mirror_writes(
        &self,
        shard_id: ShardId,
        mut commands: Vec<Command>,
        responses: &mut [ExecuteResponse],
    ) {
        let Some(sink) = self.inner.shared_wal_sink.get() else {
            return;
        };
        let mut applied = Vec::new();
        let mut position = 0;
        commands.retain(|command| {
            let current = position;
            position += 1;
            let did_apply = responses.get(current)
                .is_some_and(|response| command_was_applied(command, response));
            if did_apply {
                applied.push(current);
            }
            did_apply
        });
        if let Err(confirmed) = sink.publish_owned_writes(shard_id, commands) {
            for index in applied.into_iter().skip(confirmed) {
                mark_shared_write_unconfirmed(&mut responses[index]);
            }
        }
    }

    pub fn storage_cache_inspection_report(
        &self,
        shard_id: ShardId,
    ) -> crate::engine::reports::StorageCacheInspectionReport {
        self.inner.storage_engine(shard_id).storage_cache_inspection_report(shard_id)
    }

    pub fn last_storage_manager_cycle_report(&self) -> Option<StorageManagerCycleReport> {
        self.inner
            .last_storage_manager_cycle
            .lock()
            .expect("last storage manager cycle lock poisoned")
            .clone()
    }

    #[cfg(test)]
    fn new_without_workers_for_test(engine: TemporalEngine, max_queue_depth: usize) -> Self {
        Self::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: max_queue_depth.max(1),
                max_background_queue_depth: max_queue_depth.max(1),
            },
        )
    }

    #[cfg(test)]
    pub(crate) fn new_without_workers_with_options(
        engine: TemporalEngine,
        options: DataNodeRuntimeOptions,
    ) -> Self {
        Self::new_without_workers_with_options_and_lifecycle_snapshot_path(engine, options, None)
    }

    #[cfg(test)]
    fn new_without_workers_with_options_and_lifecycle_snapshot_path(
        engine: TemporalEngine,
        options: DataNodeRuntimeOptions,
        lifecycle_snapshot_path: Option<PathBuf>,
    ) -> Self {
        let inner = Arc::new(DataNodeRuntimeInner {
            engine,
            options: DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: options.max_queue_depth.max(1),
                max_background_queue_depth: options.max_background_queue_depth.max(1),
            },
            queue: Mutex::default(),
            queue_signal: Condvar::new(),
            jobs: Mutex::default(),
            job_signal: Condvar::new(),
            pinned_submit: runtime_queue_worker_pinning_enabled(),
            canceled: Mutex::default(),
            stats: Mutex::default(),
            meta_heartbeat: Mutex::default(),
            lifecycle: Mutex::default(),
            lifecycle_blocking_writes: AtomicUsize::new(0),
            shard_generation_locks: std::array::from_fn(|_| RwLock::new(())),
            shared_wal_order: std::array::from_fn(|_| Mutex::new(())),
            quiet_wal_reclaim: Mutex::default(),
            merge_scan_cursors: Mutex::default(),
            lifecycle_tokens: Mutex::default(),
            lifecycle_persistence: Mutex::new(lifecycle_persistence_report_for_path(
                lifecycle_snapshot_path.as_ref(),
            )),
            lifecycle_snapshot_path,
            last_storage_manager_cycle: Mutex::default(),
            next_job_id: AtomicU64::new(1),
            shared_wal_sink: std::sync::OnceLock::new(),
            shard_leadership: std::sync::OnceLock::new(),
        });
        restore_lifecycle_snapshot_from_path_inner(&inner);
        Self { inner }
    }

    pub fn load_shard_with(&self, request: LoadShardRequest) -> LoadShardResponse {
        load_shard_with_inner(&self.inner, request)
    }

    /// Install the shared image after admission and replay its tail before serving.
    pub fn load_shard_with_shared_install<T>(
        &self,
        request: LoadShardRequest,
        install: impl FnOnce() -> Result<T, Status>,
        replay_tail: impl FnOnce(T) -> Result<(), Status>,
    ) -> LoadShardResponse {
        shard_lifecycle::load_shard_with_shared_install_inner(&self.inner, request, install, replay_tail)
    }

    /// Keep the shard off the serving path until its shared WAL tail is recovered.
    pub fn load_shard_with_shared_tail(
        &self,
        request: LoadShardRequest,
        replay_tail: impl FnOnce() -> Result<(), Status>,
    ) -> LoadShardResponse {
        shard_lifecycle::load_shard_with_shared_tail_inner(&self.inner, request, replay_tail)
    }

    /// Recover absent shards on reload and validate existing owners before replacing metadata.
    pub fn reload_shard_with_shared_install<T>(
        &self,
        request: LoadShardRequest,
        install: impl FnOnce() -> Result<T, Status>,
        replay_tail: impl FnOnce(T) -> Result<(), Status>,
        validate_loaded: impl FnOnce() -> Result<(), Status>,
    ) -> LoadShardResponse {
        shard_lifecycle::reload_shard_with_shared_install_inner(
            &self.inner, request, install, replay_tail, validate_loaded,
        )
    }

    pub fn reload_shard_with(&self, request: LoadShardRequest) -> LoadShardResponse {
        reload_shard_with_inner(&self.inner, request)
    }

    pub fn unload_shard_with(&self, request: UnloadShardRequest) -> UnloadShardResponse {
        unload_shard_with_inner(&self.inner, request, true, None)
    }

    pub fn unload_rebalance_source(&self, token: SchedulerLifecycleToken) -> UnloadShardResponse {
        if token.operation != "unload" {
            return UnloadShardResponse {
                status: Status::error("lifecycle_token_mismatch", "expected an unload token"),
            };
        }
        unload_shard_with_inner(
            &self.inner,
            UnloadShardRequest { shard_id: token.shard_id },
            true,
            Some(token.load_version),
        )
    }

    pub fn require_lifecycle_token(&self, token: SchedulerLifecycleToken) {
        self.inner
            .lifecycle_tokens
            .lock()
            .expect("runtime lifecycle token lock poisoned")
            .insert((token.shard_id, token.operation.clone()), token);
        persist_lifecycle_snapshot_inner(&self.inner);
    }

    pub fn lifecycle_tokens(&self) -> Vec<SchedulerLifecycleToken> {
        let mut tokens = self
            .inner
            .lifecycle_tokens
            .lock()
            .expect("runtime lifecycle token lock poisoned")
            .values()
            .cloned()
            .collect::<Vec<_>>();
        tokens.sort_by_key(|token| (token.shard_id, token.operation.clone()));
        tokens
    }

    pub fn lifecycle_snapshot(&self) -> DataNodeLifecycleSnapshot {
        lifecycle_snapshot_inner(&self.inner)
    }

    pub fn lifecycle_persistence_report(&self) -> DataNodeLifecyclePersistenceReport {
        self.inner
            .lifecycle_persistence
            .lock()
            .expect("runtime lifecycle persistence lock poisoned")
            .clone()
    }

    pub fn restore_lifecycle_snapshot(&self, snapshot: DataNodeLifecycleSnapshot) -> Status {
        let status = restore_lifecycle_snapshot_inner(&self.inner, snapshot);
        if status.ok {
            persist_lifecycle_snapshot_inner(&self.inner);
        }
        status
    }

    pub fn submit_load(
        &self,
        request: LoadShardRequest,
        controller: RequestController,
    ) -> DataNodeTaskStatus {
        self.submit(
            TaskRequest::Load(request),
            DataNodeTaskKind::Load,
            controller,
        )
    }

    pub fn submit_reload(
        &self,
        request: LoadShardRequest,
        controller: RequestController,
    ) -> DataNodeTaskStatus {
        self.submit(
            TaskRequest::Reload(request),
            DataNodeTaskKind::Reload,
            controller,
        )
    }

    pub fn submit_unload(
        &self,
        request: UnloadShardRequest,
        controller: RequestController,
    ) -> DataNodeTaskStatus {
        self.submit(
            TaskRequest::Unload(request),
            DataNodeTaskKind::Unload,
            controller,
        )
    }

    /// Sample a writer position between mirrored writes. Never wait behind
    /// a remote append or a placement change for a checkpoint request.
    pub fn try_shared_position<T>(
        &self, shard: ShardId, version: u64, sample: impl FnOnce() -> Option<T>,
    ) -> Option<T> {
        let _generation = self.inner.shard_generation_lock(shard).try_read().ok()?;
        let stripe = shard as usize % SHARD_GENERATION_LOCKS;
        let _order = self.inner.shared_wal_order[stripe].try_lock().ok()?;
        self.inner.engine.validate_load_version(shard, version).ok()?;
        sample()
    }

    /// Execute work under the same generation guard held by load, reload, and unload.
    pub fn with_load_version<T>(
        &self,
        shard_id: ShardId,
        load_version: u64,
        execute: impl FnOnce() -> T,
    ) -> Result<T, Status> {
        let _generation = self.inner.shard_generation_lock(shard_id)
            .read()
            .expect("shard generation lock poisoned");
        self.inner.engine.validate_load_version(shard_id, load_version)?;
        Ok(execute())
    }

    pub fn validate_foreground_write_allowed(
        &self,
        shard_id: ShardId,
        commands: &[Command],
    ) -> Result<(), Status> {
        validate_foreground_write_allowed_inner(&self.inner, shard_id, commands)
    }

    pub fn execute(&self, request: ExecuteRequest) -> ExecuteResponse {
        let started = std::time::Instant::now();
        let response = self.execute_untimed(request);
        slow_requests::observe_request(slow_requests::RequestKind::Execute, started.elapsed());
        response
    }

    fn execute_untimed(&self, request: ExecuteRequest) -> ExecuteResponse {
        if let Err(status) = validate_foreground_write_allowed_inner(
            &self.inner,
            request.shard_id,
            std::slice::from_ref(&request.command),
        ) {
            return ExecuteResponse {
                status,
                response: CommandResponse::Empty,
            };
        }
        let shared_wal_sink = self.inner.shared_wal_sink.get();
        if shared_wal_sink.is_none() && self.inner.shard_leadership.get().is_none() {
            // A successful write takes no data-node lock of its own: the engine already files
            // the written routing bucket in its claim-ordered dirty set, and that is the only
            // dirty state a dump consults.
            #[cfg(test)]
            let planted_write = is_write_command(&request.command);
            let response = self.inner.engine.execute_client_request(request);
            #[cfg(test)]
            note_planted_dirty_mark(response.status.ok && planted_write);
            return response;
        }
        execute_mirrored(&self.inner, request, shared_wal_sink)
    }

    pub fn execute_checked(&self, request: CheckedExecuteRequest) -> CheckedExecuteResponse {
        let started = std::time::Instant::now();
        let response = self.execute_checked_untimed(request);
        slow_requests::observe_request(
            slow_requests::RequestKind::ExecuteChecked,
            started.elapsed(),
        );
        response
    }

    fn execute_checked_untimed(&self, request: CheckedExecuteRequest) -> CheckedExecuteResponse {
        let _generation = self.inner.shard_generation_lock(request.shard_id)
            .read()
            .expect("shard generation lock poisoned");
        if let Err(status) = validate_foreground_write_allowed_inner(
            &self.inner,
            request.shard_id,
            std::slice::from_ref(&request.command),
        ) {
            return CheckedExecuteResponse {
                status: status.clone(),
                response: ExecuteResponse {
                    status,
                    response: CommandResponse::Empty,
                },
            };
        }
        execute_checked_mirrored(&self.inner, request)
    }

    pub fn batch_execute(&self, request: BatchExecuteRequest) -> BatchExecuteResponse {
        let started = std::time::Instant::now();
        let response = self.batch_execute_inner(request);
        slow_requests::observe_request(
            slow_requests::RequestKind::BatchExecute,
            started.elapsed(),
        );
        response
    }

    #[doc(hidden)]
    pub fn commit_cache_upload(
        &self,
        request: BatchExecuteRequest,
        load_version: u64,
        omitted: Vec<usize>,
    ) -> crate::sdk::CacheUploadCommit {
        use crate::sdk::CacheUploadCommit;
        let started = std::time::Instant::now();
        let result = self.with_load_version(request.shard_id, load_version, || {
            if let Err(status) = self.validate_foreground_write_allowed(request.shard_id, &request.commands) {
                return CacheUploadCommit::Complete(BatchExecuteResponse { status, responses: Vec::new() });
            }
            if self.inner.shared_wal_sink.get().is_some() {
                return CacheUploadCommit::NeedValues { request, indexes: omitted };
            }
            self.inner.engine.batch_insert_cache_if_present(request, omitted)
        });
        slow_requests::observe_request(slow_requests::RequestKind::BatchExecute, started.elapsed());
        result.unwrap_or_else(|status| {
            CacheUploadCommit::Complete(BatchExecuteResponse { status, responses: Vec::new() })
        })
    }

    #[doc(hidden)]
    pub fn batch_read_strings(
        &self,
        request: BatchExecuteRequest,
    ) -> (BatchExecuteResponse, Vec<(usize, bytes::Bytes)>) {
        if self.inner.shared_wal_sink.get().is_some() {
            return (self.batch_execute(request), Vec::new());
        }
        let started = std::time::Instant::now();
        let response = match validate_foreground_write_allowed_inner(&self.inner, request.shard_id, &request.commands) {
            Ok(()) => self.inner.engine.batch_read_strings(request),
            Err(status) => (BatchExecuteResponse { status, responses: Vec::new() }, Vec::new()),
        };
        slow_requests::observe_request(slow_requests::RequestKind::BatchExecute, started.elapsed());
        response
    }

    fn batch_execute_packed_hash_rows(
        &self,
        request: BatchHashTimestampSetRequest,
        ordered: bool,
    ) -> SharedWriteExecution {
        let lifecycle_marker = Command::HashMultiSetIfTimestampOlder {
            key: String::new(),
            timestamp_field: String::new(),
            timestamp_seconds: 0,
            timestamp_nanos: 0,
            ttl_ms: None,
            entries: Vec::new(),
        };
        if let Err(status) = validate_foreground_write_allowed_inner(
            &self.inner,
            request.shard_id,
            std::slice::from_ref(&lifecycle_marker),
        ) {
            return SharedWriteExecution::Expanded(BatchExecuteResponse {
                status,
                responses: Vec::new(),
            });
        }

        let unique_fields = request
            .fields
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            .len()
            == request.fields.len();
        if self.supports_packed_hash_writes() && unique_fields {
            if ordered {
                return SharedWriteExecution::Expanded(
                    self.inner.engine.batch_execute_packed_hash_rows_ordered(request),
                );
            }
            let (response, _applied_keys) =
                self.inner.engine.batch_execute_packed_hash_rows(request);
            return SharedWriteExecution::Compact(response);
        }

        let fields = request.fields;
        let timestamp_field = request.timestamp_field;
        let ttl_ms = request.ttl_ms;
        SharedWriteExecution::Expanded(self.batch_execute_inner(BatchExecuteRequest {
            shard_id: request.shard_id,
            commands: request
                .rows
                .into_iter()
                .map(|row| Command::HashMultiSetIfTimestampOlder {
                    key: row.0,
                    timestamp_field: timestamp_field.clone(),
                    timestamp_seconds: row.1,
                    timestamp_nanos: row.2,
                    ttl_ms,
                    entries: fields
                        .iter()
                        .cloned()
                        .zip(row.3.into_iter().map(|value| value.0))
                        .collect(),
                })
                .collect(),
        }))
    }

    /// Execute a shape-validated shared timestamp batch with one ordered reply per row.
    pub fn batch_hash_timestamp_set_ordered(
        &self,
        request: BatchHashTimestampSetRequest,
    ) -> BatchExecuteResponse {
        match self.batch_execute_packed_hash_rows(request, true) {
            SharedWriteExecution::Expanded(response) => response,
            SharedWriteExecution::Compact(_) => unreachable!("ordered writes return per-row responses"),
        }
    }

    /// Whether shared hash rows can be executed without expanding their field names.
    pub fn supports_packed_hash_writes(&self) -> bool {
        self.inner.shared_wal_sink.get().is_none() && crate::wal::wal_data_only_enabled()
    }


    fn batch_execute_shared_hash_rows(
        &self,
        request: BatchHashMultiSetRequest,
    ) -> SharedWriteExecution {
        let lifecycle_marker = Command::HashMultiSet {
            key: String::new(),
            entries: Vec::new(),
        };
        if let Err(status) = validate_foreground_write_allowed_inner(
            &self.inner,
            request.shard_id,
            std::slice::from_ref(&lifecycle_marker),
        ) {
            return SharedWriteExecution::Expanded(BatchExecuteResponse {
                status,
                responses: Vec::new(),
            });
        }

        let unique_fields = request
            .fields
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            .len()
            == request.fields.len();
        if self.supports_packed_hash_writes() && unique_fields {
            let (response, _applied_keys) =
                self.inner.engine.batch_execute_shared_hash_rows(request);
            return SharedWriteExecution::Compact(response);
        }

        if request.ttl_ms.is_some() {
            return SharedWriteExecution::Expanded(BatchExecuteResponse {
                status: Status::error(
                    "compact_ttl_write_unavailable",
                    "shared expiry writes require the packed data-only path",
                ),
                responses: Vec::new(),
            });
        }

        let fields = request.fields;
        SharedWriteExecution::Expanded(self.batch_execute_inner(BatchExecuteRequest {
            shard_id: request.shard_id,
            commands: request
                .rows
                .into_iter()
                .map(|row| Command::HashMultiSet {
                    key: row.0,
                    entries: fields
                        .iter()
                        .cloned()
                        .zip(row.1.into_iter().map(|value| value.0))
                        .collect(),
                })
                .collect(),
        }))
    }

    fn batch_execute_inner(&self, request: BatchExecuteRequest) -> BatchExecuteResponse {
        if let Err(status) = validate_foreground_write_allowed_inner(
            &self.inner,
            request.shard_id,
            &request.commands,
        ) {
            return BatchExecuteResponse {
                status,
                responses: Vec::new(),
            };
        }
        let shared_wal_sink = self.inner.shared_wal_sink.get();
        if shared_wal_sink.is_none() {
            return self.inner.engine.batch_execute(request);
        }
        let _order = lock_shared_wal_order(&self.inner, request.shard_id, &request.commands);
        let mut response = self.inner.engine.batch_execute(request.clone());
        self.mirror_writes(request.shard_id, request.commands, &mut response.responses);
        response
    }

    /// Read one shared field projection from many hashes.
    ///
    /// The common path builds one projection plan for the batch and streams
    /// rows into the regular response shape. Shards carrying expiry state use
    /// the generic batch path so lazy expiry keeps its WAL and index handling.
    pub fn batch_hash_multi_get(
        &self,
        request: BatchHashMultiGetRequest,
    ) -> BatchExecuteResponse {
        self.inner.engine.batch_hash_multi_get(request)
    }

    /// Read one shared projection with a compact success response.
    ///
    /// This removes repeated successful statuses and response tags from the
    /// network result while retaining positional rows and sparse indexed
    /// failures.
    pub fn batch_hash_multi_get_compact(
        &self,
        request: BatchHashMultiGetRequest,
    ) -> BatchHashMultiGetResponse {
        self.inner.engine.batch_hash_multi_get_compact(request)
    }

    /// Encode a compact shared projection without copying packed values into intermediate rows.
    pub fn batch_hash_multi_get_compact_protobuf(
        &self,
        request: BatchHashMultiGetRequest,
    ) -> Vec<u8> {
        self.inner
            .engine
            .batch_hash_multi_get_compact_protobuf(request)
    }

    pub fn batch_hash_multi_get_bitmap_protobuf(&self, request: BatchHashMultiGetRequest) -> Vec<u8> {
        self.inner.engine.batch_hash_multi_get_bitmap_protobuf(request)
    }

    /// Write one shared field projection to many hashes.
    ///
    /// The data-only path moves one shared schema through every row. Duplicate
    /// schemas and mirrored WAL writes use the regular expanded command path.
    pub fn batch_hash_multi_set(
        &self,
        request: BatchHashMultiSetRequest,
    ) -> BatchWriteResponse {
        if let Some((index, row)) = request
            .rows
            .iter()
            .enumerate()
            .find(|(_, row)| row.1.len() != request.fields.len())
        {
            return BatchWriteResponse {
                status: Status::error(
                    "field_value_count_mismatch",
                    format!(
                        "row {index} has {} values for {} fields",
                        row.1.len(),
                        request.fields.len()
                    ),
                ),
                applied: 0,
                errors: Vec::new(),
            };
        }

        let response = match self.batch_execute_shared_hash_rows(request) {
            SharedWriteExecution::Compact(response) => {
                return BatchWriteResponse {
                    status: response.status,
                    applied: response.applied,
                    errors: response.errors,
                };
            }
            SharedWriteExecution::Expanded(response) => response,
        };
        if !response.status.ok {
            return BatchWriteResponse {
                status: response.status,
                applied: 0,
                errors: Vec::new(),
            };
        }

        let mut applied = 0;
        let mut errors = Vec::new();
        for (index, item) in response.responses.into_iter().enumerate() {
            if item.status.ok {
                applied += 1;
            } else {
                errors.push(BatchWriteError {
                    index,
                    status: item.status,
                });
            }
        }
        BatchWriteResponse {
            status: Status::ok(),
            applied,
            errors,
        }
    }

    /// Write shared hash fields only when each stored timestamp is older.
    ///
    /// Each row becomes one conditional engine command, so the comparison and all field
    /// replacements occur under the same shard write guard.
    pub fn batch_hash_timestamp_set(
        &self,
        request: BatchHashTimestampSetRequest,
    ) -> BatchConditionalWriteResponse {
        if !request.fields.iter().any(|field| field == &request.timestamp_field) {
            return BatchConditionalWriteResponse {
                status: Status::error(
                    "timestamp_field_missing",
                    "timestamp_field must be present in fields",
                ),
                applied: 0,
                skipped: 0,
                errors: Vec::new(),
            };
        }
        if let Some((index, row)) = request
            .rows
            .iter()
            .enumerate()
            .find(|(_, row)| row.3.len() != request.fields.len())
        {
            return BatchConditionalWriteResponse {
                status: Status::error(
                    "field_value_count_mismatch",
                    format!(
                        "row {index} has {} values for {} fields",
                        row.3.len(),
                        request.fields.len()
                    ),
                ),
                applied: 0,
                skipped: 0,
                errors: Vec::new(),
            };
        }

        let response = match self.batch_execute_packed_hash_rows(request, false) {
            SharedWriteExecution::Compact(response) => return response,
            SharedWriteExecution::Expanded(response) => response,
        };
        if !response.status.ok {
            return BatchConditionalWriteResponse {
                status: response.status,
                applied: 0,
                skipped: 0,
                errors: Vec::new(),
            };
        }

        let mut applied = 0;
        let mut skipped = 0;
        let mut errors = Vec::new();
        for (index, item) in response.responses.into_iter().enumerate() {
            if !item.status.ok {
                errors.push(BatchWriteError {
                    index,
                    status: item.status,
                });
                continue;
            }
            match item.response {
                CommandResponse::Integer { value: 1 } => applied += 1,
                CommandResponse::Integer { value: 0 } => skipped += 1,
                _ => errors.push(BatchWriteError {
                    index,
                    status: Status::error(
                        "unexpected_write_response",
                        "conditional hash write returned an invalid response",
                    ),
                }),
            }
        }
        BatchConditionalWriteResponse {
            status: Status::ok(),
            applied,
            skipped,
            errors,
        }
    }

    /// Execute a write-only batch and return only its count plus sparse failures.
    ///
    /// The regular batch response remains available for reads and callers that need command
    /// payloads. Feature ingestion needs neither: repeating a full successful status and empty
    /// response for every command adds response bytes and JSON work proportional to batch size.
    pub fn batch_write(&self, request: BatchExecuteRequest) -> BatchWriteResponse {
        if let Some(index) = request
            .commands
            .iter()
            .position(|command| !is_write_command(command))
        {
            return BatchWriteResponse {
                status: Status::error(
                    "read_in_write_batch",
                    format!("command {index} is not a write"),
                ),
                applied: 0,
                errors: Vec::new(),
            };
        }

        let response = self.batch_execute(request);
        if !response.status.ok {
            return BatchWriteResponse {
                status: response.status,
                applied: 0,
                errors: Vec::new(),
            };
        }

        let mut applied = 0;
        let mut errors = Vec::new();
        for (index, item) in response.responses.into_iter().enumerate() {
            if item.status.ok {
                applied += 1;
            } else {
                errors.push(BatchWriteError {
                    index,
                    status: item.status,
                });
            }
        }
        BatchWriteResponse {
            status: Status::ok(),
            applied,
            errors,
        }
    }

    pub fn batch_execute_checked(
        &self,
        request: CheckedBatchExecuteRequest,
    ) -> CheckedBatchExecuteResponse {
        let _generation = self.inner.shard_generation_lock(request.shard_id)
            .read()
            .expect("shard generation lock poisoned");
        if let Err(status) = validate_foreground_write_allowed_inner(
            &self.inner,
            request.shard_id,
            &request.commands,
        ) {
            return CheckedBatchExecuteResponse {
                status: status.clone(),
                response: BatchExecuteResponse {
                    status,
                    responses: Vec::new(),
                },
            };
        }
        let shared_wal_sink = self.inner.shared_wal_sink.get();
        if shared_wal_sink.is_none() {
            return self.inner.engine.batch_execute_checked(request);
        }
        let _order = lock_shared_wal_order(&self.inner, request.shard_id, &request.commands);
        let mut response = self.inner.engine.batch_execute_checked(request.clone());
        if response.status.ok {
            self.mirror_writes(
                request.shard_id,
                request.commands,
                &mut response.response.responses,
            );
        }
        response
    }

    pub fn submit_execute(
        &self,
        request: ExecuteRequest,
        controller: RequestController,
    ) -> DataNodeTaskStatus {
        self.submit(
            TaskRequest::Execute(request),
            DataNodeTaskKind::Execute,
            controller,
        )
    }

    /// MEASUREMENT ONLY -- not called from `execute`/`execute_checked`/`batch_execute`, which
    /// still call the engine directly as before. Submits through the SAME `RuntimeQueues` path
    /// as `submit_execute` (so it benefits from worker pinning when
    /// `TS_RUNTIME_QUEUE_WORKER_PINNING=1`), then blocks the calling thread until that exact job
    /// finishes, polling nothing -- `job_signal` wakes this wait the moment `worker_loop` inserts
    /// the finished status. Exists to measure the added latency of a queue round trip against a
    /// direct `execute()` call, before anyone decides whether to route the real path through it.
    pub fn submit_execute_and_wait(&self, request: ExecuteRequest, controller: RequestController) -> ExecuteResponse {
        let submitted = self.submit_execute(request, controller);
        if !submitted.status.ok {
            return ExecuteResponse { status: submitted.status, response: CommandResponse::Empty };
        }
        let job_id = submitted.job_id;
        let mut jobs = self.inner.jobs.lock().expect("data node jobs lock poisoned");
        loop {
            if let Some(status) = jobs.get(&job_id) {
                if status.finished_at_ms.is_some() {
                    return match status.output.clone() {
                        Some(DataNodeTaskOutput::Execute(response)) => response,
                        _ => ExecuteResponse {
                            status: Status::error("internal_error", "submit_execute_and_wait job finished with no Execute output"),
                            response: CommandResponse::Empty,
                        },
                    };
                }
            }
            jobs = self.inner.job_signal.wait(jobs).expect("data node jobs lock poisoned");
        }
    }

    pub fn submit_checked_execute(
        &self,
        request: CheckedExecuteRequest,
        controller: RequestController,
    ) -> DataNodeTaskStatus {
        self.submit(
            TaskRequest::CheckedExecute(request),
            DataNodeTaskKind::CheckedExecute,
            controller,
        )
    }

    pub fn submit_dump(
        &self,
        request: DumpShardRequest,
        controller: RequestController,
    ) -> DataNodeTaskStatus {
        self.submit(
            TaskRequest::Dump(request),
            DataNodeTaskKind::Dump,
            controller,
        )
    }

    pub fn submit_compaction(
        &self,
        request: CompactionRequest,
        controller: RequestController,
    ) -> DataNodeTaskStatus {
        self.submit(
            TaskRequest::Compact(request),
            DataNodeTaskKind::Compact,
            controller,
        )
    }

    pub fn submit_gc(
        &self,
        request: GcRequest,
        controller: RequestController,
    ) -> DataNodeTaskStatus {
        self.submit(TaskRequest::Gc(request), DataNodeTaskKind::Gc, controller)
    }

    pub fn submit_storage_manager_cycle(
        &self,
        request: StorageManagerCycleRequest,
        controller: RequestController,
    ) -> DataNodeTaskStatus {
        self.submit(
            TaskRequest::StorageManager(request),
            DataNodeTaskKind::StorageManager,
            controller,
        )
    }

    pub fn job_status(&self, job_id: u64) -> Option<DataNodeTaskStatus> {
        self.inner
            .jobs
            .lock()
            .expect("data node jobs lock poisoned")
            .get(&job_id)
            .cloned()
    }

    pub fn cancel_job(&self, job_id: u64) -> DataNodeTaskStatus {
        let mut jobs = self
            .inner
            .jobs
            .lock()
            .expect("data node jobs lock poisoned");
        let Some(existing) = jobs.get(&job_id).cloned() else {
            return DataNodeTaskStatus {
                job_id,
                kind: DataNodeTaskKind::Execute,
                status: Status::error("job_not_found", "data node job not found"),
                output: None,
                submitted_at_ms: now_ms(),
                finished_at_ms: Some(now_ms()),
            };
        };
        if existing.finished_at_ms.is_some() {
            return DataNodeTaskStatus {
                status: Status::error("job_already_finished", "data node job already finished"),
                ..existing
            };
        }
        let mut queue = self
            .inner
            .queue
            .lock()
            .expect("runtime queue lock poisoned");
        if !queue.remove_job(job_id) {
            self.inner
                .canceled
                .lock()
                .expect("runtime cancellation lock poisoned")
                .insert(job_id);
            let cancel_requested = DataNodeTaskStatus {
                status: Status::error(
                    "job_cancel_requested",
                    "data node job cancellation requested",
                ),
                ..existing
            };
            jobs.insert(job_id, cancel_requested.clone());
            return cancel_requested;
        }
        let canceled = DataNodeTaskStatus {
            status: Status::error("job_canceled", "data node job canceled before execution"),
            finished_at_ms: Some(now_ms()),
            ..existing
        };
        jobs.insert(job_id, canceled.clone());
        self.inner
            .stats
            .lock()
            .expect("runtime stats lock poisoned")
            .canceled_total += 1;
        canceled
    }

    /// Per loaded shard, how many routing buckets the engine holds dirty (written since their
    /// last dump). Shards with no dirty bucket are left out. The name is kept for the
    /// `/server/dirty_objects` endpoint; the unit is buckets, not keys.
    pub fn dirty_objects(&self) -> Vec<DirtyShardInfo> {
        self.inner
            .engine
            .loaded_shard_ids()
            .into_iter()
            .filter_map(|shard_id| {
                let dirty_buckets = self.inner.engine.dirty_bucket_count(shard_id);
                (dirty_buckets > 0).then_some(DirtyShardInfo {
                    shard_id,
                    dirty_buckets,
                })
            })
            .collect()
    }

    /// The loaded shards that hold at least one dirty routing bucket in the engine.
    pub fn dirty_shards(&self) -> Vec<ShardId> {
        self.dirty_objects()
            .into_iter()
            .map(|info| info.shard_id)
            .collect()
    }

    pub fn shard_worker_info(&self, shard_id: ShardId) -> ShardWorkerInfo {
        let worker_threads = self.inner.options.worker_threads.max(1);
        ShardWorkerInfo {
            shard_id,
            worker_index: shard_id as usize % worker_threads,
            worker_threads,
        }
    }

    pub fn queued_shard_worker_infos(&self) -> Vec<ShardWorkerInfo> {
        let queue = self
            .inner
            .queue
            .lock()
            .expect("runtime queue lock poisoned");
        let worker_threads = self.inner.options.worker_threads.max(1);
        queue
            .by_shard
            .keys()
            .map(|shard_id| ShardWorkerInfo {
                shard_id: *shard_id,
                worker_index: *shard_id as usize % worker_threads,
                worker_threads,
            })
            .collect()
    }



    fn submit(
        &self,
        request: TaskRequest,
        kind: DataNodeTaskKind,
        controller: RequestController,
    ) -> DataNodeTaskStatus {
        let job_id = self.inner.next_job_id.fetch_add(1, Ordering::Relaxed);
        let submitted_at_ms = now_ms();
        let status = DataNodeTaskStatus {
            job_id,
            kind,
            status: Status::ok(),
            output: None,
            submitted_at_ms,
            finished_at_ms: None,
        };
        {
            let priority = request.priority();
            // Use the same lock order as cancellation. A worker must not be able to
            // finish the task before its initial status becomes observable.
            let mut jobs = self.inner.jobs.lock().expect("data node jobs lock poisoned");
            let mut queue = self
                .inner
                .queue
                .lock()
                .expect("runtime queue lock poisoned");
            if queue.queued_total >= self.inner.options.max_queue_depth {
                self.inner
                    .stats
                    .lock()
                    .expect("runtime stats lock poisoned")
                    .rejected_total += 1;
                return DataNodeTaskStatus {
                    status: Status::error("queue_full", "data node worker queue is full"),
                    finished_at_ms: Some(now_ms()),
                    ..status
                };
            }
            if priority == TaskPriority::Background
                && queue.background_queued_total >= self.inner.options.max_background_queue_depth
            {
                let mut stats = self
                    .inner
                    .stats
                    .lock()
                    .expect("runtime stats lock poisoned");
                stats.rejected_total += 1;
                stats.rejected_background_total += 1;
                return DataNodeTaskStatus {
                    status: Status::error(
                        "background_queue_full",
                        "data node background worker queue is full",
                    ),
                    finished_at_ms: Some(now_ms()),
                    ..status
                };
            }
            jobs.insert(job_id, status.clone());
            queue.push(QueuedTask {
                job_id,
                kind,
                deadline: Instant::now() + Duration::from_millis(controller.timeout_ms),
                submitted_at_ms,
                request,
            });
            // With pinning on, only one worker can take this exact shard's task: `notify_one`
            // could wake a different, idle worker that finds nothing for itself and goes back to
            // sleep, leaving this task unserved until an unrelated push happens to wake the right
            // one. Unpinned, any worker can take it, so waking just one is enough. Reads the
            // per-instance cached flag, not the env var, on every call -- this is the generic
            // choke point for every queued op, including the hot loops some stress tests drive.
            if self.inner.pinned_submit {
                self.inner.queue_signal.notify_all();
            } else {
                self.inner.queue_signal.notify_one();
            }
        }

        self.inner
            .stats
            .lock()
            .expect("runtime stats lock poisoned")
            .submitted_total += 1;
        status
    }
}


fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}


pub fn distributed_admission_decision(
    shard_id: ShardId,
    peer_snapshots: &[DistributedAdmissionPeerSnapshot],
    read_budget: u64,
    write_budget: u64,
    min_topology_version: u64,
) -> DistributedAdmissionDecision {
    let relevant = peer_snapshots
        .iter()
        .filter(|snapshot| snapshot.shard_id == shard_id)
        .collect::<Vec<_>>();
    let aggregate_read_count = relevant
        .iter()
        .map(|snapshot| snapshot.read_count)
        .sum::<u64>();
    let aggregate_write_count = relevant
        .iter()
        .map(|snapshot| snapshot.write_count)
        .sum::<u64>();
    let topology_version = relevant
        .iter()
        .map(|snapshot| snapshot.topology_version)
        .min()
        .unwrap_or_default();
    let mut reasons = Vec::new();
    if relevant.is_empty() {
        reasons.push("missing_peer_snapshots".to_string());
    }
    if topology_version < min_topology_version {
        reasons.push("stale_distributed_admission_topology".to_string());
    }
    let read_allowed = read_budget == 0 || aggregate_read_count < read_budget;
    let write_allowed = write_budget == 0 || aggregate_write_count < write_budget;
    if !read_allowed {
        reasons.push("distributed_read_budget_exceeded".to_string());
    }
    if !write_allowed {
        reasons.push("distributed_write_budget_exceeded".to_string());
    }
    let status = if reasons.is_empty() {
        Status::ok()
    } else {
        Status::error("distributed_admission_rejected", reasons.join(","))
    };
    DistributedAdmissionDecision {
        shard_id,
        status,
        topology_version,
        participating_nodes: relevant.len(),
        aggregate_read_count,
        aggregate_write_count,
        read_budget,
        write_budget,
        read_allowed,
        write_allowed,
        reasons,
    }
}

pub fn validate_multi_process_lifecycle_reports(
    reports: &[DataNodeLifecycleReport],
    persistence_reports: &[DataNodeLifecyclePersistenceReport],
) -> MultiProcessLifecycleValidationReport {
    let mut operations = BTreeSet::new();
    let mut restart_restore_validated = false;
    for report in reports {
        for transition in &report.transitions {
            operations.insert((transition.operation.clone(), transition.state.clone()));
        }
    }
    for persistence in persistence_reports {
        if persistence.enabled
            && persistence.restore_success_total > 0
            && persistence
                .last_restore_status
                .as_ref()
                .is_some_and(|status| status.ok)
        {
            restart_restore_validated = true;
        }
    }
    let load_validated = operations.contains(&("load".to_string(), "serving".to_string()));
    let reload_validated = operations.contains(&("reload".to_string(), "readonly".to_string()))
        || operations.contains(&("reload".to_string(), "serving".to_string()));
    let unload_validated = operations.contains(&("unload".to_string(), "unloaded".to_string()));
    let all_nodes_have_persistence = !reports.is_empty()
        && reports.len() == persistence_reports.len()
        && persistence_reports.iter().all(|report| report.enabled);
    let mut blockers = Vec::new();
    if !load_validated {
        blockers.push("load_not_validated".to_string());
    }
    if !reload_validated {
        blockers.push("reload_not_validated".to_string());
    }
    if !unload_validated {
        blockers.push("unload_not_validated".to_string());
    }
    if !restart_restore_validated {
        blockers.push("restart_restore_not_validated".to_string());
    }
    if !all_nodes_have_persistence {
        blockers.push("lifecycle_persistence_not_enabled_on_all_nodes".to_string());
    }
    MultiProcessLifecycleValidationReport {
        node_count: reports.len(),
        load_validated,
        reload_validated,
        unload_validated,
        restart_restore_validated,
        all_nodes_have_persistence,
        passed: blockers.is_empty(),
        blockers,
    }
}

#[cfg(test)]
#[path = "data_node/data_node_regression_tests.rs"]
mod tests;

fn default_true() -> bool {
    true
}
