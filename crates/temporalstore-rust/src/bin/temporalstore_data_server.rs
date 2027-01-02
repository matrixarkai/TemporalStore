// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use temporalstore_rust::hash_lane_wire;
use temporalstore_rust::env_flag::{env_bool, env_value};
use temporalstore_rust::context_workflow::{
    context_pipeline_manage_report, context_workflow_state_report, default_context_model_providers,
    context_provider_from_env, embed_drainer_config_from_env, embed_drainer_enabled,
    extract_context, ingest_extract_context,
    inject_context, retrieve_context, retrieve_context_from_nodes, run_embed_drainer_loop,
    ContextExtractRequest,
    ContextIngestExtractRequest, ContextInjectRequest, ContextModelProviderConfig,
    ContextRetrieveRequest,
};
use temporalstore_rust::ContextProviderKind;
use temporalstore_rust::data_node::{
    DataNodeLifecycleSnapshot, DataNodeTopologyValidationReport, ShardLeadership,
    ShardLeadershipSource,
};
use temporalstore_rust::engine::reports::{StorageManagerCycleReport, StorageManagerCycleRequest};
use temporalstore_rust::engine::TemporalEngine;
use temporalstore_rust::http::{
    get_bytes_with_headers, json_response, parse_json, post_json,
    post_json_with_options_and_headers, serve_with_stream_handler, HttpRequest,
    HttpRequestOptions, StreamAction, StreamTransfer,
};
use std::io::{Read as _, Write as _};
use temporalstore_rust::ingestion::{FlinkCheckpointStatus, IngestionBatchRequest};
use temporalstore_rust::meta::{
    AckResponse, GetTableTopologyRequest, LoadFinishRequest, ShardStatLoad, RegisterServerRequest,
    RegisterShardRequest, RegisterShardResponse, ServerHeartbeatRequest, ServerHeartbeatResponse,
    ShardLoad, ShardSnapshotRef, TableTopologyResponse,
};
use temporalstore_rust::raft::{
    DataRaftReadMode, DataRaftReadPolicy, RaftReplicaBootstrapPlan,
    RaftSnapshotPublishReport, RaftSnapshotTriggerReport, ReadIndexResponse,
};
use temporalstore_rust::types::{
    BatchExecuteRequest, ExecuteRequest, ExecuteResponse, ReplicatedBatchExecuteRequest,
    ReplicatedExecuteRequest, ShardId, Status,
};
use temporalstore_rust::{
    handle_authenticated_raft_http, production_raft_security_from_env, production_readiness_report,
    BlockStoreOptions, CheckedBatchExecuteRequest, CheckedExecuteRequest, Command, CommandResponse,
    CompactionRequest, DataNodeRuntime, DataNodeRuntimeOptions, DistributedRaftCommandResponse,

    DistributedRaftProposeRequest, DistributedRaftReadRequest, DumpShardRequest, GcRequest,
    LoadShardRequest, LoadShardResponse, MembershipUpdateRequest, ProductionRaftEngineKind,
    ProductionRaftNode,
    ProductionRaftRuntime, ProductionRaftRuntimeOptions, RaftConfig, RaftControlLeadershipRequest,
    RaftFailoverReport, RaftMembershipChangeReport, RaftNodeId, RaftRpcRuntimeOptions,
    RequestController, ScanStreamRequest, SchedulerLifecycleToken, SetConfigRequest,
    StringSetConditionalBatchItem,
    SharedStoreReplicationError, SharedStoreReplicator, SharedStoreWalEntry, StorageBackend,
    StorageCacheInvalidateBucketRequest, StorageLifecycleRequest,
    StorageProductionReadinessRequest, StreamReadRequest, UnloadShardRequest, UnloadShardResponse,
};
use temporalstore_snapshot::object_store::{
    resolve_matrixobject_mode, MatrixObjectMode, NetworkedMatrixObject, ObjectStore,
};
use temporalstore_snapshot::{FileObjectStore, S3SnapshotStore};
use bytes::Bytes;
use tracing::{debug, error, info, warn};

#[path = "server/context_explicit_route.rs"]
mod context_explicit_route;

#[path = "server/cache_tiers.rs"]
mod cache_tiers;

#[path = "server/grpc.rs"]
mod grpc;
use temporalstore_rust::sdk::TemporalStoreSdkExecutor;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ServerTopologyValidationRequest {
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    server_addr: String,
    #[serde(default)]
    table_names: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ServerTopologyValidationResponse {
    status: Status,
    report: DataNodeTopologyValidationReport,
    fetched_tables: Vec<String>,
    fetch_errors: Vec<String>,
}

/// Receipt returned by the streamed attachment upload endpoint (`POST /blob/<key>`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct BlobReceipt {
    status: Status,
    key: String,
    bytes_written: u64,
    object_length: u64,
    chunks: u64,
}

#[path = "temporalstore_data_server/blob_staging.rs"]
mod blob_staging;
#[path = "temporalstore_data_server/lmcache_blob_inventory.rs"]
mod lmcache_blob_inventory;
#[path = "temporalstore_data_server/shared_blob.rs"]
mod shared_blob;

#[cfg(all(feature = "navy-recovery", target_os = "linux"))]
#[path = "support/navy_shutdown.rs"]
mod navy_shutdown;

fn main() {
    temporalstore_rust::engine::configure_feature_query_end(
        !env_bool("TS_FEATURE_QUERY_INCLUSIVE_END", false),
    );
    // Off unless asked for: the probe records every shard-lock hold by call site.
    if std::env::var("TS_HOLD_PROBE").as_deref() == Ok("1") {
        temporalstore_rust::engine::shard_guard::set_hold_probe(true);
    }
    let navy_recovery_requested = env_bool("TS_BLOCK_CACHE_NAVY_RECOVERY_ENABLED", false);
    // Block termination signals before spawning any workers so they inherit the mask.
    #[cfg(all(feature = "navy-recovery", target_os = "linux"))]
    let shutdown = if navy_recovery_requested {
        match navy_shutdown::Termination::install() {
            Ok(shutdown) => Some(shutdown),
            Err(err) => {
                eprintln!("could not install Navy shutdown handling: {err}");
                std::process::exit(1);
            }
        }
    } else {
        None
    };
    // Before telemetry and before any thread that allocates: the cap only governs arenas created
    // after it, and the server's resident memory otherwise drifts up with every write.
    let arena_cap = temporalstore_rust::memory_trim::cap_malloc_arenas();
    temporalstore_rust::telemetry::init();
    if let Some(arenas) = arena_cap {
        tracing::info!(arena_max = arenas, "capped malloc arenas (TS_MALLOC_ARENA_MAX overrides; MALLOC_ARENA_MAX wins)");
    }
    let explicit_bind = temporalstore_rust::env_flag::env_value("TS_SERVER_BIND_ADDR")
        .or_else(|| temporalstore_rust::env_flag::env_value("TS_SERVER_ADDR"));
    let grpc_bind = temporalstore_rust::env_flag::env_value("TS_SERVER_GRPC_BIND_ADDR")
        .or_else(|| explicit_bind.is_none().then(|| "127.0.0.1:17202".to_owned()));
    let addr = explicit_bind.unwrap_or_else(|| "127.0.0.1:17002".to_owned());
    let advertised_addr = temporalstore_rust::env_flag::env_value("TS_SERVER_ADVERTISE_ADDR")
        .or_else(|| temporalstore_rust::env_flag::env_value("TS_SERVER_ADDR"))
        .unwrap_or_else(|| addr.clone());
    let meta_addr_raw = std::env::var("TS_META_ADDR").ok();
    let meta_addr = meta_addr_raw
        .clone()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| "127.0.0.1:17001".to_string());
    let shard_id = std::env::var("TS_SHARD_ID")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(1);
    let cache_dir =
        std::env::var("TS_CACHE_DIR").unwrap_or_else(|_| "target/temporalstore-cache".to_string());
    // `TS_BLOCK_STORE_DIR` is the one name. The DEFAULT is deliberately left where it was:
    // changing it would move where an operator who sets neither name keeps their blocks.
    let block_store_dir = block_store_dir_from_env();
    // Directory for the streamed attachment/blob tier (PUT/GET/DELETE /blob/<key>);
    // computed here so it does not outlive the move of `block_store_dir`.
    let blob_store_dir =
        std::env::var("TS_BLOB_STORE_DIR").unwrap_or_else(|_| format!("{block_store_dir}/blobs"));
    let index_dir = std::env::var("TS_INDEX_DIR")
        .unwrap_or_else(|_| "target/temporalstore-indexes".to_string());
    let cache_memory_bytes = std::env::var("TS_CACHE_MEMORY_BYTES")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(16 * 1024 * 1024);
    let node_id = std::env::var("TS_SERVER_NODE_ID")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or_default();
    // Whether this node already holds local shard state on disk, captured
    // BEFORE the engine constructs/loads (which may create empty dir
    // scaffolding). Drives matrixobject recovery: absent local state (a fresh
    // node, or one whose local dirs were wiped) is rebuilt from shared storage,
    // while intact local state is left untouched so non-idempotent commands are
    // not double-applied. Used by both the node-local (feature-gated) and the
    // networked (default-feature) matrixobject durability paths.
    let local_state_present =
        local_shard_state_present(&[&cache_dir, &block_store_dir, &index_dir]);
    let block_store_options = block_store_options_from_env();
    let replica_block_store_options = block_store_options.clone();
    // Resolved BEFORE the engine is built, because the cache's shape depends on it: the disk
    // cache tier exists to span the distance to shared storage, and there is no such distance
    // when the durable copy is this node's own disk. Resolving after construction (where this
    // used to sit) meant every deployment paid for a disk tier whether or not it could help.
    let storage_config = temporalstore_rust::StorageBackendConfig::from_env();
    // A setting that named the retired node-local MatrixObject store is refused by name rather
    // than ignored: ignoring it would start the node somewhere the operator did not point it.
    let retired_settings = storage_config.retired_settings();
    if !retired_settings.is_empty() {
        for message in &retired_settings {
            eprintln!("refusing to start: {message}");
        }
        std::process::exit(2);
    }
    let storage_decision = storage_config.resolve_decision();
    let storage_backend = storage_decision.backend.clone();
    // Kept alongside the backend so /metrics can publish why this node chose it. The log
    // line below is not reachable from a portal, an operator's browser, or a dashboard.
    let storage_reason = storage_decision.reason.clone();
    let serve_roots = temporalstore_rust::served_roots::serving_enabled(
        matches!(storage_backend, StorageBackend::MatrixObject { .. } | StorageBackend::SharedPath { .. }),
        std::env::var("TS_SERVED_ROOTS").ok().as_deref(),
    );
    let disk_cache_tier = !serve_roots && storage_backend.wants_disk_cache_tier();
    if serve_roots && navy_recovery_requested {
        eprintln!("refusing to start: Navy recovery requires locally served slabs");
        std::process::exit(2);
    }
    // What SHAPE this node runs in, as opposed to where its bytes live. One box
    // and a raft member resolve the same backend and hold the same tiers, so the
    // backend line alone announces a single process as "raft-replication" and
    // nothing in the log says otherwise. Resolved here, once, and reused below
    // as the standalone decision itself.
    let is_single_node =
        temporalstore_rust::storage_backend::single_node(meta_addr_raw.as_deref());
    let deployment_profile = temporalstore_rust::storage_backend::DeploymentProfile::resolve(
        &storage_backend,
        is_single_node,
    );
    info!(
        profile = deployment_profile.describe(),
        tiers = if serve_roots { "memory + shared store" } else { deployment_profile.durable_tiers() },
        scaled = deployment_profile.is_scaled(),
        backend = %storage_backend.describe(),
        disk_cache_tier,
        "deployment profile - cache tier follows the storage backend"
    );
    // SERVED ROOTS, opt in (`TS_SERVED_ROOTS=1`, on a shared backend). The node then keeps no
    // durable copy of its own: its write-ahead log, index log and slabs are objects in the shared
    // store, so a restart on an empty disk reads them back. The three are served together, BEFORE
    // the engine opens them, and the old mirror (a second copy written after the local commit, and
    // a restore that replayed it) is off, because a node that restored a checkpoint and then
    // loaded the served log would apply the log's tail twice. Without the setting nothing changes.
    let server_raft = env_bool("TS_SERVER_RAFT", false);
    if server_raft && matches!(storage_backend, StorageBackend::MatrixObject { .. }) {
        eprintln!("refusing to start: MatrixObject durability requires TS_SERVER_RAFT=false");
        std::process::exit(2);
    }
    let networked_target = storage_config.allow_networked_durability(server_raft)
        .then(matrixobject_networked_target)
        .flatten();

    if serve_roots && server_raft {
        eprintln!("refusing to start: TS_SERVED_ROOTS=1 on a shared backend requires TS_SERVER_RAFT=false");
        std::process::exit(2);
    }
    if serve_roots && TemporalEngine::has_local_relocation_binding(
        std::path::Path::new(&block_store_dir), std::path::Path::new(&index_dir),
    ) {
        eprintln!("refusing to start: a local relocation export binding cannot be moved into served roots");
        std::process::exit(2);
    }
    let mut shared_blob_store = None;
    if serve_roots {
        let roots = temporalstore_rust::served_roots::SharedRoots::under(
            std::path::Path::new(&index_dir),
            std::path::Path::new(&block_store_dir),
        );
        let store: Arc<dyn temporalstore_snapshot::object_store::ObjectStore> = match &storage_backend {
            StorageBackend::MatrixObject { .. } => match &networked_target {
                Some((mode, target)) => match connect_networked_store(*mode, target) {
                    Ok(store) => Arc::new(store),
                    Err(err) => {
                        eprintln!("refusing to start: cannot reach the shared store: {err}");
                        std::process::exit(2);
                    }
                },
                None => {
                    eprintln!(
                        "refusing to start: the matrixobject storage backend ({}) needs a MatrixObject cluster; \
                         set TS_SHARED_STORE_URI (gateway) or TS_MATRIXOBJECT_META (direct). There is no \
                         node-local MatrixObject store.",
                        storage_decision.reason
                    );
                    std::process::exit(2);
                }
            },
            StorageBackend::SharedPath { root, .. } => Arc::new(FileObjectStore::new(root.clone())),
            StorageBackend::RaftReplication => unreachable!("serving is off on local storage"),
        };
        let cluster_id = match &storage_backend {
            StorageBackend::MatrixObject { cluster_id, .. } | StorageBackend::SharedPath { cluster_id, .. } => cluster_id.clone(),
            StorageBackend::RaftReplication => String::new(),
        };
        let namespace = temporalstore_rust::served_roots::namespace(
            &cluster_id,
            node_id,
            std::env::var("TS_SERVED_NAMESPACE").ok().as_deref(),
        );
        if let Err(err) = temporalstore_rust::served_roots::serve_shared_roots(&roots, Arc::clone(&store), &namespace) {
            eprintln!("refusing to start: cannot serve the node's roots from the shared store: {err}");
            std::process::exit(2);
        }
        shared_blob_store = Some(Arc::new(shared_blob::SharedBlobStore::new(store, namespace.clone())));
        info!(%namespace, "the node's write-ahead log, index log and slabs are served from the shared store");
    }
    // ONE RESIDENT STORE PER LOADED SHARD: a command locks only its own shard's store. Each store is
    // memory only, with `TS_CACHE_MEMORY_BYTES` as its own ceiling (nothing is divided among the
    // shards); blocks read from slabs are cached by the block cache attached below, not here.
    let recovery_root = navy_recovery_requested.then(|| std::path::PathBuf::from(&block_store_dir));
    let mut engine = match cache_tiers::engine_cache_options(
        std::path::Path::new(&cache_dir),
        cache_memory_bytes,
        disk_cache_tier,
    )
    .and_then(|options| {
        TemporalEngine::with_cache_factory(
            temporalstore_rust::engine::CacheFactory::new(options, &cache_dir),
            temporalstore_rust::BlockStore::with_index_dir(block_store_dir, block_store_options, std::path::Path::new(&index_dir)),
            index_dir,
        )
    }) {
        Ok(engine) => engine,
        Err(message) => {
            error!(%message, "could not configure cache tiers");
            std::process::exit(2);
        }
    };
    if let Err(error) = engine.reopen_local_relocation_exports_if_present() {
        error!(%error, "refusing to start: could not recover local relocation exports");
        std::process::exit(2);
    }
    // ONE BLOCK CACHE FOR THE PROCESS, OFF UNLESS `TS_BLOCK_CACHE_ENABLED` TURNS IT ON. It caches
    // the blocks client reads fetch from slabs and nothing else; the raft replica's store is
    // handed the same cache below.
    use temporalstore_rust::block_store::block_cache::{BlockCache, BlockCacheConfig};
    let block_cache_dir = std::path::Path::new(&cache_dir).join("block-cache");
    let block_cache = if serve_roots {
        BlockCacheConfig::from_env(block_cache_dir).and_then(|mut config| {
            config.pmem_bytes = 0;
            config.ssd_bytes = 0;
            BlockCache::open(&config)
        })
    } else {
        open_server_block_cache(
            block_cache_dir,
            recovery_root.as_deref(),
            navy_recovery_requested && env_bool("TS_SERVER_RAFT", false),
        )
    };
    let block_cache = match block_cache {
        Ok(block_cache) => block_cache,
        Err(message) => {
            error!(%message, "could not open the block cache");
            std::process::exit(2);
        }
    };
    if let Some(block_cache) = block_cache.as_ref() {
        if !engine.block_store().attach_block_cache(Arc::clone(block_cache)) && navy_recovery_requested {
            error!("could not attach recoverable Navy to its BlockStore root");
            std::process::exit(2);
        }
    }
    info!(enabled = block_cache.is_some(), recoverable_navy = navy_recovery_requested, "block cache");
    // Join-empty mode (TS_SERVER_JOIN_EMPTY): register as a server but load and
    // self-register no shard, waiting for the metaserver to place shards here via
    // `/load`. This is the clean path for metaserver-driven placement onto a fresh
    // node (as opposed to a node self-declaring ownership of its TS_SHARD_ID). OFF
    // by default, so normal single-shard startup is unchanged.
    let join_empty = env_bool("TS_SERVER_JOIN_EMPTY", false);
    // Networked shared-store cross-node data-follow: a FRESH node (no local state)
    // configured with a `matrixobject://` shared store restores its on-disk index from
    // the newest shared checkpoint BEFORE it loads, so the load reads the restored
    // index into memory and the node auto-serves the followed data with NO manual
    // `/load`. In that one case the startup load is DEFERRED into the restore wiring
    // below (`wire_matrixobject_networked_durability`), which installs the index first,
    // then loads (observing it), then replays the shared WAL tail on top. Every other
    // startup — no shared URI, or a node with intact local state, or join-empty
    // placement — loads here exactly as before, so default behavior is unchanged.
    // A node that serves its roots has no second copy to restore or mirror.
    let networked_uri = if serve_roots { None } else { networked_target };
    // The MatrixObject backend IS the cluster: with no gateway and no metadata group named there
    // is nothing for it to talk to, and there is no node-local store to run on instead.
    if matches!(storage_backend, StorageBackend::MatrixObject { .. }) && networked_uri.is_none() && !serve_roots {
        eprintln!(
            "refusing to start: the matrixobject storage backend ({}) needs a MatrixObject cluster; \
             set TS_SHARED_STORE_URI (gateway) or TS_MATRIXOBJECT_META (direct). There is no node-local \
             MatrixObject store.",
            storage_decision.reason
        );
        std::process::exit(2);
    }
    let has_lazy_checkpoints = engine.block_store().has_saved_lazy_checkpoints().unwrap_or_else(|err| {
        error!(%err, "cannot inspect saved lazy checkpoints");
        std::process::exit(1);
    });
    if has_lazy_checkpoints && networked_uri.is_none() && !serve_roots {
        let StorageBackend::SharedPath { root, cluster_id } = &storage_backend else {
            error!("refusing startup: saved lazy checkpoints require their configured shared backend");
            std::process::exit(1);
        };
        let replicator = SharedStoreReplicator::new(
            cluster_id.clone(), Arc::new(FileObjectStore::new(root.clone())),
        );
        if let Err(err) = replicator.reattach_lazy_checkpoint_sources(&engine.block_store()) {
            error!(%err, "refusing startup: cannot reattach saved lazy checkpoints");
            std::process::exit(1);
        }
    }
    let networked_startup = NetworkedStartup::select(join_empty, local_state_present, has_lazy_checkpoints);
    let defer_startup_load_to_networked_restore = networked_uri.is_some()
        && matches!(networked_startup, NetworkedStartup::Restore | NetworkedStartup::ReloadLazy);
    if !join_empty && !defer_startup_load_to_networked_restore {
        let startup_load = startup_load_shard_request(shard_id, node_id);
        let load_response = engine.load_shard_with(startup_load);
        if !load_response.status.ok {
            error!(
                shard_id,
                message = %load_response.status.message,
                "startup shard load failed"
            );
            // Never publish a checkpoint from a shard that failed to load.
            std::process::exit(1);
        }
    } else if join_empty {
        info!("join-empty datanode: awaiting metaserver shard placement");
    } else {
        info!(
            shard_id,
            "fresh node with networked shared store: deferring startup load until shared index is restored"
        );
    }
    // Resolve the distributed storage/replication backend for this node:
    // matrixobject shared storage when detected, else a configured shared object
    // store, else raft replication (the default when nothing is configured).
    // `auto` (the default) probes a configured TS_MATRIXOBJECT_ENDPOINT and only
    // selects the shared MatrixObject store when it is reachable, otherwise it
    // degrades to shared-path/raft — the `reason` records exactly which and why.
    info!(
        backend = %storage_backend.describe(),
        replication = ?storage_backend.replication_mode(),
        reason = %storage_decision.reason,
        "resolved storage backend"
    );
    // Construct the shared object store early so a broken shared-storage config
    // fails fast at startup rather than on the first write.
    match storage_backend.build_shared_object_store() {
        Ok(Some(_shared_store)) => info!(
            backend = %storage_backend.describe(),
            "shared-storage backend ready — shard durability served by shared storage"
        ),
        Ok(None) => {}
        Err(err) => {
            error!(
                backend = %storage_backend.describe(),
                %err,
                "configured storage backend is unusable"
            );
            std::process::exit(1);
        }
    }
    let runtime = DataNodeRuntime::new(
        engine.clone(),
        DataNodeRuntimeOptions {
            worker_threads: env_usize("TS_SERVER_WORKER_THREADS", 4),
            max_queue_depth: env_usize("TS_SERVER_MAX_QUEUE_DEPTH", 1024),
            max_background_queue_depth: env_usize("TS_SERVER_MAX_BACKGROUND_QUEUE_DEPTH", 128),
        },
    );

    // Background storage maintenance. Dump, WAL and index-log reclaim, expiry, eviction, block
    // GC, compaction and index GC -- the same phases the cycle endpoint runs, run without anyone
    // having to ask for them.
    //
    // Nothing asked. The runtime has shipped a scheduler for this the whole time and its only
    // caller was a test, and no script, tool or doc in this repo ever posted
    // /storage_manager/cycle either. A server started as shipped therefore never reclaimed
    // anything: its write-ahead log and index log grew until the disk did. The embedded proxy
    // avoided this by spawning a reclaim thread of its own, which is why it had not been felt
    // here.
    //
    // MATRIXARK_STORAGE_MANAGER_TICK_MS is the one switch for this maintenance: the length of the
    // short TICK, 30 ms unless set. Every tick does the cheap work and then calls every stage in
    // the round's order, sleeping a full tick after it, and each stage answers from its own
    // counters whether it has work. How often the loop runs is the tick. Zero turns the
    // maintenance off, for a deployment whose control plane drives it itself.
    let storage_manager_tick_ms = temporalstore_rust::data_node::storage_manager_tick_ms(
        std::env::var("MATRIXARK_STORAGE_MANAGER_TICK_MS")
            .ok()
            .as_deref(),
    );
    // The evict stage is enabled by default and acts only above the resident-index bound
    // (`DEFAULT_INDEX_RESIDENT_LIMIT_BYTES`, the shard's own bucket index bytes).
    // MATRIXARK_STORAGE_MANAGER_DISABLE_EVICT=1 turns the stage off, and
    // MATRIXARK_STORAGE_MANAGER_INDEX_RESIDENT_LIMIT_BYTES sets the bound (0 means no limit).
    let storage_manager_options = temporalstore_rust::data_node::StorageManagerOptions {
        enable_evict: !matches!(
            std::env::var("MATRIXARK_STORAGE_MANAGER_DISABLE_EVICT").ok().as_deref().map(str::trim),
            Some("1" | "true" | "on")
        ),
        index_resident_limit_bytes: std::env::var("MATRIXARK_STORAGE_MANAGER_INDEX_RESIDENT_LIMIT_BYTES")
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())
            .unwrap_or(temporalstore_rust::engine::reports::DEFAULT_INDEX_RESIDENT_LIMIT_BYTES),
        ..temporalstore_rust::data_node::StorageManagerOptions::default()
    };
    // Async embedding drainer (gated by MATRIXARK_EMBED_DRAINER, default off).
    // Attaches vectors to nodes left embedding-dirty by raw-first bulk ingest or a
    // live-path embed failure, so a bulk-loaded store becomes semantically
    // retrievable without slowing ingest. Scans only the pending dirty set
    // (O(pending)); the interval is a short idle fallback (MATRIXARK_EMBED_DRAINER_INTERVAL_MS).
    if embed_drainer_enabled() {
        let drainer_engine = engine.clone();
        // One constructor, shared with the serving path, rather than a second inline provider.
        // It reads the endpoint from `MATRIXARK_EMBEDDING_API_BASE` and still accepts the older
        // `MATRIXARK_EMBED_BASE_URL` this used to read on its own, so a deployment setting either
        // gets real vectors on BOTH paths instead of one. With neither set it stays deterministic,
        // which is what it did before.
        let mut provider = context_provider_from_env();
        provider.provider_name = "embed-drainer".to_string();
        let drainer_config = embed_drainer_config_from_env(shard_id, 0, provider);
        println!(
            "embed drainer enabled: shard {shard_id}, batch {}, interval {}ms",
            drainer_config.batch_size,
            drainer_config.interval.as_millis()
        );
        std::thread::spawn(move || {
            run_embed_drainer_loop(&drainer_engine, &drainer_config, || false);
        });
    }
    // Wire the durable matrixobject shared store into the running node: replay
    // shard data from shared storage when local state is absent, and mirror
    // every accepted write to shared storage from here on. Kept alive for the
    // process lifetime so the durability runtime/sink outlive request handling.
    // Only active for the matrixobject shared-storage backend; every other
    // backend (raft/local/shared-path) is completely unchanged.
    //
    // Networked cross-node lazy data-follow: when `TS_SHARED_STORE_URI` names a
    // networked matrixobject object-store service, wire the *networked* durability
    // path (lazy checkpoint restore + WAL-tail replay + sync write mirroring) so
    // shard data follows shards across nodes. This path compiles under default
    // features (`MatrixObjectHttpStore` needs no enterprise crate). Absent the URI
    // it is a complete no-op and behavior is byte-identical.
    let _matrixobject_networked_durability = networked_uri.as_ref().and_then(|(mode, uri)| {
        wire_matrixobject_networked_durability(
            *mode,
            uri,
            &storage_backend,
            &engine,
            &runtime,
            shard_id,
            node_id,
            networked_startup,
        )
    });
    if networked_uri.is_some() && _matrixobject_networked_durability.is_none() {
        error!(shard_id, "refusing startup: configured networked durability could not be initialized");
        std::process::exit(1);
    }
    let location = std::env::var("TS_SERVER_LOCATION").unwrap_or_default();
    let binary_version = env!("CARGO_PKG_VERSION").to_string();
    // Milliseconds since the epoch when this process started, reported on every
    // heartbeat so the metaserver can see an in-place restart.
    //
    // This used to send a literal 0. The metaserver anchors on the first value a server
    // reports and then treats a DIFFERENT, non-zero one as a restart -- so a constant 0
    // anchored at 0 and matched forever, and no datanode restart was ever detected. It
    // failed quietly: a restarted datanode has dropped every shard the metaserver still
    // believes it serves, so routing keeps going there and returns misses that read like
    // lost data rather than a restart. Everything downstream of the verdict -- reboot
    // conviction in the failure detector, the reboot grace in the shard check -- never ran
    // either, while their tests passed because they set the flag on a fixture by hand.
    let boot_time_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since_epoch| since_epoch.as_millis() as u64)
        .unwrap_or_default();
    let heartbeat_interval_ms = std::env::var("TS_SERVER_HEARTBEAT_INTERVAL_MS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(3_000);
    let raft_groups = start_server_raft_from_env(
        shard_id,
        node_id,
        &advertised_addr,
        cache_memory_bytes,
        disk_cache_tier,
        replica_block_store_options,
        block_cache.clone(),
    );
    let raft_state = raft_groups.as_ref().map(|groups| groups.primary().clone());

    // Install the leadership source before the first maintenance round.
    if let Some(groups) = raft_groups.as_ref() {
        runtime.set_shard_leadership_source(std::sync::Arc::new(RaftShardLeadership {
            groups: Arc::clone(groups),
        }));
        info!(
            raft_shard_id = groups.primary_shard_id,
            local_node_id = groups.primary().local_node_id,
            "storage maintenance will skip block compaction on a shard this node does not lead"
        );
    }

    // Standalone (no-metaserver) mode is the DEFAULT: run the datanode with no
    // metaserver, skipping server + shard registration and the heartbeat loop and
    // serving the locally-loaded shard directly. This is the right default for
    // single-node / open-source local use — a fresh `matrixark_rust_datanode` with no
    // config just works instead of hanging on metaserver registration.
    //
    // Opt INTO the distributed topology by giving a real TS_META_ADDR (a non-empty,
    // non-sentinel address) or setting TS_DISTRIBUTED=1. TS_STANDALONE forces the mode
    // explicitly and wins over both: TS_STANDALONE=1 → standalone, =0 → distributed
    // (using TS_META_ADDR, defaulting to 127.0.0.1:17001). Sentinels for TS_META_ADDR
    // ("local", "none", "standalone", "off", or empty) always mean standalone.
    // Decided once, up where the deployment profile is named, so the profile the
    // node logs and the topology it actually runs cannot drift apart.
    let grpc_advertised_addr = grpc_bind.map(|grpc_addr| {
        let bound = grpc::start(&grpc_addr, runtime.clone(), raft_groups.clone())
            .expect("failed to start datanode gRPC listener");
        temporalstore_rust::env_flag::env_value("TS_SERVER_GRPC_ADVERTISE_ADDR")
            .unwrap_or_else(|| {
                assert!(is_single_node || !bound.ip().is_unspecified(),
                    "TS_SERVER_GRPC_ADVERTISE_ADDR is required for a wildcard gRPC bind");
                bound.to_string()
            })
    });
    let standalone = is_single_node;
    let meta_control = if standalone {
        DatanodeMetadata::http(&meta_addr)
    } else {
        datanode_metadata(&meta_addr)
    };
    if standalone {
        info!(
            shard_id,
            addr = %advertised_addr,
            "standalone datanode: no metaserver — serving shard locally"
        );
    } else {
        let server_registration = RegisterServerRequest {
            grpc_addr: grpc_advertised_addr,
            registered_at_ms: 0,
            numa_nodes: Vec::new(),
            server_addr: advertised_addr.clone(),
            node_id,
            location,
            binary_version: binary_version.clone(),
        };
        match meta_control.register_server(&server_registration) {
            Ok(status) if status.ok => {
                info!(server = %advertised_addr, meta = %meta_control.address(), "registered server with metaserver");
            }
            Ok(status) => {
                warn!(
                    server = %advertised_addr,
                    message = %status.message,
                    "metaserver rejected server registration"
                );
            }
            Err(err) => {
                warn!(server = %advertised_addr, %err, "failed to register server");
            }
        }

        if !join_empty {
            let registration = RegisterShardRequest {
                registered_at_ms: 0,
                shard_id,
                server_addr: advertised_addr.clone(),
            };
            match meta_control.register_shard(&registration) {
                Ok(status) if status.ok => {
                    info!(shard_id, meta = %meta_control.address(), "registered shard with metaserver");
                }
                Ok(status) => {
                    warn!(
                        shard_id,
                        message = %status.message,
                        "metaserver rejected shard registration"
                    );
                }
                Err(err) => {
                    warn!(shard_id, %err, "failed to register shard");
                }
            }
        }

        start_heartbeat_loop(
            engine.clone(),
            runtime.clone(),
            raft_groups.clone(),
            meta_control.clone(),
            advertised_addr.clone(),
            binary_version.clone(),
            heartbeat_interval_ms,
            boot_time_ms,
        );
    }
    // Streamed large-file / attachment tier: POST /blob/<key> writes the request
    // body to the blob store in chunks via the ObjectStore::append_blob path (the
    // same primitive shared_store's append_blob_with_retry uses); GET /blob/<key>
    // streams it back. Wired to a FileObjectStore here because the matrixobject
    // feature is optional; a MatrixObject store drops in behind the same trait.
    let blob_store = Arc::new(FileObjectStore::new(PathBuf::from(&blob_store_dir)));
    let blob_chunk_bytes = env_usize("TS_BLOB_CHUNK_BYTES", 1024 * 1024).max(1);

    // Cross-peer blob availability (opt-in, TS_BLOB_PEER_FETCH): on a local
    // `GET /blob/<key>` MISS, fetch the blob from a raft peer that has it, serve it
    // to the caller, and cache it locally (read-through). This makes large-file
    // attachments available cluster-wide in multi-node raft mode WITHOUT full
    // replication.
    //
    // AVAILABILITY, NOT DURABILITY: peer-fetch only lets any node *serve* a blob
    // that already exists on SOME live peer. It provides no redundancy — if the one
    // node holding a blob dies before another node has fetched (and thereby cached)
    // it, the blob is gone. Real durability requires explicit replication or the
    // enterprise object store; this feature is deliberately scoped to availability.
    //
    // The peer address list comes from the raft `peer_map()` (every node's
    // advertised addr except this one — the same addr each node serves its `/blob`
    // tier on). `None` when raft is off or the cluster is single-node, so
    // standalone nodes skip peer-fetch entirely and behavior is byte-identical to
    // today (404 on local miss).
    let blob_peer_addrs: Option<Arc<Vec<String>>> = if env_bool("TS_BLOB_PEER_FETCH", false) {
        raft_state
            .as_ref()
            .map(|state| state.runtime.peer_addrs())
            .filter(|peers| !peers.is_empty())
            .map(Arc::new)
    } else {
        None
    };
    if let Some(peers) = &blob_peer_addrs {
        info!(
            peers = peers.len(),
            "cross-peer blob availability enabled (read-through peer-fetch on local miss)"
        );
    }
    let blob_peer_timeout_ms = env_u64("TS_BLOB_PEER_FETCH_TIMEOUT_MS", 5_000);
    let blob_runtime = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(env_usize("TS_BLOB_RUNTIME_THREADS", 4))
            .enable_all()
            .build()
            .expect("blob tokio runtime should start"),
    );

    // Shared-storage shard-data mover (opt-in, TS_AUTO_REBALANCE_DATA_MOVE): when a
    // shared-path backend is configured, a shard reassigned to this node restores
    // its data from shared storage on `/load`, and `/shard/publish_checkpoint`
    // publishes the shard's durable state so a future owner can restore it. OFF by
    // default, so single-node/standalone durability behavior is unchanged.
    let shard_replicator: Option<Arc<SharedStoreReplicator<FileObjectStore>>> =
        if env_bool("TS_AUTO_REBALANCE_DATA_MOVE", false) {
            match &storage_backend {
                StorageBackend::SharedPath { root, cluster_id } => {
                    let store = Arc::new(FileObjectStore::new(root.clone()));
                    info!(
                        checkpoints = %root.display(),
                        cluster = %cluster_id,
                        "shard data movement enabled: shared-storage checkpoints"
                    );
                    Some(Arc::new(SharedStoreReplicator::new(
                        cluster_id.clone(),
                        store,
                    )))
                }
                other => {
                    warn!(
                        backend = %other.describe(),
                        "TS_AUTO_REBALANCE_DATA_MOVE set but backend is not a shared path — data movement disabled"
                    );
                    None
                }
            }
        } else {
            None
        };

    if let Some(groups) = &raft_groups {
        if let Some(bootstrap) = &groups.bootstrap {
            bootstrap.restore_serving(groups, |request| {
                load_with_shared_storage(&runtime, &shard_replicator, &blob_runtime, &engine, request)
            }).expect("failed to restore online shard serving state");
        }
    }

    // A loaded shard can still be replaying its shared tail. Start only after
    // recovery, WAL sink installation and serving restoration have succeeded.
    let _storage_manager_scheduler = (storage_manager_tick_ms > 0).then(|| {
        eprintln!(
            "matrixark_storage_manager_scheduler tick_ms={storage_manager_tick_ms} \
             phases=prepare,reclaim,evict,expire,page_gc,compaction,index_gc \
             evict_enabled={} index_resident_limit_bytes={}",
            storage_manager_options.enable_evict, storage_manager_options.index_resident_limit_bytes
        );
        runtime.start_storage_manager_tick_scheduler_for_all_shards(
            std::time::Duration::from_millis(storage_manager_tick_ms),
            std::time::Duration::from_secs(30),
            storage_manager_options.clone(),
        )
    });

    // NOTHING COLLECTED THE SHARED TIER. The local write-ahead and index logs have the
    // storage-manager scheduler started above; the objects a shared-path backend publishes had
    // four collectors in `shared_store` and not one caller, so a shared-path deployment's object
    // store grew for the life of the cluster with or without a consumer attached. This is the
    // sibling of that scheduler for the tier the scheduler cannot see.
    //
    // Its own thread rather than a phase of the storage-manager cycle: that cycle runs on the
    // engine, which holds no replicator, and every call here is async against the object store
    // while the cycle is synchronous end to end.
    //
    // Gated on the backend alone and not on TS_AUTO_REBALANCE_DATA_MOVE, because collecting the
    // objects this node publishes is not a data-movement feature -- a deployment that writes
    // shared objects needs them collected whether or not shards ever move. Zero disables it.
    let shared_store_collect_interval_ms = env_u64("TS_SHARED_STORE_COLLECT_INTERVAL_MS", 60_000);
    let shared_store_keep_checkpoints = env_usize("TS_SHARED_STORE_KEEP_CHECKPOINTS", 2);
    let _networked_collector = _matrixobject_networked_durability.as_ref()
        .filter(|_| shared_store_collect_interval_ms > 0)
        .map(|owner| {
            let sink = Arc::downgrade(&owner.sink);
            let engine = engine.clone();
            let policy = temporalstore_rust::SharedStoreCursorAbandonPolicy {
                max_cursor_age_ms: env_u64("TS_SHARED_STORE_CURSOR_MAX_AGE_MS", 0),
                max_cursor_lag_entries: env_u64("TS_SHARED_STORE_CURSOR_MAX_LAG_ENTRIES", 0),
            };
            NetworkedCollector::start(shared_store_collect_interval_ms, move |stop| {
                let Some(sink) = sink.upgrade() else { return };
                NetworkedCollector::for_each_shard(&engine.loaded_shard_ids(), stop, |shard| {
                    if NetworkedCollector::stopping(stop) { return; }
                    let Some((version, node, current)) = engine.networked_collection_owner(shard) else {
                        return;
                    };
                    let Some(writer) = sink.writer(shard) else { return };
                    if !writer.matches_networked_placement(shard, version, node, false) {
                        return;
                    }
                    let cancelled = || {
                        NetworkedCollector::stopping(stop) || !current()
                            || !sink.writers.try_read().is_ok_and(|writers| {
                                writers.get(&shard).is_some_and(|live| Arc::ptr_eq(live, &writer))
                            })
                    };
                    if cancelled() { return; }
                    match sink.handle.block_on(writer.collect_networked_checkpoint_until(
                        shard, shared_store_keep_checkpoints, policy, cancelled,
                    )) {
                        Ok(report) if !report.blocked_reason.is_empty() => {
                            warn!(shard, reason = %report.blocked_reason, "networked collection deferred");
                        }
                        Ok(report) if report.deleted_wal_objects + report.deleted_checkpoint_objects > 0 => {
                            info!(shard, retained_from = report.retain_from_wal_index,
                                deleted_wal = report.deleted_wal_objects,
                                deleted_objects = report.deleted_checkpoint_objects,
                                "networked checkpoint collection");
                        }
                        Ok(_) => {}
                        Err(err) => warn!(shard, %err, "networked checkpoint collection failed"),
                    }
                });
            })
        });
    let _shared_store_collector = match &storage_backend {
        StorageBackend::SharedPath { root, cluster_id }
            if shared_store_collect_interval_ms > 0 && _matrixobject_networked_durability.is_none() =>
        {
            // OFF BY DEFAULT, and that is a decision rather than caution. Dropping a
            // consumer's cursor is the only thing that bounds a log a consumer is pinning, but
            // nothing on this node's write path writes a consumer cursor, so turning it on by
            // default would mean picking a bound whose regime no deployment here reaches. What
            // bounds the log in a default deployment is the checkpoint the pass collects to. A
            // deployment with real consumers sets these, and then a consumer that stops reading
            // loses its resume instead of the cluster losing its disk.
            let cursor_abandon = temporalstore_rust::SharedStoreCursorAbandonPolicy {
                max_cursor_age_ms: env_u64("TS_SHARED_STORE_CURSOR_MAX_AGE_MS", 0),
                max_cursor_lag_entries: env_u64("TS_SHARED_STORE_CURSOR_MAX_LAG_ENTRIES", 0),
            };
            let collector = Arc::new(
                SharedStoreReplicator::new(
                    cluster_id.clone(),
                    Arc::new(FileObjectStore::new(root.clone())),
                )
                .with_cursor_abandon_policy(cursor_abandon),
            );
            let collector_engine = engine.clone();
            let collector_runtime = Arc::clone(&blob_runtime);
            info!(
                interval_ms = shared_store_collect_interval_ms,
                keep_checkpoints = shared_store_keep_checkpoints,
                objects = %root.display(),
                "shared-store collection enabled: log collected to the newest checkpoint"
            );
            Some(std::thread::spawn(move || loop {
                std::thread::sleep(std::time::Duration::from_millis(
                    shared_store_collect_interval_ms,
                ));
                for shard_id in collector_engine.loaded_shard_ids() {
                    match collector_runtime.block_on(
                        collector.collect_to_checkpoint(shard_id, shared_store_keep_checkpoints),
                    ) {
                        Ok(report) if !report.blocked_reason.is_empty() => warn!(
                            shard_id,
                            reason = %report.blocked_reason,
                            "shared-store collection declined: the shared log is unbounded until this shard checkpoints"
                        ),
                        Ok(report)
                            if report.deleted_wal_objects > 0
                                || report.deleted_checkpoint_objects > 0 =>
                        {
                            info!(
                                shard_id,
                                deleted_wal_objects = report.deleted_wal_objects,
                                deleted_checkpoints = report.deleted_checkpoints,
                                deleted_checkpoint_objects = report.deleted_checkpoint_objects,
                                checkpoint_wal_index = report.checkpoint_wal_index,
                                retain_from_wal_index = report.retain_from_wal_index,
                                clamped_to_cursor = report.clamped_to_cursor,
                                abandoned_cursor_wal_index =
                                    ?report.abandoned_cursor_wal_index,
                                abandoned_reason = %report.abandoned_reason,
                                "shared-store collection"
                            );
                        }
                        Ok(_) => {}
                        Err(err) => {
                            warn!(shard_id, error = %err, "shared-store collection failed")
                        }
                    }
                }
            }))
        }
        _ => None,
    };

    info!(%addr, "temporalstore server listening");
    // Streaming pre-handler: owns `/blob/<key>` and moves bytes straight between
    // the socket and the object store (no full-body buffering). Everything else
    // is Declined and falls through to the buffered handler below.
    let stream_blob_store = Arc::clone(&blob_store);
    let stream_shared_blob_store = shared_blob_store.clone();
    let stream_blob_runtime = Arc::clone(&blob_runtime);
    let stream_blob_peer_addrs = blob_peer_addrs.clone();
    let stream_blob_peer_timeout_ms = blob_peer_timeout_ms;
    let placement_sink = _matrixobject_networked_durability.as_ref().map(|owner| owner.sink.clone());
    let handler_replicator = shard_replicator.clone();
    let handler_block_runtime = Arc::clone(&blob_runtime);
    let stream_chunk_bytes = blob_chunk_bytes;
    let stream_context_engine = engine.clone();
    let executor = grpc::DataNodeExecutor { runtime: runtime.clone(), raft: raft_groups.clone() };
    let stream_aggregate_runtime = executor.clone();
    let rebalance_admin_token = temporalstore_rust::meta::admin_auth_token();
    let raft_peer_token = raft_groups.as_ref()
        .and_then(|groups| groups.primary().runtime.peer_auth_token())
        .map(str::to_owned);
    let dump_controller = if serve_roots {
        RequestController { timeout_ms: env_u64("TS_SHARED_DUMP_TIMEOUT_MS", 30_000) }
    } else {
        RequestController::default()
    };
    let execute_controller = if serve_roots {
        RequestController { timeout_ms: env_u64("TS_SHARED_EXECUTE_TIMEOUT_MS", 5_000) }
    } else {
        RequestController::default()
    };
    let serve_result = serve_data_connections(
        &addr,
        #[cfg(all(feature = "navy-recovery", target_os = "linux"))]
        shutdown.as_ref(),
        move |head, transfer| {
            let scoped_raft_route = head.path.strip_prefix("/raft/shards/")
                .and_then(|path| path.split_once('/')).map(|(_, endpoint)| endpoint);
            if scoped_raft_route == Some("control/accept_leadership")
                && (raft_peer_token.is_none() || head.bearer_token != raft_peer_token)
            {
                let _ = transfer.drain_body();
                write_stream_json(transfer, 401, &Status::error("unauthorized", "invalid Raft peer token"));
                return StreamAction::Handled;
            }
            if (matches!(head.path.as_str(),
                "/raft/bootstrap_shard" | "/raft/load_initial_shard"
                    | "/raft/rebalance/register_peer" | "/raft/rebalance/bootstrap_learner")
                || scoped_raft_route == Some("control/transfer_leader"))
                && (rebalance_admin_token.is_none() || head.bearer_token != rebalance_admin_token)
            {
                let _ = transfer.drain_body();
                write_stream_json(transfer, 401, &Status::error("unauthorized", "invalid metaserver admin token"));
                return StreamAction::Handled;
            }
            if matches!(head.path.as_str(),
                "/raft/rebalance/change_voters" | "/shards/update_membership" | "/shards/unload_rebalance_source"
            ) && rebalance_admin_token.as_deref().is_some_and(|token| head.bearer_token.as_deref() != Some(token))
            {
                let _ = transfer.drain_body();
                write_stream_json(transfer, 401, &Status::error("unauthorized", "invalid metaserver admin token"));
                return StreamAction::Handled;
            }
            if let StreamAction::Handled = context_explicit_route::handle(&stream_context_engine, head, transfer) {
                return StreamAction::Handled;
            }
            if head.method == "POST" && head.path == "/batch_feature_aggregate_protobuf" {
                handle_shared_feature_aggregate(&stream_aggregate_runtime, transfer);
                return StreamAction::Handled;
            }
            handle_blob_stream(
                head,
                transfer,
                &stream_blob_store,
                stream_shared_blob_store.as_deref(),
                &stream_blob_runtime,
                stream_chunk_bytes,
                stream_blob_peer_addrs.as_deref().map(Vec::as_slice),
                stream_blob_peer_timeout_ms,
            )
        },
        move |request| {
        debug!(method = %request.method, path = %request.path, "serving request");
        if let Some(response) = handle_ping_route(&request) {
            return response;
        }
        if let Some(response) = handle_readiness_route(&request) {
            return response;
        }
        if let Some(groups) = &raft_groups {
            if let Some(response) = groups.handle_route(&request) {
                return response;
            }
        }
        match (request.method.as_str(), request.path.as_str()) {
            ("GET", "/health") => json_response(200, &Status::ok()),
            ("POST", "/lmcache_blob_inventory") => {
                if let Some(store) = shared_blob_store.as_deref() {
                    handler_block_runtime.block_on(lmcache_blob_inventory::handle_shared(&request.body, &blob_store, store))
                } else {
                    lmcache_blob_inventory::handle(&request.body, &blob_store)
                }
            }
            ("POST", "/batch_probe_blobs") => {
                handle_blob_batch_probe(&request.body, &blob_store, shared_blob_store.as_deref(), &handler_block_runtime)
            }
            ("POST", "/batch_delete_blobs") => {
                handle_blob_batch_delete(&request.body, &blob_store, shared_blob_store.as_deref(), &handler_block_runtime)
            }

            ("GET", "/metrics") => {
                let mut metrics = engine.prometheus_metrics();
                append_ingestion_metrics(&mut metrics, &engine);
                append_runtime_metrics(&mut metrics, &runtime);
                append_storage_backend_metric(&mut metrics, &storage_backend, &storage_reason);
                let holes = placement_sink.as_ref().map(|sink| sink.open_wal_holes()).unwrap_or_default();
                append_networked_wal_hole_metrics(&mut metrics, holes);
                if let Some(raft_state) = &raft_state {
                    metrics.push_str(&raft_state.runtime.cluster().prometheus_metrics());
                }
                (200, metrics.into_bytes())
            }
            ("GET", "/server/lock_holds") => {
                (200, temporalstore_rust::engine::shard_guard::hold_report_json().into_bytes())
            }
            ("GET", "/server/info") => json_response(200, &engine.loaded_shard_stats()),
            ("GET", "/server/runtime_stats") => json_response(200, &runtime.stats()),
            ("GET", "/server/preflight") => json_response(200, &runtime.preflight_report()),
            ("GET", "/server/lifecycle") => json_response(200, &runtime.lifecycle_report()),
            ("GET", "/server/lifecycle/persistence") => {
                json_response(200, &runtime.lifecycle_persistence_report())
            }
            ("GET", "/server/lifecycle/tokens") => json_response(200, &runtime.lifecycle_tokens()),
            ("GET", "/server/lifecycle/snapshot") => {
                json_response(200, &runtime.lifecycle_snapshot())
            }
            ("POST", "/server/lifecycle/tokens/require") => {
                match parse_json::<SchedulerLifecycleToken>(&request.body) {
                    Ok(token) => {
                        runtime.require_lifecycle_token(token);
                        json_response(200, &Status::ok())
                    }
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/server/lifecycle/snapshot/restore") => {
                match parse_json::<DataNodeLifecycleSnapshot>(&request.body) {
                    Ok(snapshot) => {
                        json_response(200, &runtime.restore_lifecycle_snapshot(snapshot))
                    }
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/server/lifecycle/snapshot/save") => {
                match parse_json::<LifecycleSnapshotFileRequest>(&request.body) {
                    Ok(req) => json_response(200, &save_lifecycle_snapshot_file(&runtime, req)),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/server/lifecycle/snapshot/load") => {
                match parse_json::<LifecycleSnapshotFileRequest>(&request.body) {
                    Ok(req) => json_response(200, &load_lifecycle_snapshot_file(&runtime, req)),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/server/topology/validate") | ("POST", "/ServerService/ValidateTopology") => {
                match parse_json::<ServerTopologyValidationRequest>(&request.body) {
                    Ok(req) => json_response(
                        200,
                        &validate_node_topology_from_meta(
                            &runtime,
                            &meta_addr,
                            &advertised_addr,
                            req,
                        ),
                    ),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            // Per loaded shard, its dirty routing-bucket count from the engine:
            // `[{"shard_id": .., "dirty_buckets": ..}]`, clean shards omitted. The path keeps its
            // name; the data node keeps no per-key dirty set to list.
            ("GET", "/server/dirty_objects") => json_response(200, &runtime.dirty_objects()),
            ("GET", "/server/queued_shard_workers") => {
                json_response(200, &runtime.queued_shard_worker_infos())
            }
            ("GET", path) if path.starts_with("/server/storage/slots/") => {
                let shard_id = path
                    .trim_start_matches("/server/storage/slots/")
                    .parse()
                    .unwrap_or_default();
                json_response(200, &engine.bucket_storage_summaries(shard_id))
            }
            ("GET", path) if path.starts_with("/server/storage/recovery_boundary/") => {
                let shard_id = path
                    .trim_start_matches("/server/storage/recovery_boundary/")
                    .parse()
                    .unwrap_or_default();
                json_response(200, &engine.storage_recovery_boundary_report(shard_id))
            }
            ("GET", path) if path.starts_with("/server/storage/readiness/") => {
                let shard_id = path
                    .trim_start_matches("/server/storage/readiness/")
                    .parse()
                    .unwrap_or_default();
                json_response(200, &runtime.storage_production_readiness_report(shard_id))
            }
            ("GET", path) if path.starts_with("/server/storage/cache/") => {
                let shard_id = path
                    .trim_start_matches("/server/storage/cache/")
                    .parse()
                    .unwrap_or_default();
                json_response(200, &runtime.storage_cache_inspection_report(shard_id))
            }
            ("POST", "/server/storage/cache/invalidate_slot") => {
                match parse_json::<StorageCacheInvalidateBucketRequest>(&request.body) {
                    Ok(req) => match engine.invalidate_storage_cache_bucket(req) {
                        Ok(report) => json_response(200, &report),
                        Err(status) => json_response(500, &status),
                    },
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/server/storage/readiness") => {
                match parse_json::<StorageProductionReadinessRequest>(&request.body) {
                    Ok(req) => json_response(
                        200,
                        &runtime.storage_production_readiness_report_with_policy(
                            req.shard_id,
                            req.policy,
                        ),
                    ),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/server/storage/lifecycle/plan") => {
                match parse_json::<StorageLifecycleRequest>(&request.body) {
                    Ok(req) => json_response(200, &runtime.storage_lifecycle_plan(req)),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/server/storage/lifecycle/apply") => {
                match parse_json::<StorageLifecycleRequest>(&request.body) {
                    Ok(req) => json_response(200, &runtime.apply_storage_lifecycle(req)),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/server/storage/manager/cycle") => {
                // THE BOUNDS COME FROM THE DECODE, NOT FROM `Default`, AND THAT IS WHY THEY
                // CARRY A NAMED `serde` DEFAULT. A caller who does not name a per-round bound
                // sends an ABSENT field, and a bare `#[serde(default)]` on a number decodes
                // that to 0 -- which means NO bound in every one of them, not a small one.
                // The shipped values live on `StorageManagerCycleRequest` beside the
                // constants that state the arithmetic for each; this route reaches them only
                // because each field names its default function.
                // `a_cycle_request_that_names_no_bound_still_arrives_bounded` asserts this
                // route, not the struct. Naming a bound 0 explicitly still asks for an
                // unbounded round.
                match parse_json::<StorageManagerCycleRequest>(&request.body) {
                    Ok(req) => json_response(
                        200,
                        &runtime.submit_storage_manager_cycle(req, RequestController::default()),
                    ),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/heartbeat") => json_response(
                200,
                &send_heartbeat(
                    &engine,
                    &runtime,
                    raft_groups.as_deref(),
                    &meta_control,
                    &advertised_addr,
                    &binary_version,
                    boot_time_ms,
                ),
            ),
            ("GET", path) if path.starts_with("/jobs/") => {
                let job_id = path
                    .trim_start_matches("/jobs/")
                    .parse()
                    .unwrap_or_default();
                json_response(200, &runtime.job_status(job_id))
            }
            ("POST", path) if path.starts_with("/jobs/") && path.ends_with("/cancel") => {
                let job_id = path
                    .trim_start_matches("/jobs/")
                    .trim_end_matches("/cancel")
                    .trim_end_matches('/')
                    .parse()
                    .unwrap_or_default();
                json_response(200, &runtime.cancel_job(job_id))
            }
            ("GET", path) if path.starts_with("/server/shard_worker/") => {
                let shard_id = path
                    .trim_start_matches("/server/shard_worker/")
                    .parse()
                    .unwrap_or_default();
                json_response(200, &runtime.shard_worker_info(shard_id))
            }
            ("POST", "/shard/publish_checkpoint") => {
                match parse_json::<PublishShardCheckpointRequest>(&request.body) {
                    Ok(req) => json_response(
                        200,
                        &match &placement_sink {
                            Some(sink) => sink.publish_position(&runtime, &engine, req.shard_id),
                            None => publish_shard_checkpoint(
                                &handler_replicator, &handler_block_runtime, &engine, req.shard_id,
                            ),
                        },
                    ),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/raft/load_initial_shard") => match parse_json::<LoadShardRequest>(&request.body) {
                Ok(req) => {
                    let Some((groups, bootstrap)) = raft_groups.as_ref().and_then(|groups| {
                        groups.bootstrap.as_ref().map(|bootstrap| (groups, bootstrap))
                    }) else {
                        return json_response(200, &LoadShardResponse {
                            status: Status::error("bootstrap_unavailable", "Raft bootstrap is unavailable"),
                        });
                    };
                    let result = bootstrap.load_initial(req, groups, &engine, false, |req| {
                        load_with_shared_storage(&runtime, &handler_replicator, &handler_block_runtime, &engine, req)
                    });
                    json_response(200, &result)
                }
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("POST", "/load") => match parse_json::<LoadShardRequest>(&request.body) {
                Ok(req) => {
                    let load = |req| match &placement_sink {
                        Some(sink) => sink.place(&runtime, &engine, req, false),
                        None => load_with_shared_storage(
                            &runtime, &handler_replicator, &handler_block_runtime, &engine, req,
                        ),
                    };
                    let load_response = match &raft_groups {
                        Some(groups) if groups.for_shard(req.shard_id).is_ok_and(|group| group.bootstrap_learner) => {
                            match &groups.bootstrap {
                                Some(bootstrap) => bootstrap.load_initial(req, groups, &engine, true, load),
                                None => load(req),
                            }
                        }
                        _ => load(req),
                    };
                    json_response(200, &load_response)
                }
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("POST", "/reload") => match parse_json::<LoadShardRequest>(&request.body) {
                Ok(req) => {
                    let result = match &placement_sink {
                        Some(sink) => sink.place(&runtime, &engine, req, true),
                        None => runtime.reload_shard_with(req),
                    };
                    json_response(200, &result)
                }
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("POST", "/unload") => match parse_json::<UnloadShardRequest>(&request.body) {
                Ok(req) => {
                    let shard_id = req.shard_id;
                    let response = match raft_groups.as_ref().and_then(|groups| groups.bootstrap.as_ref()) {
                        Some(bootstrap) => bootstrap.unload_and_forget(shard_id, None, || runtime.unload_shard_with(req)),
                        None => runtime.unload_shard_with(req),
                    };
                    json_response(200, &response)
                },
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("POST", "/shards/unload_rebalance_source") => {
                match parse_json::<SchedulerLifecycleToken>(&request.body) {
                    Ok(token) => {
                        let (shard_id, version) = (token.shard_id, token.load_version);
                        let response = match raft_groups.as_ref().and_then(|groups| groups.bootstrap.as_ref()) {
                            Some(bootstrap) => bootstrap.unload_and_forget(shard_id, Some(version), || runtime.unload_rebalance_source(token)),
                            None => runtime.unload_rebalance_source(token),
                        };
                        json_response(200, &response)
                    },
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/async_load") => match parse_json::<LoadShardRequest>(&request.body) {
                Ok(req) => {
                    json_response(200, &runtime.submit_load(req, RequestController::default()))
                }
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("POST", "/async_reload") => match parse_json::<LoadShardRequest>(&request.body) {
                Ok(req) => json_response(
                    200,
                    &runtime.submit_reload(req, RequestController::default()),
                ),
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("POST", "/async_unload") => match parse_json::<UnloadShardRequest>(&request.body) {
                Ok(req) => json_response(
                    200,
                    &runtime.submit_unload(req, RequestController::default()),
                ),
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("POST", "/execute") => match parse_json::<ExecuteRequest>(&request.body) {
                Ok(req) => {
                    if let Some(groups) = &raft_groups {
                        match groups.for_shard(req.shard_id).and_then(|raft_state| {
                            runtime.validate_foreground_write_allowed(
                                req.shard_id,
                                std::slice::from_ref(&req.command),
                            )?;
                            Ok(raft_state)
                        }) {
                            Ok(raft_state) => json_response(200, &execute_via_server_raft(&raft_state, req)),
                            Err(status) => json_response(
                                200,
                                &ExecuteResponse {
                                    status,
                                    response: temporalstore_rust::CommandResponse::Empty,
                                },
                            ),
                        }
                    } else {
                        json_response(200, &runtime.execute(req))
                    }
                }
                Err(err) => json_response(
                    400,
                    &ExecuteResponse {
                        status: Status::error("bad_request", err.to_string()),
                        response: temporalstore_rust::CommandResponse::Empty,
                    },
                ),
            },
            ("POST", "/execute_checked") => {
                match parse_json::<CheckedExecuteRequest>(&request.body) {
                    Ok(req) if raft_groups.is_some() => {
                        let response = executor.execute_checked_sdk(ExecuteRequest {
                            shard_id: req.shard_id, command: req.command,
                        }, req.load_version);
                        json_response(200, &temporalstore_rust::CheckedExecuteResponse {
                            status: response.status.clone(), response,
                        })
                    }
                    Ok(req) => json_response(200, &runtime.execute_checked(req)),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/async_execute") => match parse_json::<ExecuteRequest>(&request.body) {
                Ok(req) => json_response(
                    200,
                    &runtime.submit_execute(req, execute_controller),
                ),
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("POST", "/async_execute_checked") => {
                match parse_json::<CheckedExecuteRequest>(&request.body) {
                    Ok(req) => json_response(
                        200,
                        &runtime.submit_checked_execute(req, execute_controller),
                    ),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/batch_execute") => match parse_json::<BatchExecuteRequest>(&request.body) {
                Ok(req) => json_response(200, &executor.batch_execute_sdk(req)),
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("POST", "/batch_execute_protobuf") => {
                match decode_http_batch(&request.body) {
                    Ok((req, version)) => {
                        let result = match version {
                            Some(v) => executor.batch_execute_checked_sdk(req, v),
                            None => executor.batch_execute_sdk(req),
                        };
                        (200, hash_lane_wire::encode_batch_response(result))
                    }
                    Err(err) => json_response(400, &Status::error("bad_request", err)),
                }
            }
            ("POST", "/batch_hash_multi_get_protobuf") => {
                match hash_lane_wire::decode_get_request(&request.body) {
                    Ok(req)
                        if req.keys.len() <= 4096
                            && req.fields.len() <= 4096
                            && req.keys.len().saturating_mul(req.fields.len()) <= 1_000_000 =>
                    {
                        (200, runtime.batch_hash_multi_get_compact_protobuf(req))
                    }
                    Ok(_) => json_response(
                        400,
                        &Status::error(
                            "batch_too_large",
                            "shared-field hash batch exceeds the expansion limit",
                        ),
                    ),
                    Err(err) => json_response(400, &Status::error("bad_request", err)),
                }
            }
            ("POST", "/batch_hash_multi_set_protobuf") => {
                match hash_lane_wire::decode_set_request(&request.body) {
                    Ok(req)
                        if req.rows.len() <= 4096
                            && req.fields.len() <= 4096
                            && req.rows.len().saturating_mul(req.fields.len()) <= 1_000_000 =>
                    {
                        (200, hash_lane_wire::encode_write_response(&runtime.batch_hash_multi_set(req)))
                    }
                    Ok(_) => json_response(
                        400,
                        &Status::error(
                            "batch_too_large",
                            "shared-field hash write exceeds the expansion limit",
                        ),
                    ),
                    Err(err) => json_response(400, &Status::error("bad_request", err)),
                }
            }
            ("POST", "/batch_hash_timestamp_set_protobuf")
            | ("POST", "/batch_hash_timestamp_set_interleaved_protobuf") => {
                match hash_lane_wire::decode_timestamp_request(&request.body) {
                    Ok(req)
                        if req.rows.len() <= 4096
                            && req.fields.len() <= 4096
                            && req.rows.len().saturating_mul(req.fields.len()) <= 1_000_000 =>
                    {
                        let response = if request.path == "/batch_hash_timestamp_set_interleaved_protobuf" {
                            runtime.batch_hash_timestamp_set_borrowed_interleaved(req)
                        } else {
                            runtime.batch_hash_timestamp_set_borrowed(req)
                        };
                        (200, hash_lane_wire::encode_conditional_response(&response))
                    }
                    Ok(_) => json_response(
                        400,
                        &Status::error(
                            "batch_too_large",
                            "conditional hash write exceeds the expansion limit",
                        ),
                    ),
                    Err(err) => json_response(400, &Status::error("bad_request", err)),
                }
            }
            ("POST", "/batch_write_protobuf") => {
                match decode_http_batch(&request.body) {
                    Ok((req, version)) => {
                        let shard_id = req.shard_id;
                        let write = || if raft_groups.is_some() {
                            raft_batch_write(&executor, req)
                        } else {
                            runtime.batch_write(req)
                        };
                        let outcome = match version {
                            Some(v) => runtime.with_load_version(shard_id, v, write)
                                .unwrap_or_else(|status| temporalstore_rust::types::BatchWriteResponse {
                                    status, applied: 0, errors: Vec::new(),
                                }),
                            None => write(),
                        };
                        (200, hash_lane_wire::encode_write_response(&outcome))
                    }
                    Err(err) => json_response(400, &Status::error("bad_request", err)),
                }
            }
            ("POST", "/batch_write") => match parse_json::<BatchExecuteRequest>(&request.body) {
                Ok(req) if raft_groups.is_some() => json_response(200, &raft_batch_write(&executor, req)),
                Ok(req) => json_response(200, &runtime.batch_write(req)),
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("POST", "/execute_replicated") => {
                match parse_json::<ReplicatedExecuteRequest>(&request.body) {
                    Ok(req) => json_response(200, &engine.execute_replicated(req)),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/batch_execute_replicated") => {
                match parse_json::<ReplicatedBatchExecuteRequest>(&request.body) {
                    Ok(req) => json_response(200, &engine.batch_execute_replicated(req)),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/ingest/batch") => ingest_batch_route(&engine, &request.body),
            ("GET", "/ingest/state") => json_response(200, &engine.ingestion_state_report()),
            ("POST", "/context/extract") => {
                match parse_json::<ContextExtractRequest>(&request.body) {
                    Ok(req) => json_response(200, &extract_context(&engine, req)),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/context/ingest_extract") => {
                match parse_json::<ContextIngestExtractRequest>(&request.body) {
                    Ok(req) => json_response(200, &ingest_extract_context(&engine, req)),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/context/retrieve") => {
                match parse_json::<ContextRetrieveRequest>(&request.body) {
                    Ok(req) => json_response(200, &retrieve_context(&engine, req)),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/context/retrieve/nodes") => {
                match parse_json::<ContextRetrieveRequest>(&request.body) {
                    Ok(req) => json_response(200, &retrieve_context_from_nodes(&engine, req)),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/context/inject") => {
                match parse_json::<ContextInjectRequest>(&request.body) {
                    Ok(req) => json_response(200, &inject_context(&engine, req)),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("GET", "/context/workflow/state") => {
                json_response(200, &context_workflow_state_report())
            }
            ("GET", "/context/manage") => json_response(200, &context_pipeline_manage_report()),
            ("GET", "/context/model/providers") => {
                json_response(200, &default_context_model_providers())
            }
            ("POST", "/context/model/provider") => {
                match parse_json::<ContextModelProviderConfig>(&request.body) {
                    Ok(req) => json_response(200, &req),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/batch_execute_checked") => {
                match parse_json::<CheckedBatchExecuteRequest>(&request.body) {
                    Ok(req) if raft_groups.is_some() => {
                        let response = executor.batch_execute_checked_sdk(BatchExecuteRequest {
                            shard_id: req.shard_id, commands: req.commands,
                        }, req.load_version);
                        json_response(200, &temporalstore_rust::CheckedBatchExecuteResponse {
                            status: response.status.clone(), response,
                        })
                    }
                    Ok(req) => json_response(200, &runtime.batch_execute_checked(req)),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/dump") => match parse_json::<DumpShardRequest>(&request.body) {
                Ok(req) => {
                    json_response(200, &runtime.submit_dump(req, dump_controller))
                }
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("POST", "/compact") => match parse_json::<CompactionRequest>(&request.body) {
                Ok(req) => json_response(
                    200,
                    &runtime.submit_compaction(req, RequestController::default()),
                ),
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("POST", "/gc") => match parse_json::<GcRequest>(&request.body) {
                Ok(req) => {
                    json_response(200, &runtime.submit_gc(req, RequestController::default()))
                }
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("POST", "/storage_manager/cycle") => {
                // THE BOUNDS COME FROM THE DECODE, NOT FROM `Default`, AND THAT IS WHY THEY
                // CARRY A NAMED `serde` DEFAULT. A caller who does not name a per-round bound
                // sends an ABSENT field, and a bare `#[serde(default)]` on a number decodes
                // that to 0 -- which means NO bound in every one of them, not a small one.
                // The shipped values live on `StorageManagerCycleRequest` beside the
                // constants that state the arithmetic for each; this route reaches them only
                // because each field names its default function.
                // `a_cycle_request_that_names_no_bound_still_arrives_bounded` asserts this
                // route, not the struct. Naming a bound 0 explicitly still asks for an
                // unbounded round.
                match parse_json::<StorageManagerCycleRequest>(&request.body) {
                    Ok(req) => json_response(
                        200,
                        &runtime.submit_storage_manager_cycle(req, RequestController::default()),
                    ),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/set_config") => match parse_json::<SetConfigRequest>(&request.body) {
                Ok(req) => json_response(200, &engine.set_config(req)),
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("GET", path) if path.starts_with("/get_config/") => {
                let shard_id = path
                    .trim_start_matches("/get_config/")
                    .parse()
                    .unwrap_or_default();
                json_response(200, &engine.get_config(shard_id))
            }
            ("GET", path) if path.starts_with("/get_info/") => {
                let shard_id = path
                    .trim_start_matches("/get_info/")
                    .parse()
                    .unwrap_or_default();
                json_response(200, &engine.get_info(shard_id))
            }
            ("GET", path) if path.starts_with("/get_stats/") => {
                let shard_id = path
                    .trim_start_matches("/get_stats/")
                    .parse()
                    .unwrap_or_default();
                json_response(200, &engine.get_stats(shard_id))
            }
            ("POST", "/update_membership") | ("POST", "/shards/update_membership") => {
                match parse_json::<MembershipUpdateRequest>(&request.body) {
                    Ok(req) if request.path == "/shards/update_membership" => {
                        json_response(200, &engine.update_membership(req))
                    }
                    Ok(req) => json_response(
                        200,
                        &update_membership_with_finish_callback(
                            &engine,
                            &meta_addr,
                            &advertised_addr,
                            req,
                        ),
                    ),
                    Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
                }
            }
            ("POST", "/read_stream") => match parse_json::<StreamReadRequest>(&request.body) {
                Ok(req) => json_response(200, &engine.read_stream(req)),
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            ("POST", "/scan_stream") => match parse_json::<ScanStreamRequest>(&request.body) {
                Ok(req) => json_response(200, &engine.scan_stream(req)),
                Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
            },
            _ => json_response(404, &Status::error("not_found", "unknown server route")),
        }
        },
    );
    // Signal both workers before waiting for either. Keep durability and
    // the cache alive until outstanding maintenance requests have returned.
    let mut collector = _networked_collector;
    if let Some(handle) = &mut collector {
        handle.request_stop();
    }
    drop(_storage_manager_scheduler);
    drop(collector);
    if let Err(err) = serve_result {
        error!(%err, "server serve loop exited");
        std::process::exit(1);
    }
    #[cfg(all(feature = "navy-recovery", target_os = "linux"))]
    if navy_recovery_requested {
        if let Some(cache) = block_cache.as_ref() {
            if let Err(err) = cache.shutdown_matrixcache_navy_recovery() {
                error!(%err, "could not persist the Navy cache after serving stopped");
            }
        }
    }
}

fn serve_data_connections<S, H>(
    addr: &str,
    #[cfg(all(feature = "navy-recovery", target_os = "linux"))]
    shutdown: Option<&navy_shutdown::Termination>,
    stream_handler: S,
    handler: H,
) -> Result<(), temporalstore_rust::http::HttpError>
where
    S: Fn(&temporalstore_rust::http::RequestHead, &mut StreamTransfer) -> StreamAction
        + Send
        + Sync
        + 'static,
    H: Fn(HttpRequest) -> (u16, Vec<u8>) + Send + Sync + 'static,
{
    #[cfg(all(feature = "navy-recovery", target_os = "linux"))]
    if let Some(shutdown) = shutdown {
        return shutdown.serve(addr, stream_handler, handler);
    }
    serve_with_stream_handler(addr, stream_handler, handler)
}

fn open_server_block_cache(
    default_dir: std::path::PathBuf,
    recovery_root: Option<&std::path::Path>,
    raft_enabled: bool,
) -> Result<Option<Arc<temporalstore_rust::block_store::block_cache::BlockCache>>, String> {
    use temporalstore_rust::block_store::block_cache::BlockCache;
    let Some(root) = recovery_root else {
        return BlockCache::open_from_env(default_dir);
    };
    if raft_enabled {
        return Err("Navy recovery requires a dedicated BlockStore cache; TS_SERVER_RAFT shares one cache between replica roots".into());
    }
    #[cfg(not(all(feature = "navy-recovery", target_os = "linux")))]
    {
        let _ = (root, default_dir);
        Err("TS_BLOCK_CACHE_NAVY_RECOVERY_ENABLED requires a Linux build with navy-recovery".into())
    }
    #[cfg(all(feature = "navy-recovery", target_os = "linux"))]
    {
        use temporalstore_rust::block_store::block_cache::BlockCacheConfig;
        use temporalstore_rust::env_flag::env_value;
        let config = BlockCacheConfig::from_env(default_dir)?;
        if !config.enabled
            || env_value("TS_BLOCK_CACHE_BACKEND").as_deref() != Some("matrixcache")
            || !matches!(
                env_value("TS_BLOCK_CACHE_MATRIXCACHE_SSD_BACKEND").as_deref(),
                None | Some("navy")
            )
        {
            return Err("TS_BLOCK_CACHE_NAVY_RECOVERY_ENABLED requires an enabled MatrixCache Navy block cache".into());
        }
        let library = env_value("TS_BLOCK_CACHE_CACHELIB_LIBRARY")
            .ok_or("TS_BLOCK_CACHE_CACHELIB_LIBRARY must name the Navy bridge")?;
        BlockCache::open_matrixcache_navy_recovery_from_env(
            &config, std::path::Path::new(&library), root,
        )
    }
}

fn handle_ping_route(request: &HttpRequest) -> Option<(u16, Vec<u8>)> {
    match (request.method.as_str(), request.path.as_str()) {
        ("GET" | "POST", "/ping" | "/ServerService/Ping") => {
            Some(json_response(200, &Status::ok()))
        }
        _ => None,
    }
}

fn handle_readiness_route(request: &HttpRequest) -> Option<(u16, Vec<u8>)> {
    match (request.method.as_str(), request.path.as_str()) {
        ("GET", "/readiness") => {
            Some(json_response(200, &production_readiness_report()))
        }
        _ => None,
    }
}

const MAX_BLOB_DELETE_BATCH_KEYS: usize = 256;
const MAX_BLOB_DELETE_BATCH_BODY: usize = 512 * 1024;

#[derive(serde::Deserialize)]
struct BlobDeleteBatchRequest {
    keys: Vec<String>,
}

fn handle_blob_batch_delete(
    body: &[u8],
    blob_store: &FileObjectStore,
    shared: Option<&shared_blob::SharedBlobStore>,
    runtime: &tokio::runtime::Runtime,
) -> (u16, Vec<u8>) {
    if body.len() > MAX_BLOB_DELETE_BATCH_BODY {
        return json_response(
            413,
            &Status::error("blob_delete_batch_too_large", "blob delete batch body exceeds 512 KiB"),
        );
    }
    let request: BlobDeleteBatchRequest = match serde_json::from_slice(body) {
        Ok(request) => request,
        Err(_) => {
            return json_response(
                400,
                &Status::error("bad_request", "blob delete batch requires a keys array"),
            );
        }
    };
    if request.keys.len() > MAX_BLOB_DELETE_BATCH_KEYS {
        return json_response(
            400,
            &Status::error("blob_delete_batch_too_large", "at most 256 blob keys per batch"),
        );
    }
    let deleted = runtime.block_on(async {
        let mut deleted = Vec::with_capacity(request.keys.len());
        for key in request.keys {
            let removed = if key.is_empty() || blob_store.object_path(&key).is_err() {
                false
            } else if let Some(shared) = shared {
                shared.delete(&key).await.is_ok()
            } else {
                blob_store.delete(&key).await.is_ok()
            };
            deleted.push(removed);
        }
        deleted
    });
    json_response(200, &serde_json::json!({ "deleted": deleted }))
}

const MAX_BLOB_READ_BATCH_KEYS: usize = 32;
const MAX_BLOB_READ_BATCH_BODY: usize = 64 * 1024;
const MAX_BLOB_READ_BATCH_PAYLOAD: usize = 512 * 1024 * 1024;

#[derive(serde::Deserialize)]
struct BlobBatchReadItem {
    key: String,
    length: usize,
}

const MAX_BLOB_BATCH_KEYS: usize = MAX_BLOB_READ_BATCH_KEYS;
const MAX_BLOB_BATCH_BODY: usize = MAX_BLOB_READ_BATCH_BODY;
const MAX_BLOB_BATCH_PAYLOAD: usize = MAX_BLOB_READ_BATCH_PAYLOAD;
type BlobBatchItem = BlobBatchReadItem;

fn handle_blob_batch_probe(
    body: &[u8],
    store: &FileObjectStore,
    shared: Option<&shared_blob::SharedBlobStore>,
    runtime: &tokio::runtime::Runtime,
) -> (u16, Vec<u8>) {
    if body.len() > MAX_BLOB_BATCH_BODY {
        return json_response(
            413,
            &Status::error("batch_too_large", "blob probe body exceeds 64 KiB"),
        );
    }
    let items: Vec<BlobBatchItem> = match serde_json::from_slice::<Vec<BlobBatchItem>>(body) {
        Ok(items) if items.len() <= MAX_BLOB_DELETE_BATCH_KEYS => items,
        _ => {
            return json_response(
                400,
                &Status::error("bad_request", "invalid blob probe batch"),
            )
        }
    };
    let mut found = Vec::with_capacity(items.len());
    for item in items {
        let path = match store.object_path(&item.key) {
            Ok(path) if !item.key.is_empty() => path,
            _ => {
                return json_response(400, &Status::error("bad_request", "invalid blob probe key"))
            }
        };
        if let Some(shared) = shared {
            match runtime.block_on(shared.open(&item.key)) {
                Ok(manifest) => found.push(manifest.is_some_and(|manifest| manifest.length == item.length as u64)),
                Err(_) => return json_response(500, &Status::error("blob_probe_failed", "unable to inspect shared blob")),
            }
            continue;
        }
        match fs::symlink_metadata(path) {
            Ok(meta) => found.push(meta.is_file() && meta.len() == item.length as u64),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => found.push(false),
            Err(_) => {
                return json_response(
                    500,
                    &Status::error("blob_probe_failed", "unable to inspect blob"),
                )
            }
        }
    }
    json_response(200, &found)
}

fn read_blob_body_exact(
    transfer: &mut StreamTransfer,
    mut buffer: &mut [u8],
) -> std::io::Result<()> {
    while !buffer.is_empty() {
        let count = transfer.read_body(buffer)?;
        if count == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buffer = &mut buffer[count..];
    }
    Ok(())
}

fn stream_blob_batch_write(
    transfer: &mut StreamTransfer,
    store: &FileObjectStore,
    shared: Option<&shared_blob::SharedBlobStore>,
    runtime: &tokio::runtime::Runtime,
    chunk_bytes: usize,
) -> std::io::Result<()> {
    let mut encoded_length = [0u8; 4];
    read_blob_body_exact(transfer, &mut encoded_length)?;
    let control_len = u32::from_be_bytes(encoded_length) as usize;
    let items = if control_len <= MAX_BLOB_BATCH_BODY
        && control_len <= transfer.body_len().saturating_sub(encoded_length.len())
    {
        let mut control = vec![0; control_len];
        read_blob_body_exact(transfer, &mut control)?;
        serde_json::from_slice::<Vec<BlobBatchItem>>(&control).ok()
    } else {
        None
    };
    let paths = items.and_then(|items| {
        if items.is_empty() || items.len() > MAX_BLOB_BATCH_KEYS {
            return None;
        }
        let payload_len = items
            .iter()
            .try_fold(0usize, |sum, item| sum.checked_add(item.length))?;
        if payload_len > MAX_BLOB_BATCH_PAYLOAD
            || transfer.body_len() != encoded_length.len() + control_len + payload_len
        {
            return None;
        }
        let mut names = BTreeSet::new();
        items
            .iter()
            .map(|item| {
                if item.key.is_empty() || !names.insert(item.key.as_str()) {
                    return None;
                }
                Some((store.object_path(&item.key).ok()?, item.key.clone(), item.length))
            })
            .collect::<Option<Vec<_>>>()
    });
    let Some(paths) = paths else {
        write_stream_json(
            transfer,
            400,
            &Status::error("bad_request", "invalid blob write batch"),
        );
        transfer.abort_response();
        return Ok(());
    };

    let largest = paths.iter().map(|(_, _, length)| *length).max().unwrap_or(0);
    let mut buffer = vec![0; largest.min(chunk_bytes.max(1))];
    let mut statuses = Vec::with_capacity(paths.len());
    for (path, key, length) in paths {
        let mut remaining = length;
        let read = |out: &mut [u8]| {
            let count = transfer.read_body(out)?;
            remaining -= count;
            Ok::<_, std::io::Error>(count)
        };
        let saved = if let Some(shared) = shared {
            runtime.block_on(shared.put(&key, length, chunk_bytes, read)).is_ok()
        } else {
            replace_blob_with_buffer(&path, length, &mut buffer, read).is_ok()
        };
        // A filesystem error can occur before all bytes for this entry arrive.
        // Consume the rest of that entry before beginning the next file.
        while remaining > 0 {
            let count = remaining.min(buffer.len());
            read_blob_body_exact(transfer, &mut buffer[..count])?;
            remaining -= count;
        }
        statuses.push(u8::from(saved));
    }

    transfer.send_head(200, "application/octet-stream", statuses.len())?;
    transfer.write_chunk(&statuses)?;
    transfer.flush()
}

fn stream_blob_batch_read(
    transfer: &mut StreamTransfer,
    store: &FileObjectStore,
    shared: Option<&shared_blob::SharedBlobStore>,
    runtime: &tokio::runtime::Runtime,
    chunk_bytes: usize,
) -> std::io::Result<()> {
    if transfer.body_len() > MAX_BLOB_READ_BATCH_BODY {
        transfer.drain_body()?;
        write_stream_json(
            transfer,
            413,
            &Status::error(
                "blob_read_batch_too_large",
                "blob read batch body exceeds 64 KiB",
            ),
        );
        return Ok(());
    }

    let mut body = vec![0; transfer.body_len()];
    let mut offset = 0;
    while offset < body.len() {
        let count = transfer.read_body(&mut body[offset..])?;
        if count == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        offset += count;
    }
    let Ok(items) = serde_json::from_slice::<Vec<BlobBatchReadItem>>(&body) else {
        write_stream_json(
            transfer,
            400,
            &Status::error(
                "bad_request",
                "blob read batch requires an array of keys and lengths",
            ),
        );
        return Ok(());
    };
    let expected = items
        .iter()
        .try_fold(0usize, |sum, item| sum.checked_add(item.length));
    if items.len() > MAX_BLOB_READ_BATCH_KEYS
        || expected.is_none_or(|length| length > MAX_BLOB_READ_BATCH_PAYLOAD)
    {
        write_stream_json(
            transfer,
            400,
            &Status::error(
                "blob_read_batch_too_large",
                "at most 32 keys and 512 MiB per read batch",
            ),
        );
        return Ok(());
    }

    if let Some(shared) = shared {
        let mut statuses = Vec::with_capacity(items.len());
        let mut manifests = Vec::with_capacity(items.len());
        for item in items {
            let status = if item.key.is_empty() || store.object_path(&item.key).is_err() {
                2
            } else {
                match runtime.block_on(shared.open(&item.key)) {
                    Ok(Some(manifest)) if manifest.length == item.length as u64 => {
                        manifests.push(manifest);
                        1
                    }
                    Ok(None) => 0,
                    _ => 2,
                }
            };
            statuses.push(status);
        }
        let length = statuses.len() + manifests.iter().map(|manifest| manifest.length as usize).sum::<usize>();
        transfer.send_head(200, "application/octet-stream", length)?;
        transfer.write_chunk(&statuses)?;
        for manifest in manifests {
            write_shared_blob(transfer, shared, runtime, &manifest)?;
        }
        return transfer.flush();
    }

    // Status table followed by the successful payloads in input order.
    // A local miss allows the caller to try the existing peer and legacy-key path.
    let mut statuses = Vec::with_capacity(items.len());
    let mut files = Vec::with_capacity(items.len());
    for item in items {
        let (status, file) = open_blob_for_batch(store, &item);
        statuses.push(status);
        if let Some(file) = file {
            files.push((file, item.length));
        }
    }
    let payload_len = files.iter().map(|(_, length)| *length).sum::<usize>();
    let max_file = files.iter().map(|(_, length)| *length).max().unwrap_or(0);
    transfer.send_head(
        200,
        "application/octet-stream",
        statuses.len() + payload_len,
    )?;
    transfer.write_chunk(&statuses)?;
    let mut buffer = vec![0u8; chunk_bytes.max(1).min(max_file)];
    for (mut file, mut remaining) in files {
        while remaining > 0 {
            let n = remaining.min(buffer.len());
            file.read_exact(&mut buffer[..n])?;
            transfer.write_chunk(&buffer[..n])?;
            remaining -= n;
        }
    }
    transfer.flush()
}

fn open_blob_for_batch(
    store: &FileObjectStore,
    item: &BlobBatchReadItem,
) -> (u8, Option<fs::File>) {
    if item.key.is_empty() {
        return (2, None);
    }
    let Ok(path) = store.object_path(&item.key) else {
        return (2, None);
    };
    match fs::File::open(path) {
        Ok(file)
            if file
                .metadata()
                .is_ok_and(|meta| meta.is_file() && meta.len() == item.length as u64) =>
        {
            (1, Some(file))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => (0, None),
        _ => (2, None),
    }
}

fn blob_control_body_limit(method: &str, path: &str) -> Option<usize> {
    match (method, path) {
        ("POST", "/lmcache_blob_inventory") => Some(lmcache_blob_inventory::MAX_REQUEST_BYTES),
        ("POST", "/batch_probe_blobs") => Some(MAX_BLOB_BATCH_BODY),
        ("GET", "/batch_write_blobs") => Some(0),
        ("POST", "/batch_write_blobs") => Some(4 + MAX_BLOB_BATCH_BODY + MAX_BLOB_BATCH_PAYLOAD),
        _ => None,
    }
}

/// Streamed attachment endpoint (zero-copy / no full-body buffering).
///
/// `POST|PUT /blob/<key>` copies the request body into a staging file in
/// `chunk_bytes` slices and publishes the replacement once the full body has
/// arrived. It returns a JSON receipt. `GET /blob/<key>` `stat`s the stored object, sends the
/// `Content-Length`, then streams the file to the socket in `chunk_bytes` slices.
///
/// The handler owns every `/blob/<key>` request (always returns
/// `StreamAction::Handled`); any other path is `Declined` so the buffered handler
/// runs. On the error / non-blob-method paths it drains the request body first so
/// the kept-alive connection stays framed.
///
/// Cross-peer availability: when `peer_addrs` is `Some` (raft mode +
/// `TS_BLOB_PEER_FETCH`), a `GET` that misses locally is retried against each peer
/// in turn; the first peer to return 200 has its bytes streamed back to the caller
/// AND cached locally via `append_blob` (read-through), so subsequent reads are
/// local. A request that itself arrives carrying the loop-guard header
/// (`head.blob_peer_fetch_loop_guard`) is served local-only and NEVER re-forwarded,
/// which is what stops peers from fetching from each other forever.
fn handle_blob_stream(
    head: &temporalstore_rust::http::RequestHead,
    transfer: &mut StreamTransfer,
    blob_store: &Arc<FileObjectStore>,
    shared_blob_store: Option<&shared_blob::SharedBlobStore>,
    runtime: &Arc<tokio::runtime::Runtime>,
    chunk_bytes: usize,
    peer_addrs: Option<&[String]>,
    peer_timeout_ms: u64,
) -> StreamAction {
    if blob_control_body_limit(&head.method, &head.path)
        .is_some_and(|limit| head.content_length > limit)
    {
        write_stream_json(
            transfer,
            413,
            &Status::error("body_too_large", "blob control body exceeds its request limit"),
        );
        transfer.abort_response();
        return StreamAction::Handled;
    }
    if head.path == "/batch_write_blobs" {
        let result = match head.method.as_str() {
            "GET" => transfer.drain_body().and_then(|_| {
                transfer.send_head(200, "application/octet-stream", 0)?;
                transfer.flush()
            }),
            "POST" => stream_blob_batch_write(transfer, blob_store, shared_blob_store, runtime, chunk_bytes),
            _ => return StreamAction::Declined,
        };
        if let Err(error) = result {
            debug!(%error, "blob batch write ended early");
            transfer.abort_response();
        }
        return StreamAction::Handled;
    }
    if head.method == "POST" && head.path == "/batch_read_blobs" {
        if let Err(error) = stream_blob_batch_read(transfer, blob_store, shared_blob_store, runtime, chunk_bytes) {
            debug!(%error, "blob batch read ended early");
            transfer.abort_response();
        }
        return StreamAction::Handled;
    }
    let Some(key) = head.path.strip_prefix("/blob/") else {
        return StreamAction::Declined;
    };
    match head.method.as_str() {
        "POST" | "PUT" => {
            if key.is_empty() {
                let _ = transfer.drain_body();
                write_stream_json(
                    transfer,
                    400,
                    &Status::error("bad_request", "missing blob key"),
                );
                return StreamAction::Handled;
            }
            let key = key.to_string();
            let uploaded = if let Some(store) = shared_blob_store {
                let length = transfer.body_len();
                blob_store.object_path(&key).map_err(std::io::Error::other).and_then(|_| {
                    runtime.block_on(store.put(&key, length, chunk_bytes, |out| transfer.read_body(out)))
                        .map(|chunks| (length as u64, length as u64, chunks))
                })
            } else {
                stream_blob_upload(transfer, blob_store, chunk_bytes, &key)
            };
            match uploaded {
                Ok((bytes_written, object_length, chunks)) => write_stream_json(
                    transfer,
                    200,
                    &BlobReceipt {
                        status: Status::ok(),
                        key,
                        bytes_written,
                        object_length,
                        chunks,
                    },
                ),
                Err(err) => {
                    let _ = transfer.drain_body();
                    write_stream_json(
                        transfer,
                        500,
                        &Status::error("blob_write_failed", err.to_string()),
                    );
                }
            }
            StreamAction::Handled
        }
        "GET" => {
            if key.is_empty() {
                write_stream_json(
                    transfer,
                    400,
                    &Status::error("bad_request", "missing blob key"),
                );
                return StreamAction::Handled;
            }
            let downloaded = if let Some(store) = shared_blob_store {
                if blob_store.object_path(key).is_ok() {
                    stream_shared_blob_download(transfer, store, runtime, key)
                } else {
                    Ok(false)
                }
            } else {
                stream_blob_download(transfer, blob_store, chunk_bytes, key)
            };
            match downloaded {
                Ok(true) => {}
                Ok(false) => {
                    // Local miss. Try cross-peer fetch unless this request is
                    // itself a peer-fetch hop (loop guard) or peer-fetch is off.
                    let peers = if head.blob_peer_fetch_loop_guard {
                        None
                    } else {
                        peer_addrs
                    };
                    match peers.and_then(|peers| {
                        peer_fetch_blob(
                            transfer,
                            blob_store,
                            runtime,
                            chunk_bytes,
                            key,
                            peers,
                            peer_timeout_ms,
                        )
                    }) {
                        // A peer served the blob (already streamed to the caller).
                        Some(Ok(())) => {}
                        // A peer had it but the socket broke mid-stream to the
                        // caller: head already sent, nothing to recover.
                        Some(Err(_)) => {}
                        // No peer had it (or peer-fetch disabled): 404 as today.
                        None => write_stream_json(
                            transfer,
                            404,
                            &Status::error("blob_not_found", key.to_string()),
                        ),
                    }
                }
                // A mid-stream socket error: the head is already sent, nothing to
                // recover; drop the connection.
                Err(_) => {}
            }
            StreamAction::Handled
        }
        "DELETE" => {
            let _ = transfer.drain_body();
            if key.is_empty() {
                write_stream_json(
                    transfer,
                    400,
                    &Status::error("bad_request", "missing blob key"),
                );
                return StreamAction::Handled;
            }
            let removed = if let Some(store) = shared_blob_store {
                blob_store.object_path(key).map_err(std::io::Error::other)
                    .and_then(|_| runtime.block_on(store.delete(key)))
            } else {
                runtime.block_on(blob_store.delete(key)).map_err(std::io::Error::other)
            };
            match removed {
                Ok(()) => write_stream_json(transfer, 200, &Status::ok()),
                Err(err) => write_stream_json(
                    transfer,
                    500,
                    &Status::error("blob_delete_failed", err.to_string()),
                ),
            }
            StreamAction::Handled
        }
        _ => {
            let _ = transfer.drain_body();
            write_stream_json(
                transfer,
                405,
                &Status::error("method_not_allowed", "use POST, PUT, GET or DELETE on /blob/<key>"),
            );
            StreamAction::Handled
        }
    }
}

/// Serialize `value` and write it as a complete streamed JSON response.
fn write_stream_json<T: Serialize>(transfer: &mut StreamTransfer, status: u16, value: &T) {
    let (_status, body) = json_response(status, value);
    let _ = transfer.send_head(status, "application/json", body.len());
    let _ = transfer.write_chunk(&body);
    let _ = transfer.flush();
}

fn decode_http_batch(body: &[u8]) -> Result<(BatchExecuteRequest, Option<u64>), String> {
    use prost::Message;
    use temporalstore_rust::sdk::{sdk_batch_request_to_types, v1};
    let wire = v1::BatchExecuteRequest::decode(body)
        .map_err(|error| format!("invalid protobuf body: {error}"))?;
    let version = wire.load_version;
    sdk_batch_request_to_types(wire)
        .map(|request| (request, version))
        .map_err(|error| error.message().to_owned())
}

fn raft_batch_write(
    executor: &grpc::DataNodeExecutor,
    request: BatchExecuteRequest,
) -> temporalstore_rust::types::BatchWriteResponse {
    use temporalstore_rust::types::{BatchWriteError, BatchWriteResponse};
    if let Some(index) = request.commands.iter().position(|command| {
        ProductionRaftRuntime::validate_proposal_command(command).is_err()
    }) {
        return BatchWriteResponse {
            status: Status::error("read_in_write_batch", format!("command {index} is not a write")),
            applied: 0, errors: Vec::new(),
        };
    }
    let result = executor.batch_execute_sdk(request);
    let mut applied = 0;
    let mut errors = Vec::new();
    for (index, item) in result.responses.into_iter().enumerate() {
        if item.status.ok {
            applied += 1;
        } else {
            errors.push(BatchWriteError { index, status: item.status });
        }
    }
    BatchWriteResponse { status: result.status, applied, errors }
}

fn handle_shared_feature_aggregate(executor: &grpc::DataNodeExecutor, transfer: &mut StreamTransfer) {
    use prost::Message;
    use temporalstore_rust::sdk::{sdk_packed_aggregate_reply, sdk_shared_feature_aggregate_request_to_types, v1};
    use temporalstore_rust::types::BatchExecuteResponse;

    let decoded = (|| -> Result<_, String> {
        if transfer.body_len() > 32 * 1024 * 1024 {
            return Err("shared feature aggregate request exceeds the body limit".into());
        }
        let mut body = vec![0; transfer.body_len()];
        let mut received = 0;
        while received < body.len() {
            let count = transfer.read_body(&mut body[received..]).map_err(|error| error.to_string())?;
            if count == 0 {
                return Err("incomplete shared feature aggregate request".into());
            }
            received += count;
        }
        let request = v1::SharedFeatureAggregateRequest::decode(body.as_slice())
            .map_err(|error| error.to_string())?;
        let version = request.load_version;
        let packed = request.packed_reply;
        let request = sdk_shared_feature_aggregate_request_to_types(request)
            .map_err(|error| error.message().to_owned())?;
        Ok((request, version, packed))
    })();
    let (code, reply, packed) = match decoded {
        Ok((request, Some(load_version), packed)) => (
            200,
            executor.batch_execute_checked_sdk(request, load_version),
            packed,
        ),
        Ok((request, None, packed)) => (200, executor.batch_execute_sdk(request), packed),
        Err(error) => {
            let _ = transfer.drain_body();
            (400, BatchExecuteResponse {
                status: Status::error("bad_request", error),
                responses: Vec::new(),
            }, false)
        }
    };
    let compact = if packed { sdk_packed_aggregate_reply(&reply) } else { None };
    let body = compact.map(|response| response.encode_to_vec())
        .unwrap_or_else(|| hash_lane_wire::encode_batch_response(reply));
    if transfer.send_head(code, "application/x-protobuf", body.len()).is_ok() {
        let _ = transfer.write_chunk(&body);
        let _ = transfer.flush();
    }
}

/// Stream a `POST|PUT /blob/<key>` body from the socket into the object store in
/// `chunk_bytes` appends. Memory is bounded to one `chunk_bytes` buffer, never
/// the whole upload. Returns `(bytes_written, object_length, chunks)`.
#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct PublishShardCheckpointRequest {
    shard_id: ShardId,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct PublishShardCheckpointResponse {
    status: Status,
    #[serde(default)]
    checkpoint_id: Option<String>,
    #[serde(default)]
    block_slab_count: usize,
    #[serde(default)]
    checkpoint_wal_index: u64,
}

/// Replay a reassigned shard's data from the shared object store after a fresh
/// local load. No-op when data movement is disabled. `had_local_wal` guards
/// against double-apply: a node reloading its own shard replays its local WAL
/// during load, so shared replay runs only for a foreign shard placed here by the
/// metaserver (which has no local WAL). A missing shared WAL is not an error.
/// Restore the served INDEX + a lazy slab address map (no slab bytes) from the newest
/// shared checkpoint onto the on-disk base, so a subsequent `load_shard_with` reads the
/// restored index into memory and the shard serves the followed data immediately. Old
/// blocks are read lazily through the block store's shared read-through on first access.
/// Returns the checkpoint's WAL index (the watermark for the post-load tail replay);
/// `None` when no shared replicator is configured. This MUST run BEFORE the load so the
/// load observes the restored index — running it after leaves an empty in-memory shard
/// (the ordering bug this split fixes). With no checkpoint, returns `Some(0)` and the
/// caller replays the full shared WAL after loading an empty index (WAL-only mirrors).
fn restore_shared_index_before_load(
    replicator: &Option<Arc<SharedStoreReplicator<FileObjectStore>>>,
    runtime: &Arc<tokio::runtime::Runtime>,
    engine: &TemporalEngine,
    shard_id: ShardId,
) -> Result<Option<u64>, Status> {
    let Some(replicator) = replicator.as_ref() else { return Ok(None) };
    let after_wal_index =
        match runtime.block_on(replicator.restore_file_index_into_empty_local_wal(
            shard_id,
            engine,
            &engine.block_store(),
        )) {
            Ok(manifest) => {
                info!(
                    shard_id,
                    checkpoint_id = %manifest.checkpoint_id,
                    checkpoint_wal_index = manifest.checkpoint_wal_index,
                    block_slabs = manifest.block_slabs.len(),
                    "restored shard index and lazy block addresses from shared checkpoint (pre-load)"
                );
                manifest.checkpoint_wal_index
            }
            Err(SharedStoreReplicationError::CheckpointNotFound(_)) => {
                replicator.restored_file_frontier(shard_id, engine)?.unwrap_or(0)
            }
            Err(err) => return Err(Status::error("shared_checkpoint_restore_failed", err.to_string())),
        };
    // The source's Dump manifests remain in shared storage. Their local WAL
    // anchors and physical slab IDs cannot participate in this local recovery.
    Ok(Some(after_wal_index))
}

fn load_with_shared_storage(
    runtime: &DataNodeRuntime,
    replicator: &Option<Arc<SharedStoreReplicator<FileObjectStore>>>,
    block_runtime: &Arc<tokio::runtime::Runtime>,
    engine: &TemporalEngine,
    request: LoadShardRequest,
) -> temporalstore_rust::LoadShardResponse {
    let shard_id = request.shard_id;
    let had_local_wal = engine.write_ahead_log_store().stats(shard_id).last_sequence > 0;
    let checkpoint = if had_local_wal {
        None
    } else {
        match restore_shared_index_before_load(replicator, block_runtime, engine, shard_id) {
            Ok(checkpoint) => checkpoint,
            Err(status) => return temporalstore_rust::LoadShardResponse { status },
        }
    };
    runtime.load_shard_with_shared_tail(request, || {
        if had_local_wal {
            return Ok(());
        }
        recover_shared_wal_tail(replicator, block_runtime, engine, shard_id, checkpoint.unwrap_or(0))
    })
}

/// Replay the shared WAL tail (records after `after_wal_index`) on top of the already
/// loaded shard, applying each through `engine.execute` — which is why this runs AFTER
/// the shard is loaded. No-op when no shared replicator is configured.
///
/// Required replay errors return through the load's recovery callback before serving opens.
fn recover_shared_wal_tail(
    replicator: &Option<Arc<SharedStoreReplicator<FileObjectStore>>>,
    runtime: &Arc<tokio::runtime::Runtime>,
    engine: &TemporalEngine,
    shard_id: ShardId,
    after_wal_index: u64,
) -> Result<(), Status> {
    let Some(replicator) = replicator else {
        return Ok(());
    };
    match runtime.block_on(replicator.recover_file_wal(shard_id, after_wal_index, engine)) {
        Ok(report) => {
            if report.applied > 0 {
                info!(
                    shard_id,
                    records = report.applied,
                    wal_index = report.last_wal_index,
                    after_wal_index,
                    "replayed shard WAL tail from shared storage"
                );
            }
            Ok(())
        }
        // A HOLE IS NOT A WARNING. This is a reassignment: something asked this node to take the
        // shard, and `after_wal_index` is the position the restored checkpoint vouches for. An
        // index missing above it is a span of this shard's history that no checkpoint covers and
        // this node cannot obtain, so the shard it would serve is a TRUNCATED one. Warning and
        // answering the reassignment with `ok` is the silent-success shape: the caller is told the
        // node has the shard, and routes reads to a node that does not.
        Err(err @ SharedStoreReplicationError::ReplayGap { .. }) => {
            error!(
                shard_id,
                %err,
                after_wal_index,
                "refusing a shard whose shared log is missing a span no checkpoint covers"
            );
            Err(Status::error(
                "shared_wal_replay_hole",
                format!(
                    "shard {shard_id} cannot be served from shared storage: {err} (restore anchored at {after_wal_index})"
                ),
            ))
        }
        Err(SharedStoreReplicationError::ApplyFailed { status, .. }) => Err(status),
        Err(err) => Err(Status::error("shared_wal_replay_failed", err.to_string())),
    }
}
/// Read the blocks a set of results points at, so they can travel with them.
///
/// A successor installs an address; it can only serve that address if the bytes are reachable.
/// Locally they are in the block store. Across nodes they are not, unless something carries them.
fn gather_result_blocks(
    engine: &TemporalEngine,
    outcomes: &[temporalstore_rust::wal::WalOutcomeItem],
    mut staged: Vec<temporalstore_rust::wal::StagedBlock>,
) -> Result<Vec<temporalstore_rust::wal::StagedBlock>, temporalstore_rust::block_store::BlockStoreError> {
    if outcomes.is_empty() {
        return Ok(staged);
    }
    let available = temporalstore_rust::shared_store::shared_wal_carriers(outcomes, &staged);
    let carried = staged.iter().map(|block| (block.object_id, block.element_name.as_deref()))
        .collect::<std::collections::BTreeSet<_>>();
    let block_store = engine.block_store();
    let mut gathered = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    let ambiguous = || std::io::Error::new(
        std::io::ErrorKind::InvalidData, "ambiguous shared WAL outcome block",
    );
    for (item, carrier) in outcomes.iter().zip(available) {
        let Some(address) = item.resolved_address() else { continue };
        let identity = (item.object_id, item.element_name.as_deref());
        if carrier.is_some() {
            continue;
        }
        if carried.contains(&identity) {
            return Err(ambiguous().into());
        }
        if !seen.insert((identity, address.address_word(), address.length())) {
            continue;
        }
        gathered.push(temporalstore_rust::wal::StagedBlock {
            object_id: item.object_id,
            element_name: item.element_name.as_deref().map(std::sync::Arc::from),
            bytes: block_store.read(&address)?,
        });
    }
    staged.extend(gathered);
    let bound = temporalstore_rust::shared_store::shared_wal_carriers(outcomes, &staged);
    if outcomes.iter().zip(bound).any(|(item, index)| item.resolved_address().is_some() && index.is_none()) {
        return Err(ambiguous().into());
    }
    Ok(staged)
}


fn collect_uncovered_file_wal(
    engine: &TemporalEngine,
    shard_id: ShardId,
    frontier: u64,
) -> std::io::Result<Vec<SharedStoreWalEntry>> {
    let wal = engine.write_ahead_log_store();
    let flushed = wal.flush(shard_id).map_err(std::io::Error::other)?;
    let tail = flushed.last_sequence;
    if tail <= frontier {
        return Ok(Vec::new());
    }
    let start = wal.replay_start_after_sequence(shard_id, frontier).map_err(std::io::Error::other)?;
    let (records, truncated) = wal.scan_decoded(shard_id, start.log_id(), u64::MAX, u64::MAX)
        .map_err(std::io::Error::other)?;
    if truncated {
        return Err(std::io::Error::other("file checkpoint WAL scan did not read the requested tail"));
    }
    let mut entries = Vec::new();
    for (_, record) in records {
        if record.sequence <= frontier {
            continue;
        }
        if record.sequence > tail {
            break;
        }
        let staged_blocks = gather_result_blocks(engine, &record.outcomes, record.staged_blocks)
            .map_err(std::io::Error::other)?;
        entries.push(SharedStoreWalEntry {
            shard_id, wal_index: record.sequence, command: record.command,
            outcomes: record.outcomes, staged_blocks,
        });
    }
    if entries.last().map(|entry| entry.wal_index) != Some(tail) {
        return Err(std::io::Error::other("file checkpoint WAL tail did not reach its durable end"));
    }
    Ok(entries)
}

/// Publish this node's data for `shard_id` to the shared object store so a future
/// owner can replay it. Reads the shard's write-ahead log (read-only — never
/// disturbs the live shard) and mirrors each record as a shared-store WAL entry.
/// Returns an error status when data movement is not enabled.
fn publish_shard_checkpoint(
    replicator: &Option<Arc<SharedStoreReplicator<FileObjectStore>>>,
    runtime: &Arc<tokio::runtime::Runtime>,
    engine: &TemporalEngine,
    shard_id: ShardId,
) -> PublishShardCheckpointResponse {
    let Some(replicator) = replicator else {
        return PublishShardCheckpointResponse {
            status: Status::error(
                "shared_store_disabled",
                "shard data movement is not enabled on this node",
            ),
            checkpoint_id: None,
            block_slab_count: 0,
            checkpoint_wal_index: 0,
        };
    };
    let checkpoint = match runtime.block_on(replicator.publish_file_checkpoint(
        shard_id,
        engine,
        &engine.block_store(),
        |frontier| collect_uncovered_file_wal(engine, shard_id, frontier),
    )) {
        Ok(manifest) => manifest,
        Err(err) => {
            return PublishShardCheckpointResponse {
                status: Status::error("publish_checkpoint_failed", err.to_string()),
                checkpoint_id: None,
                block_slab_count: 0,
                checkpoint_wal_index: 0,
            };
        }
    };
    PublishShardCheckpointResponse {
        status: Status::ok(),
        checkpoint_id: Some(checkpoint.checkpoint_id),
        block_slab_count: checkpoint.block_slabs.len(),
        checkpoint_wal_index: checkpoint.checkpoint_wal_index,
    }
}

fn stream_blob_upload(
    transfer: &mut StreamTransfer,
    blob_store: &FileObjectStore,
    chunk_bytes: usize,
    key: &str,
) -> std::io::Result<(u64, u64, u64)> {
    let path = blob_store.object_path(key).map_err(std::io::Error::other)?;
    replace_blob_from_body(&path, transfer.body_len(), chunk_bytes, |buffer| {
        transfer.read_body(buffer)
    })
}

fn replace_blob_from_body(
    path: &std::path::Path,
    length: usize,
    chunk_bytes: usize,
    read: impl FnMut(&mut [u8]) -> std::io::Result<usize>,
) -> std::io::Result<(u64, u64, u64)> {
    let mut buffer = vec![0u8; chunk_bytes.max(1).min(length)];
    replace_blob_with_buffer(path, length, &mut buffer, read)
}

fn replace_blob_with_buffer(
    path: &std::path::Path,
    length: usize,
    buffer: &mut [u8],
    mut read: impl FnMut(&mut [u8]) -> std::io::Result<usize>,
) -> std::io::Result<(u64, u64, u64)> {
    if length > 0 && buffer.is_empty() {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "empty blob transfer buffer"));
    }
    let parent = path
        .parent()
        .ok_or_else(|| std::io::Error::other("blob path has no parent"))?;
    std::fs::create_dir_all(parent)?;
    // Keep the previous blob readable until its replacement has arrived in full.
    let mut staging = blob_staging::StagedBlob::new(parent)?;
    let file = staging.file_mut();
    let mut remaining = length;
    let mut chunks = 0u64;
    while remaining > 0 {
        let size = remaining.min(buffer.len());
        let mut filled = 0;
        while filled < size {
            let count = read(&mut buffer[filled..size])?;
            if count == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "blob body ended before its declared length",
                ));
            }
            filled += count;
        }
        file.write_all(&buffer[..size])?;
        remaining -= size;
        chunks += 1;
    }
    file.flush()?;
    staging.publish(path, parent)?;
    let length = length as u64;
    Ok((length, length, chunks.max(1)))
}

/// Stream a `GET /blob/<key>` response: `stat` the object, send `Content-Length`,
/// then copy the file to the socket in `chunk_bytes` slices. Returns `Ok(false)`
/// (before any head is sent) when the object does not exist so the caller can
/// send a 404.
fn stream_blob_download(
    transfer: &mut StreamTransfer,
    blob_store: &Arc<FileObjectStore>,
    _chunk_bytes: usize,
    key: &str,
) -> std::io::Result<bool> {
    let path = match blob_store.object_path(key) {
        Ok(path) => path,
        Err(_) => return Ok(false),
    };
    let file = match std::fs::File::open(&path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err),
    };
    let length = file.metadata()?.len() as usize;
    transfer.send_head(200, "application/octet-stream", length)?;
    transfer.write_file(file, length as u64)?;
    transfer.flush()?;
    Ok(true)
}

fn stream_shared_blob_download(
    transfer: &mut StreamTransfer,
    store: &shared_blob::SharedBlobStore,
    runtime: &tokio::runtime::Runtime,
    key: &str,
) -> std::io::Result<bool> {
    let Some(manifest) = runtime.block_on(store.open(key))? else {
        return Ok(false);
    };
    let length = usize::try_from(manifest.length).map_err(std::io::Error::other)?;
    transfer.send_head(200, "application/octet-stream", length)?;
    write_shared_blob(transfer, store, runtime, &manifest)?;
    transfer.flush()?;
    Ok(true)
}

fn write_shared_blob(
    transfer: &mut StreamTransfer,
    store: &shared_blob::SharedBlobStore,
    runtime: &tokio::runtime::Runtime,
    manifest: &shared_blob::BlobManifest,
) -> std::io::Result<()> {
    for index in 0..manifest.chunk_count() {
        let bytes = runtime.block_on(store.read_chunk(manifest, index))?;
        transfer.write_chunk(&bytes)?;
    }
    Ok(())
}

/// Cross-peer blob availability read-through. On a local `GET /blob/<key>` MISS,
/// query each raft peer in order for `GET /blob/<key>`, tagging the request with the
/// `X-Ts-Blob-Peer-Fetch: 0` loop-guard header so the queried peer serves local-only
/// and never re-forwards. The FIRST peer that returns the object wins: its bytes are
/// cached locally via `append_blob` (read-through, so subsequent reads are local) and
/// then streamed back to the original caller.
///
/// Returns:
/// - `Some(Ok(()))`  — a peer had the blob; it was cached and streamed to the caller.
/// - `Some(Err(_))`  — a peer had the blob and the 200 head was sent, but the socket
///                     to the caller broke mid-stream (unrecoverable; drop the conn).
/// - `None`          — no peer had the blob; the caller should send a 404 (as today).
///
/// Memory note: the peer response is buffered whole before being re-streamed, because
/// the raw peer HTTP client returns the complete body. For the attachment tier this
/// bounds peer-fetch memory to one blob per in-flight miss; a fully streamed pass-
/// through would require a chunked peer client, which the raw client does not provide.
/// This is an AVAILABILITY mechanism, not a durability one — see the wiring comment in
/// `main`.
fn peer_fetch_blob(
    transfer: &mut StreamTransfer,
    blob_store: &Arc<FileObjectStore>,
    runtime: &Arc<tokio::runtime::Runtime>,
    chunk_bytes: usize,
    key: &str,
    peer_addrs: &[String],
    peer_timeout_ms: u64,
) -> Option<std::io::Result<()>> {
    let options = HttpRequestOptions {
        connect_timeout_ms: 200,
        io_timeout_ms: peer_timeout_ms.max(1),
        max_retries: 0,
    };
    let path = format!("/blob/{key}");
    for peer in peer_addrs {
        // Peer addrs are advertised host:port; tolerate an accidental scheme.
        let peer = peer
            .strip_prefix("http://")
            .or_else(|| peer.strip_prefix("https://"))
            .unwrap_or(peer.as_str());
        // Loop guard: the queried peer MUST serve local-only and never re-forward.
        let bytes =
            match get_bytes_with_headers(peer, &path, "X-Ts-Blob-Peer-Fetch: 0\r\n", options) {
                Ok(bytes) => bytes,
                // This peer missed (404 -> non-200 BadResponse) or was unreachable;
                // try the next peer.
                Err(_) => continue,
            };
        info!(
            %key,
            peer,
            bytes = bytes.len(),
            "cross-peer blob fetch hit; caching locally (read-through) and serving"
        );
        // Read-through cache: replace any partial then append the fetched bytes so a
        // subsequent GET is served locally. Best-effort — a cache-write failure still
        // serves this response (availability is preserved; the blob is simply
        // re-fetched next time).
        runtime.block_on(async {
            let _ = blob_store.delete(key).await;
            if let Err(err) = blob_store
                .append_blob(key, Bytes::copy_from_slice(&bytes))
                .await
            {
                warn!(%key, %err, "peer-fetched blob cache write failed; serving without caching");
            }
        });
        // Stream the buffered bytes back to the original caller.
        let result = (|| -> std::io::Result<()> {
            transfer.send_head(200, "application/octet-stream", bytes.len())?;
            for chunk in bytes.chunks(chunk_bytes.max(1)) {
                transfer.write_chunk(chunk)?;
            }
            transfer.flush()
        })();
        return Some(result);
    }
    None
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct LifecycleSnapshotFileRequest {
    path: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct LifecycleSnapshotFileResponse {
    status: Status,
    #[serde(default)]
    snapshot: Option<DataNodeLifecycleSnapshot>,
}

fn save_lifecycle_snapshot_file(
    runtime: &DataNodeRuntime,
    request: LifecycleSnapshotFileRequest,
) -> LifecycleSnapshotFileResponse {
    let snapshot = runtime.lifecycle_snapshot();
    if let Some(parent) = request.path.parent() {
        if !parent.as_os_str().is_empty() {
            if let Err(err) = fs::create_dir_all(parent) {
                return LifecycleSnapshotFileResponse {
                    status: Status::error("lifecycle_snapshot_io", err.to_string()),
                    snapshot: None,
                };
            }
        }
    }
    // Through the same encoder the runtime's persist uses.
    let bytes = temporalstore_rust::data_node::encode_lifecycle_snapshot_file(&snapshot);
    let tmp_path = request.path.with_extension("tmp");
    if let Err(err) = fs::write(&tmp_path, bytes).and_then(|_| fs::rename(&tmp_path, &request.path))
    {
        let _ = fs::remove_file(&tmp_path);
        return LifecycleSnapshotFileResponse {
            status: Status::error("lifecycle_snapshot_io", err.to_string()),
            snapshot: None,
        };
    }
    LifecycleSnapshotFileResponse {
        status: Status::ok(),
        snapshot: Some(snapshot),
    }
}

fn load_lifecycle_snapshot_file(
    runtime: &DataNodeRuntime,
    request: LifecycleSnapshotFileRequest,
) -> LifecycleSnapshotFileResponse {
    let bytes = match fs::read(&request.path) {
        Ok(bytes) => bytes,
        Err(err) => {
            return LifecycleSnapshotFileResponse {
                status: Status::error("lifecycle_snapshot_io", err.to_string()),
                snapshot: None,
            };
        }
    };
    // Protobuf only: see `decode_lifecycle_snapshot_file`.
    let snapshot = match temporalstore_rust::data_node::decode_lifecycle_snapshot_file(&bytes) {
        Ok(snapshot) => snapshot,
        Err(err) => {
            return LifecycleSnapshotFileResponse {
                status: Status::error("bad_lifecycle_snapshot", err),
                snapshot: None,
            };
        }
    };
    let status = runtime.restore_lifecycle_snapshot(snapshot.clone());
    LifecycleSnapshotFileResponse {
        snapshot: status.ok.then_some(snapshot),
        status,
    }
}

fn ingest_batch_route(engine: &TemporalEngine, body: &[u8]) -> (u16, Vec<u8>) {
    match parse_json::<IngestionBatchRequest>(body) {
        Ok(req) => json_response(200, &engine.ingest_batch(req)),
        Err(err) => json_response(400, &Status::error("bad_request", err.to_string())),
    }
}

/// `true` when any of the local shard dirs already holds on-disk state.
///
/// Used to decide matrixobject recovery: an empty/absent set of dirs means a
/// fresh node or one whose local dirs were wiped, so its shard is rebuilt from
/// shared storage; a non-empty set means intact local state that must not be
/// replayed over (some commands are not idempotent).
fn local_shard_state_present(dirs: &[&str]) -> bool {
    dirs.iter().any(|dir| match std::fs::read_dir(dir) {
        Ok(mut entries) => entries.next().is_some(),
        Err(_) => false,
    })
}

/// Networked URI of the shared matrixobject object-store service, if configured.
/// `TS_SHARED_STORE_URI=matrixobject://host:port` opts a datanode into networked
/// cross-node lazy data-follow. Absent (or a non-matrixobject scheme) leaves the
/// datanode on its existing behavior, byte-identical.
///
/// `TS_MATRIXOBJECT_MODE=gateway|direct` chooses how the node reaches the cluster. Direct is
/// the default: with no mode, `TS_MATRIXOBJECT_META` (direct) decides even when
/// `TS_SHARED_STORE_URI` (gateway) is also set, and the gateway is used only when it is the only
/// one configured. A mode whose own setting is missing is a startup error.
fn matrixobject_networked_target() -> Option<(MatrixObjectMode, String)> {
    let env = |name: &str| std::env::var(name).ok();
    let uri = env("TS_SHARED_STORE_URI");
    let meta = env("TS_MATRIXOBJECT_META");
    match resolve_matrixobject_mode(
        env("TS_MATRIXOBJECT_MODE").as_deref(),
        uri.as_deref(),
        meta.as_deref(),
    ) {
        Ok(None) => None,
        Ok(Some(mode)) => {
            let target = match mode {
                MatrixObjectMode::Gateway => uri,
                MatrixObjectMode::Direct => meta,
            };
            target.map(|target| (mode, target.trim().to_string()))
        }
        Err(err) => {
            eprintln!("invalid networked matrixobject configuration: {err}");
            std::process::exit(2);
        }
    }
}

/// The networked store for `mode`. Direct mode runs the gateway's request handling in this
/// process against the metadata group named by `TS_MATRIXOBJECT_META`.
fn connect_networked_store(
    mode: MatrixObjectMode,
    target: &str,
) -> Result<NetworkedMatrixObject, String> {
    if mode == MatrixObjectMode::Direct {
        return temporalstore_rust::matrixobject_direct::DirectConfig::from_env(target)?.connect();
    }
    NetworkedMatrixObject::connect(mode, target).map_err(|error| error.to_string())
}

/// Durable shared-storage sink backed by a NETWORKED matrixobject WAL writer.
/// Mirrors every accepted write to the networked object store in sync mode (the
/// local WAL+block are already durable before this runs, so this rides after the
/// local commit). Compiles under default features: `MatrixObjectHttpStore` needs
/// no enterprise crate.
struct MatrixObjectNetworkedWalSink {
    handle: tokio::runtime::Handle,
    replicator: Arc<SharedStoreReplicator<NetworkedMatrixObject>>,
    writers: std::sync::RwLock<std::collections::HashMap<u64, Arc<NetworkedWriter>>>,
}

impl std::fmt::Debug for MatrixObjectNetworkedWalSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MatrixObjectNetworkedWalSink")
            .finish_non_exhaustive()
    }
}

impl temporalstore_rust::SharedWalSink for MatrixObjectNetworkedWalSink {
    fn record_write(&self, shard_id: u64, command: &Command) {
        self.record_owned_write(shard_id, command.clone());
    }

    fn record_owned_write(&self, shard_id: u64, command: Command) {
        self.record_entry(shard_id, Some(command), Vec::new());
    }

    fn record_owned_writes(&self, shard_id: u64, commands: Vec<Command>) {
        let _ = self.publish_owned_writes(shard_id, commands);
    }

    fn publish_owned_write(&self, shard_id: u64, command: Command) -> bool {
        self.record_entry(shard_id, Some(command), Vec::new())
    }

    fn publish_owned_writes(&self, shard_id: u64, mut commands: Vec<Command>) -> Result<(), usize> {
        if commands.len() < 2 {
            return match commands.pop() {
                Some(command) => self.publish_owned_write(shard_id, command).then_some(()).ok_or(0),
                None => Ok(()),
            };
        }
        let writer = self.writer(shard_id).ok_or(0usize)?;
        match self.handle.block_on(writer.write_sync_batch_counted(shard_id, commands)) {
            Ok(()) => Ok(()),
            Err((confirmed, error)) => {
                Self::log_write_failure(shard_id, &writer, &error);
                Err(confirmed)
            }
        }
    }

    fn record_outcomes(&self, shard_id: u64, outcomes: &[temporalstore_rust::wal::WalOutcomeItem]) {
        self.record_entry(shard_id, None, outcomes.to_vec());
    }
}

type NetworkedWriter = temporalstore_rust::SharedStoreStorageWriter<NetworkedMatrixObject>;

enum PlacementSource {
    Checkpoint(u64),
    Retained(Arc<NetworkedWriter>),
}

impl MatrixObjectNetworkedWalSink {
    fn writer(&self, shard: u64) -> Option<Arc<NetworkedWriter>> {
        self.writers.read().expect("writer map poisoned").get(&shard).cloned()
    }

    fn place(&self, runtime: &DataNodeRuntime, engine: &TemporalEngine, request: LoadShardRequest, reload: bool)
        -> temporalstore_rust::LoadShardResponse
    {
        let version = request.load_version;
        let readonly = request.readonly;
        let node = request.local_node_id.unwrap_or(0);
        let shard = request.shard_id;
        let failed = |err: SharedStoreReplicationError| Status::error("networked_restore_failed", err.to_string());
        let validate = || {
            let writer = self.writer(shard).ok_or_else(||
                Status::error("networked_writer_missing", "shard has no networked writer"))?;
            if writer.unresolved_hole().is_some() {
                return Err(Status::error("networked_wal_hole", "unresolved local publication failure"));
            }
            Ok(writer)
        };
        let verify_position = |writer: &NetworkedWriter| {
            let checkpoint = self.handle.block_on(self.replicator.newest_checkpoint(shard))
                .map_err(failed)?.map_or(0, |manifest| manifest.checkpoint_wal_index);
            let latest = self.handle.block_on(async {
                let probe = self.replicator.bind_networked_shard(shard, version, node, true).await?;
                probe.latest_persisted_wal_index(shard).await
            }).map_err(failed)?;
            if !writer.matches_persisted_tail(latest.max(checkpoint)) {
                return Err(Status::error("networked_wal_changed", "retained writer no longer matches remote state"));
            }
            Ok(latest.max(checkpoint))
        };
        let bind = |cut: u64| {
            let next = cut.checked_add(1)
                .ok_or_else(|| Status::error("networked_wal_changed", "networked WAL exhausted"))?;
            let bound = self.handle.block_on(self.replicator.bind_networked_shard(
                shard, version, node, readonly,
            )).map_err(failed)?;
            let writer = bound.storage_writer(temporalstore_rust::SharedStoreStorageMode::Sync, next);
            verify_position(&writer)?;
            if !readonly {
                self.handle.block_on(writer.check_networked_writer(shard)).map_err(failed)?;
            }
            self.writers.write().expect("writer map poisoned").insert(shard, Arc::new(writer));
            Ok(())
        };
        let resume = |writer: &NetworkedWriter| -> Result<(), Status> {
            let cut = verify_position(writer)?;
            if !writer.matches_networked_placement(shard, version, node, readonly) {
                return bind(cut);
            }
            if !readonly {
                self.handle.block_on(writer.check_networked_writer(shard)).map_err(failed)?;
            }
            Ok(())
        };
        let install = || {
            if self.writer(shard).is_some() {
                return validate().map(PlacementSource::Retained);
            }
            if engine.write_ahead_log_store().stats(shard).last_sequence != 0 {
                return Err(Status::error("networked_unverified_local_wal", "cannot infer remote position from local WAL"));
            }
            let checkpoint = match self.handle.block_on(self.replicator
                .restore_networked_index_into_empty_local_wal(shard, engine, &engine.block_store())) {
                Ok(manifest) => manifest.checkpoint_wal_index,
                Err(SharedStoreReplicationError::CheckpointNotFound(_)) =>
                    self.replicator.restored_file_frontier(shard, engine)?.unwrap_or(0),
                Err(err) => return Err(failed(err)),
            };
            Ok(PlacementSource::Checkpoint(checkpoint))
        };
        let replay = |position: PlacementSource| {
            let checkpoint = match position {
                PlacementSource::Checkpoint(cut) => cut,
                PlacementSource::Retained(current) => return resume(&current),
            };
            // Decode and verify the tail with shard-scoped reads before
            // claiming a writable lease. Do not inherit a prior owner's cache.
            let reader = self.handle.block_on(self.replicator.bind_networked_shard(
                shard, version, node, true,
            )).map_err(failed)?;
            let report = self.handle.block_on(reader.recover_file_wal(shard, checkpoint, engine))
                .map_err(failed)?;
            let latest = self.handle.block_on(reader.latest_persisted_wal_index(shard)).map_err(failed)?;
            let cut = NetworkedStartup::recovered_cut(checkpoint, report.last_wal_index, latest)
                .ok_or_else(|| Status::error("networked_wal_changed", "cannot resume at recovered position"))?;
            bind(cut)
        };
        if reload {
            runtime.reload_shard_with_shared_install(request, install, replay, || {
                let writer = validate()?;
                resume(&writer)
            })
        } else {
            runtime.load_shard_with_shared_install(request, install, replay)
        }
    }

    fn record_entry(
        &self,
        shard_id: u64,
        command: Option<Command>,
        outcomes: Vec<temporalstore_rust::wal::WalOutcomeItem>,
    ) -> bool {
        let Some(writer) = self.writer(shard_id) else { return false };
        let result = self
            .handle
            .block_on(async {
                match command {
                    Some(command) => writer.write(shard_id, command).await,
                    None => writer.write_outcomes(shard_id, outcomes).await,
                }
            });
        if let Err(err) = &result {
            Self::log_write_failure(shard_id, &writer, err);
        }
        result.is_ok()
    }

    fn log_write_failure(shard: u64, writer: &NetworkedWriter, err: &SharedStoreReplicationError) {
        eprintln!("matrixobject networked durable write failed for shard {shard}: {err}");
        if !matches!(err, SharedStoreReplicationError::UnresolvedWalHole { .. }) {
            if let Some((first, last)) = writer.unresolved_hole() {
                eprintln!(
                    "matrixobject networked WAL has an unresolved hole at indexes {first}..={last} for shard {shard}: \
                     further shared writes are refused until a checkpoint at or above {last} covers it"
                );
            }
        }
    }

    fn publish_position(
        &self, runtime: &DataNodeRuntime, engine: &TemporalEngine, shard: ShardId,
    ) -> PublishShardCheckpointResponse {
        let failed = |message: String| PublishShardCheckpointResponse {
            status: Status::error("publish_checkpoint_failed", message),
            checkpoint_id: None,
            block_slab_count: 0,
            checkpoint_wal_index: 0,
        };
        let Some(writer) = self.writer(shard) else {
            return failed("no writer for this placement".into());
        };
        let Some((version, node, active)) = engine.networked_collection_owner(shard) else {
            return failed("checkpoint requires a writable placement".into());
        };
        if !writer.matches_networked_placement(shard, version, node, false) {
            return failed("checkpoint writer no longer owns this placement".into());
        }
        let current = || active() && self.writers.try_read().is_ok_and(|writers| {
            writers.get(&shard).is_some_and(|live| Arc::ptr_eq(live, &writer))
        });
        let sample = |version| runtime.try_shared_position(shard, version, || {
            let current = self.writer(shard)?;
            if !Arc::ptr_eq(&current, &writer) {
                return None;
            }
            writer.published_networked_position()
        });
        match self.handle.block_on(writer.publish_networked_position(shard, engine, current, sample)) {
            Ok(manifest) => PublishShardCheckpointResponse {
                status: Status::ok(),
                checkpoint_id: Some(manifest.checkpoint_id),
                block_slab_count: manifest.block_slabs.len(),
                checkpoint_wal_index: manifest.checkpoint_wal_index,
            },
            Err(err) => failed(err.to_string()),
        }
    }

    fn open_wal_holes(&self) -> Vec<(u64, (u64, u64))> {
        sample_networked_holes(&self.writers, |writer| writer.unresolved_hole())
    }
}

fn sample_networked_holes<W>(
    writers: &std::sync::RwLock<std::collections::HashMap<u64, Arc<W>>>,
    mut sample: impl FnMut(&W) -> Option<(u64, u64)>,
) -> Vec<(u64, (u64, u64))> {
    // Keep one placement snapshot, but never wait for a writer's hole
    // mutex while holding the map needed by placement and foreground WAL.
    let snapshot: Vec<_> = writers.read().expect("writer map poisoned").iter()
        .map(|(&shard, writer)| (shard, Arc::clone(writer)))
        .collect();
    snapshot.into_iter()
        .filter_map(|(shard, writer)| sample(writer.as_ref()).map(|range| (shard, range)))
        .collect()
}

fn append_networked_wal_hole_metrics(metrics: &mut String, mut holes: Vec<(u64, (u64, u64))>) {
    use std::fmt::Write as _;
    holes.sort_unstable_by_key(|(shard, _)| *shard);
    metrics.push_str("# TYPE temporalstore_shared_wal_hole_open gauge\n");
    let _ = writeln!(metrics, "temporalstore_shared_wal_hole_open {}", u8::from(!holes.is_empty()));
    // The unlabelled indexes describe one actual interval, never the first
    // index of one shard and the last index of a different shard.
    if let Some(&(shard, (first, last))) = holes.first() {
        let _ = writeln!(metrics, "temporalstore_shared_wal_hole_shard_id {shard}");
        let _ = writeln!(metrics, "temporalstore_shared_wal_hole_first_index {first}");
        let _ = writeln!(metrics, "temporalstore_shared_wal_hole_last_index {last}");
    }
    for (shard, (first, _)) in &holes {
        let _ = writeln!(metrics, "temporalstore_shared_wal_shard_hole_first_index{{shard_id=\"{shard}\"}} {first}");
    }
    for (shard, (_, last)) in &holes {
        let _ = writeln!(metrics, "temporalstore_shared_wal_shard_hole_last_index{{shard_id=\"{shard}\"}} {last}");
    }
}

/// Owns the networked durability runtime + writer for the process lifetime. The
/// sink mirrors writes in sync mode, so there is no queued backlog to drain on
/// drop; keeping the runtime alive is all that is required.
struct MatrixObjectNetworkedDurability {
    _rt: tokio::runtime::Runtime,
    sink: Arc<MatrixObjectNetworkedWalSink>,
}

struct NetworkedCollector {
    wake: Option<std::sync::mpsc::Sender<()>>,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl NetworkedCollector {
    fn start(
        interval_ms: u64,
        mut collect: impl FnMut(&std::sync::Mutex<std::sync::mpsc::Receiver<()>>) + Send + 'static,
    ) -> Self {
        let (wake, stop) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let interval = std::time::Duration::from_millis(interval_ms);
            let mut stop = std::sync::Mutex::new(stop);
            while let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
                stop.get_mut().expect("collector stop poisoned").recv_timeout(interval)
            {
                if Self::stopping(&stop) { break; }
                collect(&stop);
            }
        });
        Self { wake: Some(wake), worker: Some(worker) }
    }

    fn stopping(stop: &std::sync::Mutex<std::sync::mpsc::Receiver<()>>) -> bool {
        !matches!(stop.lock().expect("collector stop poisoned").try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty))
    }

    fn for_each_shard(
        shards: &[u64], stop: &std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
        collect: impl Fn(u64) + Sync,
    ) {
        // The registry snapshot contains one entry per shard. Share the
        // next slot so a slow request does not hold up a fixed second queue.
        let next = std::sync::atomic::AtomicUsize::new(0);
        let drain = || {
            while !Self::stopping(stop) {
                let index = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let Some(&shard) = shards.get(index) else { break };
                collect(shard);
            }
        };
        if shards.len() < 2 {
            drain();
            return;
        }
        std::thread::scope(|scope| {
            let _peer = std::thread::Builder::new().name("checkpoint-peer".into())
                .spawn_scoped(scope, &drain);
            // If a peer cannot start, the current thread still drains the snapshot.
            drain();
        });
    }

    fn request_stop(&mut self) {
        drop(self.wake.take());
    }
}

impl Drop for NetworkedCollector {
    fn drop(&mut self) {
        self.request_stop();
        if let Some(worker) = self.worker.take() {
            if worker.join().is_err() {
                error!("networked checkpoint collector panicked");
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum NetworkedStartup {
    AwaitPlacement,
    Restore,
    ReloadLazy,
    AlreadyLoaded,
}

impl NetworkedStartup {
    fn select(join_empty: bool, local: bool, lazy: bool) -> Self {
        if join_empty {
            Self::AwaitPlacement
        } else if !local {
            Self::Restore
        } else if lazy {
            Self::ReloadLazy
        } else {
            Self::AlreadyLoaded
        }
    }

    fn recovered_cut(checkpoint: u64, applied: u64, persisted: u64) -> Option<u64> {
        (applied >= checkpoint && persisted.max(checkpoint) == applied).then_some(applied)
    }

    fn publish_local(self) -> bool {
        matches!(self, Self::AlreadyLoaded | Self::ReloadLazy)
    }
}

/// Wire the NETWORKED matrixobject shared store into the running node so shard data
/// follows shards across nodes. On a fresh node (`!local_state_present`), restore
/// the served index + a lazy slab address map from the newest networked checkpoint
/// and replay only the WAL tail — old blocks are then fetched on demand over the
/// network on first access, never eagerly downloaded. When this node already holds
/// authoritative local state, publish its current state as a networked checkpoint
/// (index + slabs) so future owners can lazily follow it. Finally, mirror every
/// accepted write to the networked store from here on. Active only when a
/// networked target is configured. A failed connection, restore, replay or WAL
/// read returns `None`, which the caller rejects before accepting requests.
fn wire_matrixobject_networked_durability(
    mode: MatrixObjectMode,
    uri: &str,
    storage_backend: &StorageBackend,
    engine: &TemporalEngine,
    runtime: &DataNodeRuntime,
    shard_id: u64,
    node_id: u64,
    startup: NetworkedStartup,
) -> Option<MatrixObjectNetworkedDurability> {
    let store = match connect_networked_store(mode, uri) {
        Ok(store) => store,
        Err(err) => {
            error!(%err, uri, ?mode, "cannot reach the networked matrixobject store; its durability is disabled");
            return None;
        }
    };
    let cluster_id = match storage_backend {
        StorageBackend::MatrixObject { cluster_id, .. } => cluster_id.clone(),
        _ => std::env::var("TS_CLUSTER_ID").unwrap_or_else(|_| "default".to_string()),
    };
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            error!(%err, "failed to start networked matrixobject durability runtime");
            return None;
        }
    };
    let max_wal_segment_bytes =
        matrixobjectstore_rs::net::cluster_gateway::GatewayOptions::default().max_object_bytes as u64;
    let replicator = Arc::new(
        SharedStoreReplicator::new(cluster_id, Arc::new(store))
            .with_wal_segment_max_bytes(max_wal_segment_bytes),
    );
    if let Err(err) = replicator.reattach_lazy_checkpoint_sources(&engine.block_store()) {
        error!(shard_id, %err, "cannot reattach saved lazy checkpoints");
        return None;
    }
    if startup == NetworkedStartup::ReloadLazy {
        let load = engine.load_shard_with(startup_load_shard_request(shard_id, node_id));
        if !load.status.ok {
            error!(shard_id, message = %load.status.message, "local reload after lazy source attachment failed");
            return None;
        }
    }

    // Fresh node: rebuild from the networked store via conformance lazy
    // data-follow (index + address map, then WAL tail; old blocks fetched on demand).
    let mut replay_cut = None;
    if startup == NetworkedStartup::Restore {
        let after_wal_index = match rt.block_on(replicator.restore_index_and_block_addresses(
            shard_id,
            engine,
            &engine.block_store(),
        )) {
            Ok(manifest) => {
                info!(
                    shard_id,
                    checkpoint_id = %manifest.checkpoint_id,
                    checkpoint_wal_index = manifest.checkpoint_wal_index,
                    block_slabs = manifest.block_slabs.len(),
                    "restored shard index and lazy block addresses from networked matrixobject checkpoint"
                );
                manifest.checkpoint_wal_index
            }
            Err(SharedStoreReplicationError::CheckpointNotFound(_)) => 0,
            Err(err) => {
                error!(shard_id, %err, "networked matrixobject checkpoint restore failed");
                return None;
            }
        };
        // Restore the index before loading, then replay into the loaded shard.
        // A join-empty process leaves these steps to placement.
        let load = startup_load_shard_request(shard_id, node_id);
        let load_response = engine.load_shard_with(load);
        if !load_response.status.ok {
            error!(
                shard_id,
                message = %load_response.status.message,
                "load of restored networked shard index failed"
            );
            return None;
        }
        let replay = rt.block_on(async {
            let reader = replicator.bind_networked_shard(
                shard_id, startup_load_shard_request(shard_id, node_id).load_version, node_id, true,
            ).await?;
            reader.replay_wal(shard_id, after_wal_index, engine).await
        });
        match replay {
            Ok(report) => {
                replay_cut = Some((after_wal_index, report.last_wal_index));
                if report.applied > 0 {
                    info!(
                        shard_id,
                        records = report.applied,
                        wal_index = report.last_wal_index,
                        after_wal_index,
                        "replayed shard WAL tail from networked matrixobject storage"
                    );
                }
            }
            // A failed replay may already have applied a prefix. Do not start a
            // writer at the remote tail or expose the partial shard.
            Err(err @ SharedStoreReplicationError::ReplayGap { .. }) => {
                error!(
                    shard_id,
                    %err,
                    after_wal_index,
                    "refusing to come up: the networked shared log is missing a span no checkpoint covers"
                );
                std::process::exit(1);
            }
            Err(SharedStoreReplicationError::ApplyFailed { status, .. })
                if status.code == "shared_wal_unbound_address" =>
            {
                error!(shard_id, message = %status.message, "networked shared WAL tail has an unbound address");
                return None;
            }
            Err(err) => {
                error!(shard_id, %err, after_wal_index, "networked matrixobject WAL replay failed");
                return None;
            }
        }
    }

    // Resume publishing at latest + 1 so we never clobber persisted WAL entries.
    let latest = if startup == NetworkedStartup::AwaitPlacement { 0 } else { match rt.block_on(async {
        let probe = replicator.bind_networked_shard(
            shard_id, startup_load_shard_request(shard_id, node_id).load_version, node_id, true,
        ).await?;
        probe.latest_persisted_wal_index(shard_id).await
    }) {
        Ok(latest) => latest,
        Err(err) => {
            error!(shard_id, %err, "failed to read networked matrixobject WAL state");
            return None;
        }
    }};

    let latest = if let Some((checkpoint, applied)) = replay_cut {
        let Some(cut) = NetworkedStartup::recovered_cut(checkpoint, applied, latest) else {
            error!(shard_id, checkpoint, applied, latest, "networked WAL changed during restore");
            return None;
        };
        cut
    } else {
        latest
    };
    let Some(next_index) = latest.checked_add(1) else {
        error!(shard_id, latest, "networked WAL sequence exhausted");
        return None;
    };

    let placement = startup_load_shard_request(shard_id, node_id);
    let base = replicator;
    let replicator = if startup == NetworkedStartup::AwaitPlacement {
        base.clone()
    } else {
        let bound = match rt.block_on(base.bind_networked_shard(
            shard_id, placement.load_version, node_id, placement.readonly,
        )) {
            Ok(bound) => Arc::new(bound),
            Err(err) => {
                error!(shard_id, %err, "networked placement denied");
                return None;
            }
        };
        let tail = rt.block_on(async {
            let checkpoint = bound.newest_checkpoint(shard_id).await?
                .map_or(0, |manifest| manifest.checkpoint_wal_index);
            bound.latest_persisted_wal_index(shard_id).await.map(|wal| wal.max(checkpoint))
        });
        if !matches!(tail, Ok(cut) if cut == latest) {
            error!(shard_id, latest, "networked tail changed during placement");
            return None;
        }
        bound
    };

    // Publish this node's authoritative state as a networked checkpoint (index +
    // slabs) so a future owner can lazily follow it. Opt-out via env.
    if startup.publish_local() && !placement.readonly && env_bool("TS_MATRIXOBJECT_NETWORKED_CHECKPOINT_ON_START", true) {
        match rt.block_on(replicator.publish_checkpoint(
            shard_id,
            latest,
            engine,
            &engine.block_store(),
        )) {
            Ok(manifest) => info!(
                shard_id,
                checkpoint_id = %manifest.checkpoint_id,
                block_slabs = manifest.block_slabs.len(),
                checkpoint_wal_index = manifest.checkpoint_wal_index,
                "published networked matrixobject checkpoint (index + slabs)"
            ),
            Err(SharedStoreReplicationError::CheckpointSlabNotDurable {
                shard_id: failed_shard, block_slab_id,
            }) if startup == NetworkedStartup::ReloadLazy && failed_shard == shard_id => {
                if let Err(err) = rt.block_on(replicator.verify_lazy_checkpoint_source(
                    shard_id, block_slab_id, latest, engine,
                )) {
                    error!(shard_id, block_slab_id, %err, "cannot verify lazy checkpoint at startup");
                    return None;
                }
                info!(shard_id, block_slab_id, "retaining existing lazy checkpoint at startup");
            }
            Err(err) => {
                error!(shard_id, %err, "failed to publish networked matrixobject checkpoint at startup");
                return None;
            }
        }
    }

    let sink = Arc::new(MatrixObjectNetworkedWalSink {
        handle: rt.handle().clone(),
        replicator: base,
        writers: Default::default(),
    });
    if startup != NetworkedStartup::AwaitPlacement {
        let writer = replicator.storage_writer(temporalstore_rust::SharedStoreStorageMode::Sync, next_index);
        if !placement.readonly {
            if let Err(err) = rt.block_on(writer.check_networked_writer(shard_id)) {
                error!(shard_id, %err, "networked ownership lost before writer installation");
                return None;
            }
        }
        sink.writers.write().expect("writer map poisoned").insert(shard_id, Arc::new(writer));
    }
    runtime.set_shared_wal_sink(sink.clone());
    info!(
        shard_id,
        uri, "networked matrixobject durability active (sync write mirror + lazy cross-node data-follow)"
    );

    Some(MatrixObjectNetworkedDurability {
        _rt: rt,
        sink,
    })
}

fn env_usize(name: &str, default: usize) -> usize {
    temporalstore_rust::env_flag::env_number(name, default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    temporalstore_rust::env_flag::env_number(name, default)
}

fn env_u32(name: &str, default: u32) -> u32 {
    temporalstore_rust::env_flag::env_number(name, default)
}

fn env_i32(name: &str, default: i32) -> i32 {
    temporalstore_rust::env_flag::env_number(name, default)
}


/// Build the datanode's `RaftConfig`, overlaying the write-path tuning knobs from env. Unset ->
/// `RaftConfig::default()` verbatim (replication_deadline_ms 5000, max_inflights_replicate 128),
/// so behavior is byte-identical unless an operator opts in.
fn raft_config_from_env() -> RaftConfig {
    let defaults = RaftConfig::default();
    RaftConfig {
        // 8 MB of applied log per shard before the periodic check compacts it into a
        // state-image snapshot. Left unbounded, every segment rotation rewrites an
        // ever-growing base record, and restart replays all of it.
        max_applied_log_bytes: env_u64("TS_RAFT_MAX_APPLIED_LOG_BYTES", 8 * 1024 * 1024),
        replication_deadline_ms: env_u64(
            "TS_RAFT_REPLICATION_DEADLINE_MS",
            defaults.replication_deadline_ms,
        ),
        max_memory_replicate_log_bytes: env_u64(
            "TS_RAFT_MAX_MEMORY_REPLICATE_LOG_BYTES",
            defaults.max_memory_replicate_log_bytes,
        ),
        max_apply_batch_bytes: env_u64(
            "TS_RAFT_MAX_APPLY_BATCH_BYTES",
            defaults.max_apply_batch_bytes,
        ),
        max_inflights_replicate: env_u64(
            "TS_RAFT_MAX_INFLIGHTS_REPLICATE",
            defaults.max_inflights_replicate,
        ),
        ..defaults
    }
}

/// Where the data blocks live.
///
/// `TS_BLOCK_STORE_DIR` is the only name. Extracted from `main` so the test below reads THIS list
/// rather than a copy of it: a test that retypes the names proves `env_value_any` works and says
/// nothing about what the server asks for.
///
/// The DEFAULT is deliberately left where it was. Moving it would move where an operator who
/// sets neither name keeps their blocks.
fn block_store_dir_from_env() -> String {
    temporalstore_rust::env_flag::env_value_any(&["TS_BLOCK_STORE_DIR"])
        .unwrap_or_else(|| {
            // THE DEFAULT MOVED WITH THE VOCABULARY, AND A MOVED DEFAULT IS A DATA MIGRATION for
            // anyone who set neither variable -- see
            // `directory_default_preferring_canonical`, which keeps an existing directory being
            // served instead of coming up empty beside it.
            temporalstore_rust::env_flag::directory_default_preferring_canonical(
                "target/temporalstore-blocks",
                "target/temporalstore-blocks",
            )
        })
}

fn block_store_options_from_env() -> BlockStoreOptions {
    let defaults = BlockStoreOptions::default();
    BlockStoreOptions {
        // Not read from the environment yet: the slab log mode covers the legacy writer only.
        slab_log: false,
        compression_enabled: temporalstore_rust::env_flag::env_bool_first(
            &["TS_BLOCK_STORE_COMPRESSION_ENABLED"],
            defaults.compression_enabled,
        ),
        compression_min_bytes: temporalstore_rust::env_flag::env_number_first(
            &["TS_BLOCK_STORE_COMPRESSION_MIN_BYTES"],
            defaults.compression_min_bytes,
        ),
        compression_level: temporalstore_rust::env_flag::env_number_first(
            &["TS_BLOCK_STORE_COMPRESSION_LEVEL"],
            defaults.compression_level,
        ),
    }
}

#[derive(Debug, Deserialize)]
struct RaftAdminLivenessRequest {
    node_id: RaftNodeId,
    alive: bool,
}

#[derive(Debug, Deserialize)]
struct RaftAdminElectRequest {
    node_id: RaftNodeId,
}

#[derive(Debug, Deserialize)]
struct RaftAdminPeerBlockRequest {
    peer_id: RaftNodeId,
    blocked: bool,
}

#[derive(Debug, Deserialize)]
struct RaftAdminCatchUpRequest {
    node_id: RaftNodeId,
}

#[derive(Debug, Deserialize)]
struct RaftAdminWaitAppliedRequest {
    node_id: RaftNodeId,
    index: u64,
    timeout_ms: u64,
}

#[derive(Debug, Deserialize, Serialize)]
struct RaftAdminBootstrapExternalSnapshotRequest {
    target_id: RaftNodeId,
    snapshot: ShardSnapshotRef,
    object_root: String,
    local_root: String,
    #[serde(default = "default_snapshot_cluster_id")]
    cluster_id: String,
    #[serde(default = "default_snapshot_bucket")]
    bucket: String,
}

#[derive(Debug, Deserialize, Serialize)]
struct RaftAdminPublishExternalSnapshotRequest {
    object_root: String,
    local_root: String,
    #[serde(default = "default_snapshot_cluster_id")]
    cluster_id: String,
    #[serde(default = "default_snapshot_bucket")]
    bucket: String,
}

#[derive(Debug, Deserialize)]
struct RaftApplyHealthRequest {
    #[serde(default)]
    max_allowed_apply_lag: u64,
}

#[derive(Debug, Deserialize)]
struct RaftMembershipApplyRequest {
    voters: Vec<RaftNodeId>,
}

#[derive(Debug, Deserialize)]
struct RaftControlNodeRequest {
    node_id: RaftNodeId,
}

#[derive(Debug, Deserialize, Serialize)]
struct RaftAdminLivenessResponse {
    status: Status,
}

#[derive(Debug, Deserialize, Serialize)]
struct RaftAdminFailoverResponse {
    status: Status,
    report: Option<RaftFailoverReport>,
}

#[derive(Debug, Deserialize, Serialize)]
struct RaftMembershipApplyResponse {
    status: Status,
    report: Option<RaftMembershipChangeReport>,
}

#[derive(Debug, Deserialize, Serialize)]
struct RaftControlMembershipResponse {
    status: Status,
    shard_id: u64,
    leader_id: RaftNodeId,
    voters: Vec<RaftNodeId>,
}

#[derive(Debug, Deserialize, Serialize)]
struct RaftControlSnapshotResponse {
    status: Status,
    report: Option<RaftSnapshotTriggerReport>,
}

#[derive(Debug, Deserialize, Serialize)]
struct RaftControlReadIndexResponse {
    status: Status,
    response: Option<ReadIndexResponse>,
}

#[derive(Debug, Deserialize, Serialize)]
struct RaftAdminBootstrapExternalSnapshotResponse {
    status: Status,
    plan: Option<RaftReplicaBootstrapPlan>,
}

#[derive(Debug, Deserialize, Serialize)]
struct RaftAdminPublishExternalSnapshotResponse {
    status: Status,
    report: Option<RaftSnapshotPublishReport>,
}

fn default_snapshot_cluster_id() -> String {
    "cluster-a".to_string()
}

fn default_snapshot_bucket() -> String {
    "test".to_string()
}

fn uri_scheme(uri: &str) -> String {
    uri.split_once("://")
        .map(|(scheme, _)| scheme.to_string())
        .unwrap_or_else(|| "file".to_string())
}

#[derive(Debug, Clone)]
struct ServerRaftState {
    runtime: ProductionRaftRuntime,
    local_node_id: RaftNodeId,
    /// The shard this node's raft covers. `TS_RAFT_SHARD_ID` may name a different one from the
    /// shard the engine serves, and the maintenance scheduler visits EVERY loaded shard -- so a
    /// role answer has to be scoped, or a shard consensus says nothing about would inherit
    /// another shard's verdict.
    raft_shard_id: ShardId,
    read_policy: DataRaftReadPolicy,
    local_admin_enabled: bool,
    bootstrap_learner: bool,
    blocked_peers: Arc<Mutex<BTreeSet<RaftNodeId>>>,
}

#[derive(Debug)]
struct ServerRaftGroups {
    primary_shard_id: ShardId,
    primary: Arc<ServerRaftState>,
    groups: arc_swap::ArcSwap<BTreeMap<ShardId, Arc<ServerRaftState>>>,
    bootstrap: Option<raft_bootstrap::RaftBootstrap>,
}

impl ServerRaftGroups {
    fn new(primary_shard_id: ShardId, groups: BTreeMap<ShardId, ServerRaftState>) -> Self {
        let groups: BTreeMap<_, _> = groups.into_iter().map(|(id, group)| (id, Arc::new(group))).collect();
        let primary = Arc::clone(&groups[&primary_shard_id]);
        Self { primary_shard_id, primary, groups: arc_swap::ArcSwap::from_pointee(groups), bootstrap: None }
    }

    fn primary(&self) -> &ServerRaftState {
        &self.primary
    }

    fn for_shard(&self, shard_id: ShardId) -> Result<Arc<ServerRaftState>, Status> {
        self.groups.load().get(&shard_id).cloned().ok_or_else(|| {
            Status::error("shard_mismatch", format!("no local Raft group serves shard {shard_id}"))
        })
    }

    fn handle_route(&self, request: &HttpRequest) -> Option<(u16, Vec<u8>)> {
        if request.path == "/raft/load_initial_shard" {
            return None;
        }
        if request.method == "POST"
            && matches!(request.path.as_str(), "/raft/bootstrap_shard" | "/raft/rebalance/bootstrap_learner")
        {
            let learner = request.path == "/raft/rebalance/bootstrap_learner";
            let status = match (&self.bootstrap, parse_json(&request.body)) {
                (_, Err(error)) => Status::error("bad_request", error.to_string()),
                (Some(bootstrap), Ok(assignment)) => bootstrap.install(&self.groups, assignment, learner),
                (None, Ok(_)) => Status::error("bootstrap_unavailable", "Raft bootstrap is unavailable"),
            };
            return Some(json_response(200, &status));
        }
        if request.method == "POST" && request.path == "/raft/rebalance/register_peer" {
            let peer = match parse_json::<temporalstore_rust::raft::RegisterRebalancePeerRequest>(&request.body) {
                Ok(peer) => peer,
                Err(err) => return Some(json_response(400, &Status::error("bad_request", err.to_string()))),
            };
            let status = match self.for_shard(peer.shard_id) {
                Ok(group) => group.runtime.register_rebalance_peer(peer)
                    .map_or_else(|err| Status::error("raft_error", err.to_string()), |()| Status::ok()),
                Err(status) => status,
            };
            return Some(json_response(200, &status));
        }
        if request.method == "POST" && request.path == "/raft/rebalance/change_voters" {
            let change = match parse_json::<temporalstore_rust::raft::RebalanceVoterChangeRequest>(&request.body) {
                Ok(change) => change,
                Err(err) => return Some(json_response(400, &Status::error("bad_request", err.to_string()))),
            };
            let status = match self.for_shard(change.shard_id) {
                Ok(group) => group.runtime.apply_rebalance_voter_request(change)
                    .map_or_else(|err| Status::error("raft_error", err.to_string()), |()| Status::ok()),
                Err(status) => status,
            };
            return Some(json_response(200, &status));
        }
        let shard_id = match request.path.strip_prefix("/raft/shards/") {
            Some(scoped) => {
                let (shard, _) = scoped.split_once('/')?;
                match shard.parse::<ShardId>() {
                    Ok(shard_id) => shard_id,
                    Err(_) => return Some(json_response(
                        409, &Status::error("wrong_shard", "invalid Raft shard ID"),
                    )),
                }
            }
            None if self.groups.load().len() > 1 => match legacy_raft_peer_shard(request) {
                Some(Ok(shard_id)) => shard_id,
                Some(Err(error)) => return Some(json_response(403, &error)),
                None => self.primary_shard_id,
            },
            None => self.primary_shard_id,
        };
        let Ok(raft) = self.for_shard(shard_id) else {
            return Some(json_response(
                409, &Status::error("wrong_shard", "no local Raft group matches the request"),
            ));
        };
        handle_server_raft_route(&raft, request)
    }
}

/// Answers the maintenance scheduler's role question from this node's live raft state.
///
/// Every branch below that cannot produce EVIDENCE answers `Unknown`, and `Unknown` compacts.
/// That is deliberate and it is the whole risk of the change: the cheap version of this returns
/// a `bool`, a `bool` has to pick a side for "I cannot tell", and picking `false` switches block
/// compaction off on every deployment where the question is unanswerable -- which is far more
/// damage than the waste it was meant to save.
#[derive(Debug)]
struct RaftShardLeadership {
    groups: Arc<ServerRaftGroups>,
}

impl ShardLeadershipSource for RaftShardLeadership {
    fn execute_consensus(&self, shard_id: ShardId, command: &Command) -> Option<ExecuteResponse> {
        // Missing groups must fail closed. Falling back to the local maintenance
        // engine would acknowledge writes that no other replica can see.
        Some(match self.groups.for_shard(shard_id) {
            Ok(raft) => grpc::execute_raft_sdk_command(&raft, ExecuteRequest {
                shard_id, command: command.clone(),
            }),
            Err(status) => ExecuteResponse { status, response: CommandResponse::Empty },
        })
    }

    fn reclaim_cache_budget(
        &self,
        budget: temporalstore_rust::meta::ShardCacheBudget,
        limit: usize,
        authorized: &dyn Fn() -> bool,
    ) -> Option<(u64, usize)> {
        self.groups.for_shard(budget.shard_id).ok()?
            .runtime.reclaim_cache_budget(budget, limit, authorized)
    }

    fn shard_storage_engine(&self, shard_id: ShardId) -> Option<TemporalEngine> {
        self.groups.for_shard(shard_id).ok()?.runtime.cluster().local_replica_engine(shard_id)
    }

    fn shard_leadership(&self, shard_id: ShardId) -> ShardLeadership {
        // A shard this node's raft does not cover. Consensus has no opinion about it, so
        // neither do we.
        let Ok(group) = self.groups.for_shard(shard_id) else {
            return ShardLeadership::Unknown;
        };
        let cluster = group.runtime.cluster();
        let membership = cluster.membership();
        // No leader elected yet (0 is the unset id), or this node is not a voter consensus
        // knows about. Either way there is no evidence that someone ELSE leads, which is the
        // only thing that would justify skipping.
        if membership.leader_id == 0 || !membership.voters.contains(&group.local_node_id) {
            return ShardLeadership::Unknown;
        }
        // `is_local_leader` wants BOTH the recorded leader id and the held role: a restarted
        // node initialises `leader_id` to the lowest node id, so the id alone is not evidence.
        if cluster.is_local_leader(group.local_node_id) {
            ShardLeadership::Leading
        } else {
            ShardLeadership::NotLeading
        }
    }
}

fn start_server_raft_from_env(
    shard_id: u64,
    node_id: u64,
    advertised_addr: &str,
    cache_memory_bytes: usize,
    disk_cache_tier: bool,
    block_store_options: BlockStoreOptions,
    block_cache: Option<Arc<temporalstore_rust::block_store::block_cache::BlockCache>>,
) -> Option<Arc<ServerRaftGroups>> {
    if !env_bool("TS_SERVER_RAFT", false) {
        return None;
    }
    let local_node_id = env_u64("TS_RAFT_NODE_ID", if node_id == 0 { 1 } else { node_id });
    let raft_shard_id = env_u64("TS_RAFT_SHARD_ID", shard_id);
    let wal_dir = std::env::var("TS_RAFT_WAL_DIR")
        .unwrap_or_else(|_| format!("target/temporalstore-server-raft/node-{local_node_id}"));
    let extra_shards = env_value("TS_RAFT_ADDITIONAL_SHARD_IDS").unwrap_or_default();
    let shard_ids = extra_shards.split(',').map(str::trim).filter(|id| !id.is_empty())
        .map(|id| id.parse::<ShardId>().expect("TS_RAFT_ADDITIONAL_SHARD_IDS requires comma-separated shard IDs"))
        .chain(std::iter::once(raft_shard_id)).collect::<BTreeSet<_>>()
        .into_iter().collect::<Vec<_>>();
    let multi_group = shard_ids.len() > 1;
    let open = |id| {
        let wal_dir = if id == raft_shard_id {
            wal_dir.clone()
        } else {
            format!("{wal_dir}/additional-shards/{id}")
        };
        let group = start_server_raft_group(
            id, local_node_id, advertised_addr, wal_dir, cache_memory_bytes, disk_cache_tier,
            block_store_options, block_cache.clone(), multi_group, None,
        ).expect("failed to start server raft runtime");
        (id, group)
    };
    // Each group restores its own WAL and engine. Bound concurrent restores so a
    // larger assignment cannot open every database at once during recovery.
    let concurrency = std::thread::available_parallelism().map_or(1, |count| count.get().min(4));
    let mut groups = BTreeMap::new();
    for batch in shard_ids.chunks(concurrency) {
        if let [id] = *batch {
            groups.extend([open(id)]);
            continue;
        }
        std::thread::scope(|scope| {
            let restores = batch.iter().map(|&id| scope.spawn(move || open(id))).collect::<Vec<_>>();
            for restore in restores {
                groups.extend([restore.join().expect("Raft group restore panicked")]);
            }
        });
    }
    let bootstrap = raft_bootstrap::RaftBootstrap::new(
        PathBuf::from(wal_dir), local_node_id, advertised_addr.to_owned(),
        cache_memory_bytes, disk_cache_tier, block_store_options, block_cache,
    );
    bootstrap.restore(&mut groups).expect("failed to restore online Raft groups");
    let mut groups = ServerRaftGroups::new(raft_shard_id, groups);
    groups.bootstrap = Some(bootstrap);
    Some(Arc::new(groups))
}

fn start_server_raft_group(
    raft_shard_id: ShardId,
    local_node_id: RaftNodeId,
    advertised_addr: &str,
    wal_dir: String,
    cache_memory_bytes: usize,
    disk_cache_tier: bool,
    block_store_options: BlockStoreOptions,
    block_cache: Option<Arc<temporalstore_rust::block_store::block_cache::BlockCache>>,
    require_scoped_rpc: bool,
    assignment: Option<(Vec<ProductionRaftNode>, bool)>,
) -> Result<ServerRaftState, temporalstore_rust::RaftError> {
    let uses_startup_membership = assignment.is_none();
    let (nodes, bootstrap_learner) = assignment.unwrap_or_else(|| {
        (parse_raft_nodes(advertised_addr, local_node_id, raft_shard_id), false)
    });
    // Reads TS_RAFT_AUTH_TOKEN plus TS_RAFT_SECURITY_MODE/cert paths for process auth.
    let security = production_raft_security_from_env(
        "local-raft-token",
        env_bool("TS_RAFT_ALLOW_PLAINTEXT", true),
    );
    // Make the write-path tuning knobs reachable from the datanode entrypoint. Byte-identical
    // when unset: replication_deadline_ms stays 5000 (the legacy hardcoded deadline) and
    // max_inflights_replicate stays 128. (This entrypoint is env-only; there is no config-file
    // loader in scope here, so the `[raft]` file equivalents are not read at this layer.)
    let raft_config = raft_config_from_env();
    let options = ProductionRaftRuntimeOptions {
        // The cadence the metaserver already uses; 0 disables the check.
        snapshot_check_interval_ms: env_u64("TS_RAFT_SNAPSHOT_CHECK_INTERVAL_MS", 30_000),
        engine: ProductionRaftEngineKind::TemporalRaft,
        shard_id: raft_shard_id,
        local_node_id,
        nodes,
        wal_dir,
        config: raft_config,
        rpc: RaftRpcRuntimeOptions {
            max_retries: env_usize("TS_RAFT_RPC_RETRIES", 2),
            deadline_ms: env_u64("TS_RAFT_RPC_DEADLINE_MS", 1_000),
            ..RaftRpcRuntimeOptions::default()
        },
        security: security.security,
        heartbeat_interval_ms: env_u64("TS_RAFT_HEARTBEAT_INTERVAL_MS", 100),
        election_tick_ms: env_u64("TS_RAFT_ELECTION_TICK_MS", 50),
        max_catchup_entries_per_heartbeat: env_u64(
            "TS_RAFT_MAX_CATCHUP_ENTRIES_PER_HEARTBEAT",
            256,
        ),
        allow_plaintext_for_local_chaos: security.allow_plaintext_for_local_chaos,
    };
    // A block cache makes the replica configured here too: its store is handed the process's one
    // block cache, which a replica built inside the runtime would never see.
    let configure_replica = disk_cache_tier
        || block_cache.is_some()
        || ["TS_CACHE_DISK_TIER", "TS_CACHE_MEMORY_BYTES", "TS_CACHE_COMPRESSION_ENABLED"]
            .iter()
            .any(|key| temporalstore_rust::env_flag::env_value(key).is_some());
    let runtime = if configure_replica {
        ProductionRaftRuntime::start_with_local_engine_factory(options, move || {
            let engine = TemporalEngine::with_scratch_replica_storage(block_store_options.clone(), |root| {
                cache_tiers::open_replica_cache(root, cache_memory_bytes, disk_cache_tier)
            })
            .map_err(temporalstore_rust::RaftError::InvalidConfig)?;
            if let Some(block_cache) = block_cache.as_ref() {
                engine.block_store().attach_block_cache(Arc::clone(block_cache));
            }
            Ok(engine)
        })
    } else {
        ProductionRaftRuntime::start(options)
    }?;
    let runtime = if require_scoped_rpc || env_bool("TS_RAFT_SHARD_SCOPED_RPC", false) {
        runtime.with_shard_scoped_rpc()
    } else {
        runtime
    };
    if bootstrap_learner {
        runtime.initialize_rebalance_learners(&BTreeSet::from([local_node_id]))?;
    } else if let Some(learners) = std::env::var(format!("TS_RAFT_INITIAL_LEARNERS_{raft_shard_id}"))
        .or_else(|_| std::env::var("TS_RAFT_INITIAL_LEARNERS")).ok().filter(|_| uses_startup_membership)
    {
        let learners = learners.split(',').filter(|id| !id.trim().is_empty())
            .map(|id| id.trim().parse::<RaftNodeId>())
            .collect::<Result<BTreeSet<_>, _>>()
            .expect("TS_RAFT_INITIAL_LEARNERS requires comma-separated node IDs");
        runtime.initialize_rebalance_learners(&learners)
            .expect("failed to initialize data raft learners");
    }
    // Cold creation synchronizes the slab reservation, identity and writer cursor.
    // Do that before serving, on the actual local Raft engine, outside the Raft lock.
    // Leave the normal on-demand path intact if preparation is temporarily unavailable.
    if let Some(engine) = runtime.cluster().local_replica_engine(raft_shard_id) {
        if let Err(err) = engine.block_store().prepare_initial_slab_for_shard(raft_shard_id) {
            warn!(shard_id = raft_shard_id, ?err, "initial Raft slab preparation failed");
        }
    }
    let _timer = runtime.start_timer_loop();
    Ok(ServerRaftState {
        runtime,
        local_node_id,
        raft_shard_id,
        read_policy: data_raft_read_policy_from_env(),
        local_admin_enabled: env_bool("TS_RAFT_ENABLE_LOCAL_ADMIN", false),
        bootstrap_learner,
        blocked_peers: Arc::new(Mutex::new(BTreeSet::new())),
    })
}

#[path = "server/raft_bootstrap.rs"]
mod raft_bootstrap;

include!("server/raft_route.rs");
include!("server/datanode_metadata.rs");
include!("server/server_metrics.rs");
fn validate_node_topology_from_meta(
    runtime: &DataNodeRuntime,
    meta_addr: &str,
    advertised_addr: &str,
    request: ServerTopologyValidationRequest,
) -> ServerTopologyValidationResponse {
    let server_addr = if request.server_addr.is_empty() {
        advertised_addr.to_string()
    } else {
        request.server_addr
    };
    let mut table_names = if request.table_names.is_empty() {
        runtime
            .shard_serving_states()
            .into_iter()
            .filter(|state| state.loaded && !state.table_name.is_empty())
            .map(|state| state.table_name)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
    } else {
        request.table_names
    };
    table_names.sort();
    table_names.dedup();

    let mut topologies = Vec::new();
    let mut fetched_tables = Vec::new();
    let mut fetch_errors = Vec::new();
    for table_name in &table_names {
        let topology = post_json_with_options_and_headers::<_, TableTopologyResponse>(
            meta_addr,
            "/tables/topology",
            &GetTableTopologyRequest {
                client_location: String::new(),
                namespace: request.namespace.clone(),
                table_name: table_name.clone(),
                old_topology_version: 0,
            },
            &temporalstore_rust::meta::admin_auth_header(),
            HttpRequestOptions::default(),
        );
        match topology {
            Ok(topology) if topology.status.ok => {
                fetched_tables.push(table_name.clone());
                topologies.push(topology);
            }
            Ok(topology) => fetch_errors.push(format!(
                "{table_name}:{}:{}",
                topology.status.code, topology.status.message
            )),
            Err(err) => fetch_errors.push(format!("{table_name}:http_error:{err}")),
        }
    }
    let report = runtime.validate_topology_against_metaserver(&server_addr, &topologies);
    let status = if fetch_errors.is_empty() {
        Status::ok()
    } else {
        Status::error("topology_fetch_failed", fetch_errors.join(","))
    };
    ServerTopologyValidationResponse {
        status,
        report,
        fetched_tables,
        fetch_errors,
    }
}

fn send_heartbeat(
    engine: &TemporalEngine,
    runtime: &DataNodeRuntime,
    raft_groups: Option<&ServerRaftGroups>,
    meta_control: &DatanodeMetadata,
    server_addr: &str,
    binary_version: &str,
    boot_time_ms: u64,
) -> ServerHeartbeatResponse {
    let stats = engine.loaded_shard_stats();
    let shard_loads = stats
        .iter()
        .map(|stats| ShardLoad {
            shard_id: stats.shard_id,
            key_count: (stats.string_records
                + stats.hash_records
                + stats.set_records
                + stats.feature_records
                + stats.sequence_records
                + stats.control_state_records) as u64,
            // Cache AND resident bucket index -- see `ShardStats::load_memory_bytes`, which is
            // where the sum lives so a guard can cover this site rather than re-derive it.
            memory_bytes: stats.load_memory_bytes(),
        })
        .collect();
    let mut shard_states = runtime.shard_serving_states_from_stats(&stats);
    let shard_stat_loads = stats
        .into_iter()
        .map(|stats| ShardStatLoad {
            shard_id: stats.shard_id,
            shard_stat_info: stats.shard_stat_info,
        })
        .collect();
    if let Some(groups) = raft_groups {
        for shard in &mut shard_states {
            let Ok(raft) = groups.for_shard(shard.shard_id) else { continue };
            let status = raft.runtime.status();
            let Some(node) = status.nodes.iter().find(|node| node.node_id == raft.local_node_id) else { continue };
            // A witness can vote but has no replica data to serve.
            if node.replica_role == temporalstore_rust::raft::RaftReplicaRole::Witness {
                shard.loaded = false;
            }
            shard.raft_role = Some(temporalstore_rust::meta::DataRaftShardRole {
                term: node.current_term,
                is_leader: status.leader_id == raft.local_node_id
                    && node.role == temporalstore_rust::raft::RaftRole::Leader
                    && node.alive,
                is_learner: node.replica_role == temporalstore_rust::raft::RaftReplicaRole::Learner,
            });
        }
    }
    let request = ServerHeartbeatRequest {
        server_addr: server_addr.to_string(),
        boot_time_ms,
        binary_version: binary_version.to_string(),
        shard_loads,
        shard_stat_loads,
        runtime_load: runtime.server_runtime_load(),
        shard_states,
    };
    let response = meta_control
        .heartbeat(&request)
        .unwrap_or_else(|err| ServerHeartbeatResponse {
            status: Status::error("heartbeat_failed", err.to_string()),
            forbid_auto_register: false,
            topology_version: 0,
            server_state: String::new(),
            cache_budgets: Vec::new(),
        });
    runtime.record_metaserver_heartbeat(&response);
    response
}

#[cfg(test)]
mod tests {
    #[test]
    fn wal_hole_scrape_releases_placement_lock_before_sampling_writers() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        let writers = RwLock::new(HashMap::from([
            (1u64, Arc::new((10u64, 12u64))),
            (2, Arc::new((20, 24))),
        ]));
        let mut replaced = false;
        let mut first = super::sample_networked_holes(&writers, |range| {
            if !replaced {
                let mut map = writers.try_write().expect("scrape retained placement lock");
                map.clear();
                map.insert(1, Arc::new((90, 91)));
                replaced = true;
            }
            Some(*range)
        });
        first.sort_unstable();
        assert_eq!(first, [(1, (10, 12)), (2, (20, 24))]);
        assert_eq!(super::sample_networked_holes(&writers, |range| Some(*range)),
            [(1, (90, 91))]);
    }

    #[test]
    fn networked_wal_metrics_keep_ranges_together_and_clear_resolved_shards() {
        let mut metrics = String::new();
        super::append_networked_wal_hole_metrics(&mut metrics, vec![(8, (2, 5)), (3, (90, 91))]);
        assert!(metrics.ends_with('\n'));
        assert!(!metrics.contains("\\n"));
        let lines = metrics.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 9);
        assert_eq!(lines[1], "temporalstore_shared_wal_hole_open 1");
        assert_eq!(lines[2], "temporalstore_shared_wal_hole_shard_id 3");
        assert_eq!(lines[3], "temporalstore_shared_wal_hole_first_index 90");
        assert_eq!(lines[4], "temporalstore_shared_wal_hole_last_index 91");
        assert_eq!(lines[6], "temporalstore_shared_wal_shard_hole_first_index{shard_id=\"8\"} 2");
        assert_eq!(lines[8], "temporalstore_shared_wal_shard_hole_last_index{shard_id=\"8\"} 5");
        metrics.clear();
        super::append_networked_wal_hole_metrics(&mut metrics, vec![(8, (2, 5))]);
        assert!(metrics.contains("hole_shard_id 8\n"));
        assert!(!metrics.contains("shard_id=\"3\""));
        metrics.clear();
        super::append_networked_wal_hole_metrics(&mut metrics, Vec::new());
        assert_eq!(metrics.lines().count(), 2);
        assert!(metrics.ends_with("temporalstore_shared_wal_hole_open 0\n"));
    }

    #[test]
    fn networked_collector_stop_interrupts_idle_wait_and_joins_active_pass() {
        use super::NetworkedCollector;
        use std::sync::mpsc::{channel, RecvTimeoutError};
        use std::time::Duration;
        let bound = Duration::from_secs(5);
        let (control, receiver) = channel();
        let stop = std::sync::Mutex::new(receiver);
        let (release, waiting) = channel();
        let waiting = std::sync::Mutex::new(waiting);
        let visits = std::sync::Mutex::new(Vec::new());
        NetworkedCollector::for_each_shard(&[1, 2, 3, 4], &stop, |shard| {
            visits.lock().unwrap().push(shard);
            if shard == 1 { waiting.lock().unwrap().recv_timeout(bound).unwrap(); }
            if shard == 3 { release.send(()).unwrap(); }
        });
        let mut seen = visits.into_inner().unwrap();
        seen.sort_unstable();
        assert_eq!(seen, vec![1, 2, 3, 4]);
        drop(control);
        NetworkedCollector::for_each_shard(&[1, 2], &stop, |_| panic!("collection after stop"));
        let (tick, ticks) = channel();
        let idle = NetworkedCollector::start(60_000, move |_| { tick.send(()).unwrap(); });
        let (ended, done) = channel();
        let join = std::thread::spawn(move || {
            drop(idle);
            ended.send(()).unwrap();
        });
        done.recv_timeout(bound).unwrap();
        join.join().unwrap();

        assert!(matches!(ticks.try_recv(), Err(std::sync::mpsc::TryRecvError::Disconnected)));
        let (entered, started) = channel();
        let (signalled, observed) = channel();
        let (resume, wait) = channel();
        let (finished, completion) = channel();
        let active = NetworkedCollector::start(1, move |stop| {
            entered.send(()).unwrap();
            assert_eq!(stop.lock().unwrap().recv_timeout(bound), Err(RecvTimeoutError::Disconnected));
            signalled.send(()).unwrap();
            wait.recv_timeout(bound).unwrap();
            assert!(NetworkedCollector::stopping(stop));
            finished.send(()).unwrap();
        });
        started.recv_timeout(bound).unwrap();
        let (ended, done) = channel();
        let join = std::thread::spawn(move || {
            drop(active);
            ended.send(()).unwrap();
        });
        observed.recv_timeout(bound).unwrap();
        assert!(matches!(done.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty)));
        resume.send(()).unwrap();
        done.recv_timeout(bound).unwrap();
        completion.try_recv().unwrap();
        join.join().unwrap();
        assert!(started.try_recv().is_err());
    }

    #[test]
    fn networked_reload_absent_owner_replays_before_open_and_retires_failed_tail() {
        let dir = tempdir().unwrap();
        let engine = test_engine(dir.path(), "reload");
        let runtime = DataNodeRuntime::new(engine.clone(), DataNodeRuntimeOptions::default());
        let mut request = full_range_checkpoint_load_request();
        request.load_version = 7;
        let failed = runtime.reload_shard_with_shared_install(request.clone(), || Ok(41u64), |cut| {
            assert_eq!(cut, 41);
            assert!(engine.get_info(1).info.unwrap().recovering);
            Err(Status::error("tail_failed", "injected"))
        }, || panic!("no previous owner"));
        assert_eq!(failed.status.code, "tail_failed");
        assert!(engine.get_info(1).info.is_none());
        request.load_version = 8;
        let loaded = runtime.reload_shard_with_shared_install(request, || Ok(42u64), |cut| {
            assert_eq!(cut, 42);
            assert!(engine.get_info(1).info.unwrap().recovering);
            Ok(())
        }, || panic!("failed owner must be retired"));
        assert!(loaded.status.ok, "{:?}", loaded.status);
        let owner = engine.get_info(1).info.unwrap();
        assert_eq!(owner.load_version, 8);
        assert!(!owner.recovering);
    }

    #[test]
    fn networked_reload_existing_owner_checks_writer_without_reinstalling() {
        let dir = tempdir().unwrap();
        let engine = test_engine(dir.path(), "metadata");
        let runtime = DataNodeRuntime::new(engine.clone(), DataNodeRuntimeOptions::default());
        let mut request = full_range_checkpoint_load_request();
        request.load_version = 10;
        request.readonly = true;
        assert!(runtime.load_shard_with(request.clone()).status.ok);
        request.load_version = 11;
        request.readonly = false;
        let reload = |valid: bool| runtime.reload_shard_with_shared_install(request.clone(),
            || -> Result<(), Status> { panic!("live owner reinstalled") },
            |_| panic!("live owner replayed"),
            || if valid { Ok(()) } else { Err(Status::error("networked_writer_missing", "injected")) });
        assert_eq!(reload(false).status.code, "networked_writer_missing");
        let owner = engine.get_info(1).info.unwrap();
        assert_eq!(owner.load_version, 10);
        assert!(owner.readonly);
        assert!(reload(true).status.ok);
        let owner = engine.get_info(1).info.unwrap();
        assert_eq!(owner.load_version, 11);
        assert!(!owner.readonly);
    }

    #[test]
    fn placement_install_runs_once_before_replay_and_never_on_duplicate_load() {
        let dir = tempdir().unwrap();
        let engine = test_engine(dir.path(), "placement");
        let runtime = DataNodeRuntime::new(engine.clone(), DataNodeRuntimeOptions::default());
        let phase = std::cell::Cell::new(0);
        let load = || runtime.load_shard_with_shared_install(full_range_checkpoint_load_request(), || {
            assert_eq!(phase.replace(1), 0);
            Ok(27u64)
        }, |cut| {
            assert_eq!(cut, 27);
            assert_eq!(phase.replace(2), 1);
            Ok(())
        });
        let response = load();
        assert!(response.status.ok, "{:?}", response.status);
        assert_eq!(phase.get(), 2);
        assert!(!load().status.ok);
        assert_eq!(phase.get(), 2);
    }

    #[test]
    fn placement_install_failure_skips_replay_and_allows_retry() {
        let dir = tempdir().unwrap();
        let engine = test_engine(dir.path(), "retry");
        let runtime = DataNodeRuntime::new(engine.clone(), DataNodeRuntimeOptions::default());
        let failed = runtime.load_shard_with_shared_install(full_range_checkpoint_load_request(),
            || Err::<(), _>(Status::error("install_failed", "injected")),
            |_| panic!("tail replay after a failed install"));
        assert_eq!(failed.status.code, "install_failed");
        let mut request = full_range_checkpoint_load_request();
        request.load_version += 1;
        let retry = runtime.load_shard_with_shared_install(request, || Ok(0), |cut| {
            assert_eq!(cut, 0);
            Ok(())
        });
        assert!(retry.status.ok, "{:?}", retry.status);
    }

    #[test]
    fn networked_recovery_requires_a_stable_tail_above_the_checkpoint() {
        let cut = super::NetworkedStartup::recovered_cut;
        assert_eq!(cut(0, 0, 0), Some(0));
        assert_eq!(cut(17, 17, 0), Some(17));
        assert_eq!(cut(17, 17, 13), Some(17));
        assert_eq!(cut(17, 18, 18), Some(18));
        assert_eq!(cut(17, 18, 19), None);
        assert_eq!(cut(17, 18, 17), None);
        assert_eq!(cut(17, 16, 16), None);
    }

    #[test]
    fn matrixobject_join_empty_waits_for_placement_with_or_without_local_files() {
        use super::NetworkedStartup;
        for local in [false, true] {
            for lazy in [false, true] {
                let waiting = NetworkedStartup::select(true, local, lazy);
                assert_eq!(waiting, NetworkedStartup::AwaitPlacement);
                assert!(!waiting.publish_local());
                let assigned = NetworkedStartup::select(false, local, lazy);
                assert_eq!(assigned.publish_local(), local);
                assert_eq!(assigned, match (local, lazy) {
                    (false, _) => NetworkedStartup::Restore,
                    (true, true) => NetworkedStartup::ReloadLazy,
                    (true, false) => NetworkedStartup::AlreadyLoaded,
                });
            }
        }
    }

    #[test]
    fn navy_recovery_rejects_a_server_cache_shared_across_raft_roots() {
        let root = tempfile::tempdir().unwrap();
        let cache_directory = root.path().join("cache");
        let result = super::open_server_block_cache(
            cache_directory.clone(), Some(root.path()), true,
        );
        assert!(result.unwrap_err().contains("replica roots"));
        assert!(!cache_directory.exists());
    }

    #[test]
    fn shared_wal_replays_repeated_hash_fields_in_append_order() {
        use temporalstore_rust::shared_store::SharedStoreWalAppendMode;
        let dir = tempdir().unwrap();
        let source = test_engine(dir.path(), "source");
        source.load_shard(1);
        let mut entries = Vec::new();
        entries.push(("field".to_string(), b"first".to_vec()));
        entries.push(("field".to_string(), b"last".to_vec()));
        assert!(source.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::HashMultiSet { key: "hash".into(), entries },
        }).status.ok);
        let records = source.write_ahead_log_store().scan(1, 0, u64::MAX, u64::MAX).unwrap();
        let record = records.iter().find_map(|(_, line)| {
            let record = temporalstore_rust::wal::decode_wal_line(line).unwrap();
            (record.outcomes.iter().filter(|item| item.element_name.as_deref() == Some("field")).count() == 2)
                .then_some(record)
        }).expect("producer must emit both writes to the same selector");
        let blocks = gather_result_blocks(&source, &record.outcomes, record.staged_blocks).unwrap();
        let paired = temporalstore_rust::shared_store::shared_wal_carriers(&record.outcomes, &blocks);
        let field_pairs = record.outcomes.iter().zip(paired)
            .filter_map(|(item, index)| (item.element_name.as_deref() == Some("field")).then(|| index.expect("field outcome must have a carrier")))
            .collect::<Vec<_>>();
        assert_ne!(field_pairs[0], field_pairs[1]);
        let object_store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        for (label, mode) in [
            ("object", SharedStoreWalAppendMode::PerKeyObject),
            ("blob", SharedStoreWalAppendMode::ProtobufAppendBlob),
        ] {
            let replicator = SharedStoreReplicator::new(label, Arc::clone(&object_store))
                .with_wal_append_mode(mode);
            rt.block_on(replicator.publish_wal_entry(SharedStoreWalEntry {
                shard_id: 1, wal_index: 1, command: None,
                outcomes: record.outcomes.clone(), staged_blocks: blocks.clone(),
            })).unwrap();
            let follower = test_engine(dir.path(), label);
            follower.load_shard(1);
            assert_eq!(rt.block_on(replicator.replay_wal(1, 0, &follower)).unwrap().applied, 1);
            let query = ExecuteRequest {
                shard_id: 1,
                command: Command::HashGet { key: "hash".into(), field: "field".into() },
            };
            assert_eq!(follower.execute(query.clone()).response,
                CommandResponse::Bytes { value: Some(b"last".to_vec()) });
            follower.flush_shard_index(1);
            drop(follower);
            let reopened = test_engine(dir.path(), label);
            reopened.load_shard(1);
            assert_eq!(reopened.execute(query).response,
                CommandResponse::Bytes { value: Some(b"last".to_vec()) });
        }
    }

    #[test]
    fn shared_wal_publisher_preserves_packed_fanout_and_refuses_missing_blocks() {
        use temporalstore_rust::shared_store::SharedStoreWalAppendMode;
        use temporalstore_rust::types::FeaturePoint;
        use temporalstore_rust::wal::WalOutcomeItem;

        let dir = tempdir().unwrap();
        let source = test_engine(dir.path(), "source");
        source.load_shard(1);
        let points = vec![
            FeaturePoint { timestamp_ms: 10, value: b"first".to_vec() },
            FeaturePoint { timestamp_ms: 20, value: b"other".to_vec() },
        ];
        assert!(source.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::FeatureAppend { key: "features".into(), points: points.clone() },
        }).status.ok);
        let records = source.write_ahead_log_store().scan(1, 0, u64::MAX, u64::MAX).unwrap();
        let packed = records.iter().find_map(|(_, line)| {
            let record = temporalstore_rust::wal::decode_wal_line(line).unwrap();
            (record.outcomes.iter().filter(|item| item.kind == "feature").count() == 2).then_some(record)
        }).expect("the producer wrote two outcomes for the packed points");
        assert_eq!(packed.staged_blocks.len(), 1);
        let callers = temporalstore_rust::shared_store::shared_wal_carriers(
            &packed.outcomes, &packed.staged_blocks,
        );
        assert_eq!(callers.iter().filter(|carrier| **carrier == Some(0)).count(), 2);
        assert_eq!(
            gather_result_blocks(&source, &packed.outcomes, packed.staged_blocks.clone()).unwrap(),
            packed.staged_blocks,
        );
        let object_store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        for (label, mode) in [
            ("object", SharedStoreWalAppendMode::PerKeyObject),
            ("blob", SharedStoreWalAppendMode::ProtobufAppendBlob),
        ] {
            let replicator = SharedStoreReplicator::new(label, Arc::clone(&object_store))
                .with_wal_append_mode(mode);
            rt.block_on(replicator.publish_wal_entry(SharedStoreWalEntry {
                shard_id: 1, wal_index: 1, command: None,
                outcomes: packed.outcomes.clone(), staged_blocks: packed.staged_blocks.clone(),
            })).unwrap();
            let follower = test_engine(dir.path(), label);
            follower.load_shard(1);
            let report = rt.block_on(replicator.replay_wal(1, 0, &follower)).unwrap();
            assert_eq!(report.applied, 1);
            let result = follower.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::FeatureQuery { key: "features".into(), start_ms: 0, end_ms: 21, count: None },
            });
            assert_eq!(result.response, CommandResponse::FeaturePoints { points: points.clone() });
        }

        let foreign = source.block_store().append(b"missing elsewhere").unwrap();
        let recipient = test_engine(dir.path(), "recipient");
        let deletion = WalOutcomeItem {
            kind: "record".into(), object_key: "old".into(), element_name: None,
            object_id: 1, routing_bucket: 1, address: None, value: None,
            ttl: None, deleted: true, meta: true,
        };
        let addressed = WalOutcomeItem {
            kind: "string".into(), object_key: "missing".into(), object_id: 2,
            address: Some(foreign), deleted: false, meta: false, ..deletion.clone()
        };
        assert!(gather_result_blocks(&recipient, &[deletion.clone()], Vec::new()).unwrap().is_empty());
        assert!(gather_result_blocks(&recipient, &[deletion, addressed], Vec::new()).is_err());
    }
    /// The reason is free text carrying paths and endpoint URLs, so it reaches this label with
    /// quotes and backslashes in it. An unescaped one produces a line Prometheus rejects, which
    /// takes down the WHOLE scrape rather than this one series -- strictly worse than publishing
    /// nothing at all, which is why this is asserted rather than assumed.
    #[test]
    fn storage_backend_reason_is_escaped_for_a_prometheus_label() {
        let mut out = String::new();
        // Raw strings on both sides: exactly one level of escaping to reason about. The input is
        // what the engine would hand over -- a reason containing a quote AND a backslash.
        let reason = r#"auto: probe of "http://s\x" failed, degraded"#;
        append_storage_backend_metric(
            &mut out,
            &temporalstore_rust::StorageBackend::RaftReplication,
            reason,
        );
        let info = out
            .lines()
            .find(|line| line.starts_with("temporalstore_storage_backend_info{"))
            .expect("no info series emitted");
        assert!(info.contains(r#"backend="raft""#), "{info}");
        // Both arrive escaped, so the line stays parseable: " becomes \" and \ becomes \\.
        assert!(info.contains(r#"\"http://s\\x\""#), "{info}");
        // Exactly one closing brace before the value: proof the value did not terminate early.
        assert_eq!(1, info.matches("} 1").count(), "{info}");
    }

    /// The outcome series must keep its shape: the dashboards and the gateway probe both read it,
    /// and adding a second series next to it is exactly how the first one gets broken.
    #[test]
    fn the_outcome_series_is_unchanged_by_the_reason_series() {
        let mut out = String::new();
        append_storage_backend_metric(
            &mut out,
            &temporalstore_rust::StorageBackend::RaftReplication,
            "auto: nothing shared is reachable",
        );
        assert!(out.contains("temporalstore_storage_backend{backend=\"raft\",replication=\"raft\"} 1"));
    }

    use std::net::TcpListener;
    use std::path::Path;
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    use tempfile::tempdir;
    use temporalstore_rust::http::{get_json_with_options, serve, HttpRequestOptions};
    use temporalstore_rust::ingestion::{IngestionBatchReport, IngestionRecord, IngestionSource};
    use temporalstore_rust::types::{Command, CommandResponse};
    use temporalstore_rust::{
        BatchExecuteResponse, DataNodeTaskKind, DataNodeTaskStatus, LoadShardResponse,
        ProductionReadinessReport, UnloadShardResponse,
    };

    use super::*;

    const TEST_CACHE_BYTES: usize = 1024;

    #[test]
    fn blob_control_limits_reject_oversized_headers() {
        for (method, path, expected) in [
            ("POST", "/lmcache_blob_inventory", 1024),
            ("POST", "/batch_probe_blobs", 64 * 1024),
            ("GET", "/batch_write_blobs", 0),
            ("POST", "/batch_write_blobs", 4 + 64 * 1024 + 512 * 1024 * 1024),
        ] {
            let limit = blob_control_body_limit(method, path).unwrap();
            assert_eq!(limit, expected);
            assert!(blob_control_body_limit(method, path).is_some_and(|limit| expected + 1 > limit));
            assert!(!blob_control_body_limit(method, path).is_some_and(|limit| expected > limit));
        }
        assert_eq!(blob_control_body_limit("PUT", "/blob/large"), None);
        assert_eq!(blob_control_body_limit("POST", "/execute"), None);
    }

    #[test]
    fn shared_blob_buffer_does_not_publish_a_short_replacement() {
        let work = tempdir().unwrap();
        let path = work.path().join("payload");
        std::fs::write(&path, b"old-value").unwrap();
        let mut input = std::io::Cursor::new(b"short");
        let mut buffer = [0; 2];
        let error = replace_blob_with_buffer(&path, 8, &mut buffer, |out| input.read(out)).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
        assert_eq!(std::fs::read(&path).unwrap(), b"old-value");
    }

    #[test]
    fn shared_blob_buffer_publishes_exact_nonempty_and_empty_values() {
        let work = tempdir().unwrap();
        let mut buffer = [0; 2];
        for (name, bytes) in [("first", b"first-value".as_slice()), ("empty", b"".as_slice())] {
            let path = work.path().join(name);
            let mut input = std::io::Cursor::new(bytes);
            let report = replace_blob_with_buffer(&path, bytes.len(), &mut buffer, |out| input.read(out)).unwrap();
            assert_eq!(report.0, bytes.len() as u64);
            assert_eq!(report.1, bytes.len() as u64);
            assert!(report.2 >= 1);
            assert_eq!(std::fs::read(path).unwrap(), bytes);
        }
    }

    #[test]
    fn blob_batch_read_distinguishes_local_hits_misses_and_invalid_lengths() {
        let work = tempdir().unwrap();
        std::fs::write(work.path().join("valid"), b"data").unwrap();
        std::fs::write(work.path().join("empty"), b"").unwrap();
        let store = FileObjectStore::new(work.path().to_path_buf());
        for (key, length, expected) in [
            ("valid", 4, 1),
            ("empty", 0, 1),
            ("missing", 4, 0),
            ("valid", 3, 2),
            ("../outside", 4, 2),
            ("", 4, 2),
        ] {
            let (status, file) = open_blob_for_batch(
                &store,
                &BlobBatchReadItem {
                    key: key.to_string(),
                    length,
                },
            );
            assert_eq!((status, file.is_some()), (expected, expected == 1), "{key}");
        }
    }

    #[test]
    fn a_blob_replacement_requires_every_declared_byte_before_publishing() {
        let work = tempdir().unwrap();
        let key = work.path().join("nested").join("cache");
        std::fs::create_dir_all(key.parent().unwrap()).unwrap();
        std::fs::write(&key, b"old").unwrap();
        let mut short = &b"part"[..];
        let error = replace_blob_from_body(&key, 5, 3, |buffer| short.read(buffer)).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
        assert_eq!(std::fs::read(&key).unwrap(), b"old");
        assert_eq!(std::fs::read_dir(key.parent().unwrap()).unwrap().count(), 1);

        let mut complete = &b"complete"[..];
        assert_eq!(
            replace_blob_from_body(&key, 8, 3, |buffer| complete.read(buffer)).unwrap(),
            (8, 8, 3)
        );
        assert_eq!(std::fs::read(&key).unwrap(), b"complete");
        assert_eq!(
            replace_blob_from_body(&key, 0, 3, |_| panic!("an empty body needs no read")).unwrap(),
            (0, 0, 1)
        );
        assert!(std::fs::read(&key).unwrap().is_empty());
    }

    #[test]
    fn blob_batch_delete_returns_status_in_key_order_and_preserves_invalid_paths() {
        let work = tempdir().unwrap();
        let root = work.path().join("blobs");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("valid"), b"blob").unwrap();
        std::fs::write(work.path().join("outside"), b"keep").unwrap();
        let store = FileObjectStore::new(root.clone());
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();

        let oversized = serde_json::to_vec(
            &serde_json::json!({"keys": vec!["valid"; MAX_BLOB_DELETE_BATCH_KEYS + 1]}),
        )
        .unwrap();
        assert_eq!(400, handle_blob_batch_delete(&oversized, &store, None, &runtime).0);
        assert!(root.join("valid").is_file());

        let request = br#"{"keys":["valid","missing","../outside","","valid"]}"#;
        let (status, reply) = handle_blob_batch_delete(request, &store, None, &runtime);
        assert_eq!(200, status);
        let reply: serde_json::Value = serde_json::from_slice(&reply).unwrap();
        assert_eq!(
            reply["deleted"],
            serde_json::json!([true, true, false, false, true])
        );
        assert!(!root.join("valid").exists());
        assert!(work.path().join("outside").is_file());
    }

    #[test]
    fn control_state_set_and_get_is_a_replicated_write_not_a_local_read() {
        // Regression: a mutating command must never be classified as a raft *read*. Reads are
        // served locally via read_via_server_raft (execute_via_server_raft), which skips the raft
        // log; only non-reads are proposed + replicated. ControlStateSetAndGet MUTATES (adds
        // `amount` to the series and persists a control-state block) and the engine's
        // is_write_command treats it as a write -- matching how the
        // control-state SETANDGET family is registered as a write. Classifying it as a read applied the mutation
        // only on the leader and dropped it from the raft log, so followers diverged and the
        // write was lost on failover. It must fall through to `propose`.
        let mutating = Command::ControlStateSetAndGet {
            family: temporalstore_rust::types::ControlStateFamily::Distinct,
            key: "k".to_string(),
            timestamp_ms: 10,
            amount: 4,
            start_ms: 0,
            end_ms: 100,
            aggregator: "sum".to_string(),
        };
        assert!(
            !is_raft_read_command(&mutating),
            "ControlStateSetAndGet mutates; it must be proposed to raft, not served as a local read"
        );

        // Same for the options variant (it also mutates + persists).
        let mutating_with_options = Command::ControlStateSetAndGetWithOptions {
            family: temporalstore_rust::types::ControlStateFamily::Distinct,
            key: "k".to_string(),
            timestamp_ms: 10,
            amount: 4,
            start_ms: 0,
            end_ms: 100,
            aggregator: "sum".to_string(),
            precision_ms: None,
            ttl_ms: None,
            uuid: None,
        };
        assert!(
            !is_raft_read_command(&mutating_with_options),
            "ControlStateSetAndGetWithOptions mutates; it must be proposed to raft, not a local read"
        );

        // Contrast: a genuine read-only ControlState command must remain locally servable.
        let read_only = Command::ControlStateQuery {
            key: "k".to_string(),
            start_ms: 0,
            end_ms: 100,
            aggregator: "sum".to_string(),
            precision_ms: None,
            with_detail: false,
        };
        assert!(
            is_raft_read_command(&read_only),
            "ControlStateQuery is read-only and must remain locally servable"
        );
    }


    /// THE `/load` RESTORE PATH ANSWERS A HOLE WITH A FAILURE, NOT A WARNING.
    ///
    /// This is the call site, not the check. `replay_wal` refusing is tested in `shared_store`;
    /// what is tested here is that the refusal reaches a caller instead of being logged and
    /// dropped. It used to be dropped: the whole function returned `()`, every error went to
    /// `warn!`, and `/load` answered the reassignment that triggered it with `ok`. A control
    /// plane told the shard is present routes reads to it.
    ///
    /// The status code is asserted by NAME. "Some status came back" is also what a failure for an
    /// unrelated reason looks like, and this site deliberately leaves every other replay error on
    /// the warning path it was already on.
    #[test]
    fn an_unbound_shared_wal_address_cannot_open_the_shard_for_serving() {
        use temporalstore_rust::shared_store::SharedStoreWalAppendMode;
        use temporalstore_rust::wal::{StagedBlock, WalOutcomeItem};

        for mode in [SharedStoreWalAppendMode::PerKeyObject, SharedStoreWalAppendMode::ProtobufAppendBlob] {
            let dir = tempdir().unwrap();
            let source = test_engine(dir.path(), "source");
            let engine = test_engine(dir.path(), "follower");
            let foreign = source.block_store().append(b"right").unwrap();
            let local = engine.block_store().append(b"wrong").unwrap();
            assert_eq!(foreign.address_word(), local.address_word());
            assert_eq!(engine.block_store().read(&foreign).unwrap(), b"wrong");
            let rt = Arc::new(tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1).enable_all().build().unwrap());
            let object_store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
            let invalid = Arc::new(SharedStoreReplicator::new("invalid", object_store.clone())
                .with_wal_append_mode(mode));
            let mut frame = SharedStoreWalEntry {
                shard_id: 1,
                wal_index: 1,
                command: None,
                outcomes: vec![WalOutcomeItem {
                    kind: "string".into(), object_key: "key".into(), element_name: None,
                    object_id: 1, routing_bucket: 1, address: Some(foreign),
                    value: None, ttl: None, deleted: false, meta: false,
                }],
                staged_blocks: Vec::new(),
            };
            rt.block_on(invalid.publish_wal_entry(frame.clone())).unwrap();
            let runtime = DataNodeRuntime::new(
                engine.clone(), DataNodeRuntimeOptions::default(),
            );
            let query = || ExecuteRequest { shard_id: 1, command: Command::StringGet { key: "key".into() } };
            let response = runtime.load_shard_with_shared_tail(startup_load_shard_request(1, 1), || {
                assert!(!engine.execute(query()).status.ok);
                recover_shared_wal_tail(&Some(invalid), &rt, &engine, 1, 0)
            });
            assert_eq!(response.status.code, "shared_wal_unbound_address");
            assert!(!engine.execute(query()).status.ok);
            assert_eq!(engine.block_store().read(&local).unwrap(), b"wrong");
            drop(runtime);
            drop(engine);

            let engine = test_engine(dir.path(), "follower");
            assert!(!engine.execute(query()).status.ok);
            assert_eq!(engine.block_store().read(&local).unwrap(), b"wrong");
            frame.staged_blocks.push(StagedBlock {
                object_id: 1, element_name: None, bytes: b"right".to_vec(),
            });
            let valid = Arc::new(SharedStoreReplicator::new("valid", object_store)
                .with_wal_append_mode(mode));
            rt.block_on(valid.publish_wal_entry(frame)).unwrap();
            let runtime = DataNodeRuntime::new(
                engine.clone(), DataNodeRuntimeOptions::default(),
            );
            let response = runtime.load_shard_with_shared_tail(startup_load_shard_request(1, 1), || {
                recover_shared_wal_tail(&Some(Arc::clone(&valid)), &rt, &engine, 1, 0)
            });
            assert!(response.status.ok, "{:?}", response.status);
            assert_eq!(engine.execute(query()).response,
                CommandResponse::Bytes { value: Some(b"right".to_vec()) });
            assert!(engine.execute_durable(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: "local-next".into(), value: b"durable".to_vec() },
            }).status.ok);
            assert!(engine.write_ahead_log_store().stats(1).last_sequence > 0);
            drop(runtime);
            drop(engine);
            let engine = test_engine(dir.path(), "follower");
            let runtime = DataNodeRuntime::new(engine.clone(), DataNodeRuntimeOptions::default());
            assert!(load_with_shared_storage(
                &runtime, &Some(valid), &rt, &engine, startup_load_shard_request(1, 1),
            ).status.ok);
            assert_eq!(engine.execute(query()).response,
                CommandResponse::Bytes { value: Some(b"right".to_vec()) });
            assert_eq!(engine.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringGet { key: "local-next".into() },
            }).response, CommandResponse::Bytes { value: Some(b"durable".to_vec()) });
        }
    }

    fn full_range_checkpoint_load_request() -> LoadShardRequest {
        let mut request = startup_load_shard_request(1, 1);
        request.start_routing_bucket = 0;
        request.end_routing_bucket = u32::MAX;
        request
    }

    #[test]
    fn restored_file_checkpoint_republishes_in_the_same_shared_wal_sequence_space() {
        use temporalstore_rust::shared_store::SharedStoreWalAppendMode;
        for mode in [SharedStoreWalAppendMode::PerKeyObject, SharedStoreWalAppendMode::ProtobufAppendBlob] {
            let dir = tempdir().unwrap();
            let rt = Arc::new(tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1).enable_all().build().unwrap());
            let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
            let shared = Arc::new(SharedStoreReplicator::new("two-hop", store.clone()).with_wal_append_mode(mode));
            let replicator = Some(Arc::clone(&shared));
            let source = test_engine(dir.path(), "source");
            source.load_shard(1);
            let push = |value: u8| Command::ListPush { key: "list".into(), member: vec![value], left: false };
            let apply = |engine: &TemporalEngine, value| {
                assert!(engine.execute_durable(ExecuteRequest { shard_id: 1, command: push(value) }).status.ok);
            };
            let length = |engine: &TemporalEngine| engine.execute(ExecuteRequest {
                shard_id: 1, command: Command::ListLen { key: "list".into() },
            }).response;
            for index in 1..=3_u64 {
                apply(&source, index as u8);
                rt.block_on(shared.publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1, wal_index: index, command: Some(push(index as u8)),
                    outcomes: Vec::new(), staged_blocks: Vec::new(),
                })).unwrap();
            }
            let first = publish_shard_checkpoint(&replicator, &rt, &source, 1);
            assert!(first.status.ok, "{:?}", first.status);
            assert_eq!(first.checkpoint_wal_index, 3);

            let receiver = test_engine(dir.path(), "receiver");
            let runtime = DataNodeRuntime::new(receiver.clone(), DataNodeRuntimeOptions::default());
            let request = || full_range_checkpoint_load_request();
            let response = load_with_shared_storage(&runtime, &replicator, &rt, &receiver, request());
            assert!(response.status.ok, "{:?}", response.status);
            assert_eq!(length(&receiver), CommandResponse::Integer { value: 3 });
            apply(&receiver, 4);
            assert_eq!(receiver.write_ahead_log_store().stats(1).last_sequence, 1);
            let fetches = receiver.block_store().stats().shared_slab_fetches;
            // A corrupt lazy dependency cannot authorize a new checkpoint or
            // consume the tail. Repairing the source must permit a fresh capture.
            let first = rt.block_on(shared.newest_checkpoint(1)).unwrap().unwrap();
            let slab = store.object_path(&first.block_slabs[0].key).unwrap();
            let original = std::fs::read(&slab).unwrap();
            std::fs::write(&slab, b"corrupt checkpoint slab").unwrap();
            assert!(rt.block_on(shared.publish_file_checkpoint(
                1, &receiver, &receiver.block_store(), |_| panic!("tail before verified slab"),
            )).is_err());
            assert_eq!(rt.block_on(shared.newest_checkpoint(1)).unwrap().unwrap().checkpoint_id, first.checkpoint_id);
            std::fs::write(&slab, original).unwrap();
            let second = rt.block_on(shared.publish_file_checkpoint(
                1, &receiver, &receiver.block_store(), |local_frontier| {
                    assert_eq!(local_frontier, 1);
                    apply(&receiver, 5);
                    let uncovered = collect_uncovered_file_wal(&receiver, 1, local_frontier)?;
                    assert_eq!(uncovered.iter().map(|entry| entry.wal_index).collect::<Vec<_>>(), [2]);
                    Ok(uncovered)
                },
            )).unwrap();
            assert!(receiver.block_store().stats().shared_slab_fetches > fetches,
                "publication must exercise its lazy checkpoint dependency");
            assert_eq!(second.checkpoint_wal_index, 4, "checkpoint uses the shared stream's sequence");

            let third = test_engine(dir.path(), "third");
            let runtime = DataNodeRuntime::new(third.clone(), DataNodeRuntimeOptions::default());
            let response = load_with_shared_storage(&runtime, &replicator, &rt, &third, request());
            assert!(response.status.ok, "{:?}", response.status);
            assert_eq!(length(&third), CommandResponse::Integer { value: 5 });
            let result = third.execute(ExecuteRequest {
                shard_id: 1, command: Command::ListRange { key: "list".into(), start: 0, stop: -1 },
            });
            assert_eq!(result.response, CommandResponse::Members { members: (1..=5).map(|value| vec![value]).collect() });
        }
    }

    #[test]
    fn file_restore_does_not_use_an_inherited_dump_as_the_local_replay_base() {
        use temporalstore_rust::shared_store::SharedStoreWalAppendMode;
        for mode in [SharedStoreWalAppendMode::PerKeyObject, SharedStoreWalAppendMode::ProtobufAppendBlob] {
            let dir = tempdir().unwrap();
            let source = test_engine(dir.path(), "source");
            source.load_shard(1);
            let put = |value: &[u8]| ExecuteRequest {
                shard_id: 1, command: Command::StringSet { key: "key".into(), value: value.to_vec() },
            };
            assert!(source.execute_durable(put(b"old dump")).status.ok);
            let dump = source.create_bucket_dump_manifest(1, Vec::new()).unwrap();
            assert!(dump.wal_sequence > 0);
            assert!(source.execute_durable(put(b"new checkpoint")).status.ok);
            let rt = Arc::new(tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1).enable_all().build().unwrap());
            let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
            let replicator = Some(Arc::new(SharedStoreReplicator::new("inherited", store)
                .with_wal_append_mode(mode)));
            let checkpoint = publish_shard_checkpoint(&replicator, &rt, &source, 1);
            assert!(checkpoint.status.ok, "{:?}", checkpoint.status);
            assert!(checkpoint.checkpoint_wal_index > dump.wal_sequence);
            let receiver = test_engine(dir.path(), "receiver");
            let runtime = DataNodeRuntime::new(receiver.clone(), DataNodeRuntimeOptions::default());
            let request = || full_range_checkpoint_load_request();
            let read = || ExecuteRequest { shard_id: 1, command: Command::StringGet { key: "key".into() } };
            let response = load_with_shared_storage(&runtime, &replicator, &rt, &receiver, request());
            assert!(response.status.ok, "{:?}", response.status);
            assert_eq!(receiver.execute(read()).response,
                CommandResponse::Bytes { value: Some(b"new checkpoint".to_vec()) });
            let coverage = receiver.storage_wal_reclaim_plan(1, [], []);
            assert!(coverage.covered_bucket_count > 0);
            assert!(coverage.missing_bucket_generations.is_empty(), "{coverage:?}");
            let planned = receiver.storage_lifecycle_plan(temporalstore_rust::StorageLifecycleRequest {
                shard_id: 1, max_dump_buckets_per_round: 8, ..Default::default()
            });
            assert!(planned.selected_dump_buckets.is_empty(), "{planned:?}");
            assert!(receiver.list_bucket_dump_manifests(1).is_empty(),
                "the verified restored image covers its own generation without another Dump");
            assert!(receiver.execute_durable(put(b"receiver WAL one")).status.ok);
            assert_eq!(receiver.write_ahead_log_store().stats(1).last_sequence, 1,
                "the new local WAL must use its own sequence space");
            drop(runtime);
            drop(receiver);
            let receiver = test_engine(dir.path(), "receiver");
            let runtime = DataNodeRuntime::new(receiver.clone(), DataNodeRuntimeOptions::default());
            let response = load_with_shared_storage(&runtime, &replicator, &rt, &receiver, request());
            assert!(response.status.ok, "{:?}", response.status);
            assert_eq!(receiver.execute(read()).response,
                CommandResponse::Bytes { value: Some(b"receiver WAL one".to_vec()) });
        }
    }

    #[test]
    fn wal_only_shared_restore_does_not_duplicate_non_idempotent_commands_after_reopen() {
        use temporalstore_rust::shared_store::SharedStoreWalAppendMode;
        for mode in [SharedStoreWalAppendMode::PerKeyObject, SharedStoreWalAppendMode::ProtobufAppendBlob] {
            let dir = tempdir().unwrap();
            let rt = Arc::new(tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1).enable_all().build().unwrap());
            let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
            let replicator = Arc::new(SharedStoreReplicator::new("wal-only", store).with_wal_append_mode(mode));
            rt.block_on(replicator.publish_wal_entry(SharedStoreWalEntry {
                shard_id: 1, wal_index: 1, command: Some(Command::ListPush {
                    key: "list".into(), member: b"only".to_vec(), left: false,
                }),
                outcomes: Vec::new(), staged_blocks: Vec::new(),
            })).unwrap();
            for _ in 0..3 {
                let follower = test_engine(dir.path(), "recipient");
                let runtime = DataNodeRuntime::new(follower.clone(), DataNodeRuntimeOptions::default());
                let response = load_with_shared_storage(
                    &runtime, &Some(Arc::clone(&replicator)), &rt, &follower,
                    startup_load_shard_request(1, 1),
                );
                assert!(response.status.ok, "{:?}", response.status);
                let answer = follower.execute(ExecuteRequest {
                    shard_id: 1, command: Command::ListLen { key: "list".into() },
                });
                assert_eq!(answer.response, CommandResponse::Integer { value: 1 });
            }

            // Reuse the receiver with an unrelated WAL namespace. Without a
            // verified replacement checkpoint, its local image cannot be a base.
            let other = Arc::new(SharedStoreReplicator::new(
                "unrelated", Arc::new(FileObjectStore::new(dir.path().join("other-objects"))),
            ).with_wal_append_mode(mode));
            let follower = test_engine(dir.path(), "recipient");
            let runtime = DataNodeRuntime::new(follower.clone(), DataNodeRuntimeOptions::default());
            let response = load_with_shared_storage(
                &runtime, &Some(other), &rt, &follower, startup_load_shard_request(1, 1),
            );
            assert_eq!(response.status.code, "shared_wal_source_mismatch");
        }
    }

    #[test]
    fn shared_load_retry_rejects_unfinished_tail_after_a_durable_command_prefix() {
        use temporalstore_rust::shared_store::SharedStoreWalAppendMode;
        use temporalstore_rust::wal::WalOutcomeItem;

        for mode in [SharedStoreWalAppendMode::PerKeyObject, SharedStoreWalAppendMode::ProtobufAppendBlob] {
            let dir = tempdir().unwrap();
            let rt = Arc::new(tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1).enable_all().build().unwrap());
            let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
            let replicator = Some(Arc::new(SharedStoreReplicator::new("restart", store)
                .with_wal_append_mode(mode)));
            let publisher = replicator.as_ref().unwrap();
            let remote = test_engine(dir.path(), "producer").block_store().append(b"remote").unwrap();
            let follower = test_engine(dir.path(), "recipient");
            let colliding = follower.block_store().append(b"local!").unwrap();
            assert_eq!(remote.address_word(), colliding.address_word());
            // The publisher's normal replay window is 256. Complete one whole
            // window before the subsequent refusal, so this covers late failure.
            for wal_index in 1..=256 {
                rt.block_on(publisher.publish_wal_entry(SharedStoreWalEntry {
                    shard_id: 1, wal_index, command: Some(Command::StringSet {
                        key: "prefix".into(), value: wal_index.to_le_bytes().to_vec(),
                    }),
                    outcomes: Vec::new(), staged_blocks: Vec::new(),
                })).unwrap();
            }
            rt.block_on(publisher.publish_wal_entry(SharedStoreWalEntry {
                shard_id: 1, wal_index: 257, command: None,
                outcomes: vec![WalOutcomeItem {
                    kind: "string".into(), object_key: "unbound".into(), element_name: None,
                    object_id: 1, routing_bucket: 1, address: Some(remote), value: None,
                    ttl: None, deleted: false, meta: false,
                }],
                staged_blocks: Vec::new(),
            })).unwrap();
            let runtime = DataNodeRuntime::new(follower.clone(), DataNodeRuntimeOptions::default());
            let response = load_with_shared_storage(
                &runtime, &replicator, &rt, &follower, startup_load_shard_request(1, 1),
            );
            assert_eq!(response.status.code, "shared_wal_unbound_address");
            assert_eq!(follower.write_ahead_log_store().stats(1).last_sequence, 0,
                "an unfinished shared restore cannot leave a locally serving WAL");
            let query = || ExecuteRequest { shard_id: 1, command: Command::StringGet { key: "prefix".into() } };
            assert!(!follower.execute(query()).status.ok);
            drop(runtime);
            drop(follower);

            let reopened = test_engine(dir.path(), "recipient");
            assert_eq!(reopened.write_ahead_log_store().stats(1).last_sequence, 0);
            let runtime = DataNodeRuntime::new(reopened.clone(), DataNodeRuntimeOptions::default());
            let retry = load_with_shared_storage(
                &runtime, &replicator, &rt, &reopened, startup_load_shard_request(1, 1),
            );
            assert_eq!(retry.status.code, "shared_wal_unbound_address", "retry served a partial shard");
            assert!(!reopened.execute(query()).status.ok);
        }
    }

    #[test]
    fn file_checkpoint_frontier_preserves_a_concurrent_durable_tail() {
        use temporalstore_rust::shared_store::SharedStoreWalAppendMode;
        for mode in [SharedStoreWalAppendMode::PerKeyObject, SharedStoreWalAppendMode::ProtobufAppendBlob] {
            let dir = tempdir().unwrap();
            let source = test_engine(dir.path(), "source");
            source.load_shard(1);
            assert!(source.execute_durable(ExecuteRequest {
                shard_id: 1, command: Command::StringSet { key: "base".into(), value: b"base".to_vec() },
            }).status.ok);
            let baseline = source.write_ahead_log_store().stats(1).last_sequence;
            assert!(baseline > 0);
            let rt = Arc::new(tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1).enable_all().build().unwrap());
            let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
            let shared = Arc::new(SharedStoreReplicator::new("frontier", store).with_wal_append_mode(mode));
            let manifest = rt.block_on(shared.publish_file_checkpoint(
                1, &source, &source.block_store(), |frontier| {
                    assert_eq!(frontier, baseline);
                    assert!(source.execute_durable(ExecuteRequest {
                        shard_id: 1, command: Command::StringSet { key: "tail".into(), value: b"tail".to_vec() },
                    }).status.ok);
                    let tail = collect_uncovered_file_wal(&source, 1, frontier)?;
                    assert_eq!(tail.iter().map(|entry| entry.wal_index).collect::<Vec<_>>(), [baseline + 1]);
                    Ok(tail)
                },
            )).unwrap();
            assert_eq!(manifest.checkpoint_wal_index, baseline);
            let follower = test_engine(dir.path(), "follower");
            let runtime = DataNodeRuntime::new(follower.clone(), DataNodeRuntimeOptions::default());
            let response = load_with_shared_storage(
                &runtime, &Some(shared), &rt, &follower, full_range_checkpoint_load_request(),
            );
            assert!(response.status.ok, "{:?}", response.status);
            for key in ["base", "tail"] {
                let answer = follower.execute(ExecuteRequest {
                    shard_id: 1, command: Command::StringGet { key: key.into() },
                });
                assert_eq!(answer.response, CommandResponse::Bytes { value: Some(key.as_bytes().to_vec()) });
            }
        }
    }

    #[test]
    fn shared_checkpoint_publishes_after_compaction_retires_a_historical_address() {
        use temporalstore_rust::shared_store::SharedStoreWalAppendMode;
        use temporalstore_rust::wal::{decode_wal_line, WalOutcomeItem};

        for mode in [SharedStoreWalAppendMode::PerKeyObject, SharedStoreWalAppendMode::ProtobufAppendBlob] {
            let dir = tempdir().unwrap();
            let source = test_engine(dir.path(), "source");
            let old = source.block_store().append(b"obsolete").unwrap();
            source.block_store().roll_slab().unwrap();
            let (record, _) = source.write_ahead_log_store().append_with_outcomes(
                1, Command::StringSet { key: "key".into(), value: b"obsolete".to_vec() }, true, Vec::new(),
                vec![WalOutcomeItem {
                    kind: "string".into(), object_key: "key".into(), element_name: None,
                    object_id: 1, routing_bucket: 1, address: Some(old.clone()), value: None,
                    ttl: None, deleted: false, meta: false,
                }],
            ).unwrap();
            source.load_shard(1);
            let query = || ExecuteRequest { shard_id: 1, command: Command::StringGet { key: "key".into() } };
            assert_eq!(source.execute(query()).response, CommandResponse::Bytes { value: Some(b"obsolete".to_vec()) });
            assert!(source.execute_durable(ExecuteRequest {
                shard_id: 1, command: Command::StringSet { key: "key".into(), value: b"current".to_vec() },
            }).status.ok);
            source.materialize_synthetic_blocks(1);
            source.compact_shard_blocks(1).unwrap();
            source.flush_shard_index(1);
            let old_slab = old.block_slab_id();
            source.block_store().gc_slabs_before_with_live_refs(old_slab + 1, []).unwrap();
            assert!(!source.block_store().slab_ids().unwrap().contains(&old_slab));
            drop(source);
            let source = test_engine(dir.path(), "source");
            source.load_shard(1);
            assert!(source.block_store().read(&old).is_err(), "fixture did not retire the old address");
            assert_eq!(source.execute(query()).response, CommandResponse::Bytes { value: Some(b"current".to_vec()) });
            assert!(source.write_ahead_log_store().scan(1, 0, u64::MAX, u64::MAX).unwrap()
                .iter().any(|(_, line)| {
                    let old = decode_wal_line(line).unwrap();
                    old.sequence == record.sequence && old.staged_blocks.is_empty()
                }), "fixture lost the historical address-only WAL before publication");

            let rt = Arc::new(tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1).enable_all().build().unwrap());
            let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
            let replicator = Some(Arc::new(SharedStoreReplicator::new("compact", store)
                .with_wal_append_mode(mode)));
            let published = publish_shard_checkpoint(&replicator, &rt, &source, 1);
            assert!(published.status.ok, "{}", published.status.message);
            assert!(published.checkpoint_id.is_some());
            assert!(published.checkpoint_wal_index > record.sequence);
            let follower = test_engine(dir.path(), "destination");
            let runtime = DataNodeRuntime::new(follower.clone(), DataNodeRuntimeOptions::default());
            let response = load_with_shared_storage(
                &runtime, &replicator, &rt, &follower, full_range_checkpoint_load_request(),
            );
            assert!(response.status.ok, "{:?}", response.status);
            assert_eq!(follower.execute(query()).response, CommandResponse::Bytes { value: Some(b"current".to_vec()) });
        }
    }

    #[test]
    fn a_hole_in_the_shared_log_makes_the_load_restore_path_refuse() {
        let dir = tempdir().unwrap();
        let engine = test_engine(dir.path(), "follower");
        engine.load_shard(1);

        let store = Arc::new(FileObjectStore::new(dir.path().join("objects")));
        // PER-KEY LAYOUT, on purpose. The default is one append blob, which has no object per WAL
        // index, so a hole in the MIDDLE of the log cannot be made by deleting one -- this fixture
        // named a key the default layout never wrote, and the test was red for that reason alone.
        let replicator = Arc::new(
            SharedStoreReplicator::new("cluster-a", store.clone()).with_wal_append_mode(
                temporalstore_rust::shared_store::SharedStoreWalAppendMode::PerKeyObject,
            ),
        );
        let rt = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap(),
        );

        for wal_index in 1..=4u64 {
            rt.block_on(replicator.publish_wal_entry(SharedStoreWalEntry {
                shard_id: 1,
                wal_index,
                command: Some(Command::StringSet {
                    key: format!("k{wal_index}"),
                    value: vec![wal_index as u8],
                }),
                staged_blocks: Vec::new(),
                outcomes: Vec::new(),
            }))
            .unwrap();
        }

        let prefix = "cluster-a/shards/1/shared/wal/";
        let doomed = format!("{prefix}wal_00000000000000000002.protobuf.blob");

        // REGIME: the key names a real object, so the deletion below is not a no-op.
        assert!(
            rt.block_on(store.list(prefix))
                .unwrap()
                .iter()
                .any(|key| key == &doomed),
            "the fixture's key does not name a published object"
        );
        rt.block_on(store.delete(&doomed)).unwrap();

        // REGIME: and the hole is in the MIDDLE -- its neighbours are both still there, named.
        let after = rt.block_on(store.list(prefix)).unwrap();
        assert!(
            !after.iter().any(|key| key == &doomed),
            "the object is still present, so there is no hole here to refuse"
        );
        assert!(
            after
                .iter()
                .any(|key| key.ends_with("wal_00000000000000000001.protobuf.blob")),
            "the entry below the hole went too, so this is a collected prefix"
        );
        assert!(
            after
                .iter()
                .any(|key| key.ends_with("wal_00000000000000000003.protobuf.blob")),
            "the entry above the hole went too, so the log is merely short"
        );

        // CONCLUSION: the response the `/load` handler would return carries the refusal. The
        // response is what is asserted, not a status handed back for someone to install -- that
        // shape was planted by deleting the install and nothing failed.
        let load_response = LoadShardResponse {
            status: recover_shared_wal_tail(&Some(replicator), &rt, &engine, 1, 0).unwrap_err(),
        };
        assert!(
            !load_response.status.ok,
            "the /load restore path reported success over a hole in the shared log: {:?}",
            load_response.status
        );
        assert_eq!(
            load_response.status.code, "shared_wal_replay_hole",
            "the refusal does not name the hole: {:?}",
            load_response.status
        );
    }

    fn test_engine(root: &Path, role: &str) -> TemporalEngine {
        test_engine_with_cache(root, role, TEST_CACHE_BYTES)
    }

    fn test_engine_with_cache(root: &Path, role: &str, cache_bytes: usize) -> TemporalEngine {
        TemporalEngine::with_local_dirs(
            cache_bytes,
            root.join(format!("{role}-cache")),
            root.join(format!("{role}-blocks")),
            root.join(format!("{role}-index")),
        )
    }

    // shared-corpus: storage_manager_metrics_admin_phase_reports
    #[test]
    fn storage_manager_cycle_prometheus_exposes_phase_and_pressure_metrics() {
        let dir = tempdir().unwrap();
        let engine = test_engine(dir.path(), "engine");
        engine.load_shard(73);
        let write = engine.execute(ExecuteRequest {
            shard_id: 73,
            command: Command::StringSet {
                key: "storage-manager:metrics".to_string(),
                value: b"phase-pressure".to_vec(),
            },
        });
        assert!(write.status.ok, "{write:?}");

        let report = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
            shard_id: 73,
            max_dump_buckets_per_round: 4,
            warm_cache: true,
            ..StorageManagerCycleRequest::default()
        });
        assert!(report.completed, "{report:?}");

        let mut metrics = String::new();
        append_storage_manager_cycle_metrics(&mut metrics, &report);
        assert!(metrics.contains("# TYPE temporalstore_storage_manager_pressure gauge"));
        assert!(metrics.contains(
            "temporalstore_storage_manager_pressure{shard_id=\"73\",signal=\"dirty_slots\"}"
        ));
        assert!(metrics.contains(
            "temporalstore_storage_manager_pressure{shard_id=\"73\",signal=\"wal_bytes\"}"
        ));
        assert!(metrics.contains(
            "temporalstore_storage_manager_pressure{shard_id=\"73\",signal=\"follower_cursor_retention_blockers\"}"
        ));
        assert!(metrics.contains(
            "temporalstore_storage_manager_phase_enabled{shard_id=\"73\",phase=\"prepare\"} 1"
        ));
        assert!(metrics.contains(
            "temporalstore_storage_manager_phase_work{shard_id=\"73\",phase=\"reclaim_wal\",kind=\"wal_records_removed\"}"
        ));
        assert!(metrics.contains(
            "temporalstore_storage_manager_phase_pressure{shard_id=\"73\",phase=\"evict\",kind=\"eviction_before\"}"
        ));
        assert!(metrics.contains(
            "temporalstore_storage_manager_phase_floors{shard_id=\"73\",phase=\"index_gc\",kind=\"index_log\"}"
        ));
        assert!(metrics.contains(
            "temporalstore_storage_manager_phase_bytes{shard_id=\"73\",phase=\"reclaim_page\",kind=\"reclaimed\"}"
        ));
    }

    #[test]
    fn startup_load_request_uses_readonly_secondary_env() {
        let keys = [
            "TS_SHARD_LOAD_VERSION",
            "TS_SHARD_URI",
            "TS_SHARD_START_ROUTING_SLOT",
            "TS_SHARD_END_ROUTING_SLOT",
            "TS_SHARD_READONLY",
            "TS_SERVER_READONLY",
            "TS_TABLE_NAME",
        ];
        for key in keys {
            std::env::remove_var(key);
        }
        std::env::set_var("TS_SHARD_LOAD_VERSION", "42");
        std::env::set_var("TS_SHARD_URI", "local://table/shard-31");
        std::env::set_var("TS_SHARD_START_ROUTING_SLOT", "100");
        std::env::set_var("TS_SHARD_END_ROUTING_SLOT", "199");
        std::env::set_var("TS_SHARD_READONLY", "true");
        std::env::set_var("TS_TABLE_NAME", "events");

        let request = startup_load_shard_request(31, 7);
        assert_eq!(request.shard_id, 31);
        assert_eq!(request.load_version, 42);
        assert_eq!(request.local_node_id, Some(7));
        assert_eq!(request.shard_uri, "local://table/shard-31");
        assert_eq!(request.start_routing_bucket, 100);
        assert_eq!(request.end_routing_bucket, 199);
        assert!(request.readonly);
        assert_eq!(request.table_name, "events");

        let engine_dir = tempdir().unwrap();
        let engine = test_engine(engine_dir.path(), "engine");
        assert!(engine.load_shard_with(request).status.ok);
        let write = engine.execute(ExecuteRequest {
            shard_id: 31,
            command: Command::StringSet {
                key: "readonly-startup".to_string(),
                value: b"blocked".to_vec(),
            },
        });
        assert_eq!(write.status.code, "readonly_shard");

        for key in keys {
            std::env::remove_var(key);
        }
    }

    #[test]
    fn a_data_node_follows_its_move_to_another_metadata_group() {
        let stub = |addr: String, status: Status, seen: Arc<Mutex<u32>>| {
            thread::spawn(move || {
                serve(&addr, move |request| {
                    match (request.method.as_str(), request.path.as_str()) {
                        ("GET", "/health") => json_response(200, &Status::ok()),
                        ("POST", "/servers/register") => {
                            *seen.lock().unwrap() += 1;
                            json_response(200, &AckResponse { status: status.clone() })
                        }
                        _ => json_response(404, &Status::error("not_found", "not found")),
                    }
                })
                .unwrap();
            });
        };
        let (old_addr, new_addr) = (free_local_addr(), free_local_addr());
        let (old_seen, new_seen) = (Arc::new(Mutex::new(0)), Arc::new(Mutex::new(0)));
        stub(
            old_addr.clone(),
            Status::error("moved", new_addr.clone()),
            Arc::clone(&old_seen),
        );
        stub(new_addr.clone(), Status::ok(), Arc::clone(&new_seen));
        wait_for_http(&old_addr);
        wait_for_http(&new_addr);

        let meta = DatanodeMetadata::http(&old_addr);
        let registration = RegisterServerRequest {
            grpc_addr: None,
            registered_at_ms: 0,
            numa_nodes: Vec::new(),
            server_addr: "127.0.0.1:19".to_string(),
            node_id: 1,
            location: "zone-a".to_string(),
            binary_version: "test".to_string(),
        };
        assert!(meta.register_server(&registration).unwrap().ok);
        assert!(meta.register_server(&registration).unwrap().ok);
        assert_eq!(*old_seen.lock().unwrap(), 1, "the old group is left behind");
        assert_eq!(*new_seen.lock().unwrap(), 2);
    }

    #[test]
    fn the_datanode_heartbeat_reports_when_this_process_started() {
        // The metaserver spots an in-place restart by watching this value change: it
        // anchors on the first one a server reports, then treats a different, non-zero one
        // as a restart. A constant can therefore never be a restart -- and this heartbeat
        // sent a literal 0, so the anchor was 0, it matched every time, and no datanode
        // restart was ever detected. Nothing failed; the detector simply never fired, and
        // everything downstream of its verdict (reboot conviction in the failure detector,
        // the reboot grace in the shard check) never ran either, while their own tests
        // passed because they set the flag on a fixture by hand instead of driving a
        // heartbeat. No test called this function at all.
        let engine = TemporalEngine::default();
        let runtime = DataNodeRuntime::new(
            engine.clone(),
            DataNodeRuntimeOptions {
                worker_threads: 1,
                max_queue_depth: 8,
                max_background_queue_depth: 8,
            },
        );

        let seen: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let meta_addr = free_local_addr();
        let bind_addr = meta_addr.clone();
        let seen_for_server = Arc::clone(&seen);
        thread::spawn(move || {
            serve(&bind_addr, move |request| {
                match (request.method.as_str(), request.path.as_str()) {
                    // wait_for_http below probes /health, so the stub must answer it or
                    // the test times out on its own scaffolding rather than on anything
                    // it set out to check.
                    ("GET", "/health") => json_response(200, &Status::ok()),
                    ("POST", "/servers/heartbeat") => {
                        let beat = parse_json::<ServerHeartbeatRequest>(&request.body).unwrap();
                        seen_for_server.lock().unwrap().push(beat.boot_time_ms);
                        json_response(
                            200,
                            &ServerHeartbeatResponse {
                                status: Status::ok(),
                                forbid_auto_register: false,
                                topology_version: 0,
                                server_state: String::new(),
                                cache_budgets: Vec::new(),
                            },
                        )
                    }
                    _ => json_response(404, &Status::error("not_found", "not found")),
                }
            })
            .unwrap();
        });
        wait_for_http(&meta_addr);

        let boot_time_ms = 1_723_456_789_000u64;
        let _ = send_heartbeat(
            &engine,
            &runtime,
            None,
            &DatanodeMetadata::http(&meta_addr),
            "127.0.0.1:19",
            "test",
            boot_time_ms,
        );

        let reported = seen.lock().unwrap().clone();
        assert_eq!(
            reported,
            vec![boot_time_ms],
            "the heartbeat must carry the process start time it was given"
        );
        assert_ne!(
            reported[0], 0,
            "a zero start time reads as 'this build does not report it', which is what \
             disabled restart detection for every datanode"
        );
    }

    #[test]
    fn server_topology_validation_fetches_metaserver_partition_map() {
        let engine = TemporalEngine::default();
        assert!(
            engine
                .load_shard_with(LoadShardRequest {
                    shard_id: 9,
                    table_name: "orders".to_string(),
                    shard_uri: "local://orders/9".to_string(),
                    start_routing_bucket: 90,
                    end_routing_bucket: 99,
                    readonly: false,
                    load_version: 7,
                    local_node_id: Some(1),
                })
                .status
                .ok
        );
        let runtime = DataNodeRuntime::new(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 1,
                max_queue_depth: 8,
                max_background_queue_depth: 8,
            },
        );
        let meta_addr = free_local_addr();
        let bind_addr = meta_addr.clone();
        thread::spawn(move || {
            serve(&bind_addr, move |request| {
                match (request.method.as_str(), request.path.as_str()) {
                    ("GET", "/health") => json_response(200, &Status::ok()),
                    ("POST", "/tables/topology") => {
                        let req = parse_json::<GetTableTopologyRequest>(&request.body).unwrap();
                        assert_eq!(req.namespace, "prod");
                        assert_eq!(req.table_name, "orders");
                        json_response(
                            200,
                            &TableTopologyResponse {
                                status: Status::ok(),
                                table: Some(temporalstore_rust::meta::TableMetaInfo {
                                    table_id: 1,
                                    namespace: "prod".to_string(),
                                    table_name: "orders".to_string(),
                                    state: temporalstore_rust::meta::MetaEntityState::Normal,
                                    topology_version: 44,
                                    first_shard_id: 9,
                                    shard_count: 1,
                                    replica_count: 1,
                                    partition_version: 0,
                                    serving_options:
                                        temporalstore_rust::meta::TableServingOptions::default(),
                                }),
                                shards: vec![temporalstore_rust::meta::TableShard {
                                    raft_route: None,
                                    load_version: 0,
                                    shard_id: 9,
                                    start_bucket: 90,
                                    end_bucket: 99,
                                    primary: Some("server-a".to_string()),
                                    replicas: vec!["server-a".to_string()],
                                    primary_endpoint: None,
                                    replica_endpoints: Vec::new(),
                                }],
                                unchanged: false,
                            },
                        )
                    }
                    _ => json_response(404, &Status::error("not_found", "not found")),
                }
            })
            .unwrap();
        });
        wait_for_http(&meta_addr);

        let response = validate_node_topology_from_meta(
            &runtime,
            &meta_addr,
            "server-a",
            ServerTopologyValidationRequest {
                namespace: "prod".to_string(),
                server_addr: String::new(),
                table_names: Vec::new(),
            },
        );
        assert!(response.status.ok, "{response:?}");
        assert_eq!(response.fetched_tables, vec!["orders"]);
        assert!(response.fetch_errors.is_empty());
        assert!(response.report.validated_against_metaserver);
        assert_eq!(response.report.authoritative_topology_version, 44);
        assert_eq!(response.report.mismatch_count, 0);
        assert_eq!(response.report.loaded_shards, vec![9]);
    }

    /// A RETIRED SPELLING IS NOT READ.
    ///
    /// The block-store variables used to be read under a second, older spelling as well. That
    /// spelling is gone, and the failure this guards is it coming back: a lookup list that gains
    /// a name again turns every deployment that still exports the old one into one that quietly
    /// runs on a directory or a compression policy it was not given. Each value set below
    /// differs from the default, so "ignored" cannot be confused with "read and equal".
    /// Both tests below set and clear the process-wide block-store variables, and the test harness
    /// runs them on separate threads of one process. Each holds this lock for its whole body, so one
    /// never reads the defaults while the other has a variable set.
    static BLOCK_STORE_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn a_retired_block_store_env_spelling_is_not_read() {
        let _env = BLOCK_STORE_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let retired = [
            "TS_PAGE_STORE_DIR",
            "TS_PAGE_STORE_COMPRESSION_ENABLED",
            "TS_PAGE_STORE_COMPRESSION_MIN_BYTES",
            "TS_PAGE_STORE_COMPRESSION_LEVEL",
        ];
        let current = [
            "TS_BLOCK_STORE_DIR",
            "TS_BLOCK_STORE_COMPRESSION_ENABLED",
            "TS_BLOCK_STORE_COMPRESSION_MIN_BYTES",
            "TS_BLOCK_STORE_COMPRESSION_LEVEL",
        ];
        for key in retired.iter().chain(current.iter()) {
            std::env::remove_var(key);
        }
        let default_dir = block_store_dir_from_env();
        let default_options = block_store_options_from_env();

        std::env::set_var("TS_PAGE_STORE_DIR", "/tmp/retired-spelling");
        std::env::set_var("TS_PAGE_STORE_COMPRESSION_ENABLED", "false");
        std::env::set_var("TS_PAGE_STORE_COMPRESSION_MIN_BYTES", "4096");
        std::env::set_var("TS_PAGE_STORE_COMPRESSION_LEVEL", "7");
        assert_eq!(
            block_store_dir_from_env(),
            default_dir,
            "a retired spelling selected the directory"
        );
        let options = block_store_options_from_env();
        assert_eq!(
            options.compression_enabled, default_options.compression_enabled,
            "a retired spelling configured compression"
        );
        assert_eq!(options.compression_min_bytes, default_options.compression_min_bytes);
        assert_eq!(options.compression_level, default_options.compression_level);
        assert_ne!(default_options.compression_min_bytes, 4096);
        assert_ne!(default_options.compression_level, 7);
        assert!(default_options.compression_enabled);

        // The current spellings still configure every knob.
        std::env::set_var("TS_BLOCK_STORE_DIR", "/tmp/current-spelling");
        assert_eq!(block_store_dir_from_env(), "/tmp/current-spelling");

        for key in retired.iter().chain(current.iter()) {
            std::env::remove_var(key);
        }
    }

    #[test]
    fn block_store_options_read_compression_policy_env() {
        let _env = BLOCK_STORE_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let keys = [
            "TS_BLOCK_STORE_COMPRESSION_ENABLED",
            "TS_BLOCK_STORE_COMPRESSION_MIN_BYTES",
            "TS_BLOCK_STORE_COMPRESSION_LEVEL",
        ];
        for key in keys {
            std::env::remove_var(key);
        }

        let defaults = block_store_options_from_env();
        assert!(defaults.compression_enabled);

        std::env::set_var("TS_BLOCK_STORE_COMPRESSION_ENABLED", "false");
        std::env::set_var("TS_BLOCK_STORE_COMPRESSION_MIN_BYTES", "4096");
        std::env::set_var("TS_BLOCK_STORE_COMPRESSION_LEVEL", "3");
        let options = block_store_options_from_env();

        assert!(!options.compression_enabled);
        assert_eq!(options.compression_min_bytes, 4096);
        assert_eq!(options.compression_level, 3);

        for key in keys {
            std::env::remove_var(key);
        }
    }

    #[test]
    fn membership_update_posts_finish_callback_to_meta() {
        let engine_dir = tempdir().unwrap();
        let engine = test_engine(engine_dir.path(), "engine");
        assert!(
            engine
                .load_shard_with(LoadShardRequest {
                    shard_id: 41,
                    load_version: 99,
                    local_node_id: Some(7),
                    shard_uri: "local://table/shard-41".to_string(),
                    start_routing_bucket: 0,
                    end_routing_bucket: 999,
                    readonly: false,
                    table_name: "events".to_string(),
                })
                .status
                .ok
        );
        let callbacks = Arc::new(Mutex::new(Vec::<LoadFinishRequest>::new()));
        let meta_addr = start_finish_load_server(Arc::clone(&callbacks));

        let status = update_membership_with_finish_callback(
            &engine,
            &meta_addr,
            "server-a:17002",
            MembershipUpdateRequest {
                shard_id: 41,
                membership_version: 3,
                replica_membership_version: 5,
                replica_node_ids: vec![7, 8],
                leader_node_id: Some(7),
            },
        );
        assert!(status.ok, "{status:?}");

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let seen = callbacks.lock().unwrap().clone();
            if let Some(request) = seen.first() {
                assert_eq!(request.server_addr, "server-a:17002");
                assert_eq!(request.shard_id, 41);
                assert_eq!(request.load_version, 99);
                assert!(request.status.ok);
                return;
            }
            assert!(
                Instant::now() < deadline,
                "metaserver did not receive finish callback"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    #[test]
    fn server_raft_execute_uses_consensus_state_for_writes_and_reads() {
        let dir = tempdir().unwrap();
        let state = test_server_raft_state(dir.path(), 1, vec![1], false);

        let write = execute_via_server_raft(
            &state,
            ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "server-raft".to_string(),
                    value: b"ok".to_vec(),
                },
            },
        );
        assert!(write.status.ok, "{write:?}");

        let read = execute_via_server_raft(
            &state,
            ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "server-raft".to_string(),
                },
            },
        );
        assert_eq!(
            read.response,
            CommandResponse::Bytes {
                value: Some(b"ok".to_vec())
            }
        );
    }

    #[test]
    fn server_raft_execute_rejects_remote_leader_reads() {
        let dir = tempdir().unwrap();
        let mut state = test_server_raft_state(dir.path(), 2, vec![1, 2], false);
        for mode in [DataRaftReadMode::Leader, DataRaftReadMode::Linearizable] {
            state.read_policy.mode = mode;
            for command in [
                Command::StringGet { key: "remote".into() },
                Command::StringLen { key: "remote".into() },
            ] {
                let read = execute_via_server_raft(&state, ExecuteRequest { shard_id: 1, command });
                assert_eq!(read.status.code, "raft_not_leader", "{read:?}");
            }
        }
    }

    #[test]
    fn server_raft_execute_rejects_follower_writes() {
        let dir = tempdir().unwrap();
        let state = test_server_raft_state(dir.path(), 2, vec![1, 2], false);

        let response = execute_via_server_raft(
            &state,
            ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "follower-write".to_string(),
                    value: b"blocked".to_vec(),
                },
            },
        );
        assert_eq!(response.status.code, "raft_error");
        assert!(response.status.message.contains("not leader"));

        let response = crate::grpc::execute_raft_sdk_command(
            &state,
            ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "retryable-follower-write".to_string(),
                    value: b"blocked".to_vec(),
                },
            },
        );
        assert_eq!(response.status.code, "raft_write_not_started");
        assert_eq!(state.runtime.status().commit_index, 0);
    }

    #[test]
    fn grpc_primary_reads_reject_a_follower_without_waiting_on_the_leader_shadow() {
        let dir = tempdir().unwrap();
        let mut state = test_server_raft_state(dir.path(), 2, vec![1, 2, 3], false);
        for mode in [DataRaftReadMode::Leader, DataRaftReadMode::Linearizable] {
            state.read_policy.mode = mode;
            let response = crate::grpc::execute_raft_sdk_command(
                &state,
                ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringLen { key: "chunk".to_owned() },
                },
            );
            assert_eq!(response.status.code, "raft_not_leader");
            assert_eq!(response.response, CommandResponse::Empty);
        }
    }

    #[test]
    fn server_raft_bounded_stale_read_policy_reads_local_replica() {
        let dir = tempdir().unwrap();
        let mut state = test_server_raft_state(dir.path(), 2, vec![1, 2], false);
        state.read_policy = DataRaftReadPolicy {
            mode: DataRaftReadMode::BoundedStale,
            bounded_stale_max_index_lag: 0,
            read_index_timeout_ms: 100,
        };
        state
            .runtime
            .cluster()
            .propose(Command::StringSet {
                key: "bounded-stale".to_string(),
                value: b"local-replica".to_vec(),
            })
            .unwrap();

        let read = execute_via_server_raft(
            &state,
            ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "bounded-stale".to_string(),
                },
            },
        );
        assert!(read.status.ok, "{read:?}");
        assert_eq!(
            read.response,
            CommandResponse::Bytes {
                value: Some(b"local-replica".to_vec())
            }
        );
    }

    // shared-corpus: native_redis_live_storage_smoke_parity_surfaces
    #[test]
    fn server_ping_routes_match_ping_rpc() {
        for (method, path) in [
            ("GET", "/ping"),
            ("POST", "/ping"),
            ("GET", "/ServerService/Ping"),
            ("POST", "/ServerService/Ping"),
        ] {
            let request = HttpRequest {
                method: method.to_string(),
                path: path.to_string(),
                body: Vec::new(),
            };
            let (code, body) = handle_ping_route(&request).unwrap();
            assert_eq!(code, 200, "{method} {path}");
            let status: Status = serde_json::from_slice(&body).unwrap();
            assert!(status.ok, "{method} {path}: {status:?}");
        }

        let unknown = HttpRequest {
            method: "POST".to_string(),
            path: "/ServerService/Unknown".to_string(),
            body: Vec::new(),
        };
        assert!(handle_ping_route(&unknown).is_none());
    }

    #[test]
    fn server_ingest_batch_rest_route_rejects_duplicate_kafka_offset_without_noop() {
        let dir = tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("index"),
        );
        engine.load_shard(7);
        let request = IngestionBatchRequest {
            stop_on_error: false,
            kafka_high_watermarks: Vec::new(),
            flink_checkpoints: Vec::new(),
            records: vec![
                IngestionRecord {
                    source: IngestionSource::Kafka {
                        topic: "dup-topic".to_string(),
                        partition: 1,
                        offset: 99,
                        key: None,
                        timestamp_ms: None,
                    },
                    shard_id: 7,
                    command: Command::StringSet {
                        key: "first-offset".to_string(),
                        value: b"accepted".to_vec(),
                    },
                },
                IngestionRecord {
                    source: IngestionSource::Kafka {
                        topic: "dup-topic".to_string(),
                        partition: 1,
                        offset: 99,
                        key: None,
                        timestamp_ms: None,
                    },
                    shard_id: 7,
                    command: Command::StringSet {
                        key: "duplicate-offset".to_string(),
                        value: b"rejected".to_vec(),
                    },
                },
            ],
        };

        let (code, body) = ingest_batch_route(&engine, &serde_json::to_vec(&request).unwrap());
        assert_eq!(code, 200);
        let report: IngestionBatchReport = serde_json::from_slice(&body).unwrap();
        assert_eq!(report.status.code, "partial_ingestion_failure");
        assert_eq!(report.accepted_count, 1);
        assert_eq!(report.failed_count, 1);
        assert_eq!(report.duplicate_count, 1);
        assert_eq!(report.results[1].status.code, "duplicate_ingestion_record");

        let accepted = engine.execute(ExecuteRequest {
            shard_id: 7,
            command: Command::StringGet {
                key: "first-offset".to_string(),
            },
        });
        assert_eq!(
            accepted.response,
            CommandResponse::Bytes {
                value: Some(b"accepted".to_vec())
            }
        );
        let duplicate = engine.execute(ExecuteRequest {
            shard_id: 7,
            command: Command::StringGet {
                key: "duplicate-offset".to_string(),
            },
        });
        assert_eq!(duplicate.response, CommandResponse::Bytes { value: None });
    }

    // shared-corpus: server_raft_status_admin_routes
    #[test]
    fn server_exposes_raft_status_and_admin_routes() {
        let dir = tempdir().unwrap();
        let state = test_server_raft_state(dir.path(), 1, vec![1, 2], true);

        let status_request = HttpRequest {
            method: "GET".to_string(),
            path: "/raft/status".to_string(),
            body: Vec::new(),
        };
        let (code, body) = handle_server_raft_route(&state, &status_request).unwrap();
        assert_eq!(code, 200);
        let status: temporalstore_rust::RaftClusterStatus = serde_json::from_slice(&body).unwrap();
        assert_eq!(status.leader_id, 1);

        let elect_request = HttpRequest {
            method: "POST".to_string(),
            path: "/raft/admin/elect".to_string(),
            body: serde_json::to_vec(&serde_json::json!({ "node_id": 2 })).unwrap(),
        };
        let (code, body) = handle_server_raft_route(&state, &elect_request).unwrap();
        assert_eq!(code, 200);
        let response: RaftAdminLivenessResponse = serde_json::from_slice(&body).unwrap();
        assert!(response.status.ok, "{response:?}");
        assert_eq!(state.runtime.status().leader_id, 2);
    }

    #[test]
    fn server_raft_admin_bootstrap_external_snapshot_installs_downloaded_snapshot() {
        let dir = tempdir().unwrap();
        let state = test_server_raft_state(dir.path(), 1, vec![1, 2, 3], true);
        state.runtime.cluster().set_alive(3, false).unwrap();
        state
            .runtime
            .cluster()
            .propose(Command::StringSet {
                key: "server-external-snapshot-key".to_string(),
                value: b"server-external-snapshot-value".to_vec(),
            })
            .unwrap();
        state.runtime.cluster().set_alive(3, true).unwrap();
        assert_eq!(
            state
                .runtime
                .cluster()
                .local_status(3)
                .unwrap()
                .commit_index,
            0
        );

        let tmp = tempdir().unwrap();
        let object_root = tmp.path().join("objects");
        let publish_local_root = tmp.path().join("publish-local");
        let restore_local_root = tmp.path().join("restore-local");
        let publish_request = HttpRequest {
            method: "POST".to_string(),
            path: "/raft/admin/publish_external_snapshot".to_string(),
            body: serde_json::to_vec(&RaftAdminPublishExternalSnapshotRequest {
                object_root: object_root.display().to_string(),
                local_root: publish_local_root.display().to_string(),
                cluster_id: "cluster-a".to_string(),
                bucket: "test".to_string(),
            })
            .unwrap(),
        };
        let (code, body) = handle_server_raft_route(&state, &publish_request).unwrap();
        assert_eq!(code, 200);
        let published: RaftAdminPublishExternalSnapshotResponse =
            serde_json::from_slice(&body).unwrap();
        assert!(published.status.ok, "{published:?}");
        let snapshot_ref = published.report.unwrap().meta_ref;

        let request = HttpRequest {
            method: "POST".to_string(),
            path: "/raft/admin/bootstrap_external_snapshot".to_string(),
            body: serde_json::to_vec(&RaftAdminBootstrapExternalSnapshotRequest {
                target_id: 3,
                snapshot: snapshot_ref,
                object_root: object_root.display().to_string(),
                local_root: restore_local_root.display().to_string(),
                cluster_id: "cluster-a".to_string(),
                bucket: "test".to_string(),
            })
            .unwrap(),
        };
        let (code, body) = handle_server_raft_route(&state, &request).unwrap();
        assert_eq!(code, 200);
        let response: RaftAdminBootstrapExternalSnapshotResponse =
            serde_json::from_slice(&body).unwrap();
        assert!(response.status.ok, "{response:?}");
        assert_eq!(response.plan.unwrap().target_id, 3);

        let read = state
            .runtime
            .cluster()
            .read_local(
                3,
                Command::StringGet {
                    key: "server-external-snapshot-key".to_string(),
                },
            )
            .unwrap();
        assert_eq!(
            read,
            CommandResponse::Bytes {
                value: Some(b"server-external-snapshot-value".to_vec())
            }
        );
    }

    // shared-corpus: server_raft_apply_health_route
    #[test]
    fn server_exposes_raft_apply_health_route() {
        let dir = tempdir().unwrap();
        let state = test_server_raft_state(dir.path(), 1, vec![1, 2], true);
        state
            .runtime
            .cluster()
            .propose(Command::StringSet {
                key: "apply-health-route".to_string(),
                value: b"v".to_vec(),
            })
            .unwrap();

        let request = HttpRequest {
            method: "POST".to_string(),
            path: "/raft/apply_health".to_string(),
            body: serde_json::to_vec(&serde_json::json!({ "max_allowed_apply_lag": 0 })).unwrap(),
        };
        let (code, body) = handle_server_raft_route(&state, &request).unwrap();
        assert_eq!(code, 200);
        let health: temporalstore_rust::RaftApplyHealth = serde_json::from_slice(&body).unwrap();
        let expected = state.runtime.local_apply_health(0);
        assert!(health.healthy, "{health:?}");
        assert_eq!(health, expected);
        assert_eq!(health.leader_commit_index, 1);
        assert_eq!(health.max_apply_lag, 0);
    }

    // shared-corpus: raft_matrixraft_metrics_admin_pipeline_status server_raft_matrixraft_runtime_admin_route
    #[test]
    fn server_exposes_matrixraft_runtime_admin_route() {
        let dir = tempdir().unwrap();
        let state = test_server_raft_state(dir.path(), 1, vec![1, 2, 3], true);
        let cluster = state.runtime.cluster();
        cluster
            .propose(Command::StringSet {
                key: "server-matrixraft-admin-snapshot".to_string(),
                value: b"seed".to_vec(),
            })
            .unwrap();
        cluster.maybe_trigger_snapshot().unwrap();
        let snapshot = cluster.build_install_snapshot_request(2).unwrap();
        cluster.receive_install_snapshot(snapshot).unwrap();
        cluster.set_alive(3, false).unwrap();
        cluster
            .propose(Command::StringSet {
                key: "server-matrixraft-admin-lag".to_string(),
                value: b"lag".to_vec(),
            })
            .unwrap();
        cluster.set_alive(3, true).unwrap();
        let _ = cluster.check_write_authority(3);

        let request = HttpRequest {
            method: "GET".to_string(),
            path: "/raft/control/matrixraft_runtime_admin".to_string(),
            body: Vec::new(),
        };
        let (code, body) = handle_server_raft_route(&state, &request).unwrap();
        assert_eq!(code, 200);
        let report: temporalstore_rust::raft::MatrixRaftRuntimeAdminReport =
            serde_json::from_slice(&body).unwrap();
        assert!(report.read_index_validated);
        assert!(report.lease_read_validated);
        assert!(report.stale_follower_read_rejected);
        assert!(report.stale_follower_write_rejected);
        assert!(report.snapshot_sender_lifecycle_present);
        assert!(report.snapshot_downloader_lifecycle_present);
        assert!(report.wal_segment_lifecycle_present);
        assert!(report.admin_status_surface_complete);
        let expected_capabilities = [
            "per_peer_replication_pipeline_state",
            "reorder_queue_runtime",
            "snapshot_sender_downloader_lifecycle",
            "lease_read_index_pre_vote_semantics",
            "wal_segment_lifecycle",
            "admin_status_surface",
        ];
        for capability in expected_capabilities {
            let row = report
                .capability_matrix
                .iter()
                .find(|row| row.capability == capability)
                .unwrap_or_else(|| panic!("missing capability row {capability}"));
            assert!(!row.evidence_field.is_empty());
        }
        assert!(report
            .peer_pipeline_states
            .iter()
            .any(|peer| peer.peer_id == 3 && peer.append_queue_depth > 0));
        let request = HttpRequest {
            method: "GET".to_string(),
            path: "/raft/control/matrixraft_local_status".to_string(),
            body: Vec::new(),
        };
        let (code, body) = handle_server_raft_route(&state, &request).unwrap();
        assert_eq!(code, 200);
        let local: temporalstore_rust::raft::MatrixRaftLocalStatusReport =
            serde_json::from_slice(&body).unwrap();
        assert_eq!(local.leader_id, report.leader_id);
        assert!(!local.peers.is_empty());
        assert!(local
            .peers
            .iter()
            .any(|peer| peer.pipeline_state.peer_id == peer.status.node_id));

        let metrics = state.runtime.cluster().prometheus_metrics();
        // All three named something no emitter produces under that name. The first two passed
        // anyway: temporalstore_raft_matrixraft_ready and
        // temporalstore_raft_matrixraft_capability_ready CONTAIN those substrings, so they would
        // have passed with no matrixraft-prefixed metric in the tree at all. The third is emitted
        // by nothing in either repository -- MatrixRaft at the pinned rev spells its own
        // rustraft_baseline_raft_capability_field_present, and this crate reports WHICH field was
        // the evidence as a label on the capability gauge rather than as a metric of its own.
        //
        // So each now names what is actually emitted, including the label carrying the
        // field-present information. This does not decide whether a capability_field_present
        // metric OUGHT to exist; if it should, that is a product change, not an assertion.
        assert!(
            metrics.contains("temporalstore_raft_matrixraft_ready"),
            "the cluster metrics carry no matrixraft readiness gauge"
        );
        assert!(
            metrics.contains("temporalstore_raft_matrixraft_capability_ready"),
            "the cluster metrics carry no matrixraft capability gauge"
        );
        // Per sample, not over the whole dump: the evidence_field label is only emitted inside
        // the capability loop, so requiring it outright would assert that the matrix is populated
        // in this fixture -- a different claim, and one not verified here. This says the thing the
        // deleted assertion was reaching for: a capability that IS reported names the field that
        // evidenced it.
        for sample in metrics
            .lines()
            .filter(|line| line.contains("temporalstore_raft_matrixraft_capability_ready{"))
        {
            assert!(
                sample.contains("evidence_field="),
                "a capability sample must name the field that evidenced it: {sample}"
            );
        }
        assert!(metrics.contains("temporalstore_raft_matrixraft_ready"));
        assert!(metrics.contains("temporalstore_raft_matrixraft_capability_ready"));
        assert!(metrics.contains("capability=\"wal_segment_lifecycle\""));
        assert!(metrics.contains("temporalstore_raft_matrixraft_peer_append_queue_depth"));
        assert!(metrics.contains("replica_role=\"voter\""));
        assert!(metrics.contains("temporalstore_raft_matrixraft_peer_reorder_queue_depth"));
        assert!(metrics.contains("temporalstore_raft_matrixraft_peer_snapshot_installed_index"));
        assert!(metrics.contains("temporalstore_raft_matrixraft_wal_segment_count"));
    }

    // shared-corpus: server_raft_membership_apply_route
    #[test]
    fn server_exposes_raft_membership_apply_route() {
        let dir = tempdir().unwrap();
        let state = test_server_raft_state(dir.path(), 1, vec![1, 2, 3], false);

        let request = HttpRequest {
            method: "POST".to_string(),
            path: "/raft/membership/apply".to_string(),
            body: serde_json::to_vec(&serde_json::json!({ "voters": [1, 2] })).unwrap(),
        };
        let (code, body) = handle_server_raft_route(&state, &request).unwrap();
        assert_eq!(code, 200);
        let response: RaftMembershipApplyResponse = serde_json::from_slice(&body).unwrap();
        assert!(response.status.ok, "{response:?}");
        let report = response
            .report
            .expect("membership report should be present");
        assert_eq!(report.committed_membership.voters, vec![1, 2]);
        assert_eq!(state.runtime.status().majority, 2);
    }

    // shared-corpus: server_raft_control_scale_up_down
    #[test]
    fn server_raft_control_scale_up_down_preserves_serving() {
        let dir = tempdir().unwrap();
        let state = test_server_raft_state(dir.path(), 1, vec![1, 2, 3, 4], false);
        let replicas: Vec<_> = (2..=4)
            .map(|node_id| test_server_raft_state(dir.path(), node_id, vec![1, 2, 3, 4], false))
            .collect();
        for node_id in [2, 3, 4] {
            state.runtime.cluster().set_alive(node_id, true).unwrap();
            state.runtime.cluster().catch_up(node_id).unwrap();
        }

        let remove_request = HttpRequest {
            method: "POST".to_string(),
            path: "/raft/control/remove_node".to_string(),
            body: serde_json::to_vec(&serde_json::json!({ "node_id": 4 })).unwrap(),
        };
        let (code, body) = handle_server_raft_route(&state, &remove_request).unwrap();
        assert_eq!(code, 200);
        let removed: RaftMembershipApplyResponse = serde_json::from_slice(&body).unwrap();
        assert!(removed.status.ok, "{removed:?}");
        assert_eq!(state.runtime.cluster().membership().voters, vec![1, 2, 3]);
        for node_id in [2, 3] {
            state.runtime.cluster().set_alive(node_id, true).unwrap();
            state.runtime.cluster().catch_up(node_id).unwrap();
        }

        state
            .runtime
            .cluster()
            .propose(Command::StringSet {
                key: "server-scale-down".to_string(),
                value: b"after-scale-down".to_vec(),
            })
            .unwrap();
        for replica in std::iter::once(&state).chain(replicas.iter().take(2)) {
            if replica.local_node_id != state.local_node_id {
                apply_test_replica_entries(&state, replica);
            }
            let read = replica
                .runtime
                .read_local(
                    replica.local_node_id,
                    Command::StringGet {
                        key: "server-scale-down".to_string(),
                    },
                )
                .unwrap();
            assert_eq!(
                read,
                CommandResponse::Bytes {
                    value: Some(b"after-scale-down".to_vec())
                }
            );
        }

        let add_request = HttpRequest {
            method: "POST".to_string(),
            path: "/raft/control/add_node".to_string(),
            body: serde_json::to_vec(&serde_json::json!({ "node_id": 4 })).unwrap(),
        };
        let (code, body) = handle_server_raft_route(&state, &add_request).unwrap();
        assert_eq!(code, 200);
        let added: RaftMembershipApplyResponse = serde_json::from_slice(&body).unwrap();
        assert!(added.status.ok, "{added:?}");
        assert_eq!(
            state.runtime.cluster().membership().voters,
            vec![1, 2, 3, 4]
        );
        for node_id in [2, 3, 4] {
            state.runtime.cluster().set_alive(node_id, true).unwrap();
            state.runtime.cluster().catch_up(node_id).unwrap();
        }

        state
            .runtime
            .cluster()
            .propose(Command::StringSet {
                key: "server-scale-up".to_string(),
                value: b"after-scale-up".to_vec(),
            })
            .unwrap();
        for replica in std::iter::once(&state).chain(replicas.iter().take(3)) {
            if replica.local_node_id != state.local_node_id {
                apply_test_replica_entries(&state, replica);
            }
            let read = replica
                .runtime
                .read_local(
                    replica.local_node_id,
                    Command::StringGet {
                        key: "server-scale-up".to_string(),
                    },
                )
                .unwrap();
            assert_eq!(
                read,
                CommandResponse::Bytes {
                    value: Some(b"after-scale-up".to_vec())
                }
            );
        }
    }

    // shared-corpus: server_raft_control_accept_leadership
    #[test]
    fn server_raft_control_accept_leadership_matches_raft_node_route() {
        let dir = tempdir().unwrap();
        let state = test_server_raft_state(dir.path(), 2, vec![1, 2, 3], false);
        assert_eq!(state.runtime.status().leader_id, 1);
        state.runtime.cluster().set_alive(2, true).unwrap();
        state.runtime.cluster().catch_up(2).unwrap();

        let wrong_node_request = HttpRequest {
            method: "POST".to_string(),
            path: "/raft/control/accept_leadership".to_string(),
            body: serde_json::to_vec(&RaftControlLeadershipRequest { node_id: 3 }).unwrap(),
        };
        let (code, body) = handle_server_raft_route(&state, &wrong_node_request).unwrap();
        assert_eq!(code, 200);
        let wrong_node_status: Status = serde_json::from_slice(&body).unwrap();
        assert!(!wrong_node_status.ok);
        assert_eq!(wrong_node_status.code, "bad_request");
        assert_eq!(state.runtime.status().leader_id, 1);

        let accept_request = HttpRequest {
            method: "POST".to_string(),
            path: "/raft/control/accept_leadership".to_string(),
            body: serde_json::to_vec(&RaftControlLeadershipRequest { node_id: 2 }).unwrap(),
        };
        let (code, body) = handle_server_raft_route(&state, &accept_request).unwrap();
        assert_eq!(code, 200);
        let status: Status = serde_json::from_slice(&body).unwrap();
        assert!(status.ok, "{status:?}");
        assert_eq!(state.runtime.status().leader_id, 2);
    }

    // shared-corpus: server_raft_admin_wait_applied
    #[test]
    fn server_raft_admin_wait_applied_reports_lag_and_success_after_catchup() {
        let dir = tempdir().unwrap();
        let state = test_server_raft_state(dir.path(), 1, vec![1, 2, 3], true);
        let replica = test_server_raft_state(dir.path(), 3, vec![1, 2, 3], true);
        let cluster = state.runtime.cluster();
        cluster.set_alive(3, false).unwrap();
        cluster
            .propose(Command::StringSet {
                key: "wait-applied-route".to_string(),
                value: b"v".to_vec(),
            })
            .unwrap();
        cluster.set_alive(3, true).unwrap();

        let wait_request = HttpRequest {
            method: "POST".to_string(),
            path: "/raft/admin/wait_applied".to_string(),
            body: serde_json::to_vec(
                &serde_json::json!({ "node_id": 3, "index": 1, "timeout_ms": 1 }),
            )
            .unwrap(),
        };
        let (code, body) = handle_server_raft_route(&replica, &wait_request).unwrap();
        assert_eq!(code, 200);
        let response: RaftAdminLivenessResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(response.status.code, "raft_error");
        assert!(response.status.message.contains("did not apply raft index"));

        let catchup_request = HttpRequest {
            method: "POST".to_string(),
            path: "/raft/admin/local_catch_up".to_string(),
            body: serde_json::to_vec(&serde_json::json!({ "node_id": 3 })).unwrap(),
        };
        let (code, body) = handle_server_raft_route(&state, &catchup_request).unwrap();
        assert_eq!(code, 200);
        let response: RaftAdminLivenessResponse = serde_json::from_slice(&body).unwrap();
        assert!(response.status.ok, "{response:?}");
        let (_, body) = handle_server_raft_route(&state, &wait_request).unwrap();
        let shadow: RaftAdminLivenessResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(shadow.status.code, "raft_error");
        apply_test_replica_entries(&state, &replica);

        let wait_request = HttpRequest {
            method: "POST".to_string(),
            path: "/raft/admin/wait_applied".to_string(),
            body: serde_json::to_vec(
                &serde_json::json!({ "node_id": 3, "index": 1, "timeout_ms": 0 }),
            )
            .unwrap(),
        };
        let (code, body) = handle_server_raft_route(&replica, &wait_request).unwrap();
        assert_eq!(code, 200);
        let response: RaftAdminLivenessResponse = serde_json::from_slice(&body).unwrap();
        assert!(response.status.ok, "{response:?}");
    }

    #[test]
    fn server_raft_admin_routes_can_be_disabled() {
        let dir = tempdir().unwrap();
        let state = test_server_raft_state(dir.path(), 1, vec![1], false);

        let request = HttpRequest {
            method: "POST".to_string(),
            path: "/raft/admin/failover".to_string(),
            body: b"{}".to_vec(),
        };
        let (code, body) = handle_server_raft_route(&state, &request).unwrap();
        assert_eq!(code, 403);
        let status: Status = serde_json::from_slice(&body).unwrap();
        assert_eq!(status.code, "forbidden");
    }

    fn start_finish_load_server(callbacks: Arc<Mutex<Vec<LoadFinishRequest>>>) -> String {
        let meta_addr = free_local_addr();
        let bind_addr = meta_addr.clone();
        thread::spawn(move || {
            serve(&bind_addr, move |request| {
                match (request.method.as_str(), request.path.as_str()) {
                    ("POST", "/shards/finish_load") => {
                        match parse_json::<LoadFinishRequest>(&request.body) {
                            Ok(req) => {
                                callbacks.lock().unwrap().push(req);
                                json_response(
                                    200,
                                    &AckResponse {
                                        status: Status::ok(),
                                    },
                                )
                            }
                            Err(err) => {
                                json_response(400, &Status::error("bad_request", err.to_string()))
                            }
                        }
                    }
                    ("GET", "/health") => json_response(200, &Status::ok()),
                    _ => json_response(404, &Status::error("not_found", "unknown route")),
                }
            })
            .unwrap()
        });
        wait_for_http(&meta_addr);
        meta_addr
    }

    fn free_local_addr() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().to_string()
    }

    fn reserve_local_listeners(count: usize) -> Vec<TcpListener> {
        (0..count)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect()
    }

    #[test]
    fn raft_test_listener_reservations_are_distinct_and_still_bound() {
        let listeners = reserve_local_listeners(4);
        let addresses: BTreeSet<_> = listeners
            .iter()
            .map(|listener| listener.local_addr().unwrap())
            .collect();
        assert_eq!(addresses.len(), 4);
        for address in addresses {
            let error = TcpListener::bind(address)
                .expect_err("a held test reservation must prevent a second bind");
            assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse);
        }
    }

    fn wait_for_http(addr: &str) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if get_json_with_options::<Status>(
                addr,
                "/health",
                HttpRequestOptions {
                    connect_timeout_ms: 100,
                    io_timeout_ms: 100,
                    max_retries: 0,
                },
            )
            .is_ok()
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "primary stream server did not start"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn apply_test_replica_entries(leader: &ServerRaftState, replica: &ServerRaftState) {
        // Deliver AppendEntries to the runtime that owns the target's state machine.
        let leader = leader.runtime.cluster();
        let follower = replica.runtime.cluster();
        let node_id = replica.local_node_id;
        for _ in 0..4 {
            let request = leader.build_append_entries_request(node_id).unwrap();
            let committed = request.leader_commit;
            let response = follower.receive_append_entries(request).unwrap();
            leader.record_append_entries_response(node_id, &response).unwrap();
            if response.success && response.match_index >= committed {
                replica.runtime.wait_for_applied_index(node_id, committed, 0).unwrap();
                return;
            }
        }
        panic!("replica {node_id} did not receive its committed entries");
    }

    #[test]
    fn raft_group_lookup_observes_new_registry_snapshot() {
        let directory = tempfile::tempdir().unwrap();
        let primary = test_server_raft_state(directory.path(), 1, vec![1], false);
        let mut added = primary.clone();
        added.raft_shard_id = 2;
        let groups = ServerRaftGroups::new(1, BTreeMap::from([(1, primary)]));
        let original = groups.for_shard(1).unwrap();
        assert_eq!(groups.for_shard(2).unwrap_err().code, "shard_mismatch");

        groups.groups.store(Arc::new(BTreeMap::from([
            (1, original.clone()),
            (2, Arc::new(added)),
        ])));

        assert!(Arc::ptr_eq(&original, &groups.for_shard(1).unwrap()));
        assert_eq!(groups.primary().raft_shard_id, 1);
        assert_eq!(groups.for_shard(2).unwrap().raft_shard_id, 2);
    }

    fn test_server_raft_state(
        root: &std::path::Path,
        local_node_id: RaftNodeId,
        voters: Vec<RaftNodeId>,
        local_admin_enabled: bool,
    ) -> ServerRaftState {
        let listeners = reserve_local_listeners(voters.len());
        let nodes = voters
            .into_iter()
            .zip(listeners.iter())
            .map(|(node_id, listener)| ProductionRaftNode {
                node_id,
                addr: listener.local_addr().unwrap().to_string(),
            })
            .collect::<Vec<_>>();
        assert_eq!(
            nodes
                .iter()
                .map(|node| &node.addr)
                .collect::<BTreeSet<_>>()
                .len(),
            nodes.len(),
            "test raft voter addresses must be distinct"
        );
        let runtime = ProductionRaftRuntime::start(ProductionRaftRuntimeOptions {
            // The cadence the metaserver already uses; 0 disables the check.
            snapshot_check_interval_ms: env_u64("TS_RAFT_SNAPSHOT_CHECK_INTERVAL_MS", 30_000),
            engine: ProductionRaftEngineKind::TemporalRaft,
            shard_id: 1,
            local_node_id,
            nodes,
            wal_dir: root
                .join(format!("server-raft-node-{local_node_id}"))
                .display()
                .to_string(),
            config: RaftConfig {
                enable_pre_vote: true,
                lease_duration_ms: 1_000,
                max_segment_bytes: 512,
                min_keep_segment_num: 1,
                ..RaftConfig::default()
            },
            rpc: RaftRpcRuntimeOptions {
                max_retries: 1,
                deadline_ms: 100,
                ..RaftRpcRuntimeOptions::default()
            },
            security: temporalstore_rust::ProductionRaftSecurity::plaintext_for_local_chaos(
                "test-token",
            ),
            heartbeat_interval_ms: 20,
            election_tick_ms: 10,
            max_catchup_entries_per_heartbeat: 32,
            allow_plaintext_for_local_chaos: true,
        })
        .unwrap();
        // Startup validates addresses but does not bind sockets.
        // Keep every reservation until it returns.
        drop(listeners);
        ServerRaftState {
            runtime,
            local_node_id,
            // The shard the runtime above was started for.
            raft_shard_id: 1,
            read_policy: DataRaftReadPolicy::default(),
            local_admin_enabled,
            bootstrap_learner: false,
            blocked_peers: Arc::new(Mutex::new(BTreeSet::new())),
        }
    }

    /// The datanode entrypoint must make the write-path tuning knobs reachable: unset -> the
    /// byte-identical defaults (5000 ms deadline / 128 inflight); set -> honored on the
    /// `RaftConfig` that starts the runtime.
    #[test]
    fn raft_config_from_env_honors_deadline_and_inflight_overrides() {
        // Unset: byte-identical defaults.
        std::env::remove_var("TS_RAFT_REPLICATION_DEADLINE_MS");
        std::env::remove_var("TS_RAFT_MAX_INFLIGHTS_REPLICATE");
        let defaults = raft_config_from_env();
        assert_eq!(defaults.replication_deadline_ms, 5000);
        assert_eq!(defaults.max_inflights_replicate, 128);

        // Set: both overrides flow through to the config the runtime is started with.
        std::env::set_var("TS_RAFT_REPLICATION_DEADLINE_MS", "300");
        std::env::set_var("TS_RAFT_MAX_INFLIGHTS_REPLICATE", "1024");
        let tuned = raft_config_from_env();
        assert_eq!(tuned.replication_deadline_ms, 300);
        assert_eq!(tuned.max_inflights_replicate, 1024);
        // Overriding these two knobs must not disturb the rest of the config.
        assert_eq!(tuned.max_segment_bytes, defaults.max_segment_bytes);
        assert_eq!(tuned.min_keep_segment_num, defaults.min_keep_segment_num);

        std::env::remove_var("TS_RAFT_REPLICATION_DEADLINE_MS");
        std::env::remove_var("TS_RAFT_MAX_INFLIGHTS_REPLICATE");
    }
}
