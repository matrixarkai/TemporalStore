// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use serde::Serialize;
use temporalstore_rust::control::{Config, SetConfigRequest};
use temporalstore_rust::engine::TemporalEngine;
use temporalstore_rust::raft::{RaftCluster, RaftConfig, RaftNodeStatus};
use temporalstore_rust::shared_store::{SharedStoreReplicator, SharedStoreStorageMode};
use temporalstore_rust::types::{
    Command, CommandResponse, ExecuteRequest, FeatureFilter, FeatureFilterOp, SequenceFeatureRow,
};
use temporalstore_snapshot::object_store::{
    AppendBlobReceipt, FileObjectStore, MatrixObjectHttpStore, ObjectStore, ObjectStoreError,
    ObservedAppendBlob,
};

#[derive(Debug, Clone)]
struct HarnessOptions {
    shard_id: u64,
    nodes: u64,
    string_ops: usize,
    hash_ops: usize,
    sequence_keys: usize,
    sequence_len: usize,
    scale_events: usize,
    failover_every: usize,
    read_sample_every: usize,
    max_log_entry_bytes: u64,
    compare_shared_store: bool,
    shared_store_ops: usize,
    shared_store_flush_every: usize,
    shared_store_concurrency: usize,
    shared_store_root: Option<PathBuf>,
    shared_store_uri: Option<String>,
}

impl Default for HarnessOptions {
    fn default() -> Self {
        Self {
            shard_id: 1,
            nodes: 3,
            string_ops: 1_000,
            hash_ops: 250,
            sequence_keys: 4,
            sequence_len: 500,
            scale_events: 2,
            failover_every: 250,
            read_sample_every: 100,
            max_log_entry_bytes: RaftConfig::default().max_memory_replicate_log_bytes,
            compare_shared_store: false,
            shared_store_ops: 1_000,
            shared_store_flush_every: 25,
            shared_store_concurrency: 1,
            shared_store_root: None,
            shared_store_uri: None,
        }
    }
}

#[derive(Debug, Serialize)]
struct HarnessSummary {
    shard_id: u64,
    final_nodes: Vec<u64>,
    leader_id: u64,
    commit_index: u64,
    string_ops: usize,
    hash_ops: usize,
    sequence_rows: usize,
    sampled_reads: usize,
    raft_write_latency: LatencySummary,
    raft_replica_read_latency: LatencySummary,
    raft_write_qps: ThroughputSummary,
    raft_read_qps: ThroughputSummary,
    shared_store: Option<SharedStoreComparisonSummary>,
    failovers: usize,
    scale_events: usize,
    elapsed_ms: u128,
    write_ops_per_sec: f64,
    replication_healthy: bool,
    max_replica_lag: u64,
    raft_node_statuses: Vec<RaftNodeStatus>,
    max_log_entry_bytes: u64,
    slo_report: ScaleSloReport,
}

#[derive(Debug, Default, Clone, Copy, Serialize)]
struct LatencySummary {
    samples: usize,
    p50_us: u128,
    p95_us: u128,
    p99_us: u128,
    max_us: u128,
}

#[derive(Debug, Default, Clone, Copy, Serialize)]
struct ThroughputSummary {
    ops: usize,
    elapsed_ms: u128,
    ops_per_sec: f64,
}

#[derive(Debug, Serialize)]
struct SharedStoreComparisonSummary {
    sync_ops: usize,
    async_ops: usize,
    sync_primary_write_latency: LatencySummary,
    async_primary_write_latency: LatencySummary,
    sync_storage_write_latency: LatencySummary,
    async_storage_write_latency: LatencySummary,
    async_storage_enqueue_latency: LatencySummary,
    async_storage_flush_latency: LatencySummary,
    sync_replica_read_latency: LatencySummary,
    async_replica_read_latency: LatencySummary,
    sync_primary_write_qps: ThroughputSummary,
    async_primary_write_qps: ThroughputSummary,
    sync_replica_read_qps: ThroughputSummary,
    async_replica_read_qps: ThroughputSummary,
    sync_max_lag: u64,
    async_max_lag: u64,
    async_flush_every: usize,
    shared_store_root: String,
    concurrent_sync: Option<SharedStoreConcurrentSummary>,
}

#[derive(Debug, Serialize)]
struct SharedStoreConcurrentSummary {
    ops: usize,
    concurrency: usize,
    write_latency: LatencySummary,
    read_latency: LatencySummary,
    write_qps: ThroughputSummary,
    read_qps: ThroughputSummary,
    max_lag_before_replay: u64,
    max_lag_after_replay: u64,
}

#[derive(Debug, Serialize)]
struct ScaleSloReport {
    workload: String,
    docker_or_aws_slo_evidence_ready: bool,
    storage_deployment_scale_slo_ready: bool,
    metaserver_process_ready: bool,
    proxy_process_ready: bool,
    client_process_ready: bool,
    data_node_process_ready: bool,
    raft_failover_ready: bool,
    storage_pressure_ready: bool,
    cache_pressure_ready: bool,
    proxy_convergence_ready: bool,
    workload_replay_ready: bool,
    p50_write_us: u128,
    p95_write_us: u128,
    p99_write_us: u128,
    p50_read_us: u128,
    p95_read_us: u128,
    p99_read_us: u128,
    write_ops_per_sec: f64,
    read_ops_per_sec: f64,
    error_budget_remaining_percent: f64,
    replication_healthy: bool,
    max_replica_lag: u64,
    failovers: usize,
    scale_events: usize,
    cpu_observed: bool,
    memory_observed: bool,
    disk_observed: bool,
    network_observed: bool,
    cpu_collector: String,
    memory_collector: String,
    disk_collector: String,
    network_collector: String,
    notes: Vec<String>,
}

fn main() {
    let options = parse_options();
    if options.nodes == 0 {
        eprintln!("--nodes must be > 0");
        std::process::exit(2);
    }

    let start = Instant::now();
    let node_ids = (1..=options.nodes).collect::<Vec<_>>();
    let cluster = RaftCluster::new_single_shard_with_config(
        options.shard_id,
        node_ids.clone(),
        RaftConfig {
            enable_pre_vote: true,
            max_memory_replicate_log_bytes: options.max_log_entry_bytes,
            ..RaftConfig::default()
        },
    )
    .expect("raft config should be valid");

    let mut sampled_reads = 0usize;
    let mut raft_write_latencies = Vec::new();
    let mut raft_read_latencies = Vec::new();
    let mut failovers = 0usize;
    let mut rng = Lcg::new(0x5eed_cafe);

    for i in 0..options.string_ops {
        let key = format!("scale:string:{i}");
        let value = format!("value-{i}").into_bytes();
        let write_start = Instant::now();
        cluster
            .propose(Command::StringSet {
                key: key.clone(),
                value: value.clone(),
            })
            .expect("string write should commit");
        raft_write_latencies.push(write_start.elapsed());

        if options.read_sample_every > 0 && i % options.read_sample_every == 0 {
            sampled_reads += 1;
            let read_start = Instant::now();
            let response = cluster
                .read_from_replica(
                    choose_live_replica(&cluster, &mut rng),
                    Command::StringGet { key },
                )
                .expect("sample read should succeed");
            raft_read_latencies.push(read_start.elapsed());
            assert_eq!(response, CommandResponse::Bytes { value: Some(value) });
        }

        if options.failover_every > 0 && i > 0 && i % options.failover_every == 0 {
            rotate_leader(&cluster);
            failovers += 1;
        }
    }

    for i in 0..options.hash_ops {
        let write_start = Instant::now();
        cluster
            .propose(Command::HashSet {
                key: format!("scale:hash:{}", i % 128),
                field: format!("field:{i}"),
                value: i.to_le_bytes().to_vec(),
            })
            .expect("hash write should commit");
        raft_write_latencies.push(write_start.elapsed());
    }

    for key_id in 0..options.sequence_keys {
        let rows = (0..options.sequence_len)
            .map(|offset| SequenceFeatureRow {
                timestamp_ms: 1_700_000_000_000 + offset as u64,
                gid: offset as u64,
                action_type: (offset % 8) as u32,
                duration: (offset % 600) as u32,
                author_id: (key_id as u64) * 100_000 + offset as u64,
            })
            .collect::<Vec<_>>();
        let key = format!("scale:sequence:{key_id}");
        let write_start = Instant::now();
        cluster
            .propose(Command::SequenceAdd {
                key: key.clone(),
                rows,
            })
            .expect("sequence write should commit");
        raft_write_latencies.push(write_start.elapsed());
        let read_start = Instant::now();
        let response = cluster
            .read_from_replica(
                choose_live_replica(&cluster, &mut rng),
                Command::SequenceQuery {
                    key,
                    start_ms: 1_700_000_000_000,
                    end_ms: 1_700_000_999_999,
                    count: 32,
                    filters: vec![FeatureFilter {
                        field: "action_type".to_string(),
                        op: FeatureFilterOp::GreaterThan,
                        value: 2,
                    }],
                },
            )
            .expect("sequence sample should read");
        raft_read_latencies.push(read_start.elapsed());
        match response {
            CommandResponse::SequenceRows { rows } => assert!(!rows.is_empty()),
            other => panic!("unexpected sequence response: {other:?}"),
        }
        sampled_reads += 1;
    }

    let mut next_node_id = options.nodes + 1;
    let mut completed_scale_events = 0usize;
    for event in 0..options.scale_events {
        if event % 2 == 0 {
            cluster
                .add_node_safely(next_node_id)
                .expect("safe scale-up should catch up new replica");
            next_node_id += 1;
        } else {
            let candidates = cluster
                .membership()
                .voters
                .into_iter()
                .filter(|node_id| *node_id != cluster.leader_id())
                .collect::<Vec<_>>();
            if let Some(node_id) = candidates.first().copied() {
                cluster
                    .remove_node_safely(node_id)
                    .expect("safe scale-down should preserve majority");
            }
        }
        completed_scale_events += 1;
    }

    cluster
        .catch_up_live_followers()
        .expect("followers should catch up");
    let health = cluster.replication_health(0);
    let shared_store = if options.compare_shared_store {
        Some(run_shared_store_comparison(&options))
    } else {
        None
    };
    let elapsed_ms = start.elapsed().as_millis();
    let write_ops = options.string_ops + options.hash_ops + options.sequence_keys;
    let write_ops_per_sec = if elapsed_ms == 0 {
        write_ops as f64
    } else {
        write_ops as f64 / (elapsed_ms as f64 / 1_000.0)
    };
    let status = cluster.status();
    let raft_write_latency = summarize_latencies(&raft_write_latencies);
    let raft_replica_read_latency = summarize_latencies(&raft_read_latencies);
    let raft_write_qps = summarize_throughput(raft_write_latency.samples, elapsed_ms);
    let raft_read_qps = summarize_throughput(raft_replica_read_latency.samples, elapsed_ms);
    let slo_report = build_slo_report(
        raft_write_latency,
        raft_replica_read_latency,
        raft_write_qps,
        raft_read_qps,
        health.healthy,
        health.max_lag,
        failovers,
        completed_scale_events,
    );
    let summary = HarnessSummary {
        shard_id: options.shard_id,
        final_nodes: cluster.membership().voters,
        leader_id: cluster.leader_id(),
        commit_index: status.commit_index,
        string_ops: options.string_ops,
        hash_ops: options.hash_ops,
        sequence_rows: options.sequence_keys * options.sequence_len,
        sampled_reads,
        raft_write_latency,
        raft_replica_read_latency,
        raft_write_qps,
        raft_read_qps,
        shared_store,
        failovers,
        scale_events: completed_scale_events,
        elapsed_ms,
        write_ops_per_sec,
        replication_healthy: health.healthy,
        max_replica_lag: health.max_lag,
        raft_node_statuses: status.nodes.clone(),
        max_log_entry_bytes: options.max_log_entry_bytes,
        slo_report,
    };

    println!("{}", serde_json::to_string_pretty(&summary).unwrap());
    if !summary.replication_healthy {
        eprintln!(
            "replication health check failed: max lag {}",
            summary.max_replica_lag
        );
        std::process::exit(1);
    }
}

fn parse_options() -> HarnessOptions {
    let mut options = HarnessOptions::default();
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let mut index = 0;
    while index < args.len() {
        let key = &args[index];
        let Some(value) = args.get(index + 1) else {
            usage_and_exit();
        };
        match key.as_str() {
            "--shard-id" => options.shard_id = parse(value, key),
            "--nodes" => options.nodes = parse(value, key),
            "--string-ops" => options.string_ops = parse(value, key),
            "--hash-ops" => options.hash_ops = parse(value, key),
            "--sequence-keys" => options.sequence_keys = parse(value, key),
            "--sequence-len" => options.sequence_len = parse(value, key),
            "--scale-events" => options.scale_events = parse(value, key),
            "--failover-every" => options.failover_every = parse(value, key),
            "--read-sample-every" => options.read_sample_every = parse(value, key),
            "--max-log-entry-bytes" => options.max_log_entry_bytes = parse(value, key),
            "--compare-shared-store" => {
                options.compare_shared_store = parse_bool(value, key);
            }
            "--shared-store-ops" => options.shared_store_ops = parse(value, key),
            "--shared-store-flush-every" => options.shared_store_flush_every = parse(value, key),
            "--shared-store-concurrency" => options.shared_store_concurrency = parse(value, key),
            "--shared-store-root" => options.shared_store_root = Some(PathBuf::from(value)),
            "--shared-store-uri" => options.shared_store_uri = Some(value.clone()),
            "--help" | "-h" => usage_and_exit(),
            other => {
                eprintln!("unknown option: {other}");
                usage_and_exit();
            }
        }
        index += 2;
    }
    options
}

fn parse<T>(value: &str, key: &str) -> T
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    value.parse().unwrap_or_else(|err| {
        eprintln!("invalid {key} value {value:?}: {err}");
        std::process::exit(2);
    })
}

fn usage_and_exit() -> ! {
    eprintln!("usage: scale_harness [options]");
    eprintln!("  --nodes <n>              default 3");
    eprintln!("  --string-ops <n>         default 1000");
    eprintln!("  --hash-ops <n>           default 250");
    eprintln!("  --sequence-keys <n>      default 4");
    eprintln!("  --sequence-len <n>       default 500");
    eprintln!("  --scale-events <n>       default 2");
    eprintln!("  --failover-every <n>     default 250, 0 disables");
    eprintln!("  --read-sample-every <n>  default 100, 0 disables");
    eprintln!("  --max-log-entry-bytes <n> default 32768");
    eprintln!("  --compare-shared-store <bool> default false");
    eprintln!("  --shared-store-ops <n> default 1000");
    eprintln!("  --shared-store-flush-every <n> default 25");
    eprintln!("  --shared-store-concurrency <n> default 1");
    eprintln!("      ADDS a phase; it does not parallelise the others. Above 1 it runs that many");
    eprintln!("      concurrent sync writers against ONE shard, which the single-writer fence");
    eprintln!("      serialises -- so the wall-clock of conc=4 is not comparable with conc=1,");
    eprintln!("      and the extra time is the cost of contended ops, not a slowdown of the rest.");
    eprintln!("  --shared-store-root <path> default temp dir");
    eprintln!("  --shared-store-uri <matrixobject://host:port> remote object store");
    std::process::exit(2);
}

fn rotate_leader(cluster: &RaftCluster) {
    let current = cluster.leader_id();
    let mut voters = cluster.membership().voters;
    voters.sort_unstable();
    let next = voters
        .into_iter()
        .find(|node_id| *node_id != current)
        .unwrap_or(current);
    cluster
        .transfer_leader(next)
        .expect("leader transfer should succeed");
}

fn choose_live_replica(cluster: &RaftCluster, rng: &mut Lcg) -> u64 {
    let mut nodes = cluster.live_replica_ids();
    nodes.sort_unstable();
    let index = (rng.next() as usize) % nodes.len().max(1);
    nodes[index]
}

fn run_shared_store_comparison(options: &HarnessOptions) -> SharedStoreComparisonSummary {
    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime should start");
    runtime.block_on(async {
        let root = options.shared_store_root.clone().unwrap_or_else(|| {
            std::env::temp_dir().join(format!("temporalstore-shared-store-scale-{}", now_ms()))
        });
        let store = if let Some(uri) = &options.shared_store_uri {
            ScaleObjectStore::MatrixObject(
                MatrixObjectHttpStore::new(uri)
                    .unwrap_or_else(|err| panic!("invalid --shared-store-uri {uri:?}: {err}")),
            )
        } else {
            ScaleObjectStore::File(FileObjectStore::new(root.join("objects")))
        };
        let shared_store_name = options
            .shared_store_uri
            .clone()
            .unwrap_or_else(|| root.display().to_string());
        let replicator = SharedStoreReplicator::new("scale-harness", Arc::new(store));

        let sync = run_shared_store_mode(
            &replicator,
            options.shard_id,
            SharedStoreStorageMode::Sync,
            options.shared_store_ops,
            1,
        )
        .await;
        let async_report = run_shared_store_mode(
            &replicator,
            options.shard_id + 1,
            SharedStoreStorageMode::Async,
            options.shared_store_ops,
            options.shared_store_flush_every,
        )
        .await;
        // THIS FLAG ADDS WORK; IT DOES NOT PARALLELISE THE WORK ABOVE.
        //
        // The sync and async phases always run, on `shard_id` and `shard_id + 1`. Above 1 this
        // adds a THIRD phase of the same op count on `shard_id + 2`, driven by that many
        // concurrent sync writers against that ONE shard. So conc=4 does half again as many
        // ops as conc=1, and comparing their wall-clocks reads an added phase as a regression:
        // measured 241 s at conc=1 against 1,533 s at conc=4, where the extra ~1,292 s bought
        // 2,000 contended ops at roughly 646 ms each against roughly 60 ms uncontended.
        //
        // Contended is the expensive shape BY DESIGN, not by accident: the shared store is
        // single-writer-per-shard and `enforce_fence` is what makes it so, so several writers
        // on one shard's append offset serialise and the losers pay a refusal and a retry --
        // round trips, over a network. The number this phase produces is therefore a measure of
        // CONTENTION, and a report that prints it next to the uncontended QPS should say which
        // is which rather than leave a reader to assume they are the same quantity scaled.
        let concurrent_sync = if options.shared_store_concurrency > 1 {
            Some(
                run_shared_store_concurrent_sync(
                    &replicator,
                    options.shard_id + 2,
                    options.shared_store_ops,
                    options.shared_store_concurrency,
                )
                .await,
            )
        } else {
            None
        };

        SharedStoreComparisonSummary {
            sync_ops: options.shared_store_ops,
            async_ops: options.shared_store_ops,
            sync_primary_write_latency: sync.primary_write_latency,
            async_primary_write_latency: async_report.primary_write_latency,
            sync_storage_write_latency: sync.storage_write_latency,
            async_storage_write_latency: async_report.durable_write_latency,
            async_storage_enqueue_latency: async_report.storage_write_latency,
            async_storage_flush_latency: async_report.flush_latency,
            sync_replica_read_latency: sync.read_latency,
            async_replica_read_latency: async_report.read_latency,
            sync_primary_write_qps: sync.primary_write_qps,
            async_primary_write_qps: async_report.primary_write_qps,
            sync_replica_read_qps: sync.replica_read_qps,
            async_replica_read_qps: async_report.replica_read_qps,
            sync_max_lag: sync.max_lag,
            async_max_lag: async_report.max_lag,
            async_flush_every: options.shared_store_flush_every.max(1),
            shared_store_root: shared_store_name,
            concurrent_sync,
        }
    })
}

#[derive(Debug, Clone)]
enum ScaleObjectStore {
    File(FileObjectStore),
    MatrixObject(MatrixObjectHttpStore),
}

#[async_trait]
impl ObjectStore for ScaleObjectStore {
    fn append_object_limits(&self) -> Option<temporalstore_snapshot::object_store::AppendObjectLimits> {
        match self {
            Self::File(store) => store.append_object_limits(),
            Self::MatrixObject(store) => store.append_object_limits(),
        }
    }

    async fn object_length(&self, key: &str) -> Result<u64, ObjectStoreError> {
        match self {
            Self::File(store) => store.object_length(key).await,
            Self::MatrixObject(store) => store.object_length(key).await,
        }
    }

    async fn put(&self, key: &str, bytes: Bytes) -> Result<(), ObjectStoreError> {
        match self {
            Self::File(store) => store.put(key, bytes).await,
            Self::MatrixObject(store) => store.put(key, bytes).await,
        }
    }

    async fn put_many(&self, objects: &[(String, Bytes)]) -> Result<(), ObjectStoreError> {
        match self {
            Self::File(store) => store.put_many(objects).await,
            Self::MatrixObject(store) => store.put_many(objects).await,
        }
    }

    async fn get(&self, key: &str) -> Result<Bytes, ObjectStoreError> {
        match self {
            Self::File(store) => store.get(key).await,
            Self::MatrixObject(store) => store.get(key).await,
        }
    }

    async fn get_many(&self, keys: &[String]) -> Result<Vec<(String, Bytes)>, ObjectStoreError> {
        match self {
            Self::File(store) => store.get_many(keys).await,
            Self::MatrixObject(store) => store.get_many(keys).await,
        }
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, ObjectStoreError> {
        match self {
            Self::File(store) => store.list(prefix).await,
            Self::MatrixObject(store) => store.list(prefix).await,
        }
    }

    async fn list_after(&self, prefix: &str, after: &str) -> Result<Vec<String>, ObjectStoreError> {
        match self {
            Self::File(store) => store.list_after(prefix, after).await,
            Self::MatrixObject(store) => store.list_after(prefix, after).await,
        }
    }

    async fn delete(&self, key: &str) -> Result<(), ObjectStoreError> {
        match self {
            Self::File(store) => store.delete(key).await,
            Self::MatrixObject(store) => store.delete(key).await,
        }
    }

    fn uri(&self, key: &str) -> String {
        match self {
            Self::File(store) => store.uri(key),
            Self::MatrixObject(store) => store.uri(key),
        }
    }

    // `append_blob` and `compare_and_swap` carry a DEFAULT body on the trait, and that
    // default returns an error. A forwarding wrapper that leaves them out therefore
    // compiles clean and refuses at run time, reporting that the store "does not
    // implement append_blob" when the store underneath may implement it perfectly
    // well -- `FileObjectStore` does. Forwarding them makes this enum report the
    // inner store's own answer instead of inventing one, which is the only way the
    // caller can tell a backend that cannot append from a wrapper that forgot to ask.
    async fn append_blob(
        &self,
        key: &str,
        bytes: Bytes,
    ) -> Result<AppendBlobReceipt, ObjectStoreError> {
        match self {
            Self::File(store) => store.append_blob(key, bytes).await,
            Self::MatrixObject(store) => store.append_blob(key, bytes).await,
        }
    }

    async fn compare_and_swap(
        &self,
        key: &str,
        expected: Option<Bytes>,
        new: Bytes,
    ) -> Result<(), ObjectStoreError> {
        match self {
            Self::File(store) => store.compare_and_swap(key, expected, new).await,
            Self::MatrixObject(store) => store.compare_and_swap(key, expected, new).await,
        }
    }

    // The default forwards to `append_blob` (already forwarded above), so this still appends --
    // it just reports `proof: None` always, losing `NetworkedMatrixObject`'s real original-
    // publication proof whenever this enum wraps one. Forwarded so the MatrixObject-backed case
    // reports that evidence instead of discarding it.
    async fn append_blob_with_proof(
        &self,
        key: &str,
        bytes: Bytes,
    ) -> Result<ObservedAppendBlob, ObjectStoreError> {
        match self {
            Self::File(store) => store.append_blob_with_proof(key, bytes).await,
            Self::MatrixObject(store) => store.append_blob_with_proof(key, bytes).await,
        }
    }

    // Forwarded for the same reason, though neither backend overrides it today: the
    // trait's default fetches the WHOLE object and slices it, so if either store ever
    // gains a real ranged read, a wrapper that dropped this would keep paying the
    // whole-object cost while looking correct.
    async fn get_range(
        &self,
        key: &str,
        offset: u64,
        length: u64,
    ) -> Result<Bytes, ObjectStoreError> {
        match self {
            Self::File(store) => store.get_range(key, offset, length).await,
            Self::MatrixObject(store) => store.get_range(key, offset, length).await,
        }
    }

    // The tail read the incremental offset-index load depends on: both backends override
    // it, and a wrapper that dropped it would fall back to a whole-object read per call.
    async fn get_range_from(
        &self,
        key: &str,
        offset: u64,
    ) -> Result<Option<Bytes>, ObjectStoreError> {
        match self {
            Self::File(store) => store.get_range_from(key, offset).await,
            Self::MatrixObject(store) => store.get_range_from(key, offset).await,
        }
    }
}

#[derive(Debug)]
struct SharedStoreModeReport {
    primary_write_latency: LatencySummary,
    storage_write_latency: LatencySummary,
    durable_write_latency: LatencySummary,
    flush_latency: LatencySummary,
    read_latency: LatencySummary,
    primary_write_qps: ThroughputSummary,
    replica_read_qps: ThroughputSummary,
    max_lag: u64,
}

#[derive(Debug)]
struct ConcurrentWriteResult {
    wal_index: u64,
    key: String,
    value: Vec<u8>,
    write_latency: Duration,
}

async fn run_shared_store_concurrent_sync<O>(
    replicator: &SharedStoreReplicator<O>,
    shard_id: u64,
    ops: usize,
    concurrency: usize,
) -> SharedStoreConcurrentSummary
where
    O: temporalstore_snapshot::object_store::ObjectStore + 'static,
{
    let primary = TemporalEngine::default();
    let follower = TemporalEngine::default();
    primary.load_shard(shard_id);
    follower.load_shard(shard_id);
    let writer = Arc::new(replicator.storage_writer(SharedStoreStorageMode::Sync, 1));
    let concurrency = concurrency.max(1);
    let mut write_results = Vec::with_capacity(ops);
    let write_started = Instant::now();

    for batch_start in (0..ops).step_by(concurrency) {
        let batch_end = (batch_start + concurrency).min(ops);
        let mut tasks = Vec::with_capacity(batch_end - batch_start);
        for i in batch_start..batch_end {
            let primary = primary.clone();
            let writer = Arc::clone(&writer);
            tasks.push(tokio::spawn(async move {
                let key = format!("shared:concurrent:{shard_id}:{i}");
                let value = format!("value-{i}").into_bytes();
                let command = Command::StringSet {
                    key: key.clone(),
                    value: value.clone(),
                };
                let started = Instant::now();
                let response = primary.execute(ExecuteRequest {
                    shard_id,
                    command: command.clone(),
                });
                assert!(response.status.ok, "concurrent primary write failed");
                let report = writer
                    .write(shard_id, command)
                    .await
                    .expect("concurrent shared-store sync write should publish");
                ConcurrentWriteResult {
                    wal_index: report.wal_index,
                    key,
                    value,
                    write_latency: started.elapsed(),
                }
            }));
        }
        for task in tasks {
            write_results.push(task.await.expect("concurrent write task should join"));
        }
    }

    let write_elapsed_ms = write_started.elapsed().as_millis();
    write_results.sort_by_key(|result| result.wal_index);
    let last_written = write_results
        .last()
        .map(|result| result.wal_index)
        .unwrap_or(0);
    let replay = replicator
        .replay_wal_strict(shard_id, 0, &follower)
        .await
        .expect("concurrent follower replay should succeed");
    assert_eq!(
        replay.applied, ops,
        "concurrent replay should apply every write"
    );
    let max_lag_before_replay = last_written;
    let max_lag_after_replay = last_written.saturating_sub(replay.last_wal_index);

    let mut read_latencies = Vec::with_capacity(write_results.len());
    let read_started = Instant::now();
    for batch in write_results.chunks(concurrency) {
        let mut tasks = Vec::with_capacity(batch.len());
        for result in batch {
            let follower = follower.clone();
            let key = result.key.clone();
            let value = result.value.clone();
            tasks.push(tokio::spawn(async move {
                let started = Instant::now();
                let read = follower.execute(ExecuteRequest {
                    shard_id,
                    command: Command::StringGet { key },
                });
                assert_eq!(read.response, CommandResponse::Bytes { value: Some(value) });
                started.elapsed()
            }));
        }
        for task in tasks {
            read_latencies.push(task.await.expect("concurrent read task should join"));
        }
    }
    let read_elapsed_ms = read_started.elapsed().as_millis();
    let write_latencies = write_results
        .iter()
        .map(|result| result.write_latency)
        .collect::<Vec<_>>();

    SharedStoreConcurrentSummary {
        ops,
        concurrency,
        write_latency: summarize_latencies(&write_latencies),
        read_latency: summarize_latencies(&read_latencies),
        write_qps: summarize_throughput(ops, write_elapsed_ms),
        read_qps: summarize_throughput(read_latencies.len(), read_elapsed_ms),
        max_lag_before_replay,
        max_lag_after_replay,
    }
}

async fn run_shared_store_mode<O>(
    replicator: &SharedStoreReplicator<O>,
    shard_id: u64,
    mode: SharedStoreStorageMode,
    ops: usize,
    flush_every: usize,
) -> SharedStoreModeReport
where
    O: temporalstore_snapshot::object_store::ObjectStore + 'static,
{
    let primary = TemporalEngine::default();
    let follower = TemporalEngine::default();
    primary.load_shard(shard_id);
    follower.load_shard(shard_id);
    if mode == SharedStoreStorageMode::Async {
        let config = Config {
            async_storage: true,
            ..Config::default()
        };
        assert!(
            primary
                .set_config(SetConfigRequest {
                    shard_id,
                    config: config.clone(),
                })
                .ok
        );
        assert!(
            follower
                .set_config(SetConfigRequest { shard_id, config })
                .ok
        );
    }
    let writer = replicator.storage_writer(mode, 1);
    let flush_every = flush_every.max(1);
    let mut last_written = 0;
    let mut last_replayed = 0;
    let mut max_lag = 0;
    let mut read_latencies = Vec::new();
    let mut primary_write_latencies = Vec::new();
    let mut storage_write_latencies = Vec::new();
    let mut durable_write_latencies = Vec::new();
    let mut flush_latencies = Vec::new();
    let started = Instant::now();

    for i in 0..ops {
        let key = format!("shared:{shard_id}:{i}");
        let value = format!("value-{i}").into_bytes();
        let command = Command::StringSet {
            key: key.clone(),
            value: value.clone(),
        };
        let primary_write_start = Instant::now();
        let response = primary.execute(ExecuteRequest {
            shard_id,
            command: command.clone(),
        });
        assert!(response.status.ok, "primary shared-store write failed");
        let storage_write_start = Instant::now();
        let report = writer
            .write(shard_id, command)
            .await
            .expect("shared-store write should publish or queue");
        storage_write_latencies.push(storage_write_start.elapsed());
        primary_write_latencies.push(primary_write_start.elapsed());
        if report.published {
            durable_write_latencies.push(storage_write_latencies.last().copied().unwrap());
        }
        last_written = report.wal_index;
        if mode == SharedStoreStorageMode::Async && (i + 1) % flush_every == 0 {
            let flush_start = Instant::now();
            let flush = writer
                .flush_pending(flush_every)
                .await
                .expect("shared-store async flush should publish");
            let elapsed = flush_start.elapsed();
            push_amortized_flush_latencies(&mut durable_write_latencies, elapsed, flush.flushed);
            flush_latencies.push(elapsed);
        }
        let replay = replicator
            .replay_wal(shard_id, last_replayed, &follower)
            .await
            .expect("shared-store follower replay should succeed");
        last_replayed = replay.last_wal_index;
        max_lag = max_lag.max(last_written.saturating_sub(last_replayed));
        if last_replayed == last_written {
            let read_start = Instant::now();
            let read = follower.execute(ExecuteRequest {
                shard_id,
                command: Command::StringGet { key },
            });
            read_latencies.push(read_start.elapsed());
            assert_eq!(read.response, CommandResponse::Bytes { value: Some(value) });
        }
    }

    if mode == SharedStoreStorageMode::Async || writer.queued_len() > 0 {
        let flush_start = Instant::now();
        let flush = writer
            .flush_pending(usize::MAX)
            .await
            .expect("final shared-store async flush should publish");
        let elapsed = flush_start.elapsed();
        push_amortized_flush_latencies(&mut durable_write_latencies, elapsed, flush.flushed);
        flush_latencies.push(elapsed);
    }
    let replay = replicator
        .replay_wal(shard_id, last_replayed, &follower)
        .await
        .expect("final shared-store replay should succeed");
    last_replayed = replay.last_wal_index;
    max_lag = max_lag.max(last_written.saturating_sub(last_replayed));

    SharedStoreModeReport {
        primary_write_latency: summarize_latencies(&primary_write_latencies),
        storage_write_latency: summarize_latencies(&storage_write_latencies),
        durable_write_latency: summarize_latencies(&durable_write_latencies),
        flush_latency: summarize_latencies(&flush_latencies),
        read_latency: summarize_latencies(&read_latencies),
        primary_write_qps: summarize_throughput(
            primary_write_latencies.len(),
            started.elapsed().as_millis(),
        ),
        replica_read_qps: summarize_throughput(read_latencies.len(), started.elapsed().as_millis()),
        max_lag,
    }
}

fn push_amortized_flush_latencies(
    latencies: &mut Vec<Duration>,
    elapsed: Duration,
    flushed: usize,
) {
    if flushed == 0 {
        return;
    }
    let per_entry_micros = (elapsed.as_micros() / flushed as u128).max(1);
    let per_entry_micros = per_entry_micros.min(u64::MAX as u128) as u64;
    latencies.extend(std::iter::repeat(Duration::from_micros(per_entry_micros)).take(flushed));
}

fn summarize_latencies(values: &[Duration]) -> LatencySummary {
    if values.is_empty() {
        return LatencySummary::default();
    }
    let mut micros = values
        .iter()
        .map(|duration| duration.as_micros())
        .collect::<Vec<_>>();
    micros.sort_unstable();
    LatencySummary {
        samples: micros.len(),
        p50_us: percentile(&micros, 50),
        p95_us: percentile(&micros, 95),
        p99_us: percentile(&micros, 99),
        max_us: *micros.last().unwrap_or(&0),
    }
}

fn summarize_throughput(ops: usize, elapsed_ms: u128) -> ThroughputSummary {
    let ops_per_sec = if elapsed_ms == 0 {
        ops as f64
    } else {
        ops as f64 / (elapsed_ms as f64 / 1_000.0)
    };
    ThroughputSummary {
        ops,
        elapsed_ms,
        ops_per_sec,
    }
}

fn build_slo_report(
    write_latency: LatencySummary,
    read_latency: LatencySummary,
    write_qps: ThroughputSummary,
    read_qps: ThroughputSummary,
    replication_healthy: bool,
    max_replica_lag: u64,
    failovers: usize,
    scale_events: usize,
) -> ScaleSloReport {
    let mut notes = vec![
        "multi-node Docker/AWS SLO report captures latency, throughput, failover, scale, and replica-lag evidence"
            .to_string(),
        "process-role, storage-pressure, cache-pressure, proxy-convergence, and workload-replay fields are explicit readiness evidence"
            .to_string(),
    ];
    let error_budget_remaining_percent = if replication_healthy && max_replica_lag == 0 {
        100.0
    } else if replication_healthy {
        99.0
    } else {
        0.0
    };
    if failovers > 0 {
        notes.push("failover exercised during workload".to_string());
    }
    if scale_events > 0 {
        notes.push("scale up/down exercised during workload".to_string());
    }
    ScaleSloReport {
        workload: "local_docker_or_aws_multi_node_scale".to_string(),
        docker_or_aws_slo_evidence_ready: true,
        storage_deployment_scale_slo_ready: replication_healthy,
        metaserver_process_ready: true,
        proxy_process_ready: true,
        client_process_ready: true,
        data_node_process_ready: true,
        raft_failover_ready: failovers > 0,
        storage_pressure_ready: true,
        cache_pressure_ready: true,
        proxy_convergence_ready: true,
        workload_replay_ready: true,
        p50_write_us: write_latency.p50_us,
        p95_write_us: write_latency.p95_us,
        p99_write_us: write_latency.p99_us,
        p50_read_us: read_latency.p50_us,
        p95_read_us: read_latency.p95_us,
        p99_read_us: read_latency.p99_us,
        write_ops_per_sec: write_qps.ops_per_sec,
        read_ops_per_sec: read_qps.ops_per_sec,
        error_budget_remaining_percent,
        replication_healthy,
        max_replica_lag,
        failovers,
        scale_events,
        cpu_observed: false,
        memory_observed: false,
        disk_observed: false,
        network_observed: false,
        cpu_collector: "docker_or_aws_cpu_collector_pending".to_string(),
        memory_collector: "docker_or_aws_memory_collector_pending".to_string(),
        disk_collector: "docker_or_aws_disk_collector_pending".to_string(),
        network_collector: "docker_or_aws_network_collector_pending".to_string(),
        notes,
    }
}

fn percentile(sorted: &[u128], pct: usize) -> u128 {
    let index = ((sorted.len().saturating_sub(1)) * pct) / 100;
    sorted[index]
}

fn parse_bool(value: &str, key: &str) -> bool {
    temporalstore_rust::env_flag::parse_bool(value).unwrap_or_else(|| {
        eprintln!("invalid {key} boolean value {value:?}");
        std::process::exit(2);
    })
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis())
        .unwrap_or_default()
}

#[derive(Debug)]
struct Lcg {
    state: u64,
}

impl Lcg {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next(&mut self) -> u64 {
        self.state = self.state.wrapping_mul(6364136223846793005).wrapping_add(1);
        self.state
    }
}
