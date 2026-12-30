// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

// A genuinely replicated QPS/latency benchmark: spawns real `raft_node` OS
// processes (3 per shard, true multi-process Raft replication over HTTP,
// each process its own address space) and drives write-only and read-only
// phases against each shard's elected leader, the way the client_scale_harness
// companion benchmark drives unreplicated servers. Unlike that harness, every
// write here is only counted once a majority of a real 3-node group has
// committed it.

use std::fs;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command as ProcessCommand, Stdio};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use serde::Serialize;
use temporalstore_rust::http::{get_json_with_options, post_json_with_options, HttpRequestOptions};
use temporalstore_rust::{
    Command, CommandResponse, DistributedRaftCommandResponse, DistributedRaftProposeRequest,
    DistributedRaftReadRequest, ProductionRaftNode, RaftClusterStatus, RaftNodeId, Status,
};

#[derive(Debug, Clone)]
struct HarnessOptions {
    shards: u64,
    threads_per_shard: usize,
    ops_per_thread: usize,
    value_bytes: usize,
    base_port: u16,
    root: PathBuf,
}

impl Default for HarnessOptions {
    fn default() -> Self {
        Self {
            shards: 8,
            threads_per_shard: 4,
            ops_per_thread: 300,
            value_bytes: 64,
            base_port: 31_000,
            root: PathBuf::from("target/raft-replicated-bench"),
        }
    }
}

#[derive(Debug, Default, Serialize)]
struct LatencySummary {
    samples: usize,
    p50_us: u128,
    p95_us: u128,
    p99_us: u128,
    max_us: u128,
}

#[derive(Debug, Serialize)]
struct PhaseSummary {
    attempted_ops: usize,
    successful_ops: usize,
    failed_ops: usize,
    elapsed_ms: u128,
    ops_per_sec: f64,
    latency: LatencySummary,
}

#[derive(Debug, Serialize)]
struct ReplicatedScaleSummary {
    shards: u64,
    replication_factor: usize,
    raft_node_processes: usize,
    threads_per_shard: usize,
    total_threads: usize,
    ops_per_thread: usize,
    write_phase: PhaseSummary,
    read_phase: PhaseSummary,
}

struct ShardGroup {
    shard_id: u64,
    nodes: Vec<ProductionRaftNode>,
    children: Vec<ChildNode>,
    leader: RwLock<(RaftNodeId, String)>,
}

struct ChildNode {
    #[allow(dead_code)]
    node_id: RaftNodeId,
    child: Child,
}

impl Drop for ChildNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn main() {
    let options = parse_options();
    fs::create_dir_all(&options.root).expect("failed to create harness root");
    let raft_node_bin = raft_node_binary();

    let groups: Vec<Arc<ShardGroup>> = (1..=options.shards)
        .map(|shard_id| Arc::new(spawn_shard_group(&raft_node_bin, &options, shard_id)))
        .collect();

    for group in &groups {
        for node in &group.children_addrs() {
            wait_for_http(node);
        }
        wait_for_leader(group);
    }

    eprintln!(
        "{} shard groups elected leaders; {} raft_node processes running",
        groups.len(),
        groups.len() * 3
    );

    let write_phase = run_phase(&groups, &options, Phase::Write);
    let read_phase = run_phase(&groups, &options, Phase::Read);

    let summary = ReplicatedScaleSummary {
        shards: options.shards,
        replication_factor: 3,
        raft_node_processes: groups.len() * 3,
        threads_per_shard: options.threads_per_shard,
        total_threads: options.threads_per_shard * groups.len(),
        ops_per_thread: options.ops_per_thread,
        write_phase,
        read_phase,
    };
    println!(
        "{}",
        serde_json::to_string_pretty(&summary).expect("summary should serialize")
    );
}

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Write,
    Read,
}

fn run_phase(groups: &[Arc<ShardGroup>], options: &HarnessOptions, phase: Phase) -> PhaseSummary {
    let start = Instant::now();
    let mut handles = Vec::new();
    for group in groups {
        for thread_idx in 0..options.threads_per_shard {
            let group = Arc::clone(group);
            let options = options.clone();
            handles.push(thread::spawn(move || {
                run_worker(&group, thread_idx, &options, phase)
            }));
        }
    }
    let mut latencies = Vec::new();
    let mut successful = 0usize;
    let mut failed = 0usize;
    for handle in handles {
        let (ok, err, mut durations) = handle.join().expect("worker thread panicked");
        successful += ok;
        failed += err;
        latencies.append(&mut durations);
    }
    let elapsed_ms = start.elapsed().as_millis();
    PhaseSummary {
        attempted_ops: successful + failed,
        successful_ops: successful,
        failed_ops: failed,
        elapsed_ms,
        ops_per_sec: if elapsed_ms == 0 {
            successful as f64
        } else {
            successful as f64 / (elapsed_ms as f64 / 1_000.0)
        },
        latency: summarize_latencies(&latencies),
    }
}

fn run_worker(
    group: &ShardGroup,
    thread_idx: usize,
    options: &HarnessOptions,
    phase: Phase,
) -> (usize, usize, Vec<Duration>) {
    let mut ok = 0usize;
    let mut err = 0usize;
    let mut durations = Vec::with_capacity(options.ops_per_thread);
    let value = vec![b'v'; options.value_bytes];
    for op in 0..options.ops_per_thread {
        let key = format!("bench:shard{}:t{}:op{}", group.shard_id, thread_idx, op);
        let command = match phase {
            Phase::Write => Command::StringSet {
                key: key.clone(),
                value: value.clone(),
            },
            Phase::Read => Command::StringGet { key: key.clone() },
        };
        let op_start = Instant::now();
        match propose_or_read(group, command, phase) {
            Ok(response) if response.status.ok => {
                let valid = match phase {
                    Phase::Write => true,
                    Phase::Read => matches!(
                        &response.response,
                        CommandResponse::Bytes { value: Some(bytes) } if *bytes == value
                    ),
                };
                if valid {
                    ok += 1;
                    durations.push(op_start.elapsed());
                } else {
                    err += 1;
                }
            }
            _ => err += 1,
        }
    }
    (ok, err, durations)
}

fn propose_or_read(
    group: &ShardGroup,
    command: Command,
    phase: Phase,
) -> Result<DistributedRaftCommandResponse, ()> {
    for attempt in 0..12 {
        if attempt > 0 {
            // Back off before re-resolving the leader: a transient error under load is not
            // necessarily a leadership change, and hammering /raft/status in a tight loop only
            // adds to the contention we're trying to tolerate.
            thread::sleep(Duration::from_millis(50 * attempt as u64));
        }
        let (leader_id, leader_addr) = group.leader.read().expect("leader lock poisoned").clone();
        let result = match phase {
            Phase::Write => post_json_with_options::<_, DistributedRaftCommandResponse>(
                &leader_addr,
                "/raft/propose",
                &DistributedRaftProposeRequest {
                    command: command.clone(),
                },
                request_options(),
            ),
            Phase::Read => post_json_with_options::<_, DistributedRaftCommandResponse>(
                &leader_addr,
                "/raft/read",
                &DistributedRaftReadRequest {
                    node_id: leader_id,
                    command: command.clone(),
                },
                request_options(),
            ),
        };
        match result {
            Ok(response) if response.status.ok => return Ok(response),
            _ => {
                // The leader may have changed (election, or we picked a follower at
                // startup race); re-resolve it and retry rather than failing the op.
                if refresh_leader(group) {
                    continue;
                }
                return Err(());
            }
        }
    }
    Err(())
}

impl ShardGroup {
    fn children_addrs(&self) -> Vec<String> {
        self.nodes.iter().map(|node| node.addr.clone()).collect()
    }
}

fn spawn_shard_group(raft_node_bin: &PathBuf, options: &HarnessOptions, shard_id: u64) -> ShardGroup {
    let base = options.base_port as u32 + (shard_id as u32) * 10;
    let nodes: Vec<ProductionRaftNode> = (1..=3)
        .map(|node_id| ProductionRaftNode {
            node_id,
            addr: format!("127.0.0.1:{}", base + node_id as u32),
        })
        .collect();
    let nodes_env = nodes
        .iter()
        .map(|node| format!("{}={}", node.node_id, node.addr))
        .collect::<Vec<_>>()
        .join(",");
    let group_root = options.root.join(format!("shard-{shard_id}"));
    fs::create_dir_all(&group_root).expect("failed to create shard root");

    let children = nodes
        .iter()
        .map(|node| {
            let stdout = fs::File::create(group_root.join(format!("node-{}-stdout.log", node.node_id)))
                .expect("failed to create stdout log");
            let stderr = fs::File::create(group_root.join(format!("node-{}-stderr.log", node.node_id)))
                .expect("failed to create stderr log");
            let child = ProcessCommand::new(raft_node_bin)
                .env("TS_RAFT_NODE_ID", node.node_id.to_string())
                .env("TS_RAFT_SHARD_ID", shard_id.to_string())
                .env("TS_RAFT_BIND_ADDR", &node.addr)
                .env("TS_RAFT_NODES", &nodes_env)
                .env(
                    "TS_RAFT_WAL_DIR",
                    group_root.join(format!("node-{}-wal", node.node_id)),
                )
                .env("TS_RAFT_AUTH_TOKEN", "bench-token")
                // Wide margins, not the fast-test-iteration defaults the secondary-replication
                // harness uses: under real CPU scheduling jitter (a busy shared box, or just a
                // busy production host), a tight heartbeat/election tick causes spurious
                // re-elections that look like protocol failures but are a benchmark
                // misconfiguration, not a raft defect.
                .env("TS_RAFT_HEARTBEAT_INTERVAL_MS", "200")
                .env("TS_RAFT_ELECTION_TICK_MS", "2000")
                .env("TS_RAFT_RPC_DEADLINE_MS", "5000")
                .env("TS_RAFT_RPC_RETRIES", "5")
                .env("TS_RAFT_ALLOW_PLAINTEXT", "true")
                .env("TS_RAFT_ENABLE_LOCAL_ADMIN", "true")
                .stdin(Stdio::null())
                .stdout(Stdio::from(stdout))
                .stderr(Stdio::from(stderr))
                .spawn()
                .expect("failed to spawn raft_node");
            ChildNode {
                node_id: node.node_id,
                child,
            }
        })
        .collect();

    ShardGroup {
        shard_id,
        nodes,
        children,
        leader: RwLock::new((0, String::new())),
    }
}

fn wait_for_leader(group: &ShardGroup) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        for node in &group.nodes {
            if let Ok(status) =
                get_json_with_options::<RaftClusterStatus>(&node.addr, "/raft/status", request_options())
            {
                if status.has_majority && status.leader_id != 0 {
                    if let Some(leader_node) =
                        group.nodes.iter().find(|candidate| candidate.node_id == status.leader_id)
                    {
                        *group.leader.write().expect("leader lock poisoned") =
                            (leader_node.node_id, leader_node.addr.clone());
                        return;
                    }
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "shard {} did not elect a leader in time",
            group.shard_id
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn refresh_leader(group: &ShardGroup) -> bool {
    for node in &group.nodes {
        if let Ok(status) =
            get_json_with_options::<RaftClusterStatus>(&node.addr, "/raft/status", request_options())
        {
            if status.has_majority && status.leader_id != 0 {
                if let Some(leader_node) =
                    group.nodes.iter().find(|candidate| candidate.node_id == status.leader_id)
                {
                    *group.leader.write().expect("leader lock poisoned") =
                        (leader_node.node_id, leader_node.addr.clone());
                    return true;
                }
            }
        }
    }
    false
}

fn wait_for_http(addr: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if get_json_with_options::<Status>(addr, "/health", request_options()).is_ok() {
            return;
        }
        assert!(Instant::now() < deadline, "raft node {addr} did not start");
        thread::sleep(Duration::from_millis(50));
    }
}

fn request_options() -> HttpRequestOptions {
    HttpRequestOptions {
        connect_timeout_ms: 2_000,
        io_timeout_ms: 20_000,
        max_retries: 2,
    }
}

fn raft_node_binary() -> PathBuf {
    let current = std::env::current_exe().expect("failed to resolve current executable");
    let candidate = current
        .parent()
        .expect("current executable should have a parent")
        .join(format!("raft_node{}", std::env::consts::EXE_SUFFIX));
    if !candidate.exists() {
        eprintln!(
            "missing raft_node binary at {}; run `cargo build --release -p temporalstore-rust --bin raft_node` first",
            candidate.display()
        );
        std::process::exit(2);
    }
    candidate
}

#[allow(dead_code)]
fn free_local_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("failed to bind ephemeral port");
    let addr = listener.local_addr().expect("listener should have local addr");
    drop(listener);
    format!("127.0.0.1:{}", addr.port())
}

fn summarize_latencies(latencies: &[Duration]) -> LatencySummary {
    if latencies.is_empty() {
        return LatencySummary::default();
    }
    let mut values = latencies.iter().map(Duration::as_micros).collect::<Vec<_>>();
    values.sort_unstable();
    LatencySummary {
        samples: values.len(),
        p50_us: percentile(&values, 50),
        p95_us: percentile(&values, 95),
        p99_us: percentile(&values, 99),
        max_us: *values.last().unwrap_or(&0),
    }
}

fn percentile(values: &[u128], percentile: usize) -> u128 {
    if values.is_empty() {
        return 0;
    }
    let index = ((values.len() - 1) * percentile) / 100;
    values[index]
}

fn parse_options() -> HarnessOptions {
    let mut options = HarnessOptions::default();
    let mut args = std::env::args().skip(1);
    while let Some(key) = args.next() {
        let Some(value) = args.next() else {
            usage_and_exit();
        };
        match key.as_str() {
            "--shards" => options.shards = parse(&value, &key),
            "--threads-per-shard" => options.threads_per_shard = parse(&value, &key),
            "--ops-per-thread" => options.ops_per_thread = parse(&value, &key),
            "--value-bytes" => options.value_bytes = parse(&value, &key),
            "--base-port" => options.base_port = parse(&value, &key),
            _ => usage_and_exit(),
        }
    }
    options
}

fn parse<T: std::str::FromStr>(value: &str, key: &str) -> T {
    value.parse().unwrap_or_else(|_| {
        eprintln!("invalid value for {key}: {value}");
        std::process::exit(2);
    })
}

fn usage_and_exit() -> ! {
    eprintln!("usage: raft_replicated_scale_harness [options]");
    eprintln!("  --shards <n>             default 8 (each its own real 3-node Raft group)");
    eprintln!("  --threads-per-shard <n>  default 4");
    eprintln!("  --ops-per-thread <n>     default 300");
    eprintln!("  --value-bytes <n>        default 64");
    eprintln!("  --base-port <port>       default 31000");
    std::process::exit(2);
}
