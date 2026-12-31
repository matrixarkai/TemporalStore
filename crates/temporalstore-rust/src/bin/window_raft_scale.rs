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
use std::io::Write;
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
struct AggregateCase {
    outcomes: [i64; 13],
    width: u64,
    timestamps: [u64; 4],
    starts: [u64; 4],
    ends: [u64; 4],
    present: u8,
}

impl AggregateCase {
    fn parse(line: &str) -> Self {
        let mut cells = line.split_whitespace();
        let outcomes = std::array::from_fn(|_| cells.next().unwrap().parse::<i64>().unwrap());
        assert!((0..4).contains(&outcomes[0]));
        let Some(width) = cells.next() else {
            // The original C++ corpus used one fixed geometry.
            return Self {
                outcomes,
                width: 100,
                timestamps: [200, 100, 199, 300],
                starts: [150; 4],
                ends: [200, 300, 400, 301],
                present: 15,
            };
        };
        let width = width.parse::<u64>().unwrap();
        assert!(width > 0);
        let mut times = || std::array::from_fn::<_, 4, _>(|_| {
            cells.next().unwrap().parse::<u64>().unwrap()
        });
        let timestamps = times();
        let starts = times();
        let ends = times();
        let present = cells.next().unwrap().parse::<u8>().unwrap();
        assert!(present < 16 && cells.next().is_none());
        for i in 0..4 {
            assert!(starts[i] < ends[i] && !timestamps[..i].contains(&timestamps[i]));
        }
        Self { outcomes, width, timestamps, starts, ends, present }
    }
}

#[derive(Debug, Clone)]
struct HarnessOptions {
    oracle: Option<Arc<Vec<AggregateCase>>>,
    shards: u64,
    threads_per_shard: usize,
    ops_per_thread: usize,
    key_offset: u64,
    target_qps: usize,
    base_port: u16,
    root: PathBuf,
}

impl Default for HarnessOptions {
    fn default() -> Self {
        Self {
            oracle: None,
            shards: 8,
            threads_per_shard: 4,
            ops_per_thread: 300,
            key_offset: 0,
            target_qps: 0,
            base_port: 31_000,
            root: PathBuf::from("window-raft"),
        }
    }
}

#[derive(Debug, Default, Serialize)]
struct LatencySummary {
    samples: usize,
    p50_us: u128,
    p95_us: u128,
    p99_us: u128,
    p999_us: u128,
    max_us: u128,
}

#[derive(Debug, Serialize)]
struct PhaseSummary {
    target_qps: usize,
    start_unix_us: u128,
    max_gap_us_by_shard: Vec<u128>,
    max_gap_start_us_by_shard: Vec<u128>,
    rpc_latency: LatencySummary,
    attempted_ops: usize,
    successful_ops: usize,
    failed_ops: usize,
    elapsed_ms: u128,
    ops_per_sec: f64,
    latency: LatencySummary,
}

#[derive(Debug, Serialize)]
struct ReplicatedScaleSummary {
    applied_by_shard: Vec<bool>,
    workload: String,
    restarted: bool,
    shards: u64,
    replication_factor: usize,
    raft_node_processes: usize,
    threads_per_shard: usize,
    total_threads: usize,
    ops_per_thread: usize,
    key_offset: u64,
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
    let mut options = parse_options();
    if let Some(file) = std::env::var_os("TS_AGG_ORACLE") {
        assert_eq!(options.ops_per_thread % 4, 0);
        let rows: Vec<AggregateCase> = fs::read_to_string(file)
            .unwrap()
            .lines()
            .map(AggregateCase::parse)
            .collect();
        assert_eq!(rows.len(), 4096);
        options.oracle = Some(Arc::new(rows));
    }
    assert!(options.shards > 0 && options.ops_per_thread > 0 && options.threads_per_shard > 0);
    assert!(options.shards < 1 << 16 && options.threads_per_shard <= 1 << 16);
    assert!(
        options.key_offset <= (1u64 << 32)
            && options.ops_per_thread as u64 <= (1u64 << 32) - options.key_offset
    );
    assert!(options.oracle.is_none() || options.key_offset % 4 == 0);
    assert!(u64::from(options.base_port) + options.shards * 10 + 3 <= u16::MAX as u64);
    fs::create_dir(&options.root).expect("failed to create harness root");
    let capture = std::env::var_os("TS_REPLAY_CAPTURE").map(PathBuf::from);
    if let Some(source) = &capture {
        assert!(options.oracle.is_none());
        // Always open a private copy. The capture must contain stopped nodes.
        for shard in 1..=options.shards {
            let name = format!("shard-{shard}");
            assert!(ProcessCommand::new("cp").arg("-R").arg("--")
                .arg(source.join(&name)).arg(options.root.join(name))
                .status().unwrap().success());
        }
    }
    let raft_node_bin = raft_node_binary();
    for shard in 1..=options.shards {
        for replica in 1..=3 {
            let port = u16::try_from(options.base_port as u64 + 10 * shard + replica).unwrap();
            TcpListener::bind(("127.0.0.1", port)).expect("Raft port in use");
        }
    }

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

    if let Some(source) = capture {
        let mut total = 0;
        for shard in 0..options.shards {
            for worker in 0..options.threads_per_shard {
                let path = source.join(format!("ack-{shard}-{worker}.le64"));
                let bytes = fs::metadata(path).unwrap().len();
                assert_eq!(bytes % 8, 0);
                total += (bytes / 8) as usize;
            }
        }
        assert!(total > 0);
        let mut failures = 0;
        for replica in 0..3 {
            for group in &groups {
                let node = &group.nodes[replica];
                *group.leader.write().unwrap() = (node.node_id, node.addr.clone());
            }
            let phase = run_phase(&groups, &options, Phase::Read);
            println!("replica {} {}", replica + 1, serde_json::to_string(&phase).unwrap());
            assert_eq!(phase.attempted_ops, total);
            failures += phase.failed_ops;
        }
        assert_eq!(failures, 0);
        return;
    }
    let write_phase = run_phase(&groups, &options, Phase::Write);
    if write_phase.failed_ops != 0 {
        // The read oracle assumes all writes succeeded. Preserve the measured
        // phase and partial ledgers without retrying ambiguous increments.
        eprintln!("failed_write_phase {}", serde_json::to_string(&write_phase).unwrap());
        panic!("write phase incomplete");
    }
    let groups = if std::env::var_os("TS_WINDOW_RESTART").is_some() {
        drop(groups);
        for shard in 0..options.shards {
            for worker in 0..options.threads_per_shard {
                let bytes =
                    fs::read(options.root.join(format!("ack-{shard}-{worker}.le64"))).unwrap();
                assert_eq!(bytes.len(), 8 * options.ops_per_thread);
                for (op, chunk) in bytes.chunks_exact(8).enumerate() {
                    assert_eq!(
                        u64::from_le_bytes(chunk.try_into().unwrap()),
                        ((shard + 1) << 48)
                            | ((worker as u64) << 32)
                            | (options.key_offset + op as u64)
                    );
                }
            }
            let root = options.root.join(format!("shard-{}", shard + 1));
            for entry in fs::read_dir(root).unwrap() {
                let path = entry.unwrap().path();
                if path.extension().is_some_and(|ext| ext == "log") {
                    fs::rename(&path, path.with_extension("before-restart.log")).unwrap();
                }
            }
        }
        let groups: Vec<Arc<ShardGroup>> = (1..=options.shards)
            .map(|shard_id| Arc::new(spawn_shard_group(&raft_node_bin, &options, shard_id)))
            .collect();

        for group in &groups {
            for node in &group.children_addrs() {
                wait_for_http(node);
            }
            wait_for_leader(group);
        }

        groups
    } else {
        groups
    };
    let read_phase = run_phase(&groups, &options, Phase::Read);

    let failed = write_phase.failed_ops + read_phase.failed_ops;
    let applied_by_shard: Vec<bool> = groups
        .iter()
        .map(|g| g.verify_applied(&options.root))
        .collect();
    let summary = ReplicatedScaleSummary {
        applied_by_shard,
        workload: if options.oracle.is_some() {
            "temporal_aggregate_cpp"
        } else {
            "window_rank"
        }
        .into(),
        restarted: std::env::var_os("TS_WINDOW_RESTART").is_some(),
        shards: options.shards,
        replication_factor: 3,
        raft_node_processes: groups.len() * 3,
        threads_per_shard: options.threads_per_shard,
        total_threads: options.threads_per_shard * groups.len(),
        ops_per_thread: options.ops_per_thread,
        key_offset: options.key_offset,
        write_phase,
        read_phase,
    };
    println!(
        "{}",
        serde_json::to_string_pretty(&summary).expect("summary should serialize")
    );
    assert_eq!(failed, 0);
    assert!(
        summary.applied_by_shard.iter().all(|v| *v),
        "replica convergence failed"
    );
}

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Write,
    Read,
}

fn run_phase(groups: &[Arc<ShardGroup>], options: &HarnessOptions, phase: Phase) -> PhaseSummary {
    let start_unix_us = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros();
    let start = Instant::now();
    let mut handles = Vec::new();
    for group in groups {
        for thread_idx in 0..options.threads_per_shard {
            let group = Arc::clone(group);
            let options = options.clone();
            handles.push(thread::spawn(move || {
                run_worker(&group, thread_idx, &options, phase, start)
            }));
        }
    }
    let mut latencies = Vec::new();
    let mut rpc_latencies = Vec::new();
    let mut finishes = vec![vec![start]; groups.len()];
    let mut successful = 0usize;
    let mut failed = 0usize;
    for handle in handles {
        let (ok, err, mut durations, shard, mut times, mut rpc_times) =
            handle.join().expect("worker thread panicked");
        rpc_latencies.append(&mut rpc_times);
        finishes[shard].append(&mut times);
        successful += ok;
        failed += err;
        latencies.append(&mut durations);
    }
    let elapsed_ms = start.elapsed().as_millis();
    let (max_gap_us_by_shard, max_gap_start_us_by_shard) = finishes
        .into_iter()
        .map(|mut v| {
            v.sort_unstable();
            v.windows(2)
                .map(|pair| (
                    pair[1].duration_since(pair[0]).as_micros(),
                    pair[0].duration_since(start).as_micros(),
                ))
                .max_by_key(|&(length, _)| length)
                .unwrap_or((elapsed_ms * 1000, 0))
        })
        .unzip();
    PhaseSummary {
        target_qps: options.target_qps,
        start_unix_us,
        max_gap_us_by_shard,
        max_gap_start_us_by_shard,
        rpc_latency: summarize_latencies(&rpc_latencies),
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
    start: Instant,
) -> (usize, usize, Vec<Duration>, usize, Vec<Instant>, Vec<Duration>) {
    let shard = group.shard_id as usize - 1;
    let mut ledger = (phase == Phase::Write).then(|| {
        fs::File::create_new(options.root.join(format!("ack-{shard}-{thread_idx}.le64"))).unwrap()
    });
    let mut rpc_times = Vec::with_capacity(options.ops_per_thread);
    let mut times = Vec::new();
    let mut ok = 0usize;
    let mut err = 0usize;
    let mut durations = Vec::with_capacity(options.ops_per_thread);

    let mut replay = std::collections::BTreeSet::new();
    if let Some(source) = std::env::var_os("TS_REPLAY_CAPTURE") {
        let bytes = fs::read(PathBuf::from(source).join(format!("ack-{shard}-{thread_idx}.le64"))).unwrap();
        for chunk in bytes.chunks_exact(8) {
            assert!(replay.insert(u64::from_le_bytes(chunk.try_into().unwrap())));
        }
    }
    let replaying = std::env::var_os("TS_REPLAY_CAPTURE").is_some();
    for op in 0..options.ops_per_thread {
        let id =
            (group.shard_id << 48) | ((thread_idx as u64) << 32) | (options.key_offset + op as u64);
        if replaying && !replay.remove(&id) {
            continue;
        }
        let x = 1 + (id % 97) as i64;
        let (command, expected) = if let Some(rows) = &options.oracle {
            let lane = shard * options.threads_per_shard + thread_idx;
            let index = (lane * (options.ops_per_thread / 4) + op / 4) % rows.len();
            let fixture = &rows[index];
            let case = &fixture.outcomes;
            let step = op % 4;
            let key = format!("agg-{}", id / 4);
            let metric = "events".to_owned();
            let dimensions = vec![("tenant".to_owned(), shard.to_string())];
            use temporalstore_rust::types::TemporalAggregateOp::*;
            let kind = [Count, Sum, Min, Max]
                .into_iter()
                .nth(case[0] as usize)
                .unwrap();
            let timestamp_ms = fixture.timestamps[step];
            match phase {
                Phase::Write => (
                    Command::TemporalAggregateIncr {
                        key,
                        metric,
                        dimensions,
                        timestamp_ms,
                        bucket_width_ms: fixture.width,
                        value: case[1 + 2 * step],
                        op: kind,
                        ttl_ms: None,
                    },
                    Some((case[2 + 2 * step], timestamp_ms / fixture.width * fixture.width, true)),
                ),
                Phase::Read => (
                    Command::TemporalAggregateQuery {
                        key,
                        metric,
                        dimensions,
                        bucket_width_ms: fixture.width,
                        start_ms: fixture.starts[step],
                        end_ms: fixture.ends[step],
                        op: kind,
                    },
                    Some((case[9 + step], 0, fixture.present & (1 << step) != 0)),
                ),
            }
        } else {
            let key = window_raft_fixture::key(id);
            let command = match phase {
                Phase::Write => Command::FeatureAppendWithPolicy {
                    key,
                    points: [(100, 2), (99, 50), (101, 1)]
                        .into_iter()
                        .map(|(timestamp_ms, n)| FeaturePoint {
                            timestamp_ms,
                            value: window_raft_fixture::value(id, x.min(40) * n),
                        })
                        .collect(),
                    policy: FeatureWritePolicy::MergeReduce,
                    retry_token: None,
                },
                Phase::Read => Command::WindowReduceRank {
                    key,
                    spec: WindowReduceRankSpec {
                        window: WindowReduceWindow::Between {
                            start_ms: 100,
                            end_ms: 101,
                        },
                        filters: vec![],
                        score: WindowReduceScore::Ratio {
                            numerator: "impressions".into(),
                            denominator: "clicks".into(),
                        },
                        top_k: 10,
                        project: vec![],
                        members: Default::default(),
                        anchor: Default::default(),
                        quota: Default::default(),
                        sample_info: false,
                    },
                },
            };
            (command, None)
        };
        let op_start = if options.target_qps == 0 {
            Instant::now()
        } else {
            let slot =
                (op * options.shards as usize + shard) * options.threads_per_shard + thread_idx;
            let due = start + Duration::from_secs_f64(slot as f64 / options.target_qps as f64);
            if let Some(delay) = due.checked_duration_since(Instant::now()) {
                thread::sleep(delay);
            }
            due
        };
        let sent = Instant::now();
        let result = propose_or_read(group, command, phase, id);
        rpc_times.push(sent.elapsed());
        match result {
            Ok(response) => {
                let valid = if let Some((v, ts, present)) = expected {
                    matches!(&response.response, CommandResponse::TemporalAggregate{value,bucket_start_ms,has_value,truncated:false} if *has_value==present && *value==v && *bucket_start_ms==ts)
                } else {
                    match phase {
                        Phase::Write => matches!(
                            &response.response,
                            CommandResponse::CellMergeReceipt {
                                samples_written: 3,
                                cells_created: 3,
                                cells_merged: 0,
                                ..
                            }
                        ),
                        Phase::Read => {
                            matches!(&response.response,CommandResponse::WindowReduceRanking{ranked:r} if r.refused.is_empty() && r.samples==2 && r.rows.len()==1 && r.rows[0].member==CellMemberId::U64(id) && r.rows[0].last_ms==101 && r.rows[0].lanes==[200,3*x.min(40)] && r.rows[0].score==(200/(3*x.min(40))) as f64)
                        }
                    }
                };
                if valid {
                    if let Some(file) = &mut ledger {
                        file.write_all(&id.to_le_bytes()).unwrap();
                    }
                    times.push(Instant::now());
                    ok += 1;
                    durations.push(op_start.elapsed());
                } else {
                    record_failure(id, phase, "response_mismatch");
                    err += 1;
                }
            }
            Err(()) => err += 1,
        }
    }
    assert!(replay.is_empty());
    if let Some(file) = ledger {
        file.sync_all().unwrap();
    }
    (ok, err, durations, shard, times, rpc_times)
}

fn record_failure(id: u64, phase: Phase, reason: &str) {
    // Preserve all 64 bits for consumers with floating-point JSON numbers.
    let record = serde_json::json!({
        "id": id.to_string(),
        "shard": id >> 48,
        "phase": match phase { Phase::Write => "write", Phase::Read => "read" },
        "reason": reason,
    });
    eprintln!("operation_failure {record}");
}

fn propose_or_read(
    group: &ShardGroup,
    command: Command,
    phase: Phase,
    id: u64,
) -> Result<DistributedRaftCommandResponse, ()> {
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
        failure => {
            let reason = if failure.is_err() { "rpc_error" } else { "status_error" };
            record_failure(id, phase, reason);
            // Retain the failure. A timed-out merge may have committed, so
            // never resubmit it here. Refresh routing for later proposals.
            if phase == Phase::Write && group.leader.read().unwrap().0 == leader_id {
                wait_for_leader(group);
            }
            Err(())
        }
    }
}

fn convergence_floor(
    leader: RaftNodeId,
    reference: Option<&RaftClusterStatus>,
) -> Result<u64, &'static str> {
    let status = reference.ok_or("status_unavailable")?;
    if !status.has_majority {
        return Err("no_majority");
    }
    if status.leader_id != leader {
        return Err("leader_changed");
    }
    if status.commit_index == 0 {
        return Err("empty_commit");
    }
    Ok(status.commit_index)
}

#[test]
fn convergence_requires_a_committed_reference_from_the_expected_leader() {
    let mut status = RaftClusterStatus {
        leader_id: 1,
        current_term: 2,
        commit_index: 8192,
        majority: 2,
        live_voters: 3,
        has_majority: true,
        leader_lease_valid: true,
        nodes: Vec::new(),
    };
    assert_eq!(convergence_floor(1, None), Err("status_unavailable"));
    assert_eq!(convergence_floor(1, Some(&status)), Ok(8192));
    assert_eq!(convergence_floor(2, Some(&status)), Err("leader_changed"));
    status.has_majority = false;
    assert_eq!(convergence_floor(1, Some(&status)), Err("no_majority"));
    status.has_majority = true;
    status.commit_index = 0;
    assert_eq!(convergence_floor(1, Some(&status)), Err("empty_commit"));
}

impl ShardGroup {
    // Check each process locally. A leader can only estimate how far a peer has applied.
    fn verify_applied(&self, root: &std::path::Path) -> bool {
        let (leader, addr) = self.leader.read().unwrap().clone();
        let reference = get_json_with_options::<RaftClusterStatus>(
            &addr, "/raft/status", request_options(),
        ).ok();
        let floor = match convergence_floor(leader, reference.as_ref()) {
            Ok(floor) => floor,
            Err(reason) => {
                // Preserve a failed initial probe separately. No floor was
                // established, so there is no valid replica snapshot to publish.
                let record = serde_json::json!({
                    "shard": self.shard_id,
                    "expected_leader": leader,
                    "reason": reason,
                    "reported_leader": reference.as_ref().map(|s| s.leader_id),
                    "term": reference.as_ref().map(|s| s.current_term),
                    "commit": reference.as_ref().map(|s| s.commit_index),
                    "has_majority": reference.as_ref().map(|s| s.has_majority),
                });
                eprintln!("convergence_failure {record}");
                let file = root.join(format!("shard-{}-probe-failure.json", self.shard_id));
                fs::write(file, record.to_string()).expect("save failed convergence probe");
                return false;
            }
        };
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let mut snapshots = Vec::new();
            let mut ready = true;
            for (node, child) in self.nodes.iter().zip(&self.children) {
                assert_eq!(node.node_id, child.node_id);
                match get_json_with_options::<RaftClusterStatus>(
                    &node.addr,
                    "/raft/status",
                    request_options(),
                ) {
                    Ok(status) => {
                        ready &= status.leader_id == leader
                            && status.nodes.iter().any(|n| {
                                n.node_id == node.node_id
                                    && n.alive
                                    && n.commit_index >= floor
                                    && n.applied_index >= floor
                            });
                        snapshots.push((node.node_id, child.child.id(), status));
                    }
                    Err(_) => ready = false,
                }
            }
            if ready || Instant::now() >= deadline {
                let path = root.join(format!("shard-{}-applied.json", self.shard_id));
                fs::write(
                    path,
                    serde_json::to_vec_pretty(&(floor, ready, snapshots)).unwrap(),
                )
                .unwrap();
                return ready;
            }
            thread::sleep(Duration::from_millis(100));
        }
    }

    fn children_addrs(&self) -> Vec<String> {
        self.nodes.iter().map(|node| node.addr.clone()).collect()
    }
}

fn spawn_shard_group(
    raft_node_bin: &PathBuf,
    options: &HarnessOptions,
    shard_id: u64,
) -> ShardGroup {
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
            let stdout =
                fs::File::create(group_root.join(format!("node-{}-stdout.log", node.node_id)))
                    .expect("failed to create stdout log");
            let stderr =
                fs::File::create(group_root.join(format!("node-{}-stderr.log", node.node_id)))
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
                .env("TS_RAFT_ELECTION_TICK_MS",
                    std::env::var("TS_SCALE_ELECTION_TICK_MS").unwrap_or_else(|_| "2000".into()))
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
    let started = Instant::now();
    let mut observed = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        observed.clear();
        for node in &group.nodes {
            if let Ok(status) = get_json_with_options::<RaftClusterStatus>(
                &node.addr,
                "/raft/status",
                request_options(),
            ) {
                observed.push((node.node_id, status.leader_id, status.current_term,
                    status.commit_index, status.leader_lease_valid));
                if status.has_majority
                    && status.leader_id == node.node_id
                    && status.nodes.iter().any(|local| {
                        local.node_id == node.node_id
                            && local.role == temporalstore_rust::RaftRole::Leader
                    })
                {
                    if let Some(leader_node) = group
                        .nodes
                        .iter()
                        .find(|candidate| candidate.node_id == status.leader_id)
                    {
                        *group.leader.write().expect("leader lock poisoned") =
                            (leader_node.node_id, leader_node.addr.clone());
                        eprintln!("shard {} leader {} term {} after {} ms of polling",
                            group.shard_id, leader_node.node_id, status.current_term, started.elapsed().as_millis());
                        return;
                    }
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "shard {} did not elect a leader in time. Last poll (node, leader, term, commit, lease) {observed:?}",
            group.shard_id
        );
        thread::sleep(Duration::from_millis(50));
    }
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
    let addr = listener
        .local_addr()
        .expect("listener should have local addr");
    drop(listener);
    format!("127.0.0.1:{}", addr.port())
}

fn summarize_latencies(latencies: &[Duration]) -> LatencySummary {
    if latencies.is_empty() {
        return LatencySummary::default();
    }
    let mut values = latencies
        .iter()
        .map(Duration::as_micros)
        .collect::<Vec<_>>();
    values.sort_unstable();
    LatencySummary {
        samples: values.len(),
        p50_us: percentile(&values, 50),
        p95_us: percentile(&values, 95),
        p99_us: percentile(&values, 99),
        p999_us: values[(values.len() - 1) * 999 / 1000],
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
            "--key-offset" => options.key_offset = parse(&value, &key),
            "--target-qps" => options.target_qps = parse(&value, &key),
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
    eprintln!("usage: window_raft_scale [options]");
    eprintln!("  --shards <n>             default 8 (each its own real 3-node Raft group)");
    eprintln!("  --threads-per-shard <n>  default 4");
    eprintln!("  --ops-per-thread <n>     default 300");
    eprintln!("  --key-offset <n>         first per-worker key, default 0");
    eprintln!("  --target-qps <n>        default 0 (unpaced)");
    eprintln!("  --base-port <port>       default 31000");
    std::process::exit(2);
}

use temporalstore_rust::types::{
    CellMemberId, FeaturePoint, FeatureWritePolicy, WindowReduceRankSpec, WindowReduceScore,
    WindowReduceWindow,
};
use temporalstore_rust::engine::window_raft_fixture;

#[cfg(test)]
mod aggregate_cases {
    use super::AggregateCase;

    const LEGACY: &str = "1 5 5 0 0 3 3 9 9 3 8 17 17";

    #[test]
    fn old_fixtures_keep_their_fixed_buckets() {
        let case = AggregateCase::parse(LEGACY);
        assert_eq!(case.width, 100);
        assert_eq!(case.timestamps, [200, 100, 199, 300]);
        assert_eq!(case.starts, [150; 4]);
        assert_eq!(case.ends, [200, 300, 400, 301]);
        assert_eq!(case.present, 15);
    }

    #[test]
    fn empty_window_is_distinct_from_a_zero_result() {
        let case = AggregateCase::parse(
            "1 5 5 0 0 0 0 9 9 0 5 14 0 2 2 0 1 4 1 1 2 6 2 4 5 8 7",
        );
        assert_eq!(case.outcomes[9], case.outcomes[12]);
        assert_ne!(case.present & 1, 0);
        assert_eq!(case.present & 8, 0);
    }

    #[test]
    fn malformed_geometry_is_rejected_before_starting_voters() {
        for suffix in [
            "0 2 0 1 4 1 1 2 6 2 4 5 8 7",
            "2 2 0 1 4 1 1 2 6 2 4 5 6 7",
            "2 2 0 1 4 1 1 2 6 2 4 5 8 16",
            "2 2 0 1 1 1 1 2 6 2 4 5 8 7",
            "2 2 0 1 4 1 1 2 6 2 4 5 8",
        ] {
            assert!(std::panic::catch_unwind(|| {
                AggregateCase::parse(&format!("{LEGACY} {suffix}"))
            }).is_err());
        }
    }
}
