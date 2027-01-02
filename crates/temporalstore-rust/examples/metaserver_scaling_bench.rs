// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! What one metaserver call costs as the number of tables grows.
//!
//! Every table has the same number of shards, so a call about one table or one shard has the
//! same amount of its own work at every size. A column that climbs with the table count is a
//! call paying for tables it was not asked about.
//!
//! ```text
//! cargo run --release -p temporalstore-rust --example metaserver_scaling_bench
//! BENCH_TABLES=100,1000 BENCH_SHARDS_PER_TABLE=64 cargo run --release ...
//! ```

use std::time::{Duration, Instant};

use temporalstore_rust::meta::{
    AddTableRequest, FreezeReason, GetTableTopologyRequest, ListShardsRequest,
    RegisterServerRequest, RegisterShardRequest, ServerHeartbeatRequest, SingleNodeMeta,
    StateChangeRequest,
};

const SERVERS: u64 = 16;

fn server_addr(index: u64) -> String {
    format!("server-{}:7000", index % SERVERS)
}

fn build(tables: u64, shards_per_table: u64) -> SingleNodeMeta {
    let meta = SingleNodeMeta::default();
    for index in 0..SERVERS {
        let reply = meta.register_server(RegisterServerRequest {
            grpc_addr: None,
            registered_at_ms: 0,
            numa_nodes: Vec::new(),
            server_addr: server_addr(index),
            node_id: index + 1,
            location: format!("rack-{}", index % 4),
            binary_version: "v1".to_string(),
        });
        assert!(reply.status.ok, "register server: {:?}", reply.status);
    }
    // Shards before tables: registering a shard then has no table to look through, which
    // keeps building the largest size quick. The finished metadata is the same either way.
    for shard_id in 1..=tables * shards_per_table {
        let reply = meta.register(RegisterShardRequest {
            shard_id,
            server_addr: server_addr(shard_id),
            registered_at_ms: 0,
        });
        assert!(reply.status.ok, "register shard: {:?}", reply.status);
    }
    for table in 0..tables {
        let reply = meta.add_table(AddTableRequest {
            namespace: "bench".to_string(),
            table_name: format!("t{table}"),
            first_shard_id: table * shards_per_table + 1,
            shard_count: shards_per_table,
            replica_count: 1,
            partition_version: 0,
            serving_options: Default::default(),
        });
        assert!(reply.status.ok, "add table: {:?}", reply.status);
    }
    meta
}

fn topology(meta: &SingleNodeMeta, table: u64, old_topology_version: u64) {
    let reply = meta.get_shared_table_topology(GetTableTopologyRequest {
        namespace: "bench".to_string(),
        table_name: format!("t{table}"),
        old_topology_version,
        client_location: String::new(),
    });
    assert!(reply.status.ok, "topology: {:?}", reply.status);
    std::hint::black_box(&reply);
}

fn heartbeat(meta: &SingleNodeMeta) {
    let reply = meta.server_heartbeat(ServerHeartbeatRequest {
        server_addr: server_addr(0),
        boot_time_ms: 1,
        binary_version: "v1".to_string(),
        shard_loads: Vec::new(),
        shard_stat_loads: Vec::new(),
        runtime_load: Default::default(),
        shard_states: Vec::new(),
    });
    assert!(reply.status.ok, "heartbeat: {:?}", reply.status);
    std::hint::black_box(&reply);
}

/// The median and the 99th percentile. A call that is usually answered from a cache shows
/// its misses only in the second.
#[derive(Clone, Copy)]
struct Timing {
    p50: Duration,
    p99: Duration,
}

fn timing(mut samples: Vec<Duration>) -> Timing {
    samples.sort_unstable();
    Timing {
        p50: samples[samples.len() / 2],
        p99: samples[(samples.len() * 99 / 100).min(samples.len() - 1)],
    }
}

/// Times the calls made in about a fifth of a second, at least 100 and at most 20,000.
fn measure(mut call: impl FnMut(u64)) -> Timing {
    let mut samples = Vec::new();
    let started = Instant::now();
    for turn in 0..20_000_u64 {
        let begin = Instant::now();
        call(turn);
        samples.push(begin.elapsed());
        if turn >= 99 && started.elapsed() > Duration::from_millis(200) {
            break;
        }
    }
    timing(samples)
}

/// Like `measure`, for a call that is only worth timing after a server has changed state.
fn measure_after_server_change(meta: &SingleNodeMeta, mut call: impl FnMut()) -> (Timing, Timing) {
    let change = || StateChangeRequest {
        endpoint: server_addr(1),
        freeze_cooldown_ms: 0,
        reason: FreezeReason::Operator,
    };
    let mut changes = Vec::new();
    let mut calls = Vec::new();
    for _ in 0..100 {
        let begin = Instant::now();
        let frozen = meta.freeze_server(change());
        changes.push(begin.elapsed());
        assert!(frozen.status.ok, "freeze: {:?}", frozen.status);
        let begin = Instant::now();
        call();
        calls.push(begin.elapsed());
        let thawed = meta.unfreeze_server(change());
        assert!(thawed.status.ok, "unfreeze: {:?}", thawed.status);
    }
    (timing(changes), timing(calls))
}

fn main() {
    let sizes: Vec<u64> = std::env::var("BENCH_TABLES")
        .unwrap_or_else(|_| "100,1000,10000".to_string())
        .split(',')
        .map(|size| {
            size.trim()
                .parse()
                .expect("BENCH_TABLES is a list of numbers")
        })
        .collect();
    let shards_per_table: u64 = std::env::var("BENCH_SHARDS_PER_TABLE")
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(16);

    let mut rows: Vec<(&str, Vec<Timing>)> = Vec::new();
    let mut record =
        |name: &'static str, value: Timing| match rows.iter_mut().find(|(row, _)| *row == name) {
            Some((_, values)) => values.push(value),
            None => rows.push((name, vec![value])),
        };

    for &tables in &sizes {
        let begin = Instant::now();
        let meta = build(tables, shards_per_table);
        eprintln!("built {tables} tables in {:.1?}", begin.elapsed());
        heartbeat(&meta);

        let shards = tables * shards_per_table;
        record(
            "shard lookup",
            measure(|turn| {
                std::hint::black_box(meta.get(1 + (turn * 7919) % shards));
            }),
        );
        record("heartbeat, nothing changed", measure(|_| heartbeat(&meta)));
        record(
            "topology, caller is current",
            measure(|_| topology(&meta, 0, u64::MAX)),
        );
        record(
            "topology, one hot table",
            measure(|_| topology(&meta, 0, 0)),
        );
        let few = tables.min(32);
        record(
            "topology, 32 tables in turn",
            measure(|turn| topology(&meta, turn % few, 0)),
        );
        let many = tables.min(100);
        record(
            "topology, 100 tables in turn",
            measure(|turn| topology(&meta, turn % many, 0)),
        );
        record(
            "list 100 shards",
            measure(|_| {
                std::hint::black_box(meta.list_shards(ListShardsRequest {
                    server_addr: String::new(),
                    after_shard_id: 0,
                    limit: 100,
                }));
            }),
        );
        let (change, first_read) = measure_after_server_change(&meta, || topology(&meta, 0, 0));
        record("freeze one server", change);
        record("topology, first after a server change", first_read);
    }

    print!(
        "\n{:<40}",
        format!("p50 / p99, {shards_per_table} shards/table")
    );
    for tables in &sizes {
        print!("{:>22}", format!("{tables} tables"));
    }
    println!();
    for (name, values) in rows {
        print!("{name:<40}");
        for value in values {
            print!("{:>22}", format!("{:.2?} / {:.2?}", value.p50, value.p99));
        }
        println!();
    }
}
