// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! WHAT A HASH FIELD READ, A SET LISTING AND A FEATURE RANGE READ COST, warm, on one store.
//!
//! Printed, not asserted: a time on this box is a fact about the box. Run the same test on two
//! trees to compare them -- the store, the population and the read loop are fixed here.

use super::*;

const KEYS: usize = 256;
const FIELDS: usize = 4;
const MEMBERS: usize = 16;
const POINTS: u64 = 32;
const ROUNDS: usize = 20;

fn engine_on(dir: &std::path::Path) -> TemporalEngine {
    TemporalEngine::with_local_dirs(64 * 1024 * 1024, dir.join("cache"), dir.join("blocks"), dir.join("indexes"))
}

fn load_on(engine: &TemporalEngine) {
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "point-read-cost".to_string(),
        shard_uri: "local://point-read-cost/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load: {:?}", response.status);
}

fn run(engine: &TemporalEngine, command: Command) -> CommandResponse {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(response.status.ok, "{response:?}");
    response.response
}

fn percentile(sorted: &[u128], q: f64) -> u128 {
    sorted[((sorted.len() as f64 - 1.0) * q).round() as usize]
}

fn measure(engine: &TemporalEngine, kind: &str, mut command: impl FnMut(usize) -> Command) {
    for key in 0..KEYS {
        run(engine, command(key)); // warm
    }
    let mut samples = Vec::with_capacity(KEYS * ROUNDS);
    for _ in 0..ROUNDS {
        for key in 0..KEYS {
            let next = command(key);
            let started = std::time::Instant::now();
            std::hint::black_box(run(engine, next));
            samples.push(started.elapsed().as_nanos());
        }
    }
    samples.sort_unstable();
    let mean = samples.iter().sum::<u128>() / samples.len() as u128;
    eprintln!(
        "POINT_READ_COST kind={kind} reads={} p50_ns={} p90_ns={} p99_ns={} mean_ns={mean}",
        samples.len(),
        percentile(&samples, 0.50),
        percentile(&samples, 0.90),
        percentile(&samples, 0.99),
    );
}

#[test]
#[ignore = "measurement: run by name on the trees being compared"]
fn what_a_hash_field_a_set_listing_and_a_feature_range_read_cost_warm() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_on(dir.path());
    load_on(&engine);
    for key in 0..KEYS {
        for field in 0..FIELDS {
            run(&engine, Command::HashSet { key: format!("h{key}"), field: format!("f{field}"), value: vec![b'v'; 64] });
        }
        for member in 0..MEMBERS {
            run(&engine, Command::SetAdd { key: format!("s{key}"), member: format!("m{member:04}").into_bytes() });
        }
        let points = (0..POINTS)
            .map(|t| crate::types::FeaturePoint { timestamp_ms: 1_000 + t, value: vec![b'p'; 32] })
            .collect();
        run(&engine, Command::FeatureAppend { key: format!("f{key}"), points });
    }
    measure(&engine, "hash_get", |key| Command::HashGet { key: format!("h{key}"), field: "f1".into() });
    measure(&engine, "set_members", |key| Command::SetMembers { key: format!("s{key}") });
    measure(&engine, "feature_query", |key| Command::FeatureQuery {
        key: format!("f{key}"),
        start_ms: 1_000,
        end_ms: 1_000 + POINTS,
        count: None,
    });
}
