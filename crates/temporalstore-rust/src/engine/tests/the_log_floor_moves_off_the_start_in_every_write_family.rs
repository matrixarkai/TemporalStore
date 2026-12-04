// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE LOG FLOOR LEAVES THE START IN EVERY WRITE FAMILY.
//!
//! A shard whose first write claims log sequence 1 has a dirty bucket the claims cannot name, so
//! the first dump over it records no frontier and nothing can be trimmed from the log. The shard
//! must not stay there: once later writes carry known claims, the next dump records a frontier, the
//! recorded plan exists, and the frontier moves up as rounds continue. A family whose write path
//! left its bucket's claim unknown, or kept an old claim alive across dumps, would hold the floor
//! at the start for good; this runs the same rounds over one key of every family below, so a
//! family that does that fails here by name.
//!
//! rust-internal: pins this crate's own log-floor bookkeeping across write families
#![allow(clippy::all)]
use super::*;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "floor-families".to_string(),
        shard_uri: "local://floor-families/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

fn run(engine: &TemporalEngine, what: &str, command: Command) {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(response.status.ok, "{what}: {:?}", response.status);
}

/// One write into every family named here, under keys that stay the same from round to round.
fn write_every_family(engine: &TemporalEngine, round: u64) {
    run(engine, "string", Command::StringSet {
        key: "fam-string".to_string(),
        value: format!("round-{round}").into_bytes(),
    });
    run(engine, "hash", Command::HashSet {
        key: "fam-hash".to_string(),
        field: format!("f{round}"),
        value: vec![b'v'; 24],
    });
    run(engine, "set", Command::SetAdd {
        key: "fam-set".to_string(),
        member: format!("m{round}").into_bytes(),
    });
    run(engine, "zset", Command::ZSetAdd {
        key: "fam-zset".to_string(),
        member: format!("m{round}").into_bytes(),
        score: round as f64,
    });
    run(engine, "list", Command::ListPush {
        key: "fam-list".to_string(),
        member: format!("m{round}").into_bytes(),
        left: false,
    });
    run(engine, "counter", Command::ControlStateIncrement {
        key: "fam-counter".to_string(),
        timestamp_ms: 1_000 + round,
        amount: 1,
    });
    run(engine, "change-add", Command::ControlStateChangeAdd {
        key: "fam-change".to_string(),
        timestamp_ms: 1_000 + round,
        value: format!("c{round}").into_bytes(),
        precision_ms: None,
        ttl_ms: None,
    });
}

fn dump_everything(engine: &TemporalEngine) {
    let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
}

fn recorded(engine: &TemporalEngine) -> Option<crate::engine::state::DumpedLogFrontier> {
    engine.shards.with_state(1, |state| state.unwrap().dumped_log_frontier)
}

#[test]
fn the_log_floor_moves_off_the_start_after_dumps_over_every_write_family() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());

    // Round 0 writes into a fresh log, so its first claim is the unknown one; the dump over it is
    // allowed to record nothing. Every later round carries known claims.
    write_every_family(&engine, 0);
    dump_everything(&engine);

    let mut previous = 0u64;
    for round in 1..=3u64 {
        write_every_family(&engine, round);
        dump_everything(&engine);
        let frontier = recorded(&engine)
            .unwrap_or_else(|| panic!("round {round}: the dump over known claims recorded no frontier"));
        assert_eq!(frontier.dirty_buckets, 0, "round {round}: everything was dumped: {frontier:?}");
        assert!(
            frontier.wal_sequence > 1,
            "round {round}: the log floor is still at the start: {frontier:?}"
        );
        assert!(
            frontier.wal_sequence > previous,
            "round {round}: the floor did not move up from {previous}: {frontier:?}"
        );
        previous = frontier.wal_sequence;
        assert!(
            engine.storage_wal_reclaim_plan_from_dumped_frontier(1, &[], &[]).is_some(),
            "round {round}: a recorded frontier must give the recorded plan"
        );
    }
}