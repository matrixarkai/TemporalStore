// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE LOG FLOOR LEAVES THE START IN EVERY WRITE FAMILY.
//!
//! A dirty bucket whose first-dirty log claim is unknown pins the log floor: the dump over it
//! records no frontier and nothing can be trimmed. Each family below runs on its own engine through
//! the same rounds (write, dump, write again) and is held to one shape: no dirty bucket is left
//! without a claim, each dump records a frontier above the previous one, and the oldest dirty claim
//! right after a dump is the frontier plus one. A family that pins the floor fails under its own
//! name. A second test plants an unclaimed dirty bucket in each family and requires the check to go
//! red and to name that family, so the check cannot pass by asserting nothing.
//!
//! Deterministic: no clock, no thresholds.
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

type Writer = fn(&TemporalEngine, u64);

fn fam(family: &'static str, key: &'static str, write: Writer) -> (&'static str, &'static str, Writer) {
    (family, key, write)
}

/// (family, the key it writes, its writer). One write of the family under that key per call.
fn families() -> Vec<(&'static str, &'static str, Writer)> {
    vec![
        fam("string", "fam-string", |e, r| run(e, "string", Command::StringSet {
            key: "fam-string".to_string(), value: format!("round-{r}").into_bytes(),
        })),
        fam("hash", "fam-hash", |e, r| run(e, "hash", Command::HashSet {
            key: "fam-hash".to_string(), field: format!("f{r}"), value: vec![b'v'; 24],
        })),
        fam("set", "fam-set", |e, r| run(e, "set", Command::SetAdd {
            key: "fam-set".to_string(), member: format!("m{r}").into_bytes(),
        })),
        fam("zset", "fam-zset", |e, r| run(e, "zset", Command::ZSetAdd {
            key: "fam-zset".to_string(), member: format!("m{r}").into_bytes(), score: r as f64,
        })),
        fam("list", "fam-list", |e, r| run(e, "list", Command::ListPush {
            key: "fam-list".to_string(), member: format!("m{r}").into_bytes(), left: false,
        })),
        fam("counter", "fam-counter", |e, r| run(e, "counter", Command::ControlStateIncrement {
            key: "fam-counter".to_string(), timestamp_ms: 1_000 + r, amount: 1,
        })),
        fam("change-add", "fam-change", |e, r| run(e, "change-add", Command::ControlStateChangeAdd {
            values: Vec::new(), dont_upgrade: None,
            key: "fam-change".to_string(), timestamp_ms: 1_000 + r, value: format!("c{r}").into_bytes(),
            precision_ms: None, ttl_ms: None, uuid: None,
        })),
    ]
}

fn dump_everything(engine: &TemporalEngine) {
    let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
}

fn recorded(engine: &TemporalEngine) -> Option<crate::engine::state::DumpedLogFrontier> {
    engine.shards.with_state(1, |state| state.unwrap().dumped_log_frontier)
}

/// The check for one family. `plant_unclaimed` takes the family's dirty bucket's log claim away
/// before each dump, as a write path that never stamped one would leave it.
fn check_family(
    family: &str, key: &str, write: Writer, plant_unclaimed: bool,
) -> Result<(), String> {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let bucket = engine.routing_bucket_for_key(1, key);

    // Round 0 writes into a fresh log, whose first claim is the unknown one; its dump may record
    // nothing. Every later round carries known claims.
    write(&engine, 0);
    dump_everything(&engine);

    let mut previous = 0u64;
    for round in 1..=3u64 {
        write(&engine, round);
        if plant_unclaimed {
            engine.shards.with_state_mut(1, |state| {
                let mut node = state.unwrap().bucket_index.bucket_map.get_mut(&bucket).unwrap();
                node.first_dirty_wal_sequence = 0;
            });
        }
        let (_, unclaimed, _, _) = engine.wal_floor_gauges(1).ok_or("the shard has no gauges")?;
        if unclaimed != 0 {
            return Err(format!(
                "{family} round {round}: {unclaimed} dirty bucket(s) have no log claim, which pins the floor"
            ));
        }
        dump_everything(&engine);
        let frontier = recorded(&engine)
            .ok_or_else(|| format!("{family} round {round}: the dump recorded no frontier"))?;
        if frontier.wal_sequence <= previous {
            return Err(format!(
                "{family} round {round}: the frontier {} did not advance from {previous}",
                frontier.wal_sequence
            ));
        }
        previous = frontier.wal_sequence;

        // A write after the dump is the next dirty claim, directly above the frontier.
        write(&engine, 100 + round);
        let (oldest, _, _, _) = engine.wal_floor_gauges(1).ok_or("the shard has no gauges")?;
        if oldest != frontier.wal_sequence + 1 {
            return Err(format!(
                "{family} round {round}: the oldest dirty claim {oldest} is not the frontier {} plus one",
                frontier.wal_sequence
            ));
        }
    }
    Ok(())
}

#[test]
fn every_write_family_moves_the_log_floor_off_the_start() {
    let failures: Vec<String> = families()
        .into_iter()
        .filter_map(|(family, key, write)| check_family(family, key, write, false).err())
        .collect();
    assert!(failures.is_empty(), "families that pin the log floor:\n{}", failures.join("\n"));
}

#[test]
fn an_unclaimed_dirty_bucket_in_any_family_turns_the_check_red_by_name() {
    for (family, key, write) in families() {
        let error = check_family(family, key, write, true)
            .expect_err("a planted unclaimed dirty bucket must fail the check");
        assert!(
            error.starts_with(family) && error.contains("no log claim"),
            "{family}: the failure must name the family and the missing claim: {error}"
        );
    }
}