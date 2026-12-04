// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE INDEX LOG COLLECTOR KEEPS A RELOCATION RECORD WHILE AN OLDER BUCKET RECORD IT REPOINTS SURVIVES.
//!
//! A load with no base folds the dump's bucket records, then the relocation records compaction wrote:
//! the bucket record names a string at the slab it was dumped to, and the relocation record, which
//! is newer, repoints it to the slab compaction moved it to. Truncating the log removes the older
//! records first; if the collector ever removed the relocation record while the bucket record it
//! repoints stayed, a reload would serve the string at a vacated slab.
//!
//! WHAT THIS DRIVES. Strings are written and dumped (bucket records, no base), compaction relocates
//! them (relocation records), a second completing dump records a newer frontier, and the index log
//! collector's truncation is run (past its gates, up to the plan's retain sequence) until a round removes nothing.
//! The engine is then reopened: every string must be served at the address compaction gave it and
//! read back its value.
//!
//! WHAT KEEPS IT FROM BEING VACUOUS. The compaction must have moved strings, and the collector must
//! have removed records (a collector that removed nothing proves nothing). There is no production
//! plant for a collector that drops relocation records first; this guards the property, it does not
//! demonstrate it going red.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;
const KEYS: usize = 64;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "relocation-collect".to_string(),
        shard_uri: "local://relocation-collect/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 63,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard {SHARD}: {:?}", response.status);
    engine
}

fn key(item: usize) -> String {
    format!("collected-string-{item:04}")
}

fn address_of(engine: &TemporalEngine, item: usize) -> Option<u64> {
    engine.shards.with_state(SHARD, |state| {
        state?.string_address(key(item).as_str()).map(|address| address.block_slab_id())
    })
}

fn read(engine: &TemporalEngine, item: usize) -> Option<Vec<u8>> {
    match engine
        .execute(ExecuteRequest { shard_id: SHARD, command: Command::StringGet { key: key(item) } })
        .response
    {
        CommandResponse::Bytes { value } => value,
        _ => None,
    }
}

#[test]
fn the_index_log_collector_keeps_a_relocation_record_while_a_bucket_record_it_repoints_survives() {
    let dir = tempfile::tempdir().unwrap();
    let (moved, removed_records, records_before, records_after);
    {
        let engine = open(dir.path());
        for item in 0..KEYS {
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::StringSet { key: key(item), value: vec![(item % 251) as u8; 96] },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
        engine.create_bucket_dump_manifest_and_clear(SHARD, Vec::<u32>::new(), true).unwrap();
        let before: Vec<Option<u64>> = (0..KEYS).map(|item| address_of(&engine, item)).collect();
        let drain: std::collections::BTreeSet<u64> =
            engine.block_store.slab_ids().unwrap().into_iter().collect();
        engine.block_store.roll_slab_for_shard(SHARD).unwrap();
        engine.compact_shard_blocks_draining_sliced(SHARD, drain, 200).expect("the compaction failed");
        let after: Vec<Option<u64>> = (0..KEYS).map(|item| address_of(&engine, item)).collect();
        moved = (0..KEYS).filter(|item| before[*item] != after[*item]).count();
        std::fs::write(
            dir.path().join("expected-addresses"),
            after.iter().map(|slab| format!("{slab:?}")).collect::<Vec<_>>().join("\n"),
        )
        .unwrap();
        // A newer frontier: a second completing dump (nothing is dirty, so it adds no bucket record).
        engine.create_bucket_dump_manifest_and_clear(SHARD, Vec::<u32>::new(), true).unwrap();
        records_before = engine.index_log_store.last_sequence_unflushed(SHARD);
        // Force the collector past its gates: truncate the log up to the retain sequence the reclaim
        // plan gives (the bound that protects what a load still needs), round after round, until a
        // round removes nothing.
        let mut removed = 0u64;
        for _ in 0..32 {
            let plan = engine.storage_wal_reclaim_plan(SHARD, Vec::new(), Vec::new());
            let report = engine
                .index_log_store
                .gc_before_sequence_limited(SHARD, plan.retain_from_index_log_sequence, usize::MAX)
                .expect("the index log collection failed");
            removed += report.records_removed as u64;
            if report.records_removed == 0 {
                break;
            }
        }
        removed_records = removed;
        records_after = engine.index_log_store.last_sequence_unflushed(SHARD);
    }
    println!("RELOCATION COLLECT: {moved} of {KEYS} moved; log last sequence {records_before} -> {records_after}; collector removed {removed_records} records");
    assert!(moved > 0, "CONTROL: the compaction moved no string, so this measures nothing");
    assert!(removed_records > 0, "CONTROL: the collector removed no record, so a clean reopen proves nothing");
    let reopened = open(dir.path());
    let expected = std::fs::read_to_string(dir.path().join("expected-addresses")).unwrap();
    let expected: Vec<&str> = expected.lines().collect();
    let at_new_address = (0..KEYS)
        .filter(|item| format!("{:?}", address_of(&reopened, *item)) == expected[*item])
        .count();
    let readable = (0..KEYS).filter(|item| read(&reopened, *item) == Some(vec![(*item % 251) as u8; 96])).count();
    assert_eq!(at_new_address, KEYS, "{at_new_address} of {KEYS} strings are at the address compaction gave them after the collection");
    assert_eq!(readable, KEYS, "{readable} of {KEYS} strings read back after the collection");
}
