// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A STRING THAT SLAB COMPACTION RELOCATED IS READ AT ITS NEW ADDRESS BY A LOAD WITH NO BASE.
//!
//! Compaction writes a relocation record for every block it moves. A load that rebuilds from bucket
//! records alone has no strings map when it applies those records (the map is built from the bucket
//! index afterwards), and the fold used to require the string's row, so it skipped every string
//! relocation: the string stayed at the address the dump record names, a slab the compaction has
//! emptied and a later collection destroys.
//!
//! WHAT THIS DRIVES. Strings are written, dumped by a completing dump (bucket records, no base), then
//! compaction moves them to a new slab and writes its relocation record. The engine is dropped and
//! reopened over the same directories. Every string must be served at the address compaction gave it,
//! not at the address the dump record names.
//!
//! WHAT KEEPS IT FROM BEING VACUOUS. The addresses before and after the compaction are compared (a
//! compaction that moved nothing proves nothing), and the plant, `STRING_RELOCATION_NEEDS_A_ROW_FOR_PLANT`,
//! restores the skip and must leave the strings at their old address.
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
        table_name: "string-relocation".to_string(),
        shard_uri: "local://string-relocation/1".to_string(),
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
    format!("relocated-string-{item:04}")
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

/// Returns (strings the compaction moved to another slab, strings the reopened engine serves at the
/// slab compaction gave them, strings that read back their value).
fn relocate_dump_and_reload(plant: bool) -> (usize, usize, usize) {
    let dir = tempfile::tempdir().unwrap();
    let (moved, at_new_address, readable);
    {
        let engine = open(dir.path());
        for item in 0..KEYS {
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::StringSet { key: key(item), value: vec![(item % 251) as u8; 96] },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
        // The dump record names the strings at the slab they were written to. It writes no base.
        engine.create_bucket_dump_manifest_and_clear(SHARD, Vec::<u32>::new(), true).unwrap();
        let before: Vec<Option<u64>> = (0..KEYS).map(|item| address_of(&engine, item)).collect();
        let drain: std::collections::BTreeSet<u64> =
            engine.block_store.slab_ids().unwrap().into_iter().collect();
        engine.block_store.roll_slab_for_shard(SHARD).unwrap();
        engine.compact_shard_blocks_draining_sliced(SHARD, drain, 200).expect("the compaction failed");
        let after: Vec<Option<u64>> = (0..KEYS).map(|item| address_of(&engine, item)).collect();
        moved = (0..KEYS).filter(|item| before[*item] != after[*item]).count();
        // The addresses the reopened engine must serve: where the compaction put each string.
        std::fs::write(
            dir.path().join("expected-addresses"),
            after.iter().map(|slab| format!("{slab:?}")).collect::<Vec<_>>().join("\n"),
        )
        .unwrap();
    }
    crate::engine::STRING_RELOCATION_NEEDS_A_ROW_FOR_PLANT.with(|cell| cell.set(plant));
    let reopened = open(dir.path());
    crate::engine::STRING_RELOCATION_NEEDS_A_ROW_FOR_PLANT.with(|cell| cell.set(false));
    let expected = std::fs::read_to_string(dir.path().join("expected-addresses")).unwrap();
    let expected: Vec<&str> = expected.lines().collect();
    at_new_address = (0..KEYS)
        .filter(|item| format!("{:?}", address_of(&reopened, *item)) == expected[*item])
        .count();
    readable = (0..KEYS).filter(|item| read(&reopened, *item) == Some(vec![(*item % 251) as u8; 96])).count();
    (moved, at_new_address, readable)
}

#[test]
fn a_string_relocated_by_compaction_is_served_at_its_new_address_by_a_load_with_no_base() {
    let (moved, at_new_address, readable) = relocate_dump_and_reload(false);
    println!("STRING RELOCATION: {moved} of {KEYS} moved, {at_new_address} at the new address after the reopen, {readable} readable");
    assert!(moved > 0, "CONTROL: the compaction moved no string, so this measures nothing");
    assert_eq!(at_new_address, KEYS, "{at_new_address} of {KEYS} strings are at the address compaction gave them after the reopen");
    assert_eq!(readable, KEYS, "{readable} of {KEYS} strings read back after the reopen");
}

#[test]
fn a_load_planted_to_skip_a_string_relocation_without_a_row_leaves_the_strings_at_their_old_address() {
    let (moved, at_new_address, _) = relocate_dump_and_reload(true);
    assert!(moved > 0, "CONTROL: the compaction moved no string, so this measures nothing");
    assert!(
        at_new_address < KEYS,
        "PLANT: with the skip restored every string was still at its new address ({at_new_address} of {KEYS})"
    );
}
