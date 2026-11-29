// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Non-String canonical tables use ordered trees to avoid whole-table rehashes under the owner
//! guard. These representation controls are not runtime latency measurements. String owner filing
//! retains its independent representation and codec.
//!
//! # WHAT IT PINS
//!
//!   1. the canonical table alias stays ordered; incoming staging maps are independent;
//!   2. an image's bytes do not depend on the order the rows were inserted in. They used to, because
//!      a hash table iterates in an order the process picked, so two encodes of one content could
//!      differ; an ordered table encodes in key order;
//!   3. an image round-trips row for row, and the rows come back in key order;
//!   4. the table's serialized form is the same map in both representations, in BOTH directions: the
//!      rows an older build wrote from a hash table decode into the tree, and what the tree writes is
//!      read by a hash table. The wire carries a map, and a map has no order;
//!   5. a walk can resume from a key: `range(after..)` is how a maintenance pass can be cut into
//!      slices that release the guard between them.

use crate::block_store::ElementEntry;
use crate::engine::object_record::{ObjectRecord, ObjectSlot};
use crate::engine::state::{ModelKey, ShardState};
use std::collections::HashMap;
use std::ops::Bound;
use std::sync::Arc;

/// The source of the module that owns the table type.
const SOURCE: &str = include_str!("../engine_storage_state.rs");

/// Every non-comment line that spells the table as a hash map, with its line number.
fn hashed_object_table_spellings(source: &str) -> Vec<(usize, String)> {
    source
        .lines()
        .enumerate()
        .filter(|(_, line)| !line.trim_start().starts_with("//"))
        .filter(|(_, line)| {
            (line.contains("type ObjectTable =") || line.trim_start().starts_with("Flat("))
                && line.contains("HashMap")
        })
        .map(|(index, line)| (index + 1, line.trim().to_string()))
        .collect()
}

fn address(i: usize) -> ElementEntry {
    ElementEntry::from_parts(1, i as u64 * 64, 48, None, None)
}

fn key_of(i: usize) -> String {
    format!("k{i:06}")
}

/// Control-state canonical rows exercise the flat table, not String owner filing.
fn shard_with(order: impl Iterator<Item = usize>) -> ShardState {
    let mut shard = ShardState::default();
    shard.index_format_version = crate::engine::SHARD_INDEX_FORMAT_VERSION;
    for i in order {
        let mut record = ObjectRecord::default();
        record.set_address(&address(i));
        shard.insert_control_state_block(Arc::from(key_of(i).as_str()), ObjectSlot::from_record(record));
    }
    shard
}

/// rust-internal: reads the engine source, no product behaviour
#[test]
fn no_object_table_is_a_hash_map() {
    let found = hashed_object_table_spellings(SOURCE);
    assert!(
        found.is_empty(),
        "canonical tables must remain ordered under their owner guard: {found:?}"
    );
    assert!(
        SOURCE.lines().any(|line| line
            .trim_start()
            .starts_with("pub(super) type ObjectTable = BTreeMap<ModelKey,")),
        "`ObjectTable` must be defined as a `BTreeMap` keyed by the model key"
    );
}

/// The matcher above is not vacuous: it finds the spelling it exists to refuse, and it ignores a
/// comment that names it.
///
/// rust-internal: exercises the guard's matcher, no product behaviour
#[test]
fn the_guard_against_a_hashed_table_can_fail() {
    let planted = "pub(super) type ObjectTable = HashMap<ModelKey, super::object_record::ObjectSlot>;\n";
    assert_eq!(1, hashed_object_table_spellings(planted).len());
    let short = "    Flat(HashMap<ModelKey, ObjectSlot>),\n";
    assert_eq!(1, hashed_object_table_spellings(short).len());
    let comment = "    // was HashMap<ModelKey, ObjectSlot> before\n";
    assert!(hashed_object_table_spellings(comment).is_empty());
}

/// Two shards holding the same rows, inserted in opposite orders, write the same bytes.
///
/// rust-internal: reads the index image, no product behaviour
#[test]
fn an_images_bytes_do_not_depend_on_the_order_the_rows_were_inserted_in() {
    const N: usize = 2_000;
    let ascending = shard_with(0..N);
    let descending = shard_with((0..N).rev());
    assert_eq!(N, ascending.control_state_blocks().len());
    assert_eq!(ascending.control_state_blocks(), descending.control_state_blocks(), "denominator: same rows");
    let a = crate::engine::encode_index_bytes(&ascending);
    let b = crate::engine::encode_index_bytes(&descending);
    assert_eq!(
        a, b,
        "the same content must encode to the same bytes whatever order it was built in"
    );
    // and encoding twice is the same
    assert_eq!(a, crate::engine::encode_index_bytes(&ascending));
}

/// An image decodes to the same rows, and the rows are in key order.
///
/// rust-internal: reads the index image, no product behaviour
#[test]
fn an_image_round_trips_row_for_row_in_key_order() {
    const N: usize = 1_500;
    let shard = shard_with((0..N).map(|i| (i * 7919) % N));
    let bytes = crate::engine::encode_index_bytes(&shard);
    let decoded = crate::engine::decode_index_bytes(&bytes).expect("the image decodes");
    assert_eq!(N, decoded.control_state_blocks().len());
    assert_eq!(shard.control_state_blocks(), decoded.control_state_blocks(), "every row must come back unchanged");
    let keys: Vec<String> = decoded.control_state_blocks().keys().map(|key| key.to_string()).collect();
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(sorted, keys, "the table iterates in key order");
    // and the re-encode of the decoded state is the original image
    assert_eq!(bytes, crate::engine::encode_index_bytes(&decoded));
}

/// The table's serialized form is a map, readable by either representation.
///
/// What an older build wrote came from a hash table, in whatever order the process's hasher chose;
/// what this build writes is in key order. Both are a map of the same entries, so each reads the
/// other.
///
/// rust-internal: reads the table's serde form, no product behaviour
#[test]
fn the_tables_serialized_form_is_a_map_that_a_hash_table_reads_and_writes() {
    const N: usize = 300;
    let shard = shard_with(0..N);
    let tree = shard.control_state_blocks().clone();
    let hashed: HashMap<ModelKey, ObjectSlot> = tree
        .iter()
        .map(|(key, slot)| (Arc::clone(key), slot.clone()))
        .collect();
    assert_eq!(N, hashed.len());

    // an older build's table (a hash map) into the tree
    let from_hash = serde_json::to_vec(&hashed).expect("a hash table serializes");
    let into_tree: crate::engine::state::ObjectTable =
        serde_json::from_slice(&from_hash).expect("the tree reads a hash table's map");
    assert_eq!(tree, into_tree);

    // the tree into a hash table
    let from_tree = serde_json::to_vec(&tree).expect("the tree serializes");
    let into_hash: HashMap<ModelKey, ObjectSlot> =
        serde_json::from_slice(&from_tree).expect("a hash table reads the tree's map");
    assert_eq!(hashed, into_hash);

    // a table of ONE row writes the same bytes in both representations
    let one_tree: crate::engine::state::ObjectTable = tree.iter().take(1).map(|(k, v)| (Arc::clone(k), v.clone())).collect();
    let one_hash: HashMap<ModelKey, ObjectSlot> = one_tree.iter().map(|(k, v)| (Arc::clone(k), v.clone())).collect();
    assert_eq!(
        serde_json::to_vec(&one_tree).unwrap(),
        serde_json::to_vec(&one_hash).unwrap()
    );
}

/// A walk resumes from the key it stopped at: the property a sliced maintenance pass needs.
///
/// Cut into slices of 100 rows, each slice taken from the first key after the last one handled,
/// the walk visits every row once, in order, and a row inserted behind the cursor between slices is
/// not seen twice.
///
/// rust-internal: exercises the table's ordered cursor, no product behaviour
#[test]
fn a_walk_resumes_from_the_key_it_stopped_at() {
    const N: usize = 1_000;
    let mut shard = shard_with((0..N).map(|i| i * 2));
    let mut seen: Vec<String> = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let lower = match &after {
            Some(key) => Bound::Excluded(key.as_str()),
            None => Bound::Unbounded,
        };
        let slice: Vec<String> = shard
            .control_state_blocks()
            .range::<str, _>((lower, Bound::Unbounded))
            .take(100)
            .map(|(key, _)| key.to_string())
            .collect();
        if slice.is_empty() {
            break;
        }
        after = slice.last().cloned();
        seen.extend(slice);
        // a write between slices, BEHIND the cursor: it must not be revisited
        if seen.len() == 300 {
            let mut record = ObjectRecord::default();
            record.set_address(&address(1));
            shard.insert_control_state_block(Arc::from("k000001"), ObjectSlot::from_record(record));
        }
    }
    let mut expected: Vec<String> = (0..N).map(|i| key_of(i * 2)).collect();
    expected.sort();
    assert_eq!(expected, seen, "every original row exactly once, in order");
    assert_eq!(N + 1, shard.control_state_blocks().len(), "the row written between slices is in the table");
}
