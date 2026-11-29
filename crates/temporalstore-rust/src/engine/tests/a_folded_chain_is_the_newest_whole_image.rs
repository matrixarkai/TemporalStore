// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A WHOLE IMAGE AND THE DELTAS CUT AFTER IT FOLD INTO THE NEWEST WHOLE IMAGE.
//!
//! `bucket_dump_chain::fold_chain` is what every reader that needs the whole shard behind a delta
//! runs. This drives a real engine through several rounds, each changing only keys routed into a
//! few buckets (updates, new keys, deletes), and cuts one delta per round the way the writer does:
//! `slice_of` the live state over the buckets that changed. Then:
//!
//!   * THE DIFFERENTIAL: folding the base and every delta, in order, gives the live image after the
//!     last round, compared over the canonical form of every serialized field.
//!   * A SKIPPED LINK: the chain with one delta left out is refused, never folded into a shard that
//!     keeps the skipped round's old contents. The control shows that folding around the missing link really
//!     would produce a different image.
//!   * A DAMAGED MEMBER: a delta whose bytes no longer match its checksum is refused.
//!
//! rust-internal: checks this crate's own image transforms, no product behaviour
#![allow(clippy::all)]

use std::collections::BTreeSet;

use crate::control::LoadShardRequest;
use crate::engine::bucket_dump_chain::fold_chain;
use crate::engine::bucket_dump_slice::{fold_slice, slice_of};
use crate::engine::hashing::block_routing_bucket;
use crate::engine::reports::BucketDumpManifest;
use crate::engine::{decode_index_bytes, encode_index_bytes, TemporalEngine};
use crate::types::{Command, ExecuteRequest};

const START: u32 = 0;
const END: u32 = 63;
const ROUNDS: usize = 6;

fn route(key: &str) -> u32 {
    block_routing_bucket(key, START, END)
}

fn open() -> (tempfile::TempDir, TemporalEngine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    assert!(engine
        .load_shard_with(LoadShardRequest {
            shard_id: 1,
            table_name: "chain".into(),
            shard_uri: "local://chain/1".into(),
            start_routing_bucket: START,
            end_routing_bucket: END,
            readonly: false,
            load_version: 1,
            local_node_id: Some(1),
        })
        .status
        .ok);
    (dir, engine)
}

fn run(engine: &TemporalEngine, command: Command) {
    let label = format!("{command:?}");
    let result = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(result.status.ok, "{label}: {:?}", result.status);
}

/// Writes of three model kinds to one key stem: a string, a hash field and a set member.
fn write(engine: &TemporalEngine, stem: &str, round: usize) {
    let value = format!("{stem}-r{round}").into_bytes();
    run(engine, Command::StringSet { key: format!("{stem}:str"), value: value.clone() });
    run(engine, Command::HashSet { key: format!("{stem}:hash"), field: format!("f{round}"), value: value.clone() });
    run(engine, Command::SetAdd { key: format!("{stem}:set"), member: value });
}

/// A key stem whose three keys all route into `bucket`.
fn stem_in(bucket: u32, tag: &str) -> String {
    (0..200_000)
        .map(|index| format!("{tag}-{index}"))
        .find(|stem| ["str", "hash", "set"].iter().all(|kind| route(&format!("{stem}:{kind}")) == bucket))
        .unwrap_or_else(|| panic!("no stem of tag {tag} routes wholly into {bucket}"))
}

fn image_of(engine: &TemporalEngine) -> Vec<u8> {
    engine.shards.with_state(1, |state| encode_index_bytes(state.expect("shard loaded")))
}

fn canonical(image: &[u8]) -> serde_json::Map<String, serde_json::Value> {
    let state = decode_index_bytes(image).expect("image decodes");
    match serde_json::to_value(&state).expect("state serializes") {
        serde_json::Value::Object(fields) => fields,
        other => panic!("a state did not serialize to an object: {other}"),
    }
}

/// The buckets whose serialized bucket-map node differs between two images.
fn changed_nodes(a: &[u8], b: &[u8]) -> BTreeSet<u32> {
    let nodes = |image: &[u8]| canonical(image)["slot_index"]["bucket_map"].as_object().cloned().unwrap_or_default();
    let (a, b) = (nodes(a), nodes(b));
    a.keys()
        .chain(b.keys())
        .filter(|bucket| a.get(*bucket) != b.get(*bucket))
        .map(|bucket| bucket.parse().expect("a bucket key is a number"))
        .collect()
}

/// The top-level fields, and their first-level entries, where two images differ.
fn differences(got: &[u8], want: &[u8]) -> Vec<String> {
    let (got, want) = (canonical(got), canonical(want));
    let mut found = Vec::new();
    for name in got.keys().chain(want.keys()).collect::<BTreeSet<_>>() {
        match (got.get(name), want.get(name)) {
            (Some(serde_json::Value::Object(g)), Some(serde_json::Value::Object(w))) => {
                for key in g.keys().chain(w.keys()).collect::<BTreeSet<_>>() {
                    if g.get(key) != w.get(key) {
                        found.push(format!("{name}.{key}"));
                    }
                }
            }
            (g, w) if g != w => found.push(name.clone()),
            _ => {}
        }
    }
    found
}

fn manifest(id: &str, base: Option<&str>, image: Vec<u8>, buckets: &BTreeSet<u32>) -> BucketDumpManifest {
    BucketDumpManifest {
        shard_id: 1,
        manifest_id: id.to_string(),
        base_manifest_id: base.map(str::to_string),
        bucket_ids: buckets.iter().copied().collect(),
        index_sha256: super::super::sha256_hex_bytes(&image),
        index_bytes: image,
        ..Default::default()
    }
}

/// A base, then one delta per round, each round changing only a few buckets. Returns the chain and
/// the live image after the last round.
fn build_chain() -> (Vec<BucketDumpManifest>, Vec<u8>) {
    let (_dir, engine) = open();
    for index in 0..200 {
        write(&engine, &format!("k{index}"), 0);
    }
    let all: BTreeSet<u32> = (START..=END).collect();
    let mut previous = image_of(&engine);
    let mut chain = vec![manifest("m0", None, previous.clone(), &all)];
    for round in 1..=ROUNDS {
        // Two target buckets per round, different each round, with an update, a new key and, every
        // other round, a deleted key in each.
        let targets = [(round as u32 * 7) % (END + 1), (round as u32 * 13 + 5) % (END + 1)];
        for (slot, bucket) in targets.iter().enumerate() {
            let existing = stem_in(*bucket, &format!("t{bucket}"));
            write(&engine, &existing, round);
            write(&engine, &stem_in(*bucket, &format!("n{round}-{slot}")), round);
            if round % 2 == 0 {
                run(&engine, Command::CommonDelete { key: format!("{existing}:set") });
            }
        }
        let image = image_of(&engine);
        let selected: BTreeSet<u32> =
            targets.iter().copied().chain(changed_nodes(&previous, &image)).collect();
        assert!(selected.len() < 16, "round {round} changed {selected:?}, which is not a delta");
        let slice = engine.shards.with_state(1, |state| slice_of(state.unwrap(), &selected, route));
        let base_id = chain.last().unwrap().manifest_id.clone();
        chain.push(manifest(&format!("d{round}"), Some(&base_id), encode_index_bytes(&slice), &selected));
        previous = image;
    }
    (chain, previous)
}

#[test]
fn a_base_and_its_deltas_fold_into_the_newest_whole_image() {
    let (chain, newest) = build_chain();
    let members: Vec<&BucketDumpManifest> = chain.iter().collect();
    let folded = fold_chain(&members, route).expect("the chain folds");
    let found = differences(&folded, &newest);
    assert!(
        found.is_empty(),
        "the folded chain of {} members is not the newest image: {} entries differ, first {:?}",
        members.len(),
        found.len(),
        found.first(),
    );
    // Not vacuous: the base alone is a different image.
    assert!(!differences(&chain[0].index_bytes, &newest).is_empty(), "the rounds changed nothing");
}

#[test]
fn a_chain_with_a_link_left_out_is_refused() {
    let (chain, newest) = build_chain();
    let skip = 3;
    let short_chain: Vec<&BucketDumpManifest> =
        chain.iter().enumerate().filter(|(index, _)| *index != skip).map(|(_, member)| member).collect();
    let refused = fold_chain(&short_chain, route);
    assert!(
        refused.is_err(),
        "a chain missing {} folded instead of being refused",
        chain[skip].manifest_id,
    );
    // CONTROL: folding around the missing link by hand gives a shard that differs from the newest image, so
    // the refusal is protecting something.
    let mut state = decode_index_bytes(&chain[0].index_bytes).unwrap();
    for member in short_chain.iter().skip(1) {
        let buckets: BTreeSet<u32> = member.bucket_ids.iter().copied().collect();
        fold_slice(&mut state, decode_index_bytes(&member.index_bytes).unwrap(), &buckets, route);
    }
    assert!(
        !differences(&encode_index_bytes(&state), &newest).is_empty(),
        "control: folding around the missing link still gave the newest image, so this arm proves nothing",
    );
}

#[test]
fn a_chain_with_a_damaged_member_is_refused() {
    let (mut chain, _) = build_chain();
    let damaged = &mut chain[2].index_bytes;
    let middle = damaged.len() / 2;
    damaged[middle] ^= 0x5a;
    let members: Vec<&BucketDumpManifest> = chain.iter().collect();
    assert!(fold_chain(&members, route).is_err(), "a delta whose bytes fail its checksum was folded");
}
