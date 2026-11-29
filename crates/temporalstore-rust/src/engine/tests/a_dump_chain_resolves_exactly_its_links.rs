// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The dump-chain rules, checked over generated chains instead of hand-written ones.
//!
//! A delta manifest names the manifest it builds on, and recovery installs the whole manifest first
//! and every delta after it. The resolver's own unit tests pin each refusal on a three-link example.
//! This file pins the same rules as properties over many seeded chains, with unrelated manifests
//! mixed in, so a rule that only holds for short or tidy inputs shows up here.
//!
//! # WHAT IT PINS
//!
//!   1. a well-formed chain resolves to exactly its links, whole first and head last, with the
//!      watermark never falling, whatever other manifests (other branches, other shards) are present;
//!   2. dropping ANY one link of the chain is refused as a missing base naming the link that pointed
//!      at it -- never resolved to a shorter chain that would install a shard short of buckets;
//!   3. retention keeps the newest manifest's chain and nothing else, and keeps every link of it;
//!   4. a delta may carry the same watermark as its base (a dump with no new WAL), but not a lower one;
//!   5. a manifest naming itself is a cycle;
//!   6. the length bound is exact: [`MAX_CHAIN_LEN`] links resolve, one more is refused;
//!   7. a delta is never read as a whole image, and a whole manifest's image is its own bytes.
//!
//! The generator is a fixed-seed linear congruential sequence so a failure reproduces exactly.
use crate::engine::bucket_dump_chain::{
    chain_to_retain, installable_image, resolve_chain, ChainError, ChainLink, MAX_CHAIN_LEN,
};
use crate::engine::reports::BucketDumpManifest;
use std::collections::BTreeSet;

struct Seq(u64);

impl Seq {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }
    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

fn link(id: String, shard: u64, base: Option<String>, wal: u64) -> ChainLink {
    ChainLink {
        manifest_id: id,
        shard_id: shard,
        base_manifest_id: base,
        wal_sequence: wal,
    }
}

/// One chain of `len` links on `shard`, whole first, watermarks non-decreasing (steps of 0 included).
fn chain(seq: &mut Seq, prefix: &str, shard: u64, len: usize) -> Vec<ChainLink> {
    let mut wal = seq.below(1_000);
    let mut out: Vec<ChainLink> = Vec::with_capacity(len);
    for i in 0..len {
        let base = out.last().map(|prev| prev.manifest_id.clone());
        out.push(link(format!("{prefix}-{i}"), shard, base, wal));
        wal += seq.below(3) * seq.below(50);
    }
    out
}

/// The chain under test plus distractors: a branch off one of its links, another whole chain on the
/// same shard, and a chain on another shard. None of them may enter the resolved chain.
fn with_distractors(seq: &mut Seq, target: &[ChainLink]) -> Vec<ChainLink> {
    let mut all = target.to_vec();
    let fork_at = &target[seq.below(target.len() as u64) as usize];
    let mut branch_wal = fork_at.wal_sequence;
    let mut branch_base = fork_at.manifest_id.clone();
    for i in 0..(1 + seq.below(4)) {
        branch_wal += seq.below(20);
        let id = format!("branch-{i}");
        all.push(link(id.clone(), target[0].shard_id, Some(branch_base), branch_wal));
        branch_base = id;
    }
    let len = 1 + seq.below(5) as usize;
    all.extend(chain(seq, "other", target[0].shard_id, len));
    let len = 1 + seq.below(5) as usize;
    all.extend(chain(seq, "foreign", target[0].shard_id + 1, len));
    // Order must not matter to the resolver.
    for i in (1..all.len()).rev() {
        let j = seq.below(i as u64 + 1) as usize;
        all.swap(i, j);
    }
    all
}

fn ids(resolved: &[&ChainLink]) -> Vec<String> {
    resolved.iter().map(|l| l.manifest_id.clone()).collect()
}

#[test]
fn a_well_formed_chain_resolves_to_exactly_its_links_among_distractors() {
    let mut seq = Seq(0x5eed_0001);
    for round in 0..200 {
        let len = 1 + seq.below(24) as usize;
        let target = chain(&mut seq, "t", 7, len);
        let all = with_distractors(&mut seq, &target);
        let head = target.last().unwrap().manifest_id.clone();
        let resolved = resolve_chain(&all, &head)
            .unwrap_or_else(|e| panic!("round {round}: a well-formed chain was refused: {e:?}"));
        let want: Vec<String> = target.iter().map(|l| l.manifest_id.clone()).collect();
        assert_eq!(ids(&resolved), want, "round {round}");
        assert!(resolved[0].base_manifest_id.is_none(), "round {round}: whole manifest first");
        assert!(
            resolved.windows(2).all(|w| w[0].wal_sequence <= w[1].wal_sequence),
            "round {round}: watermark fell along the chain"
        );
        assert!(resolved.iter().all(|l| l.shard_id == 7), "round {round}: crossed shards");
    }
}

#[test]
fn dropping_any_one_link_is_refused_and_names_the_link_that_pointed_at_it() {
    let mut seq = Seq(0x5eed_0002);
    for round in 0..60 {
        let len = 2 + seq.below(12) as usize;
        let target = chain(&mut seq, "t", 3, len);
        let head = target.last().unwrap().manifest_id.clone();
        // Every link except the head can go missing; the head missing is an unknown head.
        for dropped in 0..len - 1 {
            let mut all = with_distractors(&mut seq, &target);
            all.retain(|l| l.manifest_id != target[dropped].manifest_id);
            match resolve_chain(&all, &head) {
                Err(ChainError::MissingBase {
                    manifest_id,
                    base_manifest_id,
                }) => {
                    assert_eq!(manifest_id, target[dropped + 1].manifest_id, "round {round}");
                    assert_eq!(base_manifest_id, target[dropped].manifest_id, "round {round}");
                }
                other => panic!(
                    "round {round}: dropping link {dropped} of {len} gave {other:?}, not a refusal"
                ),
            }
            assert!(
                chain_to_retain(&all, &head).is_err(),
                "round {round}: retention must not return a set for a broken chain"
            );
        }
    }
}

#[test]
fn retention_keeps_every_link_of_the_newest_chain_and_nothing_else() {
    let mut seq = Seq(0x5eed_0003);
    for round in 0..200 {
        let len = 1 + seq.below(16) as usize;
        let target = chain(&mut seq, "t", 11, len);
        let all = with_distractors(&mut seq, &target);
        let head = target.last().unwrap().manifest_id.clone();
        let kept = chain_to_retain(&all, &head).expect("well-formed chain");
        let want: BTreeSet<String> = target.iter().map(|l| l.manifest_id.clone()).collect();
        assert_eq!(kept, want, "round {round}");
    }
}

#[test]
fn an_equal_watermark_is_a_valid_delta_and_a_lower_one_is_refused() {
    let whole = link("w".into(), 1, None, 500);
    let same = link("d1".into(), 1, Some("w".into()), 500);
    let links = vec![whole.clone(), same];
    assert_eq!(ids(&resolve_chain(&links, "d1").unwrap()), vec!["w", "d1"]);

    let lower = link("d2".into(), 1, Some("w".into()), 499);
    let links = vec![whole, lower];
    assert_eq!(
        resolve_chain(&links, "d2"),
        Err(ChainError::WatermarkBackwards {
            manifest_id: "d2".into(),
            base_manifest_id: "w".into(),
        })
    );
}

#[test]
fn a_manifest_that_names_itself_is_a_cycle() {
    let links = vec![link("loop".into(), 1, Some("loop".into()), 5)];
    assert_eq!(
        resolve_chain(&links, "loop"),
        Err(ChainError::Cycle {
            manifest_id: "loop".into()
        })
    );
}

#[test]
fn the_length_bound_admits_exactly_max_chain_len_links() {
    let mut seq = Seq(0x5eed_0004);
    let at_bound = chain(&mut seq, "t", 2, MAX_CHAIN_LEN);
    let head = at_bound.last().unwrap().manifest_id.clone();
    assert_eq!(resolve_chain(&at_bound, &head).unwrap().len(), MAX_CHAIN_LEN);

    let over = chain(&mut seq, "t", 2, MAX_CHAIN_LEN + 1);
    let head = over.last().unwrap().manifest_id.clone();
    assert_eq!(
        resolve_chain(&over, &head),
        Err(ChainError::TooLong { manifest_id: head })
    );
}

#[test]
fn a_delta_is_never_read_as_a_whole_image() {
    let whole = BucketDumpManifest {
        manifest_id: "w".into(),
        index_bytes: vec![1, 2, 3],
        ..Default::default()
    };
    assert_eq!(installable_image(&whole).unwrap(), &[1, 2, 3][..]);

    // A delta carrying bytes is still refused: its bytes are a slice, not a shard.
    let delta = BucketDumpManifest {
        manifest_id: "d".into(),
        base_manifest_id: Some("w".into()),
        index_bytes: vec![9, 9],
        ..Default::default()
    };
    let refused = installable_image(&delta).unwrap_err();
    assert_eq!(refused.manifest_id, "d");
    assert_eq!(refused.base_manifest_id, "w");
    assert_eq!(ChainLink::of(&delta).base_manifest_id.as_deref(), Some("w"));
}
