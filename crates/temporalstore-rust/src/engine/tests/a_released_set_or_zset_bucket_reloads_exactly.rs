// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SET OR ZSET BUCKET IS RELEASABLE, AND A RELEASE LOSES NOTHING.
//!
//! The same four claims as the hash's, for each of the two kinds, on an object of thousands of
//! members spanning several blocks: every block is released and counted under the kind, every
//! member reads while released and a reload rebuilds the exact block index; a write into the
//! released bucket lands and keeps every member; a release followed by the process ending and a
//! reopen keeps every member.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;
const MEMBERS: usize = 3_000;

#[derive(Clone, Copy, Debug)]
enum Kind {
    Set,
    Zset,
    List,
}

const KINDS: [Kind; 3] = [Kind::Set, Kind::Zset, Kind::List];

impl Kind {
    fn key(self) -> &'static str {
        match self {
            Kind::Set => "wide-set",
            Kind::Zset => "wide-zset",
            Kind::List => "wide-list",
        }
    }
    fn name(self) -> &'static str {
        match self {
            Kind::Set => "set",
            Kind::Zset => "zset",
            Kind::List => "list",
        }
    }
}

fn engine_at(root: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        root.join("cache"),
        root.join("blocks"),
        root.join("indexes"),
    );
    engine.load_shard(SHARD);
    // ASYNC STORAGE, as the dump-cycle tests use: writes file their blocks and the dump cycle then
    // captures and cleans every bucket, so there is a clean bucket with blocks to release.
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: SHARD,
                config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
            })
            .ok
    );
    engine
}

fn member(index: usize) -> Vec<u8> {
    format!("member-{index:05}").into_bytes()
}

fn write_members(engine: &TemporalEngine, kind: Kind, members: std::ops::Range<usize>) {
    for index in members {
        let command = match kind {
            Kind::Set => Command::SetAdd { key: kind.key().into(), member: member(index) },
            Kind::Zset => Command::ZSetAdd { key: kind.key().into(), member: member(index), score: index as f64 },
            Kind::List => Command::ListPush { key: kind.key().into(), member: member(index), left: false },
        };
        let response = engine.execute_durable(ExecuteRequest { shard_id: SHARD, command });
        assert!(response.status.ok, "{kind:?} {index}: {:?}", response.status);
    }
}

fn dump_everything(engine: &TemporalEngine) {
    let request: StorageManagerCycleRequest = serde_json::from_str(
        // No eviction in this cycle: these kinds are releasable, so an evicting cycle would release the
        // bucket itself and leave the test nothing to release.
        r#"{"shard_id":1,"block_gc_delayed_destroy_grace_ms":0,"max_dump_buckets_per_round":1000000,"enable_evict":false}"#,
    )
    .expect("the cycle request parses");
    engine.run_storage_manager_cycle(request);
}

/// Every member the store answers for the object, as a sorted list.
fn members_read(engine: &TemporalEngine, kind: Kind, upto: usize) -> Vec<Vec<u8>> {
    match kind {
        Kind::Set => {
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::SetMembers { key: kind.key().into() },
            });
            assert!(response.status.ok, "{:?}", response.status);
            match response.response {
                CommandResponse::Members { mut members } => {
                    members.sort();
                    members
                }
                other => panic!("set members: {other:?}"),
            }
        }
        Kind::List => {
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::ListRange { key: kind.key().into(), start: 0, stop: -1 },
            });
            assert!(response.status.ok, "{:?}", response.status);
            match response.response {
                // Pushed in index order on the right, so the range is already in member order.
                CommandResponse::Members { members } => members,
                other => panic!("list range: {other:?}"),
            }
        }
        Kind::Zset => (0..upto)
            .filter(|index| {
                let response = engine.execute(ExecuteRequest {
                    shard_id: SHARD,
                    command: Command::ZSetScore { key: kind.key().into(), member: member(*index) },
                });
                assert!(response.status.ok, "{:?}", response.status);
                !format!("{:?}", response.response).contains("None")
            })
            .map(member)
            .collect(),
    }
}

fn assert_every_member(engine: &TemporalEngine, kind: Kind, count: usize, when: &str) {
    let expected: Vec<Vec<u8>> = (0..count).map(member).collect();
    assert_eq!(members_read(engine, kind, count), expected, "{kind:?} {when}");
}

fn block_index_of(engine: &TemporalEngine, bucket: u32) -> (String, usize) {
    engine.shards.with_state(SHARD, |shard| {
        let node = shard.expect("shard").bucket_index.bucket_map.get(&bucket).expect("bucket node");
        let mut entries = node.block_index.iter().map(|entry| format!("{entry:?}")).collect::<Vec<_>>();
        entries.sort();
        (entries.join("\n"), entries.len())
    })
}

fn release(engine: &TemporalEngine, bucket: u32) -> (Vec<u32>, usize) {
    engine.shards.with_state_mut(SHARD, |shard| {
        let outcome = crate::engine::storage_bucket_internals::release_bucket_blocks(shard.expect("shard"), &[bucket]);
        (outcome.released_buckets, outcome.released_blocks)
    })
}

fn blocks_released_under(kind: Kind) -> u64 {
    crate::engine::storage_bucket_internals::released_blocks_by_kind()
        .into_iter()
        .find(|(name, _)| *name == kind.name())
        .map_or(0, |(_, count)| count)
}

#[test]
fn a_wide_set_or_zset_releases_every_block_reads_while_released_and_reloads_the_exact_index() {
    for kind in KINDS {
        let root = tempfile::tempdir().unwrap();
        let engine = engine_at(root.path());
        write_members(&engine, kind, 0..MEMBERS);
        dump_everything(&engine);
        let bucket = engine.routing_bucket_for_key(SHARD, kind.key());
        let (before, blocks) = block_index_of(&engine, bucket);
        assert!(blocks > 1, "{kind:?}: the fixture's object sits in {blocks} block(s)");

        let counted = blocks_released_under(kind);
        let (released, released_blocks) = release(&engine, bucket);
        assert_eq!(released, vec![bucket], "{kind:?}: the bucket was not released");
        assert_eq!(released_blocks, blocks, "{kind:?}: released {released_blocks} of {blocks} blocks");
        assert_eq!(blocks_released_under(kind) - counted, blocks as u64, "{kind:?}: not counted under its kind");

        engine.cache.invalidate_shard(SHARD).unwrap();
        assert_every_member(&engine, kind, MEMBERS, "while released");

        let _ = engine.shards.with_state_mut(SHARD, |shard| {
            crate::engine::storage_bucket_internals::reload_released_bucket(shard.expect("shard"), SHARD, bucket)
        });
        let (after, after_blocks) = block_index_of(&engine, bucket);
        assert_eq!(after_blocks, blocks, "{kind:?}: the reload rebuilt {after_blocks} of {blocks} blocks");
        assert_eq!(after, before, "{kind:?}: the reloaded block index differs from the one released");
    }
}

#[test]
fn a_write_while_a_set_or_zset_bucket_is_released_lands_and_keeps_every_member() {
    for kind in KINDS {
        let root = tempfile::tempdir().unwrap();
        let engine = engine_at(root.path());
        write_members(&engine, kind, 0..MEMBERS);
        dump_everything(&engine);
        let bucket = engine.routing_bucket_for_key(SHARD, kind.key());
        let (released, _) = release(&engine, bucket);
        assert_eq!(released, vec![bucket], "{kind:?}");
        write_members(&engine, kind, MEMBERS..MEMBERS + 1);
        engine.cache.invalidate_shard(SHARD).unwrap();
        assert_every_member(&engine, kind, MEMBERS + 1, "after a write into the released bucket");
    }
}

#[test]
fn a_released_set_or_zset_bucket_survives_the_process_ending_and_a_reopen() {
    for kind in KINDS {
        let root = tempfile::tempdir().unwrap();
        {
            let engine = engine_at(root.path());
            write_members(&engine, kind, 0..MEMBERS);
            dump_everything(&engine);
            let bucket = engine.routing_bucket_for_key(SHARD, kind.key());
            let (released, _) = release(&engine, bucket);
            assert_eq!(released, vec![bucket], "{kind:?}");
        }
        let reopened = engine_at(root.path());
        assert_every_member(&reopened, kind, MEMBERS, "after a reopen");
    }
}
