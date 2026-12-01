// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SNAPSHOT IMAGE NAMES NO BLOCK THE WRITE-AHEAD LOG STILL HOLDS.
//!
//! A peer installs a snapshot from the image's slabs and its index, and from nothing else: it gets
//! no write-ahead log. So every address the image's index serves must be on a slab. A value the
//! leader still holds only in its log has to be moved onto a slab before the index is encoded, and
//! the portable export does that before it captures.
//!
//! Every kind of log-resident value is seeded on the leader, each with its own control (the leader's
//! count of log-resident blocks rises when that kind is written):
//!   - raft-applied strings, with the value written once;
//!   - strings written straight into the leader's engine with the value written once, under a sync
//!     config;
//!   - hash, set, zset and list elements written straight into the leader's engine under the async
//!     config (a raft apply forces sync storage, so these do not go through raft).
//! The image is the engine's state, so the direct writes are in it.
//!
//! The guarantee is stated on the peer: rebuilt from the image, it names no slab for which
//! `is_wal_resident` holds, and it reads every value back as the leader does. The plant skips the
//! drain, and then no peer may read every value: the leader refuses to read a log-resident slab for
//! transfer so the image never ships, or the peer refuses to rebuild, names a log-resident slab, or
//! reads a value differently.

use super::*;

const STRINGS: usize = 32;
const KEYS: usize = 3;
const ELEMENTS: usize = 4;
const KINDS: [&str; 4] = ["hash", "set", "zset", "list"];

/// Turns the value written once on for EVERY thread for the test's length: the per-thread default is
/// off in test builds, and a raft apply may run on another thread. Restores the variable after.
struct ValueOnceEverywhere(Option<String>);

impl ValueOnceEverywhere {
    fn on() -> Self {
        let previous = std::env::var("TS_SYNC_VALUE_ONCE").ok();
        std::env::set_var("TS_SYNC_VALUE_ONCE", "1");
        Self(previous)
    }
}

impl Drop for ValueOnceEverywhere {
    fn drop(&mut self) {
        match &self.0 {
            Some(value) => std::env::set_var("TS_SYNC_VALUE_ONCE", value),
            None => std::env::remove_var("TS_SYNC_VALUE_ONCE"),
        }
    }
}

fn log_resident_slabs(engine: &TemporalEngine) -> Vec<u64> {
    engine
        .live_block_slab_ids(1)
        .into_iter()
        .filter(|id| crate::wal_record::is_wal_resident(*id))
        .collect()
}

fn set_async(engine: &TemporalEngine, async_storage: bool) {
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: crate::control::Config { version: 2, async_storage, ..Default::default() },
            })
            .ok,
        "the config must apply"
    );
}

fn container_key(kind: &str, item: usize) -> String {
    format!("{kind}-{item:03}")
}

fn write_kind(engine: &TemporalEngine, kind: &str) {
    for item in 0..KEYS {
        for element in 0..ELEMENTS {
            let member = format!("{kind}-{item:03}-{element}").into_bytes();
            let key = container_key(kind, item);
            let command = match kind {
                "hash" => Command::HashSet { key, field: format!("f{element}"), value: member },
                "set" => Command::SetAdd { key, member },
                "zset" => Command::ZSetAdd { key, member, score: element as f64 },
                _ => Command::ListPush { key, member, left: false },
            };
            let response = engine.execute(ExecuteRequest { shard_id: 1, command });
            assert!(response.status.ok, "{kind} write {item}/{element}: {:?}", response.status);
        }
    }
}

/// Every object of `kind`, read whole, in a form that does not depend on a set's iteration order.
fn read_kind(engine: &TemporalEngine, kind: &str) -> Vec<String> {
    (0..KEYS)
        .map(|item| {
            let key = container_key(kind, item);
            let command = match kind {
                "hash" => Command::HashGetAll { key },
                "set" => Command::SetMembers { key },
                "zset" => Command::ZSetRange { key, start: 0, stop: -1, rev: false },
                _ => Command::ListRange { key, start: 0, stop: -1 },
            };
            let response = engine.execute(ExecuteRequest { shard_id: 1, command });
            if !response.status.ok {
                return format!("{kind} read {item} failed: {:?}", response.status);
            }
            match &response.response {
                CommandResponse::Members { members, .. } if kind == "set" => {
                    let mut members = members.clone();
                    members.sort();
                    format!("{members:?}")
                }
                other => format!("{other:?}"),
            }
        })
        .collect()
}

fn read_string(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    match engine
        .execute(ExecuteRequest { shard_id: 1, command: Command::StringGet { key: key.to_string() } })
        .response
    {
        CommandResponse::Bytes { value } => value,
        _ => None,
    }
}

/// Everything the leader serves, per kind, in one comparable form.
fn served(engine: &TemporalEngine) -> Vec<(String, Vec<String>)> {
    let mut out = Vec::new();
    let strings = (0..STRINGS)
        .map(|index| format!("{:?}", read_string(engine, &format!("raft-{index:04}"))))
        .chain((0..STRINGS).map(|index| format!("{:?}", read_string(engine, &format!("once-{index:04}")))))
        .collect();
    out.push(("strings".to_string(), strings));
    for kind in KINDS {
        out.push((kind.to_string(), read_kind(engine, kind)));
    }
    out
}

/// A leader holding every kind of log-resident value, each kind checked to have added some.
fn leader_with_log_resident_values() -> (RaftCluster, Vec<(String, Vec<String>)>) {
    let cluster = RaftCluster::new_single_shard(1, [1, 2, 3]);
    let leader = cluster.node_engine_for_test(1).expect("the leader serves an engine");

    let before = leader.wal_resident_block_count(1);
    for index in 0..STRINGS {
        cluster
            .propose(Command::StringSet {
                key: format!("raft-{index:04}"),
                value: format!("raft-string-{index}").into_bytes(),
            })
            .expect("propose must succeed");
    }
    let after = leader.wal_resident_block_count(1);
    assert!(after > before, "CONTROL: raft-applied strings left no log-resident value ({before} -> {after})");

    set_async(&leader, false);
    let before = after;
    for index in 0..STRINGS {
        let response = leader.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("once-{index:04}"),
                value: format!("once-string-{index}").into_bytes(),
            },
        });
        assert!(response.status.ok, "once-{index:04}: {:?}", response.status);
    }
    let after = leader.wal_resident_block_count(1);
    assert!(after > before, "CONTROL: value-once strings left no log-resident value ({before} -> {after})");

    set_async(&leader, true);
    for kind in KINDS {
        let before = leader.wal_resident_block_count(1);
        write_kind(&leader, kind);
        let after = leader.wal_resident_block_count(1);
        assert!(after > before, "CONTROL: async {kind} writes left no log-resident value ({before} -> {after})");
    }
    assert!(!log_resident_slabs(&leader).is_empty(), "CONTROL: the leader serves no log-resident address");
    let expected = served(&leader);
    (cluster, expected)
}

#[test]
fn a_peer_rebuilt_from_a_snapshot_image_reads_every_value_without_the_write_ahead_log() {
    let _everywhere = ValueOnceEverywhere::on();
    let _value_once = crate::engine::value_once_in_test(true);
    let (cluster, expected) = leader_with_log_resident_values();

    let snapshot = cluster.create_snapshot().expect("create_snapshot must succeed");
    assert!(snapshot.state_image.is_some(), "the state-image path is the one under test");
    let peer = crate::raft::rebuild_snapshot_engine(&snapshot).expect("the peer must rebuild");
    assert_eq!(
        log_resident_slabs(&peer),
        Vec::<u64>::new(),
        "the image names a slab only the leader's write-ahead log holds, and the peer has no log"
    );
    let got = served(&peer);
    for ((kind, want), (_, have)) in expected.iter().zip(got.iter()) {
        assert_eq!(have, want, "a peer rebuilt with no write-ahead log reads {kind} differently");
    }
}

/// THE PLANT: the same export with the drain skipped. The leader must then refuse to ship the image,
/// or the peer must refuse to rebuild, name a log-resident slab, or read some kind differently -- or
/// the test above could pass for a reason other than the drain.
#[test]
fn without_the_drain_a_peer_rebuilt_from_the_image_cannot_read_every_value() {
    let _everywhere = ValueOnceEverywhere::on();
    let _value_once = crate::engine::value_once_in_test(true);
    let (cluster, expected) = leader_with_log_resident_values();

    crate::engine::skip_portable_checkpoint_drain_for_test(true);
    let snapshot = cluster.create_snapshot();
    crate::engine::skip_portable_checkpoint_drain_for_test(false);
    let snapshot = match snapshot {
        // The image names a log-resident slab and the leader refuses to read it for transfer: the
        // image never ships, which is the failure the drain prevents.
        Err(RaftError::SnapshotReadUnavailable { block_slab_id: Some(id), .. })
            if crate::wal_record::is_wal_resident(id) =>
        {
            return;
        }
        other => other.expect("create_snapshot must succeed or refuse a log-resident slab"),
    };
    match crate::raft::rebuild_snapshot_engine(&snapshot) {
        // Refusing to rebuild an image that needs a log is a failure the drain prevents, too.
        Err(_) => {}
        Ok(peer) => {
            let named = log_resident_slabs(&peer);
            // Which kinds the skipped drain left unreadable: when only one is, that kind alone carries
            // this plant, and the log names it so a later change to it is not mistaken for noise.
            let differing: Vec<String> = served(&peer)
                .into_iter()
                .zip(expected.iter())
                .filter(|((_, have), (_, want))| have != want)
                .map(|((kind, _), _)| kind)
                .collect();
            eprintln!("plant: log-resident slabs named {named:?}; kinds read differently {differing:?}");
            let differs = !differing.is_empty();
            assert!(
                !named.is_empty() || differs,
                "with the drain skipped the peer named no log-resident slab and read every kind as \
                 the leader does, so the test above does not depend on the drain"
            );
        }
    }
}
