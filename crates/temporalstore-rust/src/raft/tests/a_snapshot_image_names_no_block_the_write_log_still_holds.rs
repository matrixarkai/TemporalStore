// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SNAPSHOT IMAGE CARRIES WHAT ITS SLABS DO NOT COVER, AND THE LEADER WRITES NOTHING TO BUILD IT.
//!
//! A peer installs a snapshot from the image's slabs, its index and the write-ahead log records the
//! slabs do not cover (`log_tail`). A value the leader still holds only in its log is named by the
//! index with a log address; the records those addresses resolve into travel with the image and are
//! appended to the peer's own log, so every address resolves on the peer through the same read path
//! the leader uses. Nothing is moved onto a slab to build the image.
//!
//! Every kind of log-resident value is seeded on the leader, each with its own control (the leader's
//! count of log-resident blocks rises when that kind is written):
//!   - raft-applied strings, with the value written once;
//!   - strings written straight into the leader's engine with the value written once, under a sync
//!     config;
//!   - hash, set, zset and list elements written straight into the leader's engine under the async
//!     config (a raft apply forces sync storage, so these do not go through raft).
//!
//! The guarantees, each stated on the peer or on the leader:
//!   - the leader's block store writes no byte across `create_snapshot`;
//!   - the peer, rebuilt from the image, reads every value back as the leader does;
//!   - and a peer that crashes right after the install and reopens reads every value again, so the
//!     tail is durable in the peer's own log and not only in memory;
//!   - a write the peer accepts after the install survives that crash too.
//! The plants: an image whose tail is emptied is refused by the install; an install that keeps the
//! sender's log ids in the placements cannot read the values it was given; and a frontier stamped
//! above the anchor loses the first write the peer accepts after the install.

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


/// The peer's engine over directories that outlive it, so a test can drop it (a crash: no unload) and
/// reopen it.
fn durable_peer_engine(dir: &std::path::Path) -> TemporalEngine {
    TemporalEngine::with_local_dirs(1 << 22, dir.join("cache"), dir.join("blocks"), dir.join("indexes"))
}

fn reopen(dir: &std::path::Path) -> TemporalEngine {
    let engine = durable_peer_engine(dir);
    engine.load_shard(1);
    engine
}

fn assert_serves(peer: &TemporalEngine, expected: &[(String, Vec<String>)], when: &str) {
    for ((kind, want), (_, have)) in expected.iter().zip(served(peer).iter()) {
        assert_eq!(have, want, "{when}: a peer reads {kind} differently from the leader");
    }
}

#[test]
fn a_peer_rebuilt_from_a_snapshot_image_reads_every_value_from_the_shipped_log_tail() {
    let _everywhere = ValueOnceEverywhere::on();
    let _value_once = crate::engine::value_once_in_test(true);
    let (cluster, expected) = leader_with_log_resident_values();
    let leader = cluster.node_engine_for_test(1).expect("the leader serves an engine");

    let written_before = leader.block_store().stats().bytes_written;
    let snapshot = cluster.create_snapshot().expect("create_snapshot must succeed");
    assert_eq!(
        leader.block_store().stats().bytes_written,
        written_before,
        "building the snapshot wrote to the leader's block store"
    );
    let image = snapshot.state_image.as_ref().expect("the state-image path is the one under test");
    assert!(!image.log_tail.is_empty(), "CONTROL: the leader holds log-resident values and the image carries no tail");
    assert!(
        image.slabs.iter().all(|slab| !crate::wal_record::is_wal_resident(slab.block_slab_id)),
        "the image ships the log sentinel as a slab"
    );

    // The install, into an engine over directories that survive it.
    let dir = tempfile::tempdir().unwrap();
    let peer = crate::raft::rebuild_snapshot_engine_in(&snapshot, durable_peer_engine(dir.path()))
        .expect("the peer must rebuild from the image and its tail");
    assert_serves(&peer, &expected, "after the install");

    // A write the peer accepts after the install, then a crash (no unload) and a reopen.
    let response = peer.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: "after-install".to_string(), value: b"peer-write".to_vec() },
    });
    assert!(response.status.ok, "{:?}", response.status);
    drop(peer);
    let reopened = reopen(dir.path());
    assert_serves(&reopened, &expected, "after a crash and a reopen");
    assert_eq!(
        read_string(&reopened, "after-install"),
        Some(b"peer-write".to_vec()),
        "a write the peer accepted after the install was lost by the reopen"
    );
}

fn physical_string_snapshot_image() -> RaftSnapshotStateImage {
    let _physical = crate::engine::value_once_in_test(false);
    let leader = TemporalEngine::default();
    leader.load_shard(1);
    set_async(&leader, false);
    let response = leader.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: "physical".into(), value: b"snapshot value".to_vec() },
    });
    assert!(response.status.ok, "{:?}", response.status);
    let image = super::super::cluster_snapshot::build_state_image(&leader, 1).unwrap();
    assert!(!image.slabs.is_empty(), "the test needs a real physical slab to transfer");
    assert!(image.log_tail.is_empty(), "this image must not require a carried WAL tail");
    assert!(image.slabs.iter().any(|slab| slab.owner_shard_id == Some(1)));
    image
}

#[test]
fn a_snapshot_refuses_old_index_history_before_transferring_any_slab() {
    let image = physical_string_snapshot_image();
    let root = tempfile::tempdir().unwrap();
    let peer = durable_peer_engine(root.path());
    let index = peer.index_log_store();
    let prior = index.set_slabs(1, Vec::new()).unwrap();
    assert!(prior > 0);
    let mut attempted = 0;
    let result = install_snapshot_image(&peer, 1, &image, || attempted += 1);
    assert!(matches!(result, Err(RaftError::SnapshotEncoding(ref error))
        if error.contains("still holds an index log")), "{result:?}");
    assert_eq!(attempted, 0);
    assert_eq!(index.stats(1).last_sequence, prior);
}

#[test]
fn a_physical_snapshot_can_retry_on_reopen_after_catalog_publication_fails() {
    let image = physical_string_snapshot_image();
    let root = tempfile::tempdir().unwrap();
    let peer = durable_peer_engine(root.path());
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let recorded = Arc::clone(&calls);
    peer.block_store().set_slab_meta_sink(move |shard, rows| {
        assert_eq!(shard, 1);
        assert!(!rows.is_empty());
        recorded.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Err("injected snapshot catalog publication refusal".into())
    });
    let error = install_snapshot_image(&peer, 1, &image, || {}).unwrap_err();
    assert!(matches!(error, RaftError::SnapshotEncoding(ref text)
        if text.contains("injected snapshot catalog publication refusal")), "{error:?}");
    assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert!(peer.loaded_shard_ids().is_empty());
    assert!(read_string(&peer, "physical").is_none());
    let log = peer.index_log_store();
    assert!(log.only_physical_staging(1, log.stats(1).last_sequence).unwrap());
    drop(log);
    drop(peer);

    let retry = durable_peer_engine(root.path());
    let log = retry.index_log_store();
    assert!(log.only_physical_staging(1, log.stats(1).last_sequence).unwrap());
    drop(log);
    install_snapshot_image(&retry, 1, &image, || {}).unwrap();
    assert_eq!(read_string(&retry, "physical"), Some(b"snapshot value".to_vec()));
    let catalog = retry.index_log_store().latest_slab_catalog(1).unwrap().unwrap();
    for slab in image.slabs.iter().filter(|slab| slab.owner_shard_id == Some(1)) {
        assert!(catalog.slabs.iter().any(|row|
            row.block_slab_id == slab.block_slab_id && row.owner_shard_id == Some(1)));
    }
    drop(retry);
    let peer = reopen(root.path());
    assert_eq!(read_string(&peer, "physical"), Some(b"snapshot value".to_vec()));
}

/// THE PLANT: the same image with its tail emptied. The install must refuse it (the index names log
/// addresses nothing on the peer can resolve), or the peer must read some kind differently.
#[test]
fn an_image_whose_tail_is_emptied_is_refused_by_the_install() {
    let _everywhere = ValueOnceEverywhere::on();
    let _value_once = crate::engine::value_once_in_test(true);
    let (cluster, expected) = leader_with_log_resident_values();
    let mut snapshot = cluster.create_snapshot().expect("create_snapshot must succeed");
    snapshot.state_image.as_mut().expect("a state image").log_tail.clear();
    match crate::raft::rebuild_snapshot_engine(&snapshot) {
        Err(_) => {}
        Ok(peer) => {
            let differs = served(&peer).iter().zip(expected.iter()).any(|((_, have), (_, want))| have != want);
            assert!(differs, "with the tail emptied the peer read every kind as the leader does: the tail is not what carries them");
        }
    }
}

/// THE PLANT for the placement rewrite: the install keeps the sender's log ids in the placements. They
/// are positions in a log the peer does not have, so the peer must fail to read what it was given.
#[test]
fn placements_that_keep_the_senders_log_ids_cannot_be_read_by_the_peer() {
    let _everywhere = ValueOnceEverywhere::on();
    let _value_once = crate::engine::value_once_in_test(true);
    let (cluster, _) = leader_with_log_resident_values();
    // Retire the first record so that the shipped suffix starts at a
    // different byte offset on the peer. A full copy can preserve every ID.
    let leader = cluster.node_engine_for_test(1).unwrap();
    let replacement = leader.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "raft-0000".into(),
            value: b"replacement".to_vec(),
        },
    });
    assert!(replacement.status.ok);
    let expected = served(&leader);
    let mut snapshot = cluster.create_snapshot().expect("create_snapshot must succeed");
    let tail = &mut snapshot.state_image.as_mut().unwrap().log_tail;
    assert!(tail.len() > 1);
    tail.remove(0);
    let control = crate::raft::rebuild_snapshot_engine(&snapshot).expect("install the retained suffix");
    assert_eq!(served(&control), expected);
    let offsets = |engine: &TemporalEngine| {
        let (records, truncated) = engine.write_ahead_log_store()
            .scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        records.into_iter().map(|(id, record)| (record.sequence, id))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let source = offsets(&leader);
    let landed = offsets(&control);
    assert!(landed.iter().any(|(seq, id)| source.get(seq).is_some_and(|old| old != id)));
    crate::engine::install_keeps_sender_log_ids_for_test(true);
    let rebuilt = crate::raft::rebuild_snapshot_engine(&snapshot);
    crate::engine::install_keeps_sender_log_ids_for_test(false);
    match rebuilt {
        Err(_) => {}
        Ok(peer) => {
            let differs = served(&peer).iter().zip(expected.iter()).any(|((_, have), (_, want))| have != want);
            assert!(differs, "the peer read every kind with the sender's log ids, so the placement rewrite is not what resolves them");
        }
    }
}

/// THE PLANT for the frontier: stamped one above the anchor, the peer's first write takes the sequence
/// the frontier already covers, and a reopen skips it.
#[test]
fn a_frontier_stamped_above_the_anchor_loses_the_first_write_after_the_install() {
    let _everywhere = ValueOnceEverywhere::on();
    let _value_once = crate::engine::value_once_in_test(true);
    let (cluster, _expected) = leader_with_log_resident_values();
    let snapshot = cluster.create_snapshot().expect("create_snapshot must succeed");
    let dir = tempfile::tempdir().unwrap();
    crate::engine::install_stamps_frontier_above_anchor_for_test(true);
    let peer = crate::raft::rebuild_snapshot_engine_in(&snapshot, durable_peer_engine(dir.path()));
    crate::engine::install_stamps_frontier_above_anchor_for_test(false);
    let peer = peer.expect("the plant still installs");
    let response = peer.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: "after-install".to_string(), value: b"peer-write".to_vec() },
    });
    assert!(response.status.ok, "{:?}", response.status);
    drop(peer);
    let reopened = reopen(dir.path());
    assert_ne!(
        read_string(&reopened, "after-install"),
        Some(b"peer-write".to_vec()),
        "a frontier above the anchor kept the peer's first write, so the first test cannot see the frontier"
    );
}
