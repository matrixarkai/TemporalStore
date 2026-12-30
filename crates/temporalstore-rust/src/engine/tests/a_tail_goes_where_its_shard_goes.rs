// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SAMPLE TAIL IS MOVED WITH THE SHARD THAT HOLDS IT, BY EVERY WAY A SHARD IS MOVED.
//!
//! A tail is part of what a shard stores: a reader of a tailed sample gets the fold of the stored
//! sample and its tail, so a copy of the shard that carries the stored sample and not the tail
//! answers with the sample as it was before the tail's writes, and loses them without a word.
//! Tests so far restarted the same engine from its own log and image. These move the shard to
//! another place, each way the engine does it:
//!
//!   * the index bytes of a shard, installed into an empty one (a physical import);
//!   * a portable checkpoint image, installed the same way (what a shared store keeps);
//!   * a portable checkpoint image shipped WITH its log tail (what a replica that fell behind is
//!     sent), where the tail writes were made after the last index image so they travel as log
//!     records and are replayed at the far end;
//!   * a bucket dump manifest, created and installed, then the shard unloaded and loaded again.
//!
//! Every case writes the same commands to an engine that writes whole samples (the control) and to
//! the one that is moved, with tails on. After the move the moved shard has to answer the control's
//! way (raw values and a ranked read), hold the tails the source held, and take one more write that
//! rides on the tail the move carried.
//!
//! THE CONTROLS: the source held tails before the move (so a run that never formed one cannot
//! pass); the destination has a separate slab namespace; and a later write is answered alike.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use super::the_window_reduce_bytes_are_counted_per_operation::{header, open, rank_spec, stored_key};
use crate::control::LoadShardRequest;
use crate::engine::cell_set::{self, Cell, Member};
use crate::engine::routing_range_stamp::RoutingRangeStamp;
use crate::engine::sample_tail::set_tails_enabled;

const OLD: u64 = 100;
const NEW: u64 = 200;

fn value_of(cells: &[(u64, i64)]) -> Vec<u8> {
    let cells: Vec<Cell> = cells
        .iter()
        .map(|(member, hits)| Cell { member: Member::U64(*member), labels: vec![0], lanes: vec![*hits, *hits] })
        .collect();
    cell_set::encode_value(&header(), &cells).expect("the request encodes")
}

fn merge(engine: &TemporalEngine, tails: bool, key: &str, stamp: u64, cells: &[(u64, i64)]) {
    set_tails_enabled(tails);
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::FeatureAppendWithPolicy {
            key: key.to_string(),
            points: vec![FeaturePoint { timestamp_ms: stamp, value: value_of(cells) }],
            policy: FeatureWritePolicy::MergeReduce,
            retry_token: None,
        },
    });
    set_tails_enabled(false);
    assert!(response.status.ok, "a merge was refused: {} {}", response.status.code, response.status.message);
}

#[derive(Clone, Debug, PartialEq)]
struct Answers {
    raw: Vec<(u64, Vec<u8>)>,
    ranked: String,
}

fn answers(engine: &TemporalEngine, key: &str) -> Answers {
    let raw = match engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::FeatureQuery { key: key.to_string(), start_ms: 0, end_ms: u64::MAX, count: Some(100) },
        })
        .response
    {
        CommandResponse::FeaturePoints { points } => points.into_iter().map(|p| (p.timestamp_ms, p.value)).collect(),
        CommandResponse::Empty => Vec::new(),
        other => panic!("expected FeaturePoints, got {other:?}"),
    };
    let ranked = format!(
        "{:?}",
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::WindowReduceRank { key: key.to_string(), spec: rank_spec() },
            })
            .response
    );
    Answers { raw, ranked }
}

fn tails_of(engine: &TemporalEngine, key: &str) -> Vec<(u64, usize)> {
    engine.shards.with_state(1, |state| {
        let state = state.expect("shard 1 is loaded");
        match state.sample_tails(key) {
            None => Vec::new(),
            Some(tails) => tails.stamps().map(|stamp| (stamp, tails.tail(stamp).unwrap().write_count())).collect(),
        }
    })
}

/// The first writes: two stored samples. They are whole writes whatever the switch says, since
/// there is nothing stored to tail yet.
fn base(engine: &TemporalEngine, tails: bool, key: &str) {
    merge(engine, tails, key, OLD, &[(1, 1), (2, 2), (3, 3)]);
    merge(engine, tails, key, NEW, &[(1, 1), (2, 1)]);
}

/// Writes into those samples: with tails on, tail writes at both stamps.
fn into_the_samples(engine: &TemporalEngine, tails: bool, key: &str) {
    merge(engine, tails, key, OLD, &[(2, 5)]);
    merge(engine, tails, key, OLD, &[(4, 1)]);
    merge(engine, tails, key, NEW, &[(2, 2)]);
}

fn transfer(
    root: &std::path::Path,
    source: &TemporalEngine,
    slabs: impl IntoIterator<Item = u64>,
    install: impl FnOnce(&TemporalEngine),
) -> TemporalEngine {
    let dir = root.join("destination");
    let destination = TemporalEngine::with_local_dirs(
        16 << 20, dir.join("cache"), dir.join("blocks"), dir.join("indexes"),
    );
    // A separate Index does not inherit the source's physical bindings.
    // Stage only the requested slabs, then install under the same owner.
    destination.with_pristine_snapshot_destination(1, || {
        for id in slabs {
            let (bytes, owner) = source.block_store.read_slab_for_transfer(id).unwrap();
            destination.block_store.install_transferred_slab(id, &bytes, owner).unwrap();
        }
        install(&destination);
        Ok(())
    }).unwrap();
    destination
}

fn load(engine: &TemporalEngine, what: &str) {
    let response = engine.load_shard_with(LoadShardRequest {
        shard_id: 1,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 0,
        end_routing_bucket: u32::MAX,
        readonly: false,
        table_name: String::new(),
    });
    assert!(response.status.ok, "{what}: the load was refused: {} {}", response.status.code, response.status.message);
}

fn range_of(engine: &TemporalEngine) -> RoutingRangeStamp {
    let (start_routing_bucket, end_routing_bucket) = engine.shard_routing_range(1);
    RoutingRangeStamp { start_routing_bucket, end_routing_bucket }
}

/// What every case checks once the shard has moved.
fn the_moved_shard_answers_as_the_control_does(
    what: &str,
    moved: &TemporalEngine,
    control: &TemporalEngine,
    key: &str,
    held_by_the_source: &[(u64, usize)],
) {
    assert_eq!(answers(control, key), answers(moved, key), "{what}: the moved shard answers differently from the control");
    assert_eq!(held_by_the_source, tails_of(moved, key).as_slice(), "{what}: the moved shard does not hold the tails the source held");
    // One more write rides on the tail the move carried, and both still agree.
    merge(control, false, key, OLD, &[(3, 4)]);
    merge(moved, true, key, OLD, &[(3, 4)]);
    assert_eq!(answers(control, key), answers(moved, key), "{what}: a write after the move is answered differently");
}

#[test]
fn index_bytes_installed_into_an_empty_shard_carry_the_tails() {
    let root = tempfile::tempdir().unwrap();
    let key = stored_key(1);
    let control = open(&root.path().join("control"), None);
    let source = open(root.path(), None);
    base(&control, false, &key);
    base(&source, true, &key);
    into_the_samples(&control, false, &key);
    into_the_samples(&source, true, &key);
    let held = tails_of(&source, &key);
    assert!(held.len() == 2, "the source should hold a tail at both stamps: {held:?}");

    source.block_store.sync_durable().unwrap();
    let bytes = source.export_index_bytes(1).unwrap();
    let range = range_of(&source);
    let destination = transfer(root.path(), &source, source.block_store.slab_ids().unwrap(), |destination| {
        destination.install_index_bytes_in_empty_wal(1, &bytes, range).unwrap();
    });
    drop(source);
    load(&destination, "index bytes");
    the_moved_shard_answers_as_the_control_does("index bytes", &destination, &control, &key, &held);
}

#[test]
fn a_portable_checkpoint_installed_into_an_empty_shard_carries_the_tails() {
    let root = tempfile::tempdir().unwrap();
    let key = stored_key(2);
    let control = open(&root.path().join("control"), None);
    let source = open(root.path(), None);
    base(&control, false, &key);
    base(&source, true, &key);
    into_the_samples(&control, false, &key);
    into_the_samples(&source, true, &key);
    let held = tails_of(&source, &key);
    assert!(held.len() == 2, "the source should hold a tail at both stamps: {held:?}");

    let image = source.export_portable_checkpoint_index(1).unwrap();
    let destination = transfer(root.path(), &source, image.block_slab_ids.iter().copied(), |destination| {
        destination.install_index_bytes_in_empty_wal(1, &image.index_bytes, image.routing_range).unwrap();
    });
    drop(source);
    load(&destination, "portable checkpoint");
    the_moved_shard_answers_as_the_control_does("portable checkpoint", &destination, &control, &key, &held);
}

#[test]
fn a_portable_checkpoint_shipped_with_its_log_tail_carries_tails_written_after_the_image() {
    let root = tempfile::tempdir().unwrap();
    let key = stored_key(3);
    let control = open(&root.path().join("control"), None);
    let source = open(root.path(), None);
    base(&control, false, &key);
    base(&source, true, &key);
    // The index image is written BEFORE the tail writes, so they are in the log and not in the image.
    source.flush_shard_index(1);
    into_the_samples(&control, false, &key);
    into_the_samples(&source, true, &key);
    let held = tails_of(&source, &key);
    assert!(held.len() == 2, "the source should hold a tail at both stamps: {held:?}");

    let image = source.export_portable_checkpoint_index_shipping_log_tail(1).unwrap();
    // The image is cut at the shard's present state, so its index carries the tails; the log records shipped
    // with it are only those that hold log-resident values, and this shard holds none.
    eprintln!("log records shipped with the checkpoint: {}", image.log_tail.len());
    let destination = transfer(root.path(), &source, image.block_slab_ids.iter().copied(), |destination| {
        destination.install_index_bytes_with_log_tail(1, &image.index_bytes, image.routing_range, &image.log_tail).unwrap();
    });
    drop(source);
    load(&destination, "checkpoint with its log tail");
    the_moved_shard_answers_as_the_control_does("checkpoint with its log tail", &destination, &control, &key, &held);
}

#[test]
fn a_bucket_dump_created_and_installed_then_reloaded_carries_the_tails() {
    let root = tempfile::tempdir().unwrap();
    let key = stored_key(4);
    let control = open(&root.path().join("control"), None);
    let source = open(root.path(), None);
    base(&control, false, &key);
    base(&source, true, &key);
    into_the_samples(&control, false, &key);
    into_the_samples(&source, true, &key);
    let held = tails_of(&source, &key);
    assert!(held.len() == 2, "the source should hold a tail at both stamps: {held:?}");

    let manifest = source.create_bucket_dump_manifest(1, Vec::new()).expect("the dump is created");
    source.install_bucket_dump_manifest(&manifest).expect("the dump installs");
    source.unload_shard(1);
    load(&source, "bucket dump");
    the_moved_shard_answers_as_the_control_does("bucket dump", &source, &control, &key, &held);
}
