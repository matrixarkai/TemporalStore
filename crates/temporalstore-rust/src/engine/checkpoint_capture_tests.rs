// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::engine::*;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 << 20,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    let response = engine.batch_execute(crate::types::BatchExecuteRequest {
        shard_id: 1,
        commands: (0..128)
            .map(|index| Command::StringSet {
                key: format!("checkpoint-{index}"),
                value: vec![b'x'; 128],
            })
            .collect(),
    });
    assert!(response.status.ok);
    assert!(response.responses.iter().all(|row| row.status.ok));
    engine
}

#[test]
fn checkpoint_capture_rebuilds_exact_state_after_writer_progress() {
    fn assert_send<T: Send>() {}
    assert_send::<ShardCheckpointCapture>();
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (expected, captured) = engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        for index in 0..4096 {
            shard.wal_resident_blocks.insert(
                index,
                WalResidentBlock {
                    log_id: index + 1,
                    sequence: index + 7,
                },
            );
        }
        shard.context_event_timeline.insert(
            Arc::from("timeline"),
            (0..128).map(|id| (id, id * 3)).collect(),
        );
        shard.live_user_bytes = 123456;
        shard.live_objects_with_logical_size = 128;
        shard.index_flush_countdown = 19;
        shard.bucket_index.bucket_map.dirty_buckets();
        let captured = shard.capture_for_checkpoint();
        assert!(captured.rest.wal_resident_blocks.is_empty());
        assert!(captured.rest.bucket_index.bucket_map.is_empty());
        assert!(captured
            .rest
            .bucket_index
            .object_block_lookup
            .by_model
            .is_empty());
        assert!(captured.rest.dirty_objects.by_key.is_empty());
        assert_eq!(captured.wal.0.len(), shard.wal_resident_blocks.len());
        assert_eq!(
            captured.buckets.nodes.0.len(),
            shard.bucket_index.bucket_map.len()
        );
        (shard.clone(), captured)
    });
    assert!(matches!(engine.shards.handle(1).unwrap().try_write_loaded_for_test(), Ok(true)));
    let writer = engine.clone();
    let (sent, received) = std::sync::mpsc::sync_channel(1);
    let thread = std::thread::spawn(move || {
        let result = writer.execute(crate::types::ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "later".into(),
                value: vec![b'y'; 128],
            },
        });
        sent.send(result.status.ok).unwrap();
    });
    assert!(received
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap());
    thread.join().unwrap();
    let actual = captured.finish();
    assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
    assert_eq!(
        serde_json::to_value(&actual).unwrap(),
        serde_json::to_value(&expected).unwrap()
    );
}

#[test]
fn checkpoint_capture_preserves_empty_groups_and_dirty_key_shapes() {
    let mut shard = ShardState::default();
    shard.dirty_objects.by_bucket.insert(1, DirtyKeySet::Empty);
    shard
        .dirty_objects
        .by_bucket
        .insert(2, DirtyKeySet::One(Arc::from("one")));
    shard
        .dirty_objects
        .by_bucket
        .insert(3, DirtyKeySet::Many(Box::new(BTreeSet::new())));
    shard.dirty_objects.by_bucket.insert(
        4,
        DirtyKeySet::Many(Box::new(
            [Arc::from("a"), Arc::from("b")].into_iter().collect(),
        )),
    );
    shard
        .bucket_index
        .object_block_lookup
        .by_model
        .insert(Arc::from("empty"), BTreeMap::new());
    let actual = shard.capture_for_checkpoint().finish();
    assert_eq!(format!("{actual:?}"), format!("{:?}", shard.clone()));
}

#[test]
fn checkpoint_capture_preserves_lineage_and_bucket_dump_expiry_projection() {
    let mut shard = ShardState::default();
    let key: Arc<str> = Arc::from("ttl-owner");
    shard.expires_at_ms_mut().insert(key.clone(), 123_456);
    shard.expiry_by_bucket.insert(0, 123_456, key.clone());
    shard.expiry_scan_positions = [Some((123_456, key.clone())), Some((99, key.clone()))];
    shard.feature_max_age_ms = 543;
    shard.file_restore_frontier = Some(("shared-file".into(), 71));
    shard.captured_relocation_sequence = 37;
    shard.source_owner_range = Some((11, 77));
    shard.blockless_owners.entry(17).or_default().insert(key.clone());

    let full = shard.capture_for_checkpoint().finish();
    assert_eq!(format!("{full:?}"), format!("{:?}", shard.clone()));
    assert_eq!(full.expiry_scan_positions, shard.expiry_scan_positions);
    assert_eq!(full.expiry_by_bucket, shard.expiry_by_bucket);

    let captured = shard.capture_for_bucket_dump_checkpoint();
    assert!(captured.rest.expiry_by_bucket.is_empty());
    assert_eq!(captured.rest.expiry_scan_positions, [None, None]);
    let dump = captured.finish();
    let expected = shard.clone_for_bucket_dump();
    assert_eq!(format!("{dump:?}"), format!("{expected:?}"));
    assert_eq!(serde_json::to_value(&dump).unwrap(), serde_json::to_value(&expected).unwrap());
    assert_eq!(dump.expires_at_ms().get(key.as_ref()), Some(&123_456));
    assert_eq!(dump.source_owner_range, Some((11, 77)));
    assert_eq!(dump.file_restore_frontier, Some(("shared-file".into(), 71)));
    assert_eq!(dump.captured_relocation_sequence, 37);
    assert_eq!(dump.feature_max_age_ms, 543);
    assert_eq!(dump.blockless_owners, shard.blockless_owners);
    assert!(!shard.expiry_by_bucket.is_empty());
}

#[test]
fn checkpoint_capture_restores_released_buckets_without_changing_live_eviction() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
    let (released, blocks, _) = engine.release_all_releasable_bucket_index_blocks(1);
    assert!(released > 0 && blocks > 0);
    let (mut expected, released_before) = engine.shards.with_state(1, |state| {
        let shard = state.unwrap();
        let mut expected = shard.clone();
        expected.applied_wal_sequence = Some(shard.checkpoint_wal_sequence().unwrap());
        (expected, shard.bucket_index.released_buckets.clone())
    });
    storage_bucket_internals::restore_released_buckets_in_checkpoint(&mut expected, 1);
    let (actual, _) = engine.capture_shard_checkpoint(1).unwrap();
    assert!(actual.bucket_index.released_buckets.is_empty());
    assert_eq!(
        serde_json::to_value(&actual).unwrap(),
        serde_json::to_value(&expected).unwrap()
    );
    assert_eq!(actual.applied_wal_sequence, expected.applied_wal_sequence);
    assert_eq!(
        engine.shards.with_state(1, |state| state.unwrap().bucket_index.released_buckets.clone()),
        released_before
    );
}

/// The addresses of the nodes the live shard holds, taken without holding a pointer to any of
/// them: a held pointer would make the next write copy the node it reaches.
fn live_node_addresses(engine: &TemporalEngine) -> Vec<(u32, usize)> {
    engine.shards.with_state(1, |state| {
        state.unwrap().bucket_index.bucket_map.nodes.iter()
            .map(|(bucket, node)| (*bucket, Arc::as_ptr(node) as usize))
            .collect()
    })
}

fn captured_node_addresses(image: &ShardState) -> Vec<(u32, usize)> {
    image.bucket_index.bucket_map.nodes.iter()
        .map(|(bucket, node)| (*bucket, Arc::as_ptr(node) as usize))
        .collect()
}

/// THE CAPTURE'S HOLD IS THE NUMBER OF BUCKETS, NOT THEIR SIZE: it takes a pointer to each node.
/// A write that reaches a held node copies that one node and leaves the image as captured; the
/// buckets it does not reach stay shared. Planted fault: `CAPTURE_COPIES_NODES_FOR_PLANT`
/// (see the next test).
#[test]
fn a_capture_shares_the_live_buckets_and_a_write_copies_only_the_bucket_it_reaches() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let image = engine.shards.with_state(1, |state| state.unwrap().capture_for_bucket_dump_checkpoint()).finish();
    let held = captured_node_addresses(&image);
    assert!(!held.is_empty(), "the control shard has no buckets");
    assert_eq!(
        live_node_addresses(&engine), held,
        "the capture must hold the live nodes themselves, not copies of them"
    );
    let before = format!("{image:?}");
    let live_before = engine.shards.with_state(1, |state| format!("{:?}", state.unwrap()));
    let response = engine.execute(crate::types::ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: "checkpoint-5".into(), value: vec![b'z'; 128] },
    });
    assert!(response.status.ok);
    assert_eq!(format!("{image:?}"), before, "a write changed the captured image");
    assert_eq!(captured_node_addresses(&image), held, "the image's nodes moved");
    let live = live_node_addresses(&engine);
    assert_eq!(live.len(), held.len());
    let copied = live.iter().zip(&held).filter(|(live, held)| live != held).count();
    assert_eq!(copied, 1, "one write must copy exactly the one bucket it reached, copied {copied}");
    let live_after = engine.shards.with_state(1, |state| format!("{:?}", state.unwrap()));
    assert_ne!(live_after, live_before, "the write must be visible on the live shard");
    // A second write to the same bucket finds it already copied: the cost is once per bucket per capture.
    let response = engine.execute(crate::types::ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: "checkpoint-5".into(), value: vec![b'w'; 128] },
    });
    assert!(response.status.ok);
    assert_eq!(live_node_addresses(&engine), live, "the second write copied a bucket again");
}

/// Planted fault for the test above: a capture that copies every node, the shape of the hold
/// before nodes were shared, must be seen as not holding the live nodes.
#[test]
fn a_capture_shares_the_live_buckets_planted_copy_is_seen() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    CAPTURE_COPIES_NODES_FOR_PLANT.with(|plant| plant.set(true));
    let image = engine.shards.with_state(1, |state| state.unwrap().capture_for_bucket_dump_checkpoint()).finish();
    CAPTURE_COPIES_NODES_FOR_PLANT.with(|plant| plant.set(false));
    assert_ne!(
        live_node_addresses(&engine), captured_node_addresses(&image),
        "a capture that copies the nodes still looks like one that shares them"
    );
}
