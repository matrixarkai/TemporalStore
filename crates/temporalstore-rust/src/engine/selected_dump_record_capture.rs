// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Owned selected records, not a complete shard image or permission to publish one.
use super::*;

pub(super) struct CapturedBucketDumpRecords {
    owner: shard_guard::ShardHandle,
    publication: checkpoint_publication::CheckpointPublication,
    growth: Option<crate::wal::WalDumpFence>,
    retention: crate::wal::CapturedDumpRetention,
    anchor: u64,
    selected: BTreeSet<u32>,
    nodes: Vec<(u32, BucketNode)>,
    records: Vec<crate::index_log::BucketDump>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SelectedRecordCaptureUnavailable {
    EmptySelection,
    BulkImage,
    OwnerGone,
    IncompleteApplication,
    ReleasedBucket,
    EmptyOwnerRetirement,
    Retention(crate::wal::DumpRetentionUnavailable),
}

impl TemporalEngine {
    /// Called after selected page preparation. No frame reads, image encoding or publication.
    /// A caller must use the complete path for inputs whose reconstruction is not joined here.
    pub(super) fn capture_selected_dump_records_for_owner(
        &self,
        owner: &shard_guard::ShardHandle,
        selected: &BTreeSet<u32>,
    ) -> Result<CapturedBucketDumpRecords, SelectedRecordCaptureUnavailable> {
        use SelectedRecordCaptureUnavailable as Unavailable;
        if selected.is_empty() { return Err(Unavailable::EmptySelection); }
        if bulk_ingest_mode() { return Err(Unavailable::BulkImage); }
        let shard_id = owner.shard_id();
        self.shards.with_handle_state(owner, |state| {
            let state = state.ok_or(Unavailable::OwnerGone)?;
            let anchor = state.checkpoint_wal_sequence().ok_or(Unavailable::IncompleteApplication)?;
            let (start, end) = state.routing_range();
            for bucket in selected {
                if state.bucket_index.released_buckets.contains(bucket) {
                    return Err(Unavailable::ReleasedBucket);
                }
                if state.bucket_index.bucket_map.get(bucket).is_some_and(|node| {
                    node.deleted() && node.block_index.is_empty() && !node.deleted_object_index.is_empty()
                }) {
                    return Err(Unavailable::EmptyOwnerRetirement);
                }
            }
            let retention = self.wal_store.try_capture_dump_retention(shard_id)
                .map_err(Unavailable::Retention)?;
            let publication = self.checkpoint_publications.capture(shard_id);
            let growth = self.wal_store.capture_dump_fence(shard_id, anchor);
            let mut nodes = Vec::with_capacity(selected.len());
            let mut records = Vec::with_capacity(selected.len());
            for &bucket in selected {
                if let Some(node) = state.bucket_index.bucket_map.get(&bucket) {
                    nodes.push((bucket, node.clone()));
                }
                let keys = state.dirty_objects.keys_in_bucket(bucket);
                if !keys.is_empty() {
                    records.push(build_bucket_dump(state, bucket, anchor, &keys, start, end));
                }
            }
            Ok(CapturedBucketDumpRecords {
                owner: owner.clone(), publication, growth, retention, anchor,
                selected: selected.clone(), nodes, records,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index_log::IndexEncode as _;

    fn key_at(bucket: u32, label: &str) -> String {
        (0..10_000).map(|index| format!("selected-record-{label}-{index}"))
            .find(|key| super::super::super::hashing::block_routing_bucket(key, 0, 63) == bucket).unwrap()
    }

    fn source(root: &Path) -> (TemporalEngine, [String; 3]) {
        let engine = TemporalEngine::with_local_dirs(
            16 << 20, root.join("cache"), root.join("blocks"), root.join("indexes"),
        );
        assert!(engine.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1, table_name: "selected-record".into(), shard_uri: "local://selected-record/1".into(),
            start_routing_bucket: 0, end_routing_bucket: 63, readonly: false,
            load_version: 1, local_node_id: Some(1),
        }).status.ok);
        let keys = [key_at(7, "string"), key_at(7, "hash"), key_at(19, "peer")];
        for key in [&keys[0], &keys[2]] {
            assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: key.clone(), value: vec![11; 64] },
            }).status.ok);
        }
        assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
            command: Command::HashSet { key: keys[1].clone(), field: "field".into(), value: vec![13; 64] },
        }).status.ok);
        // Production load leaves this unknown until its real reclaim refresh validates roots.
        engine.refresh_wal_retention_floor(1).expect("real persisted/live-root initialization");
        (engine, keys)
    }

    fn encoded(record: &crate::index_log::BucketDump) -> Vec<u8> {
        crate::index_log::BucketDumpRecord {
            shard_id: 1, sequence: 1, routing_bucket: record.routing_bucket,
            dumped_wal_sequence: record.dumped_wal_sequence, applied_wal_sequence: None,
            items: record.items.clone(), key_states: record.key_states.clone(),
        }.encode_body().unwrap()
    }

    #[test]
    fn selected_record_capture_owns_real_rows_and_metadata_without_unselected_models() {
        let dir = tempfile::tempdir().unwrap();
        let (engine, keys) = source(dir.path());
        let owner = engine.shards.handle(1).unwrap();
        let capture = engine.capture_selected_dump_records_for_owner(&owner, &BTreeSet::from([7])).unwrap();
        assert_eq!(capture.selected, BTreeSet::from([7]));
        assert_eq!(capture.nodes.len(), 1);
        assert_eq!(capture.nodes[0].0, 7);
        assert_eq!(capture.records.len(), 1);
        let original = encoded(&capture.records[0]);
        let snapshot = engine.capture_bucket_dump_checkpoint(1).unwrap().0;
        let expected = build_bucket_dump(&snapshot, 7, capture.anchor,
            &snapshot.dirty_objects.keys_in_bucket(7), 0, 63);
        assert_eq!(encoded(&expected), original, "selected capture changed the existing full-capture record");
        drop(snapshot);
        assert!(capture.records[0].items.iter().any(|item| item.model_id == "string" && item.object_key.as_ref() == keys[0]));
        assert!(capture.records[0].items.iter().any(|item| item.model_id == "hash" && item.object_key.as_ref() == keys[1]));
        assert!(capture.records[0].items.iter().all(|item| item.routing_bucket == 7 && item.object_key.as_ref() != keys[2]));
        assert!(!capture.records[0].key_states.is_empty());
        assert!(capture.retention.matches(&engine.wal_store, 1));
        assert_eq!(capture.anchor, capture.records[0].dumped_wal_sequence);
        assert!(capture.growth.is_some());
        assert!(!capture.publication.is_completed_for_captured_owner());
        let engine = Arc::new(engine);
        let writer = Arc::clone(&engine);
        let (send, receive) = std::sync::mpsc::channel();
        let selected = keys[0].clone();
        let selected_hash = keys[1].clone();
        let worker = std::thread::spawn(move || {
            let result = writer.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: selected, value: vec![22; 64] },
            });
            let hash = writer.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::HashSet { key: selected_hash, field: "field".into(), value: vec![23; 64] },
            });
            let _ = send.send((result, hash));
        });
        let before_drop = receive.recv_timeout(std::time::Duration::from_secs(3));
        let after = encoded(&capture.records[0]);
        drop(capture);
        worker.join().unwrap();
        let (write, hash) = before_drop.expect("owned records kept the serving owner locked");
        assert!(write.status.ok && hash.status.ok);
        assert_eq!(after, original);
        let read = engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringGet { key: keys[0].clone() },
        });
        assert!(read.status.ok);
        assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![22; 64]) });
        let read = engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::HashGet { key: keys[1].clone(), field: "field".into() },
        });
        assert!(read.status.ok);
        assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![23; 64]) });
    }

    #[test]
    fn selected_record_capture_refuses_unreconstructed_and_unknown_inputs_without_publication() {
        let dir = tempfile::tempdir().unwrap();
        let (engine, _) = source(dir.path());
        let owner = engine.shards.handle(1).unwrap();
        let selection = BTreeSet::from([7]);
        assert!(matches!(engine.capture_selected_dump_records_for_owner(&owner, &BTreeSet::new()),
            Err(SelectedRecordCaptureUnavailable::EmptySelection)));
        // Inject only the unsupported marker; no claim of a productive release is made here.
        engine.shards.with_handle_state_mut(&owner, |state| {
            state.unwrap().bucket_index.released_buckets.insert(7);
        });
        assert!(matches!(engine.capture_selected_dump_records_for_owner(&owner, &selection),
            Err(SelectedRecordCaptureUnavailable::ReleasedBucket)));
        engine.shards.with_handle_state_mut(&owner, |state| {
            state.unwrap().bucket_index.released_buckets.remove(&7);
        });
        engine.wal_store.mark_block_retention_floor_unknown(1);
        let before = engine.wal_store.stats_without_rescan(1);
        assert!(matches!(engine.capture_selected_dump_records_for_owner(&owner, &selection),
            Err(SelectedRecordCaptureUnavailable::Retention(crate::wal::DumpRetentionUnavailable::Unknown))));
        let after = engine.wal_store.stats_without_rescan(1);
        assert_eq!((after.reads, after.writes), (before.reads, before.writes));
    }

    #[test]
    fn selected_record_capture_rejects_a_retired_same_id_owner_handle() {
        let dir = tempfile::tempdir().unwrap();
        let (engine, _) = source(dir.path());
        let owner = engine.shards.handle(1).unwrap();
        let capture = engine.capture_selected_dump_records_for_owner(&owner, &BTreeSet::from([7])).unwrap();
        engine.unload_shard(1);
        assert!(engine.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1, table_name: "selected-record".into(), shard_uri: "local://selected-record/1".into(),
            start_routing_bucket: 0, end_routing_bucket: 63, readonly: false,
            load_version: 2, local_node_id: Some(1),
        }).status.ok);
        let replacement = engine.shards.handle(1).expect("actual same-ID replacement was not installed");
        assert!(!capture.owner.same_incarnation(&replacement));
        assert!(replacement.with_read(|state| state.is_some()));
        assert!(capture.owner.with_read(|state| state.is_none()));
        assert!(matches!(engine.capture_selected_dump_records_for_owner(&capture.owner, &BTreeSet::from([7])),
            Err(SelectedRecordCaptureUnavailable::OwnerGone)));
        assert_eq!(capture.records.len(), 1);
        assert_eq!(capture.nodes[0].0, 7);
        assert!(!capture.publication.is_completed_for_captured_owner());
    }

    #[cfg(feature = "alloc-probe")]
    #[test]
    fn selected_record_capture_does_not_allocate_the_full_model_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let (engine, _) = source(dir.path());
        for index in 0..512 {
            assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: key_at(19, &format!("unselected-{index}")), value: vec![7; 64] },
            }).status.ok);
        }
        let owner = engine.shards.handle(1).unwrap();
        let control = crate::alloc_probe::ThreadAllocationProbe::start();
        let full = engine.capture_bucket_dump_checkpoint(1).unwrap().0;
        let (_, full_bytes) = control.stop_with_bytes();
        assert!(full.bucket_index.bucket_map.len() >= 2);
        assert!(full_bytes > 0);
        let probe = crate::alloc_probe::ThreadAllocationProbe::start();
        let selected = engine.capture_selected_dump_records_for_owner(&owner, &BTreeSet::from([7])).unwrap();
        let (_, selected_bytes) = probe.stop_with_bytes();
        assert_eq!(selected.records.len(), 1);
        assert_eq!(selected.nodes.len(), 1);
        assert!(selected_bytes < full_bytes / 2,
            "selected capture copied unrelated model state: {selected_bytes} vs {full_bytes}");
        assert!(selected.records[0].items.iter().all(|item| item.routing_bucket == 7));
        drop(selected);
        drop(full);
    }
}
