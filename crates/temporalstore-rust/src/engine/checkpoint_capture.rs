// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

struct DeferredTree<K, V>(Vec<(K, V)>);

impl<K: Clone + Ord, V: Clone> DeferredTree<K, V> {
    fn capture(tree: &BTreeMap<K, V>) -> Self {
        Self(
            tree.iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        )
    }
}

impl<K: Ord, V> DeferredTree<K, V> {
    fn finish(self) -> BTreeMap<K, V> {
        self.0.into_iter().collect()
    }
}

#[cfg(test)]
thread_local! {
    /// A planted fault for the sharing pin: the capture copies every node again, which is what the
    /// hold was before nodes were shared.
    pub(super) static CAPTURE_COPIES_NODES_FOR_PLANT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

struct CapturedBuckets {
    /// Pointers to the live nodes, not copies: a write that reaches a held node copies it first.
    nodes: DeferredTree<u32, Arc<BucketNode>>,
    dirty: Option<Vec<u32>>,
}

impl CapturedBuckets {
    fn capture(map: &BucketMap) -> Self {
        #[cfg(test)]
        if CAPTURE_COPIES_NODES_FOR_PLANT.with(std::cell::Cell::get) {
            return Self {
                nodes: DeferredTree(
                    map.nodes.iter().map(|(bucket, node)| (*bucket, Arc::new((**node).clone()))).collect(),
                ),
                dirty: map.dirty.get().map(|set| set.iter().copied().collect()),
            };
        }
        Self {
            nodes: DeferredTree::capture(&map.nodes),
            dirty: map.dirty.get().map(|set| set.iter().copied().collect()),
        }
    }

    fn finish(self) -> BucketMap {
        let dirty = std::sync::OnceLock::new();
        if let Some(keys) = self.dirty {
            let _ = dirty.set(keys.into_iter().collect());
        }
        BucketMap {
            nodes: self.nodes.finish(),
            dirty,
            // Derived from the captured flags on first read, like `dirty` when it is not carried.
            dirty_by_claim: Default::default(),
            // Match BucketMap::clone: copied buffers can have different capacity.
            resident_block_heap: std::sync::OnceLock::new(),
        }
    }
}

enum CapturedDirtyKeys {
    Empty,
    One(Arc<str>),
    Many(Vec<Arc<str>>),
}

struct CapturedDirty {
    by_key: DeferredTree<Arc<str>, u32>,
    by_bucket: Vec<(u32, CapturedDirtyKeys)>,
}

impl CapturedDirty {
    fn capture(index: &DirtyObjectIndex) -> Self {
        Self {
            by_key: DeferredTree::capture(&index.by_key),
            by_bucket: index
                .by_bucket
                .iter()
                .map(|(bucket, keys)| {
                    let keys = match keys {
                        DirtyKeySet::Empty => CapturedDirtyKeys::Empty,
                        DirtyKeySet::One(key) => CapturedDirtyKeys::One(Arc::clone(key)),
                        DirtyKeySet::Many(keys) => {
                            CapturedDirtyKeys::Many(keys.iter().cloned().collect())
                        }
                    };
                    (*bucket, keys)
                })
                .collect(),
        }
    }

    fn finish(self) -> DirtyObjectIndex {
        DirtyObjectIndex {
            by_key: self.by_key.finish(),
            by_bucket: self
                .by_bucket
                .into_iter()
                .map(|(bucket, keys)| {
                    let keys = match keys {
                        CapturedDirtyKeys::Empty => DirtyKeySet::Empty,
                        CapturedDirtyKeys::One(key) => DirtyKeySet::One(key),
                        CapturedDirtyKeys::Many(keys) => {
                            DirtyKeySet::Many(Box::new(keys.into_iter().collect()))
                        }
                    };
                    (bucket, keys)
                })
                .collect(),
        }
    }
}

struct CapturedLookup(Vec<(Arc<str>, DeferredTree<Arc<str>, BlockRefs>)>);

impl CapturedLookup {
    fn capture(lookup: &ObjectBlockLookup) -> Self {
        Self(
            lookup
                .by_model
                .iter()
                .map(|(kind, rows)| (Arc::clone(kind), DeferredTree::capture(rows)))
                .collect(),
        )
    }

    fn finish(self) -> ObjectBlockLookup {
        ObjectBlockLookup {
            by_model: self
                .0
                .into_iter()
                .map(|(kind, rows)| (kind, rows.finish()))
                .collect(),
        }
    }
}

/// An incomplete image is private and cannot be serialized or exposed as a checkpoint.
/// finish() reinstalls all deferred indexes before returning the complete ShardState.
pub(in crate::engine) struct ShardCheckpointCapture {
    rest: ShardState,
    wal: DeferredTree<u64, WalResidentBlock>,
    buckets: CapturedBuckets,
    lookup: CapturedLookup,
    dirty: CapturedDirty,
}

impl ShardState {
    pub(in crate::engine) fn capture_for_checkpoint(&self) -> ShardCheckpointCapture {
        self.capture_checkpoint_parts(true)
    }

    pub(in crate::engine) fn capture_for_bucket_dump_checkpoint(&self) -> ShardCheckpointCapture {
        self.capture_checkpoint_parts(false)
    }

    fn capture_checkpoint_parts(&self, include_expiry_scheduler: bool) -> ShardCheckpointCapture {
        // Exhaustive patterns make any new field a compile error until its copy is defined.
        macro_rules! capture_shard {
            ($($field:ident),* $(,)?) => {{
                // `dumped_log_frontier` is not copied: only the live shard's own dump clear
                // records one, and a copy left at `None` falls back to the claims if it is ever
                // read.
                let Self { wal_resident_blocks, bucket_index, dirty_objects,
                    expiry_by_bucket, expiry_scan_positions, bucket_recency, dumped_log_frontier: _, loaded_checkpoint_wal_sequence: _,
                    $($field),* } = self;
                let (core, buckets, lookup) = capture_core(bucket_index);
                ShardCheckpointCapture {
                    rest: Self {
                        wal_resident_blocks: BTreeMap::new(),
                        bucket_index: core,
                        dirty_objects: DirtyObjectIndex::default(),
                        expiry_by_bucket: if include_expiry_scheduler {
                            expiry_by_bucket.clone()
                        } else { crate::engine::state::ExpiryByBucket::default() },
                        expiry_scan_positions: if include_expiry_scheduler {
                            expiry_scan_positions.clone()
                        } else { [None, None] },
                        // Read policy is not part of a Dump's durable page or key state.
                        bucket_recency: if include_expiry_scheduler {
                            bucket_recency.clone()
                        } else { HashMap::new() },
                        dumped_log_frontier: None, loaded_checkpoint_wal_sequence: 0,
                        $($field: $field.clone()),*
                    },
                    wal: DeferredTree::capture(wal_resident_blocks),
                    buckets,
                    lookup,
                    dirty: CapturedDirty::capture(dirty_objects),
                }
            }};
        }
        capture_shard!(
            index_format_version,
            buckets_pending_flag_refresh,
            live_user_bytes,
            live_objects_with_logical_size,
            durable_items,
            side_tables,
            seen,
            buckets,
            object_block_layouts,
            control_state_changes,
            control_state_distinct_dont_upgrade,
            control_state_selection,
            rollups,
            control_coalesce_persist,
            control_state_max_size,
            control_distinct_sketch,
            set_listing_from_map,
            feature_max_age_ms,
            context_event_timeline,
            context_dirty_index,
            applied_wal_sequence,
            file_restore_frontier,
            captured_relocation_sequence,
            wal_apply_discontinuous,
            blockless_owners,
            index_flush_countdown,
            publish_index_flush_countdown,
            promote_scan_done,
            routing_range_start,
            routing_range_end,
            routing_range_known,
            shard_id,
            shard_id_known,
            source_owner_range,
        )
    }
}

fn capture_core(source: &CoreIndex) -> (CoreIndex, CapturedBuckets, CapturedLookup) {
    macro_rules! capture {
        ($($field:ident),* $(,)?) => {{
            let CoreIndex { bucket_map, object_block_lookup, $($field),* } = source;
            (CoreIndex {
                bucket_map: BucketMap::default(),
                object_block_lookup: ObjectBlockLookup::default(),
                $($field: $field.clone()),*
            }, CapturedBuckets::capture(bucket_map), CapturedLookup::capture(object_block_lookup))
        }};
    }
    capture!(
        objects,
        block_slab_live,
        kind_pool,
        object_element_name_block_refs,
        released_buckets,
        released_block_states,
        released_bucket_objects,
        bucket_owners,
        hashes,
        sets,
        zsets,
        lists
    )
}

impl ShardCheckpointCapture {
    pub(in crate::engine) fn finish(mut self) -> ShardState {
        self.rest.wal_resident_blocks = self.wal.finish();
        self.rest.bucket_index.bucket_map = self.buckets.finish();
        self.rest.bucket_index.object_block_lookup = self.lookup.finish();
        self.rest.dirty_objects = self.dirty.finish();
        self.rest
    }
}

#[cfg(test)]
#[path = "checkpoint_capture_tests.rs"]
mod tests;

#[cfg(test)]
mod dump_recency_capture_tests {
    use super::*;
    use crate::engine::{serialize_index, TemporalEngine};
    use crate::types::{Command, ExecuteRequest};

    #[test]
    fn bucket_dump_capture_does_not_copy_read_recency_or_change_encoded_state() {
        let mut shard = ShardState::default();
        for bucket in 0..25_000 {
            shard.bucket_recency.insert(bucket, u64::from(bucket) + 1);
        }
        let before = serialize_index(&shard);
        let capture = shard.capture_for_bucket_dump_checkpoint();
        assert!(capture.rest.bucket_recency.is_empty());
        let snapshot = capture.finish();
        assert!(snapshot.bucket_recency.is_empty());
        assert_eq!(serialize_index(&snapshot), before);
        assert_eq!(shard.bucket_recency.len(), 25_000);
        assert_eq!(shard.bucket_recency.get(&17_021), Some(&17_022));
        let checkpoint = shard.capture_for_checkpoint().finish();
        assert_eq!(checkpoint.bucket_recency, shard.bucket_recency);
    }

    #[test]
    fn bucket_dump_without_recency_keeps_real_model_and_wal_capture() {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 << 20, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for (key, value) in [("recency-first", 13), ("recency-second", 14)] {
            assert!(engine.execute_durable(ExecuteRequest {
                shard_id: 1, command: Command::StringSet { key: key.into(), value: vec![value; 64] },
            }).status.ok);
        }
        engine.shards.with_state_mut(1, |state| {
            let state = state.unwrap();
            state.bucket_recency.insert(7, 99);
            let full = state.capture_for_checkpoint().finish();
            let dump = state.capture_for_bucket_dump_checkpoint().finish();
            assert!(!full.bucket_recency.is_empty());
            assert!(dump.bucket_recency.is_empty());
            assert_eq!(serialize_index(&dump), serialize_index(&full));
            assert!(!full.wal_resident_blocks.is_empty());
            assert!(full.checkpoint_wal_sequence().is_some_and(|sequence| sequence > 0));
            assert_eq!(dump.wal_resident_blocks, full.wal_resident_blocks);
            assert_eq!(dump.checkpoint_wal_sequence(), full.checkpoint_wal_sequence());
            assert_eq!(dump.dirty_objects.bucket_counts().collect::<Vec<_>>(),
                full.dirty_objects.bucket_counts().collect::<Vec<_>>());
            assert_eq!(state.bucket_recency.get(&7), Some(&99));
        });
        let captured = engine.capture_bucket_dump_checkpoint(1).unwrap().0;
        assert!(captured.bucket_recency.is_empty());
        for (key, value) in [("recency-first", 13), ("recency-second", 14)] {
            assert_eq!(engine.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringGet { key: key.into() },
            }).response, CommandResponse::Bytes { value: Some(vec![value; 64]) });
        }
    }
}
