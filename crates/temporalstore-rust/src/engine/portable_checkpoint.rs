// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::block_store::slab_restore_bindings::SlabRestoreBindings;
use object_record::BlockAddress as ObjectBlockAddress;
use timestamped_series::TimestampedSeries;

/// PROCESS-WIDE, not per thread: the export may run on a thread other than the test's, and a plant
/// that missed it would read every value and look as if the drain were not needed.
#[cfg(test)]
static SKIP_PORTABLE_CHECKPOINT_DRAIN: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// TEST ONLY: export WITHOUT moving log-resident values onto slabs first. The plant for the test
/// that a peer rebuilt from the image needs no write-ahead log.
#[cfg(test)]
pub(crate) fn skip_portable_checkpoint_drain_for_test(skip: bool) {
    SKIP_PORTABLE_CHECKPOINT_DRAIN.store(skip, std::sync::atomic::Ordering::SeqCst);
}

fn skip_portable_checkpoint_drain() -> bool {
    #[cfg(test)]
    {
        SKIP_PORTABLE_CHECKPOINT_DRAIN.load(std::sync::atomic::Ordering::SeqCst)
    }
    #[cfg(not(test))]
    {
        false
    }
}

pub(crate) struct PortableCheckpointImage {
    pub(crate) index_bytes: Vec<u8>,
    pub(crate) local_wal_frontier: Option<u64>,
    pub(crate) file_restore_origin: Option<(String, u64)>,
    pub(crate) block_slab_ids: BTreeSet<u64>,
    pub(crate) routing_range: routing_range_stamp::RoutingRangeStamp,
    pub(crate) retained_slabs: crate::block_store::BlockStoreReadSnapshot,
    /// The framed log records the slabs do not cover, oldest first, up to the anchor. Empty unless
    /// the export was asked to ship them (see `export_portable_checkpoint_index_shipping_log_tail`).
    pub(crate) log_tail: Vec<Vec<u8>>,
}

struct CapturedPortableSource {
    snapshot: ShardState,
    retained_slabs: crate::block_store::BlockStoreReadSnapshot,
    block_slab_ids: BTreeSet<u64>,
    pending: BTreeSet<(u64, u64, u64)>,
    /// The WAL sequence this capture is consistent with, when it has one.
    anchor: Option<u64>,
}

pub(super) fn portable_dependencies(snapshot: &ShardState) -> Result<(BTreeSet<u64>, BTreeSet<(u64, u64, u64)>), std::io::Error> {
    let mut ids = BTreeSet::new();
    let mut pending = BTreeSet::new();
    let mut observe = |slab, offset, length| {
        ids.insert(slab);
        if crate::wal_record::is_wal_resident(slab) {
            pending.insert((slab, offset, length));
        }
    };
    {
        let mut entry = |address: &ElementEntry| observe(address.block_slab_id(), address.offset(), address.length());
        #[cfg(test)]
        let mut visited = 0;
        storage_bucket_internals::visit_model_live_blocks(snapshot,
            storage_bucket_internals::ModelWalkTally::WholeShardEntries,
            |_, _| true, |_, _, _, address| {
                #[cfg(test)]
                { visited += 1; }
                entry(address);
            });
        #[cfg(test)]
        crate::snapshot_probe::note_live_slab_scan(visited);
        for slots in snapshot.bucket_index.objects.values() {
            for slot in slots.values() {
                if let Some(elements) = slot.owned_elements() {
                    for (_, address) in elements { entry(address); }
                }
                let record = slot.record();
                if let ObjectBlockAddress::One(word) = record.block_address() {
                    if word != 0 || record.block_size() != 0 {
                        entry(&record.try_address().map_err(std::io::Error::other)?);
                    }
                }
            }
        }
        for bucket in snapshot.bucket_index.bucket_map.values() {
            for block in bucket.block_index.values() { entry(&block.address); }
        }
    }
    for bucket in snapshot.bucket_index.bucket_map.values() {
        for marker in bucket.tombstone_elements.iter() { observe(marker.block.0, marker.block.1, marker.block.2); }
    }
    snapshot.object_block_layouts.visit_stored_block_locations(observe);
    Ok((ids, pending))
}

/// Called while the serving Index owner still protects all addresses in this capture.
pub(super) fn retain_physical_dependencies(
    store: &crate::block_store::BlockStore, ids: &BTreeSet<u64>,
) -> Result<crate::block_store::BlockStoreReadSnapshot, std::io::Error> {
    let mut retained = crate::block_store::BlockStoreReadSnapshot::new(store);
    for id in ids.iter().copied().filter(|id| !crate::wal_record::is_wal_resident(*id)) {
        let authority = store.capture_slab_read(id)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::WouldBlock, error))?;
        retained.pin(authority)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::WouldBlock, error))?;
    }
    Ok(retained)
}

/// A managed local relocation export has a physical pin ledger, not a durable WAL root.
fn local_relocation_dependency_ids(snapshot: &ShardState) -> Result<BTreeSet<u64>, std::io::Error> {
    let (ids, wal_blocks) = portable_dependencies(snapshot)?;
    if !wal_blocks.is_empty() {
        return Err(std::io::Error::new(std::io::ErrorKind::Unsupported,
            "managed relocation export has WAL-backed block dependencies"));
    }
    Ok(ids)
}

#[cfg(test)]
thread_local! {
    static BEFORE_LOCAL_EXPORT_SLAB_OPEN: std::cell::RefCell<Option<Box<dyn FnOnce(usize)>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(target_os = "linux")]
pub(super) fn complete_cold_local_relocation_pins(
    store: &crate::block_store::BlockStore, snapshot: &ShardState,
    retained: &mut crate::block_store::BlockStoreReadSnapshot,
) -> Result<(), std::io::Error> {
    for id in local_relocation_dependency_ids(snapshot)? {
        if !retained.covers(id) {
            let authority = store.capture_cold_export_slab_read(id)
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
            retained.pin(authority)
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        }
    }
    Ok(())
}

/// Rewrite the physical locations of a decoded, detached checkpoint image.
/// The output is decoded again on load, which reconstructs the runtime indexes
/// and tallies from the translated on-disk rows.
pub(crate) fn translate_portable_checkpoint_index(
    bytes: &[u8],
    lineage: &str,
    bindings: &SlabRestoreBindings,
) -> std::io::Result<Vec<u8>> {
    let mut snapshot = decode_index_bytes(bytes)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    let translate = |entry: &mut ElementEntry| bindings.translate_entry(lineage, entry);
    snapshot.object_block_layouts.translate_stored_block_slabs(|id| {
        if crate::wal_record::is_wal_resident(id) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData, "portable checkpoint layout names a WAL-only block",
            ));
        }
        bindings.translate_slab_id(lineage, id)
    })?;
    let index = &mut snapshot.bucket_index;
    for bucket in index.bucket_map.values_mut() {
        for block in bucket.block_index.blocks_mut_unaccounted() {
            translate(&mut block.address)?;
        }
        if !bucket.tombstone_elements.is_empty() {
            let mut rows = bucket
                .tombstone_elements
                .iter()
                .cloned()
                .collect::<Vec<_>>();
            for row in &mut rows {
                row.block.0 = u64::from(bindings.translate_slab_id(lineage, row.block.0)?);
            }
            bucket.rebuild_tombstone_elements(rows);
        }
    }
    index
        .hashes
        .try_visit_element_values_mut(None, |_, mut fields| {
            for (_, address) in fields.iter_mut() {
                translate(address)?;
            }
            Ok::<_, std::io::Error>(())
        })?;
    index
        .sets
        .try_visit_element_values_mut(None, |_, mut members| {
            for (_, address) in members.iter_mut() {
                translate(address)?;
            }
            Ok::<_, std::io::Error>(())
        })?;
    index
        .zsets
        .try_visit_element_values_mut(None, |_, mut members| {
            for (_, (_, address)) in members.iter_mut() {
                translate(address)?;
            }
            Ok::<_, std::io::Error>(())
        })?;
    index
        .lists
        .try_visit_element_values_mut(None, |_, mut elements| {
            for (_, address) in elements.iter_mut() {
                translate(address)?;
            }
            Ok::<_, std::io::Error>(())
        })?;
    for slots in index.objects.values_mut() {
        for slot in slots.values_mut() {
            for (_, address) in slot.points_mut() {
                translate(address)?;
            }
            let record = slot.record_mut();
            if let ObjectBlockAddress::One(word) = record.block_address() {
                if record.block_size() != 0 || word != 0 {
                    let mut address = record.try_address().map_err(std::io::Error::other)?;
                    translate(&mut address)?;
                    record.set_block_address(ObjectBlockAddress::One(address.address_word()));
                }
            }
        }
    }
    for address in snapshot.context_nodes_mut().values_mut() {
        translate(address)?;
    }
    Ok(serialize_index(&snapshot))
}

impl TemporalEngine {
    pub(super) fn capture_relocation_export_source(
        &self, owner: &shard_guard::ShardHandle,
    ) -> Result<(ShardState, checkpoint_publication::CheckpointPublication,
        crate::block_store::BlockStoreReadSnapshot), std::io::Error> {
        let shard_id = owner.shard_id();
        let (snapshot, publication, reserved) = self.shards.with_handle_state(owner, |shard| {
            let shard = shard.ok_or_else(|| std::io::Error::new(std::io::ErrorKind::WouldBlock,
                "relocation export requires a loaded serving owner"))?;
            let anchor = shard.checkpoint_wal_sequence().ok_or_else(|| std::io::Error::new(
                std::io::ErrorKind::WouldBlock, "relocation export has an unapplied WAL prefix"))?;
            let publication = self.checkpoint_publications.capture(shard_id);
            let mut snapshot = shard.clone();
            snapshot.applied_wal_sequence = Some(anchor);
            storage_bucket_internals::restore_released_buckets_in_checkpoint(&mut snapshot, shard_id);
            let mut reserved = Vec::new();
            for id in local_relocation_dependency_ids(&snapshot)? {
                let generation = self.block_store.reserve_export_slab_read(id);
                let refused = generation.is_err();
                reserved.push(generation);
                if refused { break; }
            }
            Ok::<_, std::io::Error>((snapshot, publication, reserved))
        })?;

        // The detached image keeps its exact slab generations reserved until their physical
        // checks become catalog pins. No file open or inode lookup holds the serving owner.
        #[cfg(test)]
        BEFORE_LOCAL_EXPORT_SLAB_OPEN.with(|hook| {
            let callback = hook.take();
            if let Some(callback) = callback { callback(reserved.len()); }
        });
        let mut retained = crate::block_store::BlockStoreReadSnapshot::new(&self.block_store);
        for generation in reserved {
            let generation = generation.map_err(|error| std::io::Error::new(std::io::ErrorKind::WouldBlock, error))?;
            let authority = self.block_store.certify_export_slab_read(generation)
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::WouldBlock, error))?;
            retained.pin(authority)
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::WouldBlock, error))?;
        }
        Ok((snapshot, publication, retained))
    }

    /// Called before the startup writer and maintenance workers are installed.
    pub(crate) fn startup_physical_slabs(&self, shard_id: ShardId) -> std::io::Result<BTreeSet<u64>> {
        self.checkpoint_slab_hints(shard_id)
    }

    fn checkpoint_slab_hints(&self, shard_id: ShardId) -> std::io::Result<BTreeSet<u64>> {
        let mut snapshot = self.shards.with_state(shard_id, |shard| shard.cloned())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::WouldBlock, "checkpoint shard unavailable"))?;
        storage_bucket_internals::restore_released_buckets_in_checkpoint(&mut snapshot, shard_id);
        let (mut ids, _) = portable_dependencies(&snapshot)?;
        ids.retain(|id| !crate::wal_record::is_wal_resident(*id));
        Ok(ids)
    }

    fn capture_portable_source(
        &self, shard_id: ShardId, stamp_local_frontier: bool,
    ) -> Result<CapturedPortableSource, std::io::Error> {
        self.shards.with_state(shard_id, |shard| {
            let shard = shard.ok_or_else(|| std::io::Error::new(std::io::ErrorKind::WouldBlock,
                "portable capture requires a loaded serving owner"))?;
            let anchor_sequence = if bulk_ingest_mode() { None } else { shard.checkpoint_wal_sequence() };
            let mut snapshot = if bulk_ingest_mode() {
                let bytes = crate::served_storage::read(self.index_path(shard_id))?;
                decode_index_bytes(&bytes).map_err(std::io::Error::other)?
            } else {
                let anchor = shard.checkpoint_wal_sequence().ok_or_else(|| std::io::Error::new(
                    std::io::ErrorKind::WouldBlock, "checkpoint state has an unapplied WAL prefix"))?;
                let mut snapshot = shard.clone();
                if stamp_local_frontier { snapshot.applied_wal_sequence = Some(anchor); }
                snapshot
            };
            storage_bucket_internals::restore_released_buckets_in_checkpoint(&mut snapshot, shard_id);
            let (block_slab_ids, pending) = portable_dependencies(&snapshot)?;
            let retained = retain_physical_dependencies(&self.block_store, &block_slab_ids)?;
            Ok(CapturedPortableSource { snapshot, retained_slabs: retained, block_slab_ids, pending, anchor: anchor_sequence })
        })
    }

    pub(crate) fn export_portable_checkpoint_index(
        &self,
        shard_id: ShardId,
    ) -> Result<PortableCheckpointImage, std::io::Error> {
        self.export_portable_checkpoint_index_inner(shard_id, false, false)
    }

    pub(crate) fn export_file_checkpoint_index(
        &self,
        shard_id: ShardId,
    ) -> Result<PortableCheckpointImage, std::io::Error> {
        let export = || self.export_portable_checkpoint_index_inner(shard_id, true, false);
        let error = match export() {
            Ok(image) => return Ok(image),
            Err(error) => error,
        };
        // Only an absent physical dependency can be supplied by a lazy restore.
        // A busy or fenced namespace must fail without starting a provider read.
        use crate::block_store::BlockStoreError;
        let Some(cause @ BlockStoreError::SlabReadUnavailable { block_slab_id, .. }) =
            error.get_ref().and_then(|source| source.downcast_ref::<BlockStoreError>())
        else {
            return Err(error);
        };
        if !cause.is_absent_slab_file(*block_slab_id) || !self.block_store.has_shared_slab_source() {
            return Err(error);
        }
        // The failed capture released its pins and shard lock. Use one detached
        // inventory only as a fill hint. Recapture every authority and the WAL
        // frontier together, even if writes or a remount raced the fetch.
        for id in self.checkpoint_slab_hints(shard_id)? {
            if !self.block_store.has_local_slab(id)? {
                self.block_store.ensure_slab_present(id).map_err(std::io::Error::other)?;
            }
        }
        export()
    }

    /// Export the shard's index and the log records its slabs do not cover, writing nothing: no value
    /// is moved onto a slab. The image names every log-resident value by its log address and carries
    /// the records those addresses resolve into (see [`PortableCheckpointImage::log_tail`]), so a peer
    /// that gets the slabs, the index and the tail can read every value.
    pub(crate) fn export_portable_checkpoint_index_shipping_log_tail(
        &self,
        shard_id: ShardId,
    ) -> Result<PortableCheckpointImage, std::io::Error> {
        self.export_portable_checkpoint_index_inner(shard_id, false, true)
    }

    /// The framed records of this shard's live log, from its first retained record up to `anchor`, in
    /// sequence order: the whole log the leader still holds, as a snapshot of a partition carries the
    /// partition's whole log, not a range of it.
    ///
    /// The index names a log-resident value by a sentinel slab and a ticket, and says nothing of WHERE
    /// in the log it is: that is the placement map (`wal_resident_blocks`, a log id and a sequence per
    /// block). Every placement in it is at or below the anchor and inside the live log, so shipping the
    /// whole live log covers every address without choosing a start. The records after the anchor are
    /// not part of this image and are left out.
    fn collect_log_tail(
        &self,
        shard_id: ShardId,
        _snapshot: &ShardState,
        anchor: Option<u64>,
    ) -> Result<Vec<Vec<u8>>, std::io::Error> {
        // The log is made durable before it is read for shipping, as a partition's log is committed
        // before its files are copied. This appends no record and writes no block.
        self.wal_store.flush(shard_id).map_err(std::io::Error::other)?;
        let Some(anchor) = anchor else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "the shard names log-resident values and has no checkpoint anchor to ship them up to",
            ));
        };
        let (records, truncated) = self
            .wal_store
            .scan_decoded(shard_id, 0, u64::MAX, u64::MAX)
            .map_err(std::io::Error::other)?;
        if truncated {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "the log tail could not be read in one window; retry after writes settle",
            ));
        }
        let records: Vec<_> = records.into_iter().filter(|(_, record)| record.sequence <= anchor).collect();
        // THE TAIL MUST END AT THE ANCHOR. A peer stamps its applied frontier from the last record it
        // is given and numbers its own next write after it; a tail that stopped short of the anchor
        // would let that write reuse a sequence the image already covers.
        if records.last().map(|(_, record)| record.sequence) != Some(anchor) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "the log tail does not end at the checkpoint anchor; retry after writes settle",
            ));
        }
        records
            .into_iter()
            .map(|(_, record)| crate::wal::encode_wal_line(&record).map_err(std::io::Error::other))
            .collect()
    }

    /// Export the shard's index for a peer that gets the slabs and this index and NO write-ahead
    /// log. Before it encodes, it moves every value the log still holds onto a slab (the
    /// materialiser for strings, the compaction drain for the rest), and loops until nothing it
    /// would export names a log-resident address.
    ///
    /// With `ship_log_tail` it moves nothing instead: the log-resident values stay where they are, the
    /// sentinel slab is dropped from the slabs the image names, and the records they live in travel
    /// with the image.
    fn export_portable_checkpoint_index_inner(
        &self,
        shard_id: ShardId,
        stamp_local_frontier: bool,
        ship_log_tail: bool,
    ) -> Result<PortableCheckpointImage, std::io::Error> {
        let drain = !ship_log_tail && !skip_portable_checkpoint_drain();
        if drain {
            self.materialize_synthetic_blocks(shard_id);
        }
        let mut previous_pending = None;
        loop {
            let CapturedPortableSource { mut snapshot, retained_slabs, block_slab_ids, pending, anchor } =
                self.capture_portable_source(shard_id, stamp_local_frontier)?;
            if pending.is_empty() || !drain {
                // THE SENTINEL SLAB HAS NO BYTES TO SHIP: the records carry what it stands for.
                let (block_slab_ids, log_tail) = if ship_log_tail {
                    let log_tail = if pending.is_empty() {
                        Vec::new()
                    } else {
                        self.collect_log_tail(shard_id, &snapshot, anchor)?
                    };
                    let slabs = block_slab_ids
                        .into_iter()
                        .filter(|id| !crate::wal_record::is_wal_resident(*id))
                        .collect();
                    (slabs, log_tail)
                } else {
                    (block_slab_ids, Vec::new())
                };
                // A relocation retry discards its snapshot. Serialize only
                // the image that will actually leave this loop.
                // This cursor belongs to the receiver's previous local image and is
                // never a statement about the producer's new checkpoint stream.
                let file_restore_origin = snapshot.file_restore_frontier.take();
                let index_bytes = serialize_index(&snapshot);
                let (start_routing_bucket, end_routing_bucket) = snapshot.routing_range();
                return Ok(PortableCheckpointImage {
                    index_bytes,
                    local_wal_frontier: snapshot.applied_wal_sequence,
                    file_restore_origin,
                    block_slab_ids,
                    routing_range: routing_range_stamp::RoutingRangeStamp {
                        start_routing_bucket,
                        end_routing_bucket,
                    },
                    retained_slabs,
                    log_tail,
                });
            }
            if previous_pending.is_some_and(|count| pending.len() >= count) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "portable checkpoint relocation made no progress; retry after writes settle",
                ));
            }
            previous_pending = Some(pending.len());
            let drain = block_slab_ids
                .into_iter()
                .filter(|id| crate::wal_record::is_wal_resident(*id))
                .collect();
            drop(snapshot);
            drop(retained_slabs);
            // Reuse the model-aware rewrite, including packed-member ownership and its
            // durability barrier, as a SLICED pass: each slice holds the shard guard only to choose
            // and install its keys, the copy runs with no guard held, and the pass publishes once at
            // the end. A whole-shard hold here grew with the store.
            self.compact_shard_blocks_draining_sliced(shard_id, drain, COMPACTION_ROUND_BUCKETS)
                .map_err(|err| std::io::Error::other(err.message))?;
        }
    }
}

#[cfg(test)]
mod restore_translation_tests {
    use super::*;
    use crate::block_store::slab_restore_bindings::SourceSlab;

    #[test]
    fn local_relocation_certifies_reserved_physical_slabs_without_the_owner_read_lock() {
        let _placement = super::super::value_once_in_test(false);
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
        );
        engine.load_shard(1);
        assert!(engine.execute_durable(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: "relocation-slab".into(), value: vec![7; 96] },
        }).status.ok);
        let slab = engine.string_block_address(1, "relocation-slab").unwrap().block_slab_id();
        assert!(!crate::wal_record::is_wal_resident(slab));
        let owner = engine.shards.handle(1).expect("serving owner");
        std::thread::scope(|threads| {
            let (reserved_tx, reserved_rx) = std::sync::mpsc::channel();
            let (wrote_tx, wrote_rx) = std::sync::mpsc::channel();
            let owner = &owner;
            let engine = &engine;
            threads.spawn(move || {
                reserved_rx.recv_timeout(std::time::Duration::from_secs(3)).unwrap();
                engine.shards.with_handle_state_mut(owner, |state| {
                    assert!(state.is_some(), "the same owner remained installed");
                    let _ = wrote_tx.send(());
                });
            });
            BEFORE_LOCAL_EXPORT_SLAB_OPEN.with(|hook| hook.replace(Some(Box::new(move |count| {
                assert!(count > 0, "reserve real slab generations before measuring the lock boundary");
                reserved_tx.send(()).unwrap();
                wrote_rx.recv_timeout(std::time::Duration::from_secs(3))
                    .expect("the same owner writer must acquire before any slab file opens");
            }))));
            struct ClearHook;
            impl Drop for ClearHook {
                fn drop(&mut self) { BEFORE_LOCAL_EXPORT_SLAB_OPEN.with(|hook| { hook.take(); }); }
            }
            let _clear = ClearHook;
            let (_, _, retained) = engine.capture_relocation_export_source(owner).unwrap();
            assert!(retained.covers(slab), "a successful certification retains the exact slab");
        });
    }

    #[test]
    fn translates_the_persisted_model_and_bucket_addresses_together() {
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            root.path().join("cache"),
            root.path().join("blocks"),
            root.path().join("indexes"),
        );
        engine.load_shard(1);
        for command in [
            Command::StringSet {
                key: "str".to_owned(),
                value: vec![1; 96],
            },
            Command::HashSet {
                key: "hash".to_owned(),
                field: "field".to_owned(),
                value: vec![2; 96],
            },
        ] {
            assert!(
                engine
                    .execute(ExecuteRequest {
                        shard_id: 1,
                        command
                    })
                    .status
                    .ok
            );
        }
        let image = engine.export_portable_checkpoint_index(1).unwrap();
        assert_eq!(image.block_slab_ids.len(), 1);
        let source_id = *image.block_slab_ids.first().unwrap() as u32;
        let mut bindings = SlabRestoreBindings::default();
        assert!(
            translate_portable_checkpoint_index(&image.index_bytes, "source", &bindings).is_err()
        );
        bindings
            .bind(
                SourceSlab {
                    lineage: "source".to_owned(),
                    slab_id: source_id,
                },
                99,
                u32::MAX,
            )
            .unwrap();
        let bytes =
            translate_portable_checkpoint_index(&image.index_bytes, "source", &bindings).unwrap();
        let translated = decode_index_bytes(&bytes).unwrap();
        let live = storage_bucket_internals::collect_model_live_block_entries(&translated);
        assert_eq!(live.len(), 2);
        assert!(live.iter().all(|entry| entry.address.block_slab_id() == 99));
        let indexed = translated
            .bucket_index
            .bucket_map
            .values()
            .flat_map(|bucket| bucket.block_index.values())
            .collect::<Vec<_>>();
        assert_eq!(indexed.len(), 2);
        assert!(indexed
            .iter()
            .all(|block| block.address.block_slab_id() == 99));
    }
}
