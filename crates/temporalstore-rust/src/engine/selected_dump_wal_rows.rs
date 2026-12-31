// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Private model rows for frame binding, never a complete or serializable checkpoint.
use super::*;
use crate::index_log::DumpItemList;
use super::super::dump_wal_dependencies::{DumpWalSource, PreparedDumpWal, VerifiedDumpWal, VerifiedDumpRecordBindings};
use super::super::storage_bucket_internals::{LiveBlockEntry, ModelWalkTally};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SelectedWalRowsUnavailable {
    CrossBucketReference,
    UnverifiedStringRows,
    RecordedStringProjection,
}

pub(super) struct SelectedWalRows {
    shard: ShardId,
    anchor: u64,
    // This fragment is reachable only by the existing frame-binding verifier below.
    rows: ShardState,
    entries: Vec<LiveBlockEntry>,
    // Every retained address and placement belongs to the single-string listing.
    only_listed_strings: bool,
    complete_hot_string_projection: bool,
}

pub(super) struct PreparedSelectedDumpWal {
    prepared: PreparedDumpWal<'static>,
    retention: Arc<crate::wal::CapturedDumpRetention>,
}

pub(super) struct VerifiedSelectedDumpWal {
    proof: Option<VerifiedDumpWal>,
    retention: Arc<crate::wal::CapturedDumpRetention>,
}

pub(super) struct VerifiedSelectedDumpRecordBindings {
    proof: Option<VerifiedDumpRecordBindings>,
    retention: Arc<crate::wal::CapturedDumpRetention>,
}

fn named_rows<V: Clone>(
    source: &HashMap<Arc<str>, V>,
    keys: &BTreeSet<Arc<str>>,
) -> HashMap<Arc<str>, V> {
    keys.iter().filter_map(|key| source.get_key_value(key.as_ref())
        .map(|(canonical, value)| (canonical.clone(), value.clone()))).collect()
}

impl SelectedWalRows {
    /// Restrict only this private proof input, never the serving index or a full image.
    pub(super) fn restrict_to_recorded_strings<K, I: DumpItemList>(
        &mut self,
        records: &[crate::index_log::BucketDump<K, I>],
    ) -> Result<(), SelectedWalRowsUnavailable> {
        if self.only_listed_strings && !records.is_empty() && records.len() == self.entries.len()
            && records.iter().zip(&self.entries).all(|(record, listed)| {
                let [item] = record.items.as_items() else { return false; };
                listed.filed_bucket() == Some(record.routing_bucket)
                    && item.model_id.as_ref() == "string" && item.object_key == listed.object_key
                    && item.entry.as_ref().is_some_and(|entry| {
                        entry.block_slab_id() == super::super::HOT_BLOCK_SLAB_ID
                            && live_block_key(entry) == live_block_key(&listed.address)
                    })
            })
        {
            self.complete_hot_string_projection = true;
            return Ok(());
        }
        self.complete_hot_string_projection = false;
        // Every key this call was asked to retain, BEFORE the tier/model filter below --
        // not just the ones that happen to qualify. Comparing the filtered set against this
        // one, rather than against itself, is what lets a non-qualifying item (for example a
        // key `push_object_dirty_onto_its_existing_blocks` left dirty on a cold-tier block)
        // refuse the whole capture instead of being silently absent from both sides.
        let intended: BTreeSet<Arc<str>> = records.iter().flat_map(|record| record.items.as_items().iter())
            .map(|item| Arc::clone(&item.object_key)).collect();
        let keys: BTreeSet<Arc<str>> = records.iter().flat_map(|record| record.items.as_items().iter())
            .filter(|item| item.model_id.as_ref() == "string" && item.entry.as_ref()
                .is_some_and(|entry| entry.block_slab_id() == super::super::HOT_BLOCK_SLAB_ID))
            .map(|item| Arc::clone(&item.object_key)).collect();
        if keys.is_empty() || keys != intended {
            return Err(SelectedWalRowsUnavailable::RecordedStringProjection);
        }
        self.entries.retain(|entry| keys.contains(&entry.object_key));
        let captured: BTreeSet<_> = self.entries.iter().map(|entry| Arc::clone(&entry.object_key)).collect();
        if captured != keys { return Err(SelectedWalRowsUnavailable::RecordedStringProjection); }
        let addresses = self.entries.iter()
            .map(|entry| entry.filed_bucket().map(|bucket| (bucket, live_block_key(&entry.address))))
            .collect::<Option<BTreeSet<_>>>()
            .ok_or(SelectedWalRowsUnavailable::RecordedStringProjection)?;
        let placements: BTreeSet<_> = self.entries.iter().flat_map(|entry| {
            let object = expected_live_block_object_id(self.shard, entry);
            [block_in_wal::wal_resident_key(object, None),
                block_in_wal::wal_resident_address_key(object, live_block_key(&entry.address))]
        }).collect();
        // Keep shared nodes when every block is retained. A changed node detaches
        // through BucketMap before the proof fragment prunes it.
        let index = &mut self.rows.bucket_index;
        let (buckets, live) = (&mut index.bucket_map, &mut index.block_slab_live);
        let bucket_ids: Vec<_> = buckets.keys().copied().collect();
        for bucket in bucket_ids {
            if buckets.get(&bucket).is_some_and(|node| {
                node.block_index.values().all(|block| {
                    addresses.contains(&(bucket, live_block_key(&block.address)))
                })
            }) {
                continue;
            }
            let Some(mut node) = buckets.get_mut(&bucket) else { continue; };
            node.block_index.retain(live, super::super::state::StaleCause::Removed,
                |_, block| addresses.contains(&(bucket, live_block_key(&block.address))));
            // Keep the original object-slot ordinals. This fragment omits clean
            // blocks, not the filing coordinates its retained blocks still use.
        }
        // This fragment already owns its captured rows. Discard excluded rows
        // without copying the surviving slots into a second table.
        index.objects.retain(|_, table| {
            if table.iter().any(|(key, _)| !keys.contains(key)) {
                table.retain(|key, _| keys.contains(key));
            }
            !table.is_empty()
        });
        index.object_block_lookup.retain_captured_keys(&keys);
        self.rows.wal_resident_blocks.retain(|key, _| placements.contains(key));
        self.rows.seen.retain(|key, _| keys.contains(key));
        self.rows.buckets.retain(|key, _| keys.contains(key));
        self.rows.control_state_changes.retain(|key, _| keys.contains(key));
        self.rows.control_state_selection.retain(|key, _| keys.contains(key));
        for table in self.rows.side_tables.values_mut() {
            table.retain_captured_keys(&keys);
        }
        Ok(())
    }

    pub(super) fn completing_report_parts(
        &self,
        metadata: super::super::storage_reporting::BucketSummaryMetadata,
        selected: &BTreeSet<u32>,
    ) -> (Vec<BucketStorageSummary>, StorageObjectLifecycleReport) {
        let (start, end) = self.rows.routing_range();
        let mut lifecycle = ObjectLifecycleAccumulator::default();
        for entry in &self.entries { lifecycle.observe(self.shard, entry); }
        let lifecycle = lifecycle.finish(&self.rows, selected,
            |key| super::super::hashing::block_routing_bucket(key, start, end));
        (metadata.summaries_from_entries(start, end, &self.entries), lifecycle)
    }

    pub(super) fn node_count(&self) -> usize {
        self.rows.bucket_index.bucket_map.len()
    }

    #[cfg(test)]
    pub(super) fn captured_node_ids_for_test(&self) -> impl Iterator<Item = u32> + '_ {
        self.rows.bucket_index.bucket_map.keys().copied()
    }

    #[cfg(test)]
    pub(super) fn owned_node_block_pointer_for_test(&self, bucket: u32) -> Option<usize> {
        self.rows.bucket_index.bucket_map.get(&bucket)?
            .block_index.values().next().map(|block| block as *const _ as usize)
    }

    pub(super) fn selected_slab_ids(&self) -> Vec<u64> {
        self.entries.iter().map(|entry| entry.address.block_slab_id())
            .collect::<BTreeSet<_>>().into_iter().collect()
    }

    pub(super) fn supports_retained_string_dump(&self, source: &ShardState) -> bool {
        if !self.entries.iter().any(|entry| entry.address.block_slab_id() == super::super::HOT_BLOCK_SLAB_ID)
            || self.entries.iter().any(|entry| {
                if entry.deleted || entry.kind.as_str() != "string" {
                    return true;
                }
                let slab = entry.address.block_slab_id();
                if slab == super::super::HOT_BLOCK_SLAB_ID {
                    return false;
                }
                if entry.dirty || crate::wal_record::is_wal_resident(slab) {
                    return true;
                }
                // A clean physical string with a captured placement may still
                // need retirement. Keep that case on the full path.
                let id = expected_live_block_object_id(self.shard, entry);
                source.wal_resident_blocks.contains_key(&block_in_wal::wal_resident_key(id, None))
                    || source.wal_resident_blocks.contains_key(&block_in_wal::wal_resident_address_key(
                        id, live_block_key(&entry.address),
                    ))
            })
        {
            return false;
        }
        if self.rows.bucket_index.objects.iter().any(|(kind, table)|
            *kind != super::super::storage_bucket_internals::StoredModelKind::String && !table.is_empty())
            || !self.rows.bucket_index.hashes.is_empty() || !self.rows.bucket_index.sets.is_empty()
            || !self.rows.bucket_index.zsets.is_empty() || !self.rows.bucket_index.lists.is_empty()
        {
            return false;
        }
        let retained: std::collections::HashSet<_> = self.entries.iter()
            .map(|entry| expected_live_block_object_id(self.shard, entry)).collect();
        self.rows.bucket_index.bucket_map.iter().all(|(_, node)| !node.deleted() && !node.loading()
            && !node.block_index.is_empty() && node.deleted_object_index.is_empty()
            && node.tombstone_elements.is_empty()
            && node.object_index.iter().all(|object| retained.contains(object))
            && node.block_index.values().all(|block| !block.deleted()
                && block.model_id().as_str() == "string"
                && (block.address.block_slab_id() == super::super::HOT_BLOCK_SLAB_ID
                    || (!block.dirty()
                        && !crate::wal_record::is_wal_resident(block.address.block_slab_id())))))
    }

    /// Capture only the data needed by a complete local record proof. This
    /// path is limited to verified, one-object hot string buckets.
    pub(super) fn capture_complete_hot_strings(
        shard: ShardId,
        source: &ShardState,
        selected: &BTreeSet<u32>,
        anchor: u64,
        nodes: &[(u32, Arc<BucketNode>)],
        records: &[crate::index_log::CapturedBucketDump],
    ) -> Result<(Self, super::super::storage_reporting::BucketSummaryMetadata), &'static str> {
        let index = &source.bucket_index;
        for (required, reason) in [
            (index.objects.iter().all(|(kind, rows)| {
                *kind == super::super::storage_bucket_internals::StoredModelKind::String || rows.is_empty()
            }), "model tables"),
            (index.object_block_lookup.is_empty(), "auxiliary ref index"),
            (index.hashes.is_empty() && index.sets.is_empty() && index.zsets.is_empty() && index.lists.is_empty(), "container rows"),
            (source.side_tables.values().all(super::super::state::SideTableData::is_empty), "side tables"),
            (source.seen.is_empty() && source.buckets.is_empty() && source.control_state_changes.is_empty() && source.control_state_selection.is_empty(), "named metadata"),
            (!records.is_empty() && records.len() == nodes.len(), "record count"),
            (nodes.iter().map(|(bucket, _)| bucket).eq(selected.iter()), "selected nodes"),
        ] {
            if !required { return Err(reason); }
        }
        use super::super::storage_bucket_internals::StoredModelKind;
        let owners = index.bucket_owners.get().ok_or("unbuilt owners")?;
        let strings = source.strings();
        let mut entries = Vec::with_capacity(nodes.len());
        let mut keys = std::collections::HashSet::with_capacity(nodes.len());
        let mut placements = BTreeMap::new();
        for ((bucket, node), record) in nodes.iter().zip(records) {
            let [item] = record.items.as_slice() else { return Err("record item count"); };
            let key = item.object_key.as_ref();
            if record.routing_bucket != *bucket || node.routing_bucket != *bucket
                || item.model_id != "string" || node.block_index.len() != 1
                || node.deleted() || node.loading()
                || !node.deleted_object_index.is_empty() || !node.tombstone_elements.is_empty()
                || !keys.insert(key)
                || !source.dirty_objects.with_bucket_keys(*bucket, |dirty| dirty == [key])
            {
                return Err("record, node, or dirty inventory");
            }
            let bucket_owners = owners.owners_of(*bucket).ok_or("missing owner")?;
            let (handle, block) = node.block_index.iter().next().expect("exactly one block");
            let mut recorded_owner_found = false;
            for (kind, owner_key) in bucket_owners.iter() {
                if kind != StoredModelKind::String {
                    return Err("non-string owner");
                }
                if owner_key.as_ref() == key {
                    recorded_owner_found = true;
                    continue;
                }
                // The derived owner list can retain stale entries. An extra
                // owner may be ignored only if its current refs cannot name
                // this block or refer to a different selected bucket.
                if strings.get_key_value_with_filed_hint(owner_key, *bucket)
                    .and_then(|(_, slot)| slot.refs())
                    .is_some_and(|refs| refs.iter().any(|reference| {
                        if reference.routing_bucket == *bucket {
                            reference.block_ref_key == *handle
                        } else {
                            selected.contains(&reference.routing_bucket)
                        }
                    }))
                {
                    return Err("ambiguous bucket owner");
                }
            }
            if !recorded_owner_found {
                return Err("recorded bucket owner missing");
            }
            let address = live_block_key(&block.address);
            if item.block_ref_key != *handle
                || block.model_id() != StoredModelKind::String || block.deleted()
                || block.address.block_slab_id() != super::super::HOT_BLOCK_SLAB_ID
                || item.entry.as_ref().is_none_or(|recorded| live_block_key(recorded) != address)
            {
                return Err("record address differs from the filed block");
            }
            let mut filed = strings.selected_strings(*bucket).ok_or("unverified string table")?;
            let (filed_key, slot) = filed.next().ok_or("missing string row")?;
            if filed.next().is_some() || filed_key.as_ref() != key
                || live_block_key(&slot.address()) != address
            {
                return Err("filed key or address");
            }
            let refs = slot.refs().ok_or("missing string ref")?;
            let mut refs = refs.iter();
            if refs.next().is_none_or(|reference| {
                reference.routing_bucket != *bucket || reference.block_ref_key != *handle
            }) || refs.next().is_some() {
                return Err("string refs do not describe the single filed block");
            }
            let object = item.object_id;
            debug_assert_eq!(object, stable_block_object_id(shard, "string", key));
            if node.object_index.iter().any(|filed| *filed != object) {
                return Err("node owner identity");
            }
            entries.push(LiveBlockEntry {
                object_key: Arc::clone(filed_key),
                kind: StoredModelKind::String,
                element_name: None,
                address: block.address.clone(),
                dirty: block.dirty(),
                deleted: false,
                log_backed: block.log_backed(),
                filed_routing_bucket: *bucket,
                filing_is_known: true,
            });
            for placement_key in [
                block_in_wal::wal_resident_key(object, None),
                block_in_wal::wal_resident_address_key(object, address),
            ] {
                if let Some(placement) = source.wal_resident_blocks.get(&placement_key) {
                    placements.insert(placement_key, placement.clone());
                }
            }
        }
        let (entries, metadata) = super::super::storage_reporting::listing_with_selected_facts(
            source, selected, nodes.iter().map(|(bucket, node)| (bucket, node.as_ref())), entries,
        ).into_parts();
        let mut rows = ShardState::default();
        rows.routing_range_start = source.routing_range_start;
        rows.routing_range_end = source.routing_range_end;
        rows.routing_range_known = source.routing_range_known;
        rows.wal_resident_blocks = placements;
        Ok((Self {
            shard, anchor, rows, entries, only_listed_strings: true,
            complete_hot_string_projection: true,
        }, metadata))
    }

    /// The caller holds the captured serving owner. No frame or file is read here.
    pub(super) fn capture(
        shard: ShardId,
        source: &ShardState,
        selected: &BTreeSet<u32>,
        anchor: u64,
        nodes: Vec<(u32, Arc<BucketNode>)>,
    ) -> Result<(Self, super::super::storage_reporting::BucketSummaryMetadata), SelectedWalRowsUnavailable> {
        let listing = super::super::storage_reporting::try_capture_single_string_live_listing(
            source, selected, &nodes,
        );
        let single_string_listing = listing.is_ok();
        let (entries, metadata) = listing.unwrap_or_else(|_| {
            super::super::storage_reporting::capture_live_listing_from_nodes(
                source, selected, nodes.iter().map(|(bucket, node)| (bucket, node.as_ref())),
            )
        }).into_parts();
        let mut keys: BTreeSet<Arc<str>> = entries.iter().map(|entry| entry.object_key.clone()).collect();
        let mut listing_covers_strings = single_string_listing && keys.len() == entries.len();
        if let Some(strings) = source.bucket_index.objects.get(&super::super::storage_bucket_internals::StoredModelKind::String) {
            let mut listed = entries.iter();
            for bucket in selected {
                let mut filed = strings.selected_strings(*bucket)
                    .ok_or(SelectedWalRowsUnavailable::UnverifiedStringRows)?;
                if listing_covers_strings {
                    // In a single-string listing the entries follow the selected nodes.
                    // Verify the model row before using the listed address for WAL lookup.
                    listing_covers_strings = match (listed.next(), filed.next()) {
                        (Some(entry), Some((key, slot))) => {
                            let matches = entry.filed_bucket() == Some(*bucket)
                                && &entry.object_key == key
                                && live_block_key(&entry.address) == live_block_key(&slot.address());
                            if !matches {
                                keys.insert(key.clone());
                            }
                            matches
                        }
                        (None, Some((key, _))) => {
                            keys.insert(key.clone());
                            false
                        }
                        (_, None) => false,
                    };
                }
                for (key, _) in filed {
                    keys.insert(key.clone());
                    listing_covers_strings = false;
                }
            }
        } else {
            listing_covers_strings = false;
        }
        for bucket in selected {
            source.dirty_objects.extend_bucket_keys(*bucket, &mut keys);
        }
        let mut rows = ShardState::default();
        rows.routing_range_start = source.routing_range_start;
        rows.routing_range_end = source.routing_range_end;
        rows.routing_range_known = source.routing_range_known;
        rows.index_format_version = source.index_format_version;
        rows.applied_wal_sequence = Some(anchor);
        rows.source_owner_range = source.source_owner_range;
        rows.bucket_index.bucket_map = super::super::state::BucketMap::captured_nodes(nodes);
        rows.bucket_index.objects = source.bucket_index.objects.iter().filter_map(|(kind, table)| {
            let complete = (*kind == super::super::storage_bucket_internals::StoredModelKind::String)
                .then(|| table.try_capture_complete_string_owners(selected, keys.len()))
                .flatten();
            let captured = complete.unwrap_or_else(|| {
                table.capture_for_keys(keys.iter().map(|key| key.as_ref()))
            });
            (!captured.is_empty()).then_some((*kind, captured))
        }).collect();
        rows.bucket_index.object_block_lookup = source.bucket_index.object_block_lookup.capture_for_keys(&keys);
        rows.bucket_index.hashes = source.bucket_index.hashes.capture_for_keys(keys.iter().map(|key| key.as_ref()));
        rows.bucket_index.sets = source.bucket_index.sets.capture_for_keys(keys.iter().map(|key| key.as_ref()));
        rows.bucket_index.zsets = source.bucket_index.zsets.capture_for_keys(keys.iter().map(|key| key.as_ref()));
        rows.bucket_index.lists = source.bucket_index.lists.capture_for_keys(keys.iter().map(|key| key.as_ref()));
        rows.side_tables = source.side_tables.iter().map(|(kind, table)| (*kind, table.capture_for_keys(&keys))).collect();
        rows.seen = named_rows(&source.seen, &keys);
        rows.buckets = named_rows(&source.buckets, &keys);
        rows.control_state_changes = named_rows(&source.control_state_changes, &keys);
        rows.control_state_selection = named_rows(&source.control_state_selection, &keys);

        let outside = |refs: &super::super::state::BlockRefs| {
            refs.iter().any(|reference| !selected.contains(&reference.routing_bucket))
        };
        if rows.bucket_index.objects.values().any(|table| table.iter()
            .any(|(_, slot)| slot.refs().is_some_and(&outside)))
            || rows.bucket_index.object_block_lookup.iter().any(|(_, _, refs)| outside(refs))
            || rows.bucket_index.hashes.rows_holding_refs().any(|(_, refs)| outside(refs))
            || rows.bucket_index.sets.rows_holding_refs().any(|(_, refs)| outside(refs))
            || rows.bucket_index.zsets.rows_holding_refs().any(|(_, refs)| outside(refs))
            || rows.bucket_index.lists.rows_holding_refs().any(|(_, refs)| outside(refs))
        {
            return Err(SelectedWalRowsUnavailable::CrossBucketReference);
        }

        // A dirty name outside the listing may have added another string slot.
        let mut only_listed_strings = listing_covers_strings && keys.len() == entries.len();
        let mut placements = BTreeMap::new();
        let mut retain_placement = |key| {
            if let std::collections::btree_map::Entry::Vacant(entry) = placements.entry(key) {
                if let Some(placement) = source.wal_resident_blocks.get(&key) {
                    entry.insert(placement.clone());
                }
            }
        };
        {
            let mut remember = |kind: &str, key: &str, field: Option<&str>, address: &ElementEntry| {
                let object = stable_block_object_id(shard, kind, key);
                retain_placement(block_in_wal::wal_resident_key(object, field));
                retain_placement(block_in_wal::wal_resident_address_key(object, live_block_key(address)));
            };
            super::super::storage_bucket_internals::visit_model_live_blocks(
                &rows, ModelWalkTally::WholeShardEntries,
                |_, address| crate::wal_record::is_wal_resident(address.block_slab_id()),
                |kind, key, field, address| {
                    let kind = kind.as_str();
                    only_listed_strings &= kind == "string";
                    remember(kind, key.as_str(), if kind == "feature" { None } else { field }, address);
                },
            );
            // Container page enumeration collapses element names. Preserve the logical
            // selectors separately, using the same canonical names as frame verification.
            for (key, fields) in &rows.bucket_index.hashes {
                for (field, address) in fields.iter().filter(|(_, address)| crate::wal_record::is_wal_resident(address.block_slab_id())) {
                    only_listed_strings = false;
                    remember("hash", key, Some(field.as_ref()), address);
                }
            }
            for (key, members) in &rows.bucket_index.sets {
                for (member, address) in members.iter().filter(|(_, address)| crate::wal_record::is_wal_resident(address.block_slab_id())) {
                    let name = super::super::execute_on_shard::set_element_name(member);
                    only_listed_strings = false;
                    remember("set", key, Some(&name), address);
                }
            }
            for (key, members) in &rows.bucket_index.zsets {
                for (member, (_, address)) in members.iter().filter(|(_, (_, address))| crate::wal_record::is_wal_resident(address.block_slab_id())) {
                    let name = super::super::execute_on_shard::zset_element_name(member);
                    only_listed_strings = false;
                    remember("zset", key, Some(&name), address);
                }
            }
            for (key, elements) in &rows.bucket_index.lists {
                for (sequence, address) in elements.iter().filter(|(_, address)| crate::wal_record::is_wal_resident(address.block_slab_id())) {
                    let sequence = (*sequence as u64).wrapping_sub(i64::MIN as u64);
                    let name = format!("{sequence:016x}");
                    only_listed_strings = false;
                    remember("list", key, Some(&name), address);
                }
            }
        }
        for (_, node) in &rows.bucket_index.bucket_map {
            for row in node.tombstone_elements.iter().filter(|row| crate::wal_record::is_wal_resident(row.block.0)) {
                only_listed_strings = false;
                let object = stable_block_object_id(shard, row.model_id.as_str(), &row.object_key);
                retain_placement(block_in_wal::wal_resident_key(object, Some(&row.element_name)));
                retain_placement(block_in_wal::wal_resident_address_key(object, row.block));
            }
        }
        rows.wal_resident_blocks = placements;
        Ok((Self { shard, anchor, rows, entries, only_listed_strings, complete_hot_string_projection: false }, metadata))
    }

    #[cfg(test)]
    pub(super) fn check_complete_projection_against_full_walk(
        &mut self,
        engine: &TemporalEngine,
        retention: Arc<crate::wal::CapturedDumpRetention>,
    ) {
        assert!(self.complete_hot_string_projection);
        let reused = self.prepare(engine, Arc::clone(&retention)).unwrap()
            .verify_record_bindings().unwrap();
        self.complete_hot_string_projection = false;
        let ordinary = self.prepare(engine, retention).unwrap()
            .verify_record_bindings().unwrap();
        assert!(ordinary.verified_frames() > 0);
        assert_eq!(reused.verified_frames(), ordinary.verified_frames());
        assert_eq!(reused.floor(), ordinary.floor());
    }

    pub(super) fn prepare(
        &self,
        engine: &TemporalEngine,
        retention: Arc<crate::wal::CapturedDumpRetention>,
    ) -> Result<PreparedSelectedDumpWal, Status> {
        if !retention.matches(&engine.wal_store, self.shard) {
            return Err(Status::error("slot_dump_invalid_wal_binding", "selected capture has another WAL source"));
        }
        let prepared = if self.complete_hot_string_projection {
            engine.prepare_captured_hot_string_dependencies(self.shard, self.anchor, &self.rows, &self.entries)
        } else {
            engine.prepare_local_dump_wal_dependencies_scoped(
                self.shard, self.anchor, &self.rows, &self.entries, DumpWalSource::RecoveryCapture, None,
            )
        }?.bind_captured_retention(&retention)?;
        Ok(PreparedSelectedDumpWal { prepared, retention })
    }
}

impl PreparedSelectedDumpWal {
    pub(super) fn verify_record_bindings(self) -> Result<VerifiedSelectedDumpRecordBindings, Status> {
        let Self { prepared, retention } = self;
        let proof = prepared.verify_record_bindings()?;
        Ok(VerifiedSelectedDumpRecordBindings { proof, retention })
    }

    pub(super) fn verify(self) -> Result<VerifiedSelectedDumpWal, Status> {
        let Self { prepared, retention } = self;
        let proof = prepared.verify()?;
        Ok(VerifiedSelectedDumpWal { proof, retention })
    }
}

impl VerifiedSelectedDumpWal {
    pub(super) fn floor(&self) -> Option<u64> {
        self.retention.floor().into_iter().chain(self.proof.as_ref().and_then(VerifiedDumpWal::floor)).min()
    }

    pub(super) fn commitments(&self) -> &[DumpWalFrameCommitment] {
        self.proof.as_ref().map_or(&[], |proof| proof.commitments.as_slice())
    }

    pub(super) fn arm_adoption(&mut self) {
        if let Some(proof) = &mut self.proof { proof.arm_adoption(); }
    }
}

impl VerifiedSelectedDumpRecordBindings {
    pub(super) fn floor(&self) -> Option<u64> {
        self.retention.floor().into_iter()
            .chain(self.proof.as_ref().and_then(VerifiedDumpRecordBindings::floor)).min()
    }

    pub(super) fn verified_frames(&self) -> usize {
        self.proof.as_ref().map_or(0, VerifiedDumpRecordBindings::verified_frames)
    }

    pub(super) fn arm_adoption(&mut self) {
        if let Some(proof) = &mut self.proof { proof.arm_adoption(); }
    }
}

#[cfg(test)]
mod retained_row_tests {
    use super::*;
    use crate::engine::object_record::ObjectSlot;
    use crate::engine::object_rows::ObjectRows;
    use crate::engine::storage_bucket_internals::StoredModelKind;
    use crate::index_log::{BucketDump, IndexItem, IndexItemKind};

    fn address(index: usize) -> ElementEntry {
        ElementEntry::from_parts(super::super::super::HOT_BLOCK_SLAB_ID,
            128 * (index as u64 + 1), 64, Some(index as u64 + 1), Some(19))
    }

    fn fragment(filed: bool) -> (SelectedWalRows, Vec<Arc<str>>) {
        let keys: Vec<Arc<str>> = (0..6).map(|i| Arc::from(format!("retained-row-{i}"))).collect();
        let mut table = if filed { ObjectRows::string((0, 63)) } else { ObjectRows::default() };
        for (i, key) in keys.iter().enumerate() {
            let mut slot = ObjectSlot::default();
            slot.set_address(&address(i));
            slot.set_logical_size(100 + i as u64);
            table.insert(Arc::clone(key), slot);
            if filed && i != 5 {
                assert!(table.file_string(key, 7));
            }
        }
        // Exercise the same already-owned input shape as the production caller.
        let table = table.capture_for_keys(keys.iter().map(|key| key.as_ref()));
        let mut rows = ShardState::default();
        rows.bucket_index.objects.insert(StoredModelKind::String, table);
        rows.bucket_index.objects.insert(StoredModelKind::Feature, ObjectRows::default());
        let entries = keys.iter().enumerate().map(|(i, key)| LiveBlockEntry {
            object_key: Arc::clone(key), kind: StoredModelKind::String, element_name: None,
            address: address(i), dirty: true, deleted: false, log_backed: true,
            filed_routing_bucket: 7, filing_is_known: true,
        }).collect();
        (SelectedWalRows { shard: 1, anchor: 19, rows, entries, only_listed_strings: false, complete_hot_string_projection: false }, keys)
    }

    fn record(keys: &[Arc<str>]) -> BucketDump {
        BucketDump { routing_bucket: 7, dumped_wal_sequence: 19,
            items: keys.iter().enumerate().map(|(i, key)| IndexItem {
                kind: IndexItemKind::Block, routing_bucket: 7,
                block_ref_key: i.to_string(), object_key: Arc::clone(key),
                model_id: "string".into(), object_id: 1, entry: Some(address(i)), deleted: false,
            }).collect(), key_states: Vec::new() }
    }

    #[test]
    fn restriction_preserves_filed_and_flat_rows_for_every_nonempty_subset() {
        for filed in [false, true] {
            for mask in 1..64 {
                let (mut fragment, keys) = fragment(filed);
                let kept: Vec<_> = keys.iter().enumerate().filter(|(i, _)| mask & (1 << i) != 0)
                    .map(|(_, key)| Arc::clone(key)).collect();
                let original = &fragment.rows.bucket_index.objects[&StoredModelKind::String];
                let expected = original.capture_for_keys(kept.iter().map(|key| key.as_ref()));
                let expected_bytes = crate::serde_pb::to_vec(&expected).unwrap();
                fragment.restrict_to_recorded_strings(&[record(&kept)]).unwrap();
                let actual = &fragment.rows.bucket_index.objects[&StoredModelKind::String];
                assert_eq!(crate::serde_pb::to_vec(actual).unwrap(), expected_bytes);
                assert_eq!(actual.len(), kept.len());
                assert_eq!(fragment.entries.len(), kept.len());
                assert_eq!(fragment.rows.bucket_index.objects.len(), 1);
                for key in &kept {
                    assert!(Arc::ptr_eq(actual.get_key_value(key).unwrap().0, key));
                }
                if let (ObjectRows::String { unverified: actual_debt, .. },
                        ObjectRows::String { unverified: expected_debt, .. }) = (actual, &expected) {
                    assert_eq!(actual_debt, expected_debt);
                    for bucket in 0..64 {
                        let selected = |table: &ObjectRows| table.selected_strings(bucket)
                            .map(|rows| rows.map(|(key, slot)| (Arc::clone(key),
                                crate::serde_pb::to_vec(slot).unwrap())).collect::<Vec<_>>());
                        assert_eq!(selected(actual), selected(&expected));
                    }
                }
            }
        }
    }

    #[test]
    fn complete_listing_only_skips_restriction_for_matching_hot_records() {
        for change in 0..3 {
            let (mut capture, keys) = fragment(true);
            capture.rows.bucket_index.objects.remove(&StoredModelKind::Feature);
            capture.only_listed_strings = true;
            let mut records: Vec<_> = keys.iter().enumerate().map(|(index, key)| {
                let mut result = record(std::slice::from_ref(key));
                result.items[0].entry = Some(address(index));
                result
            }).collect();
            match change {
                1 => { records.pop(); }
                2 => { records[0].items[0].model_id = "feature".into(); }
                _ => {}
            }
            let result = capture.restrict_to_recorded_strings(&records);
            if change == 2 {
                assert_eq!(result, Err(SelectedWalRowsUnavailable::RecordedStringProjection));
            } else {
                result.unwrap();
                assert_eq!(capture.complete_hot_string_projection, change == 0);
                assert_eq!(capture.entries.len(), records.len());
                assert_eq!(capture.rows.bucket_index.objects[&StoredModelKind::String].len(), records.len());
            }
        }
    }

    #[test]
    fn restriction_keeps_existing_slot_storage_when_every_row_remains() {
        for filed in [false, true] {
            let (mut fragment, keys) = fragment(filed);
            let before: Vec<_> = keys.iter().map(|key| fragment.rows.bucket_index.objects
                [&StoredModelKind::String].get(key).unwrap() as *const ObjectSlot as usize).collect();
            fragment.restrict_to_recorded_strings(&[record(&keys)]).unwrap();
            let after: Vec<_> = keys.iter().map(|key| fragment.rows.bucket_index.objects
                [&StoredModelKind::String].get(key).unwrap() as *const ObjectSlot as usize).collect();
            assert_eq!(after, before, "surviving slots must not move into a second table");
        }
    }

    #[test]
    fn empty_record_projection_refuses_without_changing_owned_rows() {
        let (mut fragment, _) = fragment(true);
        let before = crate::serde_pb::to_vec(&fragment.rows.bucket_index.objects).unwrap();
        assert_eq!(fragment.restrict_to_recorded_strings::<crate::index_log::KeyState, Vec<crate::index_log::IndexItem>>(&[]),
            Err(SelectedWalRowsUnavailable::RecordedStringProjection));
        assert_eq!(crate::serde_pb::to_vec(&fragment.rows.bucket_index.objects).unwrap(), before);
    }

    /// A non-hot address for the same shape `address()` builds, standing in for a key a
    /// completing dump already retired to physical storage -- the state
    /// `push_object_dirty_onto_its_existing_blocks` can mark dirty again without moving it off
    /// that slab. Any id other than `HOT_BLOCK_SLAB_ID` demonstrates the point; this test never
    /// reads real slab storage.
    fn cold_address(index: usize) -> ElementEntry {
        // A real, ordinary physical slab id -- distinct from HOT_BLOCK_SLAB_ID
        // (u32::MAX), and well inside the valid range an address word accepts.
        const NOT_HOT_BLOCK_SLAB_ID: u64 = 1;
        ElementEntry::from_parts(NOT_HOT_BLOCK_SLAB_ID,
            128 * (index as u64 + 1), 64, Some(index as u64 + 1), Some(19))
    }

    /// A fragment of 6 hot, filed string keys, the same shape `fragment(true)` builds, except one
    /// key (`retained-row-0`) sits on a cold-tier address in both the live entry list and its
    /// record item -- the live-index/record pairing `push_object_dirty_onto_its_existing_blocks`
    /// produces for a key dirtied without being rewritten.
    fn fragment_with_one_cold_key() -> (SelectedWalRows, Vec<Arc<str>>) {
        let (mut fragment, keys) = fragment(true);
        let cold_key = Arc::clone(&keys[0]);
        if let Some(entry) = fragment.entries.iter_mut().find(|entry| entry.object_key == cold_key) {
            entry.address = cold_address(0);
        }
        if let Some(table) = fragment.rows.bucket_index.objects.get_mut(&StoredModelKind::String) {
            if let Some(slot) = table.get_mut(&cold_key) {
                slot.set_address(&cold_address(0));
            }
        }
        (fragment, keys)
    }

    fn record_with_one_cold_key(keys: &[Arc<str>]) -> BucketDump {
        let mut record = record(keys);
        record.items[0].entry = Some(cold_address(0));
        record
    }

    /// REPRODUCES, AND REFUSES, THE DIRTY-AND-COLD SILENT-DROP THIS FUNCTION USED TO MISS.
    ///
    /// Before the fix, `keys` was built by filtering `records` down to hot+string items before
    /// ANY comparison ran, so a cold key was simply absent from both `keys` and the later
    /// `captured` set -- `captured != keys` could never see it, and the capture silently
    /// succeeded on five rows instead of refusing on six. This asserts the refusal, and that the
    /// owned rows are untouched by the refused attempt -- the same contract
    /// `empty_record_projection_refuses_without_changing_owned_rows` already holds for an empty
    /// projection.
    #[test]
    fn a_dirty_and_cold_key_refuses_the_capture_instead_of_being_silently_dropped() {
        let (mut fragment, keys) = fragment_with_one_cold_key();
        let before = crate::serde_pb::to_vec(&fragment.rows.bucket_index.objects).unwrap();
        let before_entries = fragment.entries.len();
        assert_eq!(fragment.restrict_to_recorded_strings(&[record_with_one_cold_key(&keys)]),
            Err(SelectedWalRowsUnavailable::RecordedStringProjection));
        assert_eq!(crate::serde_pb::to_vec(&fragment.rows.bucket_index.objects).unwrap(), before,
            "a refused capture must not have mutated the owned rows on the way to refusing");
        assert_eq!(fragment.entries.len(), before_entries,
            "a refused capture must not have dropped the cold entry before refusing");
    }

    /// The same mixed set, but every key is hot: confirms the fix did not turn a legitimately
    /// all-hot capture into a refusal.
    #[test]
    fn an_all_hot_capture_still_succeeds_after_the_fix() {
        let (mut fragment, keys) = fragment(true);
        assert!(fragment.restrict_to_recorded_strings(&[record(&keys)]).is_ok());
    }
}
