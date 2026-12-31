// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Owned selected records, not a complete shard image or permission to publish one.
use super::*;

pub(super) struct CapturedBucketDumpRecords {
    owner: shard_guard::ShardHandle,
    publication: checkpoint_publication::CheckpointPublication,
    growth: Option<crate::wal::WalDumpFence>,
    retention: Arc<crate::wal::CapturedDumpRetention>,
    wal_rows: super::selected_dump_wal_rows::SelectedWalRows,
    summary_metadata: Option<super::super::storage_reporting::BucketSummaryMetadata>,
    anchor: u64,
    selected: BTreeSet<u32>,
    records: Vec<crate::index_log::CapturedBucketDump>,
}

pub(super) struct RetainedStringDumpCapture(
    CapturedBucketDumpRecords,
    (Vec<BucketStorageSummary>, StorageObjectLifecycleReport),
    Vec<u64>,
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SelectedRecordCaptureUnavailable {
    EmptySelection,
    BulkImage,
    OwnerGone,
    IncompleteApplication,
    ReleasedBucket,
    EmptyOwnerRetirement,
    RequiresFullCapture,
    Retention(crate::wal::DumpRetentionUnavailable),
    ModelRows(super::selected_dump_wal_rows::SelectedWalRowsUnavailable),
}

#[cfg(test)]
thread_local! {
    static FORCE_ONE_RETENTION_COLLISION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl TemporalEngine {
    /// Called after selected page preparation. No frame reads, image encoding or publication.
    /// A caller must use the complete path for inputs whose reconstruction is not joined here.
    pub(super) fn capture_selected_dump_records_for_owner(
        &self,
        owner: &shard_guard::ShardHandle,
        selected: &BTreeSet<u32>,
    ) -> Result<CapturedBucketDumpRecords, SelectedRecordCaptureUnavailable> {
        self.capture_selected_dump_records_inner(owner, selected, false, None)
    }

    pub(super) fn capture_retained_string_dump_records_for_owner(
        &self,
        owner: &shard_guard::ShardHandle,
        selected: &BTreeSet<u32>,
        dump_phases: &mut super::bucket_dump_manifest_methods::DumpPhases,
    ) -> Result<RetainedStringDumpCapture, SelectedRecordCaptureUnavailable> {
        let mut capture = self.capture_selected_dump_records_inner(owner, selected, true, Some(dump_phases))?;
        // The owner's read guard is already released at this point: the two calls below run
        // with no shard lock held, so they must not be folded into the prior, guard-held phase.
        dump_phases.enter("dump: capture report and string restriction (no shard guard held)");
        let metadata = capture.summary_metadata.take().expect("capture supplies summary metadata once");
        let report = capture.wal_rows.completing_report_parts(metadata, &capture.selected);
        let slab_ids = capture.wal_rows.selected_slab_ids();
        // Drop excluded owned rows after the serving view has been released. The original
        // whole-source lease stays owned by capture across the narrower frame verification.
        capture.wal_rows.restrict_to_recorded_strings(&capture.records)
            .map_err(SelectedRecordCaptureUnavailable::ModelRows)?;
        Ok(RetainedStringDumpCapture(capture, report, slab_ids))
    }

    fn capture_selected_dump_records_inner(
        &self,
        owner: &shard_guard::ShardHandle,
        selected: &BTreeSet<u32>,
        retained_strings_only: bool,
        mut dump_phases: Option<&mut super::bucket_dump_manifest_methods::DumpPhases>,
    ) -> Result<CapturedBucketDumpRecords, SelectedRecordCaptureUnavailable> {
        use SelectedRecordCaptureUnavailable as Unavailable;
        if selected.is_empty() { return Err(Unavailable::EmptySelection); }
        if bulk_ingest_mode() { return Err(Unavailable::BulkImage); }
        let shard_id = owner.shard_id();
        self.shards.with_handle_state(owner, |state| {
            let state = state.ok_or(Unavailable::OwnerGone)?;
            let anchor = state.checkpoint_wal_sequence().ok_or(Unavailable::IncompleteApplication)?;
            if let Some(dp) = dump_phases.as_deref_mut() {
                dp.enter("dump: capture select eligible buckets");
            }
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
            // Clean physical rows can contribute to the report. A dirty physical
            // row must use the full capture and the normal data-barrier path.
            // Reject an incompatible retained capture before building its rows, while
            // preserving the released and empty-owner checks above.
            if retained_strings_only
                && (block_in_wal::try_has_physical_registrations(&self.block_store, shard_id) != Some(false)
                    || selected.iter().any(|bucket| {
                        state.bucket_index.bucket_map.get(bucket).is_none_or(|node| {
                            node.block_index.values().any(|block| {
                                let slab = block.address.block_slab_id();
                                slab != super::super::HOT_BLOCK_SLAB_ID
                                    && (block.dirty() || crate::wal_record::is_wal_resident(slab))
                            })
                        })
                    }))
            {
                return Err(Unavailable::RequiresFullCapture);
            }
            if let Some(dp) = dump_phases.as_deref_mut() {
                dp.enter("dump: capture build bucket dump records");
            }
            let mut nodes = Vec::with_capacity(selected.len());
            let mut records = Vec::with_capacity(selected.len());
            let has_key_metadata = super::super::has_any_dump_key_metadata(state);
            for &bucket in selected {
                if let Some(node) = state.bucket_index.bucket_map.shared_node(&bucket) {
                    nodes.push((bucket, Arc::clone(node)));
                }
                state.dirty_objects.with_bucket_keys(bucket, |keys| {
                    if !keys.is_empty() {
                        records.push(build_bucket_dump_with_key_metadata(
                            state, bucket, anchor, keys, has_key_metadata,
                        ));
                    }
                });
            }
            if let Some(dp) = dump_phases.as_deref_mut() {
                dp.enter("dump: capture selected wal rows");
            }
            let compact = retained_strings_only.then(|| {
                let capture = super::selected_dump_wal_rows::SelectedWalRows::capture_complete_hot_strings(
                    shard_id, state, selected, anchor, &nodes, &records,
                );
                capture.ok()
            }).flatten();
            let used_compact = compact.is_some();
            let (wal_rows, summary_metadata) = match compact {
                Some(capture) => capture,
                None => super::selected_dump_wal_rows::SelectedWalRows::capture(
                    shard_id, state, selected, anchor, nodes,
                ).map_err(Unavailable::ModelRows)?,
            };
            if retained_strings_only
                && ((!used_compact && (wal_rows.node_count() != selected.len() || records.len() != selected.len()
                    || !wal_rows.supports_retained_string_dump(state)
                    || records.iter().flat_map(|record| &record.items).any(|item| {
                        item.entry.as_ref().is_some_and(|entry|
                            entry.block_slab_id() != super::super::HOT_BLOCK_SLAB_ID)
                    })))
                    || block_in_wal::try_has_physical_registrations(&self.block_store, shard_id) != Some(false))
            {
                return Err(Unavailable::RequiresFullCapture);
            }
            if let Some(dp) = dump_phases.as_deref_mut() {
                dp.enter("dump: capture pin retention and publication");
            }
            // Pin the still-serving source before releasing the owner's read view.
            let pin = || self.wal_store.try_capture_dump_inputs(shard_id, anchor);
            #[cfg(test)]
            let pinned = if FORCE_ONE_RETENTION_COLLISION.with(|forced| forced.replace(false)) {
                self.wal_store.with_block_registration_retention_for_test(shard_id, pin)
            } else {
                pin()
            };
            #[cfg(not(test))]
            let pinned = pin();
            let (retention, growth) = pinned.map_err(Unavailable::Retention)?;
            // Eligibility is checked before reserving a publication identity.
            let publication = self.checkpoint_publications.capture(shard_id);
            Ok(CapturedBucketDumpRecords {
                owner: owner.clone(), publication, growth, retention: Arc::new(retention), anchor,
                wal_rows, summary_metadata: Some(summary_metadata),
                selected: selected.clone(), records,
            })
        })
    }
}

impl RetainedStringDumpCapture {
    /// A noninstallable result only; the selected fragment never becomes image bytes.
    pub(super) fn complete_retained_strings(
        self,
        engine: &TemporalEngine,
        index_log_sequence: u64,
        mark_items_dumped: bool,
        request_wal_commit: bool,
        dump_phases: &mut DumpPhases,
    ) -> Result<BucketDumpManifest, Status> {
        let Self(capture, (bucket_summaries, object_lifecycle), block_slab_ids) = self;
        let CapturedBucketDumpRecords { owner, publication, growth, retention, wal_rows, summary_metadata: _,
            anchor, selected: _, records } = capture;
        let shard_id = owner.shard_id();
        #[cfg(test)]
        super::super::dump_growth_tests::after_capture()?;
        dump_phases.enter("dump: summaries walk of the captured copy");
        let prepared = wal_rows.prepare(engine, Arc::clone(&retention))?;
        // Release the detached capture before payload verification.
        drop(wal_rows);
        engine.join_captured_dump_recipients(
            shard_id, Some(anchor), request_wal_commit, true, DumpBlockSync::for_retained_capture(), dump_phases,
        )?;
        dump_phases.enter("dump: wal dependency proof");
        #[cfg(test)]
        super::super::writer_stall_probe::set_phase("dump: wal dependency proof");
        let mut proof = prepared.verify_record_bindings()?;
        if proof.verified_frames() == 0 || proof.floor().is_none() {
            return Err(Status::error("slot_dump_invalid_wal_binding",
                "resident selected capture has no verified original WAL dependency"));
        }
        let captured_wal_floor = proof.floor();
        let parent = latest_bucket_dump_manifest_shared_at(&engine.index_dir, shard_id);
        let created_unix_ms = publication.allocate_dump_time_ms(
            now_ms(), parent.as_ref().map_or(0, |manifest| manifest.created_unix_ms),
        ).map_err(|error| Status::error("slot_dump_failed", error.to_string()))?;
        let mut manifest = BucketDumpManifest {
            version: 4, wal_frames: Vec::new(), shard_id,
            manifest_id: format!("{shard_id}-{index_log_sequence}-{created_unix_ms}"),
            manifest_kind: "slot_dump".to_owned(), dump_generation_id: String::new(),
            source_manifest_ids: Vec::new(), source_manifest_coverage: Vec::new(),
            parent_manifest_id: parent.map(|manifest| manifest.manifest_id.clone()),
            base_manifest_id: None, load_version_handoff: None, created_unix_ms,
            bucket_ids: bucket_summaries.iter().map(|summary| summary.routing_bucket).collect(),
            // A completing result installs no whole image. These are its selected rows.
            block_slab_ids,
            wal_sequence: anchor, index_log_sequence,
            live_block_refs: bucket_summaries.iter().map(|summary| summary.block_ref_count).sum(),
            logical_bytes: bucket_summaries.iter().map(|summary| summary.logical_bytes).sum(),
            physical_bytes: bucket_summaries.iter().map(|summary| summary.physical_bytes).sum(),
            bucket_summaries, object_lifecycle, index_bytes: Vec::new(),
            index_sha256: sha256_hex_bytes(&[]), checksum: String::new(),
        };
        manifest.dump_generation_id = bucket_dump_generation_id(&manifest);
        manifest.checksum = bucket_dump_manifest_checksum_in_place(&mut manifest)?;
        dump_phases.enter("dump: persist manifest + mark_dumped");
        #[cfg(test)]
        super::super::writer_stall_probe::set_phase("dump: persist manifest + mark_dumped");
        let published = engine.checkpoint_publications.publish_dump_capture(&publication, || {
            proof.arm_adoption();
            Ok(None::<std::fs::Metadata>)
        }).map_err(|error| Status::error("slot_dump_failed", error.to_string()))?;
        if published.is_none() {
            return Err(Status::error("checkpoint_superseded", "a newer checkpoint was published during capture"));
        }
        // No metadata identity is installed. Existing Index records retain unselected state.
        // Eligibility proved the selected retirement set empty, not a permission to purge it.
        #[cfg(test)]
        RETAINED_OWNER_RETIREMENT_SKIPS.with(|count| count.set(count.get() + 1));
        dump_phases.enter("after the dump (rest of the round)");
        #[cfg(test)]
        super::super::writer_stall_probe::set_phase("after the dump (rest of the round)");
        let empty_owners = qualified_empty_owners::Prepared::default();
        engine.finish_completing_dump_records(CompletingDumpCapture {
            shard_id, owner: &owner, publication: &publication, captured_growth: &growth,
            manifest: &manifest, captured_wal_floor, image_wal_anchor: Some(anchor),
            empty_owners: &empty_owners, bucket_dumps: records, retirements: Vec::new(),
            bulk_capture: false, mark_items_dumped, durable_slab_cut: None,
        }, dump_phases)?;
        // The proof and its original retention remain alive through the durable tail above.
        drop(proof);
        drop(retention);
        Ok(manifest)
    }

}

impl CapturedBucketDumpRecords {
    pub(super) fn prepare_wal(
        &self,
        engine: &TemporalEngine,
    ) -> Result<super::selected_dump_wal_rows::PreparedSelectedDumpWal, Status> {
        self.wal_rows.prepare(engine, Arc::clone(&self.retention))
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
        source_with_wal_background(root, true)
    }

    fn source_with_wal_background(root: &Path, background: bool) -> (TemporalEngine, [String; 3]) {
        let engine = TemporalEngine::with_local_dirs(
            16 << 20, root.join("cache"), root.join("blocks"), root.join("indexes"),
        );
        if !background {
            engine.write_ahead_log_store().disable_background_flush_for_test();
        }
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

    #[test]
    fn compact_hot_string_capture_matches_owned_rows_for_one_filed_record() {
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
        );
        assert!(engine.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1, table_name: "compact-string".into(), shard_uri: "local://compact-string/1".into(),
            start_routing_bucket: 0, end_routing_bucket: 63, readonly: false,
            load_version: 1, local_node_id: Some(1),
        }).status.ok);
        let key = key_at(19, "compact");
        assert!(engine.execute_durable(ExecuteRequest {
            shard_id: 1, command: Command::StringSet { key: key.clone(), value: vec![7; 64] },
        }).status.ok);

        engine.shards.with_state_mut(1, |state| {
            let index = &mut state.unwrap().bucket_index;
            index.ensure_bucket_owners();
            index.bucket_owners.get_mut().unwrap().add(
                19, super::super::super::storage_bucket_internals::StoredModelKind::String,
                &Arc::from("stale-unregistered-owner"),
            );
        });

        engine.shards.with_state(1, |state| {
            let state = state.unwrap();
            let anchor = state.checkpoint_wal_sequence().unwrap();
            let selected = BTreeSet::from([19]);
            let nodes = vec![(19, Arc::clone(state.bucket_index.bucket_map.shared_node(&19).unwrap()))];
            let records = [build_bucket_dump(state, 19, anchor, &[key.as_str()], 0, 63)];
            let (compact, compact_metadata) =
                super::super::selected_dump_wal_rows::SelectedWalRows::capture_complete_hot_strings(
                    1, state, &selected, anchor, &nodes, &records,
                ).expect("one verified hot string qualifies for compact capture");
            let mut wrong_handle = records.clone();
            wrong_handle[0].items[0].block_ref_key =
                wrong_handle[0].items[0].block_ref_key.wrapping_add(1);
            let refused = super::super::selected_dump_wal_rows::SelectedWalRows::capture_complete_hot_strings(
                1, state, &selected, anchor, &nodes, &wrong_handle,
            );
            assert!(matches!(refused, Err("record address differs from the filed block")));
            let (owned, owned_metadata) =
                super::super::selected_dump_wal_rows::SelectedWalRows::capture(
                    1, state, &selected, anchor, nodes,
                ).unwrap();
            let (compact_summaries, compact_lifecycle) = compact.completing_report_parts(compact_metadata, &selected);
            let (owned_summaries, owned_lifecycle) = owned.completing_report_parts(owned_metadata, &selected);
            assert_eq!(compact_summaries, owned_summaries);
            assert_eq!(compact_lifecycle, owned_lifecycle);
            assert_eq!(compact.selected_slab_ids(), owned.selected_slab_ids());
        });
    }

    #[test]
    fn completing_dump_retries_after_a_transient_retention_collision() {
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, _) = source_with_wal_background(root.path(), false);
        let before = TemporalEngine::selected_dump_attempts_for_test();
        super::FORCE_ONE_RETENTION_COLLISION.with(|forced| forced.set(true));
        let result = engine.create_bucket_dump_manifest_and_clear(1, [19], true).unwrap();
        assert_eq!(result.bucket_ids, [19]);
        assert_eq!(TemporalEngine::selected_dump_attempts_for_test(), before + 1);
        assert!(!super::FORCE_ONE_RETENTION_COLLISION.with(std::cell::Cell::get));
    }

    #[test]
    fn complete_retained_string_inventory_verifies_the_same_frames_as_the_full_walk() {
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, _) = source_with_wal_background(root.path(), false);
        let owner = engine.shards.handle(1).unwrap();
        let mut phases = super::bucket_dump_manifest_methods::DumpPhases::start();
        let RetainedStringDumpCapture(mut capture, _, _) =
            engine.capture_retained_string_dump_records_for_owner(
                &owner, &BTreeSet::from([19]), &mut phases,
            ).unwrap();
        capture.wal_rows.check_complete_projection_against_full_walk(
            &engine, Arc::clone(&capture.retention),
        );
    }

    #[test]
    fn direct_string_listing_matches_general_listing_and_rejects_mixed_buckets() {
        use super::super::super::storage_reporting::{
            capture_live_listing_from_nodes, try_capture_single_string_live_listing,
        };
        let root = tempfile::tempdir().unwrap();
        let (engine, keys) = source_with_wal_background(root.path(), false);
        engine.shards.with_state(1, |state| {
            let state = state.unwrap();
            let selected = BTreeSet::from([19]);
            let only = [(19, Arc::clone(state.bucket_index.bucket_map.shared_node(&19).unwrap()))];
            let (direct, _) = try_capture_single_string_live_listing(state, &selected, &only)
                .expect("one live string should qualify").into_parts();
            let (general, _) = capture_live_listing_from_nodes(state, &selected,
                only.iter().map(|(bucket, node)| (bucket, node.as_ref()))).into_parts();
            assert_eq!(direct.len(), 1);
            assert_eq!(general.len(), direct.len());
            let (direct, general) = (&direct[0], &general[0]);
            assert_eq!(direct.object_key.as_ref(), keys[2]);
            assert_eq!(direct.object_key, general.object_key);
            assert_eq!(direct.kind, general.kind);
            assert_eq!(direct.address, general.address);
            assert_eq!(direct.filed_bucket(), general.filed_bucket());
            assert_eq!((direct.dirty, direct.deleted, direct.log_backed),
                (general.dirty, general.deleted, general.log_backed));

            let mixed = [(7, Arc::clone(state.bucket_index.bucket_map.shared_node(&7).unwrap()))];
            assert!(try_capture_single_string_live_listing(state, &BTreeSet::from([7]), &mixed).is_err());
        });
    }

    #[test]
    fn retained_dump_rejects_an_unrepresented_bucket_before_copying_rows() {
        let root = tempfile::tempdir().unwrap();
        let (engine, _) = source_with_wal_background(root.path(), false);
        let owner = engine.shards.handle(1).unwrap();
        let mut phases = super::bucket_dump_manifest_methods::DumpPhases::start();

        let result = engine.capture_retained_string_dump_records_for_owner(
            &owner, &BTreeSet::from([7, 63]), &mut phases,
        );

        assert!(matches!(result, Err(SelectedRecordCaptureUnavailable::RequiresFullCapture)));
        drop(phases);
        let phases = super::bucket_dump_manifest_methods::take_last_dump_phases();
        assert!(!phases.iter().any(|(phase, _)| phase == "capture_selected_wal_rows"));
    }

    #[test]
    fn mixed_clean_capture_keeps_existing_physical_rows_and_reopens_both_values() {
        let root = tempfile::tempdir().unwrap();
        let open = || {
            let engine = TemporalEngine::with_local_dirs(
                16 << 20, root.path().join("cache"), root.path().join("blocks"),
                root.path().join("indexes"),
            );
            let result = engine.load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1, table_name: "mixed-capture".into(), shard_uri: "local://mixed-capture/1".into(),
                start_routing_bucket: 0, end_routing_bucket: 63, readonly: false,
                load_version: 1, local_node_id: Some(1),
            });
            assert!(result.status.ok, "load failed: {:?}", result.status);
            engine
        };
        let engine = open();
        let physical = key_at(7, "physical");
        let resident = key_at(7, "resident");
        let put = |engine: &TemporalEngine, key: &str, fill: u8| {
            let result = engine.execute_durable(ExecuteRequest {
                shard_id: 1, command: Command::StringSet { key: key.into(), value: vec![fill; 64] },
            });
            assert!(result.status.ok, "write failed: {:?}", result.status);
        };
        {
            let _placement = super::super::super::value_once_in_test(false);
            put(&engine, &physical, 11);
            engine.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap();
        }
        {
            let _placement = super::super::super::value_once_in_test(true);
            put(&engine, &resident, 23);
            engine.refresh_wal_retention_floor(1).unwrap();
            let hits = super::super::SELECTED_COMPLETING_CAPTURE_ATTEMPTS.get();
            let result = engine.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap();
            assert_eq!(super::super::SELECTED_COMPLETING_CAPTURE_ATTEMPTS.get(), hits + 1);
            assert_eq!(result.bucket_summaries[0].object_count, 2);
            assert!(result.block_slab_ids.iter().any(|&slab| !crate::wal_record::is_wal_resident(slab)));
            assert!(result.block_slab_ids.contains(&super::super::super::HOT_BLOCK_SLAB_ID));
        }
        {
            let _placement = super::super::super::value_once_in_test(false);
            put(&engine, &physical, 35);
        }
        {
            let _placement = super::super::super::value_once_in_test(true);
            put(&engine, &resident, 47);
        }
        let hits = super::super::SELECTED_COMPLETING_CAPTURE_ATTEMPTS.get();
        engine.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap();
        assert_eq!(super::super::SELECTED_COMPLETING_CAPTURE_ATTEMPTS.get(), hits,
            "a dirty physical block must stay on the full capture path");
        drop(engine);
        let engine = open();
        for (key, fill) in [(physical, 35), (resident, 47)] {
            let result = engine.execute(ExecuteRequest { shard_id: 1, command: Command::StringGet { key } });
            assert!(result.status.ok);
            assert_eq!(result.response, CommandResponse::Bytes { value: Some(vec![fill; 64]) });
        }
    }

    fn encoded(record: &crate::index_log::CapturedBucketDump) -> Vec<u8> {
        crate::index_log_wire::encode_bucket_dump_fields(
            1, 1, record.routing_bucket, record.dumped_wal_sequence,
            &record.items, &record.key_states, None,
        ).unwrap()
    }

    #[test]
    fn selected_record_capture_owns_real_rows_and_metadata_without_unselected_models() {
        let dir = tempfile::tempdir().unwrap();
        let (engine, keys) = source(dir.path());
        let owner = engine.shards.handle(1).unwrap();
        let capture = engine.capture_selected_dump_records_for_owner(&owner, &BTreeSet::from([7])).unwrap();
        assert_eq!(capture.selected, BTreeSet::from([7]));
        assert_eq!(capture.wal_rows.captured_node_ids_for_test().collect::<Vec<_>>(), vec![7]);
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
    fn selected_record_capture_refuses_unreconstructed_and_pins_unknown_inputs_without_publication() {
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
        let capture = engine.capture_selected_dump_records_for_owner(&owner, &selection).unwrap();
        assert_eq!(capture.retention.floor(), Some(0));
        assert!(!capture.publication.is_completed_for_captured_owner());
        assert_eq!(capture.records.len(), 1);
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
        assert_eq!(capture.wal_rows.captured_node_ids_for_test().collect::<Vec<_>>(), vec![7]);
        assert!(!capture.publication.is_completed_for_captured_owner());
    }

    #[cfg(feature = "alloc-probe")]
    #[test]
    fn selected_record_capture_does_not_allocate_a_key_list_for_single_key_buckets() {
        let mut state = ShardState::default();
        let keys: Vec<_> = (0..32).map(|bucket| format!("dirty-{bucket}")).collect();
        for (bucket, key) in keys.iter().enumerate() {
            state.dirty_objects.insert(key, bucket as u32);
        }

        let probe = crate::alloc_probe::ThreadAllocationProbe::start();
        for (bucket, key) in keys.iter().enumerate() {
            state.dirty_objects.with_bucket_keys(bucket as u32, |borrowed| {
                assert_eq!(borrowed, &[key.as_str()]);
            });
        }
        assert_eq!(probe.stop(), 0);

        state.dirty_objects.with_bucket_keys(32, |borrowed| assert!(borrowed.is_empty()));
        state.dirty_objects.insert("another-key", 0);
        state.dirty_objects.with_bucket_keys(0, |borrowed| {
            assert_eq!(borrowed, &["another-key", "dirty-0"]);
        });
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
        assert_eq!(selected.wal_rows.node_count(), 1);
        assert!(selected_bytes < full_bytes / 2,
            "selected capture copied unrelated model state: {selected_bytes} vs {full_bytes}");
        assert!(selected.records[0].items.iter().all(|item| item.routing_bucket == 7));
        drop(selected);
        drop(full);
    }

    fn resident_source(root: &Path) -> (TemporalEngine, [String; 3]) {
        // This fixture drives its own WAL barrier. A background writer may otherwise
        // race the nonblocking capture before the test can examine the chosen frame.
        let (engine, keys) = source_with_wal_background(root, false);
        assert!(engine.set_config(crate::control::SetConfigRequest {
            shard_id: 1,
            config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
        }).ok);
        for (key, value) in [(&keys[0], 44), (&keys[2], 46)] {
            assert!(engine.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: key.clone(), value: vec![value; 64] },
            }).status.ok);
        }
        assert!(engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::HashSet { key: keys[1].clone(), field: "field".into(), value: vec![45; 64] },
        }).status.ok);
        engine.write_ahead_log_store().flush(1).unwrap();
        assert!(!engine.write_ahead_log_store().background_flush_started_for_test());
        engine.refresh_wal_retention_floor(1).unwrap();
        (engine, keys)
    }

    fn dirty_string_source(root: &Path) -> (TemporalEngine, Vec<String>) {
        dirty_string_source_with_background(root, true)
    }

    fn dirty_string_source_with_background(root: &Path, background: bool) -> (TemporalEngine, Vec<String>) {
        let engine = TemporalEngine::with_local_dirs(16 << 20,
            root.join("cache"), root.join("blocks"), root.join("indexes"));
        if !background {
            engine.write_ahead_log_store().disable_background_flush_for_test();
        }
        assert!(engine.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1, table_name: "dirty-frame-scope".into(), shard_uri: "local://dirty-frame-scope/1".into(),
            start_routing_bucket: 0, end_routing_bucket: 63, readonly: false,
            load_version: 1, local_node_id: Some(1),
        }).status.ok);
        let keys: Vec<_> = (0..128).map(|index| key_at(7, &format!("clean-value-{index}"))).collect();
        for (index, key) in keys.iter().enumerate() {
            assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: key.clone(), value: vec![index as u8; 64] },
            }).status.ok);
        }
        engine.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap();
        assert_eq!(engine.dirty_bucket_count(1), 0);
        assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
            command: Command::StringSet { key: keys[64].clone(), value: vec![231; 64] },
        }).status.ok);
        engine.refresh_wal_retention_floor(1).unwrap();
        (engine, keys)
    }

    fn assert_dirty_string_values(engine: &TemporalEngine, keys: &[String]) {
        engine.cache().invalidate_shard(1).unwrap();
        for (index, key) in keys.iter().enumerate() {
            let response = engine.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringGet { key: key.clone() } });
            assert!(response.status.ok, "{key}: {:?}", response.status);
            let expected = if index == 64 { 231 } else { index as u8 };
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![expected; 64]) });
        }
    }

    fn reopen_dirty_strings(root: &Path) -> TemporalEngine {
        let engine = TemporalEngine::with_local_dirs(16 << 20,
            root.join("cache"), root.join("blocks"), root.join("indexes"));
        let result = engine.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1, table_name: "dirty-frame-scope".into(), shard_uri: "local://dirty-frame-scope/1".into(),
            start_routing_bucket: 0, end_routing_bucket: 63, readonly: false,
            load_version: 1, local_node_id: Some(1),
        });
        assert!(result.status.ok, "{:?}", result.status);
        engine
    }

    #[test]
    fn selected_wal_rows_share_node_until_serving_write() {
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, keys) = dirty_string_source(root.path());
        let owner = engine.shards.handle(1).unwrap();
        let selected = BTreeSet::from([7]);
        let (rows, pointer, retention) = owner.with_read(|state| {
            let state = state.unwrap();
            let node = state.bucket_index.bucket_map.shared_node(&7).unwrap();
            assert!(node.block_index.len() > 1, "exercise a heap-backed bucket node");
            let pointer = node.block_index.values().next().unwrap() as *const _ as usize;
            let anchor = state.checkpoint_wal_sequence().unwrap();
            let (retention, _) = engine.wal_store.try_capture_dump_inputs(1, anchor).unwrap();
            let (rows, _) = super::super::selected_dump_wal_rows::SelectedWalRows::capture(
                1, state, &selected, anchor, vec![(7, Arc::clone(node))],
            ).unwrap();
            (rows, pointer, Arc::new(retention))
        });
        assert_eq!(rows.node_count(), 1);
        assert_eq!(rows.captured_node_ids_for_test().collect::<Vec<_>>(), vec![7]);
        assert_eq!(rows.owned_node_block_pointer_for_test(7), Some(pointer),
            "capture shares the serving bucket's block buffer");
        assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
            command: Command::StringSet { key: keys[64].clone(), value: vec![222; 64] },
        }).status.ok);
        assert_eq!(rows.owned_node_block_pointer_for_test(7), Some(pointer));
        owner.with_read(|state| {
            let live = state.unwrap().bucket_index.bucket_map.get(&7).unwrap();
            let live_pointer = live.block_index.values().next().unwrap() as *const _ as usize;
            assert_ne!(pointer, live_pointer, "a write must detach the serving bucket");
        });
        let proof = rows.prepare(&engine, Arc::clone(&retention)).unwrap().verify().unwrap();
        assert_eq!(proof.commitments().len(), keys.len(),
            "the independently owned pre-write view must still verify its original frames");
        drop(proof);
        drop(retention);
        drop(rows);
        drop(owner);
        drop(engine);
        let reopened = reopen_dirty_strings(root.path());
        reopened.cache().invalidate_shard(1).unwrap();
        for (index, key) in keys.into_iter().enumerate() {
            let response = reopened.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringGet { key } });
            assert!(response.status.ok, "{:?}", response.status);
            let expected = if index == 64 { 222 } else { index as u8 };
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![expected; 64]) });
        }
    }

    #[test]
    fn selected_wal_rows_take_owned_node_storage_without_copying_it_again() {
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, keys) = dirty_string_source(root.path());
        let owner = engine.shards.handle(1).unwrap();
        let selected = BTreeSet::from([7]);
        let (rows, pointer, retention) = owner.with_read(|state| {
            let state = state.unwrap();
            let source = state.bucket_index.bucket_map.get(&7).unwrap();
            assert!(source.block_index.len() > 1, "a heap-backed node is the copy denominator");
            let source_pointer = source.block_index.values().next().unwrap() as *const _ as usize;
            let node = source.clone();
            let pointer = node.block_index.values().next().unwrap() as *const _ as usize;
            assert_ne!(pointer, source_pointer, "serving node storage must remain independent");
            let anchor = state.checkpoint_wal_sequence().unwrap();
            let (retention, _) = engine.wal_store.try_capture_dump_inputs(1, anchor).unwrap();
            let (rows, _) = super::super::selected_dump_wal_rows::SelectedWalRows::capture(
                1, state, &selected, anchor, vec![(7, Arc::new(node))],
            ).unwrap();
            (rows, pointer, Arc::new(retention))
        });
        assert_eq!(rows.node_count(), 1);
        assert_eq!(rows.captured_node_ids_for_test().collect::<Vec<_>>(), vec![7]);
        assert_eq!(rows.owned_node_block_pointer_for_test(7), Some(pointer),
            "the owned node's existing buffer must move, not be copied a second time");
        assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
            command: Command::StringSet { key: keys[64].clone(), value: vec![222; 64] },
        }).status.ok);
        assert_eq!(rows.owned_node_block_pointer_for_test(7), Some(pointer));
        let proof = rows.prepare(&engine, Arc::clone(&retention)).unwrap().verify().unwrap();
        assert_eq!(proof.commitments().len(), keys.len(),
            "the independently owned pre-write view must still verify its original frames");
        drop(proof);
        drop(retention);
        drop(rows);
        drop(owner);
        drop(engine);
        let reopened = reopen_dirty_strings(root.path());
        reopened.cache().invalidate_shard(1).unwrap();
        for (index, key) in keys.into_iter().enumerate() {
            let response = reopened.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringGet { key } });
            assert!(response.status.ok, "{:?}", response.status);
            let expected = if index == 64 { 222 } else { index as u8 };
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![expected; 64]) });
        }
    }

    #[test]
    fn a_dirty_string_record_does_not_reverify_clean_values_in_the_same_owner() {
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, keys) = dirty_string_source(root.path());
        let owner = engine.shards.handle(1).unwrap();
        let mut test_dump_phases = super::bucket_dump_manifest_methods::DumpPhases::start();
        let capture = engine.capture_retained_string_dump_records_for_owner(&owner, &BTreeSet::from([7]), &mut test_dump_phases).unwrap();
        assert_eq!(capture.0.records.len(), 1);
        let recorded_keys: BTreeSet<_> = capture.0.records[0].items.iter()
            .map(|item| item.object_key.to_string()).collect();
        assert_eq!(recorded_keys, BTreeSet::from([keys[64].clone()]));
        let snapshot = engine.capture_bucket_dump_checkpoint(1).unwrap().0;
        let (start, end) = snapshot.routing_range();
        let expected = build_bucket_dump(&snapshot, 7, capture.0.anchor,
            &snapshot.dirty_objects.keys_in_bucket(7), start, end);
        assert_eq!(encoded(&capture.0.records[0]), encoded(&expected),
            "selected work must keep the actual full-state bucket record bytes");
        let summaries: Vec<_> = engine.bucket_storage_summaries(1).into_iter()
            .filter(|summary| summary.routing_bucket == 7).collect();
        assert_eq!(capture.1.0, summaries,
            "the completing report still describes the whole selected owner");
        drop(snapshot);
        let input = capture.0;
        let captured_floor = input.retention.floor().expect("clean durable values still require their original source");
        assert!(captured_floor < input.anchor);
        let before = engine.wal_store.stats_without_rescan(1).reads;
        let verified = input.prepare_wal(&engine).unwrap().verify().unwrap();
        assert_eq!(verified.commitments().len(), 1,
            "one dirty key must not reverify the owner's clean values");
        assert_eq!(engine.wal_store.stats_without_rescan(1).reads - before, 1);
        assert_eq!(verified.floor(), Some(captured_floor),
            "narrow frame work must not advance the captured whole-source floor");
        drop(verified);
        drop(input);
        assert_dirty_string_values(&engine, &keys);
    }

    #[test]
    fn completing_one_dirty_string_verifies_one_frame_and_reopens_all_clean_values() {
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, keys) = dirty_string_source(root.path());
        let index_before = engine.index_log_store.last_sequence_unflushed(1);
        let reads = engine.wal_store.stats_without_rescan(1).reads;
        let attempts = SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get);
        let report = engine.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap();
        assert_eq!(SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get), attempts + 1);
        assert_eq!(engine.wal_store.stats_without_rescan(1).reads - reads, 1);
        assert!(report.wal_frames.is_empty(), "completing reports carry no export commitments");
        assert!(report.index_bytes.is_empty());
        assert_eq!(report.bucket_ids, vec![7]);
        assert_eq!(engine.dirty_bucket_count(1), 0);
        let mut records = Vec::new();
        engine.index_log_store.for_each_bucket_dump_record(1, |record| {
            if record.sequence > index_before { records.push(record); }
        }).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].routing_bucket, 7);
        assert_eq!(records[0].dumped_wal_sequence, report.wal_sequence);
        assert_eq!(records[0].items.iter().map(|item| item.object_key.to_string()).collect::<BTreeSet<_>>(),
            BTreeSet::from([keys[64].clone()]));
        let mut meta = None;
        engine.index_log_store.for_each_delta_record(1, 0, |record| {
            if let Some(item) = record.meta { meta = Some((record.sequence, item)); }
        }).unwrap();
        let (sequence, meta) = meta.expect("completion must publish real Index metadata");
        assert!(sequence > records[0].sequence);
        assert!(meta.dumped_wal_sequence < report.wal_sequence,
            "clean values retain their older source even though only one dirty frame was verified");
        assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
            command: Command::StringSet { key: keys[64].clone(), value: vec![231; 64] },
        }).status.ok);
        struct ResetFull(bool);
        impl Drop for ResetFull {
            fn drop(&mut self) { FORCE_FULL_COMPLETING_CAPTURE.with(|flag| flag.set(self.0)); }
        }
        let before_control = engine.wal_store.stats_without_rescan(1).reads;
        let control = {
            let _reset = ResetFull(FORCE_FULL_COMPLETING_CAPTURE.with(|flag| flag.replace(true)));
            engine.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap()
        };
        assert_eq!(SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get), attempts + 1,
            "the positive denominator must use the actual complete caller");
        assert!(control.wal_frames.is_empty(), "completing reports carry no export commitments");
        assert!(engine.wal_store.stats_without_rescan(1).reads - before_control >= keys.len() as u64);
        assert_eq!(engine.dirty_bucket_count(1), 0);
        assert_dirty_string_values(&engine, &keys);
        drop(engine);
        let reopened = reopen_dirty_strings(root.path());
        assert_dirty_string_values(&reopened, &keys);
    }

    #[test]
    fn completing_a_dirty_string_refuses_a_tampered_frame_before_clearing_and_retries() {
        use std::io::{Read, Seek, SeekFrom, Write};
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, keys) = dirty_string_source(root.path());
        let object = stable_block_object_id(1, "string", &keys[64]);
        let folded = block_in_wal::wal_resident_key(object, None);
        let log_id = engine.shards.handle(1).unwrap().with_read(|state|
            state.unwrap().wal_resident_blocks[&folded].log_id);
        let offset = engine.wal_store.resolve_log_id(1, log_id).unwrap().unwrap();
        let mut file = std::fs::OpenOptions::new().read(true).write(true)
            .open(root.path().join("indexes/wals/shard-1.wal.bin")).unwrap();
        file.seek(SeekFrom::Start(offset)).unwrap();
        let mut original = [0; 16];
        file.read_exact(&mut original).unwrap();
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&[0xff; 16]).unwrap();
        file.sync_all().unwrap();
        let sequence = engine.index_log_store.last_sequence_unflushed(1);
        let attempts = SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get);
        let error = engine.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap_err();
        assert_eq!(error.code, "slot_dump_invalid_wal_binding");
        assert_eq!(SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get), attempts + 1);
        assert_eq!(engine.index_log_store.last_sequence_unflushed(1), sequence);
        assert_eq!(engine.dirty_bucket_count(1), 1);
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&original).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let report = engine.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap();
        assert!(report.wal_frames.is_empty(), "completing reports carry no export commitments");
        assert_eq!(engine.dirty_bucket_count(1), 0);
        drop(engine);
        let reopened = reopen_dirty_strings(root.path());
        assert_dirty_string_values(&reopened, &keys);
    }

    #[test]
    fn selected_string_completion_reads_parent_metadata_without_copying_its_image() {
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, _) = dirty_string_source(root.path());
        let parent = engine.create_bucket_dump_manifest(1, Vec::<u32>::new()).unwrap();
        assert!(!parent.index_bytes.is_empty());
        engine.persist_bucket_dump_manifest(&parent).unwrap();
        let cached = latest_bucket_dump_manifest_shared_at(&engine.index_dir, 1).unwrap();
        assert_eq!(cached.manifest_id, parent.manifest_id);

        let before = super::super::super::bucket_dump_io::bucket_dump_manifest_io_counts();
        let attempts = SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get);
        let dump = engine.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap();
        let after = super::super::super::bucket_dump_io::bucket_dump_manifest_io_counts();

        assert_eq!(SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get), attempts + 1);
        assert_eq!(dump.parent_manifest_id.as_deref(), Some(parent.manifest_id.as_str()));
        assert!(dump.created_unix_ms > parent.created_unix_ms);
        assert_eq!(after.owned_copy_bytes, before.owned_copy_bytes);
    }

    #[test]
    fn selected_string_completion_keeps_an_unselected_physical_owner_live() {
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, keys) = dirty_string_source(root.path());
        let peer = key_at(19, "physical-peer");
        {
            let _physical = super::super::super::value_once_in_test(false);
            assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: peer.clone(), value: vec![43; 64] },
            }).status.ok);
        }
        engine.create_bucket_dump_manifest_and_clear(1, [19], true).unwrap();
        let physical: Vec<_> = engine.live_block_slab_ids(1).into_iter()
            .filter(|id| !crate::wal_record::is_wal_resident(*id)).collect();
        assert!(!physical.is_empty(), "the peer must own actual physical storage");
        assert_eq!(block_in_wal::try_has_physical_registrations(&engine.block_store, 1), Some(false));
        let attempts = SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get);
        let report = engine.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap();
        assert_eq!(SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get), attempts + 1);
        assert_eq!(report.block_slab_ids, vec![super::super::super::HOT_BLOCK_SLAB_ID]);
        let plan = engine.storage_block_gc_dependency_plan(1, physical.clone(),
            Vec::<StorageBlockGcReplayCursor>::new(), Vec::<BucketDumpRaftSnapshotRef>::new(),
            None, None, 0);
        assert!(!plan.safe_to_reclaim);
        assert!(plan.reclaimable_block_slab_ids.is_empty());
        for id in physical {
            assert!(plan.dependency_blocks.iter().any(|block|
                block.block_slab_id == id && block.dependency == "live_block_ref"));
        }
        assert!(report.index_bytes.is_empty());
        assert!(engine.validate_bucket_dump_manifest(&report).is_err(),
            "a selected completing report must never become an installable image");
        drop(engine);
        let reopened = reopen_dirty_strings(root.path());
        assert_dirty_string_values(&reopened, &keys);
        let value = reopened.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringGet { key: peer } });
        assert!(value.status.ok, "{:?}", value.status);
        assert_eq!(value.response, CommandResponse::Bytes { value: Some(vec![43; 64]) });
    }

    #[test]
    fn selected_string_completion_does_not_clear_a_later_same_owner_write() {
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, keys) = dirty_string_source(root.path());
        let engine = Arc::new(engine);
        let copy = Arc::clone(&engine);
        let changed = keys[64].clone();
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) { BEFORE_DUMP_DIRTY_COMPLETION.with(|slot| { slot.borrow_mut().take(); }); }
        }
        let _reset = Reset;
        BEFORE_DUMP_DIRTY_COMPLETION.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
            assert!(copy.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: changed, value: vec![222; 64] },
            }).status.ok);
        })));
        let attempts = SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get);
        let report = engine.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap();
        assert_eq!(SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get), attempts + 1);
        assert!(report.wal_frames.is_empty(), "completing reports carry no export commitments");
        assert_eq!(engine.dirty_bucket_count(1), 1,
            "a record captured before the hook cannot clear its later write");
        let retry = engine.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap();
        assert!(retry.wal_frames.is_empty(), "completing reports carry no export commitments");
        assert_eq!(engine.dirty_bucket_count(1), 0);
        drop(engine);
        let reopened = reopen_dirty_strings(root.path());
        reopened.cache().invalidate_shard(1).unwrap();
        for (index, key) in keys.into_iter().enumerate() {
            let response = reopened.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringGet { key } });
            assert!(response.status.ok, "{:?}", response.status);
            let expected = if index == 64 { 222 } else { index as u8 };
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![expected; 64]) });
        }
    }

    #[test]
    fn selected_wal_rows_match_the_scoped_verifier_and_keep_sources_after_owner_drop() {
        let dir = tempfile::tempdir().unwrap();
        let (engine, keys) = resident_source(dir.path());
        let list = key_at(7, "logical-list");
        for command in [
            Command::HashSet { key: keys[1].clone(), field: "second-field".into(), value: vec![47; 64] },
            Command::SetAdd { key: key_at(7, "logical-set"), member: vec![0xff, 0, 7] },
            Command::ZSetAdd { key: key_at(7, "logical-zset"), member: vec![0, 0x80, 9], score: -7.5 },
            Command::ListPush { key: list.clone(), member: b"head".to_vec(), left: true },
            Command::ListPush { key: list, member: b"tail".to_vec(), left: false },
        ] {
            assert!(engine.execute(ExecuteRequest { shard_id: 1, command }).status.ok);
        }
        engine.write_ahead_log_store().flush(1).unwrap();
        engine.refresh_wal_retention_floor(1).unwrap();
        let selected = BTreeSet::from([7]);
        let owner = engine.shards.handle(1).unwrap();
        let capture = engine.capture_selected_dump_records_for_owner(&owner, &selected).unwrap();
        let anchor = capture.anchor;
        let retained_floor = capture.retention.floor().expect("real captured source floor");
        let snapshot = engine.capture_bucket_dump_checkpoint(1).unwrap().0;
        let entries = super::super::super::storage_bucket_internals::collect_live_block_entries(&snapshot);
        let kinds: BTreeSet<_> = entries.iter().filter(|entry| entry.filed_bucket() == Some(7)
            && crate::wal_record::is_wal_resident(entry.address.block_slab_id()))
            .map(|entry| entry.kind.as_str()).collect();
        assert_eq!(kinds, BTreeSet::from(["hash", "list", "set", "string", "zset"]));
        let full = engine.prepare_local_dump_wal_dependencies_scoped(
            1, anchor, &snapshot, &entries,
            super::super::super::dump_wal_dependencies::DumpWalSource::RecoveryCapture,
            Some(&selected),
        ).unwrap().verify().unwrap().expect("positive full-capture WAL denominator");
        let expected = full.commitments.clone();
        assert!(expected.len() >= 5, "each selected model must carry real frame evidence");
        drop(full);
        drop(entries);
        drop(snapshot);
        let before = engine.write_ahead_log_store().stats_without_rescan(1);
        let prepared = capture.prepare_wal(&engine).unwrap();
        let after = engine.write_ahead_log_store().stats_without_rescan(1);
        assert_eq!((after.reads, after.writes), (before.reads, before.writes));
        let store = engine.write_ahead_log_store().clone();
        drop(capture);
        drop(owner);
        drop(engine);
        store.clear_block_retention_floor(1);
        let held = store.gc_before_sequence_unchecked(1, anchor).unwrap();
        assert!(held.effective_retain_from_sequence <= retained_floor);
        let verified = prepared.verify().unwrap();
        assert_eq!(verified.commitments(), expected.as_slice());
        assert!(verified.floor().is_some_and(|floor| floor <= retained_floor));
        drop(verified);
        let released = store.gc_before_sequence_unchecked(1, anchor).unwrap();
        assert!(released.effective_retain_from_sequence > retained_floor,
            "the detached selected proof's last original-source lease must release");
    }

    #[test]
    fn dense_selected_wal_verification_reuses_the_open_extent_and_still_refuses_tampering() {
        use std::io::{Read, Seek, SeekFrom, Write};
        const COUNT: usize = 768;
        // A fixed large piece isolates repeated admission for one physical extent.
        // This is a reader work control, not a changed deployment default or timing.
        struct ResetPiece;
        impl Drop for ResetPiece {
            fn drop(&mut self) { crate::wal::set_wal_segment_bytes_for_test(None); }
        }
        let _piece = ResetPiece;
        crate::wal::set_wal_segment_bytes_for_test(Some(64 << 20));
        let dir = tempfile::tempdir().unwrap();
        let (engine, _) = resident_source(dir.path());
        let keys: Vec<_> = (0..COUNT).map(|index| key_at(7, &format!("dense-{index}"))).collect();
        for (index, key) in keys.iter().enumerate() {
            assert!(engine.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: key.clone(), value: vec![index as u8; 64] },
            }).status.ok);
        }
        engine.write_ahead_log_store().flush(1).unwrap();
        engine.refresh_wal_retention_floor(1).unwrap();
        let owner = engine.shards.handle(1).unwrap();
        let capture = engine.capture_selected_dump_records_for_owner(&owner, &BTreeSet::from([7])).unwrap();
        let prepared = capture.prepare_wal(&engine).unwrap();
        let before = crate::wal::frame_layout_captures_for_test();
        let verified = prepared.verify().unwrap();
        assert!(verified.commitments().len() >= COUNT, "every dense owner value needs a real carrier");
        assert_eq!(crate::wal::frame_layout_captures_for_test() - before, 1,
            "a single physical extent must not be reopened at each 256-frame boundary");
        drop(verified);

        let object = stable_block_object_id(1, "string", &keys[COUNT / 2]);
        let folded = block_in_wal::wal_resident_key(object, None);
        let log_id = owner.with_read(|state| state.unwrap().wal_resident_blocks[&folded].log_id);
        let prepared = capture.prepare_wal(&engine).unwrap();
        let index_sequence = engine.index_log_store.last_sequence_unflushed(1);
        let offset = engine.write_ahead_log_store().resolve_log_id(1, log_id).unwrap().unwrap();
        let mut file = std::fs::OpenOptions::new().read(true).write(true)
            .open(dir.path().join("indexes/wals/shard-1.wal.bin")).unwrap();
        file.seek(SeekFrom::Start(offset)).unwrap();
        let mut original = [0; 16];
        file.read_exact(&mut original).unwrap();
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&[0xff; 16]).unwrap();
        file.sync_all().unwrap();
        let refusal = prepared.verify().err().expect("each new verification must read actual frame bytes");
        assert_eq!(refusal.code, "slot_dump_invalid_wal_binding");
        assert_eq!(engine.index_log_store.last_sequence_unflushed(1), index_sequence);
        assert!(!owner.with_read(|state| state.unwrap().dirty_objects.is_empty()));
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&original).unwrap();
        file.sync_all().unwrap();
        drop(file);
        drop(capture);
        drop(owner);
        drop(engine);

        let reopened = TemporalEngine::with_local_dirs(
            16 << 20, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
        );
        assert!(reopened.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1, table_name: "selected-record".into(), shard_uri: "local://selected-record/1".into(),
            start_routing_bucket: 0, end_routing_bucket: 63, readonly: false,
            load_version: 1, local_node_id: Some(1),
        }).status.ok, "reopen must use the original routing range");
        for (index, key) in keys.into_iter().enumerate() {
            let got = reopened.execute(ExecuteRequest { shard_id: 1, command: Command::StringGet { key } });
            assert!(got.status.ok);
            assert_eq!(got.response, CommandResponse::Bytes { value: Some(vec![index as u8; 64]) });
        }
    }

    #[test]
    fn selected_wal_rows_refuse_a_later_frame_replacement_without_publishing() {
        use std::io::{Seek, SeekFrom, Write};
        let dir = tempfile::tempdir().unwrap();
        let (engine, keys) = resident_source(dir.path());
        let owner = engine.shards.handle(1).unwrap();
        let capture = engine.capture_selected_dump_records_for_owner(&owner, &BTreeSet::from([7])).unwrap();
        let object = stable_block_object_id(1, "string", &keys[0]);
        let folded = block_in_wal::wal_resident_key(object, None);
        let log_id = owner.with_read(|state| state.unwrap().wal_resident_blocks[&folded].log_id);
        let before = engine.write_ahead_log_store().stats_without_rescan(1).reads;
        let index_sequence = engine.index_log_store.last_sequence_unflushed(1);
        let prepared = capture.prepare_wal(&engine).unwrap();
        assert_eq!(engine.write_ahead_log_store().stats_without_rescan(1).reads, before);
        let offset = engine.write_ahead_log_store().resolve_log_id(1, log_id).unwrap().unwrap();
        let mut file = std::fs::OpenOptions::new().read(true).write(true)
            .open(dir.path().join("indexes/wals/shard-1.wal.bin")).unwrap();
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&[0xff; 16]).unwrap();
        file.sync_all().unwrap();
        drop(file);
        drop(capture);
        let error = prepared.verify().err().expect("selected preparation must not certify unread frames");
        assert_eq!(error.code, "slot_dump_invalid_wal_binding");
        assert_eq!(engine.index_log_store.last_sequence_unflushed(1), index_sequence);
        assert!(!engine.shards.with_handle_state(&owner, |state| state.unwrap().dirty_objects.is_empty()));
    }

    #[test]
    fn selected_listing_builds_one_owned_inversion_with_one_complete_cold_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let (engine, _) = source(dir.path());
        for index in 0..256 {
            assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: key_at(23, &format!("unrelated-{index}")), value: vec![3; 64] },
            }).status.ok);
        }
        for bucket in (0..64).filter(|bucket| *bucket != 7 && *bucket != 19) {
            assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: key_at(bucket, "dirty-peer"), value: vec![5; 64] },
            }).status.ok);
        }
        engine.shards.with_state_mut(1, |state| state.unwrap().bucket_index.ensure_bucket_owners());
        engine.shards.with_state(1, |state| {
            let state = state.unwrap();
            let selected = BTreeSet::from([7, 19]);
            assert_eq!(state.dirty_objects.bucket_counts().count(), 64,
                "the metadata-work control needs real unrelated dirty owners");
            let (((warm, warm_visits), warm_builds), dirty_counts) =
                super::super::super::state::measure_dirty_bucket_count_work_for_test(|| {
                    super::super::super::state::measure_block_identity_builds_for_test(|| {
                        super::super::super::state::measure_block_identity_visits_for_test(|| {
                            super::super::super::storage_reporting::capture_live_listing_for(state, &selected)
                        })
                    })
                });
            assert_eq!(dirty_counts, (selected.len(), 0),
                "selected metadata must probe selected owners without enumerating dirty peers");
            assert_eq!(warm_builds, 1);
            assert!((3..=8).contains(&warm_visits), "unselected objects were inverted: {warm_visits}");
            struct RestoreOwners;
            impl Drop for RestoreOwners {
                fn drop(&mut self) { super::super::super::state::disable_bucket_owners_for_test(false); }
            }
            let reset = RestoreOwners;
            super::super::super::state::disable_bucket_owners_for_test(true);
            let ((cold, cold_visits), cold_builds) = super::super::super::state::measure_block_identity_builds_for_test(|| {
                super::super::super::state::measure_block_identity_visits_for_test(|| {
                    super::super::super::storage_reporting::capture_live_listing_for(state, &selected)
                })
            });
            drop(reset);
            assert_eq!(cold_builds, 1, "a cold fallback must not invert the shard once per selected bucket");
            assert!(cold_visits >= 256, "missing real whole-inventory comparison denominator");
            let (mut warm, _) = warm.into_parts();
            let (mut cold, _) = cold.into_parts();
            let mut complete = super::super::super::storage_bucket_internals::collect_live_block_entries(state)
                .into_iter().filter(|entry| entry.filed_bucket().is_some_and(|bucket| selected.contains(&bucket)))
                .collect::<Vec<_>>();
            let key = |entry: &super::super::super::storage_bucket_internals::LiveBlockEntry| {
                (entry.filed_bucket(), entry.kind.as_str(), entry.object_key.clone(), live_block_key(&entry.address))
            };
            warm.sort_by_key(&key);
            cold.sort_by_key(&key);
            complete.sort_by_key(&key);
            assert_eq!(warm.len(), 3);
            assert_eq!(warm.len(), cold.len());
            assert_eq!(warm.len(), complete.len());
            for ((warm, cold), full) in warm.iter().zip(&cold).zip(&complete) {
                assert_eq!(key(warm), key(full));
                assert_eq!(key(cold), key(full));
                assert_eq!(warm.address, full.address);
                assert_eq!(cold.address, full.address);
                assert_eq!((warm.dirty, warm.deleted, warm.log_backed, &warm.element_name),
                    (full.dirty, full.deleted, full.log_backed, &full.element_name));
                assert_eq!((cold.dirty, cold.deleted, cold.log_backed, &cold.element_name),
                    (full.dirty, full.deleted, full.log_backed, &full.element_name));
            }
        });
    }

    #[test]
    fn retained_dump_joins_pending_physical_work_before_publishing_selected_rows() {
        for busy in [false, true] {
            retained_dump_joins_pending_physical_work(busy, false);
        }
    }

    #[test]
    fn retained_dump_cursor_failure_keeps_selected_work_for_exact_retry() {
        retained_dump_joins_pending_physical_work(false, true);
    }

    #[test]
    fn retained_dump_wal_failure_after_page_sync_keeps_selected_work_for_retry() {
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, keys) = dirty_string_source_with_background(root.path(), false);
        let store = engine.write_ahead_log_store().clone();
        assert!(engine.set_config(crate::control::SetConfigRequest {
            shard_id: 1,
            config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
        }).ok);
        let written = crate::wal::with_group_write_config_for_test(false, 1, || {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: keys[64].clone(), value: vec![231; 64] },
            })
        });
        assert!(written.status.ok, "{:?}", written.status);
        let anchor = store.stats_without_rescan(1).last_sequence;
        assert!(store.durable_sequence_for_test(1) < anchor);
        let pending_growth = store.undumped_len_since_dump(1);
        let pending_bytes = b"accepted physical prefix before selected WAL failure";
        let pending_address = engine.block_store.append_block_of_object_for_shard(
            1, pending_bytes, None, None, 0,
        ).unwrap();
        assert_eq!(super::super::super::block_in_wal::try_has_physical_registrations(&engine.block_store, 1), Some(false));
        let old_record = engine.index_log_store.latest_noted_bucket_record(1, 7);
        let attempts = SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get);
        let parked = std::rc::Rc::new(std::cell::RefCell::new(None));
        let fault = parked.clone();
        let log = store.clone();
        let result = engine.block_store.with_after_next_sync_for_test(move || {
            *fault.borrow_mut() = Some(crate::wal::dump_commit_request_tests::park_active_dump_wal_for_test(&log, 1));
        }, || {
            TemporalEngine::with_overlapping_block_sync_for_test(8_192, || {
                engine.create_bucket_dump_manifest_and_clear(1, [7], true)
            })
        });
        parked.borrow_mut().take().expect("the physical barrier did not complete").restore();
        let failure = match result {
            Err(status) => status,
            Ok(_) => panic!("an unavailable WAL must prevent selected Index publication"),
        };
        assert_eq!(failure.code, "slot_dump_failed");
        assert!(format!("{failure:?}").contains("wal barrier failed before dump publication"));
        assert_eq!(SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get), attempts + 1);
        assert_eq!(engine.index_log_store.latest_noted_bucket_record(1, 7), old_record);
        assert!(engine.dirty_bucket_count(1) > 0);
        assert!(store.durable_sequence_for_test(1) < anchor);
        assert_eq!(store.undumped_len_since_dump(1), pending_growth);
        let report = TemporalEngine::with_overlapping_block_sync_for_test(8_192, || {
            engine.create_bucket_dump_manifest_and_clear(1, [7], true)
        }).unwrap();
        assert_eq!(report.bucket_ids, vec![7]);
        assert!(report.index_bytes.is_empty() && report.wal_frames.is_empty());
        assert!(store.durable_sequence_for_test(1) >= anchor);
        assert_dirty_string_values(&engine, &keys);
        drop(store);
        drop(engine);
        let reopened = reopen_dirty_strings(root.path());
        assert_dirty_string_values(&reopened, &keys);
        assert_eq!(reopened.block_store.read(&pending_address).unwrap(), pending_bytes);
    }

    #[test]
    fn retained_dump_from_provider_callback_refuses_before_publication_and_retries() {
        #[derive(Debug)]
        struct EmptyProvider;
        impl crate::block_store::SharedSlabSource for EmptyProvider {
            fn fetch_slab(&self, _: u64) -> Result<Option<Vec<u8>>, crate::block_store::BlockStoreError> {
                Ok(None)
            }
        }
        struct ReentrantDump {
            engine: TemporalEngine,
            entered: std::sync::mpsc::Sender<()>,
            completed: std::sync::mpsc::Sender<(Result<BucketDumpManifest, Status>, usize)>,
        }
        impl std::fmt::Debug for ReentrantDump {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("ReentrantDump")
            }
        }
        impl crate::block_store::SharedSlabSource for ReentrantDump {
            fn fetch_slab(&self, _: u64) -> Result<Option<Vec<u8>>, crate::block_store::BlockStoreError> {
                self.entered.send(()).unwrap();
                let attempts = SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get);
                let result = TemporalEngine::with_overlapping_block_sync_for_test(8_192, || {
                    self.engine.create_bucket_dump_manifest_and_clear(1, [7], true)
                });
                let admitted = SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get) - attempts;
                self.completed.send((result, admitted)).unwrap();
                Ok(None)
            }
        }
        struct DetachProvider<'a>(&'a crate::block_store::BlockStore);
        impl Drop for DetachProvider<'_> {
            fn drop(&mut self) {
                self.0.attach_shared_slab_source(Arc::new(EmptyProvider));
            }
        }
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, keys) = dirty_string_source(root.path());
        let old_record = engine.index_log_store.latest_noted_bucket_record(1, 7);
        let (entered, callback_entered) = std::sync::mpsc::channel();
        let (completed, callback_completed) = std::sync::mpsc::channel();
        engine.block_store.attach_shared_slab_source(Arc::new(ReentrantDump {
            engine: engine.clone(), entered, completed,
        }));
        let detach = DetachProvider(&engine.block_store);
        let store = engine.block_store.clone();
        let worker = std::thread::spawn(move || store.ensure_slab_present(50_000));
        let entered = callback_entered.recv_timeout(std::time::Duration::from_secs(5));
        let completed = callback_completed.recv_timeout(std::time::Duration::from_secs(5));
        // Break the provider/engine ownership cycle before any assertion or worker join.
        drop(detach);
        entered.expect("fixture must execute the provider callback");
        let (result, admitted) = completed.expect("callback Dump tried to wait for its own storage path");
        worker.join().unwrap().unwrap();
        assert_eq!(admitted, 1);
        let failure = match result {
            Err(status) => status,
            Ok(_) => panic!("provider callback must not publish a selected Dump"),
        };
        assert_eq!(failure.code, "slot_dump_failed");
        assert!(format!("{failure:?}").contains("legacy cursor access from a lazy provider callback"));
        assert_eq!(engine.index_log_store.latest_noted_bucket_record(1, 7), old_record);
        assert!(engine.dirty_bucket_count(1) > 0);
        let permit = super::super::DumpBlockSyncPermit::try_acquire(&engine).unwrap();
        drop(permit);
        let report = TemporalEngine::with_overlapping_block_sync_for_test(8_192, || {
            engine.create_bucket_dump_manifest_and_clear(1, [7], true)
        }).unwrap();
        assert!(report.index_bytes.is_empty() && report.wal_frames.is_empty());
        assert_dirty_string_values(&engine, &keys);
        drop(engine);
        let reopened = reopen_dirty_strings(root.path());
        assert_dirty_string_values(&reopened, &keys);
    }

    fn retained_dump_joins_pending_physical_work(busy: bool, fail_cursor: bool) {
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, keys) = dirty_string_source_with_background(root.path(), !fail_cursor);
        engine.write_ahead_log_store().flush(1).unwrap();
        engine.refresh_wal_retention_floor(1).unwrap();
        let pending_wal = if fail_cursor {
            assert!(engine.set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
            }).ok);
            let written = crate::wal::with_group_write_config_for_test(false, 1, || {
                engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet { key: keys[64].clone(), value: vec![231; 64] },
                })
            });
            assert!(written.status.ok, "{:?}", written.status);
            let store = engine.write_ahead_log_store();
            let anchor = store.stats_without_rescan(1).last_sequence;
            assert!(!store.background_flush_started_for_test());
            assert!(store.durable_sequence_for_test(1) < anchor);
            Some((anchor, store.undumped_len_since_dump(1)))
        } else {
            None
        };
        // Preserve retained-only eligibility: a logical physical registration would
        // deliberately reject this capture. The writer can still have a deferred append.
        let pending_bytes = b"accepted physical prefix before selected dump";
        let pending_address = engine.block_store.append_block_of_object_for_shard(
            1, pending_bytes, None, None, 0,
        ).unwrap();
        assert!(!crate::wal_record::is_wal_resident(pending_address.block_slab_id()));
        assert_eq!(super::super::super::block_in_wal::try_has_physical_registrations(&engine.block_store, 1), Some(false));
        assert!(engine.block_store.writer_slab_for_shard(1).unwrap().is_some());
        let old_selected_record = engine.index_log_store.latest_noted_bucket_record(1, 7);
        let before_selected_record = old_selected_record.clone();
        let attempts = SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get);
        let existing = busy.then(|| super::super::DumpBlockSyncPermit::try_acquire(&engine).unwrap());
        let observed = std::rc::Rc::new(std::cell::Cell::new(false));
        let entered = observed.clone();
        let before_publication = engine.clone();
        // Obstruct the actual owned cursor destination, not an unrelated metadata path.
        let cursor = root.path().join("blocks").join(format!("slab_writer_{:020}", 1_u64));
        let saved_cursor = root.path().join("saved-owned-cursor");
        if fail_cursor {
            assert!(cursor.is_file());
            std::fs::rename(&cursor, &saved_cursor).unwrap();
            std::fs::create_dir(&cursor).unwrap();
        }
        let result = engine.block_store.with_during_next_sync_for_test(move || {
            assert_eq!(before_publication.index_log_store.latest_noted_bucket_record(1, 7),
                before_selected_record, "the selected Index record preceded its physical barrier");
            assert!(before_publication.dirty_bucket_count(1) > 0);
            entered.set(true);
        }, || {
            TemporalEngine::with_overlapping_block_sync_for_test(8_192, || {
                engine.create_bucket_dump_manifest_and_clear(1, [7], true)
            })
        });
        assert!(observed.get(), "the physical writer must have actual pending sync work");
        let report = if fail_cursor {
            let failure = match result {
                Err(status) => status,
                Ok(_) => panic!("a failed owned cursor must prevent Index publication"),
            };
            assert_eq!(failure.code, "slot_dump_failed");
            assert!(format!("{failure:?}").contains("block durability barrier failed before dump publication"));
            assert!(super::super::take_last_dump_phases().iter()
                .any(|(phase, _)| phase == "wal_flush"));
            assert_eq!(engine.index_log_store.latest_noted_bucket_record(1, 7), old_selected_record);
            assert!(engine.dirty_bucket_count(1) > 0);
            let (anchor, growth) = pending_wal.expect("the failed page recipient must have a pending WAL cut");
            let store = engine.write_ahead_log_store();
            assert!(!store.background_flush_started_for_test());
            assert!(store.durable_sequence_for_test(1) >= anchor,
                "a failed page recipient must still join the captured WAL recipient");
            assert_eq!(store.undumped_len_since_dump(1), growth,
                "failed page durability must not earn Dump growth credit");
            std::fs::remove_dir(&cursor).unwrap();
            std::fs::rename(&saved_cursor, &cursor).unwrap();
            TemporalEngine::with_overlapping_block_sync_for_test(8_192, || {
                engine.create_bucket_dump_manifest_and_clear(1, [7], true)
            }).unwrap()
        } else {
            result.unwrap()
        };
        let expected_attempts = attempts + if fail_cursor { 2 } else { 1 };
        assert_eq!(SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get), expected_attempts);
        assert_eq!(report.bucket_ids, vec![7]);
        assert!(report.index_bytes.is_empty() && report.wal_frames.is_empty());
        let expected_phase = if busy { "block_store_sync_durable" } else { "cursor_only_overlapping_sync" };
        assert!(super::super::take_last_dump_phases().iter()
            .any(|(phase, _)| phase == expected_phase));
        assert_dirty_string_values(&engine, &keys);
        drop(existing);
        drop(engine);
        let reopened = reopen_dirty_strings(root.path());
        assert_dirty_string_values(&reopened, &keys);
        assert_eq!(reopened.block_store.read(&pending_address).unwrap(), pending_bytes);
    }

    #[test]
    fn completing_records_keep_frame_validation_without_export_digests() {
        let _placement = super::super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, keys) = dirty_string_source(root.path());
        let reads = engine.wal_store.stats_without_rescan(1).reads;
        super::super::super::dump_wal_dependencies::take_frame_digests_made();
        let report = engine.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap();
        assert_eq!(engine.wal_store.stats_without_rescan(1).reads - reads, 1);
        assert_eq!(super::super::super::dump_wal_dependencies::take_frame_digests_made(), 0);
        assert!(report.wal_frames.is_empty() && report.index_bytes.is_empty());
        assert_eq!(engine.validate_bucket_dump_manifest(&report).unwrap_err().code,
            "slot_dump_partial_manifest");
        assert!(engine.index_log_store.latest_noted_bucket_record(1, 7).is_some());
        assert_eq!(engine.dirty_bucket_count(1), 0);
        assert_dirty_string_values(&engine, &keys);
        drop(engine);
        let reopened = reopen_dirty_strings(root.path());
        assert_dirty_string_values(&reopened, &keys);
    }


    #[test]
    fn selected_record_bindings_check_mixed_models_without_export_hashes() {
        let dir = tempfile::tempdir().unwrap();
        let (engine, _) = resident_source(dir.path());
        let owner = engine.shards.handle(1).unwrap();
        let capture = engine.capture_selected_dump_records_for_owner(&owner, &BTreeSet::from([7])).unwrap();
        assert!(capture.records.iter().flat_map(|record| &record.items)
            .any(|item| item.model_id == "hash"));
        assert!(capture.records.iter().flat_map(|record| &record.items)
            .any(|item| item.model_id == "string"));
        super::super::super::dump_wal_dependencies::take_frame_digests_made();
        let full = capture.prepare_wal(&engine).unwrap().verify().unwrap();
        let expected = full.commitments().len();
        assert!(expected >= 2, "both real model carriers must be present");
        assert_eq!(super::super::super::dump_wal_dependencies::take_frame_digests_made(), expected);
        let floor = full.floor();
        drop(full);
        let before = engine.index_log_store.last_sequence_unflushed(1);
        let records = capture.prepare_wal(&engine).unwrap().verify_record_bindings().unwrap();
        assert_eq!(records.verified_frames(), expected);
        assert_eq!(records.floor(), floor);
        assert_eq!(super::super::super::dump_wal_dependencies::take_frame_digests_made(), 0);
        assert_eq!(engine.index_log_store.last_sequence_unflushed(1), before,
            "verification alone grants no publication");
    }

}
