// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! LocalRaftWal WAL persistence/recovery methods, split from raft.rs.
use super::*;

/// The container byte in front of a segment runtime state: a protobuf message follows.
///
/// THE ONLY PLACE THAT DECIDES. A file that does not open with it -- the JSON this file used to
/// hold, a torn write, anything else -- is not read as a state at all.
const SEGMENT_RUNTIME_STATE_CONTAINER_PROTOBUF: u8 = 0x01;

fn encode_segment_runtime_state(state: &RaftWalSegmentRuntimeState) -> Vec<u8> {
    let proto = crate::sdk::v1::DurableRaftWalSegmentRuntimeState {
        released_segment_count: state.released_segment_count,
        last_fsync_elapsed_ms: state.last_fsync_elapsed_ms,
        slow_fsync_backpressure_observed: state.slow_fsync_backpressure_observed,
    };
    let mut out = Vec::with_capacity(1 + prost::Message::encoded_len(&proto));
    out.push(SEGMENT_RUNTIME_STATE_CONTAINER_PROTOBUF);
    prost::Message::encode(&proto, &mut out).expect("a Vec sink cannot run out of room");
    out
}

fn decode_segment_runtime_state(bytes: &[u8]) -> Option<RaftWalSegmentRuntimeState> {
    match bytes.split_first() {
        Some((&SEGMENT_RUNTIME_STATE_CONTAINER_PROTOBUF, body)) => {
            let proto =
                <crate::sdk::v1::DurableRaftWalSegmentRuntimeState as prost::Message>::decode(body)
                    .ok()?;
            Some(RaftWalSegmentRuntimeState {
                released_segment_count: proto.released_segment_count,
                last_fsync_elapsed_ms: proto.last_fsync_elapsed_ms,
                slow_fsync_backpressure_observed: proto.slow_fsync_backpressure_observed,
            })
        }
        _ => None,
    }
}

/// An append whose bytes are in the file but whose durability barrier has not been taken.
///
/// Writing and flushing are separated so a caller can hold a lock across the write -- record
/// order matters, since each record carries the log and an older one landing after a newer one
/// would regress it on recovery -- and then release that lock before the barrier, which is both
/// the expensive part and the part that concurrent writers can share.
#[must_use = "a staged append must be finished before use"]
pub struct StagedWalAppend {
    owner: Arc<Mutex<NodeWalOwner>>,
    incarnation: Arc<()>,
    active_segment_id: u64,
    gate: Arc<crate::flush_gate::FlushGate>,
    ticket: crate::flush_gate::FlushTicket,
    file: fs::File,
    shard_id: ShardId,
    node_id: RaftNodeId,
    min_keep_segments: usize,
    slow_fsync_threshold_ms: u64,
    wal_sync: bool,
    /// Whether this append wrote a base whose snapshot boundary ADVANCED -- the one kind of
    /// record that supersedes on-disk history. Its barrier makes earlier segments prunable.
    compacting_base: bool,
}

#[derive(Debug)]
pub(super) struct WalFingerprint {
    value: u64,
    gate: Arc<crate::flush_gate::FlushGate>,
    ticket: crate::flush_gate::FlushTicket,
}

impl WalFingerprint {
    pub(super) fn covers(&self, value: u64) -> bool {
        self.value == value && self.gate.covers(self.ticket)
    }
}

impl StagedWalAppend {
    pub(super) fn fingerprint(&self, value: u64) -> WalFingerprint {
        WalFingerprint {
            value,
            gate: Arc::clone(&self.gate),
            ticket: self.ticket,
        }
    }
}

impl LocalRaftWal {
    fn node_cursor_owner(&self, shard_id: ShardId, node_id: RaftNodeId) -> Arc<Mutex<NodeWalOwner>> {
        self.cursors.lock().expect("raft wal cursor registry poisoned")
            .entry((shard_id, node_id)).or_default().clone()
    }

    fn cached_node_cursor_owner(&self, shard_id: ShardId, node_id: RaftNodeId) -> Option<Arc<Mutex<NodeWalOwner>>> {
        self.cursors.lock().expect("raft wal cursor registry poisoned")
            .get(&(shard_id, node_id)).cloned()
    }

    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            cursors: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub fn persist_node(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        record: &RaftWalRecord,
    ) -> io::Result<()> {
        self.append_node_record(shard_id, node_id, record)
    }

    pub fn append_node_record(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        record: &RaftWalRecord,
    ) -> io::Result<()> {
        let path = self.node_path(shard_id, node_id);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let recovery = self.recover_node(shard_id, node_id)?;
        let envelope = RaftWalEnvelope {
            sequence: recovery.valid_records as u64 + 1,
            record: record.clone(),
            // The single-file (non-segmented) path always writes full records.
            delta: None,
        };
        let mut file = OpenOptions::new().create(true).append(true).open(&path)?;
        file.write_all(&wal_proto::encode_record_line(&envelope)?)?;
        crate::durability_metrics::record_barrier("raft_wal_append_unsegmented");
        file.sync_data()?;
        Ok(())
    }

    pub fn persist_node_with_retention(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        record: &RaftWalRecord,
        keep_last: usize,
    ) -> io::Result<()> {
        self.append_node_record(shard_id, node_id, record)?;
        self.compact_node_records(shard_id, node_id, keep_last)
    }

    /// The file a snapshot's state image lives in, named by the snapshot's boundary index.
    fn image_path(&self, shard_id: ShardId, node_id: RaftNodeId, index: u64) -> PathBuf {
        self.node_segment_dir(shard_id, node_id)
            .join(format!("image-{index:020}.bin"))
    }

    /// Move a record's in-memory image into its own durable file, returning a record that
    /// references it. The file is fsynced BEFORE any record naming it can be written, so a
    /// record that says "my image is in a file" is never durable ahead of the file itself.
    /// Older image files are pruned: recovery folds records forward, so only the newest
    /// snapshot's image is ever read back.
    fn externalize_state_image(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        record: &RaftWalRecord,
    ) -> io::Result<Option<RaftWalRecord>> {
        let Some(snapshot) = &record.installed_snapshot else {
            return Ok(None);
        };
        let Some(image) = &snapshot.state_image else {
            return Ok(None);
        };
        let index = snapshot.last_included_index;
        let path = self.image_path(shard_id, node_id, index);
        if !path.exists() {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
            let message = crate::sdk::v1::WalStateImage {
                index: image.index_bytes.clone(),
                next_block_id: image.next_block_id,
                start_routing_bucket: image
                    .routing_range
                    .map(|range| range.start_routing_bucket),
                end_routing_bucket: image
                    .routing_range
                    .map(|range| range.end_routing_bucket),
                slabs: image
                    .slabs
                    .iter()
                    .map(|slab| crate::sdk::v1::WalStateImageSlab {
                        block_slab_id: slab.block_slab_id,
                        slab: slab.bytes.clone(),
                        owner_shard_id: slab.owner_shard_id,
                    })
                    .collect(),
                log_tail: image.log_tail.clone(),
            };
            let bytes = compress_state_image(prost::Message::encode_to_vec(&message));
            let tmp = path.with_extension("tmp");
            {
                let mut file = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&tmp)?;
                // Binary frame: the payload here is compressed bytes, and a text frame
                // would let one ending in 0x0A be mistaken for its own terminator.
                file.write_all(&crate::log_framing::encode_frame(&bytes))?;
                file.sync_data()?;
            }
            fs::rename(&tmp, &path)?;
            // Prune superseded images: recovery only ever reattaches the newest.
            if let Ok(entries) = fs::read_dir(self.node_segment_dir(shard_id, node_id)) {
                for entry in entries.flatten() {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    if let Some(stem) = name.strip_prefix("image-").and_then(|rest| {
                        rest.strip_suffix(".bin")
                    }) {
                        if stem.parse::<u64>().map(|old| old < index).unwrap_or(false) {
                            let _ = fs::remove_file(entry.path());
                        }
                    }
                }
            }
        }
        let mut externalized = record.clone();
        if let Some(snapshot) = externalized.installed_snapshot.as_mut() {
            snapshot.state_image = None;
            snapshot.state_image_externalized = true;
        }
        Ok(Some(externalized))
    }

    /// Reattach an externalized image to a recovered record. A record that references a file
    /// which does not exist is COMMITTED corruption -- the file is made durable before any
    /// record naming it, so a torn tail cannot produce this.
    fn reattach_state_image(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        record: &mut RaftWalRecord,
    ) -> io::Result<()> {
        let Some(snapshot) = record.installed_snapshot.as_mut() else {
            return Ok(());
        };
        if !snapshot.state_image_externalized || snapshot.state_image.is_some() {
            return Ok(());
        }
        let path = self.image_path(shard_id, node_id, snapshot.last_included_index);
        let raw = fs::read(&path).map_err(|err| {
            io::Error::other(format!(
                "snapshot image file missing for index {}: {err}",
                snapshot.last_included_index
            ))
        })?;
        // No newline stripping here: `decode_line` strips one itself for a text record, and
        // doing it first would take a real byte off a binary payload that ends in 0x0A.
        let payload = crate::log_framing::decode_line(&raw).map_err(io::Error::other)?;
        let payload = decompress_state_image(payload)?;
        let message = <crate::sdk::v1::WalStateImage as prost::Message>::decode(payload.as_ref())
            .map_err(io::Error::other)?;
        // BOTH ENDS OR NEITHER. A half-carried range is not a range, and treating one
        // present bound as a usable answer would put the other back to a default nobody chose.
        let routing_range = match (message.start_routing_bucket, message.end_routing_bucket) {
            (Some(start_routing_bucket), Some(end_routing_bucket)) => {
                Some(crate::engine::routing_range_stamp::RoutingRangeStamp {
                    start_routing_bucket,
                    end_routing_bucket,
                })
            }
            _ => None,
        };
        snapshot.state_image = Some(RaftSnapshotStateImage {
            index_bytes: message.index,
            next_block_id: message.next_block_id,
            routing_range,
            slabs: message
                .slabs
                .into_iter()
                .map(|slab| RaftSnapshotStateImageSlab {
                    block_slab_id: slab.block_slab_id,
                    bytes: slab.slab,
                    owner_shard_id: slab.owner_shard_id,
                })
                .collect(),
            log_tail: message.log_tail,
        });
        snapshot.state_image_externalized = false;
        Ok(())
    }

    pub fn persist_node_segmented(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        record: &RaftWalRecord,
        max_segment_bytes: u64,
        min_keep_segments: usize,
    ) -> io::Result<RaftWalSegmentReport> {
        self.persist_node_segmented_with_fsync_threshold(
            shard_id,
            node_id,
            record,
            max_segment_bytes,
            min_keep_segments,
            u64::MAX,
        )
    }

    /// Write a record's bytes without taking its barrier. See `finish_staged`.
    pub fn stage_node_segmented(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        record: &RaftWalRecord,
        max_segment_bytes: u64,
        min_keep_segments: usize,
    ) -> io::Result<StagedWalAppend> {
        self.stage_node_segmented_with_fsync_threshold(
            shard_id,
            node_id,
            record,
            max_segment_bytes,
            min_keep_segments,
            u64::MAX,
        )
    }

    /// Stage with an explicit durability mode. Unsynced appends still finish in order.
    pub fn stage_node_segmented_with_sync(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        record: &RaftWalRecord,
        max_segment_bytes: u64,
        min_keep_segments: usize,
        wal_sync: bool,
    ) -> io::Result<StagedWalAppend> {
        self.stage_node_segmented_with_options(
            shard_id,
            node_id,
            record,
            &record.entries,
            max_segment_bytes,
            min_keep_segments,
            u64::MAX,
            wal_sync,
        )
    }

    pub(super) fn stage_node_segmented_with_log(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        metadata: &RaftWalRecord,
        entries: &[RaftLogEntry],
        config: &RaftConfig,
    ) -> io::Result<StagedWalAppend> {
        debug_assert!(metadata.entries.is_empty());
        self.stage_node_segmented_with_options(
            shard_id,
            node_id,
            metadata,
            entries,
            config.max_segment_bytes,
            config.min_keep_segment_num as usize,
            u64::MAX,
            config.wal_sync,
        )
    }

    /// Append a record and make it durable before returning.
    pub fn persist_node_segmented_with_fsync_threshold(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        record: &RaftWalRecord,
        max_segment_bytes: u64,
        min_keep_segments: usize,
        slow_fsync_threshold_ms: u64,
    ) -> io::Result<RaftWalSegmentReport> {
        let staged = self.stage_node_segmented_with_fsync_threshold(
            shard_id,
            node_id,
            record,
            max_segment_bytes,
            min_keep_segments,
            slow_fsync_threshold_ms,
        )?;
        self.finish_staged(staged)
    }

    /// Write a record's bytes WITHOUT taking its durability barrier.
    ///
    /// The returned handle owes a barrier: nothing here is durable until `finish_staged` takes
    /// it. Callers that must order their writes against each other hold their lock across this
    /// call and release it before finishing, so the barriers coalesce while the writes stay in
    /// order.
    pub fn stage_node_segmented_with_fsync_threshold(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        record: &RaftWalRecord,
        max_segment_bytes: u64,
        min_keep_segments: usize,
        slow_fsync_threshold_ms: u64,
    ) -> io::Result<StagedWalAppend> {
        self.stage_node_segmented_with_options(
            shard_id,
            node_id,
            record,
            &record.entries,
            max_segment_bytes,
            min_keep_segments,
            slow_fsync_threshold_ms,
            true,
        )
    }

    fn stage_node_segmented_with_options(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        record: &RaftWalRecord,
        entries: &[RaftLogEntry],
        max_segment_bytes: u64,
        min_keep_segments: usize,
        slow_fsync_threshold_ms: u64,
        wal_sync: bool,
    ) -> io::Result<StagedWalAppend> {
        // A state image is written once, to its own file, before any record that references it;
        // the record then carries the reference. Embedding it re-serialized the whole image into
        // every subsequent record.
        let owner = self.node_cursor_owner(shard_id, node_id);
        let mut state = owner.lock().expect("raft wal node cursor poisoned");
        #[cfg(test)]
        node_cursor_tests::after_owner_lock();
        let externalized = self.externalize_state_image(shard_id, node_id, record)?;
        let record = externalized.as_ref().unwrap_or(record);
        let marker_index = record
            .installed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.last_included_index);
        let max_segment_bytes = max_segment_bytes.max(1);
        let min_keep_segments = min_keep_segments.max(1);
        let segment_dir = self.node_segment_dir(shard_id, node_id);
        fs::create_dir_all(&segment_dir)?;

        // O(1) append: use an in-memory cursor for the next sequence number and
        // active-segment offset instead of re-parsing the whole node log on every
        // append. The cursor is seeded ONCE from a disk scan (which also truncates a
        // corrupt tail exactly like the legacy first-append path) and then updated
        // incrementally. On-disk format, filenames, and the sequence values written
        // are byte-for-byte identical to the previous full-scan implementation.
        if state.cursor.is_none() {
            state.cursor = Some(self.seed_node_cursor(shard_id, node_id)?);
        }
        let incarnation = state.incarnation.clone();
        let cursor = state.cursor.as_mut().expect("cursor seeded above");

        let sequence = cursor.next_sequence;

        // The record Raft hands us always carries the node's WHOLE log. Writing that on
        // every append makes each append cost O(log length) and the WAL O(n^2) overall,
        // which shows up as write latency that climbs with the log. Write the entries
        // that are actually new instead, and re-base with a full record only when a
        // delta could not be folded back (start of a segment, or the log moved under us).
        let log_first_index = entries
            .first()
            .map(|entry| entry.index)
            .unwrap_or_default();
        let log_last_index = entries
            .last()
            .map(|entry| entry.index)
            .unwrap_or_default();
        let log_last_term = entries
            .last()
            .map(|entry| entry.term)
            .unwrap_or_default();
        // Check the previously persisted tail at its original position. A filled
        // hole shifts it, and compaction moves the first index. Either needs a base
        // record so replay does not lose changes below the old tail.
        let tail_start = cursor.persisted_entry_count;
        let delta_safe = cursor.has_base
            && tail_start > 0
            && cursor.persisted_first_index == log_first_index
            && entries.get(tail_start - 1).is_some_and(|entry| {
                entry.index == cursor.persisted_last_index
                    && entry.term == cursor.persisted_last_term
            });

        let encode = |as_delta: bool| -> io::Result<Vec<u8>> {
            let envelope = if as_delta {
                let from_index = cursor.persisted_last_index;
                let delta_record = RaftWalRecord {
                    hard_state: record.hard_state.clone(),
                    membership: record.membership.clone(),
                    replica_role: record.replica_role,
                    joint_membership: record.joint_membership.clone(),
                    latest_external_snapshot_ref: record.latest_external_snapshot_ref.clone(),
                    // An unchanged marker folds forward from the base, exactly as entries do.
                    installed_snapshot: if record
                        .installed_snapshot
                        .as_ref()
                        .map(|snapshot| snapshot.last_included_index)
                        == cursor.persisted_marker_index
                        && cursor.persisted_marker_index.is_some()
                    {
                        None
                    } else {
                        record.installed_snapshot.clone()
                    },
                    apply_snapshot_fence: record.apply_snapshot_fence.clone(),
                    storage_apply_fence: record.storage_apply_fence.clone(),
                    // Telemetry counters are not durability-relevant (the fingerprint zeroes
                    // them), and they were more than half the bytes of every record. Recovery
                    // keeps whatever the base record carried.
                    pipeline_state: RaftPeerPipelineRuntimeState::default(),
                    read_safety_state: RaftReadSafetyRuntimeState::default(),
                    membership_evidence: record.membership_evidence.clone(),
                    entries: entries[tail_start..].to_vec(),
                };
                RaftWalEnvelope {
                    sequence,
                    record: delta_record,
                    delta: Some(RaftWalEntryDelta {
                        from_index,
                        log_first_index,
                        log_last_index,
                    }),
                }
            } else {
                let mut base = record.clone();
                if base.entries.is_empty() {
                    base.entries = entries.to_vec();
                }
                RaftWalEnvelope {
                    sequence,
                    record: base,
                    delta: None,
                }
            };
            wal_proto::encode_record_line(&envelope)
        };

        let mut wrote_base = !delta_safe;
        let mut encoded = encode(delta_safe)?;

        let mut active_segment_id = cursor
            .segments
            .last()
            .map(|segment| segment.segment_id)
            .unwrap_or(1);
        let active_len = cursor
            .segments
            .last()
            .map(|segment| segment.bytes)
            .unwrap_or_default();
        // Every segment opens with a full base record so pruning can keep deltas recoverable.
        // Give an oversized base one segment's worth of append space. Rotating at the base's
        // own size would rewrite the entire retained log on every subsequent delta.
        let rotate_threshold = if cursor.base_bytes >= max_segment_bytes {
            cursor.base_bytes.saturating_add(max_segment_bytes)
        } else {
            max_segment_bytes
        };
        // Size-based rotation as before -- plus: a COMPACTING base opens a segment. When the
        // snapshot boundary advanced, the base supersedes the history in the current segment,
        // and only at a segment boundary can pruning reclaim it. Ordinary re-bases (an empty
        // log, a conflict) stay in-segment: rotating on every one turned each read-index
        // persist into file churn and erased the record trail the legacy contract promises.
        let marker_advanced =
            marker_index.is_some() && marker_index != cursor.persisted_marker_index;
        let rotate = (active_len > 0 && active_len + encoded.len() as u64 > rotate_threshold)
            || (wrote_base && marker_advanced && active_len > 0);
        if rotate {
            active_segment_id += 1;
            if !wrote_base {
                // Opening a new segment: it must start self-sufficient.
                encoded = encode(false)?;
                wrote_base = true;
            }
        }
        let active_path = self.node_segment_path(shard_id, node_id, active_segment_id);

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&active_path)?;
        file.write_all(&encoded)?;
        // The bytes are in the file now, so claim a barrier -- but do not take it here. Taking it
        // under the cursor lock is what kept barriers-per-write pinned at 1.0 however many
        // writers there were: each queued for the lock and then paid for an fsync that would have
        // covered all of them. The barrier is taken below, once the lock is released.
        if rotate {
            cursor.active_flush_gate = Arc::default();
            cursor.active_unsynced_gate = Arc::default();
        }
        let gate = if wal_sync { &cursor.active_flush_gate } else { &cursor.active_unsynced_gate }.clone();
        let ticket = gate.register_write();

        // Update the in-memory segment metadata to mirror what a fresh on-disk scan
        // (`node_segments` -> `inspect_segment_sequences`) would report.
        if rotate || cursor.segments.is_empty() {
            cursor.segments.push(RaftWalSegmentInfo {
                segment_id: active_segment_id,
                path: active_path.to_string_lossy().into_owned(),
                bytes: 0,
                record_count: 0,
                first_sequence: 0,
                last_sequence: 0,
                first_log_index: 0,
                last_log_index: 0,
            });
        }
        let record_first_log_index = entries.first()
            .map_or(record.hard_state.commit_index, |entry| entry.index);
        let record_last_log_index = entries.last()
            .map_or(record.hard_state.commit_index, |entry| entry.index);
        {
            let active = cursor
                .segments
                .last_mut()
                .expect("active segment present after push");
            active.bytes += encoded.len() as u64;
            active.record_count = active.record_count.saturating_add(1);
            if active.first_sequence == 0 {
                active.first_sequence = sequence;
            }
            active.last_sequence = sequence;
            if active.first_log_index == 0
                || (record_first_log_index > 0 && record_first_log_index < active.first_log_index)
            {
                active.first_log_index = record_first_log_index;
            }
            active.last_log_index = active.last_log_index.max(record_last_log_index);
        }
        // One more record has been appended; the configured barrier runs in `finish_staged`.
        cursor.next_sequence = cursor.next_sequence.saturating_add(1);
        if wrote_base {
            cursor.base_bytes = encoded.len() as u64;
            cursor.has_base = true;
        }
        cursor.persisted_first_index = log_first_index;
        cursor.persisted_last_index = log_last_index;
        cursor.persisted_last_term = log_last_term;
        cursor.persisted_entry_count = entries.len();
        cursor.persisted_marker_index = record
            .installed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.last_included_index)
            .or(cursor.persisted_marker_index);

        // Everything the cursor must record about this append is in place, so the lock can go
        // before the expensive part. Writers blocked behind it now proceed and register against
        // the same gate, and one barrier covers all of them.
        drop(state);
        Ok(StagedWalAppend {
            owner,
            incarnation,
            active_segment_id,
            gate,
            ticket,
            file,
            shard_id,
            node_id,
            min_keep_segments,
            slow_fsync_threshold_ms,
            wal_sync,
            compacting_base: wrote_base && marker_advanced,
        })
    }

    /// Take (or ride) the barrier a staged append owes, then prune and report.
    ///
    /// Pruning happens strictly after the barrier: dropping an old segment before the new record
    /// is durable would trade a retention rule for a hole in the log.
    pub fn finish_staged(&self, staged: StagedWalAppend) -> io::Result<RaftWalSegmentReport> {
        let StagedWalAppend {
            owner,
            incarnation,
            active_segment_id,
            gate,
            ticket,
            file,
            shard_id,
            node_id,
            min_keep_segments,
            slow_fsync_threshold_ms,
            wal_sync,
            compacting_base,
        } = staged;
        if !self.cached_node_cursor_owner(shard_id, node_id)
            .is_some_and(|registered| Arc::ptr_eq(&registered, &owner))
        {
            return Err(io::Error::new(io::ErrorKind::InvalidInput,
                "staged WAL append belongs to a different cursor registry"));
        }
        let last_fsync_elapsed_ms = gate.await_durable(ticket, || {
            if wal_sync {
                #[cfg(test)]
                node_cursor_tests::before_barrier()?;
                crate::durability_metrics::record_barrier("raft_wal_append");
                file.sync_data()
            } else {
                Ok(())
            }
        })?;
        let mut retired_segments = Vec::new();
        let mut state = owner.lock().expect("raft wal node cursor poisoned");
        if !Arc::ptr_eq(&incarnation, &state.incarnation) || state.cursor.is_none() {
            // Recovery superseded this append's bookkeeping; its completed barrier must not
            // authorize pruning a later cursor incarnation.
            drop(state);
            return self.segment_report(shard_id, node_id);
        }
        let cursor = state.cursor.as_mut().expect("cursor checked above");

        // Prune the oldest segments, keeping at least `min_keep_segments`. Removing a
        // segment drops its records from the retained window, so the next sequence
        // number decreases by exactly those records -- matching the legacy behavior
        // where the sequence was `recover().valid_records + 1` over the surviving
        // segments only.
        let mut released_segment_count = 0u64;
        // A durable COMPACTING base supersedes every earlier segment; one predecessor is kept
        // so a torn tail on the active segment still has somewhere to recover from. Ordinary
        // appends keep the configured count.
        let effective_keep = if compacting_base {
            min_keep_segments.min(2)
        } else {
            min_keep_segments
        };
        let completed_active = cursor.segments.last()
            .is_some_and(|segment| segment.segment_id == active_segment_id);
        if wal_sync && completed_active && cursor.segments.len() > effective_keep {
            let remove = cursor.segments.len() - effective_keep;
            let outcome: io::Result<()> = (|| {
                for segment in cursor.segments.iter().take(remove) {
                    fs::remove_file(&segment.path)?;
                    cursor.next_sequence = cursor.next_sequence.saturating_sub(segment.record_count);
                    released_segment_count += 1;
                }
                Ok(())
            })();
            // Only detach files actually removed. On a partial error the failed file and
            // every unattempted successor remain tracked for the next completion's retry.
            retired_segments.extend(cursor.segments.drain(..released_segment_count as usize));
            cursor.released_segment_count = released_segment_count;
            outcome?;
        }

        let slow_fsync_backpressure_observed = last_fsync_elapsed_ms >= slow_fsync_threshold_ms;
        cursor.released_segment_count = released_segment_count;
        cursor.last_fsync_elapsed_ms = last_fsync_elapsed_ms;
        cursor.slow_fsync_backpressure_observed = slow_fsync_backpressure_observed;

        let mut report = Self::segment_report_from_segments(&cursor.segments);
        report.released_segment_count = released_segment_count;
        report.last_fsync_elapsed_ms = last_fsync_elapsed_ms;
        report.slow_fsync_backpressure_observed = slow_fsync_backpressure_observed;
        self.persist_segment_runtime_state(shard_id, node_id, &report)?;
        Ok(report)
    }

    /// Seed a fresh in-memory cursor from disk. Runs the full recovery scan exactly
    /// once (truncating a corrupt tail like the legacy path did on the first append),
    /// then snapshots the segment metadata and persisted runtime state.
    fn seed_node_cursor(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
    ) -> io::Result<NodeWalCursor> {
        let recovery = self.recover_node_segmented_scan(shard_id, node_id)?;
        let recovered_marker = recovery
            .record
            .as_ref()
            .and_then(|record| record.installed_snapshot.as_ref())
            .map(|snapshot| snapshot.last_included_index);
        let segments = self.node_segments(shard_id, node_id)?;
        let runtime_state = self.read_segment_runtime_state(shard_id, node_id);
        Ok(NodeWalCursor {
            active_flush_gate: Arc::default(),
            active_unsynced_gate: Arc::default(),
            persisted_marker_index: recovered_marker,
            next_sequence: recovery.valid_records as u64 + 1,
            segments,
            released_segment_count: runtime_state.released_segment_count,
            last_fsync_elapsed_ms: runtime_state.last_fsync_elapsed_ms,
            slow_fsync_backpressure_observed: runtime_state.slow_fsync_backpressure_observed,
            // A freshly seeded cursor has written nothing in this process, so the first
            // append re-bases. That keeps recovery independent of whatever the previous
            // process had in memory.
            base_bytes: 0,
            persisted_first_index: 0,
            persisted_last_index: 0,
            persisted_last_term: 0,
            persisted_entry_count: 0,
            has_base: false,
        })
    }

    fn segment_report_from_segments(segments: &[RaftWalSegmentInfo]) -> RaftWalSegmentReport {
        let first_retained_log_index = segments
            .iter()
            .find_map(|segment| (segment.first_log_index > 0).then_some(segment.first_log_index))
            .unwrap_or_default();
        let last_retained_log_index = segments
            .iter()
            .rev()
            .find_map(|segment| (segment.last_log_index > 0).then_some(segment.last_log_index))
            .unwrap_or_default();
        RaftWalSegmentReport {
            active_segment_id: segments
                .last()
                .map(|segment| segment.segment_id)
                .unwrap_or(0),
            segments: segments.to_vec(),
            released_segment_count: 0,
            first_retained_log_index,
            last_retained_log_index,
            last_fsync_elapsed_ms: 0,
            slow_fsync_backpressure_observed: false,
        }
    }

    pub fn recover_node_segmented(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
    ) -> io::Result<RaftWalRecovery> {
        let owner = match self.cached_node_cursor_owner(shard_id, node_id) {
            Some(owner) => owner,
            None if !self.node_segment_dir(shard_id, node_id).try_exists()?
                && !self.node_path(shard_id, node_id).try_exists()? =>
            {
                // An unreserved, absent log has no cursor or bytes to invalidate. An append
                // creating its owner after this observation linearizes after the empty read.
                return Ok(RaftWalRecovery {
                    record: None, valid_records: 0, truncated_bytes: 0, corrupt_tail: false,
                });
            }
            None => self.node_cursor_owner(shard_id, node_id),
        };
        // Keep the same node owner across recovery so old waiters cannot append through a
        // detached mutex. A staged completion from the old incarnation may report, not prune.
        #[cfg(test)]
        node_cursor_tests::before_recovery_owner_lock();
        let mut state = owner.lock().expect("raft wal node cursor poisoned");
        let retired = state.cursor.take();
        state.incarnation = Arc::new(());
        let result = (|| {
            let mut recovery = self.recover_node_segmented_scan(shard_id, node_id)?;
            if let Some(record) = recovery.record.as_mut() {
                self.reattach_state_image(shard_id, node_id, record)?;
            }
            Ok(recovery)
        })();
        drop(state);
        drop(retired);
        result
    }

    fn recover_node_segmented_scan(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
    ) -> io::Result<RaftWalRecovery> {
        let segments = self.node_segments(shard_id, node_id)?;
        if segments.is_empty() {
            return self.recover_node_legacy(shard_id, node_id);
        }

        let mut last_record = None;
        let mut valid_records = 0usize;
        let mut truncated_bytes = 0u64;
        let mut corrupt_tail = false;
        let last_segment = segments.len() - 1;
        for (segment_at, segment) in segments.into_iter().enumerate() {
            let bytes = fs::read(&segment.path)?;
            let mut offset = 0usize;
            let mut valid_until = 0usize;
            while offset < bytes.len() {
                let remaining = &bytes[offset..];
                let Some((line_len, envelope)) = wal_proto::next_envelope(remaining) else {
                    break;
                };
                let entries = &envelope.record.entries;
                let overlaps_base = envelope.delta.is_some_and(|delta| {
                    entries
                        .first()
                        .is_some_and(|entry| entry.index <= delta.from_index)
                });
                if overlaps_base || entries.windows(2).any(|pair| pair[0].index >= pair[1].index) {
                    // A complete frame with a valid checksum is different from a
                    // torn tail. Leave its bytes intact for recovery from a peer.
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "out-of-order Raft WAL entries at byte {offset} in {}",
                            segment.path
                        ),
                    ));
                }
                valid_records += 1;
                last_record = match envelope.delta {
                    // A base record replaces everything before it outright.
                    None => Some(envelope.record),
                    Some(delta) => {
                        // Fold the appended entries onto the running record. Entries above
                        // `from_index` were superseded (conflict overwrite), and anything
                        // below `log_first_index` was compacted away.
                        let mut merged = envelope.record;
                        // A marker the record omitted is unchanged: inherit the base's, the
                        // same way unchanged entries fold forward.
                        if merged.installed_snapshot.is_none() {
                            if let Some(previous) = last_record.as_ref() {
                                merged.installed_snapshot =
                                    previous.installed_snapshot.clone();
                            }
                        }
                        let appended = std::mem::take(&mut merged.entries);
                        let base = last_record;
                        // An incremental record omits the volatile telemetry blocks; carry
                        // the base's forward rather than resetting them to zero.
                        if let Some(base) = base.as_ref() {
                            if merged.pipeline_state == RaftPeerPipelineRuntimeState::default() {
                                merged.pipeline_state = base.pipeline_state.clone();
                            }
                            if merged.read_safety_state == RaftReadSafetyRuntimeState::default() {
                                merged.read_safety_state = base.read_safety_state.clone();
                            }
                        }
                        let mut entries = base
                            .map(|base| base.entries)
                            .unwrap_or_default();
                        // Drop what a conflict superseded. Testing the LAST entry first makes the
                        // ordinary case -- an append that supersedes nothing -- O(1) instead of a
                        // scan of everything accumulated so far. Scanning every time is what made
                        // replay quadratic in record count, so a long-lived node paid for its
                        // whole history on every restart.
                        if entries
                            .last()
                            .map_or(false, |entry| entry.index > delta.from_index)
                        {
                            let keep =
                                entries.partition_point(|entry| entry.index <= delta.from_index);
                            crate::durability_metrics::record_scan(
                                "replay_entries_scanned",
                                (entries.len() - keep) as u64,
                            );
                            entries.truncate(keep);
                        }
                        entries.extend(appended);
                        // Same again for what compaction removed, from the front.
                        if delta.log_first_index > 0
                            && entries
                                .first()
                                .map_or(false, |entry| entry.index < delta.log_first_index)
                        {
                            let drop_upto = entries
                                .partition_point(|entry| entry.index < delta.log_first_index);
                            crate::durability_metrics::record_scan(
                                "replay_entries_scanned",
                                drop_upto as u64,
                            );
                            entries.drain(..drop_upto);
                        }
                        merged.entries = entries;
                        Some(merged)
                    }
                };
                valid_until = offset + line_len;
                offset += line_len;
            }
            let segment_truncated = bytes.len().saturating_sub(valid_until) as u64;
            // ONLY THE LAST SEGMENT HAS A TAIL. A crash can tear the record being appended, and
            // that record is in the last segment, so a record there that does not read (cut
            // short, a checksum mismatch, or a payload that does not decode) ends the log and is
            // truncated. A segment before it was complete when the next one began: a record in
            // it that does not read is damage, and truncating there would drop every later
            // segment's records, acknowledged ones included, without a word. Recovery stops with
            // an error instead and leaves the files as they are.
            if segment_truncated > 0 && segment_at != last_segment {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "Raft WAL segment {} holds a record that does not read at byte {valid_until}, \
                         and it is not the last segment; the later segments are left unread",
                        segment.path
                    ),
                ));
            }
            if segment_truncated > 0 {
                OpenOptions::new()
                    .write(true)
                    .open(&segment.path)?
                    .set_len(valid_until as u64)?;
                truncated_bytes += segment_truncated;
                corrupt_tail = true;
                break;
            }
        }

        Ok(RaftWalRecovery {
            record: last_record,
            valid_records,
            truncated_bytes,
            corrupt_tail,
        })
    }

    pub fn compact_node_records(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        keep_last: usize,
    ) -> io::Result<()> {
        let keep_last = keep_last.max(1);
        let path = self.node_path(shard_id, node_id);
        if !path.exists() {
            return Ok(());
        }
        let bytes = fs::read(&path)?;
        let mut envelopes = Vec::new();
        let mut offset = 0usize;
        while offset < bytes.len() {
            let remaining = &bytes[offset..];
            let Some((line_len, envelope)) = wal_proto::next_envelope(remaining) else {
                break;
            };
            envelopes.push(envelope);
            offset += line_len;
        }
        if envelopes.len() <= keep_last {
            return Ok(());
        }
        let retained = envelopes.split_off(envelopes.len() - keep_last);
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)?;
        // Rewriting the retained records writes them binary, as every append does. A reader
        // handles either, so a file that still holds text records loads until it is rewritten.
        for envelope in retained {
            file.write_all(&wal_proto::encode_record_line(&envelope)?)?;
        }
        crate::durability_metrics::record_barrier("raft_wal_compact");
        file.sync_data()?;
        Ok(())
    }

    pub fn load_node(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
    ) -> io::Result<Option<RaftWalRecord>> {
        self.recover_node_segmented(shard_id, node_id)
            .map(|recovery| recovery.record)
    }

    pub fn recover_node(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
    ) -> io::Result<RaftWalRecovery> {
        self.recover_node_segmented(shard_id, node_id)
    }

    pub(super) fn recover_node_legacy(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
    ) -> io::Result<RaftWalRecovery> {
        let path = self.node_path(shard_id, node_id);
        if !path.exists() {
            return Ok(RaftWalRecovery {
                record: None,
                valid_records: 0,
                truncated_bytes: 0,
                corrupt_tail: false,
            });
        }
        let bytes = fs::read(&path)?;
        if bytes.is_empty() {
            return Ok(RaftWalRecovery {
                record: None,
                valid_records: 0,
                truncated_bytes: 0,
                corrupt_tail: false,
            });
        }

        let mut offset = 0usize;
        let mut valid_until = 0usize;
        let mut last_record = None;
        let mut valid_records = 0usize;
        while offset < bytes.len() {
            let remaining = &bytes[offset..];
            let Some((line_len, envelope)) = wal_proto::next_envelope(remaining) else {
                break;
            };
            valid_records += 1;
            last_record = Some(envelope.record);
            valid_until = offset + line_len;
            offset += line_len;
        }

        let truncated_bytes = bytes.len().saturating_sub(valid_until) as u64;
        if truncated_bytes > 0 {
            OpenOptions::new()
                .write(true)
                .open(&path)?
                .set_len(valid_until as u64)?;
        }
        Ok(RaftWalRecovery {
            record: last_record,
            valid_records,
            truncated_bytes,
            corrupt_tail: truncated_bytes > 0,
        })
    }

    pub(super) fn node_path(&self, shard_id: ShardId, node_id: RaftNodeId) -> PathBuf {
        self.root
            .join(format!("shard-{shard_id}"))
            .join(format!("node-{node_id}.json"))
    }

    pub(super) fn node_segment_dir(&self, shard_id: ShardId, node_id: RaftNodeId) -> PathBuf {
        self.root
            .join(format!("shard-{shard_id}"))
            .join(format!("node-{node_id}.segments"))
    }

    pub(super) fn node_segment_path(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        segment_id: u64,
    ) -> PathBuf {
        self.node_segment_dir(shard_id, node_id)
            .join(format!("{segment_id:020}.wal"))
    }

    pub(super) fn node_segment_runtime_state_path(&self, shard_id: ShardId, node_id: RaftNodeId) -> PathBuf {
        self.node_segment_dir(shard_id, node_id)
            .join("segment-runtime-state.json")
    }

    pub(super) fn persist_segment_runtime_state(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        report: &RaftWalSegmentReport,
    ) -> io::Result<()> {
        let state = RaftWalSegmentRuntimeState {
            released_segment_count: report.released_segment_count,
            last_fsync_elapsed_ms: report.last_fsync_elapsed_ms,
            slow_fsync_backpressure_observed: report.slow_fsync_backpressure_observed,
        };
        fs::write(
            self.node_segment_runtime_state_path(shard_id, node_id),
            encode_segment_runtime_state(&state),
        )
    }

    pub(super) fn read_segment_runtime_state(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
    ) -> RaftWalSegmentRuntimeState {
        fs::read(self.node_segment_runtime_state_path(shard_id, node_id))
            .ok()
            .and_then(|bytes| decode_segment_runtime_state(&bytes))
            .unwrap_or_default()
    }

    pub(super) fn node_segments(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
    ) -> io::Result<Vec<RaftWalSegmentInfo>> {
        let dir = self.node_segment_dir(shard_id, node_id);
        if !dir.exists() {
            return Ok(Vec::new());
        }
        let mut segments = Vec::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("wal") {
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|stem| stem.to_str()) else {
                continue;
            };
            let Ok(segment_id) = stem.parse::<u64>() else {
                continue;
            };
            let (record_count, first_sequence, last_sequence, first_log_index, last_log_index) =
                Self::inspect_segment_sequences(&path)?;
            segments.push(RaftWalSegmentInfo {
                segment_id,
                bytes: entry.metadata()?.len(),
                record_count,
                first_sequence,
                last_sequence,
                first_log_index,
                last_log_index,
                path: path.to_string_lossy().into_owned(),
            });
        }
        segments.sort_by_key(|segment| segment.segment_id);
        Ok(segments)
    }

    pub(super) fn inspect_segment_sequences(path: &Path) -> io::Result<(u64, u64, u64, u64, u64)> {
        let bytes = fs::read(path)?;
        let mut record_count = 0u64;
        let mut first_sequence = 0u64;
        let mut last_sequence = 0u64;
        let mut first_log_index = 0u64;
        let mut last_log_index = 0u64;
        let mut offset = 0usize;
        while offset < bytes.len() {
            let remaining = &bytes[offset..];
            // A record that will not decode leaves no way to find where the next one begins, so
            // stop here -- the same place the recovery path stops on the same file.
            let Some((consumed, envelope)) = wal_proto::next_envelope(remaining) else {
                break;
            };
            offset += consumed;
            record_count = record_count.saturating_add(1);
            if first_sequence == 0 {
                first_sequence = envelope.sequence;
            }
            last_sequence = envelope.sequence;
            let record_first_log_index = envelope
                .record
                .entries
                .first()
                .map(|entry| entry.index)
                .unwrap_or(envelope.record.hard_state.commit_index);
            let record_last_log_index = envelope
                .record
                .entries
                .last()
                .map(|entry| entry.index)
                .unwrap_or(envelope.record.hard_state.commit_index);
            if first_log_index == 0
                || (record_first_log_index > 0 && record_first_log_index < first_log_index)
            {
                first_log_index = record_first_log_index;
            }
            last_log_index = last_log_index.max(record_last_log_index);
        }
        Ok((
            record_count,
            first_sequence,
            last_sequence,
            first_log_index,
            last_log_index,
        ))
    }

    // Retained for the legacy on-disk prune path; the segmented append hot path now
    // prunes in-memory via the cursor to stay O(1).
    #[allow(dead_code)]
    /// Bytes of LOG this node holds on disk -- the segments, and nothing else.
    ///
    /// This is what the compaction threshold bounds, and it is deliberately not the directory's
    /// total size. An externalized state image lives beside the segments, and compaction cannot
    /// reclaim it: compaction is what WRITES it. Counting it made the threshold permanently
    /// satisfied on any shard whose state outgrew the bound, so every check with a single new
    /// entry rebuilt the entire image to reclaim a few kilobytes of log -- measured at 223 KB
    /// weighed against a 4 KB bound, one small write after a compaction.
    ///
    /// Judging it by the logical size of the commands instead is the opposite error, and
    /// understates it by the log's whole encoding overhead: on a 30k-write corpus the commands
    /// were 5 MB while the segments held 36 MB. The segments are the honest measure.
    ///
    /// Metadata only -- no segment is opened or scanned, so the periodic check can consult it
    /// on every tick.
    /// Bytes of log a compaction at `snapshot_index` could still be carrying -- the segments
    /// holding entries ABOVE that marker.
    ///
    /// This is what the compaction threshold should weigh, and neither of the simpler measures
    /// is right. Total directory size counts the externalized state image, which compaction
    /// writes rather than reclaims, so a shard whose state outgrew the bound compacted on every
    /// check forever. Total SEGMENT size is closer but still counts the predecessor segment that
    /// rotation deliberately keeps so a torn tail has somewhere to recover from -- a segment
    /// entirely below the marker, which the next compaction supersedes rather than shrinks.
    /// Weighing either one makes the trigger fire for bytes it cannot do anything about.
    ///
    /// Served from the cursor, which already carries each segment's index bounds, so this stays
    /// a lock and some arithmetic. Without a cursor it falls back to the whole-segment total,
    /// which is the conservative direction: it can only compact sooner, never later.
    pub fn node_log_bytes_after(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        snapshot_index: u64,
    ) -> u64 {
        let owner = self.cached_node_cursor_owner(shard_id, node_id);
        let state = owner.as_ref().map(|owner| owner.lock().expect("raft wal node cursor poisoned"));
        if let Some(cursor) = state.as_ref().and_then(|state| state.cursor.as_ref()) {
            return cursor
                    .segments
                    .iter()
                    .filter(|segment| {
                        // `last_log_index == 0` means the segment carries no entry bounds
                        // (an empty or read-index-only segment); count it, since nothing
                        // proves it superseded.
                        segment.last_log_index == 0 || segment.last_log_index > snapshot_index
                    })
                    .map(|segment| segment.bytes)
                    .sum();
        }
        self.node_log_bytes(shard_id, node_id)
    }

    pub fn node_log_bytes(&self, shard_id: ShardId, node_id: RaftNodeId) -> u64 {
        let dir = self.node_segment_dir(shard_id, node_id);
        let mut total = 0u64;
        if let Ok(entries) = fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                // Segments only. An `image-*.bin` in this directory is state, not log.
                let is_segment =
                    path.extension().and_then(|ext| ext.to_str()) == Some("wal");
                if !is_segment {
                    continue;
                }
                if let Ok(metadata) = entry.metadata() {
                    total = total.saturating_add(metadata.len());
                }
            }
        }
        // The pre-segment single-file layout, for a node that has not rolled yet.
        if let Ok(metadata) = fs::metadata(self.node_path(shard_id, node_id)) {
            total = total.saturating_add(metadata.len());
        }
        total
    }

    pub(super) fn prune_node_segments(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
        min_keep_segments: usize,
    ) -> io::Result<()> {
        let segments = self.node_segments(shard_id, node_id)?;
        if segments.len() <= min_keep_segments {
            return Ok(());
        }
        for segment in segments
            .iter()
            .take(segments.len().saturating_sub(min_keep_segments))
        {
            fs::remove_file(&segment.path)?;
        }
        Ok(())
    }

    /// Bytes and index bounds this node's segments hold.
    ///
    /// Served from the in-memory cursor when one is live. Deriving it from disk means READING
    /// AND PARSING EVERY SEGMENT IN FULL -- `node_segments` calls `inspect_segment_sequences`,
    /// which reads each file end to end to find its sequence bounds. That is fine as a cold
    /// rebuild, and it is not fine on the admin status endpoint, which is a plain HTTP GET:
    /// anything polling it made the node re-read its whole log every time, and one cheap
    /// request forced megabytes of disk read and record parsing.
    ///
    /// The cursor already carries the per-segment info this report returns, kept current by
    /// every append, so the live path costs a lock and a clone. The disk scan stays as the
    /// fallback for a node whose cursor has not been seeded yet.
    pub fn segment_report(
        &self,
        shard_id: ShardId,
        node_id: RaftNodeId,
    ) -> io::Result<RaftWalSegmentReport> {
        let owner = self.cached_node_cursor_owner(shard_id, node_id);
        let state = owner.as_ref().map(|owner| owner.lock().expect("raft wal node cursor poisoned"));
        if let Some(cursor) = state.as_ref().and_then(|state| state.cursor.as_ref()) {
            let mut report = Self::segment_report_from_segments(&cursor.segments);
            report.released_segment_count = cursor.released_segment_count;
            report.last_fsync_elapsed_ms = cursor.last_fsync_elapsed_ms;
            report.slow_fsync_backpressure_observed = cursor.slow_fsync_backpressure_observed;
            return Ok(report);
        }
        let segments = self.node_segments(shard_id, node_id)?;
        let runtime_state = self.read_segment_runtime_state(shard_id, node_id);
        let first_retained_log_index = segments
            .iter()
            .find_map(|segment| (segment.first_log_index > 0).then_some(segment.first_log_index))
            .unwrap_or_default();
        let last_retained_log_index = segments
            .iter()
            .rev()
            .find_map(|segment| (segment.last_log_index > 0).then_some(segment.last_log_index))
            .unwrap_or_default();
        Ok(RaftWalSegmentReport {
            active_segment_id: segments
                .last()
                .map(|segment| segment.segment_id)
                .unwrap_or(0),
            segments,
            released_segment_count: runtime_state.released_segment_count,
            first_retained_log_index,
            last_retained_log_index,
            last_fsync_elapsed_ms: runtime_state.last_fsync_elapsed_ms,
            slow_fsync_backpressure_observed: runtime_state.slow_fsync_backpressure_observed,
        })
    }
}

/// Marker for a compressed state image. An image written before compression existed carries a
/// protobuf field tag here instead, so the reader can tell the two apart and keep reading old
/// files -- this is a durable on-disk format and a node must not need a flag day to restart.
const STATE_IMAGE_ZSTD_MAGIC: &[u8] = b"TSZ1";

/// Compress an encoded state image. The image is dominated by the served index, which is JSON:
/// on a scaled corpus 37% of the image's bytes were digits, commas and structural characters,
/// and it opens with dozens of empty index families. That compresses away almost entirely, and
/// the image is written once per compaction and read once per restore, so the cost lands
/// nowhere near a write path. A payload that does not shrink is stored as-is.
fn compress_state_image(bytes: Vec<u8>) -> Vec<u8> {
    match zstd::stream::encode_all(std::io::Cursor::new(&bytes), 3) {
        Ok(compressed) if compressed.len() + STATE_IMAGE_ZSTD_MAGIC.len() < bytes.len() => {
            let mut out = Vec::with_capacity(STATE_IMAGE_ZSTD_MAGIC.len() + compressed.len());
            out.extend_from_slice(STATE_IMAGE_ZSTD_MAGIC);
            out.extend_from_slice(&compressed);
            out
        }
        _ => bytes,
    }
}

/// Undo [`compress_state_image`], passing an uncompressed (older) image through untouched.
fn decompress_state_image(payload: &[u8]) -> io::Result<std::borrow::Cow<'_, [u8]>> {
    match payload.strip_prefix(STATE_IMAGE_ZSTD_MAGIC) {
        Some(compressed) => zstd::stream::decode_all(std::io::Cursor::new(compressed))
            .map(std::borrow::Cow::Owned)
            .map_err(|err| io::Error::other(format!("state image decompress failed: {err}"))),
        None => Ok(std::borrow::Cow::Borrowed(payload)),
    }
}

#[cfg(test)]
mod node_cursor_tests {
    use super::*;
    use std::cell::RefCell;
    use std::sync::mpsc;
    use std::time::Duration;

    thread_local! {
        static AFTER_OWNER_LOCK: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
        static BEFORE_BARRIER: RefCell<Option<Box<dyn FnOnce() -> io::Result<()>>>> = RefCell::new(None);
        static BEFORE_RECOVERY_OWNER_LOCK: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
    }

    pub(super) fn before_recovery_owner_lock() {
        let hook = BEFORE_RECOVERY_OWNER_LOCK.with(|slot| slot.borrow_mut().take());
        if let Some(hook) = hook { hook(); }
    }

    pub(super) fn after_owner_lock() {
        let hook = AFTER_OWNER_LOCK.with(|slot| slot.borrow_mut().take());
        if let Some(hook) = hook { hook(); }
    }

    pub(super) fn before_barrier() -> io::Result<()> {
        let hook = BEFORE_BARRIER.with(|slot| slot.borrow_mut().take());
        match hook { Some(hook) => hook(), None => Ok(()) }
    }

    struct ClearBarrier;
    impl Drop for ClearBarrier {
        fn drop(&mut self) { BEFORE_BARRIER.with(|slot| { slot.borrow_mut().take(); }); }
    }

    fn seeded_record(root: &Path, shard: ShardId) -> RaftWalRecord {
        let cluster = RaftCluster::new_single_shard_with_wal(
            root, shard, [1], RaftConfig::default(),
        ).unwrap();
        cluster.propose(Command::StringSet {
            key: "node-local-cursor".to_owned(), value: vec![71; 32],
        }).unwrap();
        drop(cluster);
        LocalRaftWal::new(root).load_node(shard, 1).unwrap().unwrap()
    }

    struct Release(Option<mpsc::Sender<()>>);
    impl Drop for Release {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() { let _ = sender.send(()); }
        }
    }

    #[test]
    fn a_parked_node_append_does_not_hold_the_cursor_registry_or_peer_node() {
        let dir = tempfile::tempdir().unwrap();
        let a = seeded_record(dir.path(), 401);
        let b = seeded_record(dir.path(), 402);
        let wal = LocalRaftWal::new(dir.path());
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (peer_tx, peer_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let release = Release(Some(release_tx));
            let wal_a = &wal;
            let a_ref = &a;
            let first = scope.spawn(move || {
                AFTER_OWNER_LOCK.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
                    entered_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                })));
                wal_a.persist_node_segmented(401, 1, a_ref, 4096, 64).unwrap();
            });
            entered_rx.recv_timeout(Duration::from_secs(3)).unwrap();
            assert!(wal.cursors.try_lock().is_ok(), "node work must not hold the registry");
            let wal_b = &wal;
            let b_ref = &b;
            let peer = scope.spawn(move || {
                let result = wal_b.persist_node_segmented(402, 1, b_ref, 4096, 64);
                peer_tx.send(result.map(|_| ())).unwrap();
            });
            peer_rx.recv_timeout(Duration::from_secs(3)).unwrap().unwrap();
            drop(release);
            first.join().unwrap();
            peer.join().unwrap();
        });
        assert_eq!(wal.load_node(401, 1).unwrap().unwrap(), a);
        assert_eq!(wal.load_node(402, 1).unwrap().unwrap(), b);
        let reopened = LocalRaftWal::new(dir.path());
        assert_eq!(reopened.load_node(401, 1).unwrap().unwrap(), a);
        assert_eq!(reopened.load_node(402, 1).unwrap().unwrap(), b);
    }

    #[test]
    fn a_completion_from_before_recovery_cannot_prune_the_replacement_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let record = seeded_record(dir.path(), 403);
        let wal = LocalRaftWal::new(dir.path());
        let staged = wal.stage_node_segmented(403, 1, &record, 1, 1).unwrap();
        let original_owner = staged.owner.clone();
        let original_incarnation = staged.incarnation.clone();
        assert_eq!(wal.recover_node_segmented(403, 1).unwrap().record.unwrap(), record);
        let current = wal.node_cursor_owner(403, 1);
        assert!(Arc::ptr_eq(&current, &original_owner));
        assert!(!Arc::ptr_eq(&current.lock().unwrap().incarnation, &original_incarnation));
        for _ in 0..4 {
            wal.persist_node_segmented(403, 1, &record, 1, 64).unwrap();
        }
        let before = wal.segment_report(403, 1).unwrap();
        assert!(before.segments.len() > 1, "stale pruning must have real victims");
        let bytes: Vec<_> = before.segments.iter()
            .map(|segment| (segment.path.clone(), fs::read(&segment.path).unwrap())).collect();
        wal.finish_staged(staged).unwrap();
        assert_eq!(wal.segment_report(403, 1).unwrap(), before);
        for (path, expected) in bytes { assert_eq!(fs::read(path).unwrap(), expected); }
        assert_eq!(LocalRaftWal::new(dir.path()).load_node(403, 1).unwrap().unwrap(), record);
    }

    #[test]
    fn raft_wal_coalesce_requires_a_completed_barrier_after_follower_io_error() {
        let dir = tempfile::tempdir().unwrap();
        let cluster = RaftCluster::new_single_shard_with_wal(
            dir.path(), 414, [1, 2, 3], RaftConfig::default(),
        ).unwrap();
        cluster.set_alive(2, false).unwrap();
        cluster.propose(Command::StringSet {
            key: "retry-append".into(), value: vec![5; 16],
        }).unwrap();
        cluster.set_alive(2, true).unwrap();
        let request = cluster.build_append_entries_request(2).unwrap();
        assert_eq!(request.entries.len(), 1);
        cluster.set_local_node_id(2);
        let _clear = ClearBarrier;
        for _ in 0..2 {
            BEFORE_BARRIER.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(|| Err(io::Error::other("injected sync failure"))));
            });
            let result = cluster.receive_append_entries(request.clone());
            assert!(matches!(result, Err(RaftError::Wal(ref e)) if e.contains("injected sync failure")),
                "the follower must not acknowledge an unflushed retry: {result:?}");
        }
        assert!(cluster.receive_append_entries(request.clone()).unwrap().success);
        let recovered = LocalRaftWal::new(dir.path()).load_node(414, 2).unwrap().unwrap();
        assert_eq!(recovered.entries, request.entries);
    }

    #[test]
    fn outbound_append_releases_lock_and_requires_successful_barrier() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let cluster = RaftCluster::new_single_shard_with_wal(
            dir.path(), 415, [1, 2, 3], RaftConfig::default(),
        ).unwrap();
        cluster.set_alive(2, false).unwrap();
        cluster.propose(Command::StringSet {
            key: "sender".to_owned(), value: vec![7; 16],
        }).unwrap();
        cluster.set_alive(2, true).unwrap();
        cluster.set_local_node_id(1);
        {
            let mut inner = cluster.inner.write().unwrap();
            assert_eq!(inner.leader_id, 1);
            inner.last_durable_fingerprint.clear();
        }
        let _clear = ClearBarrier;
        let visits = Arc::new(AtomicUsize::new(0));
        for fail in [true, false] {
            let probe = cluster.clone();
            let count = visits.clone();
            BEFORE_BARRIER.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
                assert!(probe.inner.try_write().is_ok(), "outbound flush monopolized the cluster");
                count.fetch_add(1, Ordering::SeqCst);
                if fail {
                    Err(io::Error::other("outbound sync failed"))
                } else {
                    Ok(())
                }
            })));
            let result = cluster.build_append_entries_request(2);
            if fail {
                assert!(matches!(result, Err(RaftError::Wal(ref msg)) if msg.contains("outbound sync failed")));
                let inner = cluster.inner.read().unwrap();
                assert_eq!(inner.nodes[&2].pipeline_state.inflight_entries, 0);
            } else {
                let request = result.unwrap();
                assert_eq!(request.target_id, 2);
                assert_eq!(request.entries.len(), 1);
            }
        }
        assert_eq!(visits.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn outbound_append_fences_a_term_change_during_flush() {
        let dir = tempfile::tempdir().unwrap();
        let cluster = RaftCluster::new_single_shard_with_wal(
            dir.path(), 416, [1, 2, 3], RaftConfig::default(),
        ).unwrap();
        cluster.set_local_node_id(1);
        cluster.inner.write().unwrap().last_durable_fingerprint.clear();
        let probe = cluster.clone();
        let _clear = ClearBarrier;
        BEFORE_BARRIER.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
            let mut inner = probe.inner.try_write().unwrap();
            inner.nodes.get_mut(&1).unwrap().current_term += 1;
            Ok(())
        })));
        assert!(matches!(
            cluster.build_append_entries_request(2),
            Err(RaftError::LeaderUnavailable)
        ));
    }

    #[test]
    fn a_follower_append_takes_its_barrier_outside_the_cluster_lock() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let cluster = RaftCluster::new_single_shard_with_wal(
            dir.path(), 414, [1, 2, 3], RaftConfig::default(),
        ).unwrap();
        cluster.set_alive(2, false).unwrap();
        cluster.propose(Command::StringSet {
            key: "follower-append".to_owned(), value: vec![5; 16],
        }).unwrap();
        cluster.set_alive(2, true).unwrap();
        let request = cluster.build_append_entries_request(2).unwrap();
        assert_eq!(request.entries.len(), 1);
        // 0 = hook never ran, 1 = the cluster lock was free at the barrier, 2 = it was held.
        let seen = Arc::new(AtomicU64::new(0));
        let observed = seen.clone();
        let probe = cluster.clone();
        let _clear = ClearBarrier;
        BEFORE_BARRIER.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
            let free = probe.inner.try_write().is_ok();
            observed.store(if free { 1 } else { 2 }, Ordering::SeqCst);
            Ok(())
        })));
        let response = cluster.receive_append_entries(request).unwrap();
        assert!(response.success);
        assert_eq!(seen.load(Ordering::SeqCst), 1,
            "the follower's durability barrier must run with the cluster lock released");
    }

    #[test]
    fn a_failed_barrier_keeps_sources_and_allows_queued_writes_to_retry() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let record = seeded_record(dir.path(), 412);
        let peer_record = seeded_record(dir.path(), 413);
        let wal = LocalRaftWal::new(dir.path());
        let first = wal.stage_node_segmented(412, 1, &record, 1, 1).unwrap();
        let owner = first.owner.clone();
        let gate = first.gate.clone();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (failed_tx, failed_rx) = mpsc::channel();
        let (next_tx, next_rx) = mpsc::channel();
        let (peer_tx, peer_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let release = Release(Some(release_tx));
            let wal_ref = &wal;
            let failing = scope.spawn(move || {
                let _clear = ClearBarrier;
                BEFORE_BARRIER.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
                    entered_tx.send(()).map_err(io::Error::other)?;
                    release_rx.recv_timeout(Duration::from_secs(15))
                        .map_err(|_| io::Error::other("barrier test release timed out"))?;
                    Err(io::Error::other("injected node WAL barrier failure"))
                })));
                failed_tx.send(wal_ref.finish_staged(first)).unwrap();
            });
            entered_rx.recv_timeout(Duration::from_secs(3)).unwrap();
            assert!(wal.cursors.try_lock().is_ok());
            assert!(owner.try_lock().is_ok());
            let wal_ref = &wal;
            let record_ref = &record;
            let writer = scope.spawn(move || {
                next_tx.send(wal_ref.stage_node_segmented(412, 1, record_ref, u64::MAX, 1)).unwrap();
            });
            let next = next_rx.recv_timeout(Duration::from_secs(3)).unwrap().unwrap();
            assert!(Arc::ptr_eq(&gate, &next.gate));
            let wal_ref = &wal;
            let peer_ref = &peer_record;
            let peer = scope.spawn(move || {
                peer_tx.send(wal_ref.persist_node_segmented(413, 1, peer_ref, 4096, 64)).unwrap();
            });
            peer_rx.recv_timeout(Duration::from_secs(3)).unwrap().unwrap();
            let before = wal.segment_report(412, 1).unwrap();
            assert!(before.segments.len() > 1);
            let bytes: Vec<_> = before.segments.iter()
                .map(|segment| (segment.path.clone(), fs::read(&segment.path).unwrap())).collect();
            drop(release);
            let error = failed_rx.recv_timeout(Duration::from_secs(3)).unwrap().unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::Other);
            assert_eq!(error.to_string(), "injected node WAL barrier failure");
            assert_eq!(wal.segment_report(412, 1).unwrap(), before);
            for (path, expected) in bytes { assert_eq!(fs::read(path).unwrap(), expected); }
            let retries = Arc::new(AtomicU64::new(0));
            let observed = retries.clone();
            let _clear = ClearBarrier;
            BEFORE_BARRIER.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
                observed.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })));
            let report = wal.finish_staged(next).unwrap();
            assert_eq!(retries.load(Ordering::SeqCst), 1, "failed barrier must not acknowledge the queued ticket");
            assert_eq!(report.segments.len(), 1);
            assert!(report.released_segment_count > 0);
            failing.join().unwrap();
            writer.join().unwrap();
            peer.join().unwrap();
        });
        let reopened = LocalRaftWal::new(dir.path());
        assert_eq!(reopened.load_node(412, 1).unwrap().unwrap(), record);
        assert_eq!(reopened.load_node(413, 1).unwrap().unwrap(), peer_record);
    }

    #[test]
    fn an_unsynced_completion_retains_predecessors_until_a_real_file_barrier() {
        let dir = tempfile::tempdir().unwrap();
        let record = seeded_record(dir.path(), 409);
        let wal = LocalRaftWal::new(dir.path());
        let unsynced = wal.stage_node_segmented_with_sync(409, 1, &record, 1, 1, false).unwrap();
        let active = unsynced.active_segment_id;
        let before = wal.segment_report(409, 1).unwrap();
        assert!(before.segments.len() > 1);
        let bytes: Vec<_> = before.segments.iter()
            .map(|segment| (segment.path.clone(), fs::read(&segment.path).unwrap())).collect();
        let report = wal.finish_staged(unsynced).unwrap();
        assert_eq!(report.segments, before.segments);
        assert_eq!(report.released_segment_count, 0);
        for (path, expected) in bytes { assert_eq!(fs::read(path).unwrap(), expected); }
        let synced = wal.stage_node_segmented(409, 1, &record, u64::MAX, 1).unwrap();
        assert_eq!(synced.active_segment_id, active);
        let report = wal.finish_staged(synced).unwrap();
        assert_eq!(report.segments.len(), 1);
        assert!(report.released_segment_count > 0);
        assert_eq!(LocalRaftWal::new(dir.path()).load_node(409, 1).unwrap().unwrap(), record);
    }

    #[cfg(unix)]
    #[test]
    fn partial_unlink_failure_keeps_failed_and_unattempted_segments_tracked() {
        let dir = tempfile::tempdir().unwrap();
        let record = seeded_record(dir.path(), 410);
        let wal = LocalRaftWal::new(dir.path());
        for _ in 0..3 { wal.persist_node_segmented(410, 1, &record, 1, 64).unwrap(); }
        let staged = wal.stage_node_segmented(410, 1, &record, 1, 1).unwrap();
        let before = wal.segment_report(410, 1).unwrap();
        assert!(before.segments.len() >= 3);
        let owner = wal.node_cursor_owner(410, 1);
        let next_sequence = owner.lock().unwrap().cursor.as_ref().unwrap().next_sequence;
        let blocked = &before.segments[1];
        let saved = Path::new(&blocked.path).with_extension("saved");
        let original = fs::read(&blocked.path).unwrap();
        fs::rename(&blocked.path, &saved).unwrap();
        fs::create_dir(&blocked.path).unwrap();
        let error = wal.finish_staged(staged).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::IsADirectory);
        assert!(!Path::new(&before.segments[0].path).exists());
        let report = wal.segment_report(410, 1).unwrap();
        assert_eq!(report.segments, before.segments[1..]);
        assert_eq!(report.released_segment_count, 1);
        assert_eq!(owner.lock().unwrap().cursor.as_ref().unwrap().next_sequence,
            next_sequence.saturating_sub(before.segments[0].record_count));
        fs::remove_dir(&blocked.path).unwrap();
        fs::rename(&saved, &blocked.path).unwrap();
        assert_eq!(fs::read(&blocked.path).unwrap(), original);
        let report = wal.persist_node_segmented(410, 1, &record, u64::MAX, 1).unwrap();
        assert_eq!(report.segments.len(), 1);
        assert!(report.released_segment_count > 0);
        assert_eq!(LocalRaftWal::new(dir.path()).load_node(410, 1).unwrap().unwrap(), record);
    }

    #[cfg(unix)]
    #[test]
    fn an_empty_log_probe_propagates_metadata_errors_without_allocating_an_owner() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("not-a-directory");
        fs::write(&root, b"existing-file").unwrap();
        let wal = LocalRaftWal::new(&root);
        let expected = fs::metadata(wal.node_segment_dir(411, 1)).unwrap_err();
        assert_ne!(expected.kind(), io::ErrorKind::NotFound);
        let error = wal.recover_node_segmented(411, 1).unwrap_err();
        assert_eq!(error.kind(), expected.kind());
        assert!(wal.cursors.lock().unwrap().is_empty());
        assert_eq!(fs::read(root).unwrap(), b"existing-file");
    }

    #[test]
    fn rotated_segments_and_unsynced_appends_do_not_share_a_file_barrier() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let record = seeded_record(dir.path(), 407);
        let wal = LocalRaftWal::new(dir.path());
        let first = wal.stage_node_segmented(407, 1, &record, u64::MAX, 64).unwrap();
        let same = wal.stage_node_segmented(407, 1, &record, u64::MAX, 64).unwrap();
        assert_eq!(first.active_segment_id, same.active_segment_id);
        assert!(Arc::ptr_eq(&first.gate, &same.gate));
        let unsynced = wal.stage_node_segmented_with_sync(407, 1, &record, u64::MAX, 64, false).unwrap();
        assert_eq!(same.active_segment_id, unsynced.active_segment_id);
        assert!(!Arc::ptr_eq(&same.gate, &unsynced.gate));
        let next = wal.stage_node_segmented(407, 1, &record, 1, 64).unwrap();
        assert_ne!(first.active_segment_id, next.active_segment_id);
        assert!(!Arc::ptr_eq(&first.gate, &next.gate));
        let barriers = AtomicU64::new(0);
        first.gate.await_durable(first.ticket, || {
            barriers.fetch_add(1, Ordering::SeqCst);
            first.file.sync_data()
        }).unwrap();
        same.gate.await_durable(same.ticket, || {
            panic!("same-file ticket was registered before the first barrier");
        }).unwrap();
        next.gate.await_durable(next.ticket, || {
            barriers.fetch_add(1, Ordering::SeqCst);
            next.file.sync_data()
        }).unwrap();
        assert_eq!(barriers.load(Ordering::SeqCst), 2);
        wal.finish_staged(first).unwrap();
        wal.finish_staged(same).unwrap();
        wal.finish_staged(unsynced).unwrap();
        wal.finish_staged(next).unwrap();
        assert_eq!(LocalRaftWal::new(dir.path()).load_node(407, 1).unwrap().unwrap(), record);
    }

    #[test]
    fn an_older_file_completion_cannot_prune_a_newer_unfinished_segment() {
        let dir = tempfile::tempdir().unwrap();
        let record = seeded_record(dir.path(), 408);
        let wal = LocalRaftWal::new(dir.path());
        let first = wal.stage_node_segmented(408, 1, &record, 1, 1).unwrap();
        let next = wal.stage_node_segmented(408, 1, &record, 1, 1).unwrap();
        assert_ne!(first.active_segment_id, next.active_segment_id);
        let before = wal.segment_report(408, 1).unwrap();
        assert!(before.segments.len() > 1);
        let bytes: Vec<_> = before.segments.iter()
            .map(|segment| (segment.path.clone(), fs::read(&segment.path).unwrap())).collect();
        let old_report = wal.finish_staged(first).unwrap();
        assert_eq!(old_report.segments, before.segments);
        assert_eq!(old_report.released_segment_count, 0);
        for (path, expected) in bytes { assert_eq!(fs::read(path).unwrap(), expected); }
        let new_report = wal.finish_staged(next).unwrap();
        assert_eq!(new_report.segments.len(), 1);
        assert!(new_report.released_segment_count > 0);
        assert_eq!(LocalRaftWal::new(dir.path()).load_node(408, 1).unwrap().unwrap(), record);
    }

    #[test]
    fn empty_recovery_does_not_allocate_or_skip_a_reserved_owner() {
        let dir = tempfile::tempdir().unwrap();
        let wal = LocalRaftWal::new(dir.path());
        for shard in 1..=256 {
            let recovery = wal.recover_node_segmented(shard, 1).unwrap();
            assert!(recovery.record.is_none());
            assert_eq!(recovery.valid_records, 0);
            assert_eq!(recovery.truncated_bytes, 0);
            assert!(!recovery.corrupt_tail);
        }
        assert!(wal.cursors.lock().unwrap().is_empty());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
        let owner = wal.node_cursor_owner(406, 1);
        let before = owner.lock().unwrap().incarnation.clone();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let state = owner.lock().unwrap();
            let wal_ref = &wal;
            let worker = scope.spawn(move || {
                BEFORE_RECOVERY_OWNER_LOCK.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || entered_tx.send(()).unwrap()));
                });
                done_tx.send(wal_ref.recover_node_segmented(406, 1)).unwrap();
            });
            entered_rx.recv_timeout(Duration::from_secs(3)).unwrap();
            assert!(matches!(done_rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
            assert!(wal.cursors.try_lock().is_ok());
            drop(state);
            assert!(done_rx.recv_timeout(Duration::from_secs(3)).unwrap().unwrap().record.is_none());
            worker.join().unwrap();
        });
        assert!(Arc::ptr_eq(&owner, &wal.node_cursor_owner(406, 1)));
        assert!(!Arc::ptr_eq(&before, &owner.lock().unwrap().incarnation));
    }

    #[test]
    fn a_staged_append_requires_its_original_registry_but_accepts_a_clone() {
        let dir = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let record = seeded_record(dir.path(), 405);
        let wal = LocalRaftWal::new(dir.path());
        let staged = wal.stage_node_segmented(405, 1, &record, 4096, 64).unwrap();
        let foreign = LocalRaftWal::new(other.path());
        let error = foreign.finish_staged(staged).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "staged WAL append belongs to a different cursor registry");
        assert_eq!(fs::read_dir(other.path()).unwrap().count(), 0);
        let staged = wal.stage_node_segmented(405, 1, &record, 4096, 64).unwrap();
        wal.clone().finish_staged(staged).unwrap();
        assert_eq!(LocalRaftWal::new(dir.path()).load_node(405, 1).unwrap().unwrap(), record);
    }

    #[test]
    fn recovery_keeps_the_same_node_owner_while_waiters_are_live() {
        let dir = tempfile::tempdir().unwrap();
        let record = seeded_record(dir.path(), 404);
        let wal = LocalRaftWal::new(dir.path());
        wal.persist_node_segmented(404, 1, &record, 4096, 64).unwrap();
        let owner = wal.node_cursor_owner(404, 1);
        let before = owner.lock().unwrap().incarnation.clone();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let state = owner.lock().unwrap();
            let wal_ref = &wal;
            let worker = scope.spawn(move || {
                // Signal after registry lookup so try_lock only tests the wait on the node.
                BEFORE_RECOVERY_OWNER_LOCK.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || entered_tx.send(()).unwrap()));
                });
                done_tx.send(wal_ref.recover_node_segmented(404, 1)).unwrap();
            });
            entered_rx.recv_timeout(Duration::from_secs(3)).unwrap();
            assert!(matches!(done_rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
            assert!(wal.cursors.try_lock().is_ok());
            assert!(Arc::ptr_eq(&owner, &wal.node_cursor_owner(404, 1)));
            drop(state);
            assert_eq!(done_rx.recv_timeout(Duration::from_secs(3)).unwrap().unwrap().record.unwrap(), record);
            worker.join().unwrap();
        });
        assert!(Arc::ptr_eq(&owner, &wal.node_cursor_owner(404, 1)));
        assert!(!Arc::ptr_eq(&before, &owner.lock().unwrap().incarnation));
    }
}

#[cfg(test)]
mod segment_runtime_state_tests {
    use super::*;

    fn a_state() -> RaftWalSegmentRuntimeState {
        RaftWalSegmentRuntimeState {
            released_segment_count: 7,
            last_fsync_elapsed_ms: 1_234,
            slow_fsync_backpressure_observed: true,
        }
    }

    /// A state the file carries comes back as written, through the file and not just the codec.
    #[test]
    fn a_state_in_the_file_reads_back_as_written() {
        let dir = tempfile::tempdir().unwrap();
        let wal = LocalRaftWal::new(dir.path());
        fs::create_dir_all(wal.node_segment_dir(1, 1)).unwrap();
        let written = a_state();
        let bytes = encode_segment_runtime_state(&written);
        assert_eq!(bytes[0], SEGMENT_RUNTIME_STATE_CONTAINER_PROTOBUF);
        assert!(
            serde_json::from_slice::<serde_json::Value>(&bytes).is_err(),
            "the binary shape must not parse as JSON, or the container byte proves nothing"
        );
        fs::write(wal.node_segment_runtime_state_path(1, 1), &bytes).unwrap();
        assert_eq!(wal.read_segment_runtime_state(1, 1), written);
        // DENOMINATOR: the fixture moves every field off its default, so a dropped field reads
        // as a mismatch and not as a pass.
        assert_ne!(written, RaftWalSegmentRuntimeState::default());
    }

    /// The JSON this file used to hold is not read: it reads as the default, never as its numbers.
    #[test]
    fn the_retired_json_shape_reads_as_the_default() {
        let dir = tempfile::tempdir().unwrap();
        let wal = LocalRaftWal::new(dir.path());
        fs::create_dir_all(wal.node_segment_dir(1, 1)).unwrap();
        let json = br#"{"released_segment_count": 7, "last_fsync_elapsed_ms": 1234, "slow_fsync_backpressure_observed": true}"#;
        assert!(decode_segment_runtime_state(json).is_none());
        fs::write(wal.node_segment_runtime_state_path(1, 1), json).unwrap();
        assert_eq!(wal.read_segment_runtime_state(1, 1), RaftWalSegmentRuntimeState::default());
    }

    /// The container byte cannot be mistaken for the start of a JSON document, and a body that is
    /// not a message reads as the default rather than as a partial state.
    #[test]
    fn the_container_byte_is_not_json_and_a_damaged_body_is_refused() {
        assert_ne!(SEGMENT_RUNTIME_STATE_CONTAINER_PROTOBUF, b'{');
        for whitespace in [b' ', b'\t', b'\r', b'\n'] {
            assert_ne!(SEGMENT_RUNTIME_STATE_CONTAINER_PROTOBUF, whitespace);
        }
        // A field header promising a varint, then nothing: a torn write.
        assert!(decode_segment_runtime_state(&[SEGMENT_RUNTIME_STATE_CONTAINER_PROTOBUF, 0x08]).is_none());
        assert!(decode_segment_runtime_state(&[]).is_none());
        // An empty body is the all-default message, and it IS a valid state.
        assert_eq!(
            decode_segment_runtime_state(&[SEGMENT_RUNTIME_STATE_CONTAINER_PROTOBUF]),
            Some(RaftWalSegmentRuntimeState::default())
        );
    }

    /// An absent file reads as the default, as it always has.
    #[test]
    fn an_absent_file_reads_as_the_default() {
        let dir = tempfile::tempdir().unwrap();
        let wal = LocalRaftWal::new(dir.path());
        assert_eq!(wal.read_segment_runtime_state(1, 1), RaftWalSegmentRuntimeState::default());
    }
}
