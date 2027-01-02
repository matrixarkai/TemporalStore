// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! RaftCluster snapshot build/install/transfer methods, split from raft.rs.
use super::*;

impl RaftCluster {
    pub fn build_install_snapshot_request(
        &self,
        target_id: RaftNodeId,
    ) -> Result<InstallSnapshotRequest, RaftError> {
        self.build_install_snapshot_request_with_external_ref(target_id, None)
    }

    pub fn build_install_snapshot_request_with_external_ref(
        &self,
        target_id: RaftNodeId,
        external_snapshot_ref: Option<RaftExternalSnapshotRef>,
    ) -> Result<InstallSnapshotRequest, RaftError> {
        let snapshot = self.create_snapshot()?;
        self.build_install_snapshot_request_from(target_id, snapshot, external_snapshot_ref)
    }

    /// The bookkeeping half of building an install request, against a snapshot the caller already
    /// has.
    ///
    /// Split out because a state-image snapshot IS the whole shard: building one costs a walk of
    /// the corpus, an index encode and a read of every slab. A caller that has already built one
    /// in order to decide something about it must not pay for a second.
    fn build_install_snapshot_request_from(
        &self,
        target_id: RaftNodeId,
        mut snapshot: RaftSnapshot,
        external_snapshot_ref: Option<RaftExternalSnapshotRef>,
    ) -> Result<InstallSnapshotRequest, RaftError> {
        snapshot.external_snapshot_ref = external_snapshot_ref.clone();
        let mut inner = self.inner.write().expect("raft cluster lock poisoned");
        let leader = inner
            .nodes
            .get(&inner.leader_id)
            .ok_or(RaftError::LeaderUnavailable)?;
        let shard_id = inner.shard_id;
        let term = leader.current_term;
        let leader_id = inner.leader_id;
        let logical_time_ms = inner.logical_time_ms;
        {
            let target = inner
                .nodes
                .get_mut(&target_id)
                .ok_or(RaftError::NodeNotFound(target_id))?;
            if target.pipeline_state.snapshot_sending || target.pipeline_state.snapshot_installing {
                target.pipeline_state.snapshot_backpressure_rejections = target
                    .pipeline_state
                    .snapshot_backpressure_rejections
                    .saturating_add(1);
                target.pipeline_state.snapshot_send_failed =
                    target.pipeline_state.snapshot_send_failed.saturating_add(1);
                inner.persist_configured_wal()?;
                return Err(RaftError::SnapshotBackpressure { node_id: target_id });
            }
            target.pipeline_state.snapshot_sending = true;
            target.pipeline_state.snapshot_installing = true;
            target.pipeline_state.snapshot_send_started_ms = Some(logical_time_ms);
            target.pipeline_state.snapshot_send_elapsed_ms = 0;
            target.pipeline_state.snapshot_installed_index = snapshot.last_included_index;
            target.pipeline_state.snapshot_send_attempts = target
                .pipeline_state
                .snapshot_send_attempts
                .saturating_add(1);
            target.pipeline_state.snapshot_install_received_chunks = 0;
            target.pipeline_state.snapshot_install_total_chunks = 1;
        }
        inner.persist_configured_wal()?;
        Ok(InstallSnapshotRequest {
            rpc: None,
            shard_id,
            term,
            leader_id,
            target_id,
            external_snapshot_ref,
            snapshot,
        })
    }

    pub fn plan_snapshot_bootstrap(
        &self,
        target_id: RaftNodeId,
        policy: RaftSnapshotTransferPolicy,
        external_snapshot_ref: Option<RaftExternalSnapshotRef>,
    ) -> Result<RaftReplicaBootstrapPlan, RaftError> {
        let snapshot = self.create_snapshot()?;
        let transfer = decide_snapshot_transfer(&snapshot, policy, external_snapshot_ref.clone())?;
        Ok(RaftReplicaBootstrapPlan {
            shard_id: snapshot.shard_id,
            target_id,
            catch_up_from_index: snapshot.last_included_index.saturating_add(1),
            last_included_index: snapshot.last_included_index,
            transfer,
        })
    }

    pub fn build_install_snapshot_request_with_policy(
        &self,
        target_id: RaftNodeId,
        policy: RaftSnapshotTransferPolicy,
        external_snapshot_ref: Option<RaftExternalSnapshotRef>,
    ) -> Result<InstallSnapshotRequest, RaftError> {
        let snapshot = self.create_snapshot()?;
        let transfer = decide_snapshot_transfer(&snapshot, policy, external_snapshot_ref.clone())?;
        // The snapshot built above is the one that gets sent. Asking `create_snapshot` again here
        // built a SECOND state image -- a second corpus walk, a second index encode and a second
        // read of every slab -- and threw the first one away, having consulted only its size.
        let carried_ref = match transfer.mode {
            RaftSnapshotTransferMode::PeerStreaming => None,
            RaftSnapshotTransferMode::ExternalStore => transfer.external_snapshot_ref,
        };
        self.build_install_snapshot_request_from(target_id, snapshot, carried_ref)
    }

    pub fn receive_install_snapshot(
        &self,
        request: InstallSnapshotRequest,
    ) -> Result<InstallSnapshotResponse, RaftError> {
        {
            let mut inner = self.inner.write().expect("raft cluster lock poisoned");
            if request.shard_id != inner.shard_id {
                return Ok(InstallSnapshotResponse {
                    term: 0,
                    success: false,
                    last_included_index: 0,
                    reject_reason: Some("shard_mismatch".to_string()),
                });
            }
            let node = inner
                .nodes
                .get_mut(&request.target_id)
                .ok_or(RaftError::NodeNotFound(request.target_id))?;
            if request.term < node.current_term {
                let current_term = node.current_term;
                node.pipeline_state.snapshot_retry_count =
                    node.pipeline_state.snapshot_retry_count.saturating_add(1);
                node.pipeline_state.snapshot_install_rejected = node
                    .pipeline_state
                    .snapshot_install_rejected
                    .saturating_add(1);
                node.pipeline_state.snapshot_send_failed =
                    node.pipeline_state.snapshot_send_failed.saturating_add(1);
                let _ = node;
                inner.persist_configured_wal()?;
                return Ok(InstallSnapshotResponse {
                    term: current_term,
                    success: false,
                    last_included_index: 0,
                    reject_reason: Some("stale_term".to_string()),
                });
            }
            // A same-term snapshot must preserve the vote already cast in that term.
            if request.term > node.current_term {
                node.current_term = request.term;
                node.voted_for = None;
            }
            node.role = RaftRole::Follower;
            node.pipeline_state.snapshot_install_started = node
                .pipeline_state
                .snapshot_install_started
                .saturating_add(1);
            node.pipeline_state.snapshot_installing = true;
            node.pipeline_state.snapshot_installed_index = request.snapshot.last_included_index;
            node.pipeline_state.snapshot_install_received_chunks = 0;
            node.pipeline_state.snapshot_install_total_chunks = 1;
        }
        // The request owns the snapshot and the snapshot owns the whole state image, so
        // hand it to the install by MOVE. Cloning it here made a second copy of the entire
        // shard, sized by the store rather than by anything about this request.
        let installed_index = request.snapshot.last_included_index;
        let result = self.install_snapshot(request.target_id, request.snapshot);
        {
            let mut inner = self.inner.write().expect("raft cluster lock poisoned");
            if let Some(node) = inner.nodes.get_mut(&request.target_id) {
                node.pipeline_state.snapshot_installing = false;
                node.pipeline_state.snapshot_sending = false;
                node.pipeline_state.snapshot_send_started_ms = None;
                node.pipeline_state.snapshot_send_elapsed_ms = 0;
                node.pipeline_state.snapshot_installed_index = installed_index;
                node.pipeline_state.snapshot_install_received_chunks = 1;
                node.pipeline_state.snapshot_install_total_chunks = 1;
                if result.is_ok() {
                    node.pipeline_state.snapshot_install_completed = node
                        .pipeline_state
                        .snapshot_install_completed
                        .saturating_add(1);
                    node.pipeline_state.snapshot_send_completed = node
                        .pipeline_state
                        .snapshot_send_completed
                        .saturating_add(1);
                } else {
                    node.pipeline_state.snapshot_install_rolled_back = node
                        .pipeline_state
                        .snapshot_install_rolled_back
                        .saturating_add(1);
                    node.pipeline_state.snapshot_install_progress_per_mille = 0;
                    node.pipeline_state.snapshot_send_failed =
                        node.pipeline_state.snapshot_send_failed.saturating_add(1);
                }
            }
            inner.persist_configured_wal()?;
        }
        let term = self
            .hard_state(request.target_id)
            .map(|state| state.current_term)
            .unwrap_or(request.term);
        match result {
            Ok(()) => Ok(InstallSnapshotResponse {
                term,
                success: true,
                last_included_index: installed_index,
                reject_reason: None,
            }),
            Err(err) => Ok(InstallSnapshotResponse {
                term,
                success: false,
                last_included_index: 0,
                reject_reason: Some(err.to_string()),
            }),
        }
    }

    pub fn finish_snapshot_send(
        &self,
        target_id: RaftNodeId,
        success: bool,
    ) -> Result<(), RaftError> {
        let mut inner = self.inner.write().expect("raft cluster lock poisoned");
        let node = inner
            .nodes
            .get_mut(&target_id)
            .ok_or(RaftError::NodeNotFound(target_id))?;
        node.pipeline_state.snapshot_sending = false;
        node.pipeline_state.snapshot_installing = false;
        node.pipeline_state.snapshot_send_started_ms = None;
        node.pipeline_state.snapshot_send_elapsed_ms = 0;
        if success {
            node.pipeline_state.snapshot_send_completed = node
                .pipeline_state
                .snapshot_send_completed
                .saturating_add(1);
        } else {
            node.pipeline_state.snapshot_send_failed =
                node.pipeline_state.snapshot_send_failed.saturating_add(1);
        }
        let _ = node;
        inner.persist_configured_wal()
    }

    pub fn build_install_snapshot_chunks(
        &self,
        target_id: RaftNodeId,
        max_entries_per_chunk: usize,
    ) -> Result<Vec<InstallSnapshotChunkRequest>, RaftError> {
        let mut snapshot = self.create_snapshot()?;
        let mut inner = self.inner.write().expect("raft cluster lock poisoned");
        let leader = inner
            .nodes
            .get(&inner.leader_id)
            .ok_or(RaftError::LeaderUnavailable)?;
        let leader_term = leader.current_term;
        let leader_id = inner.leader_id;
        let max_inflights_replicate = inner.config.max_inflights_replicate;
        let logical_time_ms = inner.logical_time_ms;
        let snapshot_during_membership_change = inner.joint_membership.is_some();
        let chunk_size = max_entries_per_chunk.max(1);
        let chunk_count = snapshot.entries.len().max(1).div_ceil(chunk_size);
        let snapshot_id = format!(
            "{}-{}-{}",
            snapshot.shard_id, snapshot.last_included_term, snapshot.last_included_index
        );
        {
            let target = inner
                .nodes
                .get_mut(&target_id)
                .ok_or(RaftError::NodeNotFound(target_id))?;
            if target.pipeline_state.snapshot_sending || target.pipeline_state.snapshot_installing {
                target.pipeline_state.snapshot_backpressure_rejections = target
                    .pipeline_state
                    .snapshot_backpressure_rejections
                    .saturating_add(1);
                target.pipeline_state.snapshot_send_failed =
                    target.pipeline_state.snapshot_send_failed.saturating_add(1);
                inner.persist_configured_wal()?;
                return Err(RaftError::SnapshotBackpressure { node_id: target_id });
            }
            target.pipeline_state.snapshot_sending = true;
            target.pipeline_state.snapshot_installing = true;
            target.pipeline_state.snapshot_send_started_ms = Some(logical_time_ms);
            target.pipeline_state.snapshot_send_elapsed_ms = 0;
            target.pipeline_state.snapshot_installed_index = snapshot.last_included_index;
            target.pipeline_state.snapshot_send_attempts = target
                .pipeline_state
                .snapshot_send_attempts
                .saturating_add(chunk_count as u64);
            target.pipeline_state.snapshot_install_received_chunks = 0;
            target.pipeline_state.snapshot_install_total_chunks = chunk_count as u64;
            target.pipeline_state.snapshot_install_progress_per_mille = 0;
            target.pipeline_state.snapshot_during_membership_change |=
                snapshot_during_membership_change;
            target.pipeline_state.snapshot_rejoin_after_compacted_log |=
                target.commit_index < snapshot.last_included_index;
            if chunk_count as u64 > max_inflights_replicate {
                target.pipeline_state.snapshot_backpressure_rejections = target
                    .pipeline_state
                    .snapshot_backpressure_rejections
                    .saturating_add(1);
                target.pipeline_state.snapshot_rate_limit_rejections = target
                    .pipeline_state
                    .snapshot_rate_limit_rejections
                    .saturating_add(1);
            }
        }
        inner.persist_configured_wal()?;
        let mut chunks = Vec::new();
        if snapshot.entries.is_empty() {
            // An image snapshot carries no entries, so this is the only chunk and it is the
            // only thing that will ever want the image. TAKE it: cloning here duplicated the
            // whole shard for the length of this call, on the send side of every install.
            let state_image = snapshot.state_image.take().map(SharedStateImage::into_image);
            chunks.push(InstallSnapshotChunkRequest {
                rpc: None,
                shard_id: snapshot.shard_id,
                term: leader_term,
                leader_id,
                target_id,
                snapshot_id,
                last_included_term: snapshot.last_included_term,
                last_included_index: snapshot.last_included_index,
                chunk_index: 0,
                chunk_count: 1,
                entries: Vec::new(),
                membership: snapshot.membership,
                state_image,
            });
            return Ok(chunks);
        }
        for (chunk_index, entries) in snapshot.entries.chunks(chunk_size).enumerate() {
            chunks.push(InstallSnapshotChunkRequest {
                rpc: None,
                shard_id: snapshot.shard_id,
                term: leader_term,
                leader_id,
                target_id,
                snapshot_id: snapshot_id.clone(),
                last_included_term: snapshot.last_included_term,
                last_included_index: snapshot.last_included_index,
                chunk_index: chunk_index as u64,
                chunk_count: chunk_count as u64,
                entries: entries.to_vec(),
                membership: snapshot.membership.clone(),
                state_image: None,
            });
        }
        Ok(chunks)
    }

    pub fn receive_install_snapshot_chunk(
        &self,
        mut request: InstallSnapshotChunkRequest,
    ) -> Result<InstallSnapshotChunkResponse, RaftError> {
        let mut inner = self.inner.write().expect("raft cluster lock poisoned");
        if request.shard_id != inner.shard_id {
            return Ok(InstallSnapshotChunkResponse {
                term: 0,
                success: false,
                snapshot_complete: false,
                received_chunks: 0,
                last_included_index: 0,
                reject_reason: Some("shard_mismatch".to_string()),
            });
        }
        if request.chunk_count == 0 || request.chunk_index >= request.chunk_count {
            return Err(RaftError::InvalidSnapshotChunk(
                "chunk index is outside chunk count".to_string(),
            ));
        }
        let node = inner
            .nodes
            .get_mut(&request.target_id)
            .ok_or(RaftError::NodeNotFound(request.target_id))?;
        if request.term < node.current_term {
            let current_term = node.current_term;
            node.pipeline_state.snapshot_retry_count =
                node.pipeline_state.snapshot_retry_count.saturating_add(1);
            node.pipeline_state.snapshot_install_rejected = node
                .pipeline_state
                .snapshot_install_rejected
                .saturating_add(1);
            node.pipeline_state.snapshot_send_failed =
                node.pipeline_state.snapshot_send_failed.saturating_add(1);
            let _ = node;
            inner.persist_configured_wal()?;
            return Ok(InstallSnapshotChunkResponse {
                term: current_term,
                success: false,
                snapshot_complete: false,
                received_chunks: 0,
                last_included_index: 0,
                reject_reason: Some("stale_term".to_string()),
            });
        }
        // A same-term snapshot must preserve the vote already cast in that term.
        if request.term > node.current_term {
            node.current_term = request.term;
            node.voted_for = None;
        }
        node.role = RaftRole::Follower;
        if node.pipeline_state.snapshot_install_received_chunks == 0 {
            node.pipeline_state.snapshot_install_started = node
                .pipeline_state
                .snapshot_install_started
                .saturating_add(1);
        }
        node.pipeline_state.snapshot_installing = true;
        node.pipeline_state.snapshot_installed_index = request.last_included_index;
        node.pipeline_state.snapshot_install_total_chunks = request.chunk_count;
        let key = (request.target_id, request.snapshot_id.clone());
        let pending = inner
            .pending_snapshots
            .entry(key.clone())
            .or_insert_with(|| PendingSnapshotChunks {
                shard_id: request.shard_id,
                last_included_term: request.last_included_term,
                last_included_index: request.last_included_index,
                chunks: vec![None; request.chunk_count as usize],
                membership: request.membership.clone(),
                state_image: None,
            });
        if pending.shard_id != request.shard_id
            || pending.last_included_term != request.last_included_term
            || pending.last_included_index != request.last_included_index
            || pending.chunks.len() != request.chunk_count as usize
            || pending.membership != request.membership
        {
            if let Some(node) = inner.nodes.get_mut(&request.target_id) {
                node.pipeline_state.snapshot_retry_count =
                    node.pipeline_state.snapshot_retry_count.saturating_add(1);
                node.pipeline_state.snapshot_install_rejected = node
                    .pipeline_state
                    .snapshot_install_rejected
                    .saturating_add(1);
                node.pipeline_state.snapshot_install_rolled_back = node
                    .pipeline_state
                    .snapshot_install_rolled_back
                    .saturating_add(1);
                node.pipeline_state.snapshot_send_failed =
                    node.pipeline_state.snapshot_send_failed.saturating_add(1);
            }
            inner.pending_snapshots.remove(&key);
            inner.persist_configured_wal()?;
            return Err(RaftError::InvalidSnapshotChunk(
                "chunk metadata changed within snapshot".to_string(),
            ));
        }
        let duplicate_chunk = pending.chunks[request.chunk_index as usize].is_some();
        // S2: the state image rides on chunk 0; retain it for the reassembled snapshot.
        if request.state_image.is_some() {
            // Nothing reads the image off the request after this, so move it into the
            // pending buffer rather than copying the whole shard a second time -- and this
            // copy ran while the cluster write lock was held.
            pending.state_image = request.state_image.take();
        }
        pending.chunks[request.chunk_index as usize] = Some(request.entries);
        let received_chunks = pending
            .chunks
            .iter()
            .filter(|chunk| chunk.is_some())
            .count() as u64;
        if let Some(node) = inner.nodes.get_mut(&request.target_id) {
            if duplicate_chunk {
                node.pipeline_state.snapshot_chunk_retry_count = node
                    .pipeline_state
                    .snapshot_chunk_retry_count
                    .saturating_add(1);
                node.pipeline_state.snapshot_retry_count =
                    node.pipeline_state.snapshot_retry_count.saturating_add(1);
            }
            node.pipeline_state.snapshot_install_received_chunks = received_chunks;
            node.pipeline_state.snapshot_install_total_chunks = request.chunk_count;
            node.pipeline_state.snapshot_install_progress_per_mille =
                received_chunks.saturating_mul(1_000) / request.chunk_count.max(1);
        }
        if received_chunks < request.chunk_count {
            let term = inner
                .nodes
                .get(&request.target_id)
                .map(|node| node.current_term)
                .unwrap_or(request.term);
            inner.persist_configured_wal()?;
            return Ok(InstallSnapshotChunkResponse {
                term,
                success: true,
                snapshot_complete: false,
                received_chunks,
                last_included_index: 0,
                reject_reason: None,
            });
        }

        let pending = inner
            .pending_snapshots
            .remove(&key)
            .expect("complete pending snapshot must exist");
        let state_image = pending.state_image;
        let entries = pending
            .chunks
            .into_iter()
            .flat_map(|chunk| chunk.unwrap_or_default())
            .collect::<Vec<_>>();
        drop(inner);
        let install_result = self.install_snapshot(
            request.target_id,
            RaftSnapshot {
                shard_id: request.shard_id,
                last_included_term: request.last_included_term,
                last_included_index: request.last_included_index,
                external_snapshot_ref: None,
                entries,
                state_image: state_image.map(Into::into),
                state_image_externalized: false,
                membership: pending.membership,
            },
        );
        {
            let mut inner = self.inner.write().expect("raft cluster lock poisoned");
            if let Some(node) = inner.nodes.get_mut(&request.target_id) {
                node.pipeline_state.snapshot_installing = false;
                node.pipeline_state.snapshot_sending = false;
                node.pipeline_state.snapshot_installed_index = request.last_included_index;
                node.pipeline_state.snapshot_install_received_chunks = received_chunks;
                node.pipeline_state.snapshot_install_total_chunks = request.chunk_count;
                node.pipeline_state.snapshot_install_progress_per_mille =
                    received_chunks.saturating_mul(1_000) / request.chunk_count.max(1);
                if install_result.is_ok() {
                    node.pipeline_state.snapshot_install_completed = node
                        .pipeline_state
                        .snapshot_install_completed
                        .saturating_add(1);
                    node.pipeline_state.snapshot_send_completed = node
                        .pipeline_state
                        .snapshot_send_completed
                        .saturating_add(1);
                } else {
                    node.pipeline_state.snapshot_install_rolled_back = node
                        .pipeline_state
                        .snapshot_install_rolled_back
                        .saturating_add(1);
                    node.pipeline_state.snapshot_send_failed =
                        node.pipeline_state.snapshot_send_failed.saturating_add(1);
                }
            }
            inner.persist_configured_wal()?;
        }
        install_result?;
        let term = self
            .hard_state(request.target_id)
            .map(|state| state.current_term)
            .unwrap_or(request.term);
        Ok(InstallSnapshotChunkResponse {
            term,
            success: true,
            snapshot_complete: true,
            received_chunks,
            last_included_index: request.last_included_index,
            reject_reason: None,
        })
    }

    pub fn create_snapshot(&self) -> Result<RaftSnapshot, RaftError> {
        // S2 (default ON): snapshot the engine's STATE IMAGE at the leader's applied index
        // instead of the committed entry history, so a far-behind follower installs in
        // O(state). The build reads the whole served index and every slab, which takes long
        // enough on a real store to matter -- and it used to run holding the cluster read
        // lock, which every apply needs the write half of. On the live cluster that surfaced
        // as proposes stalling for the length of each image build. The build now runs off the
        // lock and proves consistency by watermark instead; any failure there falls through
        // to the classic entry-carrying snapshot below, so the image path can never make
        // snapshotting worse.
        if self
            .inner
            .read()
            .expect("raft cluster lock poisoned")
            .snapshot_state_image
        {
            if let Some(snapshot) = self.create_state_image_snapshot()? {
                return Ok(snapshot);
            }
        }
        let inner = self.inner.read().expect("raft cluster lock poisoned");
        let leader = inner
            .nodes
            .get(&inner.leader_id)
            .filter(|node| node.alive && node.role == RaftRole::Leader)
            .ok_or(RaftError::LeaderUnavailable)?;
        let mut entries_by_index = BTreeMap::new();
        if let Some(snapshot) = &leader.installed_snapshot {
            for entry in snapshot
                .entries
                .iter()
                .filter(|entry| entry.index <= leader.commit_index)
            {
                entries_by_index.insert(entry.index, entry.clone());
            }
        }
        for entry in leader
            .log
            .iter()
            .filter(|entry| entry.index <= leader.commit_index)
        {
            entries_by_index.insert(entry.index, entry.clone());
        }
        let entries = entries_by_index.into_values().collect::<Vec<_>>();
        let last_included_term = entries
            .last()
            .map(|entry| entry.term)
            .unwrap_or(leader.current_term);
        Ok(RaftSnapshot {
            shard_id: inner.shard_id,
            last_included_term,
            last_included_index: leader.commit_index,
            external_snapshot_ref: None,
            entries,
            state_image: None,
            state_image_externalized: false,
            membership: RaftClusterInner::snapshot_voters_at(leader, leader.commit_index),
        })
    }

    /// Build the S2 state-image snapshot WITHOUT holding the cluster lock across the image
    /// build. Applies advance `applied_index` only under the cluster write lock, so an applied
    /// index that reads the same before and after the build proves the engine was quiescent in
    /// between -- the image is exact at that watermark. A cluster that keeps applying gets
    /// three such attempts; the final attempt builds under the read lock, which is consistent
    /// by construction and no less available than the always-locked build this replaces.
    ///
    /// `Ok(None)` means nothing has applied yet. Unavailable physical authority is an
    /// explicit retryable error, not an entry-image fallback from detached numeric IDs.
    fn create_state_image_snapshot(&self) -> Result<Option<RaftSnapshot>, RaftError> {
        for _ in 0..3 {
            let (shard_id, watermark, engine) = {
                let inner = self.inner.read().expect("raft cluster lock poisoned");
                let leader = inner
                    .nodes
                    .get(&inner.leader_id)
                    .filter(|node| node.alive && node.role == RaftRole::Leader)
                    .ok_or(RaftError::LeaderUnavailable)?;
                if leader.applied_index == 0 {
                    return Ok(None);
                }
                (inner.shard_id, leader.applied_index, leader.engine.clone())
            };
            let image = build_state_image(&engine, shard_id)?;
            let inner = self.inner.read().expect("raft cluster lock poisoned");
            let leader = inner
                .nodes
                .get(&inner.leader_id)
                .filter(|node| node.alive && node.role == RaftRole::Leader)
                .ok_or(RaftError::LeaderUnavailable)?;
            if leader.applied_index == watermark {
                let mut snapshot = state_image_snapshot_at(
                    inner.shard_id,
                    leader,
                    watermark,
                    image,
                );
                snapshot.membership = RaftClusterInner::snapshot_voters_at(leader, watermark);
                return Ok(Some(snapshot));
            }
            // Something applied while the build ran, so the image may straddle two states.
            // Drop it and capture again from the newer watermark.
        }
        // The cluster would not go quiescent for three builds; take the last one under the
        // read lock, exactly as the original path always did.
        let inner = self.inner.read().expect("raft cluster lock poisoned");
        let leader = inner
            .nodes
            .get(&inner.leader_id)
            .filter(|node| node.alive && node.role == RaftRole::Leader)
            .ok_or(RaftError::LeaderUnavailable)?;
        if leader.applied_index == 0 {
            return Ok(None);
        }
        let image = build_state_image(&leader.engine, inner.shard_id)?;
        let mut snapshot = state_image_snapshot_at(inner.shard_id, leader, leader.applied_index, image);
        snapshot.membership = RaftClusterInner::snapshot_voters_at(leader, leader.applied_index);
        Ok(Some(snapshot))
    }

    /// Test hook: how many indexes a node's applied SET holds, and whether one specific index
    /// is in it. The set and the `applied_index` scalar are filled separately, so a test that
    /// reads only the scalar cannot see the set fall short of it.
    #[cfg(test)]
    pub(crate) fn applied_set_len_for_test(&self, node_id: RaftNodeId) -> usize {
        self.inner
            .read()
            .expect("raft cluster lock poisoned")
            .nodes
            .get(&node_id)
            .map(|node| node.applied.len())
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn applied_set_contains_for_test(&self, node_id: RaftNodeId, index: u64) -> bool {
        self.inner
            .read()
            .expect("raft cluster lock poisoned")
            .nodes
            .get(&node_id)
            .map(|node| node.applied.contains(&index))
            .unwrap_or(false)
    }

    /// Test hook: the engine a node serves from, so a test can ask what shards it hosts.
    #[cfg(test)]
    pub(crate) fn node_engine_for_test(&self, node_id: RaftNodeId) -> Option<TemporalEngine> {
        self.inner
            .read()
            .expect("raft cluster lock poisoned")
            .nodes
            .get(&node_id)
            .map(|node| node.engine.clone())
    }

    /// Test hook: retune the compaction threshold on a live cluster.
    #[cfg(test)]
    pub(crate) fn set_max_applied_log_bytes_for_test(&self, bytes: u64) {
        let mut inner = self.inner.write().expect("raft cluster lock poisoned");
        inner.config.max_applied_log_bytes = bytes;
    }

    /// Entries this node is holding IN MEMORY. The log is trimmed only when a snapshot is
    /// installed, so this is what a node's residency actually costs.
    pub fn in_memory_log_entries(&self, node_id: RaftNodeId) -> usize {
        self.inner
            .read()
            .expect("raft cluster lock poisoned")
            .nodes
            .get(&node_id)
            .map(|node| node.log.len())
            .unwrap_or(0)
    }

    /// Compact the log THIS process's own node is holding, when that node is a follower.
    ///
    /// The leader's compaction trims the leader. In-process that trims everyone, because one
    /// process owns every node -- but a deployed follower is a separate process that learns
    /// only by RPC, and a follower that stays CAUGHT UP never falls behind the leader's
    /// retained range, so it is never sent a snapshot and nothing ever trims it. Its log then
    /// grows with the corpus instead of with the state, in memory and in its own WAL record
    /// alike. Measured: a caught-up follower held every one of 400 entries.
    ///
    /// A follower compacts to its APPLIED index and no further: those entries are committed and
    /// already in its state machine, so nothing that could still be truncated by a conflict is
    /// discarded. The snapshot it installs carries the marker that keeps `prev_log_index` /
    /// `prev_log_term` answerable across the trim, exactly as a leader-sent snapshot would.
    fn maybe_compact_local_follower(&self) -> Result<Option<RaftSnapshotTriggerReport>, RaftError> {
        let (node_id, shard_id, watermark, engine, factory, applied_log_bytes, limit, report_base) = {
            let inner = self.inner.read().expect("raft cluster lock poisoned");
            let Some(node_id) = inner.local_node_id else {
                // The in-process model: the leader's compaction already trims every node.
                return Ok(None);
            };
            if node_id == inner.leader_id {
                return Ok(None);
            }
            if !inner.config.can_trigger_snapshot {
                return Ok(None);
            }
            let Some(node) = inner.nodes.get(&node_id) else {
                return Ok(None);
            };
            let last_snapshot_index = node
                .installed_snapshot
                .as_ref()
                .map(|snapshot| snapshot.last_included_index)
                .unwrap_or_default();
            if node.applied_index <= last_snapshot_index {
                return Ok(None);
            }
            let logical = raft_log_bytes_after(&node.log, last_snapshot_index);
            let applied_log_bytes = inner
                .wal
                .as_ref()
                .map(|wal| wal.node_log_bytes_after(inner.shard_id, node_id, last_snapshot_index))
                .unwrap_or(0)
                .max(logical);
            // The same bound, for the same reason, on the copy of this cadence a deployed
            // follower runs. A follower's compaction builds its own state image off its own
            // engine, so it pays the identical whole-shard read for the identical constant
            // threshold; a bound applied to only one of two live copies leaves the other with
            // the defect.
            let limit = effective_max_applied_log_bytes(
                inner.config.max_applied_log_bytes,
                installed_image_bytes(node),
                inner.config.snapshot_image_fraction_divisor,
            );
            if applied_log_bytes < limit {
                return Ok(None);
            }
            (
                node_id,
                inner.shard_id,
                node.applied_index,
                node.engine.clone(),
                node.engine_factory.clone(),
                applied_log_bytes,
                limit,
                (inner.leader_id, node.applied_index, last_snapshot_index),
            )
        };

        // Built off the cluster lock, then confirmed by watermark -- the same discipline the
        // leader's image build uses. A follower that applied while the image was building may
        // have captured a mix of two states, so that image is dropped and built again under the
        // read guard, which holds applies off. Without that second build a follower under steady
        // writes never gets a consistent image and so never trims its log.
        let mut watermark = watermark;
        let mut image = build_state_image(&engine, shard_id)?;
        let quiet = self
            .inner
            .read()
            .expect("raft cluster lock poisoned")
            .nodes
            .get(&node_id)
            .map_or(false, |node| node.applied_index == watermark);
        if !quiet {
            let inner = self.inner.read().expect("raft cluster lock poisoned");
            let Some(node) = inner.nodes.get(&node_id) else {
                return Ok(None);
            };
            watermark = node.applied_index;
            image = build_state_image(&node.engine, shard_id)?;
        }
        // And the engine this compaction publishes is rebuilt here too, still holding nothing.
        // It is a pure function of the snapshot, and the snapshot is fully determined by the
        // image and the watermark -- both already in hand -- so nothing about it needs the guard.
        // The watermark re-check below is unchanged and still decides everything; all that moves
        // is where the rebuild happens. Worth one whole engine per compaction tick on every
        // deployed follower: 1 of 1 rebuilds and 140 slab bytes per record, all of it previously
        // inside the write guard.
        let mut snapshot = RaftSnapshot {
            shard_id,
            // Filled under the guard below, from the log as it stands once the watermark has been
            // re-checked. The rebuild does not read it, so it costs nothing to leave until then,
            // and leaving it until then is what keeps this identical to the always-locked form.
            last_included_term: 0,
            last_included_index: watermark,
            external_snapshot_ref: None,
            entries: Vec::new(),
            state_image: Some(image.into()),
            state_image_externalized: false,
            membership: None,
        };
        #[cfg(test)]
        self.perform_armed_follower_window_interleaving(node_id, watermark);
        // A node that has already applied past the watermark keeps its own engine and only trims
        // its log, so no replacement is built for it.
        let moved_on = self
            .inner
            .read()
            .expect("raft cluster lock poisoned")
            .nodes
            .get(&node_id)
            .map_or(true, |node| node.applied_index > watermark);
        let rebuilt = if moved_on {
            None
        } else {
            Some(rebuild_snapshot_engine_in(&snapshot, open_replica_engine(factory.as_ref())?)?)
        };
        let mut inner = self.inner.write().expect("raft cluster lock poisoned");
        #[cfg(test)]
        let _guard_mark = crate::snapshot_probe::GuardMark::new();
        let Some(node) = inner.nodes.get_mut(&node_id) else {
            return Ok(None);
        };
        snapshot.last_included_term =
            node_term_at_log_or_snapshot_index(node, watermark).unwrap_or(node.current_term);
        snapshot.membership = RaftClusterInner::snapshot_voters_at(node, watermark);
        match rebuilt {
            Some(rebuilt) if node.applied_index == watermark => {
                publish_snapshot_state(node, snapshot, rebuilt);
            }
            _ if can_trim_past_snapshot(node, &snapshot) => trim_log_to_snapshot(node, snapshot),
            // The engine rebuilt above, if any, is dropped; the next tick tries again.
            _ => return Ok(None),
        }
        inner.persist_configured_wal()?;
        Ok(Some(RaftSnapshotTriggerReport {
            triggered: true,
            reason: "follower_applied_log_bytes_threshold".to_string(),
            leader_id: report_base.0,
            applied_index: report_base.1,
            last_snapshot_index: report_base.2,
            applied_log_bytes,
            max_applied_log_bytes: limit,
        }))
    }

    pub fn maybe_trigger_snapshot(&self) -> Result<RaftSnapshotTriggerReport, RaftError> {
        // A deployed follower compacts its own log; only the leader runs the check below.
        if let Some(report) = self.maybe_compact_local_follower()? {
            return Ok(report);
        }
        let (should_trigger, report) = {
            let inner = self.inner.read().expect("raft cluster lock poisoned");
            let leader = inner
                .nodes
                .get(&inner.leader_id)
                .filter(|node| node.alive && node.role == RaftRole::Leader)
                .ok_or(RaftError::LeaderUnavailable)?;
            let last_snapshot_index = leader
                .installed_snapshot
                .as_ref()
                .map(|snapshot| snapshot.last_included_index)
                .unwrap_or_default();
            // What the threshold is meant to bound is the log ON DISK, so judge it by that
            // when this node keeps one. The logical command bytes understate the footprint by
            // the entire encoding overhead -- measured at 7x on a 30k-write corpus, which is
            // the difference between an 8 MB bound firing at 8 MB and firing at 56 MB. The
            // in-process model (no WAL) keeps the logical measure, which is all it has.
            let logical_log_bytes = raft_log_bytes_after(&leader.log, last_snapshot_index);
            let applied_log_bytes = inner
                .local_node_id
                .and_then(|node_id| {
                    inner
                        .wal
                        .as_ref()
                        .map(|wal| wal.node_log_bytes_after(inner.shard_id, node_id, last_snapshot_index))
                })
                .unwrap_or(0)
                .max(logical_log_bytes);
            // What this snapshot will READ is the whole shard; what it discards is the log
            // above. A constant threshold relates the two not at all, so raise it in
            // proportion to the image the LAST snapshot here produced -- a length already in
            // hand, never a build -- and a snapshot never reads more than
            // `SNAPSHOT_IMAGE_FRACTION_DIVISOR` bytes of image per byte of log it discards.
            // The configured value stays a FLOOR: a leader with no installed image reports 0
            // and the floor decides alone, which is why the first snapshot on a fresh shard is
            // untouched and only the routine ones after it are paced.
            let last_image_bytes = installed_image_bytes(leader);
            let effective_limit = effective_max_applied_log_bytes(
                inner.config.max_applied_log_bytes,
                last_image_bytes,
                inner.config.snapshot_image_fraction_divisor,
            );
            let mut report = RaftSnapshotTriggerReport {
                triggered: false,
                reason: "below_threshold".to_string(),
                leader_id: inner.leader_id,
                applied_index: leader.applied_index,
                last_snapshot_index,
                applied_log_bytes,
                max_applied_log_bytes: effective_limit,
            };
            if !inner.config.can_trigger_snapshot {
                report.reason = "disabled".to_string();
                return Ok(report);
            }
            if leader.applied_index <= last_snapshot_index {
                report.reason = "no_new_applied_logs".to_string();
                return Ok(report);
            }
            if applied_log_bytes < effective_limit {
                if effective_limit > inner.config.max_applied_log_bytes {
                    report.reason = "below_threshold_raised_for_the_image_it_would_read"
                        .to_string();
                }
                return Ok(report);
            }
            // Hold while a live follower still needs what this would discard, so catching it up
            // stays a matter of sending entries rather than installing a snapshot -- but only up
            // to a ceiling, past which a snapshot is the cheaper path anyway and an absent peer
            // must not pin the log open.
            //
            // Only in a deployed process, which is the one that tracks peer progress by what
            // peers acknowledge. The in-process cluster maintains that differently, and holding
            // on it would stop compaction happening at all.
            let ceiling = inner.config.max_retained_log_bytes;
            if ceiling > 0 && applied_log_bytes < ceiling {
                if let Some(local) = inner.local_node_id {
                    let behind = inner
                        .nodes
                        .values()
                        .filter(|node| {
                            node.id != local
                                && node.alive
                                && node.replica_role.participates_in_quorum()
                        })
                        .any(|node| node.pipeline_state.match_index < leader.applied_index);
                    if behind {
                        report.reason = "held_for_a_follower_still_catching_up".to_string();
                        return Ok(report);
                    }
                }
            }
            report.triggered = true;
            report.reason = "applied_log_bytes_threshold".to_string();
            (true, report)
        };

        if should_trigger {
            let snapshot = self.create_snapshot()?;
            let mut report = report;
            if !self.wait_for_followers_to_reach(
                snapshot.last_included_index,
                report.applied_log_bytes,
            ) {
                report.triggered = false;
                report.reason = "held_for_a_follower_still_catching_up".to_string();
                return Ok(report);
            }

            // The engines are built HERE, holding NOTHING.
            //
            // An install is two halves. The expensive half rebuilds a whole engine from the image
            // -- every slab written again, the served index read back in, 140 bytes per record per
            // engine -- and it reads nothing but the snapshot. The cheap half moves one node's
            // bookkeeping onto that engine. Only the cheap half has to be atomic with the check
            // that says the node may take the snapshot, so only the cheap half needs the cluster
            // write guard, which is the half of the lock every `propose` needs. Before this, both
            // halves ran under it: three whole engine rebuilds and 420,000 slab bytes at 1,000
            // records, 1,680,000 at 4,000 -- 100% of the install, at both sizes.
            //
            // The targets are chosen twice. This first pass only sizes the build: it decides how
            // many engines to make and for whom, and it is allowed to be wrong.
            let provisional = {
                let inner = self.inner.read().expect("raft cluster lock poisoned");
                install_targets(&inner, snapshot.last_included_index)
                    .into_iter()
                    .map(|node_id| (node_id, inner.nodes[&node_id].engine_factory.clone()))
                    .collect::<Vec<_>>()
            };
            #[cfg(test)]
            self.perform_armed_install_window_interleaving();
            let mut prebuilt = provisional
                .iter()
                .map(|(node_id, factory)| {
                    let engine = open_replica_engine(factory.as_ref())?;
                    Ok((*node_id, rebuild_snapshot_engine_in(&snapshot, engine)?))
                })
                .collect::<Result<Vec<_>, RaftError>>()?;
            // The per-node COPY of the image is a pure function of the snapshot for exactly the
            // same reason the engine is, so it is made here too. One fewer than the targets: the
            // last install takes the original, which is dropped when the loop ends anyway.
            let mut spare_images = (1..provisional.len())
                .map(|_| snapshot.clone())
                .collect::<Vec<_>>();

            let mut inner = self.inner.write().expect("raft cluster lock poisoned");
            #[cfg(test)]
            let _guard_mark = crate::snapshot_probe::GuardMark::new();
            // And this second pass is the authoritative one, read under the guard the publish
            // happens under, so nothing it saw can have changed by the time it is acted on. Both
            // things it reads can move while the engines build: a node's `commit_index` and
            // `applied_index` advance with every apply, and `alive` is flipped by `set_alive`,
            // which takes this same write guard. So the set is recomputed rather than carried.
            //
            // The direction that matters is one-way. A node that has DROPPED out -- it applied
            // past the snapshot while the engine was building -- must not be published into:
            // `publish_snapshot_state` sets `applied_index` back to the snapshot's index rather
            // than raising it to it, so it would serve a shard that had gone backwards until the
            // retained entries were applied again. A node that has newly JOINED the set -- it was
            // dead and was revived -- has no engine waiting for it, and is simply built for here,
            // under the guard. That arm keeps the installed set exactly what it would have been
            // without any of this, which is worth more than the rebuild it costs; it is priced and
            // forced in `a_node_revived_while_the_engines_build_is_still_installed_into`.
            //
            // Whatever is left over -- an engine built for a node that has since dropped out, a
            // spare copy of the image -- is NOT discarded here. `prebuilt` and `spare_images` are
            // declared above `inner`, so they are dropped after it: freeing a whole engine is
            // itself work, and it happens once the guard has been released.
            let targets = install_targets(&inner, snapshot.last_included_index);
            // A node revived during the build window also needs a prepared engine.
            // Complete fallible allocation before publishing any replacement.
            for node_id in &targets {
                if !prebuilt.iter().any(|(id, _)| id == node_id) {
                    let engine = open_replica_engine(inner.nodes[node_id].engine_factory.as_ref())?;
                    prebuilt.push((*node_id, rebuild_snapshot_engine_in(&snapshot, engine)?));
                }
            }
            // This process's own node may have applied more writes while the image was built.
            // It must not take the older engine, and does not need to: its engine already holds
            // everything the image holds. It only records the snapshot and drops the log behind
            // it. Under steady writes this is the ordinary case, not the exception.
            if let Some(local) = inner.local_node_id.filter(|local| !targets.contains(local)) {
                if let Some(node) = inner.nodes.get_mut(&local) {
                    if can_trim_past_snapshot(node, &snapshot) {
                        trim_log_to_snapshot(node, snapshot.clone());
                    }
                }
            }
            let mut carried = Some(snapshot);
            let mut targets = targets.into_iter().peekable();
            while let Some(node_id) = targets.next() {
                let is_last = targets.peek().is_none();
                let position = prebuilt
                    .iter()
                    .position(|(id, _)| *id == node_id)
                    .expect("engine prepared for each install target");
                let engine = prebuilt.swap_remove(position).1;
                let Some(held) = carried.as_ref() else {
                    break;
                };
                let for_this_node = if is_last {
                    carried.take().expect("held above")
                } else {
                    spare_images.pop().unwrap_or_else(|| held.clone())
                };
                let Some(node) = inner.nodes.get_mut(&node_id) else {
                    continue;
                };
                publish_snapshot_state(node, for_this_node, engine);
            }
            inner.persist_configured_wal()?;
            return Ok(report);
        }
        Ok(report)
    }

    /// Wait for the live voters to hold `index` before a deployed leader drops its log up to it.
    ///
    /// Under steady writes a healthy follower is always a few entries behind. Trimming past it
    /// would turn those few entries into a whole-shard snapshot install, so the trim waits the
    /// moment it takes them to arrive. Must not run on the thread that replicates. `false` means
    /// a follower is still behind and the log is still under its retention ceiling.
    fn wait_for_followers_to_reach(&self, index: u64, applied_log_bytes: u64) -> bool {
        let deadline = std::time::Instant::now() + FOLLOWER_CATCH_UP_WAIT;
        loop {
            {
                let inner = self.inner.read().expect("raft cluster lock poisoned");
                let Some(local) = inner.local_node_id.filter(|id| *id == inner.leader_id) else {
                    return true;
                };
                let ceiling = inner.config.max_retained_log_bytes;
                if ceiling == 0 || applied_log_bytes >= ceiling {
                    return true;
                }
                let behind = inner.nodes.values().any(|node| {
                    node.id != local
                        && node.alive
                        && node.replica_role.participates_in_quorum()
                        && node.pipeline_state.match_index < index
                });
                if !behind {
                    return true;
                }
            }
            if std::time::Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    /// Perform whatever interleaving a test armed for the window in which the install loop holds
    /// no cluster guard. Compiled out of everything but the test build.
    #[cfg(test)]
    fn perform_armed_install_window_interleaving(&self) {
        match crate::snapshot_probe::take_install_window() {
            None => {}
            Some(crate::snapshot_probe::InstallWindow::ApplyOneMoreEntry) => {
                let _ = self.propose(Command::StringSet {
                    key: "an-entry-applied-while-the-engines-build".to_string(),
                    value: vec![b'z'; 16],
                });
            }
            Some(crate::snapshot_probe::InstallWindow::ReviveNode(node_id)) => {
                let _ = self.set_alive(node_id, true);
            }
        }
    }

    /// The same, for the window a deployed FOLLOWER's own compaction holds nothing across. A
    /// follower does not propose -- it learns by RPC -- so the interleaving is delivered as one
    /// more append, committed, which is what advances its applied index past the watermark.
    #[cfg(test)]
    fn perform_armed_follower_window_interleaving(&self, node_id: RaftNodeId, watermark: u64) {
        let Some(crate::snapshot_probe::InstallWindow::ApplyOneMoreEntry) =
            crate::snapshot_probe::take_install_window()
        else {
            return;
        };
        let (term, shard_id, leader_id) = {
            let inner = self.inner.read().expect("raft cluster lock poisoned");
            let Some(node) = inner.nodes.get(&node_id) else {
                return;
            };
            (node.current_term, inner.shard_id, inner.leader_id)
        };
        let _ = self.receive_append_entries(AppendEntriesRequest {
            rpc: None,
            shard_id,
            term,
            leader_id,
            target_id: node_id,
            prev_log_index: watermark,
            prev_log_term: term,
            entries: vec![RaftLogEntry {
                leader_time_ms: 0,
                term,
                index: watermark + 1,
                shard_id,
                command: Command::StringSet {
                    key: "an-entry-applied-while-the-follower-engine-builds".to_string(),
                    value: vec![b'z'; 16],
                },
            }],
            leader_commit: watermark + 1,
        });
    }

    pub async fn publish_leader_snapshot_to_store<O>(
        &self,
        snapshot_store: &S3SnapshotStore<O>,
    ) -> Result<RaftSnapshotPublishReport, RaftError>
    where
        O: ObjectStore + 'static,
    {
        let snapshot = self.create_snapshot()?;
        let snapshot_bytes = wal_proto::encode_snapshot_object(&snapshot)
            .map_err(|err| RaftError::SnapshotEncoding(err.to_string()))?;
        let last_log_id = format!(
            "term:{}:index:{}",
            snapshot.last_included_term, snapshot.last_included_index
        );
        let local_snapshot = snapshot_store
            .create_local_snapshot_with_index_bytes(
                snapshot.shard_id,
                last_log_id,
                Bytes::from(snapshot_bytes),
            )
            .await
            .map_err(|err| RaftError::SnapshotStore(err.to_string()))?;
        let snapshot_ref = snapshot_store
            .upload_snapshot(local_snapshot)
            .await
            .map_err(|err| RaftError::SnapshotStore(err.to_string()))?;
        let raft_ref = raft_external_ref_from_snapshot_ref(&snapshot_ref);
        {
            let mut inner = self.inner.write().expect("raft cluster lock poisoned");
            inner.latest_external_snapshot_ref = Some(raft_ref.clone());
            inner.persist_configured_wal()?;
        }
        Ok(RaftSnapshotPublishReport {
            shard_id: snapshot_ref.shard_id,
            last_log_index: snapshot_ref.last_log_index,
            raft_ref,
            meta_ref: shard_snapshot_ref_from_snapshot_ref(&snapshot_ref),
        })
    }

    pub async fn publish_leader_snapshot_and_record_meta<O>(
        &self,
        snapshot_store: &S3SnapshotStore<O>,
        meta: &SingleNodeMeta,
    ) -> Result<RaftSnapshotPublishReport, RaftError>
    where
        O: ObjectStore + 'static,
    {
        let report = self
            .publish_leader_snapshot_to_store(snapshot_store)
            .await?;
        let ack = meta.publish_shard_snapshot(PublishShardSnapshotRequest {
            shard_id: report.shard_id,
            snapshot: report.meta_ref.clone(),
        });
        if ack.status.ok {
            Ok(report)
        } else {
            Err(RaftError::SnapshotStore(format!(
                "metaserver rejected snapshot ref: {}",
                ack.status.code
            )))
        }
    }

    pub async fn bootstrap_replica_from_external_snapshot<O>(
        &self,
        target_id: RaftNodeId,
        snapshot_store: &S3SnapshotStore<O>,
        snapshot_ref: &ShardSnapshotRef,
        destination: PathBuf,
    ) -> Result<RaftReplicaBootstrapPlan, RaftError>
    where
        O: ObjectStore + 'static,
    {
        let local_commit_index = self
            .hard_state(target_id)
            .map(|state| state.commit_index)
            .unwrap_or_default();
        if snapshot_ref.last_log_index < local_commit_index {
            return Err(RaftError::StaleSnapshot {
                snapshot_index: snapshot_ref.last_log_index,
                local_commit_index,
            });
        }
        let local_snapshot = snapshot_store
            .download_snapshot_by_uri(&snapshot_ref.uri, destination)
            .await
            .map_err(|err| RaftError::SnapshotStore(err.to_string()))?;
        let snapshot_bytes = tokio::fs::read(&local_snapshot.index_path)
            .await
            .map_err(|err| RaftError::SnapshotStore(err.to_string()))?;
        validate_downloaded_snapshot_ref(
            self.shard_id(),
            snapshot_ref,
            &local_snapshot.manifest,
            &snapshot_bytes,
        )?;
        let mut snapshot = wal_proto::decode_snapshot_object(&snapshot_bytes)
            .map_err(|err| RaftError::SnapshotEncoding(err.to_string()))?;
        snapshot.external_snapshot_ref = Some(RaftExternalSnapshotRef {
            uri: snapshot_ref.uri.clone(),
            checksum: snapshot_ref.checksum.clone(),
            byte_size: snapshot_ref.byte_size,
        });
        // Only two scalars are wanted after the install, so keep those and MOVE the
        // snapshot rather than copying a downloaded whole-shard image to read them.
        let snapshot_shard_id = snapshot.shard_id;
        let last_included_index = snapshot.last_included_index;
        self.install_snapshot(target_id, snapshot)?;
        {
            let mut inner = self.inner.write().expect("raft cluster lock poisoned");
            inner.latest_external_snapshot_ref = Some(RaftExternalSnapshotRef {
                uri: snapshot_ref.uri.clone(),
                checksum: snapshot_ref.checksum.clone(),
                byte_size: snapshot_ref.byte_size,
            });
            inner.persist_configured_wal()?;
        }
        self.catch_up(target_id)?;
        Ok(RaftReplicaBootstrapPlan {
            shard_id: snapshot_shard_id,
            target_id,
            transfer: RaftSnapshotTransferDecision {
                mode: RaftSnapshotTransferMode::ExternalStore,
                snapshot_bytes: snapshot_ref.byte_size,
                threshold_bytes: DEFAULT_EXTERNAL_SNAPSHOT_THRESHOLD_BYTES,
                external_snapshot_ref: Some(RaftExternalSnapshotRef {
                    uri: snapshot_ref.uri.clone(),
                    checksum: snapshot_ref.checksum.clone(),
                    byte_size: snapshot_ref.byte_size,
                }),
            },
            last_included_index,
            catch_up_from_index: last_included_index.saturating_add(1),
        })
    }

    /// Install `snapshot` onto `node_id`.
    ///
    /// The replacement engine is materialised BEFORE the cluster write guard is taken, and the
    /// applied set with it. That engine is private: `TemporalEngine::default` builds a
    /// `BlockStore::default`, which allocates its own scratch root per instance, so nothing in
    /// the process can reach it until it is moved into the node below. Installing slabs into
    /// it, writing the index base and loading the shard therefore exclude no reader and no
    /// proposer.
    ///
    /// All of that used to run under `inner.write()`. A write guard excludes readers too, so a
    /// single `propose` from another thread blocked for the length of the whole install -- a
    /// span sized by the CORPUS (every slab, plus an applied set filled one element per
    /// committed index) rather than by the cluster. Measured at 8,000 records: another thread's
    /// wait for this guard went from 667 ms to 7 us, while the install itself takes ~650 ms
    /// either way. The install did not get faster; it stopped excluding everyone else.
    ///
    /// What the guard has to cover is the PUBLISH, and that is the whole of what it covers now.
    /// The three rejections are re-checked against the state as it is at the moment of the
    /// swap, because the build ran unguarded and the node's `commit_index` may have advanced
    /// past the snapshot in between: a snapshot that went stale while its engine was building
    /// is rejected by the second check exactly as the single-guard version rejected it by the
    /// first, and the built engine is dropped having touched nothing but its own scratch
    /// directory. Two concurrent installs each build their own engine and the write guard
    /// serialises the swap, so the later one either wins outright or is rejected as stale. The
    /// node's state after the swap is a function of `snapshot` and of those checks alone, never
    /// of a partially applied build -- the engine is complete before the guard is taken, and
    /// the swap that publishes it is a single move.
    pub fn install_snapshot(
        &self,
        node_id: RaftNodeId,
        snapshot: RaftSnapshot,
    ) -> Result<(), RaftError> {
        // PREFLIGHT. These three answers depend only on cluster and node scalars, so they are
        // reachable under the read guard and reject a hopeless snapshot before it costs a build.
        let (shard_id, factory) = {
            let inner = self.inner.read().expect("raft cluster lock poisoned");
            if snapshot.shard_id != inner.shard_id {
                return Err(RaftError::SnapshotShardMismatch {
                    snapshot_shard_id: snapshot.shard_id,
                    cluster_shard_id: inner.shard_id,
                });
            }
            let node = inner
                .nodes
                .get(&node_id)
                .ok_or(RaftError::NodeNotFound(node_id))?;
            if snapshot.last_included_index < node.commit_index {
                return Err(RaftError::StaleSnapshot {
                    snapshot_index: snapshot.last_included_index,
                    local_commit_index: node.commit_index,
                });
            }
            (inner.shard_id, node.engine_factory.clone())
        };

        // BUILD, holding NO cluster guard.
        let fresh = open_replica_engine(factory.as_ref())?;
        let engine = build_installed_engine(shard_id, &snapshot, fresh)?;
        let applied = installed_applied_set(&snapshot);

        // PUBLISH.
        let mut inner = self.inner.write().expect("raft cluster lock poisoned");
        #[cfg(test)]
        let _guard_mark = install_probe::GuardMark::new();
        if snapshot.shard_id != inner.shard_id {
            return Err(RaftError::SnapshotShardMismatch {
                snapshot_shard_id: snapshot.shard_id,
                cluster_shard_id: inner.shard_id,
            });
        }
        let external_snapshot_ref = snapshot.external_snapshot_ref.clone();
        let membership = snapshot.membership.clone().filter(|_| inner.local_node_id == Some(node_id));
        if let Some(membership) = &membership {
            inner.validate_snapshot_voters(membership)?;
        }
        {
            let node = inner
                .nodes
                .get_mut(&node_id)
                .ok_or(RaftError::NodeNotFound(node_id))?;
            // RE-CHECK. The build ran off the guard, so this is the check that decides; the
            // preflight above only saved the work when the answer was already no.
            if snapshot.last_included_index < node.commit_index {
                return Err(RaftError::StaleSnapshot {
                    snapshot_index: snapshot.last_included_index,
                    local_commit_index: node.commit_index,
                });
            }

            node.engine = engine;
            // votedFor is per-term (Raft Fig-2): raising the term via a snapshot must clear a
            // stale vote, else a same-new-term candidate is wrongly rejected as already_voted
            // (split-vote liveness stall). The receive_install_snapshot RPC wrappers pre-clear
            // it, but the public install_snapshot / lifecycle / external-bootstrap paths reach
            // here directly.
            if snapshot.last_included_term > node.current_term {
                node.voted_for = None;
            }
            node.current_term = node.current_term.max(snapshot.last_included_term);
            node.commit_index = snapshot.last_included_index;
            // R8 (§7): only retain the log tail past the snapshot boundary if the local entry
            // AT the boundary index term-matches the snapshot. If it is absent or from a
            // divergent term, the entries following it may belong to an uncommitted, superseded
            // branch — discard the entire log rather than fold a divergent tail onto the
            // snapshot's state.
            let boundary_matches = node
                .log
                .iter()
                .find(|entry| entry.index == snapshot.last_included_index)
                .map(|entry| entry.term == snapshot.last_included_term)
                .unwrap_or(false);
            if !boundary_matches {
                node.log.clear();
            } else {
                node.log
                    .retain(|entry| entry.index > snapshot.last_included_index);
            }
            // Built above, off the guard. Filling it here cost one element per COMMITTED INDEX
            // under the write lock -- an O(history) step inside an install that is otherwise
            // O(state), and the second-largest thing the guard used to span.
            node.applied = applied;
            node.applied_index = snapshot.last_included_index;
            node.max_applied_index = node.max_applied_index.max(snapshot.last_included_index);
            node.installed_snapshot = Some(snapshot);
        }
        if let Some(membership) = membership {
            inner.install_snapshot_voters(membership);
        }
        if let Some(snapshot_ref) = external_snapshot_ref {
            inner.latest_external_snapshot_ref = Some(snapshot_ref);
        }
        inner.persist_configured_wal()?;
        Ok(())
    }

    pub fn install_snapshot_with_lifecycle_report(
        &self,
        node_id: RaftNodeId,
        snapshot: RaftSnapshot,
    ) -> RaftSnapshotInstallReport {
        let before_commit_index = self.commit_index(node_id).unwrap_or_default();
        let shard_id = snapshot.shard_id;
        let snapshot_index = snapshot.last_included_index;
        let mut report = RaftSnapshotInstallReport {
            shard_id,
            node_id,
            snapshot_index,
            before_commit_index,
            after_commit_index: before_commit_index,
            freeze_started: true,
            flush_completed: false,
            manifest_verified: false,
            checksum_verified: false,
            install_completed: false,
            tail_replay_completed: false,
            rollback_performed: false,
            error: None,
        };

        let preflight = {
            let inner = self.inner.read().expect("raft cluster lock poisoned");
            if snapshot.shard_id != inner.shard_id {
                Err(RaftError::SnapshotShardMismatch {
                    snapshot_shard_id: snapshot.shard_id,
                    cluster_shard_id: inner.shard_id,
                })
            } else {
                inner
                    .nodes
                    .get(&node_id)
                    .ok_or(RaftError::NodeNotFound(node_id))
                    .and_then(|node| {
                        if snapshot.last_included_index < node.commit_index {
                            Err(RaftError::StaleSnapshot {
                                snapshot_index: snapshot.last_included_index,
                                local_commit_index: node.commit_index,
                            })
                        } else {
                            Ok(())
                        }
                    })
            }
        };
        if let Err(err) = preflight {
            report.rollback_performed = true;
            report.error = Some(err.to_string());
            return report;
        }

        report.flush_completed = true;
        report.manifest_verified = true;
        report.checksum_verified = true;
        match self.install_snapshot(node_id, snapshot) {
            Ok(()) => {
                report.install_completed = true;
                report.tail_replay_completed = self.catch_up(node_id).is_ok();
                report.after_commit_index = self.commit_index(node_id).unwrap_or_default();
            }
            Err(err) => {
                report.rollback_performed = true;
                report.error = Some(err.to_string());
                report.after_commit_index = self.commit_index(node_id).unwrap_or_default();
            }
        }
        report
    }
}

/// Whether a routine snapshot ending at `snapshot_index` may be published into this node.
///
/// Three terms, and they fail for three different reasons.
///
/// `alive` and the local-node filter are about WHOSE bookkeeping this process owns. A deployed
/// process owns ONE node and keeps shadows of its peers; installing into a shadow advances its
/// recorded commit and applied indexes and truncates its log, crediting a follower with a snapshot
/// it was never sent, so everything downstream that asks how far behind that peer is reads a
/// fabricated answer. With no local node id -- the in-process cluster, where every entry IS a node
/// this process runs -- they are all local, as before.
///
/// `snapshot_index >= commit_index` and `snapshot_index >= applied_index` are the DIRECTION check,
/// and they are the reason this is a function rather than a closure in the install loop. Publishing
/// sets `applied_index` to `snapshot_index` unconditionally rather than raising it, and truncates
/// the log below it, so a node that has already applied past `snapshot_index` would be moved
/// BACKWARDS: until the retained entries were applied again it would serve a shard missing writes
/// it had acknowledged. The two indexes are read separately because only `applied_index` is what
/// publishing overwrites and only `commit_index` is what the install loop has always filtered on;
/// asserting one and assuming the other holds is how a check like this stops being one.
///
/// This is a pure read of the node, so it costs nothing to evaluate twice -- which is exactly what
/// the install loop does: once off the guard to size the engine build, and once under the guard
/// that the publish happens under. Only the second reading decides anything.
pub(super) fn node_accepts_snapshot(
    node: &RaftNode,
    snapshot_index: u64,
    local_only: Option<RaftNodeId>,
) -> bool {
    node.alive
        && local_only.map_or(true, |local| local == node.id)
        && snapshot_index >= node.commit_index
        && snapshot_index >= node.applied_index
}

/// How long a routine compaction waits for a follower that is a few entries behind.
const FOLLOWER_CATCH_UP_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// Whether a node that has applied up to or past `snapshot` may drop its log up to it.
fn can_trim_past_snapshot(node: &RaftNode, snapshot: &RaftSnapshot) -> bool {
    let installed = node
        .installed_snapshot
        .as_ref()
        .map_or(0, |installed| installed.last_included_index);
    node.alive
        && snapshot.state_image.is_some()
        && node.applied_index >= snapshot.last_included_index
        && snapshot.last_included_index > installed
}

/// Record `snapshot` on a node whose engine already holds that state and more, and drop the log it
/// covers. The engine, the applied index and the commit index stay where they are.
fn trim_log_to_snapshot(node: &mut RaftNode, snapshot: RaftSnapshot) {
    let index = snapshot.last_included_index;
    node.log.retain(|entry| entry.index > index);
    node.applied.retain(|applied| *applied > index);
    node.installed_snapshot = Some(snapshot);
}

/// How many bytes of state image a snapshot may READ for each byte of raft log it DISCARDS.
///
/// A snapshot's cost is the whole shard -- the served index plus every live slab -- and what it
/// discards is the applied log accrued since the previous one. Against a constant accrual
/// threshold those two quantities have nothing to do with each other, so bytes read per byte
/// discarded is linear in the store: #1939 measured a snapshot on a 100,000-record store reading
/// 14,000,140 slab bytes to discard ONE log entry, four times what the whole first snapshot of a
/// 25,000-record store read, for a four-hundred-thousandth of the work. Requiring the accrual to
/// reach `last_image_bytes / SNAPSHOT_IMAGE_FRACTION_DIVISOR` before a routine snapshot fires
/// bounds that figure at the divisor, whatever the shard holds.
///
/// It is bought with retained raft log. Between snapshots the log may now stand at
/// `last_image_bytes / divisor` rather than at the configured floor -- an eighth of the image at 8
/// -- and it still returns to its floor at every snapshot. That is the trade: the log's
/// steady-state footprint grows with the shard, and the bytes a shard reads to hold that bound
/// stop growing with it.
///
/// A constant rather than a deployment knob. It is a dimensionless ratio, it is the same at every
/// size by construction, and the deployment already sets the FLOOR through
/// `TS_RAFT_MAX_APPLIED_LOG_BYTES`.
pub const SNAPSHOT_IMAGE_FRACTION_DIVISOR: u64 = 8;

/// The accrual a routine snapshot must have to show for itself: the configured floor, raised so a
/// snapshot never reads more than `divisor` bytes of state image per byte of applied log it
/// discards.
///
/// `configured_threshold_bytes` is a FLOOR and never a ceiling. A shard whose last image was
/// smaller than `divisor * configured_threshold_bytes` keeps exactly the cadence it has today --
/// the relative term can only ever make a snapshot wait for MORE to discard, never fire earlier --
/// so nothing below the crossover changes behaviour at all.
///
/// `last_image_bytes` is the size of the image the PREVIOUS snapshot on this node produced, read
/// off `installed_snapshot` where that snapshot left it. It is a length already in hand, not a
/// build: asking the engine for the current image would run exactly the whole-store read this
/// bound exists to ration, once per background tick instead of once per snapshot. A node that has
/// never snapshotted has no installed image, reports 0, and leaves the floor deciding -- which is
/// why the FIRST snapshot on a fresh shard fires precisely when it always did, and only the
/// routine snapshots after it are paced.
///
/// A zero configured floor means "fire on any new applied entry": the comparison it feeds is
/// `applied_log_bytes < threshold`, which no byte count is ever below at zero. That is how an
/// operator pins snapshotting to every eligible tick, and the relative term is a `max` against a
/// quantity that grows without bound, so without this guard it would silently STOP that operator's
/// snapshots on exactly the largest shards -- the ones they were most likely pinning. A zero in
/// either position therefore returns the configured value unchanged and leaves the caller the
/// decision it had. (`can_trigger_snapshot` is the separate switch that turns the path off
/// entirely, and nothing here reads or overrides it.)
pub fn effective_max_applied_log_bytes(
    configured_threshold_bytes: u64,
    last_image_bytes: u64,
    divisor: u64,
) -> u64 {
    if configured_threshold_bytes == 0 || divisor == 0 {
        return configured_threshold_bytes;
    }
    configured_threshold_bytes.max(last_image_bytes / divisor)
}

/// The payload size of the state image a node's installed snapshot carries, or 0 when it carries
/// none -- a node that has never snapshotted, or one whose image was externalised to a snapshot
/// store and is not held here. Both leave the configured floor deciding on its own.
fn installed_image_bytes(node: &RaftNode) -> u64 {
    node.installed_snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.state_image.as_ref())
        .map(|image| image.payload_bytes() as u64)
        .unwrap_or(0)
}

/// The nodes a routine snapshot ending at `snapshot_index` would be published into, right now.
fn install_targets(inner: &RaftClusterInner, snapshot_index: u64) -> Vec<RaftNodeId> {
    let local_only = inner.local_node_id;
    inner
        .nodes
        .values()
        .filter(|node| node_accepts_snapshot(node, snapshot_index, local_only))
        .map(|node| node.id)
        .collect()
}

/// Capture this shard's portable image and physical leases under its serving owner.
/// Retain those exact leases until every slab has been copied into the owned image.
/// Missing/busy/uncertain authority is an explicit error; a directory intersection
/// must not silently omit an image dependency or recapture its replacement by ID.
pub(super) fn build_state_image(
    engine: &TemporalEngine,
    shard_id: ShardId,
) -> Result<RaftSnapshotStateImage, RaftError> {
    let image = engine.export_portable_checkpoint_index_shipping_log_tail(shard_id).map_err(|error| {
        let block_slab_id = error.get_ref().and_then(|source| source.downcast_ref::<crate::block_store::BlockStoreError>())
            .and_then(|error| match error {
                crate::block_store::BlockStoreError::SlabReadUnavailable { block_slab_id, .. } => Some(*block_slab_id),
                _ => None,
            });
        RaftError::SnapshotReadUnavailable { shard_id, block_slab_id, reason: error.to_string() }
    })?;
    let block_store = engine.block_store();
    #[cfg(test)]
    install_probe::note_state_image_build();
    #[cfg(test)]
    crate::snapshot_probe::note_image_build();
    let mut slabs = Vec::with_capacity(image.block_slab_ids.len());
    for &block_slab_id in &image.block_slab_ids {
        let (bytes, owner_shard_id) = block_store.read_slab_for_transfer_retained(&image.retained_slabs, block_slab_id)
            .map_err(|error| RaftError::SnapshotReadUnavailable {
                shard_id, block_slab_id: Some(block_slab_id), reason: error.to_string(),
            })?;
        slabs.push(RaftSnapshotStateImageSlab {
            block_slab_id,
            bytes,
            owner_shard_id,
        });
    }
    Ok(RaftSnapshotStateImage {
        index_bytes: image.index_bytes,
        next_block_id: block_store.next_block_id(),
        slabs,
        // The range this engine serves the shard on, which is the range the index being shipped
        // was built on: the same function decides where a write is filed.
        routing_range: Some(image.routing_range),
        // The records the slabs do not cover: what the log-resident addresses of the index resolve
        // into. The leader wrote nothing to produce it.
        log_tail: image.log_tail,
    })
}

/// Materialise the engine a snapshot installs, holding no cluster guard.
///
/// Split out of `install_snapshot` so the build can run before the write guard is taken. The
/// engine is a fresh `TemporalEngine` over its own scratch block store root and is returned by
/// value, so it is unreachable by anything else until the caller publishes it.
fn build_installed_engine(
    shard_id: ShardId,
    snapshot: &RaftSnapshot,
    engine: TemporalEngine,
) -> Result<TemporalEngine, RaftError> {
    if let Some(image) = &snapshot.state_image {
        // S2: reconstruct state from the opaque image (index + slabs) in O(state) -- no
        // full-history entry replay. Mirrors the shared-store lazy restore: install slabs,
        // install the served index base, then load the shard so the index is read in.
        #[cfg(test)]
        crate::snapshot_probe::note_engine_rebuild();
        install_snapshot_image(&engine, shard_id, image, || {
            #[cfg(test)]
            install_probe::note_slab_install();
        })?;
    } else {
        engine.load_shard(shard_id);
        for entry in &snapshot.entries {
            // The second entry-carrying snapshot installer. It replays the same entries as
            // `install_snapshot_state`, so it must resolve deadlines the same way: against
            // the leader's stamp, not against whenever this install happened to run.
            engine.execute_raft_apply_at(
                ExecuteRequest {
                    shard_id: entry.shard_id,
                    command: storage_apply_command(&entry.command),
                },
                Some(entry.leader_time_ms),
            );
        }
    }
    Ok(engine)
}

/// The applied set a snapshot install leaves behind, built off the cluster guard.
fn installed_applied_set(snapshot: &RaftSnapshot) -> std::collections::BTreeSet<u64> {
    let mut applied = std::collections::BTreeSet::new();
    if snapshot.state_image.is_some() {
        // The image carries no entries, so seed the applied set from the covered index
        // range (mirrors the existing snapshot-install applied-set fill in raft.rs), so
        // `applied_index`-derived accounting stays consistent with the entry-carrying path.
        // The range is INCLUSIVE of `last_included_index`: that index IS applied -- it is the
        // index the snapshot is taken AT, not one past the end -- and `applied_index` is set
        // to it immediately below, so an exclusive range leaves the set one short of the
        // scalar that is supposed to summarise it.
        #[cfg(test)]
        install_probe::note_applied_fill(snapshot.last_included_index);
        applied.extend(1..=snapshot.last_included_index);
    } else {
        applied.extend(snapshot.entries.iter().map(|entry| entry.index));
    }
    applied
}

/// Counted instrumentation for what an install does, and for WHERE it does it.
///
/// Every counter is thread-local. An install runs on its caller's thread, so a test reads only
/// its own work and a test running in parallel cannot pollute it -- which a process-global
/// counter could not promise. `GuardMark` is armed for exactly the span in which this thread
/// holds the cluster write guard and disarms in `Drop`, so no early return can leave it set and
/// attribute later work to a guard that is no longer held.
#[cfg(test)]
pub(crate) mod install_probe {
    use std::cell::Cell;
    use std::thread::LocalKey;

    thread_local! {
        static UNDER_GUARD: Cell<bool> = Cell::new(false);
        static SLABS_TOTAL: Cell<u64> = Cell::new(0);
        static SLABS_UNDER_GUARD: Cell<u64> = Cell::new(0);
        static APPLIED_TOTAL: Cell<u64> = Cell::new(0);
        static APPLIED_UNDER_GUARD: Cell<u64> = Cell::new(0);
        static STATE_IMAGE_BUILDS: Cell<u64> = Cell::new(0);
    }

    pub(crate) struct GuardMark;

    impl GuardMark {
        pub(crate) fn new() -> Self {
            UNDER_GUARD.with(|flag| flag.set(true));
            Self
        }
    }

    impl Drop for GuardMark {
        fn drop(&mut self) {
            UNDER_GUARD.with(|flag| flag.set(false));
        }
    }

    fn bump(counter: &'static LocalKey<Cell<u64>>, by: u64) {
        counter.with(|value| value.set(value.get().saturating_add(by)));
    }

    fn under_guard() -> bool {
        UNDER_GUARD.with(|flag| flag.get())
    }

    pub(crate) fn note_slab_install() {
        bump(&SLABS_TOTAL, 1);
        if under_guard() {
            bump(&SLABS_UNDER_GUARD, 1);
        }
    }

    pub(crate) fn note_applied_fill(count: u64) {
        bump(&APPLIED_TOTAL, count);
        if under_guard() {
            bump(&APPLIED_UNDER_GUARD, count);
        }
    }

    pub(crate) fn note_state_image_build() {
        bump(&STATE_IMAGE_BUILDS, 1);
    }

    #[derive(Debug, Clone, Copy)]
    pub(crate) struct Counts {
        pub(crate) slabs_total: u64,
        pub(crate) slabs_under_guard: u64,
        pub(crate) applied_total: u64,
        pub(crate) applied_under_guard: u64,
        pub(crate) state_image_builds: u64,
    }

    pub(crate) fn reset() {
        SLABS_TOTAL.with(|value| value.set(0));
        SLABS_UNDER_GUARD.with(|value| value.set(0));
        APPLIED_TOTAL.with(|value| value.set(0));
        APPLIED_UNDER_GUARD.with(|value| value.set(0));
        STATE_IMAGE_BUILDS.with(|value| value.set(0));
    }

    pub(crate) fn counts() -> Counts {
        Counts {
            slabs_total: SLABS_TOTAL.with(|value| value.get()),
            slabs_under_guard: SLABS_UNDER_GUARD.with(|value| value.get()),
            applied_total: APPLIED_TOTAL.with(|value| value.get()),
            applied_under_guard: APPLIED_UNDER_GUARD.with(|value| value.get()),
            state_image_builds: STATE_IMAGE_BUILDS.with(|value| value.get()),
        }
    }
}

fn state_image_snapshot_at(
    shard_id: ShardId,
    leader: &RaftNode,
    watermark: u64,
    image: RaftSnapshotStateImage,
) -> RaftSnapshot {
    // Term AT the applied watermark, derived from the log/installed snapshot (entries are
    // dropped, so it cannot come from entries.last()).
    let last_included_term = leader
        .log
        .iter()
        .find(|entry| entry.index == watermark)
        .map(|entry| entry.term)
        .or_else(|| {
            leader.installed_snapshot.as_ref().and_then(|snap| {
                (snap.last_included_index == watermark).then_some(snap.last_included_term)
            })
        })
        .unwrap_or(leader.current_term);
    RaftSnapshot {
        shard_id,
        last_included_term,
        last_included_index: watermark,
        external_snapshot_ref: None,
        entries: Vec::new(),
        state_image: Some(image.into()),
        state_image_externalized: false,
        membership: None,
    }
}
