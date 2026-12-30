// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! RaftCluster read/read-index/status/report methods, split from raft.rs.
use super::*;

impl RaftCluster {
    /// Clone the published local engine so maintenance can release the Raft lock before I/O.
    pub fn local_replica_engine(&self, shard_id: ShardId) -> Option<TemporalEngine> {
        let inner = self.inner.read().expect("raft cluster lock poisoned");
        if inner.shard_id != shard_id {
            return None;
        }
        let local = inner.nodes.get(&inner.local_node_id?)?;
        local.replica_role.can_serve_data().then(|| local.engine.clone())
    }

    pub fn read_local(
        &self,
        node_id: RaftNodeId,
        command: Command,
    ) -> Result<CommandResponse, RaftError> {
        let inner = self.inner.read().expect("raft cluster lock poisoned");
        let node = inner
            .nodes
            .get(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        if !node.replica_role.can_serve_data() {
            return Err(RaftError::NodeNotFound(node_id));
        }
        Ok(node
            .engine
            .execute(ExecuteRequest {
                shard_id: inner.shard_id,
                command,
            })
            .response)
    }

    pub fn read_from_replica(
        &self,
        node_id: RaftNodeId,
        command: Command,
    ) -> Result<CommandResponse, RaftError> {
        self.read_from_replica_with_status(node_id, command)
            .map(|response| response.response)
    }

    /// Preserve engine validation status after the same replica freshness gate.
    pub fn read_from_replica_with_status(
        &self,
        node_id: RaftNodeId,
        command: Command,
    ) -> Result<crate::types::ExecuteResponse, RaftError> {
        self.read_from_replica_with_term(node_id, command, None)
    }

    /// Acquire the engine only if a primary read still owns the term that authorized it.
    pub fn read_from_replica_with_term(
        &self,
        node_id: RaftNodeId,
        command: Command,
        leader_term: Option<u64>,
    ) -> Result<crate::types::ExecuteResponse, RaftError> {
        let (shard_id, engine) = self.replica_read_engine(node_id, leader_term)?;
        Ok(engine.execute(ExecuteRequest { shard_id, command }))
    }

    /// Execute a point read when the local leader has applied its committed frontier.
    /// Capture the checked engine under one guard and let the caller handle lag
    /// and other errors through the ordinary read path.
    pub fn try_read_point_from_ready_leader(
        &self,
        node_id: RaftNodeId,
        command: Command,
    ) -> Result<crate::types::ExecuteResponse, Command> {
        if !matches!(command, Command::StringGet { .. }) {
            return Err(command);
        }
        let (shard_id, engine) = {
            let inner = self.inner.read().expect("raft cluster lock poisoned");
            if inner.leader_id != node_id {
                return Err(command);
            }
            let Ok(node) = readable_replica(&inner, node_id) else {
                return Err(command);
            };
            if node.role != RaftRole::Leader {
                return Err(command);
            }
            (inner.shard_id, node.engine.clone())
        };
        Ok(engine.execute(ExecuteRequest { shard_id, command }))
    }

    /// Read an ordered batch from a replica that has applied the leader's commit frontier.
    /// The engine handle keeps a retired snapshot alive until all reads finish.
    pub fn read_batch_from_replica(
        &self,
        node_id: RaftNodeId,
        commands: Vec<Command>,
    ) -> Result<Vec<CommandResponse>, RaftError> {
        self.read_batch_from_replica_with_status(node_id, commands)
            .map(|responses| responses.into_iter().map(|response| response.response).collect())
    }

    /// Preserve each ordered engine status without changing batch read admission.
    pub fn read_batch_from_replica_with_status(
        &self,
        node_id: RaftNodeId,
        commands: Vec<Command>,
    ) -> Result<Vec<crate::types::ExecuteResponse>, RaftError> {
        self.read_batch_from_replica_with_term(node_id, commands, None)
    }

    pub fn read_batch_from_replica_with_term(
        &self,
        node_id: RaftNodeId,
        commands: Vec<Command>,
        leader_term: Option<u64>,
    ) -> Result<Vec<crate::types::ExecuteResponse>, RaftError> {
        if commands.iter().any(crate::engine::is_write_command) {
            return Err(RaftError::WriteInReplicaReadBatch);
        }
        let (shard_id, engine) = self.replica_read_engine(node_id, leader_term)?;
        Ok(commands
            .into_iter()
            .map(|command| engine.execute(ExecuteRequest { shard_id, command }))
            .collect())
    }

    fn replica_read_engine(
        &self,
        node_id: RaftNodeId,
        leader_term: Option<u64>,
    ) -> Result<(ShardId, TemporalEngine), RaftError> {
        let inner = self.inner.read().expect("raft cluster lock poisoned");
        if let Some(term) = leader_term {
            if inner.leader_id != node_id || !inner.nodes.get(&node_id).is_some_and(|node| {
                node.role == RaftRole::Leader && node.current_term == term
            }) {
                return Err(RaftError::NotLeader { node_id });
            }
        }
        match readable_replica(&inner, node_id) {
            Ok(node) => return Ok((inner.shard_id, node.engine.clone())),
            Err(RaftError::LeaderUnavailable) if inner.can_refresh_read_contact(node_id) => {}
            Err(err) => return Err(err),
        }
        let term = inner.nodes[&node_id].current_term;
        drop(inner);
        self.await_read_contact(node_id, term);
        let inner = self.inner.read().expect("raft cluster lock poisoned");
        if !inner.owns_read_term(node_id, term) {
            return Err(RaftError::NotLeader { node_id });
        }
        Ok((inner.shard_id, readable_replica(&inner, node_id)?.engine.clone()))
    }

    // A just-elected leader can be visible before the first heartbeat reply.
    // Solicit contact once. Never hold the state lock during network progress,
    // retry a command, or authorize a read based on a previous term.
    fn await_read_contact(&self, node_id: RaftNodeId, term: u64) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(100);
        self.ring_heartbeats();
        while std::time::Instant::now() < deadline {
            {
                let inner = self.inner.read().expect("raft cluster lock poisoned");
                if !inner.owns_read_term(node_id, term)
                    || !inner.read_index_blocked(node_id)
                {
                    return;
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }

    pub fn leader_id(&self) -> RaftNodeId {
        self.inner
            .read()
            .expect("raft cluster lock poisoned")
            .leader_id
    }

    pub fn advance_time_ms(&self, elapsed_ms: u64) {
        let mut inner = self.inner.write().expect("raft cluster lock poisoned");
        inner.logical_time_ms = inner.logical_time_ms.saturating_add(elapsed_ms);
        inner.refresh_offline_timeout_states();
        inner.refresh_snapshot_send_timeouts();
        inner.refresh_leader_transfer_timeouts();
        let _ = inner.persist_configured_wal();
    }

    /// How long this node has been behind the leader without accepting anything, in
    /// milliseconds of cluster clock. Zero when it is not behind.
    ///
    /// Staleness used to be derivable only by comparing log indices against this process's own
    /// shadow of the peer. That shadow does not move when the peer rejects, so a follower that
    /// had stopped converging reported a lag of ZERO while falling further behind -- the failure
    /// mode reporting itself as health. This cannot: the comparison is against the commit index
    /// the LEADER sent, and the clock advances whether or not appends are landing.
    pub fn replication_stall_ms(&self, node_id: RaftNodeId) -> u64 {
        let inner = self.inner.read().expect("raft cluster lock poisoned");
        let Some(node) = inner.nodes.get(&node_id) else {
            return 0;
        };
        let behind = node.pipeline_state.leader_reported_commit_index
            > node_last_log_or_snapshot_index(node);
        if !behind {
            // Caught up with everything the leader has admitted to committing. An idle cluster
            // must not look stalled.
            return 0;
        }
        inner
            .logical_time_ms
            .saturating_sub(node.pipeline_state.last_accepted_append_ms)
    }

    pub fn shard_id(&self) -> ShardId {
        self.inner
            .read()
            .expect("raft cluster lock poisoned")
            .shard_id
    }

    pub fn latest_external_snapshot_ref(&self) -> Option<RaftExternalSnapshotRef> {
        self.inner
            .read()
            .expect("raft cluster lock poisoned")
            .latest_external_snapshot_ref
            .clone()
    }

    pub fn read_index(&self, node_id: RaftNodeId) -> Result<ReadIndexResponse, RaftError> {
        self.read_index_accounted(node_id, false)
    }

    pub(super) fn read_index_accounted(
        &self,
        node_id: RaftNodeId,
        lease_read: bool,
    ) -> Result<ReadIndexResponse, RaftError> {
        let mut inner = self.inner.write().expect("raft cluster lock poisoned");
        inner.read_safety_state.read_index_requests = inner
            .read_safety_state
            .read_index_requests
            .saturating_add(1);
        if lease_read {
            inner.read_safety_state.lease_read_requests = inner
                .read_safety_state
                .lease_read_requests
                .saturating_add(1);
        }
        // R4: withhold read-index/lease reads on a leader that has not yet committed an entry in
        // its own term. A leader freshly elected (or one that has just superseded a partitioned
        // predecessor) has not established its commit point until it commits in-term, so serving
        // now risks returning stale linearizable state.
        let mut blocked = inner.read_index_blocked(node_id);
        if blocked && inner.can_refresh_read_contact(node_id) {
            let term = inner.nodes[&node_id].current_term;
            drop(inner);
            self.await_read_contact(node_id, term);
            inner = self.inner.write().expect("raft cluster lock poisoned");
            blocked = !inner.owns_read_term(node_id, term) || inner.read_index_blocked(node_id);
        }
        if blocked {
            inner.read_safety_state.read_index_rejected = inner
                .read_safety_state
                .read_index_rejected
                .saturating_add(1);
            if lease_read {
                inner.read_safety_state.lease_read_rejected = inner
                    .read_safety_state
                    .lease_read_rejected
                    .saturating_add(1);
            }
            inner.persist_read_telemetry()?;
            return Err(RaftError::LeaderUnavailable);
        }
        let status = inner.status();
        let Some(node) = inner.nodes.get(&node_id) else {
            inner.read_safety_state.read_index_rejected = inner
                .read_safety_state
                .read_index_rejected
                .saturating_add(1);
            if lease_read {
                inner.read_safety_state.lease_read_rejected = inner
                    .read_safety_state
                    .lease_read_rejected
                    .saturating_add(1);
            }
            inner.persist_read_telemetry()?;
            return Err(RaftError::NodeNotFound(node_id));
        };
        let required_index = inner.required_read_index(node_id, status.commit_index);
        let decision = matrixraft_read_safety_runtime_decision(MatrixRaftReadSafetyRuntimeInput {
            operation: if lease_read {
                MatrixRaftReadSafetyOperation::LeaseRead
            } else {
                MatrixRaftReadSafetyOperation::ReadIndex
            },
            node_id,
            leader_id: inner.leader_id,
            node_alive: node.alive,
            role_can_serve_data: node.replica_role.can_serve_data(),
            leader_lease_valid: status.leader_lease_valid,
            has_majority: status.has_majority,
            node_commit_index: node.commit_index,
            leader_commit_index: required_index,
            max_stale_index_lag: 0,
        });
        // The external read-safety decision only flags a stale leader lease for the
        // LeaseRead operation; a plain ReadIndex issued after the lease has expired
        // (majority still present) is otherwise allowed. Linearizable reads must
        // block until the next heartbeat renews the lease, mirroring the write path
        // (propose_one rejects on !leader_lease_valid), so enforce and count it here.
        // leader_lease_valid() is `lease_duration_ms == 0 || time <= deadline`, so
        // `!leader_lease_valid` already means the lease is enabled and expired.
        let stale_leader_lease = !status.leader_lease_valid;
        if !decision.allowed || stale_leader_lease {
            let replica_commit_index = node.commit_index;
            inner
                .read_safety_state
                .record_matrixraft_runtime_decision(&decision);
            if stale_leader_lease && !decision.stale_leader_lease_rejected {
                inner.read_safety_state.stale_leader_lease_rejected = inner
                    .read_safety_state
                    .stale_leader_lease_rejected
                    .saturating_add(1);
            }
            inner.read_safety_state.read_index_rejected = inner
                .read_safety_state
                .read_index_rejected
                .saturating_add(1);
            if lease_read {
                inner.read_safety_state.lease_read_rejected = inner
                    .read_safety_state
                    .lease_read_rejected
                    .saturating_add(1);
            }
            inner.persist_read_telemetry()?;
            if stale_leader_lease {
                return Err(RaftError::LeaderUnavailable);
            }
            return match decision.reason.as_str() {
                "stale_leader_lease" | "minority_partition" => Err(RaftError::LeaderUnavailable),
                "replica_lagging" => Err(RaftError::ReplicaLagging {
                    replica_id: node_id,
                    replica_commit_index,
                    leader_commit_index: required_index,
                }),
                _ => Err(RaftError::NodeNotFound(node_id)),
            };
        }
        if decision.healed_follower_catchup_observed {
            inner
                .read_safety_state
                .record_matrixraft_runtime_decision(&decision);
        }
        inner.read_safety_state.read_index_accepted = inner
            .read_safety_state
            .read_index_accepted
            .saturating_add(1);
        if lease_read {
            inner.read_safety_state.lease_read_accepted = inner
                .read_safety_state
                .lease_read_accepted
                .saturating_add(1);
        }
        inner.persist_read_telemetry()?;
        Ok(ReadIndexResponse {
            leader_id: inner.leader_id,
            node_id,
            term: status.current_term,
            read_index: required_index,
        })
    }

    pub fn read_safety_runtime_state(&self) -> RaftReadSafetyRuntimeState {
        self.inner
            .read()
            .expect("raft cluster lock poisoned")
            .read_safety_state
            .clone()
    }

    pub fn check_read(
        &self,
        node_id: RaftNodeId,
        options: RaftReadOptions,
    ) -> Result<ReadIndexResponse, RaftError> {
        let inner = self.inner.read().expect("raft cluster lock poisoned");
        let node = inner
            .nodes
            .get(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        if !node.alive {
            return Err(RaftError::NodeNotFound(node_id));
        }
        if !node.replica_role.can_serve_data() {
            return Err(RaftError::NodeNotFound(node_id));
        }
        if !options.enable_read_from_follower && node_id != inner.leader_id {
            return Err(RaftError::NotLeader { node_id });
        }
        if options.strategy == RaftReadStrategy::RelaxRead {
            return Ok(ReadIndexResponse {
                leader_id: inner.leader_id,
                node_id,
                term: inner.nodes.get(&inner.leader_id).map_or(0, |leader| leader.current_term),
                read_index: node.commit_index,
            });
        }
        drop(inner);
        if options.strategy == RaftReadStrategy::LeaseRead {
            self.read_index_accounted(node_id, true)
        } else {
            self.read_index(node_id)
        }
    }

    pub fn check_data_raft_read_policy(
        &self,
        node_id: RaftNodeId,
        policy: DataRaftReadPolicy,
    ) -> Result<ReadIndexResponse, RaftError> {
        match policy.mode {
            DataRaftReadMode::Leader => self.check_read(node_id, RaftReadOptions::default()),
            DataRaftReadMode::Linearizable => {
                if node_id != self.leader_id() {
                    return Err(RaftError::NotLeader { node_id });
                }
                let _timeout_ms = policy.read_index_timeout_ms;
                self.check_read(
                    node_id,
                    RaftReadOptions {
                        strategy: RaftReadStrategy::ReadIndex,
                        ..RaftReadOptions::default()
                    },
                )
            }
            DataRaftReadMode::BoundedStale => {
                let mut inner = self.inner.write().expect("raft cluster lock poisoned");
                inner.read_safety_state.bounded_stale_read_requests = inner
                    .read_safety_state
                    .bounded_stale_read_requests
                    .saturating_add(1);
                let status = inner.status();
                let Some((node_alive, can_serve_data, node_commit_index)) =
                    inner.nodes.get(&node_id).map(|node| {
                        (
                            node.alive,
                            node.replica_role.can_serve_data(),
                            node.commit_index,
                        )
                    })
                else {
                    inner.read_safety_state.bounded_stale_read_rejected = inner
                        .read_safety_state
                        .bounded_stale_read_rejected
                        .saturating_add(1);
                    inner.persist_configured_wal()?;
                    return Err(RaftError::NodeNotFound(node_id));
                };
                let decision =
                    matrixraft_read_safety_runtime_decision(MatrixRaftReadSafetyRuntimeInput {
                        operation: MatrixRaftReadSafetyOperation::BoundedStaleRead,
                        node_id,
                        leader_id: inner.leader_id,
                        node_alive,
                        role_can_serve_data: can_serve_data,
                        leader_lease_valid: status.leader_lease_valid,
                        has_majority: status.has_majority,
                        node_commit_index,
                        leader_commit_index: status.commit_index,
                        max_stale_index_lag: policy.bounded_stale_max_index_lag,
                    });
                if !decision.allowed {
                    let replica_commit_index = node_commit_index;
                    inner
                        .read_safety_state
                        .record_matrixraft_runtime_decision(&decision);
                    inner.read_safety_state.bounded_stale_read_rejected = inner
                        .read_safety_state
                        .bounded_stale_read_rejected
                        .saturating_add(1);
                    inner.persist_configured_wal()?;
                    return match decision.reason.as_str() {
                        "replica_lagging" => Err(RaftError::ReplicaLagging {
                            replica_id: node_id,
                            replica_commit_index,
                            leader_commit_index: status.commit_index,
                        }),
                        _ => Err(RaftError::NodeNotFound(node_id)),
                    };
                }
                let read_index = decision.read_index;
                inner.read_safety_state.bounded_stale_read_accepted = inner
                    .read_safety_state
                    .bounded_stale_read_accepted
                    .saturating_add(1);
                inner
                    .read_safety_state
                    .record_matrixraft_runtime_decision(&decision);
                inner.persist_configured_wal()?;
                Ok(ReadIndexResponse {
                    leader_id: status.leader_id,
                    node_id,
                    term: status.current_term,
                    read_index,
                })
            }
            DataRaftReadMode::UnsafeAnyReplica => self.check_read(
                node_id,
                RaftReadOptions {
                    enable_read_from_follower: true,
                    ..RaftReadOptions::default()
                },
            ),
        }
    }

    pub fn status(&self) -> RaftClusterStatus {
        self.inner
            .read()
            .expect("raft cluster lock poisoned")
            .status()
    }

    pub fn replication_health(&self, max_allowed_lag: u64) -> RaftReplicationHealth {
        let status = self.status();
        replication_health_from_status(status, max_allowed_lag)
    }

    pub fn apply_health(&self, max_allowed_apply_lag: u64) -> RaftApplyHealth {
        raft_apply_health_from_status(self.status(), max_allowed_apply_lag)
    }

    pub fn observer_apply_health(
        &self,
        observer_node_id: RaftNodeId,
        max_allowed_apply_lag: u64,
    ) -> RaftApplyHealth {
        let status = self.status();
        raft_observer_apply_health_from_status(status, observer_node_id, max_allowed_apply_lag)
    }

    pub fn scale_change_report(&self) -> RaftScaleChangeReport {
        self.inner
            .read()
            .expect("raft cluster lock poisoned")
            .scale_change_report()
    }

    pub fn config(&self) -> RaftConfig {
        self.inner
            .read()
            .expect("raft cluster lock poisoned")
            .config
            .clone()
    }

    pub fn local_status(&self, node_id: RaftNodeId) -> Result<RaftNodeStatus, RaftError> {
        let inner = self.inner.read().expect("raft cluster lock poisoned");
        let leader_commit_index = inner.leader_commit_index();
        inner
            .nodes
            .get(&node_id)
            .map(|node| node_status(node, leader_commit_index))
            .ok_or(RaftError::NodeNotFound(node_id))
    }

    pub fn check_write_authority(&self, node_id: RaftNodeId) -> Result<(), RaftError> {
        let mut inner = self.inner.write().expect("raft cluster lock poisoned");
        let status = inner.status();
        let node_commit_index = inner
            .nodes
            .get(&node_id)
            .map(|node| node.commit_index)
            .unwrap_or_default();
        let decision = matrixraft_read_safety_runtime_decision(MatrixRaftReadSafetyRuntimeInput {
            operation: MatrixRaftReadSafetyOperation::Write,
            node_id,
            leader_id: inner.leader_id,
            node_alive: true,
            role_can_serve_data: true,
            leader_lease_valid: status.leader_lease_valid,
            has_majority: status.has_majority,
            node_commit_index,
            leader_commit_index: status.commit_index,
            max_stale_index_lag: 0,
        });
        if decision.allowed {
            Ok(())
        } else {
            inner
                .read_safety_state
                .record_matrixraft_runtime_decision(&decision);
            inner.persist_configured_wal()?;
            Err(RaftError::NotLeader { node_id })
        }
    }

    pub fn matrixraft_runtime_admin_report(&self) -> MatrixRaftRuntimeAdminReport {
        let inner = self.inner.read().expect("raft cluster lock poisoned");
        inner.matrixraft_runtime_admin_report()
    }

    pub fn matrixraft_leader_election_parity_report(&self) -> MatrixRaftLeaderElectionParityReport {
        let status = self.status();
        let admin = self.matrixraft_runtime_admin_report();
        let leader_election_ready =
            admin.pre_vote_enforced && admin.pre_vote_process_evidence_observed;
        let pre_vote_ready = admin.pre_vote_requests > 0
            && admin.pre_vote_accepted > 0
            && admin.pre_vote_rejected > 0;
        let leader_failover_observed = admin.pre_vote_accepted > 0 && status.current_term > 1;
        let learner_add_ready = admin.learner_add_present;
        let learner_catchup_ready = admin.learner_catchup_present;
        let learner_promote_ready = admin.learner_promote_present;
        let learner_auto_promote_ready =
            admin.learner_auto_promote_present && admin.membership_evidence.auto_promote_count > 0;
        let membership_ready = learner_add_ready
            && learner_catchup_ready
            && learner_promote_ready
            && learner_auto_promote_ready;
        let leader_transfer_exact_once_ready = admin.leader_transfer_exact_once_present;
        let mut blockers = Vec::new();
        if !leader_election_ready {
            blockers.push("leader_election_pre_vote_evidence_missing".to_string());
        }
        if !pre_vote_ready {
            blockers.push("pre_vote_accept_and_reject_evidence_missing".to_string());
        }
        if !leader_failover_observed {
            blockers.push("leader_failover_evidence_missing".to_string());
        }
        if !learner_add_ready {
            blockers.push("learner_add_evidence_missing".to_string());
        }
        if !learner_catchup_ready {
            blockers.push("learner_catchup_evidence_missing".to_string());
        }
        if !learner_promote_ready {
            blockers.push("learner_promote_evidence_missing".to_string());
        }
        if !learner_auto_promote_ready {
            blockers.push("learner_auto_promote_evidence_missing".to_string());
        }
        if !leader_transfer_exact_once_ready {
            blockers.push("leader_transfer_exact_once_evidence_missing".to_string());
        }

        MatrixRaftLeaderElectionParityReport {
            shard_id: self.shard_id(),
            leader_id: status.leader_id,
            current_term: status.current_term,
            commit_index: status.commit_index,
            leader_election_ready,
            pre_vote_ready,
            leader_failover_observed,
            learner_add_ready,
            learner_catchup_ready,
            learner_promote_ready,
            learner_auto_promote_ready,
            membership_ready,
            leader_transfer_exact_once_ready,
            pre_vote_requests: admin.pre_vote_requests,
            pre_vote_accepted: admin.pre_vote_accepted,
            pre_vote_rejected: admin.pre_vote_rejected,
            learner_add_count: admin.membership_evidence.learner_add_count,
            learner_catchup_count: admin.membership_evidence.learner_catchup_count,
            learner_promote_count: admin.membership_evidence.learner_promote_count,
            auto_promote_count: admin.membership_evidence.auto_promote_count,
            leader_transfer_exact_once_commit_count: admin
                .membership_evidence
                .leader_transfer_exact_once_commit_count,
            evidence_fields: vec![
                "pre_vote_{requests,accepted,rejected}".to_string(),
                "peer_pipeline_states[*].pre_vote_rejections".to_string(),
                "status.{leader_id,current_term,commit_index}".to_string(),
                "membership_evidence.{learner_add_count,learner_catchup_count,learner_promote_count,auto_promote_count}".to_string(),
                "membership_evidence.leader_transfer_exact_once_commit_count".to_string(),
            ],
            ready: blockers.is_empty(),
            blockers,
        }
    }

    pub fn matrixraft_local_status_report(&self) -> MatrixRaftLocalStatusReport {
        let status = self.status();
        let admin = self.matrixraft_runtime_admin_report();
        let pipeline_by_peer = admin
            .peer_pipeline_states
            .iter()
            .cloned()
            .map(|peer| (peer.peer_id, peer))
            .collect::<BTreeMap<_, _>>();
        let peers = status
            .nodes
            .iter()
            .filter_map(|node| {
                pipeline_by_peer
                    .get(&node.node_id)
                    .cloned()
                    .map(|pipeline_state| MatrixRaftLocalPeerStatus {
                        status: node.clone(),
                        pipeline_state,
                        participates_in_quorum: node.replica_role.participates_in_quorum(),
                        can_serve_data: node.replica_role.can_serve_data(),
                        can_be_leader: node.replica_role.can_be_leader(),
                    })
            })
            .collect::<Vec<_>>();
        MatrixRaftLocalStatusReport {
            shard_id: self.shard_id(),
            leader_id: status.leader_id,
            current_term: status.current_term,
            commit_index: status.commit_index,
            wal_first_log_index: admin.wal_first_log_index,
            wal_last_log_index: admin.wal_last_log_index,
            has_majority: status.has_majority,
            leader_lease_valid: status.leader_lease_valid,
            pending_joint_consensus: self.joint_membership(),
            witness_membership_present: admin.witness_membership_present,
            learner_membership_present: status
                .nodes
                .iter()
                .any(|node| matches!(node.replica_role, RaftReplicaRole::Learner)),
            learner_auto_promote_present: admin.learner_auto_promote_present,
            peers,
        }
    }

    pub fn prometheus_metrics(&self) -> String {
        let mut out = raft_status_prometheus("data", self.status());
        append_matrixraft_runtime_admin_prometheus(
            &mut out,
            "data",
            self.matrixraft_runtime_admin_report(),
        );
        append_matrixraft_local_status_prometheus(
            &mut out,
            "data",
            self.matrixraft_local_status_report(),
        );
        out
    }

    pub fn live_replica_ids(&self) -> Vec<RaftNodeId> {
        self.inner
            .read()
            .expect("raft cluster lock poisoned")
            .nodes
            .values()
            .filter(|node| node.alive)
            .map(|node| node.id)
            .collect()
    }

    pub fn commit_index(&self, node_id: RaftNodeId) -> Result<u64, RaftError> {
        let inner = self.inner.read().expect("raft cluster lock poisoned");
        Ok(inner
            .nodes
            .get(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?
            .commit_index)
    }

    /// Test-only: rewind a node's `applied_index` (below its `commit_index`) to reproduce a
    /// replica that has COMMITTED but not yet APPLIED a prefix — the R3 half-applied read case.
    #[cfg(test)]
    pub(crate) fn set_applied_index_for_test(
        &self,
        node_id: RaftNodeId,
        applied_index: u64,
    ) -> Result<(), RaftError> {
        let mut inner = self.inner.write().expect("raft cluster lock poisoned");
        let node = inner
            .nodes
            .get_mut(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        node.applied_index = applied_index;
        Ok(())
    }

    /// Replace a node's in-memory log wholesale. Test-only: lets a case construct a divergent
    /// log tail (entries from a superseded branch) that cannot be produced through the normal
    /// append path, which is what the §7 snapshot-boundary truncation has to discard.
    #[cfg(test)]
    pub(crate) fn set_node_log_for_test(
        &self,
        node_id: RaftNodeId,
        entries: Vec<RaftLogEntry>,
    ) -> Result<(), RaftError> {
        let mut inner = self.inner.write().expect("raft cluster lock poisoned");
        let node = inner
            .nodes
            .get_mut(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        node.log = entries;
        Ok(())
    }

    /// The `(index, term)` pairs currently in a node's log, in log order. Test-only observation
    /// point for truncation behavior.
    #[cfg(test)]
    pub(crate) fn node_log_index_terms_for_test(
        &self,
        node_id: RaftNodeId,
    ) -> Result<Vec<(u64, u64)>, RaftError> {
        let inner = self.inner.read().expect("raft cluster lock poisoned");
        let node = inner
            .nodes
            .get(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        Ok(node.log.iter().map(|e| (e.index, e.term)).collect())
    }
}

fn readable_replica(inner: &RaftClusterInner, node_id: RaftNodeId) -> Result<&RaftNode, RaftError> {
    let leader = inner.nodes.get(&inner.leader_id).ok_or(RaftError::LeaderUnavailable)?;
    // Direct point and batch paths can bypass read_index. An isolated
    // restored replica must not use its own persisted frontier as proof.
    if inner.local_node_id.is_some()
        && (leader.role != RaftRole::Leader || inner.read_term_unconfirmed(node_id))
    {
        return Err(RaftError::LeaderUnavailable);
    }
    let leader_commit_index = inner.required_read_index(node_id, leader.commit_index);
    let node = inner
        .nodes
        .get(&node_id)
        .ok_or(RaftError::NodeNotFound(node_id))?;
    if !node.alive {
        return Err(RaftError::NodeNotFound(node_id));
    }
    if !node.replica_role.can_serve_data() {
        return Err(RaftError::NodeNotFound(node_id));
    }
    if node.commit_index < leader_commit_index {
        return Err(RaftError::ReplicaLagging {
            replica_id: node_id,
            replica_commit_index: node.commit_index,
            leader_commit_index,
        });
    }
    // R3: committed is not the right freshness bar — a replica can hold
    // commit_index == leader_commit while its state machine has only applied a prefix of
    // that (applied_index < commit_index), which would serve HALF-APPLIED state as fresh.
    // Gate the read on applied_index reaching the leader's committed frontier.
    if node.applied_index < leader_commit_index {
        return Err(RaftError::ReplicaApplyLagging {
            replica_id: node_id,
            replica_applied_index: node.applied_index,
            required_index: leader_commit_index,
        });
    }
    Ok(node)
}

impl RaftClusterInner {
    fn read_index_blocked(&self, id: RaftNodeId) -> bool {
        self.read_term_unconfirmed(id)
            || (self.leader_ready_barrier && self.leader_id == id
                && !self.leader_has_committed_current_term())
    }

    fn can_refresh_read_contact(&self, id: RaftNodeId) -> bool {
        self.read_contact_window.is_some() && self.local_node_id == Some(id)
            && self.leader_id == id
            && self.nodes.get(&id).is_some_and(|n| n.alive && n.role == RaftRole::Leader)
    }

    fn owns_read_term(&self, id: RaftNodeId, term: u64) -> bool {
        self.can_refresh_read_contact(id) && self.nodes[&id].current_term == term
    }

    // An acknowledged entry may have reached a quorum before the next
    // heartbeat carried the updated commit index. A new election alone
    // cannot establish that the shorter committed prefix is current.
    fn read_term_unconfirmed(&self, node_id: RaftNodeId) -> bool {
        if self.local_node_id != Some(node_id) {
            return false;
        }
        let Some(node) = self.nodes.get(&node_id) else {
            return false;
        };
        // A failed campaign or a delayed vote reply can advance the local
        // term without identifying its leader. The old leader's shadow
        // still looks live until a new AppendEntries establishes contact.
        if self.nodes.get(&self.leader_id).is_none_or(|leader| {
            leader.role != RaftRole::Leader || leader.current_term != node.current_term
        }) {
            return true;
        }
        if node_id == self.leader_id {
            if let Some(window) = self.read_contact_window {
                let now = std::time::Instant::now();
                let quorum = |voters: &[RaftNodeId]| {
                    voters.iter().filter(|&&id| {
                        id == node_id || self.read_contacts.get(&id).is_some_and(|&(term, sent)| {
                            term == node.current_term && now.duration_since(sent) < window
                        })
                    }).count() >= majority(voters.len())
                };
                let confirmed = match &self.joint_membership {
                    Some(joint) => quorum(&joint.old_voters) && quorum(&joint.new_voters),
                    None => quorum(&self.voting_node_ids()),
                };
                if !confirmed {
                    return true;
                }
            }
        }
        if node.log.last().is_none_or(|last| last.index <= node.commit_index) {
            return false;
        }
        let first = node.log.partition_point(|entry| entry.index <= node.commit_index);
        node.log.get(first).is_some_and(|entry| entry.term < node.current_term)
    }

    fn required_read_index(&self, node_id: RaftNodeId, verified: u64) -> u64 {
        // A deployed follower's shadow leader row only tracks the matched
        // prefix. Never serve that prefix while a larger commit is known.
        if self.local_node_id == Some(node_id) && self.leader_id != node_id {
            if let Some(node) = self.nodes.get(&node_id) {
                return verified.max(node.pipeline_state.leader_reported_commit_index);
            }
        }
        verified
    }

    fn persist_read_telemetry(&mut self) -> Result<(), RaftError> {
        // ReadIndex changes only read_safety_state, which the durable
        // fingerprint excludes. Avoid cloning and encoding a potentially
        // large installed snapshot merely to rediscover that fact.
        if self.wal_coalesce && self.local_node_id.is_some() {
            return Ok(());
        }
        self.persist_configured_wal()
    }
}
