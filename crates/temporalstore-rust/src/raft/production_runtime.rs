// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Production Raft/Meta-Raft runtime + timer-handle types and impls, split from raft.rs.
use super::*;

fn validate_production_voters(
    nodes: &[ProductionRaftNode],
    local_node_id: RaftNodeId,
) -> Result<(), RaftError> {
    if nodes.is_empty() {
        return Err(RaftError::InvalidConfig(
            "production raft requires at least one node".to_string(),
        ));
    }
    let mut node_ids = BTreeSet::new();
    let mut node_addrs = BTreeSet::new();
    for node in nodes {
        if node.node_id == 0 {
            return Err(RaftError::InvalidConfig(
                "production raft node_id must be non-zero".to_string(),
            ));
        }
        if node.addr.trim().is_empty() {
            return Err(RaftError::InvalidConfig(format!(
                "production raft node {} requires a non-empty addr",
                node.node_id
            )));
        }
        if !node_ids.insert(node.node_id) {
            return Err(RaftError::InvalidConfig(format!(
                "production raft node_id {} is duplicated",
                node.node_id
            )));
        }
        if !node_addrs.insert(node.addr.trim()) {
            return Err(RaftError::InvalidConfig(format!(
                "production raft addr {} is duplicated",
                node.addr
            )));
        }
    }
    if !nodes
        .iter()
        .any(|node| node.node_id == local_node_id)
    {
        return Err(RaftError::InvalidConfig(
            "local_node_id must be present in production raft nodes".to_string(),
        ));
    }
    Ok(())
}

impl ProductionRaftRuntimeOptions {
    pub fn validate(&self) -> Result<(), RaftError> {
        self.config
            .validate()
            .map_err(|err| RaftError::InvalidConfig(err.to_string()))?;
        validate_production_voters(&self.nodes, self.local_node_id)?;
        if self.wal_dir.trim().is_empty() {
            return Err(RaftError::InvalidConfig(
                "production raft requires wal_dir".to_string(),
            ));
        }
        if self.heartbeat_interval_ms == 0 || self.election_tick_ms == 0 {
            return Err(RaftError::InvalidConfig(
                "production raft heartbeat/election intervals must be non-zero".to_string(),
            ));
        }
        if self.max_catchup_entries_per_heartbeat == 0 {
            return Err(RaftError::InvalidConfig(
                "production raft max_catchup_entries_per_heartbeat must be non-zero".to_string(),
            ));
        }
        self.security
            .validate(self.allow_plaintext_for_local_chaos)?;
        Ok(())
    }

    pub(super) fn peer_map(&self) -> BTreeMap<RaftNodeId, String> {
        self.nodes
            .iter()
            .filter(|node| node.node_id != self.local_node_id)
            .map(|node| (node.node_id, node.addr.clone()))
            .collect()
    }

    pub(super) fn node_addr(&self, node_id: RaftNodeId) -> Option<&str> {
        self.nodes
            .iter()
            .find(|node| node.node_id == node_id)
            .map(|node| node.addr.as_str())
    }

}

#[derive(Debug, Clone)]
pub struct ProductionRaftRuntime {
    options: ProductionRaftRuntimeOptions,
    scoped_rpc_shard: Option<ShardId>,
    cluster: RaftCluster,
    peers: Arc<arc_swap::ArcSwap<BTreeMap<RaftNodeId, String>>>,
    peer_registration: Arc<Mutex<()>>,
}

impl ProductionRaftRuntime {
    pub fn start(options: ProductionRaftRuntimeOptions) -> Result<Self, RaftError> {
        Self::start_with_factory(options, None)
    }

    /// Build the local replica's empty serving engine at startup and at snapshot replacement.
    /// Each call must open an isolated, empty engine. Raft restores its state before publication.
    pub fn start_with_local_engine_factory(
        options: ProductionRaftRuntimeOptions,
        factory: impl Fn() -> Result<TemporalEngine, RaftError> + Send + Sync + 'static,
    ) -> Result<Self, RaftError> {
        Self::start_with_factory(options, Some(ReplicaEngineFactory(Arc::new(factory))))
    }

    fn start_with_factory(
        options: ProductionRaftRuntimeOptions,
        factory: Option<ReplicaEngineFactory>,
    ) -> Result<Self, RaftError> {
        options.validate()?;
        let mut peers = options.peer_map();
        let peer_file = Path::new(&options.wal_dir).join("rebalance-peers.pb");
        match std::fs::read(&peer_file) {
            Ok(bytes) => {
                let registered = crate::rebalance_peer_file::decode_peers(&bytes)
                    .map_err(|error| RaftError::Wal(error.to_string()))?;
                if !registered.is_empty()
                    && LocalRaftWal::new(PathBuf::from(&options.wal_dir))
                        .load_node(options.shard_id, options.local_node_id)
                        .map_err(|error| RaftError::Wal(error.to_string()))?
                        .is_none()
                {
                    return Err(RaftError::InvalidConfig(
                        "registered rebalance peers require durable shard membership".into(),
                    ));
                }
                for (node_id, addr) in registered {
                    Self::validate_rebalance_peer(&options, &peers, node_id, &addr)?;
                    peers.insert(node_id, addr);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(RaftError::Wal(error.to_string())),
        }
        let cluster = RaftCluster::restore_single_shard_with_factory(
            &options.wal_dir,
            options.shard_id,
            options.nodes.iter().map(|node| node.node_id).chain(
                peers.keys().copied().filter(|id| options.node_addr(*id).is_none()),
            ),
            options.config.clone(),
            factory.map(|factory| (options.local_node_id, factory)),
            Some(options.local_node_id),
        )?;
        // One node per process here, so the WAL persist and the committed-entry apply can both be
        // scoped to our own node instead of covering every peer's shadow copy.
        cluster.set_local_node_id(options.local_node_id);
        Ok(Self {
            options,
            cluster,
            scoped_rpc_shard: None,
            peers: Arc::new(arc_swap::ArcSwap::from_pointee(peers)),
            peer_registration: Arc::new(Mutex::new(())),
        })
    }

    fn validate_rebalance_peer(
        options: &ProductionRaftRuntimeOptions,
        peers: &BTreeMap<RaftNodeId, String>,
        node_id: RaftNodeId,
        addr: &str,
    ) -> Result<(), RaftError> {
        if node_id == 0 || node_id == options.local_node_id
            || !addr.rsplit_once(':').is_some_and(|(host, port)| {
                !host.is_empty() && port.parse::<u16>().is_ok_and(|port| port != 0)
            })
            || addr.trim() != addr || options.node_addr(options.local_node_id) == Some(addr)
            || peers.get(&node_id).is_some_and(|known| known != addr)
            || peers.iter().any(|(other, known)| *other != node_id && known == addr)
        {
            return Err(RaftError::InvalidConfig("conflicting rebalance peer identity".into()));
        }
        Ok(())
    }

    /// Register the endpoint and an inactive learner shadow before membership changes.
    /// Persist the old voting set first so a restart never treats the learner as an initial voter.
    pub fn register_rebalance_peer(&self, request: RegisterRebalancePeerRequest) -> Result<(), RaftError> {
        use std::io::Write;

        let RegisterRebalancePeerRequest { shard_id, peer: ProductionRaftNode { node_id, addr }, expected_voters } = request;
        if shard_id != self.options.shard_id {
            return Err(RaftError::InvalidConfig("rebalance peer targets a different shard".into()));
        }
        let _registration = self.peer_registration.lock().expect("Raft peer registration lock poisoned");
        let peers = self.peers.load_full();
        Self::validate_rebalance_peer(&self.options, &peers, node_id, &addr)?;
        let mut inner = self.cluster.inner.write().expect("raft cluster lock poisoned");
        if inner.joint_membership.is_some() || inner.voting_node_ids() != expected_voters {
            return Err(RaftError::InvalidConfig("rebalance peer registration has stale voters".into()));
        }
        if peers.contains_key(&node_id) {
            return Ok(());
        }
        inner.persist_configured_wal()?;

        let mut next = (*peers).clone();
        next.insert(node_id, addr);
        let registered = next.iter()
            .filter(|(id, _)| self.options.node_addr(**id).is_none())
            .map(|(id, addr)| (*id, addr.clone()))
            .collect::<BTreeMap<_, _>>();
        let directory = Path::new(&self.options.wal_dir);
        (|| -> std::io::Result<()> {
            let mut file = tempfile::NamedTempFile::new_in(directory)?;
            file.write_all(&crate::rebalance_peer_file::encode_peers(&registered))?;
            file.flush()?;
            file.as_file().sync_all()?;
            file.persist(directory.join("rebalance-peers.pb")).map_err(|error| error.error)?;
            #[cfg(unix)]
            std::fs::File::open(directory)?.sync_all()?;
            Ok(())
        })()
        .map_err(|error| RaftError::Wal(error.to_string()))?;

        let shard_id = inner.shard_id;
        inner.nodes.entry(node_id).or_insert_with(|| {
            let mut node = new_node(node_id, RaftRole::Follower, shard_id);
            node.replica_role = RaftReplicaRole::Learner;
            node.alive = false;
            node
        });
        drop(inner);
        self.peers.store(Arc::new(next));
        Ok(())
    }

    pub fn with_shard_scoped_rpc(mut self) -> Self {
        self.scoped_rpc_shard = Some(self.options.shard_id);
        self
    }

    pub fn cluster(&self) -> RaftCluster {
        self.cluster.clone()
    }

    pub fn peer_auth_token(&self) -> Option<&str> {
        self.options.security.auth_token.as_deref()
    }

    pub fn initialize_rebalance_learners(&self, learners: &BTreeSet<RaftNodeId>) -> Result<(), RaftError> {
        if learners.is_empty() {
            return Ok(());
        }
        let mut inner = self.cluster.inner.write().expect("raft cluster lock poisoned");
        let wal = inner.wal.as_ref().ok_or_else(|| RaftError::Wal("data Raft WAL is missing".to_string()))?;
        if wal.load_node(inner.shard_id, self.options.local_node_id)
            .map_err(|error| RaftError::Wal(error.to_string()))?.is_some()
        {
            return Ok(());
        }
        if learners.iter().any(|id| !inner.nodes.contains_key(id)) {
            return Err(RaftError::InvalidConfig("initial learners must be known configured peers".to_string()));
        }
        let voters = inner.nodes.keys().filter(|id| !learners.contains(id)).copied().collect::<Vec<_>>();
        let Some(first_voter) = voters.first() else {
            return Err(RaftError::CannotRemoveLastNode);
        };
        if !voters.contains(&inner.leader_id) {
            inner.leader_id = *first_voter;
        }
        let leader = inner.leader_id;
        inner.install_voter_roles(&voters);
        for node in inner.nodes.values_mut() {
            node.role = if node.id == leader { RaftRole::Leader } else { RaftRole::Follower };
        }
        inner.persist_configured_wal()
    }

    /// Advertised addresses of every raft node except this one. These are the same
    /// addresses the datanode serves its HTTP tier on (raft, `/blob`, etc. share the
    /// advertised server addr), so they double as the cross-peer blob-fetch target
    /// list. Empty for a single-node cluster.
    pub fn peer_addrs(&self) -> Vec<String> {
        self.peers.load().values().cloned().collect()
    }

    pub fn local_node_id(&self) -> RaftNodeId {
        self.options.local_node_id
    }

    pub fn local_apply_health(&self, max_allowed_apply_lag: u64) -> RaftApplyHealth {
        self.cluster
            .observer_apply_health(self.options.local_node_id, max_allowed_apply_lag)
    }

    pub fn data_node_atomic_durability_report(&self) -> RaftDataNodeAtomicDurabilityReport {
        let status = self.cluster.status();
        let local_status = status
            .nodes
            .iter()
            .find(|node| node.node_id == self.options.local_node_id);
        let wal_record = self
            .cluster
            .wal_records()
            .into_iter()
            .find(|(node_id, _)| *node_id == self.options.local_node_id)
            .map(|(_, record)| record);

        let mut blockers = Vec::new();
        let mut commit_index = 0;
        let mut applied_index = 0;
        if let Some(local_status) = local_status {
            commit_index = local_status.commit_index;
            applied_index = local_status.applied_index;
            if local_status.applied_index < local_status.commit_index {
                blockers.push("local_applied_index_lags_commit_index".to_string());
            }
        } else {
            blockers.push("local_node_status_missing".to_string());
        }

        let mut wal_commit_index = 0;
        let mut fence = RaftStorageApplyFence::default();
        let mut storage_apply_fence_valid = false;
        if let Some(record) = wal_record {
            wal_commit_index = record.hard_state.commit_index;
            fence = record.storage_apply_fence.clone();
            match validate_raft_storage_apply_fence(&record) {
                Ok(()) => storage_apply_fence_valid = true,
                Err(err) => blockers.push(format!("storage_apply_fence_invalid:{err}")),
            }
            if record.hard_state.commit_index != commit_index {
                blockers.push("wal_commit_index_mismatch".to_string());
            }
            if record.storage_apply_fence.applied_index != applied_index {
                blockers.push("storage_fence_applied_index_mismatch".to_string());
            }
        } else {
            blockers.push("local_wal_record_missing".to_string());
        }

        let storage_mutation_atomic_commit_present = storage_apply_fence_valid
            && wal_commit_index == commit_index
            && fence.applied_index == applied_index;
        let snapshot_install_atomic_commit_present =
            storage_apply_fence_valid && fence.storage_epoch >= fence.applied_index;
        if !storage_mutation_atomic_commit_present {
            blockers.push("storage_mutation_atomic_commit_missing".to_string());
        }
        if !snapshot_install_atomic_commit_present {
            blockers.push("snapshot_install_atomic_commit_missing".to_string());
        }

        RaftDataNodeAtomicDurabilityReport {
            node_id: self.options.local_node_id,
            shard_id: self.options.shard_id,
            commit_index,
            applied_index,
            wal_commit_index,
            fence_committed_index: fence.committed_index,
            fence_applied_index: fence.applied_index,
            storage_epoch: fence.storage_epoch,
            snapshot_id: fence.snapshot_id,
            storage_apply_fence_valid,
            storage_mutation_atomic_commit_present,
            snapshot_install_atomic_commit_present,
            ready: blockers.is_empty(),
            blockers,
        }
    }

    pub fn transport(&self) -> RaftRpcRuntime<AuthenticatedRaftTransport<HttpRaftTransport>> {
        let http_options = HttpRequestOptions {
            connect_timeout_ms: self.options.rpc.deadline_ms,
            io_timeout_ms: self.options.rpc.deadline_ms,
            max_retries: self.options.rpc.max_retries,
        };
        let http = HttpRaftTransport::with_shared_peers(self.peers.clone(), http_options)
            .scoped_to_shard(self.scoped_rpc_shard);
        let auth = AuthenticatedRaftTransport::new(
            http,
            self.options
                .security
                .auth_token
                .clone()
                .expect("validated production raft auth token"),
        );
        RaftRpcRuntime::with_auth_token(
            auth,
            self.options.rpc,
            self.options.security.auth_token.clone(),
        )
    }

    pub fn propose(&self, command: Command) -> Result<CommandResponse, RaftError> {
        self.propose_with_admission(command)
            .map_err(RaftError::legacy_proposal_error)
    }

    /// The HTTP proposal endpoint accepts mutations, not query execution.
    /// Keep its boundary tied to the engine's authoritative write classifier.
    pub fn validate_proposal_command(command: &Command) -> Result<(), Status> {
        if !crate::engine::is_write_command(command) {
            return Err(Status::error(
                "invalid_argument",
                "the proposal endpoint accepts write commands only; use a read route",
            ));
        }
        Ok(())
    }

    /// Distinguish a request rejected before its first append from one that
    /// may already have executed on the previous leader.
    pub fn propose_with_admission(&self, command: Command) -> Result<CommandResponse, RaftError> {
        if matches!(command, Command::LeaderEstablish | Command::RaftVoterChange { .. }) {
            return Err(RaftError::InvalidConfig(
                "internal commands are Raft runtime operations".to_string(),
            ));
        }
        if self.cluster.leader_id() != self.options.local_node_id {
            return Err(RaftError::NotLeader {
                node_id: self.options.local_node_id,
            }
            .before_proposal_append());
        }
        let transport = self.transport();
        self.cluster.propose_distributed_with_admission(command, &transport)
    }

    pub fn apply_rebalance_voter_request(&self, request: RebalanceVoterChangeRequest) -> Result<(), RaftError> {
        if request.shard_id != self.options.shard_id {
            return Err(RaftError::InvalidConfig("voter change is for a different shard".to_string()));
        }
        wal_proto::validate_voter_change(&request.old_voters, &request.new_voters)
            .map_err(|error| RaftError::InvalidConfig(error.to_string()))?;
        let (membership, term, joint) = self.cluster.rebalance_membership_observation(request.shard_id)
            .ok_or(RaftError::LeaderUnavailable)?;
        if membership.leader_id != self.options.local_node_id
            || request.leader_id != membership.leader_id || request.term != term
        {
            return Err(RaftError::NotLeader { node_id: self.options.local_node_id });
        }
        if request.finalize && !request.new_voters.contains(&membership.leader_id) {
            if joint.as_ref().is_none_or(|joint| {
                joint.old_voters != request.old_voters || joint.new_voters != request.new_voters
            }) {
                return Err(RaftError::JointConsensusInProgress);
            }
            let target = self.status().nodes.into_iter().filter(|node| {
                node.alive && node.replica_role == RaftReplicaRole::Voter
                    && request.new_voters.contains(&node.node_id)
                    && request.old_voters.contains(&node.node_id)
            }).max_by_key(|node| (node.applied_index, node.commit_index))
                .ok_or(RaftError::LeaderUnavailable)?;
            return self.transfer_leader(target.node_id);
        }
        self.cluster.propose_distributed_one(
            Command::RaftVoterChange {
                old_voters: request.old_voters,
                new_voters: request.new_voters,
                finalize: request.finalize,
            },
            &self.transport(),
            None,
            Some(request.term),
        ).map(|_| ())
    }

    /// Delete cache strings through the normal replication path. A proposal
    /// can proceed only while the inspected log tip is still the current tip.
    pub fn reclaim_cache_budget(
        &self,
        budget: crate::meta::ShardCacheBudget,
        limit: usize,
        authorized: &dyn Fn() -> bool,
    ) -> Option<(u64, usize)> {
        if budget.shard_id != self.options.shard_id || !authorized() {
            return None;
        }
        let (engine, mut fence) = {
            let state = self.cluster.inner.read().expect("raft cluster lock poisoned");
            let leader = state.nodes.get(&self.options.local_node_id)?;
            let fence = CacheReclaimFence {
                node_id: self.options.local_node_id,
                term: budget.raft_term,
                index: leader.commit_index,
                authorized,
            };
            if !leader.replica_role.can_serve_data() || !state.cache_reclaim_fence_is_current(fence) {
                return None;
            }
            (leader.engine.clone(), fence)
        };
        if let Some(bytes) = engine.cache_payload_within_budget(budget.shard_id, budget.bytes) {
            return Some((bytes, 0));
        }
        let (before, victims) = engine.plan_cache_reclamation(budget.shard_id, limit)?;
        let mut remaining = before;
        let mut deleted = 0;
        if remaining <= budget.bytes {
            return Some((before, deleted));
        }
        let transport = self.transport();
        for (key, bytes) in victims {
            if remaining <= budget.bytes || !authorized() {
                break;
            }
            match self.cluster.propose_distributed_one(
                Command::CommonDelete { key },
                &transport,
                Some(fence),
                None,
            ) {
                Ok(CommandResponse::Empty) => {
                    fence.index = fence.index.saturating_add(1);
                    remaining = remaining.saturating_sub(bytes);
                    deleted += 1;
                }
                Ok(_) => break,
                Err(error) => {
                    tracing::warn!(shard_id = budget.shard_id, %error, "cache reclamation paused");
                    break;
                }
            }
        }
        Some((before, deleted))
    }

    pub fn apply_membership_change_safely(
        &self,
        new_voters: impl IntoIterator<Item = RaftNodeId>,
    ) -> Result<RaftMembershipChangeReport, RaftError> {
        self.cluster.apply_membership_change_safely(new_voters)
    }

    pub fn transfer_leader(&self, target_id: RaftNodeId) -> Result<(), RaftError> {
        let (membership, term, _) = self.cluster
            .rebalance_membership_observation(self.options.shard_id)
            .ok_or(RaftError::LeaderUnavailable)?;
        if membership.leader_id == target_id {
            return Ok(());
        }
        if membership.leader_id != self.options.local_node_id
            || !self.cluster.is_local_leader(self.options.local_node_id)
        {
            return Err(RaftError::NotLeader { node_id: self.options.local_node_id });
        }
        let transport = self.transport();
        let append = self.cluster.build_append_entries_request(target_id)?;
        match transport.append_entries(append) {
            Ok(response) if response.success => {
                let _ = self
                    .cluster
                    .record_append_entries_response(target_id, &response);
            }
            Ok(response) => {
                let _ = self
                    .cluster
                    .record_append_entries_response(target_id, &response);
                let snapshot = self.cluster.build_install_snapshot_request(target_id)?;
                let response = transport.install_snapshot(snapshot)?;
                if !response.success {
                    return Err(RaftError::Transport(format!(
                        "snapshot install rejected by node {target_id}: {:?}",
                        response.reject_reason
                    )));
                }
            }
            _ => {
                // The append never got a response, so release what it reserved before falling
                // back to a snapshot.
                let _ = self
                    .cluster
                    .record_append_entries_send_failure(target_id);
                let snapshot = self.cluster.build_install_snapshot_request(target_id)?;
                let response = transport.install_snapshot(snapshot)?;
                if !response.success {
                    return Err(RaftError::Transport(format!(
                        "snapshot install rejected by node {target_id}: {:?}",
                        response.reject_reason
                    )));
                }
            }
        }
        let addr = self.peers.load()
            .get(&target_id).cloned().ok_or(RaftError::NodeNotFound(target_id))?;
        let options = HttpRequestOptions {
            connect_timeout_ms: self.options.rpc.deadline_ms,
            io_timeout_ms: self.options.rpc.deadline_ms,
            max_retries: self.options.rpc.max_retries,
        };
        let request = RaftControlLeadershipRequest { node_id: target_id };
        let legacy = "/raft/control/accept_leadership";
        if let Some(token) = self.peer_auth_token() {
            let headers = format!("Authorization: Bearer {token}\r\n");
            let path = super::scoped_raft_rpc_path(Some(self.options.shard_id), legacy);
            let handoff = ShardLeadershipHandoffRequest {
                node_id: target_id,
                leader_id: membership.leader_id,
                term,
            };
            match crate::http::post_json_with_options_and_headers::<_, Status>(
                &addr, &path, &handoff, &headers, options,
            ) {
                Ok(status) if status.ok => return Ok(()),
                Ok(status) => return Err(RaftError::Transport(status.message)),
                Err(crate::http::HttpError::BadResponse(status))
                    if self.scoped_rpc_shard.is_none()
                        && (status.starts_with("HTTP/1.1 404 ") || status.starts_with("HTTP/1.0 404 ")) =>
                {
                    // A single-group deployment can still hand off to an older peer.
                }
                Err(err) => return Err(RaftError::Transport(err.to_string())),
            }
        } else if self.scoped_rpc_shard.is_some() {
            return Err(RaftError::Transport("scoped leadership handoff requires peer authentication".to_owned()));
        }
        self.cluster.catch_up(target_id)?;
        self.cluster.transfer_leader(target_id)?;
        let status: Status = post_json_with_options(&addr, legacy, &request, options)
            .map_err(|err| RaftError::Transport(err.to_string()))?;
        if status.ok { Ok(()) } else { Err(RaftError::Transport(status.message)) }
    }

    pub fn campaign_for_leadership_handoff(
        &self, request: ShardLeadershipHandoffRequest,
    ) -> Result<(), RaftError> {
        let local = self.options.local_node_id;
        if request.node_id != local {
            return Err(RaftError::InvalidConfig("leadership handoff targets a different node".to_owned()));
        }
        let peers = self.peers.load();
        let transport = self.transport();
        let collect_votes = |template: VoteRequest| {
            let mut grants = BTreeSet::from([local]);
            let mut term = template.term;
            for target_id in peers.keys() {
                let request = VoteRequest { target_id: *target_id, ..template.clone() };
                if let Ok(response) = transport.request_vote(request) {
                    term = term.max(response.term);
                    if response.vote_granted {
                        grants.insert(*target_id);
                    }
                }
            }
            (grants, term)
        };
        let (pre_votes, _) = collect_votes(self.cluster.prepare_pre_vote(local)?);
        if !self.cluster.voter_quorum_reached(&pre_votes) {
            return Err(RaftError::LeaderUnavailable);
        }
        let campaign = self.cluster.prepare_campaign_at_term(local, Some((request.leader_id, request.term)))?;
        let term = campaign.term;
        let (grants, highest_term) = collect_votes(campaign);
        if highest_term > term {
            self.cluster.observe_higher_term(local, highest_term)?;
        } else if self.cluster.voter_quorum_reached(&grants)
            && self.cluster.conclude_campaign(local, term, grants.len())?
        {
            return Ok(());
        }
        Err(RaftError::LeaderUnavailable)
    }

    pub fn read_local(
        &self,
        node_id: RaftNodeId,
        command: Command,
    ) -> Result<CommandResponse, RaftError> {
        self.read_local_with_status(node_id, command)
            .map(|response| response.response)
    }

    /// Keep semantic engine refusals after the existing distributed read gates.
    pub fn read_local_with_status(
        &self,
        node_id: RaftNodeId,
        command: Command,
    ) -> Result<crate::types::ExecuteResponse, RaftError> {
        self.cluster.read_index(node_id)?;
        self.cluster.read_from_replica_with_status(node_id, command)
    }

    pub fn wait_for_applied_index(
        &self,
        node_id: RaftNodeId,
        index: u64,
        timeout_ms: u64,
    ) -> Result<(), RaftError> {
        self.cluster
            .wait_for_applied_index(node_id, index, timeout_ms)
    }

    pub fn start_timer_loop(&self) -> ProductionRaftTimerHandle {
        let cluster = self.cluster.clone();
        let local_node_id = self.options.local_node_id;
        let heartbeat_interval = Duration::from_millis(self.options.heartbeat_interval_ms);
        let election_tick = Duration::from_millis(self.options.election_tick_ms);
        let max_catchup_entries_per_heartbeat = self.options.max_catchup_entries_per_heartbeat;
        let peers = self.peers.clone();
        let scoped_rpc_shard = self.scoped_rpc_shard;
        let http_options = HttpRequestOptions {
            connect_timeout_ms: self.options.rpc.deadline_ms,
            io_timeout_ms: self.options.rpc.deadline_ms,
            max_retries: self.options.rpc.max_retries,
        };
        let rpc_options = self.options.rpc;
        let snapshot_check_interval = self.options.snapshot_check_interval_ms;
        // Writers enable the marker only after every replica can decode it.
        let write_election_marker =
            std::env::var("TS_RAFT_ELECTION_MARKER").as_deref() == Ok("1");
        let auth_token = self
            .options
            .security
            .auth_token
            .clone()
            .expect("validated production raft auth token");
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = Arc::clone(&stop);
        // Leadership here is decided by real RequestVote RPCs below, so the in-process
        // shadow election must not promote anyone: it can only see this process's copy
        // of peer state and would install a leader the rest of the group never agreed to.
        cluster.set_local_shadow_election(false);
        // Consecutive failed AppendEntries before a leader gives up on a peer. Nothing
        // else in this path ever marks a peer down, so without it `live_voters` and
        // `has_majority` stay optimistic forever after a peer dies.
        let peer_failure_threshold = RAFT_PEER_FAILURE_THRESHOLD;
        // Ticks of leader silence a follower tolerates before standing for election;
        // re-drawn after every attempt so two survivors do not stay locked in step.
        // Voters that must acknowledge for this node to keep leading (this node included).
        let commit_timer = cluster.register_data_commit_timer();
        let handle = thread::spawn(move || {
            let _commit_timer = commit_timer;
            let mut last_heartbeat = InstantCompat::now();
            let mut first_heartbeat_peer = 0;
            let mut last_tick = InstantCompat::now();
            let mut last_contact_epoch = cluster.leader_contact_epoch();
            let mut silent_ticks = 0u64;
            let mut peer_failures: BTreeMap<RaftNodeId, u32> = BTreeMap::new();
            let mut force_heartbeat = false;
            let mut quorum_misses = 0u32;
            let mut election_timeout_ticks = randomized_election_timeout_ticks(local_node_id);
            let mut last_snapshot_check = InstantCompat::now();
            let mut compaction: Option<thread::JoinHandle<()>> = None;
            let mut last_stall_report = InstantCompat::now();
            let mut last_peers = Arc::new(BTreeMap::new());
            let vote_round = super::vote_round::VoteRound::default();
            let mut peer_ids = Vec::new();
            while !stop_thread.load(Ordering::SeqCst) {
                {
                    let current_peers = peers.load();
                    if !Arc::ptr_eq(&current_peers, &last_peers) {
                        peer_ids = current_peers.keys().copied().collect();
                        first_heartbeat_peer %= peer_ids.len().max(1);
                        last_peers = arc_swap::Guard::into_inner(current_peers);
                    }
                }
                if snapshot_check_interval > 0
                    && last_snapshot_check.elapsed()
                        >= Duration::from_millis(snapshot_check_interval)
                {
                    // Cheap unless the byte threshold is crossed, and it errors
                    // on a follower -- only the leader compacts.
                    // Off this thread: building a state image takes as long as the shard is
                    // large, and this thread sends the heartbeats that keep leadership.
                    if compaction.as_ref().map_or(true, thread::JoinHandle::is_finished) {
                        let cluster = cluster.clone();
                        compaction = Some(thread::spawn(move || {
                            if let Ok(report) = cluster.maybe_trigger_snapshot() {
                                if report.triggered {
                                    tracing::info!(
                                        kind = "data",
                                        applied_index = report.applied_index,
                                        applied_log_bytes = report.applied_log_bytes,
                                        max_applied_log_bytes = report.max_applied_log_bytes,
                                        "raft: compacted the applied log into a snapshot"
                                    );
                                }
                            }
                        }));
                    }
                    last_snapshot_check = InstantCompat::now();
                }
                // Nothing else advances the raft clock in a live process, so without this
                // every lease / offline / snapshot-send / leader-transfer timeout is
                // unreachable and the failure detectors that depend on them never fire.
                // Report a node that is behind and not catching up. Rate-limited, and it does
                // not act: a node that is behind must keep trying, so this makes the condition
                // visible rather than changing what the node does about it.
                if last_stall_report.elapsed() >= Duration::from_millis(RAFT_STALL_REPORT_INTERVAL_MS)
                {
                    let stalled_ms = cluster.replication_stall_ms(local_node_id);
                    if stalled_ms >= RAFT_STALL_WARN_MS {
                        tracing::warn!(
                            kind = "data",
                            node_id = local_node_id,
                            stalled_ms,
                            "raft: this node is behind the leader and has accepted nothing for a while; still trying"
                        );
                    }
                    last_stall_report = InstantCompat::now();
                }
                let elapsed_ms = last_tick.elapsed().as_millis() as u64;
                last_tick = InstantCompat::now();
                if elapsed_ms > 0 {
                    cluster.advance_time_ms(elapsed_ms);
                }

                // The follower election tick can exceed the entire check-quorum
                // window. A leader must wake for heartbeats even in that case.
                // Keep follower silence counting on its configured cadence.
                let is_leader = cluster.is_local_leader(local_node_id);
                let timer_sleep = if is_leader {
                    election_tick.min(heartbeat_interval)
                } else {
                    election_tick
                };
                if is_leader {
                    silent_ticks = 0;
                    last_contact_epoch = cluster.leader_contact_epoch();
                    if force_heartbeat || last_heartbeat.elapsed() >= heartbeat_interval {
                        force_heartbeat = false;
                        if cluster.follower_pipeline_on() {
                            // Heartbeats, catch-up batches and liveness all ride the per-follower
                            // senders: a second sender here is exactly the interleaving the
                            // pipeline exists to end. Check-quorum reads what the senders saw.
                            let transport = RaftRpcRuntime::with_auth_token(
                                AuthenticatedRaftTransport::new(
                                    HttpRaftTransport::with_shared_peers(
                                        peers.clone(),
                                        http_options,
                                    ).scoped_to_shard(scoped_rpc_shard),
                                    auth_token.clone(),
                                ),
                                rpc_options,
                                Some(auth_token.clone()),
                            );
                            cluster.ensure_follower_pipeline(&transport);
                            cluster.ring_heartbeats();
                            let window_ms = heartbeat_interval.as_millis() as u64
                                * u64::from(peer_failure_threshold).max(1)
                                + 250;
                            let mut reached = cluster.pipeline_peers_reached_within(window_ms);
                            reached.insert(local_node_id);
                            if !cluster.voter_quorum_reached(&reached) {
                                quorum_misses = quorum_misses.saturating_add(1);
                                if quorum_misses >= peer_failure_threshold {
                                    quorum_misses = 0;
                                    let _ = cluster.step_down_local(local_node_id);
                                }
                            } else {
                                quorum_misses = 0;
                                // Quorum contact within the window is exactly what the lease
                                // certifies; without this an idle leader's lease decays and
                                // the next propose stalls on it (see the method's comment).
                                cluster.renew_leader_lease_after_quorum_contact();
                            }
                            last_heartbeat = InstantCompat::now();
                            let _ = cluster.tick_election();
                            thread::sleep(timer_sleep);
                            continue;
                        }
                        let transport = RaftRpcRuntime::with_auth_token(
                            AuthenticatedRaftTransport::new(
                                HttpRaftTransport::with_shared_peers(peers.clone(), http_options)
                                    .scoped_to_shard(scoped_rpc_shard),
                                auth_token.clone(),
                            ),
                            rpc_options,
                            Some(auth_token.clone()),
                        );
                        let mut remaining_entries = max_catchup_entries_per_heartbeat;
                        let mut reached = BTreeSet::from([local_node_id]);
                        // Rotate who spends the catch-up allowance first. Every peer still
                        // receives a consistency probe when the allowance is exhausted.
                        let peers = peer_ids
                            .iter()
                            .cycle()
                            .skip(first_heartbeat_peer)
                            .take(peer_ids.len());
                        first_heartbeat_peer = (first_heartbeat_peer + 1) % peer_ids.len().max(1);
                        for target_id in peers {
                            let request = match cluster.build_capped_append_entries_request(
                                *target_id, remaining_entries,
                            ) {
                                Ok(request) => request,
                                Err(err) => {
                                    // Skipping here is how a peer silently stops being replicated
                                    // to, so it must not be silent.
                                    tracing::warn!(
                                        kind = "data",
                                        target_id = *target_id,
                                        error = %err,
                                        "raft: could not build append entries for peer"
                                    );
                                    continue;
                                }
                            };
                            remaining_entries -= request.entries.len() as u64;
                            let sent_commit = (request.term, request.leader_commit);
                            match transport.append_entries(request) {
                                Ok(response) => {
                                    let success = response.success;
                                    let peer_term = response.term;
                                    let _ = cluster.record_append_response_with_commit(
                                        *target_id, &response, Some(sent_commit),
                                    );
                                    peer_failures.insert(*target_id, 0);
                                    reached.insert(*target_id);
                                    let _ = cluster.set_alive(*target_id, true);
                                    if !success && peer_term > 0 {
                                        // A peer that has moved to a newer term has seen a
                                        // different leader; stand down rather than keep
                                        // appending as a superseded leader.
                                        let _ =
                                            cluster.observe_higher_term(local_node_id, peer_term);
                                    }
                                }
                                Err(_) => {
                                    let _ = cluster.record_append_entries_send_failure(*target_id);
                                    let failures =
                                        peer_failures.entry(*target_id).or_insert(0);
                                    *failures = failures.saturating_add(1);
                                    if *failures >= peer_failure_threshold {
                                        let _ = cluster.set_alive(*target_id, false);
                                    }
                                }
                            }
                        }
                        // Check-quorum: a leader that can no longer reach a majority has
                        // been superseded (or partitioned away) and must stop acting as
                        // one, otherwise it keeps accepting writes only it can see.
                        if !cluster.voter_quorum_reached(&reached) {
                            quorum_misses = quorum_misses.saturating_add(1);
                            if quorum_misses >= peer_failure_threshold {
                                quorum_misses = 0;
                                let _ = cluster.step_down_local(local_node_id);
                            }
                        } else {
                            quorum_misses = 0;
                        }
                        last_heartbeat = InstantCompat::now();
                    }
                } else {
                    // Follower. A live leader bumps the contact epoch on every accepted
                    // AppendEntries; when it stalls for a full election timeout, campaign.
                    let epoch = cluster.leader_contact_epoch();
                    if epoch != last_contact_epoch {
                        last_contact_epoch = epoch;
                        silent_ticks = 0;
                    } else {
                        silent_ticks = silent_ticks.saturating_add(1);
                    }
                    if silent_ticks >= election_timeout_ticks {
                        silent_ticks = 0;
                        election_timeout_ticks =
                            randomized_election_timeout_ticks(local_node_id);
                        let stale_leader = cluster.leader_id();
                        if stale_leader != local_node_id && stale_leader != 0 {
                            let _ = cluster.set_alive(stale_leader, false);
                        }
                        let transport = RaftRpcRuntime::with_auth_token(
                            AuthenticatedRaftTransport::new(
                                HttpRaftTransport::with_shared_peers(peers.clone(), http_options)
                                    .scoped_to_shard(scoped_rpc_shard),
                                auth_token.clone(),
                            ),
                            rpc_options,
                            Some(auth_token.clone()),
                        );
                        // Ask before committing to an election. Raising the term is what forces a
                        // healthy leader to stand down, so a node that cannot reach a majority
                        // must never do it: otherwise one unreachable node walks its term up on a
                        // timer and disrupts the cluster every time it is heard from again.
                        let collect = |template: VoteRequest| {
                            let client = transport.clone();
                            let observer = cluster.clone();
                            vote_round.collect(
                                template,
                                &peer_ids,
                                Duration::from_millis(rpc_options.deadline_ms.max(1)),
                                move |request| client.request_vote(request).ok(),
                                |grants| cluster.voter_quorum_reached(grants),
                                move |term| {
                                    if let Err(err) = observer.observe_higher_term(local_node_id, term) {
                                        tracing::warn!(error = %err, "raft: failed to persist higher election term");
                                    }
                                },
                            )
                        };
                        let could_win = match cluster.prepare_pre_vote(local_node_id) {
                            Ok(probe) => cluster.voter_quorum_reached(&collect(probe).0),
                            Err(_) => false,
                        };
                        if !could_win {
                            let _ = cluster.tick_election();
                            thread::sleep(timer_sleep);
                            continue;
                        }
                        if let Ok(template) = cluster.prepare_campaign(local_node_id) {
                            // The self-vote was made durable by prepare_campaign.
                            let (grants, highest_term) = collect(template.clone());
                            if highest_term > template.term {
                                let _ =
                                    cluster.observe_higher_term(local_node_id, highest_term);
                            } else if cluster.voter_quorum_reached(&grants) && matches!(
                                cluster.conclude_campaign(local_node_id, template.term, grants.len()),
                                Ok(true)
                            ) {
                                // Won: heartbeat at once, in this same iteration, so the
                                // peers learn the new leader before their own election
                                // timeouts fire and supersede it.
                                force_heartbeat = true;
                                last_contact_epoch = cluster.leader_contact_epoch();
                                if !write_election_marker {
                                    continue;
                                }
                                // Commit one entry of this term, which moves the commit point to
                                // cover everything before it. Until that happens a leader cannot
                                // safely treat older entries as committed however many replicas
                                // hold them, so entries above the commit point it restarted with
                                // would stay unapplied on an idle cluster.
                                //
                                // Off this thread: proposing takes the propose lock and a network
                                // round trip, and the timer loop has heartbeats to send.
                                {
                                    let cluster = cluster.clone();
                                    let transport = transport.clone();
                                    thread::spawn(move || {
                                        match cluster.propose_distributed(
                                            Command::LeaderEstablish,
                                            &transport,
                                        ) {
                                            Ok(_) => tracing::info!(
                                                kind = "data",
                                                node_id = local_node_id,
                                                "raft: new leader established its commit point"
                                            ),
                                            // Not fatal: the next write establishes it instead.
                                            // Worth saying, because until then a restarted leader
                                            // serves whatever commit point it came back with.
                                            Err(err) => tracing::warn!(
                                                kind = "data",
                                                node_id = local_node_id,
                                                error = %err,
                                                "raft: new leader could not establish its commit point"
                                            ),
                                        }
                                    });
                                }
                                continue;
                            }
                        }
                    }
                }
                let _ = cluster.tick_election();
                thread::sleep(timer_sleep);
            }
            // `stop` returns only once nothing is still writing the WAL.
            if let Some(compaction) = compaction {
                let _ = compaction.join();
            }
        });
        ProductionRaftTimerHandle { stop, handle }
    }

    pub fn status(&self) -> RaftClusterStatus {
        self.cluster.status()
    }

    pub fn validate_ready(&self) -> Result<(), RaftError> {
        self.options.validate()?;
        let status = self.cluster.status();
        if !status.has_majority {
            return Err(RaftError::NoMajority {
                live: status.live_voters,
                required: status.majority,
            });
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct ProductionRaftTimerHandle {
    stop: Arc<AtomicBool>,
    handle: thread::JoinHandle<()>,
}

impl ProductionRaftTimerHandle {
    pub fn stop(self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = self.handle.join();
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProductionMetaRaftRuntimeOptions {
    pub engine: ProductionRaftEngineKind,
    pub local_node_id: RaftNodeId,
    pub nodes: Vec<ProductionRaftNode>,
    pub config: RaftConfig,
    pub heartbeat_interval_ms: u64,
    pub election_tick_ms: u64,
    pub failure_detector_interval_ms: u64,
    pub stale_server_after_ms: u64,
    /// How often the timer loop asks whether the applied raft log has grown past
    /// [`RaftConfig::max_applied_log_bytes`] and should be compacted into a
    /// snapshot. Zero disables the check.
    ///
    /// Nothing used to ask. `maybe_trigger_snapshot` was implemented, and the
    /// config already said to compact at a threshold, but no loop ever called
    /// it -- so the log grew for the life of the process.
    pub snapshot_check_interval_ms: u64,
    /// Refuse to let a resource the metaserver convicted register its way back
    /// into service; only an explicit unfreeze returns it.
    ///
    /// Carried here because a raft node's metadata is built inside the cluster,
    /// so the process cannot configure it through the usual builder.
    pub forbid_self_clearing_conviction: bool,
}

impl ProductionMetaRaftRuntimeOptions {
    pub fn validate(&self) -> Result<(), RaftError> {
        self.config
            .validate()
            .map_err(|err| RaftError::InvalidConfig(err.to_string()))?;
        validate_production_voters(&self.nodes, self.local_node_id)?;
        if self.heartbeat_interval_ms == 0
            || self.election_tick_ms == 0
            || self.failure_detector_interval_ms == 0
        {
            return Err(RaftError::InvalidConfig(
                "production meta raft intervals must be non-zero".to_string(),
            ));
        }
        Ok(())
    }

    pub(super) fn voter_ids(&self) -> Vec<RaftNodeId> {
        self.nodes.iter().map(|node| node.node_id).collect()
    }
}

#[derive(Debug, Clone)]
pub struct ProductionMetaRaftRuntime {
    options: ProductionMetaRaftRuntimeOptions,
    cluster: MetaRaftCluster,
}

impl ProductionMetaRaftRuntime {
    pub fn start(options: ProductionMetaRaftRuntimeOptions) -> Result<Self, RaftError> {
        options.validate()?;
        let cluster =
            MetaRaftCluster::new_with_config(options.voter_ids(), options.config.clone())?;
        cluster.set_conviction_lock(options.forbid_self_clearing_conviction);
        Ok(Self { options, cluster })
    }

    pub fn start_networked(
        options: ProductionMetaRaftRuntimeOptions,
        store_dir: &std::path::Path,
        token: String,
    ) -> Result<Self, RaftError> {
        options.validate()?;
        let network = metadata_consensus_runtime::MetadataConsensus::start(
            &options, store_dir, token,
        )?;
        let mut cluster = MetaRaftCluster::new_with_config(
            [options.local_node_id], options.config.clone(),
        )?;
        cluster.network = Some(network);
        Ok(Self { options, cluster })
    }

    pub fn is_peer_path(path: &str) -> bool {
        metadata_consensus_runtime::MetadataConsensus::is_peer_path(path)
    }

    pub fn accepts_peer_token(&self, token: Option<&str>) -> bool {
        self.cluster.network.as_ref().is_some_and(|network| network.accepts_peer_token(token))
    }

    pub fn receive_peer(&self, request: &crate::http::HttpRequest) -> Option<(u16, Vec<u8>)> {
        self.cluster.network.as_ref().map(|network| network.receive(request))
    }

    pub fn cluster(&self) -> MetaRaftCluster {
        self.cluster.clone()
    }

    /// Which node leads, and the address it was configured with.
    ///
    /// `RaftClusterStatus` carries the leader's id and no address, and the
    /// addresses live only in the options -- so nothing could answer "where do
    /// I send a change" without them.
    pub fn leader_endpoint(&self) -> Option<(RaftNodeId, String)> {
        if let Some(network) = &self.cluster.network {
            use openraft::async_runtime::WatchReceiver;
            let metrics = network.raft.metrics();
            let metrics = metrics.borrow_watched();
            let leader = metrics.current_leader?;
            let node = metrics.membership_config.nodes().find(|(id, _)| **id == leader)?.1;
            return Some((leader, node.addr.clone()));
        }
        let leader_id = self.status().leader_id;
        self.options
            .nodes
            .iter()
            .find(|node| node.node_id == leader_id)
            .map(|node| (leader_id, node.addr.clone()))
    }

    /// The node this process is, which is what makes the answer above useful:
    /// a caller can tell whether it is already talking to the leader.
    pub fn local_node_id(&self) -> RaftNodeId {
        self.options.local_node_id
    }

    #[cfg(test)]
    pub(in crate::raft) fn local_fixture_peer(&self, node_id: RaftNodeId) -> Self {
        assert!(self.cluster.network.is_none());
        let mut peer = self.clone();
        peer.options.local_node_id = node_id;
        peer
    }

    pub fn status(&self) -> RaftClusterStatus {
        self.cluster.status()
    }

    pub fn validate_ready(&self) -> Result<(), RaftError> {
        self.options.validate()?;
        if let Some(network) = &self.cluster.network {
            return network.run(async {
                tokio::time::timeout(
                    Duration::from_secs(2), network.raft.ensure_linearizable(openraft::raft::ReadPolicy::ReadIndex),
                ).await
            })
            .map_err(|_| RaftError::LeaderUnavailable)?
            .map(|_| ())
            .map_err(|_| RaftError::LeaderUnavailable);
        }
        let status = self.status();
        if !status.has_majority {
            return Err(RaftError::NoMajority {
                live: status.live_voters,
                required: status.majority,
            });
        }
        Ok(())
    }

    pub fn propose(&self, command: MetaCommand) -> Result<(), RaftError> {
        self.cluster.propose(command)
    }

    pub fn propose_mutation(&self, mutation: MetaMutation) -> Result<Status, RaftError> {
        self.cluster.propose_mutation(mutation)
    }

    /// Read committed progress before the elected metaserver resumes scheduling.
    pub fn rebalance_scheduler_state(&self) -> Result<Option<RaftPersistedSchedulerState>, RaftError> {
        self.validate_ready()?;
        if let Some(network) = &self.cluster.network {
            return Ok(network.run(network.state.rebalance_scheduler_state()));
        }
        let inner = self.cluster.inner.read().expect("meta raft lock poisoned");
        if inner.leader_id != self.options.local_node_id {
            return Err(RaftError::NotLeader { node_id: self.options.local_node_id });
        }
        let leader = inner.nodes.get(&inner.leader_id).ok_or(RaftError::LeaderUnavailable)?;
        Ok(leader.state.scheduler_state.clone())
    }

    /// Return the state-machine result so a scheduler can distinguish stale progress from success.
    pub fn persist_shard_rebalance_scheduler_state(
        &self,
        expected_generation: Option<u64>,
        state: RaftPersistedSchedulerState,
    ) -> Result<Status, RaftError> {
        if self.leader_endpoint().map(|(leader, _)| leader) != Some(self.options.local_node_id) {
            return Err(RaftError::NotLeader { node_id: self.options.local_node_id });
        }
        self.cluster.propose_inner(MetaCommand::PersistShardSchedulerState {
            expected_generation,
            state,
        })?.ok_or(RaftError::LeaderUnavailable)
    }

    pub fn reserve_initial_shard_assignment(
        &self,
        assignment: InitialShardAssignment,
    ) -> Result<Status, RaftError> {
        if self.leader_endpoint().map(|(leader, _)| leader) != Some(self.options.local_node_id) {
            return Err(RaftError::NotLeader { node_id: self.options.local_node_id });
        }
        self.cluster.propose_inner(MetaCommand::ReserveInitialShardAssignment(assignment))?
            .ok_or(RaftError::LeaderUnavailable)
    }

    pub fn publish_initial_shard_assignment(
        &self,
        assignment: InitialShardAssignment,
        leader_id: RaftNodeId,
    ) -> Result<Status, RaftError> {
        if self.leader_endpoint().map(|(leader, _)| leader) != Some(self.options.local_node_id) {
            return Err(RaftError::NotLeader { node_id: self.options.local_node_id });
        }
        self.cluster.propose_inner(MetaCommand::PublishInitialShardAssignment {
            assignment,
            leader_id,
        })?.ok_or(RaftError::LeaderUnavailable)
    }

    pub fn initial_shard_assignments(&self) -> Result<BTreeMap<ShardId, InitialShardAssignment>, RaftError> {
        self.validate_ready()?;
        if let Some(network) = &self.cluster.network {
            return Ok(network.run(network.state.initial_shard_assignments()));
        }
        let inner = self.cluster.inner.read().expect("meta raft lock poisoned");
        if inner.leader_id != self.options.local_node_id {
            return Err(RaftError::NotLeader { node_id: self.options.local_node_id });
        }
        let leader = inner.nodes.get(&inner.leader_id).ok_or(RaftError::LeaderUnavailable)?;
        Ok(leader.state.initial_shard_assignments.clone())
    }

    pub fn shard_rebalance_scheduler_states(
        &self,
        candidates: &BTreeSet<ShardId>,
    ) -> Result<BTreeMap<ShardId, RaftPersistedSchedulerState>, RaftError> {
        self.validate_ready()?;
        if let Some(network) = &self.cluster.network {
            return Ok(network.run(network.state.shard_rebalance_scheduler_states(candidates)));
        }
        let inner = self.cluster.inner.read().expect("meta raft lock poisoned");
        if inner.leader_id != self.options.local_node_id {
            return Err(RaftError::NotLeader { node_id: self.options.local_node_id });
        }
        let leader = inner.nodes.get(&inner.leader_id).ok_or(RaftError::LeaderUnavailable)?;
        Ok(leader.state.selected_shard_scheduler_states(candidates))
    }

    /// Return the state-machine result so a scheduler can distinguish stale progress from success.
    pub fn persist_rebalance_scheduler_state(
        &self,
        state: RaftPersistedSchedulerState,
    ) -> Result<Status, RaftError> {
        if self.leader_endpoint().map(|(leader, _)| leader) != Some(self.options.local_node_id) {
            return Err(RaftError::NotLeader { node_id: self.options.local_node_id });
        }
        self.cluster.propose_inner(MetaCommand::PersistSchedulerState(state))?
            .ok_or(RaftError::LeaderUnavailable)
    }

    /// Admit a load and persist its move intent before any datanode action can run.
    pub fn submit_rebalance_move(
        &self,
        expected_generation: u64,
        plan: crate::rebalance::ShardMovePlan,
        target_addr: String,
        load_request: crate::control::LoadShardRequest,
        now_ms: u64,
    ) -> Result<Status, RaftError> {
        let Some(current) = self.rebalance_scheduler_state()? else {
            return Ok(Status::error("scheduler_not_initialized", "partition-set topology is missing"));
        };
        if current.raft_generation != expected_generation {
            return Ok(Status::error("scheduler_generation_conflict", "move plan is stale"));
        }
        match current.with_queued_move(plan, target_addr, load_request, now_ms) {
            Ok(next) => self.persist_rebalance_scheduler_state(next),
            Err(error) => Ok(Status::error("scheduler_move_rejected", error.to_string())),
        }
    }

    pub fn complete_rebalance_target_load(
        &self,
        expected_generation: u64,
        task_id: u64,
        now_ms: u64,
    ) -> Result<Status, RaftError> {
        let Some(current) = self.rebalance_scheduler_state()? else {
            return Ok(Status::error("scheduler_not_initialized", "partition-set topology is missing"));
        };
        if current.raft_generation != expected_generation {
            return Ok(Status::error("scheduler_generation_conflict", "load acknowledgement is stale"));
        }
        match current.with_target_loaded(task_id, now_ms) {
            Ok(next) => self.persist_rebalance_scheduler_state(next),
            Err(error) => Ok(Status::error("scheduler_load_rejected", error.to_string())),
        }
    }

    pub fn complete_rebalance_freeze_membership(
        &self,
        expected_generation: u64,
        task_id: u64,
        now_ms: u64,
    ) -> Result<Status, RaftError> {
        let Some(current) = self.rebalance_scheduler_state()? else {
            return Ok(Status::error("scheduler_not_initialized", "partition-set topology is missing"));
        };
        if current.raft_generation != expected_generation {
            return Ok(Status::error("scheduler_generation_conflict", "membership acknowledgement is stale"));
        }
        match current.with_freeze_membership_applied(task_id, now_ms) {
            Ok(next) => self.persist_rebalance_scheduler_state(next),
            Err(error) => Ok(Status::error("scheduler_membership_rejected", error.to_string())),
        }
    }

    pub fn complete_rebalance_replacement_membership(
        &self,
        expected_generation: u64,
        task_id: u64,
        committed_voters: &[RaftNodeId],
        data_leader_id: RaftNodeId,
        now_ms: u64,
    ) -> Result<Status, RaftError> {
        self.commit_rebalance_replacement(
            None, expected_generation, task_id, committed_voters, data_leader_id, now_ms,
        )
    }

    pub fn commit_rebalance_replacement(
        &self,
        shard_id: Option<ShardId>,
        expected_generation: u64,
        task_id: u64,
        committed_voters: &[RaftNodeId],
        data_leader_id: RaftNodeId,
        now_ms: u64,
    ) -> Result<Status, RaftError> {
        if self.leader_endpoint().map(|(leader, _)| leader) != Some(self.options.local_node_id) {
            return Err(RaftError::NotLeader { node_id: self.options.local_node_id });
        }
        self.cluster.propose_inner(MetaCommand::CommitRebalanceReplacement {
            shard_id,
            generation: expected_generation,
            task_id,
            voters: committed_voters.to_vec(),
            data_leader_id,
            now_ms,
        })?.ok_or(RaftError::LeaderUnavailable)
    }

    pub fn complete_rebalance_source_unload(
        &self,
        expected_generation: u64,
        task_id: u64,
        source_node_id: RaftNodeId,
        source_load_version: u64,
        now_ms: u64,
    ) -> Result<Status, RaftError> {
        let Some(current) = self.rebalance_scheduler_state()? else {
            return Ok(Status::error("scheduler_not_initialized", "partition-set topology is missing"));
        };
        if current.raft_generation != expected_generation {
            return Ok(Status::error("scheduler_generation_conflict", "source unload acknowledgement is stale"));
        }
        match current.with_source_unloaded(task_id, source_node_id, source_load_version, now_ms) {
            Ok(next) => self.persist_rebalance_scheduler_state(next),
            Err(error) => Ok(Status::error("scheduler_unload_rejected", error.to_string())),
        }
    }

    pub fn list_membership(&self) -> Vec<RaftNodeId> {
        self.status()
            .nodes
            .into_iter()
            .filter(|node| node.replica_role.participates_in_quorum())
            .map(|node| node.node_id)
            .collect()
    }

    pub fn add_node(
        &self,
        node_id: RaftNodeId,
        role: RaftReplicaRole,
    ) -> Result<RaftScaleChangeReport, RaftError> {
        if !role.participates_in_quorum() || matches!(role, RaftReplicaRole::Witness) {
            return Err(RaftError::InvalidConfig(format!(
                "metaserver raft currently supports voter membership only, requested {role:?}"
            )));
        }
        if let Some(network) = &self.cluster.network {
            let report = network.change_membership(|voters| {
                if !voters.insert(node_id) {
                    return Err(RaftError::NodeAlreadyExists(node_id));
                }
                Ok(())
            })?;
            return Ok(network.scale_report(report));
        }
        self.cluster.add_node_safely(node_id)
    }

    pub fn remove_node(&self, node_id: RaftNodeId) -> Result<RaftScaleChangeReport, RaftError> {
        if let Some(network) = &self.cluster.network {
            let report = network.change_membership(|voters| {
                if !voters.remove(&node_id) {
                    return Err(RaftError::NodeNotFound(node_id));
                }
                Ok(())
            })?;
            return Ok(network.scale_report(report));
        }
        self.cluster.remove_node_safely(node_id)
    }

    pub fn apply_membership(
        &self,
        new_voters: impl IntoIterator<Item = RaftNodeId>,
    ) -> Result<RaftMembershipChangeReport, RaftError> {
        if let Some(network) = &self.cluster.network {
            let new = new_voters.into_iter().collect();
            return network.change_membership(move |voters| {
                *voters = new;
                Ok(())
            });
        }
        self.cluster.apply_membership_change_safely(new_voters)
    }

    pub fn drive_data_raft_membership_workflow(
        &self,
        data_cluster: &RaftCluster,
        learner_id: RaftNodeId,
        requested_leader_id: Option<RaftNodeId>,
        remove_voter_id: Option<RaftNodeId>,
    ) -> Result<MetaDataRaftMembershipWorkflowReport, RaftError> {
        self.validate_ready()?;
        let shard_id = data_cluster.shard_id();
        let initial_status = data_cluster.status();
        let initial_voters = initial_status
            .nodes
            .iter()
            .filter(|node| node.replica_role.participates_in_quorum())
            .map(|node| node.node_id)
            .collect::<Vec<_>>();
        let required_catch_up_index = initial_status.commit_index;
        let mut learner_added = false;
        if data_cluster.local_status(learner_id).is_err() {
            data_cluster.add_node_with_role(learner_id, RaftReplicaRole::Learner)?;
            learner_added = true;
        }

        data_cluster.catch_up(learner_id)?;
        let learner_status = data_cluster.local_status(learner_id)?;
        let catch_up_verified = learner_status.lag == 0;
        let learner_catch_up_index = learner_status.commit_index;
        if !catch_up_verified {
            return Err(RaftError::ReplicaLagging {
                replica_id: learner_id,
                replica_commit_index: learner_status.commit_index,
                leader_commit_index: data_cluster.status().commit_index,
            });
        }

        let mut target_voters = data_cluster.membership().voters;
        if !target_voters.contains(&learner_id) {
            target_voters.push(learner_id);
        }
        target_voters.sort_unstable();
        target_voters.dedup();
        data_cluster.begin_joint_consensus(target_voters)?;
        data_cluster.promote_learner_to_voter(learner_id)?;
        if let Err(err) = data_cluster.catch_up_live_followers() {
            let _ = data_cluster.abort_joint_consensus();
            return Err(err);
        }
        let committed_membership = match data_cluster.commit_joint_consensus() {
            Ok(membership) => membership,
            Err(err) => {
                let _ = data_cluster.abort_joint_consensus();
                return Err(err);
            }
        };
        let voters_after_promote = committed_membership.voters.clone();

        let mut leader_transferred = false;
        if let Some(target_leader_id) = requested_leader_id {
            data_cluster.transfer_leader(target_leader_id)?;
            leader_transferred = data_cluster.leader_id() == target_leader_id;
        }

        let mut voter_removed = false;
        if let Some(remove_voter_id) = remove_voter_id {
            data_cluster.remove_node_safely(remove_voter_id)?;
            voter_removed = true;
        }

        let final_status = data_cluster.status();
        let final_voters = final_status
            .nodes
            .iter()
            .filter(|node| node.replica_role.participates_in_quorum())
            .map(|node| node.node_id)
            .collect::<Vec<_>>();
        Ok(MetaDataRaftMembershipWorkflowReport {
            shard_id,
            learner_id,
            removed_voter_id: remove_voter_id,
            requested_leader_id,
            initial_voters,
            learner_added,
            catch_up_verified,
            learner_catch_up_index,
            required_catch_up_index,
            promoted_to_voter: true,
            membership_committed: !committed_membership.voters.is_empty(),
            voters_after_promote,
            leader_transferred,
            voter_removed,
            final_leader_id: final_status.leader_id,
            final_voters,
            commit_index: final_status.commit_index,
        })
    }

    pub fn trigger_snapshot(&self) -> Result<MetaRaftSnapshot, RaftError> {
        self.cluster.create_snapshot()
    }

    pub fn wait_for_log_applied(&self) -> Result<ReadIndexResponse, RaftError> {
        self.cluster.read_index(self.options.local_node_id)
    }

    pub fn read_index(&self, node_id: RaftNodeId) -> Result<ReadIndexResponse, RaftError> {
        self.cluster.read_index(node_id)
    }

    pub fn transfer_leader(&self, node_id: RaftNodeId) -> Result<(), RaftError> {
        if let Some(network) = &self.cluster.network {
            return network.transfer_leader(node_id);
        }
        self.cluster.transfer_leader(node_id)
    }

    pub fn start_timer_loop(&self) -> ProductionRaftTimerHandle {
        let cluster = self.cluster.clone();
        let heartbeat_interval = Duration::from_millis(self.options.heartbeat_interval_ms);
        let election_tick = Duration::from_millis(self.options.election_tick_ms);
        let failure_detector_interval =
            Duration::from_millis(self.options.failure_detector_interval_ms);
        let stale_server_after_ms = self.options.stale_server_after_ms;
        let snapshot_check_interval = self.options.snapshot_check_interval_ms;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            let mut last_heartbeat = InstantCompat::now();
            let mut last_failure_detector = InstantCompat::now();
            let mut last_snapshot_check = InstantCompat::now();
            while !stop_thread.load(Ordering::SeqCst) {
                if cluster.network.is_none() && snapshot_check_interval > 0
                    && last_snapshot_check.elapsed()
                        >= Duration::from_millis(snapshot_check_interval)
                {
                    // Cheap unless the byte threshold is crossed, and it errors
                    // on a follower -- only the leader compacts.
                    if let Ok(report) = cluster.maybe_trigger_snapshot() {
                        if report.triggered {
                            tracing::info!(
                                kind = "meta",
                                applied_index = report.applied_index,
                                applied_log_bytes = report.applied_log_bytes,
                                max_applied_log_bytes = report.max_applied_log_bytes,
                                "raft: compacted the applied log into a snapshot"
                            );
                        }
                    }
                    last_snapshot_check = InstantCompat::now();
                }
                if cluster.network.is_none() && last_heartbeat.elapsed() >= heartbeat_interval {
                    let _ = cluster.failover_primary();
                    let _ = cluster.catch_up_live_followers();
                    last_heartbeat = InstantCompat::now();
                }
                if stale_server_after_ms > 0
                    && last_failure_detector.elapsed() >= failure_detector_interval
                {
                    let is_leader = cluster.network.as_ref().is_none_or(|network| {
                        use openraft::async_runtime::WatchReceiver;
                        let metrics = network.raft.metrics();
                        let metrics = metrics.borrow_watched();
                        metrics.current_leader == Some(metrics.id)
                    });
                    if is_leader {
                        let _ = cluster.freeze_stale_servers(stale_server_after_ms);
                    }
                    last_failure_detector = InstantCompat::now();
                }
                thread::sleep(election_tick);
            }
        });
        ProductionRaftTimerHandle { stop, handle }
    }
}
