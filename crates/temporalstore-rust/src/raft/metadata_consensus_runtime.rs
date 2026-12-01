// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    path::Path,
    sync::Arc,
};

use openraft::async_runtime::WatchReceiver;
use openraft::{BasicNode, Config, Raft, SnapshotPolicy};
use openraft_legacy::network_v1::{AppendEntriesResponse, ChunkedSnapshotReceiver};
use tokio::runtime::{Handle, Runtime};

use super::metadata_consensus_log::{MetaConsensusLog, MetaConsensusTypes, TimedMetaCommand};
use super::metadata_consensus_network::{
    MetaConsensusNetwork, PeerRequest, APPEND_PATH, SNAPSHOT_PATH, TRANSFER_PATH, VOTE_PATH,
};
use super::metadata_consensus_state::MetaConsensusState;
use super::{
    current_time_ms, majority, JointConsensusMembership, MetaCommand,
    ProductionMetaRaftRuntimeOptions, RaftClusterStatus, RaftError, RaftMembership,
    RaftMembershipChangeKind, RaftMembershipChangePlan, RaftMembershipChangeReport, RaftNodeStatus,
    RaftReplicaRole, RaftRole, RaftScaleChangeReport, RaftSnapshotTriggerReport, Status,
};
use crate::http::{json_response, HttpRequest};

#[derive(Clone)]
pub(super) struct MetadataConsensus {
    local_id: u64,
    token: Arc<str>,
    quorum_contact_ms: u64,
    configured_nodes: Arc<BTreeMap<u64, BasicNode>>,
    membership_change: Arc<tokio::sync::Mutex<()>>,
    runtime: Arc<Runtime>,
    pub(super) raft: Raft<MetaConsensusTypes, MetaConsensusState>,
    pub(super) state: MetaConsensusState,
}

impl std::fmt::Debug for MetadataConsensus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MetadataConsensus")
            .field("local_id", &self.local_id)
            .finish()
    }
}

impl MetadataConsensus {
    pub(super) fn start(
        options: &ProductionMetaRaftRuntimeOptions,
        path: &Path,
        token: String,
    ) -> Result<Self, RaftError> {
        if token.len() < 16 || !token.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(RaftError::InvalidConfig(
                "metadata peer token must contain at least 16 visible ASCII bytes".into(),
            ));
        }
        let token = Arc::<str>::from(token);
        let local_id = options.local_node_id;
        let members: BTreeMap<_, _> = options
            .nodes
            .iter()
            .map(|node| (node.node_id, BasicNode::new(node.addr.clone())))
            .collect();
        let heartbeat = options.heartbeat_interval_ms;
        let election_min = heartbeat.saturating_mul(3).max(options.election_tick_ms);
        let config = Config {
            heartbeat_interval: heartbeat,
            election_timeout_min: election_min,
            election_timeout_max: election_min.saturating_mul(2),
            snapshot_max_chunk_size: 256 * 1024,
            snapshot_policy: if options.snapshot_check_interval_ms > 0 {
                SnapshotPolicy::LogsSinceLast(10_000)
            } else {
                SnapshotPolicy::Never
            },
            ..Config::default()
        }
        .validate()
        .map_err(raft_config_error)?;
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("metadata-consensus")
                .enable_all()
                .build()
                .map_err(raft_config_error)?,
        );
        let log = MetaConsensusLog::open(path).map_err(raft_config_error)?;
        let state = MetaConsensusState::open(log.clone(), options.forbid_self_clearing_conviction)
            .map_err(raft_config_error)?;
        let raft = block_on(&runtime, async {
            let raft = Raft::new(
                local_id,
                Arc::new(config),
                MetaConsensusNetwork::new(Arc::clone(&token)),
                log,
                state.clone(),
            )
            .await
            .map_err(raft_config_error)?;
            if members.keys().next() == Some(&local_id)
                && !raft.is_initialized().await.map_err(raft_config_error)?
            {
                raft.initialize(members.clone())
                    .await
                    .map_err(raft_config_error)?;
            }
            Ok::<_, RaftError>(raft)
        })?;
        Ok(Self {
            local_id,
            token,
            quorum_contact_ms: election_min,
            configured_nodes: Arc::new(members),
            membership_change: Arc::new(tokio::sync::Mutex::new(())),
            runtime,
            raft,
            state,
        })
    }

    pub(super) fn is_peer_path(path: &str) -> bool {
        matches!(
            path,
            APPEND_PATH | VOTE_PATH | SNAPSHOT_PATH | TRANSFER_PATH
        )
    }

    pub(super) fn accepts_peer_token(&self, token: Option<&str>) -> bool {
        token == Some(self.token.as_ref())
    }

    pub(super) fn receive(&self, request: &HttpRequest) -> (u16, Vec<u8>) {
        if request.method != "POST" {
            return json_response(
                405,
                &Status::error("method_not_allowed", "metadata peer RPC requires POST"),
            );
        }
        macro_rules! receive {
            ($rpc:ident) => {{
                match serde_json::from_slice::<PeerRequest<_>>(&request.body) {
                    Ok(peer) if peer.target_id == self.local_id => {
                        let result = self.run(self.raft.$rpc(peer.request));
                        json_response(200, &result)
                    }
                    _ => json_response(
                        400,
                        &Status::error("bad_request", "invalid metadata peer request"),
                    ),
                }
            }};
        }
        match request.path.as_str() {
            APPEND_PATH => match serde_json::from_slice::<PeerRequest<_>>(&request.body) {
                Ok(peer) if peer.target_id == self.local_id => {
                    let result = self
                        .run(self.raft.append_entries(peer.request))
                        .map(AppendEntriesResponse::from);
                    json_response(200, &result)
                }
                _ => json_response(
                    400,
                    &Status::error("bad_request", "invalid metadata peer request"),
                ),
            },
            VOTE_PATH => receive!(vote),
            SNAPSHOT_PATH => receive!(install_snapshot),
            TRANSFER_PATH => match serde_json::from_slice::<PeerRequest<_>>(&request.body) {
                Ok(peer) if peer.target_id == self.local_id => {
                    match self.run(self.raft.handle_transfer_leader(peer.request)) {
                        Ok(reply) => json_response(200, &reply),
                        Err(_) => json_response(
                            503,
                            &Status::error("raft_unavailable", "metadata peer is unavailable"),
                        ),
                    }
                }
                _ => json_response(
                    400,
                    &Status::error("bad_request", "invalid metadata peer request"),
                ),
            },
            _ => json_response(
                404,
                &Status::error("not_found", "unknown metadata peer RPC"),
            ),
        }
    }

    pub(super) fn propose(&self, command: MetaCommand) -> Result<Status, RaftError> {
        let request = TimedMetaCommand {
            command,
            leader_time_ms: current_time_ms(),
        };
        self.run(async {
            tokio::time::timeout(
                std::time::Duration::from_secs(3),
                self.raft.client_write(request),
            )
            .await
        })
        .map_err(|_| RaftError::Transport("metadata proposal deadline elapsed".into()))?
        .map(|response| response.data)
        .map_err(|error| RaftError::Transport(error.to_string()))
    }

    pub(super) fn status(&self) -> RaftClusterStatus {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let voter_ids: std::collections::BTreeSet<_> =
            metrics.membership_config.voter_ids().collect();
        let majority = majority(voter_ids.len());
        let leader_id = metrics.current_leader.unwrap_or_default();
        let applied_index = metrics.last_applied.map_or(0, |log| log.index);
        let available = metrics.running_state.is_ok();
        let quorum = available
            && metrics
                .millis_since_quorum_ack
                .is_some_and(|elapsed| elapsed <= self.quorum_contact_ms);
        let nodes = metrics
            .membership_config
            .nodes()
            .map(|(&node_id, _)| {
                let is_local = node_id == self.local_id;
                let last_log_index = if is_local {
                    metrics.last_log_index.unwrap_or_default()
                } else {
                    metrics
                        .replication
                        .as_ref()
                        .and_then(|replication| replication.get(&node_id))
                        .and_then(|log| *log)
                        .map_or(0, |log| log.index)
                };
                RaftNodeStatus {
                    node_id,
                    role: if node_id == leader_id {
                        RaftRole::Leader
                    } else {
                        RaftRole::Follower
                    },
                    replica_role: if voter_ids.contains(&node_id) {
                        RaftReplicaRole::Voter
                    } else {
                        RaftReplicaRole::Learner
                    },
                    current_term: if is_local { metrics.current_term } else { 0 },
                    commit_index: if is_local { applied_index } else { 0 },
                    last_log_index,
                    applied_index: if is_local { applied_index } else { 0 },
                    alive: is_local && available,
                    lag: applied_index.saturating_sub(last_log_index),
                }
            })
            .collect();
        RaftClusterStatus {
            leader_id,
            current_term: metrics.current_term,
            commit_index: applied_index,
            majority,
            live_voters: if quorum {
                majority
            } else {
                usize::from(available && voter_ids.contains(&self.local_id))
            },
            has_majority: quorum,
            leader_lease_valid: quorum,
            nodes,
        }
    }

    pub(super) fn transfer_leader(&self, target: u64) -> Result<(), RaftError> {
        self.run(async {
            let mut receiver = self.raft.metrics();
            {
                let metrics = receiver.borrow_watched();
                if metrics.current_leader != Some(self.local_id) {
                    return Err(RaftError::NotLeader {
                        node_id: self.local_id,
                    });
                }
                if !metrics.membership_config.voter_ids().any(|id| id == target) {
                    return Err(RaftError::NodeNotFound(target));
                }
                if target == self.local_id {
                    return Ok(());
                }
            }
            self.raft
                .trigger()
                .transfer_leader(target)
                .await
                .map_err(raft_config_error)?;
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while receiver.borrow_watched().current_leader != Some(target) {
                    receiver.changed().await.map_err(raft_config_error)?;
                }
                Ok(())
            })
            .await
            .map_err(|_| RaftError::Transport("metadata leader transfer deadline elapsed".into()))?
        })
    }

    pub(super) fn change_membership(
        &self,
        change: impl FnOnce(&mut BTreeSet<u64>) -> Result<(), RaftError> + Send,
    ) -> Result<RaftMembershipChangeReport, RaftError> {
        self.run(async {
            let _membership_change = self.membership_change.lock().await;
            let (leader_id, old) = {
                let receiver = self.raft.metrics();
                let metrics = receiver.borrow_watched();
                let leader_id = metrics.current_leader.ok_or(RaftError::LeaderUnavailable)?;
                if leader_id != self.local_id {
                    return Err(RaftError::NotLeader {
                        node_id: self.local_id,
                    });
                }
                let voters = metrics
                    .membership_config
                    .voter_ids()
                    .collect::<BTreeSet<_>>();
                (leader_id, voters)
            };
            let mut new = old.clone();
            change(&mut new)?;
            if new.is_empty() {
                return Err(RaftError::CannotRemoveLastNode);
            }
            let add_voters = new.difference(&old).copied().collect::<Vec<_>>();
            let remove_voters = old.difference(&new).copied().collect::<Vec<_>>();
            let kind = match (add_voters.is_empty(), remove_voters.is_empty()) {
                (false, true) => RaftMembershipChangeKind::AddVoter,
                (true, false) => RaftMembershipChangeKind::RemoveVoter,
                (false, false) => RaftMembershipChangeKind::ReplaceVoter,
                (true, true) => {
                    return Err(RaftError::InvalidConfig("membership is unchanged".into()))
                }
            };
            let learners = add_voters
                .iter()
                .map(|id| {
                    self.configured_nodes
                        .get(id)
                        .cloned()
                        .map(|node| (*id, node))
                        .ok_or(RaftError::NodeNotFound(*id))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let committed = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                for (id, node) in learners {
                    self.raft
                        .add_learner(id, node, true)
                        .await
                        .map_err(|error| RaftError::Transport(error.to_string()))?;
                }
                self.raft
                    .change_membership(new.clone(), false)
                    .await
                    .map_err(|error| RaftError::Transport(error.to_string()))
            })
            .await
            .map_err(|_| RaftError::Transport("metadata membership deadline elapsed".into()))??;
            let old_voters: Vec<_> = old.into_iter().collect();
            let new_voters: Vec<_> = new.into_iter().collect();
            let plan = RaftMembershipChangePlan {
                shard_id: 0,
                kind,
                old_voters: old_voters.clone(),
                new_voters: new_voters.clone(),
                add_voters: add_voters.clone(),
                remove_voters,
            };
            Ok(RaftMembershipChangeReport {
                plan,
                joint_membership: JointConsensusMembership {
                    old_voters,
                    new_voters: new_voters.clone(),
                },
                committed_membership: RaftMembership {
                    shard_id: 0,
                    voters: new_voters,
                    leader_id,
                },
                caught_up_voters: add_voters,
                leader_id,
                commit_index: committed.log_id.index,
            })
        })
    }

    pub(super) fn scale_report(&self, report: RaftMembershipChangeReport) -> RaftScaleChangeReport {
        let status = self.status();
        RaftScaleChangeReport {
            leader_id: status.leader_id,
            majority: majority(report.committed_membership.voters.len()),
            voters: report.committed_membership.voters,
            live_voters: status.live_voters,
            caught_up_voters: report.caught_up_voters,
        }
    }

    pub(super) fn trigger_snapshot(
        &self,
        log_byte_limit: u64,
    ) -> Result<RaftSnapshotTriggerReport, RaftError> {
        self.run(async {
            let mut metrics = self.raft.metrics();
            let (leader_id, applied, previous) = {
                let metrics = metrics.borrow_watched();
                (
                    metrics.current_leader.unwrap_or_default(),
                    metrics.last_applied,
                    metrics.snapshot,
                )
            };
            if leader_id != self.local_id {
                return Err(RaftError::NotLeader {
                    node_id: self.local_id,
                });
            }
            let triggered = applied > previous;
            if triggered {
                self.raft
                    .trigger()
                    .snapshot()
                    .await
                    .map_err(raft_config_error)?;
                tokio::time::timeout(std::time::Duration::from_secs(3), async {
                    while metrics.borrow_watched().snapshot < applied {
                        metrics.changed().await.map_err(raft_config_error)?;
                    }
                    Ok::<_, RaftError>(())
                })
                .await
                .map_err(|_| RaftError::Transport("metadata snapshot deadline elapsed".into()))??;
            }
            Ok(RaftSnapshotTriggerReport {
                triggered,
                reason: if triggered {
                    "requested"
                } else {
                    "no_new_applied_logs"
                }
                .into(),
                leader_id,
                applied_index: applied.map_or(0, |log| log.index),
                last_snapshot_index: previous.map_or(0, |log| log.index),
                applied_log_bytes: 0,
                max_applied_log_bytes: log_byte_limit,
            })
        })
    }

    pub(super) fn run<F: Future + Send>(&self, future: F) -> F::Output
    where
        F::Output: Send,
    {
        block_on(&self.runtime, future)
    }
}

fn raft_config_error(error: impl std::fmt::Display) -> RaftError {
    RaftError::InvalidConfig(error.to_string())
}

fn block_on<F: Future + Send>(runtime: &Runtime, future: F) -> F::Output
where
    F::Output: Send,
{
    match Handle::try_current() {
        Err(_) => runtime.block_on(future),
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| runtime.block_on(future))
        }
        Ok(_) => std::thread::scope(|scope| {
            scope
                .spawn(|| runtime.block_on(future))
                .join()
                .expect("metadata consensus runtime panicked")
        }),
    }
}
