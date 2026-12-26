// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::{
    collections::BTreeMap,
    io::{self, Cursor},
    sync::Arc,
};

use futures_util::{Stream, TryStreamExt};

use openraft::storage::{EntryResponder, RaftStateMachine, Snapshot};
use openraft::type_config::alias::{SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::{EntryPayload, RaftSnapshotBuilder};
use openraft_legacy::network_v1::SnapshotReceiverFactory;
use rocksdb::WriteBatch;
use tokio::sync::Mutex;

use super::metadata_consensus_log::{LogId, MetaConsensusLog, MetaConsensusTypes};
use super::metadata_consensus_wire as wire;
use super::{InitialShardAssignment, MetaSnapshot, MetaState, ShardId, SingleNodeMeta, Status};

const META: &[u8] = b"snapshot-meta";
const DATA: &[u8] = b"snapshot-data";
type StoreError = io::Error;
type Meta = SnapshotMetaOf<MetaConsensusTypes>;
type Membership = StoredMembershipOf<MetaConsensusTypes>;
type MetadataSnapshot = SnapshotOf<MetaConsensusTypes, Cursor<Vec<u8>>>;

struct SnapshotState {
    routes: MetaState,
    metadata: MetaSnapshot,
}

impl SnapshotState {
    fn encode(&self) -> Vec<u8> {
        wire::encode_snapshot_state(&self.routes, &self.metadata)
    }

    fn decode(bytes: &[u8]) -> Result<Self, StoreError> {
        let (routes, metadata) = wire::decode_snapshot_state(bytes)?;
        Ok(Self { routes, metadata })
    }
}

#[derive(Default)]
struct AppliedState {
    last_applied: Option<LogId>,
    membership: Membership,
    routes: MetaState,
}

#[derive(Clone)]
pub(super) struct MetaConsensusState {
    log: MetaConsensusLog,
    view: SingleNodeMeta,
    state: Arc<Mutex<AppliedState>>,
}

impl MetaConsensusState {
    pub(super) fn open(log: MetaConsensusLog, conviction_lock: bool) -> Result<Self, StoreError> {
        let view = SingleNodeMeta::default().with_conviction_lock(conviction_lock);
        let mut state = AppliedState::default();
        if let Some(snapshot) = read_snapshot(&log)? {
            restore(
                &view,
                &mut state,
                &snapshot.meta,
                SnapshotState::decode(snapshot.snapshot.get_ref())?,
            )?;
        }
        Ok(Self {
            log,
            view,
            state: Arc::new(Mutex::new(state)),
        })
    }

    pub(super) fn view(&self) -> SingleNodeMeta {
        self.view.clone()
    }

    pub(super) async fn rebalance_scheduler_state(
        &self,
    ) -> Option<super::RaftPersistedSchedulerState> {
        self.state.lock().await.routes.scheduler_state.clone()
    }

    pub(super) async fn initial_shard_assignments(&self) -> BTreeMap<ShardId, InitialShardAssignment> {
        self.state.lock().await.routes.initial_shard_assignments.clone()
    }

    pub(super) async fn shard_rebalance_scheduler_states(
        &self,
        candidates: &std::collections::BTreeSet<crate::types::ShardId>,
    ) -> std::collections::BTreeMap<crate::types::ShardId, super::RaftPersistedSchedulerState> {
        self.state.lock().await.routes.selected_shard_scheduler_states(candidates)
    }

    async fn save_snapshot(&self, meta: &Meta, bytes: &[u8]) -> Result<(), StoreError> {
        let mut batch = WriteBatch::default();
        batch.put(META, wire::encode_snapshot_meta(meta));
        batch.put(DATA, bytes);
        self.log.write(batch).await
    }
}

fn read_snapshot(log: &MetaConsensusLog) -> Result<Option<MetadataSnapshot>, StoreError> {
    let view = log.0.snapshot();
    let read = |key| view.get(key).map_err(io::Error::other);
    match (read(META)?, read(DATA)?) {
        (None, None) => Ok(None),
        (Some(meta), Some(bytes)) => Ok(Some(Snapshot {
            meta: wire::decode_snapshot_meta(&meta)?,
            snapshot: Cursor::new(bytes),
        })),
        _ => Err(snapshot_error("metadata snapshot record is incomplete")),
    }
}

fn snapshot_error(message: impl ToString) -> StoreError {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

fn restore(
    view: &SingleNodeMeta,
    state: &mut AppliedState,
    meta: &Meta,
    payload: SnapshotState,
) -> Result<(), StoreError> {
    let status = view.apply_install_snapshot(payload.metadata).status;
    if !status.ok {
        return Err(snapshot_error(status.message));
    }
    state.last_applied = meta.last_log_id;
    state.membership = meta.last_membership.clone();
    state.routes = payload.routes;
    Ok(())
}

impl RaftSnapshotBuilder<MetaConsensusTypes> for MetaConsensusState {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(&mut self) -> Result<MetadataSnapshot, StoreError> {
        let state = self.state.lock().await;
        let meta = Meta {
            last_log_id: state.last_applied,
            last_membership: state.membership.clone(),
        };
        let bytes = SnapshotState {
            routes: state.routes.clone(),
            metadata: self.view.export_snapshot(),
        }
        .encode();
        self.save_snapshot(&meta, &bytes).await?;
        Ok(Snapshot {
            meta,
            snapshot: Cursor::new(bytes),
        })
    }
}

impl RaftStateMachine<MetaConsensusTypes> for MetaConsensusState {
    type SnapshotBuilder = Self;
    type SnapshotData = Cursor<Vec<u8>>;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, Membership), StoreError> {
        let state = self.state.lock().await;
        Ok((state.last_applied, state.membership.clone()))
    }

    async fn apply<S>(&mut self, mut entries: S) -> Result<(), StoreError>
    where
        S: Stream<Item = Result<EntryResponder<MetaConsensusTypes>, io::Error>> + Unpin + Send,
    {
        let mut state = self.state.lock().await;
        while let Some((entry, responder)) = entries.try_next().await? {
            let status = match entry.payload {
                EntryPayload::Blank => Status::ok(),
                EntryPayload::Normal(request) => {
                    state
                        .routes
                        .apply(&self.view, &request.command, request.leader_time_ms)
                }
                EntryPayload::Membership(membership) => {
                    state.membership = Membership::new(Some(entry.log_id), membership);
                    Status::ok()
                }
            };
            state.last_applied = Some(entry.log_id);
            if let Some(responder) = responder {
                responder.send(status);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &Meta,
        snapshot: Cursor<Vec<u8>>,
    ) -> Result<(), StoreError> {
        let mut state = self.state.lock().await;
        let bytes = snapshot.into_inner();
        let payload = SnapshotState::decode(&bytes)?;
        let status = SingleNodeMeta::default()
            .apply_install_snapshot(payload.metadata.clone())
            .status;
        if !status.ok {
            return Err(snapshot_error(status.message));
        }
        self.save_snapshot(meta, &bytes).await?;
        restore(&self.view, &mut state, meta, payload)
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<MetadataSnapshot>, StoreError> {
        read_snapshot(&self.log)
    }
}

impl SnapshotReceiverFactory<MetaConsensusTypes> for MetaConsensusState {
    type SnapshotReceiver = Cursor<Vec<u8>>;

    async fn begin_receiving_snapshot(&mut self) -> Result<Self::SnapshotReceiver, io::Error> {
        Ok(Cursor::new(Vec::new()))
    }
}
