// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::{io::Cursor, sync::Arc};

use openraft::storage::{RaftStateMachine, Snapshot};
use openraft::{
    AnyError, BasicNode, Entry, EntryPayload, LogId, RaftSnapshotBuilder, SnapshotMeta,
    StorageError, StorageIOError, StoredMembership,
};
use rocksdb::WriteBatch;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use super::metadata_consensus_log::{MetaConsensusLog, MetaConsensusTypes};
use super::{MetaSnapshot, MetaState, SingleNodeMeta, Status};

const META: &[u8] = b"snapshot-meta";
const DATA: &[u8] = b"snapshot-data";
type StoreError = StorageError<u64>;
type Meta = SnapshotMeta<u64, BasicNode>;

#[derive(Serialize, Deserialize)]
struct SnapshotState {
    routes: MetaState,
    metadata: MetaSnapshot,
}

#[derive(Default)]
struct AppliedState {
    last_applied: Option<LogId<u64>>,
    membership: StoredMembership<u64, BasicNode>,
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
                decode(snapshot.snapshot.get_ref())?,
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

    async fn save_snapshot(&self, meta: &Meta, bytes: &[u8]) -> Result<(), StoreError> {
        let mut batch = WriteBatch::default();
        batch.put(META, encode(meta)?);
        batch.put(DATA, bytes);
        self.log
            .write(batch)
            .await
            .map_err(|error| StorageIOError::write_snapshot(None, error).into())
    }
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, StoreError> {
    serde_json::to_vec(value)
        .map_err(|error| StorageIOError::write_snapshot(None, AnyError::new(&error)).into())
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, StoreError> {
    serde_json::from_slice(bytes)
        .map_err(|error| StorageIOError::read_snapshot(None, AnyError::new(&error)).into())
}

fn read_snapshot(
    log: &MetaConsensusLog,
) -> Result<Option<Snapshot<MetaConsensusTypes>>, StoreError> {
    let view = log.0.snapshot();
    let read = |key| {
        view.get(key)
            .map_err(|error| StorageIOError::read_snapshot(None, AnyError::new(&error)))
    };
    match (read(META)?, read(DATA)?) {
        (None, None) => Ok(None),
        (Some(meta), Some(bytes)) => Ok(Some(Snapshot {
            meta: decode(&meta)?,
            snapshot: Box::new(Cursor::new(bytes)),
        })),
        _ => Err(snapshot_error("metadata snapshot record is incomplete")),
    }
}

fn snapshot_error(message: impl ToString) -> StoreError {
    StorageIOError::read_snapshot(None, AnyError::error(message.to_string())).into()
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
    async fn build_snapshot(&mut self) -> Result<Snapshot<MetaConsensusTypes>, StoreError> {
        let state = self.state.lock().await;
        let meta = Meta {
            last_log_id: state.last_applied,
            last_membership: state.membership.clone(),
            snapshot_id: state
                .last_applied
                .map(|id| id.to_string())
                .unwrap_or_else(|| "empty".into()),
        };
        let bytes = encode(&SnapshotState {
            routes: state.routes.clone(),
            metadata: self.view.export_snapshot(),
        })?;
        self.save_snapshot(&meta, &bytes).await?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(bytes)),
        })
    }
}

impl RaftStateMachine<MetaConsensusTypes> for MetaConsensusState {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u64>>, StoredMembership<u64, BasicNode>), StoreError> {
        let state = self.state.lock().await;
        Ok((state.last_applied, state.membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<Status>, StoreError>
    where
        I: IntoIterator<Item = Entry<MetaConsensusTypes>> + Send,
        I::IntoIter: Send,
    {
        let mut state = self.state.lock().await;
        let mut responses = Vec::new();
        for entry in entries {
            let status = match entry.payload {
                EntryPayload::Blank => Status::ok(),
                EntryPayload::Normal(request) => {
                    state
                        .routes
                        .apply(&self.view, &request.command, request.leader_time_ms)
                }
                EntryPayload::Membership(membership) => {
                    state.membership = StoredMembership::new(Some(entry.log_id), membership);
                    Status::ok()
                }
            };
            state.last_applied = Some(entry.log_id);
            responses.push(status);
        }
        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(&mut self) -> Result<Box<Cursor<Vec<u8>>>, StoreError> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &Meta,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StoreError> {
        let mut state = self.state.lock().await;
        let bytes = snapshot.into_inner();
        let payload: SnapshotState = decode(&bytes)?;
        let status = SingleNodeMeta::default()
            .apply_install_snapshot(payload.metadata.clone())
            .status;
        if !status.ok {
            return Err(snapshot_error(status.message));
        }
        self.save_snapshot(meta, &bytes).await?;
        restore(&self.view, &mut state, meta, payload)
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<MetaConsensusTypes>>, StoreError> {
        read_snapshot(&self.log)
    }
}
