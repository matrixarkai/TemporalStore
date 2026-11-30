// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::sync::Arc;

use openraft::error::{InstallSnapshotError, RPCError, RaftError, RemoteError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{BasicNode, RaftNetwork, RaftNetworkFactory};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use super::metadata_consensus_log::MetaConsensusTypes;
use crate::http::{post_json_with_options_and_headers, HttpRequestOptions};

pub(super) const APPEND_PATH: &str = "/internal/meta-raft/append";
pub(super) const VOTE_PATH: &str = "/internal/meta-raft/vote";
pub(super) const SNAPSHOT_PATH: &str = "/internal/meta-raft/snapshot";

type PeerError<E> = RPCError<u64, BasicNode, RaftError<u64, E>>;

#[derive(Serialize, Deserialize)]
pub(super) struct PeerRequest<T> {
    pub(super) target_id: u64,
    pub(super) request: T,
}

#[derive(Clone)]
pub(super) struct MetaConsensusNetwork {
    token: Arc<str>,
}

impl MetaConsensusNetwork {
    pub(super) fn new(token: Arc<str>) -> Self {
        Self { token }
    }
}

pub(super) struct PeerClient {
    target: u64,
    node: BasicNode,
    token: Arc<str>,
}

impl RaftNetworkFactory<MetaConsensusTypes> for MetaConsensusNetwork {
    type Network = PeerClient;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        PeerClient {
            target,
            node: node.clone(),
            token: Arc::clone(&self.token),
        }
    }
}

impl PeerClient {
    async fn send<Request, Response, Error>(
        &self,
        path: &'static str,
        request: Request,
        option: RPCOption,
    ) -> Result<Response, PeerError<Error>>
    where
        Request: Serialize + Send + 'static,
        Response: DeserializeOwned + Send + 'static,
        Error: std::error::Error + DeserializeOwned + Send + 'static,
    {
        let deadline_ms = option.hard_ttl().as_millis().clamp(1, u64::MAX as u128) as u64;
        let options = HttpRequestOptions {
            connect_timeout_ms: deadline_ms,
            io_timeout_ms: deadline_ms,
            max_retries: 0,
        };
        let envelope = PeerRequest {
            target_id: self.target,
            request,
        };
        let headers = format!("Authorization: Bearer {}\r\n", self.token);
        let address = self.node.addr.clone();
        let response: Result<Response, RaftError<u64, Error>> =
            tokio::task::spawn_blocking(move || {
                post_json_with_options_and_headers(&address, path, &envelope, &headers, options)
            })
            .await
            .map_err(|error| RPCError::Unreachable(Unreachable::new(&error)))?
            .map_err(|error| RPCError::Unreachable(Unreachable::new(&error)))?;
        response.map_err(|error| {
            RPCError::RemoteError(RemoteError::new_with_node(
                self.target,
                self.node.clone(),
                error,
            ))
        })
    }
}

impl RaftNetwork<MetaConsensusTypes> for PeerClient {
    async fn append_entries(
        &mut self,
        request: AppendEntriesRequest<MetaConsensusTypes>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, PeerError<openraft::error::Infallible>> {
        self.send(APPEND_PATH, request, option).await
    }

    async fn vote(
        &mut self,
        request: VoteRequest<u64>,
        option: RPCOption,
    ) -> Result<VoteResponse<u64>, PeerError<openraft::error::Infallible>> {
        self.send(VOTE_PATH, request, option).await
    }

    async fn install_snapshot(
        &mut self,
        request: InstallSnapshotRequest<MetaConsensusTypes>,
        option: RPCOption,
    ) -> Result<InstallSnapshotResponse<u64>, PeerError<InstallSnapshotError>> {
        self.send(SNAPSHOT_PATH, request, option).await
    }
}
