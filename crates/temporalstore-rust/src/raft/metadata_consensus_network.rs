// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::{io::Cursor, sync::Arc};

use openraft::error::{RPCError, RaftError, RemoteError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::{BasicNode, RaftNetworkFactory};
use openraft_legacy::network_v1::{
    Adapter, AppendEntriesResponse, InstallSnapshotError, InstallSnapshotRequest,
    InstallSnapshotResponse, RaftNetwork,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use super::metadata_consensus_log::MetaConsensusTypes;
use crate::http::{post_json_with_options_and_headers, HttpRequestOptions};

pub(super) const APPEND_PATH: &str = "/internal/meta-raft/append";
pub(super) const VOTE_PATH: &str = "/internal/meta-raft/vote";
pub(super) const SNAPSHOT_PATH: &str = "/internal/meta-raft/snapshot";
pub(super) const TRANSFER_PATH: &str = "/internal/meta-raft/transfer";

type PeerError<E> = RPCError<MetaConsensusTypes, E>;
type PeerRaftError = RaftError<MetaConsensusTypes>;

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
    type Network = Adapter<MetaConsensusTypes, PeerClient, Cursor<Vec<u8>>>;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        PeerClient {
            target,
            node: node.clone(),
            token: Arc::clone(&self.token),
        }
        .into_v2()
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
        let response: Result<Response, Error> = self.post(path, request, option).await?;
        response.map_err(|error| {
            RPCError::RemoteError(RemoteError::new_with_node(
                self.target,
                self.node.clone(),
                error,
            ))
        })
    }

    async fn post<Request, Response, Error>(
        &self,
        path: &'static str,
        request: Request,
        option: RPCOption,
    ) -> Result<Response, PeerError<Error>>
    where
        Request: Serialize + Send + 'static,
        Response: DeserializeOwned + Send + 'static,
        Error: std::error::Error,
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
        tokio::task::spawn_blocking(move || {
            post_json_with_options_and_headers(&address, path, &envelope, &headers, options)
        })
        .await
        .map_err(|error| RPCError::Unreachable(Unreachable::new(&error)))?
        .map_err(|error| RPCError::Unreachable(Unreachable::new(&error)))
    }
}

impl RaftNetwork<MetaConsensusTypes> for PeerClient {
    async fn append_entries(
        &mut self,
        request: AppendEntriesRequest<MetaConsensusTypes>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<MetaConsensusTypes>, PeerError<PeerRaftError>> {
        self.send(APPEND_PATH, request, option).await
    }

    async fn vote(
        &mut self,
        request: VoteRequest<MetaConsensusTypes>,
        option: RPCOption,
    ) -> Result<VoteResponse<MetaConsensusTypes>, PeerError<PeerRaftError>> {
        self.send(VOTE_PATH, request, option).await
    }

    async fn install_snapshot(
        &mut self,
        request: InstallSnapshotRequest<MetaConsensusTypes>,
        option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<MetaConsensusTypes>,
        PeerError<RaftError<MetaConsensusTypes, InstallSnapshotError>>,
    > {
        self.send(SNAPSHOT_PATH, request, option).await
    }

    async fn transfer_leader(
        &mut self,
        request: TransferLeaderRequest<MetaConsensusTypes>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<MetaConsensusTypes>, RPCError<MetaConsensusTypes>> {
        self.post(TRANSFER_PATH, request, option).await
    }
}
