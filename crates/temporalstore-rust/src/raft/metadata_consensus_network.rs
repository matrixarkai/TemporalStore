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

use super::metadata_consensus_log::MetaConsensusTypes;
use super::metadata_consensus_peer_wire as peer;
use crate::http::{post_protobuf_with_headers, HttpRequestOptions};

pub(super) const APPEND_PATH: &str = "/internal/meta-raft/append";
pub(super) const VOTE_PATH: &str = "/internal/meta-raft/vote";
pub(super) const SNAPSHOT_PATH: &str = "/internal/meta-raft/snapshot";
pub(super) const TRANSFER_PATH: &str = "/internal/meta-raft/transfer";

type PeerError<E> = RPCError<MetaConsensusTypes, E>;
type PeerRaftError = RaftError<MetaConsensusTypes>;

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

fn unreachable<E: std::error::Error>(error: impl std::fmt::Display) -> PeerError<E> {
    RPCError::Unreachable(Unreachable::new(&std::io::Error::other(error.to_string())))
}

impl PeerClient {
    /// One POST: the request message out, the reply message back. A body that does not decode as a
    /// reply is an unreachable peer, the same as a refused connection, because nothing it said can
    /// be acted on.
    async fn post<E: std::error::Error>(
        &self,
        path: &'static str,
        body: Vec<u8>,
        option: RPCOption,
    ) -> Result<Vec<u8>, PeerError<E>> {
        let deadline_ms = option.hard_ttl().as_millis().clamp(1, u64::MAX as u128) as u64;
        let options = HttpRequestOptions {
            connect_timeout_ms: deadline_ms,
            io_timeout_ms: deadline_ms,
            max_retries: 0,
        };
        let headers = format!("Authorization: Bearer {}\r\n", self.token);
        let address = self.node.addr.clone();
        tokio::task::spawn_blocking(move || {
            post_protobuf_with_headers(&address, path, &body, &headers, options)
        })
        .await
        .map_err(unreachable)?
        .map_err(unreachable)
    }

    /// The error a peer's failure becomes: a fatal error the peer reported, or an unreachable peer
    /// when it refused the request before reaching its consensus library.
    fn failed<E: std::error::Error>(
        &self,
        failure: peer::PeerFailure,
        wrap: impl FnOnce(openraft::errors::Fatal<MetaConsensusTypes>) -> E,
    ) -> PeerError<E> {
        match failure.into_fatal() {
            Ok(fatal) => RPCError::RemoteError(RemoteError::new_with_node(
                self.target,
                self.node.clone(),
                wrap(fatal),
            )),
            Err(reason) => unreachable(reason),
        }
    }
}

impl RaftNetwork<MetaConsensusTypes> for PeerClient {
    async fn append_entries(
        &mut self,
        request: AppendEntriesRequest<MetaConsensusTypes>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<MetaConsensusTypes>, PeerError<PeerRaftError>> {
        let bytes = self
            .post(APPEND_PATH, peer::encode_append_request(self.target, &request), option)
            .await?;
        match peer::decode_append_reply(&bytes).map_err(unreachable)? {
            Ok(response) => Ok(response),
            Err(failure) => Err(self.failed(failure, RaftError::Fatal)),
        }
    }

    async fn vote(
        &mut self,
        request: VoteRequest<MetaConsensusTypes>,
        option: RPCOption,
    ) -> Result<VoteResponse<MetaConsensusTypes>, PeerError<PeerRaftError>> {
        let bytes = self
            .post(VOTE_PATH, peer::encode_vote_request(self.target, &request), option)
            .await?;
        match peer::decode_vote_reply(&bytes).map_err(unreachable)? {
            Ok(response) => Ok(response),
            Err(failure) => Err(self.failed(failure, RaftError::Fatal)),
        }
    }

    async fn install_snapshot(
        &mut self,
        request: InstallSnapshotRequest<MetaConsensusTypes>,
        option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<MetaConsensusTypes>,
        PeerError<RaftError<MetaConsensusTypes, InstallSnapshotError>>,
    > {
        let bytes = self
            .post(SNAPSHOT_PATH, peer::encode_snapshot_request(self.target, &request), option)
            .await?;
        match peer::decode_snapshot_reply(&bytes).map_err(unreachable)? {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(mismatch)) => Err(RPCError::RemoteError(RemoteError::new_with_node(
                self.target,
                self.node.clone(),
                RaftError::APIError(InstallSnapshotError::SnapshotMismatch(mismatch)),
            ))),
            Err(failure) => Err(self.failed(failure, RaftError::Fatal)),
        }
    }

    async fn transfer_leader(
        &mut self,
        request: TransferLeaderRequest<MetaConsensusTypes>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<MetaConsensusTypes>, RPCError<MetaConsensusTypes>> {
        let bytes = self
            .post(TRANSFER_PATH, peer::encode_transfer_request(self.target, &request), option)
            .await?;
        match peer::decode_transfer_reply(&bytes).map_err(unreachable)? {
            Ok(response) => Ok(response),
            Err(failure) => Err(unreachable(match failure {
                peer::PeerFailure::Rejected(reason) => reason,
                other => format!("{other:?}"),
            })),
        }
    }
}
