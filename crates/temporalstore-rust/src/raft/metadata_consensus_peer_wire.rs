// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The metadata consensus peer RPC, as protobuf.
//!
//! Four calls cross between metadata nodes: append entries, vote, install snapshot and transfer
//! leader. Each is one POST whose body is a request message and whose reply body is a reply message.
//! There is no JSON on these routes and no byte in front of a message saying which shape follows;
//! the path says which call it is.
//!
//! WHAT A FAILURE CARRIES. A reply is either the call's answer or a [`PeerFailure`], never both. The
//! failure is the consensus library's fatal error reduced to what a caller can act on: stopped,
//! panicked, or a storage failure with its message. The storage failure's subject and verb are not
//! carried; the caller only reports it. A request the receiver refused as a request (wrong method,
//! a body that does not decode, a different target node) is a rejection with a reason, and a caller
//! treats it as an unreachable peer.

use std::io;

use openraft::errors::{ErrorSource, Fatal};
use openraft::{ErrorSubject, ErrorVerb, StorageError};
use openraft::error::RaftError;
use openraft::impls::BoxedErrorSource;
use openraft::raft::{
    AppendEntriesRequest, TransferLeaderError, TransferLeaderRequest, TransferLeaderResponse,
    VoteRequest, VoteResponse,
};
use openraft_legacy::network_v1::{
    AppendEntriesResponse, InstallSnapshotError, InstallSnapshotRequest, InstallSnapshotResponse,
    SnapshotMismatch, SnapshotSegmentId,
};
use prost::Message as _;

use super::metadata_consensus_log::MetaConsensusTypes;
use super::metadata_consensus_wire::{
    entry_from_message, entry_message, log_id_from_wire, log_id_to_wire,
    stored_membership_from_wire, stored_membership_to_wire, vote_from_wire, vote_to_wire,
};
use crate::sdk::v1;

type C = MetaConsensusTypes;

fn invalid(message: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

fn decode_message<M: prost::Message + Default>(what: &str, bytes: &[u8]) -> io::Result<M> {
    M::decode(bytes).map_err(|error| invalid(format!("{what} does not decode: {error}")))
}

fn required<T>(value: Option<T>, what: &str) -> io::Result<T> {
    value.ok_or_else(|| invalid(format!("{what} is missing")))
}

/// Why a call produced no answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PeerFailure {
    /// The consensus library on the receiver has stopped.
    Stopped,
    /// The consensus library on the receiver panicked.
    Panicked,
    /// The receiver's storage failed; the message is what it reported.
    Storage(String),
    /// The receiver refused the request as a request.
    Rejected(String),
}

impl PeerFailure {
    /// The library error a caller reports for this failure, or `None` when the receiver never
    /// reached the library at all.
    pub(super) fn into_fatal(self) -> Result<Fatal<C>, String> {
        match self {
            PeerFailure::Stopped => Ok(Fatal::Stopped),
            PeerFailure::Panicked => Ok(Fatal::Panicked),
            PeerFailure::Storage(message) => Ok(Fatal::StorageError(StorageError::new(
                ErrorSubject::None,
                ErrorVerb::Read,
                <BoxedErrorSource as ErrorSource>::from_string(message),
            ))),
            PeerFailure::Rejected(reason) => Err(reason),
        }
    }

    pub(super) fn from_fatal(fatal: &Fatal<C>) -> Self {
        match fatal {
            Fatal::Stopped => PeerFailure::Stopped,
            Fatal::Panicked => PeerFailure::Panicked,
            Fatal::StorageError(error) => PeerFailure::Storage(error.to_string()),
        }
    }

    fn to_wire(&self) -> v1::ConsensusFailure {
        use v1::consensus_failure::Kind;
        let (kind, message) = match self {
            PeerFailure::Stopped => (Kind::Stopped, String::new()),
            PeerFailure::Panicked => (Kind::Panicked, String::new()),
            PeerFailure::Storage(message) => (Kind::Storage, message.clone()),
            PeerFailure::Rejected(message) => (Kind::Rejected, message.clone()),
        };
        v1::ConsensusFailure {
            kind: kind as i32,
            message,
        }
    }

    fn from_wire(wire: v1::ConsensusFailure) -> io::Result<Self> {
        use v1::consensus_failure::Kind;
        Ok(match Kind::try_from(wire.kind) {
            Ok(Kind::Stopped) => PeerFailure::Stopped,
            Ok(Kind::Panicked) => PeerFailure::Panicked,
            Ok(Kind::Storage) => PeerFailure::Storage(wire.message),
            Ok(Kind::Rejected) => PeerFailure::Rejected(wire.message),
            Ok(Kind::Unspecified) | Err(_) => {
                return Err(invalid(format!("the failure kind {} is not known", wire.kind)))
            }
        })
    }
}

/// The body of a reply the receiver refused to answer as a request. It is also a valid reply to
/// every call, since each reply message carries its failure in field 1.
pub(super) fn encode_rejection(reason: impl Into<String>) -> Vec<u8> {
    v1::ConsensusRejection {
        failure: Some(PeerFailure::Rejected(reason.into()).to_wire()),
    }
    .encode_to_vec()
}

/// A reply to a call: the answer, or why there is none.
pub(super) type Reply<T> = Result<T, PeerFailure>;

fn failure_of<T>(failure: Option<v1::ConsensusFailure>) -> io::Result<Reply<T>> {
    Ok(Err(PeerFailure::from_wire(required(failure, "the failure")?)?))
}

// ---- append entries

pub(super) fn encode_append_request(target_id: u64, request: &AppendEntriesRequest<C>) -> Vec<u8> {
    v1::ConsensusAppendRequest {
        target_id,
        vote: Some(vote_to_wire(&request.vote)),
        prev_log_id: request.prev_log_id.as_ref().map(log_id_to_wire),
        entries: request.entries.iter().map(entry_message).collect(),
        leader_commit: request.leader_commit.as_ref().map(log_id_to_wire),
    }
    .encode_to_vec()
}

pub(super) fn decode_append_request(bytes: &[u8]) -> io::Result<(u64, AppendEntriesRequest<C>)> {
    let wire: v1::ConsensusAppendRequest = decode_message("the append request", bytes)?;
    let entries = wire
        .entries
        .into_iter()
        .map(entry_from_message)
        .collect::<io::Result<Vec<_>>>()?;
    Ok((
        wire.target_id,
        AppendEntriesRequest {
            vote: vote_from_wire(&required(wire.vote, "the append request's vote")?),
            prev_log_id: wire.prev_log_id.as_ref().map(log_id_from_wire),
            entries,
            leader_commit: wire.leader_commit.as_ref().map(log_id_from_wire),
        },
    ))
}

pub(super) fn encode_append_reply(
    reply: &Result<AppendEntriesResponse<C>, RaftError<C>>,
) -> Vec<u8> {
    use v1::consensus_append_response::Kind;
    let reply = match reply {
        Ok(response) => {
            let mut wire = v1::ConsensusAppendResponse::default();
            match response {
                AppendEntriesResponse::Success => wire.kind = Kind::Success as i32,
                AppendEntriesResponse::PartialSuccess(log_id) => {
                    wire.kind = Kind::PartialSuccess as i32;
                    wire.log_id = log_id.as_ref().map(log_id_to_wire);
                }
                AppendEntriesResponse::Conflict => wire.kind = Kind::Conflict as i32,
                AppendEntriesResponse::HigherVote(vote) => {
                    wire.kind = Kind::HigherVote as i32;
                    wire.vote = Some(vote_to_wire(vote));
                }
            }
            v1::consensus_append_reply::Reply::Response(wire)
        }
        Err(error) => v1::consensus_append_reply::Reply::Failure(failure_of_error(error).to_wire()),
    };
    v1::ConsensusAppendReply { reply: Some(reply) }.encode_to_vec()
}

pub(super) fn decode_append_reply(bytes: &[u8]) -> io::Result<Reply<AppendEntriesResponse<C>>> {
    use v1::consensus_append_reply::Reply as Wire;
    use v1::consensus_append_response::Kind;
    let wire: v1::ConsensusAppendReply = decode_message("the append reply", bytes)?;
    match required(wire.reply, "the append reply's body")? {
        Wire::Failure(failure) => failure_of(Some(failure)),
        Wire::Response(response) => Ok(Ok(match Kind::try_from(response.kind) {
            Ok(Kind::Success) => AppendEntriesResponse::Success,
            Ok(Kind::PartialSuccess) => AppendEntriesResponse::PartialSuccess(
                response.log_id.as_ref().map(log_id_from_wire),
            ),
            Ok(Kind::Conflict) => AppendEntriesResponse::Conflict,
            Ok(Kind::HigherVote) => AppendEntriesResponse::HigherVote(vote_from_wire(&required(
                response.vote,
                "the higher vote",
            )?)),
            Ok(Kind::Unspecified) | Err(_) => {
                return Err(invalid(format!(
                    "the append outcome {} is not known",
                    response.kind
                )))
            }
        })),
    }
}

// ---- vote

pub(super) fn encode_vote_request(target_id: u64, request: &VoteRequest<C>) -> Vec<u8> {
    v1::ConsensusVoteRequest {
        target_id,
        vote: Some(vote_to_wire(&request.vote)),
        last_log_id: request.last_log_id.as_ref().map(log_id_to_wire),
    }
    .encode_to_vec()
}

pub(super) fn decode_vote_request(bytes: &[u8]) -> io::Result<(u64, VoteRequest<C>)> {
    let wire: v1::ConsensusVoteRequest = decode_message("the vote request", bytes)?;
    Ok((
        wire.target_id,
        VoteRequest::new(
            vote_from_wire(&required(wire.vote, "the vote request's vote")?),
            wire.last_log_id.as_ref().map(log_id_from_wire),
        ),
    ))
}

pub(super) fn encode_vote_reply(reply: &Result<VoteResponse<C>, RaftError<C>>) -> Vec<u8> {
    use v1::consensus_vote_reply::Reply;
    let reply = match reply {
        Ok(response) => Reply::Response(v1::ConsensusVoteResponse {
            vote: Some(vote_to_wire(&response.vote)),
            vote_granted: response.vote_granted,
            last_log_id: response.last_log_id.as_ref().map(log_id_to_wire),
        }),
        Err(error) => Reply::Failure(failure_of_error(error).to_wire()),
    };
    v1::ConsensusVoteReply { reply: Some(reply) }.encode_to_vec()
}

pub(super) fn decode_vote_reply(bytes: &[u8]) -> io::Result<Reply<VoteResponse<C>>> {
    use v1::consensus_vote_reply::Reply;
    let wire: v1::ConsensusVoteReply = decode_message("the vote reply", bytes)?;
    match required(wire.reply, "the vote reply's body")? {
        Reply::Failure(failure) => failure_of(Some(failure)),
        Reply::Response(response) => {
            let vote = vote_from_wire(&required(response.vote, "the vote reply's vote")?);
            Ok(Ok(VoteResponse::new(
                vote,
                response.last_log_id.as_ref().map(log_id_from_wire),
                response.vote_granted,
            )))
        }
    }
}

// ---- install snapshot

pub(super) fn encode_snapshot_request(
    target_id: u64,
    request: &InstallSnapshotRequest<C>,
) -> Vec<u8> {
    v1::ConsensusSnapshotRequest {
        target_id,
        vote: Some(vote_to_wire(&request.vote)),
        last_log_id: request.meta.last_log_id.as_ref().map(log_id_to_wire),
        last_membership: Some(stored_membership_to_wire(&request.meta.last_membership)),
        snapshot_id: request.meta.snapshot_id.clone(),
        offset: request.offset,
        data: request.data.clone(),
        done: request.done,
    }
    .encode_to_vec()
}

pub(super) fn decode_snapshot_request(
    bytes: &[u8],
) -> io::Result<(u64, InstallSnapshotRequest<C>)> {
    let wire: v1::ConsensusSnapshotRequest = decode_message("the snapshot request", bytes)?;
    Ok((
        wire.target_id,
        InstallSnapshotRequest {
            vote: vote_from_wire(&required(wire.vote, "the snapshot request's vote")?),
            meta: openraft_legacy::network_v1::SnapshotMeta {
                last_log_id: wire.last_log_id.as_ref().map(log_id_from_wire),
                last_membership: stored_membership_from_wire(required(
                    wire.last_membership,
                    "the snapshot request's membership",
                )?)?,
                snapshot_id: wire.snapshot_id,
            },
            offset: wire.offset,
            data: wire.data,
            done: wire.done,
        },
    ))
}

pub(super) fn encode_snapshot_reply(
    reply: &Result<InstallSnapshotResponse<C>, RaftError<C, InstallSnapshotError>>,
) -> Vec<u8> {
    use v1::consensus_snapshot_reply::Reply;
    let reply = match reply {
        Ok(response) => Reply::Response(v1::ConsensusSnapshotResponse {
            vote: Some(vote_to_wire(&response.vote)),
        }),
        Err(RaftError::APIError(InstallSnapshotError::SnapshotMismatch(mismatch))) => {
            Reply::Mismatch(v1::ConsensusSnapshotMismatch {
                expect_id: mismatch.expect.id.clone(),
                expect_offset: mismatch.expect.offset,
                got_id: mismatch.got.id.clone(),
                got_offset: mismatch.got.offset,
            })
        }
        Err(RaftError::Fatal(fatal)) => Reply::Failure(PeerFailure::from_fatal(fatal).to_wire()),
    };
    v1::ConsensusSnapshotReply { reply: Some(reply) }.encode_to_vec()
}

pub(super) fn decode_snapshot_reply(
    bytes: &[u8],
) -> io::Result<Reply<Result<InstallSnapshotResponse<C>, SnapshotMismatch>>> {
    use v1::consensus_snapshot_reply::Reply;
    let wire: v1::ConsensusSnapshotReply = decode_message("the snapshot reply", bytes)?;
    match required(wire.reply, "the snapshot reply's body")? {
        Reply::Failure(failure) => failure_of(Some(failure)),
        Reply::Response(response) => Ok(Ok(Ok(InstallSnapshotResponse {
            vote: vote_from_wire(&required(response.vote, "the snapshot reply's vote")?),
        }))),
        Reply::Mismatch(mismatch) => Ok(Ok(Err(SnapshotMismatch {
            expect: SnapshotSegmentId {
                id: mismatch.expect_id,
                offset: mismatch.expect_offset,
            },
            got: SnapshotSegmentId {
                id: mismatch.got_id,
                offset: mismatch.got_offset,
            },
        }))),
    }
}

// ---- transfer leader

pub(super) fn encode_transfer_request(target_id: u64, request: &TransferLeaderRequest<C>) -> Vec<u8> {
    v1::ConsensusTransferRequest {
        target_id,
        from_leader: Some(vote_to_wire(request.from_leader())),
        to_node_id: *request.to_node_id(),
        last_log_id: request.last_log_id().map(log_id_to_wire),
    }
    .encode_to_vec()
}

pub(super) fn decode_transfer_request(bytes: &[u8]) -> io::Result<(u64, TransferLeaderRequest<C>)> {
    let wire: v1::ConsensusTransferRequest = decode_message("the transfer request", bytes)?;
    Ok((
        wire.target_id,
        TransferLeaderRequest::new(
            vote_from_wire(&required(wire.from_leader, "the transfer request's leader vote")?),
            wire.to_node_id,
            wire.last_log_id.as_ref().map(log_id_from_wire),
        ),
    ))
}

pub(super) fn encode_transfer_reply(reply: &TransferLeaderResponse<C>) -> Vec<u8> {
    use v1::consensus_transfer_response::Outcome;
    let mut wire = v1::ConsensusTransferResponse::default();
    match reply {
        Ok(()) => wire.outcome = Outcome::Ok as i32,
        Err(TransferLeaderError::VoteChanged { expected, actual }) => {
            wire.outcome = Outcome::VoteChanged as i32;
            wire.expected_vote = Some(vote_to_wire(expected));
            wire.actual_vote = Some(vote_to_wire(actual));
        }
        Err(TransferLeaderError::LogNotFlushed { expected, actual }) => {
            wire.outcome = Outcome::LogNotFlushed as i32;
            wire.expected_log_id = expected.as_ref().map(log_id_to_wire);
            wire.actual_log_id = actual.as_ref().map(log_id_to_wire);
        }
    }
    v1::ConsensusTransferReply {
        reply: Some(v1::consensus_transfer_reply::Reply::Response(wire)),
    }
    .encode_to_vec()
}

pub(super) fn decode_transfer_reply(bytes: &[u8]) -> io::Result<Reply<TransferLeaderResponse<C>>> {
    use v1::consensus_transfer_reply::Reply;
    use v1::consensus_transfer_response::Outcome;
    let wire: v1::ConsensusTransferReply = decode_message("the transfer reply", bytes)?;
    match required(wire.reply, "the transfer reply's body")? {
        Reply::Failure(failure) => failure_of(Some(failure)),
        Reply::Response(response) => Ok(Ok(match Outcome::try_from(response.outcome) {
            Ok(Outcome::Ok) => Ok(()),
            Ok(Outcome::VoteChanged) => Err(TransferLeaderError::VoteChanged {
                expected: vote_from_wire(&required(response.expected_vote, "the expected vote")?),
                actual: vote_from_wire(&required(response.actual_vote, "the actual vote")?),
            }),
            Ok(Outcome::LogNotFlushed) => Err(TransferLeaderError::LogNotFlushed {
                expected: response.expected_log_id.as_ref().map(log_id_from_wire),
                actual: response.actual_log_id.as_ref().map(log_id_from_wire),
            }),
            Ok(Outcome::Unspecified) | Err(_) => {
                return Err(invalid(format!(
                    "the transfer outcome {} is not known",
                    response.outcome
                )))
            }
        })),
    }
}

fn failure_of_error(error: &RaftError<C>) -> PeerFailure {
    match error {
        RaftError::Fatal(fatal) => PeerFailure::from_fatal(fatal),
        // The call's own error type is uninhabited for these calls.
        RaftError::APIError(never) => match *never {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::metadata_consensus_log::TimedMetaCommand;
    use crate::raft::MetaCommand;
    use openraft::impls::{leader_id_adv::LeaderId, Entry, Membership};
    use openraft::{BasicNode, EntryPayload, LogId, StoredMembership};
    use std::collections::{BTreeMap, BTreeSet};

    fn log_id(term: u64, node_id: u64, index: u64) -> openraft::type_config::alias::LogIdOf<C> {
        LogId {
            leader_id: LeaderId { term, node_id },
            index,
        }
    }

    fn vote(term: u64, node_id: u64, committed: bool) -> openraft::type_config::alias::VoteOf<C> {
        if committed {
            openraft::impls::Vote::new_committed(term, node_id)
        } else {
            openraft::impls::Vote::new(term, node_id)
        }
    }

    fn membership() -> StoredMembership<LeaderId<u64, u64>, Membership<u64, BasicNode>> {
        let nodes = BTreeMap::from([
            (1, BasicNode::new("10.0.0.1:7001")),
            (2, BasicNode::new("10.0.0.2:7001")),
            (7, BasicNode::new("10.0.0.7:7001")),
        ]);
        StoredMembership::new(
            Some(log_id(2, 1, 5)),
            Membership::new(vec![BTreeSet::from([1, 2])], nodes).unwrap(),
        )
    }

    fn entries() -> Vec<openraft::type_config::alias::EntryOf<C>> {
        vec![
            Entry {
                log_id: log_id(3, 1, 10),
                payload: EntryPayload::Blank,
            },
            Entry {
                log_id: log_id(3, 1, 11),
                payload: EntryPayload::Normal(TimedMetaCommand {
                    command: MetaCommand::RemoveShard(9),
                    leader_time_ms: 123,
                }),
            },
            Entry {
                log_id: log_id(3, 1, 12),
                payload: EntryPayload::Membership(membership().membership().clone()),
            },
        ]
    }

    #[test]
    fn an_append_request_round_trips_with_every_kind_of_entry() {
        let request = AppendEntriesRequest {
            vote: vote(3, 1, true),
            prev_log_id: Some(log_id(3, 1, 9)),
            entries: entries(),
            leader_commit: Some(log_id(3, 1, 8)),
        };
        // DENOMINATOR FIRST: three entries, one of each payload.
        assert_eq!(request.entries.len(), 3);
        let (target, back) = decode_append_request(&encode_append_request(4, &request)).unwrap();
        assert_eq!(target, 4);
        assert_eq!(back.vote, request.vote);
        assert_eq!(back.prev_log_id, request.prev_log_id);
        assert_eq!(back.leader_commit, request.leader_commit);
        assert_eq!(format!("{:?}", back.entries), format!("{:?}", request.entries));

        let heartbeat = AppendEntriesRequest {
            vote: vote(1, 2, false),
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        };
        let (_, back) = decode_append_request(&encode_append_request(5, &heartbeat)).unwrap();
        assert!(back.prev_log_id.is_none() && back.leader_commit.is_none());
        assert!(back.entries.is_empty());
    }

    #[test]
    fn an_append_reply_round_trips_each_outcome_and_each_failure() {
        let outcomes = [
            AppendEntriesResponse::Success,
            AppendEntriesResponse::PartialSuccess(Some(log_id(1, 1, 3))),
            AppendEntriesResponse::PartialSuccess(None),
            AppendEntriesResponse::Conflict,
            AppendEntriesResponse::HigherVote(vote(9, 3, true)),
        ];
        assert_eq!(outcomes.len(), 5);
        for outcome in outcomes {
            let back = decode_append_reply(&encode_append_reply(&Ok(outcome.clone()))).unwrap();
            assert_eq!(back, Ok(outcome));
        }
        for (error, failure) in [
            (RaftError::Fatal(Fatal::Stopped), PeerFailure::Stopped),
            (RaftError::Fatal(Fatal::Panicked), PeerFailure::Panicked),
        ] {
            let back = decode_append_reply(&encode_append_reply(&Err(error))).unwrap();
            assert_eq!(back, Err(failure));
        }
    }

    #[test]
    fn a_vote_request_and_reply_round_trip() {
        let request = VoteRequest::new(vote(4, 2, false), Some(log_id(3, 1, 12)));
        let (target, back) = decode_vote_request(&encode_vote_request(6, &request)).unwrap();
        assert_eq!((target, back.clone()), (6, request));
        let none = VoteRequest::new(vote(1, 1, false), None);
        assert_eq!(decode_vote_request(&encode_vote_request(1, &none)).unwrap().1, none);

        for granted in [true, false] {
            let response = VoteResponse::new(vote(4, 2, false), Some(log_id(3, 1, 12)), granted);
            let back = decode_vote_reply(&encode_vote_reply(&Ok(response.clone()))).unwrap();
            assert_eq!(back, Ok(response));
        }
    }

    #[test]
    fn a_snapshot_chunk_and_its_replies_round_trip() {
        let request = InstallSnapshotRequest {
            vote: vote(3, 1, true),
            meta: openraft_legacy::network_v1::SnapshotMeta {
                last_log_id: Some(log_id(3, 1, 40)),
                last_membership: membership(),
                snapshot_id: "3-1-40-1".to_string(),
            },
            offset: 4096,
            data: vec![0, 1, 2, 255, 254],
            done: true,
        };
        let (target, back) = decode_snapshot_request(&encode_snapshot_request(2, &request)).unwrap();
        assert_eq!(target, 2);
        assert_eq!(back, request);

        let ok = InstallSnapshotResponse { vote: vote(3, 1, true) };
        let Ok(Ok(back)) = decode_snapshot_reply(&encode_snapshot_reply(&Ok(ok))).unwrap() else {
            panic!("an answer must come back as an answer");
        };
        assert_eq!(back.vote, vote(3, 1, true));
        let mismatch = SnapshotMismatch {
            expect: SnapshotSegmentId { id: "a".into(), offset: 10 },
            got: SnapshotSegmentId { id: "b".into(), offset: 20 },
        };
        let reply = encode_snapshot_reply(&Err(RaftError::APIError(
            InstallSnapshotError::SnapshotMismatch(mismatch.clone()),
        )));
        assert_eq!(decode_snapshot_reply(&reply).unwrap(), Ok(Err(mismatch)));
        let reply = encode_snapshot_reply(&Err(RaftError::Fatal(Fatal::Stopped)));
        assert_eq!(decode_snapshot_reply(&reply).unwrap(), Err(PeerFailure::Stopped));
    }

    #[test]
    fn a_transfer_request_and_each_reply_round_trip() {
        let request = TransferLeaderRequest::new(vote(5, 1, true), 3, Some(log_id(5, 1, 70)));
        let (target, back) = decode_transfer_request(&encode_transfer_request(3, &request)).unwrap();
        assert_eq!(target, 3);
        assert_eq!(back, request);

        let replies: [TransferLeaderResponse<C>; 3] = [
            Ok(()),
            Err(TransferLeaderError::VoteChanged {
                expected: vote(5, 1, true),
                actual: vote(6, 2, false),
            }),
            Err(TransferLeaderError::LogNotFlushed {
                expected: Some(log_id(5, 1, 70)),
                actual: None,
            }),
        ];
        for reply in replies {
            assert_eq!(
                decode_transfer_reply(&encode_transfer_reply(&reply)).unwrap(),
                Ok(reply)
            );
        }
    }

    #[test]
    fn a_storage_failure_keeps_its_message_and_becomes_a_fatal_error_again() {
        let failure = PeerFailure::Storage("disk full".to_string());
        let reply = encode_vote_reply(&Err(RaftError::Fatal(
            failure.clone().into_fatal().unwrap(),
        )));
        let back = decode_vote_reply(&reply).unwrap();
        let Err(PeerFailure::Storage(message)) = back else {
            panic!("a storage failure must stay a storage failure: {back:?}");
        };
        assert!(message.contains("disk full"), "{message}");
    }

    #[test]
    fn a_rejection_reads_as_a_reply_to_every_call_and_never_as_an_answer() {
        let body = encode_rejection("invalid metadata peer request");
        let rejected = PeerFailure::Rejected("invalid metadata peer request".to_string());
        assert_eq!(decode_append_reply(&body).unwrap(), Err(rejected.clone()));
        assert_eq!(decode_vote_reply(&body).unwrap(), Err(rejected.clone()));
        assert_eq!(decode_snapshot_reply(&body).unwrap(), Err(rejected.clone()));
        assert_eq!(decode_transfer_reply(&body).unwrap(), Err(rejected.clone()));
        assert!(
            rejected.into_fatal().is_err(),
            "a rejection never reached the consensus library, so it is not one of its errors"
        );
    }

    #[test]
    fn a_request_missing_its_parts_or_written_as_json_is_refused() {
        assert!(decode_append_request(&[]).is_err(), "no vote");
        assert!(decode_vote_request(&[]).is_err(), "no vote");
        assert!(decode_snapshot_request(&[]).is_err(), "no vote");
        assert!(decode_transfer_request(&[]).is_err(), "no leader vote");
        for json in [
            br#"{"target_id":1,"request":{}}"#.as_slice(),
            br#"{"target_id":1,"request":{"vote":{"leader_id":{"term":1,"node_id":1},"committed":true}}}"#.as_slice(),
        ] {
            assert!(decode_append_request(json).is_err());
            assert!(decode_vote_request(json).is_err());
            assert!(decode_snapshot_request(json).is_err());
            assert!(decode_transfer_request(json).is_err());
            assert!(decode_append_reply(json).is_err());
            assert!(decode_vote_reply(json).is_err());
        }
        // An empty reply says nothing, and a failure of a kind nobody defined is refused.
        assert!(decode_append_reply(&[]).is_err());
        let unknown = v1::ConsensusAppendReply {
            reply: Some(v1::consensus_append_reply::Reply::Failure(v1::ConsensusFailure {
                kind: 99,
                message: String::new(),
            })),
        }
        .encode_to_vec();
        assert!(decode_append_reply(&unknown).is_err());
    }
}
