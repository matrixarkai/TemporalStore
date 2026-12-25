// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The metadata consensus store's durable records, as protobuf.
//!
//! Every value the store keeps in its key-value database is one of these messages: the vote, a log
//! id (the committed and purged marks), a log entry, the snapshot header, and the snapshot data.
//! There is no other shape and no byte in front of a message that says which one follows; the key
//! says what the value is.
//!
//! The change carried by a log entry and the state carried by a snapshot are the generated
//! `MfMetaCommand`, `MfMetaState` and `MfMetaSnapshot` messages, so a field added to any of those
//! types fails to compile until the converters are regenerated.

use std::collections::{BTreeMap, BTreeSet};
use std::io;

use openraft::impls::leader_id_adv::LeaderId;
use openraft::impls::{Entry, Membership};
use openraft::type_config::alias::{EntryOf, LogIdOf, SnapshotMetaOf, StoredMembershipOf, VoteOf};
use openraft::{BasicNode, EntryPayload, LogId, StoredMembership};
use prost::Message as _;

use super::metadata_consensus_log::{MetaConsensusTypes, TimedMetaCommand};
use super::{MetaSnapshot, MetaState};
use crate::metaserver_files_proto::{
    meta_command_from_proto, meta_command_to_proto, meta_snapshot_from_proto,
    meta_snapshot_to_proto, meta_state_from_proto, meta_state_to_proto,
};
use crate::sdk::v1;

type Leader = LeaderId<u64, u64>;
type NodeMembership = Membership<u64, BasicNode>;

fn invalid(message: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

fn decode_message<M: prost::Message + Default>(what: &str, bytes: &[u8]) -> io::Result<M> {
    M::decode(bytes).map_err(|error| invalid(format!("{what} does not decode: {error}")))
}

pub(super) fn log_id_to_wire(id: &LogIdOf<MetaConsensusTypes>) -> v1::ConsensusLogId {
    v1::ConsensusLogId {
        term: id.leader_id.term,
        node_id: id.leader_id.node_id,
        index: id.index,
    }
}

pub(super) fn log_id_from_wire(wire: &v1::ConsensusLogId) -> LogIdOf<MetaConsensusTypes> {
    LogId {
        leader_id: Leader {
            term: wire.term,
            node_id: wire.node_id,
        },
        index: wire.index,
    }
}

fn membership_to_wire(membership: &NodeMembership) -> v1::ConsensusMembership {
    v1::ConsensusMembership {
        configs: membership
            .get_joint_config()
            .iter()
            .map(|voters| v1::ConsensusNodeSet {
                node_ids: voters.iter().copied().collect(),
            })
            .collect(),
        nodes: membership
            .nodes()
            .map(|(node_id, node)| v1::ConsensusNode {
                node_id: *node_id,
                addr: node.addr.clone(),
            })
            .collect(),
    }
}

fn membership_from_wire(wire: v1::ConsensusMembership) -> io::Result<NodeMembership> {
    let configs = wire
        .configs
        .into_iter()
        .map(|set| set.node_ids.into_iter().collect::<BTreeSet<u64>>())
        .collect();
    let mut nodes = BTreeMap::new();
    for node in wire.nodes {
        if nodes
            .insert(node.node_id, BasicNode::new(node.addr))
            .is_some()
        {
            return Err(invalid(format!(
                "the membership lists node {} twice",
                node.node_id
            )));
        }
    }
    Membership::new(configs, nodes).map_err(|error| invalid(format!("{error:?}")))
}

pub(super) fn vote_to_wire(vote: &VoteOf<MetaConsensusTypes>) -> v1::ConsensusVote {
    v1::ConsensusVote {
        term: vote.leader_id.term,
        node_id: vote.leader_id.node_id,
        committed: vote.committed,
    }
}

pub(super) fn vote_from_wire(wire: &v1::ConsensusVote) -> VoteOf<MetaConsensusTypes> {
    if wire.committed {
        openraft::impls::Vote::new_committed(wire.term, wire.node_id)
    } else {
        openraft::impls::Vote::new(wire.term, wire.node_id)
    }
}

pub(super) fn encode_vote(vote: &VoteOf<MetaConsensusTypes>) -> Vec<u8> {
    vote_to_wire(vote).encode_to_vec()
}

pub(super) fn decode_vote(bytes: &[u8]) -> io::Result<VoteOf<MetaConsensusTypes>> {
    let wire: v1::ConsensusVote = decode_message("the vote", bytes)?;
    Ok(vote_from_wire(&wire))
}

pub(super) fn encode_log_id(id: &LogIdOf<MetaConsensusTypes>) -> Vec<u8> {
    log_id_to_wire(id).encode_to_vec()
}

pub(super) fn decode_log_id(bytes: &[u8]) -> io::Result<LogIdOf<MetaConsensusTypes>> {
    let wire: v1::ConsensusLogId = decode_message("the log id", bytes)?;
    Ok(log_id_from_wire(&wire))
}

pub(super) fn entry_message(entry: &EntryOf<MetaConsensusTypes>) -> v1::ConsensusEntry {
    use v1::consensus_entry::Payload;
    let payload = match &entry.payload {
        EntryPayload::Blank => Payload::Blank(v1::ConsensusEntryBlank {}),
        EntryPayload::Normal(timed) => Payload::Normal(v1::ConsensusTimedCommand {
            command: Some(meta_command_to_proto(&timed.command)),
            leader_time_ms: timed.leader_time_ms,
        }),
        EntryPayload::Membership(membership) => Payload::Membership(membership_to_wire(membership)),
    };
    v1::ConsensusEntry {
        log_id: Some(log_id_to_wire(&entry.log_id)),
        payload: Some(payload),
    }
}

pub(super) fn entry_from_message(
    wire: v1::ConsensusEntry,
) -> io::Result<EntryOf<MetaConsensusTypes>> {
    use v1::consensus_entry::Payload;
    let log_id = wire
        .log_id
        .as_ref()
        .map(log_id_from_wire)
        .ok_or_else(|| invalid("the log entry carries no log id"))?;
    let payload = match wire
        .payload
        .ok_or_else(|| invalid("the log entry carries no payload"))?
    {
        Payload::Blank(_) => EntryPayload::Blank,
        Payload::Normal(timed) => EntryPayload::Normal(TimedMetaCommand {
            command: meta_command_from_proto(
                timed
                    .command
                    .ok_or_else(|| invalid("the log entry carries no command"))?,
            )
            .map_err(invalid)?,
            leader_time_ms: timed.leader_time_ms,
        }),
        Payload::Membership(membership) => EntryPayload::Membership(membership_from_wire(membership)?),
    };
    Ok(Entry { log_id, payload })
}

pub(super) fn encode_entry(entry: &EntryOf<MetaConsensusTypes>) -> Vec<u8> {
    entry_message(entry).encode_to_vec()
}

pub(super) fn decode_entry(bytes: &[u8]) -> io::Result<EntryOf<MetaConsensusTypes>> {
    entry_from_message(decode_message("the log entry", bytes)?)
}

pub(super) fn stored_membership_to_wire(
    stored: &StoredMembershipOf<MetaConsensusTypes>,
) -> v1::ConsensusStoredMembership {
    v1::ConsensusStoredMembership {
        log_id: stored.log_id().as_ref().map(log_id_to_wire),
        membership: Some(membership_to_wire(stored.membership())),
    }
}

pub(super) fn stored_membership_from_wire(
    stored: v1::ConsensusStoredMembership,
) -> io::Result<StoredMembershipOf<MetaConsensusTypes>> {
    let membership = membership_from_wire(
        stored
            .membership
            .ok_or_else(|| invalid("the stored membership carries no membership body"))?,
    )?;
    Ok(StoredMembership::new(
        stored.log_id.as_ref().map(log_id_from_wire),
        membership,
    ))
}

pub(super) fn encode_snapshot_meta(meta: &SnapshotMetaOf<MetaConsensusTypes>) -> Vec<u8> {
    v1::ConsensusSnapshotMeta {
        last_log_id: meta.last_log_id.as_ref().map(log_id_to_wire),
        last_membership: Some(stored_membership_to_wire(&meta.last_membership)),
    }
    .encode_to_vec()
}

pub(super) fn decode_snapshot_meta(bytes: &[u8]) -> io::Result<SnapshotMetaOf<MetaConsensusTypes>> {
    let wire: v1::ConsensusSnapshotMeta = decode_message("the snapshot header", bytes)?;
    let last_membership = stored_membership_from_wire(
        wire.last_membership
            .ok_or_else(|| invalid("the snapshot header carries no membership"))?,
    )?;
    Ok(SnapshotMetaOf::<MetaConsensusTypes> {
        last_log_id: wire.last_log_id.as_ref().map(log_id_from_wire),
        last_membership,
    })
}

pub(super) fn encode_snapshot_state(routes: &MetaState, metadata: &MetaSnapshot) -> Vec<u8> {
    v1::ConsensusSnapshotState {
        routes: Some(meta_state_to_proto(routes)),
        metadata: Some(meta_snapshot_to_proto(metadata)),
    }
    .encode_to_vec()
}

pub(super) fn decode_snapshot_state(bytes: &[u8]) -> io::Result<(MetaState, MetaSnapshot)> {
    let wire: v1::ConsensusSnapshotState = decode_message("the snapshot data", bytes)?;
    let routes = meta_state_from_proto(
        wire.routes
            .ok_or_else(|| invalid("the snapshot data carries no routes"))?,
    )
    .map_err(invalid)?;
    let metadata = meta_snapshot_from_proto(
        wire.metadata
            .ok_or_else(|| invalid("the snapshot data carries no metadata"))?,
    )
    .map_err(invalid)?;
    Ok((routes, metadata))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::{InitialShardAssignment, MetaCommand, SingleNodeMeta};

    fn log_id(term: u64, node_id: u64, index: u64) -> LogIdOf<MetaConsensusTypes> {
        LogId {
            leader_id: Leader { term, node_id },
            index,
        }
    }

    fn joint_membership() -> NodeMembership {
        // Two voter sets (a joint configuration) and one learner that is in neither.
        let configs = vec![BTreeSet::from([1, 2, 3]), BTreeSet::from([2, 3, 4])];
        let nodes = BTreeMap::from([
            (1, BasicNode::new("10.0.0.1:7001")),
            (2, BasicNode::new("10.0.0.2:7001")),
            (3, BasicNode::new("10.0.0.3:7001")),
            (4, BasicNode::new("10.0.0.4:7001")),
            (9, BasicNode::new("10.0.0.9:7001")),
        ]);
        Membership::new(configs, nodes).unwrap()
    }

    #[test]
    fn a_vote_round_trips_committed_or_not() {
        for committed in [false, true] {
            let vote = if committed {
                openraft::impls::Vote::new_committed(7, 3)
            } else {
                openraft::impls::Vote::new(7, 3)
            };
            let back = decode_vote(&encode_vote(&vote)).unwrap();
            assert_eq!(back, vote);
            assert_eq!(back.committed, committed, "the commit bit must survive");
        }
    }

    #[test]
    fn a_log_id_round_trips_including_the_zero_id() {
        for id in [log_id(0, 0, 0), log_id(3, 2, 41), log_id(u64::MAX, u64::MAX, u64::MAX)] {
            assert_eq!(decode_log_id(&encode_log_id(&id)).unwrap(), id);
        }
    }

    #[test]
    fn an_entry_round_trips_each_payload() {
        let entries = vec![
            Entry {
                log_id: log_id(1, 1, 1),
                payload: EntryPayload::Blank,
            },
            Entry {
                log_id: log_id(2, 1, 2),
                payload: EntryPayload::Normal(TimedMetaCommand {
                    command: MetaCommand::RemoveShard(7),
                    leader_time_ms: 1_700_000_000_123,
                }),
            },
            Entry {
                log_id: log_id(2, 1, 3),
                payload: EntryPayload::Membership(joint_membership()),
            },
        ];
        // DENOMINATOR FIRST: all three payload kinds are present, or the loop below proves less.
        assert_eq!(entries.len(), 3);
        for entry in entries {
            let back = decode_entry(&encode_entry(&entry)).unwrap();
            assert_eq!(format!("{back:?}"), format!("{entry:?}"));
        }
    }

    #[test]
    fn a_membership_keeps_its_learners_and_its_joint_configuration() {
        let membership = joint_membership();
        let back = membership_from_wire(membership_to_wire(&membership)).unwrap();
        assert_eq!(back, membership);
        assert_eq!(back.get_joint_config().len(), 2, "both voter sets survive");
        assert!(back.get_node(&9).is_some(), "the learner survives");
        assert_eq!(back.get_node(&9).unwrap().addr, "10.0.0.9:7001");
    }

    #[test]
    fn an_entry_missing_a_part_is_refused_by_name() {
        // The empty message is every field absent.
        let error = decode_entry(&[]).unwrap_err();
        assert!(error.to_string().contains("no log id"), "{error}");

        let no_payload = v1::ConsensusEntry {
            log_id: Some(log_id_to_wire(&log_id(1, 1, 1))),
            payload: None,
        }
        .encode_to_vec();
        let error = decode_entry(&no_payload).unwrap_err();
        assert!(error.to_string().contains("no payload"), "{error}");

        let no_command = v1::ConsensusEntry {
            log_id: Some(log_id_to_wire(&log_id(1, 1, 1))),
            payload: Some(v1::consensus_entry::Payload::Normal(
                v1::ConsensusTimedCommand {
                    command: None,
                    leader_time_ms: 5,
                },
            )),
        }
        .encode_to_vec();
        let error = decode_entry(&no_command).unwrap_err();
        assert!(error.to_string().contains("no command"), "{error}");
    }

    #[test]
    fn a_json_record_is_not_read() {
        let json = br#"{"log_id":{"leader_id":{"term":1,"node_id":1},"index":1},"payload":"Blank"}"#;
        assert!(decode_entry(json).is_err(), "an entry is protobuf only");
        assert!(decode_vote(br#"{"leader_id":{"term":1,"node_id":1},"committed":true}"#).is_err());
        assert!(decode_log_id(br#"{"leader_id":{"term":1,"node_id":1},"index":4}"#).is_err());
        assert!(decode_snapshot_meta(br#"{"last_log_id":null}"#).is_err());
    }

    #[test]
    fn a_membership_that_lists_a_node_twice_or_omits_a_voter_is_refused() {
        let twice = v1::ConsensusMembership {
            configs: vec![v1::ConsensusNodeSet { node_ids: vec![1] }],
            nodes: vec![
                v1::ConsensusNode {
                    node_id: 1,
                    addr: "a".into(),
                },
                v1::ConsensusNode {
                    node_id: 1,
                    addr: "b".into(),
                },
            ],
        };
        let error = membership_from_wire(twice).unwrap_err();
        assert!(error.to_string().contains("twice"), "{error}");

        let no_node = v1::ConsensusMembership {
            configs: vec![v1::ConsensusNodeSet {
                node_ids: vec![1, 2],
            }],
            nodes: vec![v1::ConsensusNode {
                node_id: 1,
                addr: "a".into(),
            }],
        };
        assert!(
            membership_from_wire(no_node).is_err(),
            "a voter with no node entry must not load"
        );
    }

    #[test]
    fn a_snapshot_header_round_trips_with_and_without_log_ids() {
        let full = SnapshotMetaOf::<MetaConsensusTypes> {
            last_log_id: Some(log_id(4, 2, 99)),
            last_membership: StoredMembership::new(Some(log_id(3, 1, 50)), joint_membership()),
        };
        let empty = SnapshotMetaOf::<MetaConsensusTypes> {
            last_log_id: None,
            last_membership: StoredMembership::default(),
        };
        for meta in [full, empty] {
            let back = decode_snapshot_meta(&encode_snapshot_meta(&meta)).unwrap();
            assert_eq!(back.last_log_id, meta.last_log_id);
            assert_eq!(back.last_membership, meta.last_membership);
        }
    }

    #[test]
    fn snapshot_data_round_trips_and_refuses_a_missing_half() {
        let mut routes = MetaState::default();
        routes.initial_shard_assignments.insert(
            5,
            InitialShardAssignment {
                shard_id: 5,
                table_id: Some(9),
                nodes: Vec::new(),
            },
        );
        let metadata = SingleNodeMeta::default().export_snapshot();
        let bytes = encode_snapshot_state(&routes, &metadata);
        let (routes_back, metadata_back) = decode_snapshot_state(&bytes).unwrap();
        assert_eq!(format!("{routes_back:?}"), format!("{routes:?}"));
        assert_eq!(metadata_back, metadata);
        assert_eq!(routes_back.initial_shard_assignments.len(), 1);

        let error = decode_snapshot_state(&[]).unwrap_err();
        assert!(error.to_string().contains("no routes"), "{error}");
        let only_routes = v1::ConsensusSnapshotState {
            routes: Some(meta_state_to_proto(&routes)),
            metadata: None,
        }
        .encode_to_vec();
        let error = decode_snapshot_state(&only_routes).unwrap_err();
        assert!(error.to_string().contains("no metadata"), "{error}");
    }
}
