// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The data server's online-shard bootstrap files: a protobuf message behind one container byte.
//!
//! Two files live under the server's `online-shards` directory. `assignments.pb` holds which shards
//! this node was assigned and in what role; `<shard>/serving.pb` holds the load request a shard is
//! restored from after a restart. Both used to be JSON.
//!
//! The messages and their converters are generated from the types below by
//! `tools/gen_proto_converters.py` into [`crate::bootstrap_files_proto`], with every struct
//! destructured without `..` so a field added to a type cannot be left out.
//!
//! ONE READER, ONE SHAPE. A file that does not open with the container byte is refused, never parsed
//! as anything else: the JSON these files used to hold, an empty file, a torn write.

use std::collections::BTreeMap;
use std::io;

use crate::bootstrap_files_proto as convert;
use crate::control::LoadShardRequest;
use crate::metaserver_files::{frame, unframe};
use crate::raft::InitialShardAssignment;
use crate::sdk::v1;
use crate::types::ShardId;

/// A shard this node was assigned: the placement every node agrees on, and whether this node holds
/// it as a learner rather than a voter.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct LocalAssignment {
    pub assignment: InitialShardAssignment,
    pub learner: bool,
}

/// Every shard this node was assigned, by shard id.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct BootstrapAssignments {
    pub assignments: BTreeMap<ShardId, LocalAssignment>,
}

/// The assignments as the bytes of their file.
pub fn encode_assignments(assignments: &BTreeMap<ShardId, LocalAssignment>) -> Vec<u8> {
    frame(&convert::bootstrap_assignments_to_proto(&BootstrapAssignments {
        assignments: assignments.clone(),
    }))
}

/// The assignments from the bytes of their file.
pub fn decode_assignments(bytes: &[u8]) -> io::Result<BTreeMap<ShardId, LocalAssignment>> {
    let message = unframe::<v1::BfBootstrapAssignments>(bytes, "a bootstrap assignments file")?;
    convert::bootstrap_assignments_from_proto(message)
        .map(|document| document.assignments)
        .map_err(io::Error::other)
}

/// A serving record (the load request a shard is restored from) as the bytes of its file.
pub fn encode_serving_request(request: &LoadShardRequest) -> Vec<u8> {
    frame(&convert::load_shard_request_to_proto(request))
}

/// A serving record from the bytes of its file.
pub fn decode_serving_request(bytes: &[u8]) -> io::Result<LoadShardRequest> {
    let message = unframe::<v1::BfLoadShardRequest>(bytes, "a shard serving record file")?;
    convert::load_shard_request_from_proto(message).map_err(io::Error::other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metaserver_files::CONTAINER_PROTOBUF;
    use crate::raft::ProductionRaftNode;

    fn two_assignments() -> BTreeMap<ShardId, LocalAssignment> {
        let node = |node_id: u64, addr: &str| ProductionRaftNode {
            node_id,
            addr: addr.to_string(),
        };
        let mut out = BTreeMap::new();
        out.insert(
            7,
            LocalAssignment {
                assignment: InitialShardAssignment {
                    shard_id: 7,
                    table_id: Some(31),
                    nodes: vec![node(1, "10.0.0.1:7001"), node(2, "10.0.0.2:7001")],
                },
                learner: false,
            },
        );
        out.insert(
            9,
            LocalAssignment {
                assignment: InitialShardAssignment {
                    shard_id: 9,
                    table_id: None,
                    nodes: vec![node(3, "10.0.0.3:7001")],
                },
                learner: true,
            },
        );
        out
    }

    fn a_load_request() -> LoadShardRequest {
        LoadShardRequest {
            shard_id: 7,
            load_version: 12,
            local_node_id: Some(2),
            shard_uri: "s3://cluster/shards/7".to_string(),
            start_routing_bucket: 128,
            end_routing_bucket: 255,
            readonly: true,
            table_name: "events".to_string(),
        }
    }

    /// The assignments come back as written, through the file's bytes and not just the converter.
    #[test]
    fn the_assignments_file_round_trips() {
        let assignments = two_assignments();
        let bytes = encode_assignments(&assignments);
        assert_eq!(bytes[0], CONTAINER_PROTOBUF);
        assert_eq!(decode_assignments(&bytes).expect("decode"), assignments);
        // DENOMINATORS: the fixture holds both roles and both table-id shapes, or the equality
        // covers less than it claims.
        assert!(assignments.values().any(|a| a.learner) && assignments.values().any(|a| !a.learner));
        assert!(assignments.values().any(|a| a.assignment.table_id.is_none()));
        assert!(assignments.values().any(|a| a.assignment.nodes.len() >= 2));
        assert!(decode_assignments(&encode_assignments(&BTreeMap::new()))
            .expect("an empty set decodes")
            .is_empty());
    }

    #[test]
    fn the_serving_record_round_trips_with_and_without_a_local_node() {
        let request = a_load_request();
        let bytes = encode_serving_request(&request);
        assert_eq!(bytes[0], CONTAINER_PROTOBUF);
        assert_eq!(decode_serving_request(&bytes).expect("decode"), request);
        let mut unset = request.clone();
        unset.local_node_id = None;
        assert_eq!(
            decode_serving_request(&encode_serving_request(&unset)).expect("decode"),
            unset
        );
    }

    /// The files are not JSON, and the readers refuse JSON: the shape these files used to hold.
    #[test]
    fn the_json_shape_is_refused() {
        let assignments_bytes = encode_assignments(&two_assignments());
        let request_bytes = encode_serving_request(&a_load_request());
        assert!(serde_json::from_slice::<serde_json::Value>(&assignments_bytes).is_err());
        assert!(serde_json::from_slice::<serde_json::Value>(&request_bytes).is_err());

        let request_json = serde_json::to_vec(&serde_json::json!({
            "shard_id": 7, "load_version": 12, "local_node_id": 2,
            "shard_uri": "s3://cluster/shards/7", "start_routing_bucket": 128,
            "end_routing_bucket": 255, "readonly": true, "table_name": "events"
        }))
        .expect("json");
        assert_eq!(request_json[0], b'{', "the control must really be a JSON document");
        assert!(decode_serving_request(&request_json).is_err());
        assert!(decode_assignments(b"{\"7\":{\"shard_id\":7}}").is_err());
        assert!(decode_assignments(&[]).is_err());
        assert!(decode_serving_request(&[]).is_err());
    }
}
