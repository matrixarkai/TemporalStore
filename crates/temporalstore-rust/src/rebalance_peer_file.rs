// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A Raft group's registered rebalance peers: a protobuf message behind one container byte.
//!
//! `rebalance-peers.pb` sits in the group's WAL directory and records the nodes a rebalance added
//! beyond the configured set, so a restart still knows how to reach them. It used to be JSON.
//!
//! The message and its converters are generated from [`RebalancePeers`] by
//! `tools/gen_proto_converters.py` into [`crate::rebalance_peer_file_proto`], with every struct
//! destructured without `..` so a field added to the type cannot be left out.
//!
//! ONE READER, ONE SHAPE. A file that does not open with the container byte is refused, never parsed
//! as anything else: the JSON this file used to hold, an empty file, a torn write.

use std::collections::BTreeMap;
use std::io;

use crate::metaserver_files::{frame, unframe};
use crate::rebalance_peer_file_proto as convert;
use crate::sdk::v1;
use crate::raft::RaftNodeId;

/// The peers a rebalance registered, by node id, with the address each is reached at.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct RebalancePeers {
    pub peers: BTreeMap<RaftNodeId, String>,
}

/// The registered peers as the bytes of their file.
pub fn encode_peers(peers: &BTreeMap<RaftNodeId, String>) -> Vec<u8> {
    frame(&convert::rebalance_peers_to_proto(&RebalancePeers {
        peers: peers.clone(),
    }))
}

/// The registered peers from the bytes of their file.
pub fn decode_peers(bytes: &[u8]) -> io::Result<BTreeMap<RaftNodeId, String>> {
    let message = unframe::<v1::RpRebalancePeers>(bytes, "a rebalance peers file")?;
    convert::rebalance_peers_from_proto(message)
        .map(|document| document.peers)
        .map_err(io::Error::other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metaserver_files::CONTAINER_PROTOBUF;

    fn some_peers() -> BTreeMap<RaftNodeId, String> {
        BTreeMap::from([
            (4, "10.0.0.4:7001".to_string()),
            (9, "10.0.0.9:7001".to_string()),
            (12, "[::1]:7002".to_string()),
        ])
    }

    #[test]
    fn the_peers_file_round_trips() {
        let peers = some_peers();
        let bytes = encode_peers(&peers);
        assert_eq!(bytes[0], CONTAINER_PROTOBUF);
        assert_eq!(decode_peers(&bytes).expect("decode"), peers);
        // DENOMINATOR: more than one peer, or the map equality covers less than it claims.
        assert!(peers.len() >= 2);
        assert!(decode_peers(&encode_peers(&BTreeMap::new()))
            .expect("an empty registration decodes")
            .is_empty());
    }

    /// The file is not JSON, and the reader refuses the JSON it used to hold.
    #[test]
    fn the_json_shape_is_refused() {
        let bytes = encode_peers(&some_peers());
        assert!(serde_json::from_slice::<serde_json::Value>(&bytes).is_err());
        let json = serde_json::to_vec(&some_peers()).expect("json");
        assert_eq!(json[0], b'{', "the control must really be a JSON document");
        assert!(decode_peers(&json).is_err());
        assert!(decode_peers(&[]).is_err());
    }
}
