// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use temporalstore_rust::{Command, CommandResponse, RaftCluster, RaftError};

#[test]
fn sdk_reads_reject_a_term_from_before_leadership_returned() {
    let cluster = RaftCluster::new_single_shard(1, [1, 2, 3]);
    cluster
        .propose(Command::StringSet {
            key: "value".into(),
            value: vec![42],
        })
        .unwrap();
    let command = Command::StringGet { key: "value".into() };
    let term_before = cluster.hard_state(1).unwrap().current_term;
    cluster.elect_leader(2).unwrap();
    cluster.elect_leader(1).unwrap();

    assert!(matches!(
        cluster.read_from_replica_with_term(1, command.clone(), Some(term_before)),
        Err(RaftError::NotLeader { node_id: 1 })
    ));
    assert!(matches!(
        cluster.read_batch_from_replica_with_term(1, vec![command.clone()], Some(term_before)),
        Err(RaftError::NotLeader { node_id: 1 })
    ));

    let current_term = cluster.hard_state(1).unwrap().current_term;
    let response = cluster
        .read_from_replica_with_term(1, command.clone(), Some(current_term))
        .unwrap();
    assert!(response.status.ok);
    assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![42]) });
    let batch = cluster
        .read_batch_from_replica_with_term(1, vec![command], Some(current_term))
        .unwrap();
    assert_eq!(batch, vec![response]);
}
