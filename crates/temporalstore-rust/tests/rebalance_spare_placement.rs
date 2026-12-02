// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::collections::BTreeSet;

use serde_json::{from_value, json};
use temporalstore_rust::meta::{
    AutoRebalanceOptions, DataRaftShardRole, MetaMutation, ServerShardServingState,
    ShardReassignmentReason,
};
use temporalstore_rust::raft::{AppendEntriesResponse, MetaRaftCluster, RaftCluster, VoteRequest};

#[test]
fn incoming_voter_can_vote_during_joint_consensus() {
    let cluster = RaftCluster::new_single_shard(1, [1, 2, 3]);
    for learner in [4, 5] {
        cluster
            .add_learner_with_auto_promote(learner, false)
            .unwrap();
    }
    let probe = |target_id| {
        cluster
            .receive_vote_request(VoteRequest {
                target_id,
                ..cluster.prepare_pre_vote(2).unwrap()
            })
            .unwrap()
    };
    assert_eq!(probe(4).reject_reason.as_deref(), Some("target_not_voter"));
    cluster.begin_joint_consensus([2, 3, 4]).unwrap();
    assert!(probe(4).vote_granted);
    assert_eq!(probe(5).reject_reason.as_deref(), Some("target_not_voter"));
    let vote = VoteRequest {
        target_id: 4,
        ..cluster.prepare_campaign(2).unwrap()
    };
    let term = vote.term;
    assert!(cluster.receive_vote_request(vote).unwrap().vote_granted);
    let state = cluster.hard_state(4).unwrap();
    assert_eq!(state.current_term, term);
    assert_eq!(state.voted_for, Some(2));
}

#[test]
fn a_new_datanode_receives_half_the_replicas_in_its_placement_domain() {
    let metadata = MetaRaftCluster::new([1, 2, 3]);
    let addresses = [
        "127.0.0.1:25301",
        "127.0.0.1:25302",
        "127.0.0.1:25303",
        "127.0.0.1:25304",
        "127.0.0.1:25300",
    ];
    let register = |node: usize, location: &str| {
        let status = metadata
            .register_server(
                from_value(json!({
                    "server_addr": addresses[node - 1],
                    "node_id": node,
                    "location": location,
                }))
                .unwrap(),
            )
            .status;
        assert!(status.ok, "{status:?}");
    };

    register(1, "zone1");
    register(2, "zone2");
    register(3, "zone3");
    assert!(
        metadata
            .add_namespace(from_value(json!({ "namespace": "round" })).unwrap())
            .status
            .ok
    );
    for shard_id in 1..=8 {
        let mutation = MetaMutation::RegisterShard(
            from_value(json!({
                "shard_id": shard_id,
                "server_addr": addresses[1],
            }))
            .unwrap(),
        );
        assert!(metadata.propose_mutation(mutation).unwrap().ok);
    }
    assert!(
        metadata
            .add_table(
                from_value(json!({
                    "namespace": "round",
                    "table_name": "balanced",
                    "first_shard_id": 1,
                    "shard_count": 8,
                    "replica_count": 3,
                    "serving_options": { "preferred_location": "zone1" },
                }))
                .unwrap()
            )
            .status
            .ok
    );

    for (index, address) in addresses[..3].iter().enumerate() {
        let replicas = (1..=8)
            .map(|shard_id| ServerShardServingState {
                shard_id,
                loaded: true,
                table_name: "balanced".to_string(),
                raft_role: Some(DataRaftShardRole {
                    term: 1,
                    is_leader: index == 1,
                    is_learner: false,
                }),
                ..Default::default()
            })
            .collect::<Vec<_>>();
        assert!(
            metadata
                .server_heartbeat(
                    from_value(json!({
                        "server_addr": address,
                        "shard_states": replicas,
                    }))
                    .unwrap()
                )
                .status
                .ok
        );
    }
    assert!(metadata
        .plan_raft_rebalance_placements(AutoRebalanceOptions::default())
        .0
        .is_empty());

    register(4, "zone1");
    register(5, "zone1");
    for boot_time_ms in [1_000, 2_000] {
        let response = metadata.server_heartbeat(
            from_value(json!({
                "server_addr": addresses[4],
                "boot_time_ms": boot_time_ms,
            }))
            .unwrap(),
        );
        assert!(response.status.ok, "{:?}", response.status);
    }
    let (moves, servers) = metadata.plan_raft_rebalance_placements(AutoRebalanceOptions::default());
    assert!(!servers.contains_key(&5));
    assert_eq!(moves.len(), 4);
    let projected = moves.iter().map(|(plan, _)| {
        let voters = [addresses[1], addresses[2], addresses[3]]
            .into_iter().map(str::to_owned).collect();
        (plan.shard_id, voters)
    }).collect();
    assert!(metadata
        .plan_raft_rebalance_placements_with_projection(AutoRebalanceOptions::default(), &projected)
        .0
        .is_empty());
    assert_eq!(
        moves
            .iter()
            .map(|(plan, _)| plan.shard_id)
            .collect::<BTreeSet<_>>()
            .len(),
        4
    );
    for (plan, target_node) in moves {
        assert_eq!(plan.reason, ShardReassignmentReason::Rebalance);
        assert_eq!(plan.from_server.as_deref(), Some(addresses[0]));
        assert_eq!(plan.to_server, addresses[3]);
        assert_eq!(target_node, 4);
    }

    register(5, "zone1");
    let (moves, servers) = metadata.plan_raft_rebalance_placements(AutoRebalanceOptions::default());
    assert_eq!(servers.get(&5).map(String::as_str), Some(addresses[4]));
    assert_eq!(moves.len(), 5);
    assert!(moves.iter().any(|(_, target)| *target == 5));

    let updated = metadata.update_table(
        from_value(json!({
            "namespace": "round",
            "table_name": "balanced",
            "serving_options": { "preferred_location": "zone4" },
        }))
        .unwrap(),
    );
    assert!(updated.status.ok, "{:?}", updated.status);
    assert!(metadata
        .plan_raft_rebalance_placements(AutoRebalanceOptions::default())
        .0
        .is_empty());
}

#[test]
fn election_clears_old_replication_acknowledgments() {
    let cluster = RaftCluster::new_single_shard(7, [1, 2, 3]);
    cluster.set_local_node_id(1);
    let previous_term = cluster.hard_state(1).unwrap().current_term;
    let reply = |term| AppendEntriesResponse {
        term,
        success: true,
        match_index: 1,
        reject_reason: None,
    };
    let matched = || {
        cluster.matrixraft_local_status_report().peers.iter()
            .find(|peer| peer.status.node_id == 2).unwrap().pipeline_state.match_index
    };
    cluster.record_append_entries_response(2, &reply(previous_term)).unwrap();
    assert_eq!(matched(), 1);

    let campaign = cluster.prepare_campaign(1).unwrap();
    assert!(cluster.conclude_campaign(1, campaign.term, 2).unwrap());
    assert_eq!(matched(), 0);
    cluster.record_append_entries_response(2, &reply(previous_term)).unwrap();
    assert_eq!(matched(), 0);
    cluster.record_append_entries_response(2, &reply(campaign.term)).unwrap();
    assert_eq!(matched(), 1);
}
