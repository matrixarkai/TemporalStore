// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use temporalstore_rust::meta::{MetaEntityState, ServerMetaInfo, TableMetaInfo};
use temporalstore_rust::raft::InitialShardAssignment;

pub(super) fn start(runtime: ProductionMetaRaftRuntime) -> std::thread::JoinHandle<()> {
    let interval = Duration::from_millis(env_u64("TS_META_REBALANCE_TASK_INTERVAL_MS", 500).max(1));
    let http = peer_loop_http_options(0);
    std::thread::spawn(move || {
        if temporalstore_rust::meta::admin_auth_token().is_none() {
            error!("initial shard provisioning requires TS_META_ADMIN_TOKEN");
            return;
        }
        loop {
            provision_round(&runtime, http);
            std::thread::sleep(interval);
        }
    })
}

fn provision_round(runtime: &ProductionMetaRaftRuntime, http: HttpRequestOptions) {
    let meta = runtime.cluster();
    if runtime.leader_endpoint().map(|(id, _)| id) != Some(runtime.local_node_id())
        || meta.meta_change_muted() != Some(false)
    {
        return;
    }
    let Ok(mut pending) = runtime.initial_shard_assignments() else {
        return;
    };
    let servers = meta.list_servers();
    if !servers.status.ok {
        return;
    }
    let servers: Vec<_> = servers
        .servers
        .iter()
        .filter(|server| {
            server.state == MetaEntityState::Normal
                && server.node_id != 0
                && !server.reboot_detected
        })
        .collect();
    let mut assigned = BTreeMap::new();
    for assignment in pending.values() {
        for node in &assignment.nodes {
            *assigned.entry(node.node_id).or_insert(0) += 1;
        }
    }
    let ids = pending.keys().copied().collect();
    let limit = env_u64("TS_META_REBALANCE_MAX_MOVES_PER_ROUND", 10) as usize;
    for (shard_id, table) in meta.initial_shard_candidates(&ids, limit) {
        let Some(nodes) = choose_voters(&servers, &table, &assigned) else {
            continue;
        };
        let mut assignment = InitialShardAssignment { shard_id, nodes };
        if assignment.normalize().is_ok()
            && runtime
                .reserve_initial_shard_assignment(assignment.clone())
                .is_ok_and(|status| status.ok)
        {
            for node in &assignment.nodes {
                *assigned.entry(node.node_id).or_insert(0) += 1;
            }
            pending.insert(shard_id, assignment);
        }
    }
    for (shard_id, assignment) in pending {
        if runtime.leader_endpoint().map(|(id, _)| id) != Some(runtime.local_node_id()) {
            return;
        }
        let Some(table) = meta.initial_shard_table(shard_id) else {
            continue;
        };
        if assignment.nodes.len() != table.replica_count as usize {
            continue;
        }
        if let Some(leader) = provision_shard(&assignment, &table, http) {
            if let Err(error) = runtime.publish_initial_shard_assignment(assignment, leader) {
                debug!(shard_id, %error, "initial shard publication deferred");
            }
        }
    }
}

fn choose_voters(
    servers: &[&ServerMetaInfo],
    table: &TableMetaInfo,
    assigned: &BTreeMap<RaftNodeId, usize>,
) -> Option<Vec<ProductionRaftNode>> {
    let mut voters = Vec::new();
    let mut ids = BTreeSet::new();
    let mut locations = BTreeSet::new();
    for _ in 0..table.replica_count {
        let server = servers
            .iter()
            .filter(|server| !ids.contains(&server.node_id))
            .min_by_key(|server| {
                let preferred = !table.serving_options.preferred_location.is_empty()
                    && table.serving_options.preferred_location == server.location;
                (
                    !server.location.is_empty() && locations.contains(&server.location),
                    voters.is_empty() && !preferred,
                    server.runtime_load.running_shard_count
                        + assigned.get(&server.node_id).copied().unwrap_or(0),
                    &server.server_addr,
                )
            })?;
        ids.insert(server.node_id);
        locations.insert(server.location.clone());
        voters.push(ProductionRaftNode {
            node_id: server.node_id,
            addr: server.server_addr.clone(),
        });
    }
    Some(voters)
}

fn provision_shard(
    assignment: &InitialShardAssignment,
    table: &TableMetaInfo,
    http: HttpRequestOptions,
) -> Option<RaftNodeId> {
    for node in &assignment.nodes {
        let status = post_rebalance_status(&node.addr, "/raft/bootstrap_shard", assignment, http);
        if !status.ok {
            debug!(shard_id = assignment.shard_id, node_id = node.node_id, code = %status.code, "shard bootstrap deferred");
            return None;
        }
    }
    for node in &assignment.nodes {
        let load = LoadShardRequest {
            shard_id: assignment.shard_id,
            load_version: 1,
            local_node_id: Some(node.node_id),
            shard_uri: String::new(),
            start_routing_bucket: temporalstore_rust::DEFAULT_START_ROUTING_BUCKET,
            end_routing_bucket: temporalstore_rust::DEFAULT_END_ROUTING_BUCKET,
            readonly: false,
            table_name: table.table_name.clone(),
        };
        let status = post_load_or_error(&node.addr, "/load", &load, http, false);
        if !status.ok && status.code != "already_exists" {
            debug!(shard_id = assignment.shard_id, node_id = node.node_id, code = %status.code, "initial shard load deferred");
            return None;
        }
    }
    let voters: Vec<_> = assignment.nodes.iter().map(|node| node.node_id).collect();
    assignment.nodes.iter().find_map(|node| {
        let membership = observe_rebalance_membership(&node.addr, assignment.shard_id, http)?;
        (membership.node_id == node.node_id
            && membership.leader_id == node.node_id
            && membership.joint.is_none()
            && membership.voters == voters)
            .then_some(node.node_id)
    })
}
