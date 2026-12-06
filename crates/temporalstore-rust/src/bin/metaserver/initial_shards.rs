// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::collections::{hash_map::RandomState, BTreeMap, BTreeSet};
use std::hash::BuildHasher;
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
        let mut cursor = None;
        loop {
            provision_round(&runtime, http, &mut cursor);
            std::thread::sleep(interval);
        }
    })
}

fn provision_round(
    runtime: &ProductionMetaRaftRuntime,
    http: HttpRequestOptions,
    cursor: &mut Option<(u64, u64)>,
) {
    let meta = runtime.cluster();
    if runtime.leader_endpoint().map(|(id, _)| id) != Some(runtime.local_node_id())
        || meta.meta_change_muted() != Some(false)
    {
        return;
    }
    let Ok(mut pending) = runtime.initial_shard_assignments() else {
        return;
    };
    let ids = pending.keys().copied().collect();
    let limit = env_u64("TS_META_REBALANCE_MAX_MOVES_PER_ROUND", 10) as usize;
    let candidates = meta.initial_shard_candidates(&ids, *cursor, limit);
    // Move past a full batch even when placement could not admit it. The
    // next pass wraps when it reaches the end, so later tables get a turn.
    *cursor = if candidates.len() == limit {
        candidates.last().map(|(id, table)| (table.table_id, *id))
    } else {
        None
    };
    if pending.is_empty() && candidates.is_empty() {
        return;
    }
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
                && server.last_heartbeat_ms != 0
                && !server.reboot_detected
        })
        .collect();
    let mut assigned = BTreeMap::new();
    for assignment in pending.values() {
        for node in &assignment.nodes {
            *assigned.entry(node.node_id).or_insert(0) += 1;
        }
    }
    let placement = InitialPlacement {
        distinct_hosts: env_bool("TS_META_PROVISION_HOST_DEDUPLICATE", true),
        candidate_count: env_u64("TS_META_PROVISION_LOW_LOAD_CANDIDATES", 2).max(1) as usize,
        random: RandomState::new(),
    };
    for (shard_id, table) in candidates {
        let unit = meta.initial_shard_placement_unit(shard_id);
        let Some(nodes) = placement.choose_voters(shard_id, &servers, &table, unit.as_ref(), &pending, &assigned)
        else {
            continue;
        };
        let mut assignment = InitialShardAssignment {
            shard_id,
            table_id: Some(table.table_id),
            nodes,
        };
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
        if assignment.table_id != Some(table.table_id)
            || assignment.nodes.len() != table.replica_count as usize
        {
            continue;
        }
        let preferred_location = &table.serving_options.preferred_location;
        let explicit_unit = meta.initial_shard_placement_unit(shard_id).is_some();
        let preferred_domain = temporalstore_rust::meta::Location::parse(preferred_location);
        let preferred: BTreeSet<_> = assignment
            .nodes
            .iter()
            .filter(|node| {
                !preferred_location.is_empty()
                    && servers.iter().any(|server| {
                        server.node_id == node.node_id
                            && server.server_addr == node.addr
                            && if explicit_unit {
                                temporalstore_rust::meta::Location::parse(&server.location)
                                    .belongs_to(&preferred_domain)
                            } else {
                                &server.location == preferred_location
                            }
                    })
            })
            .map(|node| node.node_id)
            .collect();
        if !preferred_location.is_empty() && preferred.is_empty() {
            continue;
        }
        if let Some(leader) = provision_shard(&assignment, &table, &preferred, http) {
            if let Err(error) = runtime.publish_initial_shard_assignment(assignment, leader) {
                debug!(shard_id, %error, "initial shard publication deferred");
            }
        }
    }
}

struct InitialPlacement {
    distinct_hosts: bool,
    candidate_count: usize,
    random: RandomState,
}

impl InitialPlacement {
    fn choose_voters(
        &self,
        shard_id: u64,
        servers: &[&ServerMetaInfo],
        table: &TableMetaInfo,
        unit: Option<&temporalstore_rust::meta::PlacementUnit>,
        pending: &BTreeMap<u64, InitialShardAssignment>,
        assigned: &BTreeMap<RaftNodeId, usize>,
    ) -> Option<Vec<ProductionRaftNode>> {
        let belongs_to_table = |id: u64| {
            id.checked_sub(table.first_shard_id)
                .is_some_and(|offset| offset < table.shard_count)
        };
        let mut table_assignments = BTreeMap::new();
        for assignment in pending
            .values()
            .filter(|assignment| assignment.table_id == Some(table.table_id))
        {
            for node in &assignment.nodes {
                *table_assignments.entry(node.node_id).or_insert(0) += 1;
            }
        }
        let mut scored: Vec<_> = servers
            .iter()
            .filter_map(|server| {
                let (host, _) = server.server_addr.rsplit_once(':')?;
                let table_load = server
                    .shard_states
                    .iter()
                    .filter(|shard| {
                        shard.loaded
                            && shard.table_name == table.table_name
                            && belongs_to_table(shard.shard_id)
                    })
                    .count()
                    + table_assignments.get(&server.node_id).copied().unwrap_or(0);
                let total_load = server.runtime_load.running_shard_count
                    + assigned.get(&server.node_id).copied().unwrap_or(0);
                let domain = if self.distinct_hosts {
                    host
                } else {
                    &server.server_addr
                };
                Some((*server, domain, table_load, total_load))
            })
            .collect();
        let preferred = &table.serving_options.preferred_location;
        if let Some(unit) = unit {
            use temporalstore_rust::meta::{Location, assign_placement_domains};
            let preference = Location::parse(preferred);
            scored.sort_by_key(|(server, _, table_load, total_load)| {
                (!Location::parse(&server.location).belongs_to(&preference), *table_load, *total_load, server.node_id)
            });
            let mut seen_nodes = BTreeSet::new();
            scored.retain(|(server, _, _, _)| seen_nodes.insert(server.node_id));
            let mut domains = BTreeMap::new();
            let candidates = scored.iter().map(|(server, domain, _, _)| {
                let next = domains.len();
                let domain = *domains.entry(*domain).or_insert(next);
                (*server, domain, Location::parse(&server.location))
            }).collect::<Vec<_>>();
            let mut servers_for_slot = Vec::new();
            let mut domains_for_slot = Vec::new();
            for slot in &unit.placement_set {
                let pattern = Location::parse(slot);
                let mut servers = BTreeMap::new();
                let mut domains = Vec::new();
                for (server, domain, location) in &candidates {
                    if location.belongs_to(&pattern) && !servers.contains_key(domain) {
                        servers.insert(*domain, *server);
                        domains.push(*domain);
                    }
                }
                servers_for_slot.push(servers);
                domains_for_slot.push(domains);
            }
            return assign_placement_domains(&domains_for_slot).map(|chosen| {
                chosen.into_iter().zip(servers_for_slot).map(|(domain, servers)| {
                    let server = servers[&domain];
                    ProductionRaftNode { node_id: server.node_id, addr: server.server_addr.clone() }
                }).collect()
            });
        }
        let mut voters = Vec::new();
        let mut ids = BTreeSet::new();
        let mut domains = BTreeSet::new();
        let mut locations = BTreeSet::new();
        for replica in 0..table.replica_count {
            let mut candidates: Vec<_> = scored
                .iter()
                .copied()
                .filter(|(server, domain, _, _)| {
                    !ids.contains(&server.node_id)
                        && !domains.contains(domain)
                        && (replica != 0 || preferred.is_empty() || &server.location == preferred)
                })
                .collect();
            if candidates.is_empty() {
                return None;
            }
            let size = candidates.len().min(self.candidate_count);
            let score =
                |(server, _, table_load, total_load): &(&ServerMetaInfo, &str, usize, usize)| {
                    (
                        locations.contains(&server.location),
                        *table_load,
                        *total_load,
                        server.node_id,
                    )
                };
            if size < candidates.len() {
                candidates.select_nth_unstable_by_key(size, score);
            }
            let index = (self.random.hash_one((shard_id, replica)) % size as u64) as usize;
            let (server, domain, _, _) = candidates[index];
            ids.insert(server.node_id);
            domains.insert(domain);
            locations.insert(server.location.clone());
            voters.push(ProductionRaftNode {
                node_id: server.node_id,
                addr: server.server_addr.clone(),
            });
        }
        Some(voters)
    }
}

fn provision_shard(
    assignment: &InitialShardAssignment,
    table: &TableMetaInfo,
    preferred: &BTreeSet<RaftNodeId>,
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
        let status = post_json_with_options_and_headers::<_, LoadShardResponse>(
            &node.addr,
            "/raft/load_initial_shard",
            &load,
            &temporalstore_rust::meta::admin_auth_header(),
            http,
        )
        .map(|response| response.status)
        .unwrap_or_else(|error| Status::error("node_request_failed", error.to_string()));
        if !status.ok && status.code != "already_exists" {
            debug!(shard_id = assignment.shard_id, node_id = node.node_id, code = %status.code, "initial shard load deferred");
            return None;
        }
    }
    let voters: Vec<_> = assignment.nodes.iter().map(|node| node.node_id).collect();
    let leader = assignment.nodes.iter().find_map(|node| {
        let membership = observe_rebalance_membership(&node.addr, assignment.shard_id, http)?;
        (membership.node_id == node.node_id
            && membership.leader_id == node.node_id
            && membership.joint.is_none()
            && membership.voters == voters)
            .then_some(node)
    })?;
    let Some(&target) = preferred.first() else {
        return Some(leader.node_id);
    };
    if preferred.contains(&leader.node_id) {
        return Some(leader.node_id);
    }
    let path = format!(
        "/raft/shards/{}/control/transfer_leader",
        assignment.shard_id
    );
    let status = post_rebalance_status(
        &leader.addr,
        &path,
        &serde_json::json!({ "node_id": target }),
        http,
    );
    if !status.ok {
        debug!(shard_id = assignment.shard_id, target, code = %status.code, "initial leadership handoff deferred");
    }
    // Publish after a subsequent observation confirms the elected leader.
    None
}
