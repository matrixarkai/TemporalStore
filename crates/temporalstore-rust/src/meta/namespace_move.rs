// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Moving whole namespaces, with the data nodes that serve them, from one
//! metadata group to another, so that a group can be divided while it is in use.
//!
//! The steps, each safe to repeat:
//!
//! 1. Mute the source. Table changes, placement and failover stop; reads and
//!    heartbeats go on.
//! 2. Take the slice (`namespace_move_slice`): the namespaces, their tables and
//!    shards, and the nodes that serve them. It comes out muted.
//! 3. Install the slice in an empty target group.
//! 4. Release on the source (`release_namespaces`): it forgets what moved and
//!    answers those nodes with `moved` and the target's addresses.
//! 5. Resume both groups.
//!
//! A data node belongs to one group. A node that serves both a moving and a
//! staying table is refused rather than split.

use std::collections::BTreeSet;

use super::topology_helpers::table_for_shard;
use super::*;

/// The status code that sends a caller to another metadata group. The message
/// is that group's addresses, comma separated.
pub const MOVED_STATUS: &str = "moved";

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct NamespaceMoveRequest {
    pub namespaces: Vec<String>,
    /// Data nodes to move as well as the ones that serve the namespaces now,
    /// such as spare nodes that hold nothing yet.
    #[serde(default)]
    pub servers: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NamespaceMoveSliceResponse {
    pub status: Status,
    /// The state to install in the target group.
    pub snapshot: Option<MetaSnapshot>,
    /// Every node that moves. The release has to name all of them.
    pub servers: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReleaseNamespacesRequest {
    pub namespaces: Vec<String>,
    pub servers: Vec<String>,
    /// The HTTP addresses of the target group's metaservers.
    pub endpoints: Vec<String>,
}

/// Every shard the state knows of, with the node it is on.
fn placed_shards(state: &MetaState) -> impl Iterator<Item = (ShardId, &str)> {
    let located = state
        .shards
        .iter()
        .map(|(shard_id, location)| (*shard_id, location.server_addr.as_str()));
    // A replicated shard is also on every node that reports a copy of it.
    let replicas = state.servers.iter().flat_map(|(addr, server)| {
        server
            .shard_states
            .iter()
            .filter(|shard| shard.raft_role.is_some())
            .map(move |shard| (shard.shard_id, addr.as_str()))
    });
    located.chain(replicas)
}

/// Whether a shard belongs to a table of one of these namespaces. `None` for a
/// shard no table claims, which simply goes where its node goes.
fn shard_moves(state: &MetaState, namespaces: &BTreeSet<String>, shard_id: ShardId) -> Option<bool> {
    table_for_shard(state, shard_id).map(|table| namespaces.contains(&table.info.namespace))
}

/// The nodes that move, or why these namespaces cannot be moved apart.
fn moving_servers(
    state: &MetaState,
    namespaces: &[String],
    listed: &[String],
) -> Result<BTreeSet<String>, Status> {
    if namespaces.is_empty() {
        return Err(Status::error("bad_request", "name at least one namespace"));
    }
    if let Some(missing) = namespaces.iter().find(|name| !state.namespaces.contains_key(*name)) {
        return Err(Status::error("not_found", format!("namespace {missing} not found")));
    }
    if let Some(missing) = listed.iter().find(|addr| !state.servers.contains_key(*addr)) {
        return Err(Status::error("not_found", format!("server {missing} not found")));
    }
    let namespaces: BTreeSet<String> = namespaces.iter().cloned().collect();
    let mut servers: BTreeSet<String> = listed.iter().cloned().collect();
    for (shard_id, addr) in placed_shards(state) {
        if shard_moves(state, &namespaces, shard_id) == Some(true) {
            servers.insert(addr.to_string());
        }
    }
    for (shard_id, addr) in placed_shards(state) {
        if servers.contains(addr) && shard_moves(state, &namespaces, shard_id) == Some(false) {
            return Err(Status::error(
                "server_shared",
                format!("server {addr} also serves shard {shard_id} of a namespace that stays"),
            ));
        }
    }
    Ok(servers)
}

/// The names under which drop and freeze times are kept for what moves.
fn age_keys<'a>(
    namespaces: &BTreeSet<String>,
    table_keys: impl Iterator<Item = &'a String>,
    servers: &BTreeSet<String>,
) -> BTreeSet<String> {
    namespaces
        .iter()
        .map(|name| format!("namespace:{name}"))
        .chain(table_keys.map(|key| format!("table:{key}")))
        .chain(servers.iter().map(|addr| format!("server:{addr}")))
        .collect()
}

fn slice(
    mut snapshot: MetaSnapshot,
    request: &NamespaceMoveRequest,
    at_ms: u64,
) -> Result<(MetaSnapshot, Vec<String>), Status> {
    let state = SingleNodeMeta::state_from_snapshot(snapshot.clone())?;
    let servers = moving_servers(&state, &request.namespaces, &request.servers)?;
    let namespaces: BTreeSet<String> = request.namespaces.iter().cloned().collect();

    snapshot.namespaces.retain(|name, _| namespaces.contains(name));
    snapshot.tables.retain(|table| namespaces.contains(&table.namespace));
    let table_ids: BTreeSet<u64> = snapshot.tables.iter().map(|table| table.table_id).collect();
    let table_keys: Vec<String> = snapshot
        .tables
        .iter()
        .map(|table| table_key(&table.namespace, &table.table_name))
        .collect();
    let ages = age_keys(&namespaces, table_keys.iter(), &servers);
    snapshot.table_placement_units.retain(|id, _| table_ids.contains(id));
    snapshot.dropped_since_ms.retain(|key, _| ages.contains(key));
    snapshot.frozen_since_ms.retain(|key, _| ages.contains(key));
    snapshot.shards.retain(|_, location| servers.contains(&location.server_addr));
    snapshot.data_raft_shards.retain(|_, table_id| table_ids.contains(table_id));
    snapshot.servers.retain(|addr, _| servers.contains(addr));
    // The nodes have not spoken to the target yet. Their silence is counted
    // from now, not from when they last spoke to the source.
    for server in snapshot.servers.values_mut() {
        server.last_heartbeat_ms = at_ms;
    }
    // Proxies and documents stay: proxies register with whichever group they are
    // pointed at, and documents are split by name, not by namespace.
    snapshot.proxies.clear();
    snapshot.proxy_groups.clear();
    snapshot.documents.clear();
    snapshot.document_partition = DocumentPartition::default();
    snapshot.scheduler_finish_generations.clear();
    snapshot.topology_events.clear();
    snapshot.moved_servers.clear();
    snapshot.stats = MetaStats::default();
    snapshot.topology_version = snapshot.topology_version.saturating_add(1);
    // Nothing may fail a node over until the source has let go of it.
    snapshot.meta_change_muted = true;
    Ok((snapshot, servers.into_iter().collect()))
}

impl SingleNodeMeta {
    /// The state a target group has to install to take over these namespaces.
    /// `snapshot` must come from a muted source.
    pub fn slice_for_move(
        snapshot: MetaSnapshot,
        request: &NamespaceMoveRequest,
    ) -> NamespaceMoveSliceResponse {
        let refused = |status| NamespaceMoveSliceResponse {
            status,
            snapshot: None,
            servers: Vec::new(),
        };
        if !snapshot.meta_change_muted {
            return refused(Status::error(
                "not_muted",
                "mute the metaserver before taking a slice of it",
            ));
        }
        match slice(snapshot, request, now_ms()) {
            Ok((snapshot, servers)) => NamespaceMoveSliceResponse {
                status: Status::ok(),
                snapshot: Some(snapshot),
                servers,
            },
            Err(status) => refused(status),
        }
    }

    pub fn namespace_move_slice(&self, request: NamespaceMoveRequest) -> NamespaceMoveSliceResponse {
        Self::slice_for_move(self.export_snapshot(), &request)
    }

    /// Forget namespaces another group has taken over, and send their nodes
    /// there. Accepted only while muted, and safe to repeat.
    pub fn release_namespaces(&self, request: ReleaseNamespacesRequest) -> AckResponse {
        self.record_mutation(MetaMutation::ReleaseNamespaces(request.clone()));
        self.apply_release_namespaces(request)
    }

    pub(crate) fn apply_release_namespaces(&self, request: ReleaseNamespacesRequest) -> AckResponse {
        let refused = |status| AckResponse { status };
        let mut state = self.write_topology_state();
        if !state.meta_change_muted {
            return refused(Status::error(
                "not_muted",
                "mute the metaserver before releasing namespaces",
            ));
        }
        if request.endpoints.is_empty() || request.endpoints.iter().any(|e| e.is_empty() || e.contains(',')) {
            return refused(Status::error("bad_request", "name the target group's addresses"));
        }
        let endpoints = request.endpoints.join(",");
        let already_released = !request.namespaces.is_empty()
            && request.namespaces.iter().all(|name| !state.namespaces.contains_key(name))
            && request.servers.iter().all(|addr| state.moved_servers.get(addr) == Some(&endpoints));
        if already_released {
            return refused(Status::ok());
        }
        let servers = match moving_servers(&state, &request.namespaces, &request.servers) {
            Ok(servers) => servers,
            Err(status) => return refused(status),
        };
        // The target was given the listed nodes. One that holds a moving shard
        // and was left off would be forgotten by both groups.
        if let Some(missing) = servers.iter().find(|addr| !request.servers.contains(addr)) {
            return refused(Status::error(
                "server_not_listed",
                format!("server {missing} serves a moving namespace and is not listed"),
            ));
        }
        let namespaces: BTreeSet<String> = request.namespaces.iter().cloned().collect();
        let mut table_ids = BTreeSet::new();
        let mut keys = BTreeSet::new();
        for (key, table) in &state.tables {
            if namespaces.contains(&table.info.namespace) {
                keys.insert(key.clone());
                table_ids.insert(table.info.table_id);
            }
        }
        let ages = age_keys(&namespaces, keys.iter(), &servers);
        state.namespaces.retain(|name, _| !namespaces.contains(name));
        state.tables.retain(|key, _| !keys.contains(key));
        state.dropped_since_ms.retain(|key, _| !ages.contains(key));
        state.frozen_since_ms.retain(|key, _| !ages.contains(key));
        state.shards.retain(|_, location| !servers.contains(&location.server_addr));
        state.data_raft_shards.retain(|_, table_id| !table_ids.contains(table_id));
        for reporters in state.data_raft_reporters.values_mut() {
            reporters.retain(|addr| !servers.contains(addr));
        }
        state.data_raft_reporters.retain(|_, reporters| !reporters.is_empty());
        state.servers.retain(|addr, _| !servers.contains(addr));
        for addr in &servers {
            state.moved_servers.insert(addr.clone(), endpoints.clone());
        }
        state.reindex_table_ranges();
        let names = request.namespaces.join(",");
        record_topology_event(
            &mut state,
            "release_namespaces",
            format!("namespaces:{names}"),
            format!("endpoints={endpoints}"),
        );
        AckResponse {
            status: Status::ok(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "127.0.0.1:18101";
    const B: &str = "127.0.0.1:18102";
    const SPARE: &str = "127.0.0.1:18103";

    fn server(meta: &SingleNodeMeta, addr: &str, node_id: u64) {
        let response = meta.register_server(RegisterServerRequest {
            grpc_addr: None,
            registered_at_ms: 0,
            numa_nodes: Vec::new(),
            server_addr: addr.to_string(),
            node_id,
            location: "zone-a".to_string(),
            binary_version: "test".to_string(),
        });
        assert!(response.status.ok, "{:?}", response.status);
    }

    fn table(meta: &SingleNodeMeta, namespace: &str, first_shard_id: ShardId, addr: &str) {
        assert!(meta
            .add_namespace(AddNamespaceRequest {
                namespace: namespace.to_string()
            })
            .status
            .ok);
        let response = meta.add_table(AddTableRequest {
            namespace: namespace.to_string(),
            table_name: "t".to_string(),
            first_shard_id,
            shard_count: 1,
            replica_count: 1,
            partition_version: 0,
            serving_options: TableServingOptions::default(),
        });
        assert!(response.status.ok, "{:?}", response.status);
        assert!(meta
            .register(RegisterShardRequest {
                registered_at_ms: 0,
                shard_id: first_shard_id,
                server_addr: addr.to_string(),
            })
            .status
            .ok);
    }

    /// Two namespaces, each on its own node, and one node with nothing on it.
    fn two_namespaces() -> SingleNodeMeta {
        let meta = SingleNodeMeta::default();
        server(&meta, A, 1);
        server(&meta, B, 2);
        server(&meta, SPARE, 3);
        table(&meta, "stays", 10, A);
        table(&meta, "moves", 20, B);
        meta
    }

    fn move_request() -> NamespaceMoveRequest {
        NamespaceMoveRequest {
            namespaces: vec!["moves".to_string()],
            servers: vec![SPARE.to_string()],
        }
    }

    fn release_request(servers: Vec<String>) -> ReleaseNamespacesRequest {
        ReleaseNamespacesRequest {
            namespaces: vec!["moves".to_string()],
            servers,
            endpoints: vec!["127.0.0.1:19001".to_string(), "127.0.0.1:19002".to_string()],
        }
    }

    fn heartbeat(meta: &SingleNodeMeta, addr: &str) -> ServerHeartbeatResponse {
        meta.server_heartbeat(ServerHeartbeatRequest {
            server_addr: addr.to_string(),
            boot_time_ms: 1,
            binary_version: "test".to_string(),
            shard_loads: Vec::new(),
            shard_stat_loads: Vec::new(),
            runtime_load: ServerRuntimeLoad::default(),
            shard_states: Vec::new(),
        })
    }

    #[test]
    fn a_namespace_moves_with_its_nodes_to_an_empty_group() {
        let source = two_namespaces();
        assert_eq!(
            source.namespace_move_slice(move_request()).status.code,
            "not_muted"
        );
        assert!(source.set_meta_change_muted(true).status.ok);
        let slice = source.namespace_move_slice(move_request());
        assert!(slice.status.ok, "{:?}", slice.status);
        assert_eq!(slice.servers, vec![B.to_string(), SPARE.to_string()]);

        let target = SingleNodeMeta::default();
        assert!(target.install_snapshot(slice.snapshot.unwrap()).status.ok);
        assert!(target.is_meta_change_muted());
        assert_eq!(target.get(20).location.unwrap().server_addr, B);
        assert!(target.get(10).location.is_none());

        let released = source.release_namespaces(release_request(slice.servers.clone()));
        assert!(released.status.ok, "{:?}", released.status);
        assert!(source.get(20).location.is_none());
        assert_eq!(source.get(10).location.unwrap().server_addr, A);
        // Repeating it after a lost reply is not an error.
        assert!(source
            .release_namespaces(release_request(slice.servers))
            .status
            .ok);

        assert!(source.set_meta_change_muted(false).status.ok);
        assert!(target.set_meta_change_muted(false).status.ok);
        let moved = heartbeat(&source, B);
        assert_eq!(moved.status.code, MOVED_STATUS);
        assert_eq!(moved.status.message, "127.0.0.1:19001,127.0.0.1:19002");
        assert!(heartbeat(&source, A).status.ok);
        assert!(heartbeat(&target, B).status.ok);

        // A restarted node still pointed at the source is sent on, and neither
        // it nor its shard is taken back.
        let again = source.register_server(RegisterServerRequest {
            grpc_addr: None,
            registered_at_ms: 0,
            numa_nodes: Vec::new(),
            server_addr: B.to_string(),
            node_id: 2,
            location: "zone-a".to_string(),
            binary_version: "test".to_string(),
        });
        assert_eq!(again.status.code, MOVED_STATUS);
        let shard = source.register(RegisterShardRequest {
            registered_at_ms: 0,
            shard_id: 20,
            server_addr: B.to_string(),
        });
        assert_eq!(shard.status.code, MOVED_STATUS);
        assert!(source.get(20).location.is_none());
    }

    #[test]
    fn a_node_serving_both_sides_stops_the_move() {
        let meta = two_namespaces();
        assert!(meta
            .register(RegisterShardRequest {
                registered_at_ms: 0,
                shard_id: 20,
                server_addr: A.to_string(),
            })
            .status
            .ok);
        assert!(meta.set_meta_change_muted(true).status.ok);
        assert_eq!(
            meta.namespace_move_slice(move_request()).status.code,
            "server_shared"
        );
        assert_eq!(
            meta.release_namespaces(release_request(vec![A.to_string()]))
                .status
                .code,
            "server_shared"
        );
    }

    #[test]
    fn a_release_has_to_name_every_node_and_the_group_has_to_be_muted() {
        let meta = two_namespaces();
        let everyone = vec![B.to_string(), SPARE.to_string()];
        assert_eq!(
            meta.release_namespaces(release_request(everyone))
                .status
                .code,
            "not_muted"
        );
        assert!(meta.set_meta_change_muted(true).status.ok);
        assert_eq!(
            meta.release_namespaces(release_request(vec![SPARE.to_string()]))
                .status
                .code,
            "server_not_listed"
        );
        assert_eq!(meta.get(20).location.unwrap().server_addr, B);
    }

    #[test]
    fn a_release_survives_a_restart_from_a_snapshot() {
        let source = two_namespaces();
        assert!(source.set_meta_change_muted(true).status.ok);
        let servers = vec![B.to_string(), SPARE.to_string()];
        assert!(source.release_namespaces(release_request(servers)).status.ok);
        let restored = SingleNodeMeta::default();
        assert!(restored.install_snapshot(source.export_snapshot()).status.ok);
        assert_eq!(heartbeat(&restored, B).status.code, MOVED_STATUS);
    }
}
