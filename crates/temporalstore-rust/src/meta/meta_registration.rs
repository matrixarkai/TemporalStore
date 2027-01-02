// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! SingleNodeMeta server/proxy/namespace registration + heartbeat, extracted from meta.rs.

use super::*;

fn raft_reports(states: &[ServerShardServingState])
    -> impl Iterator<Item = (ShardId, u64, &str, bool, bool, DataRaftShardRole)> + '_
{
    states.iter().filter_map(|shard| Some((
        shard.shard_id, shard.load_version, shard.table_name.as_str(),
        shard.loaded, shard.readonly, shard.raft_role?,
    )))
}

pub(super) fn update_data_raft_reporters(
    state: &mut MetaState,
    addr: &str,
    previous: &[ShardId],
    current: &[ShardId],
) {
    for shard_id in previous {
        if let Some(servers) = state.data_raft_reporters.get_mut(shard_id) {
            servers.remove(addr);
            if servers.is_empty() {
                state.data_raft_reporters.remove(shard_id);
            }
        }
    }
    let reported_tables = state.servers.get(addr).into_iter()
        .flat_map(|server| raft_reports(&server.shard_states))
        .map(|(shard_id, _, table_name, _, _, _)| (shard_id, table_name))
        .collect::<BTreeMap<_, _>>();
    for &shard_id in current {
        let table_id = table_for_shard(state, shard_id).filter(|table| {
            reported_tables.get(&shard_id).is_some_and(|name| {
                name.is_empty() || *name == table.info.table_name
            })
        }).map(|table| table.info.table_id);
        if let Some(table_id) = table_id {
            state.data_raft_shards.insert(shard_id, table_id);
        }
        state.data_raft_reporters.entry(shard_id).or_default().insert(addr.to_string());
    }
    let version = record_topology_event(state, "data_raft_role", format!("server:{addr}"), "");
    for &shard_id in previous.iter().chain(current) {
        let key = table_for_shard(state, shard_id)
            .map(|table| table_key(&table.info.namespace, &table.info.table_name));
        if let Some(table) = key.and_then(|key| state.tables.get_mut(&key)) {
            table.info.topology_version = version;
        }
    }
}

impl SingleNodeMeta {
    pub fn register_server(&self, mut request: RegisterServerRequest) -> AckResponse {
        if let Some(status) = self.meta_change_refusal() {
            return AckResponse { status };
        }
        request.registered_at_ms = now_ms();
        self.record_mutation(MetaMutation::RegisterServer(request.clone()));
        self.apply_register_server(request)
    }

    pub(super) fn apply_register_server(&self, request: RegisterServerRequest) -> AckResponse {
        let mut state = self.write_topology_state();
        self.counters.server_register_total.fetch_add(1, Ordering::Relaxed);
        if let Some(endpoints) = state.moved_servers.get(&request.server_addr) {
            return AckResponse {
                status: Status::error(MOVED_STATUS, endpoints.clone()),
            };
        }
        if let Some(existing) = state.servers.get(&request.server_addr) {
            let now = now_ms();
            if existing.state == MetaEntityState::Frozen && existing.freeze_cooldown_until_ms > now
            {
                return AckResponse {
                    status: Status::error("resource_frozen", "server is in freeze cooldown"),
                };
            }
            // A conviction the convicted node can undo by asking is not a
            // conviction. The freeze cooldown alone does not cover this: it
            // defaults to zero, so re-registering immediately returns the server
            // to Normal and the failure detector's decision is erased by the
            // very node it was about. An operator unfreeze is the way back.
            if existing.state == MetaEntityState::Frozen
                && existing.freeze_reason.is_conviction()
                && self.forbid_self_clearing_conviction
            {
                return AckResponse {
                    status: Status::error(
                        "conviction_requires_unfreeze",
                        format!(
                            "server was frozen by the metaserver ({}); an operator must unfreeze it",
                            existing.freeze_reason.as_str()
                        ),
                    ),
                };
            }
        }
        let now = now_ms();
        // Kept from the first registration: a node that restarted and
        // registered again has not newly joined the cluster.
        let registered_at_ms = state
            .servers
            .get(&request.server_addr)
            .map(|server| server.registered_at_ms)
            .filter(|first| *first != 0)
            .unwrap_or(request.registered_at_ms);
        let placement_changed = state.servers.get(&request.server_addr).is_none_or(|server| {
            server.state != MetaEntityState::Normal
                || server.reboot_detected
                || server.node_id != request.node_id
                || server.grpc_addr != request.grpc_addr
                || server.location != request.location
        });
        let server_addr = request.server_addr.clone();
        let previous_raft_shards = state.servers.get(&server_addr)
            .map(|server| raft_reports(&server.shard_states).map(|report| report.0).collect::<Vec<_>>())
            .unwrap_or_default();
        state.servers.insert(
            server_addr.clone(),
            ServerMetaInfo {
                reported_record_count: 0,
                reported_storage_bytes: 0,
                load_key_count: 0,
                load_memory_bytes: 0,
                worst_shard_state_penalty: 0,
                freeze_reason: FreezeReason::Unspecified,
                server_addr: request.server_addr,
                grpc_addr: request.grpc_addr,
                node_id: request.node_id,
                location: request.location,
                // Re-declared on every registration rather than merged: a
                // machine that came back with different hardware is describing
                // itself now, not amending what it said before.
                numa_nodes: request.numa_nodes,
                state: MetaEntityState::Normal,
                last_heartbeat_ms: now,
                frozen_since_ms: 0,
                freeze_cooldown_until_ms: 0,
                boot_time_ms: 0,
                // Registration is the server declaring a fresh identity, so any
                // previous reboot verdict is cleared and the anchor is re-taken
                // from its next heartbeat.
                reported_boot_time_ms: 0,
                reboot_detected: false,
                reports_shard_states: false,
                binary_version: request.binary_version,
                shard_loads: Vec::new(),
                shard_stat_loads: Vec::new(),
                runtime_load: ServerRuntimeLoad::default(),
                shard_states: Vec::new(),
                registered_at_ms,
            },
        );
        // Coming back clears the drop clock. Without this the tombstone
        // outlives the drop it recorded: `stamp_dropped_since` keeps the first
        // time it is given, deliberately, so that re-dropping an already
        // dropped resource cannot restart the clock -- and a resource dropped,
        // revived, and dropped again months later would inherit the original
        // time and be collected on the next round with no grace at all.
        stamp_dropped_since(
            &mut state,
            &dropped_key("server", &server_addr),
            MetaEntityState::Normal,
            now,
        );
        record_topology_event(
            &mut state,
            "register_server",
            format!("server:{server_addr}"),
            "state=normal",
        );
        if !previous_raft_shards.is_empty() {
            update_data_raft_reporters(&mut state, &server_addr, &previous_raft_shards, &[]);
        }
        if placement_changed {
            let topology_version = state.topology_version;
            state.last_server_placement_change = topology_version;
            for table in state.tables.values_mut() {
                table.info.topology_version = topology_version;
            }
        }
        AckResponse {
            status: Status::ok(),
        }
    }

    /// Relabel a registered server's location in place.
    ///
    /// Until now `location` could only be set at registration, so correcting a
    /// mislabelled node meant making it re-register -- which resets its
    /// heartbeat timestamp, its reported shard states, its runtime load and its
    /// freeze bookkeeping, and is refused outright while the node is in freeze
    /// cooldown. That is a disruptive way to fix a label, and it needs the
    /// datanode's cooperation, so an operator could not do it at all.
    ///
    /// The label is not cosmetic: since locations became hierarchical they drive
    /// replica spread and table pinning, so a wrong one actively degrades
    /// placement. This changes the label and nothing else, and bumps the
    /// topology version so clients pick up the placement that follows from it.
    pub fn update_server(&self, request: UpdateServerRequest) -> AckResponse {
        if let Some(status) = self.meta_change_refusal() {
            return AckResponse { status };
        }
        self.record_mutation(MetaMutation::UpdateServer(request.clone()));
        self.apply_update_server(request)
    }

    pub(super) fn apply_update_server(&self, request: UpdateServerRequest) -> AckResponse {
        let mut state = self.write_topology_state();
        let Some(server) = state.servers.get(&request.server_addr) else {
            return AckResponse {
                status: Status::error("server_not_found", "server not found"),
            };
        };
        // Matches the reference: a server that is not serving is not relabelled.
        // Its placement is not being consulted anyway, and an operator who wants
        // to relabel a frozen node can unfreeze it first.
        if server.state != MetaEntityState::Normal {
            return AckResponse {
                status: Status::error(
                    "resource_frozen",
                    "only a serving server can be relabelled",
                ),
            };
        }
        if server.location == request.location {
            return AckResponse {
                status: Status::error("not_modified", "server location is unchanged"),
            };
        }

        let previous = server.location.clone();
        state
            .servers
            .get_mut(&request.server_addr)
            .expect("server exists after validation")
            .location = request.location.clone();
        // Placement is derived from location on every topology read, so bumping
        // the version is what makes the new label take effect for clients.
        record_topology_event(
            &mut state,
            "update_server",
            format!("server:{}", request.server_addr),
            format!("location={},previous_location={previous}", request.location),
        );
        AckResponse {
            status: Status::ok(),
        }
    }

    pub fn server_heartbeat(&self, request: ServerHeartbeatRequest) -> ServerHeartbeatResponse {
        self.apply_server_route_heartbeat(request, now_ms())
    }

    pub(crate) fn server_heartbeat_if_route_unchanged(
        &self,
        request: ServerHeartbeatRequest,
    ) -> Result<ServerHeartbeatResponse, ServerHeartbeatRequest> {
        self.apply_server_heartbeat(request, false, now_ms())
    }

    pub(super) fn apply_server_route_heartbeat(
        &self,
        request: ServerHeartbeatRequest,
        at_ms: u64,
    ) -> ServerHeartbeatResponse {
        self.apply_server_heartbeat(request, true, at_ms).expect("route changes allowed")
    }

    fn apply_server_heartbeat(
        &self,
        mut request: ServerHeartbeatRequest,
        allow_route_changes: bool,
        at_ms: u64,
    ) -> Result<ServerHeartbeatResponse, ServerHeartbeatRequest> {
        // Folded before the lock is taken. These are summaries of the lists the
        // request carries, and they used to be computed inside the critical
        // section -- so every topology read waited behind a walk of one
        // datanode's entire shard list, five times over. A datanode reporting
        // 10k shards held the global write lock for tens of microseconds per
        // heartbeat doing arithmetic that needed nothing from the state.
        let load_key_count: u64 = request.shard_loads.iter().map(|load| load.key_count).sum();
        let load_memory_bytes: u64 = request
            .shard_loads
            .iter()
            .map(|load| load.memory_bytes)
            .sum();
        let reported_record_count: u64 = request
            .shard_states
            .iter()
            .map(|reported| reported.total_records as u64)
            .sum();
        let reported_storage_bytes: u64 = request
            .shard_states
            .iter()
            .map(|reported| reported.storage_bytes as u64)
            .sum();
        let worst_shard_state_penalty = request
            .shard_states
            .iter()
            .map(|state| placement_shard_state_penalty(&state.serving_state))
            .max()
            .unwrap_or_default();
        let mut state = self.inner.write().expect("meta lock poisoned");
        self.counters.server_heartbeat_total.fetch_add(1, Ordering::Relaxed);
        let topology_version = state.topology_version;
        if let Some(endpoints) = state.moved_servers.get(&request.server_addr) {
            return Ok(ServerHeartbeatResponse {
                status: Status::error(MOVED_STATUS, endpoints.clone()),
                forbid_auto_register: true,
                topology_version,
                server_state: "moved".to_string(),
                cache_budgets: Vec::new(),
            });
        }
        let Some(server) = state.servers.get_mut(&request.server_addr) else {
            return Ok(ServerHeartbeatResponse {
                status: Status::error("not_found", "server not found"),
                forbid_auto_register: false,
                topology_version,
                server_state: "unknown".to_string(),
                cache_budgets: Vec::new(),
            });
        };
        if server.state == MetaEntityState::Frozen {
            return Ok(ServerHeartbeatResponse {
                status: Status::error("resource_frozen", "server frozen"),
                forbid_auto_register: true,
                topology_version,
                server_state: MetaEntityState::Frozen.as_str().to_string(),
                cache_budgets: Vec::new(),
            });
        }
        let raft_reports_changed =
            !raft_reports(&server.shard_states).eq(raft_reports(&request.shard_states));
        if !allow_route_changes
            && (raft_reports_changed
                || (request.boot_time_ms != 0
                    && request.boot_time_ms != server.reported_boot_time_ms
                    && !server.reboot_detected))
        {
            return Err(request);
        }
        server.last_heartbeat_ms = server.last_heartbeat_ms.max(at_ms);
        // Reboot detection. The metaserver anchors on the first non-zero boot
        // time a registered server reports; a later heartbeat claiming a
        // different one means the process restarted in place. That matters even
        // though the heartbeats never stopped: a restarted datanode has dropped
        // every shard the metaserver still believes it is serving, so routing to
        // it returns misses until it reloads. Without this the restart is
        // invisible - the old code simply overwrote boot_time_ms.
        //
        // The verdict is sticky. It clears when the server registers again,
        // which is how a datanode announces it is ready to be trusted.
        let rebooted = if server.reported_boot_time_ms == 0 {
            server.reported_boot_time_ms = request.boot_time_ms;
            false
        } else {
            request.boot_time_ms != 0
                && request.boot_time_ms != server.reported_boot_time_ms
                && !server.reboot_detected
        };
        if rebooted {
            server.reboot_detected = true;
        }
        server.boot_time_ms = request.boot_time_ms;
        if !request.binary_version.is_empty() {
            server.binary_version = request.binary_version;
        }
        server.shard_loads = request.shard_loads;
        server.shard_stat_loads = request.shard_stat_loads;
        let previous_load = &server.runtime_load;
        let next_load = &request.runtime_load;
        // Compare the load fields that affect placement. Telemetry counters
        // can advance on every heartbeat without changing the published routes.
        let load_changed = previous_load.degraded_reasons.is_empty()
            != next_load.degraded_reasons.is_empty()
            || previous_load.queue_depth != next_load.queue_depth
            || previous_load.background_queue_depth != next_load.background_queue_depth
            || previous_load.running_shard_count != next_load.running_shard_count
            || previous_load.dirty_object_count != next_load.dirty_object_count
            || previous_load.dirty_shard_count != next_load.dirty_shard_count
            || server.load_key_count != load_key_count
            || server.load_memory_bytes != load_memory_bytes
            || server.worst_shard_state_penalty != worst_shard_state_penalty;
        server.runtime_load = request.runtime_load;
        // Sticky: once a server has been seen reporting shard states, a later
        // empty report is real information (it dropped everything) rather than
        // an old build that never sends them.
        server.reports_shard_states =
            server.reports_shard_states || !request.shard_states.is_empty();
        // An unchanged report cannot supersede any previously recorded role.
        if raft_reports_changed && !server.reboot_detected {
            for incoming in &mut request.shard_states {
                let Some(role) = incoming.raft_role else { continue };
                let newer = server.shard_states.iter().find(|previous| {
                    previous.shard_id == incoming.shard_id
                        && previous.table_name == incoming.table_name
                        && previous.raft_role.is_some_and(|old| {
                            (previous.load_version, old.term) > (incoming.load_version, role.term)
                        })
                });
                if let Some(previous) = newer {
                    incoming.raft_role = previous.raft_role;
                    incoming.load_version = previous.load_version;
                    incoming.loaded = previous.loaded;
                    incoming.readonly = previous.readonly;
                }
            }
        }
        let changed_raft_reports = if raft_reports_changed
            && !raft_reports(&server.shard_states).eq(raft_reports(&request.shard_states))
        {
            Some((
                raft_reports(&server.shard_states).map(|report| report.0).collect::<Vec<_>>(),
                raft_reports(&request.shard_states).map(|report| report.0).collect::<Vec<_>>(),
            ))
        } else {
            None
        };
        if load_changed || rebooted || server.shard_states != request.shard_states {
            self.invalidate_topology_cache();
        }
        server.shard_states = request.shard_states;
        // Summarised so the read path does not have to walk the lists. Folded
        // above, before the lock, over the same values these fields now hold.
        server.load_key_count = load_key_count;
        server.load_memory_bytes = load_memory_bytes;
        server.reported_record_count = reported_record_count;
        server.reported_storage_bytes = reported_storage_bytes;
        server.worst_shard_state_penalty = worst_shard_state_penalty;
        let server_state = server.state.as_str().to_string();
        let anchored = server.reported_boot_time_ms;
        if rebooted {
            record_topology_event(
                &mut state,
                "server_reboot_detected",
                format!("server:{}", request.server_addr),
                format!(
                    "anchored_boot_time_ms={anchored},reported_boot_time_ms={}",
                    request.boot_time_ms
                ),
            );
        }
        if let Some((previous, current)) = changed_raft_reports {
            update_data_raft_reporters(&mut state, &request.server_addr, &previous, &current);
        }
        Ok(ServerHeartbeatResponse {
            status: Status::ok(),
            forbid_auto_register: false,
            topology_version: state.topology_version,
            server_state,
            cache_budgets: super::partitioning::cache_budgets_for_server(
                &state,
                &request.server_addr,
            ),
        })
    }

    pub(crate) fn server_route_heartbeat_response(&self, addr: &str, status: Status) -> ServerHeartbeatResponse {
        let state = self.inner.read().expect("meta lock poisoned");
        let server_state = state.servers.get(addr)
            .map_or("unknown", |server| server.state.as_str())
            .to_string();
        let cache_budgets = if status.ok {
            super::partitioning::cache_budgets_for_server(&state, addr)
        } else {
            Vec::new()
        };
        ServerHeartbeatResponse {
            forbid_auto_register: !status.ok && status.code != "not_found",
            status,
            topology_version: state.topology_version,
            server_state,
            cache_budgets,
        }
    }

    pub fn register_proxy(&self, mut request: RegisterProxyRequest) -> AckResponse {
        if let Some(status) = self.meta_change_refusal() {
            return AckResponse { status };
        }
        request.registered_at_ms = now_ms();
        self.record_mutation(MetaMutation::RegisterProxy(request.clone()));
        self.apply_register_proxy(request)
    }

    pub(super) fn apply_register_proxy(&self, request: RegisterProxyRequest) -> AckResponse {
        let mut state = self.inner.write().expect("meta lock poisoned");
        self.counters.proxy_register_total.fetch_add(1, Ordering::Relaxed);
        let proxy_addr = request.proxy_addr.clone();
        let registered_at_ms = state
            .proxies
            .get(&request.proxy_addr)
            .map(|proxy| proxy.registered_at_ms)
            .filter(|first| *first != 0)
            .unwrap_or(request.registered_at_ms);
        // Which group this proxy belongs to, kept for the reason the join time
        // above is kept: registering again is a proxy saying it is here, not an
        // operator saying to forget where it belongs. The group decides which
        // namespace it serves, and the loop that could reassign it is off
        // unless asked for -- so clearing it here left a restarted proxy
        // unattached with nothing to put it back.
        let group = state
            .proxies
            .get(&request.proxy_addr)
            .map(|proxy| proxy.group.clone())
            .unwrap_or_default();
        if let Some(existing) = state.proxies.get(&request.proxy_addr) {
            let now = now_ms();
            if existing.state == MetaEntityState::Frozen && existing.freeze_cooldown_until_ms > now
            {
                return AckResponse {
                    status: Status::error("resource_frozen", "proxy is in freeze cooldown"),
                };
            }
            if existing.state == MetaEntityState::Frozen
                && existing.freeze_reason.is_conviction()
                && self.forbid_self_clearing_conviction
            {
                return AckResponse {
                    status: Status::error(
                        "conviction_requires_unfreeze",
                        format!(
                            "proxy was frozen by the metaserver ({}); an operator must unfreeze it",
                            existing.freeze_reason.as_str()
                        ),
                    ),
                };
            }
        }
        state.proxies.insert(
            request.proxy_addr.clone(),
            ProxyMetaInfo {
                heartbeats_total: 0,
                freeze_reason: FreezeReason::Unspecified,
                group,
                proxy_addr: request.proxy_addr,
                namespace: request.namespace,
                location: request.location,
                state: MetaEntityState::Normal,
                config_version: request.config_version,
                last_heartbeat_ms: now_ms(),
                frozen_since_ms: 0,
                freeze_cooldown_until_ms: 0,
                binary_version: request.binary_version,
                boot_time_ms: 0,
                restart_count: 0,
                registered_at_ms,
            },
        );
        // Coming back clears the drop clock. Without this the tombstone
        // outlives the drop it recorded: `stamp_dropped_since` keeps the first
        // time it is given, deliberately, so that re-dropping an already
        // dropped resource cannot restart the clock -- and a resource dropped,
        // revived, and dropped again months later would inherit the original
        // time and be collected on the next round with no grace at all.
        stamp_dropped_since(
            &mut state,
            &dropped_key("proxy", &proxy_addr),
            MetaEntityState::Normal,
            now_ms(),
        );
        record_topology_event(
            &mut state,
            "register_proxy",
            format!("proxy:{proxy_addr}"),
            "state=normal",
        );
        AckResponse {
            status: Status::ok(),
        }
    }

    pub fn proxy_heartbeat(&self, request: ProxyHeartbeatRequest) -> ProxyHeartbeatResponse {
        let mut state = self.inner.write().expect("meta lock poisoned");
        self.counters.proxy_heartbeat_total.fetch_add(1, Ordering::Relaxed);
        let Some(proxy) = state.proxies.get_mut(&request.proxy_addr) else {
            return ProxyHeartbeatResponse {
                status: Status::error("not_found", "proxy not found"),
                config_changed: false,
                namespace: String::new(),
                config_version: 0,
                serving_mode: String::new(),
                drop_percent: None,
            };
        };
        if proxy.state == MetaEntityState::Frozen {
            return ProxyHeartbeatResponse {
                status: Status::error("resource_frozen", "proxy frozen"),
                config_changed: true,
                namespace: proxy.namespace.clone(),
                config_version: proxy.config_version,
                serving_mode: proxy_serving_mode_for_state(proxy.state).to_string(),
                drop_percent: None,
            };
        }
        proxy.last_heartbeat_ms = now_ms();
        proxy.heartbeats_total = proxy.heartbeats_total.saturating_add(1);
        // A changed boot time on an address we already know means the proxy restarted
        // in place. Heartbeats never stopped, so this is the only signal that its route
        // cache and config were reset underneath us.
        if request.boot_time_ms != 0 {
            if proxy.boot_time_ms != 0 && proxy.boot_time_ms != request.boot_time_ms {
                proxy.restart_count = proxy.restart_count.saturating_add(1);
            }
            proxy.boot_time_ms = request.boot_time_ms;
        }
        if !request.binary_version.is_empty() {
            proxy.binary_version = request.binary_version;
        }
        let serving_mode = proxy_serving_mode_for_state(proxy.state).to_string();
        let proxy_addr = proxy.proxy_addr.clone();
        let fallback_namespace = proxy.namespace.clone();
        let fallback_version = proxy.config_version;
        let stale_state = proxy.state != MetaEntityState::Normal;
        // The attached group is the authority on what this proxy serves, so the
        // heartbeat is where a reassignment -- or a release back to idle --
        // reaches the proxy.
        let served = Self::proxy_group_config(
            &state,
            &proxy_addr,
            &request.namespace,
            request.config_version,
        );
        let (group_changed, namespace, config_version) =
            (served.changed, served.namespace, served.config_version);
        let attached = state
            .proxies
            .get(&proxy_addr)
            .map(|proxy| !proxy.group.is_empty())
            .unwrap_or(false);
        let (namespace, config_version) = if attached {
            (namespace, config_version)
        } else {
            // No group: fall back to whatever the proxy was configured with, so
            // a deployment that does not use groups behaves exactly as before.
            (fallback_namespace.clone(), fallback_version)
        };
        let config_changed = if attached {
            group_changed
        } else {
            fallback_namespace != request.namespace
                || fallback_version > request.config_version
                || stale_state
        };
        ProxyHeartbeatResponse {
            status: Status::ok(),
            config_changed,
            namespace,
            config_version,
            serving_mode,
            // What the group asks its proxies to shed, and nothing at all when this proxy
            // belongs to no group.
            //
            // The unattached branch used to send 0, which is not the same statement: the
            // proxy applied it, so a proxy configured to shed through its own /config had
            // that wiped by every heartbeat. A deployment that uses no groups is entirely
            // unattached proxies, and namespace and config_version two branches above
            // already fall back to local configuration for exactly that case -- this now
            // says the same thing the same way.
            drop_percent: if attached {
                Some(served.drop_percent)
            } else {
                None
            },
        }
    }

    pub fn add_namespace(&self, request: AddNamespaceRequest) -> AckResponse {
        if let Some(status) = self.meta_change_refusal() {
            return AckResponse { status };
        }
        if let Some(status) =
            self.admission_refusal(&MetaMutation::AddNamespace(request.clone()))
        {
            return AckResponse { status };
        }
        self.record_mutation(MetaMutation::AddNamespace(request.clone()));
        self.apply_add_namespace(request)
    }

    pub(super) fn apply_add_namespace(&self, request: AddNamespaceRequest) -> AckResponse {
        let mut state = self.write_topology_state();
        self.counters.namespace_create_total.fetch_add(1, Ordering::Relaxed);
        let namespace = request.namespace;
        let created = !state.namespaces.contains_key(&namespace);
        state
            .namespaces
            .entry(namespace.clone())
            .or_insert(MetaEntityState::Normal);
        if created {
            record_topology_event(
                &mut state,
                "add_namespace",
                format!("namespace:{namespace}"),
                "state=normal",
            );
        }
        AckResponse {
            status: Status::ok(),
        }
    }

    /// Stop serving everything in a namespace.
    ///
    /// The blast radius an operator reaches for is usually a tenant, not one
    /// table: freezing a namespace table by table takes as many calls as there
    /// are tables, and races with any table created meanwhile.
    pub fn freeze_namespace(&self, request: AddNamespaceRequest) -> AckResponse {
        self.set_namespace_state(request, MetaEntityState::Frozen)
    }

    /// Return a namespace to service. Also revives a dropped one, which is what
    /// makes dropping recoverable up until retention forgets it.
    pub fn unfreeze_namespace(&self, request: AddNamespaceRequest) -> AckResponse {
        self.set_namespace_state(request, MetaEntityState::Normal)
    }

    /// Tombstone a namespace. Refused while it still holds a table that is not
    /// itself dropped, so dropping a namespace cannot strand one.
    pub fn drop_namespace(&self, request: AddNamespaceRequest) -> AckResponse {
        self.set_namespace_state(request, MetaEntityState::Dropped)
    }

    fn set_namespace_state(
        &self,
        request: AddNamespaceRequest,
        next: MetaEntityState,
    ) -> AckResponse {
        if let Some(status) = self.meta_change_refusal() {
            return AckResponse { status };
        }
        // One write lock across the check, the record and the apply.
        //
        // These checks used to run under a read lock that was released before
        // the change was applied. A table created in that window was stranded:
        // the namespace reached Dropped with a live table still inside it,
        // which is exactly what the emptiness check exists to prevent. The
        // metaserver serves each connection on its own thread, so `drop` and
        // `add_table` arriving together is ordinary traffic, not a corner.
        //
        // Holding the lock across `record_mutation` means one fsync with
        // readers blocked. That is affordable here and nowhere else: the only
        // callers are freeze, unfreeze and drop of a namespace -- operator
        // actions, never a background loop and never per-request.
        let mut state = self.write_topology_state();
        let Some(current) = state.namespaces.get(&request.namespace).copied() else {
            return AckResponse {
                status: Status::error("namespace_not_found", "namespace not found"),
            };
        };
        if current == next {
            return AckResponse {
                status: Status::error("not_modified", "namespace state is unchanged"),
            };
        }
        // The judgement the propose path also applies, read off the state this
        // thread already holds. The `&self` form takes its own read lock and
        // would deadlock under the write lock held here.
        if let Some(status) = Self::admission_refusal_in(
            &state,
            &MetaMutation::SetNamespaceState(request.clone(), next),
        ) {
            return AckResponse { status };
        }
        // Recorded before the state moves, so a crash between the two replays
        // the change rather than losing it. `record_mutation` does not touch
        // `self.inner`, so holding the lock here cannot deadlock. It answers
        // with the time it recorded, and the drop clock is stamped from that
        // rather than from the clock here, so replay stamps the same instant.
        let at_ms = self.record_mutation(MetaMutation::SetNamespaceState(request.clone(), next));
        Self::apply_namespace_state_locked(&mut state, &request, next, at_ms)
    }

    pub(crate) fn apply_set_namespace_state(
        &self,
        request: AddNamespaceRequest,
        next: MetaEntityState,
        at_ms: u64,
    ) -> AckResponse {
        let mut state = self.write_topology_state();
        Self::apply_namespace_state_locked(&mut state, &request, next, at_ms)
    }

    /// The state change itself, for a caller that already holds the write lock.
    ///
    /// Split out so the guarded path can check and apply without letting go in
    /// between, while replay keeps entering through
    /// [`Self::apply_set_namespace_state`] and reapplying unconditionally.
    fn apply_namespace_state_locked(
        state: &mut MetaState,
        request: &AddNamespaceRequest,
        next: MetaEntityState,
        at_ms: u64,
    ) -> AckResponse {
        let Some(current) = state.namespaces.get_mut(&request.namespace) else {
            return AckResponse {
                status: Status::error("namespace_not_found", "namespace not found"),
            };
        };
        *current = next;
        stamp_dropped_since(
            state,
            &dropped_key("namespace", &request.namespace),
            next,
            at_ms,
        );
        // Topology is derived on read, so the version bump is what makes clients
        // notice that a namespace stopped, or resumed, serving.
        record_topology_event(
            state,
            "namespace_state",
            format!("namespace:{}", request.namespace),
            format!("state={}", next.as_str()),
        );
        AckResponse {
            status: Status::ok(),
        }
    }

}
