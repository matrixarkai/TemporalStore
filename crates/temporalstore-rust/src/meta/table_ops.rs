// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! SingleNodeMeta table CRUD operations (add/delete/freeze/update_table), extracted from meta.rs.

use super::*;

fn permits_initial_provisioning(state: &MetaState, table: &TableMetaInfo) -> bool {
    table.state == MetaEntityState::Normal
        && !matches!(
            state.namespaces.get(&table.namespace),
            Some(MetaEntityState::Frozen | MetaEntityState::Dropped)
        )
}

impl SingleNodeMeta {
    pub(crate) fn can_reserve_initial_shard(&self, assignment: &crate::raft::InitialShardAssignment) -> bool {
        let eligible = self.initial_shard_table(assignment.shard_id).is_some_and(|table| {
            assignment.table_id == Some(table.table_id)
                && assignment.nodes.len() == table.replica_count as usize
        });
        if !eligible {
            return false;
        }
        let Some(unit) = self.initial_shard_placement_unit(assignment.shard_id) else {
            return true;
        };
        let state = self.inner.read().expect("meta lock poisoned");
        let Some(voters) = assignment.nodes.iter().map(|node| {
            state.servers.get(&node.addr)
                .filter(|server| server.node_id == node.node_id && server.state == MetaEntityState::Normal)
                .map(|server| Location::parse(&server.location))
        }).collect::<Option<Vec<_>>>() else {
            return false;
        };
        let preference = Location::parse(&unit.primary_preference);
        if !preference.is_empty() && !voters.iter().any(|voter| voter.belongs_to(&preference)) {
            return false;
        }
        let slots = unit.placement_set.iter().map(|location| {
            let pattern = Location::parse(location);
            voters.iter().enumerate()
                .filter_map(|(index, voter)| voter.belongs_to(&pattern).then_some(index))
                .collect()
        }).collect::<Vec<_>>();
        assign_placement_domains(&slots).is_some()
    }

    pub(crate) fn initial_shard_table(&self, shard_id: ShardId) -> Option<TableMetaInfo> {
        let state = self.inner.read().expect("meta lock poisoned");
        if state.shards.contains_key(&shard_id) {
            return None;
        }
        let group = crate::partition_id::PartitionId::from_raw(shard_id);
        if group.table_id() != 0 {
            for table in state.tables.values().filter(|table| {
                table.info.table_id == u64::from(group.table_id())
                    && permits_initial_provisioning(&state, &table.info)
            }) {
                if let Some(unit) = placement_unit_for_group(table, group) {
                    return Some(provisioning_info_for_unit(&table.info, unit));
                }
            }
        }
        topology_helpers::table_for_shard(&state, shard_id)
            .filter(|table| table.placement_units.is_none() && permits_initial_provisioning(&state, &table.info))
            .map(|table| table.info.clone())
    }

    pub(crate) fn initial_shard_placement_unit(&self, shard_id: ShardId) -> Option<PlacementUnit> {
        let group = crate::partition_id::PartitionId::from_raw(shard_id);
        if group.table_id() == 0 {
            return None;
        }
        let state = self.inner.read().expect("meta lock poisoned");
        let table = state.tables.values().find(|table| table.info.table_id == u64::from(group.table_id()))?;
        placement_unit_for_group(table, group).cloned()
    }

    pub(crate) fn initial_shard_candidates(
        &self,
        pending: &BTreeSet<ShardId>,
        after: Option<(u64, ShardId)>,
        limit: usize,
    ) -> Vec<(ShardId, TableMetaInfo)> {
        let state = self.inner.read().expect("meta lock poisoned");
        let mut candidates = Vec::new();
        if limit == 0 {
            return candidates;
        }
        let mut after = after;
        for table in state.tables.values() {
            let info = &table.info;
            let mut resume_at = 0;
            if let Some((table_id, shard_id)) = after {
                if info.table_id != table_id {
                    continue;
                }
                after = None;
                let Some(next) = shard_id.checked_add(1) else {
                    continue;
                };
                resume_at = next;
            }
            if !permits_initial_provisioning(&state, info) {
                continue;
            }
            if let Some(layout) = &table.placement_units {
                let first_set = u64::from(
                    crate::partition_id::PartitionId::from_raw(resume_at).partition_set_index()
                );
                for set in first_set..info.shard_count {
                    let Ok(groups) = layout.groups_for_partition_set(
                        info.table_id, set, u64::from(info.partition_version),
                    ) else { break };
                    for (group, unit) in groups.into_iter().zip(&layout.units) {
                        let id = group.id();
                        if id >= resume_at && !state.shards.contains_key(&id) && !pending.contains(&id) {
                            candidates.push((id, provisioning_info_for_unit(info, unit)));
                            if candidates.len() == limit {
                                return candidates;
                            }
                        }
                    }
                }
                continue;
            }
            let first = info.first_shard_id.max(1).max(resume_at);
            let Some(last_offset) = info.shard_count.checked_sub(1) else {
                continue;
            };
            let last = info.first_shard_id.saturating_add(last_offset);
            if first > last {
                continue;
            }
            // Advance through registered shards once per table instead of
            // looking up every ID in the tree during each provisioning round.
            let mut registered = state.shards.range(first..=last).map(|(&id, _)| id).peekable();
            for id in first..=last {
                if registered.next_if_eq(&id).is_some() || pending.contains(&id) {
                    continue;
                }
                if topology_helpers::table_for_shard(&state, id)
                    .is_some_and(|owner| owner.info.table_id == info.table_id)
                {
                    candidates.push((id, info.clone()));
                    if candidates.len() == limit {
                        return candidates;
                    }
                }
            }
        }
        candidates
    }

    pub fn add_table(&self, request: AddTableRequest) -> AckResponse {
        if let Some(status) = self.meta_change_refusal() {
            return AckResponse { status };
        }
        // A table lands inside a namespace, so a reserved namespace holds back
        // the tables that would be created in it too.
        if let Some(status) = self.admission_refusal(&MetaMutation::AddTable(request.clone())) {
            return AckResponse { status };
        }
        self.record_mutation(MetaMutation::AddTable(request.clone()));
        self.apply_add_table(request, None)
    }

    pub fn add_table_with_placement_units(
        &self,
        table: AddTableRequest,
        placement: TablePlacementUnits,
    ) -> AckResponse {
        if let Some(status) = self.meta_change_refusal() {
            return AckResponse { status };
        }
        let mutation = MetaMutation::AddTableWithPlacementUnits {
            table: table.clone(),
            placement: placement.clone(),
        };
        if let Some(status) = self.admission_refusal(&mutation) {
            return AckResponse { status };
        }
        self.record_mutation(mutation);
        self.apply_add_table(table, Some(placement))
    }

    pub(super) fn apply_add_table(
        &self,
        request: AddTableRequest,
        placement: Option<TablePlacementUnits>,
    ) -> AckResponse {
        if request.namespace.is_empty() || request.table_name.is_empty() {
            return AckResponse {
                status: Status::error("bad_request", "namespace and table_name are required"),
            };
        }
        if request.shard_count == 0 {
            return AckResponse {
                status: Status::error("bad_request", "shard_count must be > 0"),
            };
        }
        if let Err(err) = validate_serving_options(&request.serving_options) {
            return AckResponse {
                status: Status::error("bad_request", err),
            };
        }
        if let Some(layout) = &placement {
            let set_count = u32::try_from(request.shard_count)
                .ok()
                .and_then(|count| crate::partition_id::validate_partition_set_count(count).ok());
            if set_count.is_none() {
                return AckResponse { status: Status::error("bad_request", "invalid partition set count") };
            }
            if let Err(message) = placement_units::placement_unit_offsets(&layout.units) {
                return AckResponse { status: Status::error("bad_request", message) };
            }
        }
        let mut state = self.write_topology_state();
        self.counters.table_create_total.fetch_add(1, Ordering::Relaxed);
        // Creating a table into a namespace that is not serving would reopen
        // exactly the hole a namespace freeze exists to close.
        match state.namespaces.get(&request.namespace).copied() {
            Some(MetaEntityState::Frozen) => {
                return AckResponse {
                    status: Status::error("resource_frozen", "namespace is frozen"),
                };
            }
            Some(MetaEntityState::Dropped) => {
                return AckResponse {
                    status: Status::error("namespace_not_found", "namespace is dropped"),
                };
            }
            _ => {}
        }
        let key = table_key(&request.namespace, &request.table_name);
        if state.tables.contains_key(&key) {
            return AckResponse {
                status: Status::error("already_exists", "table already exists"),
            };
        }
        if cache_table_range_conflicts(
            &state,
            &key,
            request.first_shard_id,
            request.shard_count,
            request.serving_options.cache_class,
        ) {
            return AckResponse {
                status: Status::error(
                    "cache_shard_overlap",
                    "a cache table requires its own shard range",
                ),
            };
        }
        let table_id = state.next_table_id;
        if let Some(layout) = &placement {
            if let Err(message) = layout.groups_for_partition_set(table_id, 0, u64::from(request.partition_version)) {
                return AckResponse { status: Status::error("bad_request", message) };
            }
            let start = crate::partition_id::PartitionId::new(table_id, 0, 0, 0)
                .expect("validated table identifier").id();
            if state.shards.range(start..start + (1_u64 << 40)).next().is_some()
                || state.tables.values().any(|table| {
                    table.placement_units.is_none() && placement_units::overlaps_group_id_space(
                        table.info.first_shard_id, table.info.shard_count, table_id,
                    )
                })
            {
                return AckResponse { status: placement_unit_range_conflict() };
            }
        } else if conflicts_with_unit_groups(&state, request.first_shard_id, request.shard_count) {
            return AckResponse { status: placement_unit_range_conflict() };
        }
        state.namespaces.entry(request.namespace.clone()).or_insert(MetaEntityState::Normal);
        state.next_table_id += 1;
        let namespace = request.namespace.clone();
        let table_name = request.table_name.clone();
        let topology_version = record_topology_event(
            &mut state,
            "add_table",
            format!("table:{namespace}/{table_name}"),
            format!(
                "shards={},replicas={}",
                request.shard_count,
                request.replica_count.max(1)
            ),
        );
        let first_shard_id = request.first_shard_id;
        let info = TableMetaInfo {
            table_id,
            namespace: request.namespace,
            table_name: request.table_name,
            state: MetaEntityState::Normal,
            topology_version,
            first_shard_id,
            shard_count: request.shard_count,
            replica_count: request.replica_count.max(1),
            partition_version: request.partition_version,
            serving_options: request.serving_options,
        };
        state.note_table_range(&key, &info);
        state.tables.insert(key, TableRecord { info, placement_units: placement });
        AckResponse {
            status: Status::ok(),
        }
    }

    pub fn delete_table(&self, request: DeleteTableRequest) -> AckResponse {
        if let Some(status) = self.meta_change_refusal() {
            return AckResponse { status };
        }
        let at_ms = self.record_mutation(MetaMutation::DeleteTable(request.clone()));
        self.apply_delete_table(request, at_ms)
    }

    pub(super) fn apply_delete_table(
        &self,
        request: DeleteTableRequest,
        at_ms: u64,
    ) -> AckResponse {
        if request.namespace.is_empty() || request.table_name.is_empty() {
            return AckResponse {
                status: Status::error("bad_request", "namespace and table_name are required"),
            };
        }
        let mut state = self.write_topology_state();
        let key = table_key(&request.namespace, &request.table_name);
        let Some(current_state) = state.tables.get(&key).map(|table| table.info.state) else {
            return AckResponse {
                status: Status::error("table_not_found", "table not found"),
            };
        };
        if current_state == MetaEntityState::Dropped {
            return AckResponse {
                status: Status::error("table_not_found", "table already dropped"),
            };
        }
        let topology_version = record_topology_event(
            &mut state,
            "delete_table",
            format!("table:{}/{}", request.namespace, request.table_name),
            "state=dropped",
        );
        let table = state
            .tables
            .get_mut(&key)
            .expect("table exists after state check");
        table.info.state = MetaEntityState::Dropped;
        table.info.topology_version = topology_version;
        // Servers and proxies are dropped through `apply_set_*_state`, which
        // stamps for them. Tables have their own path, and without the stamp a
        // dropped table has no drop time -- so retention, which treats a missing
        // time as "predates this feature, leave alone", never collects one.
        stamp_dropped_since(
            &mut state,
            &dropped_key("table", &key),
            MetaEntityState::Dropped,
            at_ms,
        );
        AckResponse {
            status: Status::ok(),
        }
    }

    pub fn freeze_table(&self, request: DeleteTableRequest) -> AckResponse {
        if let Some(status) = self.meta_change_refusal() {
            return AckResponse { status };
        }
        let at_ms = self.record_mutation(MetaMutation::FreezeTable(request.clone()));
        self.apply_set_table_state(request, MetaEntityState::Frozen, at_ms)
    }

    pub fn unfreeze_table(&self, request: DeleteTableRequest) -> AckResponse {
        if let Some(status) = self.meta_change_refusal() {
            return AckResponse { status };
        }
        let at_ms = self.record_mutation(MetaMutation::UnfreezeTable(request.clone()));
        self.apply_set_table_state(request, MetaEntityState::Normal, at_ms)
    }

    pub fn update_table(&self, request: UpdateTableRequest) -> AckResponse {
        if let Some(status) = self.meta_change_refusal() {
            return AckResponse { status };
        }
        self.record_mutation(MetaMutation::UpdateTable(request.clone()));
        self.apply_update_table(request)
    }

    pub(super) fn apply_update_table(&self, request: UpdateTableRequest) -> AckResponse {
        if request.namespace.is_empty() || request.table_name.is_empty() {
            return AckResponse {
                status: Status::error("bad_request", "namespace and table_name are required"),
            };
        }
        if request.shard_count.is_none()
            && request.replica_count.is_none()
            && request.first_shard_id.is_none()
            && request.partition_version.is_none()
            && request.serving_options.is_none()
        {
            return AckResponse {
                status: Status::error("bad_request", "at least one table option is required"),
            };
        }

        let mut state = self.write_topology_state();
        let key = table_key(&request.namespace, &request.table_name);
        let Some(existing) = state.tables.get(&key).map(|table| table.info.clone()) else {
            return AckResponse {
                status: Status::error("table_not_found", "table not found"),
            };
        };
        if existing.state == MetaEntityState::Dropped {
            return AckResponse {
                status: Status::error("table_not_found", "table is dropped"),
            };
        }
        if existing.state == MetaEntityState::Frozen {
            return AckResponse {
                status: Status::error("resource_frozen", "table is frozen"),
            };
        }
        if matches!(request.shard_count, Some(0)) {
            return AckResponse {
                status: Status::error("bad_request", "shard_count must be > 0"),
            };
        }
        if let Some(shard_count) = request.shard_count {
            if shard_count < existing.shard_count {
                return AckResponse {
                    status: Status::error("bad_request", "shard_count cannot shrink"),
                };
            }
            // Bucket ranges are derived from shard_count on every read, so
            // raising it renumbers the whole key space -- and nothing rehashes.
            // The data for the buckets that moved is still on the old shard,
            // while the routing table now sends those keys to a shard that has
            // never seen them, so the reads come back as misses rather than as
            // errors. partition_version and first_shard_id are already pinned
            // after creation for the same reason; this is the third knob that
            // moves keys.
            //
            // Growth before anything registers is the legitimate case -- fixing
            // the shard count of a table that is not yet holding anything -- and
            // stays allowed.
            if shard_count != existing.shard_count && table_owns_registered_shards(&state, &existing)
            {
                return AckResponse {
                    status: Status::error(
                        "shards_registered",
                        "shard_count cannot change once the table's shards are registered: \
                         the key range of every existing shard would move, and \
                         nothing redistributes the data that moved with it",
                    ),
                };
            }
        }
        if let Some(partition_version) = request.partition_version {
            if partition_version != existing.partition_version {
                return AckResponse {
                    status: Status::error(
                        "bad_request",
                        "partition_version cannot change after table creation",
                    ),
                };
            }
        }
        if let Some(first_shard_id) = request.first_shard_id {
            if first_shard_id != existing.first_shard_id {
                return AckResponse {
                    status: Status::error(
                        "bad_request",
                        "first_shard_id cannot change after table creation",
                    ),
                };
            }
        }

        let new_shard_count = request.shard_count.unwrap_or(existing.shard_count);
        if state.tables.get(&key).is_some_and(|table| table.placement_units.is_none())
            && conflicts_with_unit_groups(&state, existing.first_shard_id, new_shard_count)
        {
            return AckResponse { status: placement_unit_range_conflict() };
        }
        let new_replica_count = request
            .replica_count
            .map(|replica_count| replica_count.max(1))
            .unwrap_or(existing.replica_count);
        if state.tables.get(&key).is_some_and(|table| table.placement_units.is_some())
            && (new_shard_count != existing.shard_count || new_replica_count != existing.replica_count)
        {
            return AckResponse {
                status: Status::error("bad_request", "legacy table update cannot change an explicit placement-unit layout"),
            };
        }
        let new_serving_options = request
            .serving_options
            .as_ref()
            .map(|patch| apply_serving_options_patch(existing.serving_options.clone(), patch))
            .unwrap_or_else(|| existing.serving_options.clone());
        if let Err(err) = validate_serving_options(&new_serving_options) {
            return AckResponse {
                status: Status::error("bad_request", err),
            };
        }
        if cache_table_range_conflicts(
            &state,
            &key,
            existing.first_shard_id,
            new_shard_count,
            new_serving_options.cache_class,
        ) {
            return AckResponse {
                status: Status::error(
                    "cache_shard_overlap",
                    "a cache table requires its own shard range",
                ),
            };
        }
        let changed = new_shard_count != existing.shard_count
            || new_replica_count != existing.replica_count
            || new_serving_options != existing.serving_options;
        if !changed {
            return AckResponse {
                status: Status::error("not_modified", "table options are unchanged"),
            };
        }
        let topology_version = record_topology_event(
            &mut state,
            "update_table",
            format!("table:{}/{}", request.namespace, request.table_name),
            format!("shards={new_shard_count},replicas={new_replica_count}"),
        );
        let table = state
            .tables
            .get_mut(&key)
            .expect("table exists after update validation");
        table.info.shard_count = new_shard_count;
        table.info.replica_count = new_replica_count;
        table.info.serving_options = new_serving_options;
        table.info.topology_version = topology_version;
        // A shard count that grew extends this table's range, and it can now
        // reach into one it did not reach before. Where the table starts is
        // pinned, so its index entry is unchanged -- but whether the ranges
        // overlap is not, and that is what decides who answers.
        let info = table.info.clone();
        state.note_table_range(&key, &info);
        AckResponse {
            status: Status::ok(),
        }
    }
}

fn placement_unit_range_conflict() -> Status {
    Status::error("shard_id_overlap", "shard range overlaps placement-unit group identifiers")
}

fn conflicts_with_unit_groups(state: &MetaState, first: ShardId, count: u64) -> bool {
    state.tables.values().any(|table| {
        table.placement_units.is_some()
            && placement_units::overlaps_group_id_space(first, count, table.info.table_id)
    })
}

fn provisioning_info_for_unit(info: &TableMetaInfo, unit: &PlacementUnit) -> TableMetaInfo {
    let mut info = info.clone();
    info.replica_count = u64::from(unit.partition_count);
    info.serving_options.preferred_location.clone_from(&unit.primary_preference);
    info
}

pub(super) fn placement_unit_for_group(
    table: &TableRecord,
    group: crate::partition_id::PartitionId,
) -> Option<&PlacementUnit> {
    let layout = table.placement_units.as_ref()?;
    let set = u64::from(group.partition_set_index());
    if set >= table.info.shard_count {
        return None;
    }
    let groups = layout.groups_for_partition_set(
        table.info.table_id, set, u64::from(table.info.partition_version),
    ).ok()?;
    let ordinal = groups.iter().position(|candidate| *candidate == group)?;
    layout.units.get(ordinal)
}

/// A cache shard can lose keys during reclamation, so it must belong to one table.
fn cache_table_range_conflicts(
    state: &MetaState,
    key: &str,
    first: ShardId,
    count: u64,
    cache_class: bool,
) -> bool {
    let end = first.saturating_add(count);
    let conflicts = |(other_key, table): (&String, &TableRecord)| {
        let other = &table.info;
        other_key != key
            && (cache_class || other.serving_options.cache_class)
            && other.first_shard_id < end
            && first < other.first_shard_id.saturating_add(other.shard_count)
    };
    if state.table_ranges_overlap {
        return state.tables.iter().any(conflicts);
    }
    state
        .table_starts
        .range(..first)
        .next_back()
        .into_iter()
        .chain(state.table_starts.range(first..end))
        .filter_map(|(_, other_key)| Some((other_key, state.tables.get(other_key)?)))
        .any(conflicts)
}

/// Whether any of a table's shards has been registered to a server, which is
/// the metaserver's evidence that the table is holding data.
fn table_owns_registered_shards(state: &MetaState, table: &TableMetaInfo) -> bool {
    (0..table.shard_count).any(|offset| {
        table_shard_id(table, offset)
            .map(|shard_id| state.shards.contains_key(&shard_id))
            .unwrap_or(false)
    })
}
