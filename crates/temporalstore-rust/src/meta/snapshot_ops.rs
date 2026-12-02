// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! SingleNodeMeta snapshot export/install/save/load, extracted from meta.rs.

use super::*;

#[cfg(test)]
mod placement_snapshot_tests {
    use super::*;
    use prost::Message;

    #[test]
    fn table_placement_units_survive_wire_snapshot_restore() {
        let meta = SingleNodeMeta::default();
        let table = AddTableRequest {
            namespace: "test".into(),
            table_name: "units".into(),
            first_shard_id: 1,
            shard_count: 8,
            replica_count: 3,
            partition_version: 0,
            serving_options: TableServingOptions::default(),
        };
        let response = meta.add_table(table.clone());
        assert!(response.status.ok, "{:?}", response.status);
        let legacy = meta.export_snapshot();
        let legacy_json = serde_json::to_value(&legacy).unwrap();
        assert!(legacy_json.get("table_placement_units").is_none());
        let legacy: MetaSnapshot = serde_json::from_value(legacy_json).unwrap();
        assert!(SingleNodeMeta::default().install_snapshot(legacy.clone()).status.ok);

        let placement = TablePlacementUnits {
            units: ["east", "west"].map(|location| PlacementUnit {
                partition_count: 3,
                placement_set: vec![location.into(); 3],
                storage_pool_uri: "file:///data".into(),
                primary_preference: location.into(),
            }).to_vec(),
        };
        let leader = SingleNodeMeta::default();
        let invalid = MetaMutation::AddTableWithPlacementUnits {
            table: table.clone(),
            placement: TablePlacementUnits { units: Vec::new() },
        };
        assert_eq!(leader.apply_mutation_at(invalid, 1).code, "bad_request");
        assert!(leader.export_snapshot().tables.is_empty());

        let mutation = MetaMutation::AddTableWithPlacementUnits { table, placement: placement.clone() };
        let replayed = serde_json::from_slice(&serde_json::to_vec(&mutation).unwrap()).unwrap();
        assert!(leader.apply_mutation_at(replayed, 1).ok);
        let snapshot = leader.export_snapshot();
        assert_eq!(snapshot.table_placement_units.get(&snapshot.tables[0].table_id), Some(&placement));
        let wire = crate::metaserver_files_proto::meta_snapshot_to_proto(&snapshot).encode_to_vec();
        let decoded = crate::sdk::v1::MfMetaSnapshot::decode(wire.as_slice()).unwrap();
        let loaded = crate::metaserver_files_proto::meta_snapshot_from_proto(decoded).unwrap();
        let follower = SingleNodeMeta::default();
        assert!(follower.install_snapshot(loaded).status.ok);
        assert_eq!(follower.export_snapshot().table_placement_units, snapshot.table_placement_units);
        let first_page = follower.initial_shard_candidates(&BTreeSet::new(), None, 1);
        let (first_id, first_table) = &first_page[0];
        assert_eq!(first_table.serving_options.preferred_location, "east");
        let remaining = follower.initial_shard_candidates(
            &BTreeSet::new(), Some((first_table.table_id, *first_id)), 20,
        );
        assert_eq!(remaining.len(), 15);
        assert_eq!(remaining[0].1.serving_options.preferred_location, "west");
        assert_eq!(follower.initial_shard_placement_unit(remaining[0].0), Some(placement.units[1].clone()));
        assert_eq!(follower.initial_shard_table(remaining[0].0), Some(remaining[0].1.clone()));
        for (location, expected) in [("east", *first_id), ("west", remaining[0].0)] {
            let topology = follower.get_table_topology(GetTableTopologyRequest {
                namespace: "test".into(),
                table_name: "units".into(),
                old_topology_version: 0,
                client_location: location.into(),
            });
            assert!(topology.status.ok);
            assert_eq!(topology.shards.len(), 8);
            assert_eq!(topology.shards[0].shard_id, expected);
            assert!(topology.shards.iter().all(|shard| shard.replicas.is_empty()));
        }
        let state = follower.inner.read().unwrap();
        assert_eq!(table_for_shard(&state, remaining[0].0).unwrap().info.table_id, first_table.table_id);
        assert!(table_for_shard(&state, remaining[0].0 + 1).is_none());
        assert!(table_for_shard(&state, first_table.first_shard_id).is_none());
        drop(state);
        let group_id = remaining[0].0;
        assert!(follower.register(RegisterShardRequest {
            shard_id: group_id, server_addr: "127.0.0.1:9000".into(), registered_at_ms: 0,
        }).status.ok);
        let listed = follower.list_shards(ListShardsRequest {
            after_shard_id: group_id - 1, limit: 1, ..Default::default()
        });
        assert_eq!(listed.shards[0].shard_id, group_id);
        assert_eq!(listed.shards[0].namespace, "test");
        assert_eq!(listed.shards[0].table_name, "units");
    }
}

impl SingleNodeMeta {
    pub fn with_mutation_log(path: impl Into<PathBuf>) -> io::Result<Self> {
        let log = LocalMetaMutationLog::new(path)?;
        let meta = Self {
            mutation_log: Some(log.clone()),
            ..Self::default()
        };
        for record in log.load()? {
            // A line written before the time was recorded gets the current
            // clock, which is exactly what it has always been given.
            let at_ms = if record.at_ms == 0 {
                now_ms()
            } else {
                record.at_ms
            };
            meta.apply_mutation_at(record.mutation, at_ms);
        }
        Ok(meta)
    }

    pub fn export_snapshot(&self) -> MetaSnapshot {
        let state = self.inner.read().expect("meta lock poisoned");
        MetaSnapshot::from_state(&state, &self.counters)
    }

    pub(crate) fn state_from_snapshot(snapshot: MetaSnapshot) -> Result<MetaState, Status> {
        if snapshot.format_version != 1 {
            return Err(Status::error(
                "bad_snapshot",
                "unsupported metaserver snapshot version",
            ));
        }
        let mut tables = BTreeMap::new();
        let mut table_placement_units = snapshot.table_placement_units;
        let mut next_table_id = snapshot.next_table_id.max(1);
        for table in snapshot.tables {
            if table.namespace.is_empty() || table.table_name.is_empty() {
                return Err(Status::error(
                    "bad_snapshot",
                    "snapshot contains invalid table name",
                ));
            }
            next_table_id = next_table_id.max(table.table_id.saturating_add(1));
            let key = table_key(&table.namespace, &table.table_name);
            let placement_units = table_placement_units.remove(&table.table_id);
            if let Some(layout) = &placement_units {
                let set_count = u32::try_from(table.shard_count).ok()
                    .and_then(|count| crate::partition_id::validate_partition_set_count(count).ok());
                if set_count.is_none() {
                    return Err(Status::error("bad_snapshot", "invalid placement-unit partition set count"));
                }
                layout.groups_for_partition_set(table.table_id, 0, u64::from(table.partition_version))
                    .map_err(|message| Status::error("bad_snapshot", message))?;
            }
            if tables.insert(key, TableRecord { info: table, placement_units }).is_some() {
                return Err(Status::error(
                    "bad_snapshot",
                    "snapshot contains duplicate table",
                ));
            }
        }
        if !table_placement_units.is_empty() {
            return Err(Status::error("bad_snapshot", "placement units refer to an unknown table"));
        }
        for table in tables.values().filter(|table| table.placement_units.is_some()) {
            if tables.values().filter(|legacy| legacy.placement_units.is_none()).any(|legacy| {
                placement_units::overlaps_group_id_space(
                    legacy.info.first_shard_id, legacy.info.shard_count, table.info.table_id,
                )
            }) {
                return Err(Status::error("bad_snapshot", "shard range overlaps placement-unit group identifiers"));
            }
        }
        let mut restored = MetaState {
            shards: snapshot.shards.into_iter().collect(),
            servers: snapshot.servers,
            data_raft_reporters: BTreeMap::new(),
            data_raft_shards: snapshot.data_raft_shards,
            last_server_placement_change: snapshot.topology_events.iter().rev()
                .find(|event| event.kind == "register_server")
                .map_or(0, |event| event.topology_version),
            proxies: snapshot.proxies,
            proxy_groups: snapshot.proxy_groups,
            namespaces: snapshot.namespaces,
            tables,
            next_table_id,
            topology_version: snapshot.topology_version,
            topology_events: snapshot.topology_events,
            scheduler_finish_generations: snapshot.scheduler_finish_generations,
            // Carried across the install so a peer keeps ageing the tombstones
            // it inherits instead of restarting every one of their clocks.
            dropped_since_ms: snapshot.dropped_since_ms,
            // Whether the snapshot was taken while muted. The live mute is
            // folded in by the caller, which can see both; a mute must survive
            // an install either way, or a peer taking over -- or an operator
            // restoring data mid-incident -- quietly resumes the change they
            // stopped.
            meta_change_muted: snapshot.meta_change_muted,
            frozen_since_ms: snapshot.frozen_since_ms,
            reserved_names: snapshot.reserved_names,
            // Derived from the tables above rather than carried in the
            // snapshot, so a snapshot written before this existed still
            // restores with an index rather than an empty one.
            table_starts: BTreeMap::new(),
            table_ranges_overlap: false,
        };
        restored.reindex_table_ranges();
        for (addr, server) in &restored.servers {
            for shard in server.shard_states.iter().filter(|shard| shard.raft_role.is_some()) {
                restored.data_raft_reporters.entry(shard.shard_id)
                    .or_default().insert(addr.clone());
            }
        }
        for &shard_id in restored.data_raft_reporters.keys() {
            if let Some(table_id) = table_for_shard(&restored, shard_id).map(|table| table.info.table_id) {
                restored.data_raft_shards.insert(shard_id, table_id);
            }
        }
        Ok(restored)
    }

    pub fn install_snapshot(&self, snapshot: MetaSnapshot) -> AckResponse {
        // Rejected before it is recorded, so a snapshot the log could not
        // replay never reaches the log.
        if let Err(status) = Self::state_from_snapshot(snapshot.clone()) {
            return AckResponse { status };
        }
        // Recorded before it is applied, so a restart does not undo it. Replay
        // reapplies every mutation in the log; without a record of the install,
        // everything the restore rolled back is still in there and comes
        // straight back -- the operator sees the rollback take, and the next
        // start silently reverses it. Retention records its purges for exactly
        // this reason.
        self.record_mutation(MetaMutation::InstallSnapshot(Box::new(snapshot.clone())));
        self.apply_install_snapshot(snapshot)
    }

    /// Install without recording, for replay -- which must reapply what was
    /// already accepted rather than record it a second time.
    pub(crate) fn apply_install_snapshot(&self, snapshot: MetaSnapshot) -> AckResponse {
        // Taken before the state is consumed: the counters no longer travel
        // inside MetaState, so without this a peer that installs a snapshot
        // reports every total starting again from zero.
        let stats = snapshot.stats.clone();
        let mut state = match Self::state_from_snapshot(snapshot) {
            Ok(state) => state,
            Err(status) => return AckResponse { status },
        };
        let mut live = self.write_topology_state();
        // A mute is a live control on THIS metaserver, not part of the data
        // being restored, so restoring data does not lift it. Read under the
        // same lock the install takes, so a mute arriving alongside cannot be
        // missed. Either side carrying it is enough: the snapshot's flag keeps
        // a peer that inherits a muted leader muted, and this keeps an
        // operator's mute from being cleared by a snapshot taken before it.
        state.meta_change_muted |= live.meta_change_muted;
        *live = state;
        drop(live);
        self.counters.install_from(&stats);
        AckResponse {
            status: Status::ok(),
        }
    }
}

impl MetaSnapshot {
    pub(crate) fn from_state(state: &MetaState, counters: &MetaCounters) -> Self {
        MetaSnapshot {
            format_version: 1,
            data_raft_shards: state.data_raft_shards.clone(),
            created_at_ms: now_ms(),
            shards: state
                .shards
                .iter()
                .map(|(shard_id, location)| (*shard_id, location.clone()))
                .collect(),
            servers: state.servers.clone(),
            proxies: state.proxies.clone(),
            proxy_groups: state.proxy_groups.clone(),
            namespaces: state.namespaces.clone(),
            tables: state
                .tables
                .values()
                .map(|table| table.info.clone())
                .collect(),
            table_placement_units: state.tables.values()
                .filter_map(|table| Some((table.info.table_id, table.placement_units.clone()?)))
                .collect(),
            stats: stats_from_state(state, counters),
            next_table_id: state.next_table_id,
            topology_version: state.topology_version,
            topology_events: state.topology_events.clone(),
            scheduler_finish_generations: state.scheduler_finish_generations.clone(),
            dropped_since_ms: state.dropped_since_ms.clone(),
            meta_change_muted: state.meta_change_muted,
            frozen_since_ms: state.frozen_since_ms.clone(),
            reserved_names: state.reserved_names.clone(),
        }
    }
}

impl SingleNodeMeta {
    pub fn save_snapshot(&self, path: impl AsRef<Path>) -> io::Result<MetaSnapshot> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let snapshot = self.export_snapshot();
        let tmp_path = path.with_extension(format!(
            "{}.tmp",
            path.extension()
                .and_then(|extension| extension.to_str())
                .unwrap_or("json")
        ));
        {
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&tmp_path)?;
            file.write_all(&crate::metaserver_files::encode_meta_snapshot(&snapshot))?;
            file.sync_data()?;
        }
        fs::rename(&tmp_path, path)?;
        Ok(snapshot)
    }

    pub fn load_snapshot_from_file(path: impl AsRef<Path>) -> io::Result<MetaSnapshot> {
        crate::metaserver_files::decode_meta_snapshot(&fs::read(path)?)
    }

    pub fn install_snapshot_from_file(&self, path: impl AsRef<Path>) -> io::Result<AckResponse> {
        let snapshot = Self::load_snapshot_from_file(path)?;
        Ok(self.install_snapshot(snapshot))
    }
}
