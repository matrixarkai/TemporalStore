// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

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
