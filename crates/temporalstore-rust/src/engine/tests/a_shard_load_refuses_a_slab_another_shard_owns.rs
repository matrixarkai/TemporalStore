//! A shard's load adopts the slabs its meta lists, and fails when the meta names as its own a
//! slab another shard already owns.

use super::*;

fn request(shard_id: u64) -> crate::control::LoadShardRequest {
    crate::control::LoadShardRequest {
        shard_id,
        table_name: "adopt".to_string(),
        shard_uri: format!("local://adopt/{shard_id}"),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    }
}

#[test]
fn a_shard_whose_meta_claims_another_shards_slab_fails_to_load() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    let loaded = engine.load_shard_with(request(1));
    assert!(loaded.status.ok, "{:?}", loaded.status);
    let other_shards = engine.block_store().roll_slab_for_shard(2).unwrap().new_block_slab_id;
    engine.unload_shard(1);

    let mut claimed = engine.block_store().shard_meta_slab_catalog(2, 1);
    claimed.retain(|slab| slab.block_slab_id == other_shards);
    assert_eq!(claimed.len(), 1, "shard 2 owns the slab it rolled");
    claimed[0].owner_shard_id = Some(1);
    engine.index_log_store().set_slabs(1, claimed).unwrap();

    let refused = engine.load_shard_with(request(1));
    assert!(!refused.status.ok, "a meta naming shard 2's slab as shard 1's must fail the load");
    assert_eq!(refused.status.code, "slab_catalog_refused", "{:?}", refused.status);
    let owner = engine
        .block_store()
        .slab_descriptors()
        .into_iter()
        .find(|slab| slab.block_slab_id == other_shards)
        .and_then(|slab| slab.owner_shard_id);
    assert_eq!(owner, Some(2), "the refused load leaves the slab with its owner");
}
