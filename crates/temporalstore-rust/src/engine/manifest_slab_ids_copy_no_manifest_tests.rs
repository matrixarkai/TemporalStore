// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE COLLECTION PATHS READ A MANIFEST'S SLAB IDS WITHOUT COPYING THE MANIFEST.
//!
//! A dump manifest carries the shard's whole index image. `list_bucket_dump_manifests` returns
//! owned manifests, so once the parse memo holds them every call copies each one, image included,
//! and the page stage asked it for one small field -- the slab ids -- twice a round.
//!
//! THE GUARD counts owned manifest copies (`bucket_dump_manifest_io_counts().owned_copies`, kept
//! per thread, so another test cannot move it) across a call of the slab-id reader on a warm
//! memo: zero copies, and the same set the owned listing yields.
//!
//! THE CONTROL is the owned listing itself on the same warm memo: it must copy, or the memo was
//! not holding anything and a zero above would prove nothing.
use super::*;

fn engine_with_two_dumps(root: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 << 20, root.join("cache"), root.join("blocks"), root.join("indexes"),
    );
    engine.load_shard(1);
    for round in 0..2 {
        for index in 0..64 {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("slab-ids-{round}-{index:04}"),
                    value: vec![index as u8; 48],
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
        engine.materialize_synthetic_blocks(1);
        let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
        assert!(!manifest.block_slab_ids.is_empty(), "the fixture must name a slab");
        // Current dumps keep the frontier in the index log. This fixture exercises
        // the retained manifest files an older producer or an install can leave behind.
        engine.persist_bucket_dump_manifest(&manifest).unwrap();
    }
    engine
}

#[test]
fn the_slab_ids_of_retained_manifests_are_read_without_copying_a_manifest() {
    let root = tempfile::tempdir().unwrap();
    let engine = engine_with_two_dumps(root.path());
    // Warm the parse memo, so a copying reader would copy from here on.
    let _ = bucket_dump_io::list_bucket_dump_manifests_shared_at(&engine.index_dir, 1).unwrap();

    let owned_before = bucket_dump_io::bucket_dump_manifest_io_counts();
    let owned = engine.list_bucket_dump_manifests(1);
    let owned_after = bucket_dump_io::bucket_dump_manifest_io_counts();
    assert!(owned.len() >= 1, "the fixture must retain at least one manifest");
    assert!(
        owned_after.owned_copies > owned_before.owned_copies,
        "control: the owned listing made no copy on a warm memo, so the zero below proves nothing"
    );
    let expected = owned
        .iter()
        .flat_map(|manifest| manifest.block_slab_ids.iter().copied())
        .collect::<std::collections::BTreeSet<u64>>();

    let before = bucket_dump_io::bucket_dump_manifest_io_counts();
    let ids = engine.bucket_dump_manifest_block_slab_ids(1).expect("the listing is readable");
    let after = bucket_dump_io::bucket_dump_manifest_io_counts();
    assert_eq!(ids, expected, "the shared reader names the same slabs as the owned listing");
    assert_eq!(
        after.owned_copies - before.owned_copies,
        0,
        "reading slab ids copied {} manifest(s), {} image bytes",
        after.owned_copies - before.owned_copies,
        after.owned_copy_bytes - before.owned_copy_bytes,
    );
}
