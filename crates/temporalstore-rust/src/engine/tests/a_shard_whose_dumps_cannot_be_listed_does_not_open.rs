// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SHARD WHOSE DUMP MANIFESTS CANNOT BE LISTED DOES NOT OPEN.
//!
//! A load recovers from the dump with the highest WAL anchor and replays the log above it. It used
//! to read a listing failure as "no dump": once the log has been trimmed past that anchor, the
//! shard then opened from an older index and the writes in between were gone without a word. The
//! load now refuses with `slot_dump_listing_unreadable`; the same store, readable again, opens
//! with every key.

use super::*;

const SHARD: u64 = 1;
const KEYS: usize = 64;

fn engine_at(dir: &std::path::Path) -> TemporalEngine {
    TemporalEngine::with_local_dirs(16 * 1024 * 1024, dir.join("cache"), dir.join("blocks"), dir.join("indexes"))
}

fn load(engine: &TemporalEngine) -> crate::control::LoadShardResponse {
    engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket: 1023, readonly: false,
        table_name: String::new(),
    })
}

fn value_for(item: usize) -> Vec<u8> {
    vec![(item % 251) as u8; 48]
}

/// Restores the listing however the test ends.
struct ListingFails;

impl Drop for ListingFails {
    fn drop(&mut self) {
        crate::engine::fail_dump_manifest_listing_for_test(false);
    }
}

#[test]
fn a_shard_whose_dumps_cannot_be_listed_does_not_open() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = engine_at(dir.path());
        assert!(load(&engine).status.ok);
        for item in 0..KEYS {
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::StringSet { key: format!("listed-{item:03}"), value: value_for(item) },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
        engine.create_bucket_dump_manifest(SHARD, Vec::<u32>::new()).expect("the dump failed");
        assert!(!engine.list_bucket_dump_manifests(SHARD).is_empty(), "no dump to recover from, so this measures nothing");
    }

    let refused_before = crate::engine::loads_refused_on_unreadable_listing();
    {
        let engine = engine_at(dir.path());
        let _restore = ListingFails;
        crate::engine::fail_dump_manifest_listing_for_test(true);
        let refused = load(&engine);
        assert!(!refused.status.ok, "the shard opened although its dumps could not be listed");
        assert_eq!(refused.status.code, "slot_dump_listing_unreadable", "{:?}", refused.status);
    }
    assert!(
        crate::engine::loads_refused_on_unreadable_listing() > refused_before,
        "the refused open was not counted"
    );

    let engine = engine_at(dir.path());
    let opened = load(&engine);
    assert!(opened.status.ok, "{:?}", opened.status);
    let mut wrong = 0usize;
    for item in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringGet { key: format!("listed-{item:03}") },
        });
        match response.response {
            CommandResponse::Bytes { value: Some(bytes) } if bytes == value_for(item) => {}
            _ => wrong += 1,
        }
    }
    assert_eq!(wrong, 0, "{wrong} of {KEYS} keys read back wrong or missing after the readable reopen");
}
