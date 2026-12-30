// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Physical frames live in the store-scoped block cache. A point read must
//! fill it once, reuse that entry and avoid a second engine cache copy.

use crate::types::{Command, CommandResponse, ExecuteRequest};

#[test]
fn a_point_read_fills_the_physical_tier() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = crate::TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    let cache = crate::block_store::block_cache::BlockCache::for_test(&dir.path().join("block-cache"));
    assert!(engine.block_store().attach_block_cache(cache.clone()));
    engine.load_shard(1);

    let key = "physical-tier-key";
    let value = b"the bytes a physical key must name".to_vec();
    let write = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: key.to_string(), value: value.clone() },
    });
    assert!(write.status.ok, "write: {:?}", write.status);

    // THE KEY MUST NOT BE POPULATED BY THE WRITE ALONE, or the read below proves nothing about the
    // read path. Checked first, because a guard that cannot fail for the right reason is not one.
    let physical = engine
        .string_block_cache_key_for_test(1, key)
        .expect("the write indexed the key, so its block has a physical cache key");
    assert!(engine.cache().peek_tier(&physical).is_none());
    assert_eq!(cache.stats().fills, 0);

    let read = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet { key: key.to_string() },
    });
    assert_eq!(
        read.response,
        CommandResponse::Bytes { value: Some(value) },
        "the read did not return what was written, so nothing below is about caching"
    );

    assert_eq!(cache.stats().fills, 1);
    assert!(engine.cache().peek_tier(&physical).is_none());
    let before = engine.block_store().stats().reads;
    let second = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet { key: key.to_string() },
    });
    assert!(second.status.ok);
    assert_eq!(read.response, second.response);
    assert_eq!(cache.stats().hits, 1);
    assert_eq!(cache.stats().fills, 1);
    assert_eq!(engine.block_store().stats().reads, before);
}
