// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A block enters the cache when a read misses it, and at no other time.
//!
//! Compaction used to file every block it copied, under a key that carries the copy's generation.
//! A read builds its key from the slab, offset, length and routing slot and never the generation,
//! so no read could find what compaction filed: each copy took budget and pushed out entries that
//! reads did use. The first test pins that reason; the second pins that compaction files nothing.

use super::*;

/// THE REASON. A block address that carries a generation is read under a key without it.
#[test]
fn a_read_never_builds_the_key_a_compaction_copy_was_filed_under() {
    let address = ElementEntry::try_from_parts(7, 4096, 64, Some(3), None).unwrap();
    assert_eq!(address.generation(), Some(3), "a block id brings a generation");

    let read = read_block_key(1, &address, Some(5));
    let filed_by_compaction = CacheKey::page_with_slot_generation(
        1,
        address.block_slab_id(),
        address.offset(),
        address.length(),
        Some(5),
        address.generation(),
    );
    assert_ne!(
        read, filed_by_compaction,
        "a read and a compaction copy name the block by different keys"
    );
    assert_eq!(
        read,
        CacheKey::page_with_slot(1, 7, 4096, 64, Some(5)),
        "a read names the block by slab, offset, length and slot"
    );
}

/// THE CHANGE. After a compaction that moved blocks, the cache holds no key that carries a
/// generation: compaction is the only writer of such keys, so any one present is a fill it made.
#[test]
fn a_compaction_files_none_of_the_blocks_it_copies() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for command in [
        Command::StringSet { key: "copy-string".to_string(), value: b"old".to_vec() },
        Command::StringSet { key: "copy-string".to_string(), value: b"new".to_vec() },
        Command::HashSet {
            key: "copy-hash".to_string(),
            field: "field".to_string(),
            value: b"hash-value".to_vec(),
        },
        Command::SetAdd { key: "copy-set".to_string(), member: b"member".to_vec() },
        Command::FeatureAppend {
            key: "copy-feature".to_string(),
            points: vec![
                FeaturePoint { timestamp_ms: 10, value: b"ten".to_vec() },
                FeaturePoint { timestamp_ms: 20, value: b"twenty".to_vec() },
            ],
        },
        Command::CommonDelete { key: "copy-set".to_string() },
    ] {
        let response = engine.execute(ExecuteRequest { shard_id: 1, command });
        assert!(response.status.ok, "{response:?}");
    }

    engine.block_store().roll_slab_for_shard(1).unwrap();
    let report = engine.compact_shard_blocks(1).unwrap();
    assert!(
        report.rewritten_object_blocks >= 1,
        "the compaction must copy at least one block for this to say anything: {report:?}"
    );

    let filed: Vec<_> = engine
        .cache()
        .keys_for_shard(1)
        .into_iter()
        .filter(|key| key.namespace == "page" && key.selector.contains("gen-"))
        .collect();
    assert!(filed.is_empty(), "compaction filed copies no read can find: {filed:?}");
}
