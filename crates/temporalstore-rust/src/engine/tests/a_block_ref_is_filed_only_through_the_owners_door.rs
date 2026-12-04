// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A BLOCK REF IS FILED ONLY THROUGH THE OWNERS DOOR.
//!
//! A scoped reload of a released bucket looks up the objects the release recorded and trusts that
//! every object holding a ref in the bucket has an owners entry. That holds because one function,
//! `insert_object_block_lookup`, files a ref and adds the owner together. A path that filed a ref
//! straight into the lookup would leave an object the scoped reload cannot see.
//!
//! This reads the production source, drops comment lines, and pins two facts: the door adds the
//! owner, and the modules that write objects and rows do not reach into the lookup themselves.
#![allow(clippy::all)]

fn uncommented(text: &str) -> String {
    text.lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn the_door_adds_the_owner_when_it_files_a_ref() {
    let source = include_str!("../engine_storage_state.rs");
    let start = source
        .find("fn insert_object_block_lookup(")
        .expect("no declaration insert_object_block_lookup");
    let rest = &source[start + 1..];
    let end = rest.find("\n    pub(super) fn ").expect("no declaration after the door");
    let door = uncommented(&rest[..end]);
    assert!(door.len() > 300, "the scan found almost nothing of the door");
    assert!(door.contains("bucket_owners"), "the door no longer reads the owners index");
    assert!(door.contains(".add("), "the door no longer adds an owner entry");
    // control: the scan sees a token in code and not in a comment
    assert!(uncommented("let a = owners.add(1);").contains(".add("));
    assert!(!uncommented("// owners.add(1)").contains(".add("));
}

#[test]
fn the_writers_do_not_file_into_the_lookup_themselves() {
    let writers: [(&str, &str); 5] = [
        ("engine.rs", include_str!("../../engine.rs")),
        ("recorded_map.rs", include_str!("../recorded_map.rs")),
        ("engine_lifecycle.rs", include_str!("../engine_lifecycle.rs")),
        ("execute_on_shard.rs", include_str!("../execute_on_shard.rs")),
        ("compaction_slices.rs", include_str!("../compaction_slices.rs")),
    ];
    for (name, text) in writers {
        let code = uncommented(text);
        assert!(code.len() > 1000, "{name}: the scan found almost nothing");
        assert!(
            !code.contains(".object_block_lookup.file("),
            "{name} files a ref straight into the lookup, past the owners door"
        );
    }
    // the one filing call engine.rs makes goes through the door
    let engine = uncommented(include_str!("../../engine.rs"));
    assert_eq!(engine.matches(".insert_object_block_lookup(").count(), 1);
    // control: the scan sees the direct call in code
    assert!(uncommented("x.object_block_lookup.file(a);").contains(".object_block_lookup.file("));
}
