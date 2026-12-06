// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A sync on a root another owner has taken over is refused, even when it has nothing to write.
//!
//! A root learns it was taken over when a request of its own is refused. From then on every
//! append is refused, and so is a sync: answering OK to a sync with nothing held would tell the
//! caller it still owns a root it has lost.

use std::io::Write;
use std::sync::Arc;

use super::tests::matrixobject;
use super::*;

/// The old owner syncs "a", a new owner takes the root over, the old owner writes "b" and syncs
/// (the refused request is how it learns), then syncs again with nothing held. Answers the two
/// syncs after the takeover.
fn syncs_after_a_takeover(batched: bool) -> (io::Result<()>, io::Result<()>) {
    let store = matrixobject();
    let dir = tempfile::tempdir().unwrap();
    let old = dir.path().join("old");
    let new = dir.path().join("new");
    let serve = |root: &Path| {
        if batched {
            serve_root_from_object_store_batched(root, Arc::clone(&store), "fence/")
        } else {
            serve_root_from_object_store(root, Arc::clone(&store), "fence/")
        }
    };
    serve(&old).unwrap();
    let mut file = open_append(&old.join("f")).unwrap();
    file.write_all(b"a").unwrap();
    file.sync_data().unwrap();
    serve(&new).unwrap();
    let wrote = file.write_all(b"b");
    let first = wrote.and_then(|()| file.sync_data());
    let second = file.sync_data();
    stop_serving_root(&old);
    stop_serving_root(&new);
    (first, second)
}

#[test]
fn a_sync_on_a_root_that_was_taken_over_is_refused_with_nothing_held() {
    for batched in [true, false] {
        let (first, second) = syncs_after_a_takeover(batched);
        assert!(first.is_err(), "batched {batched}: the write the new owner's seal refuses must fail: {first:?}");
        assert_eq!(
            second.expect_err("a sync with nothing held must still be refused").kind(),
            io::ErrorKind::PermissionDenied,
            "batched {batched}: the old owner learns it no longer owns the root"
        );
    }
}

#[test]
fn a_sync_on_a_root_that_was_taken_over_is_refused_with_nothing_held_goes_red_under_its_plant() {
    let _plant = plants::Armed::new(&plants::PLANT_SYNC_SKIPS_FENCE_CHECK);
    let (_, second) = syncs_after_a_takeover(true);
    assert!(second.is_ok(), "without the check, a sync with nothing held says OK on a root that was lost");
}
