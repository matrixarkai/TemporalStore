// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A root served again stays served for the whole load, and what the earlier serving held is
//! written before the load.
//!
//!   1. For the length of the load, a path under the root resolves to the object store. It never
//!      resolves to the local disk, where a concurrent caller would create files that belong in
//!      the store. Its plant stops serving the root before the load.
//!   2. Appends a batched root still holds when it is served again are in the file afterwards.
//!      Its plant skips the write, and they are gone.

use std::cell::Cell;
use std::io::Write;
use std::rc::Rc;
use std::sync::Arc;

use super::tests::matrixobject;
use super::*;

struct Reserve {
    resolved_during_the_load: bool,
    after: Vec<u8>,
}

/// A batched root holds "xy" unwritten and is served again with no stop in between; a step inside
/// the load records whether a path under the root resolves to the store.
fn serve_a_batched_root_again() -> Reserve {
    let store = matrixobject();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("served");
    let path = root.join("f");
    serve_root_from_object_store_batched(&root, Arc::clone(&store), "again/").unwrap();
    let mut file = open_append(&path).unwrap();
    file.write_all(b"xy").unwrap();
    let resolved = Rc::new(Cell::new(None));
    {
        let resolved = Rc::clone(&resolved);
        let probe = path.clone();
        let step: Box<dyn FnOnce()> = Box::new(move || resolved.set(Some(is_served(&probe))));
        plants::BETWEEN_FENCE_AND_SWEEP.with(|slot| *slot.borrow_mut() = Some(step));
    }
    serve_root_from_object_store_batched(&root, Arc::clone(&store), "again/").unwrap();
    plants::BETWEEN_FENCE_AND_SWEEP.with(|slot| slot.borrow_mut().take());
    let after = read(&path).unwrap();
    stop_serving_root(&root);
    Reserve {
        resolved_during_the_load: resolved.get().expect("the step ran inside the load"),
        after,
    }
}

#[test]
fn a_root_served_again_resolves_to_the_store_for_the_whole_load() {
    let seen = serve_a_batched_root_again();
    assert!(seen.resolved_during_the_load, "a path under the root went to the local disk during the load");
}

#[test]
fn a_root_served_again_resolves_to_the_store_for_the_whole_load_goes_red_under_its_plant() {
    let _plant = plants::Armed::new(&plants::PLANT_STOP_BEFORE_LOAD);
    let seen = serve_a_batched_root_again();
    assert!(!seen.resolved_during_the_load, "stopping first leaves the root unserved for the load");
}

#[test]
fn a_root_served_again_writes_what_the_earlier_serving_held_first() {
    let seen = serve_a_batched_root_again();
    assert_eq!(seen.after, b"xy", "the held appends are in the file after the second serving");
}

#[test]
fn a_root_served_again_writes_what_the_earlier_serving_held_first_goes_red_under_its_plant() {
    let _plant = plants::Armed::new(&plants::PLANT_SKIP_FLUSH_BEFORE_LOAD);
    let seen = serve_a_batched_root_again();
    assert_eq!(seen.after, b"", "with the write skipped, the held appends are lost");
}
