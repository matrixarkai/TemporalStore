// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! EVERY KEY OF EVERY DATA MODEL READS BACK AFTER A SNAPSHOT IS EXPORTED AND INSTALLED.
//!
//! This is the snapshot way of the guard in
//! `engine/tests/every_key_reads_back_wherever_a_slab_comes_from.rs`; it lives here because the
//! export (`build_state_image`) and the install (`rebuild_snapshot_engine`) are visible only to
//! the raft modules. The model table is the same file, included.
//!
//! A leader engine writes each model across several slab rolls, a state image is built from it,
//! and a fresh engine is rebuilt from that image alone, the way a peer installing a snapshot is.
//!   - `every_key_reads_back_after_a_snapshot_install`: every key reads back exactly.
//!   - `a_snapshot_install_lands_slabs_and_every_slab_is_owned_by_the_shard`: no slab holding the
//!     shard's keys is unowned. This is the target state and may fail until every slab is owned.
#![allow(clippy::all)]
use super::*;
use crate::raft::cluster_snapshot::build_state_image;

include!("../../engine/tests/every_key_models.rs");

// The engine a peer holds after it installs a snapshot of the leader's shard.
fn after_a_snapshot_install(model: &Model) -> TemporalEngine {
    let leader = TemporalEngine::default();
    leader.load_shard(SHARD);
    populate(&leader, model);
    let image = build_state_image(&leader, SHARD).expect("the leader serves a state image");
    let snapshot = RaftSnapshot {
        shard_id: SHARD,
        last_included_term: 0,
        last_included_index: 0,
        external_snapshot_ref: None,
        entries: Vec::new(),
        state_image: Some(image),
        state_image_externalized: false,
        membership: None,
    };
    crate::raft::rebuild_snapshot_engine(&snapshot).expect("the peer rebuilds from the image")
}

macro_rules! guards {
    ($($model:ident),+ $(,)?) => {
        const GUARDED: &[&str] = &[$(stringify!($model)),+];
        $(
            mod $model {
                use super::*;

                #[test]
                fn every_key_reads_back_after_a_snapshot_install() {
                    let model = model_named(stringify!($model));
                    let peer = after_a_snapshot_install(&model);
                    assert_reads_back(&peer, &model, "a snapshot export and install");
                }

                #[test]
                #[ignore = "target state: every imported slab is owned by the importing shard; enabled by the owned-import change"]
                fn a_snapshot_install_lands_slabs_and_every_slab_is_owned_by_the_shard() {
                    let model = model_named(stringify!($model));
                    let peer = after_a_snapshot_install(&model);
                    assert_every_slab_is_owned_by(&peer, SHARD, model.name, "a snapshot export and install");
                }
            }
        )+
    };
}

guards!(string, hash, set, zset, list, counter, feature, sequence);

// The model table and the guard list must name the same models.
#[test]
fn every_model_has_its_snapshot_guards() {
    let mut table: Vec<&str> = models().iter().map(|model| model.name).collect();
    let mut guarded: Vec<&str> = GUARDED.to_vec();
    table.sort();
    guarded.sort();
    assert_eq!(table, guarded, "a model is missing its guards, or a guard names no model");
}
