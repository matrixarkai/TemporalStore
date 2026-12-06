// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The engine's three storage roots, served from one object store.
//!
//! A node on the shared backend keeps no durable copy of its own: its write-ahead log, its index
//! log and its slabs are objects in the shared store, and a restart on a machine with an empty disk
//! reads them back from there. This module names the three roots and serves them together; they
//! are served and stopped as a set, because a node with two of the three served would lose the
//! third on a wiped disk.
//!
//! The roots are a namespace's worth of objects (`<namespace>wal/`, `<namespace>indexlog/`,
//! `<namespace>slab/`). One process owns a namespace at a time: serving it again from another
//! process takes it over and fences the first, which is how a failed node is replaced.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use temporalstore_snapshot::object_store::ObjectStore;

/// The roots this process serves, by role and path, for the metrics.
static ACTIVE: Mutex<Vec<(&'static str, PathBuf)>> = Mutex::new(Vec::new());

/// The roots this process serves from the shared store: a role (`wal`, `index_log` or `slab`) and
/// the path it is served at.
pub fn active_roots() -> Vec<(&'static str, String)> {
    ACTIVE.lock().expect("served roots list").iter()
        .map(|&(role, ref path)| (role, path.display().to_string())).collect()
}

/// Snapshot each active storage root's request counters for metrics collection.
pub fn active_root_counters() -> Vec<(&'static str, String, crate::ServedStorageCounters)> {
    let roots = ACTIVE.lock().expect("served roots list").clone();
    roots.into_iter().filter_map(|(role, path)| {
        let counters = crate::served_storage::served_storage_root_counters(&path)?;
        Some((role, path.display().to_string(), counters))
    }).collect()
}

/// Where the engine keeps its logs and slabs on disk, which is also how it names them in the store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedRoots {
    pub wal: PathBuf,
    pub index_log: PathBuf,
    pub slab: PathBuf,
}

impl SharedRoots {
    /// The roots of an engine built with this index directory and block directory: the engine
    /// keeps its logs under the index directory and its slabs in the block directory.
    pub fn under(index_dir: &Path, block_store_dir: &Path) -> Self {
        Self {
            wal: index_dir.join("wals"),
            index_log: index_dir.join("indexlogs"),
            slab: block_store_dir.to_path_buf(),
        }
    }

    /// Every root, named as it is reported.
    pub fn named(&self) -> [(&'static str, &Path); 3] {
        [("wal", &self.wal), ("index_log", &self.index_log), ("slab", &self.slab)]
    }
}

/// The namespace a node's roots live under: the setting an operator gave, or the cluster and the
/// node. It ends in `/`.
pub fn namespace(cluster_id: &str, node_id: impl std::fmt::Display, explicit: Option<&str>) -> String {
    let base = match explicit.map(str::trim).filter(|name| !name.is_empty()) {
        Some(name) => name.to_string(),
        None => format!("{cluster_id}/node-{node_id}"),
    };
    format!("{}/", base.trim_matches('/'))
}

/// Test-only switches: each leaves one root on the local disk, so a test can show what a wiped disk
/// then loses. Off unless a test arms one; none exists outside tests.
#[cfg(test)]
pub(crate) mod plants {
    use std::cell::Cell;

    thread_local! {
        pub(crate) static PLANT_SLAB_ROOT_LOCAL: Cell<bool> = const { Cell::new(false) };
        pub(crate) static PLANT_WAL_ROOT_LOCAL: Cell<bool> = const { Cell::new(false) };
    }

    pub(crate) fn armed(plant: &'static std::thread::LocalKey<Cell<bool>>) -> bool {
        plant.with(Cell::get)
    }

    /// Arms a plant on this thread until dropped.
    #[must_use]
    pub(crate) struct Armed(&'static std::thread::LocalKey<Cell<bool>>);

    impl Armed {
        pub(crate) fn new(plant: &'static std::thread::LocalKey<Cell<bool>>) -> Self {
            plant.with(|on| on.set(true));
            Self(plant)
        }
    }

    impl Drop for Armed {
        fn drop(&mut self) {
            self.0.with(|on| on.set(false));
        }
    }
}

/// Serve the three roots from `store` under `namespace`. If any cannot be served, none is.
pub fn serve_shared_roots(roots: &SharedRoots, store: Arc<dyn ObjectStore>, namespace: &str) -> io::Result<()> {
    #[cfg(test)]
    let (wal_local, slab_local) = (plants::armed(&plants::PLANT_WAL_ROOT_LOCAL), plants::armed(&plants::PLANT_SLAB_ROOT_LOCAL));
    #[cfg(not(test))]
    let (wal_local, slab_local) = (false, false);
    let result = (|| {
        if !wal_local {
            crate::wal::serve_wal_from_object_store(&roots.wal, Arc::clone(&store), &format!("{namespace}wal/"))?;
        }
        crate::index_log::serve_index_log_from_object_store(&roots.index_log, Arc::clone(&store), &format!("{namespace}indexlog/"))?;
        if let Some(index_dir) = roots.index_log.parent() {
            if index_dir.join("indexlogs") == roots.index_log {
                crate::engine::routing_range_stamp::import_local_checkpoints(index_dir)?;
                crate::engine::resource_blobs::import_local_resources(index_dir)?;
                crate::engine::import_local_bucket_dumps(index_dir)?;
                crate::ingestion::import_local_ingestion_state(index_dir)?;
            }
        }
        if !slab_local {
            crate::served_storage::serve_root_from_object_store_batched(&roots.slab, Arc::clone(&store), &format!("{namespace}slab/"))?;
        }
        Ok(())
    })();
    if result.is_err() {
        stop_shared_roots(roots);
    } else {
        let mut active = ACTIVE.lock().expect("served roots list");
        for (role, path) in roots.named() {
            let served = match role {
                "wal" => !wal_local,
                "slab" => !slab_local,
                _ => true,
            };
            if served {
                active.push((role, path.to_path_buf()));
            }
        }
    }
    result
}

/// Stop serving the three roots, writing whatever each still holds.
pub fn stop_shared_roots(roots: &SharedRoots) {
    let paths = roots.named();
    ACTIVE.lock().expect("served roots list").retain(|(_, path)| !paths.iter().any(|(_, root)| *root == path.as_path()));
    crate::wal::stop_serving_wal(&roots.wal);
    crate::index_log::stop_serving_index_log(&roots.index_log);
    crate::served_storage::stop_serving_root(&roots.slab);
}

/// Whether the node is meant to serve its roots from the store: the backend is a shared one, and
/// the operator has asked for it (`TS_SERVED_ROOTS=1`). It is off by default, so a node on a
/// shared backend that sets nothing runs exactly as it did.
pub fn serving_enabled(shared_backend: bool, setting: Option<&str>) -> bool {
    shared_backend && matches!(setting.map(|value| value.trim().to_ascii_lowercase()).as_deref(), Some("1" | "true" | "on" | "yes"))
}

#[cfg(test)]
#[path = "served_roots_tests.rs"]
mod tests;
