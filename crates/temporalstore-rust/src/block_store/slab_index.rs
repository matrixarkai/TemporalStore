// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Physical ownership has to be recovered before opening a slab or admitting GC.
//! A single shard's normal Index meta owns the store-wide namespace, including
//! atomic operations spanning several owners. Shard descriptors stay local to
//! their shard. The old two-segment journal is read only during migration.
use super::durable_namespace::{self as ns, Catalog};
use super::durable_namespace_wire::{catalog_from_wire, WireCatalog};
use super::slab_manifest_wire::{descriptor_from_wire, descriptor_to_wire, WireSlabDescriptor};
use super::*;
use crate::index_log::LocalIndexLogStore;
use crate::record_framing::decode_framed_at;
#[cfg(test)]
use crate::record_framing::encode_framed;
use prost::Message;
use std::io;
use std::path::Path;
use std::sync::OnceLock;

const FORMAT: &[u8] = b"TS-SLAB-INDEX-3\n";
type Rows = BTreeMap<u64, BlockStoreSlabDescriptor>;

#[derive(Clone, PartialEq, prost::Message)]
struct Edit {
    #[prost(message, required, tag = "1")]
    changes: WireCatalog,
    #[prost(message, repeated, tag = "2")]
    rows: Vec<WireSlabDescriptor>,
    #[prost(uint64, repeated, tag = "3")]
    drop_rows: Vec<u64>,
    #[prost(uint64, repeated, tag = "4")]
    drop_bindings: Vec<u64>,
    #[prost(string, repeated, tag = "5")]
    drop_history: Vec<String>,
    #[prost(uint64, repeated, tag = "6")]
    drop_intents: Vec<u64>,
}

#[derive(Debug, Default)]
pub(super) struct State {
    pub rows: Rows,
    pub catalog: Catalog,
}

fn invalid(reason: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.to_string())
}

fn path(root: &Path, slot: u8) -> PathBuf {
    root.join(format!("slab-index-{slot}.log"))
}

impl State {
    fn apply(&mut self, edit: Edit) -> io::Result<()> {
        let changes = catalog_from_wire(edit.changes).map_err(invalid)?;
        let c = &mut self.catalog;
        for id in edit.drop_rows {
            self.rows.remove(&id);
        }
        for id in edit.drop_bindings {
            c.current.remove(&id);
        }
        for name in edit.drop_history {
            c.history.remove(&name);
        }
        for id in edit.drop_intents {
            c.pending.remove(&id);
        }
        c.highwater = changes.highwater;
        for slot in changes.current {
            c.current.insert(slot.id, slot.binding);
        }
        for entry in changes.history {
            c.history.insert(entry.name.clone(), entry);
        }
        for intent in changes.pending {
            c.pending.insert(intent.id, intent);
        }
        for wire in edit.rows {
            let row = descriptor_from_wire(wire).map_err(invalid)?;
            self.rows.insert(row.block_slab_id, row);
        }

        Ok(())
    }
}

pub(super) fn load(
    root: &Path,
    marker: &[u8],
    tally: &mut BlockStoreReadTally,
) -> Result<State, BlockStoreError> {
    let head = marker
        .strip_prefix(FORMAT)
        .filter(|h| h.len() == 13)
        .ok_or_else(|| invalid("invalid slab index head"))?;
    let slot = head[0];
    let length =
        usize::try_from(u64::from_le_bytes(head[1..9].try_into().unwrap())).map_err(invalid)?;
    if slot > 1 || length == 0 || crate::checksum::crc32c(&head[..9]).to_le_bytes() != head[9..] {
        return Err(invalid("damaged slab index head").into());
    }
    let bytes =
        read_block_store_file(&path(root, slot), tally)?.into_bytes_charged_to_the_process_only();
    let log = bytes
        .get(..length)
        .ok_or_else(|| invalid("missing committed slab index bytes"))?;
    let mut state = State::default();
    let mut offset = 0;
    while offset < length {
        let (edit, end) = decode_framed_at::<Edit>(log, offset).map_err(invalid)?;
        state.apply(edit)?;
        offset = end;
    }
    state.catalog.validate().map_err(invalid)?;
    Ok(state)
}

#[derive(Debug)]
pub(super) struct PhysicalIndex {
    pub log: LocalIndexLogStore,
    home: OnceLock<u64>,
    standalone: std::sync::atomic::AtomicBool,
}

#[derive(Clone, PartialEq, Message)]
struct PhysicalMeta {
    #[prost(message, required, tag = "1")]
    namespace: WireCatalog,
    #[prost(message, repeated, tag = "2")]
    unowned: Vec<WireSlabDescriptor>,
}

impl PhysicalIndex {
    pub fn new(log: LocalIndexLogStore, standalone: bool) -> Self {
        Self {
            log,
            home: OnceLock::new(),
            standalone: std::sync::atomic::AtomicBool::new(standalone),
        }
    }

    pub fn attach_engine(&self) -> LocalIndexLogStore {
        self.standalone
            .store(false, std::sync::atomic::Ordering::Release);
        self.log.clone()
    }

    pub fn ready(&self) -> bool {
        self.home.get().is_some()
    }

    pub fn recover(&self) -> Result<Option<State>, BlockStoreError> {
        let mut recovered = None;
        for shard in self.log.logged_shards().map_err(invalid)? {
            let Some(bytes) = self.log.physical_namespace(shard).map_err(invalid)? else {
                continue;
            };
            let meta = PhysicalMeta::decode(bytes.as_slice()).map_err(invalid)?;
            let catalog = Catalog::from_wire(meta.namespace).map_err(invalid)?;
            let mut rows = Rows::new();
            for raw in meta.unowned {
                let row = descriptor_from_wire(raw).map_err(invalid)?;
                if row.owner_shard_id.is_some() || rows.insert(row.block_slab_id, row).is_some() {
                    return Err(invalid("invalid unowned slab in Index meta").into());
                }
            }
            self.home
                .set(shard)
                .map_err(|_| invalid("multiple Index logs claim physical ownership"))?;
            recovered = Some(State { rows, catalog });
        }
        Ok(recovered)
    }

    pub fn publish(
        &self,
        slabs: &Rows,
        catalog: &Catalog,
        stats: &mut BlockStoreStats,
    ) -> Result<(), BlockStoreError> {
        let shard = match self.home.get().copied() {
            Some(id) => id,
            None => {
                let id = catalog
                    .pending
                    .values()
                    .find_map(|p| p.owner())
                    .or_else(|| slabs.values().find_map(|s| s.owner_shard_id))
                    .or(self.log.logged_shards().map_err(invalid)?.first().copied())
                    .unwrap_or(0);
                id
            }
        };
        let bytes = PhysicalMeta {
            namespace: catalog.to_wire()?,
            unowned: slabs
                .values()
                .filter(|r| r.owner_shard_id.is_none())
                .map(descriptor_to_wire)
                .collect(),
        }
        .encode_to_vec();
        #[cfg(test)]
        ns::note_publication();
        #[cfg(test)]
        catalog_publication::publication_error("temp_sync")?;
        let sequence = self
            .log
            .set_physical_namespace(shard, bytes)
            .map_err(invalid)?;
        self.home.get_or_init(|| shard);
        slab_manifest::note_index_write();
        #[cfg(test)]
        ns::note_metadata_sync();
        #[cfg(test)]
        catalog_publication::publication_error("directory_sync")?;
        stats.slab_manifest_writes = stats.slab_manifest_writes.saturating_add(1);
        // Only a standalone block store owns its entire log. Normal engine
        // reclamation requires the shard's checkpoint and WAL proofs.
        if self.standalone.load(std::sync::atomic::Ordering::Acquire)
            && sequence % 128 == 0
            && self.log.piece_count(shard) > 1
        {
            self.log
                .gc_before_sequence(shard, sequence)
                .map_err(invalid)?;
        }
        Ok(())
    }
}

pub(super) fn retire_legacy(root: &Path) -> Result<(), BlockStoreError> {
    // The Index barrier precedes every unlink. Retry after a crash with either
    // the old head or either superseded segment still present.
    let mut changed = false;
    for old in [ns::marker(root), path(root, 0), path(root, 1)] {
        if !crate::served_storage::try_exists(&old)? {
            continue;
        }
        match crate::served_storage::remove(&old) {
            Ok(()) => changed = true,
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
        }
    }
    if changed {
        ns::sync_dir(root)?;
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn current(root: &Path) -> Result<Option<State>, BlockStoreError> {
    PhysicalIndex::new(LocalIndexLogStore::new(root.join("indexlogs")), true).recover()
}

#[cfg(test)]
pub(super) fn legacy(root: &Path) {
    let dir = root.join("indexlogs");
    if dir.is_dir() {
        std::fs::rename(dir, root.join("fixture-saved-index")).unwrap();
    }
    std::fs::write(ns::marker(root), ns::FORMAT).unwrap();
}

#[cfg(test)]
pub(super) fn active_path(root: &Path) -> PathBuf {
    let log = LocalIndexLogStore::new(root.join("indexlogs"));
    log.active_path_for_test(log.logged_shards().unwrap().first().copied().unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io::Write;

    #[test]
    fn migrate_v2_then_reopen_without_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = BlockStore::new(root);
        store.install_slab(7, b"preserved").unwrap();
        drop(store);
        let state = current(root).unwrap().unwrap();
        let old = slab_manifest_wire::encode_slab_manifest_with_identity(
            state.rows.values(),
            &state.catalog,
        )
        .unwrap();
        legacy(root);
        fs::write(slab_manifest_path(root), &old).unwrap();
        let store = BlockStore::new(root);
        assert_eq!(store.read_slab(7).unwrap(), b"preserved");
        assert!(!slab_manifest_path(root).exists());
        drop(store);
        let store = BlockStore::new(root);
        assert_eq!(store.read_slab(7).unwrap(), b"preserved");
        store.install_slab(7, b"replacement").unwrap();
        drop(store);
        // Simulate a crash after head publication but before legacy cleanup.
        fs::write(slab_manifest_path(root), old).unwrap();
        assert_eq!(BlockStore::new(root).read_slab(7).unwrap(), b"replacement");
        assert!(!slab_manifest_path(root).exists());
    }

    #[test]
    fn interrupted_upgrade_retains_the_original_until_the_head_is_durable() {
        for phase in ["temp_sync", "directory_sync"] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let store = BlockStore::new(root);
            store.install_slab(11, b"original").unwrap();
            drop(store);
            let state = current(root).unwrap().unwrap();
            let old = slab_manifest_wire::encode_slab_manifest_with_identity(
                state.rows.values(),
                &state.catalog,
            )
            .unwrap();
            legacy(root);
            fs::write(slab_manifest_path(root), &old).unwrap();
            catalog_publication::PUBLICATION_ERROR.with(|slot| slot.set(Some(phase)));
            let failed = BlockStore::new(root);
            catalog_publication::PUBLICATION_ERROR.with(|slot| slot.set(None));
            assert!(failed.read_slab(11).is_err());
            drop(failed);
            assert_eq!(fs::read(slab_manifest_path(root)).unwrap(), old);
            let reopened = BlockStore::new(root);
            assert_eq!(reopened.read_slab(11).unwrap(), b"original");
            assert!(!slab_manifest_path(root).exists());
        }
    }

    #[test]
    fn old_journal_upgrades_only_its_committed_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = BlockStore::new(root);
        store.install_slab(17, b"legacy").unwrap();
        drop(store);
        let old = current(root).unwrap().unwrap();
        legacy(root);
        let edit = Edit {
            changes: old.catalog.to_wire().unwrap(),
            rows: old.rows.values().map(descriptor_to_wire).collect(),
            ..Default::default()
        };
        let mut data = encode_framed(&edit);
        let mut head = FORMAT.to_vec();
        head.push(1);
        head.extend_from_slice(&(data.len() as u64).to_le_bytes());
        head.extend_from_slice(&crate::checksum::crc32c(&head[FORMAT.len()..]).to_le_bytes());
        data.extend_from_slice(b"incomplete");
        fs::write(path(root, 1), data).unwrap();
        fs::write(path(root, 0), b"inactive").unwrap();
        fs::write(ns::marker(root), head).unwrap();
        let store = BlockStore::new(root);
        assert_eq!(store.read_slab(17).unwrap(), b"legacy");
        assert!(!ns::marker(root).exists());
        assert!(!path(root, 0).exists() && !path(root, 1).exists());
        drop(store);
        assert_eq!(BlockStore::new(root).read_slab(17).unwrap(), b"legacy");
    }

    #[test]
    fn an_engine_roll_uses_the_owning_shards_existing_log() {
        let dir = tempfile::tempdir().unwrap();
        let blocks = dir.path().join("blocks");
        let indexes = dir.path().join("indexes");
        let open = || {
            crate::engine::TemporalEngine::with_local_dirs(
                1 << 20,
                dir.path().join("cache"),
                &blocks,
                &indexes,
            )
        };
        let engine = open();
        engine.load_shard(37);
        let store = engine.block_store();
        let address = store
            .append_block_of_object_for_shard(37, b"one", None, None, 0)
            .unwrap();
        store.roll_slab_for_shard(37).unwrap();
        store.sync_durable().unwrap();
        let log = engine.index_log_store();
        log.refresh_meta(37).unwrap();
        log.set_dumped_wal_sequence(37, 0, 0).unwrap();
        assert_eq!(
            log.logged_shards().unwrap().into_iter().collect::<Vec<_>>(),
            vec![37]
        );
        log.gc_before_sequence(37, u64::MAX).unwrap();
        assert!(log.physical_namespace(37).unwrap().is_some());
        assert!(!blocks.join("indexlogs").exists());
        assert!(!ns::marker(&blocks).exists());
        assert!(!path(&blocks, 0).exists() && !path(&blocks, 1).exists());
        drop(store);
        drop(engine);
        let reopened = open();
        reopened.load_shard(37);
        assert_eq!(reopened.block_store().read(&address).unwrap(), b"one");
    }

    #[test]
    fn matrixobject_slab_index_rejects_remount_at_capture_and_after_publish() {
        use crate::served_storage as storage;
        use storage::{serve_root_from_object_store_batched, stop_serving_root};
        struct Reset(std::path::PathBuf);
        impl Drop for Reset {
            fn drop(&mut self) {
                catalog_publication::PUBLICATION_HOOK.with(|h| { h.borrow_mut().take(); });
                stop_serving_root(&self.0);
            }
        }
        for phase in ["captured", "after_physical_index"] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let backend = storage::tests::matrixobject();
            serve_root_from_object_store_batched(root, backend.clone(), "slab-index/").unwrap();
            let _reset = Reset(root.to_owned());
            let store = BlockStore::new(root);
            store.install_slab(3, b"safe").unwrap();
            let last = || {
                let log = LocalIndexLogStore::new(root.join("indexlogs"));
                let shards = log.logged_shards().unwrap();
                assert_eq!(shards.len(), 1);
                log.stats(*shards.first().unwrap()).last_sequence
            };
            let before = last();
            assert!(before > 0);
            let same = root.to_owned();
            let target = backend.clone();
            catalog_publication::PUBLICATION_HOOK.with(|h| {
                *h.borrow_mut() = Some((phase, Box::new(move || {
                    serve_root_from_object_store_batched(&same, target, "slab-index/").unwrap();
                })));
            });
            assert!(store.catalog().persist_slab_manifest_counted().is_err(), "{phase}");
            assert!(catalog_publication::PUBLICATION_HOOK.with(|h| h.borrow().is_none()));
            let after = last();
            if phase == "captured" {
                assert_eq!(after, before);
            } else {
                assert!(after > before);
            }
            assert!(store.catalog().persist_slab_manifest_counted().is_err());
            assert_eq!(last(), after);
            drop(store);
            let next = BlockStore::new(root);
            assert_eq!(next.read_slab(3).unwrap(), b"safe");
            next.install_slab(4, b"next").unwrap();
            drop(next);
            stop_serving_root(root);
            let fresh = tempfile::tempdir().unwrap();
            serve_root_from_object_store_batched(fresh.path(), backend, "slab-index/").unwrap();
            let _fresh = Reset(fresh.path().to_owned());
            let reopened = BlockStore::new(fresh.path());
            assert_eq!(reopened.read_slab(3).unwrap(), b"safe");
            assert_eq!(reopened.read_slab(4).unwrap(), b"next");
        }
    }

    #[test]
    fn torn_index_tail_and_committed_damage() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = BlockStore::new(root);
        store.install_slab(3, b"safe").unwrap();
        drop(store);
        let log = active_path(root);
        let prefix = fs::read(&log).unwrap();
        assert!(!ns::marker(root).exists());
        assert!(!path(root, 0).exists() && !path(root, 1).exists());
        fs::OpenOptions::new()
            .append(true)
            .open(&log)
            .unwrap()
            .write_all(&prefix[..5])
            .unwrap();
        let reopened = BlockStore::new(root);
        assert_eq!(reopened.read_slab(3).unwrap(), b"safe");
        reopened.install_slab(4, b"more").unwrap();
        drop(reopened);
        assert_eq!(BlockStore::new(root).read_slab(4).unwrap(), b"more");
        assert!(!slab_manifest_path(root).exists());
        let mut bytes = fs::read(&log).unwrap();
        let payload = bytes.len() - 6;
        bytes[payload] ^= 1;
        fs::write(&log, &bytes).unwrap();
        assert!(BlockStore::new(root).read_slab(3).is_err());
        assert_eq!(fs::read(log).unwrap(), bytes);
    }
}

#[cfg(test)]
pub(super) fn snapshot(root: &Path) -> (BlockStoreSlabManifest, Catalog) {
    let state = current(root).unwrap().unwrap();
    (
        BlockStoreSlabManifest {
            version: 2,
            slabs: state.rows.into_values().collect(),
        },
        state.catalog,
    )
}
