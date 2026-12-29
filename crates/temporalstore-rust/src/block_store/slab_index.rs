// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The store-wide part of the Index. Owned descriptors already go to shard
//! index logs. Standalone stores also need binding changes and undo records
//! before any shard is loaded. Commit a prefix of one of two bounded logs
//! through the existing identity marker. Old readers reject its new version.
use super::durable_namespace::{self as ns, Catalog, DiskCatalog, Slot};
use super::durable_namespace_wire::{catalog_from_wire, catalog_to_wire, WireCatalog};
use super::slab_manifest_wire::{descriptor_from_wire, descriptor_to_wire, WireSlabDescriptor};
use super::*;
use crate::record_framing::{decode_framed_at, encode_framed};
use crate::served_storage as storage;
use std::io::{self, Write};
use std::path::Path;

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

fn removed<K: Ord + Clone, V>(old: &BTreeMap<K, V>, new: &BTreeMap<K, V>) -> Vec<K> {
    old.keys()
        .filter(|k| !new.contains_key(*k))
        .cloned()
        .collect()
}

#[derive(Debug, Default)]
pub(super) struct State {
    pub rows: Rows,
    pub catalog: Catalog,
    slot: u8,
    length: usize,
    records: usize,
    head: Vec<u8>,
}

fn invalid(reason: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.to_string())
}

fn path(root: &Path, slot: u8) -> PathBuf {
    root.join(format!("slab-index-{slot}.log"))
}

impl State {
    fn edit(&self, rows: &Rows, next: &Catalog) -> Edit {
        let old = &self.catalog;
        let changes = DiskCatalog {
            highwater: next.highwater,
            current: next
                .current
                .iter()
                .filter(|(id, v)| old.current.get(id) != Some(*v))
                .map(|(&id, v)| Slot {
                    id,
                    binding: v.clone(),
                })
                .collect(),
            pending: next
                .pending
                .values()
                .filter(|v| old.pending.get(&v.id) != Some(*v))
                .cloned()
                .collect(),
            history: next
                .history
                .values()
                .filter(|v| old.history.get(&v.name) != Some(*v))
                .cloned()
                .collect(),
        };
        Edit {
            changes: catalog_to_wire(&changes),
            rows: rows
                .iter()
                .filter(|(id, v)| self.rows.get(id) != Some(*v))
                .map(|(_, v)| descriptor_to_wire(v))
                .collect(),
            drop_rows: removed(&self.rows, rows),
            drop_bindings: removed(&old.current, &next.current),
            drop_history: removed(&old.history, &next.history),
            drop_intents: removed(&old.pending, &next.pending),
        }
    }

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
        self.records += 1;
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
    let mut state = State {
        slot,
        length,
        head: marker.to_vec(),
        ..Default::default()
    };
    let mut offset = 0;
    while offset < length {
        let (edit, end) = decode_framed_at::<Edit>(log, offset).map_err(invalid)?;
        state.apply(edit)?;
        offset = end;
    }
    state.catalog.validate().map_err(invalid)?;
    Ok(state)
}

pub(super) fn current(root: &Path) -> Result<Option<State>, BlockStoreError> {
    match read_block_store_file(&ns::marker(root), &mut BlockStoreReadTally::start())
        .map(|r| r.into_bytes_charged_to_the_process_only())
    {
        Ok(bytes) if bytes == ns::FORMAT => Ok(None),
        Ok(bytes) => load(root, &bytes, &mut BlockStoreReadTally::start()).map(Some),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

pub(super) fn commit(
    root: &Path,
    slabs: &Rows,
    catalog: &Catalog,
    stats: &mut BlockStoreStats,
) -> Result<(), BlockStoreError> {
    publish(root, slabs, catalog, stats, &mut None)
}

// Taking the previous fold before I/O forces a fresh replay after errors.
pub(super) fn publish(
    root: &Path,
    slabs: &Rows,
    catalog: &Catalog,
    stats: &mut BlockStoreStats,
    cache: &mut Option<State>,
) -> Result<(), BlockStoreError> {
    catalog.validate().map_err(invalid)?;
    storage::create_dir_all(root)?;
    let rows = slabs
        .iter()
        .filter(|(_, r)| r.owner_shard_id.is_none())
        .map(|(&k, v)| (k, v.clone()))
        .collect::<Rows>();
    let old = match cache.take() {
        Some(previous) => {
            if read_block_store_file(&ns::marker(root), &mut BlockStoreReadTally::start())?
                .into_bytes_charged_to_the_process_only()
                != previous.head
            {
                return Err(invalid("slab index changed outside its publisher").into());
            }
            previous
        }
        None => current(root)?.unwrap_or_default(),
    };
    // Roll into the inactive slot before changing the head. The live prefix
    // survives any interruption, including a failed sync of the new segment.
    let roll = old.records >= 32 || (old.records > 1 && old.length > 8 * 1024 * 1024);
    let base = if roll {
        State {
            slot: old.slot ^ 1,
            ..Default::default()
        }
    } else {
        old
    };
    let record = encode_framed(&base.edit(&rows, catalog));
    let file_path = path(root, base.slot);
    #[cfg(test)]
    ns::note_publication();
    let mut file = if base.length == 0 {
        storage::create(&file_path)?
    } else {
        let f = storage::open_append_existing(&file_path)?;
        let actual = f.metadata()?.len();
        if actual < base.length as u64 {
            return Err(invalid("lost committed slab index prefix").into());
        }
        if actual > base.length as u64 {
            f.set_len(base.length as u64)?;
        }
        f
    };
    slab_manifest::CountedFileWrites(&mut file).write_all(&record)?;
    #[cfg(test)]
    ns::note_metadata_sync();
    file.sync_all()?;
    drop(file);
    if base.length == 0 {
        ns::sync_dir(root)?;
    }
    let mut head = FORMAT.to_vec();
    head.push(base.slot);
    head.extend_from_slice(&((base.length + record.len()) as u64).to_le_bytes());
    head.extend_from_slice(&crate::checksum::crc32c(&head[FORMAT.len()..]).to_le_bytes());
    let tmp = root.join(format!(".slab-index-{}.tmp", ns::token()));
    let mut out = storage::create_new(&tmp)?;
    out.write_all(&head)?;
    #[cfg(test)]
    catalog_publication::publication_error("temp_sync")?;
    #[cfg(test)]
    ns::note_metadata_sync();
    out.sync_all()?;
    drop(out);
    storage::rename(tmp, ns::marker(root))?;
    #[cfg(test)]
    catalog_publication::publication_error("directory_sync")?;
    ns::sync_dir(root)?;
    *cache = Some(State {
        rows,
        catalog: catalog.clone(),
        slot: base.slot,
        records: base.records + 1,
        length: base.length + record.len(),
        head,
    });
    stats.slab_manifest_writes = stats.slab_manifest_writes.saturating_add(1);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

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
        fs::write(ns::marker(root), ns::FORMAT).unwrap();
        fs::write(slab_manifest_path(root), &old).unwrap();
        let store = BlockStore::new(root);
        assert_eq!(store.read_slab(7).unwrap(), b"preserved");
        assert!(!slab_manifest_path(root).exists());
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
            fs::write(ns::marker(root), ns::FORMAT).unwrap();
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
    fn torn_tail_rollover_and_committed_damage() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = BlockStore::new(root);
        store.install_slab(3, b"safe").unwrap();
        let first = current(root).unwrap().unwrap().slot;
        for _ in 0..32 {
            store.catalog().persist_slab_manifest_counted().unwrap();
        }
        drop(store);
        let state = current(root).unwrap().unwrap();
        assert_ne!(state.slot, first);
        let log = path(root, state.slot);
        fs::OpenOptions::new()
            .append(true)
            .open(&log)
            .unwrap()
            .write_all(b"torn")
            .unwrap();
        let reopened = BlockStore::new(root);
        assert_eq!(reopened.read_slab(3).unwrap(), b"safe");
        reopened.install_slab(4, b"more").unwrap();
        drop(reopened);
        assert_eq!(BlockStore::new(root).read_slab(4).unwrap(), b"more");
        assert!(!slab_manifest_path(root).exists());
        let mut bytes = fs::read(&log).unwrap();
        bytes[2] ^= 1;
        fs::write(log, bytes).unwrap();
        assert!(BlockStore::new(root).read_slab(3).is_err());
    }
}

#[cfg(test)]
pub(super) fn active_path(root: &Path) -> PathBuf {
    path(root, current(root).unwrap().unwrap().slot)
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
