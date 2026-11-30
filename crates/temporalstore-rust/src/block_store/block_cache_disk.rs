// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE BLOCK CACHE'S DISK TIER: THE SAME SEGMENTED LRU, OVER A KEY-VALUE STORE ON THE DEVICE.
//!
//! The policy is the memory tier's ([`super::block_cache_slru`]), sized to the disk capacity. An
//! entry in it is either a block still held in memory -- put there by a memory eviction, before any
//! write reached the device -- or a block whose bytes are on the device. Only the block cache's
//! writer puts bytes on the device, and only for a key the device does not already hold.
//!
//! A lookup reads the device and steps the policy. A key the device holds and the policy has
//! forgotten goes back into the policy. A key the policy holds as a device entry and the device
//! cannot produce is read once more (a write may have been landing) and is a miss if still absent.
//! An entry the policy drops or evicts has its bytes deleted from the device.

use std::path::Path;
use std::sync::Arc;

use super::block_cache_slru::{Evicted, SlruTier};

/// Where a disk-tier hit was served from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DiskHit {
    /// Read from the device: the block goes back into memory.
    Device,
    /// Still held in memory by the disk tier's policy: nothing to promote.
    Held,
}

pub(crate) struct DiskTier {
    policy: SlruTier,
    db: Arc<rocksdb::DB>,
}

impl std::fmt::Debug for DiskTier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiskTier").field("policy", &self.policy).finish_non_exhaustive()
    }
}

fn delete_all(db: &rocksdb::DB, dropped: Vec<Evicted>) {
    for (key, _) in dropped {
        let _ = db.delete(key.as_bytes());
    }
}

impl DiskTier {
    /// A disk tier of `capacity` bytes whose store lives under `dir` (expected empty).
    pub(crate) fn open(dir: &Path, capacity: usize, maintainer: bool) -> Result<Self, String> {
        let mut options = rocksdb::Options::default();
        options.create_if_missing(true);
        let db = Arc::new(rocksdb::DB::open(&options, dir).map_err(|error| error.to_string())?);
        let dropped_db = Arc::clone(&db);
        let policy = SlruTier::with_drop(
            capacity,
            maintainer,
            Some(Box::new(move |dropped| delete_all(&dropped_db, dropped))),
        );
        Ok(Self { policy, db })
    }

    fn delete_evicted(&self, evicted: Vec<Evicted>) {
        delete_all(&self.db, evicted);
    }

    /// Whether the policy holds `key`, without stepping it.
    pub(crate) fn holds(&self, key: &str) -> bool {
        self.policy.peek(key)
    }

    /// Whether the device holds `key`.
    pub(crate) fn device_holds(&self, key: &str) -> bool {
        matches!(self.db.get_pinned(key.as_bytes()), Ok(Some(_)))
    }

    /// A memory eviction: the block enters the policy still held in memory. Nothing is written.
    pub(crate) fn put_held(&self, key: Arc<str>, block: Arc<[u8]>) {
        let size = block.len();
        let evicted = self.policy.put_entry(key, Some(block), size);
        self.delete_evicted(evicted);
    }

    /// The writer: puts the block on the device unless it is there already, and files it in the
    /// policy as a device entry. `false` when the device already held it.
    pub(crate) fn write(&self, key: Arc<str>, block: &[u8]) -> bool {
        if self.device_holds(&key) {
            return false;
        }
        if self.db.put(key.as_bytes(), block).is_err() {
            return false;
        }
        let evicted = self.policy.put_entry(key, None, block.len());
        self.delete_evicted(evicted);
        true
    }

    /// The block under `key` and where it came from.
    pub(crate) fn get(&self, key: &str) -> Option<(Arc<[u8]>, DiskHit)> {
        let stored = self.db.get(key.as_bytes()).ok().flatten();
        let held = self.policy.lookup(key);
        match (stored, held) {
            (Some(bytes), held) => {
                if held.is_none() {
                    let size = bytes.len();
                    let evicted = self.policy.put_entry(Arc::from(key), None, size);
                    self.delete_evicted(evicted);
                }
                Some((Arc::from(bytes), DiskHit::Device))
            }
            (None, Some(Some(block))) => Some((block, DiskHit::Held)),
            (None, Some(None)) => {
                let again = self.db.get(key.as_bytes()).ok().flatten()?;
                Some((Arc::from(again), DiskHit::Device))
            }
            (None, None) => None,
        }
    }

    pub(crate) fn delete(&self, key: &str) {
        self.policy.remove(key);
        let _ = self.db.delete(key.as_bytes());
    }

    pub(crate) fn policy_used(&self) -> usize {
        self.policy.used()
    }

    #[cfg(test)]
    pub(crate) fn maintain_now(&self) {
        self.policy.maintain_now();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(byte: u8) -> Arc<[u8]> {
        Arc::from(vec![byte; 100])
    }

    /// A HELD BLOCK IS SERVED FROM MEMORY UNTIL THE WRITER PUTS IT ON THE DEVICE; THEN IT IS READ
    /// FROM THE DEVICE.
    #[test]
    fn a_held_block_is_served_from_memory_and_a_written_one_from_the_device() {
        let dir = tempfile::tempdir().unwrap();
        let disk = DiskTier::open(dir.path(), 1 << 20, false).unwrap();
        disk.put_held(Arc::from("k"), block(1));
        assert!(disk.holds("k") && !disk.device_holds("k"));
        assert_eq!(disk.get("k").map(|(bytes, hit)| (bytes.len(), hit)), Some((100, DiskHit::Held)));
        assert!(disk.write(Arc::from("k"), &block(1)));
        assert!(disk.device_holds("k"));
        assert!(!disk.write(Arc::from("k"), &block(1)), "a second write of a key the device holds");
        assert_eq!(disk.get("k").map(|(bytes, hit)| (bytes.len(), hit)), Some((100, DiskHit::Device)));
    }

    /// AN ENTRY THE POLICY EVICTS HAS ITS BYTES DELETED FROM THE DEVICE.
    #[test]
    fn an_evicted_entry_leaves_the_device() {
        let dir = tempfile::tempdir().unwrap();
        // 200 bytes: one segment that holds one 101-byte entry.
        let disk = DiskTier::open(dir.path(), 200, false).unwrap();
        assert!(disk.write(Arc::from("a"), &block(1)));
        assert!(disk.write(Arc::from("b"), &block(2)));
        assert!(!disk.device_holds("a"), "the evicted entry's bytes stayed on the device");
        assert!(disk.device_holds("b"));
        assert!(disk.policy_used() <= 200);
    }

    /// A DELETE REMOVES THE ENTRY AND ITS BYTES.
    #[test]
    fn a_deleted_block_is_gone_from_both() {
        let dir = tempfile::tempdir().unwrap();
        let disk = DiskTier::open(dir.path(), 1 << 20, false).unwrap();
        disk.write(Arc::from("k"), &block(1));
        disk.delete("k");
        assert!(!disk.holds("k") && !disk.device_holds("k"));
        assert!(disk.get("k").is_none());
    }
}
