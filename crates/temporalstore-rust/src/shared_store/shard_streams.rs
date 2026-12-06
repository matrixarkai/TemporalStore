// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};

use crate::durable_log::{DurableLog, DurableLogs, LogError, LogFence, LogOptions,
    LogResult, ObjectSegments, SegmentStorage, ShardLogNames, FENCE_MAX_BYTES};
use crate::types::ShardId;
use temporalstore_snapshot::object_store::ObjectStore;

use super::{encode_shard_lease, SharedStoreReplicationError, SharedStoreReplicator, ShardLease};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Family { Wal, Index, Slab(u64) }

type WriterSlot = Mutex<Weak<DurableLog>>;

/// Issued only after the existing durable shard-lease CAS succeeds.
/// Its lifetime is one owner load. Consumers, not the directory, retain writer buffers.
pub(crate) struct AcquiredShardStreams {
    shard: ShardId,
    load_version: u64,
    prefix: String,
    names: ShardLogNames,
    logs: Arc<DurableLogs>,
    fence: LogFence,
    options: LogOptions,
    writers: Mutex<BTreeMap<Family, Arc<WriterSlot>>>,
}

impl AcquiredShardStreams {
    pub(super) async fn acquire<O: ObjectStore + 'static>(
        replicator: &SharedStoreReplicator<O>,
        shard: ShardId,
        load_version: u64,
        owner: String,
        options: LogOptions,
    ) -> Result<Self, SharedStoreReplicationError> {
        let data = encode_shard_lease(&ShardLease { load_version, owner: owner.clone() })?;
        if options.read_only || data.len() > FENCE_MAX_BYTES {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput,
                "a stream writer needs writable options and a bounded shard lease").into());
        }
        if replicator.fence.as_ref().is_some_and(|configured|
            configured.load_version != load_version || configured.owner != owner)
        {
            return Err(SharedStoreReplicationError::StoreConditionFailed {
                detail: "the requested stream owner differs from the configured shard fence".to_string(),
            });
        }
        replicator.acquire_shard_lease(shard, load_version, owner).await?;
        let store: Arc<dyn ObjectStore> = replicator.object_store.clone();
        let logs = Arc::new(DurableLogs::new(SegmentStorage::MatrixObject(ObjectSegments::new(store, ""))));
        Ok(Self {
            shard, load_version,
            prefix: format!("streams/{}/", hex::encode(replicator.cluster_id.as_bytes())),
            names: ShardLogNames::new(shard), logs,
            fence: LogFence { name: replicator.lease_key(shard), data },
            options, writers: Mutex::new(BTreeMap::new()),
        })
    }

    pub(crate) fn shard_id(&self) -> ShardId { self.shard }
    pub(crate) fn load_version(&self) -> u64 { self.load_version }

    fn name(&self, family: Family) -> String {
        let suffix = match family {
            Family::Wal => self.names.wal(),
            Family::Index => self.names.index(),
            Family::Slab(id) => self.names.slab(id),
        };
        format!("{}{suffix}", self.prefix)
    }

    fn check_lease(&self) -> LogResult<()> {
        let current = self.logs.get_fence(&self.fence.name)?;
        if current.as_deref() != Some(self.fence.data.as_slice()) {
            return Err(LogError::Fenced { name: self.fence.name.clone(),
                detail: "the acquired shard lease no longer holds its exact bytes".to_string() });
        }
        Ok(())
    }

    fn writer(&self, family: Family) -> LogResult<Arc<DurableLog>> {
        let slot = self.writers.lock().expect("shard stream directory poisoned")
            .entry(family).or_insert_with(|| Arc::new(Mutex::new(Weak::new()))).clone();
        let mut writer = slot.lock().expect("shard stream slot poisoned");
        if let Some(log) = writer.upgrade() {
            return if log.is_fenced() { Err(LogError::Stale) } else { Ok(log) };
        }
        // No directory lock spans the lease read or the log's open and recovery I/O.
        let result = self.check_lease().and_then(|()|
            self.logs.open_log(&self.fence, &self.name(family), self.options.clone()));
        if let Ok(log) = &result { *writer = Arc::downgrade(log); }
        drop(writer);
        if result.is_err() { self.retire_failed_slot(family, slot); }
        result
    }

    fn retire_failed_slot(&self, family: Family, slot: Arc<WriterSlot>) {
        let mut writers = self.writers.lock().expect("shard stream directory poisoned");
        if writers.get(&family).is_some_and(|current| Arc::ptr_eq(current, &slot)) {
            if Arc::strong_count(&slot) == 2
                && slot.try_lock().is_ok_and(|writer| writer.strong_count() == 0)
            {
                let retired = writers.remove(&family);
                drop(writers);
                drop(retired);
                drop(slot);
                return;
            }
            // The map still owns this slot. Dispose of our alias before another
            // failed opener can decide whether it is the final caller.
            drop(slot);
            return;
        }
        drop(writers);
        drop(slot);
    }

    pub(crate) fn open_wal(&self) -> LogResult<Arc<DurableLog>> { self.writer(Family::Wal) }
    pub(crate) fn open_index(&self) -> LogResult<Arc<DurableLog>> { self.writer(Family::Index) }
    pub(crate) fn open_slab(&self, slab: u64) -> LogResult<Arc<DurableLog>> { self.writer(Family::Slab(slab)) }

    /// Existing writers retain their normal metadata-boundary fence checks. This reader
    /// open checks ownership but does not grant it or create another writer.
    fn reader(&self, family: Family) -> LogResult<Arc<DurableLog>> {
        self.check_lease()?;
        self.logs.open_log(&self.fence, &self.name(family),
            LogOptions { read_only: true, ..self.options.clone() })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use temporalstore_snapshot::object_store::{FileObjectStore, ObjectStoreError};

    fn quiet() -> LogOptions { LogOptions { flush_interval: None, ..LogOptions::default() } }

    async fn check_families<O: ObjectStore + 'static>(store: Arc<O>) {
        let replica = SharedStoreReplicator::new("cluster/one", store.clone());
        let owner = replica.acquire_shard_streams(7, 3, "owner-a", quiet()).await.unwrap();
        let peer = replica.acquire_shard_streams(8, 1, "owner-b", quiet()).await.unwrap();
        assert_eq!((owner.shard_id(), owner.load_version()), (7, 3));
        assert_eq!(store.get(&replica.lease_key(7)).await.unwrap().as_ref(), owner.fence.data.as_slice());
        assert!(!owner.prefix.contains(".."));
        assert_ne!(owner.name(Family::Wal), peer.name(Family::Wal));
        let logs = [owner.open_wal().unwrap(), owner.open_index().unwrap(), owner.open_slab(11).unwrap(),
            peer.open_wal().unwrap(), peer.open_index().unwrap(), peer.open_slab(11).unwrap()];
        let weak_writer = Arc::downgrade(&logs[0]);
        assert!(Arc::ptr_eq(&logs[0], &owner.open_wal().unwrap()));
        assert!(Arc::ptr_eq(&logs[2], &owner.open_slab(11).unwrap()));
        let families = [Family::Wal, Family::Index, Family::Slab(11)];
        for (index, log) in logs.iter().enumerate() {
            let payload = format!("family-{index}").into_bytes();
            let id = log.append_durable(&payload).unwrap();
            assert_eq!(log.read_record(id).unwrap(), payload);
            log.close().unwrap();
            let context = if index < 3 { &owner } else { &peer };
            let reader = context.reader(families[index % 3]).unwrap();
            assert_eq!(reader.records(0, u64::MAX).unwrap(), vec![(id, payload)]);
        }
        let expected = logs[0].records(0, u64::MAX).unwrap();
        drop(logs);
        assert!(weak_writer.upgrade().is_none(), "the directory must not retain an old writer buffer");
        let reopened = owner.open_wal().unwrap();
        assert_eq!(reopened.records(0, u64::MAX).unwrap(), expected);
        assert!(!store.list(&owner.prefix).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn acquired_lease_binds_all_three_families_and_keeps_shards_independent() {
        let dir = tempfile::tempdir().unwrap();
        check_families(Arc::new(FileObjectStore::new(dir.path()))).await;
        use matrixobjectstore_rs::net::InProcessDoor;
        use temporalstore_snapshot::object_store::{NetworkedMatrixObject, DEFAULT_HTTP_BUCKET};
        use crate::matrixobject_test_plane::{gateway_over, Shared};
        let cluster = Arc::new(Mutex::new(Shared::default()));
        let gateway = gateway_over(&cluster, DEFAULT_HTTP_BUCKET);
        let store = NetworkedMatrixObject::direct(Arc::new(InProcessDoor::new(Arc::new(gateway))), DEFAULT_HTTP_BUCKET);
        check_families(Arc::new(store)).await;
    }

    #[tokio::test]
    async fn takeover_refuses_old_cold_opens_but_not_the_peer_shard() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileObjectStore::new(dir.path()));
        let replica = SharedStoreReplicator::new("takeover", store);
        let old = replica.acquire_shard_streams(7, 1, "a", quiet()).await.unwrap();
        let peer = replica.acquire_shard_streams(8, 1, "peer", quiet()).await.unwrap();
        let wal = old.open_wal().unwrap();
        let first = wal.append_durable(b"before").unwrap();
        let current = replica.acquire_shard_streams(7, 2, "b", quiet()).await.unwrap();
        assert!(matches!(old.open_index(), Err(LogError::Fenced { .. })));
        assert!(matches!(old.open_slab(11), Err(LogError::Fenced { .. })));
        let next = current.open_wal().unwrap();
        assert_eq!(next.read_record(first).unwrap(), b"before");
        let second = next.append_durable(b"after").unwrap();
        assert!(second > first);
        assert_eq!(next.read_record(second).unwrap(), b"after");
        let other = peer.open_index().unwrap();
        let id = other.append_durable(b"peer").unwrap();
        assert_eq!(other.read_record(id).unwrap(), b"peer");
        assert!(matches!(replica.acquire_shard_streams(7, 2, "read-back-is-not-acquisition", quiet()).await,
            Err(SharedStoreReplicationError::StaleOwnership { .. })));
    }

    #[tokio::test]
    async fn invalid_binding_options_do_not_claim_a_lease() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileObjectStore::new(dir.path()));
        let replica = SharedStoreReplicator::new("invalid", store.clone());
        let invalid_path = SharedStoreReplicator::new("cluster/../one", store.clone());
        assert!(invalid_path.acquire_shard_streams(7, 1, "a", quiet()).await.is_err());
        assert!(store.list("streams/").await.unwrap().is_empty(),
            "a rejected lease path must not issue a stream writer");
        assert!(replica.acquire_shard_streams(7, 1, "a", LogOptions { read_only: true, ..quiet() }).await.is_err());
        assert!(replica.acquire_shard_streams(7, 1, "x".repeat(FENCE_MAX_BYTES), quiet()).await.is_err());
        assert!(replica.clone().with_fence(1, "configured")
            .acquire_shard_streams(7, 2, "different", quiet()).await.is_err());
        assert!(matches!(store.get(&replica.lease_key(7)).await, Err(ObjectStoreError::NotFound(_))));
        let actual = replica.acquire_shard_streams(7, 1, "a", quiet()).await.unwrap();
        store.put(&replica.lease_key(7), Bytes::new()).await.unwrap();
        assert!(matches!(actual.open_wal(), Err(LogError::Fenced { .. })));
        assert!(matches!(actual.open_index(), Err(LogError::Fenced { .. })));
        assert!(matches!(actual.open_slab(11), Err(LogError::Fenced { .. })));
        for slab in 12..268 {
            assert!(matches!(actual.open_slab(slab), Err(LogError::Fenced { .. })));
        }
        assert!(actual.writers.lock().unwrap().is_empty());
        assert!(store.list(&actual.prefix).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn competing_acquisitions_issue_only_one_stream_context() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileObjectStore::new(dir.path()));
        let a = SharedStoreReplicator::new("race", store.clone());
        let b = SharedStoreReplicator::new("race", store.clone());
        let (a, b) = tokio::join!(a.acquire_shard_streams(7, 1, "a", quiet()),
            b.acquire_shard_streams(7, 1, "b", quiet()));
        assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
        let (winner, loser) = match (a, b) { (Ok(winner), Err(loser)) | (Err(loser), Ok(winner)) => (winner, loser),
            _ => panic!("exactly one lease must be acquired") };
        assert!(matches!(loser, SharedStoreReplicationError::StaleOwnership { .. }
            | SharedStoreReplicationError::StoreConditionFailed { .. }));
        assert_eq!(store.get(&winner.fence.name).await.unwrap().as_ref(), winner.fence.data.as_slice());
        let log = winner.open_index().unwrap();
        let id = log.append_durable(b"winner").unwrap();
        assert_eq!(log.read_record(id).unwrap(), b"winner");
    }

    #[tokio::test]
    async fn cold_stream_open_does_not_hold_the_directory_or_the_peer() {
        use std::sync::mpsc;
        use std::time::{Duration, Instant};
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileObjectStore::new(dir.path()));
        let replica = SharedStoreReplicator::new("independent", store);
        let owner = replica.acquire_shard_streams(7, 1, "a", quiet()).await.unwrap();
        let peer = replica.acquire_shard_streams(8, 1, "b", quiet()).await.unwrap();
        let slot = Arc::new(Mutex::new(Weak::new()));
        owner.writers.lock().unwrap().insert(Family::Wal, Arc::clone(&slot));
        std::thread::scope(|scope| {
            let held = slot.lock().unwrap();
            let (done, waiting) = mpsc::channel();
            let owner_ref = &owner;
            let worker = scope.spawn(move || { done.send(owner_ref.open_wal()).unwrap(); });
            let deadline = Instant::now() + Duration::from_secs(3);
            while Arc::strong_count(&slot) != 3 {
                assert!(Instant::now() < deadline, "the opener never reached its stream slot");
                std::thread::yield_now();
            }
            loop {
                match owner.writers.try_lock() {
                    Ok(directory) => {
                        drop(directory);
                        break;
                    }
                    Err(std::sync::TryLockError::WouldBlock) => {
                        assert!(Instant::now() < deadline, "the directory stayed locked while its opener waited");
                        std::thread::yield_now();
                    }
                    Err(error) => panic!("stream directory poisoned: {error}"),
                }
            }
            let (done, completed) = mpsc::channel();
            let owner_ref = &owner;
            let peer_ref = &peer;
            let independent = scope.spawn(move || {
                for log in [owner_ref.open_index().unwrap(), peer_ref.open_wal().unwrap()] {
                    let id = log.append_durable(b"independent").unwrap();
                    assert_eq!(log.read_record(id).unwrap(), b"independent");
                }
                done.send(()).unwrap();
            });
            completed.recv_timeout(Duration::from_secs(3)).expect("independent streams must progress before release");
            assert!(matches!(waiting.try_recv(), Err(mpsc::TryRecvError::Empty)));
            drop(held);
            let log = waiting.recv_timeout(Duration::from_secs(3)).unwrap().unwrap();
            let id = log.append_durable(b"selected").unwrap();
            assert_eq!(log.read_record(id).unwrap(), b"selected");
            worker.join().unwrap();
            independent.join().unwrap();
        });
    }
}
