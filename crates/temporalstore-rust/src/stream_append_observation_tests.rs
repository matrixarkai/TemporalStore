// SPDX-License-Identifier: Apache-2.0

use super::*;
use async_trait::async_trait;
use temporalstore_snapshot::object_store::{AppendBlobReceipt, FileObjectStore};

type HookFuture = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;
type Hook = Arc<Mutex<Option<Box<dyn FnOnce() -> HookFuture + Send>>>>;

struct ObservingStore {
    inner: Arc<FileObjectStore>,
    hook: Hook,
    provide_proof: bool,
    fail_after_append: AtomicBool,
    fail_after_swap: AtomicBool,
    limits: Option<AppendObjectLimits>,
}

struct OriginalRange {
    inner: Arc<FileObjectStore>,
    key: String,
    start: u64,
    length: u64,
    checksum: u32,
    hook: Hook,
}

#[async_trait]
impl AppendRangeProof for OriginalRange {
    async fn verify(&self, key: &str, offset: u64, length: u64) -> Result<bool, ObjectStoreError> {
        assert_eq!(key, self.key);
        assert!(length > 0 && offset >= self.start && offset + length <= self.start + self.length);
        let current = self.inner.get_range(key, self.start, self.length).await?;
        if crate::checksum::crc32c(&current) != self.checksum {
            return Err(ObjectStoreError::Io(io::Error::other("original bytes changed")));
        }
        let hook = { self.hook.lock().unwrap().take() };
        if let Some(hook) = hook { hook().await; }
        Ok(true)
    }
}

#[async_trait]
impl ObjectStore for ObservingStore {
    fn append_object_limits(&self) -> Option<AppendObjectLimits> { self.limits }

    async fn put(&self, key: &str, bytes: Bytes) -> Result<(), ObjectStoreError> {
        self.inner.put(key, bytes).await
    }
    async fn append_blob(&self, key: &str, bytes: Bytes) -> Result<AppendBlobReceipt, ObjectStoreError> {
        self.inner.append_blob(key, bytes).await
    }
    async fn append_blob_with_proof(&self, key: &str, bytes: Bytes) -> Result<ObservedAppendBlob, ObjectStoreError> {
        if !self.provide_proof {
            let receipt = self.inner.append_blob(key, bytes).await?;
            return Ok(ObservedAppendBlob { receipt, proof: None });
        }
        let checksum = crate::checksum::crc32c(&bytes);
        let receipt = self.inner.append_blob(key, bytes).await?;
        if self.fail_after_append.swap(false, Ordering::AcqRel) {
            return Err(ObjectStoreError::Io(io::Error::other("injected lost append reply")));
        }
        let proof = Arc::new(OriginalRange {
            inner: self.inner.clone(), key: key.to_owned(), start: receipt.start_offset,
            length: receipt.bytes_written, checksum, hook: self.hook.clone(),
        });
        Ok(ObservedAppendBlob { receipt, proof: Some(proof) })
    }
    async fn compare_and_swap(&self, key: &str, expected: Option<Bytes>, new: Bytes) -> Result<(), ObjectStoreError> {
        self.inner.compare_and_swap(key, expected, new).await?;
        if self.fail_after_swap.swap(false, Ordering::AcqRel) {
            return Err(ObjectStoreError::Io(io::Error::other("injected lost swap reply")));
        }
        Ok(())
    }
    async fn get(&self, key: &str) -> Result<Bytes, ObjectStoreError> { self.inner.get(key).await }
    async fn list(&self, prefix: &str) -> Result<Vec<String>, ObjectStoreError> { self.inner.list(prefix).await }
    async fn delete(&self, key: &str) -> Result<(), ObjectStoreError> { self.inner.delete(key).await }
    fn uri(&self, key: &str) -> String { self.inner.uri(key) }
}

struct Fixture {
    root: PathBuf,
    store: Arc<ObservingStore>,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new(batched: bool) -> Self {
        Self::with_proof(batched, true)
    }

    fn with_proof(batched: bool, provide_proof: bool) -> Self {
        Self::with_limits(batched, provide_proof, None)
    }

    fn with_limits(batched: bool, provide_proof: bool, limits: Option<AppendObjectLimits>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("stream");
        let store = Arc::new(ObservingStore {
            inner: Arc::new(FileObjectStore::new(dir.path().join("objects"))),
            hook: Arc::new(Mutex::new(None)),
            provide_proof,
            fail_after_append: AtomicBool::new(false),
            fail_after_swap: AtomicBool::new(false),
            limits,
        });
        let backend: Arc<dyn ObjectStore> = store.clone();
        if batched {
            serve_root_from_object_store_batched(&root, backend, "files/").unwrap();
        } else {
            serve_root_from_object_store(&root, backend, "files/").unwrap();
        }
        Self { root, store, _dir: dir }
    }

    fn append(&self) -> (StorageFile, StreamAppendProof) {
        let file = open_append(self.root.join("wal")).unwrap();
        let proof = file.write_all_at_with_proof(b"accepted-record", 0).unwrap().unwrap();
        (file, proof)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) { stop_serving_root(&self.root); }
}

fn small_object_budget() -> AppendObjectLimits {
    AppendObjectLimits {
        page_bytes: std::num::NonZeroUsize::new(16).unwrap(),
        max_extents: 10,
        max_bytes: 512,
    }
}

#[test]
fn object_rotation_counts_flushed_pages_and_preserves_both_original_receipts() {
    let f = Fixture::with_limits(true, true, Some(small_object_budget()));
    let path = f.root.join("wal");
    let file = open_append(&path).unwrap();
    let first = file.write_all_at_with_proof(b"1234567", 0).unwrap().unwrap();
    let other = file.write_all_at_with_proof(b"8901234", 7).unwrap().unwrap();
    file.sync_data().unwrap();
    let old_object = first.evidence().unwrap().object;
    assert_eq!(other.evidence().unwrap().object, old_object);
    assert_eq!(first.stream.lock().files[&first.file].open_extent().unwrap().charged_pages, 1);

    let second = file.write_all_at_with_proof(b"new-object-record", 14).unwrap().unwrap();
    file.sync_data().unwrap();
    let new_object = second.evidence().unwrap().object;
    assert_ne!(new_object, old_object);
    {
        let directory = first.stream.lock();
        let extents = &directory.files[&first.file].extents;
        assert_eq!(extents.len(), 2);
        assert!(extents[0].sealed);
        assert_eq!((extents[0].object, extents[0].len), (old_object, 14));
        assert_eq!((extents[1].object, extents[1].len, extents[1].charged_pages), (new_object, 17, 2));
    }
    assert!(verify_append_ranges(vec![
        first.prepare_verification(&file, 0, 7).unwrap().unwrap(),
        other.prepare_verification(&file, 7, 7).unwrap().unwrap(),
        second.prepare_verification(&file, 14, 17).unwrap().unwrap(),
    ]).unwrap());
    assert_eq!(read(&path).unwrap(), b"12345678901234new-object-record");
    drop(file);
    stop_serving_root(&f.root);
    serve_root_from_object_store_batched(&f.root, f.store.clone(), "files/").unwrap();
    assert_eq!(read(&path).unwrap(), b"12345678901234new-object-record");
    let file = open_append(&path).unwrap();
    file.write_all_at(b"post-takeover", 31).unwrap();
    file.sync_data().unwrap();
    assert_eq!(read(&path).unwrap(), b"12345678901234new-object-recordpost-takeover");
}

#[test]
fn lost_object_rotation_swap_reply_does_not_send_the_pending_append() {
    let f = Fixture::with_limits(true, true, Some(small_object_budget()));
    let path = f.root.join("wal");
    let file = open_append(&path).unwrap();
    file.write_all_at(b"old-object-record", 0).unwrap();
    file.sync_data().unwrap();
    let before = served_storage_root_counters(&f.root).unwrap().append_requests;

    f.store.fail_after_swap.store(true, Ordering::Release);
    let proof = file.write_all_at_with_proof(b"must-not-be-sent", 17).unwrap().unwrap();
    assert!(file.sync_data().unwrap_err().to_string().contains("injected lost swap reply"));
    assert_eq!(served_storage_root_counters(&f.root).unwrap().append_requests, before);
    assert!(!proof.is_available());
    assert!(file.write_all_at(b"no retry", 17).is_err());
    drop(file);

    stop_serving_root(&f.root);
    serve_root_from_object_store_batched(&f.root, f.store.clone(), "files/").unwrap();
    assert_eq!(read(&path).unwrap(), b"old-object-record");
    let file = open_append(&path).unwrap();
    file.write_all_at(b"new owner", 17).unwrap();
    file.sync_data().unwrap();
    assert_eq!(read(&path).unwrap(), b"old-object-recordnew owner");
}

#[test]
fn append_larger_than_the_empty_object_budget_is_refused_without_fencing() {
    let f = Fixture::with_limits(true, true, Some(small_object_budget()));
    let path = f.root.join("wal");
    let file = open_append(&path).unwrap();
    let before = served_storage_root_counters(&f.root).unwrap();
    let proof = file.write_all_at_with_proof(&[b'x'; 33], 0).unwrap().unwrap();
    assert!(file.sync_data().unwrap_err().to_string().contains("does not fit an empty object"));
    assert!(!proof.is_available());
    assert_eq!(served_storage_root_counters(&f.root).unwrap().append_requests, before.append_requests);
    assert_eq!(served_storage_root_counters(&f.root).unwrap().object_creates, before.object_creates);
    file.write_all_at(b"valid", 0).unwrap();
    file.sync_data().unwrap();
    assert_eq!(read(&path).unwrap(), b"valid");
}

#[test]
fn lost_budgeted_append_reply_fences_before_another_object_can_be_created() {
    let f = Fixture::with_limits(true, true, Some(small_object_budget()));
    let path = f.root.join("wal");
    let file = open_append(&path).unwrap();
    let proof = file.write_all_at_with_proof(b"accepted-record", 0).unwrap().unwrap();
    f.store.fail_after_append.store(true, Ordering::Release);
    assert!(file.sync_data().unwrap_err().to_string().contains("injected lost append reply"));
    assert!(!proof.is_available());
    let before = served_storage_root_counters(&f.root).unwrap();
    assert!(file.write_all_at(b"unsafe retry", 0).is_err());
    assert!(file.sync_data().is_err());
    assert_eq!(served_storage_root_counters(&f.root).unwrap(), before);
    drop(file);
    stop_serving_root(&f.root);
    serve_root_from_object_store_batched(&f.root, f.store.clone(), "files/").unwrap();
    assert_eq!(read(&path).unwrap(), b"accepted-record");
}

#[test]
fn joined_proofs_read_independent_objects_concurrently_and_reject_corruption() {
    let left = Fixture::new(false);
    let right = Fixture::new(false);
    let (left_file, left_proof) = left.append();
    let (right_file, right_proof) = right.append();
    let both = || vec![
        left_proof.prepare_verification(&left_file, 0, 15).unwrap().unwrap(),
        right_proof.prepare_verification(&right_file, 0, 15).unwrap().unwrap(),
    ];
    let (left_ready, ready) = tokio::sync::oneshot::channel();
    let (right_done, done) = tokio::sync::oneshot::channel();
    *left.store.hook.lock().unwrap() = Some(Box::new(move || Box::pin(async move {
        left_ready.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), done).await.unwrap().unwrap();
    }) as HookFuture));
    *right.store.hook.lock().unwrap() = Some(Box::new(move || Box::pin(async move {
        tokio::time::timeout(Duration::from_secs(3), ready).await.unwrap().unwrap();
        right_done.send(()).unwrap();
    }) as HookFuture));
    assert!(verify_append_ranges(both()).unwrap());

    let object = right_proof.stream.object_key(right_proof.evidence().unwrap().object);
    let path = right.store.inner.object_path(&object).unwrap();
    let original = fs::read(&path).unwrap();
    let mut changed = original.clone();
    changed[7] ^= 1;
    fs::write(&path, changed).unwrap();
    assert!(verify_append_ranges(both()).unwrap_err().to_string().contains("original bytes changed"));
    fs::write(&path, original).unwrap();
    assert!(verify_append_ranges(both()).unwrap());
}

#[test]
fn joined_proofs_recheck_the_first_mapping_after_all_reads() {
    let left = Fixture::new(false);
    let right = Fixture::new(false);
    let (left_file, left_proof) = left.append();
    let (right_file, right_proof) = right.append();
    let source = left_file.try_clone().unwrap();
    let (left_read, first_read) = std::sync::mpsc::sync_channel(1);
    let (ready, entered) = std::sync::mpsc::sync_channel(1);
    let (changed, resumed) = tokio::sync::oneshot::channel();
    *left.store.hook.lock().unwrap() = Some(Box::new(move || Box::pin(async move {
        left_read.send(()).unwrap();
    }) as HookFuture));
    *right.store.hook.lock().unwrap() = Some(Box::new(move || Box::pin(async move {
        ready.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), resumed).await.unwrap().unwrap();
    }) as HookFuture));
    std::thread::scope(|scope| {
        scope.spawn(move || {
            first_read.recv_timeout(Duration::from_secs(3)).unwrap();
            entered.recv_timeout(Duration::from_secs(3)).unwrap();
            source.set_len(5).unwrap();
            changed.send(()).unwrap();
        });
        let first = left_proof.prepare_verification(&left_file, 0, 15).unwrap().unwrap();
        let second = right_proof.prepare_verification(&right_file, 0, 15).unwrap().unwrap();
        assert!(!verify_append_ranges(vec![first, second]).unwrap());
    });
    assert_eq!(read(left.root.join("wal")).unwrap(), b"accep");
    assert_eq!(read(right.root.join("wal")).unwrap(), b"accepted-record");
}

#[test]
fn original_range_survives_later_append_and_rename_but_not_foreign_handles() {
    let f = Fixture::new(false);
    let (file, proof) = f.append();
    assert!(proof.verify(&file, 0, 15).unwrap());
    file.write_all_at(b"-tail", 15).unwrap();
    assert!(proof.verify(&file, 2, 5).unwrap());
    rename(f.root.join("wal"), f.root.join("sealed")).unwrap();
    let sealed = open_read(f.root.join("sealed")).unwrap();
    assert!(proof.verify(&sealed, 0, 15).unwrap());
    assert!(!proof.verify(&sealed, 0, 0).unwrap());
    assert!(!proof.verify(&sealed, 14, 2).unwrap());
    assert!(!proof.verify(&sealed, u64::MAX, 2).unwrap());
    let foreign = open_append(f.root.join("other")).unwrap();
    foreign.write_all_at(b"accepted-record", 0).unwrap();
    assert!(!proof.verify(&foreign, 0, 15).unwrap());
    assert_eq!(read(f.root.join("sealed")).unwrap(), b"accepted-record-tail");
}

#[test]
fn fresh_verification_refuses_changed_original_bytes() {
    let f = Fixture::new(false);
    let (file, proof) = f.append();
    let path = f.store.inner.object_path(&proof.stream.object_key(proof.evidence().unwrap().object)).unwrap();
    let mut bytes = fs::read(&path).unwrap();
    let original = bytes.clone();
    bytes[7] ^= 1;
    fs::write(&path, bytes).unwrap();
    assert!(proof.verify(&file, 0, 15).is_err());
    fs::write(&path, original).unwrap();
    assert!(proof.verify(&file, 0, 15).unwrap());
}

#[test]
fn producer_read_is_off_directory_lock_and_rechecks_mapping_afterward() {
    let f = Fixture::new(false);
    let (file, proof) = f.append();
    let source = file.try_clone().unwrap();
    let root = proof.stream.clone();
    let (entered, begin) = std::sync::mpsc::sync_channel(1);
    let (finished, completion) = tokio::sync::oneshot::channel();
    std::thread::scope(|scope| {
        let peer = scope.spawn(move || {
            begin.recv_timeout(Duration::from_secs(3)).unwrap();
            source.set_len(5).unwrap();
            finished.send(()).unwrap();
        });
        *f.store.hook.lock().unwrap() = Some(Box::new(move || Box::pin(async move {
            assert!(root.directory.try_lock().is_ok());
            entered.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(3), completion).await.unwrap().unwrap();
        }) as HookFuture));
        assert!(!proof.verify(&file, 0, 15).unwrap());
        peer.join().unwrap();
    });
    assert_eq!(read(f.root.join("wal")).unwrap(), b"accep");
}

#[test]
fn known_fence_before_or_during_verification_is_not_accepted() {
    let f = Fixture::new(false);
    let (file, proof) = f.append();
    let root = proof.stream.clone();
    *f.store.hook.lock().unwrap() = Some(Box::new(move || Box::pin(async move {
        root.fenced.store(true, Ordering::Release);
    }) as HookFuture));
    assert_eq!(proof.verify(&file, 0, 15).unwrap_err().kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(proof.verify(&file, 0, 15).unwrap_err().kind(), io::ErrorKind::PermissionDenied);
}

#[test]
fn local_and_batched_writes_keep_fallback_without_claiming_proof() {
    let dir = tempfile::tempdir().unwrap();
    let local = open_append(dir.path().join("local")).unwrap();
    assert!(local.write_all_at_with_proof(b"local", 0).unwrap().is_none());
    assert_eq!(fs::read(dir.path().join("local")).unwrap(), b"local");
    let f = Fixture::with_proof(true, false);
    let file = open_append(f.root.join("wal")).unwrap();
    let pending = file.write_all_at_with_proof(b"buffered", 0).unwrap().unwrap();
    assert!(!pending.is_available());
    assert!(!pending.verify(&file, 0, 8).unwrap());
    file.sync_data().unwrap();
    assert!(!pending.is_available());
    assert!(!pending.verify(&file, 0, 8).unwrap());
    assert_eq!(read(f.root.join("wal")).unwrap(), b"buffered");
}

#[test]
fn batched_observations_resolve_only_after_the_actual_flush_and_keep_individual_ranges() {
    let f = Fixture::new(true);
    let file = open_append(f.root.join("wal")).unwrap();
    let first = file.write_all_at_with_proof(b"first", 0).unwrap().unwrap();
    file.write_all_at(b"-gap", 5).unwrap();
    let second = file.write_all_at_with_proof(b"second", 9).unwrap().unwrap();
    assert!(!first.is_available() && !second.is_available());
    assert!(!first.verify(&file, 0, 5).unwrap());
    file.sync_data().unwrap();
    assert!(first.is_available() && second.is_available());
    assert!(first.verify(&file, 0, 5).unwrap());
    assert!(second.verify(&file, 9, 6).unwrap());
    assert!(!first.verify(&file, 9, 6).unwrap());
    assert!(!second.verify(&file, 0, 5).unwrap());
    assert_eq!(served_storage_root_counters(&f.root).unwrap().append_requests, 1);
    assert_eq!(read(f.root.join("wal")).unwrap(), b"first-gapsecond");
}

#[test]
fn batched_observation_rechecks_real_bytes_after_each_verification() {
    let f = Fixture::new(true);
    let (file, proof) = f.append();
    assert!(!proof.is_available());
    file.sync_data().unwrap();
    assert!(proof.verify(&file, 0, 15).unwrap());
    let path = f.store.inner.object_path(&proof.stream.object_key(proof.evidence().unwrap().object)).unwrap();
    let original = fs::read(&path).unwrap();
    let mut changed = original.clone();
    changed[7] ^= 1;
    fs::write(&path, changed).unwrap();
    assert!(proof.verify(&file, 0, 15).is_err());
    fs::write(&path, original).unwrap();
    assert!(proof.verify(&file, 0, 15).unwrap());
    file.set_len(5).unwrap();
    assert!(!proof.verify(&file, 0, 15).unwrap());
}

#[test]
fn batched_threshold_flush_certifies_the_original_operation_without_an_extra_append() {
    let f = Fixture::new(true);
    let file = open_append(f.root.join("wal")).unwrap();
    let payload = vec![7u8; COMMIT_BATCH_BYTES];
    let proof = file.write_all_at_with_proof(&payload, 0).unwrap().unwrap();
    assert!(proof.is_available());
    assert!(proof.verify(&file, 0, payload.len() as u64).unwrap());
    let before = served_storage_root_counters(&f.root).unwrap();
    assert_eq!(before.append_requests, 1);
    file.sync_data().unwrap();
    assert_eq!(served_storage_root_counters(&f.root).unwrap(), before);
    assert_eq!(read(f.root.join("wal")).unwrap(), payload);
}

#[test]
fn failed_batch_reply_does_not_certify_bytes_even_when_the_backend_received_them() {
    let f = Fixture::new(true);
    let (file, proof) = f.append();
    f.store.fail_after_append.store(true, Ordering::Release);
    let error = file.sync_data().unwrap_err();
    assert!(error.to_string().contains("injected lost append reply"), "{error}");
    let object = {
        let directory = proof.stream.lock();
        directory.files.get(&proof.file).unwrap().extents.last().unwrap().object
    };
    let path = f.store.inner.object_path(&proof.stream.object_key(object)).unwrap();
    assert_eq!(fs::read(path).unwrap(), b"accepted-record");
    assert!(!proof.is_available());
    assert!(proof.evidence().is_none());
    assert!(!matches!(proof.verify(&file, 0, 15), Ok(true)));
}
