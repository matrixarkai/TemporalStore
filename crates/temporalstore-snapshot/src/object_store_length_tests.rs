// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use matrixobject_client::{Reply, TransportError};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

#[derive(Debug)]
struct MetadataDoor {
    size: AtomicU64,
    status: AtomicUsize,
    heads: AtomicUsize,
    gets: AtomicUsize,
}

impl MetadataDoor {
    fn new(size: u64) -> Arc<Self> {
        Arc::new(Self { size: AtomicU64::new(size), status: AtomicUsize::new(200),
            heads: AtomicUsize::new(0), gets: AtomicUsize::new(0) })
    }
}

impl Transport for MetadataDoor {
    fn send(&self, method: &str, target: &str, _headers: &[(&str, String)], body: &[u8]) -> Result<Reply, TransportError> {
        assert_eq!(target, "/bucket/shard/segment");
        assert!(body.is_empty());
        let status = self.status.load(Ordering::SeqCst) as u16;
        let size = self.size.load(Ordering::SeqCst);
        match method {
            "HEAD" => {
                self.heads.fetch_add(1, Ordering::SeqCst);
                Ok(Reply { status, headers: vec![("x-amz-object-size".into(), size.to_string())], body: Vec::new() })
            }
            "GET" => {
                self.gets.fetch_add(1, Ordering::SeqCst);
                if status == 200 && size != 0 {
                    return Err(TransportError("nonempty length must not fetch a payload".into()));
                }
                Ok(Reply { status, headers: vec![], body: Vec::new() })
            }
            _ => panic!("unexpected operation {method}"),
        }
    }
}

#[tokio::test]
async fn nonempty_length_uses_metadata_and_observes_growth_without_get() {
    let door = MetadataDoor::new(64 << 20);
    let store = MatrixObjectHttpStore::in_process(door.clone(), "bucket");
    assert_eq!(store.object_length("shard/segment").await.unwrap(), 64 << 20);
    door.size.store(128 << 20, Ordering::SeqCst);
    assert_eq!(store.object_length("shard/segment").await.unwrap(), 128 << 20);
    assert_eq!(door.heads.load(Ordering::SeqCst), 2);
    assert_eq!(door.gets.load(Ordering::SeqCst), 0);
    assert_eq!(store.requests_issued(), 2);
}

#[tokio::test]
async fn metadata_zero_does_not_confuse_empty_with_missing() {
    let door = MetadataDoor::new(0);
    let store = MatrixObjectHttpStore::in_process(door.clone(), "bucket");
    assert_eq!(store.object_length("shard/segment").await.unwrap(), 0);
    door.status.store(404, Ordering::SeqCst);
    assert!(matches!(store.object_length("shard/segment").await, Err(ObjectStoreError::NotFound(_))));
    assert_eq!(door.heads.load(Ordering::SeqCst), 2);
    assert_eq!(door.gets.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn metadata_errors_do_not_fall_back_to_payload_reads() {
    let door = MetadataDoor::new(64 << 20);
    door.status.store(503, Ordering::SeqCst);
    let store = MatrixObjectHttpStore::in_process(door.clone(), "bucket");
    assert!(matches!(store.object_length("shard/segment").await, Err(ObjectStoreError::Http(_))));
    assert_eq!(door.heads.load(Ordering::SeqCst), 1);
    assert_eq!(door.gets.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn network_wrapper_forwards_metadata_on_both_routes() {
    for direct in [false, true] {
        let door = MetadataDoor::new(32 << 20);
        let inner = MatrixObjectHttpStore::in_process(door.clone(), "bucket");
        let store = if direct { NetworkedMatrixObject::Direct(inner) } else { NetworkedMatrixObject::Gateway(inner) };
        assert_eq!(store.object_length("shard/segment").await.unwrap(), 32 << 20);
        assert_eq!(door.heads.load(Ordering::SeqCst), 1);
        assert_eq!(door.gets.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn file_metadata_preserves_growth_empty_missing_and_key_errors() {
    let dir = tempfile::tempdir().unwrap();
    let store = FileObjectStore::new(dir.path());
    assert!(matches!(store.object_length("missing").await, Err(ObjectStoreError::NotFound(_))));
    store.put("data", Bytes::new()).await.unwrap();
    assert_eq!(store.object_length("data").await.unwrap(), 0);
    store.append_blob("data", Bytes::from_static(b"one")).await.unwrap();
    assert_eq!(store.object_length("data").await.unwrap(), 3);
    store.append_blob("data", Bytes::from_static(b"two")).await.unwrap();
    assert_eq!(store.object_length("data").await.unwrap(), 6);
    assert_eq!(store.get("data").await.unwrap(), Bytes::from_static(b"onetwo"));
    store.delete("data").await.unwrap();
    assert!(matches!(store.object_length("data").await, Err(ObjectStoreError::NotFound(_))));
    assert!(matches!(store.object_length("../outside").await, Err(ObjectStoreError::InvalidKey(_))));
    store.put("folder/data", Bytes::from_static(b"nested")).await.unwrap();
    assert!(matches!(store.object_length("folder").await, Err(ObjectStoreError::Io(_))));
    assert_eq!(store.object_length("folder/data").await.unwrap(), 6);
}

#[tokio::test]
async fn default_length_preserves_existing_get_only_backends() {
    struct GetOnly;
    #[async_trait]
    impl ObjectStore for GetOnly {
        async fn put(&self, _: &str, _: Bytes) -> Result<(), ObjectStoreError> { unreachable!() }
        async fn get(&self, key: &str) -> Result<Bytes, ObjectStoreError> {
            if key == "present" { Ok(Bytes::from_static(b"old backend")) }
            else { Err(ObjectStoreError::NotFound(key.into())) }
        }
        async fn list(&self, _: &str) -> Result<Vec<String>, ObjectStoreError> { unreachable!() }
        async fn delete(&self, _: &str) -> Result<(), ObjectStoreError> { unreachable!() }
        fn uri(&self, key: &str) -> String { key.into() }
    }
    assert_eq!(GetOnly.object_length("present").await.unwrap(), 11);
    assert!(matches!(GetOnly.object_length("missing").await, Err(ObjectStoreError::NotFound(_))));
}
