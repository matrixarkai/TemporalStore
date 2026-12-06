// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use async_trait::async_trait;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct MetadataOnly { probes: AtomicUsize, gets: AtomicUsize }

#[async_trait]
impl ObjectStore for MetadataOnly {
    async fn object_length(&self, key: &str) -> Result<u64, ObjectStoreError> {
        self.probes.fetch_add(1, Ordering::SeqCst);
        match key {
            "logs/large" => Ok(128 << 20),
            "logs/empty" => Ok(0),
            _ => Err(ObjectStoreError::NotFound(key.into())),
        }
    }
    async fn get(&self, _: &str) -> Result<Bytes, ObjectStoreError> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        Err(ObjectStoreError::Io(std::io::ErrorKind::Unsupported.into()))
    }
    async fn put(&self, _: &str, _: Bytes) -> Result<(), ObjectStoreError> { unreachable!() }
    async fn list(&self, _: &str) -> Result<Vec<String>, ObjectStoreError> { unreachable!() }
    async fn delete(&self, _: &str) -> Result<(), ObjectStoreError> { unreachable!() }
    fn uri(&self, key: &str) -> String { key.into() }
}

#[test]
fn object_segment_length_uses_metadata_without_fetching_payload() {
    let store = Arc::new(MetadataOnly::default());
    let segments = ObjectSegments::new(store.clone(), "logs/");
    assert_eq!(segments.len("large").unwrap(), 128 << 20);
    assert_eq!(store.probes.load(Ordering::SeqCst), 1);
    assert_eq!(store.gets.load(Ordering::SeqCst), 0);
}

#[test]
fn object_segment_length_does_not_turn_missing_into_empty() {
    let store = Arc::new(MetadataOnly::default());
    let segments = ObjectSegments::new(store.clone(), "logs/");
    assert_eq!(segments.len("empty").unwrap(), 0);
    assert!(segments.len("missing").is_err());
    assert_eq!(store.probes.load(Ordering::SeqCst), 2);
    assert_eq!(store.gets.load(Ordering::SeqCst), 0);
}
