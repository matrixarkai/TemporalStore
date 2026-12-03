// SPDX-License-Identifier: Apache-2.0

use std::{io, sync::Arc};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use temporalstore_snapshot::object_store::{ObjectStore, ObjectStoreError};
use uuid::Uuid;

/// A blob's small publication record. Payload chunks are immutable so a reader
/// can continue using the generation it opened when a replacement is published.
#[derive(Clone, Deserialize, Serialize)]
pub(super) struct BlobManifest {
    generation: Uuid,
    pub(super) length: u64,
    #[serde(default)]
    pub(super) modified_ms: u64,
    chunk_bytes: u64,
}

impl BlobManifest {
    pub(super) fn chunk_count(&self) -> u64 {
        self.length.div_ceil(self.chunk_bytes)
    }
}

pub(super) struct SharedBlobStore {
    store: Arc<dyn ObjectStore>,
    prefix: String,
}

impl SharedBlobStore {
    pub(super) fn new(store: Arc<dyn ObjectStore>, prefix: String) -> Self {
        Self { store, prefix }
    }

    fn manifest_key(&self, key: &str) -> String {
        format!("{}blobs/{key}", self.prefix)
    }

    fn chunk_key(&self, generation: Uuid, index: u64) -> String {
        format!("{}blob-data/{generation}/{index:016x}", self.prefix)
    }

    async fn manifest_bytes(&self, key: &str) -> Result<Option<Bytes>, ObjectStoreError> {
        match self.store.get(key).await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(ObjectStoreError::NotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(super) async fn open(&self, key: &str) -> io::Result<Option<BlobManifest>> {
        let Some(bytes) = self.manifest_bytes(&self.manifest_key(key)).await.map_err(io::Error::other)? else {
            return Ok(None);
        };
        let manifest: BlobManifest = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
        if manifest.chunk_bytes == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "zero shared blob chunk size"));
        }
        Ok(Some(manifest))
    }

    pub(super) async fn put(
        &self,
        key: &str,
        length: usize,
        chunk_bytes: usize,
        mut read: impl FnMut(&mut [u8]) -> io::Result<usize>,
    ) -> io::Result<u64> {
        let chunk_bytes = chunk_bytes.clamp(1, 8 * 1024 * 1024);
        let manifest_key = self.manifest_key(key);
        let previous = self.manifest_bytes(&manifest_key).await.map_err(io::Error::other)?;
        let generation = Uuid::new_v4();
        let modified_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX);
        let manifest = BlobManifest { generation, length: length as u64, modified_ms, chunk_bytes: chunk_bytes as u64 };
        let encoded = Bytes::from(serde_json::to_vec(&manifest).map_err(io::Error::other)?);
        let mut staged = 0;
        let mut remaining = length;
        while remaining != 0 {
            let size = remaining.min(chunk_bytes);
            let mut payload = vec![0; size];
            if let Err(error) = fill(&mut payload, &mut read) {
                self.discard(generation, staged).await;
                return Err(error);
            }
            let object = self.chunk_key(generation, staged);
            if let Err(error) = self.store.put(&object, Bytes::from(payload)).await {
                self.discard(generation, staged + 1).await;
                return Err(io::Error::other(error));
            }
            staged += 1;
            remaining -= size;
        }
        match self.store.compare_and_swap(&manifest_key, previous, encoded).await {
            Ok(()) => Ok(staged.max(1)),
            Err(error @ ObjectStoreError::ConditionFailed { .. }) => {
                self.discard(generation, staged).await;
                Err(io::Error::other(error))
            }
            // Keep the bytes when a publication could have landed after a lost reply.
            Err(error) => Err(io::Error::other(error)),
        }
    }

    pub(super) async fn read_chunk(&self, manifest: &BlobManifest, index: u64) -> io::Result<Bytes> {
        let offset = index.checked_mul(manifest.chunk_bytes)
            .filter(|offset| *offset < manifest.length)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "shared blob chunk out of range"))?;
        let expected = (manifest.length - offset).min(manifest.chunk_bytes);
        let bytes = self.store.get(&self.chunk_key(manifest.generation, index)).await.map_err(io::Error::other)?;
        if bytes.len() as u64 != expected {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "shared blob chunk length mismatch"));
        }
        Ok(bytes)
    }

    pub(super) async fn delete(&self, key: &str) -> io::Result<()> {
        match self.store.delete(&self.manifest_key(key)).await {
            Ok(()) | Err(ObjectStoreError::NotFound(_)) => Ok(()),
            Err(error) => Err(io::Error::other(error)),
        }
    }

    pub(super) async fn list_keys(&self, prefix: &str) -> io::Result<Vec<String>> {
        let root = format!("{}blobs/", self.prefix);
        let names = self.store.list(&self.manifest_key(prefix)).await.map_err(io::Error::other)?;
        names.into_iter().map(|name| {
            let key = name.strip_prefix(&root)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "shared attachment outside its namespace"))?;
            Ok(key.to_owned())
        }).collect()
    }

    async fn discard(&self, generation: Uuid, count: u64) {
        for index in 0..count {
            let _ = self.store.delete(&self.chunk_key(generation, index)).await;
        }
    }
}

fn fill(mut buffer: &mut [u8], read: &mut impl FnMut(&mut [u8]) -> io::Result<usize>) -> io::Result<()> {
    while !buffer.is_empty() {
        match read(buffer) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(count) if count <= buffer.len() => buffer = &mut buffer[count..],
            Ok(_) => return Err(io::Error::new(io::ErrorKind::InvalidData, "shared blob reader overran its buffer")),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use temporalstore_snapshot::object_store::FileObjectStore;

    #[tokio::test]
    async fn a_short_replacement_leaves_the_published_generation_readable() {
        let root = tempfile::tempdir().unwrap();
        let objects = Arc::new(FileObjectStore::new(root.path()));
        let store = SharedBlobStore::new(objects.clone(), "attachments/".into());
        let mut original = b"first".as_slice();
        assert_eq!(store.put("file", 5, 3, |buffer| original.read(buffer)).await.unwrap(), 2);
        let opened = store.open("file").await.unwrap().unwrap();
        let mut short = b"new".as_slice();
        let error = store.put("file", 4, 2, |buffer| short.read(buffer)).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(objects.list("attachments/blob-data/").await.unwrap().len(), 2);
        let reopened = SharedBlobStore::new(objects, "attachments/".into());
        let current = reopened.open("file").await.unwrap().unwrap();
        assert_eq!(current.generation, opened.generation);
        assert_eq!(&reopened.read_chunk(&current, 0).await.unwrap()[..], b"fir");
        assert_eq!(&reopened.read_chunk(&current, 1).await.unwrap()[..], b"st");
    }

    #[tokio::test]
    async fn a_reader_keeps_its_generation_after_replacement_and_delete() {
        let root = tempfile::tempdir().unwrap();
        let objects = Arc::new(FileObjectStore::new(root.path()));
        let store = SharedBlobStore::new(objects, "attachments/".into());
        let mut original = b"old".as_slice();
        store.put("file", 3, 2, |buffer| original.read(buffer)).await.unwrap();
        let opened = store.open("file").await.unwrap().unwrap();
        let mut replacement = b"new".as_slice();
        store.put("file", 3, 2, |buffer| replacement.read(buffer)).await.unwrap();
        let current = store.open("file").await.unwrap().unwrap();
        assert_ne!(opened.generation, current.generation);
        assert_eq!(&store.read_chunk(&current, 0).await.unwrap()[..], b"ne");
        store.delete("file").await.unwrap();
        assert!(store.open("file").await.unwrap().is_none());
        assert_eq!(&store.read_chunk(&opened, 0).await.unwrap()[..], b"ol");
        assert_eq!(&store.read_chunk(&opened, 1).await.unwrap()[..], b"d");
    }
}
