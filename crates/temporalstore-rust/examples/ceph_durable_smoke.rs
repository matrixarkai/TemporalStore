// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use std::sync::Arc;
    use bytes::Bytes;
    use temporalstore_rust::ceph_store::{CephRadosOptions, CephRadosStore};
    use temporalstore_rust::durable_log::{DurableLogs, LogFence, LogOptions};
    use temporalstore_snapshot::object_store::{ObjectStore, ObjectStoreError};

    let required = |key| std::env::var(key).map_err(|_| format!("missing {key}"));
    let store = Arc::new(CephRadosStore::connect(CephRadosOptions {
        cluster: std::env::var("TS_CEPH_CLUSTER").unwrap_or_else(|_| "ceph".into()),
        client: required("TS_CEPH_CLIENT")?,
        config_file: required("TS_CEPH_CONF")?,
        pool: required("TS_CEPH_POOL")?,
        namespace: required("TS_CEPH_NAMESPACE")?,
    })?);
    let prefix = format!("smoke-{}/", uuid::Uuid::new_v4());
    let cas = format!("{prefix}cas");
    store.compare_and_swap(&cas, None, Bytes::from_static(b"first")).await?;
    assert!(matches!(store.compare_and_swap(&cas, None, Bytes::new()).await,
        Err(ObjectStoreError::ConditionFailed { .. })));
    store.compare_and_swap(&cas, Some(Bytes::from_static(b"first")), Bytes::from_static(b"second")).await?;
    assert!(matches!(store.compare_and_swap(&cas, Some(Bytes::from_static(b"first")), Bytes::new()).await,
        Err(ObjectStoreError::ConditionFailed { .. })));
    assert_eq!(store.get(&cas).await?, b"second"[..]);
    let append = format!("{prefix}append");
    let mut tasks = Vec::new();
    for byte in 0..4u8 {
        let store = Arc::clone(&store);
        let key = append.clone();
        tasks.push(tokio::spawn(async move {
            let bytes = Bytes::from(vec![byte; 1024]);
            let receipt = store.append_blob(&key, bytes.clone()).await?;
            Ok::<_, ObjectStoreError>((receipt, bytes))
        }));
    }
    let mut ends = Vec::new();
    for task in tasks {
        let (receipt, bytes) = task.await??;
        assert_eq!(receipt.end_offset - receipt.start_offset, 1024);
        assert_eq!(store.get_range(&append, receipt.start_offset, 1024).await?, bytes);
        ends.push((receipt.start_offset, receipt.end_offset));
    }
    ends.sort();
    assert_eq!(ends, vec![(0, 1024), (1024, 2048), (2048, 3072), (3072, 4096)]);

    let logs = DurableLogs::with_shared_object_store(store.clone(), &prefix);
    logs.set_fence(&LogFence::default(), "owner", b"one")?;
    let fence = LogFence { name: "owner".into(), data: b"one".to_vec() };
    let writer = logs.open_log(&fence, "wal/", LogOptions::default())?;
    let id = writer.append_durable(b"exact durable record")?;
    writer.close()?;
    drop(writer);
    drop(logs);
    let logs = DurableLogs::with_shared_object_store(store.clone(), &prefix);
    let reader = logs.open_log(&fence, "wal/", LogOptions::default())?;
    assert_eq!(reader.read_record(id)?, b"exact durable record");
    reader.close()?;
    drop(reader);
    logs.delete_log(&fence, "wal/")?;
    for key in store.list(&prefix).await? { store.delete(&key).await?; }
    assert!(store.list(&prefix).await?.is_empty());
    println!("Ceph CAS, concurrent append receipts, durable log reopen and cleanup passed");
    Ok(())
}

#[cfg(not(all(target_os = "linux", target_pointer_width = "64")))]
fn main() { panic!("Ceph native storage requires 64-bit Linux"); }
