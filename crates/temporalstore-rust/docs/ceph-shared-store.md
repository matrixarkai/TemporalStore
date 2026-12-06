# Ceph shared storage

Ceph RADOS is an opt-in object backend. MatrixObject remains the default shared
backend. Raft storage remains local; this adapter does not change server defaults
or route Raft files to Ceph.

The Linux adapter implements the existing `ObjectStore` interface. Durable logs
use the existing `ObjectSegments` and `DurableLog` framing, checksums, record IDs,
recovery and per-stream state locks. No second log implementation is introduced.

Install the Ceph runtime providing `librados.so.2`, provision a replicated pool,
and configure Ceph's normal config and keyring files. The library does not create
pools, modify replication settings, or accept credentials in an object URI.
The native adapter currently targets 64-bit Linux.
Ceph is separately distributed under its own licenses; the Rust adapter does not
relicense or bundle the native runtime.

```rust,no_run
use std::sync::Arc;
use temporalstore_rust::ceph_store::{CephRadosOptions, CephRadosStore};
use temporalstore_rust::durable_log::DurableLogs;

# fn connect() -> Result<DurableLogs, Box<dyn std::error::Error>> {
let store = Arc::new(CephRadosStore::connect(CephRadosOptions {
    cluster: "ceph".into(),
    client: "client.temporalstore".into(),
    config_file: "/etc/ceph/ceph.conf".into(),
    pool: "temporalstore".into(),
    namespace: "deployment-one".into(),
})?);
let logs = DurableLogs::with_shared_object_store(store, "data/");
# Ok(logs)
# }
```

The same `Arc<CephRadosStore>` also supplies the existing generic
`SharedStoreReplicator::new(cluster_id, store)`; replication and checkpoint code
are not copied into this backend. Server selection and engine stream adoption
remain separate integration work, not an implicit change made by constructing
the adapter.

Each operation gets a private I/O context, so neither mutable namespace nor
last-version observations race across callers. Blocking native calls use an
independent dispatcher: a synchronous stream worker waiting for an object
operation does not occupy the pool needed to execute that same operation.
Compare-and-swap checks actual
bytes and asserts the observed object version in the atomic replacement. Creation
uses exclusive create. Append asserts the observed version before appending and
reports the exact accepted range. Only definite precondition failures retry;
timeouts and I/O failures do not trigger an ambiguous append retry. Mutations wait
for the specific RADOS completion to reach safe storage before acknowledging.

This does not introduce atomic transactions across separate objects. The existing
stream ownership and metadata-boundary checks remain in force; the adapter does
not claim a cross-object fence becomes an append transaction. Object listing is
namespace-scoped and sorted after enumeration, not a transactional snapshot.
Pool durability and failure-domain configuration remain operator responsibilities.

## Qualification

The live smoke requires an explicitly supplied existing test namespace:

```sh
TS_CEPH_CLIENT=client.temporalstore \
TS_CEPH_CONF=/etc/ceph/ceph.conf \
TS_CEPH_POOL=temporalstore \
TS_CEPH_NAMESPACE=integration-tests \
cargo run -p temporalstore-rust --example ceph_durable_smoke
```

The smoke creates a unique prefix, tests CAS refusal, concurrent append receipts,
exact range reads and actual durable-log reopen, then deletes only that prefix.
Failure may leave that prefix for diagnosis. This is not process-crash or OSD-loss
qualification. Run those controls and matched performance measurements before
enabling this backend in a deployment; no latency advantage is asserted.

Native API contract: [Ceph librados](https://docs.ceph.com/en/squid/rados/api/librados/).
