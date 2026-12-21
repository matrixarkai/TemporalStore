<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright 2026 MatrixArkAI -->

# chronon-temporalstore

A Scala/JVM adapter that implements [Airbnb Chronon](https://github.com/airbnb/chronon)'s `KVStore`
on TemporalStore, over the `temporalstore.v1.ProxyService` gRPC listener. Chronon's `Fetcher` and
metadata store read and write through a `KVStore`; with this module that store is TemporalStore.

This is the first of a staged series. **It serves the batch and metadata datasets only.** Streaming
and tiled datasets, the bulk batch loader and the Spark-side `bulkPut` are separate changes, and
each is refused loudly here rather than half-implemented. See [Scope](#scope).

## What is in the box

| file | job |
|---|---|
| `TemporalStoreKVStore.scala` | `KVStore`: `create`, `multiGet`, `multiPut`, `bulkPut` |
| `TemporalStoreApi.scala` | Chronon `Api` that hands the `Fetcher` this KV store; a no-op `FlagStore` |
| `TemporalStoreClient.scala` | settings, and the gRPC client (`ProxyService.ProxyExecute`) |
| `KeyEncoding.scala` | Chronon key bytes -> TemporalStore key; version timestamps |
| `DatasetRouting.scala` | dataset name -> `(namespace, table)`; which datasets this module serves |
| `AdapterOfflineTest.scala` | tests that need no node (they run on every `sbt test`) |
| `TemporalStoreKVStoreConformanceTest.scala` | the adapter against a real node (opt-in, see below) |

Chronon is a *dependency*, not a copy: the build pulls the published
`ai.chronon:online_2.12:0.0.115` jar (the latest release on Maven Central) and extends its `KVStore`
and `Api`. No Chronon source file is copied into this tree.

## How Chronon maps onto TemporalStore

| Chronon | TemporalStore |
|---|---|
| dataset | a table, named exactly as the dataset, in one shared namespace (default `chronon`) |
| key bytes | one hash per key, named `<namespace>:<dataset>:` + `"s:" + literal` (metadata-dataset keys that are printable ASCII) or `"h:" + lowercase hex` (every other key). The prefix is needed because **a table chooses shards, not a key space**: keys are shard-wide, so two tables on one shard that both held `h:00` would share one row |
| value + version | two hash fields: `v` = the value bytes, `_ts` = the version timestamp as a protobuf `Timestamp` |
| `multiPut` | `HashMultiSetIfTimestampOlder` on `_ts`: the newest version wins whatever order writers arrive in |
| `multiGet` | `HashMultiGet` of `v` and `_ts`; one `TimedValue(v, millis)` per key |
| missing key | `Failure(NoSuchElementException)` in that key's `GetResponse.values` |
| `PutRequest.tsMillis = None` | the adapter stamps `System.currentTimeMillis()` once per call |
| `GetRequest.afterTsMillis` | a version older than the bound is answered as an empty `Success` (the key exists) |
| `create(dataset)` | creates the table if absent, idempotently, through the metaserver admin endpoint (`POST /tables`). The proxy's gRPC listener has **no** call that creates a table, so this needs `temporalstore.meta.admin.url`; without it `create` only checks that the table exists and says what is missing |
| first write to a missing table | creates it (when the admin endpoint is configured) and retries once, because Chronon's metadata upload never calls `create` |
| read from a missing table | every key is `Failure(NoSuchElementException)`; a read never creates anything |
| `GetResponse.request` | the **same object** that was passed in, never a rebuilt `GetRequest` (Chronon's `Fetcher` keys a map on it) |

Notes on behavior you may not expect:

* **Ties keep the first write.** The server skips a write whose timestamp is not strictly newer
  than the stored one, so two writes at the same millisecond leave the first.
* **A stale write is not an error.** An older version is accepted by the call (`true`) and simply
  not served. `false` means the batch containing that row could not be applied (the failure is
  logged).
* **Only the latest version of a key is kept.** That is what Chronon serves from a batch or
  metadata dataset; a multi-version timeline is the streaming path.
* **One namespace.** Datasets from every team share the `chronon` namespace by default. Set
  `temporalstore.namespace` to separate deployments.

## Proxy timeout

The proxy gives each backend call `TS_PROXY_IO_TIMEOUT_MS` (200 ms by default). A durable write commits
before it answers, so on a slow disk it can take longer; the proxy then answers `write_outcome_unknown`
and the adapter reports `false` for those rows **although the write may have landed**. Raise the
proxy's timeout to fit your storage, and treat `false` as "retry, the write is idempotent": a retried
`multiPut` carries the same timestamps, and the newest version still wins.

## Durability

Writes use the server's ordinary write path, which commits durably before it answers. The adapter
never asks for the asynchronous-storage mode; that mode is a per-shard server setting
(`async_storage`, default off) and nothing here turns it on. A code comment in `TemporalStoreKVStore`
marks where an explicit opt-out would go; it is not built yet.

## Configuration

`TemporalStoreApi` takes Chronon's `userConf` map:

| key | default | meaning |
|---|---|---|
| `temporalstore.proxy.target` | required | `host:port` of the proxy gRPC listener (`TS_PROXY_GRPC_BIND_ADDR`) |
| `temporalstore.namespace` | `chronon` | namespace every dataset's table lives in |
| `temporalstore.timeout.millis` | `10000` | per-call deadline |
| `temporalstore.batch.max.commands` | `256` | commands per proxy call |
| `temporalstore.batch.max.bytes` | `4194304` | payload bytes per proxy call |
| `temporalstore.meta.admin.url` | unset | metaserver HTTP address (`http://host:port`), used only to create tables |
| `temporalstore.meta.admin.token` | unset | the metaserver's `TS_META_ADMIN_TOKEN`, if it has one |
| `temporalstore.table.first.shard.id` | `1` | first shard a new table spans |
| `temporalstore.table.shard.count` | `1` | shards a new table spans |
| `temporalstore.table.replica.count` | `1` | replicas per shard for a new table |

The proxy listener is plaintext: bind it on a trusted network or terminate TLS at your ingress
(see [`docs/proxy_admission_and_scope.md`](../../../docs/proxy_admission_and_scope.md)). If the proxy
enforces an ingestion account, set `temporalstore.namespace` to that account.

## Scope

In this module: `create`, `multiGet`, `multiPut` for batch and metadata datasets.

Refused on purpose:

* `<name>_STREAMING` datasets: a read answers `Failure(UnsupportedOperationException)` per key and a
  write fails. Timelines and tiles are a separate change.
* `bulkPut`: throws `UnsupportedOperationException("use the standalone batch loader")`. It is
  Spark-driver side, and this module takes no Spark dependency of its own.
* `multiPutWithNotification`: not overridden, so `KVStore`'s default
  `UnsupportedOperationException` applies.

Also not provided: stream decoding (`Api.streamDecoder` throws), response logging (`logResponse`
drops the record) and external sources (an empty registry).

## Build and test

Needs JDK 17 and sbt 1.9. (Chronon 0.0.115's `FlagStore` class is compiled for Java 17, so the adapter cannot load on an older JVM.) From this directory:

```
sbt test
```

That compiles the module, generates the gRPC client from `proto/temporalstore/v1/temporalstore.proto`
and runs `AdapterOfflineTest`. The live tests are **cancelled, not failed**, when no node is
available, so this is a cheap check that needs no TemporalStore process.

To run the adapter against a real node, point `TEMPORALSTORE_BIN_DIR` at a directory holding
`matrixark_rust_metaserver`, `matrixark_rust_datanode` and `matrixark_rust_service_proxy`:

```
cargo build --release -p temporalstore-rust \
  --bin matrixark_rust_metaserver --bin matrixark_rust_datanode --bin matrixark_rust_service_proxy
TEMPORALSTORE_BIN_DIR=$PWD/../../../target/release sbt test
```

The test starts the three processes on free local ports and temporary directories, and stops them
afterwards. Note the proxy that serves gRPC is `matrixark_rust_service_proxy`;
`matrixark_rust_proxy` is a different binary.

### Why ScalaPB

The client is generated with `sbt-protoc` + ScalaPB (`grpc = true`), not hand-written and not plain
`protoc-gen-grpc-java`. ScalaPB gives Scala case classes with `Option` for proto3 `optional` fields,
`oneof` as sealed traits, and `Future`-returning stubs that sit directly on grpc-java, which is what
`KVStore`'s `Future` signatures want. The wire contract has one source of truth: the build reads the
repository's own `.proto` in place (`PB.protoSources` points at `../../../proto`), so there is no
copy to drift.

## Dependency note

`ai.chronon:online` declares Spark 3.1 as a compile-scope dependency, so a build of this module
resolves it transitively (a Chronon deployment has it anyway). The adapter's own code touches none
of it.
