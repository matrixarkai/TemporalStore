<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright 2026 MatrixArkAI -->

# Chronon on TemporalStore

[Chronon](https://github.com/airbnb/chronon) is Airbnb's open-source feature platform. It serves
features through a pluggable key-value store, the `ai.chronon.online.KVStore` trait, which its
`Fetcher` reads and its metadata and upload jobs write. This folder is the TemporalStore
implementation of that trait: with it, a Chronon deployment keeps its batch, metadata and streaming
datasets in TemporalStore.

Everything here depends on Chronon only through its **published** artifacts (`ai.chronon:online_2.12`
`0.0.115`, and `ai.chronon:api` for the loader). No Chronon source is copied into this repository.

| folder | what it is |
|---|---|
| [`chronon-temporalstore/`](chronon-temporalstore/README.md) | the `KVStore` and `Api` adapter, a standalone sbt build |
| [`chronon-batch-loader/`](chronon-batch-loader/README.md) | the standalone loader for a Chronon upload table, a standalone sbt build |

## Decisions this integration follows

* **A standalone module in this repository, not a Chronon fork.** It depends on Chronon's published
  `online` artifact as an ordinary library and copies none of its source.
* **gRPC through `ProxyService`.** The JVM has no path onto the Rust direct client, and the proxy
  already derives the owning shard from a table and a key, so the adapter needs no topology.
* **One shared namespace** (`chronon`, configurable); one table per Chronon dataset.
* **Durable writes by default.** The adapter never requests the asynchronous-storage mode.
* **Staged delivery.** Batch and metadata datasets came first, and the standalone batch loader is
  in [`chronon-batch-loader/`](chronon-batch-loader/README.md). Streaming and tiled datasets are
  covered by [`chronon-temporalstore/`](chronon-temporalstore/README.md); the Spark-side `bulkPut`
  remains a separate change and is refused instead of being stored with the wrong semantics.
* **Conformance tests start a real node** (metaserver, data node, proxy) from prebuilt binaries,
  the same idea as the Feast integration's store creator, and are opt-in so `sbt test` stays cheap.

## What is implemented, and what is refused

`TemporalStoreKVStore` implements these `KVStore` methods:

| method | status |
|---|---|
| `create(dataset)` | implemented: creates the dataset's table if absent, idempotently, through the metaserver admin endpoint |
| `multiGet(requests)` | implemented for batch, metadata and streaming datasets |
| `multiPut(requests)` | implemented for batch, metadata and streaming (untiled and tiled) datasets |
| `bulkPut(sourceOfflineTable, destinationOnlineDataSet, partition)` | **refused**: throws `UnsupportedOperationException` ("use the standalone batch loader"). The literal signature is Spark-driver side; the batch loader below does that job |
| `multiPutWithNotification` | **refused**: not overridden, so the trait's default `UnsupportedOperationException` applies. There is no push or notification mode |

Also not provided by the `Api` (`TemporalStoreApi`): stream decoding (`streamDecoder` throws), response
logging (`logResponse` drops the record) and external sources (an empty registry).

## The three building blocks

The integration was delivered as three pull requests on `matrixarkai/TemporalStore`, all merged.

1. **gRPC client and `KVStore` mapping** (#4453). The `chronon-temporalstore/` sbt module: a gRPC
   client for the proxy's `ProxyService` generated from the repository's own
   `proto/temporalstore/v1/temporalstore.proto`, the dataset-to-table and key encoding, and
   `create`/`multiGet`/`multiPut` for batch and metadata datasets. A batch or metadata write is
   `HashMultiSetIfTimestampOlder` on a `_ts` field, so the newest version wins whatever order writers
   arrive in; a read is `HashMultiGet` of the value and the timestamp.
2. **Batch loader** (#4456). A standalone sbt build, [`chronon-batch-loader/`](chronon-batch-loader/README.md),
   that moves one partition of a Chronon upload table (`<group_by>_upload`) into the
   `<group_by>_BATCH` dataset. It reads the upload table's Parquet files directly, stamps every row with
   the partition's `batchEndTsMillis`, writes the serving-info row last, and is idempotent. It takes no
   Spark dependency.
3. **Streaming and tiled writes and reads** (#4469). Extends the same `TemporalStoreKVStore` class to
   serve `<name>_STREAMING` datasets: untiled datasets are pure `FeatureAppend`; datasets named in
   `temporalstore.chronon.tiled_datasets` floor each write's timestamp to
   `temporalstore.chronon.tile_bucket_ms` and write `FeatureAppendWithPolicy` with the `UPSERT` policy,
   so a growing tile overwrites in place. A read becomes a `FeatureQuery` from `afterTsMillis` to now.

On top of these, [`docs/chronon_adapter_scale_benchmark.md`](../../docs/chronon_adapter_scale_benchmark.md)
reports a measured scale benchmark of the adapter; its harness is in
[`chronon-temporalstore/src/test/scala/ai/chronon/online/temporalstore/bench/`](chronon-temporalstore/src/test/scala/ai/chronon/online/temporalstore/bench).

## Known limitations

State these to anyone adopting the integration; each is also in the relevant module README.

* **One fixed tile-bucket size per deployment.** Chronon computes a tile size per `GroupBy` from its
  smallest aggregation window; the adapter does not look that up. `temporalstore.chronon.tile_bucket_ms`
  is one number applied to every dataset in `temporalstore.chronon.tiled_datasets`, and it is wrong for
  any `GroupBy` whose natural resolution differs. The adapter cannot detect the mismatch, because
  Chronon's `PutRequest` and `GetRequest` carry no signal that a write is a tile. A tiled dataset named
  with no bucket size is refused when the `Api` is constructed, not on first write.
* **Writes are durable by default and there is no opt-out.** The adapter uses the server's ordinary
  write path, which commits before it answers, and never asks for the asynchronous-storage mode.
  Write latency therefore includes the commit.
* **No `multiPutWithNotification` and no push mode.**
* **`bulkPut` is refused.** Use the standalone batch loader. A re-run of the same `ds` does not
  overwrite (a tie keeps the first write), so regenerated data under an unchanged `ds` is not picked up.
* **Spark.** The adapter's own code and the batch loader use no Spark API. Chronon's `online`
  artifact itself declares Spark as a compile-scope dependency, so a build of the adapter resolves it
  transitively; a Chronon deployment has it anyway.
* **Proxy timeout.** The proxy's backend call timeout defaults to 200 ms, which a durable write on a
  slow disk can exceed (the write may land but be reported `write_outcome_unknown`, which the adapter
  returns as `false`). Raise `TS_PROXY_IO_TIMEOUT_MS` to fit the storage; treat `false` as "retry".
* **Tested scope.** Conformance tests run against a single-shard, single-node deployment. Multi-shard
  placement, restart durability and a real Chronon `Fetcher` end to end are not covered by the tests.
  The scale benchmark is single-shard too.
* **JDK 17.** Chronon `0.0.115`'s `FlagStore` is compiled for Java 17.

## Quickstart

1. **Run TemporalStore** with a metaserver, a data node and the gRPC proxy
   (`matrixark_rust_metaserver`, `matrixark_rust_datanode`, `matrixark_rust_service_proxy`; the
   environment each needs is in
   [`chronon-temporalstore/README.md`](chronon-temporalstore/README.md#build-and-test) and in the
   conformance test, which starts all three). Note the proxy's **gRPC** bind address
   (`TS_PROXY_GRPC_BIND_ADDR`) and the metaserver's **HTTP** address (`TS_META_BIND_ADDR`).
2. **Build the adapter jar** (JDK 17, sbt 1.9): `cd integrations/chronon/chronon-temporalstore && sbt package`,
   and put it, with its dependencies, on the classpath of your Chronon deployment.
3. **Hand Chronon the `Api`.** Chronon constructs its `Api` subclass with a `Map[String, String]`
   of user settings. Name `ai.chronon.online.temporalstore.TemporalStoreApi` as the online class and
   supply the keys below. Programmatically that is:

   ```scala
   import ai.chronon.online.temporalstore.TemporalStoreApi

   val api = new TemporalStoreApi(Map(
     "temporalstore.proxy.target"    -> "10.0.0.5:50051",          // proxy gRPC listener (required)
     "temporalstore.meta.admin.url"  -> "http://10.0.0.4:9000",    // metaserver HTTP; lets tables be created
     "temporalstore.namespace"       -> "chronon",                 // default
     // streaming datasets that are tiled, and the ONE bucket size they share:
     "temporalstore.chronon.tiled_datasets" -> "TEAM_GB_V1__1_STREAMING",
     "temporalstore.chronon.tile_bucket_ms" -> "300000"
   ))
   val kv = api.genKvStore          // what Chronon's Fetcher reads and writes through
   ```

   How a launcher fills that map depends on your Chronon version; the adapter needs only the map.

| key | default | meaning |
|---|---|---|
| `temporalstore.proxy.target` | required | `host:port` of the proxy **gRPC** listener |
| `temporalstore.meta.admin.url` | unset | metaserver HTTP address. Without it `create` can only check that a table exists, and a first write to a missing table fails |
| `temporalstore.meta.admin.token` | unset | the metaserver's admin token, if it has one |
| `temporalstore.namespace` | `chronon` | namespace every dataset's table lives in (set it to the ingestion account if the proxy enforces one) |
| `temporalstore.timeout.millis` | `10000` | per-call deadline |
| `temporalstore.batch.max.commands` | `256` | commands per proxy call |
| `temporalstore.batch.max.bytes` | `4194304` | payload bytes per proxy call |
| `temporalstore.table.first.shard.id` / `.shard.count` / `.replica.count` | `1` / `1` / `1` | where a newly created table lives |
| `temporalstore.chronon.tiled_datasets` | empty | comma-separated `_STREAMING` dataset names that are tiled |
| `temporalstore.chronon.tile_bucket_ms` | unset | the one tile-bucket size, in ms, for every tiled dataset; required when `tiled_datasets` is non-empty |

4. **Load batch data** with the standalone loader ([`chronon-batch-loader/`](chronon-batch-loader/README.md)): one run
   per `<group_by>_upload` partition, pointed at the same proxy and metaserver.

## Performance

[`docs/chronon_adapter_scale_benchmark.md`](../../docs/chronon_adapter_scale_benchmark.md) holds the
measured single-key and batch `multiGet` latencies at several corpus sizes, with the method, the
control and the caveats. Read its caveats before quoting a figure: it is a WSL virtual machine, a single
shard, a baseline and not a guarantee.

The layout follows [`integrations/feast/`](../feast/README.md): one folder per integration, a README
that names both projects, tests that run without the other project installed.
