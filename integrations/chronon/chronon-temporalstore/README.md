<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright 2026 MatrixArkAI -->

# chronon-temporalstore

A Scala/JVM adapter that implements [Airbnb Chronon](https://github.com/airbnb/chronon)'s `KVStore`
on TemporalStore, over the `temporalstore.v1.ProxyService` gRPC listener. Chronon's `Fetcher` and
metadata store read and write through a `KVStore`; with this module that store is TemporalStore.

It serves batch, metadata and streaming (`<name>_STREAMING`) datasets, both untiled and tiled. The
standalone batch loader lives in [`../chronon-batch-loader`](../chronon-batch-loader/README.md); the
Spark-side `bulkPut` is a separate change and is refused loudly here rather than half-implemented.
See [Scope](#scope).

**⚠️ Tiled streaming has a known limitation: one fixed tile-bucket size for every tiled dataset in
a deployment.** Read [Tiled streaming](#tiled-streaming) before configuring it.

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
| key bytes | one row per key, named `<namespace>:<dataset>:` + `"s:" + literal` (metadata-dataset keys that are printable ASCII) or `"h:" + lowercase hex` (every other key, including every streaming key). The prefix is needed because **a table chooses shards, not a key space**: keys are shard-wide, so two tables on one shard that both held `h:00` would share one row |
| batch/metadata value + version | two hash fields: `v` = the value bytes, `_ts` = the version timestamp as a protobuf `Timestamp` |
| batch/metadata `multiPut` | `HashMultiSetIfTimestampOlder` on `_ts`: the newest version wins whatever order writers arrive in |
| batch/metadata `multiGet` | shared `ProxyBatchHashMultiGet` projection of `v` and `_ts`; one `TimedValue(v, millis)` per key |
| batch/metadata missing key | `Failure(NoSuchElementException)` in that key's `GetResponse.values` |
| streaming (untiled) `multiPut` | `FeatureAppend{key, points: [{timestamp_ms, value}]}` — a pure append, never an overwrite |
| streaming (tiled) `multiPut` | `FeatureAppendWithPolicy{key, points, policy = UPSERT}`, keyed on `tsMillis` floored to `temporalstore.chronon.tile_bucket_ms` — see [Tiled streaming](#tiled-streaming) |
| streaming `multiGet` | `FeatureQuery{key, start_ms = afterTsMillis.getOrElse(0), end_ms = now_ms}` -> one `TimedValue` per `FeaturePoint` returned, in whatever order the server gives them |
| streaming, an unwritten key | `Success(Seq.empty)` — an empty timeline, not `Failure(NoSuchElementException)`: a feature series has no single-key "exists" the way a hash row does |
| `PutRequest.tsMillis = None` | the adapter stamps `System.currentTimeMillis()` once per call |
| `GetRequest.afterTsMillis`, batch/metadata | a version older than the bound is answered as an empty `Success` (the key exists) |
| `GetRequest.afterTsMillis`, streaming | becomes `FeatureQuery.start_ms`, so the server itself does the filtering |
| `create(dataset)` | creates the table if absent, idempotently, through the metaserver admin endpoint (`POST /tables`), for any dataset kind. The proxy's gRPC listener has **no** call that creates a table, so this needs `temporalstore.meta.admin.url`; without it `create` only checks that the table exists and says what is missing |
| first write to a missing table | creates it (when the admin endpoint is configured) and retries once, because Chronon's metadata upload never calls `create` |
| read from a missing table | batch/metadata: every key is `Failure(NoSuchElementException)`. A read never creates anything |
| `GetResponse.request` | the **same object** that was passed in, never a rebuilt `GetRequest` (Chronon's `Fetcher` keys a map on it) |

Notes on behavior you may not expect:

* Batch and metadata reads send the field projection once per proxy batch instead of rebuilding
  a hash command for every key. Duplicate keys, response order, missing-value presence bits and
  per-key errors are preserved. An older proxy that returns gRPC `UNIMPLEMENTED` uses ordinary
  `HashMultiGet` commands for that client thereafter. Other failures do not trigger this fallback.
  Streaming reads continue to use feature timeline commands.
* Each `multiGet` keeps at most `temporalstore.read.max.concurrent.batches` RPCs in flight across
  all its datasets (default 8, range 1–32). Chunks and their commands are created as worker slots
  become available, not all at once. The limit is per call; concurrent callers have independent
  limits. Response order and request identity remain unchanged. List inputs are traversed once
  when assembling responses rather than repeatedly indexed. Writes retain their existing order.
* Each dataset's `multiPut` creates its next write chunk only after the preceding chunk finishes,
  rather than prebuilding every chunk and future chain. Count and payload-byte boundaries,
  sequential writes within a dataset, and input-order outcomes are unchanged. Different datasets
  remain independent; this does not impose a global write-concurrency limit.

* **Ties keep the first write** (batch/metadata only). The server skips a write whose timestamp is
  not strictly newer than the stored one, so two writes at the same millisecond leave the first.
* **A stale write is not an error.** An older version is accepted by the call (`true`) and simply
  not served (batch/metadata) or appended as its own point anyway (untiled streaming — there is no
  "stale" for a pure timeline). `false` means the batch containing that row could not be applied
  (the failure is logged).
* **Only the latest version of a key is kept in batch/metadata.** That is what Chronon serves from
  a batch or metadata dataset. A streaming dataset keeps every point (untiled) or one point per
  tile bucket (tiled); see below.
* **One namespace.** Datasets from every team share the `chronon` namespace by default. Set
  `temporalstore.namespace` to separate deployments.

## Streaming datasets

A dataset named `<name>_STREAMING` is a feature series: every write is a point at a timestamp, and
a read asks for the points after some bound. There are two shapes, chosen **per dataset name**, not
per call — see [Tiled streaming](#tiled-streaming) for why, and for the limitation that comes with
that choice.

### Untiled streaming (the default)

Every `PutRequest` to a `_STREAMING` dataset not listed in `temporalstore.chronon.tiled_datasets` is
a plain `FeatureAppend`: a new point, never an overwrite of an existing one, exactly what Chronon's
Flink/Spark streaming writer re-emits as raw events land (`AvroCodecFn.scala`'s untiled path, the
Spark streaming `GroupBy` writer). A read with `afterTsMillis` set becomes
`FeatureQuery{start_ms = afterTsMillis, end_ms = now}`; without it, `start_ms = 0`.

### Tiled streaming

Chronon's tiled Flink writer (`TiledAvroCodecFn.scala`) does something subtler: as a tile's events
accumulate, it re-emits the **same** tile repeatedly with a growing intermediate aggregate (IR),
keyed by `tsMillis = the latest event's timestamp in the tile` — not the tile's own start. Each
re-emission should **replace** the tile's previous IR, not pile up next to it as a new point.

**The problem: Chronon's own wire format gives the adapter no way to tell a tiled write from an
untiled one.** `AvroCodecFn.scala` and `TiledAvroCodecFn.scala` both produce the exact same
`PutRequest(keyBytes, valueBytes, streamingDataset, Some(tsMillis))` shape — same fields, same
dataset-name convention (`streamingDataset` comes from the same `GroupByServingInfoParsed` either
way). There is no flag, no distinct field, nothing in `PutRequest` or `GetRequest` that says "this
one is a tile". This was confirmed by reading both code paths, not assumed.

So the adapter is told, out of band, in its own configuration:

* `temporalstore.chronon.tiled_datasets` — a comma-separated list of `_STREAMING` dataset names that
  are tiled. Every `_STREAMING` dataset not in this list is untiled.
* `temporalstore.chronon.tile_bucket_ms` — **one fixed bucket size, in milliseconds, for every
  tiled dataset in the deployment.** Each tiled write floors its `tsMillis` to this bucket
  (`tsMillis - (tsMillis % tile_bucket_ms)`) and writes `FeatureAppendWithPolicy{policy =
  UPSERT}` keyed on the floored value, so repeated re-emissions of a growing tile land on the
  same key and overwrite in place. **Not `REPLACE_EXISTING`**, despite the name sounding like
  the right fit: the server only applies `REPLACE_EXISTING` when a point already exists at that
  exact timestamp (`execute_on_shard.rs`: `FeatureWritePolicy::ReplaceExisting => exists`), so
  under that policy the *first* write to a bucket — the common case — would silently write
  nothing. `UPSERT` writes unconditionally and still overwrites in place at an existing
  timestamp, which is what a growing tile needs on every re-emission, including its first.

**⚠️ Known limitation, by design, for this milestone: there is no per-`GroupBy` tile-resolution
lookup.** Chronon itself computes a tile size per `GroupBy` from its smallest aggregation window —
5 minutes, 1 hour or 1 day (see `Resolution.scala` / `ResolutionUtils`) — and different `GroupBy`s
in the same deployment can legitimately want different tile sizes. This adapter does not look any
of that up: `tile_bucket_ms` is one number for the whole deployment, applied to every dataset in
`tiled_datasets`. **If any tiled `GroupBy`'s own natural tile resolution differs from the configured
`tile_bucket_ms`, this adapter's bucketing is wrong for it** — too coarse a bucket silently merges
distinct tiles' IRs into one overwritten point, too fine a bucket leaves what should have been one
tile as several unmerged points. There is no detection of this mismatch; it is a deployment-level
configuration responsibility, not something the adapter checks. A future change could read the
actual per-`GroupBy` resolution instead; this one does not.

**Refused at startup, not on first write.** A `_STREAMING` dataset listed in `tiled_datasets` with
no `tile_bucket_ms` configured makes `TemporalStoreConfig` throw `IllegalArgumentException`
immediately on construction — which, through `TemporalStoreApi`, means at `Api` construction, before
any write is attempted, because the `Api` evaluates its `TemporalStoreConfig` eagerly (not inside a
`lazy val`). A misconfigured deployment fails loudly and immediately, not quietly on whichever
request happens to hit it first.

## Proxy timeout

The proxy gives each backend call `TS_PROXY_IO_TIMEOUT_MS` (200 ms by default). A durable write commits
before it answers, so on a slow disk it can take longer; the proxy then answers `write_outcome_unknown`
and the adapter reports `false` for those rows **although the write may have landed**. Raise the
proxy's timeout to fit your storage, and treat `false` as "retry, the write is idempotent": a retried
`multiPut` carries the same timestamps, and the newest version still wins (batch/metadata) or the
same point is written again (streaming).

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
| `temporalstore.read.max.concurrent.batches` | `8` | in-flight read batches per `multiGet`, across all datasets; 1–32 |
| `temporalstore.batch.max.bytes` | `4194304` | payload bytes per proxy call |
| `temporalstore.meta.admin.url` | unset | metaserver HTTP address (`http://host:port`), used only to create tables |
| `temporalstore.meta.admin.token` | unset | the metaserver's `TS_META_ADMIN_TOKEN`, if it has one |
| `temporalstore.table.first.shard.id` | `1` | first shard a new table spans |
| `temporalstore.table.shard.count` | `1` | shards a new table spans |
| `temporalstore.table.replica.count` | `1` | replicas per shard for a new table |
| `temporalstore.chronon.tiled_datasets` | empty | comma-separated `_STREAMING` dataset names that are tiled (see [Tiled streaming](#tiled-streaming)) |
| `temporalstore.chronon.tile_bucket_ms` | unset | the one fixed tile-bucket size, in milliseconds, for every dataset in `tiled_datasets`; **required** if that set is non-empty, refused at startup otherwise |

The proxy listener is plaintext: bind it on a trusted network or terminate TLS at your ingress
(see [`docs/proxy_admission_and_scope.md`](../../../docs/proxy_admission_and_scope.md)). If the proxy
enforces an ingestion account, set `temporalstore.namespace` to that account.

## Scope

In this module: `create`, `multiGet`, `multiPut` for batch, metadata and streaming (untiled and
tiled) datasets.

Refused on purpose:

* `bulkPut`: throws `UnsupportedOperationException("use the standalone batch loader")`. It is
  Spark-driver side, and this module takes no Spark dependency of its own.
* `multiPutWithNotification`: not overridden, so `KVStore`'s default
  `UnsupportedOperationException` applies.
* A tiled `_STREAMING` dataset with no `tile_bucket_ms` configured: refused at `Api`/config
  construction (see [Tiled streaming](#tiled-streaming)).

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

### Corpus-size benchmark

With the three release binaries configured as above, run from this module:

```sh
sbt "Test/runMain ai.chronon.online.temporalstore.bench.ScaleBench --sizes 1000,100000,1000000 --read-concurrency 8 --out-dir target/scale-c8"
```

`--read-concurrency` sets the adapter's per-`multiGet` outstanding-batch limit (1 through 32,
default 8). Use separate fresh output directories for controls such as 1, 8 and 32. It does not
change corpus sizes, deterministic request generation, warm-up/sample counts or value verification.
This is a local single-shard, three-process benchmark, not a multi-host scalability result.

Each arm writes buffered `samples/*.csv` containing every read call in execution order, including
warm-ups, pre/post-load verification, failed calls and all latency outliers. Each row records the
corpus, phase, shape, iteration, measured flag, request count, planned logical proxy-call count,
read concurrency, arm-relative start and duration in nanoseconds, status and error. `call_error`
and `verification_error` abort the arm; its sample file is closed before propagating the failure.
Existing sample files are never overwritten. Error newlines are escaped as `\n` and `\r`.

Within each arm, `measured=true` and `status=ok` identify latency-summary samples. The entire
`warmup.csv` arm is excluded from `results.md`; warm-up and verification rows in other files also
have `measured=false`. Value checks, logical fanout counting and sample serialization are outside
request clocks. Logical proxy-call counts do not include transport retries or measure bytes.
The harness retains its pressure, resource and control-drift guards; failing a guard does not
turn the run into a qualified performance result. No throughput or latency improvement follows
from these controls alone.

## Dependency note

`ai.chronon:online` declares Spark 3.1 as a compile-scope dependency, so a build of this module
resolves it transitively (a Chronon deployment has it anyway). The adapter's own code touches none
of it.
