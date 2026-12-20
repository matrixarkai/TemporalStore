<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright 2026 MatrixArkAI -->

# Chronon on TemporalStore

[Chronon](https://github.com/airbnb/chronon) is Airbnb's feature platform. It serves features
through a pluggable key-value store (`ai.chronon.online.KVStore`). This folder holds the
TemporalStore implementation of that interface.

| folder | what it is |
|---|---|
| [`chronon-temporalstore/`](chronon-temporalstore/README.md) | the `KVStore` and `Api` adapter, a standalone sbt build |

## Decisions this integration follows

* **A standalone module in this repository, not a Chronon fork.** It depends on Chronon's published
  `online` artifact as an ordinary library and copies none of its source.
* **gRPC through `ProxyService`.** The JVM has no path onto the Rust direct client, and the proxy
  already derives the owning shard from a table and a key, so the adapter needs no topology.
* **One shared namespace** (`chronon`, configurable); one table per Chronon dataset.
* **Durable writes by default.** The adapter never requests the asynchronous-storage mode.
* **Staged delivery.** This change covers the batch and metadata datasets. Streaming and tiled
  datasets, a standalone batch loader and the Spark-side `bulkPut` follow as separate changes; until
  then the adapter refuses them instead of storing them with the wrong semantics.
* **Conformance tests start a real node** (metaserver, data node, proxy) from prebuilt binaries,
  the same idea as the Feast integration's store creator, and are opt-in so `sbt test` stays cheap.

The layout follows [`integrations/feast/`](../feast/README.md): one folder per integration, a README
that names both projects, tests that run without the other project installed.
