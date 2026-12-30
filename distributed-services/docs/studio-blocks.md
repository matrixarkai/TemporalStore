# Studio blocks: boundaries, configuration and monitoring

How parts of TemporalStore, and other open-source services, become blocks in Studio. This is a design. Where something is built today, it says so.

## The boundary rule

A module is a **canvas block** only if all three hold:

1. It owns state or behavior that one tenant can see.
2. It has typed ports: routes in, events out.
3. It takes the tenant from the platform, never from the caller's payload.

Everything else is **platform-only** (it runs blocks but is not dragged) or a **library** (it is inside a block or a service).

Today only the record and ranking services meet the rule.

## TemporalStore modules

| Module | Owns | Now | To become a block |
|---|---|---|---|
| Record and ranking services (`distributed-services`) | Keyed records, receipts, outbox, ranking windows | Block | Done |
| Studio server | Definitions, tenants, keys, links, plans, logs | Platform-only | Not a block; it hosts the canvas |
| Studio runtime | One shard's record operations | Library | Stays a library |
| Data node | Shards, write-ahead log, storage, cache | Platform-only | Not a block |
| Metaserver | Namespaces, tables, shard placement | Platform-only | Not a block |
| Proxy | Routing and route cache | Platform-only | Not a block |
| Redis-protocol proxy | Connections | Platform-only | A protocol adapter block, with tenant isolation |
| Context and memory data (in the data node) | Agent context and memory | Not in Studio | A block over the existing routes, with tenant mapping |
| Blob and object storage | Large values | Not in Studio | A block with per-tenant buckets |
| Snapshot | Snapshot manifests | Library | Stays a library |
| Feast gateway, other integrations | Adapter state | Outside Studio | External-service blocks, one manifest each |
| Consensus, cache and object libraries | Internal state | Library | Stay libraries |

Engine services are built for a trusted network. Exposing any of them as a tenant block needs the platform to authenticate, map tenants and limit use in front of it.

This rule is about blocks that tenants call. Data node, metaserver and proxy can still be drawn as **infrastructure blocks** that an operator deploys; see the refactoring section.

## Use cases

Each use case is a graph of blocks. "Runs today" means in Studio on one shard.

| Use case | Blocks and wires | In the engine or repository | Runs today | Missing |
|---|---|---|---|---|
| Inventory and orders | inventory record → counters on `reserved`, `restocked` | Studio record operations | Yes, the canvas demo | |
| Quota and rate limits | quota record; wire its events to an audit counter | Studio `limit` operation | Yes | |
| Window reducer and ranking | event source → ranking block with a time window → top results | `runtime/src/window.rs`, `ranking` kind | The ranking block runs | An event wire that carries values into a window |
| Context management | ingest → extract → retrieve → inject, over context state | Data node `/context/*` routes | No | A context block, tenant mapping, model provider settings |
| Agent memory | agent hook → context block → retrieval | `integrations/agent-hooks`, coding-agent plugins | No | Depends on the context block |
| KV cache for LLM serving | vLLM with LMCache → KV cache block → data node | `integrations/lmcache` | No | An external-service block and a data node Studio can deploy |
| Feature serving | Feast → gateway → data node | `integrations/feast`, `crates/temporalstore-feast-gateway` | No | An external-service block and authentication on the gateway |
| Stream processing | Kafka → window reducer → feature or ranking block | Chronon integration | No | A Kafka source block and its manifest |

Order to add them: window reducer wiring, since its block already runs; then context management, which needs only the existing routes and tenant mapping; then KV cache and feature serving, which need deployable infrastructure blocks first.

## Block manifest

Any service, ours or third-party, is described by one manifest, so an open source server plugs in
without a change to Studio. This one is built in:

```json
{
  "schema": 2,
  "block": "redis-exporter",
  "title": "Redis exporter",
  "kind": "external",
  "image": "oliver006/redis_exporter:v1.62.0",
  "port": 9121, "container_port": 9121,
  "health": "/metrics", "metrics": "/metrics",
  "provides": "redis-metrics",
  "requires": ["redis"],
  "binds": {"redis": {"REDIS_ADDR": "redis://{host}:{port}"}},
  "settings": [{"name": "password", "env": "REDIS_PASSWORD", "type": "string", "secret": true}],
  "labels": {"role": "monitoring"},
  "license": "MIT",
  "runnable": true
}
```

[How blocks and graphs are configured](config-design.md) explains each part. The published schema
is `distributed-services/block.schema.json`. Operators add files to `TSSTUDIO_BLOCKS`.

A block is in one of two states today, and the canvas shows which:

| State | Needs | On the canvas |
|---|---|---|
| Listed | A valid manifest, `runnable: false` | Dashed, "planned only"; can be wired, planned and applied, and is left out of the launch file |
| Runnable | A binary or an image | Also written into the launch file |

**Proposed:** contract tests a block must pass before it is offered to others (tenant isolation,
duplicate delivery, restart, health and metrics), typed routes and events on the wires, and a
block that reports its own manifest.

## Refactoring modules so they can be deployed from the canvas

**Goal:** drag a metaserver, proxy, data node, cache, consensus or object store onto the canvas, wire what depends on what, and have Studio produce what is needed to start and monitor them.

### Where they are coupled today

| Coupling | In the code | Effect |
|---|---|---|
| One crate, several servers | `crates/temporalstore-rust` builds the data node, metaserver and proxy | They release and version together |
| Shared types live in the metaserver | `proxy.rs`, `client/`, `raft.rs` and `data_node.rs` use `crate::meta` types | The proxy cannot be built without the metaserver's code |
| Cache used directly | `engine/` and `block_store/` use `matrixcache` types; there is no interface between them | The cache cannot be swapped |
| Consensus | `matrixraft` is used from `raft/raft_matrixraft.rs` | Already a narrow seam |
| Object storage | `matrixobject_direct.rs` wraps `matrixobjectstore-rs`; it is always compiled in | A narrow seam, but not optional |

The servers already run as separate processes and talk over the network. The coupling is mostly at build time, so blocks can be deployed before the code is untangled.

### A schema per module

Each module says what it provides and what it requires. A wire on the canvas joins a `requires` to a `provides`, and a plan is refused while a requirement has nothing wired to it.

| Block | Kind | Provides | Requires | Can Studio start it |
|---|---|---|---|---|
| Metaserver | process | `metadata` | | Yes |
| Data node | process | `shard` | `metadata` | Yes |
| Proxy | process | `request` | `metadata`, `shard` | Yes |
| MatrixRaft | option on a data node | `replication` | three data nodes | As node settings |
| MatrixCache | option on a data node or proxy | `cache` | | As memory settings |
| CacheLib | option on a data node | `cache` | a build that includes it | Not yet |
| MatrixObject | external service | `object` | | Not yet |
| Ceph | external service | `object` | an S3-compatible gateway | Not yet |

An **option** changes how a process is configured and is not a process of its own. A block Studio cannot start can still be drawn and planned, and is shown as not runnable.

```json
{
  "block": "proxy",
  "kind": "process",
  "binary": "matrixark_rust_service_proxy",
  "provides": ["request"],
  "requires": ["metadata", "shard"],
  "config": {"port": {"env": "TS_PROXY_BIND_ADDR", "default": 17000}},
  "health": "/health",
  "metrics": "/metrics"
}
```

### Spin up and observe

Applying a graph produces files, which a person runs:

- a launch script for the process blocks, in dependency order, waiting for each health check;
- a Prometheus scrape configuration for them and for Studio;
- a Grafana dashboard with a row for each block and each wire.

Studio does not start processes itself. That needs its own permissions, limits and cleanup, and comes later. The launch files are for one trusted machine: the engine services have no tenant isolation.

### Order of the refactor

Each step is a separate pull request that leaves behavior unchanged and is checked by the existing tests.

1. **Manifests and generated files.** No engine change.
2. **Shared types** move out of the metaserver module into their own crate.
3. **One crate per server**, so the proxy no longer builds the metaserver.
4. **A cache interface** between the engine and MatrixCache, then a second implementation to prove it.
5. **Object storage behind a feature**, so a build without it is possible.
6. **Each server reports its manifest**, so the canvas reads what is deployed instead of a fixed list.

Steps 2 to 5 touch the engine that other work is changing, so keep each small and merge it quickly.

## Graph configuration

One file describes a graph. It is what `plan` accepts today, so the canvas, the API and a file in a repository all mean the same thing.

```json
{
  "base_revision": "rev_from_the_last_read",
  "services": [
    {"name": "inventory", "kind": "record", "initial": 10,
     "routes": [{"path": "/reserve", "key": "sku",
                 "args": {"quantity": {"min": 1, "max": 100, "default": 1}},
                 "ops": [{"op": "reserve", "amount": {"arg": "quantity"}}],
                 "emit": "reserved"}]},
    {"name": "orders", "kind": "record",
     "routes": [{"path": "/add", "key": "name", "args": {},
                 "ops": [{"op": "increment", "amount": 1}]}]}
  ],
  "links": [{"source": "inventory", "event": "reserved",
             "target": "orders", "route": "/add", "mapping": {"name": "$key"}}]
}
```

**Built:** `base_revision`, `services`, `links`, validation, cycle check, atomic apply.

**Proposed next fields**, each rejected if unknown until it is supported:

| Field | On | Meaning |
|---|---|---|
| `group` | service | Which service group runs it, so related blocks share a process |
| `timeout_ms` | link | How long one delivery may take |
| `retry` | link | Attempts and backoff before an event is set aside |
| `version` | service | Pin a block version |
| `uses` | service | A manifest block instead of inline routes |

## Monitoring many services

The person running a graph should start at the graph, not at a list of processes.

**Every block and wire reports the same signals**, emitted by the platform so block authors add nothing:

| | Block | Wire |
|---|---|---|
| Traffic | requests | delivered |
| Errors | rejected, failed | rejected, retried |
| Latency | p50, p99 | delivery delay |
| Saturation | queue depth, concurrency | backlog, age of oldest event |

**One trace ID** follows a request across calls and events. **Alerts** are on a few end-to-end targets per graph, not on every service. **Drilling down** goes canvas, then block or wire, then traces and logs.

| Capability | Today | Missing |
|---|---|---|
| Per-service requests and latency | Yes | Per-wire latency |
| Trace ID across links | Yes, W3C `traceparent` in Studio | Carrying it into engine calls, which use their own trace ID |
| Wire counts on the canvas | Delivered and rejected, on redraw | Live updates, backlog, age |
| Metrics export | Prometheus text | OpenTelemetry, long-term storage |
| Alerting | Engine has Prometheus rules in `tools/temporalstore-prometheus` | Graph-level targets and alerts |

First to build: backlog and oldest-event age per wire, shown on the canvas. It answers "is the graph keeping up" without any new system.

## From one node to many

Studio runs today in one process on one shard. The order of work:

1. **Versioned writes.** Each record write states the version it read, and is refused if the record moved on. The engine can check this when the write is applied through consensus.
2. **Cluster backend.** The runtime reads and writes a cluster over the engine's client, finding the current leader.
3. **Shared platform store.** Definitions, links, quotas and pending deliveries move out of the server's local database.
4. **Several servers**, with leases for delivery.

Until step 3 is done, run one Studio server, even against a cluster.
