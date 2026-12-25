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

Any service, ours or third-party, is described by one manifest. Redis and Kafka fit the same shape.

```json
{
  "block": "redis-cache",
  "version": "1",
  "runtime": {"kind": "external", "image": "redis:7", "license": "check before use"},
  "inputs": [{"route": "/set", "type": {"key": "string", "value": "bytes"}},
             {"route": "/get", "type": {"key": "string"}}],
  "outputs": [{"event": "expired", "type": {"key": "string"}}],
  "tenancy": "key_prefix",
  "guarantees": {"durability": "best_effort", "delivery": "at_most_once"},
  "health": "/healthz",
  "metrics": "/metrics",
  "scale_on": "connections"
}
```

A block moves through three states, and the canvas shows which:

| State | Needs | On the canvas |
|---|---|---|
| Listed | A valid manifest | Greyed, with the reason |
| Wireable | Port types that check | Can be drafted and planned, not applied |
| Runnable | An adapter that passes the contract tests, and a license check | Can be applied |

The contract tests cover: tenant isolation, duplicate delivery, restart, health and metrics. Manifests and adapters are not built yet.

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
