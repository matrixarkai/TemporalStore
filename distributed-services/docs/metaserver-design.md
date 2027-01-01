# A general metaserver block

Status: design and plan. Nothing here is built. What it says about current behaviour comes from
reading the code and public documents, not from running them.

## Goal

One metadata service that a distributed graph can use for any storage system, added to Studio as a
block. A system plugs in by declaring a **kind**: what its nodes are, what it places, how many
copies it needs and what to do when a node is lost. The first two kinds are TemporalStore shards
and [MatrixObject](https://github.com/matrixarkai/MatrixObject) chunk groups.

## What it owns, and what it never owns

| In the metaserver | Stays with the system |
|---|---|
| Which nodes exist, where they are, whether they are alive | How a node stores bytes |
| Which placement units exist and who holds each copy | Replicating a write between copies |
| The epoch and route of each unit | Per-key and per-object records: manifests, log tails, listings |
| Long-running changes: move, repair, split | Query execution, caches |

The line that matters is the second row against the third. The metaserver keeps one record per
placement unit, never one per key or object, so its size and latency depend on the number of nodes
and units and not on how much data is stored.

## Where the two systems are today

| | TemporalStore metaserver | MatrixObject metaserver |
|---|---|---|
| Unit | Shard: one owner, replicas computed when asked | Chunk group, at most 512 in the catalog |
| Nodes | Register, then heartbeat; frozen after 30 s of silence | Listed as `id@address@failure-domain`; eligible after a verified heartbeat; 15 s expiry |
| Placement | Spread over `/`-separated locations, then hosts | The group is placed; voters carry a failure domain |
| Redundancy | Raft, or a single owner over a shared store | Raft majority, write-all read-one, or 2 data + 1 parity |
| Route freshness | One topology version with an event history | Per-group route with a membership fence |
| Own replication | Optional Raft | MatrixRaft |

Registration, heartbeats, failure detection, the location tree, versioned events and a replicated
log are already needed by both. Tables, shard ranges, load and unload calls, chunk manifests and
erasure layout are not shared and belong to a kind.

## The core model

Five records, all generic.

| Record | Fields |
|---|---|
| `Node` | id, address, location (`zone/host`), roles, kinds served, lease, reported load |
| `Kind` | the declaration below, versioned |
| `Group` | a namespace inside one kind: a table, a bucket class, a pool |
| `Unit` | id, kind, group, key span (kind-defined), epoch, state |
| `Replica` | unit, node, role, the epoch it joined at |

Replica sets are stored, not recomputed. Erasure coded and chunk data cannot be found again from
load and health alone.

An `Operation` (add replica, move, repair, split) is a sixth record that lives until it finishes,
so a metaserver restart or leader change resumes it.

## The kind declaration

A kind is data, like a block manifest. The metaserver runs no code from a plugin: behaviour stays
in the system's own nodes, and the metaserver only sends a fixed set of verbs.

```json
{"kind": "temporalstore-shard", "version": 1,
 "roles": ["data"],
 "unit": {"name": "shard", "span": "hash-range"},
 "redundancy": {"mode": "quorum", "copies": 3},
 "placement": {"spread": ["zone", "host"]},
 "liveness": {"heartbeat": "3s", "down_after": "30s"},
 "on_node_down": "replace-replica",
 "verbs": ["open", "close", "add-replica", "remove-replica", "transfer-leader"],
 "load": ["bytes", "keys", "requests"]}
```

```json
{"kind": "matrixobject-chunk-group", "version": 1,
 "roles": ["chunk"],
 "unit": {"name": "chunk-group", "span": "hash-slot"},
 "redundancy": {"mode": "erasure", "data": 2, "parity": 1},
 "placement": {"spread": ["zone", "host"]},
 "liveness": {"heartbeat": "5s", "down_after": "15s"},
 "on_node_down": "repair",
 "verbs": ["open", "close", "add-replica", "remove-replica", "repair"],
 "load": ["bytes", "objects"]}
```

| Field | Choices | Why it is enough |
|---|---|---|
| `unit.span` | `hash-range`, `hash-slot`, `listed` | How a client turns a key into a unit without asking each time |
| `redundancy.mode` | `quorum`, `write-all`, `erasure`, `single` | Decides how many copies may be lost and what "available" means |
| `on_node_down` | `replace-replica`, `repair`, `reassign`, `wait` | `reassign` is a single owner over a shared store |
| `verbs` | a fixed list | A node refuses what its kind did not declare |

`heartbeat` values above are proposals. Fields a system needs only for itself go under `x-`, as in
block manifests.

## Protocol

| Call | Who | Does |
|---|---|---|
| `Register` | node | joins with its location, roles and kinds |
| `Heartbeat` | node | renews its lease, reports replicas and load, receives verbs |
| `Resolve` | client | units and replicas for a span, with a revision |
| `Watch` | client, proxy | changes since a revision; a full listing if too far behind |
| `Apply` | operator | creates or changes kinds and groups, with a plan first |

Safety rules every kind inherits:

1. Every unit has an epoch that only grows. Verbs, routes and writes carry it, and a node refuses
   an older one. Without this a replaced owner that is still running can keep accepting writes.
2. A single owner holds a lease shorter than `down_after`, and stops serving when it lapses.
3. A silent node is suspected before it is declared down, and mass silence stops automatic moves.
4. The metaserver is itself replicated by Raft over three members in different zones.
5. A node that cannot reach the metaserver keeps serving what its lease allows. Nothing on the
   data path calls the metaserver per request.

## In Studio

- The `metaserver` block gains the kinds it serves. It needs `quorum: true`, so the topology work
  spreads three copies over zones and reports what losing one would stop.
- A data node block declares `registers: ["temporalstore-shard@1"]`. The plan refuses a graph in
  which a node registers a kind that no metaserver serves.
- A kind file sits beside block manifests and is checked the same way.
- A host's zone and name, already in the graph, become the node's location.

So an object store and a sharded database in one graph can share one metaserver, or use two, by
wiring alone.

## What this takes from other systems

| Source | Idea used | Left out |
|---|---|---|
| [Placement Driver in TiDB](https://docs.pingcap.com/tidb/stable/tidb-scheduling) | Heartbeats carry state down and scheduling steps back; labels drive placement | A fixed unit type |
| [Ceph CRUSH](https://docs.ceph.com/en/latest/rados/operations/crush-map/) | Failure domains as a hierarchy; redundancy rules per pool | Clients computing placement from the whole map |
| [Kafka KRaft](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum) | Metadata as a replicated log; a heartbeat fetches changes; fenced state | Topic-specific records |
| [etcd](https://etcd.io/docs/v3.5/learning/api/) | Leases, revisions, watch | A bare key space: every system would rebuild placement |
| [Kubernetes custom resources](https://kubernetes.io/docs/concepts/extend-kubernetes/api-extension/custom-resources/) | A new type is a versioned declaration | Arbitrary schemas and controllers |
| [Vitess topology service](https://vitess.io/docs/reference/features/topology-service/) | Route records separate from the serving path | A pluggable backing store |

## Plan

Each step ships alone and leaves both systems working.

| Step | Work | Done when |
|---|---|---|
| 0 | Kind schema and validator in Studio; the two kinds above; `registers` on blocks | Studio refuses a wrong kind and an unserved one. No engine change |
| 1 | Protocol as protobuf; a node registry and location tree as a crate, taken from the TemporalStore metaserver | TemporalStore passes its existing metaserver tests on the crate |
| 2 | Epochs and leases checked by data nodes; replica sets stored | A stopped and restarted old owner is refused; a restart loses no replica set |
| 3 | TemporalStore shard as a kind; table calls kept as a layer above | Create, move and fail over a table through the generic records |
| 4 | MatrixObject registers and heartbeats to the core for membership only | Both systems' nodes appear in one node list with locations |
| 5 | MatrixObject chunk groups as a kind, including repair | Losing a node restores redundancy; no per-object record in the core |

Measure at steps 3 and 5: resolve and heartbeat latency, and metaserver memory, at 10 times the
units and again at 10 times the stored data. The second must not move them.

## Decisions to make

1. **Replace or coordinate.** This design replaces each system's placement and membership, and
   leaves their data records alone. The cheaper option stops after step 4: shared membership,
   separate placement.
2. **Where the code lives.** A crate both repositories depend on is proposed, beside MatrixRaft.
3. **Whether MatrixObject's small redundancy set is enough.** `data + parity` covers 2 + 1 today;
   wider codes need placement over more failure domains than a small cluster has.
