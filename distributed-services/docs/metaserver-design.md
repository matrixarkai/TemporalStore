# A general metaserver block

Status: design and plan. Nothing here is built. What it says about current behaviour comes from
reading the code and public documents, not from running them.

## Goal

One metadata service that a distributed graph can use for any storage system, added to Studio as a
block. Placement is general: the metaserver decides where every copy goes, for every customer. A
customer, such as TemporalStore or [MatrixObject](https://github.com/matrixarkai/MatrixObject),
passes two things and no code: the **schema** of its data structures and its **policies**. Together
they are a **kind**. The first two are TemporalStore shards and MatrixObject chunk groups.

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
| `Kind` | the customer's schema and policies, versioned |
| `Group` | a namespace inside one kind: a table, a bucket class, a pool |
| `Unit` | id, kind, group, key span (kind-defined), epoch, state |
| `Replica` | unit, node, role, the epoch it joined at |

Replica sets are stored, not recomputed. Erasure coded and chunk data cannot be found again from
load and health alone.

An `Operation` (add replica, move, repair, split) is a sixth record that lives until it finishes,
so a metaserver restart or leader change resumes it.

## What a customer passes

A kind is data, like a block manifest. The metaserver runs no customer code: behaviour stays in the
customer's own nodes, and the metaserver sends them a fixed set of verbs.

- **Schema** is the shape of the customer's data structures: what is placed, and the fields kept on
  a unit, a replica and a node, and reported as load. The metaserver stores and checks these fields
  and does not interpret them.
- **Policies** say how many copies, where they may go, when a node counts as lost, and when to
  move, repair, split or merge. A policy may refer only to fields the schema declares.

```json
{"kind": "temporalstore-shard", "version": 1,
 "schema": {
   "unit": {"name": "shard", "span": "hash-range",
            "fields": {"table": "string", "start_slot": "integer", "end_slot": "integer"}},
   "replica": {"fields": {"applied_index": "integer"}},
   "node": {"roles": ["data"], "fields": {"memory": "size", "disk": "size"}},
   "load": {"bytes": "size", "keys": "integer", "requests": "integer"}},
 "policies": {
   "redundancy": {"mode": "quorum", "copies": 3},
   "placement": {"spread": ["zone", "host"], "fit": {"bytes": "disk"}},
   "liveness": {"heartbeat": "3s", "down_after": "30s"},
   "on_node_down": "replace-replica",
   "balance": {"by": "bytes", "max_skew": 0.2, "max_moves": 4},
   "split": {"when": {"bytes": "64GiB"}}},
 "verbs": ["open", "close", "add-replica", "remove-replica", "transfer-leader", "split"]}
```

```json
{"kind": "matrixobject-chunk-group", "version": 1,
 "schema": {
   "unit": {"name": "chunk-group", "span": "hash-slot",
            "fields": {"bootstrap_id": "string"}},
   "replica": {"fields": {"shard_index": "integer", "used": "size"}},
   "node": {"roles": ["chunk"], "fields": {"disk": "size", "draining": "boolean"}},
   "load": {"bytes": "size", "objects": "integer"}},
 "policies": {
   "redundancy": {"mode": "erasure", "data": 2, "parity": 1},
   "placement": {"spread": ["zone", "host"], "fit": {"bytes": "disk"}},
   "liveness": {"heartbeat": "5s", "down_after": "15s"},
   "on_node_down": "repair",
   "balance": {"by": "bytes", "max_skew": 0.1, "max_moves": 2}},
 "verbs": ["open", "close", "add-replica", "remove-replica", "repair"]}
```

The numbers are proposals, not either system's current settings.

| Policy | Choices | Decides |
|---|---|---|
| `redundancy.mode` | `quorum`, `write-all`, `erasure`, `single` | How many copies may be lost and what "available" means |
| `placement.spread` | location levels, outermost first | Which failures are kept apart |
| `placement.fit` | a load field and the node field that bounds it | Which nodes have room |
| `on_node_down` | `replace-replica`, `repair`, `reassign`, `wait` | `reassign` is a single owner over a shared store |
| `balance` | a load field, allowed skew, moves at once | When the metaserver moves copies unasked |
| `split`, `merge` | load thresholds | When a unit changes size; the customer's nodes do the work |

`unit.span` is `hash-range`, `hash-slot` or `listed`: how a client turns a key into a unit without
asking each time.

Three limits keep this general:

1. Field types are `string`, `integer`, `boolean`, `size` and `duration`. There are no nested
   records, and a unit's fields are capped at a few kilobytes, so per-object data cannot move in.
2. A new version of a kind may only add optional fields or change policy values.
3. A customer that needs a decision no policy can express runs its own controller, which asks for
   an operation. The metaserver accepts it only if the result still satisfies the policies.

## Protocol

| Call | Who | Does |
|---|---|---|
| `Register` | node | joins with its location, roles and kinds |
| `Heartbeat` | node | renews its lease, reports replicas and load, receives verbs |
| `Resolve` | client | units and replicas for a span, with a revision |
| `Watch` | client, proxy | changes since a revision; a full listing if too far behind |
| `Apply` | operator, customer controller | registers kinds, creates groups, asks for operations; plan first |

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
- A kind file holds the customer's schema and policies. It sits beside block manifests and is
  checked the same way. A graph may override policy values, not the schema.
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
| 0 | Format for a customer's schema and policies, with a validator in Studio; the two kinds above; `registers` on blocks | Studio refuses a wrong kind, a policy naming an undeclared field and an unserved kind. No engine change |
| 1 | Protocol as protobuf; a node registry and location tree as a crate, taken from the TemporalStore metaserver | TemporalStore passes its existing metaserver tests on the crate |
| 2 | Epochs and leases checked by data nodes; replica sets stored | A stopped and restarted old owner is refused; a restart loses no replica set |
| 3 | TemporalStore shard as a kind; table calls kept as a layer above | Create, move and fail over a table through the generic records |
| 4 | MatrixObject nodes register and heartbeat to the core | Both systems' nodes appear in one node list with locations |
| 5 | MatrixObject chunk groups as a kind, including repair | Losing a node restores redundancy; no per-object record in the core |

Measure at steps 3 and 5: resolve and heartbeat latency, and metaserver memory, at 10 times the
units and again at 10 times the stored data. The second must not move them.

## Decisions

Decided: placement is general. The metaserver owns membership and placement for every customer, and
a customer supplies only its schema and policies. Each customer keeps its own data records.

Still open:

1. **Where the code lives.** A crate both repositories depend on is proposed, beside MatrixRaft.
2. **Wider erasure codes.** `data + parity` covers 2 + 1 today; wider codes need placement over
   more failure domains than a small cluster has.
