# A general metaserver, the first product built as a distributed graph

Status: design and plan. Nothing here is built. What it says about current behaviour comes from
reading the code and public documents, not from running them.

## Goal

One metadata service that any storage system can use, described and run as a distributed graph. It
decides where every copy of every unit of data goes. A customer, such as TemporalStore or
[MatrixObject](https://github.com/matrixarkai/MatrixObject), writes no code for this: it describes
its data in one short block and wires it in.

The metaserver is built first, and it is its own first customer: its data is described by the same
kind of block as everyone else's.

## The picture

```mermaid
flowchart LR
  subgraph modules [modules]
    raft[matrixraft<br/>replication]
    even[rebalance-even<br/>rebalance]
    ec[erasure<br/>replication]
  end
  meta[meta<br/>metaserver x3]
  partitions[(metadata partitions)]
  shards[(TemporalStore shards)]
  chunks[(MatrixObject chunk groups)]
  partitions --> meta
  shards --> meta
  chunks --> meta
  partitions --> raft
  partitions --> even
  shards --> raft
  shards --> even
  chunks --> ec
  chunks --> even
```

An arrow means "uses". Round boxes are data; square boxes are programs and modules.

## The metaserver as a graph

This is the whole first product, in the graph format Studio already reads:

```json
{"hosts": [
   {"name": "a", "address": "10.0.0.11", "zone": "z1"},
   {"name": "b", "address": "10.0.0.12", "zone": "z2"},
   {"name": "c", "address": "10.0.0.13", "zone": "z3"}],
 "infrastructure": [
   {"name": "raft",       "block": "matrixraft"},
   {"name": "balance",    "block": "rebalance-even"},
   {"name": "meta",       "block": "metaserver",         "count": 3},
   {"name": "partitions", "block": "metadata-partition", "uses": ["meta", "raft", "balance"]}]}
```

Three zones, one copy in each:

```mermaid
flowchart TB
  subgraph z1 [zone z1, host a]
    m1[meta-1<br/>leader]
  end
  subgraph z2 [zone z2, host b]
    m2[meta-2<br/>follower]
  end
  subgraph z3 [zone z3, host c]
    m3[meta-3<br/>follower]
  end
  m1 -->|log| m2
  m1 -->|log| m3
```

Losing any one zone leaves two of three, so the metaserver keeps accepting changes. Studio draws
both pictures from the graph; the second shows which zone or host cannot be lost.

## Describing data: one block, four parts

Every kind of data is a block with `"kind": "data"` and the same four parts.

| Part | Says |
|---|---|
| `unit` | what is placed, how keys map to it, and any fields to keep on it |
| `reports` | the numbers a node sends about each unit |
| `requires` | which modules it must be wired to |
| `defaults` | only the policy values that differ from the metaserver's own |

The metaserver's own data:

```json
{"schema": 3, "block": "metadata-partition", "kind": "data",
 "unit":     {"span": "hash-range"},
 "reports":  {"bytes": "size", "records": "integer"},
 "requires": ["replication"],
 "defaults": {}}
```

TemporalStore:

```json
{"schema": 3, "block": "temporalstore-shard", "kind": "data",
 "unit":     {"span": "hash-range", "fields": {"table": "string"}},
 "reports":  {"bytes": "size", "keys": "integer", "requests": "integer"},
 "requires": ["replication"],
 "defaults": {"split-at": "64GiB"}}
```

MatrixObject:

```json
{"schema": 3, "block": "matrixobject-chunk-group", "kind": "data",
 "unit":     {"span": "hash-slot", "fields": {"bootstrap-id": "string"}},
 "reports":  {"bytes": "size", "objects": "integer"},
 "requires": ["replication"],
 "defaults": {"on-node-down": "repair", "down-after": "15s"}}
```

Nothing about leaders, applied indexes or parity shards appears here. Those belong to the
replication module a block is wired to.

### Policy values

The metaserver defines each one once, with its type and default. A data block states what differs,
and a graph node's `settings` override that. The most specific value wins.

| Setting | Default | Decides |
|---|---|---|
| `copies` | 3 | voters or owners (an erasure module uses `data` and `parity` instead) |
| `spread` | `zone` | what copies must not share |
| `down-after` | `30s` | how long silence means lost |
| `on-node-down` | `replace` | `replace`, `repair`, `reassign` or `wait` |
| `balance-by` | `bytes` | which reported number to even out |
| `max-moves` | 2 | moves at once |
| `split-at` | off | size at which a unit splits |

The values are proposals, not either system's current settings.

Three limits keep this general:

1. Fields are flat, typed as settings already are (`string`, `integer`, `boolean`, `size`,
   `duration`), and capped at a few kilobytes a unit, so per-object data cannot move in.
2. A new version of a data block may only add optional fields and settings.
3. A customer that needs a decision no setting can express runs its own controller, which asks for
   an operation. The metaserver accepts it only if the result still satisfies the settings.

## Modules

The metaserver's core knows nodes, units, replicas, epochs and operations. It does not know what a
leader, a parity shard or a hot spot is. A module is code inside the metaserver, written once for
every customer; a graph selects one by wiring it.

### Replication

| | `matrixraft` | `erasure` | `single-owner` |
|---|---|---|---|
| Roles | leader, follower, learner | data, parity | owner |
| A move is | add, catch up, then remove | rebuild, then retire | fence and remove, then add |
| Available when | a majority of voters is | the stripe rules allow | the owner holds its lease |
| Needs from nodes | term, applied index | shard index, checksum state | lease renewal |

Bytes still replicate between the customer's own nodes. Another quorum protocol is another module.

### Rebalance

A rebalance module proposes moves and changes nothing itself. The core accepts one only if placement
still holds and the replication module can order it safely. `rebalance-even` works in this order:
repair, drain, fix broken placement, even out leaders, even out load. It moves at most `max-moves`
at a time, rests a unit that has just moved, and stops while many nodes are silent.

## Define, plan, apply

Compute graphs separate describing a graph from running it: a CUDA graph is defined, then
instantiated into a fixed snapshot, then launched, and only some changes can be made to the snapshot
in place. The same split keeps this schema small.

| Stage | Holds | Written by |
|---|---|---|
| Graph | only what the person chose: names, blocks, wires, changed settings | the person |
| Plan | every default filled in, each block's version, where each copy goes, what each change costs | the metaserver |
| Running | the plan now in force, and what nodes report | the metaserver and nodes |

The stored plan keeps the filled-in values, so a new default in a block never changes a running
graph unnoticed. The stages compare nodes by `name`, never by their position in the list.

Each setting says what changing it costs, and the plan shows it before anything happens:

| `change` | Meaning | Examples |
|---|---|---|
| `live` | applies to the running node | `max-moves`, `down-after` |
| `restart` | the node restarts, one copy at a time | a cache size |
| `move` | data is copied or moved; must be allowed explicitly | `copies`, `spread`, a host change |
| `replace` | cannot be changed in place; needs a new node and a migration | a data block's `span` |

A setting that does not say is `restart`. Wires and `count` are fixed when the plan is made; nothing
in a graph depends on a value seen at run time.

Blocks carry `version`, and a setting may be marked `deprecated`. A block also states the oldest
metaserver that can read it (`needs`), so an older one refuses it instead of ignoring what it does
not know.

## What it owns, and what it never owns

| In the metaserver | Stays with the system |
|---|---|
| Graphs, block manifests, hosts | How a node stores bytes |
| Which nodes exist, where they are, whether they are alive | Replicating a write between copies |
| Which units exist, who holds each copy, their epochs and routes | Per-key and per-object records: manifests, log tails, listings |
| Long-running changes: move, repair, split | Query execution, caches |

Its size depends on the number of nodes and units, never on how much data customers store.

## Inside the metaserver

### Records

| Record | Fields |
|---|---|
| `Node` | id, address, zone and host, data blocks served, lease |
| `Block` | a manifest and its version |
| `Group` | a namespace within one data block: a table, a bucket class |
| `Unit` | id, block, group, key span, epoch, fields, last report |
| `Replica` | unit, node, role, the epoch it joined at |
| `Operation` | add replica, move, repair, split; lives until finished |

Replica sets are stored, not recomputed, and operations survive a restart.

### Calls

| Call | Who | Does |
|---|---|---|
| `Register` | node | joins with its zone, host and the data it serves |
| `Heartbeat` | node | renews its lease, reports, receives `open`, `close` and module steps |
| `Resolve` | client | units and replicas for a key span, with a revision |
| `Watch` | client, proxy | changes since a revision; a full listing if too far behind |
| `Apply` | operator, Studio, customer controller | plans and applies graphs, blocks and operations |

### Safety rules

1. Every unit has an epoch that only grows. Steps, routes and writes carry it, and a node refuses an
   older one, so a replaced owner cannot keep writing.
2. A single owner holds a lease shorter than `down-after` and stops serving when it lapses.
3. A silent node is suspected before it is declared down, and mass silence stops automatic moves.
4. Nothing on the data path calls the metaserver per request.

### Growing past one group

Three copies in one Raft group hold everything at first. When the records outgrow it, the graph
gains a `root` level of three copies that holds only the map of metadata partitions, and `meta`
becomes many partitions placed by `root` with the same rules. There is no third level. A client asks
`root` once and caches the answer.

## Where the two customers are today

| | TemporalStore metaserver | MatrixObject metaserver |
|---|---|---|
| Unit | Shard: one owner, replicas computed when asked | Chunk group, at most 512 in the catalog |
| Nodes | Register, then heartbeat; frozen after 30 s of silence | Listed as `id@address@failure-domain`; eligible after a verified heartbeat; 15 s expiry |
| Placement | Spread over `/`-separated locations, then hosts | The group is placed; voters carry a failure domain |
| Redundancy | Raft, or a single owner over a shared store | Raft majority, write-all read-one, or 2 data + 1 parity |
| Route freshness | One topology version with an event history | Per-group route with a membership fence |
| Own replication | Optional Raft (openraft) | MatrixRaft |

Both already need registration, heartbeats, failure detection, a location tree, versioned events and
a replicated log. The two use different Raft libraries, so the metaserver's own log sits behind a
small interface: append, read committed, snapshot, change members.

## Plan

Each step ships alone.

| Step | Work | Done when |
|---|---|---|
| 0 | `kind: "data"` and the module blocks in Studio (manifest format 3); the stored plan with filled-in values and change costs; the graph and zone pictures | Studio refuses a wrong data block, a missing module and unserved data |
| 1 | **First product:** the metaserver as a three-copy graph: node registry, leases, `Apply`, `Resolve`, `Watch`, its log behind the interface | Studio writes the launch files, the three start, and it stays writable after losing any one zone |
| 2 | Studio's graphs stored in it; `rebalance-even`; metadata partitions and `root` | A partition splits and moves while in use |
| 3 | Epochs and leases checked by data nodes; TemporalStore shards as data | Create, move, rebalance and fail over a table; a restarted old owner is refused |
| 4 | `erasure` module; MatrixObject chunk groups as data | Losing a node restores redundancy; no per-object record in the metaserver |

Step 1 takes the registry and location tree from the TemporalStore metaserver as a crate, and that
metaserver must still pass its tests. At steps 2 to 4, measure resolve and heartbeat latency and
metaserver memory at 10 times the units and again at 10 times the stored data. The second must not
move them.

## What this takes from other systems

| Source | What it changed here | Left out |
|---|---|---|
| [CUDA Graphs](https://docs.nvidia.com/cuda/cuda-programming-guide/04-special-topics/cuda-graphs.html) | Define, instantiate and run are separate; changes in place are limited | Streams, events, run-to-completion |
| [TensorFlow graphs](https://www.tensorflow.org/guide/intro_to_graphs) and [versioning](https://www.tensorflow.org/guide/versions) | Unique names; filled-in defaults are stored; a reader can be too old for a graph | Tensors, device placement per operation |
| [PyTorch FX](https://docs.pytorch.org/docs/stable/fx.html) (part) | A small closed set of node kinds; nothing depends on run-time values | Tracing code into a graph |
| [Apache Helix](https://helix.apache.org/Concepts.html) | Roles and state changes are named by the resource, not built into the controller | Per-partition manual assignment |
| [Meta Shard Manager](https://engineering.fb.com/2020/08/24/production-engineering/scaling-services-with-shard-manager/) | A node needs few verbs; each replication type orders a move differently; throttles and fault domains are policy | A library linked into the customer |
| [Google Slicer](https://research.google/pubs/slicer-auto-sharding-for-datacenter-applications/) (abstract) | Balancing decisions stay off the request path; limit churn | Splitting by request key |
| [Meta Akkio](https://engineering.fb.com/2018/10/08/core-infra/akkio/) | The metadata tier keeps a small handle, not the data's own structure | Placement from access history |
| [CockroachDB replication zones](https://docs.cockroachlabs.com/docs/stable/configure-replication-zones) | State only what differs; most specific wins; reject a rule no node can meet | Constraint expressions |
| [Kubernetes topology spread](https://kubernetes.io/docs/concepts/scheduling-eviction/topology-spread-constraints/) | `spread` as one named level | Selectors and skew settings |
| [TiDB scheduling](https://docs.pingcap.com/tidb/stable/tidb-scheduling) | Heartbeats carry state down and scheduling steps back | A fixed unit type |
| [Ceph CRUSH](https://docs.ceph.com/en/latest/rados/operations/crush-map/) | Failure domains as a hierarchy | Clients computing placement |
| [Kafka KRaft](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum) | Metadata as a replicated log; fenced state | Topic-specific records |
| [etcd](https://etcd.io/docs/v3.5/learning/api/) | Leases, revisions, watch | A bare key space |

Not yet studied: how Spanner, Bigtable and FoundationDB bootstrap metadata about metadata, which
bears on the `root` level, and the Helix state model file format.

## Decisions

Decided:

- Placement is general; a customer supplies a data block and settings.
- Data and policy use Studio's block and graph format.
- The metaserver is a distributed graph holding all of its own data, and is the first product.
- Replication, Raft included, and rebalancing are modules.

Still open:

1. **Where the code lives.** A crate both repositories depend on is proposed, beside MatrixRaft.
2. **Wider erasure codes.** 2 + 1 today; wider codes need more failure domains than a small
   cluster has.
