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
  partitions[(metadata partitions)] --> meta[meta<br/>metaserver x3]
  shards[(TemporalStore shards)] --> meta
  chunks[(MatrixObject chunk groups)] --> meta
  partitions --> raft[matrixraft]
  shards --> raft
  chunks --> ec[erasure]
  meta --> even[rebalance-even]
```

An arrow means "uses". Round boxes are data; square boxes are programs and modules.

## The graph view

[metaserver-ui-mock.html](metaserver-ui-mock.html) is a clickable mock of one screen with three
views of the same graph.

| View | Answers |
|---|---|
| Wiring | what uses what |
| Zones | where each copy is, and what losing a zone would stop |
| Plan | what would change, and what each change costs, before applying |

Clicking a box shows its block and the settings that differ from the defaults, with where each value
came from. Modules are drawn as badges on the data that uses them, not as extra boxes and wires, so
the picture stays readable as a graph grows.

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

## One shape for every block

Every lego is written the same way: a service that runs on its own, a module that is part of another
process, and each kind of data. A distributed service is a graph that wires them together. The
metaserver is one such graph. There is no separate policy file and no second format.

| Line | Says |
|---|---|
| `block` | its name |
| `kind` | `service` (runs on its own), `module` (part of another process) or `data` (is placed) |
| `provides` | what others may wire to it for |
| `requires` | what it must be wired to |
| `accepts` | what it may be wired to |
| `holds` | the kinds of data a service or module stores |
| `gives` | what it hands to the block on the other end of a wire |
| `binds` | what it takes from a wire |
| `settings` | policy and tuning |
| `run` | how to start a service: binary or image, ports, health, metrics, environment, storage, first-time setup |
| `limits` | `min_members`, `max_instances`, `quorum` |
| `traits` | protocol guarantees, tenancy, labels |

Only `block` and `kind` are always needed. A module has no `run`: it is part of the process that
wires it in, through that process's `requires` or `accepts`, and `gives` is what it hands that
process. MatrixCache is a module in a data node or a proxy; Redis is a service.

A block declares the settings it understands. A setting is written as its value, or in a long form
with `type`, `default`, limits and the variable it maps to. A block that requires it may change the
default, and a graph node may change it again. The most specific value wins, and a name nobody
declared is refused. When two wired blocks use one name, it is written `cache.memory-bytes`.

[metaserver-blocks.md](metaserver-blocks.md) writes all 16 blocks Studio has today in this shape,
and sketches Redis Cluster, a Kafka cluster and Ceph.

```json
{"schema": 3, "block": "metaserver", "kind": "service",
 "provides": ["metadata"], "requires": ["replication"],
 "settings": {"spread": "zone", "max-down": 1, "drain": true,
              "down-after": "30s", "on-node-down": "replace"}}
```

```json
{"schema": 3, "block": "matrixraft", "kind": "module",
 "provides": ["replication"],
 "settings": {"copies": 3}}
```

```json
{"schema": 3, "block": "rebalance-even", "kind": "module",
 "provides": ["rebalance"],
 "settings": {"balance": ["bytes"], "max-moves": 2, "split-at": "off"}}
```

A data block has the same shape and three extra lines that only data needs:

```json
{"schema": 3, "block": "temporalstore-shard", "kind": "data",
 "requires": ["metadata", "replication"],
 "keys":   "hash-range",
 "fields": {"table": "string"},
 "load":   {"bytes": "size", "requests": "integer"},
 "settings": {"split-at": "64GiB"}}
```

| Line | Says |
|---|---|
| `keys` | how a key finds its unit: `hash-range`, `hash-slot` or `listed` |
| `fields` | what to keep on each unit |
| `load` | the numbers a node reports for each unit |

The other two kinds of data:

```json
{"schema": 3, "block": "metadata-partition", "kind": "data",
 "requires": ["metadata", "replication"],
 "keys": "hash-range",
 "load": {"bytes": "size"}}
```

```json
{"schema": 3, "block": "matrixobject-chunk-group", "kind": "data",
 "requires": ["metadata", "replication"],
 "keys":   "hash-slot",
 "fields": {"bootstrap-id": "string"},
 "load":   {"bytes": "size", "objects": "integer"},
 "settings": {"on-node-down": "repair", "down-after": "15s"}}
```

Rebalancing is optional: no data block requires it, and `balance`, `max-moves` and `split-at` exist
only where a graph wires a rebalance module. Leaders, applied indexes and parity shards do not
appear at all; the replication module brings them.

Data that needs two placements, such as one table in one zone and another spread over three, is two
graph nodes of the same data block with different settings.

### The settings

| Setting | Declared by | Default | Decides |
|---|---|---|---|
| `spread` | metaserver | `zone` | what two copies must not share |
| `max-down` | metaserver | 1 | copies of one unit that may be away at once for planned work |
| `drain` | metaserver | `true` | move leaders off a host before planned work on it |
| `down-after` | metaserver | `30s` | how long silence means a failure |
| `on-node-down` | metaserver | `replace` | `replace`, `repair`, `reassign` or `wait` |
| `copies` | replication module | 3 | copies of a unit (`erasure` declares `data` and `parity` instead) |
| `balance` | rebalance module | `["bytes"]` | which loads to even out, most important first |
| `max-moves` | rebalance module | 2 | moves at once, which bounds churn |
| `split-at` | rebalance module | off | size at which a unit splits |

Capacity is always a hard limit: a node is never given more than it reports it can hold. The values
are proposals, not either system's current settings.

Planned work is kept apart from failure because it is far more common: Meta reports container stops
for planned events about 1000 times more often than for unplanned ones. An operator or cluster
manager announces it with a deadline, and the metaserver approves only what keeps every unit within
`max-down`. At the deadline the work goes ahead, so the metaserver moves what it must before then.

Three limits keep blocks general: fields and settings are flat and a unit's fields are capped at a
few kilobytes, so per-object data cannot move in; a new version may only add optional lines; and
there are no settings for a single unit. A customer that needs a decision no setting expresses runs
its own controller, which asks for an operation, accepted only if the result still satisfies them.

## Modules

The metaserver's core knows nodes, units, replicas, epochs and operations. It does not know what a
leader, a parity shard or a hot spot is. A module is code inside the metaserver, written once for
every customer; a graph selects one by wiring it.

### Replication

| | `matrixraft` | `erasure` | `single-owner` |
|---|---|---|---|
| Roles | leader, follower, learner | data, parity | owner |
| A move is | add, catch up, hand over, remove | rebuild, then retire | prepare, forward, switch, drop |
| Available when | a majority of voters is | the stripe rules allow | the owner holds its lease |
| Needs from nodes | term, applied index | shard index, checksum state | lease renewal |

A planned move of a leader or owner drops no requests: the new one is prepared first, the old one
forwards to it while clients learn the new route, and only then is the old one removed. Bytes still
replicate between the customer's own nodes. Another quorum protocol is another module.

### Rebalance

A rebalance module proposes moves and changes nothing itself. The core accepts one only if the
"must hold" lines still hold and the replication module can order it safely. `rebalance-even` works
in two speeds: at once for lost or unplaced units, and in periodic rounds for `balance`. A round
picks the moves that reduce the hottest node's load most per byte moved, up to `max-moves`, splits
hot units and merges cold ones, and does nothing while no node is near full.

Hand-written heuristics are enough to start. Meta's sharding system replaced its own with a
constraint solver once they grew brittle, so the module boundary is drawn so that a solver can be a
second module.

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
| `live` | applies to the running node | `max-moves`, `down-after`, `balance` |
| `restart` | the node restarts, one copy at a time | a cache size |
| `move` | data is copied or moved; must be allowed explicitly | `copies`, `spread`, a host change |
| `replace` | cannot be changed in place; needs a new node and a migration | a data block's `keys` |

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
| `Maintenance` | operator, cluster manager | announces planned work; gets back what may stop now |

### Safety rules

1. Every unit has an epoch that only grows. Steps, routes and writes carry it, and a node refuses an
   older one, so a replaced owner cannot keep writing.
2. A single owner holds a lease shorter than `down-after` and stops serving when it lapses.
3. A silent node is suspected before it is declared down, and mass silence stops automatic moves.
4. Nothing on the data path calls the metaserver per request; clients cache routes and refresh them when a node says a route is stale.
5. Every operation that destroys or moves data is rate limited, wherever it starts.
6. A restarted metaserver compares its records with what live nodes report before changing anything.

### Growing past one group

Three copies in one Raft group hold everything at first. When the records outgrow it, the graph
gains a `root` level of three copies that holds only the map of metadata partitions, and `meta`
becomes many partitions placed by `root` with the same rules. `root` never splits, and there is no third level. The launch files start `root` directly, so the metaserver depends on nothing it places itself. A client asks
`root` once and caches the answer.

#### Splitting a partition while it is in use

Built for stored documents only, driven by `split_documents.py`; the map is a document in the first group, not a separate `root`. The rest, which covers tables and shards, is a proposal.

**What is recorded.** `root` holds the partition map: for each partition, a range of keys, the
addresses of its three copies, an **epoch** and a state, `serving` or `sealed`. A key is the
namespace, so one namespace's tables and shards stay in one partition and no change spans two.

**What a partition checks.** Every change carries the epoch the caller read. A partition refuses a
key outside its range, or an old epoch, with `wrong_partition`; the caller then asks `root` again.
The check is made while the change is applied, so all three copies give the same answer, including
for a change that was waiting in the log when the range moved.

**Split and move, in order.** Each step is one replicated change and can be repeated after a crash.

1. `root` records the intent: which range leaves, and where to.
2. The new partition starts, empty, with its range `sealed`.
3. The source seals the leaving range: reads go on, changes to it are refused with `try_again`.
4. The source exports the range from its applied state; the target installs it.
5. `root` gives the range to the target under a higher epoch. This is the one point of no return.
6. The target serves; the source drops the range.

Before step 5 the move is undone by unsealing the source. After it, only forwards. Changes to the
moving range stall from step 3 to step 6, and only those; data nodes keep serving throughout,
because they do not ask the metaserver per request.

**Done when** a test splits a partition while a writer creates and updates tables in both halves, no
acknowledged change is missing afterwards, and killing either leader at each step still ends in one
owner per key.

**What the engine needs:** a range and epoch in the replicated state with the checks above, export
and import of a range (today a snapshot is all or nothing), a node that serves `root`, and callers
that follow `wrong_partition`. Data nodes and proxies hold metaserver addresses today and would need
to learn them from `root`.

**To decide:** whether the key is the namespace (simple, but one huge namespace cannot be split) or
namespace and table; and whether a person starts a split (proposed) or the metaserver does.

#### Splitting tables and shards

A proposal for agreement; none of it is built.

**What the records allow today.** Three things in the TemporalStore metaserver decide the shape:

- Shard ids are chosen by whoever adds a table (`first_shard_id` and `shard_count`), not by the
  metaserver, and a group only sees overlap among its own tables. Two groups could be given the same
  ids with nothing to notice.
- Data nodes are not tied to a namespace. One node can hold shards of any table.
- A node registers with, and sends heartbeats to, one group.

**Proposed shape.** A data node belongs to exactly one group. A group owns some namespaces and the
nodes that serve them. `root` holds the group map and the range of shard ids each group accepts.
Namespaces that share a node stay in the same group, so a split is possible only along a set of
namespaces whose nodes serve nothing else. Placing new namespaces on separate node sets is what
keeps a split possible later.

**Moving a set of namespaces and its nodes**, each step one replicated change:

1. `root` records the intent and the target group.
2. The source seals the set: no table changes, no rebalancing and no failover for its shards.
3. The source exports the namespaces, tables, shard locations, nodes and replication group state.
4. The target installs them and gives every moved node a fresh heartbeat grace period.
5. `root` moves the set to the target under a higher epoch.
6. The source answers the moved nodes' next heartbeat with `wrong_partition` and the target's
   addresses; the nodes register there. Then it drops the records.

Data is not copied: shards stay on their nodes. The price is that a node lost between steps 2 and 6
is not failed over until the move ends, so a move must be short and bounded.

**Engine changes needed:** a group that refuses tables outside its shard id range; export and import of a namespace set; a
heartbeat reply that can send a node elsewhere, followed by data nodes; proxies and clients that ask
`root` which group holds a namespace.

**Done when** a test moves a namespace under reads and writes, loses the leader of either group at
each step, and loses a moved node afterwards and sees it failed over by the target.

**To decide:** (1) one node, one group, or nodes shared between groups with capacity divided by
`root` (no node moves, but every group places onto the same nodes and they heartbeat to several);
(2) whether pausing failover for the moving shards during a move is acceptable.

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

Each step ships alone. Built so far, each as an open pull request: 0, 1 and 3; of step 2, graphs stored in the metaserver, the even rebalancer, and partitions for stored documents but not for tables or shards; a first version of step 4, with its own chunk node and not MatrixObject.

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

Read in full:

| Source | What it changed here | Left out |
|---|---|---|
| [Bigtable, OSDI 2006](https://www.usenix.org/legacy/events/osdi06/tech/chang/chang.pdf) | A root that never splits; clients cache locations; a restarted master rediscovers before acting; keep membership simple and add features only for a real user | A separate lock service |
| [Spanner, OSDI 2012](https://www.usenix.org/system/files/conference/osdi12/osdi12-final-16.pdf) | Operators offer placement choices and applications pick one, done here with graph nodes; a handover before planned loss costs far less than a crash; one replication group per unit | Clock-based leases and transactions |
| [Twine, OSDI 2020](https://www.usenix.org/conference/osdi20/presentation/tang) | Planned work has a deadline; rate limits on destructive operations; running work survives a control plane outage; the control plane starts itself; too much customization blocks later optimization | Machine entitlements and host profiles |

Read in most part:

| Source | What it changed here | Left out |
|---|---|---|
| [Shard Manager, SOSP 2021](https://research.facebook.com/publications/shard-manager-a-generic-shard-management-framework-for-geo-distributed-applications/) | Planned work apart from failure (`drain`, `max-down`); graceful moves; hard limits above ordered goals; control plane split into partitions | A library linked into the customer; regional preferences |
| [Slicer, OSDI 2016](https://www.usenix.org/conference/osdi16/technical-sessions/presentation/adya) | Decisions off the request path; moves chosen by benefit over churn; split hot, merge cold; no balancing without need | Extra copies for hot keys; lock-service leases |

Read in part, as documentation or as an introduction:

| Source | What it changed here |
|---|---|
| [Rebalancer, OSDI 2024](https://www.usenix.org/conference/osdi24/presentation/kumar) | Policy as a few named goals and limits; a solver can come later |
| [CockroachDB distribution layer](https://docs.cockroachlabs.com/docs/stable/architecture/distribution-layer) and [zones](https://docs.cockroachlabs.com/docs/stable/configure-replication-zones) | State only what differs; most specific wins |
| [FoundationDB configuration](https://apple.github.io/foundationdb/configuration.html) | A change shows what it does to fault tolerance before it is made |
| [CUDA Graphs](https://docs.nvidia.com/cuda/cuda-programming-guide/04-special-topics/cuda-graphs.html), [TensorFlow](https://www.tensorflow.org/guide/versions), [PyTorch FX](https://docs.pytorch.org/docs/stable/fx.html) | Define, plan and apply apart; filled-in values stored; older readers refuse |
| [Helix](https://helix.apache.org/Concepts.html), [Kubernetes spread](https://kubernetes.io/docs/concepts/scheduling-eviction/topology-spread-constraints/), [TiDB](https://docs.pingcap.com/tidb/stable/tidb-scheduling), [Ceph CRUSH](https://docs.ceph.com/en/latest/rados/operations/crush-map/), [KRaft](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum), [etcd](https://etcd.io/docs/v3.5/learning/api/) | Named roles per protocol; one spread level; heartbeats carry steps back; failure domains; metadata as a log; leases and watch |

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
