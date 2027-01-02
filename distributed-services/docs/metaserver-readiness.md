# Metaserver: what it covers and what production still needs

Status on 2027-01-01. Nothing described as built here is merged yet.

## TemporalStore

The general metaserver is today's TemporalStore metaserver with additions (a document store,
document partitions), so it does what that one does. The additions are in pull requests #5112 and
#5115.

## MatrixObject

MatrixObject runs its own metaserver (`matrixarkai/MatrixObject`, `src/bin/metaserver.rs`, and
`src/cluster/meta_*.rs`). The general metaserver does **none** of its duties today. Its request
codes, grouped:

| Duty | MatrixObject requests | In the general metaserver |
|---|---|---|
| Node and gateway liveness | `HeartbeatRootNode`, `ExpireRootNodeHeartbeats`, `ListRootNodes`, `HeartbeatChunkNode` | Data node registry only, with different records |
| Placement | `PlanObjectPlacement`, `PlanConstrainedPlacement` | Shard placement only |
| Chunk groups | `ReadChunkGroup`, `GroupIdentity`, `ReportChunkNode`, `Membership`, `ChunkCatalog` | None |
| Chunk routes | `ReadChunkRoute`, `ReadChunkRoutes`, `ReadChunkRoutesWide`, `ListChunkRoutes` | None |
| Publication | `PublishChunkManifest`, `ReadChunkManifest`, `ListChunkManifests`, `NativeObject` | None |
| Log chunks | `LogChunk` | None |
| Rolling upgrades | `Features` | None |

`ts_chunk_node` (#5114) is a small first version of chunk groups and repair. It is not MatrixObject
and does not replace it.

**A conflict with the design.** MatrixObject's catalog names objects (up to 100,000 per metaserver),
so its metaserver does keep a record per object. The design says the general metaserver keeps none.
Taking over every MatrixObject duty cannot honour both.

### Three ways forward

| | What happens | Cost | What you get |
|---|---|---|---|
| **A. Compose** | MatrixObject keeps its metaserver. Studio runs it, its chunk servers and gateways as blocks in the same graph; the general metaserver holds the graph. | Small | One graph and one console; two metaservers |
| **B. Share the core** | Consensus, node liveness and placement become a crate both metaservers use; each keeps its own records. | Medium to large, in both repositories | One implementation of the hard parts |
| **C. Port** | Every duty above moves into the general metaserver. | Very large: MatrixObject's metadata code is a few hundred kilobytes, plus a data migration with no downgrade | One metaserver; per-object records after all |

**Proposed:** A now, then B where the two duplicate each other. C only if one metaserver process is a
requirement in itself.

## Before it can be called production ready

| Needed | State |
|---|---|
| A proxy keeps working when the metadata leader is lost | #5117 (HTTP; the gRPC target still does not move) |
| Data nodes follow the leader | Exists today |
| A data node lost for good is replaced | Not done: the metaserver moves a copy only off a node that answers, with every voter up, so the shard stays on the copies left (#5132) |
| Restarting everything, and restarting one process at a time under writes | Tested in #5129 and #5133 |
| Survives losing a zone, on separate machines | Not tested: every failover test runs on one machine |
| Access control and transport security between every caller and the metaserver | To be specified |
| Upgrade and rollback | An older binary cannot read the new log entries; no procedure |
| Backup and restore, including documents | Not specified or tested |
| Tables and shards in more than one metadata group | First version in #5126 and #5127: namespaces and their data nodes move to an empty group. No record of which group holds which namespace yet |
| Load: heartbeat and lookup latency and memory at 10 times the units and stored data | Not measured |
| Launching on more than one machine from Studio | Not tried |

## Next

The TemporalStore distributed graph, after the choice above.
