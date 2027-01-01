# Every lego in one shape

The 16 blocks Studio has today, written in the shape proposed in
[metaserver-design.md](metaserver-design.md). A script produced them from
`server/src/blocks.json` and checked that every value is still there. [#5106](https://github.com/matrixarkai/TemporalStore/pull/5106)
makes Studio read this format. The data blocks and the larger sketches below are not loaded by it.

`option` blocks became `module`; `process` and `external` blocks became `service`. A service
without a `run` group, or a module that gives nothing, cannot be started by Studio yet. `holds`
is new.

## Services

```json
{"schema": 3,
 "block": "metaserver",
 "title": "Metaserver",
 "kind": "service",
 "provides": ["metadata"],
 "holds": ["metadata-partition"],
 "gives": {"TS_META_ADDR": "{host}:{port}", "TS_META_GRPC_TARGET": "{host}:{grpc_port}"},
 "license": "Apache-2.0",
 "note": "Namespaces, tables and shard placement.",
 "settings": {
   "stale-after-ms": {"env": "TS_META_STALE_AFTER_MS", "type": "duration", "default": 30000, "min": 1000, "max": 600000, "about": "Silence after which a data node is frozen."},
   "auto-rebalance": {"env": "TS_META_AUTO_REBALANCE", "type": "boolean", "default": true, "about": "Move shards between data nodes on its own."}},
 "run": {
   "binary": "matrixark_rust_metaserver",
   "port": 17001,
   "protocol": "http",
   "health": "/health",
   "metrics": "/metrics",
   "routes": [{"name": "health", "method": "GET", "path": "/health", "about": "Is the process up."}, {"name": "namespaces", "method": "GET", "path": "/namespaces", "about": "List namespaces."}, {"name": "tables", "method": "GET", "path": "/tables", "about": "List tables."}, {"name": "shards", "method": "GET", "path": "/shards", "about": "List shards and where they are."}],
   "env": {"TS_META_BIND_ADDR": "{host}:{port}", "TS_META_GRPC_BIND_ADDR": "{host}:{grpc_port}"}},
 "limits": {"max_instances": 1},
 "traits": {"tenancy": "none"}}
```

```json
{"schema": 3,
 "block": "datanode",
 "title": "Data node",
 "kind": "service",
 "provides": ["shard"],
 "requires": ["metadata"],
 "accepts": ["replication", "cache", "object"],
 "holds": ["temporalstore-shard"],
 "license": "Apache-2.0",
 "note": "Stores and serves shards.",
 "run": {
   "binary": "matrixark_rust_datanode",
   "port": 17002,
   "protocol": "http",
   "health": "/health",
   "metrics": "/metrics",
   "routes": [{"name": "health", "method": "GET", "path": "/health", "about": "Is the process up."}, {"name": "execute", "method": "POST", "path": "/execute", "about": "One command, window reducers and cache reads included."}, {"name": "batch-execute", "method": "POST", "path": "/batch_execute", "about": "Many commands in one request."}, {"name": "ingest", "method": "POST", "path": "/ingest/batch", "about": "Load records in bulk."}, {"name": "context-ingest", "method": "POST", "path": "/context/ingest_extract", "about": "Store context from a conversation."}, {"name": "context-retrieve", "method": "POST", "path": "/context/retrieve", "about": "Find stored context."}, {"name": "context-inject", "method": "POST", "path": "/context/inject", "about": "Build a prompt from stored context."}],
   "env": {"TS_SERVER_BIND_ADDR": "{host}:{port}", "TS_SERVER_GRPC_BIND_ADDR": "{host}:{grpc_port}", "TS_SERVER_NODE_ID": "{index}", "TS_SHARD_ID": "1", "TS_CACHE_DIR": "{dir}/cache", "TS_BLOCK_STORE_DIR": "{dir}/blocks", "TS_INDEX_DIR": "{dir}/indexes"}},
 "traits": {"tenancy": "none", "guarantees": {"durability": "disk"}}}
```

```json
{"schema": 3,
 "block": "proxy",
 "title": "Proxy",
 "kind": "service",
 "provides": ["request"],
 "requires": ["metadata", "shard"],
 "accepts": ["cache"],
 "gives": {"TS_PROXY_ADDR": "{host}:{port}"},
 "license": "Apache-2.0",
 "note": "Routes requests to data nodes.",
 "settings": {
   "route-cache-ttl-ms": {"env": "TS_PROXY_ROUTE_CACHE_TTL_MS", "type": "duration", "default": 1000, "min": 0, "max": 600000, "about": "How long a route is remembered."},
   "connect-timeout-ms": {"env": "TS_PROXY_CONNECT_TIMEOUT_MS", "type": "duration", "default": 200, "min": 1, "max": 60000, "about": "Time to reach a data node."},
   "io-timeout-ms": {"env": "TS_PROXY_IO_TIMEOUT_MS", "type": "duration", "default": 200, "min": 1, "max": 60000, "about": "Time for a data node to answer."},
   "max-retries": {"env": "TS_PROXY_MAX_RETRIES", "type": "integer", "default": 0, "min": 0, "max": 10, "about": "Retries after a failed call."}},
 "run": {
   "binary": "matrixark_rust_service_proxy",
   "port": 17000,
   "protocol": "http",
   "health": "/health",
   "metrics": "/metrics",
   "routes": [{"name": "health", "method": "GET", "path": "/health", "about": "Is the process up."}, {"name": "execute", "method": "POST", "path": "/execute", "about": "One command, sent to the owning data node."}, {"name": "batch-execute", "method": "POST", "path": "/batch_execute", "about": "Many commands in one request."}],
   "env": {"TS_PROXY_BIND_ADDR": "{host}:{port}", "TS_PROXY_GRPC_BIND_ADDR": "{host}:{grpc_port}"}},
 "traits": {"tenancy": "none"}}
```

```json
{"schema": 3,
 "block": "redisproxy",
 "title": "Redis protocol proxy",
 "kind": "service",
 "provides": ["redis"],
 "requires": ["request"],
 "license": "Apache-2.0",
 "note": "Redis clients reach shard 1 through a proxy. With a replicated shard, writes can be refused as not leader.",
 "run": {
   "binary": "redis_proxy",
   "port": 16379,
   "protocol": "resp",
   "health": "tcp",
   "env": {"TS_REDIS_BIND_ADDR": "{host}:{port}", "TS_SHARD_ID": "1"}},
 "traits": {"tenancy": "none"}}
```

```json
{"schema": 3,
 "block": "feastgateway",
 "title": "Feast gateway",
 "kind": "service",
 "provides": ["features"],
 "license": "Apache-2.0",
 "note": "Forwards to a Feast server that you run at 127.0.0.1:6566.",
 "settings": {
   "upstream": {"env": "TS_FEAST_UPSTREAM", "type": "string", "default": "127.0.0.1:6566", "about": "host:port of your Feast server."}},
 "run": {
   "binary": "temporalstore-feast-gateway",
   "port": 17103,
   "protocol": "http",
   "health": "tcp",
   "env": {"TS_FEAST_GATEWAY_BIND": "{host}:{port}"}},
 "traits": {"tenancy": "none"}}
```

```json
{"schema": 3,
 "block": "matrixobject",
 "title": "MatrixObject",
 "kind": "service",
 "provides": ["object"],
 "holds": ["matrixobject-chunk-group"],
 "note": "Studio cannot start an object cluster yet."}
```

```json
{"schema": 3,
 "block": "ceph",
 "title": "Ceph",
 "kind": "service",
 "provides": ["object"],
 "note": "Needs an S3-compatible gateway and an adapter."}
```

```json
{"schema": 3,
 "block": "chronon",
 "title": "Chronon adapter",
 "kind": "service",
 "provides": ["batch-features"],
 "note": "A batch job. Studio cannot run jobs yet."}
```

```json
{"schema": 3,
 "block": "lmcache",
 "title": "LMCache connector",
 "kind": "service",
 "provides": ["kv-cache"],
 "note": "A Python library used inside a model server."}
```

```json
{"schema": 3,
 "block": "redis",
 "title": "Redis",
 "kind": "service",
 "provides": ["redis"],
 "license": "BSD-3-Clause for 7.2; later versions differ",
 "note": "Runs beside the graph. No TemporalStore block reads from it yet.",
 "settings": {
   "max-memory": {"arg": "--maxmemory", "type": "size", "default": 0, "about": "Memory limit. 0 means none."},
   "eviction": {"arg": "--maxmemory-policy", "type": "string", "default": "noeviction", "values": ["noeviction", "allkeys-lru", "allkeys-lfu", "volatile-ttl"], "about": "What goes when memory is full."},
   "password": {"arg": "--requirepass", "type": "string", "secret": true, "advanced": true, "about": "Name of a variable holding the password."}},
 "run": {
   "image": "redis:7.2-alpine",
   "port": 6379,
   "container_port": 6379,
   "protocol": "resp",
   "health": "tcp"},
 "traits": {"tenancy": "none", "guarantees": {"durability": "none", "ordering": "per-key"}}}
```

```json
{"schema": 3,
 "block": "redis-exporter",
 "title": "Redis exporter",
 "kind": "service",
 "provides": ["redis-metrics"],
 "requires": ["redis"],
 "binds": {"redis": {"REDIS_ADDR": "redis://{host}:{port}"}},
 "license": "MIT",
 "note": "Redis figures for Prometheus.",
 "settings": {
   "password": {"env": "REDIS_PASSWORD", "type": "string", "secret": true, "advanced": true, "about": "Name of a variable holding the password."}},
 "run": {
   "image": "oliver006/redis_exporter:v1.62.0",
   "port": 9121,
   "container_port": 9121,
   "health": "/metrics",
   "metrics": "/metrics"},
 "traits": {"labels": {"role": "monitoring"}}}
```

```json
{"schema": 3,
 "block": "kafka",
 "title": "Kafka",
 "kind": "service",
 "provides": ["kafka"],
 "license": "Apache-2.0",
 "note": "One broker. No TemporalStore block reads from it yet.",
 "run": {
   "image": "apache/kafka:3.8.0",
   "port": 9092,
   "container_port": 9092,
   "protocol": "kafka",
   "health": "tcp"},
 "limits": {"max_instances": 1},
 "traits": {"tenancy": "none", "guarantees": {"durability": "none", "ordering": "per-partition"}}}
```

## Modules

```json
{"schema": 3,
 "block": "matrixraft",
 "title": "MatrixRaft",
 "kind": "module",
 "provides": ["replication"],
 "gives": {"TS_SERVER_RAFT": "true", "TS_RAFT_NODE_ID": "{member}", "TS_RAFT_SHARD_ID": "1", "TS_RAFT_NODES": "{peers}", "TS_RAFT_WAL_DIR": "{dir}/raft", "TS_RAFT_AUTH_TOKEN": "{secret}"},
 "license": "Apache-2.0",
 "note": "Replicates a shard across the data nodes that use it. Needs at least three.",
 "settings": {
   "heartbeat-ms": {"env": "TS_RAFT_HEARTBEAT_INTERVAL_MS", "type": "duration", "default": 100, "min": 10, "max": 10000, "about": "Time between leader heartbeats."},
   "election-tick-ms": {"env": "TS_RAFT_ELECTION_TICK_MS", "type": "duration", "default": 50, "min": 10, "max": 10000, "about": "Step of the election timer."}},
 "limits": {"min_members": 3, "quorum": true}}
```

```json
{"schema": 3,
 "block": "matrixcache",
 "title": "MatrixCache",
 "kind": "module",
 "provides": ["cache"],
 "gives": {"TS_CACHE_MEMORY_BYTES": "268435456"},
 "license": "Apache-2.0",
 "note": "Memory cache inside a data node or proxy.",
 "settings": {
   "memory-bytes": {"env": "TS_CACHE_MEMORY_BYTES", "type": "size", "default": 268435456, "min": 1048576, "max": 68719476736, "about": "Memory the cache may use."}}}
```

```json
{"schema": 3,
 "block": "cachelib",
 "title": "CacheLib",
 "kind": "module",
 "provides": ["cache"],
 "note": "Needs a build that includes it."}
```

```json
{"schema": 3,
 "block": "snapshot",
 "title": "Snapshot store",
 "kind": "module",
 "provides": ["snapshot"],
 "note": "A library. No Studio wiring yet."}
```

## New blocks the design adds

These do not exist in Studio. Their values are proposals.

```json
{"schema": 3,
 "block": "rebalance-even",
 "title": "Even rebalancer",
 "kind": "module",
 "provides": ["rebalance"],
 "settings": {"balance": ["bytes"], "max-moves": 2, "split-at": "off"}}
```

```json
{"hash-range": null}
```

```json
{"hash-range": null}
```

```json
{"hash-slot": null}
```

## Other open source systems, in larger setups

These show what the shape needs beyond a single container. They are sketches that have not been
run and are not complete configurations: Kafka also needs listener settings, for example.

| System | How it fits |
|---|---|
| MatrixCache | Fully, as a module inside a data node or proxy (above) |
| Redis, one server | Fully, as Studio runs it today (above) |
| Redis Cluster | Needs `ports` for the cluster bus, `storage`, and `init` to form the cluster once |
| Kafka, one broker | Fully, as Studio runs it today (above) |
| Kafka cluster | Two blocks wired together, with `{id}` unique across the graph and a shared `{cluster-id}` |
| Ceph | Only as a connection to a cluster already running; deploying one is not covered |

Kafka, Redis Cluster and Ceph place their own data, so they hold no data blocks and the
metaserver does not place anything for them. Their replication rules are ordinary settings.

```json
{"schema": 3,
 "block": "redis-cluster",
 "title": "Redis Cluster",
 "kind": "service",
 "provides": ["redis-cluster"],
 "settings": {"replicas-per-primary": {"type": "integer", "default": 1, "min": 0}},
 "run": {
   "image": "redis:7.2-alpine",
   "ports": {"client": 6379, "bus": 16379},
   "storage": ["/data"],
   "health": "tcp",
   "init": "redis-cli --cluster create {peers} --cluster-replicas {replicas-per-primary} --cluster-yes"},
 "limits": {"min_members": 6}}
```

```json
{"schema": 3,
 "block": "kafka-controller",
 "title": "Kafka controller",
 "kind": "service",
 "provides": ["kafka-quorum"],
 "gives": {"KAFKA_CONTROLLER_QUORUM_VOTERS": "{peers}"},
 "run": {
   "image": "apache/kafka:3.8.0",
   "ports": {"controller": 9093},
   "storage": ["/var/lib/kafka"],
   "env": {"KAFKA_PROCESS_ROLES": "controller", "KAFKA_NODE_ID": "{id}", "CLUSTER_ID": "{cluster-id}"}},
 "limits": {"min_members": 3, "quorum": true}}
```

```json
{"schema": 3,
 "block": "kafka-broker",
 "title": "Kafka broker",
 "kind": "service",
 "provides": ["kafka"],
 "requires": ["kafka-quorum"],
 "settings": {
   "replication-factor": {"type": "integer", "default": 3, "min": 1, "env": "KAFKA_DEFAULT_REPLICATION_FACTOR"},
   "min-insync-replicas": {"type": "integer", "default": 2, "min": 1, "env": "KAFKA_MIN_INSYNC_REPLICAS"}},
 "run": {
   "image": "apache/kafka:3.8.0",
   "ports": {"client": 9092},
   "storage": ["/var/lib/kafka"],
   "env": {"KAFKA_PROCESS_ROLES": "broker", "KAFKA_NODE_ID": "{id}", "CLUSTER_ID": "{cluster-id}"}}}
```

```json
{"schema": 3,
 "block": "ceph-gateway",
 "title": "Existing Ceph object gateway",
 "kind": "service",
 "provides": ["object"],
 "gives": {"OBJECT_ENDPOINT": "{endpoint}"},
 "settings": {
   "endpoint": {"type": "string"},
   "secret-key": {"type": "string", "secret": true, "about": "Name of a variable holding the key."}},
 "note": "Connects to a cluster someone else runs. TemporalStore still needs an adapter."}
```
