# TemporalStore Distributed Services

Build tenant-aware services over TemporalStore. This directory is the home of the general service platform inside TemporalStore and currently builds against the engine in this workspace.

## Run the local platform

Use Python 3.10+ and the repository Rust build prerequisites on Linux or WSL (a C++ compiler, CMake, libclang and protobuf). Run these from this directory.

```sh
cargo build --release --locked -p temporal-service-local
python3 -m tsstudio dev --template inventory --template quota --template ranking
```

The server prints a Studio link that carries the admin token. It listens on 127.0.0.1:8787 and keeps its data in `~/.tsstudio` (`--home` or `TSSTUDIO_HOME` to change it). A release binary in the workspace `target` is preferred over a debug one; set `TEMPORAL_SERVICE_BIN` to use another.

In another terminal, create a key and call a route:

```sh
python3 -m tsstudio key acme
export TSSTUDIO_KEY=tsk_...
python3 -m tsstudio call inventory/reserve '{"sku": "sku-42", "request_id": "order-1", "quantity": 2}'
python3 -m tsstudio call inventory/reserve '{"sku": "sku-42", "request_id": "order-1", "quantity": 2}'
python3 -m tsstudio logs
```

The second call replays the first receipt. The same request ID with a different body is refused.

Studio has an overview, a service builder with versions and rollback, a playground, a state explorer, request logs, tenants and keys, an API reference and an audit log.

## Define a service

A service is data. Write it as JSON (`python3 -m tsstudio init inventory`) or in Python, and deploy either with `python3 -m tsstudio deploy <file>`.

```python
from temporalstore import Service

app = Service("shop", initial=10)

@app.post("/reserve")
def reserve(ctx, sku, request_id, quantity=1):
    with ctx.atomic(key=sku, dedup=request_id) as tx:
        tx.limit(1, max=5, window_seconds=60)
        tx.reserve(quantity)
        tx.emit("reserved")
        return tx.receipt()
```

The handler runs once, at deployment, with placeholders for the request values. The platform runs the compiled definition, never the Python. Code that branches or computes on a request value is rejected.

Operations are `reserve`, `increment`, `put` and `limit` on one key. `kind: ranking` gives a windowed ranking service.

## Review a change

```sh
python3 -m tsstudio plan shop.py
python3 -m tsstudio deploy shop.py --allow-breaking
```

`plan` grades a change as compatible, a behavior change, breaking or refused. A breaking change, such as removing a route, deploys only with `--allow-breaking`. Changing a key name or a service's kind is refused; deploy it under a new name. `GET /admin/graph?service=NAME` returns the service as nodes and edges.

## Connect blocks

A route with `emit` puts an event in its record's outbox. A link delivers that event to another service's route:

```json
{"source": "inventory", "event": "reserved", "target": "tally", "route": "/add", "mapping": {"name": "$key"}}
```

Add links on the console's Service graph page or with `POST /admin/connect`. An event stays in its tenant. Delivery is at least once; the target applies it once while its receipt is retained (`dedup` of the target service). A rate-limited delivery is retried after 1 second, doubling to 60, and each link advances on its own, so a blocked one does not hold back the others. Links cannot form a cycle, and a deployment or rollback that would break a link counts as breaking. A record keeps at most 100 undelivered events; a link that stays blocked past that loses the oldest.

## Deploy a graph

The Rust server can review several services and their links as one plan and apply all of it or none of it. The Python server cannot.

```bash
curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8787/manage/v1/deployment
```

This returns the live `revision`, `services` and `links`. Send `{"base_revision", "services", "links"}` to `POST /manage/v1/deployment/plan`, then `{"plan_id"}` to `POST /manage/v1/deployment/apply`.

- `services` lists definitions to add or change. Services left out stay as they are.
- `links` is required and complete: a link left out is removed, which is breaking and needs `"allow_breaking": true`.
- A link with the same source, event, target and route keeps its ID, so its undelivered events are not lost.
- Any change since the revision, including through `deploy` or `connect`, makes the plan stale.

Removing a service and rolling a whole graph back are not built.

## Canvas demo

From the repository root, on a fresh data directory:

```bash
cargo run --release -p tsstudio-server -- serve --home /tmp/studio-demo
```

Open the printed link, choose **Service graph**, then:

1. **Load example graph** drafts `inventory` with two wires to two counters.
2. **Plan**, then **Apply**.
3. **Send 5 test orders** sends real requests as a tenant called `demo`; the wires show what was delivered.
4. Drag another block in, wire it, and plan again. Removing a wire asks you to allow a breaking change.

Everything runs in one process on one shard.

## Infrastructure blocks

The canvas also takes engine modules: metaserver, data node, proxy, MatrixRaft and MatrixCache. CacheLib, MatrixObject and Ceph can be drawn but are not started. **Load example cluster** wires three replicated data nodes behind a proxy.

Drag a block from the list onto the canvas, or click it to add it in the first free spot. On a touch screen, drag from the grip at the right of the block in the list, or press and hold the block first; swiping elsewhere scrolls, and swiping empty canvas moves the view. Drop a block onto another to wire the two. A requirement with only one provider on the canvas is wired for you. A wire can be drawn from either end and let go anywhere on the other block. **Delete** removes the selected block or wire, and **Tidy** lines the blocks up.

**Use cases** place a whole set at once: a KV cache for Redis clients, a replicated store, context management, window reducer ranking and a rate limit. The replicated store has a known gap: a write sent to a node that is not the leader is refused.

After **Apply**, **Launch and dashboard files** gives the files that start and observe it; Studio starts nothing itself.

```bash
cargo build -p temporalstore-rust --bin matrixark_rust_metaserver --bin matrixark_rust_datanode --bin matrixark_rust_service_proxy
TS_BIN=target/debug bash launch.sh
```

Redis and Kafka can be drawn too; `launch.sh` starts them as Docker containers on loopback and waits for the port to open. No TemporalStore block reads from them yet.

### Hosts and zones

**Hosts and zones** on the canvas says where the graph runs. Give each host a private address and, if it has one, a zone. Copies of a replicated group are spread across zones, the plan names any zone or host whose loss would stop writes, and there is one `launch-<host>.sh` for each host. Run each on its host, with the same `RAFT_TOKEN`:

```bash
RAFT_TOKEN=... TS_BIN=target/debug bash launch-a.sh
```

**Three zones on this machine** fills in loopback addresses to try it on one Linux machine. See [the design](docs/config-design.md#topology).

### The metaserver, in three copies

The **Metaserver** use case puts three copies of the metaserver on the canvas, replicated by the
`meta-raft` module. Its launch file starts them, and a data node is given every copy's address so it
can follow the leader. `test_metaserver_product.py` runs that file against real binaries, kills the
leader and writes again; the `Studio` workflow runs it. A proxy still holds one address, so it does
not follow a leader yet.

### Tables on placed shards

The **Placed tables** use case adds the `shard-placement` module to the metaserver and
`matrixraft-placed` to the data nodes: the metaserver then opens a replication group for each shard
of a new table. The test file creates a table, writes, kills the data node that leads the shard and
reads the value back from its successor. Changes to the metaserver need the admin token that the
launch file makes. Copies of a shard go to different hosts unless `distinct-hosts` is off.

### Chunk groups

The **Chunk store** use case runs `ts_chunk_node` (`chunk-node/`): objects are cut into data and
parity chunks (Reed-Solomon) and kept by the members of a chunk group. The group table is a document
in the metaserver and an object's group follows from its name, so nothing is recorded per object. A
node that stays silent is replaced: its chunks are rebuilt on another node, then the table changes.
It is a first version: nodes do not authenticate each other, an object is at most 8 MiB and is held
in memory, writes need every member of the group, and a node the checkers cannot reach is replaced
even if clients can still reach it. The first table is made from the nodes registered at that moment
(set `first-table-nodes` to wait for all of them), and a node added later holds nothing until it
replaces a lost one: there is no rebalancing.

### Splitting the metaserver's documents

`split_documents.py` moves the upper part of the metaserver's document names (stored graphs, chunk
tables) to a second metaserver group while both are in use: the source seals the leaving names, the
target installs a copy, the map in the first group changes, and the source drops them. A step that
was interrupted is finished by running it again. Only documents move. Tables and shards do not, and
chunk nodes read the map from their first group and follow it. The launch file and data nodes do not.

### Moving namespaces to a second metaserver group

`move_namespaces.py` moves whole namespaces, with the data nodes that serve them, to an empty
second group while the data nodes keep serving. Both groups refuse table changes and fail nothing
over until it finishes. It needs an engine with `/meta/namespace_move`.

    python3 move_namespaces.py shop --source host:port,... --target host:port,... --servers host:port,...

A data node serving both a moving and a staying table stops the move. Proxies for a moved namespace
have to be pointed at the new group, and groups cannot be merged again.

### MatrixObject

The **MatrixObject cluster** block runs MatrixObject as it is, with its own three metadata servers, three
chunk servers and S3 gateway (`matrixobject/matrixobject_cluster`, on one machine). It sits in the
same graph as the metaserver but does not use it; [the readiness page](docs/metaserver-readiness.md) says
what moving its metadata there would take. Stored objects stay readable when one chunk server is
lost, but new writes are then refused (`root placement could not satisfy replica count`). That is
MatrixObject's rule for the kind of group the block creates: it takes new objects only while all
three members are ready. Writing through a lost server needs a second group, and the catalog tool
the block uses writes only one.

### TemporalStore as a graph

A metaserver in three copies, shard placement, three data nodes with placed shards and a proxy make a
cluster a client reaches through one address. `test_temporalstore_graph.py` launches that graph and
writes through the proxy while the shard leader and then the metaserver leader are killed. A block
that uses a metaserver with shard placement is given its admin token.

A data node that is lost for good is replaced only when `replace-dead-after-ms` on the metaserver is
above zero (`TS_META_RAFT_REPLACE_DEAD_AFTER_MS`). Once a node has been silent that long, and does
not answer the metaserver either, each of its shards gets a new copy on another node, as long as a
majority of the copies is left. Make it longer than any restart you expect. A node that returns is
told to unload its copy; drop a node that never will (`/servers/drop`), or its shards cannot be
repaired a second time.

### Backing up the metadata

`GET /meta/snapshot` on the leader returns namespaces, tables, shard placement, servers and stored
documents. To restore, start an empty metaserver group on the same addresses and send that
`snapshot` to `POST /meta/snapshot` on its leader. It replaces everything the group holds, and
changes made after the backup are lost. Data nodes keep serving meanwhile. The data itself is not in
it. `test_restore.py` runs this.

### Data

A `data` block says what is placed rather than what runs: how its keys are found (`keys`), what is
kept on each unit (`fields`), what a node reports for it (`load`) and its policy (`settings`). Studio
refuses a graph where a data block lacks a module it requires or where nothing holds it. The policy
is recorded with the graph; the engine does not enforce it yet.

### Add a block

Every block is a manifest: the built-in ones are in `server/src/blocks.json`. To add one, put a `.json` file in a directory and start the server with `TSSTUDIO_BLOCKS` set to it.

```json
{"schema": 3, "block": "valkey", "title": "Valkey", "kind": "service", "provides": ["redis"],
 "license": "BSD-3-Clause",
 "run": {"image": "valkey/valkey:8-alpine", "port": 6379, "container_port": 6379, "health": "tcp"}}
```

| Line | Meaning |
|---|---|
| `kind` | `service` runs on its own: `run.image` is a container, `run.binary` a binary under `TS_BIN`. `module` is part of the process that uses it |
| `provides`, `requires`, `accepts` | Port types; a wire joins a block to one that provides what it requires or accepts |
| `gives` | Variables added to each block that uses this one |
| `binds` | The variables this block wants a provider's `{host}` and `{port}` in |
| `settings` | What a graph may change, by name: variable or argument, with units, choices and secrets |
| `run` | `binary` or `image`, `port`, `container_port`, `health`, `metrics`, `env`, `args`, `protocol`, `routes`, `events`. A module has none |
| `limits` | `min_members`, `max_instances`, and `quorum`: members need a majority, so they are spread across zones |
| `traits` | `tenancy`, `guarantees`, `labels`: shown, not enforced |
| `planned` | `true` draws a block that could start as planned only |
| `x-...`, `version` | Your own data; Studio never acts on it |

Files in the earlier flat format (`schema` 1 or 2, or none) still load. `server/src/schema.rs` turns
every version into one internal form, which is all the rest of Studio reads.
Values may use `{port}`, `{grpc_port}`, `{index}`, `{dir}`, `{secret}`, and in `gives` also `{member}` and `{peers}`. The server refuses to start on an unknown field or on text a shell would interpret. A manifest decides what `launch.sh` runs, so add only ones you trust.

The Studio services still run on Studio's own single shard, not on this cluster. These engine services have no tenant isolation: run them only on trusted machines on a private network.

A node on the graph may change a block's `settings` and set `count`; see
[how blocks and graphs are configured](docs/config-design.md).

[block.schema.json](block.schema.json) is the full schema, for editors and other tools. A binary named in `run.binary`
must be in `$TS_BIN` when `launch.sh` runs, so a container (`run.image`) is the usual
way to add your own service. A container reaches nothing else on the host's loopback address.


## Tenant controls

A tenant has a rate limit, a stored key quota and a status; suspending it refuses its keys and holds its events. A key can be limited to some services and can expire: `POST /admin/keys {"tenant": "acme", "services": ["tally"], "ttl_seconds": 3600}`. With its key a tenant can read `GET /v1/_catalog` and `GET /v1/_usage`. All tenants share one shard and one process, so this is logical isolation, not resource isolation.

## Observe it

- **Traces.** Every tenant call returns `X-Trace-Id`; send a W3C `traceparent` header to choose it. Deliveries over links stay in the caller's trace. `GET /admin/trace?id=` and the console's Observability page show the chain.
- **Metrics.** `GET /admin/metrics` with the admin token is Prometheus text: requests by service, route, status and source, a latency histogram, refusals, runtime calls and restarts, and link backlog. Counters restart with the process.
- **Health.** `GET /healthz` answers 200 `ok` or 503 `degraded` without a token. `degraded` means the runtime or delivery thread is down, or a delivery has been blocked for 60 seconds. `GET /admin/health` says which.
- **Charts and failures** on the Observability page come from the retained request log (10,000 rows), so busy periods shorten the window.

Not built: OpenTelemetry export, alerting, spans inside the runtime, and long-term storage.

## Manage it from your own tools

`/manage/v1/` is the versioned management API: services, versions, plans and rollback; tenants and API keys; links; graph, health, metrics, traces and audit. `GET /manage/v1/openapi.json` lists every path and the role it needs.

```sh
python3 -m tsstudio management-token ci --role operator
curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8787/manage/v1/services
```

A `viewer` reads, with customer keys and request IDs in traces masked. An `operator` also changes things. Only the admin token issues or revokes management tokens. Changes are audited with the token's name. Like the rest of this server it is plain HTTP on loopback; `/admin/` remains the console's private interface.

## Use it from a coding agent

`python3 -m tsstudio mcp` is an MCP server over stdio for the running platform. It reads definitions, graphs, metrics and masked logs, and plans deployments. Add `--allow-write` to also offer deploy, rollback and route calls; deploy accepts only a `plan_id`. Configure it in your client with the working directory set to this folder:

```json
{"mcpServers": {"tsstudio": {"command": "python3", "args": ["-m", "tsstudio", "mcp"]}}}
```

For an agent that should act as one tenant, add `--tenant` and put that tenant's API key in `TSSTUDIO_KEY`. It gets the tenant's rights only and never reads the admin token.

It implements the `initialize` handshake, not the stateless 2026-07-28 revision, and has not been tried with a real client.

## What it guarantees today

- The tenant comes from the API key. A request body cannot name one.
- Each mutation of one key is atomic: value, limit windows, receipts and outbox are one engine write.
- A retry with the same `request_id` returns the original receipt while the receipt is kept (`dedup.max` and `dedup.ttl_seconds`). A `429` is not remembered.
- State, keys, versions and receipts survive a restart of the server or the runtime.

## Limits

This is a single-node development platform. One process writes one shard. There is no replication, failover, TLS or remote access. Outbox events are recorded and not delivered. Do not put real data in it.

## Tests

```sh
python3 -m unittest -v test_platform test_developer test_tenancy test_runtime test_window
cargo test --locked -p temporal-service-local
```

## Library use

[inventory.py](inventory.py) runs the same decorator syntax in-process without the gateway, on temporary storage.

## Offline previews

[studio/index.html](studio/index.html) and [studio/cells.html](studio/cells.html) are browser simulations of graph configuration, worker forecasts, Kubernetes YAML export and ranking. They contact no server. The local platform serves them at `/preview` and `/cells.html` in a sandbox. The generated TemporalService resource is a proposal and needs an operator that has yet to be built.

## Cell Window Reducer example

```sh
python3 cell_window.py
python3 -m unittest -v test_window
python3 export_cells.py
```

Open the generated cell-ranking.html. It holds native rankings for two tenants, three windows and two scores. Its placement diagram is illustrative. No cluster is contacted.

The [Python example](cell_window.py) follows the [engine walkthrough](../docs/WINDOW_REDUCE_WORKED_EXAMPLE.md). For user 42 on channel 3 of kind 2, each item has two summed lanes, impressions and clicks. The service, tenant, user, channel and kind form a single logical key. Both writes for item 2 use the exact same millisecond, so the engine merges 60 + 40 impressions and 50 + 30 clicks. Appends made through the library are additive and do not deduplicate retries; the platform's ranking service does, by `request_id`.

- At 25 seconds only item 3 remains.
- At 60 seconds the engine integer ratio ranks item 1 first. Fractional ratios truncate to zero and tie by member ID. Wilson rewards the larger sample and ranks item 2 first.
- At 900 seconds another 1,000 impressions without a click enter item 1's denominator.

### From local to distributed

The working path uses a single owner and shard 1. In a cluster, route the entire key through the proxy and current metadata, write through its Raft leader and read a single authoritative ranking. Never sum replicas. Add shard capacity for more independent keys. Splitting a single hot key needs a separate aggregation design that merges counters before ranking, since combining top-K scores can lose candidates.

## Ownership

- This directory owns Studio, the service definition, the runtime, the future deployment controller and service examples.
- TemporalStore owns consensus, shard placement, replication, shared storage and the core KV APIs.
- Keep platform-specific code here. The runtime Cargo manifest is the only path dependency on the parent engine. Replace it with a versioned dependency before extraction.

See the [implementation and extraction plan](docs/architecture.md).

## Rust server

`server/` is a Rust port of the gateway, links, metrics and management API, with the engine in the same process. It serves the same console and HTTP API. From the repository root:

```bash
cargo run --release -p tsstudio-server -- serve --template inventory
```

The HTTP tests run against it when `TSSTUDIO_SERVER` names the built binary; `test_graph_deploy` runs only then. The MCP server and command line are still Python; they talk to either server over HTTP.
