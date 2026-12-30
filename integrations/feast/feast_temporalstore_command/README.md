# TemporalStore as a Feast online store — over the native command surface

A [Feast](https://github.com/feast-dev/feast) **online store** that talks to a
TemporalStore data node over its own command surface: protobuf
shared-field `POST /batch_hash_multi_set_protobuf` writes and
`POST /batch_hash_multi_get_protobuf` reads, with command-batch routing for
augmented writes and older nodes.

The latest-value path supports bounded writes and reads, timestamp-conditioned
updates, TTL, and async Feast calls. Optional history and aggregate queries use
the feature-series commands described below; teardown is exact only when key
tracking was enabled before materialization.

**Start here:** [Configuration](#install-and-configure) |
[Reads](#reads) | [Writes](#writes) |
[History](#write_feature_history) | [Teardown](#teardown) |
[Serving costs](#latency-amplification-and-allocations) |
[API coverage](#what-of-feasts-onlinestore-contract-is-covered).

## Which integration point this is

Feast has three pluggable slots that are easy to conflate. This is the first
one:

| slot | what it does | this package |
| --- | --- | --- |
| **online store** | serves the latest feature values to `get_online_features` | **yes — this is it** |
| offline store | answers point-in-time-correct historical queries for training | no |
| materialization engine | moves rows from the offline store into the online store | no — the stock engines write **into** this store by calling `online_write_batch` |

So TemporalStore becomes a *materialization target* as a consequence of being
an online store, which is the normal arrangement; nothing here replaces
`feast materialize`.

## Install and configure

```bash
pip install feast ./integrations/python-sdk ./integrations/feast
export PYTHONPATH="$PWD/integrations/feast${PYTHONPATH:+:$PYTHONPATH}"
```

```yaml
# feature_store.yaml
project: my_project
provider: local
registry: data/registry.db
entity_key_serialization_version: 3
online_store:
  type: feast_temporalstore_command.TemporalStoreCommandOnlineStore
  transport: grpc
  host: 127.0.0.1
  port: 17202
  shard_id: 1
  max_batch_commands: 512
  max_async_read_batches: 1
  max_write_batch_commands: 4096
  max_batch_request_bytes: 4194304
  skip_dedup: false          # see "Writes" below
  adaptive_timestamp_prefetch: true
  key_ttl_seconds: null      # see "Teardown" below
  write_feature_history: false
```

Bring a single-node TemporalStore up with
`docker compose -f docker-compose.single-node.yml up`. The datanode serves HTTP
on port 17102 and gRPC on port 17202 at the same time. Each Feast client chooses
its transport in `online_store`. The default is `grpc`. For direct HTTP, set
`transport: http`, `port: 17102`, and the datanode's `shard_id`.
Both transports use protobuf for reads, writes, history, aggregates and teardown.
Metadata-routed and proxy-routed tables use gRPC.
For wide shared-field and timestamp-conditioned writes, direct HTTP sends the
protobuf rows incrementally with a fixed request length. This avoids building
an additional full request buffer in the client.

Applications can call Feast's public HTTP API through the
[TemporalStore Feast gateway](../../../README.md#serve-feasts-http-api-through-temporalstore).
It passes through the installed Feast server's routes, JSON schemas,
authentication, and HTTP response status codes. The gateway's `/openapi.json`
describes the endpoints available in that deployment.

Keep your existing Feast entities, feature views, and offline sources; this
online-store configuration does not register or populate them. Run `feast apply`
and materialize the selected views before serving. The
[public API example](../../../README.md#read-features-with-feast) shows synchronous
and asynchronous reads from a configured Feast repository. The binary transport uses the shard's configured durability policy.

## Why the command surface and not the RESP port

TemporalStore also has a Redis-protocol front end, which lets Feast's stock
Redis online store point at it. That path works, and it is a reasonable thing
to want. It costs three things this one does not:

1. **Three processes instead of one.** The RESP front end's internal client
   refreshes table topology before a write, which a bare data node does not
   serve, so it needs `metaserver` + `datanode` + `proxy` behind it.
2. **One HTTP round trip per Redis command.** `serve_redis_proxy` issues one
   `/execute` per command it decodes, so a pipelined `HMGET` over N entities
   becomes N sequential round trips. This package groups entity reads into
   bounded `/batch_hash_multi_get_protobuf` requests.
3. **A byte-encoding workaround.** Feast's Redis store names a hash field by
   the 4-byte little-endian murmur3 of `"{view}:{feature}"` — arbitrary bytes.
   A hash field on the command surface is a `String`, so this package uses the
   readable `"{view}:{feature}"` directly and never has to encode a digest at
   all.

## Layout

One TemporalStore hash per `(project, entity key)` — the same granularity
Feast's Redis store uses.

| part | value | note |
| --- | --- | --- |
| key | `"{hex(serialize_entity_key(ek))}:{project}"` | TemporalStore keys are UTF-8 `String` and a serialized entity key is binary, so it is hex-encoded: **2x on the key, nothing on the value** |
| field | `"{view}:{feature}"` | readable; Feast's Redis store stores a 4-byte digest here instead |
| field | `"_ts:{view}"` | the row's event timestamp, a serialized protobuf `Timestamp` |
| value | `ValueProto.SerializeToString()` | **byte-identical** to what Feast's Redis, SQLite and Postgres stores keep |

Values matching byte for byte is what makes a latency comparison against those
stores mean anything. Keys do not match — the hex encoding is a real difference
in stored key footprint, and it is written down here so nobody quotes a
footprint ratio without knowing.

## Latency, amplification, and allocations

Choose the complete serving workflow before tuning a batch limit. Latest-only
materialization, raw history, numeric windows, TTL, and tracked teardown have
different command counts and storage costs; they are not one benchmark workload.

| Concern | Supported behavior and tradeoff |
|---|---|
| Latest-value latency | Compact reads share the field projection and deduplicate compatible entity plans within a request. Request only the needed features; larger returned values still cost transport and protobuf decoding. |
| Batch latency versus throughput | Defaults are 512 read commands, 4,096 write commands, and 4 MiB of encoded request data. Smaller batches can reduce work per request while increasing round trips and commit work. A caller batch can span several requests, not one atomic transaction. |
| Wide latest-value writes | Direct HTTP and direct gRPC can build shared-field protobuf requests from prepared values. HTTP sends the body in bounded chunks with a fixed content length. Each gRPC batch uses a unary RPC. These paths retain the configured batch limits. |
| Mostly stale writes | Keep `skip_dedup: false`. Eligible routes compare timestamps on the node; adaptive prefetch can skip client feature serialization for rejected rows, at the cost of an extra fresh timestamp read. Augmented and older-node fallbacks have different concurrency guarantees. |
| History write amplification | `write_feature_history` adds raw series writes; the default integer projection adds numeric series writes too. `compact_numeric_history` avoids the numeric copy. With the shard rollup gate enabled, eligible uncapped sums use an in-memory prefix index on current nodes. |
| Cleanup amplification | `track_keys_for_teardown` adds tracking writes. TTL or logical deletion does not establish that physical files have been reclaimed; account for maintenance and retained storage separately. |
| Allocation pressure | Shared projections, request-local planning, binary values, and deferred ownership on eligible conditional writes reduce specific copies. Entity keys, protobuf serialization, response values, and server metadata still allocate. Neither request limits nor payload-cache capacity are process-RSS limits. |

Public Feast reads populate their final protobuf response columns directly rather
than retaining an intermediate feature dictionary per entity and copying a second
set of response vectors. Duplicate destinations still own independent messages;
timestamp normalization, missing-value statuses, and view metadata are preserved.
The provider's `online_read` and the public projection builder each reuse up
to 64 decoded timestamp encodings within a batch or projection. In two local
`get_online_features` runs with 2,048 rows, two integer features, and four
interleaved timestamps, median latency fell by 14–16% over HTTP and 11–12%
over gRPC. In the initial cache-only runs with a distinct timestamp per row,
HTTP median latency rose by 1.6–4.1% and gRPC median was nearly unchanged.
Avoiding a temporary datetime during validation then reduced median latency
for that distinct-timestamp workload by 3–5% over HTTP and 2–3% over gRPC
relative to the cache-only version. Peak Python allocation was flat.

The TemporalStore Feast serving wrapper uses faster RFC 3339 timestamp formatting
on response-cache misses with Feast 0.67.0. The installed formatter handles other
Feast releases and dates before year 1000, preserving the HTTP response schema.

Ordered streamed projections assemble small values in bounded 4 KiB column frames,
avoiding a Python protobuf wrapper lookup and parser call for each cell. Reordered
or repeated destinations use indexed slots when needed; large values retain their
ordinary parser path. Frame decode failures still roll back the whole response.
Large runs of missing values are filled with bounded protobuf frames. Wide
responses also hold intermediate status codes in a byte buffer before populating
the protobuf status column. Missing values and their status codes remain
explicit in the response. These changes reduce temporary Python allocation
during projection. Peak memory for an entire request also depends on transport,
entity planning, and the response itself.

The common bounded binary request path also sizes its initial encoding arena to
the estimated request size, capped at 256 KiB. The encoder can grow when needed,
and the existing encoded-byte limit remains enforced. These changes reduce
specific temporary allocations, not all native allocations or process memory.

### Keep the latency states separate

Measure end-to-end Feast calls, not only a node command or an in-process cache hit.
Separate first-query reads after materialization, repeated query-cache hits,
payload-cache misses, reads after restart, and reads concurrent with writers.
Record entity count, selected fields, payload size, batch size, concurrency, and
p50/p95/p99 latency together with accepted rows/s and requests/s. A CPU instruction
or allocation reduction alone does not establish a service-latency improvement.

`online_read_async` and `online_write_batch_async` do not switch the node to async
storage or remove its persistence barrier. Keep acknowledgement policy,
replication, storage medium, and maintenance settings explicit when comparing
backends. Binary transport preserves feature bytes; it does not prove lower
latency for every workload or compatibility fallback.

### Account for each kind of amplification

Distinguish request/response bytes, cumulative physical bytes written per accepted
logical feature byte, retained storage per live feature byte, and bytes allocated
per operation. State whether keys, timestamps, metadata, history copies, tracking,
replication, and maintenance are included. Retained file size is not cumulative
write amplification, and allocation traffic is not peak resident memory.

On an isolated shard, pass `--arms ts_sync --write-amplification` to
`integrations/feast/benchmarks/bench_feature_serving.py` to report WAL and block
counter deltas for the synchronous bulk write window. The denominator is the
serialized Feast feature values offered across all rows, excluding keys and
timestamps. This measurement excludes later maintenance, other storage layers,
and device-level writes.
Use `--temporalstore-transport http` to repeat the same workload over native
binary HTTP. In standalone data-only WAL mode, eligible shared unconditional
hash writes over binary HTTP and acknowledge-only gRPC can remain WAL-resident
until materialization. Pass `--write-amplification-dump` to add a cumulative
measurement through a forced shard dump after the serving phases and before
teardown. The reported byte counters still cover only the WAL and block store.

Pass `--allocation-samples 5` to the same benchmark to sample peak traced Python
memory for online reads, serving, and a repeat write of the first batch. The
allocation probes run after the latency and write-counter measurements. They
measure client Python heap peaks and exclude native allocations and server memory.

Use `integrations/feast/benchmarks/bench_http_gateway.py` with `--direct`,
`--gateway`, and `--cases` to compare public Feast HTTP operations. The case
file is a JSON array. Each case supplies `method`, `path`, and expected
`status`, with optional `json`, `headers`, `match_body`, and `route` (the
OpenAPI path template for a parameterized URL). Use repeatable requests on an
isolated Feast project because the benchmark sends each case to both URLs.
It checks OpenAPI parity, reports operations without success cases, and
writes JSON Lines with request and decoded response body sizes and latency. With
`--allocation-samples`, it also reports HTTP client Python heap peaks.

A minimal `cases.json` measures the health route and checks that the body matches.

```json
[{"method": "GET", "path": "/health", "status": 200, "match_body": true}]
```

```bash
python integrations/feast/benchmarks/bench_http_gateway.py \
  --direct http://127.0.0.1:6566 --gateway http://127.0.0.1:17103 \
  --cases cases.json --allocation-samples 5
```

For successful vector-search cases, use a separate environment with Feast
0.69 and its qdrant extra. Run the vector HTTP fixture with a new directory.

    python integrations/feast/benchmarks/serve_vector_http_fixture.py /tmp/feast-vector-cases

For Feast 0.67, the Milvus Lite fixture exercises the same vector API cases.
The following commands were verified on Linux.

```bash
python -m pip install "feast[milvus]==0.67.0" "pymilvus==2.5.18" \
  "milvus-lite==2.5.1" "setuptools<81" uvicorn
python integrations/feast/benchmarks/serve_vector_http_fixture.py \
  /tmp/feast-vector-cases --backend milvus
```

Point the gateway upstream at 127.0.0.1:25023 and pass the generated
cases.json to the benchmark. The fixture seeds the selected local vector store and
uses fixed embeddings to exercise real search results without a remote model.

### Gateway TCP behavior

The gateway enables `TCP_NODELAY` on client and upstream connections. In two
alternating Linux loopback runs per version, ordinary two-row
`get-online-features` calls sent 1,286 TCP payload bytes and about eight TCP
segments in total across both hops, with similar median latency before and
after the change.

A separate fixture sent six one-byte HTTP chunks spaced 1 ms apart in each
direction. Median latency fell from about 88 ms to 15 ms, while aggregate TCP
segments rose from about 32 to 44 per exchange. TCP payload stayed at 620 bytes
per exchange. These counts came from Linux per-socket TCP counters and exclude
link-layer bytes. Proxying traffic over real networks can yield different
segment counts and latencies. [TCP counter results](https://github.com/matrixarkai/TemporalStore/pull/4363#issuecomment-7830299782)

For configuration-specific measurements and reproduction commands, use the
[benchmark guide](../../../docs/feast_online_store_benchmark.md). Published results
apply to their recorded workloads; they do not establish that every Feast API is
faster than another store. Work under qualification is not a shipped guarantee.

## Reads

`get_online_features_async` and `online_read_async` use the provider's async
protobuf projection over gRPC or native HTTP when available. Older routes can
fall back to blocking work in a thread. Larger gRPC replies can use a thread
to decode, and `online_write_batch_async` runs the synchronous writer in a thread.

In a local test with 32 concurrent readers, the native async projection
submitted zero Python workers for 384 reads per round. The blocking fallback
submitted 384. Median round time fell from 160 to 54 ms over HTTP and from
230 to 163 ms over gRPC. Each read projected eight fields for eight entities.

For native HTTP and async gRPC projection responses of at least 1 MiB (direct
or metadata-routed, including the proxy shared-projection route),
the provider can read
the standard successful protobuf layout directly and copy each returned value
once. Other layouts and error responses use the generated protobuf decoder.
In a local decoder benchmark with 48 present values of 64 KiB each, plus empty
and missing cells, requested allocator bytes fell from 6.30 MB to 3.15 MB per
response.

Large async reads can overlap up to `max_async_read_batches` projection batches (range
1 to 32). The default 1 preserves serial dispatch; increase it only when workload
measurements show a benefit, since parallel requests can contend at a busy node.
Single-batch reads use a direct path without child tasks or an extra result-list
copy. Results retain input order, including repeated keys. During prefetched
gRPC reads, the provider can borrow large cells from a canonical reply while
building its public response. Raw client projection methods still return bytes.

In a local async gRPC read of 384 entities with one approximately 8 KiB
feature per entity, splitting into three 128-row requests with two in flight
reduced peak traced Python allocation from about 6.6 MB for a single reply
to about 3.5 MB with borrowing. At those same batch settings, borrowing
reduced p95 from 17.0 ms to 14.4 ms in a separate paired run.
Set `max_vector_read_batch_commands` to cap the number of unique vector keys per
precomputed-vector projection. This optional cap works alongside
`max_batch_commands` and defaults to the existing read batching. A smaller cap
reduces the amount of vector data held in a single reply and can add RPCs.

Pending async batches are cancelled on failure. A running blocking gRPC call
may continue until its request deadline. Request and concurrency limits do not
cap response size or process memory.

In an async serving lifecycle, await the provider's `aclose()` before stopping
its event loops. Synchronous `close()` still closes blocking connections and
initiates async cleanup on the owning loops; it does not wait for that cleanup.
`asyncio.run()` also closes registered session lifetimes during async-generator
shutdown. Applications managing loops manually must call
`loop.shutdown_asyncgens()` before `loop.close()`, including when a client is
reused across loops. Stopping a loop without normal async shutdown is unsupported.

Feature views with matching entities and join-key aliases reuse one entity
deduplication and protobuf plan within each serving request. Different alias
maps remain separate. The plan is discarded after the request, so later calls
cannot reuse stale entity values or row positions.

`online_read` over N entity keys uses ordered protobuf
`/batch_hash_multi_get_protobuf` requests and responses bounded by key
count and encoded request bytes. The projection is encoded once per batch
instead of repeating every feature field beside every entity key. Successful
responses carry one top-level status, positional value rows, and sparse indexed
errors instead of one status and response tag per entity. Nodes without the
route are detected once per client and use `/batch_execute`.
The answers are positional; a short answer is refused
rather than zipped, because a missing slot would shift every value onto the
wrong feature and read downstream as a stale feature rather than as an error.
Repeated requested feature names are collapsed before the projection is sent,
so they do not add wire bytes or protobuf decoding work. Version-tagged feature
views use isolated field namespaces and are supported by both direct and Feast
orchestrated reads.

An entity that was never written reads back as `(None, None)`, not as a dict of
empty values.

Known read-only requests reconnect once if a pooled connection closes, reusing
the same encoded request. A truncated response is released before the retry
starts, so recovery does not retain that partial body alongside the new response.
The blocking retry path also covers history and numeric aggregate reads
and the older command-batch routes. Timeouts, invalid decoded payloads, and server
refusals are not retried. Writes, mixed read/write batches, and unknown command
kinds are never automatically resent: a lost write response does not prove the
write was not applied. A retried read can observe a newer concurrent update;
this does not make a multi-request caller batch a snapshot transaction.

## Writes

`online_write_batch` sends the common latest-value batch through
the packed timestamp-set routes: field names are encoded once, followed by
ordered `(entity key, timestamp, values)` rows. TTL writes use a distinct route
and fall back to timestamp reads plus TTL-bearing hash commands when that route
is unavailable. The serving node must support the combined command; older
nodes reject it rather than silently retaining keys. The server compares timestamps,
writes accepted rows, and arms their optional key expiry under one shard guard;
stale rows neither write data nor refresh their expiry. This removes the
timestamp-read round trip and a separate expiry command from the common TTL
materialization path. Mixed feature layouts and writes augmented with history
or teardown tracking use bounded `/batch_write` command batches.
When TTL is configured, each hash write in those batches carries its own
expiry; it does not need a second command for the same entity.
A batched timestamp read also serves augmented writes, mixed layouts, older-node
fallbacks, and the adaptive stale-traffic path below. That projection uses
the compact shared-field read route, so `_ts` crosses the wire once per batch.
Reads retain the 512-command response bound while writes
default to 4,096 commands and remain capped at 4 MiB of encoded request data.
Nodes without either binary write route are detected once per client and use
`/batch_write` or `/batch_execute`:

* **`skip_dedup: false` (default)** — the common latest-only, shared-layout path
  atomically compares the stored event timestamp and writes newer rows on the
  server, normally without a preliminary timestamp read. History, teardown tracking,
  mixed layouts, and older-node fallbacks use a separate timestamp projection
  and write path; that read-then-write fallback is not an atomic conditional
  update across concurrent writers. Within a call, rows sharing an entity key
  retain the newest queued latest value rather than the last arrival.
* **`skip_dedup: true`** — disables stored-timestamp suppression and uses the
  unconditional write path. Use it only when input ordering is guaranteed;
  an older materialization can otherwise replace a newer stored value.

With `adaptive_timestamp_prefetch: true` (default), each client thread learns a
single routing hint. A conditional batch with at least eight unique rows and at
least 75% stale rejections enables a timestamp-only pre-read for following batches.
Stale rows are then skipped before feature serialization; survivors still use the
atomic conditional route when their layout supports it. A batch with at most 25%
stale rows disables the hint. Ratios between those thresholds keep its current state.
Local duplicate rows do not inflate the learned stale ratio.

Only the hint persists: timestamps and feature values are read afresh, so deletion
or expiry cannot leave a cached timestamp fence. The hint is thread-local and resets
when the client closes. Fresh traffic normally keeps one write request; the first
fresh batch after stale traffic may pay a pre-read plus a write. Set the option to
`false` to keep the nonadaptive path. History, teardown tracking and `skip_dedup`
do not use this policy. Mixed-layout and older-node fallbacks retain their existing
read-then-write concurrency limits.

### Interleaved materialization

`interleave_materialization: true` is the default for eligible latest-only
timestamp-conditioned rows. Supporting nodes apply at most 64 rows or about
256 KiB of estimated row data per application slice, then release the engine
guard so queued projected reads and other batches can run. A single oversized
row is not split; gRPC message and encoded request limits still apply. These are
work bounds, not process-memory limits or a latency guarantee.

Each row's fields, event timestamp and TTL remain atomic. Different row groups
may become visible independently before the call returns. Every slice appends
and registers its complete WAL frames before releasing the guard; synchronous
requests await a final durability barrier before success is returned. This does
not enable asynchronous storage or add a durability barrier per slice. It can
produce more WAL records, so measure appended bytes, records and syncs separately.

With `transport: http`, eligible conditional writes use the interleaved
protobuf route by default. Set `interleave_materialization: false` to opt into
the atomic batch route. A route-level 404 falls back to the atomic protobuf
route for that batch and caches that capability per client. A failed
call can leave a durable prefix.

Mirrored requests and incompatible storage modes retain their existing path.
Lifecycle authorization is checked before every slice; row-level quotas,
timestamp suppression, readonly/recovery gates and TTL rules still apply. A WAL
commit failure on the interleaved path fences serving until shard recovery.
History and teardown-augmented materialization retain their existing write paths.
Batch/projection admission is FIFO, but background maintenance and single-command
paths do not thereby acquire a global fairness guarantee. Snapshot overflow keeps
the existing under-lock streaming behavior.

### Payload copies and persistence

The serving node borrows binary conditional-request values until admission and
timestamp checks finish, then encodes accepted rows into owned packed frames.
Stale rows avoid owned per-feature payload buffers on this path. Older encodings,
duplicate-row requests, and mirrored writes can use the owned compatibility path.
Complete-row overwrite bookkeeping reuses resident field identities; partial
updates retain the general field-update path.

Small packed rows can remain WAL-backed until safe materialization. This does
not turn synchronous acknowledgement into asynchronous persistence. Deferred
materialization, retained file size, cumulative write amplification, and serving
latency are different measurements; use the
[benchmark guide](../../../docs/feast_online_store_benchmark.md) before drawing
cross-store throughput conclusions.

### `write_feature_history`

Latest-only ingestion serializes values directly into bounded request rows,
without creating an intermediate tuple for each feature. History ingestion
reuses the serialized values already prepared for its series writes.

Off by default. When on, every value is *also* appended to a feature series
keyed by `(view, entity, feature)` at its event timestamp, so the history
behind the served value stays queryable through `FeatureQuery`. Scalar Int32
and Int64 values also get an ASCII-integer projection for native windowed
`FeatureAggQuery`; the raw serialized history remains unchanged. The adapter's
`query_feature_aggregate` accepts `sum`, `avg`, `min`, `max`, `first`, `last`,
`count`, and `events`. Numeric operations require an integer feature; counts
read the raw series. Existing history written before the numeric projection
needs backfilling before numeric queries can include it.

For write-heavy history workloads, set `compact_numeric_history: true` alongside
`write_feature_history: true`. This stores each numeric value only in the raw
serialized series and sends numeric windows through `FeatureProtoAggQuery`.

In one local gRPC test with synchronous storage, materializing 8,192 integer
events across 128 entities took 44.6 ms per batch at the median with the
numeric projection and 33.9 ms with compact history. Through an explicit dump,
WAL writes totaled 513,253 and 361,170 bytes respectively. Block-store writes
totaled 748,169 and 535,520 physical bytes. Both layouts returned the expected
results for 105 aggregate windows.

For materialization batches that interleave repeated entity objects, the
provider can reuse their encoded keys within the batch. In an isolated
4,096-row key-planning test for 128 repeated entities, peak Python memory for
planning fell from about 1.05 MB to 118 KB. Batches of unique entities or
adjacent repeats showed virtually the same peak as before. A separate HTTP
materialization run verified identical aggregate results and storage writes.

The protobuf provider builds the latest-value commands that accompany history
directly from prepared fields and values. For 256-row batches in a local compact
history fixture, median peak traced Python memory per materialization batch fell
from about 124 KB to 115 KB over gRPC and from 133 KB to 124 KB over native HTTP.
Both transports returned the expected results for 105 aggregate windows.
The serving node must support that command. Current nodes decode single-field
Int32 and Int64 protobuf values directly during numeric scans. They retain
protobuf decoding for values with additional fields. With the shard's `control_rollup`
gate enabled, current nodes lazily build an in-memory prefix index for compact
`sum` queries that omit the count cap and fit the configured history read bound.
The first eligible read builds the index from the retained points. Later reads
reuse it until a write invalidates it. The integer projection uses its existing
rollup ladder. Other numeric reducers and count-capped sums scan their selected
points, as do compact sums on nodes that support the query but lack its index.
When consecutive points share a packed block, current nodes reuse the decoded
block for the duration of the scan.

In one local Feast gRPC benchmark, a batch of 16 windows over 1,024 compact
Int64 points went from 283.07 ms to 0.87 ms for minimum and from 281.11 ms to
0.99 ms for average (median of 10 timed batches). Over the full read loop,
compressed frame reads fell from 455,392 to 448. Each arm recorded one
physical block-store read of 3,957 bytes. The result depends on how many
points share a block and the cache configuration.

Native history range reads apply the requested limit to the timestamp index
before copying addresses. Unfiltered reads reserve the result buffer from that
bounded window. In two local runs of 90 verified gRPC reads per limit, datanode
allocation traffic fell by about 12–13% at 512 points and 15% at 1,024 points.
Single-point allocations differed by about 2% or less. These figures count
bytes requested from the allocator, including reallocations.

Existing raw points remain queryable when switching to compact mode. Before
switching back, rebuild the integer projection for any points written in compact
mode. Otherwise numeric queries omit those points while `count` still includes
them from the raw series.

Use `benchmarks/bench_aggregate_serving.py --compact-numeric-history` to
measure the compact layout explicitly; its JSON report records the selected mode.
The runner also accepts `--aggregator` for `sum`, `avg`, `min`, `max`, `first`,
`last`, `count`, and `events`. It verifies the selected reducer's answers and
records its name; reports marked `void` must not support performance claims.

`query_feature_aggregates` sends many windows through bounded ordered batches.
Each batch prepares the feature-type lookup and versioned view name once;
window bounds, feature types, and aggregate names are still validated per query.
The provider can encode a common history key or time window once per protobuf
batch. When both keys and windows repeat, it can send each distinct key and
window once and preserve query order with pairs of indexes. Direct gRPC and
metadata-routed reads use `BatchFeatureAggregate`. Across shards, the client
sends each owner its compact projection and restores the original query order.
Direct HTTP uses
`/batch_feature_aggregate_protobuf`. Older datanodes and batches that do not
fit a compact form use the regular protobuf batch route.
For successful compact batches, updated datanodes can send the ordered signed
integer results as one packed Protobuf field. Older datanodes and batches with
errors return the per-command responses.
Current serving nodes evaluate `last` backward from the selected window's end,
stopping at the first readable point. A count cap still selects the earliest
points in the window, and a readable nonnumeric last value still returns zero.
The repeat-gated 1,024-entity benchmark measured a median 4,207 aggregate
queries/s at batch 64, with every full-window and tail-window result verified.

Repeated events for the same entity-feature within one Feast write batch are
consolidated into one multi-point history command. The latest-value hash is
also written once per entity, using the newest accepted event in that batch.
This preserves every history timestamp without paying three commands per event.

Serving reads do not change: `online_read` always answers from the hash. That
is deliberate, and it is worth knowing why. `FeatureQuery` returns a window in
**ascending** timestamp order and truncates with `take(count)`, so asking it
for "the latest point" costs O(points in the window), not O(1). It is a history
read, not a latest-value read. Turning this flag on adds one history append
per feature series in a write batch and leaves the read path alone.

## Teardown

TemporalStore's command surface has **no key-space scan** — there is no `SCAN`,
`KEYS` or prefix enumeration among the commands — so `teardown` cannot discover
what was written unless something recorded it.

* `track_keys_for_teardown: true` records each entity key in a per-view set, so
  `teardown` enumerates and deletes this view's hash fields and both history
  series layouts, including data written before a numeric-history mode change. Tracking
  is distributed over 1,024 deterministic sets to keep each container small.
  Teardown pages those sets with exclusive cursors and bounded responses; it
  requires a serving node with `SetScan` support.
  It still costs one extra write per row, so it is off by default.
* Set `split_latest_teardown_tracking: true` with exact tracking enabled to
  record new latest-only writes separately. Teardown can skip history deletes
  for those members. It still checks history for entries from the original
  tracking sets and writers with history enabled. Current adapters scan both
  families after the setting is turned off. Use a current adapter to tear down
  projects that have used this setting.
* With exact tracking off, `teardown` **logs a warning and leaves the rows**. It does not
  report success for work it did not do. `key_ttl_seconds` expires the latest
  entity hash and, for new history writes, each history series. History TTL
  requires a serving node that supports `FeatureAppendWithTtl`; older nodes
  reject the command rather than retaining history without the requested TTL.

## What of Feast's `OnlineStore` contract is covered

**Tested against `feast==0.67.0`.** Read from that version's
`OnlineStore` class rather than from its documentation, because the two differ:
only four methods are abstract, and several of the rest raise instead of
no-opping, which decides whether inheriting them is safe or a latent failure.

Partial is written as partial below. Nothing here is rounded up.

| method | required? | status |
| --- | --- | --- |
| `online_write_batch` | **abstract** | **implemented** — bounded native shared-row writes for eligible latest-value batches; augmented and older-node paths use compatible command batches |
| `online_read` | **abstract** | **implemented** — bounded binary batch calls for N entities with a compatibility fallback |
| `update` | **abstract** | **implemented** — nothing to create (the surface is schemaless); views being removed are swept through the teardown path |
| `teardown` | **abstract** | **partial** — exact only with `track_keys_for_teardown`, which spreads keys over 1,024 deterministic sets and is off by default because it adds one write per row. Async commit is supported. With tracking off, teardown logs that it cannot enumerate instead of claiming success |
| `online_read_async` | optional, **base raises** | **implemented** — without it `get_online_features_async` fails outright |
| `online_write_batch_async` | optional, **base raises** | **implemented** |
| `close` | optional, base is `pass` | **implemented** — closes blocking connections and initiates async cleanup |
| `aclose` | provider extension | **implemented** — awaits loop-owned async pool cleanup |
| `plan` | optional, base returns `[]` | **inherited, and correct** — a schemaless surface needs no infra objects |
| `initialize` | optional, base is `pass` | inherited; nothing to initialise |
| `retrieve_online_documents`, `retrieve_online_documents_v2` | optional, **base raises** | **not implemented — vector search is not supported by this provider** |
| `read_precomputed_vectors`, `write_precomputed_vector` | optional, base has generic feature-row implementations | **implemented** — writes the compatible synthetic feature field without an unused timestamp and reads repeated entities through one deduplicated compact projection |
| `get_online_features`, `get_online_features_async` | provided by Feast | inherited and exercised, including version-tagged views; compatible feature views are coalesced into one compact projection per entity set |

### Against Feast's own process for a new online store

Feast's `docs/how-to-guides/customizing-feast/adding-support-for-a-new-online-store.md`
lists six steps. Where they apply to a package outside Feast's tree:

| step | status |
| --- | --- |
| 1–2. `OnlineStore` + `OnlineStoreConfig` classes, `OnlineStore` suffix | done; Feast resolves `type:` by import path and imports `<ClassName>Config` from the same module, so no entry-point registration is needed |
| 3. reference it from `feature_store.yaml` | done, documented above |
| 4. test it against Feast's suite | **partially exercised; not a green full-suite result.** `feast_repo_configuration.py` and `feast_online_store_creator.py` supply `AVAILABLE_ONLINE_STORES`, `FULL_REPO_CONFIGS` and an `OnlineStoreCreator` that starts a data node. The recorded Feast 0.67.0 `tests/integration/online_store/test_universal_online.py` run reports **5 passed, 14 skipped, 1 error**; see the breakdown below. The separate `tests/test_feast_api_conformance.py` drives five public-API checks against a live node |
| 5. dependencies | done; `pyproject.toml` keeps Feast itself optional |
| 6. documentation | this file, plus the benchmark write-up |

Feast's bar for a plugin to stop being "contrib" is its own CI running the full
suite against the store, plus two owning contributors. **Neither is met**, so
treat this as alpha.

### Running the conformance tests

```bash
cd integrations/feast
# starts its own node from target/release/server, tears it down after
PYTHONPATH="$PWD" python feast_temporalstore_command/tests/test_feast_api_conformance.py
# or point at a node you already run -- it must be an EMPTY shard
TEMPORALSTORE_TEST_ADDR=127.0.0.1:17602 TEMPORALSTORE_TEST_GRPC_ADDR=127.0.0.1:17202 PYTHONPATH="$PWD" python \
  feast_temporalstore_command/tests/test_feast_api_conformance.py
```

Exit codes are three distinct outcomes, not two: `0` passed, `1` failed, **`2`
skipped entirely because no node was reachable, which is not a pass.**

### Feast's universal online-store suite: the measured result

`tests/integration/online_store/test_universal_online.py` from Feast 0.67.0,
run against this store with the hooks above: **5 passed, 14 skipped, 1 error.**
The parameterisation confirms it was ours —
`LOCAL:File:TemporalStoreOnlineStoreCreator:python_fs:False`.

**Passed (5):** `test_online_retrieval_success`,
`test_online_retrieval_with_event_timestamps`, `test_online_list_retrieval`,
`test_online_retrieval_with_shared_batch_source`, `test_write_to_online_store`.

**Skipped (14), and the reason is the same for every one of them:** `got empty
parameter set ['environment']`. They are not skipped because this store failed —
Feast gates them on fixtures that this configuration does not provide. They are
mostly vector-search (`test_retrieve_online_documents`, `..._v2`,
`..._milvus_documents`, `test_openai_search*`, `test_retrieve_online_image_search_hybrid`)
which this provider does not support anyway. **Three of them are worth wanting
and are not yet covered:** `test_entity_ttl_online_store`,
`test_online_store_cleanup` and `test_async_online_retrieval_with_event_timestamps`.

**Error (1):** `test_async_online_retrieval_with_event_timestamps_dynamo` — a
DynamoDB-specific test, unrelated to this store.

### Running it yourself, and the four things that block it

None of these are this store's doing; they are what Feast 0.67.0's test tree
needs, and each was found by being **named** rather than guessed:

1. **`pytest<8`.** Feast pins `pytest>=6.0.0,<8`. On pytest 9 the run dies with
   `INTERNALERROR ... Unknown config option: env`, then `timeout`, because
   pytest 9 fails strictly on options the plugins Feast pins register.
2. **`FEAST_IS_LOCAL_TEST=True`.** Without it `repo_configuration.py` imports
   BigQuery and Redshift fixtures at module scope. This is Feast's own switch.
3. **`-p no:benchmark`.** `pytest-benchmark<4` needs the legacy `py.io`, which
   modern `py` no longer provides. The online-store tests do not use it.
4. **`google-cloud-bigquery`, for an import that is never used.**
   `test_universal_online.py` imports one name, `prep_file_source`, from
   `tests/utils/data_source_test_creator.py` — a tempfile-and-parquet helper
   that never touches BigQuery. That module nevertheless does
   `from google.cloud import bigquery` at module scope for two other functions
   the online-store suite does not import, so the whole suite is unrunnable
   without a cloud SDK it has no need for. Install it, or stub the unused
   import for the run. **The result above was obtained with that import
   stubbed**, which is sound only because `prep_file_source` does not use it.

```bash
pip install 'pytest>=7,<8' pytest-env pytest-timeout pytest-mock \
            pytest-asyncio assertpy minio testcontainers deltalake \
            boto3 python-keycloak grpcio 'ibis-framework[duckdb]'
# from a Feast 0.67.0 checkout, in sdk/python:
FEAST_IS_LOCAL_TEST=True IS_TEST=True \
PYTHONPATH=".:/path/to/integrations/feast" \
TEMPORALSTORE_SERVER_BIN=/path/to/target/release/server \
FULL_REPO_CONFIGS_MODULE=feast_temporalstore_command.feast_repo_configuration \
PYTEST_PLUGINS=feast_temporalstore_command.feast_online_store_creator \
  python -m pytest -p no:benchmark -q --integration \
  tests/integration/online_store/test_universal_online.py
```

## Wire-format notes worth knowing before you measure anything

The shared-field write routes separate WAL durability from block materialization.
With synchronous storage, a successful response still waits for the batch's WAL
barrier. Eligible read-through shared rows can retain packed frames up to
128 KiB in the WAL. The eager cache path retains frames below 8 KiB. A cache
miss resolves a retained frame through its WAL record. Frames above the
applicable limit and writes with explicit physical-storage quotas use physical
storage. Timestamp-conditioned writes continue to compare each row's event time.

Checkpoint images can retain WAL-backed locations. Reclamation keeps their
carrying records until durable materialization makes those locations unnecessary.

Measure checkpoint/materialization cost and retained WAL alongside foreground
latency. Deferring work is not evidence that cumulative write amplification has
fallen, and a short run may finish before background materialization occurs.

For large materializations, measure the whole corpus rather than extrapolating
from a small, hot read set. The benchmark's `--write-batch` controls rows per
Feast write call; the adapter also bounds command count and encoded request
bytes. Use `--skip-teardown` only on a fresh single-arm, single-payload run to
isolate write and read timings. It does not provide a cross-store control, and
it leaves rows behind for the caller to remove with the store's data directory.
See the [benchmark guide](../../../docs/feast_online_store_benchmark.md).

The command surface is asymmetric about byte payloads, and it matters to
anyone reading a latency or bandwidth number off this path:

* **Binary batch requests keep byte strings binary.** For 4,096 commands with
  12,296-byte values, the encoded request stream measured 50,605,338 bytes,
  versus 67,460,469 bytes through JSON: 24.99% fewer wire bytes. Median client
  encoding time was 55.41 ms versus 273.01 ms for the exact same command set.
* **Binary batch responses keep byte strings binary.** A measured response
  carrying ten 12 KiB values is 123,551 bytes, versus 164,811 bytes through
  JSON base64: 25.03% fewer wire bytes. The HTTP comparison uses the compatibility command routes. The Feast
  online store sends protobuf commands over gRPC.

## Tests

```bash
# both provider packages, with or without Feast installed
python integrations/feast/run_tests.py

# or this package's suite on its own
cd integrations/feast && PYTHONPATH="$PWD" python feast_temporalstore_command/tests/test_online_store.py
```

With Feast, MessagePack, and aiohttp installed, the offline run executes **150 checks:**
143 client/provider checks plus 7 wire checks. The 28 native async HTTP checks
exercise local sockets, cancellation, fallback, admission, and loop shutdown.
Most other checks use a recording transport. The five-case
public Feast API conformance tier additionally needs a live data node. Set
`FEAST_CONFORMANCE_REQUIRED=1` to fail rather than accept an unavailable live
tier. Without optional dependencies, the runner reports the actual executed
and skipped counts.

The runner asserts the **executed** count, not the collected one, and that
distinction is the whole guard: `unittest` collects a class decorated with
`skipUnless` whether or not the condition holds, so a collected count cannot
tell a run with Feast from a run without it — and cannot tell either from a run
where the Feast tier silently stopped executing.

`run_tests.py` additionally runs the sibling `feast_temporalstore` package's
wire tests, which are bare `test_*` functions with no runner of their own, and
it needs no third-party test runner so the open-source readiness job can
execute both tiers without installing one.

## Benchmark

`../benchmarks/bench_feature_serving.py` compares this store against SQLite,
Valkey and PostgreSQL through Feast itself. It is store-agnostic — it selects an
arm by an `online_store` block, so it measures any Feast online store,
including the RESP path. See
[`../../../docs/feast_online_store_benchmark.md`](../../../docs/feast_online_store_benchmark.md)
for the method, what the harness refuses to report, and the measured tables.
The accepted 4,096-entity long-sequence run served 12,296-byte values at
12,289 async and 6,204 durable warm rows/s at batch 10; eight-reader throughput
was 4,585 and 9,344 rows/s. The control drift was 2.1%, every sampled value was
exact, and teardown returned both stores from 4,096 records to zero. The
repeat-gated entity-scale sweep with a fixed 512-row hot set served 21,070 rows/s
at 5,000 resident rows and about 10,400 rows/s at both 20,000 and 50,000 rows;
repeat drift stayed below 2.9% and every value matched.

## Routing Feast through a TemporalStore table

Install temporalstore-sdk from the same checkout as the Feast integration.
In the Feast online store configuration, set `meta_url` to the metaserver's
`grpc://host:port` endpoint, `namespace` to the TemporalStore namespace, and
`table_name` to an existing online-store table. Use `grpcs://host:port` for TLS. Provision the table and its shard ranges before
materializing features. Provide TS_META_ADMIN_TOKEN in the Feast process
environment if the metaserver requires authentication.

The shared SDK sends reads and writes directly to the gRPC endpoints
advertised in the table topology. Use datanodes with checked gRPC requests
and binary field presence support. Omitting `meta_url` selects the configured datanode's protobuf service
directly. Set `proxy_target` to a gRPC proxy's `host:port` together with
`meta_url` and `table_name` to send protobuf commands via the proxy.
