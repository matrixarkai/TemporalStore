# LMCache L2 storage on TemporalStore

TemporalStore provides distributed L2 storage for LMCache multiprocess
servers used by vLLM. It stores each KV-cache chunk as one binary value.
The Python SDK discovers table placement over gRPC and sends protobuf
commands either directly to the selected datanode or through a gRPC proxy.


## Direct shard access

Set `storage_backend` to `"kv"` and set `data_url` and `shard_id` to a
dedicated, already loaded datanode shard. Leave `blob_url` and `namespace`
out of this configuration. The adapter stores each chunk under LMCache's
encoded key as one binary string value. It uses conditional writes to keep
the first payload, `StringLen` for lookup, and `StringGet` for reads. Reads
require an exact destination size. `ttl_seconds` applies to the value
itself, and an existing value keeps its original expiry.

This path requires the datanode's MessagePack batch route. Its capacity
setting limits individual chunks, and its usage counters reflect entries
written and tracked by that adapter. Configure a dedicated test shard and
a TTL for bounded test runs. Use the distributed configuration below for metaserver table discovery and replica failover.

## Distributed KV tables

Install the SDK and both integration packages from the same checkout.

    uv pip install ./integrations/python-sdk ./integrations/feast ./integrations/lmcache

Create a TemporalStore namespace and a table per model and parallel layout.
Use a distinct shard range per table and configure the desired replica count.
The operator can compute the table name with `layout_table_name(model_name,
world_size, local_world_size)` from `lmcache_temporalstore.layout`. The model
name must match LMCache's model identity. Workers with the same layout use
the same table across ranks.

Set `meta_url` to the metaserver's `grpc://host:port` endpoint to select the
distributed KV backend. Use `grpcs://host:port` for TLS. Enable the metaserver
listener with `TS_META_GRPC_BIND_ADDR`. The namespace defaults to `"kvcache"`.
The Python SDK resolves shard addresses and includes any load versions
reported by the metaserver. If the metaserver requires authentication, set
`TS_META_ADMIN_TOKEN` in the LMCache server environment.

Set `proxy_grpc_target` to a TemporalStore service proxy address such as
`127.0.0.1:17004` to send table commands through its gRPC listener. Start
`matrixark_rust_service_proxy` with `TS_PROXY_GRPC_BIND_ADDR` to enable the
listener and set `TS_META_GRPC_TARGET` to its metaserver endpoint for
registration, routing, and heartbeats. Keep `meta_url` for model table
identity and layout registration.
Without `proxy_grpc_target`, the SDK sends commands directly to the datanodes.

Registry metadata and placement are managed by TemporalStore. Each LMCache
chunk is one binary value under its existing encoded key. The value carries
no header or companion record. Conditional writes keep the first payload
and its expiry, and the adapter rejects loads with a mismatched buffer size.
The first store for each tensor layout records its dtype, shape, and memory
format in the table's shared descriptor key. All ranks and groups in the
same table share that descriptor.

Direct unary gRPC loads use borrowed views of reply bytes and target 2 MiB
per chunk. Values larger than the target still load in full. A load with
multiple chunks can have up to eight chunk fetches in flight. The adapter
copies into destination buffers and yields results in request order.
A single-chunk load runs inline without starting a worker pool.

## Ordinary KV values (experimental)

Set `storage_backend` to `"kv"` and set `data_url` and `shard_id` to a
dedicated, already loaded datanode shard. Leave `blob_url` and `namespace`
out of this configuration. The adapter stores each chunk under LMCache's
encoded key as one binary string value. It uses conditional writes to keep
the first payload, `StringLen` for lookup, and `StringGet` for reads. Reads
require an exact destination size. `ttl_seconds` applies to the value
itself, and an existing value keeps its original expiry.

This path requires the datanode's MessagePack batch route. Its capacity
setting limits individual chunks, and its usage counters reflect entries
written and tracked by that adapter. Configure a dedicated test shard and
a TTL for bounded test runs. For managed placement, replica failover, and
shared eviction, use the distributed table configuration above.

## Distributed vLLM deployment

Run an LMCache multiprocess server beside each vLLM worker host. The vLLM
connector exchanges KV tensors with its local LMCache server through shared
memory. The LMCache server uses the same model table and shard placement as other
LMCache servers in the deployment. Set `remote_storage` for datanodes on
another host.

For a warm working set served from local slabs, a memory-only block cache can
reduce datanode read latency. For example, start a dedicated datanode with
`TS_BLOCK_CACHE_ENABLED=1`, `TS_BLOCK_CACHE_MEMORY_BYTES=536870912`, and
`TS_BLOCK_CACHE_SSD_BYTES=0` for a 512 MiB block cache. Size this pool for the
active slab working set and budget it alongside the datanode's resident value
cache and the LMCache host-memory tier.

Save an adapter configuration in `temporalstore-l2.json`.

```json
{
  "type": "plugin",
  "module_path": "lmcache_temporalstore.adapter",
  "class_name": "TemporalStoreL2Adapter",
  "adapter_params": {
    "meta_url": "grpc://127.0.0.1:17101",
    "namespace": "kvcache",
    "max_capacity_gb": 64,
    "ttl_seconds": 0
  }
}
```

Start the LMCache server.

```bash
lmcache server --port 5555 --l1-size-gb 2 --eviction-policy LRU \
  --l2-adapter "$(cat temporalstore-l2.json)"
```

On the same host, connect vLLM using the LMCache multiprocess connector:

```bash
vllm serve "$MODEL" --no-enable-prefix-caching --kv-transfer-config \
  '{"kv_connector":"LMCacheMPConnector","kv_connector_module_path":"lmcache.integration.vllm.lmcache_mp_connector","kv_role":"kv_both","kv_connector_extra_config":{"lmcache.mp.port":5555}}'
```

For CPU vLLM, also set `lmcache.mp.mp_transfer_mode` to `engine_driven`
in the connector extra config, pass `--disable-hybrid-kv-cache-manager` to
vLLM, and run the LMCache server with
`--supported-transfer-mode engine_driven`.

To verify L2 reuse, send a fresh prompt longer than one LMCache chunk and
wait for the writer adapter's `stores` plus `stores_confirmed_by_read` to
increase in LMCache's `/status`. The second counter records writes that the
adapter confirmed by reading the exact bytes after an uncertain reply.
Clear L1 with `POST /cache/clear` on both LMCache servers, then replay the
prompt. The replay adapter's `loads` counter must increase.

Run the check against dedicated test servers with prefix caching disabled.
Use the same model, KV layout, and TemporalStore namespace on both workers.

```bash
python integrations/lmcache/tests/vllm_smoke.py --model "$MODEL" \
  --vllm-url "$WRITER_VLLM_URL" --lmcache-url "$WRITER_LMCACHE_URL" \
  --reload-vllm-url "$READER_VLLM_URL" --reload-lmcache-url "$READER_LMCACHE_URL"
```

For a single LMCache server, omit `--reload-lmcache-url`. For a
single vLLM worker, also omit `--reload-vllm-url`.


### SSD cache sizing

On dedicated KV-cache datanodes, set `TS_CACHE_DISK_TIER=1` to enable the
disk cache. Size `TS_CACHE_MEMORY_BYTES` and `TS_CACHE_SSD_BYTES` in bytes
using the measured working set and available local storage. Set
`TS_CACHE_PMEM_BYTES=0` to disable that tier or provide its byte capacity.
The datanode uses `TS_CACHE_DIR` for the SSD tier and its `pmem` subdirectory
for explicitly provisioned PMEM. Keep the cache directory across restarts
and set `TS_CACHE_RECOVER_ON_START=1` to restore its indexes at startup.

SSD admission counts the stored frame. Set `TS_CACHE_MAX_SSD_BLOCK_BYTES`
to cover the largest tensor plus its frame. For example, a 40 MiB limit
accommodates a 36 MiB value in the tested storage layout. The memory and
PMEM admission limits are `TS_CACHE_MAX_MEMORY_BLOCK_BYTES` and
`TS_CACHE_MAX_PMEM_BLOCK_BYTES`. These limits apply with the disk cache
enabled and should fit the corresponding tier budgets.


For tensor payloads, measure compression before setting
`TS_CACHE_COMPRESSION_ENABLED=0`, `TS_WAL_COMPRESS_RECORDS=0`, and
`TS_BLOCK_STORE_COMPRESSION_ENABLED=false` on dedicated nodes. These flags
apply to the cache, WAL, and block store respectively.

For [experimental packed BF16 WAL records](../../README.md#llm-kv-cache-with-lmcache-and-vllm),
enable WAL compression with `TS_WAL_COMPRESS_RECORDS=1` and use async storage
on the target shard. Cache and block-store compression can be tuned separately.

Set `TS_WAL_DEFER_STRING_PAYLOAD=1` on an async datanode to defer copying
large insert-if-absent string values until the WAL needs a command record.
Data-only records reuse the payload already staged by the engine. The
setting is off by default and applies to values of at least 1 MiB.

Set `TS_WAL_STREAM_LARGE_RECORDS=1` on the datanode to compress eligible
async data-only WAL records of at least 8 MiB from their staged value buffers.
This avoids assembling a second uncompressed record before compression. The
setting is off by default and preserves the existing WAL format. Indexed
records continue to use the indexed encoder.

Set `TS_WAL_STREAM_PARALLEL_COMPRESSION=1` with `TS_WAL_STREAM_LARGE_RECORDS=1` to allow
the shared four-worker compressor when exactly one cache upload is active. If the
shared compressor is busy or uploads overlap, compression stays on the calling
thread. Parallel compression is off by default.

A direct gRPC cache write can send up to 16 MiB of chunk payload in one
batch to the owning shard, with up to 64 KiB reserved for command framing.
The SDK resolves the table and shard placement through TemporalStore metadata.

### Streaming large KV cache writes

Set `TEMPORALSTORE_STREAM_CACHE_INSERTS=1` in the LMCache client process after
upgrading the serving data nodes to a version that supports
`BatchInsertCacheStream`. Direct gRPC writes with at least 8 MiB of payload and
2–256 conditional cache inserts per shard use one client-streaming RPC per
shard. Each protobuf message carries one insert. The data node validates the
complete stream before handing the batch to the existing shard executor, which
applies the configured WAL mode. The complete upload is limited to 40 MiB.

For multi-MiB cache values, set `TEMPORALSTORE_STREAM_CACHE_INSERTS=chunks`
after upgrading the serving data nodes to support `BatchInsertCacheChunks`.
The client sends each value as 512 KiB fragments within the same shard RPC.
The data node checks fragment lengths and the complete batch before executing
any insert.

Set `TEMPORALSTORE_STREAM_CACHE_LOADS=1` for direct gRPC warm reads. The
client groups batches of at least 8 MiB by shard, opens one read stream per
shard with up to eight active streams, and copies each fragment into the
caller's destination. If a data node lacks the streamed read RPC, the client
retries through the ordinary load path. Treat a destination as loaded only
when its load reports success.

For direct plaintext gRPC cache reads, you can also build the optional Rust
reader from the repository root:

```sh
cargo build --release --locked --manifest-path integrations/python-sdk/native-read/Cargo.toml
```

Set `TEMPORALSTORE_NATIVE_CACHE_READER` to the absolute path of the resulting
`libwarm_bridge.so` (Linux), `libwarm_bridge.dylib` (macOS), or
`warm_bridge.dll` (Windows) in
`integrations/python-sdk/native-read/target/release`. Keep
`TEMPORALSTORE_STREAM_CACHE_LOADS=1` enabled. The Rust reader uses the same
protobuf stream and metadata routing, with a 4 MiB HTTP/2 receive window.
For large streamed loads, set `TEMPORALSTORE_NATIVE_CACHE_READ_LARGE_WINDOW=1`
before creating the client to advertise 16 MiB of HTTP/2 receive credit for
the connection and each stream. The larger window can allow more data in
flight on each connection.
The Rust reader also fans out repeated keys into non-overlapping destinations.
The SDK uses its standard transport for credentialed channels and falls back
when a native read fails with time remaining.
The regular Python installation does not build or require the Rust library.

Ordinary gRPC loads fetch repeated keys once within each bounded batch, then
check and fill each destination in request order. Length lookups also send
one query per distinct key.
Streamed loads can copy one response into multiple non-overlapping
destinations. Overlapping buffers use the ordinary load path.

### gRPC receive windows for large uploads

On dedicated KV-cache datanodes, set `TS_GRPC_LARGE_RECEIVE_WINDOWS=1` at
startup to advertise a 16 MiB stream receive window and a 32 MiB connection
receive window. The setting is off by default. Larger windows let clients
send more data before waiting for credits. They can increase network
buffering per active connection, so measure latency and resident memory
under representative upload concurrency.

### WAL segment sizing for tensor-heavy datanodes

The local WAL defaults to 256 KiB segments. A batch of large KV tensors can
fill a segment in one write and make subsequent writes pay for rollover and
file synchronization. On dedicated KV-cache datanodes handling MiB-scale
chunks, test this setting in the datanode environment at startup.

```bash
export TS_WAL_SEGMENT_BYTES=67108864
```

Larger segments reduce rollover frequency while keeping the same WAL
synchronization policy. They also make whole-segment reclamation coarser.
Measure retained WAL bytes and restart time alongside store latency before
rolling the setting out to a production fleet.

#### Comparing warm-load latency

Keep the WAL policy and cache tier fixed when comparing load latency. The
loopback KV benchmark used asynchronous shard storage, WAL compression, 16 MiB
WAL segments, a 512 MiB memory-only datanode block cache, and the TemporalStore
native reader. The 4 × 4 MiB and 16 × 1 MiB cases each transfer 16 MiB of values.
Those settings describe the benchmark. Segment size and cache capacity are
independent tuning knobs.

Measure lookup, warm load, and write latency separately, and record the number
of RPCs per shard, encoded WAL bytes, and cache residency. LMCache host memory
is a process-local reference. Mooncake TCP and TemporalStore exercise a network
path, and their write latency also depends on the configured persistence policy.
Warm-load measurements describe successful reads from a seeded cache. Measure
restart and replay separately if recovery latency matters.

When testing cross-shard gRPC reads, record the number of distinct datanode
owners as well as the batch size. Seed keys on each owner and alternate ordinary
and streamed loads over the same keys and destination sizes. Use
`TEMPORALSTORE_STREAM_CACHE_LOADS=1` to exercise the streamed path, and verify
exact readback across owners before comparing p50 and p95. For a before-and-after
unary pipeline comparison, use multiple chunks in both arms, keep the server
build fixed, and capture allocation separately from latency.

### Raft write sizing

For Raft-backed tables, size the replication and apply budgets on every
datanode for the largest encoded tensor write and its batch. The default
replication budget is 32 KiB and the default apply batch budget is 64 KiB.
A larger chunk can be rejected even if it fits in the SSD cache. Leave room
for the command and replication framing.

The 1 MiB tensor test used these settings on each replica:

```bash
export TS_RAFT_MAX_MEMORY_REPLICATE_LOG_BYTES=16777216
export TS_RAFT_MAX_APPLY_BATCH_BYTES=16777216
```

The replication budget also bounds in-flight bytes per follower. Use the
smallest values that cover the planned writes and batches.

Raft replicas open their serving cache in an isolated storage directory
under the process temporary directory. Set `TMPDIR` to the intended local
device before starting the datanode. A snapshot replacement opens a new
cache with the same configuration. The Raft log and snapshots recover
the replicated data on restart. The replacement replica repopulates its
cache on demand.

### Legacy blob adapters

The `blob` backend uses the configured `blob_url` and `data_url` on a single
HTTP datanode. Use dedicated namespaces and one writer per namespace when
relying on the process-local capacity limit.

For the `blob` backend only, to include retained blobs in the capacity budget, set
`"recover_capacity": true` with a named namespace and a datanode that supports
`POST /lmcache_blob_inventory`. Keep one writer per namespace. The adapter
loads a paginated inventory before admitting writes, counts existing payloads
even if their metadata expired, and evicts unlocked entries when it needs
space. Accesses in the current process update eviction order. This mode
uses a versioned key layout. Plan for a cold cache when switching an existing
namespace to it. Recovery namespaces use their canonical blob paths for reads
and deletes. Legacy payloads remain accessible with the previous setting.
If a datanode is temporarily unreachable during startup, LMCache can
start with the healthy datanodes. The affected adapter retries its inventory
in the background and reports `inventory_ready: false` in `GET /status` until
recovery completes. During that interval it reports cache misses and declines
writes and deletes. It starts using the retained payloads after accounting for
them, without restarting LMCache.

For caches with `ttl_seconds` set to `0`, enable `"payload_metadata": true`
alongside `recover_capacity` and a named namespace. On a datanode that supports
batch blob probes, the adapter checks file presence and size during lookup and
uses the blob write or delete receipt to update capacity. Stores and deletes
in this mode need no metadata command. Both settings for the same namespace
name use separate on-disk prefixes. Enabling the mode starts with an empty
cache unless that prefix was already populated by this mode. Configure one
writer per namespace on each datanode and use the same mode across replicas.
Older datanodes reject this mode at startup.

After a transport failure on a remote datanode, the adapter pauses mutations
to that datanode for one second. A batch that never reached the datanode does
not consume the capacity budget. A batch that may have reached it remains
charged until cleanup is confirmed. Other configured datanodes continue to
serve requests. The adapter reports `mutations_available` in `GET /status`.

Inventory recovery and payload probes are not used by the KV backend.
The startup inventory is paginated by file name; recency is ordered
within each page, not globally across partitions. Accesses after
startup update the process-local eviction order.

For L2 redundancy with this backend, configure one TemporalStore adapter per independent
datanode. Each adapter's blob and command URLs must point to that same
datanode. Use separate backing storage for the datanodes. LMCache's
`default` store policy sends each chunk to every configured adapter and
prefetch can use any adapter that has the chunk.

```bash
lmcache server --port 5555 --l1-size-gb 2 --eviction-policy LRU \
  --l2-store-policy default \
  --l2-adapter "$(cat temporalstore-primary.json)" \
  --l2-adapter "$(cat temporalstore-replica.json)"
```

Run the smoke test with both datanodes available. Its output lists the store
and load deltas for each adapter in configuration order. On a dedicated test
deployment, verify failover by warming a fresh prompt, waiting for both
adapters to record stores, stopping one datanode, clearing L1, and repeating
the prompt. The available adapter's load counter should increase. Each
adapter applies its own capacity budget. A chunk is available from a
replica after the replica has accepted its write.

A metadata lookup waits up to one second per request by default when
`remote_storage` is `true` and `timeout_seconds` is one second or longer.
Set `lookup_timeout_seconds` to tune this wait for your network and
datanodes. After a transport failure, that adapter reports metadata misses for
one second before retrying on the next lookup. This lets reachable replicas
serve queued requests while the link recovers. Blob transfers and metadata
writes still use `timeout_seconds`.

For distributed KV storage, `store_retry_timeout_seconds` sets the retry
window after the datanode or proxy reports that a cache insert was rejected
before it started. It defaults to five seconds and cannot exceed
`timeout_seconds`. Direct Raft writes with an uncertain outcome may be checked
by exact readback. A timeout with unknown publication durability is returned
as a failure.

To measure the L2 path independent of model inference, use LMCache's adapter
benchmark against a disposable datanode:

```bash
lmcache bench l2 --l2-adapter "$(cat temporalstore-l2.json)" \
  --num-keys 16 --data-size-kb 1024 --warmup-rounds 2 --rounds 10 \
  --lookup-max-hit-rate 1
```
