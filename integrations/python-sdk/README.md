# TemporalStore Python SDK

Build and install the SDK from the repository with uv pip install
./integrations/python-sdk. The build generates the Python gRPC bindings from
the same .proto file used by the Rust SDK.

For protobuf topology lookup, start the metaserver with
`TS_META_GRPC_BIND_ADDR` and pass `host:port` or `grpc://host:port` to `MetadataClient`.
Use `grpcs://host:port` for a TLS endpoint. The SDK sends the configured
bearer credential as gRPC request metadata and reuses the connection.

CommandClient connects to a configured gRPC endpoint and reuses a channel
across calls. Use temporalstore_sdk.commands to create typed commands and read
the status on each result. Use the client as a context manager or call close
to release its channel. The default deadline is ten seconds per RPC.

MetadataClient reads namespace and table topology from the metaserver. Pass
its credential provider a callable that returns the configured metaserver
token when authentication is enabled. TableClient uses the topology to
resolve a command's shard and the shard's advertised gRPC primary. It
preserves response order for batches that span several shards.

Run direct SDK clients on the cluster's trusted network. A worker configured
with the metaserver admin token holds the same credential used for table
management. The SDK passes it to the metaserver for topology requests.
The datanode gRPC channel is plaintext and does not validate this token.

Set `parallel_reads=True` on `TableClient` to overlap read-only requests
across up to eight shards. The default is serial dispatch. Writes and
mixed batches keep their dispatch order when read overlap is enabled.

A batch can override its RPC deadline with `timeout_seconds` while reusing
the table's channels and cached topology.

Set TS_SERVER_GRPC_BIND_ADDR on the datanodes. Set
TS_SERVER_GRPC_ADVERTISE_ADDR when binding a wildcard address or when clients
must use a different hostname. TableClient sends nonzero load versions to
the checked gRPC methods, which require a datanode that supports fencing.

Set `TEMPORALSTORE_STREAM_CACHE_INSERTS=negotiated` to enable negotiated
uploads for large synchronous cache batches. The SDK keeps a bounded history
of confirmed keys by shard and load version. When that history predicts that
at least half of a batch's value bytes can be skipped, the SDK offers the keys
on one bidirectional RPC. The datanode revalidates missing values at commit
time and requests any needed payload on that same RPC. Batches below the
threshold use the existing chunked upload. An older datanode that reports the
negotiated RPC as unimplemented also uses the chunked upload.

### Optional native KV cache routing

When `TEMPORALSTORE_NATIVE_CACHE_READER` points to a current native read
bridge, multi-shard routing uses its Rust implementation of the SDK's CRC-64
bucket calculation. The topology resolves this option when it is created.
Single-shard routing skips the checksum. Older bridges and installations
without a native bridge use the SDK's Python calculation.

### Concurrent async string writes

Use one writer per shard and asyncio event loop. The writer groups up to four
ready calls into a BatchExecute RPC without a timer. Groups split before adding
an item that would take the commands over 1 MiB. A larger item travels alone.
The channel stays owned by the caller.

```python
import asyncio
import grpc
from temporalstore_sdk import AsyncStringWriter

async def put_values(endpoint, shard_id, items):
    async with grpc.aio.insecure_channel(endpoint) as channel:
        writer = AsyncStringWriter(channel, shard_id)
        replies = await asyncio.gather(*(writer.set(k, v) for k, v in items))
        for reply in replies:
            if not reply.status.ok:
                raise RuntimeError(reply.status.message)
```

Keep the number of concurrent calls bounded. Separate groups may complete out
of order. Await a write before submitting a dependent update. Transport or
batch failures raise for the group. A cancelled waiter or timeout may still
leave an applied write. The writer does not retry or change shard durability.
