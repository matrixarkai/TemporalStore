# Window Reducer wire route: design

Status: design note. It describes the route that makes the Window Reducer protocol
(`docs/WINDOW_REDUCE_PROTOCOL.md`) reachable by a client through the server, and the stages that build it.
Nothing here changes a stored byte or a field number.

## Problem

The protocol messages (`proto/temporalstore/windowreduce/v1/windowreduce.proto`) and the pure translator
(`engine/window_reduce_protocol.rs`, `engine/window_reduce_protocol_remove.rs`) exist, and so does every
engine command they translate to. No server path calls the translator: a client that speaks the
protocol's call envelope (module id, operation id, request bytes) reaches nothing, and the profile that
names a table (`Profiles`) has no loader. A native client can already send `Command::WindowReduce*` over
HTTP and the Rust SDK, but those take stored keys, not the (table, entity, channel, kind) shape.

## What a client sends

One envelope, `WindowReduceCall { module_id, operation_id, payload }`, answered by
`WindowReduceReply { status, response_status, payload }`.

* `module_id` is 15 (the windowed-reduce service). Any other value is refused with `status.code = 6`
  (request illegal) and nothing runs.
* `operation_id` is the enum of the proto: ADD 0, BATCH_QUERY 1, REMOVE 2, RESTORE 3, DELETE 4. An unknown
  value is refused the same way.
* `payload` is the protobuf of the matching request: `WindowReduceAddRequest`, `WindowReduceBatchQuery`,
  `WindowReduceRemoveRequest`, `WindowReduceRestoreRequest`, `WindowReduceDeleteRequest`.
* The reply `payload` is the matching response: `WindowReduceAddResponse`, `WindowReduceBatchAnswer`,
  `WindowReduceRemoveResponse`, `WindowReduceRestoreResponse`, `WindowReduceDeleteResponse`.
  `status` says whether the envelope was understood; `response_status` repeats the code and message of the
  operation's own response, so a caller that only reads the envelope still sees a refusal.

Two surfaces carry the same envelope and run the same code:

| Surface | Shape |
|---|---|
| gRPC | one unary rpc on the proxy service, `WindowReduceExecute(WindowReduceCall) returns (WindowReduceReply)` |
| HTTP | `POST /ProxyService/WindowReduce`, request and response bodies are the protobuf bytes (`application/x-protobuf`) |

The Rust SDK gets typed methods over the gRPC surface (below). There is no RESP or CLI verb: the messages
are binary and a verb would have to invent a text form of them.

## Where translation runs

In the proxy, as one stateless function per operation:

```text
bytes -> decode -> profile lookup (table name) -> translate (pure) -> commands
      -> proxy execute (routing, retries, topology refresh as for any command)
      -> answer (pure) -> encode
```

The data node is unchanged: it runs the commands it already runs. The proxy holds the profiles; a data
node never sees a table name.

## Profiles: the config loader

A deployment declares its tables in one JSON file whose path the proxy takes as an option
(`window_reduce_profiles`). Each top-level key is a wire table name; each value is one `TableProfile`:

```json
{
  "user_actions": {
    "entity": "u64",
    "dimensions": [
      {"name": "channel", "type": "u16", "required": true},
      {"name": "kind", "type": "u16", "required": true}
    ],
    "channel": "channel",
    "kind": "kind",
    "labels": ["label"],
    "label_rule": {"from_member": {"shift": 48, "bits": 16}},
    "lanes": [
      {"name": "shown", "reducer": "sum"},
      {"name": "clicked", "reducer": "sum"}
    ],
    "shape": "pair",
    "refuse_duplicates": false,
    "max_past_us": 31536000000000,
    "max_future_us": 3600000000
  }
}
```

* Reducers: `sum`, `max`, `min`, `first`, `last`, `count`. Types: `u16`, `u32`, `u64`, `text`. Shapes:
  `pair` (two lanes), `list` (up to 32).
* The file is read once at start. The profile set is immutable for the life of the process, as
  `docs/WINDOW_REDUCE_PROTOCOL.md` already says.
* A malformed file, an unknown field, a duplicate table name or a profile that fails `TableProfile::validate`
  stops the proxy at start with the table named in the message. An absent option means no tables: every
  call answers NO_DATA, the answer the protocol gives an unknown table.
* There is one parser. No second spelling of a field is accepted.

## Mapping, per operation

| Operation | Translator | Commands | Answer |
|---|---|---|---|
| ADD | `translate_add` | one `FeatureAppendWithPolicy` per distinct key, merge-reduce, carrying `retry_token` | receipts summed over keys; `replayed` only if every key answered a remembered token |
| RESTORE | `translate_restore` | as ADD, no token | status |
| BATCH_QUERY | `translate_batch` | one ranked read per query | one answer per query, in request order, each with its own status |
| BATCH_QUERY, query with `more_entities` | `translate_query` | one merged read over the entity and the others | one answer |
| REMOVE | `remove` | one `WindowReduceRemove` | receipt |
| DELETE | `remove` | one `WindowReduceRemove` over every sample | receipt |

Rolling up (`WindowReduceRollup`) is not an operation of the envelope; it stays a native command.

## Multi-shard fan-out

A stored key is placed by the hash of the whole key, so the keys of one request are generally on
different shards. The route does not change placement. It scatters:

* **ADD / RESTORE.** All admission (bounds, profile, timestamps, duplicates, cell shapes) runs before any
  command is sent, so a request the translator refuses writes nothing. Admitted commands go out as one
  batch; the client splits it by shard and keeps order. A shard failing after admission can leave other
  shards written: the answer then carries the failing code and the retry token makes sending the same
  request again safe, because every key remembers the token and answers it without writing twice.
* **BATCH_QUERY.** Each query becomes its own single-key ranked command, sent in one batch. The client
  scatters by shard and returns answers in request order, so a batch over thousands of keys on 16 or more
  shards costs one round trip per shard in parallel, not one per query. The single-shard batch command is
  not used on this route, since it requires every key on the shard of the first.
* **Merged read (`more_entities`).** The merged read is exact only because one engine sees every sample
  before it scores (a caller cannot merge per-key answers exactly). So the route reads it only when every
  key is on one shard, and otherwise refuses the query with INVALID_ARGUMENT naming how many shards the keys
  fall on. It never answers from a subset. Making a cross-shard merged read exact needs a new engine
  command that returns mergeable partial lanes; that is outside this work and is raised as a decision.
* **REMOVE / DELETE.** One key, one shard.

## Errors

The translator's `Refusal` code is the response code unchanged. The route adds: topology or transport
failure -> ERROR with the client error text; a shard answering QUOTA_EXHAUSTED -> QUOTA_EXHAUSTED. No
status is invented for a case the protocol has no code for.

## SDK

Typed methods on the table client, each taking and returning the generated message and sending the
envelope over gRPC: `window_reduce_add`, `window_reduce_restore`, `window_reduce_batch_query`,
`window_reduce_query`, `window_reduce_remove`, `window_reduce_delete`. They return the response whole,
refusal included, as a response with a code; transport failures are the client error.

## Stages

Each is one change from current main, not stacked.

1. This note.
2. Profile loader: JSON file to `Profiles`, the option, and start-up refusal.
3. Server route: the operation core in the proxy, the HTTP path, multi-shard scatter.
4. gRPC rpc on the proxy service.
5. SDK methods.
6. End-to-end tests and the scale run.

## Tests

Every behavior is pinned by name in `.github/workflows/rust-ci.yml`. A guard has a plant: a test that
breaks the guarded property and must see the guard fail.

* Loader: each rejected shape is its own test (unknown field, duplicate table, bad reducer, pair with
  three lanes); a good file loads to a profile equal to a hand-built one.
* Route: for each operation the test asserts a value only the route can produce, such as the exact key
  written (derived from the profile), the receipts summed over two shards, `replayed` set by a second
  send of the same token, and an answer order that differs from shard order.
* Scatter: a plant that sends every query to the first query's shard must fail the order and content
  assertions.

### Scale

The end-to-end suite also runs at scale and reports throughput and p99 per operation:

* many keys per request (ADD of 1024 cells over hundreds of keys; the engine's per-request bounds apply);
* multi-shard fan-out on a cluster of 16 or more shards, with the batch spread over all of them and the
  shard of each query asserted;
* a batch of 64 queries with member lists of 1024 per side, and a merged read over 64 keys on one shard;
* large cell counts per key (tens of thousands of members in one key), read ranked, by member set and
  with a quota;
* the run stays inside the box guards: at least 14 GB of memory available and 25 GB of disk free before
  a compile or a run, one compile at a time, and the data directory removed when the run ends.

The scale run is a measurement, not a gate: it prints operations per second and the p50, p99 and max
latency per operation, and the CI pin covers the correctness cases at a small size.

## Decisions raised

1. Merged read over entities on different shards: refuse (this note) or add an engine command that
   returns mergeable partials.
2. Whether profile-declared tiers and per-slot caps are applied by a maintenance step (a rollup issued
   after writes past a trigger), or stay a client call to the native rollup command. Today nothing applies
   them by itself.
