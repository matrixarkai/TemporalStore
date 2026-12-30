<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright 2026 MatrixArkAI -->

# chronon-batch-loader

A standalone tool that loads one partition of a [Chronon](https://github.com/airbnb/chronon) batch
upload table into TemporalStore. Chronon's `GroupByUpload` job leaves a table of pre-aggregated
rows (`<group_by>_upload`); this loader is what moves those rows into the `<group_by>_BATCH`
dataset that Chronon's fetcher reads through the
[`chronon-temporalstore`](../chronon-temporalstore/README.md) KVStore adapter.

It is a separate build from the adapter on purpose: the adapter stays a small library with no
Spark and no Hadoop, and this tool, which has to read files, carries its own dependencies.

## What it does

```
sbt "run --location /warehouse/team.gb_v1__1_upload \
         --dataset TEAM_GB_V1__1_BATCH --ds 2024-03-01 \
         --proxy 127.0.0.1:50051 --meta-admin-url http://127.0.0.1:9000"
```

1. **Reads** the Parquet files of the upload table at `--location` (columns `key_bytes: binary`,
   `value_bytes: binary`, `key_json`, `value_json`, `ds`) and keeps the rows of partition `--ds`.
2. **Computes `batchEndTsMillis`** from `--ds` the way Chronon does: the start of the day *after*
   `ds`, in UTC. `GroupByUpload` stores `batchEndDate = partitionSpec.after(ds)` in the serving info
   and `GroupByServingInfoParsed` turns it into `partitionSpec.epochMillis(batchEndDate)`. The
   loader calls Chronon's own `PartitionSpec` for this, so it follows Chronon rather than restating
   it. `2024-03-01` gives `1709337600000` (2024-03-02T00:00:00Z).
3. **Writes every row** with `HashMultiSetIfTimestampOlder`, the same command the adapter's
   `multiPut` uses for a batch row, stamped `batchEndTsMillis`. The extra row whose key is
   `group_by_serving_info` is written like any other, **last**, after every data row was accepted, so
   the fetcher never learns a new batch end for data that is not all there yet.
4. **Batches** rows into `BatchExecuteRequest`s (256 commands or 4 MiB, whichever comes first, a few
   in flight at once). The proxy routes each command to its shard from the table and key, so a batch
   may span shards and the loader needs no topology.

Exit status: `0` loaded, `1` the load failed (run it again), `2` the arguments were wrong.

## Why running it twice is safe

The write keeps the version with the greatest timestamp, whatever order writers arrive in. Every row
of one partition carries the same timestamp, so:

| situation | result |
|---|---|
| the same partition again | no change: the timestamp is not strictly newer |
| a load that stopped half way, run again | finishes: rows already there are left, missing ones are added |
| an **older** `ds` over a newer one | the newer values stay; the call still succeeds (the server ignores the stale row) |
| a **newer** `ds` | replaces the older values, serving info included |

Two things follow from "newest wins, a tie keeps the first":

* **A re-run of the same `ds` does not overwrite.** If a day's upload was regenerated with corrected
  data under the same `ds`, the loader will not replace what is stored. Load it under a newer `ds`,
  or delete the dataset's rows first.
* **Per key, not per partition.** An older partition cannot overwrite a newer *value*, but a key
  that only the older partition holds is stored (with the older timestamp). The fetcher asks only
  for the keys of the current batch, so such a row is never served, but it takes space until the
  dataset is rebuilt.

## Reading the upload table

`--location` is a directory (or one file) of Parquet, and the loader reads it directly: **no Spark
and no Hive metastore are needed.** Chronon writes the upload table as plain Parquet
(`TableUtils.insertUnPartitioned`, `PARQUET`), so the table's warehouse location is what to pass; for
a Hive table `DESCRIBE FORMATTED <table>` prints it. Any Hadoop file system the bundled client knows
works as a location (a local path, `hdfs://`).

Two layouts are understood: `ds` as a column in the files (what Chronon writes), or only as a
`ds=2024-03-01/` directory. A partition with no rows at all is an error and nothing is written. The
dated `--partition-format` (default `yyyy-MM-dd`) must match the warehouse's; a `ds` that is not
exactly one value of that format is refused, because Chronon's own parser would roll `2024-13-01`
over into a different date.

Not supported: reading through Spark SQL against a live metastore, and Avro files. Both would sit
behind the same `UploadTableReader` trait.

## Options

| option | default | meaning |
|---|---|---|
| `--location` | required | directory or file of the upload table's Parquet |
| `--dataset` | required | the batch dataset to write, `<GROUP_BY>_BATCH`. Streaming datasets and the metadata dataset are refused |
| `--ds` | required | the partition to load |
| `--proxy` | required | `host:port` of the proxy gRPC listener |
| `--namespace` | `chronon` | must match the adapter's `temporalstore.namespace` |
| `--meta-admin-url` | unset | metaserver address; if set, the dataset's table is created first (idempotent). The proxy has no call that creates a table |
| `--meta-admin-token` | unset | or `TEMPORALSTORE_META_ADMIN_TOKEN`, which keeps it out of the process list |
| `--partition-format` | `yyyy-MM-dd` | Chronon's partition format |
| `--timeout-ms` | `10000` | per-call deadline |
| `--batch-commands`, `--batch-bytes` | `256`, `4194304` | rows and payload per proxy call |
| `--parallelism` | `4` | batches in flight; memory is about `parallelism * batch-bytes` |
| `--retries` | `3` | extra attempts for a batch |
| `--table-shards`, `--table-first-shard`, `--table-replicas` | `1`, `1`, `1` | layout of a table the loader creates |

The proxy times its backend calls out after 200 ms by default (`TS_PROXY_IO_TIMEOUT_MS`), which a
durable bulk write can exceed; raise it, and let `--retries` cover the rest (a retried batch is
idempotent). The proxy listener is plaintext: use a trusted network.

## Layout it writes

Each row becomes the hash `chronon:<DATASET>:h:<lowercase hex of key_bytes>` with fields `v` (the
value bytes) and `_ts` (the version, a protobuf `Timestamp`), in the table `<DATASET>` of the
namespace. That is exactly what the adapter's `multiGet` reads back. The layout code is copied from
the adapter (the two are separate builds) and pinned by a test that uses the adapter's own literal
keys; if the adapter is ever published as a library this copy should become a dependency on it.

## Build and test

JDK 17 and sbt 1.9. From this directory:

```
sbt test
```

compiles the module, generates the gRPC client from `proto/temporalstore/v1/temporalstore.proto`,
and runs the offline tests: the `batchEndTsMillis` formula against Chronon's own class and against
hand-checked dates, the Parquet read (Snappy files, a Hive-style layout, marker files), batching,
retries, ordering, and the command line. The live tests are **cancelled, not failed**, when no node
is available. To run them, point `TEMPORALSTORE_BIN_DIR` at a directory holding
`matrixark_rust_metaserver`, `matrixark_rust_datanode` and `matrixark_rust_service_proxy`:

```
cargo build --release -p temporalstore-rust \
  --bin matrixark_rust_metaserver --bin matrixark_rust_datanode --bin matrixark_rust_service_proxy
TEMPORALSTORE_BIN_DIR=$PWD/../../../target/release sbt test
```

The live tests start the three processes, write synthetic upload tables as Parquet, load them, and
read the rows back from the server: a partition lands, a repeat is a no-op, a half load is finished
by a rerun, an older `ds` is rejected, a newer one replaces, datasets stay apart, and the command
line works end to end.

Not tested: a real `GroupByUpload` output (the Parquet files are synthetic, written to the same
column layout), a real Chronon `Fetcher` reading what the loader wrote, multi-shard placement, and
tables large enough to stress memory.
