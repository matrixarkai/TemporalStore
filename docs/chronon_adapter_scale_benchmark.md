<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright 2026 MatrixArkAI -->

# Chronon adapter on TemporalStore: single-node scale benchmark

`integrations/chronon/chronon-temporalstore/src/test/scala/ai/chronon/online/temporalstore/bench/ScaleBench.scala`
drives a real, local TemporalStore node through the Chronon `KVStore` adapter
(`TemporalStoreKVStore`, the same class a Chronon job loads) and records how
`multiGet` latency behaves as the stored corpus grows. This document is the method
and every measured number. It is a **baseline for one node on one shared
laptop-class VM**, not a capacity statement.

Nothing here is estimated. A figure that is missing was not measured, and the
text says why.

## What was measured

Every call goes `TemporalStoreKVStore.multiGet` -> gRPC -> proxy -> datanode ->
storage, and back. There is no shortcut around the adapter.

* **Single-key** `multiGet` of one `GetRequest`.
  * *cold*: each key is read once and never again in the phase. "Cold" means
    "not recently read by this client". The data was written moments earlier,
    so it is **not** disk-cold.
  * *warm*: 2,000 reads over a hot set of 512 keys (500 at the 1,000-entity size).
* **Batch** `multiGet` of **100, 1,000 and 10,000** `GetRequest`s, in two shapes:
  * `batch_only`: every request reads a batch-uploaded dataset;
  * `mixed`: half read a batch dataset, half read the streaming dataset of the
    same GroupBy (an aggregate read over several stored points).
* Iterations per cell: 400 (B=100), 150 (B=1000), 50 (B=10000) for the batch
  shapes, 900 or 2,000 for single-key cold, 2,000 for warm. **At 50 iterations
  the p99 is the 50th-largest of 50, i.e. effectively the maximum**; read the
  B=10000 p99 as "the worst call seen", not as a stable percentile.
  Percentiles are nearest-rank.
* A shape is skipped when it needs more distinct entities than the corpus holds
  (B=10000 at 1,000 entities). The table shows no cell there; it is not zero.

### Corpus

20 GroupBys. Entity `i` lives in GroupBy `i % 20`. Keys are 16 bytes, batch
values 128 bytes (a 144-byte row payload including the key), streaming points
32 bytes. One entity in ten also has 4 streaming points (`i/20 % 10 == 0`), so
the streaming dataset holds 40% as many points as there are batch rows.
Every key and value is a pure function of the entity index, so the read-back
can recompute what was stored without keeping the corpus in memory.

### Discipline (the same shape as `feast_online_store_benchmark.md`)

* Data is loaded through `store.multiPut` (batch rows, then stream points),
  durably (the default; `async_storage` is off).
* **Read-back before any clock**: a sample of keys is read and compared with the
  expected bytes. A mismatch aborts the arm.
* Every timed call is verified after its timer stops (the response count and
  the presence of data are checked outside the timed region).
* **Read-back after all clocks**: every key of the corpus is read and compared.
  "read back after" in the resource table is that count; every arm in every run
  below read back 100% of its keys.
* **Control arm first and last**: the smallest size is run before the large
  sizes (`control_a`) and again after them on a fresh node (`control_b`). If any
  control cell's p50 moved by more than 25%, the run is stamped **VOID** and no
  cross-size comparison from it is valid. A discarded `warmup` arm runs first so
  the JIT is warm before `control_a`.
* **Load stamps**: host I/O, CPU and memory pressure (`/proc/pressure`), load
  average and lowest `MemAvailable` are sampled per phase. A peak over 25%
  stamps the run **PROVISIONAL**.
* A guard stops the run rather than start an arm on a box low on memory or disk.

### Configuration

* One node: one metaserver, one datanode, one service proxy; **one shard, no
  replication fan-out to other machines**. (The datanode resolves its storage
  backend to the raft-replicated one, with a single member.)
* Release binaries built from `main` at `66971bdca097000dfabdc11d84ba6e4503b51a01`
  with `rustc 1.89.0`, `--locked --release`.
* Cache 64 MiB, storage manager at its default 30 ms tick, 1 GiB index-resident
  limit (defaults). Proxy backend timeout raised to 10 s
  (`TS_PROXY_IO_TIMEOUT_MS=10000`) so a slow write is not mistaken for a lost one.
* One benchmark client thread; the adapter itself fans a large batch out as
  parallel chunks of 256 commands.
* JVM: OpenJDK 17.0.21.1, `-Xmx4g`. The client and the node run on the same box,
  so they compete for the same cores and memory.

### The box

| | |
|---|---|
| CPU | AMD Ryzen 7 PRO 5850U, 8 cores / 16 threads, 16 MiB L3 |
| Memory | 24.6 GB visible to the VM (host has 31.6 GB); 16 GiB swap |
| VM | WSL2 on Windows 11, kernel 6.6.114.1-microsoft-standard-WSL2, Ubuntu 22.04.5 |
| Disk | ext4 on a WSL virtual disk (`/dev/sdd`), not bare-metal NVMe |
| Host | a laptop-class machine (system model 20XF004VUS) |
| Shared | **yes**: other builds and benchmarks ran on the same VM during these runs |

**This is a WSL VM, not bare metal.** Absolute latencies include the VM's
networking, scheduling and virtual disk. The box was shared with unrelated
compile jobs, which is why most repeat runs below are stamped VOID.

## Results

All numbers are microseconds unless noted. "p50 / p99" are as measured.

### Run 1: the one run that passed its own control (valid)

Max control drift 20.9% (tolerance 25%). Not PROVISIONAL (peak I/O pressure
6.5%, CPU <= 1%). This run used an earlier revision of the harness; the timed
code path is the same as the final one, and the revision differs in recording
less (no per-arm node logs, no slow-request counts, no memory/swap peaks).

Single-key `multiGet`:

| corpus | cold p50 / p99 | warm p50 / p99 |
|---|---|---|
| 1,000 (control, start) | 1,266 / 2,643 | 771 / 1,294 |
| 100,000 | 877 / 1,522 | 813 / 1,776 |
| 1,000,000 | 1,038 / 2,044 (max 42,487) | 955 / 2,168 |
| 1,000 (control, end) | 1,529 / 2,809 | 840 / 1,570 |

Batch `multiGet`, `batch_only` (p50 / p99):

| corpus | B=100 | B=1,000 | B=10,000 |
|---|---|---|---|
| 1,000 (control, start) | 4,810 / 8,633 | 14,732 / 18,429 | n/a (corpus too small) |
| 100,000 | 4,533 / 7,962 | 25,073 / 47,443 | 182,175 / 242,684 |
| 1,000,000 | 6,802 / 10,127 | 28,767 / **1,186,258** | 242,921 / **4,497,458** |
| 1,000 (control, end) | 4,473 / 5,648 | 15,380 / 18,044 | n/a |

Batch `multiGet`, `mixed` (p50 / p99):

| corpus | B=100 | B=1,000 | B=10,000 |
|---|---|---|---|
| 1,000 (control, start) | 5,004 / 8,082 | 14,322 / 26,499 | n/a (needs 5,000 entities) |
| 100,000 | 6,599 / 8,250 | 18,262 / 21,306 | 112,065 / 133,557 |
| 1,000,000 | 7,672 / 13,107 | 29,504 / **762,907** | 195,547 / **6,308,680** |
| 1,000 (control, end) | 5,356 / 7,233 | 15,782 / 22,733 | n/a |

Load and footprint (run 1): 100,000 entities loaded in 5.8 s (24.2k puts/s,
1.4x10^5 puts), datanode RSS 135 MiB, node directories 54 MiB. 1,000,000
entities (1,000,000 batch rows + 400,000 stream points) loaded in 89.2 s
(15.7k puts/s), datanode RSS 1,951 MiB, node directories 646 MiB after load and
883 MiB at the end.

### Does latency stay flat as the corpus grows?

* **Single-key: yes, flat.** p50 stays between about 0.8 and 1.3 ms from 10^3 to
  10^6 entities, in every run, cold and warm. p99 stays between about 1.5 and
  3.2 ms. A key lookup does not get slower with corpus size on this node.
* **Batch p50: degrades modestly.** `batch_only` B=1,000 goes 14.7 -> 25.1 -> 28.8
  ms (10^3 -> 10^5 -> 10^6) in run 1. B=100 moves from about 4.5-4.8 ms to
  6.8 ms at 10^6. B=10,000 goes 182 -> 243 ms (10^5 -> 10^6). Some of that is
  corpus size; the harness cannot separate it from the extra load on a node
  holding 1.9 GB of resident state.
* **Batch tail at 10^6: degrades severely, and this is the headline finding.**
  Large batches at 10^6 entities saw multi-second calls (p99 of `batch_only`
  B=10,000 was 4.5 s in run 1, and the worst single call in the batch-1000 cell
  reached 4.1 s). At 10^5 the same cells had p99 of 243 ms and 134 ms.

### The 10^6 tail is server-side, and reproduced

The 10^6 arm was run in 9 full runs (the table includes run 1). The `batch_only` B=10,000 p99 at
10^6 entities (n=47 calls, so effectively the worst call), default settings:

| run | status | `batch_only` B=10,000 p99 | `mixed` B=10,000 p99 |
|---|---|---|---|
| 1 | valid | 4,497,458 | 6,308,680 |
| 2 | VOID (single-cold control 30.6%) | 4,646,964 | 5,039,206 |
| 3 | VOID, PROVISIONAL (host CPU contention) | 4,815,604 | 5,323,793 |
| 4 | VOID (29.0%) | 5,040,752 | 12,910,574 |
| 5 | VOID (33.4%) | 4,573,000 | 4,851,057 |
| 6 | VOID (43.2%) | 4,518,909 | 812,144 |
| 7 | VOID (28.7%) | 6,737,204 | 744,825 |
| 8 | VOID, PROVISIONAL (247%) | 5,230,522 | 5,617,040 |
| 9 | VOID (48.4%) | 4,566,385 | 4,368,083 |

Every default run shows a multi-second worst call at 10^6, whatever the control
said, so the tail does not depend on the control passing. The node itself
logged the long requests: in each 10^6 arm the datanode's `slow_request` lines
recorded 30-38 slow requests (the log is sampled every 1,000th), the worst
between 1.3 s and 12.1 s of `batch_execute` time, measured inside the node.
That puts the stall in the node, not the client or the adapter.

A diagnostic with the datanode's storage-manager maintenance loop disabled
(`MATRIXARK_STORAGE_MANAGER_TICK_MS=0`, set through `--node-env`) was run four
times. Those four runs are all VOID or PROVISIONAL on their *control*, but the
10^6 cells are consistent:

| run | status | `batch_only` B=10,000 p50 / p99 | `mixed` B=10,000 p50 / p99 | node slow requests (worst) |
|---|---|---|---|---|
| diag A | VOID, PROVISIONAL | n/a / 453,823 | n/a / 441,823 | 33 (1.51 s, during load) |
| diag B | valid (max control drift 18.5%) | 195,973 / 262,983 | 157,887 / 227,675 | 31 (1.37 s, during load) |
| diag C | VOID (26.9%) | 201,983 / 233,981 | 154,889 / 200,621 | 30 (1.28 s, during load) |
| diag D | VOID (174%) | 210,617 / 304,065 | 172,475 / 218,718 | 31 (1.32 s, during load) |

Note on diag B: its own control passed (max drift 18.5% < 25%) and it was not
PROVISIONAL, so it is the one maintenance-off run that is valid by the harness
rule (diag A's console output, kept by me, lacks the p50 cells). Its single-key cold/warm p50 at 10^6 was 1,033 / 1,033 us, `batch_only`
B=1,000 p50 / p99 was 25,381 / 56,791 us, and `mixed` B=1,000 was 23,324 /
54,236 us. Datanode RSS after the 10^6 load was 1,179 MiB (vs about 1.9 GB with
maintenance on) and node directories 543.6 MiB.

**What this does and does not show.** Multi-second stalls appeared in 9 of 9
default-maintenance 10^6 runs and in 0 of 4 maintenance-off 10^6 runs. With the
maintenance loop off, the p99 of the same cells was 0.2-0.45 s. That is a
strong association. It is **not** a root cause: the diagnostic changes more than
one thing (memory held, work done during the run), the runs are on a shared VM,
and the `tick_ms` setting was not independently confirmed in the node log.
Disabling maintenance is not a recommendation; it is a probe.

### The 10^5 size has no such tail

At 10^5 the worst p99 across all runs was 357 ms (`mixed` B=10,000, run 2) and
47 ms (B=1,000). In the runs that logged them the datanode recorded 8-10 slow
requests, worst 91-129 ms. There was no multi-second event at 10^5 in any run.

## How far the corpus got, and why it stopped

| target | outcome |
|---|---|
| 10^3 | reached, many times (control arms) |
| 10^5 | reached in 9 full runs |
| **10^6** | **reached in 9 full runs and 4 diagnostics; every key read back** |
| 3 x 10^6 | **not completed, no latency figure**: four load attempts; three hit the 10 s write timeout, the last was stopped by the memory guard part-way through the load |
| 10^7 | **not attempted**, see below |

* **10^7 was not run.** At 10^6 entities the datanode held 1.9 GB resident
  (1.2 GB with maintenance off) and 0.65-0.9 GB on disk. Scaling linearly would
  need about 19 GB of datanode memory plus the 4 GB client JVM on a VM that
  exposes 24.6 GB and was running other jobs (the harness's own guard refuses
  to start under 2 GB free and memory sank below 2 GB during several 10^6 arms).
  That is a projection of the *requirement*, not a measurement of latency; no
  10^7 latency figure is given or implied.
* **3 x 10^6 did not complete.** Four attempts were made, each on a fresh node
  with a warm-up and the 10^3 control first:
  * three attempts (4 parallel loaders, 256-row chunks) failed while loading:
    the proxy returned `write_outcome_unknown` ("Timeout expired", the 10 s
    backend timeout), once on batch rows and twice on streaming appends. The
    harness stops rather than continue past a write whose outcome is unknown
    (it retries batch rows, which are idempotent, but never an append, which a
    retry could duplicate);
  * the fourth (1 loader, 2,000-row calls, bounded retry of batch rows; 10,000
    rows were retried) was **stopped by the harness memory guard**
    (`MemAvailable` fell to 1.3 GB, under its 2 GB floor) while loading the
    batch rows. At that point the datanode was at 4,100 MiB RSS and 2,064 MiB
    on disk with the load unfinished, and the host load average peaked at 18.
  A node holding about 4 GB of resident state on a 24.6 GB VM that other jobs
  were also using did not leave room to finish loading and then read. No 3 x
  10^6 read latency was measured, so none is given.
* The write timeouts seen at 3 x 10^6 are a separate observation from the read
  tail above, but they have the same look: the node stalls for more than 10 s
  under a large sustained load. The harness cannot say which component stalled.

## Caveats

* **WSL2 VM, not bare metal; shared with other jobs.** Absolute numbers will be
  different on dedicated hardware. Only the *shape* (flat single-key, modest
  batch p50 growth, a 10^6 tail) is the finding.
* **One run is valid under the harness's own rule (run 1), and it used an earlier
  harness revision.** Later runs were stamped VOID because the small-corpus
  control moved more than 25% between the start and the end of the run; the
  box's other jobs were the cause in at least run 3 and run 8 (host CPU
  pressure above 25%). The VOID runs are listed because their 10^6 tails agree
  with run 1, not because their p50 cells are usable across sizes.
* **p99 over 50 samples is the maximum.** Only the B=100 and B=1,000 cells, the
  single-key cells and the p50 columns have enough samples for a percentile.
* **Baseline, not a guarantee.** One shard on one node, one client thread, no
  concurrent writers during the timed reads, durable writes, default tuning.
  It says nothing about multi-shard scale-out, mixed read/write load, or a
  production Chronon job's access pattern.
* **"Cold" is not disk-cold.** Data was written moments before it was read, and
  the node's own cache (64 MiB) was small relative to the 10^5 and 10^6 corpora.
* **The streaming path here is `FeatureQuery` over 4 points per streamed
  entity**, not a tiled or very long series.
* Load times are from a loaded box and are not a write benchmark.

## Running it

The harness is a plain `main`, not a CI job: it needs the three node binaries
and takes minutes to hours. It is not run by `sbt test`; only its offline helpers
(`BenchStatsTest`) are.

```
cd integrations/chronon/chronon-temporalstore
sbt "export Test/fullClasspath"      # prints the classpath on its last line
java -Xmx4g -cp "<that classpath>" ai.chronon.online.temporalstore.bench.ScaleBench \
  --bin-dir /path/to/dir/with/the/three/binaries --out-dir /path/to/out \
  --sizes 1000,100000,1000000
```

`--sizes` is a comma list; `--node-env K=V,K=V` passes environment variables to
the datanode; `--control-tolerance`, `--max-io-pressure` (and the cpu/mem equivalents), `--min-mem-avail-gb`
and `--min-disk-free-gb` set the guards; `--load-retries` bounds retries of
idempotent batch-row writes. The exit status is 0 for a valid run, 3 for a
VOID or PROVISIONAL run or an arm stopped by a guard, and 1 for a failure.
Run it on a quiet machine and check the stamps before quoting a number.
