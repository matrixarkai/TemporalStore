# KV cache memory and latency on a single host

At one replica, TemporalStore used about **55% more incremental process memory** per unit of new payload than Mooncake during loading. TemporalStore started with a smaller footprint and still used less total memory at the end of loading. A second read of every key reversed that advantage. Investigate the read path first.

## What counts as memory amplification?

Each run started fresh. After one warm batch we added 768 unique 64 KiB values (48 MiB), in groups of 16. We read each group back and then reread all 784 values including warmup. Every comparison passed. TemporalStore used async conditional inserts in kvcache/model and waited for all voters to apply each group before checking it. Mooncake used TCP, a 256 MiB segment, registered buffers and a 64 MiB local allocation.

| System | Warm MiB | Loaded MiB | Reread MiB | Loaded amplification (range) | Loaded per replica | Reread amplification |
|---|---:|---:|---:|---:|---:|---:|
| Mooncake RF1 | 130.6 | 181.1 | 181.2 | 1.05× (1.04–1.06) | 1.05× | 1.06× |
| TemporalStore RF1 | 85.6 | 163.9 | 224.8 | 1.63× (1.56–1.66) | 1.63× | 2.90× |
| TemporalStore RF3 | 103.4 | 341.6 | 396.2 | 4.96× (4.90–5.03) | 1.65× | 6.10× |

Each column reports the median of three runs. Amplification is the change in summed proportional set size (PSS) since warmup divided by 48 MiB, computed within each run. RF3 per replica divides the whole result by three, including the shared client cost. [Process samples](memory.csv) include the TemporalStore client and all data servers or the Mooncake client hosting the segment and its master. Stage numbers count MiB added after warmup. Samples follow client garbage collection and a 350 ms pause. Sampled swap was zero.

These snapshots exclude unallocated capacity, unmapped filesystem cache, disk space and separate proxy or metadata services. They cannot establish peak usage or long-term retention. RF1 and RF3 have similar loading costs per copy. The RF1 server alone grew by about 64 MiB during the final scan in the first run. Profile live allocations, retained allocator pages, log buffers and read caches before attributing that growth to a specific mechanism. Repeat with a longer idle interval, larger working sets and repeated scans to distinguish reuse from continuing growth.

### Does each additional read retain another copy?

In eight fresh RF1 runs, the first full reread added roughly 64 MiB of server PSS. From the first through the fourth scan, the net change stayed within 1 MiB in every run. This looks like a one-time increase over this short interval. It does not establish a bound over longer workloads.

[Process samples](scan-memory.csv) cover four trials per setting in two rounds of default, limited, limited, default. Only the server allocator setting changed. Each scan verified 49 groups of 16 values, including the warmup group. Median changes below are computed within each trial and exclude client PSS.

| Server setting | First scan minus loaded | Fourth minus first scan | After three seconds idle minus loaded |
|---|---:|---:|---:|
| Default | 63.99 MiB | 0.21 MiB | 64.26 MiB |
| MALLOC_ARENA_MAX=2 | 63.85 MiB | 0.65 MiB | 64.20 MiB |

Limiting allocator arenas did not materially reduce the increase. Two additional mapping traces showed growth in the process heap or anonymous memory during the first scan. One also grew during the pre-scan pause. A heap profile is needed to distinguish live cache data, background work and allocations retained for reuse.

## Does Mooncake use RocksDB?

The tested Mooncake v0.3.14 in-memory path does **not** use RocksDB for object storage or metadata lookup. The master tracks object locations and leases. Clients supply memory segments and transfer values using replica descriptors. The release also supports other storage paths. See the pinned [metadata design](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/docs/source/design/store/metadata-management.md) and [store implementation](https://github.com/kvcache-ai/Mooncake/tree/v0.3.14/mooncake-store). A source search for RocksDB also finds design comments and status type attribution elsewhere in the release.

## How much latency does async save?

Times are milliseconds per batch. Paired columns show **async / sync** on three TemporalStore voters. The last column shows **write / read** for a separate single-copy Mooncake run. Speedup divides median sync acknowledgment time by median async acknowledgment time.

| Batch | Write | Speedup | Write p95 | Immediate read | Read after apply | Write + immediate read | Mooncake TCP |
|---|---:|---:|---:|---:|---:|---:|---:|
| 16 × 64 KiB | 4.71 / 465.77 | 98.9× | 17.54 / 1778.18 | 6.32 / 3.84 | 3.18 / 3.79 | 10.90 / 470.50 | 2.44 / 0.91 |
| 16 × 1024 KiB | 30.99 / 1271.04 | 41.0× | 299.17 / 2093.83 | 125.10 / 51.15 | 123.76 / 119.65 | 172.13 / 1358.99 | 23.89 / 5.44 |
| 4 × 4096 KiB | 49.59 / 1032.27 | 20.8× | 431.28 / 1787.95 | 143.08 / 73.53 | 129.01 / 118.51 | 198.02 / 1125.02 | 24.93 / 4.79 |

Async won all 36 paired writes. Immediate reads were slower in async mode, and even after application large reads remained expensive. The combined column uses the median of paired sums. Large sync batches exceed the 256 KiB conditional batching limit in the [gRPC handler](../../crates/temporalstore-rust/src/bin/server/grpc.rs) and take a sequential path. These speedups include that effect and cannot predict single-key performance.

On commit 5e93c4265, we alternated async, sync, sync, async three times per shape with fresh clusters, matched inputs, direct loopback gRPC and replication and apply limits of 128. Each trial used one warmup and two measured batches. We checked the configured mode on each voter, verified each immediate read and repeated it after all voters applied the writes. Each mode has 12 observations per shape, so nearest-rank p95 is the maximum. The Mooncake column uses ten measured batches per shape across five trials with registered buffers. Transport, replication, process layout and host contention differed. Treat the comparison as directional.

[Raw timings](latency.csv) include warmups (rep 0), client construction, encoding, decoding, combined transport and server time, verification and apply observation, and settled reads. Empty fields were unmeasured. Polling includes verification and scheduling delay. It cannot isolate WAL or quorum time.

## Single-key control

Does the write advantage survive when each request contains a single key? We repeated the three-voter test on the same build with two rounds of the same four-trial ordering per size, one warmup and ten measured requests per trial. This removes the multi-command sequential fallback. The [measurements](single-key.csv) use the same units and async / sync ordering as above. Wins compare acknowledgment times at matching seeds and repetition numbers.

| Value | Write | Speedup | Write p95 | Immediate read | Write + immediate read | Async wins |
|---|---:|---:|---:|---:|---:|---:|
| 64 KiB | 1.01 / 45.04 | 44.4× | 2.72 / 88.99 | 0.67 / 1.13 | 1.68 / 46.66 | 40/40 |
| 1024 KiB | 2.78 / 94.88 | 34.2× | 6.28 / 169.02 | 3.59 / 2.83 | 6.64 / 98.16 | 40/40 |
| 4096 KiB | 6.37 / 201.55 | 31.6× | 13.28 / 263.67 | 16.77 / 11.54 | 23.78 / 221.87 | 40/40 |

Two of 26 attempts interrupted the last 4 MiB pair. The sync trial failed its final post-apply read check. The assertion combined status and payload checks, so the original failure cannot distinguish an unavailable read from a wrong value. The async trial detected a term change after the ninth write. Restarting separate copies of the original voter directories recovered all 11 sync and 9 async values, including warmups, with exact contents. This establishes recovery in these two incidents only. The read failure remains unexplained.

An offline check of the original WALs validated all frame checksums, sequence numbers, ordered keys and value digests against regenerated inputs. Every entry was written in term 1. Trial 6 stayed in term 1. In trial 7, voter 3 recorded term 2 with eight entries applied, then caught up to the ninth. This rules out a missing WAL value in these cases. It does not show what the live read returned.

| Trial | Voter | Frames | Final commit / apply | Commit / apply at first term 2 frame |
|---|---:|---:|---:|---:|
| 6 | 1 | 34 | 11 / 11 | No change |
| 6 | 2 | 45 | 11 / 11 | No change |
| 6 | 3 | 45 | 11 / 11 | No change |
| 7 | 1 | 28 | 9 / 9 | 9 / 9 |
| 7 | 2 | 38 | 9 / 9 | 9 / 9 |
| 7 | 3 | 37 | 9 / 9 | 8 / 8 |

Both trials passed when repeated with the same inputs and additional status logging. The table and CSV include the successful repeats for 4 MiB trials 6 and 7, excluding the two interrupted attempts. For the first three completed pairs alone, the 4 MiB write medians were 6.10 / 221.80 ms.

In the 24 completed trials, the client verified every value immediately and after all voters applied it. It waited for application between requests. The results describe isolated request latency under concurrent host load. They do not measure sustained queue growth or isolate quorum time.

### What happens if a sync write returns a quorum error?

Twelve additional three-voter runs repeated the 4 MiB input with separate status and value checks. All 129 immediate and 129 post-apply reads attempted passed. One sync trial stopped on its ninth write with a quorum error. Its result was **indeterminate** to the client. The stopped logs contained the exact ninth value on all three voters. One had persisted commit and apply through index 9, the other two through index 8. This does not establish the order of the error and the commit.

We started the two voters with the shorter committed prefix first on four independent copies of the saved state. Both runs with the election marker disabled refused all 30 read attempts. Both marker-enabled runs returned all nine values without a client write and applied through index 10 on all voters. A separate window test in #5091 covers the same recovery condition. Follow the [election marker rollout requirements](../data_node_raft_replication_design.md#election-marker-rollout) before enabling it. Clients should reconcile uncertain writes using an idempotent operation or a stable retry token.

## Choosing a storage mode

- For regenerable KV blocks, eligible fresh non-expiring inserts can return after resident admission while WAL and quorum work continues asynchronously. A leader failure can lose acknowledged entries before commit. Budget for cache misses and recomputation. KVCache defaults to async on this branch and accepts an explicit sync override.
- For authoritative features, keep the ordinary sync default and replicated storage. Waiting for commit costs latency and requires quorum availability. Three replicas also consume memory and write bandwidth.
- For time-based features, [Window Reducer](../WINDOW_REDUCE_WORKED_EXAMPLE.md) can aggregate and rank timestamped samples near storage. This can save application-side scans. Retained history, labels and indexes consume space and require maintenance. The cache tests store opaque values and do not measure that extra cost. Measure it separately at fixed key cardinality while varying sample density and retention.
- For pure block reuse, Mooncake's direct transfers and low incremental memory cost are attractive. An application needing window semantics would need to implement them separately or pair the cache with a feature store.
