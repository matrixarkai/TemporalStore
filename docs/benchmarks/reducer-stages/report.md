# Window reducers under load

The candidate missed the 12,000 writes/s target in all eight matched runs. The median paired change was +4.22%. Five of eight pairs improved. Excluding the single pair where both builds exceeded a second between successes reduces the weighted gain from 12.33% to 3.79%. The primary results retain every pair.

## Distributed service

20 independent three-voter groups ran on one shared host with 128 workers per shard. Every run issued 163,840 increments, restarted the voters and issued 163,840 reads. Each build covered 1,310,720 operations per direction. Fixture digests and acknowledgment ledgers matched within each pair. RPC times include routing and transport. Scheduled latency starts at the requested time slot and includes queueing. Rates divide successful operations by total phase time. Tail columns are medians of run percentiles.

| Build | Phase | Operations/s | Target hits | Scheduled p99 ms | RPC p99 ms | Worst gap ms |
|---|---|---:|---:|---:|---:|---:|
| Control | write | 8,800.26 | 0/8 | 1,508.71 | 426.79 | 1,074.13 |
| Control | read | 11,859.04 | 2/8 | 1.59 | 0.66 | 236.63 |
| Candidate | write | 9,885.29 | 0/8 | 1,724.34 | 434.27 | 1,087.34 |
| Candidate | read | 11,981.21 | 3/8 | 1.03 | 0.61 | 24.37 |

## Matched local reducer measurements

These are single-core in-memory rates, separate from service throughput. The baseline uses pinned reducer functions. Rust uses the product merge and fold functions. Both use the same driver and three-slot state layout. The driver checks every result and presence bit outside timing. Each pass uses 327,680 cases across count, sum, minimum and maximum with eight widths, four writes and four reads per case. All eight fixture hashes match the distributed inputs. One warm-up pair precedes eight alternating pairs. No storage, replication, transport or fixture generation is timed. A distributed baseline service was unavailable. Comparing these local rates to distributed rates would be misleading.

| Implementation | Phase | Median operations/s | Median ns/op | p50 µs/block | p95 µs/block | p99 µs/block |
|---|---|---:|---:|---:|---:|---:|
| baseline | write | 68,926,901.22 | 14.51 | 2.68 | 8 | 12.59 |
| baseline | read | 87,163,486.71 | 11.47 | 2.14 | 6.61 | 11.6 |
| rust | write | 107,572,228.99 | 9.3 | 1.74 | 5.48 | 7.85 |
| rust | read | 98,628,209.48 | 10.14 | 1.84 | 5.84 | 9.73 |

Each block covers 256 operations. The table reports medians of the per-pass block percentiles. Both implementations ran with optimization level 3 on the same Linux CPU under competing host activity.

## Instrumented restart runs

Separate diagnostic workload with two three-voter groups, 32 workers per shard and 256 operations per worker. The host was under memory pressure. These are repeated inputs and do not increase corpus coverage. Completed segments: 1. Each direction covers 16,384 operations. The service is called directly. Metadata and proxy routing, server queueing, leader persistence, follower replication, quorum commit and application have no separate spans here. Server work is included in RPC time.

- write throughput was 1,451.58 operations/s at 12,000 offered.
- read throughput was 11,950.4 operations/s at 12,000 offered.

| Stage | p50 µs | p95 µs | p99 µs | Maximum µs |
|---|---:|---:|---:|---:|
| write prepare | 1 | 5 | 12 | 411 |
| write dispatch lag | 5,375,338 | 9,287,385 | 9,765,481 | 9,902,224 |
| write validate | 0 | 0 | 0 | 66 |
| write ledger append | 9 | 100 | 683 | 7,070 |
| write ledger sync | 5,054 | 7,762 | 7,953 | 8,044 |
| write worker setup | 2,473 | 9,811 | 10,736 | 10,915 |
| read prepare | 1 | 2 | 5 | 1,665 |
| read dispatch lag | 108 | 2,561 | 26,847 | 53,107 |
| read validate | 0 | 0 | 0 | 266 |
| read worker setup | 2 | 5 | 12 | 3,478 |
| write rpc | 41,816 | 59,146 | 96,245 | 145,997 |
| write scheduled | 5,412,043 | 9,322,351 | 9,790,504 | 9,920,069 |
| read rpc | 173 | 1,059 | 4,806 | 34,204 |
| read scheduled | 297 | 4,263 | 29,885 | 58,439 |

Worker setup and ledger sync are per worker. Other timings are per operation. Dispatch lag measures lateness relative to schedule. Preparation can overlap the wait for a slot. Percentiles are per-segment medians and cannot be summed. Zero indicates sub-microsecond resolution.

| Lifecycle stage | Median ms | Worst ms |
|---|---:|---:|
| spawn | 2.74 | 2.74 |
| election | 457.73 | 457.73 |
| writes | 11,296.97 | 11,296.97 |
| stop | 11.2 | 11.2 |
| ledger check | 11.35 | 11.35 |
| respawn | 1.51 | 1.51 |
| reelect | 6,429.02 | 6,429.02 |
| readiness | 0.81 | 0.81 |
| reads | 1,378.39 | 1,378.39 |
| convergence | 2.62 | 2.62 |

Election includes HTTP readiness and sequential leader discovery. The ledger check includes log archival. Readiness probes are distinct from timed reads. Lifecycle timings include driver overhead. Raw pass durations, stage distributions, sample counts, hashes and clock offsets are in measurements.json. No claim of production capacity or uninterrupted failover follows from these tests.
