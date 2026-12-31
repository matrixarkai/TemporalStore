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

Separate diagnostic workload with two three-voter groups, 32 workers per shard and 256 operations per worker. Runs shared a host with other builds and some overlapped another load test. Treat these as contention diagnostics. Each worker waits for its outstanding request before dispatching the next slot. Once the offered load exceeds capacity, lateness accumulates. The ledger append measures client-side recording and does not measure server durability. These are repeated inputs and do not increase corpus coverage. Completed segments: 10. Each direction covers 163,840 operations. The service is called directly. Metadata and proxy routing, server queueing, leader persistence, follower replication, quorum commit and application have no separate spans here. Server work is included in RPC time.

- write throughput was 620.08 operations/s at 12,000 offered.
- read throughput was 11,825.33 operations/s at 12,000 offered.

| Stage | p50 µs | p95 µs | p99 µs | Maximum µs |
|---|---:|---:|---:|---:|
| write prepare | 1 | 5 | 12 | 13,460 |
| write dispatch lag | 11,525,994.5 | 20,726,287.5 | 21,535,050.5 | 40,170,953 |
| write validate | 0 | 0 | 0 | 83 |
| write ledger append | 8 | 35 | 1,329.5 | 53,379 |
| write ledger sync | 11,824.5 | 17,523.5 | 17,808 | 157,590 |
| write worker setup | 8,506.5 | 20,629.5 | 27,367 | 43,988 |
| read prepare | 1 | 2 | 4.5 | 7,252 |
| read dispatch lag | 106.5 | 619.5 | 3,502.5 | 66,277 |
| read validate | 0 | 0 | 0 | 371 |
| read worker setup | 1 | 2.5 | 3.5 | 3,478 |
| write rpc | 81,320.5 | 148,121 | 227,213 | 1,017,203 |
| write scheduled | 11,603,438 | 20,794,395 | 21,607,318 | 40,281,486 |
| read rpc | 166 | 522 | 2,313 | 42,193 |
| read scheduled | 282 | 1,360 | 5,166.5 | 71,609 |

Worker setup and ledger sync are per worker. Other timings are per operation. Dispatch lag measures lateness relative to schedule. Preparation can overlap the wait for a slot. Percentiles are per-segment medians and cannot be summed. Zero indicates sub-microsecond resolution.

| Lifecycle stage | Median ms | Worst ms |
|---|---:|---:|
| spawn | 3.51 | 33.52 |
| election | 750.08 | 3,959.65 |
| writes | 23,328.25 | 41,681.02 |
| stop | 12.94 | 29.18 |
| ledger check | 0.49 | 11.35 |
| respawn | 1.85 | 11.22 |
| reelect | 6,141.35 | 7,669.56 |
| readiness | 0.61 | 4.63 |
| reads | 1,383.03 | 1,453.16 |
| convergence | 1.51 | 4.16 |

Election includes HTTP readiness and sequential leader discovery. The ledger check includes log archival. Readiness probes are distinct from timed reads. Lifecycle timings include driver overhead. Raw pass durations, stage distributions, sample counts, hashes and clock offsets are in measurements.json. No claim of production capacity or uninterrupted failover follows from these tests.

## Runtime sample persistence (#5078)

Four matched pairs replayed the first four diagnostic inputs in ABBAABBA order. A used the integrated control and B reused storage for advisory samples. Each run restarted six voters after 16,384 acknowledged writes and checked 16,384 reads. A compiler shared the host. Compare within this series only.

| Arm | Phase | Ops/s | RPC p99 ms | Scheduled p99 ms | Worst shard gap ms | Storage KiB/op |
|---|---|---:|---:|---:|---:|---:|
| A | write | 1,011.69 | 118.54 | 14,658.51 | 228.41 | 5.83 |
| A | read | 11,887.54 | 4.13 | 8.48 | 13.26 | 0 |
| B | write | 1,315.17 | 88.25 | 10,804.91 | 123.81 | 2.37 |
| B | read | 11,866.01 | 5.58 | 11.07 | 8.13 | 0 |

Rates use total phase duration. Tail values are medians of run percentiles. Storage totals use Linux write accounting across all voter processes, which can include background work. Write throughput improved 30% and attributed write volume fell 59.3%. Read RPC p99 rose and write throughput remained far below 12,000 ops/s. These runs cannot isolate the effect of host contention.

## Metadata and proxy interruption tests

Each run replaced a voter, interrupted metadata leadership during joint consensus, live proxy traffic or both, and then stopped the data leader. Two proxies exercised single and batch routes. Each scenario ran once during compilation. Times are observations, including polling delays. They do not isolate metadata service time.

| Metadata interruption | Election ms | Probe ms | First read / write ms | Max read / write gap ms | Failed read / write attempts | Confirmed stream writes |
|---|---:|---:|---:|---:|---:|---:|
| live | 768 | 833 | 762.93 / 778.85 | 1089.42 / 1122.83 | 76 / 76 | 38 |
| joint | 551 | 581 | 570.2 / 592.65 | 570.6 / 592.88 | 37 / 37 | 21 |
| both | 498 | 589 | 528.12 / 527.92 | 529.76 / 701.28 | 47 / 46 | 46 |

Election, the independent recovery probe and first successful stream calls are timed from stopping the data leader. Stream gaps and errors cover the entire run. Two write attempts returned an unknown outcome. Both tokens were subsequently confirmed. All 24 rankings per run matched after rejoin, including on the restarted voter. Recovery checks passed, but progress was interrupted.

| Foreground route | Calls | Median ms | p95 ms | Max ms |
|---|---:|---:|---:|---:|
| single write | 36 | 20.36 | 31 | 31.21 |
| batch of one write | 33 | 20.18 | 26.53 | 30.99 |
| single read | 72 | 3.01 | 5.49 | 10.24 |
| batch of one read | 72 | 3.09 | 5.77 | 10.39 |

These 213 synchronous checks were separate from the continuous stream. Each call records key index, read flag and elapsed milliseconds. The six hashes identify the metadata server, data node, proxy, scenario, stream driver and fixture in order.

## Server timing in isolated Raft groups

2 restart trials with two shards and six voters. The server collected cumulative histograms separately before and after restart. Counts include setup, background activity and read readiness checks. Batch and peer events can serve multiple requests. Spans overlap and cannot be added. Each latency is an exclusive upper bound from pooled power-of-two bins. The extra timers may affect throughput. No proxy or metadata path was exercised in this series. Proposal total and read total wrap the runtime calls, excluding JSON and transport. Leader flush wait includes completion bookkeeping. Quorum wait begins after the leader flush even though replication starts earlier. WAL sync measures the file sync call within the durability gate. The peer RPC spans the outbound append call. Readiness probes count toward the read histogram and are excluded from throughput.

### write phase

1,435.56 operations/s across 32,768 timed operations.

| Stage | Samples | p50 ns | p95 ns | p99 ns | Max ns |
|---|---:|---:|---:|---:|---:|
| proposal lock | 32,768 | 64 | 65,536 | 262,144 | 16,777,216 |
| receipt lock | 32,768 | 512 | 131,072 | 262,144 | 33,554,432 |
| leader wal stage | 32,768 | 32,768 | 65,536 | 262,144 | 33,554,432 |
| leader flush wait | 32,768 | 16,777,216 | 33,554,432 | 33,554,432 | 134,217,728 |
| quorum wait | 32,768 | 33,554,432 | 67,108,864 | 67,108,864 | 268,435,456 |
| receipt | 32,768 | 2,048 | 8,192 | 16,384 | 131,072 |
| engine apply batch | 5,790 | 4,194,304 | 16,777,216 | 16,777,216 | 67,108,864 |
| commit and apply | 1,999 | 4,194,304 | 8,388,608 | 16,777,216 | 33,554,432 |
| commit persist | 1,986 | 8,388,608 | 8,388,608 | 16,777,216 | 67,108,864 |
| peer append rpc | 4,055 | 16,777,216 | 16,777,216 | 33,554,432 | 67,108,864 |
| peer response | 4,055 | 8,388,608 | 16,777,216 | 16,777,216 | 67,108,864 |
| receive append | 4,055 | 16,777,216 | 16,777,216 | 33,554,432 | 67,108,864 |
| wal sync | 10,880 | 8,388,608 | 8,388,608 | 16,777,216 | 67,108,864 |
| decode proposal | 32,768 | 8,192 | 32,768 | 65,536 | 262,144 |
| proposal total | 32,768 | 67,108,864 | 67,108,864 | 134,217,728 | 268,435,456 |
| encode response | 32,768 | 2,048 | 8,192 | 16,384 | 131,072 |

### read phase

11,950.4 operations/s across 32,768 timed operations.

| Stage | Samples | p50 ns | p95 ns | p99 ns | Max ns |
|---|---:|---:|---:|---:|---:|
| engine apply batch | 12 | 134,217,728 | 268,435,456 | 268,435,456 | 268,435,456 |
| peer append rpc | 104 | 262,144 | 4,194,304 | 8,388,608 | 8,388,608 |
| peer response | 104 | 8,192 | 65,536 | 65,536 | 131,072 |
| receive append | 104 | 32,768 | 4,194,304 | 4,194,304 | 4,194,304 |
| read index | 32,772 | 2,048 | 4,096 | 8,192 | 131,072 |
| replica read | 32,772 | 16,384 | 32,768 | 65,536 | 1,048,576 |
| wal sync | 33 | 4,194,304 | 16,777,216 | 16,777,216 | 16,777,216 |
| decode read | 32,772 | 8,192 | 16,384 | 32,768 | 1,048,576 |
| read total | 32,772 | 16,384 | 32,768 | 65,536 | 1,048,576 |
| encode response | 32,772 | 1,024 | 2,048 | 8,192 | 524,288 |

