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

80 restart trials with two shards and six voters. The server collected cumulative histograms separately before and after restart. Counts include setup, background activity and read readiness checks. Batch and peer events can serve multiple requests. Spans overlap and cannot be added. Each latency is an exclusive upper bound from pooled power-of-two bins. The extra timers may affect throughput. No proxy or metadata path was exercised in this series. Proposal total and read total wrap the runtime calls, excluding JSON and transport. Leader flush wait includes completion bookkeeping. Quorum wait begins after the leader flush even though replication starts earlier. WAL sync measures the file sync call within the durability gate. The peer RPC spans the outbound append call. Readiness probes count toward the read histogram and are excluded from throughput.

### write phase

1,155.55 operations/s across 1,310,720 timed operations.

| Stage | Samples | p50 ns | p95 ns | p99 ns | Max ns |
|---|---:|---:|---:|---:|---:|
| proposal lock | 1,310,720 | 64 | 131,072 | 262,144 | 67,108,864 |
| receipt lock | 1,310,720 | 512 | 131,072 | 262,144 | 134,217,728 |
| leader wal stage | 1,310,720 | 32,768 | 131,072 | 524,288 | 67,108,864 |
| leader flush wait | 1,310,720 | 16,777,216 | 33,554,432 | 67,108,864 | 268,435,456 |
| quorum wait | 1,310,720 | 33,554,432 | 67,108,864 | 134,217,728 | 1,073,741,824 |
| receipt | 1,310,720 | 2,048 | 8,192 | 16,384 | 33,554,432 |
| engine apply batch | 233,144 | 8,388,608 | 16,777,216 | 33,554,432 | 268,435,456 |
| commit and apply | 82,102 | 4,194,304 | 16,777,216 | 33,554,432 | 268,435,456 |
| commit persist | 81,203 | 8,388,608 | 16,777,216 | 33,554,432 | 134,217,728 |
| peer append rpc | 160,190 | 16,777,216 | 33,554,432 | 67,108,864 | 536,870,912 |
| peer response | 160,191 | 8,388,608 | 16,777,216 | 33,554,432 | 268,435,456 |
| receive append | 160,211 | 16,777,216 | 33,554,432 | 67,108,864 | 536,870,912 |
| wal sync | 441,960 | 8,388,608 | 16,777,216 | 33,554,432 | 268,435,456 |
| decode proposal | 1,310,720 | 8,192 | 32,768 | 65,536 | 16,777,216 |
| proposal total | 1,310,720 | 67,108,864 | 134,217,728 | 268,435,456 | 1,073,741,824 |
| encode response | 1,310,720 | 2,048 | 8,192 | 32,768 | 33,554,432 |

### read phase

11,993.92 operations/s across 1,310,720 timed operations.

| Stage | Samples | p50 ns | p95 ns | p99 ns | Max ns |
|---|---:|---:|---:|---:|---:|
| engine apply batch | 480 | 134,217,728 | 268,435,456 | 1,073,741,824 | 1,073,741,824 |
| peer append rpc | 3,180 | 262,144 | 4,194,304 | 8,388,608 | 16,777,216 |
| peer response | 3,180 | 8,192 | 65,536 | 131,072 | 262,144 |
| receive append | 3,179 | 32,768 | 4,194,304 | 8,388,608 | 16,777,216 |
| read index | 1,310,880 | 2,048 | 4,096 | 8,192 | 16,777,216 |
| replica read | 1,310,880 | 16,384 | 32,768 | 65,536 | 16,777,216 |
| wal sync | 1,332 | 8,388,608 | 16,777,216 | 33,554,432 | 67,108,864 |
| decode read | 1,310,880 | 8,192 | 16,384 | 32,768 | 16,777,216 |
| read total | 1,310,880 | 16,384 | 32,768 | 131,072 | 16,777,216 |
| encode response | 1,310,880 | 1,024 | 2,048 | 8,192 | 4,194,304 |


## Metadata, rebalance and route timing

Three additional fault runs used the same scenarios during a concurrent build. The driver measured elapsed time around HTTP requests and around each polling loop. Polls include retries and sleeps. A short poll can mean a condition was already true. These waits are sequential observations from the start of each check, not durations from a common fault timestamp.

| Poll | Live median ms | Joint median ms | Both median ms | Worst ms |
|---|---:|---:|---:|---:|
| metadata leader before starting data nodes | 213.05 | 203.16 | 202.94 | 213.05 |
| initial voter configuration | 807.02 | 808.68 | 808.36 | 808.68 |
| write before rebalance | 15.61 | 16.82 | 18.83 | 18.83 |
| metadata mutation /servers/register | 14.77 | 13.53 | 14.46 | 19.81 |
| metadata mutation /register_shard | 11.88 | 12.49 | 13.63 | 17.59 |
| metadata mutation /namespaces | 12.02 | 10.33 | 13.83 | 13.83 |
| metadata mutation /tables | 12 | 11.59 | 12.79 | 12.79 |
| metaserver replaces data voters | 825.97 | 410.25 | 609.99 | 825.97 |
| metaserver unloads the retired source | 605.27 | 3,030.32 | 3,029.32 | 3,030.32 |
| acknowledged value survives metaserver rebalance | 1.39 | 0.52 | 0.92 | 1.39 |
| proxy started | 200.73 | 201.06 | 201.02 | 201.35 |
| leader before kill | 2.37 | 1.47 | 1.38 | 2.37 |
| replacement metadata leader | 930.65 | — | 984.26 | 984.26 |
| new majority | 622.66 | 519.5 | 529.58 | 622.66 |
| proxy continuity | 0.78 | 55.91 | 0.9 | 55.91 |
| rejoin | 406.77 | 404.68 | 404.17 | 406.77 |
| restarted replica catchup | 0.58 | 0.73 | 0.59 | 209.25 |
| joint configuration before metaserver interruption | — | 3,462.35 | 3,273.57 | 3,462.35 |
| metaserver leader before failure | — | 0.4 | 1.54 | 1.54 |
| successor metaserver leader | — | 1,012.49 | 1,011.43 | 1,012.49 |
| restarted metaserver sees the replacement route | — | 202.44 | 203.77 | 203.77 |

| HTTP destination | Path | Outcome | Calls | Median µs | p95 µs | Worst µs |
|---|---|---|---:|---:|---:|---:|
| metadata | /meta/raft/leader | exception | 9 | 316.7 | 8,559.06 | 8,559.06 |
| metadata | /meta/raft/leader | refused | 2 | 681.89 | 837.7 | 837.7 |
| metadata | /meta/raft/leader | returned | 179 | 681.78 | 1,451.8 | 10,665.2 |
| metadata | /namespaces | returned | 3 | 11,326.51 | 13,059.36 | 13,059.36 |
| metadata | /register_shard | returned | 42 | 11,824.99 | 14,131.35 | 16,772.44 |
| metadata | /servers/register | returned | 12 | 13,411.87 | 18,735.1 | 18,735.1 |
| metadata | /shards/14 | exception | 2 | 294.99 | 436.14 | 436.14 |
| metadata | /shards/14 | returned | 8 | 505.14 | 2,841.9 | 2,841.9 |
| metadata | /tables | returned | 3 | 11,349.54 | 11,934.14 | 11,934.14 |
| proxy | /batch_execute | returned | 105 | 2,008.5 | 17,380.28 | 19,996.49 |
| proxy | /execute | refused | 335 | 1,777.84 | 2,850.95 | 4,229.66 |
| proxy | /execute | returned | 525 | 2,538.88 | 15,009.48 | 18,814.98 |
| voter | /get_info/14 | refused | 3 | 1,030.35 | 1,319.4 | 1,319.4 |
| voter | /get_info/14 | returned | 33 | 1,279.75 | 2,334.72 | 2,747.96 |
| voter | /raft/propose | returned | 3 | 14,948.6 | 17,015.94 | 17,015.94 |
| voter | /raft/read | refused | 3 | 2,141.81 | 5,085.39 | 5,085.39 |
| voter | /raft/read | returned | 111 | 600.61 | 1,416.72 | 5,479.98 |
| voter | /raft/rebalance/change_voters | exception | 3 | 446.65 | 950.94 | 950.94 |
| voter | /raft/rebalance/change_voters | returned | 3 | 476.74 | 490.33 | 490.33 |
| voter | /raft/rebalance/membership | exception | 18 | 412.45 | 681.98 | 681.98 |
| voter | /raft/rebalance/membership | returned | 300 | 657.77 | 1,576.46 | 11,210.57 |
| voter | /raft/shards/1013/append_entries | exception | 3 | 590.76 | 757.21 | 757.21 |
| voter | /raft/shards/1013/install_snapshot | exception | 3 | 272.69 | 411.89 | 411.89 |
| voter | /raft/shards/1013/install_snapshot_chunk | exception | 3 | 449.09 | 553.47 | 553.47 |
| voter | /raft/shards/1013/rebalance/membership | exception | 3 | 463.55 | 508.42 | 508.42 |
| voter | /raft/shards/1013/request_vote | exception | 3 | 438.57 | 1,185.59 | 1,185.59 |
| voter | /raft/shards/1013/status | exception | 3 | 568.15 | 603.67 | 603.67 |
| voter | /raft/shards/14/append_entries | exception | 3 | 493 | 598.29 | 598.29 |
| voter | /raft/shards/14/install_snapshot | exception | 3 | 397.26 | 582.68 | 582.68 |
| voter | /raft/shards/14/install_snapshot_chunk | exception | 3 | 426.53 | 511.71 | 511.71 |
| voter | /raft/shards/14/rebalance/membership | returned | 3 | 665.23 | 706.45 | 706.45 |
| voter | /raft/shards/14/request_vote | exception | 3 | 481.72 | 1,468.15 | 1,468.15 |
| voter | /raft/shards/14/status | returned | 3 | 641.1 | 1,103.96 | 1,103.96 |

Returned means the driver decoded a response without an explicit negative status. Refused means the service returned a negative status. Exceptions include startup and failure probes. Request times include serialization, connection and response parsing. Proxy calls mix the continuous stream, foreground operations and recovery probes. Raw rows end with elapsed nanoseconds. Poll rows also include the retry interval in seconds.

## Restart verification and write delay

A second pass checked 1,310,720 exact acknowledgment IDs, reconstructed the stage histograms from the voter logs and decoded 1,606,882 WAL frames. Each replica agreed with its group and the supplied fixture. This replay contributes no new distinct cases.

| Phase | Runs at target | Median RPC p99 ms | Median scheduled p99 ms | Worst gap ms |
|---|---:|---:|---:|---:|
| write | 0/80 | 89.74 | 10,985.83 | 351.28 |
| read | 58/80 | 0.33 | 0.56 | 7.56 |

| Write stage | At least 16.78 ms (%) | At least 33.55 ms (%) | At least 67.11 ms (%) |
|---|---:|---:|---:|
| proposal lock | 0.01 | 0 | 0 |
| leader wal stage | 0 | 0 | 0 |
| leader flush wait | 17.35 | 2.2 | 0.3 |
| quorum wait | 92.19 | 37.41 | 4.45 |
| receipt lock | 0.01 | 0 | 0 |
| receipt | 0 | 0 | 0 |
| proposal total | 99.99 | 93.08 | 15.31 |

Thresholds are rounded from powers of two in nanoseconds. Each row uses all timed writes. A proposal can cross several thresholds or spend time in multiple stages. The table cannot identify which stages were slow on the same individual request.

## Twenty-shard server profile on fresh fixtures

Eight additional trials exercised 327,680 fresh cases with 128 workers per shard and three voters in each of 20 groups. All 1,310,720 writes and 1,310,720 post-restart reads passed. The audit verified 1,421,606 log frames, compared all replicas against their inputs and checked every ledger ID. A compiler was active at launch for each trial. This instrumented series measures behavior under contention. The build and workload differ from the two-shard profile.

| Phase | Ops/s | Target hits | Median scheduled p99 ms | Median RPC p99 ms | Worst gap ms |
|---|---:|---:|---:|---:|---:|
| write | 9,538.54 | 0/8 | 2,815.21 | 533.49 | 546.56 |
| read | 11,997.22 | 4/8 | 0.89 | 0.53 | 33.04 |

### Local results on the same eight inputs

Each local pass verified every result and presence bit against the fixtures. The local figures use the earlier single-core procedure with eight alternating pairs after warm-up. A block contains 256 operations. Transport, replication and storage are excluded. The full distributed baseline service remains unavailable.

| Implementation | Operation | Median ops/s | Median p99 µs/block |
|---|---|---:|---:|
| baseline | write | 67,551,113.93 | 12.26 |
| baseline | read | 73,862,420.6 | 11.93 |
| rust | write | 93,061,844.76 | 9.01 |
| rust | read | 87,537,076.7 | 9.96 |

### Pooled server histograms

Thresholds use powers of two. The last column counts samples at or above 134,217,728 ns. The read phase includes readiness checks and recovery work. Each phase reports all observed server stages. Nested timers and background work preclude adding rows.

| Phase | Stage | Samples | p50 upper ns | p95 upper ns | p99 upper ns | ≥134.22 ms (%) |
|---|---|---:|---:|---:|---:|---:|
| write | proposal lock | 1,310,720 | 64 | 256 | 262,144 | 0 |
| write | receipt lock | 1,310,720 | 512 | 131,072 | 2,097,152 | 0 |
| write | leader wal stage | 1,310,720 | 32,768 | 524,288 | 8,388,608 | 0 |
| write | leader flush wait | 1,310,720 | 67,108,864 | 134,217,728 | 134,217,728 | 0.76 |
| write | quorum wait | 1,310,720 | 268,435,456 | 536,870,912 | 536,870,912 | 53.84 |
| write | receipt | 1,310,720 | 4,096 | 16,384 | 65,536 | 0 |
| write | engine apply batch | 60,176 | 16,777,216 | 67,108,864 | 67,108,864 | 0.01 |
| write | commit and apply | 26,329 | 16,777,216 | 33,554,432 | 67,108,864 | 0 |
| write | commit persist | 26,279 | 16,777,216 | 33,554,432 | 67,108,864 | 0.05 |
| write | peer append rpc | 35,645 | 33,554,432 | 67,108,864 | 134,217,728 | 0.04 |
| write | peer response | 35,645 | 33,554,432 | 134,217,728 | 134,217,728 | 0.45 |
| write | receive append | 35,645 | 33,554,432 | 67,108,864 | 134,217,728 | 0.04 |
| write | wal sync | 179,276 | 16,777,216 | 33,554,432 | 33,554,432 | 0 |
| write | decode proposal | 1,310,720 | 8,192 | 32,768 | 131,072 | 0 |
| write | proposal total | 1,310,720 | 268,435,456 | 536,870,912 | 1,073,741,824 | 95.5 |
| write | encode response | 1,310,720 | 2,048 | 8,192 | 32,768 | 0 |
| read | engine apply batch | 480 | 536,870,912 | 536,870,912 | 1,073,741,824 | 100 |
| read | peer append rpc | 25,260 | 262,144 | 524,288 | 2,097,152 | 0 |
| read | peer response | 25,260 | 8,192 | 65,536 | 65,536 | 0 |
| read | receive append | 25,259 | 32,768 | 65,536 | 262,144 | 0 |
| read | read index | 1,310,880 | 4,096 | 8,192 | 16,384 | 0 |
| read | replica read | 1,310,880 | 32,768 | 65,536 | 131,072 | 0 |
| read | wal sync | 1,278 | 8,388,608 | 33,554,432 | 67,108,864 | 0 |
| read | decode read | 1,310,880 | 8,192 | 32,768 | 32,768 | 0 |
| read | read total | 1,310,880 | 32,768 | 65,536 | 131,072 | 0 |
| read | encode response | 1,310,880 | 2,048 | 4,096 | 16,384 | 0 |

### Driver timings on the same runs

These values are medians of per-run percentiles. Setup and ledger sync are per worker. Dispatch lag is measured from the scheduled slot.

| Stage | p50 µs | p95 µs | p99 µs | Worst µs |
|---|---:|---:|---:|---:|
| write prepare | 1 | 3 | 17.5 | 79,903 |
| write dispatch lag | 879,792 | 2,189,038 | 2,598,388.5 | 8,696,898 |
| write validate | 0 | 0 | 0 | 3,496 |
| write ledger append | 8 | 1,667.5 | 17,782.5 | 95,683 |
| write ledger sync | 11,357.5 | 17,106.5 | 19,710.5 | 60,776 |
| write worker setup | 84,304.5 | 271,127 | 314,315 | 917,940 |
| read prepare | 1 | 2 | 4 | 1,604 |
| read dispatch lag | 91.5 | 151 | 345 | 416,619 |
| read validate | 0 | 0 | 0 | 24,453 |
| read worker setup | 1 | 3 | 6.5 | 277 |

## Storage change at 20 shards (#5078)

8 complete pairs replayed the fresh inputs with a common load generator. Both builds omitted the diagnostic server timers. A compiler was active at launch. A denotes control and B denotes the runtime sample change. Each pair ran the same commands on 60 voters, then restarted and checked all values. All 2,774,034 frames passed verification. Input and ledger digests match the profiled series. The repeated runs add no distinct cases.

| Build | Phase | Ops/s | Target hits | RPC p99 ms | Scheduled p99 ms | Worst gap ms |
|---|---|---:|---:|---:|---:|---:|
| A | write | 8,425.06 | 0/8 | 575.48 | 4,346.25 | 1,192.13 |
| A | read | 11,970.59 | 3/8 | 1.43 | 13.7 | 36.35 |
| B | write | 11,077.19 | 0/8 | 391.86 | 670.93 | 557.85 |
| B | read | 11,941.15 | 2/8 | 0.9 | 5.56 | 49.92 |

Rates use the sum of elapsed phase times. Latencies are medians of run percentiles. Worst gap is the longest time between successful operations observed on any shard. The table below shows paired throughput changes relative to A. The offered rate can limit apparent improvement.

| Pair | Build order | Write change | Read change | Compiler still active at end of each trial |
|---|---|---:|---:|---|
| 1 | A → B | 3.45% | 0.26% | Yes |
| 2 | B → A | 5.72% | -0.01% | Yes |
| 3 | A → B | 8.38% | 0% | Yes |
| 4 | B → A | 6.06% | 0% | Yes |
| 5 | A → B | 63.67% | -0.35% | Yes |
| 6 | B → A | 70.46% | -2.46% | Yes |
| 7 | A → B | 12.49% | -0.11% | Yes |
| 8 | B → A | 81.13% | 0.75% | Yes |

Median paired change was 10.43% for writes and -0.004% for reads. This is a shared-host comparison and does not isolate disk performance.

### Shard progress under load

The primary results include every matched pair. For each shard the driver records the longest interval without a successful write, including initial startup within the phase. Intervals start at phase-relative microsecond offsets. The raw data includes each shard’s offset and duration.

| Pair | Build | Shard | Gap ms | Overlapping shard maxima | Peak simultaneous maxima | Host sampling span ms |
|---|---|---:|---:|---:|---:|---:|
| 5 | A | 16 | 1,192.13 | 19 | 13 | 3,653 |
| 8 | A | 8 | 1,083.12 | 18 | 16 | 2,099.5 |

Only gaps of one second or longer appear above. Overlap counts include the affected shard. The simultaneous count is the maximum number of shard maxima in progress at once during that trial. Linux pressure counters describe all host tasks and the sampling window can extend beyond the gap. They cannot identify a cause. The raw pressure fields are percentages of elapsed time with tasks waiting for CPU, I/O or memory.

As a sensitivity check, excluding both sides of each affected pair leaves 6 pairs. Their control and candidate rates were 9,377.83 and 11,067.9 writes/s, respectively. The median paired change was 7.22%.

## Capacity probe at 15,000 offered operations/s

This series kept the #5078 candidate, 20 shards, 60 voters and 128 workers per shard. Raising the offered load allowed throughput above 12,000 ops/s. The inputs and host load changed, so this is a separate capacity probe. Each run wrote 163,840 operations and read them after restart. A compiler was active at launch. The primary rate gate remains 15,000 here. The 12,000 column counts runs that cleared the earlier throughput level. It does not change earlier results.

| Phase | Ops/s | ≥12k | ≥15k | RPC p99 ms | Scheduled p99 ms | Worst gap ms | Progress failures |
|---|---:|---:|---:|---:|---:|---:|---:|
| write | 12,149.35 | 4/8 | 0/8 | 395.39 | 2,580.62 | 507.85 | 0 |
| read | 14,888.62 | 8/8 | 0/8 | 2.55 | 56.51 | 46.84 | 0 |

Rates use total phase time. Tail latencies are medians of run percentiles. Each row below uses the actual per-trial throughput. Progress failures count trials failing the gap check. All 1,377,918 log frames passed verification.

| Trial | Writes/s | Reads/s | Scheduled write p99 ms | Scheduled read p99 ms | Write gap ms | Read gap ms |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 13,841.34 | 14,998.17 | 1,152.19 | 20.89 | 210.59 | 16.86 |
| 2 | 10,951.14 | 14,801.7 | 4,096.03 | 38.89 | 387.66 | 21.65 |
| 3 | 10,136.1 | 14,813.74 | 4,505.61 | 1,010.31 | 325.52 | 35.55 |
| 4 | 11,949.53 | 14,867.51 | 2,671.37 | 187.14 | 507.85 | 46.84 |
| 5 | 13,164.07 | 14,848.65 | 1,564.39 | 35.38 | 279.03 | 22.87 |
| 6 | 14,393.39 | 14,878.31 | 548.5 | 23 | 190.36 | 12.52 |
| 7 | 12,082.6 | 14,977.6 | 2,489.87 | 74.12 | 411.52 | 26.48 |
| 8 | 11,853.57 | 14,925.75 | 2,810.79 | 107.5 | 268.68 | 37.8 |

Local reducer rates on the eight new fixture sets use the same alternating, single-core procedure. The distributed service comparison remains limited to the available builds.

| Engine | Local writes/s | Local reads/s |
|---|---:|---:|
| baseline | 77,862,856.14 | 85,303,542.17 |
| rust | 117,252,904.27 | 99,616,621.99 |

### Interpreting the read tail

Each phase starts its clock before spawning 2,560 workers. At 15,000 ops/s all initial worker slots fall within 170.67 ms. Startup overlaps service, so subtracting launch time from the phase would overstate throughput. Late dispatch, validation and RPC time all contribute to scheduled latency.

| Trial | Write worker launch ms | Read worker launch ms | Read RPC p99 ms | Read RPC max ms | Scheduled read p99 ms |
|---|---:|---:|---:|---:|---:|
| 1 | 326.6 | 298.83 | 1.17 | 42.64 | 20.89 |
| 2 | 287.88 | 305.83 | 3.85 | 37.49 | 38.89 |
| 3 | 964.76 | 1,757.43 | 4.82 | 45.93 | 1,010.31 |
| 4 | 221.66 | 590.27 | 3.99 | 87.59 | 187.14 |
| 5 | 781.72 | 466.27 | 2.62 | 34.68 | 35.38 |
| 6 | 439.75 | 238.86 | 1.44 | 69.79 | 23 |
| 7 | 455.55 | 321.11 | 2.48 | 60.68 | 74.12 |
| 8 | 724.85 | 609.97 | 2.27 | 47.03 | 107.5 |

In trial 3 the scheduled read p99 was 1,010.31 ms while no read RPC exceeded 45.93 ms. At least 964 ms of the scheduled tail fell outside the RPC. Launching all read workers took 1,757.43 ms. These measurements cannot separate launch delay from later client scheduling delays.

## Four-shard restart trials under shared load

The same 262,144 fresh cases were used locally and across four groups of three voters. Each case has four updates and four queries. We checked every result, restarted all voters before the query phase, verified each worker ledger and reconstructed each replica log. All 2,097,152 operations passed correctness checks across 1,137,591 log frames. Concurrent compilation varied by trial, so these results describe shared-host behavior.

Each trial used 64 workers per shard and 256 operations per worker per phase. The offered rate was 12,000 operations/s in each direction. Throughput uses total operations divided by summed phase durations. Tail columns report medians of per-trial p99 values.

| Phase | Ops/s | Trials at target | RPC p99 ms | Scheduled p99 ms | Worst completion gap ms |
|---|---:|---:|---:|---:|---:|
| write | 3,721.65 | 0/16 | 143.09 | 11,080.66 | 510.32 |
| read | 11,994.01 | 6/16 | 0.52 | 1.38 | 76.46 |

Wall clocks moved backward 20 times across 20 of 64 shard runs. We excluded those shard runs from admission medians. RPC and phase timing used monotonic clocks across all runs. These cases had no expiry. Median time for successive groups of 4,096 admissions on a shard was 3,309, 3,241.5, 3,241.5, 3,177.5 ms. These are intervals between leader timestamps in the log. They exclude completion of the final RPC. The initial voter in slot one recorded 1,075,609 frames across the trials, including metadata and recovery frames. The next experiment groups concurrent proposals while preserving individual results.

| Local implementation | Updates/s | Queries/s | Update block p99 µs | Query block p99 µs |
|---|---:|---:|---:|---:|
| baseline | 71,066,247.24 | 72,833,817.86 | 11.58 | 11.63 |
| rust | 87,078,660.49 | 79,220,739.61 | 8.29 | 11.48 |

Local timings alternate the order on one CPU over eight measured rounds after warmup. Each measured block covers 64 cases or 256 operations. These figures isolate arithmetic and exclude transport, log persistence and consensus. A distributed baseline remains unavailable.

## Eight-shard restart trials under shared load

Sixteen trials used 24 voters with 32 workers per shard. The total client concurrency and offered rate matched the four-shard runs. The 262,144 inputs were new and compiler load varied, so the difference cannot be attributed to shard count alone. All 2,097,152 operations passed the result, ledger and restart checks. The audit reconstructed 1,235,568 frames across the replicas.

| Phase | Ops/s | Trials at 12,000/s | Median RPC p99 ms | Median scheduled p99 ms | Worst completion gap ms |
|---|---:|---:|---:|---:|---:|
| write | 3539.03 | 0 | 121.181 | 10192.359 | 418.525 |
| read | 11994.97 | 10 | 0.352 | 0.583 | 20.849 |

Every trial passed the progress gate. The write backlog remains substantial. Scheduled latency includes the delay before requests could be issued.
