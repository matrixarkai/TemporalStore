# Maintenance-stage cost and client latency, November 2026

This note records timed runs of one storage server under a fixed workload. It covers what the background maintenance stages cost per cycle, how client latency and throughput moved with them, how large the write-ahead log grew, and where the client-visible stalls came from.

## Workload and method
- One server, one shard, production defaults (no tuning variables set).
- 16-byte keys, 144-byte values drawn from a pool of 1,000 values, uniform key choice. 100,000 keys unless the table says 300,000.
- A fill phase, then repeated 17-minute cycles:
  - W1: 1 writer
  - R1: 1 reader
  - Whi: 32 writes in flight
  - Rhi: 32 reads in flight
  - Mhi: 32 in flight, 20% writes
  - then 120 s with no client load
- Stage cost comes from the server's own counters (`storage_manager_stage_seconds_total`, `_rounds_total`, `_max_seconds`), sampled every 5 s. "Busy s per cycle" is the growth of `seconds_total` over a cycle. "Longest" is the longest single round seen.
- Stall seconds: one-second windows in which the phase's throughput fell below 20% of its median or its p99 rose above 300 ms. Each stall second is attributed to every stage that had a round of 5 s or more running at that moment (a second can count for two stages).
- Worst p99: the highest p99 of any single one-second window in the phase.

## Builds
| column | main | what it carries |
|---|---|---|
| A | 33e9982b1 | values stay in the write-ahead log until it is trimmed |
| B | 227938586 | values move out of the log into blocks once dumped (#3554) |
| C | a751a2a43 | B plus a cap on the objects one compaction slice handles (#3586), per-phase index reclaim timing (#3599), a flush that retries when the log piece rolls (#3576), and #3624, #3629, #3632 among others |
| D | fc5cec758 | C plus a cap on how long compaction holds the shard (#3688), whole-piece log reclaim in the reclaim_page stage (#3683), every stage on every tick (#3611), the index collection floor (#3659), the log gate from counters (#3701), and further compaction, index, expiry, cache and log changes |
| E | a20b95020 | D plus value-once string writes under raft (#3715), destroy-by-count (#3736), the dump frontier (#3721, #3732), dead log piece drop (#3741), log truncation fixes for unknown claims and frontiers (#3772, #3795), the per-shard slab directory (#3767, #3805), and every stage timed on every tick, idle rounds included (#3809, #3810, #3811). One maintenance loop per node |

B was measured at 100,000 keys (three cycles) and at 300,000 keys. The 300,000-key run stopped after two full cycles. During C's third cycle an unrelated release build ran on the same machine from its fourth phase on; the first two cycles of C ran with nothing else building. D ran with nothing else building, on a busier machine (load average median 11.6 against 10.5 for C). E ran with nothing else building; in its third cycle the mixed phase hit a machine-wide slowdown (load average up to 31.5), so E's third-cycle Mhi figures are marked.

## Stage cost per 17-minute cycle (busy seconds; longest single round)
| stage | A, 100k | B, 100k | B, 300k | C, 100k | D, 100k | E, 100k |
|---|---|---|---|---|---|---|
| compact_pages | 18.2 (longest 2.8 s) | 107.7, rising 66 / 105 / 152 (longest 7.5 s) | 194 (longest 52.7 s) | 131.5 (69 / 203 / 122), rounds of ~70 ms (longest 0.69 s) | not run: no compaction stage rounds and no compaction jobs | 0.04, idle rounds only (no compaction jobs) |
| reclaim_index | 278 (longest 415.9 s) | 273.5 (longest 66.7 s) | 370, 512 / 228 (longest 309.7 s) | 315.4 (299 / 302 / 345), rounds of ~13.7 s (longest 99.4 s) | 0.0 (83 rounds, each under 1 ms) | 2.8 (1.1 / 2.7 / 4.5), longest 1.0 s |
| reclaim_index.lifecycle_apply | | | | 89% of index reclaim time (longest 89.8 s) | | under 0.1 s over the whole run |
| reclaim_index.wal_plan | | | | 11% of index reclaim time (longest 11.7 s) | | 7.2 s over the whole run (longest 1.0 s) |
| reclaim_index.collect, .gc_plan | | | | 0.6 s over the whole run | | 0.5 s over the whole run |
| reclaim_wal | 43.2 (longest 35.0 s) | 7.0 (longest 11.0 s) | 0 inside the cycles (two rounds during fill, longest 33.1 s) | 36.1 (59 / 36 / 13), longest 12.7 s | 302.5 (232 / 246 / 429), longest 68.5 s | 198.0 (110 / 360 / 124), longest 91.6 s |
| reclaim_wal.dump | | | | | | 383.6 s over the whole run (capture 371.1 s), longest 55.5 s |
| reclaim_wal.manifests | | | | | | 203.4 s over the whole run, longest 38.9 s |
| reclaim_page | 4.6 (longest 17.2 s) | 12.6 (longest 2.4 s) | 229, 110 / 348 (longest 249.1 s) | 14.5 (longest 8.8 s) | 3.6 (one round of 10.7 s) | 4.5 (7.5 / 3.1 / 2.8), longest 5.8 s |
| reclaim_page.wal_reclaim | | | | | 222.7 s over the whole run: planning 211.3 s (longest 25.0 s), applying 10.7 s (once) | 81.6 s over the whole run in 2,355 rounds, every plan applied: planning 7.7 s, applying 66.0 s (longest 5.8 s) |
| pressure_snapshot | ~29 (longest 11.1 s) | 9.7 s over the whole run (longest 0.2 s) | 14.0 s over the whole run (longest 0.8 s) | 9.4 s over the whole run (longest 0.3 s) | 8.9 s over the whole run (longest 0.3 s) | 31.9 s over the whole run (longest 0.6 s) |

At B, 100k, a compaction round stays near 1.8 s while the number of rounds grows each cycle (36 / 60 / 78), so the busy time rises cycle on cycle. At C, a compaction pass is cut into 54 to 380 slices, so a round lasts ~70 ms and the longest 0.69 s; total compaction time is still ~131 s per cycle. At D, compaction and index reclaim do no work, and the whole maintenance budget goes to log reclaim and the dump: 6,248 buckets dumped, 432 s in dumps, longest dump 36.4 s (C: 3,800 buckets, 109 s, 12.7 s). At E every stage runs a round on every tick (about 70,800 rounds each over the run), most of them idle. Log reclaim takes nearly all of the time: 34,151 buckets dumped (515 MB logical), 383.7 s in dumps, longest dump 55.8 s, and the dump's manifest step adds 203 s.

## Where compaction time goes (B, 300k)
Phase timing per compaction pass, from `TS_COMPACTION_PHASE_TIMING=1`. 12 passes, 534 s in total. Each pass drained one slab and moved 60,000 to 300,000 records.
| phase | share | median per pass | longest |
|---|---|---|---|
| copy | 79.8% | 27.1 s | 98.0 s |
| slice | 12.5% | 5.3 s | 10.1 s |
| scan | 4.5% | 2.1 s | 2.9 s |
| finish, finish_publish | 1.6%, 1.5% | 0.8 s, 0.9 s | 1.4 s, 1.4 s |
| everything else | 0.1% | | |
Copy costs 0.14 to 0.76 ms per moved record. The 6 to 13 s compaction stage rounds are slices of these passes.

At C, 100k: 26 passes, 292 s in total. Copy is 78.5% (median 7.3 s per pass, longest 40.6 s), slice 9.2%, scan 7.5%, finish and publish 4.7%. The longest pass moved 100,000 records in 380 slices. At D and E, no compaction pass ran.

## Client stalls, per phase type (stall seconds summed over the measured cycles)
| phase | B, 100k (3 cycles) | B, 300k (2 cycles) | C, 100k | D, 100k | E, 100k |
|---|---|---|---|---|---|
| W1 | 5 | 88 | 4 | 6 | 4 |
| R1 | 4 | 5 | 3 | 3 | 3 |
| Whi | 54 | 112 | 53 (39 in the first cycle) | 85 (23 / 34 / 28) | 34 (31 in the second cycle) |
| Rhi | 4 | 4 | 3 | 13 | 3 |
| Mhi | 10 | 6 | 33 (20 in the first cycle) | 41 (4 / 16 / 21) | 5 |

Stall seconds covered by each stage's long rounds:
| phase | B, 100k | B, 300k (includes the partial third cycle) | C, 100k | D, 100k | E, 100k |
|---|---|---|---|---|---|
| W1 | reclaim_index 3, compact_pages 1 | reclaim_page 80, reclaim_index 46, compact_pages 21 | reclaim_index 2 | - | reclaim_wal 1 |
| Whi | reclaim_index 45, reclaim_wal 6, compact_pages 3 | reclaim_page 54, reclaim_index 29, compact_pages 26 | reclaim_index 38, reclaim_wal 16 | reclaim_wal 67 | reclaim_wal 34 |
| R1 | - | compact_pages 6 | - | - | - |
| Rhi | - | - | - | reclaim_wal 12 | - |
| Mhi | reclaim_index 7 | reclaim_index 4, reclaim_page 2 | reclaim_index 25, reclaim_wal 7 | reclaim_wal 32 | reclaim_wal 1 |
| not covered by any round of 5 s or more | 24 (all phases) | 19 (all phases) | 13 (all phases) | 40 (all phases) | 13 (all phases) |

At C, no compaction round is long enough to cover a stall second. Index reclaim covers most of them. At D and E, every covered stall second falls inside a log reclaim round.

At 300k, the single-writer phase loses 36 to 53 of its 120 seconds to stalls, inside 10 to 27 s rounds of reclaim_page, reclaim_index and compact_pages. The longest rounds (reclaim_index 309.7 s, reclaim_page 249.1 s) fell mostly in the read and idle phases and covered few stall seconds. In single-request phases, every second with no completed request overlapped a compaction round.

## Latency and throughput
| | A, 100k | B, 100k | B, 300k | C, 100k | D, 100k | E, 100k |
|---|---|---|---|---|---|---|
| worst one-second p99: W1 / R1 / Whi / Rhi / Mhi (ms) | 1,234 / 82 / 8,041 / 1,803 / 19,221 (one cycle disturbed by outside load) | 357 / 5 / 611 / 397 / 402 | 2,430 / 10 / 1,268 / 425 / 557 | 108 / 7 / 548 / 50 / 236 | 175 / 13 / 748 / 130 / 587 | 42 / 4 / 227 / 70 / 663 (Mhi first two cycles: 59) |
| mean p99: Whi / Mhi (ms) | 106.4 / 76.5 | 31.9 / 16.3 | 51.9 / 22.8 | 28.0 / 16.2 | 53.6 / 40.1 | 22.7 / 27.9 |
| throughput: W1 / R1 / Whi / Rhi / Mhi (ops/s) | 253 / 2,303 / 1,763 / 14,403 / 5,044 | 631 / 3,767 / 3,448 / 20,081 / 10,292 | 294 / 2,485 / 2,137 / 10,006 / 6,630 | 658 / 3,244 / 3,196 / 19,026 / 9,067 | 412 / 2,962 / 1,817 / 16,715 / 6,787 | 638 / 3,708 / 3,674 / 19,518 / 10,538 |
B, 300k W1 worst per cycle: 2,169 ms (cycle 0), 982 ms (cycle 1), 2,430 ms (the partial third cycle).

## Write-ahead log
| | A, 100k | B, 100k | B, 300k | C, 100k | D, 100k | E, 100k |
|---|---|---|---|---|---|---|
| bytes written | 606 MB | 582 MB (at 54 min) | 580 MB (at 57 min) | 681 MB (at 59 min) | 483 MB (at 59 min) | 791 MB (at 57 min) |
| on disk | 2,114 files / 528 MB at the end; oldest segment from the run start (never trimmed) | 61 files / 15 MB at 54 min; oldest segment 3 min old | 180 files / 44.5 MB at 57 min | 261 files / 65 MB at 59 min; 38 files / 9.9 MB at the end, oldest segment 1.5 min old | 1,539 files / 385 MB at 59 min; 1,636 files / 430 MB at the end, oldest segment from the run start (never trimmed) | 3.1 MB at 18 min, 113 MB at 31 min, 0.2 MB at 57 min; 204 files / 53.7 MB at the end, oldest segment 7 min old |
| dumps | | 400 buckets | 400 buckets | 3,800 buckets, longest dump 12.7 s | 6,248 buckets, longest dump 36.4 s | 34,151 buckets, longest dump 55.8 s |
| `WAL loop flush failed ... WAL piece changed during group sync` lines | 0 | 250 (one every ~19 s) | 193 | 0 | 0 | 0 |
On B, a flush that meets a rolled piece fails and is picked up by the next flush: the write is delayed, not lost. From #3576 on (C), the flush retries instead, and C, D and E log none.

## Read-back of acknowledged writes
Runs A and B have no read-back. From C on, the load client records every key whose write was acknowledged. After the last phase, before the server stops, each of those keys is read once and classified as a valid value, an unexpected value, not found, or an error status. The check was proven on a 20,000-key run: after the load, 3 acknowledged keys were deleted and 2 overwritten with a value no client writes. The read-back reported exactly those 3 as not found and those 2 as unexpected, and the other 19,995 as valid.
| | checked keys | valid | unexpected value | not found | error status |
|---|---|---|---|---|---|
| C, 100k | 100,000 | 100,000 | 0 | 0 | 0 |
| D, 100k | 100,000 | 100,000 | 0 | 0 | 0 |
| E, 100k (destroy-by-count on) | 100,000 | 100,000 | 0 | 0 | 0 |

## Reading
- Moving values out of the log (B) bounds it: 15 MB on disk at 100k instead of 528 MB and growing. Log reclaim falls from 43 to 7 s per cycle, and pressure snapshots fall to near zero.
- The value bytes now pass through compaction. Compaction busy time rises from 18 to ~108 s per cycle at 100k and to ~194 s at 300k. 80% of a compaction pass is the copy.
- Index reclaim is unchanged by B at 100k (~275 s per cycle). At 300k it reaches 310-s rounds, and reclaim_page reaches a 249-s round.
- At 300k the single-writer phase stalls for 36 to 53 s of its 120, inside 10 to 27 s rounds of the reclaim_page, reclaim_index and compact_pages stages.
- C cuts compaction into short slices: no compaction round now covers a stall second, and the worst one-second p99 falls in W1 (357 to 108 ms), Rhi (397 to 50 ms) and Mhi (402 to 236 ms). Compaction's total time is still ~131 s per cycle, 78% of it copy.
- At C, index reclaim (~315 s per cycle, 89% of it in lifecycle_apply) is the main stall source, followed by log reclaim. Log reclaim rose to ~36 s per cycle because dumps now run more often (3,800 buckets against 400).
- D is a step back: compaction and index reclaim stop doing work, log reclaim takes ~300 s per cycle in rounds of up to 68.5 s, the write-ahead log is never trimmed (430 MB on disk at the end), and heavy-write throughput falls from 3,196 to 1,817 ops/s with 85 stall seconds. Planning whole-piece log reclaim takes 211 s and its plan was applied once. The data stays correct: every acknowledged write read back with a valid value.
- E fixes D's log: a value-once write now stamps both claims the truncation reads, an unknown index frontier no longer blocks it, and every whole-piece reclaim plan is applied (2,355 of 2,355). The log trims throughout the run (53.7 MB on disk at the end, oldest segment 7 minutes old). Stall seconds fall to 49 in total, heavy-write throughput returns to 3,674 ops/s, and the worst one-second p99 falls in W1 (108 to 42 ms against C) and Whi (548 to 227 ms).
- At E nearly all maintenance time is the dump: about 200 s per cycle, rounds of up to 91.6 s, made of capturing the dump (371 s over the run, longest 55.5 s) and writing its manifests (203 s, longest 38.9 s). Every stall second that a long round covers falls inside one of these. Compaction and index reclaim do almost no work at this size.
- Every acknowledged write in C, D and E read back with a valid value, E with destroy-by-count switched on.
