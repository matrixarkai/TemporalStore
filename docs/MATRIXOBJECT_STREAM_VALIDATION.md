# MatrixObject shared-store validation

## Seeded-corpus write measurements

The single-host WSL run used TemporalStore `12cf077a8` and MatrixObject
`3e727d36`. It started three local-only TemporalStore data-Raft replicas and a
separate TemporalStore datanode configured for direct MatrixObject access. Each
Raft replica reported zero shared roots. Raft remains the default TemporalStore
backend. The MatrixObject datanode used shared storage for the WAL, index log,
and slabs.

Both arms seeded distinct 1 KiB payloads and checked 64 values byte for byte at
each corpus size before timing. Each write trial issued 400 individual writes
with 1 KiB incompressible payloads. The timed write keys were reused across
trials. The table reports the MatrixObject arm. The first four rows contain
three trials each. The last row contains one trial.

| Seed records | Clients | Trials | Writes/s | Write p99 | Process write bytes / payload byte | WAL appends per 400 writes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,024 | 1 | 3 | 66.4 | 33.220 ms | 51.36 | 400 |
| 1,024 | 8 | 3 | 117.6 | 240.983 ms | 11.26 | 55–102 |
| 8,192 | 1 | 3 | 69.3 | 27.425 ms | 52.74 | 400 |
| 8,192 | 8 | 3 | 393.4 | 81.979 ms | 8.83 | 61–63 |
| 32,768 | 1 | 1 | 36.2 | 69.680 ms | 56.04 | 400 |

Throughput, p99, and write amplification are medians for the three-trial rows.
Write amplification sums Linux process write-byte deltas across the datanode,
gateway, chunk processes, and metadata voters. At one client the metadata
voters contributed medians of 35.46 and 36.60 bytes per payload byte at 1,024
and 8,192 records. Chunk processes contributed about 16 at both sizes. At
eight clients the metadata contribution fell to 4.84 and 3.28, respectively,
and chunk processes accounted for the larger share. The single-client WAL
directory was swapped three to four times per 400 writes across the sampled
sizes. The directory payload size was unmeasured.

The paired run stopped at 32,768 records after the local Raft trial returned
a quorum error with 96 of 400 writes acknowledged. Host I/O pressure varied
across the run. The 32,768-record MatrixObject row is a single observation,
and there is no eight-client sample at that size. These results leave
large-corpus latency, allocation scaling, and reference parity unverified.

## Isolated MatrixObject corpus sweep

The isolated repeat used the same release binaries and ran only the
MatrixObject-backed TemporalStore datanode. Each tier verified 64 seeded
values. At each client count the read probe then verified 400 values sampled
across the corpus. Each write trial acknowledged all 400 writes. The timed
write keys were reused across trials.

| Seed records | Clients | Writes/s | Write p99 | Sampled read p99 | Process write bytes / payload byte | Allocation calls / write | Requested heap bytes / write |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,024 | 1 | 91.4 | 18.652 ms | 0.292 ms | 50.73 | 3,750.54 | 831,603 |
| 1,024 | 8 | 570.5 | 53.828 ms | 6.824 ms | 8.24 | 345.81 | 94,321 |
| 8,192 | 1 | 80.3 | 20.189 ms | 0.311 ms | 51.45 | 3,977.93 | 856,610 |
| 8,192 | 8 | 507.2 | 59.499 ms | 5.865 ms | 8.41 | 353.33 | 95,805 |
| 32,768 | 1 | 54.5 | 50.662 ms | 27.644 ms | 54.15 | 4,842.75 | 988,249 |
| 32,768 | 8 | 600.7 | 49.492 ms | 7.809 ms | 8.55 | 498.69 | 121,076 |

Write throughput, p99, and amplification are medians from three
uninstrumented trials. Each sampled-read p99 comes from one 400-read probe.
Allocation columns come from one separate instrumented write trial per
row and count cumulative heap requests across the storage processes.

From 1,024 to 32,768 records, whole-stack allocation calls per write rose
29% at one client and 44% at eight. The datanode accounted for most of the
increase. The first 400-write trial at each client count triggered zero
in-memory cache evictions at 1,024 and 8,192 records and 400 at 32,768.
These counters establish when eviction began during the measured writes.
They do not isolate its effect on latency.

The three uninstrumented single-client trials at 32,768 records had
write p99s between 44.777 and 70.508 ms. The separate instrumented trial
had 17.492 ms p99. The sampled reads also showed a higher single-client
p99 at 32,768, based on one probe at each tier. These observations
support further repeated timing with cache counters and a matched
fresh-key reference workload. This sweep alone leaves reference parity
unverified.

## Initial validation

These single-host WSL measurements use release builds of TemporalStore at
`58732291b` and MatrixObject at `4cc0b4d`. The candidate adds two local changes:
it preserves foreground application order in the shared WAL and makes queued
writes publish to that WAL, and it retains two read windows during named stream
replay. The measurements document those candidate changes separately from the
current datanode wiring.

## Named durable stream on MatrixObject

The writer committed 4,096 records of 1 KiB in groups of 32 across 33 segments
and was killed with SIGKILL before closing the stream. Each fresh reader verified
all records byte for byte, in order. Both versions read the same stream, with the
order of the before and after runs alternated.

| Fresh reader | Run 1 | Run 2 | Run 3 | Median |
| --- | ---: | ---: | ---: | ---: |
| Original reader | 15.12 s | 18.23 s | 19.71 s | 18.23 s |
| Two read windows | 0.23 s | 0.23 s | 0.19 s | 0.23 s |

In a separate 256-record trace, the number of HTTP range requests for open and
replay dropped from 902 to 9. A logical block can cross a physical segment
boundary. Retaining the ranges on both sides lets the reader reuse both the
block footer and the current record payload.

## Datanode recovery using the shared WAL

Datanode startup uses the existing protobuf WAL mirror. The named durable stream
above was exercised independently.

- With the original code, all 256 concurrent list appends survived a writer crash,
  but the order changed on replay. A successful queued write also disappeared on
  replay. Both checks passed with the candidate on a fresh datanode.
- Feature and sequence values replayed exactly after the same crash. Fresh-node
  replay also passed for strings, hashes, sets, sorted sets, and lists in the
  direct-to-gateway-to-direct check.
- Four concurrent writers received 100 append acknowledgments in each of direct
  and gateway mode. In both cases, the stored records matched the receipts with
  zero overlaps, and the retained WAL replayed after trimming.

## Datanode comparison with TemporalStore data-Raft

The shared-store arm used direct MatrixObject access with TemporalStore data-Raft
disabled. MatrixObject ran three chunk servers and a three-voter metadata group.
The data-Raft arm used three TemporalStore replicas. Each arm used the same HTTP
workload and 1 KiB incompressible payloads with 400 operations per round. Each
cell reports the median throughput and median p99 from three rounds.

| Write clients | MatrixObject writes/s | MatrixObject p99 | Data-Raft writes/s | Data-Raft p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 37.8 | 39.47 ms | 65.2 | 23.87 ms |
| 8 | 35.4 | 335.13 ms | 230.1 | 46.64 ms |

Warm-read median p99 was below 1 ms in both modes at both client counts. In a
separate shared-store test, 64 requests of 32 commands each reached **1,243
acknowledged writes/s** at 25.36 ms median and 32.81 ms p99 per request.
Single-request write throughput remained lower on the shared-store path.

The live release checks completed. The Rust unit-test compiler received SIGKILL
before the unit suite could run.


## Shared-only stream segment sizing

TemporalStore a1c2f7160 plus the attachment changes at 95dd42b9e ran with
served roots enabled against MatrixObject d26e2358. Data-Raft was disabled
in this experiment. Each round issued 400 individual writes of 1 KiB
incompressible payloads. Each row is the median of three rounds.

| WAL / index-log segment | Clients | Writes/s | p99 | Process write bytes / payload byte |
| --- | ---: | ---: | ---: | ---: |
| 256 KiB / 64 KiB (first baseline) | 1 | 68.8 | 27.946 ms | 75.17 |
| 64 KiB / 16 KiB | 1 | 57.9 | 93.842 ms | 43.10 |
| 256 KiB / 64 KiB (repeated baseline) | 1 | 63.9 | 30.879 ms | 75.27 |
| 256 KiB / 64 KiB (first baseline) | 8 | 72.3 | 208.097 ms | 73.23 |
| 64 KiB / 16 KiB | 8 | 73.2 | 184.105 ms | 43.96 |
| 256 KiB / 64 KiB (repeated baseline) | 8 | 59.3 | 244.511 ms | 75.32 |

The smaller segments reduced aggregate kernel-accounted process write bytes
per acknowledged payload byte by 40–43%. This ratio uses Linux
`/proc/<pid>/io` write-byte deltas across the datanode, MatrixObject gateway,
metadata voters and chunk nodes. It measures process I/O accounting, not
physical device writes. Single-client p99 increased by roughly 3×, so this
run supports retaining the larger default.

At the smaller segment sizes, a separate fresh-process crash-recovery test
recovered exact list, feature, sequence, queued and dumped state and
multi-chunk and batch attachments. The attachment deletion and inventory
checks passed. Served roots had zero local files on the replacement node.


## Shared-only storage versus data-Raft

The shared-only arm used TemporalStore 95dd42b9e with served roots and
MatrixObject 4cc0b4d, the dependency pinned by TemporalStore. The data-Raft
arm used the same TemporalStore binary with three replicas and leader reads.
The write workload used 400 individual 1 KiB incompressible writes per round.
Throughput, p99, and process write amplification are medians of three rounds.
Allocation counts and requested bytes are from separate instrumented rounds.

| Clients | Mode | Writes/s | Write p99 | Warm read p99 | Process write bytes / payload byte | Allocation calls / write | Requested heap bytes / write |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Shared-only | 58.9 | 31.725 ms | 0.570 ms | 75.46 | 7,455 | 1,673,047 |
| 1 | Data-Raft | 42.9 | 37.668 ms | 0.321 ms | 66.83 | 889 | 154,865 |
| 8 | Shared-only | 67.0 | 247.672 ms | 0.836 ms | 74.24 | 8,275 | 1,861,618 |
| 8 | Data-Raft | 182.7 | 60.105 ms | 0.407 ms | 21.56 | 369 | 104,551 |

Allocation instrumentation counted allocator calls and cumulative requested
bytes over each benchmark window across the services in each arm. Requested
bytes are cumulative, independent of object lifetime or peak RSS. The
shared-only datanode logged zero kernel-accounted write bytes in these windows.
MatrixObject metadata voters accounted for about 76–78% of the shared-only
write bytes, about 65–66% of allocator calls, and about 76–77% of the
requested bytes in the instrumented rounds. The direct path's gateway
contributed zero to those counters. Shared-only improved single-client write
throughput and p99 in this run, while data-Raft led at eight clients and
used fewer allocations and fewer write bytes per payload byte at both loads.


### Shared-only repeat with MatrixObject d26e2358

This repeat used the same paired workload and TemporalStore binary with the
MatrixObject range-read change at d26e2358. Timing and I/O results are medians
of three rounds. Allocation columns come from a separate instrumented round.

| Clients | Mode | Writes/s | Write p99 | Warm read p99 | Process write bytes / payload byte | Allocation calls / write | Requested heap bytes / write |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Shared-only | 62.3 | 27.497 ms | 0.300 ms | 75.52 | 7,375 | 1,669,231 |
| 1 | Data-Raft | 52.3 | 33.687 ms | 0.288 ms | 66.86 | 882 | 153,998 |
| 8 | Shared-only | 56.4 | 379.418 ms | 0.366 ms | 75.56 | 8,240 | 1,871,294 |
| 8 | Data-Raft | 229.9 | 54.147 ms | 0.471 ms | 21.53 | 359 | 103,550 |

This repeat again shows better single-client shared-only write throughput
and write p99, and a concurrent write throughput, tail-latency and
amplification gap versus data-Raft. The server revision differs from the
pinned run by more than the range-read change, so comparing the two runs
does not isolate that change's effect.


### Intermediate segment sizes

A follow-up trial used the same write workload and MatrixObject d26e2358,
with the 128 KiB WAL and 32 KiB index-log settings bracketed by two default
runs. Each row is the median of three rounds.

| WAL / index-log segment | Clients | Writes/s | Write p99 | Process write bytes / payload byte |
| --- | ---: | ---: | ---: | ---: |
| 256 KiB / 64 KiB (first baseline) | 1 | 74.4 | 28.142 ms | 75.09 |
| 128 KiB / 32 KiB | 1 | 78.9 | 21.964 ms | 52.71 |
| 256 KiB / 64 KiB (repeated baseline) | 1 | 66.3 | 30.950 ms | 75.21 |
| 256 KiB / 64 KiB (first baseline) | 8 | 79.3 | 185.679 ms | 75.81 |
| 128 KiB / 32 KiB | 8 | 80.9 | 172.543 ms | 52.62 |
| 256 KiB / 64 KiB (repeated baseline) | 8 | 61.9 | 250.089 ms | 75.42 |

The intermediate setting cut kernel-accounted write amplification by about
30% at both client counts. Metadata voters accounted for nearly all of the
reduction, dropping from about 59–60 to 36 metadata write bytes per payload
byte. Median write p99 fell at both client counts in this trial. A separate
fresh-process crash recovery at these sizes passed exact replay, attachment
deletion and inventory checks with zero local files on the replacement node.


### MatrixObject publication allocation comparison

MatrixObject #838 (0611b181) was bracketed by two runs of its exact parent
(4ccf2dd6), with the same TemporalStore 95dd42b9e binary and 400 individual
writes per sample. The allocation probe was enabled for every arm, so these
timings are separate from the uninstrumented shared-only versus data-Raft
comparison. Ranges below show the two independent parent runs.

| Clients | Revision | All allocator calls / write | Metadata allocator calls / write | Metadata heap bytes requested / write | Writes/s | Write p99 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Parent | 7,336–7,340 | 4,747 | 1,250,475–1,250,612 | 74.4–76.3 | 24.416–25.015 ms |
| 1 | Candidate | 6,259 | 3,676 | 1,162,050 | 81.6 | 22.294 ms |
| 8 | Parent | 8,363–8,371 | 5,475–5,480 | 1,438,996–1,439,777 | 73.2–78.2 | 161.291–184.736 ms |
| 8 | Candidate | 7,114 | 4,225 | 1,335,742 | 82.4 | 171.719 ms |

The change reduced metadata allocation calls by 23%, total allocation calls
by about 15%, and metadata requested heap bytes by about 7%. At eight
clients, candidate p99 was within the parent-run range. Fresh-process crash
recovery passed, including exact replay, attachment deletion and inventory,
and zero files under the served roots on the replacement node.


### MatrixObject ordered extent validation

MatrixObject #839 (cc0eef7f) ran the same 400-write allocation comparison
against two runs of parent 4ccf2dd6, using TemporalStore 95dd42b9e.

| Clients | Revision | All allocator calls / write | Metadata heap bytes requested / write | Writes/s | Write p99 |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Parent | 7,342–7,356 | 1,250,877–1,251,220 | 62.3–70.2 | 24.710–32.682 ms |
| 1 | Candidate | 7,316 | 1,124,587 | 69.3 | 24.204 ms |
| 8 | Parent | 8,225–8,292 | 1,414,205–1,426,797 | 63.7–71.8 | 197.072–251.587 ms |
| 8 | Candidate | 8,127 | 1,258,674 | 74.9 | 172.273 ms |

Metadata requested heap bytes fell by 10–12% in these instrumented runs.
The candidate also passed fresh-process shared-only crash recovery, with
exact replay, attachment checks, and zero local files under served roots.
These figures isolate #839 and do not estimate its combined effect with #838.


### Shared-root defaults with overrides unset

TemporalStore b58b3a519 (PR #3988) selected the new segment sizes with both
override variables unset. This standalone test used MatrixObject d26e2358 and
excluded the separate attachment PR. The paired data-Raft arm used the same
binary. Each row is the median of three 400-write rounds.

| Clients | Mode | Writes/s | Write p99 | Process write bytes / payload byte |
| ---: | --- | ---: | ---: | ---: |
| 1 | Shared-only | 59.0 | 42.645 ms | 53.05 |
| 1 | Data-Raft | 43.8 | 38.798 ms | 66.95 |
| 8 | Shared-only | 62.9 | 253.254 ms | 52.74 |
| 8 | Data-Raft | 181.2 | 77.971 ms | 21.44 |

The shared-only amplification was close to the explicit 128 KiB / 32 KiB
trial. Fresh-process recovery with both overrides unset passed exact list,
feature, sequence, queued and dumped state checks, and both datanodes had
zero files under the served roots.


## Combined shared-only validation

TemporalStore 965727066 combined #3964, #3986 and #3988. MatrixObject
3e727d36 combined #837, #838 and #839. The paired data-Raft arm used the
same TemporalStore binary. Both segment overrides were unset. Latency,
throughput and I/O are medians of three rounds. Allocations were measured
separately in one instrumented round per cell.

| Clients | Mode | Writes/s | Write p99 | Warm read p99 | Process write bytes / payload byte | Allocator calls / write | Requested heap bytes / write |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Shared-only | 80.7 | 24.135 ms | 0.209 ms | 52.74 | 3,906 | 862,515 |
| 1 | Data-Raft | 58.9 | 27.139 ms | 0.305 ms | 66.98 | 891 | 155,757 |
| 8 | Shared-only | 78.4 | 185.730 ms | 0.591 ms | 52.77 | 4,004 | 898,280 |
| 8 | Data-Raft | 241.7 | 49.410 ms | 0.888 ms | 21.52 | 390 | 106,712 |

Compared with the earlier d26e2358 shared-only repeat, the combined run
measured about 30% fewer process write bytes per payload byte and 47–51%
fewer allocation calls per write. This is an across-run comparison.
The paired data-Raft results show that the eight-client write throughput,
p99, amplification and allocation gaps remain.

The combined release build passed fresh-process crash recovery for lists,
features, sequences, queued writes, dumped state and multi-chunk and batch
attachments. Interrupted attachment replacement preserved the old bytes.
Deletion and inventory checks passed and both node instances had zero
local files under the served roots. A separate 32-command batch trial
measured 389.4 acknowledged writes/s and 27.250 ms median per request.


### Shared WAL flush interval

The combined binaries ran three 400-write rounds per cell at 1, 2 and 4 ms
using the existing WAL group-flush interval setting. The two 2 ms runs
bracketed the alternatives. These are per-cell medians.

| Interval | Writes/s (1 client) | Write p99 (1 client) | Writes/s (8 clients) | Write p99 (8 clients) |
| --- | ---: | ---: | ---: | ---: |
| 2 ms (first baseline) | 83.9 | 26.384 ms | 78.9 | 177.514 ms |
| 1 ms | 76.1 | 24.577 ms | 76.6 | 186.439 ms |
| 4 ms | 79.9 | 42.334 ms | 82.6 | 213.861 ms |
| 2 ms (repeated baseline) | 81.6 | 24.654 ms | 83.6 | 178.569 ms |

Process write amplification ranged from 52.35 to 52.77 bytes per payload byte
across the eight cells. Neither alternative improved eight-client p99.
The group-flush interval remains 2 ms.


### Local files outside the served roots

A whole-node filesystem audit of the combined recovery run found
`indexes/shard-1.index.json` and `indexes/shard-1.routing-range.json`
outside the served WAL, index-log and slab roots. The base index image
was 2,606 bytes on the original writer and 24,831 bytes on the replacement.
The replacement recovered with a fresh directory, but the test does not
establish that a running node writes only to shared storage. Base index
publication and routing metadata still have direct filesystem paths.


### Shared-store request counts by root

A separate run with the per-root counters from #3990 recorded these
completed append requests around 400 successful writes per client count.

| Clients | WAL appends | Index-log appends | Slab appends | WAL directory swaps | WAL object creates |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 403 | 5 | 0 | 18 | 4 |
| 8 | 403 | 4 | 0 | 15 | 3 |

The WAL issued approximately one backend append per write at both loads.
The index log coalesced its writes. This counter window includes any
background work during the round and counts successful requests rather
than measuring RPC latency.


### Whole-node recovery after moving checkpoint and resource files

TemporalStore 6a7784d09 included shared base checkpoints, routing stamps,
bucket dump manifests, engine resources, and memory-only record caches.
MatrixObject was 3e727d36. The writer and replacement both requested a
16 MiB engine SSD cache, a 16 MiB engine PMEM cache, and an enabled block
cache with a 16 MiB SSD tier. Served-root mode kept record caches in memory.
The test walked all files in both node directories and found none beyond
the process log. It passed exact list, feature, sequence, queued-write
and dumped-state replay, attachment replacement, replay, deletion and
inventory, and an exact range read of a published engine resource after
restart. This verifies the exercised workload on fresh node directories.


### In-place upgrade and fresh-node recovery

A datanode at 965727066 wrote a string record and an engine resource,
then unloaded the shard to materialize its local base index. The legacy
node had a local base index, routing stamp and resource payload. The
replacement binary at 6a7784d09 started in that same directory against
the same MatrixObject namespace and returned the exact original record
and resource bytes. A second start in an empty directory recovered both
again, with zero files outside the process log. The upgrade fixture
disabled background maintenance and requested unload explicitly. The
original local files were retained during import.


### Pre-flush batching for shared WAL appends

The combined metrics build ran two zero-delay controls around explicit
1 ms and 4 ms pre-flush windows. Each cell is the median of three
400-write rounds. Both controls used 403–404 WAL appends at eight
clients. The 1 ms arm used 62–68 and the 4 ms arm used 62–76.

| Delay | Clients | Writes/s | Write p99 | Process write bytes / payload byte |
| --- | ---: | ---: | ---: | ---: |
| 0 ms (first) | 1 | 84.2 | 25.266 ms | 52.59 |
| 1 ms | 1 | 79.7 | 26.846 ms | 52.71 |
| 4 ms | 1 | 67.8 | 25.971 ms | 52.77 |
| 0 ms (repeat) | 1 | 87.0 | 19.419 ms | 52.71 |
| 0 ms (first) | 8 | 86.3 | 159.717 ms | 52.56 |
| 1 ms | 8 | 422.2 | 104.919 ms | 9.45 |
| 4 ms | 8 | 383.1 | 104.048 ms | 9.51 |
| 0 ms (repeat) | 8 | 87.0 | 150.450 ms | 52.58 |

The 1 ms window reduced concurrent write amplification by about 82% and
raised throughput by about 4.9× across the bracket. It reduced single-client
throughput in this fixture. #3996 proposes this window for shared roots.
This experiment used an explicit override. The paired run below uses the
implicit default.

### Implicit shared WAL default against data-Raft

TemporalStore `ada40d0d1` and MatrixObject `3e727d36` ran with the WAL
delay override unset. The combined TemporalStore build included the
shared segment sizing, checkpoint and payload storage changes. The
paired comparison ran three 400-operation rounds per cell with
1 KiB incompressible values. The table reports median throughput,
median per-round p99 and kernel-accounted process write bytes per byte
of acknowledged payload.

| Clients | Mode | Writes/s | Write p99 | Warm read p99 | Process write bytes / payload byte |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | MatrixObject shared | 88.5 | 21.971 ms | 0.150 ms | 52.80 |
| 1 | Data-Raft | 71.2 | 22.489 ms | 0.262 ms | 66.94 |
| 8 | MatrixObject shared | 458.8 | 102.044 ms | 0.336 ms | 9.09 |
| 8 | Data-Raft | 266.0 | 46.661 ms | 0.603 ms | 21.66 |

At eight clients the shared store delivered 1.72× the write throughput
and used 58% fewer process write bytes per payload byte. Write p99 was
2.19× data-Raft. Each of the three one-client shared rounds issued 403
WAL appends. The three eight-client rounds issued 66, 65 and 61.

A separate allocation-instrumented round measured the participating
processes once per cell.

| Clients | Mode | Allocator calls / write | Heap bytes requested / write |
| ---: | --- | ---: | ---: |
| 1 | MatrixObject shared | 3891.4 | 876262 |
| 1 | Data-Raft | 838.4 | 151637 |
| 8 | MatrixObject shared | 406.8 | 104280 |
| 8 | Data-Raft | 362.5 | 104091 |

The eight-client shared run used 12% more allocator calls than data-Raft
and requested within 0.2% of its heap bytes per write. The one-client
shared run still used about 4.6× as many calls and requested about 5.8×
as many bytes.

The same release binary passed the fresh-node recovery gate with no
override and no local files outside process logging on either node.
After the writer was killed, the new node recovered the exact list,
feature, sequence, queued write, dumped record, attachment bytes and
engine resource range. This build predates the ingestion-ledger PR.

A separate release build, TemporalStore `91ff29f09`, included ingestion
ledger publication and the checkpoint corruption guards. It accepted
a Kafka-sourced write through `/ingest/batch`, then the writer was
killed. A fresh node using the same MatrixObject namespace read the
exact record and the original committed offset from `/ingest/state`.
Retrying that offset was rejected as a duplicate. Both node directories
had zero files outside process logging. This check covers fresh-node
replay of the HTTP batch route.

#### WAL rollover and write tail latency

The same binary ran a shared-only bracket with the 1 ms batching
default. Each arm ran three rounds at one and eight clients. The
control uses 128 KiB WAL and 32 KiB index-log segments.

| WAL / index log | Clients | Writes/s | Write p99 | Process write bytes / payload byte |
| --- | ---: | ---: | ---: | ---: |
| 128 / 32 KiB, first control | 1 | 85.8 | 17.692 ms | 52.55 |
| 512 / 32 KiB | 1 | 77.0 | 18.571 ms | 109.68 |
| 128 / 128 KiB | 1 | 69.0 | 26.285 ms | 52.59 |
| 128 / 32 KiB, repeat control | 1 | 88.1 | 21.052 ms | 52.65 |
| 128 / 32 KiB, first control | 8 | 433.5 | 106.937 ms | 9.27 |
| 512 / 32 KiB | 8 | 509.1 | 74.869 ms | 9.96 |
| 128 / 128 KiB | 8 | 417.6 | 109.560 ms | 8.97 |
| 128 / 32 KiB, repeat control | 8 | 481.5 | 90.460 ms | 9.18 |

The 512 KiB WAL reduced concurrent write p99 by 17–30% across the
bracket. Its three eight-client rounds recorded 5, 5 and 0 WAL directory
swaps, versus 20, 15 and 15 in each control. Increasing only the index-log
segment size kept the WAL swap counts and did not improve write p99.
The larger WAL more than doubled one-client write amplification. This
experiment retains the current defaults and motivates reducing work per
rollover.

#### MatrixObject append client allocation bracket

The gateway path compared MatrixObject `53d8f973` against two runs of
`0611b181`, using the same TemporalStore release binary and the default
shared WAL settings. Each cell is one 400-write allocation-instrumented
round. The gateway column includes allocations made by the object server
that runs the append client.

| Clients | Revision | Gateway allocator calls / write | All allocator calls / write | Heap bytes requested / write |
| ---: | --- | ---: | ---: | ---: |
| 1 | 0611b181, first control | 1143.12 | 3678.25 | 911042 |
| 1 | 53d8f973 | 1143.04 | 3674.26 | 910551 |
| 1 | 0611b181, repeat control | 1142.22 | 3671.05 | 909990 |
| 8 | 0611b181, first control | 87.54 | 362.76 | 99814 |
| 8 | 53d8f973 | 92.44 | 384.12 | 103465 |
| 8 | 0611b181, repeat control | 86.03 | 365.24 | 99235 |

Single-client allocator calls fell within the control range. The
eight-client candidate had 5–6% more allocator calls across all processes
and requested 4% more heap bytes. This bracket did not demonstrate an
end-to-end allocation improvement from the append-client follow-up.

#### Atomic shared WAL rollover

TemporalStore `5d8d386bb` published the sealed piece and the next active
header in one directory swap. This shared-only bracket used
MatrixObject `3e727d36` on both sides and compared against
TemporalStore `ada40d0d1` with the same implicit 1 ms batching window
and 128 KiB WAL segments. Each cell is the median of three 400-write
rounds.

| Clients | Arm | Writes/s | Write p99 | Process write bytes / payload byte | WAL directory swaps per round |
| ---: | --- | ---: | ---: | ---: | --- |
| 1 | First control | 91.2 | 16.854 ms | 52.77 | 18, 15, 15 |
| 1 | Atomic rollover | 94.5 | 20.327 ms | 51.81 | 6, 3, 3 |
| 1 | Repeat control | 91.9 | 17.108 ms | 52.65 | 18, 15, 15 |
| 8 | First control | 490.4 | 91.587 ms | 9.40 | 20, 15, 15 |
| 8 | Atomic rollover | 598.4 | 44.005 ms | 8.31 | 4, 3, 3 |
| 8 | Repeat control | 471.6 | 100.583 ms | 9.27 | 20, 15, 15 |

The eight-client candidate reduced p99 by 52–56%, raised throughput by
22–27%, and reduced process write bytes per payload byte by 10–12%
across the bracket. One-client p99 increased by 3.2–3.5 ms. A separate
whole-node crash-recovery run forced 8 KiB WAL segments, observed five
objects under the WAL root, recovered the exact exercised records and
resources, and found zero files outside process logging on either node.
This bracket did not rerun data-Raft or measure allocation changes.

#### Atomic rollover against data-Raft

A fresh paired run used `5d8d386bb` and `3e727d36`, with the same
shared defaults and payload as the preceding tests. The throughput,
latency and process write-byte metrics are medians of three rounds.
Heap metrics come from a separate single instrumented round per cell.

| Clients | Mode | Writes/s | Write p99 | Warm read p99 | Process write bytes / payload byte | Allocator calls / write | Heap bytes requested / write |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | MatrixObject shared | 92.4 | 18.300 ms | 0.139 ms | 51.75 | 3860.84 | 857178 |
| 1 | Data-Raft | 73.0 | 21.241 ms | 0.228 ms | 66.96 | 858.39 | 152790 |
| 8 | MatrixObject shared | 557.9 | 50.688 ms | 0.503 ms | 7.95 | 347.29 | 96475 |
| 8 | Data-Raft | 288.9 | 43.089 ms | 0.666 ms | 21.56 | 344.75 | 102493 |

At eight clients, the shared path sustained 93% more writes per second
and used 63% fewer process write bytes per payload byte. Its write p99
was 7.6 ms higher. The instrumented round measured allocator calls
within 1% and requested 6% fewer heap bytes. At one client, the shared
path still requested 5.6× as many heap bytes per write.

#### Smaller segments after atomic rollover

The same release binary ran a shared-only bracket with 64 KiB WAL
segments, then with both the WAL and index-log segments halved.
Throughput, p99 and write amplification are medians of three 400-write
rounds. Heap bytes come from a separate single instrumented round.

| WAL / index log | Clients | Writes/s | Write p99 | Process write bytes / payload byte | Heap bytes requested / write |
| --- | ---: | ---: | ---: | ---: | ---: |
| 128 / 32 KiB, first control | 1 | 92.9 | 19.871 ms | 51.75 | 860628 |
| 64 / 32 KiB | 1 | 93.6 | 25.562 ms | 41.04 | 520992 |
| 64 / 16 KiB | 1 | 83.5 | 29.929 ms | 41.19 | 522698 |
| 128 / 32 KiB, repeat control | 1 | 86.2 | 22.068 ms | 51.75 | 854461 |
| 128 / 32 KiB, first control | 8 | 617.0 | 49.345 ms | 8.07 | 96284 |
| 64 / 32 KiB | 8 | 509.5 | 60.470 ms | 8.88 | 85369 |
| 64 / 16 KiB | 8 | 436.8 | 62.541 ms | 9.42 | 82871 |
| 128 / 32 KiB, repeat control | 8 | 521.4 | 69.742 ms | 8.31 | 97552 |

Halving only the WAL segment reduced one-client write amplification by
21% and heap bytes requested by 39%. One-client write p99 increased
by 3.5–5.7 ms. At eight clients, the smaller WAL had lower throughput
and higher write amplification than both controls. Halving the index
log as well reduced throughput further at eight clients. The default
sizes remain 128 and 32 KiB.

An additional bracket tested a 96 KiB WAL with the 32 KiB index log.

| WAL / index log | Clients | Writes/s | Write p99 | Process write bytes / payload byte | Heap bytes requested / write |
| --- | ---: | ---: | ---: | ---: | ---: |
| 128 / 32 KiB, first control | 1 | 85.0 | 19.005 ms | 51.66 | 861919 |
| 96 / 32 KiB | 1 | 78.8 | 26.035 ms | 46.74 | 700590 |
| 128 / 32 KiB, repeat control | 1 | 90.6 | 18.823 ms | 51.78 | 853560 |
| 128 / 32 KiB, first control | 8 | 528.9 | 50.657 ms | 8.10 | 98171 |
| 96 / 32 KiB | 8 | 509.4 | 61.489 ms | 8.85 | 81326 |
| 128 / 32 KiB, repeat control | 8 | 415.1 | 86.600 ms | 8.70 | 93721 |

The midpoint reduced one-client heap bytes by 18–19% and write
amplification by about 10%. One-client p99 increased by about 7 ms.
At eight clients its throughput and p99 fell within the spread of the
controls, and process write amplification was higher than either
control. The 128 KiB default serves the mixed-concurrency workload.

#### Integrated recovery with forced WAL rollover

The integrated TemporalStore release `f2c5fb7a7` combined the ingestion
ledger, checkpoint and resource roots, bucket-dump storage and atomic
WAL rollover. With 8 KiB WAL segments, the writer produced five objects
under the shared WAL root. After it was killed, a fresh node recovered
the exact workload, resource and attachment bytes, and the Kafka
record and ledger. A retry of the committed offset was rejected.
Neither node left local files outside its process log. The same
integrated source passed all 30 selected unit regressions using the
release profile with package optimization disabled for the test build.

The same integrated binary then ran the paired 1 KiB workload against
data-Raft with default segment sizes restored. The benchmark verified
24 performance rounds and four allocation-instrumented rounds.

| Clients | Mode | Writes/s | Write p99 | Warm read p99 | Process write bytes / payload byte | Allocator calls / write | Heap bytes requested / write |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | MatrixObject shared | 92.5 | 16.721 ms | 0.142 ms | 51.87 | 3842.56 | 853487 |
| 1 | Data-Raft | 73.5 | 19.847 ms | 0.216 ms | 66.94 | 910.31 | 157813 |
| 8 | MatrixObject shared | 569.7 | 59.124 ms | 0.371 ms | 8.38 | 300.81 | 85595 |
| 8 | Data-Raft | 292.3 | 39.680 ms | 0.432 ms | 21.68 | 341.33 | 102212 |

At eight clients the integrated shared path delivered 95% more write
throughput, with 61% less process write amplification. Its write p99
was 19.4 ms higher. The separate allocation round recorded 12% fewer
allocator calls and 16% fewer requested heap bytes per write. At one
client write p99 was 3.1 ms lower, while heap bytes requested were
5.4× data-Raft.

The process counters from the same two shared-store allocation rounds show
where that cost landed. Each round completed 400 writes.

| Clients | Process group | Allocator calls / write | Heap bytes requested / write |
| ---: | --- | ---: | ---: |
| 1 | Three MatrixObject metadata nodes | 2212.87 | 595309 |
| 1 | TemporalStore datanode | 1545.86 | 228801 |
| 1 | Three MatrixObject chunk nodes | 83.84 | 29378 |
| 8 | Three MatrixObject metadata nodes | 139.42 | 32105 |
| 8 | TemporalStore datanode | 148.80 | 29532 |
| 8 | Three MatrixObject chunk nodes | 12.59 | 23958 |

The metadata nodes accounted for 70% of requested heap bytes in the
one-client round. The TemporalStore datanode accounted for another 27%.
These per-process counters give the allocation totals for the measured
rounds without attributing them to individual functions.
