# MatrixObject shared-store validation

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
