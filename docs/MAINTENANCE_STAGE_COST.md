# Maintenance Stage Cost

The scheduler probe reports completed-round latency distributions and cumulative
stage accounting. This document defines the measurement scope, not a performance
baseline. No latency or allocation figures are qualified for the integrated tree
until the commands below have been run against an identified release binary.

## Latency

```sh
cargo build --release --bin maintenance_scheduler_probe
maintenance_scheduler_probe seed-run <empty-dir> string <keys> <rounds> 0 1024 268435456
```

`rounds` is between 1 and 64. The output records shard size, routing range, memory
budget, scheduler interval, workload, and pressure gates. Keep the binary commit,
toolchain, host load, raw output, and environment settings with each result.

`SCHEDULER_COST.per_round` contains sample count, nearest-rank p50/p90, minimum,
maximum, mean, and total microseconds. In this probe's whole-round scheduler,
top-level stages and the five
`pressure_snapshot.*` phases are published in the same stats transaction as the
completed-round counter. One observed completion can therefore supply one sample.
Skipped stages supply no sample, rather than a zero. Multiple completions between
polls are reported as coalesced and are not invented as individual samples.
`unattributed_stage_executions` reports executions that could not be isolated.

Other dotted sub-phases, including `reclaim_page.*`, are updated independently of
round completion. They remain available as cumulative timing diagnostics but are
listed under `cumulative_only_subphases`, not assigned per-round percentiles.
Polling more frequently cannot make those updates atomic.

Run only this scheduler in the fixture. Tick-mode compaction publishes its timing
independently, and concurrent tick, explicit-cycle, or other scheduler producers are
outside this observer's attribution contract. This is not a default tick-mode server
benchmark.

The first round may build derived state. Separate cold results from steady-state
results explicitly; cumulative totals alone do not establish which phase dominates
ordinary rounds. Do not add a parent stage's time to its sub-phase breakdown.

## I/O

Set `TS_COST_SCHEDULER_IO=1` to emit process kernel accounting at stage boundaries.
Linux reads `/proc/self/io` for bytes and read/write syscall counts. Cancelled writes
remain separate. These are process-attributed counters, not device traffic.
Concurrent work and the probe's own reads are included.

Sampling adds syscalls and allocation to the measured path. Use separate probe-off
latency runs and probe-on attribution runs; do not treat their elapsed times as the
same measurement. Missing, duplicate, invalid, or decreasing counters are unmeasured.

## Allocation

```sh
cargo test -p temporalstore-rust --features alloc-probe --lib \
  what_each_maintenance_stage_allocates -- --ignored --nocapture --test-threads=1
```

This deliberately ignored diagnostic discards a cold round and prints eight rounds
at three shard sizes. Counters are process-global allocation calls and requested
bytes, not live heap, allocator rounding, peak memory, or RSS. A synchronous runtime
with no workers avoids one source of interference; unrelated test or background
threads must also be excluded for attribution.

Read values only when `allocations_were_counted` is true. An uninstrumented build
reports unavailable accounting, not measured zero allocation. Dotted sub-phase rows
carry timing only and do not sample the allocator. The diagnostic labels these rows
as not counted and excludes them from allocation totals.

## Lock Scope And Workload

`pressure_snapshot.queue_lock` measures that acquisition only. It does not measure
other locks, queue-lock hold time, writer stalls, or concurrent contention. A quiet
single-thread fixture cannot establish locking performance under write load.

Record productive work as well as elapsed time: keys visited, bytes processed,
durability operations, and accepted stage work. A stage omitted by a pressure gate
is not free, and results from different stage cadences are not interchangeable.
The probe exposes gate overrides, but changing them creates a different workload.
