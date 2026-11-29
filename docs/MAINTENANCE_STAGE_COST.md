# What each maintenance stage costs

Measured on this tree, with the parameters recorded, so the next run is comparable to this
one. That last clause is the point of the document: figures for this loop have been taken
before and are not comparable to anything, because nothing recorded how they were taken.

## The result in one table

Whole-round p50 is 465 / 610 / 884 us at 100 / 1,000 / 4,000 keys. Per stage, p50 in
microseconds, 64 rounds per point, the stage I/O probe **off**:

| stage | k=100 | k=1,000 | k=4,000 | grows with the shard? |
|---|---|---|---|---|
| `pressure_snapshot` | 280 | 399 | 673 | yes, x2.4 |
| &nbsp;&nbsp;`pressure_snapshot.plan` | **237** | **356** | **627** | **yes, x2.6** |
| &nbsp;&nbsp;`pressure_snapshot.log_pressure` | 33 | 35 | 40 | no |
| &nbsp;&nbsp;`pressure_snapshot.cache` | 1 | 1 | 1 | no |
| &nbsp;&nbsp;`pressure_snapshot.resident_bytes` | 0 | 0 | 0 | no |
| &nbsp;&nbsp;`pressure_snapshot.queue_lock` | 0 | 0 | 0 | no |
| `reclaim_page` | 114 | 118 | 118 | no |
| &nbsp;&nbsp;`reclaim_page.store_gc` | 59 | 59 | 61 | no |
| &nbsp;&nbsp;`reclaim_page.live_set` | 21 | 22 | 22 | no |
| &nbsp;&nbsp;`reclaim_page.purge` | 10 | 10 | 9 | no |
| &nbsp;&nbsp;`reclaim_page.manifests` | 4 | 4 | 4 | no |
| &nbsp;&nbsp;`reclaim_page.dependency_plan` | 0 | 0 | 0 | no |
| `reap_metrics` | 32 | 53 | 70 | yes, x2.2 |
| `reclaim_index` | 9 | 9 | 9 | no |
| `expire` | 5 | 6 | 5 | no |
| `prepare` | 4 | 4 | 4 | no |
| `evict` | 3 | 3 | 3 | no |

**`storage_lifecycle_pressure_plan` is the round.** It is 85-93% of
`pressure_snapshot` and **51-71% of the whole median round**, and it is the only term that
grows materially with the shard. Everything the loop is named for -- expire, evict,
reclaim_index -- costs single-digit microseconds.

**The round is not lock-bound.** `pressure_snapshot.queue_lock` is 0 us at every shard
size: the only lock this stage takes is uncontended. Note what that does and does not say.
These runs are a quiet shard driven by one thread, which is a shape where contention cannot
appear at all; the figure rules out a lock that is slow to acquire even when nothing is
competing for it, and says nothing about hold times under concurrent write load. Measuring
that needs a different fixture.

## Three instrument traps, each of which points at the wrong stage

These are recorded because each one survived into a draft of this document before being
caught.

**1. By total time, the biggest stage is `prepare`. Its p50 is 4 us.**

At 4,000 keys `prepare` accumulates 108,539 us, 58% of all stage time, with a max of
107,311 us -- and a p50 of 4. The entire total is one cold first round that builds state
every later round reuses. Before this change the per-stage table held only `total_us` and
`max_us`, so the instrument could not distinguish a stage that is always expensive from one
that is expensive once. Work started from those numbers would have gone to a stage costing
4 us in every round but the first.

**2. The stage I/O probe costs 27-45% of the round it measures.**

`TS_COST_SCHEDULER_IO=1` reads `/proc/self/io` at every stage boundary, twelve times a
round, and each read is a syscall:

| keys | round p50, probe off | round p50, probe on | the probe |
|---|---|---|---|
| 100 | 465 | 675 | +210 (45%) |
| 1,000 | 610 | 831 | +221 (36%) |
| 4,000 | 884 | 1,125 | +241 (27%) |

It also lands unevenly: `prepare`'s p50 reads 18 us with the probe on and 4 us with it off,
so most of what the instrumented run attributed to that stage was the instrument. Quote the
probe-off column. Turn the probe on to attribute bytes and syscalls between stages, not to
measure how long a stage takes.

**3. A zero in the allocation column means "nothing counted" unless the flag says otherwise.**

The counting allocator is installed under `#[cfg(all(test, feature = "alloc-probe"))]`, so
no binary can carry it, and `counted_now()` answers `None` rather than zero in every build
without the feature. Each stage row therefore carries `allocations_were_counted` beside its
numbers, and the probe prints it: a table of zeros from a build that was not counting is
otherwise indistinguishable from a loop that allocates nothing. Per-stage allocation comes
from a test, not the probe -- see *Reproducing* below.

## Allocation per stage, and why it is a different answer

Allocation calls and requested bytes per round, 8 rounds after a discarded cold round, under
`--features alloc-probe`:

| stage | allocs/round, k=100 | k=1,000 | k=4,000 | bytes/round (k=1,000) |
|---|---|---|---|---|
| **`reclaim_page`** | **1,051** | **1,302** | **903** | **~370 KB** |
| `pressure_snapshot` | 157 | 157 | 157 | ~69 KB |
| `reap_metrics` | 35 | 35 | 35 | ~22 KB |
| `reclaim_index` | 27 | 20 | 20 | ~8 KB |
| `evict` | 10 | 10 | 10 | ~1.8 KB |
| `expire` | 10 | 10 | 10 | ~1.7 KB |
| `prepare` | 5 | 5 | 5 | ~4 KB |

**Latency and allocation point at different stages.** The round's time is in
`pressure_snapshot.plan`; the round's allocation is in `reclaim_page`, by roughly eight to one
over the next stage. `pressure_snapshot` allocates a flat 157 per round at every shard size
while its latency grows x2.4, so whatever makes it slow on a larger shard is not allocating to
do it -- which rules out the obvious first guess and says the cost is work over data already
resident.

`reclaim_page`'s allocation is also **not monotonic** in key count (1,051 then 1,302 then 903).
Its work is driven by slab and manifest state rather than by how many keys exist, so key count
is the wrong x-axis for it and these three points should not be read as a trend.

### These allocation figures are not yet stable -- read the ordering, not the numbers

Two runs of the same test, same parameters, eight rounds each, at 1,000 keys:

| stage, allocs/round | run 1 | run 2 |
|---|---|---|
| `reclaim_page` | 1,302 | 1,168 |
| `pressure_snapshot` | 157 | 243 |
| `reap_metrics` | 35 | 92 |
| `reclaim_index` | 20 | 82 |

The small stages move by up to +164% between runs. Eight rounds is too few, and the stages do
different amounts of work depending on whether a dump is due or a slab has gone stale, so a
round is not a fixed unit of work. What IS stable across every run is the ordering and its
magnitude: `reclaim_page` is always around a thousand allocations a round and always five to
eight times the next stage. Treat that as the finding and the absolute numbers as provisional;
raise the round count before quoting a figure as a baseline.

## Trap 4: a sub-phase row's allocation columns are structurally zero

The sub-phase rows -- `pressure_snapshot.plan`, `reclaim_page.store_gc` and the rest -- are
filed by `record_pressure_phases` and `record_gc_phase`, which carry **timing only**. They
never sample the allocator, so their allocation columns are zero in every run, whatever the
phase did.

This is the same failure as trap 3 wearing different clothes, and it survived into a draft of
this document: a reader seeing `pressure_snapshot.plan: 0 allocs` would conclude that the stage
consuming 51-71% of the round allocates nothing. The test therefore prints a `counted?` column
per row and marks those rows `NOT COUNTED (timing-only row)`, and its totals sum only the
counted rows. **Per-sub-phase allocation is not instrumented.** If it is wanted, the allocator
has to be sampled at the sub-phase boundaries too, the way `LoopSpans::close` does it for the
top-level stages.

## What this can and cannot be compared against

Three parties were wanted. They are in very different states, and saying so is more useful
than a table with two empty columns.

| | state |
|---|---|
| **This tree** | measured above, parameters recorded below |
| **The figures taken earlier** | whole-round p50 only, and **no recorded parameters** |
| **The older implementation** | not measurable here, and not comparable per round |

**The earlier figures.** Whole-round p50 228 / 358 / 553 / 717 us at 0 / 100 / 1k / 4k keys.
Nothing was recorded about how they were taken -- not `routing_end`, not `memory_bytes`, not
the round count, the build profile or the machine's load -- and no per-stage figure was
recorded at all, here or anywhere in `docs/`. So the comparison below is an observation, not
a delta, and the per-stage columns of this document have no "before" to sit beside. They are
the first.

| keys | earlier p50 | this tree | difference |
|---|---|---|---|
| 100 | 358 | 465 | +30% |
| 1,000 | 553 | 610 | +10% |
| 4,000 | 717 | 884 | +23% |

Two identical control runs of this tree gave 491 and 465 us at 100 keys, so run-to-run
variance here is around 5%, and the differences above are larger than that but not by much
on a loaded machine. **Do not read this as a regression.** Read it as the reason the
parameters are written down this time.

**The older implementation.** Its maintenance thread runs on a loop period orders of
magnitude shorter than this one's 30,000 ms, so per-round latency is not a comparable
quantity between the two at all: a round that runs a thousand times more often is a
different unit. Work per second, or cost per key swept, is the only axis on which the two
can be put side by side. That comparison is not in this document, and the figures above
should not be pressed into it.

## Reproducing

### Latency and syscalls per stage

```
cargo build --release --bin maintenance_scheduler_probe
maintenance_scheduler_probe seed-run <empty-dir> string <keys> <rounds> 0 1024 268435456
```

Parameters used for the tables above: `string`, `rounds=64`, `overwrite_every=0`,
`routing_end=1024`, `memory_bytes=268435456`, release profile, one shard. Add
`TS_COST_SCHEDULER_IO=1` for per-stage byte and syscall attribution, and read trap 2 first.

The probe prints `SCHEDULER_COST`, whose `per_round` object carries p50/p90/min/max/mean per
stage and for the whole round. Those percentiles are recovered by differencing the runtime's
cumulative stage counters once per round, which is exact -- the counters are exact and the
250 ms scheduler interval is 250 times this observer's 1 ms poll -- and costs the maintenance
loop nothing: no field, no allocation, no extra clock read. `rounds_coalesced` reports any
round the observer could not attribute on its own; it was 0 in every run here.

### Allocation per stage

```
cargo test -p temporalstore-rust --features alloc-probe --lib \
    what_each_maintenance_stage_allocates -- --ignored --nocapture
```

Ignored and feature-gated on purpose. The feature installs a counting global allocator, and
with it installed unconditionally a full single-threaded run turns 17 socket-bound tests red,
so it is never part of an ordinary `cargo test`. The test drives rounds synchronously on a
runtime with no worker threads, because the allocation counters are process-global and a
stage measured while another thread allocates is charged that thread's work. It discards the
first round for the reason trap 1 describes.
