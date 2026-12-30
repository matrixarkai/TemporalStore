# TemporalStore Rust

Rust-native TemporalStore library surfaces for the storage engine, client/proxy
contracts, context pipeline, ingestion, and production Raft readiness.

This crate is designed as an open-source Rust implementation path. It is not a
legacy wire-compatible clone: brpc and Thrift are intentionally out of scope.
The production migration contract is Rust APIs plus HTTP/JSON, RESP, tonic/gRPC,
and executable shared conformance test cases.

## Raft Library Contract

TemporalStore consumes the pinned MatrixRaft library through the default
`temporal-raft-engine` feature. The public production Raft path is the
TemporalRaft/raft-rs process path for both data-node and metaserver runtimes.
Local in-process Raft models remain available only as test fixtures and cannot
satisfy production readiness.

Important entry points:

- `distributed_raft_readiness()`
- `validate_raft_deployment_mode(RaftDeploymentMode::ProductionDistributed)`
- `require_production_raft_ready()`
- `matrixraft_parity_report_from_current_readiness()`
- `ProductionRaftRuntimeOptions`
- `ProductionRaftRuntime`
- `ProductionMetaRaftRuntime`
- `TemporalRaftDataNodeProcessRolloutReport`
- `TemporalRaftMetaProcessRolloutReport`
- `MetaOwnedDataRaftMembershipReport`

The no-argument readiness API fails closed unless process rollout evidence is
provided by harnesses. Production evidence must come from spawned data-node and
metaserver processes with independent WAL and snapshot directories, observed
read-index responses, restart recovery, per-node log-store inspection,
membership changes, failover, follower lag, and secondary-read checks.

## What Readiness Means

`production_ready` is an evidence-backed claim, not a feature-name claim. A
passing report must prove:

- process-path validation for data-node and metaserver Raft;
- durable WAL/log-store state and restart recovery;
- storage apply fences for applied Raft index plus storage mutations;
- snapshot build/install/restart behavior;
- read-index and lease-read safety;
- lagging follower read rejection and stale follower write rejection;
- learner catch-up, promotion, leader transfer, and voter removal;
- per-peer progress, WAL first/last index, snapshot state, and admin metrics.

If those fields are missing, readiness reports should keep the service blocked
with concrete missing evidence rather than claiming conformance from local fixtures.

## Quick Validation

From the repository root:

```bash
cargo fmt --all -- --check
cargo check -p temporalstore-rust --lib --bins
cargo test -p temporalstore-rust matrixraft_admin_reports_witness_auto_promote_and_pending_joint_consensus --lib -- --test-threads=1
python3 tools/run_temporalstore_unified_tests.py --validate-only
python3 tools/validate_rust_product_test_guard.py
python3 tools/validate_no_duplicate_tests.py
```

## Storage Tuning Conformance

Rust exposes the same public production tuning surface used by benchmark and
deployment profiles. `StorageTuningConfig::from_env()` reads:

- `TS_CONTEXT_BLOCK_TARGET_BYTES`: target bytes for packed context timestamp blocks. `TS_CONTEXT_PAGE_TARGET_BYTES` is the previous name and is still read when this one is unset.
- `TS_BLOCK_SLAB_TARGET_BYTES`: target local block segment size before rolling.
  **Capped at 4294967296 (4 GiB).** A block address carries its slab id and its
  offset inside that slab as the two halves of one 64-bit word, so an offset has
  32 bits. A configuration whose effective target exceeds the cap is refused at
  load and the engine does not start; it is never clamped, because a clamped
  target would show up later as a read resolving to the wrong block.
- `TS_STREAM_MAX_BLOB_SIZE`: stream blob cap; the block store rolls at the lower
  of this value and `TS_BLOCK_SLAB_TARGET_BYTES`. The effective target is the
  LARGER of the two (a slab must hold the largest blob it stores), so this knob
  is subject to the same 4 GiB ceiling.
- `TS_COMPACTION_WATERMARK_BYTES`: compaction scheduling watermark.
- `TS_COLD_SCAN_NO_CACHE_FILL`: default cold-scan behavior for lifecycle work.

The block store consumes the segment/blob knobs directly for append rolling, and
context packed blocks consume `TS_CONTEXT_BLOCK_TARGET_BYTES`. The remaining knobs
are part of the shared lifecycle/cold-scan config surface so and Rust
benchmarks can run with the same named production profile.

launchers consume the same names through `tools/temporalstore_runtime_env.sh`.
The storage-facing subset maps into existing gflags:
`TS_STREAM_MAX_BLOB_SIZE -> --stream_max_blob_size`, and the
`TEMPORALSTORE_STREAM_MAX_BLOB_SIZE` override still works for compatibility.

`TS_STORAGE_ZONE_SIZE` is retired and is deliberately absent from both lists above. The engine
names it in no source file, the field it fed is gone, and the shipped config no longer declares it;
`TEMPORALSTORE_STORAGE_ZONE_SIZE` survives only in the monitoring UI, which reads it to display a
number rather than to configure anything. Offering a knob that is read by nothing is the one thing
this section must not do.

Keep the and Rust surfaces synchronized with:

```bash
python3 tools/validate_storage_tuning_conformance.py
```

For process-path Raft evidence, use the harnesses:

```bash
cargo run -p temporalstore-rust --bin distributed_raft_harness -- --root /tmp/temporalstore-raft/data
cargo run -p temporalstore-rust --bin metaserver_raft_harness -- --root /tmp/temporalstore-raft/meta
cargo run -p temporalstore-rust --bin raft_secondary_replication_harness -- --root /tmp/temporalstore-raft/secondary
```

## Documentation

- `docs/distributed_raft_readiness.md`

Keep benchmark and production-readiness documents strict: deterministic
engineering evidence, live-reader evidence, and paper-comparable evidence are
different labels and should not be collapsed into one claim.

### Slab recovery and upgrades

The engine opens the normal shard index logs before opening the slabs. Each
shard records its owned descriptors in Index metadata. A single shard also
records the shared physical bindings, quarantine history, allocation limits,
unowned descriptors and pending changes. This keeps a multi-shard rename or
rollback in one durable record. The first publication selects an owner or
an existing shard, falling back to shard zero when neither is available.
Startup looks through the shard logs for that metadata. Later metadata
updates carry the physical snapshot forward, increasing their size.

Recovery rolls back pending changes and verifies committed names against
their hard-link anchors. Keep the block and index directories together,
including the anchors. Use BlockStore::with_index_dir for an engine with
separate directories. A standalone BlockStore keeps indexlogs under its root.

**Upgrade is one-way.** Back up the stopped store before upgrading. Recovery
imports the old slab_manifest.pb or the committed prefix of the rotating slab
journal and retires the old files and marker after the Index record is
durable. After interruption the Index record wins over leftover files.
For downgrade, restore the complete backup into a separate directory.
