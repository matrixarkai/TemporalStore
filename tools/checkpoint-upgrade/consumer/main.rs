// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
const ROLE: &str = "consumer";
const LIB_COMMIT: &str = env!("UPGRADE_CONSUMER_COMMIT");
include!("../common.rs");

fn publish_fixture_checkpoint(engine: &TemporalEngine) -> Result<temporalstore::BucketDumpManifest> {
    // Complete the dump through the same lifecycle path as a live shard so WAL reclaim
    // can use the published frontier and the retired dirty-bucket claims.
    let report = engine.apply_storage_lifecycle(temporalstore::StorageLifecycleRequest {
        shard_id: SHARD,
        min_undumped_wal_records: 1,
        ..Default::default()
    });
    report.dump_manifest.ok_or_else(|| "consumer did not complete a durable dump".into())
}
