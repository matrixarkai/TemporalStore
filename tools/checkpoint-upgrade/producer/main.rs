// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
const ROLE: &str = "producer";
const LIB_COMMIT: &str = "d771121eeebfc833873dc37a54bfbdcd268c660a";
include!("../common.rs");

fn publish_fixture_checkpoint(engine: &TemporalEngine) -> Result<temporalstore::BucketDumpManifest> {
    engine.create_bucket_dump_manifest(SHARD, Vec::<u32>::new())
        .map_err(|status| format!("dump failed: {status:?}").into())
}
