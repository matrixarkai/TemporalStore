#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
#
# Regenerate the protobuf messages and the Rust converters for the data server's online-shard
# bootstrap files. Run from the repository root after changing any of the types named below.
set -eu
python3 tools/gen_proto_converters.py --repo . --prefix Bf \
  --roots BootstrapAssignments,LoadShardRequest \
  --proto-marker bootstrap-files \
  --out-rust crates/temporalstore-rust/src/bootstrap_files_proto.rs \
  --path-map "crate::command_protocol_types=crate::types"
