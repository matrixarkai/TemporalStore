#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
#
# Regenerate the protobuf message and the Rust converters for a Raft group's registered rebalance
# peers file. Run from the repository root after changing the type named below.
set -eu
python3 tools/gen_proto_converters.py --repo . --prefix Rp \
  --roots RebalancePeers \
  --proto-marker rebalance-peer-file \
  --out-rust crates/temporalstore-rust/src/rebalance_peer_file_proto.rs
