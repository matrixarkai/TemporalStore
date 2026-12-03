// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

/// Encode a verified immutable slab in an exclusively owned cache directory.
#[cfg(test)]
pub(super) fn encode(token: &str, shard: u64, slab: u64, offset: u64, length: u64) -> String {
    format!("slab-v1:{token}:{shard}:{slab}:{offset}:{length}")
}

pub(super) fn encode_verified(
    token: &str, size: u64, modified_ns: u128, shard: u64, slab: u64, offset: u64, length: u64,
) -> String {
    format!("slab-v2:{token}:{size}:{modified_ns}:{shard}:{slab}:{offset}:{length}")
}
