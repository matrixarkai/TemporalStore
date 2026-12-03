// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

/// Encode a verified immutable slab in an exclusively owned cache directory.
#[cfg(test)]
pub(super) fn encode(token: &str, shard: u64, slab: u64, offset: u64, length: u64) -> String {
    format!("slab-v1:{token}:{shard}:{slab}:{offset}:{length}")
}

pub(super) fn encode_verified(
    token: &str, size: u64, (device, inode): (u64, u64), times: crate::served_storage::Times,
    shard: u64, slab: u64, offset: u64, length: u64,
) -> String {
    let ((mtime, mtime_ns), (ctime, ctime_ns)) = times;
    format!("slab-v3:{token}:{size}:{device}:{inode}:{mtime}:{mtime_ns}:{ctime}:{ctime_ns}:{shard}:{slab}:{offset}:{length}")
}
