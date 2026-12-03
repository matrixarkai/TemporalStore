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
    use sha2::{Digest, Sha256};

    let ((mtime, mtime_ns), (ctime, ctime_ns)) = times;
    // MatrixCache wraps this key before handing it to Navy. Keep the encoded
    // identity bounded so the resulting device key fits the recovery inventory.
    let mut digest = Sha256::new();
    digest.update(b"slab-v3");
    digest.update((token.len() as u64).to_le_bytes());
    digest.update(token.as_bytes());
    for part in [size, device, inode, shard, slab, offset, length] {
        digest.update(part.to_le_bytes());
    }
    for part in [mtime, mtime_ns, ctime, ctime_ns] {
        digest.update(part.to_le_bytes());
    }
    format!("slab-v3:{:x}", digest.finalize())
}
