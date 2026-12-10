// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! CRC32C (Castagnoli) for on-disk record integrity.
//!
//! The existing CRC32C implementation selects its supported hardware path at runtime.
//! Seeds are completed CRCs, so callers can checksum disjoint buffers without copying.

const CRC32C_POLYNOMIAL: u32 = 0x82f6_3b78;

#[path = "checksum_combine.rs"]
mod combine;
pub(crate) use combine::crc32c_combine;

/// CRC32C of `bytes`.
pub fn crc32c(bytes: &[u8]) -> u32 {
    crc32c_update(0, bytes)
}

/// Continue a CRC32C over `bytes`, starting from `seed` (0 for a fresh checksum).
pub fn crc32c_update(seed: u32, bytes: &[u8]) -> u32 {
    ::crc32c::crc32c_append(seed, bytes)
}

/// CRC32C rendered as 8 lowercase hex characters, for the text log framing.
pub fn crc32c_hex(bytes: &[u8]) -> String {
    format!("{:08x}", crc32c(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    // Independent scalar arithmetic checks the wire checksum, including nonzero seeds.
    fn portable(seed: u32, bytes: &[u8]) -> u32 {
        let mut crc = !seed;
        for byte in bytes {
            crc ^= u32::from(*byte);
            for _ in 0..8 {
                crc = (crc >> 1) ^ (CRC32C_POLYNOMIAL & (0u32.wrapping_sub(crc & 1)));
            }
        }
        !crc
    }

    #[test]
    fn the_accelerated_checksum_is_the_same_checksum() {
        let bytes: Vec<_> = (0..8192u32).map(|i| (i * 31 + i / 7) as u8).collect();
        for offset in 0..16 {
            for length in (0..=256).chain([511, 512, 1023, 1024, 4095, 4096]) {
                let data = &bytes[offset..offset + length];
                for seed in [0, 1, u32::MAX, 0x1234_5678] {
                    assert_eq!(crc32c_update(seed, data), portable(seed, data),
                        "offset={offset} length={length} seed={seed}");
                    for split in [0, length / 3, length] {
                        assert_eq!(crc32c_update(crc32c_update(seed, &data[..split]), &data[split..]),
                            portable(seed, data));
                    }
                }
            }
        }
    }

    #[test]
    fn the_portable_checksum_still_matches_the_published_vector() {
        assert_eq!(portable(0, b"123456789"), 0xe306_9283);
        assert_eq!(portable(0, b""), 0);
    }

    #[test]
    fn matches_published_castagnoli_check_vectors() {
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
        assert_eq!(crc32c(b""), 0);
        assert_eq!(crc32c(b"a"), 0xc1d0_4330);
        assert_eq!(crc32c(b"foo"), 0xcfc4_ae1d);
    }

    #[test]
    fn seeding_composes_like_one_pass_over_the_concatenation() {
        let whole = b"the quick brown fox jumps over the lazy dog";
        let (head, tail) = whole.split_at(11);
        assert_eq!(crc32c_update(crc32c(head), tail), crc32c(whole));
    }

    #[test]
    fn detects_a_value_preserving_single_bit_flip() {
        assert_ne!(crc32c(br#"{"sequence":42}"#), crc32c(br#"{"sequence":49}"#));
        let bytes: Vec<_> = (0..257u32).map(|i| (i * 31) as u8).collect();
        let original = crc32c(&bytes);
        for offset in 0..bytes.len() {
            for bit in 0..8 {
                let mut corrupt = bytes.clone();
                corrupt[offset] ^= 1 << bit;
                assert_ne!(crc32c(&corrupt), original);
            }
        }
    }

    #[test]
    fn hex_rendering_is_fixed_width() {
        assert_eq!(crc32c_hex(b""), "00000000");
        assert_eq!(crc32c_hex(b"123456789"), "e3069283");
    }

    #[test]
    #[ignore]
    fn what_the_checksum_instruction_is_worth() {
        let bytes: Vec<_> = (0..131072u32).map(|i| (i * 31 + i / 7) as u8).collect();
        let started = std::time::Instant::now();
        let mut seed = 0;
        for _ in 0..144 {
            seed = crc32c_update(seed, std::hint::black_box(&bytes));
        }
        std::hint::black_box(seed);
        println!("CRC32C bytes={} elapsed_ns={}", bytes.len() * 144, started.elapsed().as_nanos());
    }
}
