// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Lossless packing of bytes whose little-endian 16-bit words have a narrow exponent range.

const ESCAPE: u8 = 15;
const SAMPLE_BYTES: usize = 512;

/// Pick a codebook from evenly distributed samples and compare it with Zstd on
/// those same bytes. An incorrect prediction affects size only, never decoding.
pub(super) fn sample_base(input: &[u8]) -> Option<u8> {
    if input.len() < 256 * 1024 || input.len() % 32 != 0 {
        return None;
    }
    let mut sampled = [0; 4 * SAMPLE_BYTES];
    let mut counts = [0usize; 256];
    for (index, range) in sampled.chunks_exact_mut(SAMPLE_BYTES).enumerate() {
        let start = (input.len() / 4 * index) & !1;
        range.copy_from_slice(&input[start..start + SAMPLE_BYTES]);
        for word in range.chunks_exact(2) {
            counts[(u16::from_le_bytes([word[0], word[1]]) >> 7 & 255) as usize] += 1;
        }
    }
    let mut window: usize = counts[..ESCAPE as usize].iter().sum();
    let (mut best, mut base) = (window, 0);
    for last in ESCAPE as usize..counts.len() {
        window += counts[last];
        window -= counts[last - ESCAPE as usize];
        if window > best {
            best = window;
            base = last + 1 - ESCAPE as usize;
        }
    }
    let words = sampled.len() / 2;
    let packed = words + words / 2 + words - best;
    if packed >= sampled.len() {
        return None;
    }
    let regular = super::compress_payload(&sampled)?;
    (packed * 100 <= regular.len() * 98).then_some(base as u8)
}

pub(super) fn encode(input: &[u8], base: u8, out: &mut Vec<u8>) {
    let words = input.len() / 2;
    let start = out.len();
    // Reserve worst-case escapes up front so the planes are never shifted.
    out.reserve(words * 5 / 2);
    out.resize(start + words + words / 2, 0);
    let (_, planes) = out.split_at_mut(start);
    let (mantissas, exponents) = planes.split_at_mut(words);
    let mut escapes = Vec::new();
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    if std::is_x86_feature_detected!("avx2") {
        // Input is visited in complete 32-byte groups. Both planes have room for
        // all their groups, and the slices borrow distinct buffers.
        unsafe { encode_avx2(input, base, mantissas, exponents, &mut escapes) };
        out.extend_from_slice(&escapes);
        return;
    }
    for (i, pair) in input.chunks_exact(2).enumerate() {
        let word = u16::from_le_bytes([pair[0], pair[1]]);
        let exponent = ((word >> 7) & 255) as u8;
        mantissas[i] = (word as u8 & 127) | ((word >> 8) as u8 & 128);
        let code = exponent.wrapping_sub(base);
        let nibble = if code < ESCAPE {
            code
        } else {
            escapes.push(exponent);
            ESCAPE
        };
        exponents[i / 2] |= nibble << (4 * (i % 2));
    }
    out.extend_from_slice(&escapes);
}

#[cfg(target_arch = "x86")]
use std::arch::x86::*;
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::*;

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[target_feature(enable = "avx2")]
unsafe fn encode_avx2(
    input: &[u8],
    base: u8,
    mantissas: &mut [u8],
    exponents: &mut [u8],
    escapes: &mut Vec<u8>,
) {
    let byte_mask = _mm256_set1_epi16(255);
    let low_mask = _mm256_set1_epi16(127);
    let sign_mask = _mm256_set1_epi16(128);
    let base_lanes = _mm256_set1_epi16(i16::from(base));
    let top = _mm256_set1_epi16(14);
    let escape_lanes = _mm256_set1_epi16(15);
    let weights = _mm_setr_epi8(1, 16, 1, 16, 1, 16, 1, 16, 1, 16, 1, 16, 1, 16, 1, 16);
    for (index, bytes) in input.chunks_exact(32).enumerate() {
        let words = unsafe { _mm256_loadu_si256(bytes.as_ptr().cast()) };
        let exp = _mm256_and_si256(_mm256_srli_epi16(words, 7), byte_mask);
        let delta = _mm256_sub_epi16(exp, base_lanes);
        let valid = _mm256_cmpeq_epi16(delta, _mm256_min_epu16(delta, top));
        let encoded = _mm256_blendv_epi8(escape_lanes, delta, valid);
        let data = _mm256_or_si256(
            _mm256_and_si256(words, low_mask),
            _mm256_and_si256(_mm256_srli_epi16(words, 8), sign_mask),
        );
        let low = _mm_packus_epi16(
            _mm256_castsi256_si128(data),
            _mm256_extracti128_si256(data, 1),
        );
        let codes = _mm_packus_epi16(
            _mm256_castsi256_si128(encoded),
            _mm256_extracti128_si256(encoded, 1),
        );
        let packed = _mm_packus_epi16(_mm_maddubs_epi16(codes, weights), _mm_setzero_si128());
        // Each complete input group has exactly 16 mantissas and eight packed exponents.
        unsafe {
            _mm_storeu_si128(mantissas[index * 16..].as_mut_ptr().cast(), low);
            _mm_storel_epi64(exponents[index * 8..].as_mut_ptr().cast(), packed);
        }
        let mut escaped = !(_mm256_movemask_epi8(valid) as u32) & 0x5555_5555;
        while escaped != 0 {
            let i = escaped.trailing_zeros() as usize;
            escapes.push(((u16::from_le_bytes([bytes[i], bytes[i + 1]]) >> 7) & 255) as u8);
            escaped &= escaped - 1;
        }
    }
}

pub(super) fn decode(input: &[u8], len: usize, base: u8, out: &mut Vec<u8>) -> Option<()> {
    if len % 32 != 0 || base > 241 {
        return None;
    }
    let words = len / 2;
    let (mantissas, encoded) = input.split_at_checked(words)?;
    let (exponents, mut escapes) = encoded.split_at_checked(words / 2)?;
    if escapes.len() > words {
        return None;
    }
    out.reserve(len);
    for (i, &mantissa) in mantissas.iter().enumerate() {
        let code = (exponents[i / 2] >> (4 * (i % 2))) & ESCAPE;
        let exponent = if code == ESCAPE {
            let (&value, remaining) = escapes.split_first()?;
            escapes = remaining;
            value
        } else {
            base + code
        };
        let word = u16::from(mantissa & 127)
            | (u16::from(exponent) << 7)
            | (u16::from(mantissa & 128) << 8);
        out.extend_from_slice(&word.to_le_bytes());
    }
    escapes.is_empty().then_some(())
}

#[cfg(test)]
#[test]
fn preserves_all_word_patterns_and_rejects_truncation() {
    let input: Vec<u8> = (0..=u16::MAX).flat_map(u16::to_le_bytes).collect();
    let mut packed = Vec::new();
    let mut decoded = Vec::new();
    encode(&input, 116, &mut packed);
    assert_eq!(decode(&packed, input.len(), 116, &mut decoded), Some(()));
    assert_eq!(decoded, input);
    packed.pop();
    assert!(decode(&packed, input.len(), 116, &mut Vec::new()).is_none());
}
