// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Lossless packing of bytes whose little-endian 16-bit words have a narrow exponent range.

use std::mem::MaybeUninit;

const ESCAPE: u8 = 15;
const SAMPLE_BYTES: usize = 512;

/// Pick a codebook from evenly distributed samples and compare it with Zstd on
/// those same bytes. An incorrect prediction affects size only, never decoding.
pub(super) fn sample_base(input: &[u8]) -> Option<(u8, usize)> {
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
    // Only the size matters. Limit the output to sizes the regular codec would keep.
    let mut regular = [0; 4 * SAMPLE_BYTES - 1];
    let regular_size = super::compress_payload_to_buffer(&sampled, &mut regular[..])?;
    (packed * 100 <= regular_size * 98).then(|| {
        let estimated = (input.len() as u64 * packed as u64).div_ceil(sampled.len() as u64);
        (base as u8, estimated as usize)
    })
}

pub(super) fn encode(input: &[u8], base: u8, out: &mut Vec<u8>) {
    assert_eq!(input.len() % 4, 0, "packed exponents require complete word pairs");
    let words = input.len() / 2;
    let start = out.len();
    // Reserve worst-case escapes up front so the planes are never shifted.
    out.reserve(words * 5 / 2);
    let (mantissas, rest) = out.spare_capacity_mut().split_at_mut(words);
    let (exponents, escapes) = rest.split_at_mut(words / 2);
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    let escaped = if input.len() % 32 == 0 && std::is_x86_feature_detected!("avx2") {
        unsafe { encode_avx2(input, base, mantissas, exponents, escapes) }
    } else {
        encode_scalar(input, base, mantissas, exponents, escapes)
    };
    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    let escaped = encode_scalar(input, base, mantissas, exponents, escapes);
    // Both encoders initialize the fixed planes and exactly this escape prefix.
    unsafe { out.set_len(start + words + words / 2 + escaped) };
}

fn encode_scalar(
    input: &[u8],
    base: u8,
    mantissas: &mut [MaybeUninit<u8>],
    exponents: &mut [MaybeUninit<u8>],
    escapes: &mut [MaybeUninit<u8>],
) -> usize {
    let mut escaped = 0;
    for ((pair, digits), exponent_codes) in input.chunks_exact(4)
        .zip(mantissas.chunks_exact_mut(2))
        .zip(exponents)
    {
        let mut packed = 0;
        for (i, (word, digit)) in pair.chunks_exact(2).zip(digits).enumerate() {
            let exponent = (word[0] >> 7) | (word[1] << 1);
            digit.write((word[0] & 127) | (word[1] & 128));
            let code = exponent.wrapping_sub(base);
            let nibble = if code < ESCAPE {
                code
            } else {
                escapes[escaped].write(exponent);
                escaped += 1;
                ESCAPE
            };
            packed |= nibble << (4 * i);
        }
        exponent_codes.write(packed);
    }
    escaped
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
    mantissas: &mut [std::mem::MaybeUninit<u8>],
    exponents: &mut [std::mem::MaybeUninit<u8>],
    escapes: &mut [std::mem::MaybeUninit<u8>],
) -> usize {
    let mut escape_count = 0;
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
            escapes[escape_count].write(((u16::from_le_bytes([bytes[i], bytes[i + 1]]) >> 7) & 255) as u8);
            escape_count += 1;
            escaped &= escaped - 1;
        }
    }
    escape_count
}

pub(super) fn decode(input: &[u8], len: usize, base: u8, out: &mut Vec<u8>) -> Option<()> {
    if len % 32 != 0 || base > 241 {
        return None;
    }
    let words = len / 2;
    let (mantissas, encoded) = input.split_at_checked(words)?;
    let (exponents, escapes) = encoded.split_at_checked(words / 2)?;
    if escapes.len() > words {
        return None;
    }
    let end = out.len().checked_add(len)?;
    out.reserve(len);
    decode_planes(mantissas, exponents, escapes, base, &mut out.spare_capacity_mut()[..len])?;
    // On success both decoders have written every byte of the requested suffix.
    unsafe { out.set_len(end) };
    Some(())
}

fn decode_planes(
    mantissas: &[u8],
    exponents: &[u8],
    escapes: &[u8],
    base: u8,
    out: &mut [MaybeUninit<u8>],
) -> Option<()> {
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    if std::is_x86_feature_detected!("avx2") {
        // The caller validated the plane lengths and output is a separate buffer.
        return unsafe { decode_avx2(mantissas, exponents, escapes, base, out) };
    }
    decode_scalar(mantissas, exponents, escapes, base, out)
}

fn decode_scalar(
    mantissas: &[u8],
    exponents: &[u8],
    mut escapes: &[u8],
    base: u8,
    out: &mut [MaybeUninit<u8>],
) -> Option<()> {
    for (i, (&mantissa, bytes)) in mantissas.iter().zip(out.chunks_exact_mut(2)).enumerate() {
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
        let [low, high] = word.to_le_bytes();
        bytes[0].write(low);
        bytes[1].write(high);
    }
    escapes.is_empty().then_some(())
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[target_feature(enable = "avx2")]
unsafe fn decode_avx2(
    mantissas: &[u8],
    exponents: &[u8],
    mut escapes: &[u8],
    base: u8,
    out: &mut [MaybeUninit<u8>],
) -> Option<()> {
    let nibble_mask = _mm_set1_epi8(15);
    let low_mask = _mm256_set1_epi16(127);
    let sign_mask = _mm256_set1_epi16(128);
    let base_lanes = _mm256_set1_epi16(i16::from(base));
    for ((mantissas, exponents), bytes) in mantissas
        .chunks_exact(16)
        .zip(exponents.chunks_exact(8))
        .zip(out.chunks_exact_mut(32))
    {
        // Each iteration reads 16 mantissa bytes and eight nibble bytes and
        // initializes exactly 32 bytes of output.
        let (digits, packed) = unsafe {
            (
                _mm_loadu_si128(mantissas.as_ptr().cast()),
                _mm_loadl_epi64(exponents.as_ptr().cast()),
            )
        };
        let codes = _mm_unpacklo_epi8(
            _mm_and_si128(packed, nibble_mask),
            _mm_and_si128(_mm_srli_epi16(packed, 4), nibble_mask),
        );
        let escaped_codes = _mm_cmpeq_epi8(codes, nibble_mask);
        let mut escaped = _mm_movemask_epi8(escaped_codes) as u32;
        let data = _mm256_cvtepu8_epi16(digits);
        let mantissas_and_signs = _mm256_or_si256(
            _mm256_and_si256(data, low_mask),
            _mm256_slli_epi16(_mm256_and_si256(data, sign_mask), 8),
        );
        let exponent = _mm256_add_epi16(_mm256_cvtepu8_epi16(codes), base_lanes);
        let words = _mm256_or_si256(mantissas_and_signs, _mm256_slli_epi16(exponent, 7));
        unsafe { _mm256_storeu_si256(bytes.as_mut_ptr().cast(), words) };
        while escaped != 0 {
            let lane = escaped.trailing_zeros() as usize;
            let (&value, remaining) = escapes.split_first()?;
            escapes = remaining;
            let start = lane * 2;
            let digit = mantissas[lane];
            let corrected = u16::from(digit & 127)
                | (u16::from(value) << 7)
                | (u16::from(digit & 128) << 8);
            let [low, high] = corrected.to_le_bytes();
            bytes[start].write(low);
            bytes[start + 1].write(high);
            escaped &= escaped - 1;
        }
    }
    escapes.is_empty().then_some(())
}

#[cfg(test)]
#[test]
fn preserves_all_word_patterns_and_rejects_truncation() {
    let input: Vec<u8> = (0..=u16::MAX).flat_map(u16::to_le_bytes).collect();
    for base in [0, 116, 241] {
        let mut packed = Vec::new();
        let mut decoded = Vec::new();
        encode(&input, base, &mut packed);
        assert_eq!(decode(&packed, input.len(), base, &mut decoded), Some(()));
        assert_eq!(decoded, input);
        let words = input.len() / 2;
        let mut scalar_packed = Vec::with_capacity(words * 5 / 2);
        let (mantissas, rest) = scalar_packed.spare_capacity_mut().split_at_mut(words);
        let (exponents, escapes) = rest.split_at_mut(words / 2);
        let escaped = encode_scalar(&input, base, mantissas, exponents, escapes);
        // The scalar encoder initialized the fixed planes and its escape prefix.
        unsafe { scalar_packed.set_len(words + words / 2 + escaped) };
        assert_eq!(scalar_packed, packed);
        let (mantissas, rest) = packed.split_at(words);
        let (exponents, escapes) = rest.split_at(words / 2);
        let mut scalar = Vec::with_capacity(input.len());
        assert_eq!(
            decode_scalar(mantissas, exponents, escapes, base, &mut scalar.spare_capacity_mut()[..input.len()]),
            Some(())
        );
        // The scalar decoder initialized exactly input.len() bytes on success.
        unsafe { scalar.set_len(input.len()) };
        assert_eq!(scalar, input);
        packed.pop();
        assert!(decode(&packed, input.len(), base, &mut decoded).is_none());
        assert_eq!(decoded, input);
    }
}
