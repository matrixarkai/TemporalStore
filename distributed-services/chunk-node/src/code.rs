// SPDX-License-Identifier: Apache-2.0
//! Reed-Solomon over GF(256): `k` data chunks and `m` parity chunks, any `k` of which give the
//! object back. The first `k` chunks are the object itself, cut in pieces.

/// x^8 + x^4 + x^3 + x^2 + 1.
fn multiply(a: u8, b: u8) -> u8 {
    let (mut a, mut b, mut out) = (u16::from(a), b, 0u16);
    while b != 0 {
        if b & 1 != 0 {
            out ^= a;
        }
        a <<= 1;
        if a & 0x100 != 0 {
            a ^= 0x11d;
        }
        b >>= 1;
    }
    out as u8
}

/// a^254, which is a's inverse for every a but 0.
fn inverse(a: u8) -> u8 {
    (0..253).fold(a, |power, _| multiply(power, a))
}

/// Row `index` of the code: identity rows for the data, Cauchy rows for the parity. Every `k` of
/// these rows are independent.
fn row(index: usize, k: usize) -> Vec<u8> {
    (0..k)
        .map(|j| if index < k { u8::from(index == j) } else { inverse(index as u8 ^ j as u8) })
        .collect()
}

fn combine(coefficients: &[u8], chunks: &[&[u8]], length: usize) -> Vec<u8> {
    let mut out = vec![0; length];
    for (&coefficient, chunk) in coefficients.iter().zip(chunks) {
        if coefficient == 0 {
            continue;
        }
        let table: Vec<u8> = (0..=255).map(|byte| multiply(coefficient, byte)).collect();
        for (out, &byte) in out.iter_mut().zip(chunk.iter()) {
            *out ^= table[usize::from(byte)];
        }
    }
    out
}

/// The `k + m` chunks of an object. Data chunks are padded with zeros to one length.
pub fn encode(object: &[u8], k: usize, m: usize) -> Vec<Vec<u8>> {
    let length = object.len().div_ceil(k);
    let mut chunks: Vec<Vec<u8>> = (0..k)
        .map(|i| {
            let mut chunk = object[(i * length).min(object.len())..((i + 1) * length).min(object.len())].to_vec();
            chunk.resize(length, 0);
            chunk
        })
        .collect();
    let data: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
    let parity: Vec<Vec<u8>> = (k..k + m).map(|i| combine(&row(i, k), &data, length)).collect();
    chunks.extend(parity);
    chunks
}

/// The object of `size` bytes, from any `k` of its chunks given with their indexes.
pub fn decode(found: &[(usize, Vec<u8>)], k: usize, size: usize) -> Option<Vec<u8>> {
    if found.len() < k {
        return None;
    }
    let length = size.div_ceil(k);
    let used = &found[..k];
    if used.iter().any(|(_, chunk)| chunk.len() != length) {
        return None;
    }
    // Gauss-Jordan: turn the chosen rows into the identity, doing the same to an identity.
    let mut left: Vec<Vec<u8>> = used.iter().map(|(index, _)| row(*index, k)).collect();
    let mut right: Vec<Vec<u8>> = (0..k).map(|i| row(i, k)).collect();
    for column in 0..k {
        let pivot = (column..k).find(|&r| left[r][column] != 0)?;
        left.swap(column, pivot);
        right.swap(column, pivot);
        let scale = inverse(left[column][column]);
        for value in left[column].iter_mut().chain(right[column].iter_mut()) {
            *value = multiply(*value, scale);
        }
        let (pivot_left, pivot_right) = (left[column].clone(), right[column].clone());
        for r in (0..k).filter(|&r| r != column) {
            let factor = left[r][column];
            for j in 0..k {
                left[r][j] ^= multiply(factor, pivot_left[j]);
                right[r][j] ^= multiply(factor, pivot_right[j]);
            }
        }
    }
    let chunks: Vec<&[u8]> = used.iter().map(|(_, chunk)| chunk.as_slice()).collect();
    let mut object: Vec<u8> = right.iter().flat_map(|row| combine(row, &chunks, length)).collect();
    object.truncate(size);
    Some(object)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn any_k_chunks_give_the_object_back() {
        for size in [0, 1, 7, 100, 4096] {
            let object: Vec<u8> = (0..size).map(|i| (i * 31 % 251) as u8).collect();
            let chunks = encode(&object, 3, 2);
            assert_eq!(chunks.len(), 5);
            for first in 0..5 {
                for second in first + 1..5 {
                    let left: Vec<(usize, Vec<u8>)> = (0..5)
                        .filter(|i| *i != first && *i != second)
                        .map(|i| (i, chunks[i].clone()))
                        .collect();
                    assert_eq!(decode(&left, 3, size).as_deref(), Some(object.as_slice()), "{size} {first} {second}");
                }
            }
            assert_eq!(decode(&[(0, chunks[0].clone()), (1, chunks[1].clone())], 3, size), None);
        }
    }
}
