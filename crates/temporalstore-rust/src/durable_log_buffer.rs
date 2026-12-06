// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::collections::VecDeque;

struct Chunk {
    begin: usize,
    bytes: Vec<u8>,
}

/// Framed records stay in their original allocations until their prefix is consumed.
#[derive(Default)]
pub(super) struct PendingBytes {
    chunks: VecDeque<Chunk>,
    begin: usize,
    end: usize,
}

impl PendingBytes {
    pub(super) fn len(&self) -> usize { self.end - self.begin }
    pub(super) fn is_empty(&self) -> bool { self.begin == self.end }

    pub(super) fn start_record(&mut self, capacity: usize) {
        self.chunks.push_back(Chunk { begin: self.end, bytes: Vec::with_capacity(capacity) });
    }

    pub(super) fn extend_from_slice(&mut self, bytes: &[u8]) {
        let chunk = self.chunks.back_mut().expect("framing starts a record before writing bytes");
        chunk.bytes.extend_from_slice(bytes);
        self.end = self.end.checked_add(bytes.len()).expect("buffer byte coordinate overflow");
    }

    pub(super) fn append_zeros(&mut self, count: usize) {
        let chunk = self.chunks.back_mut().expect("padding belongs to a framed record");
        chunk.bytes.resize(chunk.bytes.len() + count, 0);
        self.end = self.end.checked_add(count).expect("buffer byte coordinate overflow");
    }

    pub(super) fn copy_into(&self, offset: usize, output: &mut [u8]) -> bool {
        if !offset.checked_add(output.len()).is_some_and(|end| end <= self.len()) {
            return false;
        }
        if output.is_empty() { return true; }
        let mut at = self.begin + offset;
        let Some(mut index) = self.chunks.partition_point(|chunk| chunk.begin <= at).checked_sub(1) else {
            return false;
        };
        let mut copied = 0;
        while copied < output.len() {
            let Some(chunk) = self.chunks.get(index) else { return false };
            let within = at - chunk.begin;
            let Some(remaining) = chunk.bytes.get(within..) else { return false };
            let take = remaining.len().min(output.len() - copied);
            if take == 0 { return false; }
            output[copied..copied + take].copy_from_slice(&remaining[..take]);
            copied += take;
            at += take;
            index += 1;
        }
        true
    }

    pub(super) fn copy_range(&self, offset: usize, length: usize) -> Option<Vec<u8>> {
        if !offset.checked_add(length).is_some_and(|end| end <= self.len()) { return None; }
        let mut bytes = vec![0; length];
        self.copy_into(offset, &mut bytes).then_some(bytes)
    }

    pub(super) fn consume(&mut self, count: usize) {
        assert!(count <= self.len(), "a completed prefix cannot exceed queued bytes");
        self.begin += count;
        while self.chunks.front().is_some_and(|chunk| chunk.begin + chunk.bytes.len() <= self.begin) {
            self.chunks.pop_front();
        }
        if self.is_empty() {
            assert!(self.chunks.is_empty());
            self.begin = 0;
            self.end = 0;
        }
    }

    #[cfg(test)]
    pub(super) fn byte_mut(&mut self, offset: usize) -> Option<&mut u8> {
        if offset >= self.len() { return None; }
        let at = self.begin + offset;
        let index = self.chunks.partition_point(|chunk| chunk.begin <= at).checked_sub(1)?;
        let chunk = self.chunks.get_mut(index)?;
        chunk.bytes.get_mut(at - chunk.begin)
    }

    #[cfg(test)]
    pub(super) fn allocations(&self) -> Vec<(usize, usize, usize)> {
        self.chunks.iter().map(|chunk| (chunk.bytes.as_ptr() as usize, chunk.bytes.len(), chunk.bytes.capacity())).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_ranges_and_partial_consumption_match_the_exact_byte_queue() {
        let mut buffer = PendingBytes::default();
        let mut expected = Vec::new();
        for i in 0..256usize {
            let length = 1 + i % 37;
            buffer.start_record(length + 3);
            let bytes = (0..length).map(|j| (i + j) as u8).collect::<Vec<_>>();
            buffer.extend_from_slice(&bytes);
            buffer.append_zeros(3);
            expected.extend_from_slice(&bytes);
            expected.extend_from_slice(&[0, 0, 0]);
            for offset in [0, expected.len() / 2, expected.len()] {
                let length = (expected.len() - offset).min(13);
                assert_eq!(buffer.copy_range(offset, length).unwrap(), expected[offset..offset + length]);
            }
            if i % 3 == 0 {
                let take = expected.len().min(11);
                buffer.consume(take);
                expected.drain(..take);
            }
            assert_eq!(buffer.len(), expected.len());
            assert_eq!(buffer.copy_range(0, buffer.len()).unwrap(), expected);
            assert!(buffer.copy_range(buffer.len(), 1).is_none());
            assert!(buffer.copy_range(usize::MAX, 1).is_none());
        }
        let middle = expected.len() / 2;
        *buffer.byte_mut(middle).unwrap() ^= 1;
        expected[middle] ^= 1;
        assert_eq!(buffer.copy_range(0, buffer.len()).unwrap(), expected);
        buffer.consume(buffer.len());
        assert!(buffer.is_empty());
        assert!(buffer.allocations().is_empty());
        buffer.start_record(3);
        buffer.extend_from_slice(b"new");
        assert_eq!(buffer.copy_range(0, 3).unwrap(), b"new");
    }

    #[test]
    fn consuming_a_prefix_keeps_all_later_payload_allocations_unchanged() {
        let mut buffer = PendingBytes::default();
        for value in 1..=3u8 {
            buffer.start_record(1 << 20);
            buffer.extend_from_slice(&vec![value; 1 << 20]);
        }
        let original = buffer.allocations();
        assert_eq!(original.len(), 3);
        buffer.consume(17);
        assert_eq!(buffer.allocations(), original, "partial trim moved a payload");
        buffer.consume((1 << 20) - 17);
        assert_eq!(buffer.allocations(), original[1..], "prefix removal moved a later payload");
        let mut probe = [0; 9];
        assert!(buffer.copy_into((1 << 20) - 4, &mut probe));
        assert_eq!(probe, [2, 2, 2, 2, 3, 3, 3, 3, 3]);
        buffer.consume(1 << 20);
        assert_eq!(buffer.allocations(), original[2..]);
        buffer.consume(1 << 20);
        assert!(buffer.is_empty());
    }
}
