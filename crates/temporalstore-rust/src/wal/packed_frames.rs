// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::io::{self, BufRead, Read, Seek, SeekFrom};

use crate::served_storage::StorageFile;

use super::{
    block_of, decode_block_footer, encode_partial_block_footer, WAL_BLOCK_BYTES,
    WAL_BLOCK_FOOTER_BYTES,
};

#[path = "point_layouts.rs"]
mod layouts;
pub(super) use layouts::Cache as LayoutCache;

// The transport wraps an unchanged integrity-framed record. Its authenticated first-chunk
// length makes the layout independent of a piece's header, including after prefix reclaim.
pub(super) const MAGIC: u8 = 0xB4;
pub(super) const HEADER_BYTES: usize = 1 + 8 + 4 + 4;
const DATA_BYTES: usize = (WAL_BLOCK_BYTES - WAL_BLOCK_FOOTER_BYTES) as usize;
const MAX_VECTORED_FOOTERS: usize = 256;
const MAX_BORROWED_FRAME_PARTS: usize = 65;
const VECTORED_MIN_BYTES: usize = 8 * 1024 * 1024;
const PACKED_VALUES_VECTORED_MIN_BYTES: usize = 4 * 1024 * 1024;

#[cfg(test)]
thread_local! {
    pub(super) static VECTORED_WRITES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Clone, Copy)]
pub(super) struct WriteLayout {
    offset: u64,
    header_len: u64,
    first: usize,
    logical_len: usize,
}

impl WriteLayout {
    pub(super) fn new(offset: u64, header_len: u64, logical_len: usize) -> Self {
        let block_offset = ((offset - header_len) % WAL_BLOCK_BYTES) as usize;
        let first = DATA_BYTES - block_offset - HEADER_BYTES;
        debug_assert!(first > 0 && first < logical_len);
        Self { offset, header_len, first, logical_len }
    }

    fn footer_count(self) -> usize {
        (self.logical_len - self.first).div_ceil(DATA_BYTES)
    }

    pub(super) fn physical_len(self) -> usize {
        HEADER_BYTES + self.logical_len + self.footer_count() * WAL_BLOCK_FOOTER_BYTES as usize
    }

    pub(super) fn supports_vectored(self, packed_values: bool) -> bool {
        // Packed values reduce an 8 MiB inline batch to about 6 MiB. Use the
        // encoded buffer directly instead of moving its payload around the footers.
        let min_bytes = if packed_values {
            PACKED_VALUES_VECTORED_MIN_BYTES
        } else {
            VECTORED_MIN_BYTES
        };
        // Linux supports 1024 iovecs. A frame can cross one boundary per footer.
        cfg!(target_os = "linux")
            && self.logical_len >= min_bytes
            && self.footer_count() <= MAX_VECTORED_FOOTERS
    }

    fn header(self) -> [u8; HEADER_BYTES] {
        let mut header = [0; HEADER_BYTES];
        header[0] = MAGIC;
        header[1..9].copy_from_slice(&(self.logical_len as u64).to_le_bytes());
        header[9..13].copy_from_slice(&(self.first as u32).to_le_bytes());
        let crc = crate::checksum::crc32c(&header[..13]);
        header[13..].copy_from_slice(&crc.to_le_bytes());
        header
    }

    pub(super) fn write_vectored(
        self,
        file: &mut impl io::Write,
        frame: &[u8],
        sequence: u64,
    ) -> io::Result<()> {
        self.write_parts(file, std::iter::once(frame), sequence)
    }

    #[inline(never)]
    pub(super) fn write_parts<'a>(
        self,
        file: &mut impl io::Write,
        parts: impl Iterator<Item = &'a [u8]>,
        sequence: u64,
    ) -> io::Result<()> {
        use io::{ErrorKind, IoSlice};
        let header = self.header();
        let mut footers = [[0; WAL_BLOCK_FOOTER_BYTES as usize]; MAX_VECTORED_FOOTERS];
        let mut physical = HEADER_BYTES + self.first;
        let mut remaining = self.logical_len - self.first;
        for footer in &mut footers[..self.footer_count()] {
            *footer = encode_partial_block_footer(
                block_of(self.offset + physical as u64 - self.header_len),
                physical as u64,
                remaining as u32,
                sequence.saturating_sub(1),
            );
            let chunk_len = remaining.min(DATA_BYTES);
            physical += footer.len() + chunk_len;
            remaining -= chunk_len;
        }
        debug_assert_eq!(physical, self.physical_len());
        let mut slices = [IoSlice::new(&[]); 1 + 2 * MAX_VECTORED_FOOTERS + MAX_BORROWED_FRAME_PARTS];
        slices[0] = IoSlice::new(&header);
        let capacity = slices.len();
        let mut slots = slices[1..].iter_mut();
        let mut parts = parts.filter(|part| !part.is_empty());
        let mut part = &[][..];
        remaining = self.logical_len;
        let mut chunk_len = self.first;
        for block in 0..=self.footer_count() {
            if block > 0 {
                let slot = slots
                    .next()
                    .ok_or_else(|| invalid("too many vectored WAL frame parts"))?;
                *slot = IoSlice::new(&footers[block - 1]);
            }
            remaining -= chunk_len;
            while chunk_len > 0 {
                if part.is_empty() {
                    part = parts.next().ok_or_else(|| invalid("short vectored WAL frame"))?;
                }
                let split = part.len().min(chunk_len);
                let (ready, rest) = part.split_at(split);
                let slot = slots
                    .next()
                    .ok_or_else(|| invalid("too many vectored WAL frame parts"))?;
                *slot = IoSlice::new(ready);
                part = rest;
                chunk_len -= split;
            }
            chunk_len = remaining.min(DATA_BYTES);
        }
        if !part.is_empty() || parts.next().is_some() {
            return Err(invalid("vectored WAL frame contains trailing bytes"));
        }
        let count = capacity - slots.len();
        let mut pending = &mut slices[..count];
        while !pending.is_empty() {
            match file.write_vectored(pending) {
                Ok(0) => return Err(ErrorKind::WriteZero.into()),
                Ok(count) => IoSlice::advance_slices(&mut pending, count),
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        #[cfg(test)]
        VECTORED_WRITES.with(|count| count.set(count.get() + 1));
        Ok(())
    }
}

pub(super) struct ReadRecord {
    pub bytes: Vec<u8>,
    pub physical_bytes: u64,
}

pub(super) struct OwnedProjection {
    logical: bytes::Bytes,
    transport: Option<ProjectionTransport>,
}

struct ProjectionTransport {
    header: [u8; HEADER_BYTES],
    first: usize,
    footers: Vec<[u8; WAL_BLOCK_FOOTER_BYTES as usize]>,
    physical_length: usize,
}

impl OwnedProjection {
    pub(super) fn logical(&self) -> bytes::Bytes {
        self.logical.clone()
    }

    // Atomic validation still compares the exact physical carrier, not only its body.
    pub(super) fn original_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        let Some(transport) = &self.transport else {
            return std::borrow::Cow::Borrowed(&self.logical);
        };
        let mut original = Vec::with_capacity(transport.physical_length);
        original.extend_from_slice(&transport.header);
        let mut at = 0;
        let mut chunk = transport.first;
        for footer in &transport.footers {
            original.extend_from_slice(&self.logical[at..at + chunk]);
            original.extend_from_slice(footer);
            at += chunk;
            chunk = DATA_BYTES.min(self.logical.len() - at);
        }
        original.extend_from_slice(&self.logical[at..]);
        debug_assert_eq!(original.len(), transport.physical_length);
        std::borrow::Cow::Owned(original)
    }
}

/// Consume a complete physical frame and reuse its allocation for the integrity frame.
/// Only transport headers/footers are retained separately; no payload cache is created.
pub(super) fn project_owned(mut raw: Vec<u8>) -> io::Result<OwnedProjection> {
    if raw.first() != Some(&MAGIC) {
        return Ok(OwnedProjection { logical: bytes::Bytes::from(raw), transport: None });
    }
    let header: [u8; HEADER_BYTES] = raw.get(..HEADER_BYTES)
        .ok_or_else(|| invalid("packed WAL frame header is incomplete"))?
        .try_into().unwrap();
    let (length, first) = decode_header(&header)?;
    let length = usize::try_from(length)
        .map_err(|_| invalid("packed WAL frame length is not representable"))?;
    let physical_length = raw.len();
    let mut footers = Vec::new();
    let mut physical = HEADER_BYTES;
    let mut logical = 0;
    let mut chunk = first;
    loop {
        let end = physical.checked_add(chunk)
            .filter(|end| *end <= raw.len())
            .ok_or_else(|| invalid("packed WAL frame payload is incomplete"))?;
        raw.copy_within(physical..end, logical);
        physical = end;
        logical += chunk;
        let remaining = length - logical;
        if remaining == 0 {
            if physical != raw.len() {
                return Err(invalid("packed WAL frame contains trailing bytes"));
            }
            raw.truncate(length);
            return Ok(OwnedProjection {
                logical: bytes::Bytes::from(raw),
                transport: Some(ProjectionTransport { header, first, footers, physical_length }),
            });
        }
        let end = physical.checked_add(WAL_BLOCK_FOOTER_BYTES as usize)
            .filter(|end| *end <= raw.len())
            .ok_or_else(|| invalid("packed WAL frame footer is incomplete"))?;
        let footer: [u8; WAL_BLOCK_FOOTER_BYTES as usize] =
            raw[physical..end].try_into().unwrap();
        validate_footer(&footer, remaining as u64, physical as u64)?;
        footers.push(footer);
        physical = end;
        chunk = DATA_BYTES.min(remaining);
    }
}

pub(super) fn pack_in_place(
    frame: &mut Vec<u8>,
    offset: u64,
    header_len: u64,
    sequence: u64,
) {
    pack_with_footer(frame, offset, header_len, sequence, encode_partial_block_footer);
}

fn pack_with_footer(
    frame: &mut Vec<u8>,
    offset: u64,
    header_len: u64,
    sequence: u64,
    encode_footer: impl Fn(u64, u64, u32, u64) -> [u8; WAL_BLOCK_FOOTER_BYTES as usize],
) {
    let logical_len = frame.len();
    let layout = WriteLayout::new(offset, header_len, logical_len);
    let first = layout.first;
    let footer_bytes = WAL_BLOCK_FOOTER_BYTES as usize;
    let continuation_blocks = layout.footer_count();
    let packed_len = layout.physical_len();
    // Walk backwards so moving each chunk cannot overwrite bytes still to be moved.
    if frame.capacity() < packed_len {
        frame.reserve_exact(packed_len - logical_len);
    }
    frame.resize(packed_len, 0);
    for block in (0..continuation_blocks).rev() {
        let source = first + block * DATA_BYTES;
        let length = DATA_BYTES.min(logical_len - source);
        let footer = HEADER_BYTES + source + block * footer_bytes;
        let destination = footer + footer_bytes;
        frame.copy_within(source..source + length, destination);
        let footer_at = offset + footer as u64;
        frame[footer..destination].copy_from_slice(&encode_footer(
            block_of(footer_at - header_len),
            footer as u64,
            (logical_len - source) as u32,
            sequence.saturating_sub(1),
        ));
    }
    frame.copy_within(0..first, HEADER_BYTES);
    frame[..HEADER_BYTES].copy_from_slice(&layout.header());
}

#[cfg(test)]
pub(super) fn pack(frame: &[u8], offset: u64, header_len: u64, sequence: u64) -> Vec<u8> {
    let mut frame = frame.to_vec();
    pack_in_place(&mut frame, offset, header_len, sequence);
    frame
}

#[cfg(test)]
fn pack_reference(
    frame: &[u8],
    offset: u64,
    header_len: u64,
    sequence: u64,
    encode_footer: impl Fn(u64, u64, u32, u64) -> [u8; WAL_BLOCK_FOOTER_BYTES as usize],
) -> Vec<u8> {
    let block_offset = ((offset - header_len) % WAL_BLOCK_BYTES) as usize;
    let first = DATA_BYTES - block_offset - HEADER_BYTES;
    debug_assert!(first > 0 && first < frame.len());
    let slots = (frame.len() + HEADER_BYTES) / DATA_BYTES + 1;
    let mut out =
        Vec::with_capacity(frame.len() + HEADER_BYTES + slots * WAL_BLOCK_FOOTER_BYTES as usize);
    out.push(MAGIC);
    out.extend_from_slice(&(frame.len() as u64).to_le_bytes());
    out.extend_from_slice(&(first as u32).to_le_bytes());
    let crc = crate::checksum::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    let mut used = 0;
    let mut chunk = first;
    loop {
        out.extend_from_slice(&frame[used..used + chunk]);
        used += chunk;
        if used == frame.len() {
            return out;
        }
        let footer_at = offset + out.len() as u64;
        out.extend_from_slice(&encode_footer(
            block_of(footer_at - header_len),
            out.len() as u64,
            (frame.len() - used) as u32,
            sequence.saturating_sub(1),
        ));
        chunk = DATA_BYTES.min(frame.len() - used);
    }
}

#[cfg(test)]
#[test]
fn packed_values_can_use_the_vectored_writer_below_the_standard_threshold() {
    let start = 32;
    let below = WriteLayout::new(start, start, PACKED_VALUES_VECTORED_MIN_BYTES - 1);
    let packed = WriteLayout::new(start, start, PACKED_VALUES_VECTORED_MIN_BYTES);
    let standard = WriteLayout::new(start, start, VECTORED_MIN_BYTES);
    assert!(!below.supports_vectored(true));
    assert!(!packed.supports_vectored(false));
    assert_eq!(packed.supports_vectored(true), cfg!(target_os = "linux"));
    assert_eq!(standard.supports_vectored(false), cfg!(target_os = "linux"));
}

#[cfg(test)]
#[test]
fn vectored_pack_replays_after_interrupted_and_partial_writes() {
    struct PartialWriter {
        bytes: Vec<u8>,
        interrupt: bool,
    }
    impl io::Write for PartialWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if std::mem::take(&mut self.interrupt) {
                return Err(io::ErrorKind::Interrupted.into());
            }
            let written = bytes.len().min(8191);
            self.bytes.extend_from_slice(&bytes[..written]);
            Ok(written)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let frame: Vec<u8> = (0..(DATA_BYTES * 3)).map(|index| (index % 251) as u8).collect();
    let offset = (32 + DATA_BYTES - HEADER_BYTES - 1) as u64;
    let layout = WriteLayout::new(offset, 32, frame.len());
    for multipart in [false, true] {
        let mut writer = PartialWriter {
            bytes: Vec::new(),
            interrupt: true,
        };
        if multipart {
            layout
                .write_parts(&mut writer, frame.chunks(24_577), 19)
                .unwrap();
        } else {
            layout.write_vectored(&mut writer, &frame, 19).unwrap();
        }
        let mut reader = io::Cursor::new(writer.bytes.as_slice());
        let record = read_inner(&mut reader, false).unwrap().unwrap();
        assert_eq!(record.bytes, frame);
        assert_eq!(record.physical_bytes, layout.physical_len() as u64);
        assert_eq!(reader.position(), writer.bytes.len() as u64);
    }
}

#[cfg(test)]
#[test]
fn in_place_pack_keeps_the_existing_wire_bytes_and_reuses_capacity() {
    // The production footer reads the wall clock. Use deterministic bytes here
    // so the two packing orders can be compared without pinning a global clock.
    let encode_footer = |block: u64, back: u64, left: u32, sequence: u64| {
        let mut bytes = [0; WAL_BLOCK_FOOTER_BYTES as usize];
        bytes[..8].copy_from_slice(&block.to_le_bytes());
        bytes[8..16].copy_from_slice(&back.to_le_bytes());
        bytes[16..20].copy_from_slice(&left.to_le_bytes());
        bytes[20..28].copy_from_slice(&sequence.to_le_bytes());
        bytes
    };
    let header_len = 37;
    for block_offset in [0, 1, DATA_BYTES / 2, DATA_BYTES - HEADER_BYTES - 1] {
        let first = DATA_BYTES - block_offset - HEADER_BYTES;
        let offset = header_len + 2 * WAL_BLOCK_BYTES + block_offset as u64;
        for continuation in [1, DATA_BYTES, DATA_BYTES + 1, 16 * 1024 * 1024] {
            let mut frame: Vec<_> = (0..first + continuation).map(|i| (i % 251) as u8).collect();
            let expected = pack_reference(&frame, offset, header_len, 19, encode_footer);
            frame.reserve_exact(expected.len() - frame.len());
            let original_allocation = frame.as_ptr();
            pack_with_footer(&mut frame, offset, header_len, 19, encode_footer);
            assert!(frame == expected, "offset={block_offset}, continuation={continuation}");
            assert_eq!(frame.as_ptr(), original_allocation);
        }
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn decode_header(header: &[u8; HEADER_BYTES]) -> io::Result<(u64, usize)> {
    let crc = u32::from_le_bytes(header[13..17].try_into().unwrap());
    if crate::checksum::crc32c(&header[..13]) != crc {
        return Err(invalid("packed WAL frame header checksum mismatch"));
    }
    let length = u64::from_le_bytes(header[1..9].try_into().unwrap());
    let first = u32::from_le_bytes(header[9..13].try_into().unwrap()) as usize;
    if length > u64::from(u32::MAX)
        || first == 0
        || first > DATA_BYTES - HEADER_BYTES
        || first as u64 >= length
    {
        return Err(invalid("packed WAL frame has invalid chunk lengths"));
    }
    Ok((length, first))
}

fn validate_footer(slot: &[u8], remaining: u64, physical_bytes: u64) -> io::Result<()> {
    let footer = decode_block_footer(slot)
        .ok_or_else(|| invalid("packed WAL frame footer checksum mismatch"))?;
    if footer.version != 2
        || u64::from(footer.last_record_left_size) != remaining
        || footer.last_record_offset != physical_bytes
        || footer.block_end as usize != DATA_BYTES
    {
        return Err(invalid("packed WAL frame footer disagrees with its record"));
    }
    Ok(())
}

fn read_at_offset(file: &mut StorageFile, offset: u64, bytes: &mut [u8]) -> io::Result<usize> {
    loop {
        let result = file.read_at(bytes, offset);
        match result {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            result => return result,
        }
    }
}

fn read_exact_at_offset(
    file: &mut StorageFile,
    offset: u64,
    bytes: &mut [u8],
    physical_bytes: &mut u64,
) -> io::Result<()> {
    let mut used = 0;
    while used < bytes.len() {
        let position = offset
            .checked_add(used as u64)
            .ok_or_else(|| invalid("packed WAL point offset overflow"))?;
        let read = read_at_offset(file, position, &mut bytes[used..])?;
        if read == 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        used += read;
        *physical_bytes += read as u64;
    }
    Ok(())
}

/// A seekable view of the inner integrity frame, without reading its unrelated payloads.
/// The first chunk length is authenticated by the transport header. All footer slots are
/// validated before admission to the file-version cache; subsequent seeks use that fixed
/// layout, including after prefix reclaim. No payload is retained in that cache.
pub(super) struct PointReader<'a> {
    file: &'a mut StorageFile,
    start: u64,
    position: u64,
    packed: Option<(u64, u64)>,
    pub physical_bytes: u64,
}

impl<'a> PointReader<'a> {
    #[cfg(test)]
    pub(super) fn new(file: &'a mut StorageFile, start: u64) -> io::Result<Option<Self>> {
        Self::create(file, start, None)
    }

    pub(super) fn with_layout_cache(
        file: &'a mut StorageFile,
        start: u64,
        version: Option<super::point_readers::Stamp>,
        cache: &LayoutCache,
    ) -> io::Result<Option<Self>> {
        Self::create(file, start, version.map(|version| (version, cache)))
    }

    fn create(
        file: &'a mut StorageFile,
        start: u64,
        cached: Option<(super::point_readers::Stamp, &LayoutCache)>,
    ) -> io::Result<Option<Self>> {
        let mut header = [0u8; HEADER_BYTES];
        let read = read_at_offset(file, start, &mut header)?;
        if read == 0 {
            return Ok(None);
        }
        let mut view = Self {
            file,
            start,
            position: 0,
            packed: None,
            physical_bytes: read as u64,
        };
        if header[0] != MAGIC {
            return Ok(Some(view));
        }
        if read < HEADER_BYTES {
            read_exact_at_offset(
                view.file,
                start
                    .checked_add(read as u64)
                    .ok_or_else(|| invalid("packed WAL point offset overflow"))?,
                &mut header[read..],
                &mut view.physical_bytes,
            )?;
        }
        let (length, first) = decode_header(&header)?;
        // Indexed writers are bounded to 16 MiB of protobuf plus their directory. Larger
        // historical transports keep the streaming path rather than doing an unbounded probe.
        if length > 32 * 1024 * 1024 {
            return Ok(None);
        }
        let first = first as u64;
        view.packed = Some((length, first));
        if cached.is_some_and(|(version, cache)| cache.contains(version, start, length, first)) {
            return Ok(Some(view));
        }
        let mut logical = first;
        let mut physical = HEADER_BYTES as u64 + first;
        while logical < length {
            let mut footer = [0u8; WAL_BLOCK_FOOTER_BYTES as usize];
            read_exact_at_offset(
                view.file,
                start
                    .checked_add(physical)
                    .ok_or_else(|| invalid("packed WAL point offset overflow"))?,
                &mut footer,
                &mut view.physical_bytes,
            )?;
            validate_footer(&footer, length - logical, physical)?;
            let chunk = (DATA_BYTES as u64).min(length - logical);
            logical += chunk;
            physical += WAL_BLOCK_FOOTER_BYTES + chunk;
        }
        if let Some((version, cache)) = cached {
            cache.insert(version, start, length, first);
        }
        Ok(Some(view))
    }
}

impl Read for PointReader<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let (offset, available) = match self.packed {
            Some((length, first)) => {
                if self.position >= length {
                    return Ok(0);
                }
                if self.position < first {
                    (HEADER_BYTES as u64 + self.position, first - self.position)
                } else {
                    let after = self.position - first;
                    let block = after / DATA_BYTES as u64;
                    let within = after % DATA_BYTES as u64;
                    (
                        HEADER_BYTES as u64
                            + first
                            + WAL_BLOCK_FOOTER_BYTES
                            + block * (DATA_BYTES as u64 + WAL_BLOCK_FOOTER_BYTES)
                            + within,
                        (DATA_BYTES as u64 - within).min(length - self.position),
                    )
                }
            }
            None => (self.position, bytes.len() as u64),
        };
        let length = bytes.len().min(available as usize);
        let read = read_at_offset(
            self.file,
            self.start
                .checked_add(offset)
                .ok_or_else(|| invalid("packed WAL point offset overflow"))?,
            &mut bytes[..length],
        )?;
        self.position += read as u64;
        self.physical_bytes += read as u64;
        Ok(read)
    }
}

impl Seek for PointReader<'_> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        let position = match position {
            SeekFrom::Start(position) => i128::from(position),
            SeekFrom::Current(offset) => i128::from(self.position) + i128::from(offset),
            SeekFrom::End(offset) => {
                let length = match self.packed {
                    Some((length, _)) => length,
                    None => self.file.metadata()?.len().saturating_sub(self.start),
                };
                i128::from(length) + i128::from(offset)
            }
        };
        self.position =
            u64::try_from(position).map_err(|_| invalid("invalid packed WAL point seek"))?;
        Ok(self.position)
    }
}

fn read_complete(reader: &mut impl Read, bytes: &mut [u8]) -> io::Result<bool> {
    match reader.read_exact(bytes) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
        Err(error) => Err(error),
    }
}

fn only_zero_tail(reader: &mut impl BufRead) -> io::Result<bool> {
    loop {
        let bytes = reader.fill_buf()?;
        if bytes.is_empty() {
            return Ok(true);
        }
        if bytes.iter().any(|byte| *byte != 0) {
            return Ok(false);
        }
        let used = bytes.len();
        reader.consume(used);
    }
}

pub(super) fn read(reader: &mut impl BufRead) -> io::Result<Option<ReadRecord>> {
    read_inner(reader, true)
}

pub(super) fn unpack(reader: &mut impl BufRead) -> io::Result<Option<ReadRecord>> {
    unpack_reusing(reader, Vec::new())
}

pub(super) fn unpack_reusing(reader: &mut impl BufRead, buffer: Vec<u8>) -> io::Result<Option<ReadRecord>> {
    read_inner_reusing(reader, false, buffer, None)
}

fn output_length(length: u64, first: usize, keep_transport: bool) -> u64 {
    if keep_transport {
        let footers = (length - first as u64).div_ceil(DATA_BYTES as u64);
        length + HEADER_BYTES as u64 + footers * WAL_BLOCK_FOOTER_BYTES
    } else {
        length
    }
}

fn initial_capacity(length: u64, first: usize, keep_transport: bool) -> usize {
    output_length(length, first, keep_transport)
        .min(crate::log_framing::MAX_RESERVED_RECORD_BYTES as u64) as usize
}

fn reserve_chunk(bytes: &mut Vec<u8>, incoming: usize, total: u64) -> io::Result<()> {
    let total = usize::try_from(total).map_err(|_| invalid("packed WAL frame is too large"))?;
    let needed = bytes.len().checked_add(incoming).filter(|needed| *needed <= total)
        .ok_or_else(|| invalid("packed WAL frame exceeds its declared layout"))?;
    if needed > bytes.capacity() {
        let target = bytes.capacity().saturating_mul(2).max(needed).min(total);
        // If only one transport data slot remains after geometric growth,
        // leave room for it now to avoid moving the entire record again.
        let target = if total - target <= DATA_BYTES { total } else { target };
        bytes.reserve_exact(target - bytes.len());
    }
    Ok(())
}

pub(super) const MAX_REUSABLE_RECORD_BYTES: usize = 2 * crate::log_framing::MAX_RESERVED_RECORD_BYTES;

pub(super) fn recycle_bytes(bytes: bytes::Bytes) -> Vec<u8> {
    let Ok(bytes) = bytes.try_into_mut() else { return Vec::new(); };
    let mut buffer: Vec<u8> = bytes.into();
    if buffer.capacity() > MAX_REUSABLE_RECORD_BYTES { return Vec::new(); }
    buffer.clear();
    buffer
}

impl OwnedProjection {
    pub(super) fn into_reusable_buffer(self) -> Vec<u8> {
        recycle_bytes(self.logical)
    }
}

pub(super) fn read_reusing(reader: &mut impl BufRead, buffer: Vec<u8>) -> io::Result<Option<ReadRecord>> {
    read_inner_reusing(reader, true, buffer, None)
}

/// Validate transport while reading directly into the logical buffer. Keep only the
/// exact transport headers/footers needed to reconstruct an original atomic carrier.
pub(super) fn read_projected_reusing(
    reader: &mut impl BufRead,
    buffer: Vec<u8>,
) -> io::Result<Option<(OwnedProjection, u64)>> {
    let mut transport = None;
    Ok(read_inner_reusing(reader, false, buffer, Some(&mut transport))?.map(|record| (
        OwnedProjection { logical: bytes::Bytes::from(record.bytes), transport },
        record.physical_bytes,
    )))
}

fn read_inner(reader: &mut impl BufRead, keep_transport: bool) -> io::Result<Option<ReadRecord>> {
    read_inner_reusing(reader, keep_transport, Vec::new(), None)
}

fn read_inner_reusing(
    reader: &mut impl BufRead, keep_transport: bool, mut bytes: Vec<u8>,
    projection: Option<&mut Option<ProjectionTransport>>,
) -> io::Result<Option<ReadRecord>> {
    if reader.fill_buf()?.first() != Some(&MAGIC) {
        return crate::log_framing::read_raw_record_reusing(reader, bytes).map(|record| {
            record.map(|bytes| ReadRecord {
                physical_bytes: bytes.len() as u64,
                bytes,
            })
        });
    }
    bytes.clear();
    let mut header = [0u8; HEADER_BYTES];
    if !read_complete(reader, &mut header)? {
        return Ok(None);
    }
    let (length, first) = decode_header(&header)?;
    let total = output_length(length, first, keep_transport);
    bytes.reserve_exact(initial_capacity(length, first, keep_transport));
    if keep_transport {
        bytes.extend_from_slice(&header);
    }
    let mut physical_bytes = HEADER_BYTES as u64;
    let mut logical_bytes = 0;
    let mut chunk = first;
    let mut footers = Vec::new();
    loop {
        reserve_chunk(&mut bytes, chunk, total)?;
        let got = reader.by_ref().take(chunk as u64).read_to_end(&mut bytes)?;
        if got != chunk {
            return Ok(None);
        }
        physical_bytes += got as u64;
        logical_bytes += got as u64;
        let remaining = length - logical_bytes;
        if remaining == 0 {
            if let Some(projection) = projection {
                *projection = Some(ProjectionTransport {
                    header, first, footers,
                    physical_length: usize::try_from(physical_bytes)
                        .map_err(|_| invalid("packed WAL physical length is not representable"))?,
                });
            }
            return Ok(Some(ReadRecord {
                bytes,
                physical_bytes,
            }));
        }
        let mut slot = [0u8; WAL_BLOCK_FOOTER_BYTES as usize];
        if !read_complete(reader, &mut slot)? {
            return Ok(None);
        }
        if slot.iter().all(|byte| *byte == 0) {
            return if only_zero_tail(reader)? {
                Ok(None)
            } else {
                Err(invalid("packed WAL frame has an interior missing footer"))
            };
        }
        validate_footer(&slot, remaining, physical_bytes)?;
        physical_bytes += WAL_BLOCK_FOOTER_BYTES;
        if keep_transport {
            reserve_chunk(&mut bytes, slot.len(), total)?;
            bytes.extend_from_slice(&slot);
        } else if projection.is_some() {
            footers.push(slot);
        }
        chunk = DATA_BYTES.min(remaining as usize);
    }
}

#[cfg(test)]
#[path = "packed_reservation_tests.rs"]
mod reservation_tests;

#[cfg(test)]
#[path = "dump_projection_tests.rs"]
mod dump_projection_tests;

#[cfg(test)]
#[path = "owned_frame_reuse_tests.rs"]
mod owned_frame_reuse_tests;
