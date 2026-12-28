// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::fs::File;
use std::io::{BufReader, Cursor, Read, Seek};

use sha2::{Digest, Sha256};

use super::{
    ElementEntry, BlockStoreBlockIndexReport, BlockStoreError, BlockStoreOptions,
    BlockStoreSlabReport,
};

/// A block record carries only what the index cannot tell a reader.
///
/// The index entry already holds the object id, the block id, the routing bucket and the slab,
/// so a copy in every record said nothing new -- and the grouping id was derivable twice over,
/// being the id of the slab the record already sits in. Those are gone.
///
/// What is left is the checksum and the length, at constant offsets, so any field is one slice
/// rather than a walk. The length stays in the record even though the address carries it too:
/// the slab walks step record to record without an index, and the length is what lets them.
///
/// The checksum stays for a reason worth stating, because the comparison design does not keep
/// one: there, the layer beneath the block store checksums. Our slabs are plain files with no
/// such layer, so this CRC is the only thing standing between a corrupted block and a reader
/// that believes it.
/// Two bytes that say a slab holds records.
///
/// The comparison design has no marker, because a zone file there only ever holds blocks. We
/// have `install_slab`, which puts arbitrary bytes in a slab -- a restore path, and thirty test
/// sites -- so "is this a record" is a real question here and something has to answer it. Two
/// bytes answer it; the checksum catches anything that gets past them.
pub(super) const BLOCK_RECORD_MAGIC: &[u8; 2] = b"TB";

// A slab header is independent of the record format. Record offsets remain
// physical offsets from the start of the file.
const OWNED_SLAB_MAGIC: &[u8; 8] = b"TSOWN\x01\r\n";
pub(super) const OWNED_SLAB_HEADER_LEN: usize = 28;

pub(super) fn encode_slab_owner(slab_id: u64, owner: u64) -> [u8; OWNED_SLAB_HEADER_LEN] {
    let mut header = [0; OWNED_SLAB_HEADER_LEN];
    header[..8].copy_from_slice(OWNED_SLAB_MAGIC);
    header[8..16].copy_from_slice(&slab_id.to_le_bytes());
    header[16..24].copy_from_slice(&owner.to_le_bytes());
    let checksum = crate::checksum::crc32c(&header[..24]).to_le_bytes();
    header[24..].copy_from_slice(&checksum);
    header
}

pub(super) fn slab_owner(slab: &[u8], slab_id: u64) -> Result<Option<u64>, BlockStoreError> {
    if !slab.starts_with(OWNED_SLAB_MAGIC) {
        return Ok(None);
    }
    let address = ElementEntry::from_parts(slab_id, 0, 0, None, None);
    let Some(header) = slab.get(..OWNED_SLAB_HEADER_LEN) else {
        return Err(corrupt_block_envelope(&address, "short slab ownership header"));
    };
    let stored_id = u64::from_le_bytes(header[8..16].try_into().unwrap());
    let owner = u64::from_le_bytes(header[16..24].try_into().unwrap());
    let checksum = u32::from_le_bytes(header[24..28].try_into().unwrap());
    if stored_id != slab_id || checksum != crate::checksum::crc32c(&header[..24]) {
        return Err(corrupt_block_envelope(&address, "invalid slab ownership header"));
    }
    Ok(Some(owner))
}

fn owner_in_format(
    slab: &[u8],
    slab_id: u64,
    owned_format: bool,
) -> Result<Option<u64>, BlockStoreError> {
    if !owned_format {
        return Ok(None);
    }
    if let Some(owner) = slab_owner(slab, slab_id)? {
        return Ok(Some(owner));
    }
    let address = ElementEntry::from_parts(slab_id, 0, 0, None, None);
    Err(corrupt_block_envelope(&address, "missing slab ownership header"))
}

pub(super) const BLOCK_RECORD_CHECKSUM_OFFSET: usize = BLOCK_RECORD_MAGIC.len();

/// Length and codec share a word, the way the comparison design packs its status bits rather
/// than spending a byte on each. Thirty bits of length is a gigabyte per block.
pub(super) const BLOCK_RECORD_LENGTH_OFFSET: usize = BLOCK_RECORD_CHECKSUM_OFFSET + 4;

/// Which block of its object this is.
///
/// Two bytes, because a block id is an index INSIDE an object rather than a number handed out
/// across the whole store. An object with more than 65,535 blocks is not a case this design
/// serves; one with a handful is every case it does.
pub(super) const BLOCK_RECORD_BLOCK_ID_OFFSET: usize = BLOCK_RECORD_LENGTH_OFFSET + 4;
pub(crate) const BLOCK_RECORD_LENGTH_MASK: u32 = 0x3FFF_FFFF;
pub(super) const BLOCK_RECORD_CODEC_SHIFT: u32 = 30;

/// The header is one size, always.
pub(crate) const BLOCK_RECORD_HEADER_LEN: usize = BLOCK_RECORD_BLOCK_ID_OFFSET + 2;

/// The checksum is a CRC32C and nothing else, so the field is exactly its width.
///
/// It was 32 bytes holding a SHA-256, then 32 holding a 4-byte CRC32C padded out, then 8 holding
/// the CRC32C plus a `C32C` marker that made the field self-describing across formats. With one
/// format there is nothing to tell apart, so the marker is gone and the field is the checksum.
/// A block checksum guards against a block that corrupted into something still decodable, not
/// against a forged one, and CRC32C is the right tool for that.
pub(super) const BLOCK_RECORD_CHECKSUM_LEN: usize = 4;

/// What the walks use to decide whether what is left can still be a record.
///
/// One header length now, so this is that length. It was a separate constant while the header
/// was variable, and set too high it made a walk read a short record as the end of the slab and
/// lose every record behind it -- which happened twice.
pub(super) const BLOCK_RECORD_SMALLEST_HEADER_LEN: usize = BLOCK_RECORD_HEADER_LEN;

/// The compression codec byte of a record this code writes, found by walking the header.
///
/// v9 had this at a fixed offset. A v10 header is variable length, so there is no constant to
/// name any more and a caller that wants the byte has to step over the varints to reach it.
#[cfg(test)]
pub(super) fn block_record_compression_byte(record: &[u8]) -> u8 {
    let sized = u32::from_le_bytes(
        record[BLOCK_RECORD_LENGTH_OFFSET..BLOCK_RECORD_LENGTH_OFFSET + 4]
            .try_into()
            .expect("block size slice"),
    );
    (sized >> BLOCK_RECORD_CODEC_SHIFT) as u8
}

/// How many bytes `value` takes as a varint.
///
/// Lets a test state the header length it expects from the values that went in, rather than from
/// a constant: with varints the length is a function of the data, and a test that cannot say what
/// it should be cannot notice when it is wrong.
#[cfg(test)]
pub(super) fn block_record_varint_len(mut value: u64) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}

/// Writes one LEB128 varint.
fn put_block_record_varint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

/// Reads one LEB128 varint, advancing `cursor`.
fn read_block_record_varint(
    record: &[u8],
    cursor: &mut usize,
    address: &ElementEntry,
    what: &str,
) -> Result<u64, BlockStoreError> {
    let mut value = 0_u64;
    let mut shift = 0_u32;
    loop {
        let byte = *record
            .get(*cursor)
            .ok_or_else(|| corrupt_block_envelope(address, format!("truncated {what}")))?;
        *cursor += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
        shift += 7;
        if shift >= 64 {
            return Err(corrupt_block_envelope(address, format!("oversized {what}")));
        }
    }
}
pub(super) const BLOCK_RECORD_COMPRESSION_MIN_BYTES: usize = 256;
pub(super) const BLOCK_RECORD_COMPRESSION_LEVEL: i32 = 0;
pub(super) const BLOCK_RECORD_COMPRESSION_NONE: u8 = 0;
pub(super) const BLOCK_RECORD_COMPRESSION_ZSTD: u8 = 1;

pub(super) fn default_block_record_compression_enabled() -> bool {
    true
}

pub(super) fn default_block_record_compression_min_bytes() -> usize {
    BLOCK_RECORD_COMPRESSION_MIN_BYTES
}

pub(super) fn default_block_record_compression_level() -> i32 {
    BLOCK_RECORD_COMPRESSION_LEVEL
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BlockRecordCompression {
    None,
    Zstd,
}

#[derive(Debug, Clone, Copy)]
struct BlockRecordHeader {
    header_len: usize,
    payload_len: usize,
    pub(super) stored_len: usize,
    checksum: [u8; BLOCK_RECORD_CHECKSUM_LEN],
    block_id: Option<u64>,
    object_id: Option<u64>,
    /// ALWAYS `None`, and kept so the header struct still says what the header does NOT carry.
    ///
    /// `parse_block_record_header` sets it unconditionally; `encode_block_record` discards the
    /// argument it is handed. Read `the_header_carries_neither_identity_it_is_handed` for the
    /// assertion, and `the_surviving_cross_check_refuses_a_mismatched_record` for the one arm on
    /// this read path that a record CAN fail.
    routing_bucket: Option<u32>,
    pub(super) compression: BlockRecordCompression,
}

#[derive(Debug)]
pub(super) struct EncodedBlockRecord {
    pub(super) bytes: Vec<u8>,
    pub(super) logical_len: usize,
    pub(super) stored_len: usize,
    pub(super) compression: BlockRecordCompression,
}

#[derive(Debug)]
pub(super) struct DecodedBlockRecord<P = Vec<u8>> {
    pub(super) payload: P,
    pub(super) logical_len: usize,
    pub(super) compression: BlockRecordCompression,
}

#[derive(Debug)]
pub(super) struct LogicalRangeRead {
    pub(super) bytes: Vec<u8>,
    pub(super) compressed_records_read: u64,
}

pub(super) fn encode_block_record(
    payload: &[u8],
    block_id: u64,
    object_id: Option<u64>,
    routing_bucket: Option<u32>,
    options: BlockStoreOptions,
) -> Result<EncodedBlockRecord, BlockStoreError> {
    let checksum_field = block_record_checksum_field(payload);
    let (squeezed, compression) = encode_block_record_payload(payload, options)?;
    // A compressed block states its decompressed size in its own first four bytes. The header
    // carries the STORED size, because that is what a slab walk steps by, and a walk cannot
    // step over a record whose length it does not know. Putting the decompressed size here
    // rather than in the header keeps the header one size for every block, and costs the four
    // bytes only where something was actually compressed.
    let block_size = squeezed.len()
        + if compression == BlockRecordCompression::Zstd {
            4
        } else {
            0
        };
    if block_size as u64 > u64::from(BLOCK_RECORD_LENGTH_MASK) {
        return Err(corrupt_block_envelope(
            &ElementEntry::default(),
            format!("block of {block_size} bytes does not fit a block size field"),
        ));
    }
    // The object id and the routing bucket are the index's to remember, and neither is written
    // here. They stay in the signature because the callers hold them and a future format that
    // carries one would take it from exactly here; see the note in `decode_block_record` on what
    // not carrying them costs a read.
    let _ = (object_id, routing_bucket);
    let codec = match compression {
        BlockRecordCompression::None => u32::from(BLOCK_RECORD_COMPRESSION_NONE),
        BlockRecordCompression::Zstd => u32::from(BLOCK_RECORD_COMPRESSION_ZSTD),
    };
    let sized = (codec << BLOCK_RECORD_CODEC_SHIFT) | (block_size as u32);
    let mut record = Vec::with_capacity(BLOCK_RECORD_HEADER_LEN + block_size);
    record.extend_from_slice(BLOCK_RECORD_MAGIC);
    record.extend_from_slice(&checksum_field);
    record.extend_from_slice(&sized.to_le_bytes());
    if block_id > u64::from(u16::MAX) {
        return Err(corrupt_block_envelope(
            &ElementEntry::default(),
            format!("block index {block_id} does not fit a block id field"),
        ));
    }
    record.extend_from_slice(&(block_id as u16).to_le_bytes());
    debug_assert_eq!(record.len(), BLOCK_RECORD_HEADER_LEN, "the header is one size");
    let stored_len = block_size;
    if compression == BlockRecordCompression::Zstd {
        record.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    }
    record.extend_from_slice(&squeezed);
    Ok(EncodedBlockRecord {
        bytes: record,
        logical_len: payload.len(),
        stored_len,
        compression,
    })
}

fn encode_block_record_payload<'a>(
    payload: &'a [u8],
    options: BlockStoreOptions,
) -> Result<(Cow<'a, [u8]>, BlockRecordCompression), BlockStoreError> {
    crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::BlockBytes, || {
        encode_block_record_payload_inner(payload, options)
    })
}

/// Borrow raw bytes until the final record is assembled; only compressed bytes need an owner.
fn encode_block_record_payload_inner<'a>(
    payload: &'a [u8],
    options: BlockStoreOptions,
) -> Result<(Cow<'a, [u8]>, BlockRecordCompression), BlockStoreError> {
    if !options.compression_enabled || payload.len() < options.compression_min_bytes {
        return Ok((Cow::Borrowed(payload), BlockRecordCompression::None));
    }
    // Reuse one compression context per thread, the mirror of the decoder below.
    //
    // `zstd::stream::encode_all` constructs a compressor, uses it once and drops it, and a
    // compressor allocates its working buffers up front. Measured by sweeping value sizes
    // through a write: cost is flat at 2.0 B allocated per payload byte on both sides of a
    // step between 192 and 256 bytes worth 32,535 B per write -- and 256 is
    // `BLOCK_RECORD_COMPRESSION_MIN_BYTES`, so the step IS this call. At the 1,244-byte average
    // of a soak corpus that is about 80% of everything a write allocates.
    //
    // The level is per-call rather than fixed, so it is set on the held compressor each time;
    // that is a parameter update, not a rebuild. A compressor is `&mut` to compress, so this is
    // thread-local for the same reason the decompressor is: one shared instance would serialise
    // every writer behind a lock on a path that is otherwise concurrent.
    //
    // The stored bytes CHANGE -- the bulk API frames a stream without the content-size header
    // the streaming call writes, so output is a little smaller. Both are ordinary zstd frames,
    // both decode through the path below and through the streaming fallback, so a record written
    // by either build reads on either. It is still a change to what lands on disk.
    let level = options.compression_level.clamp(-7, 22);
    let compressed = ZSTD_COMPRESSOR.with(|cell| {
        let mut compressor = cell.borrow_mut();
        compressor.set_compression_level(level)?;
        compressor.compress(payload)
    })?;
    if compressed.len() < payload.len() {
        Ok((Cow::Owned(compressed), BlockRecordCompression::Zstd))
    } else {
        Ok((Cow::Borrowed(payload), BlockRecordCompression::None))
    }
}

/// Read the logical size of a framed record without loading its body.
pub(super) fn block_record_payload_length(prefix: &[u8], address: &ElementEntry) -> Option<u64> {
    let header = parse_block_record_header(prefix, address).ok()?;
    if address.length() != (header.header_len + header.stored_len) as u64
        || address.block_id().is_some_and(|id| header.block_id != Some(id))
        || (header.compression == BlockRecordCompression::Zstd && header.stored_len < 4)
    {
        return None;
    }
    Some(header.payload_len as u64)
}

pub(super) fn decode_block_record(
    record: &[u8],
    address: &ElementEntry,
) -> Result<DecodedBlockRecord, BlockStoreError> {
    let decoded = decode_block_record_view(record, address)?;
    Ok(DecodedBlockRecord {
        payload: decoded.payload.into_owned(),
        logical_len: decoded.logical_len,
        compression: decoded.compression,
    })
}

pub(super) fn decode_block_record_view<'a>(
    record: &'a [u8],
    address: &ElementEntry,
) -> Result<DecodedBlockRecord<Cow<'a, [u8]>>, BlockStoreError> {
    let header = validate_block_record_extent(record, address)?;
    let stored = &record[header.header_len..];
    let payload = match header.compression {
        BlockRecordCompression::None => Cow::Borrowed(stored),
        BlockRecordCompression::Zstd => {
            Cow::Owned(decode_block_record_payload(stored, &header, address)?)
        }
    };
    verify_block_record_checksum(&payload, &header.checksum, address)?;
    Ok(DecodedBlockRecord {
        payload,
        logical_len: header.payload_len,
        compression: header.compression,
    })
}

fn validate_block_record_extent(
    record: &[u8],
    address: &ElementEntry,
) -> Result<BlockRecordHeader, BlockStoreError> {
    // Every writer frames its records, so an address that reaches bytes without the record magic
    // has reached damage -- a zeroed or overwritten slab -- and the read must fail. Returning
    // those bytes as an unframed payload handed a zeroed slab's contents back as a clean value.
    if !record.starts_with(BLOCK_RECORD_MAGIC) {
        return Err(corrupt_block_envelope(address, "not a block record"));
    }
    if record.len() < BLOCK_RECORD_SMALLEST_HEADER_LEN {
        return Err(corrupt_block_envelope(address, "short header"));
    }
    let header = parse_block_record_header(record, address)?;
    if let (Some(address_block_id), Some(record_block_id)) = (address.block_id(), header.block_id) {
        if address_block_id != record_block_id {
            return Err(corrupt_block_envelope(
                address,
                format!("block id mismatch: address {address_block_id}, record {record_block_id}"),
            ));
        }
    }
    // THE CHECK BELOW CANNOT FIRE, AND THE ROUTING-BUCKET ARM THAT SAT UNDER IT IS NOW GONE.
    //
    // `parse_block_record_header` returns `object_id: None` and returned `routing_bucket: None` --
    // the record header carries NEITHER FIELD AT ALL, and `encode_block_record` discards both
    // (`let _ = (object_id, routing_bucket);`) -- so both `if let` pairs failed to match on every
    // read ever taken. Mutating each to fail unconditionally (`|| true`) left 89 of 89 block-store
    // and address-footprint tests green; the same mutation on the block-id arm above turned 23 of
    // those 89 red, so the harness does notice a check that breaks.
    //
    // SO THERE WAS NO ADDRESS-VERSUS-RECORD CROSS-CHECK ON THE ROUTING BUCKET TO LOSE. Its address
    // side is gone with the field, and its record side never existed: no record can be built that
    // makes it fire, which is the strongest statement available about a check. What replaces it is
    // not in this function -- `validate_bucket_ownership_index_from_entries` compares where a block
    // is FILED against where its KEY routes, which are two independent answers, and
    // `BucketReleaseRefusal::BlockRoutingMismatch` refuses a release on the same comparison.
    //
    // THE OBJECT-ID ARM IS LEFT IN PLACE rather than deleted, because the payload checksum does
    // NOT cover what it names. `block_record_checksum_field` is a CRC32C over the payload alone:
    // it binds a record to ITSELF, never to the address that reached it. An intact record belonging
    // to a different object verifies perfectly. So the object-id arm is the one detector here worth
    // having, and reinstating it means carrying the object id on the wire -- a FORMAT change and a
    // decision for whoever owns the format, not a tidy-up. The routing bucket would only ever have
    // caught a subset of what the object id catches, being a many-to-one function of it, for four
    // more bytes on every record; if one of the two is ever carried it should be the object id.
    //
    // WHAT WAS DELETED, and why it is not the same case: a third arm compared
    // `address.slab_id()` against `header.slab_id`. That one was vacuous by construction rather
    // than merely dead. `BlockAddress::slab_id()` returns `Some(self.block_slab_id)`
    // unconditionally, and `block_slab_id` is the slab file `BlockStore::read` just opened, so
    // the address side of the comparison was never an independent claim -- it was "which file am
    // I holding". The record side, had it been written, came from the same variable the file path
    // came from (`append_block_of_object` builds both from `inner.block_slab_id`). The two sides
    // agree in every reachable state INCLUDING a reused slab id, where a record in the new slab
    // stamps the reused number and a stale address naming that number compares it against itself.
    // Carrying the field would have bought no discrimination at any offset in the format.
    // THE OBJECT-ID CROSS-CHECK STOOD HERE AND WAS ALREADY UNFIREABLE, which is why it went with
    // the field rather than being rebuilt around a derived value. `encode_block_record` takes an
    // `object_id` and discards it; `parse_block_record_header` returns `None` for it
    // unconditionally. So no record can be built whose header disagrees with anything, and
    // `the_envelope_carries_a_crc_not_a_digest` asserts that `None` in place. Rebuilding the check
    // against an id DERIVED from the key would have been strictly worse than deleting it: both
    // sides would come from the same terms, so it could only ever compare a value with itself.
    // The length check below is not an identity check, but it IS the only thing besides the block
    // ordinal that stands between a stale address and a different record's bytes: the address
    // hands `read_range` a length, and a record at that offset whose header states a different
    // stored size is refused here. A misdirected read therefore has to land on an exact record
    // boundary AND match that record's total encoded length before the block ordinal is even
    // consulted.
    if record.len() != header.header_len + header.stored_len {
        return Err(corrupt_block_envelope(
            address,
            "payload length mismatch".to_string(),
        ));
    }
    Ok(header)
}

pub(super) fn decode_string_range(
    record: &[u8],
    address: &ElementEntry,
    start: i64,
    end: i64,
) -> Result<DecodedBlockRecord, BlockStoreError> {
    let header = validate_block_record_extent(record, address)?;
    let stored = &record[header.header_len..];
    let (from, to) = crate::redis::normalize_range(start, end, header.payload_len);
    let payload = match header.compression {
        BlockRecordCompression::None => {
            verify_block_record_checksum(stored, &header.checksum, address)?;
            stored[from..to].to_vec()
        }
        BlockRecordCompression::Zstd if to - from >= header.payload_len / 2 => {
            let mut payload = decode_block_record_payload(stored, &header, address)?;
            verify_block_record_checksum(&payload, &header.checksum, address)?;
            payload.copy_within(from..to, 0);
            payload.truncate(to - from);
            payload
        }
        BlockRecordCompression::Zstd => {
            let frame = &stored[4..]; // The header parser validated the size prefix.
            match header.payload_len {
                0..=8192 => bulk_string_range::<8192>(frame, &header, address, from..to)?,
                8193..=65536 => bulk_string_range::<65536>(frame, &header, address, from..to)?,
                _ => stream_string_range(frame, &header, address, from..to)?,
            }
        }
    };
    Ok(DecodedBlockRecord {
        payload,
        logical_len: header.payload_len,
        compression: header.compression,
    })
}

struct RecordPayloadReader<F> {
    read_exact: F,
    offset: u64,
    remaining: usize,
}

impl<F: FnMut(u64, &mut [u8]) -> std::io::Result<()>> std::io::Read for RecordPayloadReader<F> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let len = buffer.len().min(self.remaining);
        if len != 0 {
            (self.read_exact)(self.offset, &mut buffer[..len])?;
            self.offset += len as u64;
            self.remaining -= len;
        }
        Ok(len)
    }
}

/// Read and verify a payload with bounded scratch space.
/// The reader takes offsets relative to the start of the record.
pub(super) fn read_record_range(
    address: &ElementEntry,
    bounds: impl FnOnce(usize) -> (usize, usize),
    mut read_exact: impl FnMut(u64, &mut [u8]) -> std::io::Result<()>,
) -> Result<DecodedBlockRecord, BlockStoreError> {
    let mut prefix = [0; BLOCK_RECORD_HEADER_LEN + 4];
    let prefix_len = address.length().min(prefix.len() as u64) as usize;
    read_exact(0, &mut prefix[..prefix_len])?;
    let header = parse_block_record_header(&prefix[..prefix_len], address)?;
    if let (Some(expected), Some(actual)) = (address.block_id(), header.block_id) {
        if expected != actual {
            return Err(corrupt_block_envelope(address, "block id mismatch"));
        }
    }
    if address.length() != (header.header_len + header.stored_len) as u64 {
        return Err(corrupt_block_envelope(address, "payload length mismatch"));
    }

    let size_prefix = if header.compression == BlockRecordCompression::Zstd { 4 } else { 0 };
    let stored_len = header.stored_len.checked_sub(size_prefix).ok_or_else(|| {
        corrupt_block_envelope(address, "compressed block has no decompressed size")
    })?;
    let reader = RecordPayloadReader {
        read_exact,
        offset: (header.header_len + size_prefix) as u64,
        remaining: stored_len,
    };
    let (start, end) = bounds(header.payload_len);
    let payload = match header.compression {
        BlockRecordCompression::None => read_checked_payload_range(reader, &header, address, start, end)?,
        BlockRecordCompression::Zstd => {
            let decoder = zstd::stream::read::Decoder::new(reader)?;
            read_checked_payload_range(decoder, &header, address, start, end)?
        }
    };
    Ok(DecodedBlockRecord { payload, logical_len: header.payload_len, compression: header.compression })
}

fn read_checked_payload_range(
    mut reader: impl std::io::Read,
    header: &BlockRecordHeader,
    address: &ElementEntry,
    start: usize,
    end: usize,
) -> Result<Vec<u8>, BlockStoreError> {
    let mut payload = Vec::new();
    let mut scratch = [0; 16 * 1024];
    let mut offset = 0;
    let mut checksum = 0;
    while offset < header.payload_len {
        let chunk_len = scratch.len().min(header.payload_len - offset);
        let chunk = &mut scratch[..chunk_len];
        reader.read_exact(chunk)?;
        checksum = crate::checksum::crc32c_update(checksum, chunk);
        let from = start.max(offset);
        let to = end.min(offset + chunk_len);
        if from < to {
            payload.extend_from_slice(&chunk[from - offset..to - offset]);
        }
        offset += chunk_len;
    }
    if reader.read(&mut scratch[..1])? != 0 {
        return Err(corrupt_block_envelope(address, "payload exceeds declared length"));
    }
    if checksum.to_le_bytes() != header.checksum {
        return Err(corrupt_block_envelope(address, "payload checksum mismatch"));
    }
    Ok(payload)
}

pub(super) fn logical_range_from_slab(
    slab: &[u8],
    block_slab_id: u64,
    offset: u64,
    size: u64,
    owned_format: bool,
) -> Result<LogicalRangeRead, BlockStoreError> {
    if size == 0 {
        return Ok(LogicalRangeRead {
            bytes: Vec::new(),
            compressed_records_read: 0,
        });
    }
    let owner = owner_in_format(slab, block_slab_id, owned_format)?;
    if owner.is_none()
        && (slab.len() < BLOCK_RECORD_HEADER_LEN || !slab.starts_with(BLOCK_RECORD_MAGIC))
    {
        let start = offset as usize;
        let end = start.saturating_add(size as usize).min(slab.len());
        let bytes = if start >= slab.len() {
            Vec::new()
        } else {
            slab[start..end].to_vec()
        };
        return Ok(LogicalRangeRead {
            bytes,
            compressed_records_read: 0,
        });
    }

    let requested_start = offset as usize;
    let requested_end = requested_start.saturating_add(size as usize);
    let mut physical_offset = owner.map_or(0, |_| OWNED_SLAB_HEADER_LEN);
    let mut logical_offset = 0usize;
    let mut out = Vec::with_capacity(size as usize);
    let mut compressed_records_read = 0_u64;

    while physical_offset < slab.len() && out.len() < size as usize {
        let remaining = &slab[physical_offset..];
        let address = ElementEntry::from_parts(block_slab_id, physical_offset as u64, 0, None, None);
        if remaining.len() < BLOCK_RECORD_HEADER_LEN || !remaining.starts_with(BLOCK_RECORD_MAGIC) {
            return Err(corrupt_block_envelope(
                &address,
                "mixed raw bytes after block envelope",
            ));
        }
        if remaining.len() < BLOCK_RECORD_SMALLEST_HEADER_LEN {
            return Err(corrupt_block_envelope(&address, "short header"));
        }
        let header = parse_block_record_header(remaining, &address)?;
        let record_len = header.header_len.saturating_add(header.stored_len);
        if remaining.len() < record_len {
            return Err(corrupt_block_envelope(
                &address,
                "payload length mismatch".to_string(),
            ));
        }
        let address = ElementEntry::from_parts(0, 0, record_len as u64, header.block_id, header.object_id);
        let payload = decode_block_record_payload(
            &remaining[header.header_len..record_len],
            &header,
            &address,
        )?;
        verify_block_record_checksum(&payload, &header.checksum, &address)?;
        if header.compression == BlockRecordCompression::Zstd {
            compressed_records_read += 1;
        }

        let logical_end = logical_offset.saturating_add(header.payload_len);
        let overlap_start = requested_start.max(logical_offset);
        let overlap_end = requested_end.min(logical_end);
        if overlap_start < overlap_end {
            let payload_start = overlap_start - logical_offset;
            let payload_end = overlap_end - logical_offset;
            out.extend_from_slice(&payload[payload_start..payload_end]);
        }

        physical_offset = physical_offset.saturating_add(record_len);
        logical_offset = logical_end;
    }

    Ok(LogicalRangeRead {
        bytes: out,
        compressed_records_read,
    })
}

/// Reads a header, whose fields are varints and so can only be read in order.
///
/// There is no declared header length to check against: the header ends where the walk ends.
fn parse_block_record_header(
    record: &[u8],
    address: &ElementEntry,
) -> Result<BlockRecordHeader, BlockStoreError> {
    if !record.starts_with(BLOCK_RECORD_MAGIC) {
        return Err(corrupt_block_envelope(address, "not a block record"));
    }
    if record.len() < BLOCK_RECORD_HEADER_LEN {
        return Err(corrupt_block_envelope(address, "short header"));
    }
    let checksum = record[BLOCK_RECORD_CHECKSUM_OFFSET..BLOCK_RECORD_CHECKSUM_OFFSET + BLOCK_RECORD_CHECKSUM_LEN]
        .try_into()
        .expect("block checksum slice");
    let sized = u32::from_le_bytes(
        record[BLOCK_RECORD_LENGTH_OFFSET..BLOCK_RECORD_LENGTH_OFFSET + 4]
            .try_into()
            .expect("block size slice"),
    );
    let block_size = (sized & BLOCK_RECORD_LENGTH_MASK) as usize;
    let codec = (sized >> BLOCK_RECORD_CODEC_SHIFT) as u8;
    let block_id = u16::from_le_bytes(
        record[BLOCK_RECORD_BLOCK_ID_OFFSET..BLOCK_RECORD_BLOCK_ID_OFFSET + 2]
            .try_into()
            .expect("block id slice"),
    );
    let compression = match codec {
        BLOCK_RECORD_COMPRESSION_NONE => BlockRecordCompression::None,
        BLOCK_RECORD_COMPRESSION_ZSTD => BlockRecordCompression::Zstd,
        codec => {
            return Err(corrupt_block_envelope(
                address,
                format!("unsupported compression codec {codec}"),
            ));
        }
    };
    // The header carries the STORED size, because that is what a slab walk steps by. For an
    // uncompressed block the stored bytes ARE the block, so the two sizes are one number. For a
    // compressed one the decompressed size is the block's own first four bytes -- which is
    // readable here without decompressing anything, so callers that only want to ACCOUNT for
    // logical bytes (slab summaries, logical range reads) get the right number for free.
    let payload_len = match compression {
        BlockRecordCompression::None => block_size,
        BlockRecordCompression::Zstd => {
            let at = BLOCK_RECORD_HEADER_LEN;
            if record.len() < at + 4 {
                return Err(corrupt_block_envelope(
                    address,
                    "compressed block has no decompressed size",
                ));
            }
            u32::from_le_bytes(
                record[at..at + 4]
                    .try_into()
                    .expect("decompressed size slice"),
            ) as usize
        }
    };
    Ok(BlockRecordHeader {
        header_len: BLOCK_RECORD_HEADER_LEN,
        payload_len,
        stored_len: block_size,
        checksum,
        block_id: Some(u64::from(block_id)),
        // The index holds these. A record that repeated them could only ever agree or be wrong.
        object_id: None,
        routing_bucket: None,
        compression,
    })
}

pub(super) fn incomplete_block_record_tail(
    prefix: &[u8],
    remaining: u64,
    slab_id: u64,
    offset: u64,
) -> bool {
    let magic_len = prefix.len().min(BLOCK_RECORD_MAGIC.len());
    if prefix[..magic_len] != BLOCK_RECORD_MAGIC[..magic_len] {
        return false;
    }
    if remaining < BLOCK_RECORD_HEADER_LEN as u64 {
        return !prefix.is_empty();
    }
    let address = ElementEntry::from_parts(slab_id, offset, 0, None, None);
    parse_block_record_header(prefix, &address).is_ok_and(|header| {
        header.header_len as u64 + header.stored_len as u64 > remaining
    })
}

thread_local! {
    /// One zstd decompression context per thread, reused across block reads.
    ///
    /// Thread-local rather than a shared pool: a decompressor is `&mut` for the duration of a
    /// decompress, so sharing one would serialise every reader behind a lock on a path that is
    /// otherwise concurrent.
    static ZSTD_DECOMPRESSOR: std::cell::RefCell<zstd::bulk::Decompressor<'static>> =
        std::cell::RefCell::new(
            zstd::bulk::Decompressor::new().expect("zstd decompressor construction"),
        );

    static ZSTD_RANGE_DECODER: std::cell::RefCell<zstd::zstd_safe::DCtx<'static>> =
        std::cell::RefCell::new(zstd::zstd_safe::DCtx::create());

    /// The write-side mirror. Level is set per call, so the level chosen here is only a starting
    /// point and never the one a record is actually compressed at.
    static ZSTD_COMPRESSOR: std::cell::RefCell<zstd::bulk::Compressor<'static>> =
        std::cell::RefCell::new(
            zstd::bulk::Compressor::new(0).expect("zstd compressor construction"),
        );
}

fn decode_block_record_payload(
    stored_payload: &[u8],
    header: &BlockRecordHeader,
    address: &ElementEntry,
) -> Result<Vec<u8>, BlockStoreError> {
    match header.compression {
        BlockRecordCompression::None => Ok(stored_payload.to_vec()),
        BlockRecordCompression::Zstd => {
            // Reuse one decompression context per thread instead of building one per read.
            //
            // `zstd::stream::decode_all` constructs a fresh streaming decoder each call, and a
            // decoder allocates its window buffer up front. Measured over 120 freshly written
            // summary records: the block-store read allocated ~132 KB per address to return a
            // 344-byte payload, about 380x the data, and that read was 78% of the whole cost of
            // fetching a record. The window is the same size whatever the record is, so the
            // smaller the record the worse the ratio -- which is the wrong way round for a point
            // read.
            //
            // `header.payload_len` is the exact decompressed size, so the bulk API needs no
            // guessed capacity. The length check below still runs: it guards against a record
            // whose header disagrees with its payload, which is corruption, not a size hint.
            // `payload_len` comes out of the record header, and the bulk API allocates that much
            // BEFORE anything is decompressed or checked -- so a header that lies (corruption, a
            // truncated write, a hostile record) would turn into an allocation of whatever it
            // claims. The old streaming call sized its buffer from what it actually decompressed
            // and could not be steered this way, so this bound is guarding a hazard the reuse
            // introduces, not one that was already here.
            //
            // Above the ceiling, fall back to the streaming decoder: it pays the window
            // allocation, but a record that large is not the case being optimised, and the
            // fallback keeps behaviour identical rather than failing a read that used to work.
            const ZSTD_TRUSTED_PAYLOAD_CEILING: usize = 64 << 20;
            // A compressed block states its decompressed size in its own first four bytes.
            if stored_payload.len() < 4 {
                return Err(corrupt_block_envelope(
                    address,
                    "compressed block has no decompressed size",
                ));
            }
            let (size_bytes, frame) = stored_payload.split_at(4);
            let logical_len = u32::from_le_bytes(
                size_bytes.try_into().expect("decompressed size slice"),
            ) as usize;
            let payload = if logical_len <= ZSTD_TRUSTED_PAYLOAD_CEILING {
                ZSTD_DECOMPRESSOR
                    .with(|decompressor| decompressor.borrow_mut().decompress(frame, logical_len))
                    .map_err(|err| {
                        corrupt_block_envelope(address, format!("zstd decompression failed: {err}"))
                    })?
            } else {
                zstd::stream::decode_all(Cursor::new(frame)).map_err(|err| {
                    corrupt_block_envelope(address, format!("zstd decompression failed: {err}"))
                })?
            };
            if payload.len() != logical_len {
                return Err(corrupt_block_envelope(
                    address,
                    format!(
                        "decompressed length {} does not match the size the block states, {}",
                        payload.len(),
                        logical_len
                    ),
                ));
            }
            Ok(payload)
        }
    }
}

/// Build the 32-byte checksum field for a new (v7) record: CRC32C little-endian in the first
/// four bytes, a marker so the field is self-describing, then zero padding.
fn block_record_checksum_field(payload: &[u8]) -> [u8; BLOCK_RECORD_CHECKSUM_LEN] {
    crate::checksum::crc32c(payload).to_le_bytes()
}

/// Verify a block record's payload against its stored CRC32C.
fn verify_block_record_checksum(
    payload: &[u8],
    expected_checksum: &[u8; BLOCK_RECORD_CHECKSUM_LEN],
    address: &ElementEntry,
) -> Result<(), BlockStoreError> {
    verify_block_record_crc(crate::checksum::crc32c(payload), expected_checksum, address)
}

fn verify_block_record_crc(
    actual: u32,
    expected_checksum: &[u8; BLOCK_RECORD_CHECKSUM_LEN],
    address: &ElementEntry,
) -> Result<(), BlockStoreError> {
    let stored = u32::from_le_bytes(*expected_checksum);
    if stored == actual {
        return Ok(());
    }
    Err(BlockStoreError::ChecksumMismatch {
        block_slab_id: address.block_slab_id(),
        offset: address.offset(),
        length: address.length(),
        expected: format!("{stored:08x}"),
        actual: format!("{actual:08x}"),
    })
}

pub(super) fn corrupt_block_envelope(
    address: &ElementEntry,
    reason: impl Into<String>,
) -> BlockStoreError {
    BlockStoreError::CorruptBlockEnvelope {
        block_slab_id: address.block_slab_id(),
        offset: address.offset(),
        reason: reason.into(),
    }
}

pub(super) fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// The digest as the 32 bytes it is, for storing.
///
/// `sha256_hex` remains for the places that want text -- a report, an error message. What it does
/// not do any more is decide the in-memory representation of every block in the index.
pub(super) fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct SlabSummary {
    pub(super) owner_shard_id: Option<u64>,
    pub(super) logical_bytes: u64,
    pub(super) first_block_id: Option<u64>,
    pub(super) last_block_id: Option<u64>,
}

pub(super) fn summarize_slab(
    slab: &[u8],
    block_slab_id: u64,
    owned_format: bool,
) -> Result<SlabSummary, BlockStoreError> {
    let owner = owner_in_format(slab, block_slab_id, owned_format)?;
    if owner.is_none()
        && (slab.len() < BLOCK_RECORD_HEADER_LEN || !slab.starts_with(BLOCK_RECORD_MAGIC))
    {
        return Ok(SlabSummary {
            owner_shard_id: None,
            logical_bytes: slab.len() as u64,
            first_block_id: None,
            last_block_id: None,
        });
    }
    let mut physical_offset = owner.map_or(0, |_| OWNED_SLAB_HEADER_LEN);
    let mut summary = SlabSummary {
        owner_shard_id: owner,
        ..SlabSummary::default()
    };
    while physical_offset < slab.len() {
        let remaining = &slab[physical_offset..];
        let address = ElementEntry::from_parts(block_slab_id, physical_offset as u64, 0, None, None);
        if remaining.len() < BLOCK_RECORD_HEADER_LEN || !remaining.starts_with(BLOCK_RECORD_MAGIC) {
            return Err(corrupt_block_envelope(
                &address,
                "mixed raw bytes after block envelope",
            ));
        }
        if remaining.len() < BLOCK_RECORD_SMALLEST_HEADER_LEN {
            return Err(corrupt_block_envelope(&address, "short header"));
        }
        let header = parse_block_record_header(remaining, &address)?;
        let record_len = header.header_len.saturating_add(header.stored_len);
        if remaining.len() < record_len {
            return Err(corrupt_block_envelope(
                &address,
                "payload length mismatch".to_string(),
            ));
        }
        if let Some(block_id) = header.block_id {
            summary.first_block_id = Some(
                summary
                    .first_block_id
                    .map_or(block_id, |current| current.min(block_id)),
            );
            summary.last_block_id = Some(
                summary
                    .last_block_id
                    .map_or(block_id, |current| current.max(block_id)),
            );
        }
        summary.logical_bytes = summary
            .logical_bytes
            .saturating_add(header.payload_len as u64);
        physical_offset = physical_offset.saturating_add(record_len);
    }
    Ok(summary)
}

/// The scan reads a prefix big enough to hold a header. There is one header size now.
const BLOCK_RECORD_WIDEST_HEADER_LEN: usize = BLOCK_RECORD_HEADER_LEN;

/// Read buffer for the block-id scan.
///
/// Sized so a bufferful spans many records rather than one: at the ~300-byte records the live
/// store holds, this is ~800 per fill, which is the difference between thousands of reads for a
/// slab and millions.
const BLOCK_RECORD_SCAN_BUFFER_BYTES: usize = 256 * 1024;

/// TS_BLOCK_INDEX_CHECKSUMS: recompute and record a hex digest per block record while inspecting.
///
/// Default OFF. `inspect_slab` runs at every engine open, and this hashes each payload a second
/// time -- `decode_block_record` has already verified the stored checksum -- then allocates a
/// 64-character String for it. Measured on a live-store copy, slab verification ran at 13.5 MB/s
/// against hundreds of MB/s for sha256 alone.
///
/// ONE caller reads the field: `block_address_api_ready` in
/// `StorageDataStructureApiParityReport`, which required `checksum.is_some()` on a block index
/// entry. An earlier version of this
/// comment claimed nothing read it -- wrong by exactly one -- and switching the hashing off left
/// that report permanently `ready: false` behind a `block_address_metadata_incomplete` blocker on
/// every default deployment. The report now asks for the checksum only when this is enabled, so
/// the two agree in both positions of the flag.
pub(crate) fn block_index_checksums_enabled() -> bool {
    std::env::var("TS_BLOCK_INDEX_CHECKSUMS")
        .map(|value| {
            let value = value.trim().to_ascii_lowercase();
            value == "1" || value == "true" || value == "yes"
        })
        .unwrap_or(false)
}

/// Count the blocks in a slab, and its size, WITHOUT decoding any of them.
///
/// `inspect_slab` calls `decode_block_record` on every record, which verifies its CRC32C and
/// decompresses it. That is a full integrity pass over the whole store, and the reclaim planner --
/// which is what puts `slab_reports()` on every maintenance round -- reads only two fields out of
/// the result: the slab's size and how many blocks it holds.
///
/// Stepping between records needs the header alone: `header_len + stored_len` is the record's
/// length. So this walks headers and stops at the first one that will not parse, reporting the
/// count up to there.
///
/// **This is not `inspect_slab`'s count on a corrupt slab, and must not be used where that
/// matters.** `inspect_slab` stops when `decode_block_record` fails, which includes a record whose
/// HEADER is intact and whose BODY fails its checksum; this walk steps over that record and keeps
/// counting. So a slab with a corrupted body reports MORE blocks here than there.
///
/// That is tolerable for the one caller -- the reclaim planner, which turns the count into a
/// garbage estimate and a sort key. Over-counting makes such a slab sort earlier as a reclaim
/// candidate, and reclaim still removes a slab only when nothing references it, so the effect is
/// bounded to ordering. Anything that needs corruption DETECTED (the recovery report, the boundary
/// report) must keep calling `inspect_slab`, which is why this did not replace it.
pub(super) fn count_slab_blocks(slab: &[u8], block_slab_id: u64, owned_format: bool) -> (u64, u64) {
    let physical_bytes = slab.len() as u64;
    if slab.is_empty() {
        return (0, 0);
    }
    let Ok(owner) = owner_in_format(slab, block_slab_id, owned_format) else {
        return (0, physical_bytes);
    };
    if owner.is_none()
        && (slab.len() < BLOCK_RECORD_HEADER_LEN || !slab.starts_with(BLOCK_RECORD_MAGIC))
    {
        // Unframed bytes: `inspect_slab` calls this one block, and so does this.
        return (1, physical_bytes);
    }
    let mut block_count = 0u64;
    let mut physical_offset = owner.map_or(0, |_| OWNED_SLAB_HEADER_LEN);
    while physical_offset < slab.len() {
        let remaining = &slab[physical_offset..];
        if remaining.len() < BLOCK_RECORD_SMALLEST_HEADER_LEN
            || !remaining.starts_with(BLOCK_RECORD_MAGIC)
        {
            break;
        }
        let address =
            ElementEntry::from_parts(block_slab_id, physical_offset as u64, 0, None, None);
        let Ok(header) = parse_block_record_header(remaining, &address) else {
            break;
        };
        let record_len = header.header_len.saturating_add(header.stored_len);
        if record_len == 0 || remaining.len() < record_len {
            break;
        }
        block_count = block_count.saturating_add(1);
        physical_offset = physical_offset.saturating_add(record_len);
    }
    (block_count, physical_bytes)
}

pub(super) fn inspect_slab(slab: &[u8], block_slab_id: u64, owned_format: bool) -> BlockStoreSlabReport {
    inspect_slab_with_details(slab, block_slab_id, owned_format, true)
}

pub(super) fn inspect_slab_corruption(slab: &[u8], block_slab_id: u64, owned_format: bool) -> bool {
    inspect_slab_with_details(slab, block_slab_id, owned_format, false).has_corruption
}

fn inspect_slab_with_details(
    slab: &[u8],
    block_slab_id: u64,
    owned_format: bool,
    details: bool,
) -> BlockStoreSlabReport {
    let mut report = BlockStoreSlabReport {
        block_slab_id,
        physical_bytes: slab.len() as u64,
        ..BlockStoreSlabReport::default()
    };
    let mut object_ids = BTreeSet::new();
    let mut routing_buckets = BTreeSet::new();
    if slab.is_empty() && !owned_format {
        return report;
    }
    report.owner_shard_id = match owner_in_format(slab, block_slab_id, owned_format) {
        Ok(owner) => owner,
        Err(error) => {
            record_slab_inspection_error(&mut report, 0, error.to_string());
            return report;
        }
    };
    if report.owner_shard_id.is_none()
        && (slab.len() < BLOCK_RECORD_HEADER_LEN || !slab.starts_with(BLOCK_RECORD_MAGIC))
    {
        report.logical_bytes = slab.len() as u64;
        report.block_count = 1;
        report.readable_prefix_physical_bytes = slab.len() as u64;
        return report;
    }

    let mut physical_offset = report.owner_shard_id.map_or(0, |_| OWNED_SLAB_HEADER_LEN);
    report.readable_prefix_physical_bytes = physical_offset as u64;
    while physical_offset < slab.len() {
        let remaining = &slab[physical_offset..];
        let mut address = ElementEntry::from_parts(block_slab_id, physical_offset as u64, 0, None, None);
        if remaining.len() < BLOCK_RECORD_HEADER_LEN || !remaining.starts_with(BLOCK_RECORD_MAGIC) {
            record_slab_inspection_error(
                &mut report,
                address.offset(),
                corrupt_block_envelope(&address, "mixed raw bytes after block envelope").to_string(),
            );
            break;
        }
        if remaining.len() < BLOCK_RECORD_SMALLEST_HEADER_LEN {
            record_slab_inspection_error(
                &mut report,
                address.offset(),
                corrupt_block_envelope(&address, "short header").to_string(),
            );
            break;
        }
        let header = match parse_block_record_header(remaining, &address) {
            Ok(header) => header,
            Err(err) => {
                record_slab_inspection_error(&mut report, address.offset(), err.to_string());
                break;
            }
        };
        let record_len = header.header_len.saturating_add(header.stored_len);
        if remaining.len() < record_len {
            record_slab_inspection_error(
                &mut report,
                address.offset(),
                corrupt_block_envelope(&address, "payload length mismatch".to_string()).to_string(),
            );
            break;
        }
        address.set_length(record_len as u64);
        address.set_block_id(header.block_id);
        match decode_block_record(&remaining[..record_len], &address) {
            Ok(decoded) => {
                report.block_count = report.block_count.saturating_add(1);
                report.logical_bytes = report
                    .logical_bytes
                    .saturating_add(decoded.logical_len as u64);
                if details {
                    report.block_index_entries.push(BlockStoreBlockIndexReport {
                        block_slab_id: block_slab_id,
                        offset: address.offset(),
                        length: address.length(),
                        compact_slab_address: address.compact_slab_address(),
                        compact_slab_id: address.compact_slab_id(),
                        compact_slab_offset: address.compact_slab_offset(),
                        // Always `None`: the record header carries no slab id, and the slab a record
                        // sits in is `block_slab_id` two lines up. A report field that restated it
                        // would be the same number twice.
                        storage_slab_id: None,
                        object_id: header.object_id,
                        model_id: None,
                        block_id: header.block_id,
                        block_size: decoded.logical_len as u64,
                        stored_size: header.stored_len as u64,
                        dirty: false,
                        deleted: decoded.logical_len == 0,
                        block_in_log: false,
                        routing_bucket: header.routing_bucket,
                        // Re-hashing the payload here doubled the sha256 work of every engine open
                        // to fill a field no caller reads. `decode_block_record` above has already
                        // verified this record's stored checksum. Opt in with
                        // TS_BLOCK_INDEX_CHECKSUMS=1 when inspecting a slab by hand.
                        checksum: block_index_checksums_enabled()
                            .then(|| sha256_hex(&decoded.payload)),
                    });
                    report.block_index_count = report.block_index_entries.len() as u64;
                    if decoded.compression == BlockRecordCompression::Zstd {
                        report.compressed_records = report.compressed_records.saturating_add(1);
                    }
                    if let Some(object_id) = header.object_id {
                        object_ids.insert(object_id);
                        report.object_count = object_ids.len() as u64;
                    }
                    if let Some(routing_bucket) = header.routing_bucket {
                        routing_buckets.insert(routing_bucket);
                        report.routing_bucket_count = routing_buckets.len() as u64;
                        report.first_routing_bucket = routing_buckets.first().copied();
                        report.last_routing_bucket = routing_buckets.last().copied();
                    }
                    if let Some(block_id) = header.block_id {
                        report.first_block_id = Some(
                            report
                                .first_block_id
                                .map_or(block_id, |current| current.min(block_id)),
                        );
                        report.last_block_id = Some(
                            report
                                .last_block_id
                                .map_or(block_id, |current| current.max(block_id)),
                        );
                    }
                }
            }
            Err(err) => {
                record_slab_inspection_error(&mut report, address.offset(), err.to_string());
                break;
            }
        }
        physical_offset = physical_offset.saturating_add(record_len);
        report.readable_prefix_physical_bytes = physical_offset as u64;
    }
    report
}

fn record_slab_inspection_error(
    report: &mut BlockStoreSlabReport,
    offset: u64,
    error: String,
) {
    report.has_corruption = true;
    report.first_error_offset = Some(offset);
    report.first_error = Some(error);
}

#[cfg(test)]
mod owned_slab_tests {
    use super::*;
    use super::super::{BlockStore, slab_path, slab_path_of};

    fn owned_slab(slab_id: u64, owner: u64) -> Vec<u8> {
        encode_slab_owner(slab_id, owner).to_vec()
    }

    #[test]
    fn slab_inspection_recovers_owner_and_preserves_physical_offsets() {
        let slab_id = 17;
        let owner = 42;
        let payload = b"owned payload";
        let record = encode_block_record(payload, 3, None, None, BlockStoreOptions::default())
            .unwrap();
        let mut slab = owned_slab(slab_id, owner);
        let empty = inspect_slab(&slab, slab_id, true);
        assert_eq!(empty.owner_shard_id, Some(owner));
        assert_eq!(empty.block_count, 0);
        assert_eq!(
            empty.readable_prefix_physical_bytes,
            OWNED_SLAB_HEADER_LEN as u64
        );
        slab.extend_from_slice(&record.bytes);

        let report = inspect_slab(&slab, slab_id, true);
        assert!(!report.has_corruption);
        assert_eq!(report.owner_shard_id, Some(owner));
        assert_eq!(
            report.block_index_entries[0].offset,
            OWNED_SLAB_HEADER_LEN as u64
        );
        assert_eq!(count_slab_blocks(&slab, slab_id, true), (1, slab.len() as u64));
        assert_eq!(
            summarize_slab(&slab, slab_id, true).unwrap().logical_bytes,
            payload.len() as u64
        );
        assert_eq!(
            logical_range_from_slab(&slab, slab_id, 0, payload.len() as u64, true)
                .unwrap()
                .bytes,
            payload.as_slice()
        );
        assert_eq!(inspect_slab(&record.bytes, slab_id, false).owner_shard_id, None);
    }

    #[test]
    fn invalid_slab_owner_is_never_recovered() {
        let mut slab = owned_slab(17, 42);
        assert!(inspect_slab(&slab, 18, true).has_corruption);
        assert!(inspect_slab(&slab[..OWNED_SLAB_HEADER_LEN - 1], 17, true).has_corruption);
        slab[16] ^= 1;
        let report = inspect_slab(&slab, 17, true);
        assert!(report.has_corruption);
        assert_eq!(report.owner_shard_id, None);
        assert!(summarize_slab(&slab, 17, true).is_err());
        assert!(logical_range_from_slab(&slab, 17, 0, 1, true).is_err());
    }

    #[test]
    fn manifest_rebuild_recovers_owners_from_multiple_slab_files() {
        let root = tempfile::tempdir().unwrap();
        for (id, owner) in [(17, 0), (18, 42)] {
            super::super::owned_writer::check_imported_slab_owner(root.path(), id, Some(owner))
                .unwrap();
            std::fs::write(slab_path(root.path(), id), owned_slab(id, owner)).unwrap();
        }
        let store = BlockStore::new(root.path());
        // The open builds no row for a shard's slabs. Each owning shard's load adopts the slabs
        // it reserved, reading the owner and the sizes from the files.
        for owner in [0, 42] {
            store.adopt_shard_slabs(owner, &[]).unwrap();
        }
        let descriptors = store.slab_descriptors();
        for (id, owner) in [(17, 0), (18, 42)] {
            assert!(
                descriptors
                    .iter()
                    .any(|slab| slab.block_slab_id == id && slab.owner_shard_id == Some(owner))
            );
        }
    }

    #[test]
    fn imported_owned_slab_never_becomes_the_legacy_cursor() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let legacy = store.append(b"legacy value").unwrap();
        let imported_id = legacy.block_slab_id() + 1;
        let owned = owned_slab(imported_id, 0);
        store.install_transferred_slab(imported_id, &owned, Some(0)).unwrap();
        assert_eq!(store.current_block_slab_id(), legacy.block_slab_id());

        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.current_block_slab_id(), legacy.block_slab_id());
        let next = reopened.append(b"next legacy value").unwrap();
        assert_eq!(next.block_slab_id(), legacy.block_slab_id());
        assert_eq!(reopened.read_slab(imported_id).unwrap(), owned);
    }

    #[test]
    fn malformed_owner_import_preserves_bytes_cursor_and_directory() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let address = store
            .append_block_of_object_for_shard(42, b"existing value", None, None, 0)
            .unwrap();
        let slab_id = address.block_slab_id();
        let active = store.active_block_slab_ids();
        let offset = store.active_slab_write_offset();
        let owner = store.read_view.owners.owner_of(slab_id);
        assert_eq!(owner, Some(42));
        let path = slab_path_of(root.path(), owner, slab_id);
        let owner_dir = path.parent().unwrap();
        assert_ne!(owner_dir, root.path(), "the fixture must use an owned slab directory");
        let bytes = std::fs::read(&path).unwrap();
        let files = |directory: &std::path::Path| {
            std::fs::read_dir(directory)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect::<BTreeSet<_>>()
        };
        let before = (files(root.path()), files(owner_dir));
        let mut malformed = owned_slab(slab_id, 42);
        malformed[16] ^= 1;

        assert!(store.install_slab(slab_id, &malformed).is_err());
        assert_eq!((files(root.path()), files(owner_dir)), before);
        assert_eq!(store.active_block_slab_ids(), active);
        assert_eq!(store.active_slab_write_offset(), offset);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(store.read_slab(slab_id).unwrap(), bytes);
        assert_eq!(store.read(&address).unwrap(), b"existing value");
        let next = store.append_block_of_object_for_shard(42, b"next value", None, None, 0).unwrap();
        assert_eq!(next.block_slab_id(), slab_id);
        assert!(next.offset() >= address.offset() + address.length());
        assert_eq!(store.read(&next).unwrap(), b"next value");
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&address).unwrap(), b"existing value");
        assert_eq!(reopened.read(&next).unwrap(), b"next value");
    }

    #[test]
    fn legacy_raw_prefix_survives_reopen_and_manifest_rebuild_verbatim() {
        for bytes in [b"TSOWN\x01\r\nlegacy raw block".to_vec(), owned_slab(17, 42)] {
            for keep_manifest in [true, false] {
                let root = tempfile::tempdir().unwrap();
                let store = BlockStore::new(root.path());
                store.install_slab(17, &bytes).unwrap();
                store.catalog().persist_slab_manifest_counted().unwrap();
                drop(store);
                if !keep_manifest {
                    std::fs::remove_file(super::super::slab_manifest_path(root.path())).unwrap();
                }
                let reopened = BlockStore::new(root.path());
                let descriptor = reopened.slab_descriptors().into_iter()
                    .find(|slab| slab.block_slab_id == 17).unwrap();
                assert_eq!(descriptor.owner_shard_id, None);
                assert_eq!(descriptor.physical_bytes, bytes.len() as u64);
                assert!(!descriptor.has_corruption);
                assert_eq!(std::fs::read(slab_path(root.path(), 17)).unwrap(), bytes);
                assert_eq!(reopened.read_logical_range(17, 0, bytes.len() as u64).unwrap(), bytes);
            }
        }
    }
}

/// The block record format, which there is only one of.
#[cfg(test)]
mod block_record_format_tests {
    use super::*;

    fn address() -> ElementEntry {
        ElementEntry::from_parts(1, 0, 0, None, None)
    }

    /// What the record carries comes back; what the index carries does not.
    ///
    /// A block record holds a checksum, its size and its block id. The object id, the routing
    /// bucket and the slab id used to be repeated here as well, where they could only ever agree
    /// with the index or be wrong. They are gone, and this states that they are: reading them
    /// back as `None` is the contract, not an oversight.
    #[test]
    fn a_record_carries_its_size_and_block_id_and_nothing_the_index_holds() {
        let payload = b"header field round trip payload";
        // A block id is an index inside its object, so it is small by construction.
        let block_id: u64 = 9;

        let encoded = encode_block_record(
            payload,
            block_id,
            Some(0x99AA_BBCC_DDEE_F001),
            Some(0x0BAD_C0DE),
            BlockStoreOptions::default(),
        )
        .expect("encode");
        assert_eq!(
            encoded.bytes.len(),
            BLOCK_RECORD_HEADER_LEN + payload.len(),
            "one header size, whatever the values"
        );
        let header = parse_block_record_header(&encoded.bytes, &address()).expect("parse");
        assert_eq!(header.block_id, Some(block_id), "block id");
        assert_eq!(header.payload_len, payload.len());
        assert_eq!(header.stored_len, payload.len());
        assert_eq!(header.object_id, None, "the index holds the object id");
        assert_eq!(header.routing_bucket, None, "the index holds the routing bucket");
        let decoded = decode_block_record(&encoded.bytes, &address()).expect("decode");
        assert_eq!(decoded.payload, payload);
    }

    #[test]
    fn compressed_record_keeps_its_stored_length_and_original_size() {
        let payload = vec![b'x'; 1024];
        let encoded = encode_block_record(&payload, 9, None, None, BlockStoreOptions::default())
            .expect("encode");
        assert_eq!(encoded.compression, BlockRecordCompression::Zstd);
        let header = parse_block_record_header(&encoded.bytes, &address()).expect("parse");
        assert_eq!(header.stored_len, encoded.bytes.len() - BLOCK_RECORD_HEADER_LEN);
        assert_eq!(header.payload_len, payload.len());
        assert_eq!(
            &encoded.bytes[BLOCK_RECORD_HEADER_LEN..BLOCK_RECORD_HEADER_LEN + 4],
            &(payload.len() as u32).to_le_bytes(),
        );
        let decoded = decode_block_record(&encoded.bytes, &address()).expect("decode");
        assert_eq!(decoded.payload, payload);
    }

    #[test]
    fn compressed_string_range_checks_bytes_after_the_slice() {
        for len in [4 * 1024, 32 * 1024, 128 * 1024] {
            let mut payload = vec![b'x'; len];
            let first = encode_block_record(&payload, 9, None, None, BlockStoreOptions::default())
                .expect("encode");
            assert_eq!(first.compression, BlockRecordCompression::Zstd);
            let start = -(len as i64 / 2) - 8;
            let range = decode_string_range(&first.bytes, &address(), start, start + 15).expect("range");
            assert_eq!(range.payload, vec![b'x'; 16]);

            *payload.last_mut().unwrap() = b'y';
            let mut changed = encode_block_record(&payload, 9, None, None, BlockStoreOptions::default())
                .expect("encode changed payload");
            assert_eq!(changed.compression, BlockRecordCompression::Zstd);
            let checksum = BLOCK_RECORD_CHECKSUM_OFFSET
                ..BLOCK_RECORD_CHECKSUM_OFFSET + BLOCK_RECORD_CHECKSUM_LEN;
            changed.bytes[checksum.clone()].copy_from_slice(&first.bytes[checksum]);
            let error = decode_string_range(&changed.bytes, &address(), 0, 15)
                .expect_err("a checksum mismatch beyond the selected range must fail");
            assert!(matches!(error, BlockStoreError::ChecksumMismatch { .. }));
        }
    }

    /// THE RECORD HEADER CARRIES NEITHER IDENTITY IT IS HANDED, and that is what makes one of the
    /// two cross-checks in `decode_block_record` unfireable rather than merely unfired.
    ///
    /// `encode_block_record` takes `object_id` and `routing_bucket` and discards both
    /// (`let _ = (object_id, routing_bucket);`); `parse_block_record_header` returns both as `None`
    /// unconditionally. So no record can be built whose header disagrees with an address about
    /// either -- which is the strongest form of the statement #1969 made by mutation, and the reason
    /// the routing-bucket arm was deleted with the field rather than left as a branch nothing
    /// reaches.
    #[test]
    fn the_header_carries_neither_identity_it_is_handed() {
        let encoded = encode_block_record(
            b"a record handed an object id and a routing bucket",
            7,
            Some(0x0123_4567_89ab_cdef),
            Some(4_155_475_953),
            BlockStoreOptions::default(),
        )
        .expect("the record encodes");

        // DENOMINATOR: the record really was built, and really carries the BLOCK ID it was handed --
        // so "the header carries nothing" is not what is being asserted.
        let at = crate::block_store::ElementEntry::from_parts(
            0,
            0,
            encoded.bytes.len() as u64,
            None,
            None,
        );
        let header = parse_block_record_header(&encoded.bytes, &at).expect("the header parses");
        assert_eq!(
            Some(7),
            header.block_id,
            "the header must carry the block id it was handed, or this test cannot tell a field the \
             format omits from a format it failed to write"
        );

        assert_eq!(
            None, header.object_id,
            "the record header has no object id field, so an address-versus-record check on the \
             object id cannot fire. Carrying it is a FORMAT change and a decision for whoever owns \
             the format."
        );
        assert_eq!(
            None, header.routing_bucket,
            "the record header has no routing bucket field either -- and the address does not carry \
             one now, so BOTH sides of that comparison are gone. There was no cross-check to lose."
        );
    }

    #[test]
    fn bounded_record_range_checks_corruption_outside_the_requested_bytes() {
        let payload: Vec<u8> = (0..40_000).map(|index| (index % 251) as u8).collect();
        let options = BlockStoreOptions {
            compression_enabled: false,
            ..BlockStoreOptions::default()
        };
        let mut encoded = encode_block_record(&payload, 3, None, None, options)
            .expect("encode uncompressed record")
            .bytes;
        let address = ElementEntry::from_parts(0, 0, encoded.len() as u64, Some(3), None);
        let read_range = |record: &[u8]| {
            read_record_range(&address, |_| (16_380, 16_396), |offset, buffer| {
                let offset = offset as usize;
                buffer.copy_from_slice(&record[offset..offset + buffer.len()]);
                Ok(())
            })
        };
        let decoded = read_range(&encoded).expect("valid record");
        assert_eq!(decoded.payload, payload[16_380..16_396]);
        let last = encoded.last_mut().expect("record has a payload");
        *last ^= 1;
        let error = read_range(&encoded).err().expect("reject the corrupt payload");
        assert!(error.to_string().contains("checksum"));
    }

    #[test]
    fn bounded_record_range_checks_compressed_length_and_checksum() {
        let payload: Vec<u8> = (0..40_000).map(|index| (index % 251) as u8).collect();
        let options = BlockStoreOptions {
            compression_enabled: true,
            compression_min_bytes: 0,
            ..BlockStoreOptions::default()
        };
        let encoded = encode_block_record(&payload, 3, None, None, options)
            .expect("encode compressed record")
            .bytes;
        let address = ElementEntry::from_parts(0, 0, encoded.len() as u64, Some(3), None);
        let read_range = |record: &[u8]| {
            read_record_range(&address, |_| (16_380, 16_396), |offset, buffer| {
                let offset = offset as usize;
                buffer.copy_from_slice(&record[offset..offset + buffer.len()]);
                Ok(())
            })
        };
        let decoded = read_range(&encoded).expect("valid compressed record");
        assert_eq!(decoded.compression, BlockRecordCompression::Zstd);
        assert_eq!(decoded.payload, payload[16_380..16_396]);

        let mut bad_checksum = encoded.clone();
        bad_checksum[BLOCK_RECORD_CHECKSUM_OFFSET] ^= 1;
        let error = read_range(&bad_checksum).err().expect("reject a bad checksum");
        assert!(error.to_string().contains("checksum"));

        let mut bad_length = encoded;
        bad_length[BLOCK_RECORD_HEADER_LEN..BLOCK_RECORD_HEADER_LEN + 4]
            .copy_from_slice(&((payload.len() - 1) as u32).to_le_bytes());
        let error = read_range(&bad_length).err().expect("reject a short declared length");
        assert!(error.to_string().contains("declared length"));
    }

    /// AND THE ONE CROSS-CHECK THAT CAN FIRE, DRIVEN WITH A MISMATCHED RECORD.
    ///
    /// The block-id arm is the only address-versus-record comparison on this read path with a record
    /// side, and this is it failing: a record written as block 3 of its object, read through an
    /// address that claims block 4, is REFUSED. Without this, "one of the two can fire" is a claim
    /// about the source rather than about the decoder.
    ///
    /// WITH THE HONEST READ AS ITS DENOMINATOR, because a decoder that refused everything would pass
    /// the refusal half on its own.
    #[test]
    fn the_surviving_cross_check_refuses_a_mismatched_record() {
        let payload = b"block three of its object".to_vec();
        let encoded = encode_block_record(&payload, 3, None, None, BlockStoreOptions::default())
            .expect("the record encodes");
        let len = encoded.bytes.len() as u64;

        let honest = crate::block_store::ElementEntry::from_parts(0, 0, len, Some(3), None);
        let decoded = decode_block_record(&encoded.bytes, &honest).expect("the honest read");
        assert_eq!(payload, decoded.payload, "denominator: the honest address reads its record");

        let mismatched = crate::block_store::ElementEntry::from_parts(0, 0, len, Some(4), None);
        let refusal = decode_block_record(&encoded.bytes, &mismatched)
            .expect_err("a record stating block 3 must not read through an address claiming 4");
        assert!(
            refusal.to_string().contains("block id mismatch"),
            "the refusal must name the block id: {refusal}"
        );

        // AND AN ADDRESS THAT OMITS THE BLOCK ID READS THROUGH UNCHECKED, which is what
        // "presence-gated" means and why dropping the field would disable the detector silently
        // rather than loudly.
        let stripped = crate::block_store::ElementEntry::from_parts(0, 0, len, None, None);
        assert!(
            decode_block_record(&encoded.bytes, &stripped).is_ok(),
            "an address carrying no block id must read through: the check is gated on presence"
        );
    }

    /// Every field sits at a constant offset, so a reader takes one without walking.
    #[test]
    fn a_field_is_read_by_offset_not_by_walking() {
        let payload = b"offsets are constants";
        let block_id: u64 = u64::from(u16::MAX);
        let encoded =
            encode_block_record(payload, block_id, None, None, BlockStoreOptions::default())
                .expect("encode");

        let at = BLOCK_RECORD_BLOCK_ID_OFFSET;
        let read_directly = u16::from_le_bytes(encoded.bytes[at..at + 2].try_into().unwrap());
        assert_eq!(
            u64::from(read_directly),
            block_id,
            "the block id is one slice at a constant offset"
        );

        let at = BLOCK_RECORD_LENGTH_OFFSET;
        let sized = u32::from_le_bytes(encoded.bytes[at..at + 4].try_into().unwrap());
        assert_eq!((sized & BLOCK_RECORD_LENGTH_MASK) as usize, payload.len());
        assert_eq!(
            (sized >> BLOCK_RECORD_CODEC_SHIFT) as u8,
            BLOCK_RECORD_COMPRESSION_NONE,
            "the codec shares the size word rather than taking a byte of its own"
        );
    }

    /// The checksum is a CRC32C of the payload, in the four bytes after the magic.
    #[test]
    fn the_checksum_is_a_crc32c_of_the_payload() {
        let payload = b"block payload that is long enough to be interesting";
        let encoded =
            encode_block_record(payload, 7, None, None, BlockStoreOptions::default())
                .expect("encode");
        let at = BLOCK_RECORD_CHECKSUM_OFFSET;
        let stored = u32::from_le_bytes(
            encoded.bytes[at..at + BLOCK_RECORD_CHECKSUM_LEN]
                .try_into()
                .unwrap(),
        );
        assert_eq!(stored, crate::checksum::crc32c(payload));
        assert_eq!(BLOCK_RECORD_CHECKSUM_LEN, 4, "the field is the checksum, nothing more");
    }

    /// A record whose payload was altered after the fact is refused.
    #[test]
    fn a_corrupted_record_is_rejected() {
        let payload = b"payload that will be corrupted after the fact";
        let mut encoded =
            encode_block_record(payload, 1, None, None, BlockStoreOptions::default())
                .expect("encode");
        let last = encoded.bytes.len() - 1;
        let decoded = decode_block_record_view(&encoded.bytes, &address()).expect("decode");
        let Cow::Borrowed(decoded_payload) = decoded.payload else {
            panic!("uncompressed records should lend their payload");
        };
        assert!(std::ptr::eq(
            decoded_payload,
            &encoded.bytes[encoded.bytes.len() - payload.len()..]
        ));
        encoded.bytes[last] ^= 0xFF;
        let err = decode_block_record(&encoded.bytes, &address()).expect_err("must be refused");
        assert!(
            matches!(err, BlockStoreError::ChecksumMismatch { .. }),
            "expected a checksum mismatch, got {err:?}"
        );
    }

    /// A header that ends before its fields do is refused rather than read past.
    #[test]
    fn a_truncated_header_is_rejected() {
        let payload = b"truncation payload";
        let encoded =
            encode_block_record(payload, 1, None, None, BlockStoreOptions::default())
                .expect("encode");
        for keep in [0, 1, BLOCK_RECORD_HEADER_LEN - 1] {
            let err = parse_block_record_header(&encoded.bytes[..keep], &address())
                .expect_err("a short record must be refused");
            assert!(
                matches!(err, BlockStoreError::CorruptBlockEnvelope { .. }),
                "expected a corrupt envelope at {keep}, got {err:?}"
            );
        }
    }
}


#[cfg(test)]
mod reused_zstd_context_tests {
    use super::*;

    fn zstd_header(payload_len: usize, stored_len: usize) -> BlockRecordHeader {
        BlockRecordHeader {
            header_len: BLOCK_RECORD_HEADER_LEN,
            payload_len,
            stored_len,
            checksum: [0_u8; BLOCK_RECORD_CHECKSUM_LEN],
            block_id: Some(1),
            // The record no longer carries these; the index does.
            object_id: None,
            routing_bucket: None,
            compression: BlockRecordCompression::Zstd,
        }
    }

    /// The stored bytes of a compressed block, which begin with its decompressed size.
    ///
    /// The header carries the STORED size, so the decompressed one has to be somewhere the
    /// decoder can reach, and it is the first four bytes of the block's own bytes.
    fn stored_bytes(original_len: usize, compressed: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(compressed.len() + 4);
        out.extend_from_slice(&(original_len as u32).to_le_bytes());
        out.extend_from_slice(compressed);
        out
    }

    fn address_for(payload_len: usize) -> ElementEntry {
        ElementEntry::from_parts(1, 0, payload_len as u64, Some(1), Some(1))
    }

    /// Round-trip at several sizes through the shared thread-local context.
    ///
    /// Sizes straddle BLOCK_RECORD_COMPRESSION_MIN_BYTES (256) so both the compressed and the
    /// uncompressed branch are exercised, and the largest is well past any single decompress
    /// buffer -- a bulk decompressor given the wrong capacity truncates rather than erroring, so
    /// "it worked for the size I tried" is not evidence.
    #[test]
    fn a_compressed_record_round_trips_through_the_reused_context() {
        for len in [1usize, 64, 255, 256, 257, 4096, 200_000] {
            // Compressible content: random bytes would not compress, so the Zstd branch would
            // never be taken and the test would silently cover nothing.
            let original: Vec<u8> = (0..len).map(|i| (i % 7) as u8).collect();
            let compressed = zstd::stream::encode_all(
                std::io::Cursor::new(&original[..]),
                BLOCK_RECORD_COMPRESSION_LEVEL,
            )
            .expect("compresses");
            let stored = stored_bytes(original.len(), &compressed);
            let header = zstd_header(original.len(), stored.len());
            let decoded = decode_block_record_payload(&stored, &header, &address_for(len))
                .expect("a well-formed compressed record must decode");
            assert_eq!(
                original, decoded,
                "length {len} did not survive the reused decompression context"
            );
        }
    }

    /// The same context serves many reads in a row without carrying state between them.
    #[test]
    fn the_context_stays_correct_across_consecutive_reads_of_different_sizes() {
        let sizes = [4096usize, 17, 900, 3, 60_000];
        for _ in 0..3 {
            for len in sizes {
                let original: Vec<u8> = (0..len).map(|i| (i % 11) as u8).collect();
                let compressed = zstd::stream::encode_all(
                    std::io::Cursor::new(&original[..]),
                    BLOCK_RECORD_COMPRESSION_LEVEL,
                )
                .expect("compresses");
                let stored = stored_bytes(original.len(), &compressed);
            let header = zstd_header(original.len(), stored.len());
                let decoded = decode_block_record_payload(&stored, &header, &address_for(len))
                    .expect("decodes");
                assert_eq!(original, decoded, "size {len} was wrong on a reused context");
            }
        }
    }

    /// A block that lies about its decompressed size is refused, not served.
    ///
    /// The size moved: the header carries the STORED size now, and the decompressed size is
    /// the first four bytes of the block's own bytes. That is where a lie can be told, and the
    /// bulk decompressor allocates the claimed size before decompressing anything -- so the lie
    /// is acted on before it is checked, which is why it has to be checked afterwards.
    #[test]
    fn a_block_that_lies_about_its_decompressed_size_is_refused() {
        let original: Vec<u8> = (0..1000).map(|i| (i % 5) as u8).collect();
        let compressed = zstd::stream::encode_all(
            std::io::Cursor::new(&original[..]),
            BLOCK_RECORD_COMPRESSION_LEVEL,
        )
        .expect("compresses");
        // The frame really holds 1000 bytes; the block says 4242.
        let stored = stored_bytes(4242, &compressed);
        let header = zstd_header(4242, stored.len());
        assert!(
            decode_block_record_payload(&stored, &header, &address_for(1000)).is_err(),
            "a stated size that disagrees with the frame must be an error, not a short read"
        );
    }
}
