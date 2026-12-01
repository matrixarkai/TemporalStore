// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! ONE LOG: A BUFFER, A DURABILITY BARRIER, PIECES, AND A TAIL SCAN.
//!
//! The write path, in the order of the followed design:
//!
//! * `append_pieces` frames one record into the in-memory buffer (record header, payload, and a
//!   block footer each time a 128 KiB block fills -- the bytes of [`crate::stream_format`]) and
//!   returns the record's offset. It writes nothing unless the buffer has reached the flush batch.
//! * A flush appends the WHOLE buffer to the current piece in one store append. One flush runs at
//!   a time (the log's lock is held across it), so the durable length only grows in order.
//! * `commit` flushes and returns once its records are durable.
//! * Before a flush that would take the piece past its size, and after any failed append, the
//!   current piece is SEALED and a new one started at the durable length. The new piece's header
//!   lists every earlier live piece with its exact end, so bytes a failed append left past that end
//!   are never read.
//! * Starting a piece is also when space comes back: earlier sealed pieces that are old enough and
//!   far enough behind the truncation mark move to the obsolete list, and the pieces the previous
//!   header already called obsolete are deleted.
//!
//! Opening a log for writing lists its pieces, deletes half-installed ones, seals the newest and
//! scans it for its last whole record, then starts a new piece there. It never appends to a piece
//! a previous writer had open.

use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use prost::Message;

use crate::stream_format::{
    footer_bytes, header_block, read_varint32, record_header, stream_crc, BlobHeader, BlobInfo,
    BlockFooter, BLOCK_SIZE, FOOTER_SIZE, MAGIC, PROTO_HEADER_SIZE, VERSION,
};

use super::piece_store::{PieceStore, PIECE_SUFFIX, PIECE_TMP_SUFFIX};
use super::{DurableLog, LogError, LogFence, LogOptions, LogResult, LogStats};

const BS: u64 = BLOCK_SIZE as u64;
const FS: u64 = FOOTER_SIZE as u64;
/// Attempts at one flush, each on a fresh piece after the first fails.
const FLUSH_ATTEMPTS: usize = 3;

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

fn piece_name(id: u64) -> String {
    format!("piece-{id:010}{PIECE_SUFFIX}")
}

fn parse_piece(name: &str) -> Option<(u64, bool)> {
    let rest = name.strip_prefix("piece-")?;
    if let Some(id) = rest.strip_suffix(PIECE_SUFFIX) {
        return id.parse().ok().map(|id| (id, false));
    }
    rest.strip_suffix(PIECE_TMP_SUFFIX)?.parse().ok().map(|id| (id, true))
}

fn corrupt(what: impl Into<String>, detail: impl Into<String>) -> LogError {
    LogError::Corrupt { what: what.into(), detail: detail.into() }
}

/// One piece as a reader needs it: where its log bytes sit in the piece and where they end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogPiece {
    pub id: u64,
    /// Log offset of the piece's first data byte.
    pub start_offset: u64,
    /// Piece offset of that byte (the header block's size).
    pub data_start: u64,
    /// Log offset one past the piece's last readable byte (`u64::MAX`: still being written).
    pub end_offset: u64,
}

/// What a follower needs to read a writer's log: its live pieces and its durable length.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogTail {
    pub pieces: Vec<LogPiece>,
    pub durable_length: u64,
    pub truncated_offset: u64,
}

/// The write position state, recovered by a tail scan and carried across pieces.
#[derive(Debug, Clone, Copy, Default)]
struct Position {
    length: u64,
    block_crc: u32,
    sequence: u64,
    truncated: u64,
}

struct State {
    closed: bool,
    stale: bool,
    /// The newest piece's header (the log's manifest) and the piece being appended to.
    header: BlobHeader,
    piece_key: String,
    piece_physical: u64,
    /// Everything appended so far, and the part of it on the store.
    incoming: Position,
    durable: Position,
    buffer: Vec<u8>,
    /// Pieces readable by `read_at` and `records`, oldest first. The last is the current one.
    pieces: Vec<LogPiece>,
}

struct Inner {
    store: Arc<dyn PieceStore>,
    fence: LogFence,
    name: String,
    options: LogOptions,
    state: Mutex<State>,
}

pub(super) struct Log {
    inner: Arc<Inner>,
}

pub(super) fn open(
    store: Arc<dyn PieceStore>,
    fence: LogFence,
    name: String,
    options: LogOptions,
) -> LogResult<Arc<dyn DurableLog>> {
    let read_only = options.read_only;
    let interval = options.flush_interval;
    let inner = Arc::new(Inner {
        store,
        fence,
        name,
        options,
        state: Mutex::new(State {
            closed: false,
            stale: false,
            header: BlobHeader::default(),
            piece_key: String::new(),
            piece_physical: 0,
            incoming: Position::default(),
            durable: Position::default(),
            buffer: Vec::new(),
            pieces: Vec::new(),
        }),
    });
    if read_only {
        inner.load_read_only()?;
    } else {
        inner.load_writer()?;
        if let Some(interval) = interval {
            spawn_flush_loop(Arc::downgrade(&inner), interval);
        }
    }
    Ok(Arc::new(Log { inner }))
}

/// Buffered records are flushed this often even if nobody commits, as the followed design's
/// aggregate-flush loop does. It ends when the log is dropped or closed.
fn spawn_flush_loop(inner: Weak<Inner>, interval: Duration) {
    std::thread::Builder::new()
        .name("log-flush".to_string())
        .spawn(move || loop {
            std::thread::sleep(interval);
            let Some(inner) = inner.upgrade() else { return };
            let mut state = inner.lock();
            if state.closed {
                return;
            }
            if !state.buffer.is_empty() && !state.stale {
                let _ = inner.flush(&mut state);
            }
        })
        .expect("the log flush thread starts");
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("log state poisoned")
    }

    fn key(&self, piece: &str) -> String {
        format!("{}{piece}", self.name)
    }

    /// The installed pieces, oldest first; half-installed ones are reported separately.
    fn list_pieces(&self) -> LogResult<(Vec<u64>, Vec<u64>)> {
        let mut data = Vec::new();
        let mut tmp = Vec::new();
        for name in self.store.list(&self.name)? {
            match parse_piece(&name) {
                Some((id, false)) => data.push(id),
                Some((id, true)) => tmp.push(id),
                None => {}
            }
        }
        data.sort_unstable();
        Ok((data, tmp))
    }

    fn read_header(&self, key: &str) -> LogResult<(BlobHeader, u64)> {
        let head = self.store.read(key, 0, PROTO_HEADER_SIZE)?;
        let proto_size = u32::from_le_bytes(head[0..4].try_into().unwrap()) as usize;
        let stored = u32::from_le_bytes(head[4..8].try_into().unwrap());
        let proto = self.store.read(key, PROTO_HEADER_SIZE as u64, proto_size)?;
        if stream_crc(0, &proto) != stored {
            return Err(corrupt(key, "the piece header checksum does not match"));
        }
        let header = BlobHeader::decode(proto.as_slice()).map_err(|e| corrupt(key, e.to_string()))?;
        if header.magic != MAGIC {
            return Err(corrupt(key, format!("piece magic {:#x}", header.magic)));
        }
        let data_start = crate::stream_format::header_block_size(proto_size, header.start_offset) as u64;
        Ok((header, data_start))
    }

    fn piece_from_info(info: &BlobInfo) -> LogPiece {
        LogPiece {
            id: info.blob_id,
            start_offset: info.start_offset,
            data_start: info.blob_start_offset,
            end_offset: info.end_offset,
        }
    }

    fn load_writer(&self) -> LogResult<()> {
        let (data, tmp) = self.list_pieces()?;
        for id in tmp {
            self.store.delete(&self.fence, &self.key(&format!("piece-{id:010}{PIECE_TMP_SUFFIX}")))?;
        }
        let mut state = self.lock();
        let (mut live, obsolete, position, next_id) = match data.last() {
            None => (Vec::new(), Vec::new(), Position::default(), 1),
            Some(&last) => {
                let key = self.key(&piece_name(last));
                // Sealing can fail (the store may refuse a second seal); the scan below is what
                // decides where the log ends, so the seal's outcome is not.
                if let Err(error) = self.store.seal(&self.fence, &key) {
                    if matches!(error, LogError::Fenced { .. }) {
                        return Err(error);
                    }
                }
                let (header, data_start) = self.read_header(&key)?;
                let position = self.scan_tail(&key, &header, data_start)?;
                let mut live = header.data_blobs.clone();
                live.push(BlobInfo {
                    blob_id: last,
                    start_offset: header.start_offset,
                    blob_start_offset: data_start,
                    blob_end_offset: data_start + (position.length - header.start_offset),
                    end_record_sequence: position.sequence,
                    freeze_ms: now_ms(),
                    end_offset: position.length,
                    truncated_offset: position.truncated,
                });
                (live, header.obsolete_blobs.clone(), position, last + 1)
            }
        };
        state.incoming = position;
        state.durable = position;
        self.start_piece(&mut state, next_id, live, obsolete)
    }

    fn load_read_only(&self) -> LogResult<()> {
        let (data, _) = self.list_pieces()?;
        let mut state = self.lock();
        let Some(&last) = data.last() else { return Ok(()) };
        let key = self.key(&piece_name(last));
        let (header, data_start) = self.read_header(&key)?;
        let position = self.scan_tail(&key, &header, data_start)?;
        let mut pieces: Vec<LogPiece> = header.data_blobs.iter().map(Self::piece_from_info).collect();
        pieces.push(LogPiece {
            id: last,
            start_offset: header.start_offset,
            data_start,
            end_offset: position.length,
        });
        state.header = header;
        state.piece_key = key;
        state.pieces = pieces;
        state.incoming = position;
        state.durable = position;
        Ok(())
    }

    /// Seal nothing; write a new piece `id` whose header lists `live` and `obsolete`, after moving
    /// what may go from `live` to obsolete and deleting what was already obsolete.
    fn start_piece(
        &self,
        state: &mut State,
        id: u64,
        live: Vec<BlobInfo>,
        obsolete: Vec<BlobInfo>,
    ) -> LogResult<()> {
        let (live, obsolete) = self.reclaim(state.durable.truncated, live, obsolete);
        let key = self.key(&piece_name(id));
        let header = BlobHeader {
            blob_id: id,
            blob_name: piece_name(id).into_bytes(),
            timestamp_ms: now_ms(),
            start_record_sequence: state.durable.sequence,
            client_token: self.options.writer_token.clone(),
            data_blobs: live.clone(),
            start_offset: state.durable.length,
            prev_block_crc32c: state.durable.block_crc,
            truncated_offset: state.durable.truncated,
            obsolete_blobs: obsolete,
            ..BlobHeader::default()
        };
        let head = header_block(header.clone());
        let data_start = head.len() as u64;
        if let Err(error) = self.store.install(&self.fence, &key, &head) {
            if matches!(error, LogError::Fenced { .. }) {
                state.stale = true;
            }
            return Err(error);
        }
        let mut pieces: Vec<LogPiece> = live.iter().map(Self::piece_from_info).collect();
        pieces.push(LogPiece { id, start_offset: header.start_offset, data_start, end_offset: u64::MAX });
        state.header = header;
        state.piece_key = key;
        state.piece_physical = data_start;
        state.pieces = pieces;
        Ok(())
    }

    /// The followed design's rule: from the oldest, a sealed piece becomes obsolete only if it
    /// is old enough, its end is at least the minimum distance behind the truncation mark, and two
    /// blocks behind it (a reader starting at the mark reads the previous block's footer). The
    /// first piece that fails stops the walk. Pieces already obsolete are deleted now; one that
    /// fails to delete stays obsolete for the next try.
    fn reclaim(
        &self,
        truncated: u64,
        live: Vec<BlobInfo>,
        obsolete: Vec<BlobInfo>,
    ) -> (Vec<BlobInfo>, Vec<BlobInfo>) {
        let now = now_ms();
        let min_age_ms = self.options.reclaim_min_age.as_millis() as u64;
        let mut new_obsolete = Vec::new();
        let mut keep = Vec::new();
        let mut walking = true;
        for info in live {
            let eligible = walking
                && info.freeze_ms != 0
                && info.freeze_ms + min_age_ms <= now
                && info.end_offset + self.options.reclaim_min_gap <= truncated
                && info.end_offset + 2 * BS <= truncated;
            if eligible {
                new_obsolete.push(info);
            } else {
                walking = false;
                keep.push(info);
            }
        }
        for info in obsolete {
            let key = self.key(&piece_name(info.blob_id));
            if self.store.delete(&self.fence, &key).is_err() {
                new_obsolete.push(info);
            }
        }
        new_obsolete.sort_by_key(|info| info.blob_id);
        (keep, new_obsolete)
    }

    /// Seal the current piece at the durable length and start the next one.
    fn roll(&self, state: &mut State) -> LogResult<()> {
        let current = state.header.clone();
        if let Err(error) = self.store.seal(&self.fence, &state.piece_key) {
            if matches!(error, LogError::Fenced { .. }) {
                state.stale = true;
                return Err(error);
            }
        }
        let data_start = state.pieces.last().map(|p| p.data_start).unwrap_or(0);
        let mut live = current.data_blobs.clone();
        live.push(BlobInfo {
            blob_id: current.blob_id,
            start_offset: current.start_offset,
            blob_start_offset: data_start,
            blob_end_offset: data_start + (state.durable.length - current.start_offset),
            end_record_sequence: state.durable.sequence,
            freeze_ms: now_ms(),
            end_offset: state.durable.length,
            truncated_offset: state.durable.truncated,
        });
        self.start_piece(state, current.blob_id + 1, live, current.obsolete_blobs.clone())
    }

    /// Append the whole buffer to the store.
    fn flush(&self, state: &mut State) -> LogResult<()> {
        if state.stale {
            return Err(LogError::Stale);
        }
        if state.buffer.is_empty() {
            return Ok(());
        }
        let size = state.buffer.len() as u64;
        let written_since_header = state.piece_physical - state.pieces.last().map(|p| p.data_start).unwrap_or(0);
        if written_since_header > 0 && state.piece_physical + size > self.options.max_piece_bytes {
            self.roll(state)?;
        }
        let mut last_error = None;
        for attempt in 0..FLUSH_ATTEMPTS {
            if attempt > 0 {
                self.roll(state)?;
            }
            match self.store.append(&state.piece_key, &state.buffer) {
                Ok(_) => {
                    let crossed = state.durable.length / BS != state.incoming.length / BS;
                    let truncated = if crossed { state.incoming.truncated } else { state.durable.truncated };
                    state.durable = Position { truncated, ..state.incoming };
                    state.piece_physical += size;
                    state.buffer.clear();
                    return Ok(());
                }
                Err(error @ LogError::Fenced { .. }) => {
                    state.stale = true;
                    return Err(error);
                }
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.expect("a failed flush has an error"))
    }

    /// Frame one record into the buffer: the followed design's fast path when it fits in the
    /// current block, otherwise header and payload spread over blocks with a footer each.
    fn frame(&self, state: &mut State, pieces: &[&[u8]]) -> u64 {
        let size: usize = pieces.iter().map(|p| p.len()).sum();
        let mut record_crc = 0_u32;
        for piece in pieces {
            record_crc = stream_crc(record_crc, piece);
        }
        let header = record_header(size, record_crc);
        let block_offset = (state.incoming.length % BS) as usize;
        let id;
        if header.len() + size + block_offset <= BLOCK_SIZE - FOOTER_SIZE {
            id = state.incoming.length;
            let mut crc = stream_crc(state.incoming.block_crc, &header);
            state.buffer.extend_from_slice(&header);
            for piece in pieces {
                crc = stream_crc(crc, piece);
                state.buffer.extend_from_slice(piece);
            }
            state.incoming.block_crc = crc;
            state.incoming.length += (header.len() + size) as u64;
        } else {
            let mut all: Vec<&[u8]> = Vec::with_capacity(pieces.len() + 1);
            all.push(&header);
            all.extend_from_slice(pieces);
            id = self.frame_across_blocks(state, &all, header.len() + size);
        }
        state.incoming.sequence += 1;
        id
    }

    fn frame_across_blocks(&self, state: &mut State, pieces: &[&[u8]], size: usize) -> u64 {
        let header_len = pieces[0].len();
        let mut id = state.incoming.length;
        let mut block_offset = (state.incoming.length % BS) as usize;
        let mut block_end = block_offset;
        if block_offset + header_len + FOOTER_SIZE > BLOCK_SIZE {
            let pad = BLOCK_SIZE - block_offset - FOOTER_SIZE;
            state.buffer.extend(std::iter::repeat_n(0_u8, pad));
            state.incoming.length += pad as u64;
            block_offset = BLOCK_SIZE - FOOTER_SIZE;
            id = state.incoming.length.div_ceil(BS) * BS;
        }
        let mut index = 0;
        let mut within = 0;
        let mut left = size;
        while left > 0 {
            if block_offset + FOOTER_SIZE == BLOCK_SIZE {
                let footer = BlockFooter {
                    magic: MAGIC,
                    version: VERSION,
                    timestamp_ms: now_ms(),
                    block_crc: state.incoming.block_crc,
                    block_number: state.incoming.length / BS,
                    block_end: block_end as u32,
                    last_record_offset: state.incoming.length,
                    last_record_left_size: if left < size { left as u32 } else { 0 },
                    last_record_sequence: state.incoming.sequence,
                    client_token: self.options.writer_token.clone(),
                    truncated_offset: state.incoming.truncated,
                };
                state.buffer.extend_from_slice(&footer_bytes(&footer));
                state.incoming.length += FS;
                block_offset = 0;
                block_end = 0;
                state.incoming.block_crc = 0;
                continue;
            }
            let piece = pieces[index];
            let take = (piece.len() - within).min(BLOCK_SIZE - FOOTER_SIZE - block_offset);
            let chunk = &piece[within..within + take];
            state.incoming.block_crc = stream_crc(state.incoming.block_crc, chunk);
            state.buffer.extend_from_slice(chunk);
            state.incoming.length += take as u64;
            within += take;
            block_offset += take;
            block_end += take;
            left -= take;
            if within == piece.len() {
                index += 1;
                within = 0;
            }
        }
        id
    }

    // ------------------------------------------------------------------ reading

    /// Raw log bytes `[offset, offset + len)` from the pieces, bounded by `limit`.
    fn read_raw(&self, pieces: &[LogPiece], limit: u64, offset: u64, len: usize) -> LogResult<Vec<u8>> {
        let first = pieces.first().map(|p| p.start_offset).unwrap_or(0);
        let end = offset.checked_add(len as u64).unwrap_or(u64::MAX);
        if offset < first || end > limit {
            return Err(LogError::OutOfRange { offset, first, end: limit });
        }
        let mut out = Vec::with_capacity(len);
        let mut at = offset;
        while at < end {
            let piece = pieces
                .iter()
                .rev()
                .find(|p| p.start_offset <= at)
                .ok_or(LogError::OutOfRange { offset: at, first, end: limit })?;
            let piece_end = piece.end_offset.min(limit);
            if at >= piece_end {
                return Err(LogError::OutOfRange { offset: at, first, end: limit });
            }
            let take = (end.min(piece_end) - at) as usize;
            let physical = piece.data_start + (at - piece.start_offset);
            out.extend(self.store.read(&self.key(&piece_name(piece.id)), physical, take)?);
            at += take as u64;
        }
        Ok(out)
    }

    /// The footer of the block holding `block_start - 1`, if it is readable.
    fn footer_before(&self, pieces: &[LogPiece], limit: u64, block_start: u64) -> Option<BlockFooter> {
        let slot = self.read_raw(pieces, limit, block_start - FS, FOOTER_SIZE).ok()?;
        decode_footer(&slot).ok()
    }

    /// The records with `start <= id <= end` among the readable bytes.
    fn records_in(
        &self,
        pieces: &[LogPiece],
        limit: u64,
        start: u64,
        end: u64,
    ) -> LogResult<Vec<(u64, Vec<u8>)>> {
        let first = pieces.first().map(|p| p.start_offset).unwrap_or(0);
        let start = start.max(first);
        // Find where a record begins at or before `start`: the start of the piece holding it, or
        // the first record of `start`'s block, which the previous block's footer locates.
        let piece_start = pieces.iter().rev().find(|p| p.start_offset <= start).map(|p| p.start_offset).unwrap_or(first);
        let block = start / BS * BS;
        let mut at = piece_start;
        if block > piece_start {
            if let Some(footer) = self.footer_before(pieces, limit, block) {
                let mut left = u64::from(footer.last_record_left_size);
                let mut position = block;
                while left > BS - FS {
                    left -= BS - FS;
                    position += BS;
                }
                at = (position + left).max(piece_start);
            }
        }
        let mut out = Vec::new();
        let mut reader = RecordReader { log: self, pieces, limit };
        while at < limit {
            match reader.next(at)? {
                Some((id, payload, next)) => {
                    if id > end {
                        break;
                    }
                    if id >= start {
                        out.push((id, payload));
                    }
                    at = next;
                }
                None => break,
            }
        }
        Ok(out)
    }

    /// Walk the newest piece from its start to its last whole record and return the position
    /// there. Footers are checked, and so is every record's checksum; the first thing that does
    /// not check ends the log.
    fn scan_tail(&self, key: &str, header: &BlobHeader, data_start: u64) -> LogResult<Position> {
        let physical_len = self.store.len(key)?;
        let limit = header.start_offset + physical_len.saturating_sub(data_start);
        let piece = LogPiece {
            id: header.blob_id,
            start_offset: header.start_offset,
            data_start,
            end_offset: limit,
        };
        let pieces = [piece];
        let mut position = Position {
            length: header.start_offset,
            block_crc: header.prev_block_crc32c,
            sequence: header.start_record_sequence,
            truncated: header.truncated_offset,
        };
        let mut reader = RecordReader { log: self, pieces: &pieces, limit };
        loop {
            match reader.next_checked(&mut position) {
                Ok(true) => continue,
                Ok(false) | Err(_) => break,
            }
        }
        Ok(position)
    }
}

fn decode_footer(slot: &[u8]) -> LogResult<BlockFooter> {
    let n = slot.len();
    let proto_len = u32::from_le_bytes(slot[n - 8..n - 4].try_into().unwrap()) as usize;
    let stored = u32::from_le_bytes(slot[n - 4..].try_into().unwrap());
    if proto_len + PROTO_HEADER_SIZE > FOOTER_SIZE {
        return Err(corrupt("footer", format!("claims {proto_len} bytes")));
    }
    let proto = &slot[n - PROTO_HEADER_SIZE - proto_len..n - PROTO_HEADER_SIZE];
    if stream_crc(0, proto) != stored {
        return Err(corrupt("footer", "checksum does not match"));
    }
    let footer = BlockFooter::decode(proto).map_err(|e| corrupt("footer", e.to_string()))?;
    if footer.magic != MAGIC {
        return Err(corrupt("footer", format!("magic {:#x}", footer.magic)));
    }
    Ok(footer)
}

/// Reads records forward over a set of pieces, stepping over padding and footers.
struct RecordReader<'a> {
    log: &'a Inner,
    pieces: &'a [LogPiece],
    limit: u64,
}

impl RecordReader<'_> {
    fn read(&self, at: u64, len: usize) -> LogResult<Vec<u8>> {
        self.log.read_raw(self.pieces, self.limit, at, len)
    }

    /// Where data stops in the block holding `at`: the footer's `block_end` if the block is
    /// complete, else the data area's end.
    fn block_data_end(&self, at: u64) -> LogResult<Option<u64>> {
        let block = at / BS * BS;
        let footer_at = block + BS - FS;
        if footer_at + FS > self.limit {
            return Ok(None);
        }
        let footer = decode_footer(&self.read(footer_at, FOOTER_SIZE)?)?;
        Ok(Some(block + u64::from(footer.block_end)))
    }

    /// Move `at` to where the next record header can start: over a footer, or over the padding
    /// a complete block leaves after its last record.
    fn settle(&self, mut at: u64) -> LogResult<u64> {
        loop {
            let in_block = at % BS;
            if in_block == BS - FS {
                if at + FS > self.limit {
                    return Ok(at);
                }
                decode_footer(&self.read(at, FOOTER_SIZE)?)?;
                at += FS;
                continue;
            }
            if let Some(data_end) = self.block_data_end(at)? {
                if at >= data_end {
                    at = at / BS * BS + BS - FS;
                    continue;
                }
            }
            return Ok(at);
        }
    }

    /// Read `len` payload bytes starting at `at`, skipping footers; returns the bytes and the
    /// offset after them.
    fn read_spanning(&self, mut at: u64, len: usize) -> LogResult<(Vec<u8>, u64)> {
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            if at % BS == BS - FS {
                decode_footer(&self.read(at, FOOTER_SIZE)?)?;
                at += FS;
                continue;
            }
            let room = (BS - FS - at % BS) as usize;
            let take = room.min(len - out.len());
            out.extend(self.read(at, take)?);
            at += take as u64;
        }
        Ok((out, at))
    }

    fn header_at(&self, at: u64) -> LogResult<Option<(u32, u32, u64)>> {
        let room = (BS - FS - at % BS).min(self.limit.saturating_sub(at)) as usize;
        if room == 0 {
            return Ok(None);
        }
        let probe = self.read(at, room.min(9))?;
        let Some((length, after)) = read_varint32(&probe, 0) else { return Ok(None) };
        if after + 4 > probe.len() {
            return Ok(None);
        }
        let crc = u32::from_le_bytes(probe[after..after + 4].try_into().unwrap());
        Ok(Some((length, crc, at + (after + 4) as u64)))
    }

    /// The record at or after `at`: `(id, payload, next)`, or `None` at the end.
    fn next(&mut self, at: u64) -> LogResult<Option<(u64, Vec<u8>, u64)>> {
        let at = self.settle(at)?;
        if at >= self.limit {
            return Ok(None);
        }
        let Some((length, crc, body)) = self.header_at(at)? else { return Ok(None) };
        if body + u64::from(length) > self.limit {
            return Ok(None);
        }
        let (payload, next) = self.read_spanning(body, length as usize)?;
        if stream_crc(0, &payload) != crc {
            return Err(corrupt(format!("record at {at}"), "checksum does not match"));
        }
        Ok(Some((at, payload, next)))
    }

    /// One step of the tail scan: advance `position` over one whole, checked record (and the
    /// footers and padding before it). `false` at the end.
    fn next_checked(&mut self, position: &mut Position) -> LogResult<bool> {
        let mut at = position.length;
        // Footers and padding first, folding their state into the position.
        loop {
            let in_block = at % BS;
            if in_block == BS - FS {
                if at + FS > self.limit {
                    return Ok(false);
                }
                let footer = decode_footer(&self.read(at, FOOTER_SIZE)?)?;
                position.truncated = position.truncated.max(footer.truncated_offset);
                at += FS;
                position.length = at;
                position.block_crc = 0;
                continue;
            }
            if let Some(data_end) = self.block_data_end(at)? {
                if at >= data_end {
                    at = at / BS * BS + BS - FS;
                    continue;
                }
            }
            break;
        }
        let Some((length, crc, body)) = self.header_at(at)? else { return Ok(false) };
        if body + u64::from(length) > self.limit {
            return Ok(false);
        }
        let header_bytes = self.read(at, (body - at) as usize)?;
        let (payload, next) = self.read_spanning(body, length as usize)?;
        if stream_crc(0, &payload) != crc {
            return Ok(false);
        }
        // Recompute the block checksum the way the writer kept it: every record byte in the
        // block, footers excluded, reset at each block boundary.
        let mut block_crc = stream_crc(position.block_crc, &header_bytes);
        let mut cursor = body;
        let mut rest: &[u8] = &payload;
        while !rest.is_empty() {
            if cursor % BS == BS - FS {
                cursor += FS;
                block_crc = 0;
                continue;
            }
            let take = ((BS - FS - cursor % BS) as usize).min(rest.len());
            block_crc = stream_crc(block_crc, &rest[..take]);
            rest = &rest[take..];
            cursor += take as u64;
        }
        position.block_crc = block_crc;
        position.length = next;
        position.sequence += 1;
        Ok(true)
    }
}

impl DurableLog for Log {
    fn append_pieces(&self, pieces: &[&[u8]]) -> LogResult<u64> {
        if self.inner.options.read_only {
            return Err(LogError::ReadOnly);
        }
        let mut state = self.inner.lock();
        if state.closed {
            return Err(LogError::Closed);
        }
        if state.stale {
            return Err(LogError::Stale);
        }
        let id = self.inner.frame(&mut state, pieces);
        if state.buffer.len() >= self.inner.options.flush_batch_bytes {
            self.inner.flush(&mut state)?;
        }
        Ok(id)
    }

    fn commit(&self) -> LogResult<()> {
        if self.inner.options.read_only {
            return Ok(());
        }
        let mut state = self.inner.lock();
        if state.stale {
            return Err(LogError::Stale);
        }
        self.inner.flush(&mut state)
    }

    fn truncate_before(&self, offset: u64) -> LogResult<()> {
        if self.inner.options.read_only {
            return Err(LogError::ReadOnly);
        }
        let mut state = self.inner.lock();
        let length = state.incoming.length;
        state.incoming.truncated = offset.max(state.incoming.truncated).min(length);
        Ok(())
    }

    fn read_at(&self, offset: u64, len: usize) -> LogResult<Vec<u8>> {
        let (pieces, limit) = {
            let state = self.inner.lock();
            (state.pieces.clone(), state.durable.length)
        };
        self.inner.read_raw(&pieces, limit, offset, len)
    }

    fn records(&self, start: u64, end: u64) -> LogResult<Vec<(u64, Vec<u8>)>> {
        let (pieces, limit) = {
            let state = self.inner.lock();
            (state.pieces.clone(), state.durable.length)
        };
        if start > end {
            return Ok(Vec::new());
        }
        self.inner.records_in(&pieces, limit, start, end)
    }

    fn stats(&self) -> LogStats {
        let state = self.inner.lock();
        LogStats {
            first_live_offset: state.incoming.truncated,
            usage_bytes: state.durable.length - state.durable.truncated.min(state.durable.length),
            length: state.incoming.length,
            durable_length: state.durable.length,
        }
    }

    fn export_tail(&self) -> LogTail {
        let state = self.inner.lock();
        LogTail {
            pieces: state.pieces.clone(),
            durable_length: state.durable.length,
            truncated_offset: state.durable.truncated,
        }
    }

    fn import_tail(&self, tail: &LogTail) -> LogResult<()> {
        if !self.inner.options.read_only {
            return Err(corrupt(&self.inner.name, "a writer does not adopt another writer's tail"));
        }
        let mut state = self.inner.lock();
        if tail.durable_length < state.durable.length {
            return Ok(());
        }
        state.pieces = tail.pieces.clone();
        state.durable.length = tail.durable_length;
        state.durable.truncated = tail.truncated_offset;
        state.incoming = state.durable;
        Ok(())
    }

    fn close(&self) -> LogResult<()> {
        let mut state = self.inner.lock();
        if state.closed {
            return Ok(());
        }
        let result = if self.inner.options.read_only || state.stale {
            Ok(())
        } else {
            self.inner.flush(&mut state)
        };
        state.closed = true;
        result
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        let _ = self.close();
    }
}
