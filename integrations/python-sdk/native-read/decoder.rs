// SPDX-License-Identifier: Apache-2.0
use prost::{
    encoding::{decode_varint, encoded_len_varint},
    Message,
};

const FRAGMENT_BYTES: usize = 512 * 1024;

#[derive(Clone, Message)]
struct Status {
    #[prost(bool, tag = "1")]
    ok: bool,
}

#[derive(Clone, Message)]
struct Row {
    #[prost(message, optional, tag = "1")]
    status: Option<Status>,
    #[prost(bool, tag = "2")]
    value_present: bool,
    #[prost(uint32, tag = "3")]
    value_bytes: u32,
}

#[derive(Clone, Message)]
struct Metadata {
    #[prost(oneof = "Part", tags = "1, 2")]
    part: Option<Part>,
}

#[derive(Clone, prost::Oneof)]
enum Part {
    #[prost(message, tag = "1")]
    Status(Status),
    #[prost(message, tag = "2")]
    Row(Row),
}

type DecodeResult<T> = Result<T, &'static str>;

#[derive(Default)]
pub(crate) struct Decoder {
    header: [u8; 5],
    header_used: usize,
    metadata: Vec<u8>,
    row: usize,
    value_size: usize,
    value_offset: usize,
    fragment: usize,
    remaining: usize,
    prefix: [u8; 4],
    prefix_used: usize,
    prefix_size: usize,
    has_status: bool,
    copy_value: bool,
}

impl Decoder {
    pub(crate) fn feed(
        &mut self,
        mut source: &[u8],
        buffers: &mut [&mut [u8]],
        hits: &mut [u8],
    ) -> DecodeResult<()> {
        while !source.is_empty() {
            if self.header_used < self.header.len() {
                fill(&mut self.header, &mut self.header_used, &mut source);
                if self.header_used < self.header.len() {
                    return Ok(());
                }
                self.begin_frame()?;
            }
            if self.prefix_used < self.prefix_size {
                self.remaining -= fill(
                    &mut self.prefix[..self.prefix_size],
                    &mut self.prefix_used,
                    &mut source,
                );
                if self.prefix_used < self.prefix_size {
                    return Ok(());
                }
                let mut prefix = &self.prefix[1..self.prefix_size];
                if self.prefix[0] != 26
                    || decode_varint(&mut prefix).ok() != Some(self.fragment as u64)
                    || !prefix.is_empty()
                {
                    return Err("invalid string payload field");
                }
            }
            let count = self.remaining.min(source.len());
            if self.fragment != 0 {
                let end = self.value_offset + count;
                if self.copy_value {
                    buffers[self.row][self.value_offset..end].copy_from_slice(&source[..count]);
                }
                self.value_offset = end;
            } else {
                self.metadata.extend_from_slice(&source[..count]);
            }
            self.remaining -= count;
            source = &source[count..];
            if self.remaining != 0 {
                continue;
            }
            if self.fragment == 0 {
                self.finish_metadata(buffers, hits)?;
            } else if self.value_offset == self.value_size {
                self.row += 1;
            }
            self.header_used = 0;
        }
        Ok(())
    }

    fn begin_frame(&mut self) -> DecodeResult<()> {
        if self.header[0] != 0 {
            return Err("compressed string read frame");
        }
        self.remaining = u32::from_be_bytes(self.header[1..].try_into().unwrap()) as usize;
        self.fragment = (self.value_size - self.value_offset).min(FRAGMENT_BYTES);
        self.prefix_used = 0;
        self.prefix_size = 0;
        if self.fragment != 0 {
            self.prefix_size = 1 + encoded_len_varint(self.fragment as u64);
            if self.remaining != self.prefix_size + self.fragment {
                return Err("incorrect string payload frame length");
            }
        } else if self.remaining == 0 || self.remaining > 64 * 1024 {
            return Err("incorrect string metadata frame length");
        }
        self.metadata.clear();
        Ok(())
    }

    fn finish_metadata(&mut self, buffers: &[&mut [u8]], hits: &mut [u8]) -> DecodeResult<()> {
        let metadata =
            Metadata::decode(self.metadata.as_slice()).map_err(|_| "invalid string metadata")?;
        match metadata.part {
            Some(Part::Status(status)) if !self.has_status && status.ok => self.has_status = true,
            Some(Part::Row(row)) if self.has_status && self.row < buffers.len() => {
                if !row.status.is_some_and(|status| status.ok)
                    || (!row.value_present && row.value_bytes != 0)
                {
                    return Err("failed string row");
                }
                self.value_size = row.value_bytes as usize;
                self.value_offset = 0;
                self.copy_value = row.value_present
                    && self.value_size != 0
                    && self.value_size == buffers[self.row].len();
                hits[self.row] = u8::from(self.copy_value);
                if self.value_size == 0 {
                    self.row += 1;
                }
            }
            _ => return Err("unexpected string metadata"),
        }
        Ok(())
    }

    pub(crate) fn finish(self, count: usize) -> DecodeResult<()> {
        if !self.has_status || self.header_used != 0 || self.row != count {
            return Err("incomplete string read");
        }
        Ok(())
    }
}

fn fill(target: &mut [u8], used: &mut usize, source: &mut &[u8]) -> usize {
    let count = source.len().min(target.len() - *used);
    target[*used..*used + count].copy_from_slice(&source[..count]);
    *source = &source[count..];
    *used += count;
    count
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(output: &mut Vec<u8>, payload: &[u8]) {
        output.push(0);
        output.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        output.extend_from_slice(payload);
    }

    fn batch() -> Vec<u8> {
        let mut output = Vec::new();
        let ok = Status { ok: true };
        frame(
            &mut output,
            &Metadata {
                part: Some(Part::Status(ok.clone())),
            }
            .encode_to_vec(),
        );
        for (present, value) in [
            (true, b"abc".as_slice()),
            (false, b"".as_slice()),
            (true, b"long".as_slice()),
        ] {
            frame(
                &mut output,
                &Metadata {
                    part: Some(Part::Row(Row {
                        status: Some(ok.clone()),
                        value_present: present,
                        value_bytes: value.len() as u32,
                    })),
                }
                .encode_to_vec(),
            );
            if !value.is_empty() {
                let mut data = vec![26, value.len() as u8];
                data.extend_from_slice(value);
                frame(&mut output, &data);
            }
        }
        output
    }

    #[test]
    fn splits_every_boundary_and_skips_missing_or_mismatched_values() {
        let wire = batch();
        for boundary in 0..=wire.len() {
            let (mut exact, mut miss, mut wrong) = ([0; 3], [7; 2], [8; 3]);
            let mut destinations: [&mut [u8]; 3] = [&mut exact, &mut miss, &mut wrong];
            let mut hits = [0; 3];
            let mut decoder = Decoder::default();
            decoder
                .feed(&wire[..boundary], &mut destinations, &mut hits)
                .unwrap();
            decoder
                .feed(&wire[boundary..], &mut destinations, &mut hits)
                .unwrap();
            decoder.finish(3).unwrap();
            assert_eq!(hits, [1, 0, 0]);
            assert_eq!(exact, *b"abc");
            assert_eq!(miss, [7; 2]);
            assert_eq!(wrong, [8; 3]);
        }
    }

    #[test]
    fn rejects_compressed_oversized_and_wrong_field_frames() {
        let cases = [vec![1, 0, 0, 0, 4, 10, 2, 8, 1], vec![0, 0, 1, 0, 1], {
            let mut wire = batch();
            let data = wire.iter().position(|byte| *byte == 26).unwrap();
            wire[data] = 34;
            wire
        }];
        for bytes in cases {
            let mut destinations: [&mut [u8]; 3] = [&mut [0; 3], &mut [], &mut []];
            assert!(Decoder::default()
                .feed(&bytes, &mut destinations, &mut [0; 3])
                .is_err());
        }
    }

    #[test]
    fn rejects_every_truncation_and_trailing_message() {
        let wire = batch();
        let mut destinations: [&mut [u8]; 3] = [&mut [0; 3], &mut [], &mut []];
        for end in 0..wire.len() {
            let mut decoder = Decoder::default();
            decoder
                .feed(&wire[..end], &mut destinations, &mut [0; 3])
                .unwrap();
            assert!(decoder.finish(3).is_err(), "accepted truncation at {end}");
        }
        let mut decoder = Decoder::default();
        let mut hits = [0; 3];
        decoder.feed(&wire, &mut destinations, &mut hits).unwrap();
        assert!(decoder.feed(&wire, &mut destinations, &mut hits).is_err());
    }
}
