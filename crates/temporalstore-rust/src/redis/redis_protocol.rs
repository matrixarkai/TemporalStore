// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::io::{self, BufRead, Read, Write};

/// The most arguments one command may carry (the bound Redis itself puts on a multibulk).
pub const MAX_COMMAND_ARGS: usize = 1024 * 1024;
/// The most bytes one argument may carry. Smaller than Redis's 512 MiB: a value this store keeps
/// in one record is far below it, and the argument is held whole in memory while it is read.
pub const MAX_BULK_BYTES: usize = 128 * 1024 * 1024;
/// The longest header line (a `*N`, a `$N`, or a whole inline command) that is read.
pub const MAX_LINE_BYTES: usize = 64 * 1024;
/// A bulk's storage grows with the bytes that have ARRIVED, up to this much at a time, so a
/// length a client only claims costs nothing it did not send.
const BULK_READ_STEP: usize = 1024 * 1024;

#[derive(Debug, Clone, PartialEq)]
pub enum RespValue {
    SimpleString(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Vec<RespValue>),
}

impl RespValue {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.write_to(&mut out).expect("vec write cannot fail");
        out
    }

    fn write_to(&self, writer: &mut impl Write) -> io::Result<()> {
        match self {
            RespValue::SimpleString(value) => write!(writer, "+{value}\r\n"),
            RespValue::Error(value) => write!(writer, "-{value}\r\n"),
            RespValue::Integer(value) => write!(writer, ":{value}\r\n"),
            RespValue::Bulk(Some(value)) => {
                write!(writer, "${}\r\n", value.len())?;
                writer.write_all(value)?;
                writer.write_all(b"\r\n")
            }
            RespValue::Bulk(None) => writer.write_all(b"$-1\r\n"),
            RespValue::Array(values) => {
                write!(writer, "*{}\r\n", values.len())?;
                for value in values {
                    value.write_to(writer)?;
                }
                Ok(())
            }
        }
    }
}

pub fn read_command(reader: &mut impl BufRead) -> io::Result<Option<Vec<Vec<u8>>>> {
    let Some(mut first) = read_bounded_line(reader)? else {
        return Ok(None);
    };
    trim_crlf(&mut first);
    if first.is_empty() {
        return Ok(Some(Vec::new()));
    }
    if first[0] != b'*' {
        return Ok(Some(split_inline(&first)));
    }
    let count = parse_prefixed_number(&first, b'*')?;
    if count > MAX_COMMAND_ARGS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "too many arguments in command",
        ));
    }
    // The count is the client's claim: reserve for what is plausible, grow with what arrives.
    let mut args = Vec::with_capacity(count.min(64));
    for _ in 0..count {
        let mut len_line = read_bounded_line(reader)?.unwrap_or_default();
        trim_crlf(&mut len_line);
        let len = parse_prefixed_number(&len_line, b'$')?;
        if len > MAX_BULK_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "bulk string exceeds maximum length",
            ));
        }
        let mut value = Vec::with_capacity((len + 2).min(BULK_READ_STEP));
        let mut remaining = len + 2;
        while remaining > 0 {
            let step = remaining.min(BULK_READ_STEP);
            let before = value.len();
            (&mut *reader).take(step as u64).read_to_end(&mut value)?;
            if value.len() == before {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "bulk string ended before its length",
                ));
            }
            remaining -= value.len() - before;
        }
        if &value[len..] != b"\r\n" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "bad bulk string terminator",
            ));
        }
        value.truncate(len);
        args.push(value);
    }
    Ok(Some(args))
}

/// One line, ended by `\n` or by end of input, never longer than `MAX_LINE_BYTES`. `None` is a
/// clean end of input before any byte. A line that is still going at the bound is refused: a peer
/// that never sends a newline would otherwise be buffered without limit.
fn read_bounded_line(reader: &mut impl BufRead) -> io::Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    let read = (&mut *reader)
        .take(MAX_LINE_BYTES as u64 + 1)
        .read_until(b'\n', &mut line)?;
    if read == 0 {
        return Ok(None);
    }
    if line.len() > MAX_LINE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "protocol line exceeds maximum length",
        ));
    }
    Ok(Some(line))
}

fn parse_prefixed_number(line: &[u8], prefix: u8) -> io::Result<usize> {
    if !line.starts_with(&[prefix]) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected RESP prefix",
        ));
    }
    std::str::from_utf8(&line[1..])
        .ok()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad RESP length"))
}

fn split_inline(line: &[u8]) -> Vec<Vec<u8>> {
    String::from_utf8_lossy(line)
        .split_whitespace()
        .map(|part| part.as_bytes().to_vec())
        .collect()
}

fn trim_crlf(value: &mut Vec<u8>) {
    while value
        .last()
        .is_some_and(|byte| *byte == b'\n' || *byte == b'\r')
    {
        value.pop();
    }
}

#[cfg(test)]
mod intake_bound_tests {
    use super::*;
    use std::io::Cursor;

    fn read(bytes: &[u8]) -> io::Result<Option<Vec<Vec<u8>>>> {
        read_command(&mut Cursor::new(bytes.to_vec()))
    }

    #[test]
    fn an_ordinary_command_is_read_unchanged() {
        assert_eq!(
            read(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\nvv\r\n").unwrap(),
            Some(vec![b"SET".to_vec(), b"k".to_vec(), b"vv".to_vec()])
        );
        assert_eq!(read(b"PING\r\n").unwrap(), Some(vec![b"PING".to_vec()]));
        // A multi-megabyte argument crosses the read step and still arrives whole.
        let mut big = format!("*2\r\n$3\r\nSET\r\n${}\r\n", 3 * 1024 * 1024 + 17).into_bytes();
        big.extend(std::iter::repeat(b'x').take(3 * 1024 * 1024 + 17));
        big.extend_from_slice(b"\r\n");
        let command = read(&big).unwrap().unwrap();
        assert_eq!(command[1].len(), 3 * 1024 * 1024 + 17);
    }

    #[test]
    fn a_claimed_length_beyond_the_bound_is_refused_before_any_allocation() {
        let error = read(b"*1\r\n$4000000000\r\n").unwrap_err();
        assert!(error.to_string().contains("bulk string exceeds maximum"), "{error}");
        let at_bound = format!("*1\r\n${}\r\n", MAX_BULK_BYTES + 1);
        assert!(read(at_bound.as_bytes()).is_err());
    }

    #[test]
    fn a_claimed_count_beyond_the_bound_is_refused() {
        let error = read(b"*4000000000\r\n").unwrap_err();
        assert!(error.to_string().contains("too many arguments"), "{error}");
        assert!(read(format!("*{}\r\n", MAX_COMMAND_ARGS + 1).as_bytes()).is_err());
    }

    #[test]
    fn a_claimed_length_the_peer_never_sends_ends_in_eof_not_a_giant_buffer() {
        // 100 MiB claimed (inside the bound), 5 bytes sent: the read ends at the data.
        let error = read(b"*1\r\n$104857600\r\nhello").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof, "{error}");
    }

    #[test]
    fn a_line_that_never_ends_is_refused_at_the_line_bound() {
        let endless = vec![b'a'; MAX_LINE_BYTES + 10];
        let error = read(&endless).unwrap_err();
        assert!(error.to_string().contains("line exceeds maximum"), "{error}");
        // The same size as a legal inline command that ends in time is still read.
        let mut ok = vec![b'a'; MAX_LINE_BYTES - 2];
        ok.extend_from_slice(b"\r\n");
        assert_eq!(read(&ok).unwrap().unwrap().len(), 1);
    }
}
