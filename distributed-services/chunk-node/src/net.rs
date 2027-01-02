// SPDX-License-Identifier: Apache-2.0
//! Just enough HTTP/1.1 for nodes to talk to each other and to the metaserver: one request a
//! connection, bodies sized by Content-Length.
use std::io::{BufRead, BufReader, Error, Read, Result, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

const BODY_MAX: usize = 9 * 1024 * 1024;

pub struct Reply {
    pub code: u16,
    pub body: Vec<u8>,
}

impl Reply {
    pub fn new(code: u16, body: impl Into<Vec<u8>>) -> Self {
        Reply { code, body: body.into() }
    }
}

/// The first line and the body of a message.
fn read_message(stream: &mut impl Read) -> Result<(String, Vec<u8>)> {
    let mut reader = BufReader::new(stream.take((BODY_MAX + 16 * 1024) as u64));
    let mut first = String::new();
    reader.read_line(&mut first)?;
    let mut length = None;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 || line.trim().is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse::<usize>().ok();
            }
        }
    }
    let mut body = Vec::new();
    match length {
        Some(length) if length > BODY_MAX => return Err(Error::other("body too large")),
        Some(length) => {
            body.resize(length, 0);
            reader.read_exact(&mut body)?;
        }
        // Only an answer may end with the connection instead.
        None if first.starts_with("HTTP/") => {
            reader.read_to_end(&mut body)?;
        }
        None => {}
    }
    Ok((first, body))
}

fn open(address: &str) -> Result<TcpStream> {
    let target = address.to_socket_addrs()?.next().ok_or_else(|| Error::other("no address"))?;
    let stream = TcpStream::connect_timeout(&target, Duration::from_secs(1))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    Ok(stream)
}

pub fn request(method: &str, address: &str, path: &str, body: &[u8], token: Option<&str>) -> Result<Reply> {
    let mut stream = open(address)?;
    let authorization = token.map_or_else(String::new, |t| format!("Authorization: Bearer {t}\r\n"));
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Type: application/json\r\n\
         {authorization}Content-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes())?;
    stream.write_all(body)?;
    let (first, body) = read_message(&mut stream)?;
    let code = first.split_whitespace().nth(1).and_then(|c| c.parse().ok())
        .ok_or_else(|| Error::other("not an HTTP answer"))?;
    Ok(Reply { code, body })
}

pub fn answer(mut stream: TcpStream, serve: impl FnOnce(&str, &str, &[u8]) -> Reply) {
    let timeouts = stream.set_read_timeout(Some(Duration::from_secs(5)))
        .and_then(|()| stream.set_write_timeout(Some(Duration::from_secs(5))));
    if timeouts.is_err() {
        return;
    }
    let Ok((first, body)) = read_message(&mut stream) else { return };
    let mut words = first.split_whitespace();
    let (Some(method), Some(path)) = (words.next(), words.next()) else { return };
    let reply = serve(method, path, &body);
    let head = format!("HTTP/1.1 {} X\r\nConnection: close\r\nContent-Length: {}\r\n\r\n", reply.code, reply.body.len());
    // The peer may be gone; there is nobody to tell.
    let _ = stream.write_all(head.as_bytes()).and_then(|()| stream.write_all(&reply.body));
}
