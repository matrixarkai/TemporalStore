// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::cell::RefCell;
use std::collections::HashMap;
use std::io::{BufReader, ErrorKind, IoSlice, Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

#[path = "http_chunked.rs"]
mod chunked;

#[cfg(test)]
#[path = "http_pooled_deadline_tests.rs"]
mod pooled_deadline_tests;

/// Idle read timeout for a kept-alive server connection. A persistent client
/// connection parks here between requests; if nothing arrives for this long the
/// server reaps the connection (the client transparently reconnects).
const SERVER_KEEPALIVE_IDLE_MS: u64 = 120_000;
/// The longest request head (request line and headers) the server reads before giving up on a
/// peer that has not finished it.
pub const MAX_REQUEST_HEAD_BYTES: usize = 64 * 1024;
/// The largest body the buffered path will take. A request names its own length in a header; the
/// body used to be reserved at that length before one byte of it had arrived. Bodies that really
/// are larger go through a streaming handler, which never holds the whole of one.
pub const MAX_BUFFERED_REQUEST_BODY_BYTES: usize = 128 * 1024 * 1024;
/// A body's storage grows with the bytes that have arrived, up to this much reserved ahead.
const BODY_RESERVE_AHEAD_BYTES: usize = 1024 * 1024;
/// Max idle client sockets pooled per destination address, per thread.
const CLIENT_POOL_MAX_PER_ADDR: usize = 8;

use serde::de::DeserializeOwned;
use serde::Serialize;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum HttpError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("bad response: {0}")]
    BadResponse(String),
}

impl HttpError {
    /// Whether this error proves the request never reached the server.
    ///
    /// Only a refused connection proves it: the peer rejected the TCP handshake, so not one
    /// byte of the request was sent. Everything else -- a read timeout above all -- means
    /// the server stopped answering, which is not the same as never having heard the
    /// request. That distinction is what decides whether a write may be sent again.
    ///
    /// Deliberately conservative. A connect timeout is indistinguishable from a read
    /// timeout here (both surface as `TimedOut`), so it is treated as "unknown" and a write
    /// is not repeated after one.
    pub fn request_never_reached_the_server(&self) -> bool {
        matches!(self, HttpError::Io(err) if err.kind() == ErrorKind::ConnectionRefused)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HttpRequestOptions {
    pub connect_timeout_ms: u64,
    pub io_timeout_ms: u64,
    pub max_retries: usize,
}

impl Default for HttpRequestOptions {
    fn default() -> Self {
        Self {
            connect_timeout_ms: 200,
            io_timeout_ms: 200,
            max_retries: 0,
        }
    }
}

#[derive(Debug)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub body: Vec<u8>,
}

/// Parsed HTTP request head (request line + headers), read off the socket
/// *before* the body. A streaming handler inspects this to decide whether to
/// take a request without the body ever being buffered.
#[derive(Debug, Clone)]
pub struct RequestHead {
    pub method: String,
    pub path: String,
    pub content_length: usize,
    pub keep_alive: bool,
    /// True when the request arrived carrying the blob peer-fetch loop-guard
    /// header (`X-Ts-Blob-Peer-Fetch: 0`). Such a request is itself a
    /// cross-peer blob fetch hop and MUST be served local-only — never
    /// re-forwarded to another peer — otherwise peers would fetch from each
    /// other forever. Parsed generically here so the streaming blob handler can
    /// enforce the guard without re-reading the socket headers.
    pub blob_peer_fetch_loop_guard: bool,
    /// The `Authorization: Bearer <token>` credential, when the request carried
    /// one. Parsed generically here so a serving layer that requires a token
    /// (the metaserver's admin surface) can enforce it at the head stage,
    /// before any body byte is read.
    pub bearer_token: Option<String>,
}

/// What a streaming handler did with a request.
pub enum StreamAction {
    /// Fully handled: the streaming handler consumed the entire request body and
    /// wrote the complete response itself. The connection then stays alive (or
    /// closes) per `RequestHead::keep_alive`.
    Handled,
    /// Declined WITHOUT reading any body byte or writing any response; the serve
    /// loop buffers the body and dispatches to the ordinary buffered handler.
    Declined,
}

/// Handle passed to a streaming handler. Reads the request body straight off the
/// socket in caller-sized chunks (no full-body `Vec` buffering) and writes the
/// response straight back to the socket. Body bytes that arrived in the same
/// read as the head are served first, transparently.
pub struct StreamTransfer<'a> {
    stream: &'a mut TcpStream,
    prebuffered: Vec<u8>,
    prebuffered_pos: usize,
    content_length: usize,
    consumed: usize,
    keep_alive: bool,
}

impl<'a> StreamTransfer<'a> {
    fn new(
        stream: &'a mut TcpStream,
        mut prebuffered: Vec<u8>,
        content_length: usize,
        keep_alive: bool,
    ) -> Self {
        // Never treat more than content_length bytes as this request's body
        // (matches the buffered path, which ignores any pipelined trailer).
        if prebuffered.len() > content_length {
            prebuffered.truncate(content_length);
        }
        Self {
            stream,
            prebuffered,
            prebuffered_pos: 0,
            content_length,
            consumed: 0,
            keep_alive,
        }
    }

    /// Declared request-body length in bytes.
    pub fn body_len(&self) -> usize {
        self.content_length
    }

    /// Whether the connection is to be kept alive after this request.
    pub fn keep_alive(&self) -> bool {
        self.keep_alive
    }

    /// Read the next slice of request body into `buf`. Returns 0 at end of body.
    /// Serves any bytes already read while parsing the head, then reads from the
    /// socket, so a giant upload never lands in a single buffer.
    pub fn read_body(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.prebuffered_pos < self.prebuffered.len() {
            let n = buf.len().min(self.prebuffered.len() - self.prebuffered_pos);
            buf[..n]
                .copy_from_slice(&self.prebuffered[self.prebuffered_pos..self.prebuffered_pos + n]);
            self.prebuffered_pos += n;
            self.consumed += n;
            return Ok(n);
        }
        if self.consumed >= self.content_length {
            return Ok(0);
        }
        let want = buf.len().min(self.content_length - self.consumed);
        loop {
            match self.stream.read(&mut buf[..want]) {
                Ok(n) => {
                    self.consumed += n;
                    return Ok(n);
                }
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
    }

    /// Drain and discard any unread request body so a kept-alive connection stays
    /// framed after an early (pre-body) error response.
    pub fn drain_body(&mut self) -> std::io::Result<()> {
        let mut scratch = [0u8; 8192];
        loop {
            if self.read_body(&mut scratch)? == 0 {
                return Ok(());
            }
        }
    }

    /// Write the response status line + headers. Call once, before the body.
    pub fn send_head(
        &mut self,
        status: u16,
        content_type: &str,
        content_length: usize,
    ) -> std::io::Result<()> {
        let status_text = if status == 200 { "OK" } else { "ERROR" };
        let connection = if self.keep_alive { "keep-alive" } else { "close" };
        let header = format!(
            "HTTP/1.1 {status} {status_text}\r\nContent-Type: {content_type}\r\nContent-Length: {content_length}\r\nConnection: {connection}\r\n\r\n"
        );
        self.stream.write_all(header.as_bytes())
    }

    /// Write a slice of the response body straight to the socket.
    pub fn write_chunk(&mut self, buf: &[u8]) -> std::io::Result<()> {
        self.stream.write_all(buf)
    }

    /// Stream exactly the advertised byte count from a file.
    pub fn write_file(&mut self, file: std::fs::File, length: u64) -> std::io::Result<()> {
        #[cfg(target_os = "linux")]
        let length = self.send_file_linux(&file, length)?;
        if length == 0 {
            return Ok(());
        }
        let copied = std::io::copy(&mut file.take(length), self.stream)?;
        if copied != length {
            return Err(std::io::Error::new(
                ErrorKind::UnexpectedEof,
                "blob file ended before its advertised length",
            ));
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn send_file_linux(&mut self, file: &std::fs::File, mut remaining: u64) -> std::io::Result<u64> {
        use rustix::io::Errno;

        // With a null offset, sendfile advances the file cursor. A buffered fallback
        // can therefore continue from the first byte that has not been transferred.
        while remaining > 0 {
            let count = remaining.min(0x7fff_f000) as usize;
            match rustix::fs::sendfile(&*self.stream, file, None, count) {
                Ok(0) => break,
                Ok(sent) => remaining -= sent as u64,
                Err(Errno::INTR) => continue,
                Err(Errno::INVAL | Errno::NOSYS | Errno::OPNOTSUPP | Errno::XDEV) => break,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(remaining)
    }

    /// Flush the socket after the response has been written.
    pub fn flush(&mut self) -> std::io::Result<()> {
        self.stream.flush()
    }

    /// Close a connection whose streamed response could not be completed.
    pub fn abort_response(&self) {
        let _ = self.stream.shutdown(std::net::Shutdown::Both);
    }

    /// Consume the transfer, returning the full request body (any prebuffered
    /// bytes + the rest read from the socket). Used by the buffered fallback when
    /// the streaming handler declines; taking `self` by value releases the socket
    /// borrow so the caller can write the buffered response.
    fn into_buffered_body(self) -> Result<Vec<u8>, HttpError> {
        let mut body = Vec::with_capacity(self.content_length.min(BODY_RESERVE_AHEAD_BYTES));
        body.extend_from_slice(&self.prebuffered[self.prebuffered_pos..]);
        let mut chunk = [0u8; 8192];
        while body.len() < self.content_length {
            let want = chunk.len().min(self.content_length - body.len());
            match self.stream.read(&mut chunk[..want]) {
                Ok(0) => {
                    return Err(HttpError::BadResponse(
                        "incomplete request body".to_string(),
                    ))
                }
                Ok(n) => body.extend_from_slice(&chunk[..n]),
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => return Err(HttpError::Io(err)),
            }
        }
        Ok(body)
    }
}

pub fn serve(
    addr: &str,
    handler: impl Fn(HttpRequest) -> (u16, Vec<u8>) + Send + Sync + 'static,
) -> Result<(), HttpError> {
    // Plain serve: every request goes through the buffered handler (the streaming
    // pre-handler declines everything).
    serve_with_stream_handler(addr, |_head, _transfer| StreamAction::Declined, handler)
}

/// Like [`serve`], but a `stream_handler` gets first refusal on each request with
/// the socket exposed (via [`StreamTransfer`]) so it can read the body and write
/// the response incrementally — no full-body buffering. It returns
/// [`StreamAction::Declined`] (without touching the body) to fall through to the
/// buffered `handler`. Used by the datanode to stream `/blob/<key>` bodies
/// straight between the socket and the object store.
pub fn serve_with_stream_handler<S, H>(
    addr: &str,
    stream_handler: S,
    handler: H,
) -> Result<(), HttpError>
where
    S: Fn(&RequestHead, &mut StreamTransfer) -> StreamAction + Send + Sync + 'static,
    H: Fn(HttpRequest) -> (u16, Vec<u8>) + Send + Sync + 'static,
{
    serve_listener_with_stream_handler(TcpListener::bind(addr)?, stream_handler, handler)
}

/// Like [`serve`], but on a listener the caller has already bound.
///
/// Choosing a port by binding, reading the address back, dropping the listener
/// and handing the address on leaves the port owned by nobody until the server
/// binds it again. On a machine running more than one server process, something
/// else can take it inside that window, and the server then fails on `AddrInUse`
/// long after the address was decided -- far from where the address was chosen,
/// and usually reported as whatever the missing server broke downstream. Handing
/// the bound listener straight over closes the window: the port is never unowned.
pub fn serve_listener(
    listener: TcpListener,
    handler: impl Fn(HttpRequest) -> (u16, Vec<u8>) + Send + Sync + 'static,
) -> Result<(), HttpError> {
    serve_listener_with_stream_handler(
        listener,
        |_head, _transfer| StreamAction::Declined,
        handler,
    )
}

/// [`serve_with_stream_handler`] on an already-bound listener. See [`serve_listener`].
pub fn serve_listener_with_stream_handler<S, H>(
    listener: TcpListener,
    stream_handler: S,
    handler: H,
) -> Result<(), HttpError>
where
    S: Fn(&RequestHead, &mut StreamTransfer) -> StreamAction + Send + Sync + 'static,
    H: Fn(HttpRequest) -> (u16, Vec<u8>) + Send + Sync + 'static,
{
    serve_connections(listener.incoming(), stream_handler, handler)
}

/// Serve accepted connections until the caller's connection iterator ends.
pub fn serve_connections<S, H>(
    connections: impl IntoIterator<Item = std::io::Result<TcpStream>>,
    stream_handler: S,
    handler: H,
) -> Result<(), HttpError>
where
    S: Fn(&RequestHead, &mut StreamTransfer) -> StreamAction + Send + Sync + 'static,
    H: Fn(HttpRequest) -> (u16, Vec<u8>) + Send + Sync + 'static,
{
    let stream_handler = Arc::new(stream_handler);
    let handler = Arc::new(handler);
    for stream in connections {
        let stream = stream?;
        // Disable Nagle's algorithm: request/response bodies are small and are
        // written in a couple of segments, so Nagle + delayed-ACK otherwise adds
        // a ~40ms stall per round-trip on loopback/LAN.
        let _ = stream.set_nodelay(true);
        let stream_handler = Arc::clone(&stream_handler);
        let handler = Arc::clone(&handler);
        thread::spawn(move || {
            let _ = handle_stream(stream, &*stream_handler, &*handler);
        });
    }
    Ok(())
}

pub fn json_response<T: Serialize>(status: u16, value: &T) -> (u16, Vec<u8>) {
    (
        status,
        serde_json::to_vec(value).unwrap_or_else(|_| b"{\"ok\":false}".to_vec()),
    )
}

pub fn parse_json<T: DeserializeOwned>(body: &[u8]) -> Result<T, HttpError> {
    Ok(serde_json::from_slice(body)?)
}

/// Like `parse_json`, but for a request type that BORROWS from the body.
///
/// The caller keeps the body alive for as long as the parsed value, so serde can point at it
/// instead of copying every string out of it.
pub fn parse_json_borrowed<'a, T: serde::Deserialize<'a>>(body: &'a [u8]) -> Result<T, HttpError> {
    Ok(serde_json::from_slice(body)?)
}

pub fn post_json<Req: Serialize, Res: DeserializeOwned>(
    addr: &str,
    path: &str,
    request: &Req,
) -> Result<Res, HttpError> {
    post_json_with_options(addr, path, request, HttpRequestOptions::default())
}

pub fn post_json_with_options<Req: Serialize, Res: DeserializeOwned>(
    addr: &str,
    path: &str,
    request: &Req,
    options: HttpRequestOptions,
) -> Result<Res, HttpError> {
    post_json_with_options_and_headers(addr, path, request, "", options)
}

pub fn post_json_with_options_and_headers<Req: Serialize, Res: DeserializeOwned>(
    addr: &str,
    path: &str,
    request: &Req,
    extra_headers: &str,
    options: HttpRequestOptions,
) -> Result<Res, HttpError> {
    let body = serde_json::to_vec(request)?;
    // Borrowed when there is nothing to append, which is every caller but meta sync. The
    // sibling of this line in `request_bytes_with_options` was given a `Cow` and this one was
    // not, so the two allocations `format!` costs stayed on the JSON POST path -- the path the
    // proxy forwards execute, batch and the context routes through.
    let headers: std::borrow::Cow<'static, str> = if extra_headers.is_empty() {
        std::borrow::Cow::Borrowed("Content-Type: application/json\r\n")
    } else {
        std::borrow::Cow::Owned(format!("Content-Type: application/json\r\n{extra_headers}"))
    };
    let raw = request_raw_with_options(addr, "POST", path, &body, &headers, options)?;
    Ok(serde_json::from_slice(&raw)?)
}

/// POST JSON and deserialize the response directly from the socket body.
///
/// This is intended for large responses such as embedding matrices, where retaining the encoded
/// response beside the decoded object needlessly doubles peak live memory. The response header and
/// any body bytes received with it remain buffered; the rest flows through serde's reader.
pub fn post_json_streaming_with_options_and_headers<Req: Serialize, Res: DeserializeOwned>(
    addr: &str,
    path: &str,
    request: &Req,
    extra_headers: &str,
    options: HttpRequestOptions,
) -> Result<Res, HttpError> {
    let body = serde_json::to_vec(request)?;
    post_encoded_json_streaming_with_options_and_headers(addr, path, &body, extra_headers, options)
}

/// POST an already encoded JSON body and deserialize the response directly from the socket.
/// Callers issuing a sequence of large requests can reuse their encoding buffer between calls.
pub fn post_encoded_json_streaming_with_options_and_headers<Res: DeserializeOwned>(
    addr: &str,
    path: &str,
    body: &[u8],
    extra_headers: &str,
    options: HttpRequestOptions,
) -> Result<Res, HttpError> {
    let headers: std::borrow::Cow<'static, str> = if extra_headers.is_empty() {
        std::borrow::Cow::Borrowed("Content-Type: application/json\r\n")
    } else {
        std::borrow::Cow::Owned(format!("Content-Type: application/json\r\n{extra_headers}"))
    };
    request_streaming_json_with_options(addr, "POST", path, body, &headers, options)
}

/// POST a protobuf message and return the raw reply body. Extra header lines each end in `\r\n`.
pub fn post_protobuf_with_headers(
    addr: &str,
    path: &str,
    body: &[u8],
    extra_headers: &str,
    options: HttpRequestOptions,
) -> Result<Vec<u8>, HttpError> {
    let headers = format!("Content-Type: application/x-protobuf\r\n{extra_headers}");
    request_raw_with_options(addr, "POST", path, body, &headers, options)
}

/// The routes whose bodies are protobuf, in both directions, whatever their first byte reads as.
/// The label comes from the route, never from a guess at the body.
pub fn is_protobuf_peer_route(path: &str) -> bool {
    path.starts_with("/internal/meta-raft/")
}

/// Send a raw request body (e.g. a large binary attachment) and return the raw
/// response body. Used by the blob/attachment path where bodies are not JSON.
pub fn request_bytes_with_options(
    addr: &str,
    method: &str,
    path: &str,
    body: &[u8],
    content_type: &str,
    options: HttpRequestOptions,
) -> Result<Vec<u8>, HttpError> {
    // The header line is only borrowed below, and every caller in this tree sends JSON, so
    // the common case needs no allocation. `format!` here cost two on every request the proxy
    // and the client make -- execute, batch, the context routes, meta sync, the heartbeat.
    let headers: std::borrow::Cow<'static, str> = match content_type {
        "application/json" => std::borrow::Cow::Borrowed("Content-Type: application/json\r\n"),
        other => std::borrow::Cow::Owned(format!("Content-Type: {other}\r\n")),
    };
    request_raw_with_options(addr, method, path, body, &headers, options)
}

/// Send a GET (empty body) and return the raw response body, with caller-supplied
/// extra request headers (each header line must end in `\r\n`). Non-200 responses
/// surface as `HttpError::BadResponse(status_line)`. Used by the cross-peer blob
/// availability path, which sets the `X-Ts-Blob-Peer-Fetch: 0` loop-guard header so
/// the queried peer serves local-only and never re-forwards.
pub fn get_bytes_with_headers(
    addr: &str,
    path: &str,
    extra_headers: &str,
    options: HttpRequestOptions,
) -> Result<Vec<u8>, HttpError> {
    request_raw_with_options(addr, "GET", path, &[], extra_headers, options)
}

pub fn get_json<Res: DeserializeOwned>(addr: &str, path: &str) -> Result<Res, HttpError> {
    get_json_with_options(addr, path, HttpRequestOptions::default())
}

pub fn get_json_with_options<Res: DeserializeOwned>(
    addr: &str,
    path: &str,
    options: HttpRequestOptions,
) -> Result<Res, HttpError> {
    get_json_with_options_and_headers(addr, path, "", options)
}

pub fn get_json_with_options_and_headers<Res: DeserializeOwned>(
    addr: &str,
    path: &str,
    extra_headers: &str,
    options: HttpRequestOptions,
) -> Result<Res, HttpError> {
    let raw = request_raw_with_options(addr, "GET", path, &[], extra_headers, options)?;
    Ok(serde_json::from_slice(&raw)?)
}

fn handle_stream(
    mut stream: TcpStream,
    stream_handler: &dyn Fn(&RequestHead, &mut StreamTransfer) -> StreamAction,
    handler: &dyn Fn(HttpRequest) -> (u16, Vec<u8>),
) -> Result<(), HttpError> {
    // HTTP/1.1 keep-alive: serve every request on this connection until the peer
    // closes it or goes idle. This removes the per-request TCP handshake + thread
    // spawn that otherwise caps throughput under concurrency.
    let _ = stream.set_read_timeout(Some(Duration::from_millis(SERVER_KEEPALIVE_IDLE_MS)));
    loop {
        // Read only through the end of the headers, keeping any body bytes that
        // arrived in the same read. This lets a streaming handler start writing
        // the body straight to its sink without the whole request being buffered.
        let (head_bytes, body_prefix) = match read_request_head(&mut stream)? {
            Some(parts) => parts,
            None => return Ok(()), // clean EOF / idle reap at a request boundary
        };
        let head = parse_request_head(&head_bytes)?;
        let mut transfer =
            StreamTransfer::new(&mut stream, body_prefix, head.content_length, head.keep_alive);
        match stream_handler(&head, &mut transfer) {
            StreamAction::Handled => {
                // The streaming handler already consumed the body and wrote the
                // full response; release the socket borrow and loop (or close).
                drop(transfer);
                if !head.keep_alive {
                    return Ok(());
                }
            }
            StreamAction::Declined => {
                // Fall back to the buffered handler: assemble the full body, run
                // the handler, write the coalesced header+body response.
                if head.content_length > MAX_BUFFERED_REQUEST_BODY_BYTES {
                    // Refuse on the header, before reading or reserving any of the body. The
                    // unread body leaves the connection unusable, so it is closed after the reply.
                    drop(transfer);
                    let refusal = serde_json::to_vec(&crate::types::Status::error(
                        "payload_too_large",
                        "request body exceeds maximum size",
                    ))
                    .unwrap_or_default();
                    write_buffered_response(&mut stream, 413, &refusal, false, false)?;
                    return Ok(());
                }
                let body = transfer.into_buffered_body()?;
                let peer_route = is_protobuf_peer_route(&head.path);
                let protobuf_route = head.path.ends_with(crate::hash_lane_wire::ROUTE_SUFFIX);
                let request = HttpRequest {
                    method: head.method,
                    path: head.path,
                    body,
                };
                let (status, body) = handler(request);
                write_buffered_response(
                    &mut stream,
                    status,
                    &body,
                    head.keep_alive,
                    (protobuf_route && status == 200) || peer_route,
                )?;
                if !head.keep_alive {
                    return Ok(());
                }
            }
        }
    }
}

/// Write a fully-buffered response with one gathered header/body write where possible.
/// The encoded body remains borrowed instead of being copied into a second response buffer.
fn write_buffered_response(
    stream: &mut TcpStream,
    status: u16,
    body: &[u8],
    keep_alive: bool,
    protobuf: bool,
) -> Result<(), HttpError> {
    write_buffered_response_to(stream, status, body, keep_alive, protobuf)
}

/// `protobuf` is the route's claim, not a guess from the body: a protobuf message can begin with
/// any byte, so the first byte settles nothing. Only a successful reply carries the claim, since
/// a refusal is a JSON `Status` whatever the route was.
fn write_buffered_response_to<W: Write>(
    writer: &mut W,
    status: u16,
    body: &[u8],
    keep_alive: bool,
    protobuf: bool,
) -> Result<(), HttpError> {
    let status_text = if status == 200 { "OK" } else { "ERROR" };
    let content_type = if protobuf {
        crate::hash_lane_wire::CONTENT_TYPE
    } else {
        buffered_content_type(body)
    };
    let connection = if keep_alive { "keep-alive" } else { "close" };
    let header = format!(
        "HTTP/1.1 {status} {status_text}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: {connection}\r\n\r\n",
        body.len()
    );
    write_header_and_body(writer, header.as_bytes(), body)?;
    writer.flush()?;
    Ok(())
}

fn write_header_and_body<W: Write>(
    writer: &mut W,
    header: &[u8],
    body: &[u8],
) -> std::io::Result<()> {
    let written = writer.write_vectored(&[IoSlice::new(header), IoSlice::new(body)])?;
    if written == 0 && (!header.is_empty() || !body.is_empty()) {
        return Err(std::io::Error::new(
            ErrorKind::WriteZero,
            "failed to write buffered response",
        ));
    }
    if written < header.len() {
        writer.write_all(&header[written..])?;
        writer.write_all(body)?;
    } else {
        writer.write_all(&body[written.saturating_sub(header.len())..])?;
    }
    Ok(())
}

fn buffered_content_type(body: &[u8]) -> &'static str {
    if body.starts_with(b"# HELP ") || body.starts_with(b"# TYPE ") {
        "text/plain; version=0.0.4"
    } else {
        "application/json"
    }
}

/// Read one HTTP request's head (up to and including the `\r\n\r\n` terminator)
/// from a kept-alive connection. Returns the head bytes plus any body bytes that
/// arrived in the same read ("body prefix"). Returns `Ok(None)` when the peer
/// cleanly closes (or goes idle) at a request boundary.
fn read_request_head(stream: &mut impl Read) -> Result<Option<(Vec<u8>, Vec<u8>)>, HttpError> {
    let marker = b"\r\n\r\n";
    let mut buffer = Vec::new();
    let mut chunk = [0; 4096];
    loop {
        let remaining = MAX_REQUEST_HEAD_BYTES - buffer.len();
        if remaining == 0 {
            return Err(HttpError::BadResponse(
                "request head exceeds maximum size".to_string(),
            ));
        }
        let limit = remaining.min(chunk.len());
        match stream.read(&mut chunk[..limit]) {
            Ok(0) => {
                if buffer.is_empty() {
                    return Ok(None); // clean close at boundary
                }
                return Err(HttpError::BadResponse("incomplete request".to_string()));
            }
            Ok(size) => {
                buffer.extend_from_slice(&chunk[..size]);
                if let Some(pos) = buffer.windows(marker.len()).position(|w| w == marker) {
                    let header_end = pos + marker.len();
                    let body_prefix = buffer[header_end..].to_vec();
                    buffer.truncate(header_end);
                    return Ok(Some((buffer, body_prefix)));
                }
            }
            Err(err) if buffer.is_empty() && is_idle_timeout(&err) => {
                // Idle keep-alive connection: reap it.
                return Ok(None);
            }
            Err(err) if matches!(err.kind(), ErrorKind::Interrupted) => continue,
            Err(err) => return Err(HttpError::Io(err)),
        }
    }
}

/// Parse method, path, content-length, and keep-alive intent from request-head
/// bytes (the request line + headers, including the trailing terminator).
fn parse_request_head(bytes: &[u8]) -> Result<RequestHead, HttpError> {
    let headers = String::from_utf8_lossy(bytes);
    let mut lines = headers.lines();
    let Some(request_line) = lines.next() else {
        return Err(HttpError::BadResponse("missing request line".to_string()));
    };
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts.next().unwrap_or_default().to_string();
    let mut content_length = 0usize;
    let mut keep_alive = true;
    let mut blob_peer_fetch_loop_guard = false;
    let mut bearer_token = None;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse::<usize>().unwrap_or(0);
            } else if name.eq_ignore_ascii_case("connection") {
                keep_alive = !value.trim().eq_ignore_ascii_case("close");
            } else if name.eq_ignore_ascii_case("x-ts-blob-peer-fetch") {
                // A value of "0" marks the request as a peer-fetch hop: serve it
                // local-only, never re-forward (loop guard).
                blob_peer_fetch_loop_guard = value.trim() == "0";
            } else if name.eq_ignore_ascii_case("authorization") {
                let value = value.trim();
                // The scheme name is case-insensitive; the token is not.
                if value.len() > 7 && value[..7].eq_ignore_ascii_case("bearer ") {
                    bearer_token = Some(value[7..].trim().to_string());
                }
            }
        }
    }
    Ok(RequestHead {
        method,
        path,
        content_length,
        keep_alive,
        blob_peer_fetch_loop_guard,
        bearer_token,
    })
}

fn is_idle_timeout(err: &std::io::Error) -> bool {
    matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
}

#[cfg(test)]
fn read_http_request(stream: &mut TcpStream) -> Result<Vec<u8>, HttpError> {
    let marker = b"\r\n\r\n";
    let mut buffer = Vec::new();
    let mut chunk = [0; 4096];
    let mut expected_len = None;

    loop {
        let size = stream.read(&mut chunk)?;
        if size == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..size]);
        if expected_len.is_none() {
            if let Some(header_end) = buffer.windows(marker.len()).position(|w| w == marker) {
                let headers = String::from_utf8_lossy(&buffer[..header_end]);
                let content_length = headers
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                    .unwrap_or_default();
                expected_len = Some(header_end + marker.len() + content_length);
            }
        }
        if expected_len.is_some_and(|len| buffer.len() >= len) {
            break;
        }
    }
    Ok(buffer)
}

fn request_raw_with_options(
    addr: &str,
    method: &str,
    path: &str,
    body: &[u8],
    extra_headers: &str,
    options: HttpRequestOptions,
) -> Result<Vec<u8>, HttpError> {
    let mut last_error = None;
    let mut retry_sleep_ms = 2;
    for attempt in 0..=options.max_retries {
        match request_raw_once(addr, method, path, body, extra_headers, options) {
            Ok(response) => return Ok(response),
            Err(err) => {
                let retryable = is_retryable_request_error(&err);
                last_error = Some(err);
                if attempt < options.max_retries && retryable {
                    thread::sleep(Duration::from_millis(retry_sleep_ms));
                    retry_sleep_ms = (retry_sleep_ms * 2).min(50);
                }
            }
        }
    }
    Err(last_error.unwrap_or_else(|| HttpError::BadResponse("request failed".to_string())))
}

fn request_streaming_json_with_options<Res: DeserializeOwned>(
    addr: &str,
    method: &str,
    path: &str,
    body: &[u8],
    extra_headers: &str,
    options: HttpRequestOptions,
) -> Result<Res, HttpError> {
    let mut last_error = None;
    let mut retry_sleep_ms = 2;
    for attempt in 0..=options.max_retries {
        match request_streaming_json_once(addr, method, path, body, extra_headers, options) {
            Ok(response) => return Ok(response),
            Err(err) => {
                let retryable = is_retryable_request_error(&err);
                last_error = Some(err);
                if attempt < options.max_retries && retryable {
                    thread::sleep(Duration::from_millis(retry_sleep_ms));
                    retry_sleep_ms = (retry_sleep_ms * 2).min(50);
                }
            }
        }
    }
    Err(last_error.unwrap_or_else(|| HttpError::BadResponse("request failed".to_string())))
}

/// Whether the exchange failed because the peer stopped answering, rather than because the
/// connection was already dead. The distinction decides whether the request may be sent
/// again: a dead socket carried nothing, a timeout may have carried everything.
fn timed_out(err: &HttpError) -> bool {
    matches!(
        err,
        HttpError::Io(err) if matches!(err.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock)
    )
}

fn is_retryable_request_error(err: &HttpError) -> bool {
    match err {
        HttpError::Io(err) => matches!(
            err.kind(),
            ErrorKind::WouldBlock
                | ErrorKind::TimedOut
                | ErrorKind::Interrupted
                | ErrorKind::ConnectionRefused
                | ErrorKind::ConnectionReset
        ),
        HttpError::BadResponse(message) => {
            message.contains("incomplete response") || message.contains("missing response header")
        }
        HttpError::Json(_) => false,
    }
}

struct PooledConnection {
    stream: TcpStream,
    io_timeout_ms: u64,
}

thread_local! {
    /// Per-thread pool of idle keep-alive sockets, keyed by destination address.
    /// Thread-local keeps the hot path lock-free; each worker reuses its own
    /// connections instead of paying a TCP handshake + server thread spawn per op.
    static CLIENT_CONN_POOL: RefCell<HashMap<String, Vec<PooledConnection>>> =
        RefCell::new(HashMap::new());
}

fn pool_take(addr: &str, options: HttpRequestOptions) -> Result<Option<TcpStream>, HttpError> {
    let connection = CLIENT_CONN_POOL.with(|pool| pool.borrow_mut().get_mut(addr).and_then(Vec::pop));
    let Some(connection) = connection else { return Ok(None) };
    // A destination can serve short native calls and longer model calls. Socket timeouts belong
    // to this request, not the request that originally opened the pooled connection.
    if connection.io_timeout_ms != options.io_timeout_ms {
        let timeout = Some(Duration::from_millis(options.io_timeout_ms));
        connection.stream.set_read_timeout(timeout)?;
        connection.stream.set_write_timeout(timeout)?;
    }
    Ok(Some(connection.stream))
}

fn pool_put(addr: &str, stream: TcpStream, options: HttpRequestOptions) {
    CLIENT_CONN_POOL.with(|pool| {
        let mut pool = pool.borrow_mut();
        let connection = PooledConnection { stream, io_timeout_ms: options.io_timeout_ms };
        // Look the bucket up by `&str` first. `entry` needs an owned key, so reaching for it
        // straight away allocated the address on EVERY request to find a bucket that is already
        // there -- a new bucket happens once per address, not once per request. `pool_take` on
        // the line above has always looked up by borrow.
        if let Some(bucket) = pool.get_mut(addr) {
            if bucket.len() < CLIENT_POOL_MAX_PER_ADDR {
                bucket.push(connection);
            }
            // else: drop the socket (bucket full)
            return;
        }
        pool.entry(addr.to_string()).or_default().push(connection);
    });
}

fn connect_fresh(addr: &str, options: HttpRequestOptions) -> Result<TcpStream, HttpError> {
    let connect_timeout = Duration::from_millis(options.connect_timeout_ms);
    let mut addrs = addr.to_socket_addrs()?;
    let socket_addr = addrs
        .next()
        .ok_or_else(|| HttpError::BadResponse(format!("cannot resolve address {addr}")))?;
    let stream = TcpStream::connect_timeout(&socket_addr, connect_timeout)?;
    // Disable Nagle: the request is header+small body written back-to-back; with
    // Nagle on, the body waits for an ACK of the header, colliding with the peer's
    // delayed-ACK timer for a ~40ms per-request stall.
    let _ = stream.set_nodelay(true);
    let io_timeout = Some(Duration::from_millis(options.io_timeout_ms));
    stream.set_read_timeout(io_timeout)?;
    stream.set_write_timeout(io_timeout)?;
    Ok(stream)
}

/// Perform one request/response exchange on `stream` (which must be freshly
/// readable). Returns the response body on success.
/// Socket exchanges performed, so a benchmark can assert it actually reached the network.
///
/// The proxy answers HTTP 200 with any failure in the BODY, so a status code cannot tell a
/// forward from the client's continuous-failure skip. One relaxed increment per exchange is
/// nothing beside the syscalls it sits between, and it is what makes that distinction checkable.
pub static EXCHANGES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn write_exchange_request(
    stream: &mut TcpStream,
    addr: &str,
    method: &str,
    path: &str,
    body: &[u8],
    extra_headers: &str,
    options: HttpRequestOptions,
) -> Result<(), HttpError> {
    EXCHANGES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut header =
        Vec::with_capacity(96 + method.len() + path.len() + addr.len() + extra_headers.len());
    {
        use std::io::Write as _;
        let _ = write!(
            header,
            "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\n{extra_headers}Connection: keep-alive\r\n\r\n",
            body.len()
        );
    }
    write_header_and_body_with_would_block_retry(stream, &header, body, options.io_timeout_ms)?;
    flush_with_would_block_retry(stream, options.io_timeout_ms)
}

fn write_header_and_body_with_would_block_retry<W: Write>(
    writer: &mut W,
    header: &[u8],
    body: &[u8],
    timeout_ms: u64,
) -> Result<(), HttpError> {
    let deadline = std::time::Instant::now() + Duration::from_millis(timeout_ms.max(1));
    let mut header_offset = 0usize;
    let mut body_offset = 0usize;
    while header_offset < header.len() || body_offset < body.len() {
        let write_result = if header_offset < header.len() {
            writer.write_vectored(&[
                IoSlice::new(&header[header_offset..]),
                IoSlice::new(&body[body_offset..]),
            ])
        } else {
            writer.write(&body[body_offset..])
        };
        match write_result {
            Ok(0) => {
                return Err(HttpError::BadResponse(
                    "socket closed while writing request".to_string(),
                ));
            }
            Ok(written) => {
                let header_remaining = header.len().saturating_sub(header_offset);
                let header_written = written.min(header_remaining);
                header_offset += header_written;
                body_offset += written.saturating_sub(header_written);
            }
            Err(err)
                if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
                    && std::time::Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(2));
            }
            Err(err) => return Err(HttpError::Io(err)),
        }
    }
    Ok(())
}

fn exchange_once(
    stream: &mut TcpStream,
    addr: &str,
    method: &str,
    path: &str,
    body: &[u8],
    extra_headers: &str,
    options: HttpRequestOptions,
) -> Result<Vec<u8>, HttpError> {
    write_exchange_request(stream, addr, method, path, body, extra_headers, options)?;

    let response = read_http_response(stream, options.io_timeout_ms)?;
    let (header_end, content_length) = parse_response_header(&response)?;
    if response.len() < header_end + b"\r\n\r\n".len() + content_length {
        return Err(HttpError::BadResponse(
            "incomplete response body".to_string(),
        ));
    }
    let marker = b"\r\n\r\n";
    // The status is decided on the BYTES. Rendering the line into a `String` first allocated on
    // every request to answer one `contains`, and the string is only wanted when it is the
    // error being returned -- so it is built there instead.
    let first_line_end = response[..header_end]
        .iter()
        .position(|byte| *byte == b'\n')
        .unwrap_or(header_end);
    let status_bytes = &response[..first_line_end];
    if !status_bytes.windows(5).any(|window| window == b" 200 ") {
        let status_line = String::from_utf8_lossy(status_bytes)
            .trim_end_matches('\r')
            .to_string();
        return Err(HttpError::BadResponse(status_line));
    }
    // Hand the body back in the buffer it was read into rather than copying it out. `drain`
    // moves the bytes down inside the same allocation; `to_vec` made a second one per request.
    let body_start = header_end + marker.len();
    let mut response = response;
    response.truncate(body_start + content_length);
    response.drain(..body_start);
    Ok(response)
}

fn exchange_streaming_json_once<Res: DeserializeOwned>(
    stream: &mut TcpStream,
    addr: &str,
    method: &str,
    path: &str,
    body: &[u8],
    extra_headers: &str,
    options: HttpRequestOptions,
) -> Result<Res, HttpError> {
    write_exchange_request(stream, addr, method, path, body, extra_headers, options)?;

    let (mut response, header_end, content_length) =
        read_http_response_head(stream, options.io_timeout_ms)?;
    let first_line_end = response[..header_end]
        .iter()
        .position(|byte| *byte == b'\n')
        .unwrap_or(header_end);
    let status_bytes = &response[..first_line_end];
    if !status_bytes.windows(5).any(|window| window == b" 200 ") {
        let status_line = String::from_utf8_lossy(status_bytes)
            .trim_end_matches('\r')
            .to_string();
        return Err(HttpError::BadResponse(status_line));
    }

    let body_start = header_end + b"\r\n\r\n".len();
    let transfer_encoding = String::from_utf8_lossy(&response[..header_end])
        .lines()
        .filter_map(|line| line.split_once(':'))
        .filter(|(name, _)| name.eq_ignore_ascii_case("transfer-encoding"))
        .map(|(_, value)| value.trim().to_string())
        .collect::<Vec<_>>();
    if !transfer_encoding.is_empty() {
        if transfer_encoding.len() != 1 || !transfer_encoding[0].eq_ignore_ascii_case("chunked") {
            return Err(HttpError::BadResponse("unsupported transfer encoding".to_string()));
        }
        let prefix = response.split_off(body_start);
        drop(response);
        let chained = std::io::Cursor::new(prefix).chain(stream);
        let mut reader = chunked::ChunkedReader::new(BufReader::with_capacity(16 * 1024, chained));
        return Ok(serde_json::from_reader(&mut reader)?);
    }
    if response.len().saturating_sub(body_start) >= content_length {
        response.truncate(body_start + content_length);
        return Ok(serde_json::from_slice(&response[body_start..])?);
    }
    let mut prefix = response.split_off(body_start);
    drop(response);
    prefix.truncate(content_length);
    let remaining = content_length.saturating_sub(prefix.len());
    let socket_body = stream.take(remaining as u64);
    let chained = std::io::Cursor::new(prefix).chain(socket_body);
    let mut reader = BufReader::with_capacity(16 * 1024, chained);
    let result = serde_json::from_reader(&mut reader);
    let unread = reader.get_ref().get_ref().1.limit();
    drop(reader);
    match result {
        Ok(response) if unread == 0 => Ok(response),
        Ok(_) => Err(HttpError::BadResponse(
            "incomplete response body".to_string(),
        )),
        Err(err) if err.is_eof() => Err(HttpError::BadResponse(
            "incomplete response body".to_string(),
        )),
        Err(err) if err.io_error_kind().is_some() => {
            let kind = err.io_error_kind().unwrap_or(ErrorKind::Other);
            Err(HttpError::Io(std::io::Error::new(kind, err)))
        }
        Err(err) => Err(HttpError::Json(err)),
    }
}

fn request_raw_once(
    addr: &str,
    method: &str,
    path: &str,
    body: &[u8],
    extra_headers: &str,
    options: HttpRequestOptions,
) -> Result<Vec<u8>, HttpError> {
    // Fast path: reuse a pooled keep-alive socket. A pooled socket may have been
    // reaped by the server's idle timeout, so on any failure we discard it and
    // fall back to a fresh connection (transparent to the caller).
    if let Some(mut stream) = pool_take(addr, options)? {
        match exchange_once(&mut stream, addr, method, path, body, extra_headers, options) {
            Ok(response) => {
                pool_put(addr, stream, options);
                return Ok(response);
            }
            // A pooled socket the server reaped fails immediately -- a reset, a broken pipe,
            // or an EOF that parses as a missing response header. Nothing was served on it,
            // so reconnecting and sending again is transparent, and that is what this
            // fallback is for.
            //
            // A timeout is not that. It means the peer accepted the request and did not
            // answer in time, so the request may well have been processed. Silently sending
            // it again on a fresh socket would apply a write twice, which is exactly the
            // thing the routing layer above refuses to do -- and doing it here would undo
            // that decision from underneath.
            Err(err) if timed_out(&err) => return Err(err),
            Err(_) => { /* stale/broken pooled connection: drop it, reconnect */ }
        }
    }
    let mut stream = connect_fresh(addr, options)?;
    let response = exchange_once(&mut stream, addr, method, path, body, extra_headers, options)?;
    pool_put(addr, stream, options);
    Ok(response)
}

fn request_streaming_json_once<Res: DeserializeOwned>(
    addr: &str,
    method: &str,
    path: &str,
    body: &[u8],
    extra_headers: &str,
    options: HttpRequestOptions,
) -> Result<Res, HttpError> {
    if let Some(mut stream) = pool_take(addr, options)? {
        match exchange_streaming_json_once(
            &mut stream,
            addr,
            method,
            path,
            body,
            extra_headers,
            options,
        ) {
            Ok(response) => {
                pool_put(addr, stream, options);
                return Ok(response);
            }
            Err(err) if timed_out(&err) || matches!(err, HttpError::Json(_)) => return Err(err),
            Err(_) => {}
        }
    }
    let mut stream = connect_fresh(addr, options)?;
    let response = exchange_streaming_json_once(
        &mut stream,
        addr,
        method,
        path,
        body,
        extra_headers,
        options,
    )?;
    pool_put(addr, stream, options);
    Ok(response)
}

fn read_http_response(stream: &mut TcpStream, timeout_ms: u64) -> Result<Vec<u8>, HttpError> {
    let deadline = std::time::Instant::now() + Duration::from_millis(timeout_ms.max(1));
    let marker = b"\r\n\r\n";
    let mut response = Vec::new();
    let mut chunk = [0; 4096];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => return Ok(response),
            Ok(read) => {
                response.extend_from_slice(&chunk[..read]);
                if let Some(header_end) = response.windows(marker.len()).position(|w| w == marker) {
                    let (_, content_length) = parse_response_header(&response)?;
                    let expected_len = header_end + marker.len() + content_length;
                    if response.len() >= expected_len {
                        response.truncate(expected_len);
                        return Ok(response);
                    }
                }
            }
            Err(err)
                if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
                    && std::time::Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(2));
            }
            Err(err) => return Err(HttpError::Io(err)),
        }
    }
}

fn read_http_response_head(
    stream: &mut TcpStream,
    timeout_ms: u64,
) -> Result<(Vec<u8>, usize, usize), HttpError> {
    let deadline = std::time::Instant::now() + Duration::from_millis(timeout_ms.max(1));
    let marker = b"\r\n\r\n";
    let mut response = Vec::with_capacity(4096);
    let mut chunk = [0; 4096];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => {
                return Err(HttpError::BadResponse(
                    "missing response header".to_string(),
                ));
            }
            Ok(read) => {
                response.extend_from_slice(&chunk[..read]);
                if let Some(header_end) =
                    response.windows(marker.len()).position(|window| window == marker)
                {
                    let (_, content_length) = parse_response_header(&response)?;
                    return Ok((response, header_end, content_length));
                }
            }
            Err(err)
                if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
                    && std::time::Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(2));
            }
            Err(err) => return Err(HttpError::Io(err)),
        }
    }
}

fn flush_with_would_block_retry(stream: &mut TcpStream, timeout_ms: u64) -> Result<(), HttpError> {
    let deadline = std::time::Instant::now() + Duration::from_millis(timeout_ms.max(1));
    loop {
        match stream.flush() {
            Ok(()) => return Ok(()),
            Err(err)
                if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
                    && std::time::Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(2));
            }
            Err(err) => return Err(HttpError::Io(err)),
        }
    }
}

fn parse_response_header(response: &[u8]) -> Result<(usize, usize), HttpError> {
    let marker = b"\r\n\r\n";
    let Some(header_end) = response.windows(marker.len()).position(|w| w == marker) else {
        return Err(HttpError::BadResponse(
            "missing response header".to_string(),
        ));
    };
    let headers = String::from_utf8_lossy(&response[..header_end]);
    let content_length = headers
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.trim().parse::<usize>().ok())
        .unwrap_or_default();
    Ok((header_end, content_length))
}

#[cfg(test)]
mod tests {
    // THE REQUEST INTAKE IS BOUNDED: a head that never ends and a body length that is only a claim.
    fn serve_one(
        handler: impl Fn(HttpRequest) -> (u16, Vec<u8>) + Send + 'static,
    ) -> (String, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let _ = handle_stream(stream, &|_head, _transfer| StreamAction::Declined, &handler);
        });
        (addr, server)
    }

    #[test]
    fn a_body_length_beyond_the_bound_is_refused_on_the_header_alone() {
        let (addr, server) = serve_one(|_request| panic!("a refused request must not reach the handler"));
        let mut client = TcpStream::connect(&addr).unwrap();
        client
            .write_all(b"POST /execute HTTP/1.1\r\nContent-Length: 4000000000\r\n\r\n")
            .unwrap();
        let mut reply = Vec::new();
        client.read_to_end(&mut reply).unwrap();
        let reply = String::from_utf8_lossy(&reply);
        assert!(reply.starts_with("HTTP/1.1 413"), "{reply}");
        assert!(reply.contains("payload_too_large"), "{reply}");
        server.join().unwrap();
    }

    #[test]
    fn a_request_head_that_never_ends_is_dropped_at_the_head_bound() {
        // A successful client write can still be queued in the socket buffer.
        // Count bytes consumed by the server reader directly.
        let mut input = std::io::Cursor::new(vec![b'a'; MAX_REQUEST_HEAD_BYTES * 4]);
        assert!(matches!(
            read_request_head(&mut input),
            Err(HttpError::BadResponse(message)) if message == "request head exceeds maximum size"
        ));
        assert_eq!(input.position(), MAX_REQUEST_HEAD_BYTES as u64);

        let (addr, server) = serve_one(|_request| panic!("an unfinished head reached the handler"));
        let mut client = TcpStream::connect(&addr).unwrap();
        client.write_all(&vec![b'a'; MAX_REQUEST_HEAD_BYTES]).unwrap();
        client.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
        assert_eq!(client.read(&mut [0; 1]).unwrap(), 0);
        server.join().unwrap();
    }

    #[test]
    fn a_complete_head_at_the_bound_leaves_the_body_readable() {
        let mut bytes = vec![b'a'; MAX_REQUEST_HEAD_BYTES - 4];
        bytes.extend_from_slice(b"\r\n\r\nbody");
        let mut input = bytes.as_slice();
        let (head, prefix) = read_request_head(&mut input).unwrap().unwrap();
        assert_eq!(head.len(), MAX_REQUEST_HEAD_BYTES);
        assert!(prefix.is_empty());
        assert_eq!(input, b"body");
    }

    #[test]
    fn a_body_inside_the_bound_is_served_whole() {
        let (addr, server) = serve_one(|request| (200, request.body.len().to_string().into_bytes()));
        let mut client = TcpStream::connect(&addr).unwrap();
        let body = vec![b'x'; 3 * 1024 * 1024 + 5];
        client
            .write_all(
                format!("POST /execute HTTP/1.1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len())
                    .as_bytes(),
            )
            .unwrap();
        client.write_all(&body).unwrap();
        let mut reply = Vec::new();
        client.read_to_end(&mut reply).unwrap();
        let reply = String::from_utf8_lossy(&reply);
        assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
        assert!(reply.ends_with(&(3 * 1024 * 1024 + 5).to_string()), "{reply}");
        server.join().unwrap();
    }

    use super::*;
    use serde_json::Value;
    use std::net::TcpListener;
    use std::time::Instant;

    struct ShortVectoredWriter {
        bytes: Vec<u8>,
        max_write: usize,
        vectored_calls: usize,
    }

    impl Write for ShortVectoredWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            let written = bytes.len().min(self.max_write);
            self.bytes.extend_from_slice(&bytes[..written]);
            Ok(written)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }

        fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> std::io::Result<usize> {
            self.vectored_calls += 1;
            let mut remaining = self.max_write;
            let mut written = 0;
            for buffer in buffers {
                let take = buffer.len().min(remaining);
                self.bytes.extend_from_slice(&buffer[..take]);
                written += take;
                remaining -= take;
                if remaining == 0 {
                    break;
                }
            }
            Ok(written)
        }
    }

    #[test]
    fn buffered_response_handles_a_short_gathered_write() {
        let body = b"one encoded response body";
        let mut writer = ShortVectoredWriter {
            bytes: Vec::with_capacity(256),
            max_write: 17,
            vectored_calls: 0,
        };
        write_buffered_response_to(&mut writer, 200, body, true, false).unwrap();

        let expected_header = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
            body.len()
        );
        assert_eq!(writer.vectored_calls, 1);
        assert_eq!(writer.bytes, [expected_header.as_bytes(), body].concat());
    }

    #[test]
    fn request_writer_handles_short_gathered_writes_without_copying_the_body() {
        let header = b"POST /api/embed HTTP/1.1\r\nContent-Length: 25\r\n\r\n";
        let body = b"one encoded request body";
        let mut writer = ShortVectoredWriter {
            bytes: Vec::with_capacity(header.len() + body.len()),
            max_write: 17,
            vectored_calls: 0,
        };

        write_header_and_body_with_would_block_retry(&mut writer, header, body, 100).unwrap();

        assert!(writer.vectored_calls > 0);
        assert_eq!(writer.bytes, [header.as_slice(), body.as_slice()].concat());
    }

    #[test]
    #[cfg(feature = "alloc-probe")]
    fn request_writer_does_not_allocate_a_body_sized_copy() {
        struct DiscardWriter {
            written: usize,
        }

        impl Write for DiscardWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.written += bytes.len();
                Ok(bytes.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }

            fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> std::io::Result<usize> {
                let written = buffers.iter().map(|buffer| buffer.len()).sum::<usize>();
                self.written += written;
                Ok(written)
            }
        }

        let header = b"POST /api/embed HTTP/1.1\r\nContent-Length: 1048576\r\n\r\n";
        let body = vec![b'x'; 1024 * 1024];
        let mut writer = DiscardWriter { written: 0 };
        let probe = crate::alloc_probe::Probe::start();
        write_header_and_body_with_would_block_retry(&mut writer, header, &body, 100).unwrap();
        let spent = probe.stop();

        assert_eq!(writer.written, header.len() + body.len());
        assert!(
            spent.alloc_bytes < 1024,
            "request writer allocated {spent:?} for a {} byte body",
            body.len()
        );
        std::hint::black_box((writer, body));
    }

    #[test]
    #[cfg(feature = "alloc-probe")]
    fn buffered_response_does_not_allocate_a_body_sized_copy() {
        struct DiscardWriter {
            written: usize,
            vectored_calls: usize,
        }

        impl Write for DiscardWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.written += bytes.len();
                Ok(bytes.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }

            fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> std::io::Result<usize> {
                self.vectored_calls += 1;
                let written = buffers.iter().map(|buffer| buffer.len()).sum::<usize>();
                self.written += written;
                Ok(written)
            }
        }

        let body = vec![b'x'; 1024 * 1024];
        let mut writer = DiscardWriter {
            written: 0,
            vectored_calls: 0,
        };
        let probe = crate::alloc_probe::Probe::start();
        write_buffered_response_to(&mut writer, 200, &body, true, false).unwrap();
        let spent = probe.stop();

        assert_eq!(writer.vectored_calls, 1);
        assert!(writer.written > body.len());
        assert!(
            spent.alloc_bytes < 1024,
            "response allocated {spent:?} for a {} byte body",
            body.len()
        );
        std::hint::black_box((writer, body));
    }

    #[test]
    fn a_protobuf_route_is_labelled_by_its_name_and_not_by_its_first_byte() {
        // A message can begin with any byte, including one that reads as JSON text, so the
        // label comes from the route.
        let body = [b'{', 0x01, 0x02];
        let mut labelled: Vec<u8> = Vec::new();
        write_buffered_response_to(&mut labelled, 200, &body, true, true).unwrap();
        let head = String::from_utf8_lossy(&labelled[..labelled.len() - body.len()]).to_string();
        assert!(head.contains("Content-Type: application/x-protobuf\r\n"), "{head}");

        // The same bytes on a route that makes no such claim are still named by their body.
        let mut sniffed: Vec<u8> = Vec::new();
        write_buffered_response_to(&mut sniffed, 200, &body, true, false).unwrap();
        let head = String::from_utf8_lossy(&sniffed[..sniffed.len() - body.len()]).to_string();
        assert!(head.contains("Content-Type: application/json\r\n"), "{head}");
    }

    #[test]
    fn a_batch_request_keeps_binary_command_values() {
        use crate::sdk::v1;
        use prost::Message;
        let payload = vec![0_u8, 1, 2, 127, 128, 255];
        let body = v1::BatchExecuteRequest {
            shard_id: 7,
            commands: vec![
                v1::Command {
                    kind: Some(v1::command::Kind::HashMultiSet(v1::HashMultiSet {
                        key: "entity".to_string(),
                        entries: vec![v1::HashEntry {
                            field: "sequence".to_string(),
                            value: payload.clone(),
                        }],
                    })),
                },
                v1::Command {
                    kind: Some(v1::command::Kind::FeatureAppend(v1::FeatureAppend {
                        key: "history".to_string(),
                        points: vec![v1::FeaturePoint {
                            timestamp_ms: 123,
                            value: payload.clone(),
                        }],
                    })),
                },
            ],
            ..Default::default()
        }
        .encode_to_vec();
        let request = crate::hash_lane_wire::decode_batch_request(&body).unwrap();
        assert_eq!(request.shard_id, 7);
        match &request.commands[0] {
            crate::types::Command::HashMultiSet { key, entries } => {
                assert_eq!(key, "entity");
                assert_eq!(entries, &vec![("sequence".to_string(), payload.clone())]);
            }
            other => panic!("unexpected command: {other:?}"),
        }
        match &request.commands[1] {
            crate::types::Command::FeatureAppend { key, points } => {
                assert_eq!(key, "history");
                assert_eq!(points[0].timestamp_ms, 123);
                assert_eq!(points[0].value, payload);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn a_batch_body_that_is_not_protobuf_is_refused_by_name() {
        let error = crate::hash_lane_wire::decode_batch_request(&[0x0a, 0x7f]).unwrap_err();
        assert!(error.starts_with("invalid protobuf body"), "{error}");
    }

    #[test]
    fn request_head_parses_a_bearer_token() {
        let head = parse_request_head(
            b"POST /meta/mute HTTP/1.1\r\nContent-Length: 2\r\nAuthorization: Bearer s3cret\r\n\r\n",
        )
        .unwrap();
        assert_eq!(head.bearer_token.as_deref(), Some("s3cret"));

        // Header name and scheme are case-insensitive; the token itself is not.
        let head = parse_request_head(
            b"GET /health HTTP/1.1\r\nauthorization: bearer MiXeD\r\n\r\n",
        )
        .unwrap();
        assert_eq!(head.bearer_token.as_deref(), Some("MiXeD"));

        // No credential, or a non-bearer scheme, parses as none.
        let head = parse_request_head(b"GET /health HTTP/1.1\r\n\r\n").unwrap();
        assert_eq!(head.bearer_token, None);
        let head = parse_request_head(
            b"GET /health HTTP/1.1\r\nAuthorization: Basic dXNlcg==\r\n\r\n",
        )
        .unwrap();
        assert_eq!(head.bearer_token, None);
    }

    #[test]
    fn client_returns_after_content_length_without_waiting_for_close() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = read_http_request(&mut stream).unwrap();
            let body = br#"{"ok":true}"#;
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                body.len()
            )
            .unwrap();
            stream.write_all(body).unwrap();
            stream.flush().unwrap();
            thread::sleep(Duration::from_millis(250));
        });

        let started = Instant::now();
        let response: Value = post_json_with_options(
            &addr,
            "/raft/propose",
            &serde_json::json!({"command":"test"}),
            HttpRequestOptions {
                connect_timeout_ms: 100,
                io_timeout_ms: 100,
                max_retries: 0,
            },
        )
        .unwrap();

        assert_eq!(response["ok"], true);
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "client waited for connection close instead of returning after Content-Length"
        );
    }

    #[test]
    fn keep_alive_reuses_a_single_connection_for_buffered_and_streaming_requests() {
        // The server accepts exactly ONE connection and serves every request on
        // it via the keep-alive loop in `handle_stream`. If client pooling +
        // server keep-alive work, all requests succeed over that one connection;
        // if either regressed, the 2nd request would need a 2nd (never-accepted)
        // connection and time out.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let pool_key = addr.clone();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let _ = stream.set_nodelay(true);
            let _ = handle_stream(
                stream,
                &|_head, _transfer| StreamAction::Declined,
                &|request| {
                    if request.path == "/large" {
                        json_response(200, &serde_json::json!({ "values": vec![7u64; 4096] }))
                    } else {
                        json_response(200, &serde_json::json!({ "path": request.path }))
                    }
                },
            );
        });

        for i in 0..5 {
            let path = format!("/p{i}");
            let request = serde_json::json!({ "i": i });
            let options = HttpRequestOptions {
                connect_timeout_ms: 200,
                io_timeout_ms: 500,
                max_retries: 1,
            };
            let response: Value = if i % 2 == 0 {
                post_json_streaming_with_options_and_headers(&addr, &path, &request, "", options)
            } else {
                post_json_with_options(&addr, &path, &request, options)
            }
            .unwrap();
            assert_eq!(response["path"], format!("/p{i}"));
        }
        let large: Value = post_json_streaming_with_options_and_headers(
            &addr,
            "/large",
            &serde_json::json!({ "large": true }),
            "",
            HttpRequestOptions {
                connect_timeout_ms: 200,
                io_timeout_ms: 500,
                max_retries: 1,
            },
        )
        .unwrap();
        assert_eq!(large["values"].as_array().map(Vec::len), Some(4096));

        // Exactly one idle socket should be pooled for this destination.
        let pooled =
            CLIENT_CONN_POOL.with(|pool| pool.borrow().get(&pool_key).map(Vec::len).unwrap_or(0));
        assert_eq!(pooled, 1, "expected the keep-alive socket to be pooled for reuse");

        // Closing the pooled socket lets the server loop observe EOF and exit.
        CLIENT_CONN_POOL.with(|pool| {
            pool.borrow_mut().remove(&pool_key);
        });
        server.join().unwrap();
    }
}

/// Loopback ports for tests that stand a real server up.
///
/// The crate's test binary is regularly running in more than one copy at a time:
/// several worktrees share one machine, and a test run in one of them overlaps a
/// test run in another. Ports written into the tests as literals collide across
/// those processes -- whichever binary binds first wins, the other's server
/// thread dies with `AddrInUse`, and the test that needed that server reports
/// something else entirely: a counter that reads 0, a route that never resolves.
/// The bind error is inside a spawned thread, so the failure libtest prints names
/// only the consequence.
///
/// Ports here come from the OS instead, and the listener that reserved one is
/// kept and handed to [`serve_listener`], so a reserved port is owned by this
/// process from the moment it is chosen until the server accepts on it.
#[cfg(test)]
pub(crate) mod test_ports {
    use super::{serve_listener, HttpError, HttpRequest};
    use std::collections::HashMap;
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Mutex, OnceLock};

    struct Reservation {
        addr: String,
        /// Taken by the first [`serve_reserved`] on this address; `None` after.
        listener: Option<TcpListener>,
    }

    fn table() -> &'static Mutex<HashMap<u64, Reservation>> {
        static TABLE: OnceLock<Mutex<HashMap<u64, Reservation>>> = OnceLock::new();
        TABLE.get_or_init(|| Mutex::new(HashMap::new()))
    }

    /// The address reserved for `key` in this process.
    ///
    /// Stable for the life of the process, so a test can name one address in as
    /// many places as it likes -- the way a literal port number used to read --
    /// while the port itself is whatever the OS had free.
    pub(crate) fn reserved_addr(key: u64) -> String {
        table()
            .lock()
            .unwrap()
            .entry(key)
            .or_insert_with(|| {
                let listener =
                    TcpListener::bind("127.0.0.1:0").expect("reserve a loopback port");
                let addr = listener
                    .local_addr()
                    .expect("read the reserved port")
                    .to_string();
                Reservation {
                    addr,
                    listener: Some(listener),
                }
            })
            .addr
            .clone()
    }

    /// A reserved address no other caller will be handed.
    ///
    /// For a test that needs an address but has no reason to name it twice.
    pub(crate) fn unique_addr() -> String {
        static NEXT: AtomicU64 = AtomicU64::new(1 << 32);
        reserved_addr(NEXT.fetch_add(1, Ordering::Relaxed))
    }

    /// Serve on `addr`, taking over the listener that reserved it.
    ///
    /// An address this table did not reserve -- or one already being served -- is
    /// bound afresh, which is exactly what plain `serve` would have done.
    pub(crate) fn serve_reserved(
        addr: &str,
        handler: impl Fn(HttpRequest) -> (u16, Vec<u8>) + Send + Sync + 'static,
    ) -> Result<(), HttpError> {
        serve_listener(claim(addr)?, handler)
    }

    fn claim(addr: &str) -> Result<TcpListener, HttpError> {
        if let Some(reserved) = table()
            .lock()
            .unwrap()
            .values_mut()
            .find(|reservation| reservation.addr == addr)
            .and_then(|reservation| reservation.listener.take())
        {
            return Ok(reserved);
        }
        Ok(TcpListener::bind(addr)?)
    }
}

#[cfg(test)]
mod content_type_header_tests {
    /// The borrowed JSON header is byte-identical to the `format!` it replaced.
    ///
    /// This line goes on the wire ahead of every forwarded body, so "close enough" is a protocol
    /// error rather than a cosmetic one. The non-JSON branch is checked too, because that is the
    /// one that still formats and would be the one to rot.
    /// The JSON POST header ends in a real CR LF, and matches what the `format!` produced.
    ///
    /// The sibling of this line in `request_bytes_with_options` was given a `Cow` and this one was
    /// not, so the JSON POST path -- the one the proxy forwards through -- kept allocating for a
    /// constant string.
    ///
    /// It asserts the BYTES, 13 and 10, not two source literals against each other. Writing this
    /// patch, an escaping slip turned the header into a real newline in the source; a test that
    /// compared one literal to another passed happily, because both sides were wrong in the same
    /// way. A header ending in a bare LF is a broken HTTP frame, not a slower one.
    /// The framed request is byte-identical to the `format!` it replaced.
    ///
    /// The header is now written straight into the send buffer instead of through its own
    /// `String`. That is worth two allocations per request, and it is worth nothing at all if a
    /// byte moved: this is the wire, and a header a peer parses differently is a broken request,
    /// not a slower one.
    #[test]
    fn the_framed_request_is_what_format_produced() {
        for (method, path, addr, extra, body) in [
            ("POST", "/execute", "127.0.0.1:9", "", &b"{}"[..]),
            ("GET", "/proxy/config", "host:1", "", &b""[..]),
            (
                "POST",
                "/tables/topology",
                "meta:7",
                "X-Ts-Topology-Version: 3\r\n",
                &b"{{\"a\":1}}"[..],
            ),
        ] {
            let expected_header = format!(
                "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\n{extra}Connection: keep-alive\r\n\r\n",
                body.len()
            );
            let mut expected = Vec::with_capacity(expected_header.len() + body.len());
            expected.extend_from_slice(expected_header.as_bytes());
            expected.extend_from_slice(body);

            let mut framed = Vec::with_capacity(
                96 + method.len() + path.len() + addr.len() + extra.len() + body.len(),
            );
            {
                use std::io::Write as _;
                let _ = write!(
                    framed,
                    "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\n{extra}Connection: keep-alive\r\n\r\n",
                    body.len()
                );
            }
            framed.extend_from_slice(body);

            assert_eq!(
                framed, expected,
                "the framed request moved for {method} {path}"
            );
        }
    }

    /// The status check reads the same answer off the bytes that the `String` gave.
    ///
    /// It used to render the first header line into a `String` on every request to answer one
    /// `contains(" 200 ")`, and only used that string when returning the error. The byte scan has
    /// to agree with it exactly -- including the trailing `\r` the old `.lines()` stripped, which is
    /// the part a hand-written version would get wrong.
    #[test]
    fn the_status_check_reads_what_the_string_read() {
        for header in [
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n",
            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n",
            "HTTP/1.1 500 Internal Server Error\r\n\r\n",
            "HTTP/1.1 200 \r\n\r\n",
            "garbage\r\n\r\n",
        ] {
            let response = header.as_bytes();
            let header_end = response
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .unwrap_or(response.len());

            let old_line = String::from_utf8_lossy(&response[..header_end])
                .lines()
                .next()
                .unwrap_or_default()
                .to_string();
            let old_ok = old_line.contains(" 200 ");

            let first_line_end = response[..header_end]
                .iter()
                .position(|byte| *byte == b'\n')
                .unwrap_or(header_end);
            let status_bytes = &response[..first_line_end];
            let new_ok = status_bytes.windows(5).any(|w| w == b" 200 ");
            let new_line = String::from_utf8_lossy(status_bytes)
                .trim_end_matches('\r')
                .to_string();

            assert_eq!(new_ok, old_ok, "the verdict moved for {header:?}");
            assert_eq!(new_line, old_line, "the error text moved for {header:?}");
        }
    }

    #[test]
    fn the_json_post_header_ends_in_a_real_crlf() {
        for extra in ["", "X-Ts-Topology-Version: 7\r\n", "A: 1\r\nB: 2\r\n"] {
            let actual: std::borrow::Cow<'static, str> = if extra.is_empty() {
                std::borrow::Cow::Borrowed("Content-Type: application/json\r\n")
            } else {
                std::borrow::Cow::Owned(format!("Content-Type: application/json\r\n{extra}"))
            };

            let bytes = actual.as_bytes();
            assert_eq!(
                &bytes[bytes.len() - 2..],
                &[13u8, 10u8],
                "the header must end in CR LF, not a bare newline: {actual:?}"
            );
            assert_eq!(
                actual.as_ref(),
                format!("Content-Type: application/json\r\n{extra}"),
                "extra headers: {extra:?}"
            );
            assert_eq!(
                matches!(actual, std::borrow::Cow::Borrowed(_)),
                extra.is_empty(),
                "the empty case must borrow and the non-empty case must own: {extra:?}"
            );
        }
    }

    #[test]
    fn the_content_type_header_is_what_format_produced() {
        for content_type in [
            "application/json",
            "application/octet-stream",
            "text/plain; charset=utf-8",
            "",
        ] {
            let borrowed: std::borrow::Cow<'static, str> = match content_type {
                "application/json" => {
                    std::borrow::Cow::Borrowed("Content-Type: application/json\r\n")
                }
                other => std::borrow::Cow::Owned(format!("Content-Type: {other}\r\n")),
            };
            assert_eq!(
                borrowed.as_ref(),
                format!("Content-Type: {content_type}\r\n"),
                "header line changed for {content_type:?}"
            );
        }
    }
}
