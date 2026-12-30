// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

fn lost_reply(streaming: bool, pooled: bool, retries: usize) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let options = HttpRequestOptions {
        connect_timeout_ms: 1000,
        io_timeout_ms: 250,
        max_retries: retries,
    };
    if pooled {
        pool_put(&addr, connect_fresh(&addr, options).unwrap(), options);
    }
    // Keep the listener open so any repeat connection is observable, even
    // when the caller ultimately returns the original error.
    let peer = thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let request = read_http_request(&mut socket).unwrap();
        assert!(request.starts_with(b"POST /raft/propose "));
        assert!(request.ends_with(b"123"));
        drop(socket);
        listener
    });
    let result: Result<u64, _> = if streaming {
        post_json_streaming_with_options_and_headers(&addr, "/raft/propose", &123, "", options)
    } else {
        post_json_with_options(&addr, "/raft/propose", &123, options)
    };
    assert!(!result.unwrap_err().request_never_reached_the_server());
    let listener = peer.join().unwrap();
    listener.set_nonblocking(true).unwrap();
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}

#[test]
fn buffered_post_does_not_replay_on_pooled_eof() {
    lost_reply(false, true, 0);
}

#[test]
fn streaming_post_does_not_replay_on_pooled_eof() {
    lost_reply(true, true, 0);
}

#[test]
fn buffered_post_does_not_replay_after_losing_fresh_reply() {
    lost_reply(false, false, 2);
}

#[test]
fn streaming_post_does_not_replay_after_losing_fresh_reply() {
    lost_reply(true, false, 2);
}

#[test]
fn write_replaces_a_socket_closed_before_sending() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let options = HttpRequestOptions {
        connect_timeout_ms: 1000,
        io_timeout_ms: 1000,
        max_retries: 0,
    };
    let socket = connect_fresh(&addr, options).unwrap();
    drop(listener.accept().unwrap());
    assert_eq!(socket.peek(&mut [0; 1]).unwrap(), 0);
    pool_put(&addr, socket, options);
    let peer = thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        assert!(read_http_request(&mut socket).unwrap().ends_with(b"123"));
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n7")
            .unwrap();
    });
    let value: u64 = post_json_with_options(&addr, "/raft/propose", &123, options).unwrap();
    assert_eq!(value, 7);
    peer.join().unwrap();
}

#[test]
fn retry_budget_distinguishes_read_and_write_outcomes() {
    for (method, kind, expected) in [
        ("POST", ErrorKind::ConnectionRefused, 3),
        ("POST", ErrorKind::TimedOut, 1),
        ("POST", ErrorKind::ConnectionReset, 1),
        ("GET", ErrorKind::ConnectionReset, 3),
        ("GET", ErrorKind::InvalidInput, 1),
    ] {
        let mut attempts = 0;
        let result: Result<(), _> = with_request_retries(
            method,
            HttpRequestOptions {
                max_retries: 2,
                ..Default::default()
            },
            || {
                attempts += 1;
                Err(HttpError::Io(kind.into()))
            },
        );
        assert!(result.is_err());
        assert_eq!(attempts, expected, "{method} {kind:?}");
    }
}
