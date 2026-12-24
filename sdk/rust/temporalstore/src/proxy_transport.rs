// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::io::Read;

use crate::proxy_client::ProxyClient;
use crate::proxy_helpers::json_error;
use crate::{Error, Result};

#[cfg(feature = "proxy")]
impl ProxyClient {
    pub(crate) fn proxy_service_body(
        &self,
        key: &str,
        extra: &[(&str, serde_json::Value)],
    ) -> serde_json::Value {
        let mut body = serde_json::json!({
            "namespace": self.options.namespace_name,
            "table_name": self.options.table_name,
            "key": key,
        });
        let object = body.as_object_mut().expect("object body");
        for (name, value) in extra {
            object.insert((*name).to_string(), value.clone());
        }
        body
    }

    pub(crate) fn proxy_service_execute(
        &self,
        path: &str,
        body: serde_json::Value,
    ) -> Result<serde_json::Value> {
        let mut response = self.proxy_service_request(path, body)?;
        // Taken, not cloned: `response` is dropped on return, and this member is the whole
        // payload. Every call on this client goes through here.
        Ok(crate::proxy_helpers::take_member(&mut response, "response")
            .unwrap_or_else(|| serde_json::json!({})))
    }

    pub(crate) fn proxy_service_request(
        &self,
        path: &str,
        body: serde_json::Value,
    ) -> Result<serde_json::Value> {
        let response = self.post_raw(path, body)?;
        let status_ok = response
            .get("status")
            .and_then(|status| status.get("ok"))
            .and_then(|ok| ok.as_bool())
            .unwrap_or(false);
        if !status_ok {
            return Err(Error {
                code: 0,
                message: response
                    .get("status")
                    .and_then(|status| status.get("message"))
                    .and_then(|value| value.as_str())
                    .unwrap_or("proxy service request failed")
                    .to_string(),
            });
        }
        Ok(response)
    }

    pub(crate) fn get_raw(&self, path: &str) -> Result<serde_json::Value> {
        self.http_json("GET", path, None)
    }

    pub(crate) fn post_raw(
        &self,
        path: &str,
        body: serde_json::Value,
    ) -> Result<serde_json::Value> {
        self.http_json("POST", path, Some(body))
    }

    fn http_json(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> Result<serde_json::Value> {
        // Both were worked out once at connect: the endpoint is not re-parsed and the
        // Authorization value is not rebuilt for every request.
        let prefix = self.uri_prefix.as_deref().map_err(|message| Error {
            code: 0,
            message: message.to_string(),
        })?;
        let payload = match body {
            Some(body) => serde_json::to_string(&body).map_err(json_error)?,
            None => String::new(),
        };
        let mut uri = String::with_capacity(prefix.len() + path.len());
        uri.push_str(prefix);
        uri.push_str(path);
        let mut request = ureq::http::Request::builder()
            .method(method)
            .uri(uri)
            .header("Content-Type", "application/json")
            .header("Content-Length", payload.len());
        if let Some(authorization) = self.authorization.as_deref() {
            request = request.header("Authorization", authorization);
        }
        let request = request.body(payload.as_bytes()).map_err(|error| Error {
            code: 0,
            message: error.to_string(),
        })?;
        let response = self.transport.run(request).map_err(|error| Error {
            code: 0,
            message: error.to_string(),
        })?;
        let status = response.status();
        if !status.is_success() {
            return Err(Error {
                code: 0,
                message: format!("{:?} {status}", response.version()),
            });
        }
        let mut bytes = Vec::new();
        response
            .into_body()
            .into_reader()
            .read_to_end(&mut bytes)
            .map_err(|error| Error {
                code: 0,
                message: error.to_string(),
            })?;
        serde_json::from_slice(&bytes).map_err(json_error)
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::thread;
    use std::time::{Duration, Instant};

    use crate::{ProxyClient, ProxyOptions};

    fn read_request(socket: &mut BufReader<TcpStream>, expected: &str) {
        let mut line = String::new();
        socket.read_line(&mut line).unwrap();
        assert_eq!(line.trim_end(), expected);
        let mut length = 0;
        let mut authenticated = false;
        loop {
            line.clear();
            assert_ne!(socket.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            if name.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse().unwrap();
            }
            if name.eq_ignore_ascii_case("authorization") {
                authenticated = value.trim() == "Bearer test-key";
            }
        }
        assert!(authenticated);
        socket.read_exact(&mut vec![0; length]).unwrap();
    }

    /// A malformed endpoint still fails on the first REQUEST, with the message it always gave.
    ///
    /// The endpoint is parsed once at `connect` now, but `connect` does not return a `Result`,
    /// so the error is carried and raised where it was raised before. Parsing eagerly and
    /// panicking, or silently falling back to a default host, would both be visible changes.
    #[test]
    fn a_malformed_endpoint_still_fails_on_the_first_request() {
        for (endpoint, expected) in [
            (
                "https://example.invalid/gateway",
                "Rust proxy SDK currently expects an http:// endpoint",
            ),
            (
                "http://example.invalid:not-a-port",
                "invalid proxy endpoint port",
            ),
        ] {
            let client = ProxyClient::connect(ProxyOptions::new(endpoint, "ns", "table"));
            let error = client
                .get_proxy_config()
                .expect_err("a malformed endpoint must not reach the network");
            assert_eq!(error.message, expected, "endpoint {endpoint}");
            // Still failing the same way on a second call, since nothing was consumed.
            assert_eq!(
                client
                    .get_proxy_config()
                    .expect_err("still an error")
                    .message,
                expected
            );
        }
    }

    #[test]
    fn pools_proxy_requests_and_does_not_replay_a_post_after_delivery() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}/gateway", listener.local_addr().unwrap());
        let server =
            thread::spawn(move || {
                let (socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let mut socket = BufReader::new(socket);
                for _ in 0..2 {
                    read_request(&mut socket, "GET /gateway/ProxyService/GetConfig HTTP/1.1");
                    socket.get_mut().write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\n{}",
                ).unwrap();
                }
                read_request(
                    &mut socket,
                    "POST /gateway/ProxyService/RefreshTopology HTTP/1.1",
                );
                drop(socket);

                listener.set_nonblocking(true).unwrap();
                let deadline = Instant::now() + Duration::from_millis(250);
                while Instant::now() < deadline {
                    match listener.accept() {
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(5));
                        }
                        Err(error) => panic!("accept failed: {error}"),
                        Ok(_) => panic!("client reconnected after sending a POST"),
                    }
                }
            });
        let mut options = ProxyOptions::new(endpoint, "ns", "table");
        options.api_key = "test-key".into();
        let client = ProxyClient::connect(options);
        assert_eq!(client.get_proxy_config().unwrap(), serde_json::json!({}));
        assert_eq!(client.get_proxy_config().unwrap(), serde_json::json!({}));
        assert!(client.refresh_topology().is_err());
        server.join().unwrap();
    }
}
