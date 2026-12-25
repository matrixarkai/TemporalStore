// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::io::Read;

use crate::proxy_client::ProxyClient;
use crate::proxy_helpers::json_error;
use crate::{Error, Result};

/// The shape every service answer arrives in.
///
/// `response` is parsed as whatever the caller named, so a typed call never builds a `Value`.
/// Both fields default, because the Value path tolerated either being absent and this must not
/// start refusing an answer the old path accepted.
#[cfg(feature = "proxy")]
#[derive(serde::Deserialize)]
pub(crate) struct ServiceEnvelope<T> {
    #[serde(default)]
    pub(crate) status: ServiceEnvelopeStatus,
    #[serde(default)]
    pub(crate) response: T,
}

/// The same envelope for an answer that has no sensible empty value.
///
/// [`ServiceEnvelope`] defaults a missing payload, which is right for an answer that reads as
/// empty -- no entries, no points, no members. It is wrong for a receipt: defaulting one would
/// report a write that landed nothing as a successful write of nothing. `Option` here keeps what
/// the `Value` path did, which failed to parse an absent or null answer into the receipt type.
#[cfg(feature = "proxy")]
#[derive(serde::Deserialize)]
pub(crate) struct RequiredServiceEnvelope<T> {
    #[serde(default)]
    pub(crate) status: ServiceEnvelopeStatus,
    // `Option::default` by path rather than `#[serde(default)]`, which makes the derive demand
    // `T: Default` -- a bound an absent answer does not need, and one the receipt type does not
    // have on purpose.
    #[serde(default = "Option::default")]
    pub(crate) response: Option<T>,
}

#[cfg(feature = "proxy")]
#[derive(serde::Deserialize, Default)]
pub(crate) struct ServiceEnvelopeStatus {
    #[serde(default)]
    pub(crate) ok: bool,
    #[serde(default)]
    pub(crate) message: String,
}

/// The body every service call sends: three fixed fields, plus whatever the call adds.
///
/// Serialised straight out rather than assembled as a `serde_json::Value` first. Building the
/// Value cost a map, a `String` for each of the three keys and a `Value` for each of their
/// contents, then a fresh `String` key and a CLONE of the value for every extra -- all of it
/// thrown away as soon as it had been rendered.
///
/// The extras are held inline by value, so a call with any number of them allocates nothing for
/// the body's own shape.
///
/// Key ORDER is not preserved: `json!` rendered through a sorted map, and this emits the fixed
/// fields first. That is deliberate and safe here, and the difference from the stored-record
/// work is the point -- a request body is parsed by the server on arrival, never stored, read
/// back or signed, so only the pairs matter. `the_service_body_carries_the_same_pairs` asserts
/// the PARSED body, not its bytes.
#[cfg(feature = "proxy")]
pub(crate) struct ServiceBody<'a, const N: usize> {
    namespace: &'a str,
    table_name: &'a str,
    key: &'a str,
    extra: [(&'a str, serde_json::Value); N],
}

#[cfg(feature = "proxy")]
impl<const N: usize> serde::Serialize for ServiceBody<'_, N> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap as _;
        let mut map = serializer.serialize_map(Some(3 + N))?;
        map.serialize_entry("namespace", self.namespace)?;
        map.serialize_entry("table_name", self.table_name)?;
        map.serialize_entry("key", self.key)?;
        for (name, value) in &self.extra {
            map.serialize_entry(name, value)?;
        }
        map.end()
    }
}

#[cfg(feature = "proxy")]
impl ProxyClient {
    pub(crate) fn proxy_service_body<'a, const N: usize>(
        &'a self,
        key: &'a str,
        extra: [(&'a str, serde_json::Value); N],
    ) -> ServiceBody<'a, N> {
        ServiceBody {
            namespace: &self.options.namespace_name,
            table_name: &self.options.table_name,
            key,
            extra,
        }
    }

    /// Runs a service call and parses its payload into `T` directly.
    ///
    /// A body whose `status.ok` is not true is an error carrying `status.message`, and the
    /// payload is what `response` held. A missing payload defaults, which is what an answer that
    /// reads as empty wants; see `proxy_service_execute_required` for one that must be there.
    pub(crate) fn proxy_service_execute_as<T: serde::de::DeserializeOwned + Default>(
        &self,
        path: &str,
        body: impl serde::Serialize,
    ) -> Result<T> {
        let envelope: ServiceEnvelope<T> = self.http_typed("POST", path, Some(&body))?;
        if !envelope.status.ok {
            return Err(Error {
                code: 0,
                message: if envelope.status.message.is_empty() {
                    "proxy service request failed".to_string()
                } else {
                    envelope.status.message
                },
            });
        }
        Ok(envelope.response)
    }

    /// Runs a service call whose answer must be there, parsing it into `T` directly.
    ///
    /// Same status contract as the others. Differs from `proxy_service_execute_as` only in
    /// refusing an absent or null `response` instead of defaulting it, which is what a receipt
    /// needs: see [`RequiredServiceEnvelope`].
    pub(crate) fn proxy_service_execute_required<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        body: impl serde::Serialize,
    ) -> Result<T> {
        let envelope: RequiredServiceEnvelope<T> = self.http_typed("POST", path, Some(&body))?;
        if !envelope.status.ok {
            return Err(Error {
                code: 0,
                message: if envelope.status.message.is_empty() {
                    "proxy service request failed".to_string()
                } else {
                    envelope.status.message
                },
            });
        }
        envelope.response.ok_or_else(|| Error {
            code: 0,
            message: "proxy service answer carried no response".to_string(),
        })
    }

    /// Runs a service call whose answer nothing reads, checking only its status.
    pub(crate) fn proxy_service_execute_ignoring_answer(
        &self,
        path: &str,
        body: impl serde::Serialize,
    ) -> Result<()> {
        let _: crate::proxy_helpers::IgnoredPayload = self.proxy_service_execute_as(path, body)?;
        Ok(())
    }

    pub(crate) fn proxy_service_request(
        &self,
        path: &str,
        body: impl serde::Serialize,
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
        self.http_json::<()>("GET", path, None)
    }

    pub(crate) fn post_raw(
        &self,
        path: &str,
        body: impl serde::Serialize,
    ) -> Result<serde_json::Value> {
        self.http_json("POST", path, Some(&body))
    }

    /// Parses the answer into a `Value`.
    fn http_json<B: serde::Serialize>(
        &self,
        method: &str,
        path: &str,
        body: Option<&B>,
    ) -> Result<serde_json::Value> {
        let bytes = self.http_bytes(method, path, body)?;
        serde_json::from_slice(&bytes).map_err(json_error)
    }

    /// Parses the answer into whatever the caller asked for, without building a `Value` first.
    ///
    /// Parsing into a `Value` costs an allocation per node: measured at 460 for a 12.5 kB hash
    /// answer, against 65 for the decode that then read it. A caller that knows the shape pays
    /// neither.
    fn http_typed<B: serde::Serialize, T: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        path: &str,
        body: Option<&B>,
    ) -> Result<T> {
        let bytes = self.http_bytes(method, path, body)?;
        serde_json::from_slice(&bytes).map_err(json_error)
    }

    fn http_bytes<B: serde::Serialize>(
        &self,
        method: &str,
        path: &str,
        body: Option<&B>,
    ) -> Result<Vec<u8>> {
        // Both were worked out once at connect: the endpoint is not re-parsed and the
        // Authorization value is not rebuilt for every request.
        let prefix = self.uri_prefix.as_deref().map_err(|message| Error {
            code: 0,
            message: message.to_string(),
        })?;
        let payload = match body {
            Some(body) => serde_json::to_string(body).map_err(json_error)?,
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
        Ok(bytes)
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

/// A receipt must be present, not defaulted.
#[cfg(all(test, feature = "proxy"))]
mod required_answer {
    use super::*;

    #[derive(serde::Deserialize, Debug, PartialEq)]
    struct Receipt {
        landed: u64,
    }

    fn read(wire: &str) -> Option<Receipt> {
        let envelope: RequiredServiceEnvelope<Receipt> = serde_json::from_str(wire).unwrap();
        envelope.response
    }

    #[test]
    fn a_present_answer_decodes_and_an_absent_one_does_not_default() {
        assert_eq!(
            read(r#"{"response":{"landed":3}}"#),
            Some(Receipt { landed: 3 })
        );
        // The `Value` path failed to parse an absent or null answer into the receipt, so these
        // must stay refusals. Defaulting here would report a write that landed nothing as a
        // successful write of nothing.
        assert_eq!(read(r#"{}"#), None);
        assert_eq!(read(r#"{"response":null}"#), None);
        assert_eq!(read(r#"{"status":{"ok":true}}"#), None);
    }

    #[test]
    fn the_status_is_still_read_when_the_answer_is_absent() {
        let envelope: RequiredServiceEnvelope<Receipt> =
            serde_json::from_str(r#"{"status":{"ok":false,"message":"nope"}}"#).unwrap();
        assert!(!envelope.status.ok);
        assert_eq!(envelope.status.message, "nope");
        assert!(envelope.response.is_none());
    }
}
