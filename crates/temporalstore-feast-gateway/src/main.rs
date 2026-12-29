// SPDX-License-Identifier: Apache-2.0

use std::env;
use std::error::Error;
use std::mem;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{
    header::{HeaderName, HeaderValue, CONNECTION, CONTENT_TYPE, TE, UPGRADE},
    uri::{Authority, PathAndQuery},
    HeaderMap, Method, StatusCode, Uri, Version,
};
use axum::response::{IntoResponse, Response};
use axum::Router;
use hyper::upgrade;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use tokio::net::TcpListener;

struct Gateway {
    upstream: Authority,
    grpc_upstream: Authority,
    client: Client<HttpConnector, Body>,
    grpc_client: Client<HttpConnector, Body>,
}

impl Gateway {
    fn new(upstream: Authority, grpc_upstream: Authority) -> Self {
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        connector.set_connect_timeout(Some(Duration::from_secs(3)));
        let client = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .retry_canceled_requests(false)
            .build(connector.clone());
        let grpc_client = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .retry_canceled_requests(false)
            .http2_only(true)
            .build(connector);
        Self {
            upstream,
            grpc_upstream,
            client,
            grpc_client,
        }
    }

    fn router(self) -> Router {
        Router::new().fallback(forward).with_state(Arc::new(self))
    }
}

const HOP_BY_HOP_HEADERS: [HeaderName; 9] = [
    CONNECTION,
    HeaderName::from_static("keep-alive"),
    HeaderName::from_static("proxy-authenticate"),
    HeaderName::from_static("proxy-authorization"),
    HeaderName::from_static("proxy-connection"),
    HeaderName::from_static("te"),
    HeaderName::from_static("trailer"),
    HeaderName::from_static("transfer-encoding"),
    HeaderName::from_static("upgrade"),
];

const FORWARDED_HEADERS: [HeaderName; 5] = [
    HeaderName::from_static("forwarded"),
    HeaderName::from_static("x-forwarded-for"),
    HeaderName::from_static("x-forwarded-host"),
    HeaderName::from_static("x-forwarded-proto"),
    HeaderName::from_static("x-forwarded-port"),
];

fn remove_connection_headers(headers: &mut HeaderMap) {
    fn nominated_names(value: &HeaderValue) -> impl Iterator<Item = &str> + '_ {
        value
            .to_str()
            .ok()
            .into_iter()
            .flat_map(|value| value.split(','))
            .filter_map(|name| {
                let name = name.trim();
                if name.eq_ignore_ascii_case("keep-alive") || name.eq_ignore_ascii_case("upgrade") {
                    return None;
                }
                Some(name)
            })
    }

    let mut connection = headers.get_all(CONNECTION).iter();
    if let Some(first) = connection.next() {
        if connection.next().is_none() {
            let first = first.clone();
            for name in nominated_names(&first) {
                headers.remove(name);
            }
        } else {
            let nominated: Vec<_> = headers
                .get_all(CONNECTION)
                .iter()
                .flat_map(nominated_names)
                .filter_map(|name| HeaderName::from_bytes(name.as_bytes()).ok())
                .collect();
            for name in nominated {
                headers.remove(name);
            }
        }
    }
    for name in &HOP_BY_HOP_HEADERS {
        headers.remove(name);
    }
}

fn has_websocket_upgrade(headers: &HeaderMap) -> bool {
    headers
        .get(UPGRADE)
        .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"websocket"))
        && headers.get_all(CONNECTION).iter().any(|value| {
            value.to_str().is_ok_and(|tokens| {
                tokens
                    .split(',')
                    .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
            })
        })
}

fn set_websocket_upgrade(headers: &mut HeaderMap) {
    headers.insert(CONNECTION, HeaderValue::from_static("upgrade"));
    headers.insert(UPGRADE, HeaderValue::from_static("websocket"));
}

fn gateway_error(status: StatusCode, detail: &'static str) -> Response {
    (status, [(CONTENT_TYPE, "application/json")], detail).into_response()
}

async fn forward(State(gateway): State<Arc<Gateway>>, mut request: Request) -> Response {
    if request.method() == Method::CONNECT {
        return gateway_error(
            StatusCode::METHOD_NOT_ALLOWED,
            r#"{"detail":"CONNECT is unavailable"}"#,
        );
    }
    let path = mem::take(request.uri_mut())
        .into_parts()
        .path_and_query
        .unwrap_or_else(|| PathAndQuery::from_static("/"));
    if !path.as_str().starts_with('/') {
        return gateway_error(
            StatusCode::BAD_REQUEST,
            r#"{"detail":"Invalid HTTP target"}"#,
        );
    }
    let grpc = request.version() == Version::HTTP_2
        && request.headers().get(CONTENT_TYPE).is_some_and(|value| {
            let media_type = value
                .as_bytes()
                .split(|&byte| byte == b';')
                .next()
                .unwrap_or_default();
            matches!(media_type, b"application/grpc" | b"application/grpc+proto")
        });
    let (authority, client) = if grpc {
        (&gateway.grpc_upstream, &gateway.grpc_client)
    } else {
        (&gateway.upstream, &gateway.client)
    };
    let upstream = Uri::builder()
        .scheme("http")
        .authority(authority.clone())
        .path_and_query(path)
        .build();
    let Ok(upstream) = upstream else {
        return gateway_error(
            StatusCode::BAD_REQUEST,
            r#"{"detail":"Invalid HTTP target"}"#,
        );
    };
    let websocket = request.method() == Method::GET
        && upstream.path() == "/ws/chat"
        && has_websocket_upgrade(request.headers());
    let downstream = websocket.then(|| upgrade::on(&mut request));
    *request.uri_mut() = upstream;
    if !grpc {
        *request.version_mut() = Version::HTTP_11;
    }
    remove_connection_headers(request.headers_mut());
    if websocket {
        set_websocket_upgrade(request.headers_mut());
    }
    if grpc {
        request
            .headers_mut()
            .insert(TE, HeaderValue::from_static("trailers"));
    }
    for name in &FORWARDED_HEADERS {
        request.headers_mut().remove(name);
    }
    match client.request(request).await {
        Ok(mut response) => {
            if response.status() == StatusCode::SWITCHING_PROTOCOLS {
                let Some(downstream) =
                    downstream.filter(|_| has_websocket_upgrade(response.headers()))
                else {
                    return gateway_error(
                        StatusCode::BAD_GATEWAY,
                        r#"{"detail":"Invalid Feast upgrade"}"#,
                    );
                };
                let upstream = upgrade::on(&mut response);
                remove_connection_headers(response.headers_mut());
                set_websocket_upgrade(response.headers_mut());
                tokio::spawn(async move {
                    if let Ok((downstream, upstream)) = tokio::try_join!(downstream, upstream) {
                        let _ = tokio::io::copy_bidirectional(
                            &mut TokioIo::new(downstream),
                            &mut TokioIo::new(upstream),
                        )
                        .await;
                    }
                });
                return response.map(Body::new);
            }
            let mut response = response.map(Body::new);
            remove_connection_headers(response.headers_mut());
            response
        }
        Err(_) => gateway_error(
            StatusCode::BAD_GATEWAY,
            r#"{"detail":"Feast upstream unavailable"}"#,
        ),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let bind = env::var("TS_FEAST_GATEWAY_BIND").unwrap_or_else(|_| "127.0.0.1:17103".into());
    let upstream = env::var("TS_FEAST_UPSTREAM").unwrap_or_else(|_| "127.0.0.1:6566".into());
    let upstream: Authority = upstream.parse()?;
    if upstream.as_str().contains('@') || upstream.port_u16().is_none() {
        return Err("TS_FEAST_UPSTREAM must be a host:port authority".into());
    }
    let grpc_upstream = env::var("TS_FEAST_GRPC_UPSTREAM")
        .unwrap_or_else(|_| "127.0.0.1:6567".into());
    let grpc_upstream: Authority = grpc_upstream.parse()?;
    if grpc_upstream.as_str().contains('@') || grpc_upstream.port_u16().is_none() {
        return Err("TS_FEAST_GRPC_UPSTREAM must be a host:port authority".into());
    }
    let listener = TcpListener::bind(bind).await?;
    eprintln!("Feast HTTP and gRPC gateway listening on {}", listener.local_addr()?);
    axum::serve(listener, Gateway::new(upstream, grpc_upstream).router())
        .tcp_nodelay(true)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;

    #[tokio::test]
    async fn forwards_feast_routes_without_changing_schemas_or_errors() {
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream: Authority = upstream_listener
            .local_addr()
            .unwrap()
            .to_string()
            .parse()
            .unwrap();
        let upstream_task = tokio::spawn(async move {
            let app = Router::new().fallback(|request: Request| async move {
                let (parts, body) = request.into_parts();
                match parts.uri.path() {
                    "/openapi.json" => (
                        [(CONTENT_TYPE, "application/json")],
                        r#"{"openapi":"3.1.0"}"#,
                    )
                        .into_response(),
                    "/get-online-features" => {
                        assert_eq!(parts.method, Method::POST);
                        assert_eq!(parts.uri.query(), Some("debug=1"));
                        assert_eq!(parts.headers["authorization"], "Bearer token");
                        assert_eq!(parts.headers[CONTENT_TYPE], "application/json");
                        assert!(!parts.headers.contains_key("x-hop"));
                        assert!(!parts.headers.contains_key("x-second-hop"));
                        assert!(!parts.headers.contains_key("x-forwarded-for"));
                        let body = to_bytes(body, 1024).await.unwrap();
                        assert_eq!(body.as_ref(), br#"{"features":["driver:rate"]}"#);
                        (
                            StatusCode::UNPROCESSABLE_ENTITY,
                            [
                                (CONTENT_TYPE, "application/json"),
                                (CONNECTION, "x-upstream-hop"),
                                (HeaderName::from_static("x-upstream-hop"), "skip"),
                            ],
                            r#"{"detail":[{"loc":["body","entities"],"msg":"Field required"}]}"#,
                        )
                            .into_response()
                    }
                    _ => StatusCode::NOT_FOUND.into_response(),
                }
            });
            axum::serve(upstream_listener, app).await.unwrap();
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway_address = listener.local_addr().unwrap();
        let gateway_task = tokio::spawn(async move {
            axum::serve(listener, Gateway::new(upstream.clone(), upstream).router())
                .await
                .unwrap();
        });
        let client = Client::builder(TokioExecutor::new()).build_http::<Body>();
        let response = client
            .get(
                format!("http://{gateway_address}/openapi.json")
                    .parse()
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(Body::new(response.into_body()), 1024)
                .await
                .unwrap()
                .as_ref(),
            br#"{"openapi":"3.1.0"}"#,
        );
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!(
                "http://{gateway_address}/get-online-features?debug=1"
            ))
            .header("authorization", "Bearer token")
            .header(CONTENT_TYPE, "application/json")
            .header(CONNECTION, "Keep-Alive, x-hop")
            .header(CONNECTION, "x-second-hop, Upgrade")
            .header("x-hop", "skip")
            .header("x-second-hop", "skip")
            .header("x-forwarded-for", "192.0.2.1")
            .body(Body::from(r#"{"features":["driver:rate"]}"#))
            .unwrap();
        let response = client.request(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
        assert!(!response.headers().contains_key("x-upstream-hop"));
        assert_eq!(
            to_bytes(Body::new(response.into_body()), 1024)
                .await
                .unwrap()
                .as_ref(),
            br#"{"detail":[{"loc":["body","entities"],"msg":"Field required"}]}"#,
        );
        gateway_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn forwards_the_chat_upgrade_and_streams_both_directions() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpStream;

        async fn read_headers(stream: &mut TcpStream) -> String {
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") {
                bytes.push(stream.read_u8().await.unwrap());
            }
            String::from_utf8(bytes).unwrap()
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream: Authority = listener.local_addr().unwrap().to_string().parse().unwrap();
        let upstream_task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let headers = read_headers(&mut stream).await.to_ascii_lowercase();
            assert!(headers.starts_with("get /ws/chat http/1.1\r\n"));
            assert!(headers.contains("\r\nconnection: upgrade\r\n"));
            assert!(headers.contains("\r\nupgrade: websocket\r\n"));
            assert!(!headers.contains("\r\nx-connection-local:"));
            stream.write_all(
                b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"
            ).await.unwrap();
            let mut ping = [0; 4];
            stream.read_exact(&mut ping).await.unwrap();
            assert_eq!(&ping, b"ping");
            stream.write_all(b"pong").await.unwrap();
        });

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let gateway_task = tokio::spawn(async move {
            axum::serve(listener, Gateway::new(upstream.clone(), upstream).router()).await.unwrap();
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut client = TcpStream::connect(address).await.unwrap();
            client.write_all(
                b"GET /ws/chat HTTP/1.1\r\nHost: localhost\r\nConnection: x-connection-local, Upgrade\r\nUpgrade: websocket\r\nX-Connection-Local: remove\r\n\r\n"
            ).await.unwrap();
            let headers = read_headers(&mut client).await.to_ascii_lowercase();
            assert!(headers.starts_with("http/1.1 101 "));
            assert!(headers.contains("\r\nupgrade: websocket\r\n"));
            client.write_all(b"ping").await.unwrap();
            let mut pong = [0; 4];
            client.read_exact(&mut pong).await.unwrap();
            assert_eq!(&pong, b"pong");
            upstream_task.await.unwrap();
        }).await.unwrap();
        gateway_task.abort();
    }

    #[tokio::test]
    async fn routes_native_feast_grpc_to_the_http2_upstream() {
        const METHOD: &str = "/feast.serving.GrpcFeatureServer/GetOnlineFeatures";
        const RECORD: &[u8] = &[0, 0, 0, 0, 2, 8, 1];
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let grpc: Authority = listener.local_addr().unwrap().to_string().parse().unwrap();
        let upstream_task = tokio::spawn(async move {
            let app = Router::new().fallback(|request: Request| async move {
                assert_eq!(request.version(), Version::HTTP_2);
                assert_eq!(request.uri().path(), METHOD);
                assert_eq!(request.headers()[TE], "trailers");
                assert_eq!(to_bytes(request.into_body(), 1024).await.unwrap(), RECORD);
                ([(CONTENT_TYPE, "application/grpc")], RECORD).into_response()
            });
            axum::serve(listener, app).await.unwrap();
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let gateway_task = tokio::spawn(async move {
            let http = "127.0.0.1:1".parse().unwrap();
            axum::serve(listener, Gateway::new(http, grpc).router()).await.unwrap();
        });
        let client = Client::builder(TokioExecutor::new())
            .http2_only(true)
            .build(HttpConnector::new());
        let request = Request::builder()
            .method(Method::POST)
            .version(Version::HTTP_2)
            .uri(format!("http://{address}{METHOD}"))
            .header(CONTENT_TYPE, "application/grpc+proto")
            .body(Body::from(RECORD))
            .unwrap();
        let response = tokio::time::timeout(Duration::from_secs(5), client.request(request))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/grpc");
        assert_eq!(to_bytes(Body::new(response.into_body()), 1024).await.unwrap(), RECORD);
        gateway_task.abort();
        upstream_task.abort();
    }
}
