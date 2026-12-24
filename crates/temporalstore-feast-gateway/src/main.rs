// SPDX-License-Identifier: Apache-2.0

use std::env;
use std::error::Error;
use std::mem;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{
    header::{HeaderName, CONNECTION, CONTENT_TYPE},
    uri::{Authority, PathAndQuery},
    HeaderMap, Method, StatusCode, Uri,
};
use axum::response::{IntoResponse, Response};
use axum::Router;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioTimer};
use tokio::net::TcpListener;

#[derive(Clone)]
struct Gateway {
    upstream: Authority,
    client: Client<HttpConnector, Body>,
}

impl Gateway {
    fn new(upstream: Authority) -> Self {
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        connector.set_connect_timeout(Some(Duration::from_secs(3)));
        let client = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .retry_canceled_requests(false)
            .build(connector);
        Self { upstream, client }
    }

    fn router(self) -> Router {
        Router::new().fallback(forward).with_state(self)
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
    if headers.get_all(CONNECTION).iter().nth(1).is_none() {
        // Own the single value so its tokens can be processed in place.
        if let Some(value) = headers.remove(CONNECTION) {
            for name in nominated_headers(value.to_str().ok()) {
                headers.remove(name);
            }
        }
    } else {
        let nominated: Vec<_> = headers
            .get_all(CONNECTION)
            .iter()
            .flat_map(|value| nominated_headers(value.to_str().ok()))
            .filter_map(|name| HeaderName::from_bytes(name.as_bytes()).ok())
            .collect();
        for name in nominated {
            headers.remove(name);
        }
    }
    for name in &HOP_BY_HOP_HEADERS {
        headers.remove(name);
    }
}

fn nominated_headers(value: Option<&str>) -> impl Iterator<Item = &str> {
    value
        .into_iter()
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .filter(|name| {
            !name.eq_ignore_ascii_case("keep-alive") && !name.eq_ignore_ascii_case("upgrade")
        })
}

fn gateway_error(status: StatusCode, detail: &'static str) -> Response {
    (status, [(CONTENT_TYPE, "application/json")], detail).into_response()
}

async fn forward(State(gateway): State<Gateway>, mut request: Request) -> Response {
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
    let upstream = Uri::builder()
        .scheme("http")
        .authority(gateway.upstream)
        .path_and_query(path)
        .build();
    let Ok(upstream) = upstream else {
        return gateway_error(
            StatusCode::BAD_REQUEST,
            r#"{"detail":"Invalid HTTP target"}"#,
        );
    };
    *request.uri_mut() = upstream;
    remove_connection_headers(request.headers_mut());
    for name in &FORWARDED_HEADERS {
        request.headers_mut().remove(name);
    }
    match gateway.client.request(request).await {
        Ok(response) => {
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
    let listener = TcpListener::bind(bind).await?;
    eprintln!("Feast HTTP gateway listening on {}", listener.local_addr()?);
    axum::serve(listener, Gateway::new(upstream).router())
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
        let upstream = upstream_listener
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
            axum::serve(listener, Gateway::new(upstream).router())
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
}
