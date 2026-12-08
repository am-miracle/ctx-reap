mod config;

use std::{error::Error, io::IsTerminal, sync::Arc, time::Duration};

use axum::{
    Router,
    body::{Body, Bytes, HttpBody, to_bytes},
    extract::State,
    http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
};
use config::{Config, Mode};
use ctx_reap_core::{Compaction, Policy};
use reqwest::{Client, Url};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

struct Proxy {
    client: Client,
    upstream_base: Url,
    max_request_bytes: usize,
    compaction: Option<Policy>,
}

#[derive(Clone, Copy)]
enum Protocol {
    ChatCompletions,
    Responses,
}

impl Protocol {
    fn for_route(method: &Method, route: &str) -> Option<Self> {
        match (method, route) {
            (&Method::POST, "chat/completions") => Some(Self::ChatCompletions),
            (&Method::POST, "responses") => Some(Self::Responses),
            _ => None,
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();

    let config = match std::env::var_os("CTX_REAP_CONFIG") {
        Some(path) => toml::from_str(&std::fs::read_to_string(path)?)?,
        None => Config::default(),
    };
    let proxy = Proxy {
        client: Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .build()?,
        upstream_base: config.upstream_base()?,
        max_request_bytes: config.max_request_bytes,
        compaction: match config.collection.mode {
            Mode::Off => None,
            Mode::ClosedExchanges => Some(Policy {
                min_output_bytes: config.collection.min_tool_output_bytes,
                retain_recent_exchanges: config.collection.retain_recent_exchanges,
            }),
        },
    };

    let app = Router::new().fallback(forward).with_state(Arc::new(proxy));
    let listener = TcpListener::bind(config.listen).await?;
    tracing::info!("ctx-reap listening on http://{}", listener.local_addr()?);
    axum::serve(listener, app).await?;
    Ok(())
}

async fn forward(
    State(proxy): State<Arc<Proxy>>,
    method: Method,
    uri: Uri,
    mut headers: HeaderMap,
    body: Body,
) -> Response {
    let Some(route) = uri.path().strip_prefix("/v1/") else {
        return error(StatusCode::NOT_FOUND, "ctx-reap forwards only /v1 routes");
    };
    let Some(url) = upstream_url(&proxy.upstream_base, route, uri.query()) else {
        return error(
            StatusCode::BAD_REQUEST,
            "request path resolves outside upstream_base_url",
        );
    };
    strip_hop_headers(&mut headers);
    headers.remove(header::HOST);

    let mut compaction = None;
    let body = match (proxy.compaction, Protocol::for_route(&method, route)) {
        (Some(policy), Some(protocol)) if !headers.contains_key(header::CONTENT_ENCODING) => {
            let Ok(bytes) = to_bytes(body, proxy.max_request_bytes).await else {
                return error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "request body exceeds max_request_bytes or could not be read",
                );
            };
            headers.remove(header::CONTENT_LENGTH);
            let (bytes, result) = compact_body(bytes, protocol, policy);
            if let Some(result) = result {
                if result.receipts > 0 {
                    tracing::info!(
                        route,
                        receipts = result.receipts,
                        omitted_bytes = result.omitted_bytes,
                        "compacted request"
                    );
                }
                compaction = Some(result);
            }
            reqwest::Body::from(bytes)
        }
        _ if body.size_hint().exact() == Some(0) => reqwest::Body::from(Bytes::new()),
        _ => reqwest::Body::wrap_stream(body.into_data_stream()),
    };

    let upstream = match proxy
        .client
        .request(method, url)
        .headers(headers)
        .body(body)
        .send()
        .await
    {
        Ok(upstream) => upstream,
        Err(err) => {
            tracing::warn!(route, %err, "upstream request failed");
            return error(
                StatusCode::BAD_GATEWAY,
                "ctx-reap could not reach the upstream provider",
            );
        }
    };

    let status = upstream.status();
    let mut headers = upstream.headers().clone();
    strip_hop_headers(&mut headers);
    if let Some(compaction) = compaction {
        headers.insert("x-ctx-reap-receipts", HeaderValue::from(compaction.receipts));
        headers.insert(
            "x-ctx-reap-omitted-bytes",
            HeaderValue::from(compaction.omitted_bytes),
        );
    }
    let mut response = Response::new(Body::from_stream(upstream.bytes_stream()));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

fn upstream_url(base: &Url, route: &str, query: Option<&str>) -> Option<Url> {
    let base_path = base.path().trim_end_matches('/');
    let mut url = Url::parse(&format!("{}/{route}", base.as_str().trim_end_matches('/'))).ok()?;
    if !url.path().starts_with(&format!("{base_path}/")) {
        return None;
    }
    url.set_query(query);
    Some(url)
}

fn compact_body(bytes: Bytes, protocol: Protocol, policy: Policy) -> (Bytes, Option<Compaction>) {
    let Ok(mut payload) = serde_json::from_slice::<Value>(&bytes) else {
        return (bytes, None);
    };
    let field = match protocol {
        Protocol::ChatCompletions => "messages",
        Protocol::Responses => "input",
    };
    let Some(items) = payload.get_mut(field).and_then(Value::as_array_mut) else {
        return (bytes, None);
    };
    let compaction = match protocol {
        Protocol::ChatCompletions => ctx_reap_core::compact_chat_messages(items, policy),
        Protocol::Responses => ctx_reap_core::compact_responses_input(items, policy),
    };
    if compaction.receipts == 0 {
        return (bytes, Some(compaction));
    }
    (Bytes::from(payload.to_string()), Some(compaction))
}

fn error(status: StatusCode, message: &str) -> Response {
    (status, axum::Json(json!({"error": {"message": message}}))).into_response()
}

fn strip_hop_headers(headers: &mut HeaderMap) {
    for value in headers
        .get_all(header::CONNECTION)
        .iter()
        .cloned()
        .collect::<Vec<_>>()
    {
        if let Ok(value) = value.to_str() {
            for name in value.split(',') {
                headers.remove(name.trim());
            }
        }
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_v1_routes_onto_the_upstream_base() {
        let base = Url::parse("https://example.com/api/v1").unwrap();

        assert_eq!(
            upstream_url(&base, "models", Some("limit=5")).unwrap().as_str(),
            "https://example.com/api/v1/models?limit=5"
        );
        assert_eq!(
            upstream_url(&base, "responses", None).unwrap().as_str(),
            "https://example.com/api/v1/responses"
        );
        assert!(upstream_url(&base, "../admin", None).is_none());
        assert!(upstream_url(&base, "%2e%2e/admin", None).is_none());
    }

    #[test]
    fn rewritten_body_keeps_key_order_and_numbers() {
        let output = "x".repeat(2000);
        let body = format!(
            r#"{{"model":"m","seed":123456789012345678901234567890,"temperature":0.70,"messages":[{{"role":"user","content":"hi"}},{{"role":"assistant","tool_calls":[{{"id":"c"}}]}},{{"tool_call_id":"c","role":"tool","content":"{output}"}},{{"role":"assistant","content":"done"}}],"stream":true}}"#
        );
        let policy = Policy {
            min_output_bytes: 1024,
            retain_recent_exchanges: 0,
        };

        let (rewritten, compaction) =
            compact_body(Bytes::from(body), Protocol::ChatCompletions, policy);
        let rewritten = String::from_utf8(rewritten.to_vec()).unwrap();

        assert_eq!(compaction.unwrap().receipts, 1);
        assert!(rewritten.starts_with(
            r#"{"model":"m","seed":123456789012345678901234567890,"temperature":0.70,"messages":"#
        ));
        assert!(rewritten.contains(r#"{"tool_call_id":"c","role":"tool","content":"[ctx-reap: "#));
        assert!(rewritten.ends_with(r#""stream":true}"#));
    }
}
