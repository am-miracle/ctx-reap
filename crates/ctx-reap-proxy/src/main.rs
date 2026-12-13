mod config;
mod usage;

use std::{
    error::Error,
    io::IsTerminal,
    sync::Arc,
    time::{Duration, SystemTime},
};

use axum::{
    Router,
    body::{Body, Bytes, HttpBody, to_bytes},
    extract::State,
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
};
use config::{Config, Mode};
use ctx_reap_core::{
    Policy, Protocol,
    projection::{
        BranchId, Digest, Epoch, EpochRequest, Expired, Owner, OwnerKey, ProjectionStore,
        Projector, StoreError, estimate_tokens,
    },
};
use ctx_reap_store::SqliteProjectionStore;
use futures_util::StreamExt;
use reqwest::{Client, Url};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;
use usage::UsageTap;

const CONVERSATION: HeaderName = HeaderName::from_static("x-ctx-reap-conversation");
const ADVANCE: HeaderName = HeaderName::from_static("x-ctx-reap-advance");

struct Proxy {
    client: Client,
    upstream_base: Url,
    max_request_bytes: usize,
    collection: Collection,
}

enum Collection {
    Off,
    ClosedExchanges(Policy),
    Epochs(Arc<Epochs>),
}

struct Epochs {
    projector: Projector<Box<dyn ProjectionStore + Send + Sync>>,
    owner_key: OwnerKey,
}

#[derive(Default)]
struct Report {
    projected: Option<Projected>,
    receipts: usize,
    omitted_bytes: usize,
}

#[derive(Clone, Copy)]
struct Projected {
    branch: BranchId,
    epoch: Epoch,
    estimated_tokens: u64,
    calibrated_tokens: u64,
}

fn protocol_for_route(method: &Method, route: &str) -> Option<Protocol> {
    match (method, route) {
        (&Method::POST, "chat/completions") => Some(Protocol::ChatCompletions),
        (&Method::POST, "responses") => Some(Protocol::Responses),
        _ => None,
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
    let policy = Policy {
        min_output_bytes: config.collection.min_tool_output_bytes,
        retain_recent_exchanges: config.collection.retain_recent_exchanges,
    };
    let collection = match config.collection.mode {
        Mode::Off => Collection::Off,
        Mode::ClosedExchanges => Collection::ClosedExchanges(policy),
        Mode::Epochs => {
            let epochs = &config.collection.epochs;
            let advance = epochs.policy()?;
            let path = epochs.owner_key_path()?;
            let owner_key = ctx_reap_store::load_or_create_owner_key(&path)
                .map_err(|err| format!("owner key {}: {err}", path.display()))?;
            let path = epochs.database_path()?;
            let store = SqliteProjectionStore::open(&path)
                .map_err(|err| format!("projection store {}: {err}", path.display()))?;
            let store: Box<dyn ProjectionStore + Send + Sync> = Box::new(store);
            let state = Arc::new(Epochs {
                projector: Projector::new(store, policy, advance)
                    .archive_outputs(epochs.archive_outputs),
                owner_key,
            });
            if let Some(retention) = epochs.branch_retention() {
                spawn_expiry(Arc::clone(&state), retention);
            }
            Collection::Epochs(state)
        }
    };
    let proxy = Proxy {
        client: Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .build()?,
        upstream_base: config.upstream_base()?,
        max_request_bytes: config.max_request_bytes,
        collection,
    };

    let listener = TcpListener::bind(config.listen).await?;
    tracing::info!("ctx-reap listening on http://{}", listener.local_addr()?);
    axum::serve(listener, app(proxy)).await?;
    Ok(())
}

/// expires once at startup, then at most hourly
fn spawn_expiry(epochs: Arc<Epochs>, retention: Duration) {
    let period = retention.min(Duration::from_secs(60 * 60));
    tokio::spawn(async move {
        let mut ticks = tokio::time::interval(period);
        loop {
            ticks.tick().await;
            let epochs = Arc::clone(&epochs);
            let cutoff = SystemTime::now()
                .checked_sub(retention)
                .unwrap_or(SystemTime::UNIX_EPOCH);
            match tokio::task::spawn_blocking(move || epochs.projector.expire(cutoff)).await {
                Ok(Ok(Expired {
                    branches: 0,
                    records: 0,
                })) => {}
                Ok(Ok(Expired { branches, records })) => {
                    tracing::info!(
                        branches,
                        records,
                        "expired unused branches and archived outputs"
                    );
                }
                Ok(Err(err)) => tracing::warn!(%err, "branch expiry failed"),
                Err(err) => tracing::warn!(%err, "branch expiry task failed"),
            }
        }
    });
}

fn app(proxy: Proxy) -> Router {
    Router::new().fallback(forward).with_state(Arc::new(proxy))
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
    let conversation = headers.remove(CONVERSATION);
    let advance = headers.remove(ADVANCE);

    let protocol = protocol_for_route(&method, route)
        .filter(|_| !headers.contains_key(header::CONTENT_ENCODING));
    let mut report: Option<Report> = None;
    let mut calibrating = None;
    let body = match (&proxy.collection, protocol) {
        (Collection::ClosedExchanges(policy), Some(protocol)) => {
            let bytes = match buffer(body, &mut headers, proxy.max_request_bytes).await {
                Ok(bytes) => bytes,
                Err(response) => return response,
            };
            let (bytes, result) = compact_body(bytes, protocol, *policy);
            if let Some(result) = &result
                && result.receipts > 0
            {
                tracing::info!(
                    route,
                    receipts = result.receipts,
                    omitted_bytes = result.omitted_bytes,
                    "compacted request"
                );
            }
            report = result;
            reqwest::Body::from(bytes)
        }
        (Collection::Epochs(epochs), Some(protocol)) => {
            let requested = match advance.as_ref().map(parse_epoch) {
                Some(None) => {
                    return error(
                        StatusCode::BAD_REQUEST,
                        "x-ctx-reap-advance must be an epoch number",
                    );
                }
                Some(epoch) => epoch,
                None => None,
            };
            let bytes = match buffer(body, &mut headers, proxy.max_request_bytes).await {
                Ok(bytes) => bytes,
                Err(response) => return response,
            };
            let owner = epochs.owner_key.owner(
                headers
                    .get(header::AUTHORIZATION)
                    .map(HeaderValue::as_bytes),
                conversation.as_ref().map(HeaderValue::as_bytes),
            );
            let (bytes, result) =
                project_body(Arc::clone(epochs), bytes, protocol, owner, requested, route).await;
            if let Some(projected) = result.as_ref().and_then(|report| report.projected) {
                // usage must stay readable for calibration; the proxy is local, so the
                // uncompressed response only crosses loopback
                headers.remove(header::ACCEPT_ENCODING);
                calibrating = Some((Arc::clone(epochs), projected));
            }
            report = result;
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
    if let Some(report) = report {
        headers.insert("x-ctx-reap-receipts", HeaderValue::from(report.receipts));
        headers.insert(
            "x-ctx-reap-omitted-bytes",
            HeaderValue::from(report.omitted_bytes),
        );
        if let Some(projected) = report.projected {
            headers.insert("x-ctx-reap-epoch", HeaderValue::from(projected.epoch.0));
            headers.insert(
                "x-ctx-reap-estimated-tokens",
                HeaderValue::from(projected.calibrated_tokens),
            );
        }
    }
    let stream = upstream.bytes_stream();
    let body = match calibrating {
        Some((epochs, projected))
            if status.is_success() && !headers.contains_key(header::CONTENT_ENCODING) =>
        {
            let event_stream = headers
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.starts_with("text/event-stream"));
            let mut tap = UsageTap::new(event_stream, move |prompt_tokens| {
                calibrate(epochs, projected, prompt_tokens);
            });
            Body::from_stream(stream.map(move |chunk| {
                if let Ok(bytes) = &chunk {
                    tap.feed(bytes);
                }
                chunk
            }))
        }
        _ => Body::from_stream(stream),
    };
    let mut response = Response::new(body);
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

fn calibrate(epochs: Arc<Epochs>, projected: Projected, prompt_tokens: u64) {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    runtime.spawn_blocking(move || {
        let branch = projected.branch;
        match epochs
            .projector
            .calibrate(branch, projected.estimated_tokens, prompt_tokens)
        {
            Ok(Some(calibration)) => tracing::debug!(
                branch = branch.0,
                prompt_tokens,
                estimated_tokens = projected.estimated_tokens,
                calibration,
                "calibrated token estimate"
            ),
            Ok(None) | Err(StoreError::UnknownBranch(_)) => {}
            Err(err) => tracing::warn!(branch = branch.0, %err, "calibration failed"),
        }
    });
}

async fn buffer(body: Body, headers: &mut HeaderMap, limit: usize) -> Result<Bytes, Response> {
    let bytes = to_bytes(body, limit).await.map_err(|_| {
        error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "request body exceeds max_request_bytes or could not be read",
        )
    })?;
    headers.remove(header::CONTENT_LENGTH);
    Ok(bytes)
}

fn parse_epoch(value: &HeaderValue) -> Option<Epoch> {
    value.to_str().ok()?.trim().parse().ok().map(Epoch)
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

fn compact_body(bytes: Bytes, protocol: Protocol, policy: Policy) -> (Bytes, Option<Report>) {
    let Ok(mut payload) = serde_json::from_slice::<Value>(&bytes) else {
        return (bytes, None);
    };
    let Some(items) = payload
        .get_mut(protocol.items_field())
        .and_then(Value::as_array_mut)
    else {
        return (bytes, None);
    };
    let compaction = match protocol {
        Protocol::ChatCompletions => ctx_reap_core::compact_chat_messages(items, policy),
        Protocol::Responses => ctx_reap_core::compact_responses_input(items, policy),
    };
    let report = Report {
        projected: None,
        receipts: compaction.receipts,
        omitted_bytes: compaction.omitted_bytes,
    };
    if compaction.receipts == 0 {
        return (bytes, Some(report));
    }
    (Bytes::from(payload.to_string()), Some(report))
}

/// requests chained with `previous_response_id` carry only new items, so they
/// have no complete history to identify a branch and pass through unchanged.
async fn project_body(
    epochs: Arc<Epochs>,
    bytes: Bytes,
    protocol: Protocol,
    owner: Owner,
    requested: Option<Epoch>,
    route: &str,
) -> (Bytes, Option<Report>) {
    let Ok(payload) = serde_json::from_slice::<Value>(&bytes) else {
        return (bytes, None);
    };
    if !payload[protocol.items_field()].is_array() || !payload["previous_response_id"].is_null() {
        return (bytes, None);
    }

    // hashing and projecting a large history is CPU-bound and runs under the projector lock
    let joined = tokio::task::spawn_blocking(move || {
        let definitions = Digest::of_definitions(&payload);
        let mut payload = payload;
        let items = payload[protocol.items_field()].take();
        let overhead_tokens = estimate_tokens(std::slice::from_ref(&payload));
        let result = epochs.projector.project(&EpochRequest {
            owner,
            protocol,
            items: items.as_array().map_or(&[][..], Vec::as_slice),
            definitions,
            overhead_tokens,
            requested,
            now: SystemTime::now(),
        });
        payload[protocol.items_field()] = items;
        (payload, result)
    })
    .await;

    let (mut payload, projection) = match joined {
        Ok((payload, Ok(Some(projection)))) => (payload, projection),
        Ok((_, Ok(None))) => return (bytes, None),
        Ok((_, Err(err))) => {
            tracing::warn!(route, %err, "projection store failed; forwarding the original history");
            return (bytes, None);
        }
        Err(err) => {
            tracing::warn!(route, %err, "projection task failed; forwarding the original history");
            return (bytes, None);
        }
    };
    if let Some(err) = &projection.advance_error {
        tracing::warn!(
            route,
            branch = projection.branch.0,
            epoch = projection.epoch.0,
            %err,
            "advance failed; forwarding the current epoch"
        );
    }
    if let Some(advance) = projection.advance {
        tracing::info!(
            route,
            branch = projection.branch.0,
            epoch = projection.epoch.0,
            trigger = ?advance.trigger,
            exchanges = advance.exchanges,
            saved_tokens = advance.saved_tokens,
            "advanced epoch"
        );
    }
    let report = Report {
        projected: Some(Projected {
            branch: projection.branch,
            epoch: projection.epoch,
            estimated_tokens: projection.estimated_tokens,
            calibrated_tokens: projection.calibrated_tokens,
        }),
        receipts: projection.receipts,
        omitted_bytes: projection.omitted_bytes,
    };
    if projection.receipts == 0 {
        return (bytes, Some(report));
    }
    payload[protocol.items_field()] = Value::Array(projection.items);
    (Bytes::from(payload.to_string()), Some(report))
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
    use std::sync::Mutex;

    use ctx_reap_core::projection::{
        AdvancePolicy, MemoryProjectionStore, Recall, RefId, digest_chain,
    };

    use super::*;

    type Captured = Arc<Mutex<Vec<(HeaderMap, Value)>>>;

    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            let dir =
                std::env::temp_dir().join(format!("ctx-reap-proxy-{}-{name}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            Self(dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    async fn serve(router: Router) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        format!("http://{addr}")
    }

    async fn epoch_proxy() -> (String, Captured) {
        let (proxy, captured, _) = epoch_proxy_over(Box::new(MemoryProjectionStore::new())).await;
        (proxy, captured)
    }

    async fn epoch_proxy_over(
        store: Box<dyn ProjectionStore + Send + Sync>,
    ) -> (String, Captured, Arc<Epochs>) {
        let captured = Captured::default();
        let sink = Arc::clone(&captured);
        let upstream = Router::new().fallback(move |headers: HeaderMap, body: Bytes| {
            let sink = Arc::clone(&sink);
            async move {
                let body: Value = serde_json::from_slice(&body).unwrap();
                let prompt_tokens = reported_prompt_tokens(&body);
                let stream = body["stream"] == true;
                sink.lock().unwrap().push((headers, body));
                if stream {
                    let events = format!(
                        "data: {{\"choices\":[{{\"delta\":{{}}}}],\"usage\":null}}\n\n\
                         data: {{\"choices\":[],\"usage\":{{\"prompt_tokens\":{prompt_tokens}}}}}\n\n\
                         data: [DONE]\n\n"
                    );
                    ([(header::CONTENT_TYPE, "text/event-stream")], events).into_response()
                } else {
                    axum::Json(json!({"usage": {"prompt_tokens": prompt_tokens}})).into_response()
                }
            }
        });
        let projector = Projector::new(
            store,
            Policy {
                min_output_bytes: 100,
                retain_recent_exchanges: 1,
            },
            AdvancePolicy {
                high_watermark: u64::MAX,
                low_watermark: 0,
                min_reduction: 10,
                cache_retention: Duration::from_secs(300),
            },
        )
        .archive_outputs(true);
        let epochs = Arc::new(Epochs {
            projector,
            owner_key: OwnerKey::from_bytes([0; 32]),
        });
        let proxy = Proxy {
            client: Client::new(),
            upstream_base: Url::parse(&format!("{}/v1", serve(upstream).await)).unwrap(),
            max_request_bytes: 1 << 20,
            collection: Collection::Epochs(Arc::clone(&epochs)),
        };
        (serve(app(proxy)).await, captured, epochs)
    }

    fn receipt_refs(messages: &Value) -> Vec<RefId> {
        messages
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|message| {
                let text = message["content"].as_str()?;
                let start = text.find("ref_id ")? + "ref_id ".len();
                RefId::parse(text.get(start..start + 32)?)
            })
            .collect()
    }

    /// the mock provider counts twice the proxy's uncalibrated estimate
    fn reported_prompt_tokens(body: &Value) -> u64 {
        2 * estimate_tokens(std::slice::from_ref(body))
    }

    fn history(exchanges: usize) -> Value {
        let messages: Vec<_> = (0..exchanges)
            .flat_map(|n| {
                let id = format!("call_{n}");
                [
                    json!({"role": "user", "content": format!("request {n}")}),
                    json!({"role": "assistant", "tool_calls": [{"id": id}]}),
                    json!({"role": "tool", "tool_call_id": id, "content": "tool result ".repeat(40)}),
                    json!({"role": "assistant", "content": format!("answer {n}")}),
                ]
            })
            .collect();
        json!({"model": "m", "messages": messages})
    }

    async fn send(
        proxy: &str,
        body: &Value,
        authorization: &str,
        conversation: &str,
        advance: Option<&str>,
    ) -> reqwest::Response {
        let mut request = Client::new()
            .post(format!("{proxy}/v1/chat/completions"))
            .header(header::AUTHORIZATION, authorization)
            .header(CONVERSATION, conversation)
            .header(header::ACCEPT_ENCODING, "gzip")
            .body(body.to_string());
        if let Some(advance) = advance {
            request = request.header(ADVANCE, advance);
        }
        request.send().await.unwrap()
    }

    fn reported(response: &reqwest::Response, name: &str) -> String {
        response.headers()[name].to_str().unwrap().to_owned()
    }

    #[tokio::test]
    async fn epoch_mode_projects_per_owner_and_conversation() {
        let (proxy, captured) = epoch_proxy().await;
        let upstream = |n: usize| captured.lock().unwrap()[n].clone();

        let advanced = send(&proxy, &history(3), "Bearer a", "c1", Some("0")).await;
        assert_eq!(advanced.status(), StatusCode::OK);
        assert_eq!(reported(&advanced, "x-ctx-reap-epoch"), "1");
        assert_eq!(reported(&advanced, "x-ctx-reap-receipts"), "2");
        let (headers, first) = upstream(0);
        assert!(!headers.contains_key(ADVANCE) && !headers.contains_key(CONVERSATION));
        assert_eq!(headers[header::AUTHORIZATION], "Bearer a");
        assert!(
            first["messages"][2]["content"]
                .as_str()
                .unwrap()
                .starts_with("[ctx-reap: ")
        );

        let appended = send(&proxy, &history(4), "Bearer a", "c1", None).await;
        assert_eq!(reported(&appended, "x-ctx-reap-epoch"), "1");
        let (_, second) = upstream(1);
        assert_eq!(
            second["messages"].as_array().unwrap()[..12],
            first["messages"].as_array().unwrap()[..]
        );

        for (authorization, conversation) in [("Bearer b", "c1"), ("Bearer a", "c2")] {
            let other = send(&proxy, &history(4), authorization, conversation, None).await;
            assert_eq!(reported(&other, "x-ctx-reap-epoch"), "0");
            assert_eq!(reported(&other, "x-ctx-reap-receipts"), "0");
        }
        assert_eq!(upstream(3).1, history(4));
    }

    #[tokio::test]
    async fn calibrates_estimates_from_json_and_streamed_usage() {
        for stream in [false, true] {
            let (proxy, captured) = epoch_proxy().await;
            let mut body = history(3);
            body["stream"] = json!(stream);

            let first = send(&proxy, &body, "Bearer a", "c1", None).await;
            let uncalibrated: u64 = reported(&first, "x-ctx-reap-estimated-tokens")
                .parse()
                .unwrap();
            first.bytes().await.unwrap();
            let expected = reported_prompt_tokens(&captured.lock().unwrap()[0].1);
            assert!(uncalibrated < expected);

            let mut calibrated = uncalibrated;
            for _ in 0..100 {
                let next = send(&proxy, &body, "Bearer a", "c1", None).await;
                calibrated = reported(&next, "x-ctx-reap-estimated-tokens")
                    .parse()
                    .unwrap();
                next.bytes().await.unwrap();
                if calibrated != uncalibrated {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let ratio = calibrated as f64 / expected as f64;
            assert!(
                (0.98..=1.02).contains(&ratio),
                "stream={stream} {calibrated} vs {expected}"
            );
            assert!(
                !captured.lock().unwrap()[0]
                    .0
                    .contains_key(header::ACCEPT_ENCODING)
            );
        }
    }

    #[tokio::test]
    async fn epoch_state_and_archive_survive_a_restart() {
        let dir = TempDir::new("restart");
        let path = dir.0.join("projections.sqlite3");
        let open = || Box::new(SqliteProjectionStore::open(&path).unwrap());

        let (before, captured, _) = epoch_proxy_over(open()).await;
        send(&before, &history(3), "Bearer a", "c1", Some("0")).await;
        let projected = captured.lock().unwrap()[0].1["messages"].clone();
        let refs = receipt_refs(&projected);
        assert_eq!(refs.len(), 2);

        let (after, captured, epochs) = epoch_proxy_over(open()).await;
        let resumed = send(&after, &history(4), "Bearer a", "c1", None).await;
        let messages = captured.lock().unwrap()[0].1["messages"].clone();

        assert_eq!(reported(&resumed, "x-ctx-reap-epoch"), "1");
        assert_eq!(
            messages.as_array().unwrap()[..12],
            projected.as_array().unwrap()[..]
        );
        let owner = epochs.owner_key.owner(Some(b"Bearer a"), Some(b"c1"));
        let branch = epochs
            .projector
            .store()
            .longest_match(&owner, &digest_chain(messages.as_array().unwrap()))
            .unwrap()
            .unwrap()
            .branch
            .id;
        assert_eq!(
            epochs.projector.recall(&owner, branch, &refs[0]).unwrap(),
            Recall::Original(
                history(3)["messages"][2]["content"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            )
        );
    }

    #[tokio::test]
    async fn failed_archive_write_forwards_the_original_output_without_receipts() {
        let dir = TempDir::new("archive-failure");
        let path = dir.0.join("projections.sqlite3");
        let (proxy, captured, _) =
            epoch_proxy_over(Box::new(SqliteProjectionStore::open(&path).unwrap())).await;
        let sql = |batch: &str| {
            rusqlite::Connection::open(&path)
                .unwrap()
                .execute_batch(batch)
                .unwrap();
        };
        let forwarded = |n: usize| captured.lock().unwrap()[n].1.clone();
        sql("CREATE TRIGGER fail_archive BEFORE INSERT ON archive
             BEGIN SELECT RAISE(ABORT, 'disk full'); END;");

        let failed = send(&proxy, &history(3), "Bearer a", "c1", Some("0")).await;
        assert_eq!(failed.status(), StatusCode::OK);
        assert_eq!(reported(&failed, "x-ctx-reap-epoch"), "0");
        assert_eq!(reported(&failed, "x-ctx-reap-receipts"), "0");
        assert_eq!(forwarded(0), history(3));

        sql("DROP TRIGGER fail_archive;");
        let committed = send(&proxy, &history(3), "Bearer a", "c1", Some("0")).await;
        assert_eq!(reported(&committed, "x-ctx-reap-epoch"), "1");
        assert_eq!(receipt_refs(&forwarded(1)["messages"]).len(), 2);

        let retried = send(&proxy, &history(3), "Bearer a", "c1", Some("0")).await;
        assert_eq!(reported(&retried, "x-ctx-reap-epoch"), "1");
        assert_eq!(forwarded(2), forwarded(1));
    }

    #[tokio::test]
    async fn epoch_mode_rejects_a_malformed_advance_header() {
        let (proxy, captured) = epoch_proxy().await;

        let response = send(&proxy, &history(3), "Bearer a", "c1", Some("soon")).await;

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(captured.lock().unwrap().is_empty());
    }

    #[test]
    fn maps_v1_routes_onto_the_upstream_base() {
        let base = Url::parse("https://example.com/api/v1").unwrap();

        assert_eq!(
            upstream_url(&base, "models", Some("limit=5"))
                .unwrap()
                .as_str(),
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

        let (rewritten, report) =
            compact_body(Bytes::from(body), Protocol::ChatCompletions, policy);
        let rewritten = String::from_utf8(rewritten.to_vec()).unwrap();

        assert_eq!(report.unwrap().receipts, 1);
        assert!(rewritten.starts_with(
            r#"{"model":"m","seed":123456789012345678901234567890,"temperature":0.70,"messages":"#
        ));
        assert!(rewritten.contains(r#"{"tool_call_id":"c","role":"tool","content":"[ctx-reap: "#));
        assert!(rewritten.ends_with(r#""stream":true}"#));
    }
}
