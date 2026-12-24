mod config;
mod intercept;
mod sse;
mod usage;

use std::{
    error::Error,
    io::IsTerminal,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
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
        BranchId, Digest, Epoch, EpochRequest, Expired, Owner, OwnerKey, PendingAdvance,
        ProjectionStore, Projector, StoreError, estimate_tokens,
    },
    recall::{RecallLimits, offer_recall},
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
const API_KEY: HeaderName = HeaderName::from_static("x-api-key");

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
    recall: bool,
    limits: RecallLimits,
}

#[derive(Default)]
struct Report {
    projected: Option<Projected>,
    receipts: usize,
    omitted_bytes: usize,
    recalling: Option<Recalling>,
    /// a deferred advance, and the body of the request that caches its projection
    warm: Option<(Option<Bytes>, PendingAdvance)>,
}

/// a projected request that offers the recall tool
struct Recalling {
    protocol: Protocol,
    owner: Owner,
    position: usize,
    payload: Value,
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
        (&Method::POST, "messages") => Some(Protocol::Messages),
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
                    .archive_outputs(epochs.archive_outputs)
                    .outline_sources(epochs.outline_limits())
                    .summarize_outputs(epochs.summarize_outputs)
                    .warm_advances(epochs.warm_advances)
                    .restore_named_sources(epochs.restore_tokens()),
                owner_key,
                recall: epochs.recall_tool,
                limits: epochs.recall_limits(),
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
    let mut recalling = None;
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
                    .or_else(|| headers.get(API_KEY))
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
            recalling = report.as_mut().and_then(|report| report.recalling.take());
            reqwest::Body::from(bytes)
        }
        _ if body.size_hint().exact() == Some(0) => reqwest::Body::from(Bytes::new()),
        _ => reqwest::Body::wrap_stream(body.into_data_stream()),
    };

    let continuation_headers = recalling.as_ref().map(|_| headers.clone());
    let warmup = match (&mut report, &calibrating) {
        (Some(report), Some((epochs, projected))) => {
            report.warm.take().map(|(body, pending)| Warmup {
                client: proxy.client.clone(),
                url: url.clone(),
                headers: headers.clone(),
                body,
                branch: projected.branch,
                epochs: Arc::clone(epochs),
                pending,
            })
        }
        _ => None,
    };
    let upstream = match proxy
        .client
        .request(method, url.clone())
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
    let readable = status.is_success() && !headers.contains_key(header::CONTENT_ENCODING);
    if let (Some(recalling), Some(continuation_headers), Some((epochs, projected))) =
        (recalling, continuation_headers, &calibrating)
        && readable
    {
        let session = intercept::Session {
            protocol: recalling.protocol,
            client: proxy.client.clone(),
            url,
            headers: continuation_headers,
            epochs: Arc::clone(epochs),
            projected: *projected,
            owner: recalling.owner,
            position: recalling.position,
            payload: recalling.payload,
        };
        return with_warmup(session.respond(upstream, headers).await, warmup);
    }
    let stream = upstream.bytes_stream();
    let body = match calibrating {
        Some((epochs, projected)) if readable => {
            let event_stream = is_event_stream(&headers);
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
    with_warmup(response, warmup)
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
        Protocol::Messages => ctx_reap_core::compact_messages(items, policy),
    };
    let report = Report {
        projected: None,
        receipts: compaction.receipts,
        omitted_bytes: compaction.omitted_bytes,
        recalling: None,
        warm: None,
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
        let mut payload = payload;
        // offered from a branch's first request, so the tools section never changes
        // when receipts appear
        // recall calls are intercepted only in Chat Completions and Messages responses
        let offered = epochs.recall
            && matches!(protocol, Protocol::ChatCompletions | Protocol::Messages)
            && offer_recall(&mut payload, protocol);
        let definitions = Digest::of_definitions(&payload, protocol);
        let position = payload[protocol.items_field()]
            .as_array()
            .map_or(0, |items| protocol.history_len(items));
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
            offers_recall: offered,
        });
        payload[protocol.items_field()] = items;
        (payload, offered, position, result)
    })
    .await;

    let (mut payload, offered, position, projection) = match joined {
        Ok((payload, offered, position, Ok(Some(projection)))) => {
            (payload, offered, position, projection)
        }
        Ok((_, _, _, Ok(None))) => return (bytes, None),
        Ok((_, _, _, Err(err))) => {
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
            deferred = projection.warm.is_some(),
            summaries = projection.summaries,
            "advanced epoch"
        );
    }
    let mut report = Report {
        projected: Some(Projected {
            branch: projection.branch,
            epoch: projection.epoch,
            estimated_tokens: projection.estimated_tokens,
            calibrated_tokens: projection.calibrated_tokens,
        }),
        receipts: projection.receipts,
        omitted_bytes: projection.omitted_bytes,
        recalling: None,
        warm: projection
            .warm
            .map(|warm| (warm_body(&payload, protocol, warm.items), warm.pending)),
    };
    if projection.restored_sources > 0 {
        tracing::info!(
            route,
            branch = projection.branch.0,
            sources = projection.restored_sources,
            "restored named sources"
        );
    }
    if projection.receipts == 0
        && projection.restored == 0
        && projection.restored_sources == 0
        && !offered
    {
        return (bytes, Some(report));
    }
    payload[protocol.items_field()] = Value::Array(projection.items);
    let bytes = Bytes::from(payload.to_string());
    if offered {
        report.recalling = Some(Recalling {
            protocol,
            owner,
            position,
            payload,
        });
    }
    (bytes, Some(report))
}

/// the request with `items` that asks for as little output as the protocol allows,
/// so the provider processes and caches the prefix; `None` when a Messages request
/// budgets extended thinking, since `max_tokens` must then exceed that budget
fn warm_body(payload: &Value, protocol: Protocol, items: Vec<Value>) -> Option<Bytes> {
    if protocol == Protocol::Messages && !payload["thinking"]["budget_tokens"].is_null() {
        return None;
    }
    let mut warm = payload.clone();
    warm[protocol.items_field()] = Value::Array(items);
    if let Some(object) = warm.as_object_mut() {
        for field in ["stream", "stream_options", "n"] {
            object.remove(field);
        }
        match protocol {
            Protocol::ChatCompletions if object.contains_key("max_completion_tokens") => {
                object.insert("max_completion_tokens".into(), json!(1));
            }
            Protocol::ChatCompletions => {
                object.insert("max_tokens".into(), json!(1));
            }
            Protocol::Responses => {
                object.insert("max_output_tokens".into(), json!(16));
                object.insert("store".into(), json!(false));
            }
            Protocol::Messages => {
                object.insert("max_tokens".into(), json!(1));
            }
        }
    }
    Some(Bytes::from(warm.to_string()))
}

struct Warmup {
    client: Client,
    url: Url,
    headers: HeaderMap,
    /// `None` when the request cannot be warmed, so the advance only commits
    body: Option<Bytes>,
    branch: BranchId,
    epochs: Arc<Epochs>,
    pending: PendingAdvance,
}

impl Warmup {
    /// commits the deferred advance, then caches its prefix without holding up the
    /// client's next request
    async fn commit_and_send(self) {
        let Warmup {
            client,
            url,
            headers,
            body,
            branch,
            epochs,
            pending,
        } = self;
        let branch = branch.0;
        let summaries = pending.summaries();
        match tokio::task::spawn_blocking(move || epochs.projector.commit(pending)).await {
            Ok(Ok(epoch)) => {
                tracing::info!(
                    branch,
                    epoch = epoch.0,
                    summaries,
                    "committed the warmed advance"
                )
            }
            Ok(Err(err)) => {
                tracing::warn!(branch, %err, "the warmed advance was not committed");
                return;
            }
            Err(err) => {
                tracing::warn!(branch, %err, "committing the warmed advance failed");
                return;
            }
        }
        let Some(body) = body else {
            return;
        };
        let request = client
            .post(url)
            .headers(headers)
            .header(header::CONTENT_TYPE, "application/json")
            .body(body);
        tokio::spawn(async move {
            match request.send().await {
                Ok(response) => {
                    let status = response.status();
                    // reading to the end lets the provider finish and cache the prefix
                    let body = response.bytes().await.unwrap_or_default();
                    let usage = serde_json::from_slice::<Value>(&body)
                        .map(|mut body| body["usage"].take())
                        .unwrap_or_default();
                    tracing::info!(
                        branch,
                        %status,
                        prompt_tokens = usage::prompt_tokens(&usage),
                        cached_tokens = usage::cached_tokens(&usage),
                        "warmed the advanced projection"
                    );
                }
                Err(err) => tracing::warn!(branch, %err, "warming the advanced projection failed"),
            }
        });
    }
}

/// commits and warms a deferred advance once the client's response body has been sent
/// in full, so it never competes with that response for the provider; a non-success,
/// failed or abandoned response, or a stream that failed in band or ended before its
/// final event, leaves the next request on the cached projection
fn with_warmup(response: Response, warmup: Option<Warmup>) -> Response {
    let Some(warmup) = warmup.filter(|_| response.status().is_success()) else {
        return response;
    };
    let event_stream = is_event_stream(response.headers());
    response.map(|body| {
        let completed = Arc::new(AtomicBool::new(!event_stream));
        let seen = Arc::clone(&completed);
        let mut completion = sse::Completion::default();
        let data = body.into_data_stream().inspect(move |chunk| {
            if event_stream && let Ok(bytes) = chunk {
                completion.feed(bytes);
                seen.store(completion.completed(), Ordering::Relaxed);
            }
        });
        let finished = futures_util::stream::once(async move {
            if !completed.load(Ordering::Relaxed) {
                tracing::info!(
                    branch = warmup.branch.0,
                    "an incomplete stream left the advance uncommitted"
                );
            } else {
                warmup.commit_and_send().await;
            }
        })
        .filter_map(|()| async { None::<Result<Bytes, axum::Error>> });
        Body::from_stream(data.chain(finished))
    })
}

fn is_event_stream(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("text/event-stream"))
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
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    use ctx_reap_core::outline::OutlineLimits;
    use ctx_reap_core::projection::{
        AdvancePolicy, MemoryProjectionStore, Recall, RefId, digest_chain,
    };
    use ctx_reap_core::recall::{RECALL_TOOL, recall_tool};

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
        let (upstream, captured) = capturing_upstream();
        let (proxy, epochs) = proxy_over(store, upstream, RecallLimits::default()).await;
        (proxy, captured, epochs)
    }

    /// replies to every request with usage, as JSON or as an event stream
    fn capturing_upstream() -> (Router, Captured) {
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
        (upstream, captured)
    }

    const POLICY: AdvancePolicy = AdvancePolicy {
        high_watermark: u64::MAX,
        low_watermark: 0,
        min_reduction: 10,
        cache_retention: Duration::from_secs(300),
        cached_token_cost_percent: 100,
        payback_requests: 20,
    };

    async fn proxy_over(
        store: Box<dyn ProjectionStore + Send + Sync>,
        upstream: Router,
        limits: RecallLimits,
    ) -> (String, Arc<Epochs>) {
        proxy_with(store, upstream, limits, POLICY, false).await
    }

    async fn proxy_with(
        store: Box<dyn ProjectionStore + Send + Sync>,
        upstream: Router,
        limits: RecallLimits,
        policy: AdvancePolicy,
        warm: bool,
    ) -> (String, Arc<Epochs>) {
        let projector = Projector::new(
            store,
            Policy {
                min_output_bytes: 100,
                retain_recent_exchanges: 1,
            },
            policy,
        )
        .archive_outputs(true)
        .outline_sources(Some(OutlineLimits::default()))
        .warm_advances(warm);
        let epochs = Arc::new(Epochs {
            projector,
            owner_key: OwnerKey::from_bytes([0; 32]),
            recall: true,
            limits,
        });
        let proxy = Proxy {
            client: Client::new(),
            upstream_base: Url::parse(&format!("{}/v1", serve(upstream).await)).unwrap(),
            max_request_bytes: 1 << 20,
            collection: Collection::Epochs(Arc::clone(&epochs)),
        };
        (serve(app(proxy)).await, epochs)
    }

    enum Reply {
        Json(Value),
        Events(Vec<Value>),
        /// an event stream that only sends keep-alives and sets the flag once dropped
        Hang(Arc<std::sync::atomic::AtomicBool>),
    }

    struct SetOnDrop(Arc<std::sync::atomic::AtomicBool>);

    impl Drop for SetOnDrop {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[derive(Clone, Default)]
    struct Upstream {
        script: Arc<Mutex<std::collections::VecDeque<Reply>>>,
        bodies: Arc<Mutex<Vec<Value>>>,
    }

    impl Upstream {
        fn then(&self, reply: Reply) -> &Self {
            self.script.lock().unwrap().push_back(reply);
            self
        }

        fn body(&self, n: usize) -> Value {
            self.bodies.lock().unwrap()[n].clone()
        }

        fn count(&self) -> usize {
            self.bodies.lock().unwrap().len()
        }

        fn last(&self) -> Value {
            self.bodies.lock().unwrap().last().unwrap().clone()
        }

        async fn wait_for(&self, count: usize) {
            for _ in 0..200 {
                if self.count() >= count {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            panic!("upstream saw {} requests, expected {count}", self.count());
        }
    }

    /// answers each upstream request with the next scripted reply and records its body
    async fn scripted_proxy(limits: RecallLimits) -> (String, Upstream) {
        let upstream = Upstream::default();
        let handle = upstream.clone();
        let router = Router::new().fallback(move |body: Bytes| {
            let upstream = handle.clone();
            async move {
                upstream
                    .bodies
                    .lock()
                    .unwrap()
                    .push(serde_json::from_slice::<Value>(&body).unwrap());
                let reply = upstream.script.lock().unwrap().pop_front();
                match reply.expect("unscripted upstream request") {
                    Reply::Json(body) => axum::Json(body).into_response(),
                    Reply::Events(chunks) => {
                        let mut events: String = chunks
                            .iter()
                            .map(|chunk| format!("data: {chunk}\r\n\r\n"))
                            .collect();
                        events.push_str("data: [DONE]\n\n");
                        ([(header::CONTENT_TYPE, "text/event-stream")], events).into_response()
                    }
                    Reply::Hang(dropped) => {
                        let guard = SetOnDrop(dropped);
                        let pings = futures_util::stream::unfold(guard, |guard| async move {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            Some((
                                Ok::<_, std::io::Error>(Bytes::from_static(b": ping\n\n")),
                                guard,
                            ))
                        });
                        (
                            [(header::CONTENT_TYPE, "text/event-stream")],
                            Body::from_stream(pings),
                        )
                            .into_response()
                    }
                }
            }
        });
        let (proxy, _) = proxy_over(Box::new(MemoryProjectionStore::new()), router, limits).await;
        (proxy, upstream)
    }

    fn completion(id: &str, message: Value, prompt_tokens: u64) -> Reply {
        let finish = if message["tool_calls"].is_array() {
            "tool_calls"
        } else {
            "stop"
        };
        Reply::Json(json!({
            "id": id,
            "object": "chat.completion",
            "choices": [{"index": 0, "message": message, "finish_reason": finish}],
            "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": 1, "total_tokens": prompt_tokens + 1}
        }))
    }

    fn tool_call(id: &str, name: &str, arguments: &str) -> Value {
        json!({"id": id, "type": "function", "function": {"name": name, "arguments": arguments}})
    }

    fn recall_call(id: &str, ref_id: &RefId, pattern: &str) -> Value {
        let arguments = json!({"ref_id": ref_id.to_string(), "grep_pattern": pattern});
        tool_call(id, RECALL_TOOL, &arguments.to_string())
    }

    fn assistant(content: Option<&str>, calls: &[Value]) -> Value {
        let mut message = json!({"role": "assistant", "content": content, "refusal": null});
        if !calls.is_empty() {
            message["tool_calls"] = json!(calls);
        }
        message
    }

    async fn chat(proxy: &str, body: &Value) -> Value {
        let response = send(proxy, body, "Bearer a", "c1", None).await;
        serde_json::from_slice(&response.bytes().await.unwrap()).unwrap()
    }

    /// history(3) after an advance that archived its first two tool outputs, and their refs
    async fn archived_history(proxy: &str, upstream: &Upstream) -> (Value, Vec<RefId>) {
        upstream.then(completion("c0", assistant(Some("ok"), &[]), 10));
        send(proxy, &history(3), "Bearer a", "c1", Some("0"))
            .await
            .bytes()
            .await
            .unwrap();
        let refs = receipt_refs(&upstream.body(0)["messages"]);
        assert_eq!(refs.len(), 2);
        let mut body = history(3);
        let messages = body["messages"].as_array_mut().unwrap();
        messages.push(json!({"role": "assistant", "content": "ok"}));
        messages.push(json!({"role": "user", "content": "what did call_0 return?"}));
        (body, refs)
    }

    fn push(body: &Value, messages: &[Value]) -> Value {
        let mut body = body.clone();
        body["messages"]
            .as_array_mut()
            .unwrap()
            .extend_from_slice(messages);
        body
    }

    fn tail(body: &Value, n: usize) -> Vec<Value> {
        let messages = body["messages"].as_array().unwrap();
        messages[messages.len() - n..].to_vec()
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

    fn messages_history(exchanges: usize) -> Value {
        let messages: Vec<_> = (0..exchanges)
            .flat_map(|n| {
                let (a, b) = (format!("a_{n}"), format!("b_{n}"));
                [
                    json!({"role": "user", "content": format!("request {n}")}),
                    json!({"role": "assistant", "content": [
                        {"type": "tool_use", "id": a, "name": "shell", "input": {"command": "ls"}},
                        {"type": "tool_use", "id": b, "name": "shell", "input": {"command": "pwd"}},
                    ]}),
                    json!({"role": "user", "content": [
                        {"type": "tool_result", "tool_use_id": a, "content": "tool result ".repeat(40)},
                        {"type": "tool_result", "tool_use_id": b, "content": "tool result ".repeat(40)},
                    ]}),
                    json!({"role": "assistant", "content": [{"type": "text", "text": format!("answer {n}")}]}),
                ]
            })
            .collect();
        json!({
            "model": "claude",
            "max_tokens": 1024,
            "system": [{"type": "text", "text": "Be brief.", "cache_control": {"type": "ephemeral"}}],
            "tools": [{"name": "shell", "input_schema": {"type": "object"}}],
            "messages": messages
        })
    }

    async fn send_messages(
        proxy: &str,
        body: &Value,
        api_key: &str,
        advance: Option<&str>,
    ) -> reqwest::Response {
        let mut request = Client::new()
            .post(format!("{proxy}/v1/messages"))
            .header(API_KEY, api_key)
            .header("anthropic-version", "2023-06-01")
            .body(body.to_string());
        if let Some(advance) = advance {
            request = request.header(ADVANCE, advance);
        }
        request.send().await.unwrap()
    }

    #[tokio::test]
    async fn messages_route_projects_per_api_key() {
        let (proxy, captured) = epoch_proxy().await;
        let upstream = |n: usize| captured.lock().unwrap()[n].clone();
        let body = messages_history(3);

        let advanced = send_messages(&proxy, &body, "key-a", Some("0")).await;
        assert_eq!(reported(&advanced, "x-ctx-reap-epoch"), "1");
        assert_eq!(reported(&advanced, "x-ctx-reap-receipts"), "4");
        let (headers, forwarded) = upstream(0);
        assert_eq!(headers[API_KEY], "key-a");
        assert_eq!(headers["anthropic-version"], "2023-06-01");
        assert_eq!(forwarded["system"], body["system"]);
        assert_eq!(
            forwarded["tools"],
            json!([body["tools"][0], recall_tool(Protocol::Messages)])
        );
        let messages = forwarded["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 12);
        for result in messages[2]["content"].as_array().unwrap() {
            assert!(
                result["content"]
                    .as_str()
                    .unwrap()
                    .starts_with("[ctx-reap: ")
            );
            assert!(result["content"].as_str().unwrap().contains(RECALL_TOOL));
        }
        assert_eq!(messages[10], body["messages"][10]);

        let other = send_messages(&proxy, &body, "key-b", None).await;
        assert_eq!(reported(&other, "x-ctx-reap-epoch"), "0");
        assert_eq!(upstream(1).1["messages"], body["messages"]);

        let again = send_messages(&proxy, &body, "key-a", None).await;
        assert_eq!(reported(&again, "x-ctx-reap-epoch"), "1");
        assert_eq!(upstream(2).1["messages"], forwarded["messages"]);
    }

    fn message_reply(
        id: &str,
        content: Value,
        stop_reason: &str,
        input: u64,
        output: u64,
    ) -> Reply {
        Reply::Json(json!({
            "id": id, "type": "message", "role": "assistant", "model": "claude",
            "content": content, "stop_reason": stop_reason, "stop_sequence": null,
            "usage": {"input_tokens": input, "output_tokens": output}
        }))
    }

    /// messages_history(3) after an advance that archived the first two exchanges'
    /// results, a question about them, and their refs
    async fn archived_messages(proxy: &str, upstream: &Upstream) -> (Value, Vec<RefId>) {
        let ok = json!([{"type": "text", "text": "ok"}]);
        upstream.then(message_reply("m0", ok.clone(), "end_turn", 10, 1));
        send_messages(proxy, &messages_history(3), "key-a", Some("0"))
            .await
            .bytes()
            .await
            .unwrap();
        let refs: Vec<RefId> = upstream.body(0)["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|message| message["content"].as_array())
            .flatten()
            .filter_map(|block| {
                let text = block["content"].as_str()?;
                let start = text.find("ref_id ")? + "ref_id ".len();
                RefId::parse(text.get(start..start + 32)?)
            })
            .collect();
        assert_eq!(refs.len(), 4);
        let body = push(
            &messages_history(3),
            &[
                json!({"role": "assistant", "content": ok}),
                json!({"role": "user", "content": "what did a_0 print?"}),
            ],
        );
        (body, refs)
    }

    fn recall_use(id: &str, ref_id: &RefId) -> Value {
        json!({"type": "tool_use", "id": id, "name": RECALL_TOOL,
               "input": {"ref_id": ref_id.to_string(), "grep_pattern": "tool"}})
    }

    #[tokio::test]
    async fn answers_messages_recall_rounds_locally() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (body, refs) = archived_messages(&proxy, &upstream).await;
        let thinking = json!({"type": "thinking", "thinking": "Look it up.", "signature": "sig1"});
        let recall = recall_use("r1", &refs[0]);
        let answer = json!([{"type": "text", "text": "It printed tool result."}]);
        upstream
            .then(message_reply(
                "m1",
                json!([thinking, recall]),
                "tool_use",
                100,
                5,
            ))
            .then(message_reply("m2", answer.clone(), "end_turn", 300, 7));

        let response = send_messages(&proxy, &body, "key-a", None).await;
        let reply: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();

        assert_eq!(reply["id"], "m1");
        assert_eq!(reply["content"], answer);
        assert_eq!(reply["stop_reason"], "end_turn");
        assert_eq!(
            reply["usage"],
            json!({"input_tokens": 400, "output_tokens": 12})
        );
        let offered = upstream.body(1);
        assert_eq!(
            offered["tools"].as_array().unwrap().last().unwrap(),
            &recall_tool(Protocol::Messages)
        );
        let continued = upstream.body(2);
        let messages = continued["messages"].as_array().unwrap();
        let n = messages.len();
        assert_eq!(n, body["messages"].as_array().unwrap().len() + 2);
        assert_eq!(
            messages[n - 2],
            json!({"role": "assistant", "content": [thinking, recall]})
        );
        let result = &messages[n - 1]["content"][0];
        assert_eq!(result["tool_use_id"], "r1");
        assert!(
            result["content"]
                .as_str()
                .unwrap()
                .starts_with("[ctx-reap recall: ")
        );

        upstream.then(message_reply(
            "m3",
            json!([{"type": "text", "text": "ok"}]),
            "end_turn",
            10,
            1,
        ));
        let next = push(
            &body,
            &[
                json!({"role": "assistant", "content": reply["content"]}),
                json!({"role": "user", "content": "thanks"}),
            ],
        );
        send_messages(&proxy, &next, "key-a", None)
            .await
            .bytes()
            .await
            .unwrap();
        let replayed = upstream.body(3)["messages"].as_array().unwrap().clone();
        let at = body["messages"].as_array().unwrap().len();
        assert_eq!(replayed[at..at + 2], messages[n - 2..]);
        assert_eq!(
            replayed[at + 2],
            json!({"role": "assistant", "content": answer})
        );
        assert_eq!(replayed.len(), at + 4);
    }

    #[tokio::test]
    async fn a_recall_call_cut_off_by_max_tokens_is_not_answered() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (body, refs) = archived_messages(&proxy, &upstream).await;
        let text = json!({"type": "text", "text": "Let me look"});
        let mut partial = recall_use("r1", &refs[0]);
        partial["input"] = json!({});
        upstream.then(message_reply(
            "m1",
            json!([text, partial]),
            "max_tokens",
            100,
            5,
        ));

        let response = send_messages(&proxy, &body, "key-a", None).await;
        let reply: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();

        assert_eq!(upstream.count(), 2);
        assert_eq!(reply["content"], json!([text]));
        assert_eq!(reply["stop_reason"], "max_tokens");
    }

    #[tokio::test]
    async fn a_truncated_later_round_records_no_unanswered_call() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (body, refs) = archived_messages(&proxy, &upstream).await;
        let text = json!({"type": "text", "text": "It printed"});
        let mut partial = recall_use("r2", &refs[1]);
        partial["input"] = json!({});
        upstream
            .then(message_reply(
                "m1",
                json!([recall_use("r1", &refs[0])]),
                "tool_use",
                100,
                5,
            ))
            .then(message_reply(
                "m2",
                json!([text, partial]),
                "max_tokens",
                300,
                7,
            ));

        let response = send_messages(&proxy, &body, "key-a", None).await;
        let reply: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
        assert_eq!(reply["content"], json!([text]));
        assert_eq!(upstream.count(), 3);

        upstream.then(message_reply(
            "m3",
            json!([{"type": "text", "text": "ok"}]),
            "end_turn",
            10,
            1,
        ));
        let next = push(
            &body,
            &[
                json!({"role": "assistant", "content": reply["content"]}),
                json!({"role": "user", "content": "go on"}),
            ],
        );
        send_messages(&proxy, &next, "key-a", None)
            .await
            .bytes()
            .await
            .unwrap();
        let replayed = upstream.last()["messages"].as_array().unwrap().clone();
        let at = body["messages"].as_array().unwrap().len();
        assert_eq!(replayed[at]["content"][0]["id"], "r1");
        assert_eq!(replayed[at + 1]["content"][0]["tool_use_id"], "r1");
        assert_eq!(
            replayed[at + 2],
            json!({"role": "assistant", "content": [text]})
        );
        assert_eq!(replayed.len(), at + 4);
    }

    #[tokio::test]
    async fn streams_messages_recall_rounds_as_one_message() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (mut body, refs) = archived_messages(&proxy, &upstream).await;
        body["stream"] = json!(true);
        let start = |id: &str, input: u64| {
            json!({"type": "message_start", "message": {"id": id, "type": "message", "role": "assistant",
                   "content": [], "model": "claude", "stop_reason": null,
                   "usage": {"input_tokens": input, "output_tokens": 1}}})
        };
        let block = |index: u64, block: Value| json!({"type": "content_block_start", "index": index, "content_block": block});
        let delta = |index: u64, delta: Value| json!({"type": "content_block_delta", "index": index, "delta": delta});
        let stop = |index: u64| json!({"type": "content_block_stop", "index": index});
        let end = |reason: &str, output: u64| {
            json!({"type": "message_delta", "delta": {"stop_reason": reason, "stop_sequence": null},
                   "usage": {"output_tokens": output}})
        };
        let arguments = recall_use("r1", &refs[0])["input"].to_string();
        let (head, rest) = arguments.split_at(15);
        upstream
            .then(Reply::Events(vec![
                start("m1", 100),
                block(
                    0,
                    json!({"type": "thinking", "thinking": "", "signature": ""}),
                ),
                delta(0, json!({"type": "thinking_delta", "thinking": "Look "})),
                delta(0, json!({"type": "thinking_delta", "thinking": "it up."})),
                delta(0, json!({"type": "signature_delta", "signature": "sig1"})),
                stop(0),
                block(1, json!({"type": "text", "text": ""})),
                delta(1, json!({"type": "text_delta", "text": "Checking. "})),
                stop(1),
                block(
                    2,
                    json!({"type": "tool_use", "id": "r1", "name": RECALL_TOOL, "input": {}}),
                ),
                delta(2, json!({"type": "input_json_delta", "partial_json": head})),
                delta(2, json!({"type": "input_json_delta", "partial_json": rest})),
                stop(2),
                end("tool_use", 5),
                json!({"type": "message_stop"}),
            ]))
            .then(Reply::Events(vec![
                start("m2", 300),
                json!({"type": "ping"}),
                block(0, json!({"type": "text", "text": ""})),
                delta(0, json!({"type": "text_delta", "text": "Done."})),
                stop(0),
                block(
                    1,
                    json!({"type": "tool_use", "id": "x", "name": "shell", "input": {}}),
                ),
                delta(
                    1,
                    json!({"type": "input_json_delta", "partial_json": "{\"command\":\"ls\"}"}),
                ),
                stop(1),
                end("tool_use", 7),
                json!({"type": "message_stop"}),
            ]));

        let response = send_messages(&proxy, &body, "key-a", None).await;
        let text = String::from_utf8(response.bytes().await.unwrap().to_vec()).unwrap();

        assert!(!text.contains(RECALL_TOOL));
        let events: Vec<Value> = text
            .split("\n\n")
            .filter(|event| !event.is_empty())
            .map(|event| {
                let (kind, data) = event.split_once('\n').unwrap();
                let event: Value =
                    serde_json::from_str(data.strip_prefix("data: ").unwrap()).unwrap();
                assert_eq!(kind.strip_prefix("event: ").unwrap(), event["type"]);
                event
            })
            .collect();
        let kinds: Vec<_> = events.iter().map(|e| e["type"].as_str().unwrap()).collect();
        assert_eq!(kinds.iter().filter(|k| **k == "message_start").count(), 1);
        assert_eq!(kinds.iter().filter(|k| **k == "message_delta").count(), 1);
        assert_eq!(kinds.last(), Some(&"message_stop"));
        let starts: Vec<_> = events
            .iter()
            .filter(|e| e["type"] == "content_block_start")
            .map(|e| {
                (
                    e["index"].as_u64().unwrap(),
                    e["content_block"]["type"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            starts,
            [(0, "thinking"), (1, "text"), (2, "text"), (3, "tool_use")]
        );
        let delta = events
            .iter()
            .find(|e| e["type"] == "message_delta")
            .unwrap();
        assert_eq!(delta["delta"]["stop_reason"], "tool_use");
        assert_eq!(delta["usage"]["input_tokens"], 400);
        assert_eq!(delta["usage"]["output_tokens"], 12);

        let continued = upstream.body(2);
        let messages = continued["messages"].as_array().unwrap();
        let n = messages.len();
        assert_eq!(
            messages[n - 2],
            json!({"role": "assistant", "content": [
                {"type": "thinking", "thinking": "Look it up.", "signature": "sig1"},
                {"type": "text", "text": "Checking. "},
                recall_use("r1", &refs[0]),
            ]})
        );
        assert_eq!(messages[n - 1]["content"][0]["tool_use_id"], "r1");

        upstream.then(message_reply(
            "m3",
            json!([{"type": "text", "text": "ok"}]),
            "end_turn",
            10,
            1,
        ));
        let delivered = json!({"role": "assistant", "content": [
            {"type": "thinking", "thinking": "Look it up.", "signature": "sig1"},
            {"type": "text", "text": "Checking. "},
            {"type": "text", "text": "Done."},
            {"type": "tool_use", "id": "x", "name": "shell", "input": {"command": "ls"}},
        ]});
        let mut next = push(
            &body,
            &[
                delivered,
                json!({"role": "user", "content": [{"type": "tool_result", "tool_use_id": "x", "content": "ok"}]}),
            ],
        );
        next["stream"] = json!(false);
        send_messages(&proxy, &next, "key-a", None)
            .await
            .bytes()
            .await
            .unwrap();
        let replayed = upstream.body(3)["messages"].as_array().unwrap().clone();
        let at = body["messages"].as_array().unwrap().len();
        assert_eq!(replayed[at..at + 2], messages[n - 2..]);
        assert_eq!(
            replayed[at + 2],
            json!({"role": "assistant", "content": [
                {"type": "text", "text": "Done."},
                {"type": "tool_use", "id": "x", "name": "shell", "input": {"command": "ls"}},
            ]})
        );
        assert_eq!(replayed[at + 3], next["messages"][at + 1]);
    }

    #[test]
    fn a_messages_warm_up_asks_for_one_token_unless_thinking_has_a_budget() {
        let payload =
            json!({"model": "claude", "max_tokens": 4096, "stream": true, "messages": []});
        let items = vec![json!({"role": "user", "content": "hi"})];

        let warm: Value = serde_json::from_slice(
            &warm_body(&payload, Protocol::Messages, items.clone()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            warm,
            json!({"model": "claude", "max_tokens": 1, "messages": items})
        );

        let mut thinking = payload.clone();
        thinking["thinking"] = json!({"type": "enabled", "budget_tokens": 2048});
        assert_eq!(warm_body(&thinking, Protocol::Messages, items), None);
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
        assert_eq!(upstream(3).1["messages"], history(4)["messages"]);
    }

    #[tokio::test]
    async fn a_warmed_advance_forwards_the_cached_projection_then_warms_the_next() {
        let (probe, _) = epoch_proxy().await;
        let mut body = history(3);
        body["stream"] = json!(true);
        body["stream_options"] = json!({"include_usage": true});
        let estimated: u64 = reported(
            &send(&probe, &body, "Bearer a", "c1", None).await,
            "x-ctx-reap-estimated-tokens",
        )
        .parse()
        .unwrap();
        let (upstream, captured) = capturing_upstream();
        let policy = AdvancePolicy {
            high_watermark: estimated - 1,
            ..POLICY
        };
        let (proxy, _) = proxy_with(
            Box::new(MemoryProjectionStore::new()),
            upstream,
            RecallLimits::default(),
            policy,
            true,
        )
        .await;
        let upstream = |n: usize| captured.lock().unwrap()[n].1.clone();

        let first = send(&proxy, &body, "Bearer a", "c1", None).await;
        assert_eq!(reported(&first, "x-ctx-reap-epoch"), "1");
        assert_eq!(reported(&first, "x-ctx-reap-receipts"), "0");
        assert_eq!(captured.lock().unwrap().len(), 1);
        first.bytes().await.unwrap();
        for _ in 0..200 {
            if captured.lock().unwrap().len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let (forwarded, warm) = (upstream(0), upstream(1));
        assert_eq!(forwarded["messages"], body["messages"]);
        assert!(
            warm["messages"][2]["content"]
                .as_str()
                .unwrap()
                .contains(RECALL_TOOL)
        );
        assert_eq!(warm["tools"], forwarded["tools"]);
        assert_eq!(warm["max_tokens"], 1);
        assert!(warm.get("stream").is_none() && warm.get("stream_options").is_none());
        assert_eq!(
            captured.lock().unwrap()[1].0[header::AUTHORIZATION],
            "Bearer a"
        );

        let followup = push(
            &history(3),
            &[
                json!({"role": "assistant", "content": "done"}),
                json!({"role": "user", "content": "thanks"}),
            ],
        );
        let next = send(&proxy, &followup, "Bearer a", "c1", None).await;
        next.bytes().await.unwrap();
        assert_eq!(
            upstream(2)["messages"].as_array().unwrap()[..12],
            warm["messages"].as_array().unwrap()[..]
        );
        assert_eq!(captured.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn a_failed_warmed_advance_leaves_the_retry_on_the_cached_projection() {
        let (probe, _) = epoch_proxy().await;
        let body = history(3);
        let estimated: u64 = reported(
            &send(&probe, &body, "Bearer a", "c1", None).await,
            "x-ctx-reap-estimated-tokens",
        )
        .parse()
        .unwrap();
        let captured = Captured::default();
        let sink = Arc::clone(&captured);
        let upstream = Router::new().fallback(move |headers: HeaderMap, body: Bytes| {
            let sink = Arc::clone(&sink);
            async move {
                let mut sink = sink.lock().unwrap();
                sink.push((headers, serde_json::from_slice(&body).unwrap()));
                if sink.len() == 1 {
                    StatusCode::TOO_MANY_REQUESTS.into_response()
                } else {
                    axum::Json(json!({"usage": {"prompt_tokens": 1}})).into_response()
                }
            }
        });
        let policy = AdvancePolicy {
            high_watermark: estimated - 1,
            ..POLICY
        };
        let (proxy, _) = proxy_with(
            Box::new(MemoryProjectionStore::new()),
            upstream,
            RecallLimits::default(),
            policy,
            true,
        )
        .await;
        let forwarded = |n: usize| captured.lock().unwrap()[n].1.clone();

        let limited = send(&proxy, &body, "Bearer a", "c1", None).await;
        assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
        limited.bytes().await.unwrap();
        let retry = send(&proxy, &body, "Bearer a", "c1", None).await;
        assert_eq!(reported(&retry, "x-ctx-reap-receipts"), "0");
        retry.bytes().await.unwrap();
        for _ in 0..200 {
            if captured.lock().unwrap().len() == 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        assert_eq!(forwarded(1)["messages"], body["messages"]);
        assert!(!receipt_refs(&forwarded(2)["messages"]).is_empty());
        assert_eq!(forwarded(2)["max_tokens"], 1);
    }

    #[tokio::test]
    async fn an_incomplete_stream_leaves_the_retry_on_the_cached_projection() {
        let error = "data: {\"error\": {\"message\": \"overloaded\"}}\n\n";
        let cut_off = "data: {\"id\":\"c\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"},\"finish_reason\":null}]}\n\n";
        for (first, marker) in [(error, "overloaded"), (cut_off, "partial")] {
            incomplete_stream_keeps_the_cached_projection(first, marker).await;
        }
    }

    async fn incomplete_stream_keeps_the_cached_projection(first: &'static str, marker: &str) {
        let (probe, _) = epoch_proxy().await;
        let mut body = history(3);
        body["stream"] = json!(true);
        let estimated: u64 = reported(
            &send(&probe, &body, "Bearer a", "c1", None).await,
            "x-ctx-reap-estimated-tokens",
        )
        .parse()
        .unwrap();
        let captured = Captured::default();
        let sink = Arc::clone(&captured);
        let upstream = Router::new().fallback(move |headers: HeaderMap, body: Bytes| {
            let sink = Arc::clone(&sink);
            async move {
                let mut sink = sink.lock().unwrap();
                sink.push((headers, serde_json::from_slice(&body).unwrap()));
                if sink.len() == 1 {
                    ([(header::CONTENT_TYPE, "text/event-stream")], first).into_response()
                } else {
                    axum::Json(json!({"usage": {"prompt_tokens": 1}})).into_response()
                }
            }
        });
        let policy = AdvancePolicy {
            high_watermark: estimated - 1,
            ..POLICY
        };
        let (proxy, _) = proxy_with(
            Box::new(MemoryProjectionStore::new()),
            upstream,
            RecallLimits::default(),
            policy,
            true,
        )
        .await;
        let forwarded = |n: usize| captured.lock().unwrap()[n].1.clone();

        let failed = send(&proxy, &body, "Bearer a", "c1", None).await;
        assert_eq!(failed.status(), StatusCode::OK);
        assert!(
            String::from_utf8(failed.bytes().await.unwrap().to_vec())
                .unwrap()
                .contains(marker)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(captured.lock().unwrap().len(), 1);

        let retry = send(&proxy, &body, "Bearer a", "c1", None).await;
        assert_eq!(reported(&retry, "x-ctx-reap-receipts"), "0");
        retry.bytes().await.unwrap();
        for _ in 0..200 {
            if captured.lock().unwrap().len() == 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        assert_eq!(forwarded(1)["messages"], body["messages"]);
        assert!(!receipt_refs(&forwarded(2)["messages"]).is_empty());
        assert_eq!(forwarded(2)["max_tokens"], 1);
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
        assert_eq!(forwarded(0)["messages"], history(3)["messages"]);

        sql("DROP TRIGGER fail_archive;");
        let committed = send(&proxy, &history(3), "Bearer a", "c1", Some("0")).await;
        assert_eq!(reported(&committed, "x-ctx-reap-epoch"), "1");
        assert_eq!(receipt_refs(&forwarded(1)["messages"]).len(), 2);

        let retried = send(&proxy, &history(3), "Bearer a", "c1", Some("0")).await;
        assert_eq!(reported(&retried, "x-ctx-reap-epoch"), "1");
        assert_eq!(forwarded(2), forwarded(1));
    }

    #[tokio::test]
    async fn offers_recall_after_the_callers_tools_from_the_first_request() {
        let (proxy, captured) = epoch_proxy().await;
        let forwarded = |n: usize| captured.lock().unwrap()[n].1.clone();
        let shell = json!({"type": "function", "function": {"name": "shell"}});
        let with = |mut body: Value, fields: Value| {
            for (key, value) in fields.as_object().unwrap() {
                body[key] = value.clone();
            }
            body
        };
        let tools = json!({"tools": [shell]});

        let first = send(
            &proxy,
            &with(history(3), tools.clone()),
            "Bearer a",
            "c1",
            None,
        )
        .await;
        assert_eq!(reported(&first, "x-ctx-reap-receipts"), "0");
        let offered = json!([shell, recall_tool(Protocol::ChatCompletions)]);
        assert_eq!(forwarded(0)["tools"], offered);

        let advanced = with(history(4), tools.clone());
        send(&proxy, &advanced, "Bearer a", "c1", Some("0")).await;
        assert_eq!(forwarded(1)["tools"], offered);
        assert!(
            serde_json::to_string(&forwarded(1))
                .unwrap()
                .starts_with(r#"{"model":"m","messages":"#)
        );

        for (skipped, owner) in [
            (
                with(history(4), json!({"n": 2, "tools": [shell]})),
                "Bearer b",
            ),
            (
                with(
                    history(4),
                    json!({"tools": [shell, {"type": "function", "function": {"name": RECALL_TOOL}}]}),
                ),
                "Bearer c",
            ),
        ] {
            let response = send(&proxy, &skipped, owner, "c1", Some("0")).await;
            assert_ne!(reported(&response, "x-ctx-reap-receipts"), "0");
            let n = captured.lock().unwrap().len() - 1;
            assert_eq!(forwarded(n)["tools"], skipped["tools"]);
            assert!(
                !receipt_refs(&forwarded(n)["messages"]).is_empty()
                    && !forwarded(n)["messages"].to_string().contains(RECALL_TOOL)
            );
        }
    }

    #[tokio::test]
    async fn answers_a_recall_only_round_locally_and_restores_it_later() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (body, refs) = archived_history(&proxy, &upstream).await;
        let calls = [
            recall_call("r1", &refs[0], "tool result"),
            recall_call("r2", &RefId([0; 16]), "x"),
        ];
        let answer = "It returned tool results.";
        upstream
            .then(completion("c1", assistant(Some(""), &calls), 100))
            .then(completion("c2", assistant(Some(answer), &[]), 300));

        let response = chat(&proxy, &body).await;

        assert_eq!(response["id"], "c1");
        assert_eq!(response["choices"][0]["message"]["content"], answer);
        assert_eq!(response["choices"][0]["finish_reason"], "stop");
        assert_eq!(
            response["usage"],
            json!({"prompt_tokens": 400, "completion_tokens": 2, "total_tokens": 402})
        );
        let continuation = upstream.body(2);
        let answered = tail(&continuation, 3);
        assert_eq!(answered[0]["tool_calls"], json!(calls));
        assert_eq!(answered[1]["tool_call_id"], "r1");
        let recalled = answered[1]["content"].as_str().unwrap();
        assert!(recalled.starts_with("[ctx-reap recall: 1 matching line]\n1: tool result"));
        assert_eq!(answered[2]["content"], Recall::UNAVAILABLE);
        assert_eq!(
            continuation["messages"].as_array().unwrap().len(),
            upstream.body(1)["messages"].as_array().unwrap().len() + 3
        );
        assert!(continuation.get("tool_choice").is_none());

        upstream.then(completion("c3", assistant(Some("bye"), &[]), 10));
        let next = push(
            &body,
            &[
                json!({"role": "assistant", "content": answer}),
                json!({"role": "user", "content": "thanks"}),
            ],
        );
        chat(&proxy, &next).await;
        let restored = tail(&upstream.body(3), 5);
        assert_eq!(restored[..3], answered[..]);
        assert_eq!(restored[3]["content"], answer);
        assert_eq!(restored[4]["content"], "thanks");
    }

    #[tokio::test]
    async fn strips_recall_from_a_mixed_round_and_restores_it_with_the_callers_results() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (body, refs) = archived_history(&proxy, &upstream).await;
        let shell = tool_call("a", "shell", r#"{"cmd":"ls"}"#);
        let recall = recall_call("r", &refs[1], "tool");
        upstream.then(completion(
            "c1",
            assistant(Some("Checking."), &[shell.clone(), recall.clone()]),
            100,
        ));

        let response = chat(&proxy, &body).await;

        assert_eq!(upstream.count(), 2);
        assert_eq!(response["choices"][0]["finish_reason"], "tool_calls");
        let delivered = &response["choices"][0]["message"];
        assert_eq!(delivered["tool_calls"], json!([shell]));
        assert_eq!(delivered["content"], "Checking.");

        upstream.then(completion("c2", assistant(Some("done"), &[]), 10));
        let rebuilt = json!({"role": "assistant", "content": "Checking.", "tool_calls": [shell]});
        let result = json!({"role": "tool", "tool_call_id": "a", "content": "files"});
        chat(&proxy, &push(&body, &[rebuilt, result.clone()])).await;
        let restored = tail(&upstream.body(2), 3);
        assert_eq!(restored[0]["tool_calls"], json!([shell, recall]));
        assert_eq!(restored[1]["tool_call_id"], "r");
        assert!(
            restored[1]["content"]
                .as_str()
                .unwrap()
                .contains("tool result")
        );
        assert_eq!(restored[2], result);
    }

    #[tokio::test]
    async fn a_retry_that_replaces_the_delivered_message_drops_its_turn() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (body, refs) = archived_history(&proxy, &upstream).await;
        let shell = tool_call("a", "shell", "{}");
        upstream
            .then(completion(
                "c1",
                assistant(None, &[shell.clone(), recall_call("r", &refs[0], "x")]),
                100,
            ))
            .then(completion("c2", assistant(Some("Never mind."), &[]), 100))
            .then(completion("c3", assistant(Some("ok"), &[]), 10));

        chat(&proxy, &body).await;
        let retried = chat(&proxy, &body).await;
        assert_eq!(retried["choices"][0]["message"]["content"], "Never mind.");
        let next = push(
            &body,
            &[
                json!({"role": "assistant", "content": "Never mind."}),
                json!({"role": "user", "content": "go on"}),
            ],
        );
        chat(&proxy, &next).await;

        assert_eq!(tail(&upstream.body(3), 2), tail(&next, 2));
    }

    #[tokio::test]
    async fn spent_round_budget_forces_text_and_answers_further_recall_with_an_error() {
        let limits = RecallLimits {
            max_rounds: 1,
            ..RecallLimits::default()
        };
        let (proxy, upstream) = scripted_proxy(limits).await;
        let (body, refs) = archived_history(&proxy, &upstream).await;
        upstream
            .then(completion(
                "c1",
                assistant(None, &[recall_call("r1", &refs[0], "tool")]),
                100,
            ))
            .then(completion(
                "c2",
                assistant(None, &[recall_call("r2", &refs[0], "tool")]),
                100,
            ));

        let response = chat(&proxy, &body).await;

        assert_eq!(upstream.count(), 3);
        assert_eq!(upstream.body(2)["tool_choice"], "none");
        let message = &response["choices"][0]["message"];
        assert!(message.get("tool_calls").is_none());
        assert_eq!(message["content"], "");
        assert_eq!(response["choices"][0]["finish_reason"], "stop");

        upstream.then(completion("c3", assistant(Some("ok"), &[]), 10));
        let next = push(
            &body,
            &[
                json!({"role": "assistant", "content": ""}),
                json!({"role": "user", "content": "and?"}),
            ],
        );
        chat(&proxy, &next).await;
        let restored = tail(&upstream.body(3), 6);
        assert_eq!(restored[3]["tool_calls"][0]["id"], "r2");
        assert!(
            restored[4]["content"]
                .as_str()
                .unwrap()
                .contains("round limit")
        );
    }

    #[tokio::test]
    async fn streams_recall_rounds_as_one_response() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (body, refs) = archived_history(&proxy, &upstream).await;
        let chunk = |id: &str, delta: Value, finish: Value| {
            json!({"id": id, "object": "chat.completion.chunk", "created": 1, "model": "m",
                   "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]})
        };
        let usage = |id: &str, prompt: u64, completion: u64| {
            json!({"id": id, "object": "chat.completion.chunk", "created": 1, "model": "m",
                   "choices": [], "usage": {"prompt_tokens": prompt, "completion_tokens": completion,
                                            "total_tokens": prompt + completion}})
        };
        let first_args = recall_call("r1", &refs[0], "tool")["function"]["arguments"]
            .as_str()
            .unwrap()
            .to_owned();
        let second_args = recall_call("r2", &refs[1], "tool")["function"]["arguments"].clone();
        let (head, rest) = first_args.split_at(20);
        upstream
            .then(Reply::Events(vec![
                chunk(
                    "s1",
                    json!({"role": "assistant", "content": ""}),
                    Value::Null,
                ),
                chunk("s1", json!({"content": "Checking. "}), Value::Null),
                chunk(
                    "s1",
                    json!({"tool_calls": [{"index": 0, "id": "r1", "type": "function",
                    "function": {"name": RECALL_TOOL, "arguments": ""}}]}),
                    Value::Null,
                ),
                chunk(
                    "s1",
                    json!({"tool_calls": [{"index": 0, "function": {"arguments": head}}]}),
                    Value::Null,
                ),
                chunk(
                    "s1",
                    json!({"tool_calls": [{"index": 0, "function": {"arguments": rest}}]}),
                    Value::Null,
                ),
                chunk("s1", json!({}), json!("tool_calls")),
                usage("s1", 100, 5),
            ]))
            .then(Reply::Events(vec![
                chunk(
                    "s2",
                    json!({"role": "assistant", "content": "Done."}),
                    Value::Null,
                ),
                chunk(
                    "s2",
                    json!({"tool_calls": [{"index": 0, "id": "r2", "type": "function",
                    "function": {"name": RECALL_TOOL, "arguments": second_args}}]}),
                    Value::Null,
                ),
                chunk(
                    "s2",
                    json!({"tool_calls": [{"index": 1, "id": "x", "type": "function",
                    "function": {"name": "shell", "arguments": ""}}]}),
                    Value::Null,
                ),
                chunk(
                    "s2",
                    json!({"tool_calls": [{"index": 1, "function": {"arguments": "{}"}}]}),
                    json!("tool_calls"),
                ),
                usage("s2", 300, 7),
            ]));
        let mut streamed = body.clone();
        streamed["stream"] = json!(true);
        streamed["stream_options"] = json!({"include_usage": true});

        let response = send(&proxy, &streamed, "Bearer a", "c1", None).await;
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/event-stream"
        );
        let text = String::from_utf8(response.bytes().await.unwrap().to_vec()).unwrap();

        assert!(!text.contains(RECALL_TOOL));
        let events: Vec<_> = text
            .split("\n\n")
            .filter(|event| !event.is_empty())
            .map(|event| event.strip_prefix("data: ").unwrap())
            .collect();
        assert_eq!(events.last(), Some(&"[DONE]"));
        let chunks: Vec<Value> = events[..events.len() - 1]
            .iter()
            .map(|event| serde_json::from_str(event).unwrap())
            .collect();
        assert!(chunks.iter().all(|chunk| chunk["id"] == "s1"));
        let deltas: Vec<_> = chunks
            .iter()
            .filter_map(|chunk| chunk["choices"].get(0))
            .map(|choice| &choice["delta"])
            .collect();
        let content: String = deltas
            .iter()
            .filter_map(|d| d["content"].as_str())
            .collect();
        assert_eq!(content, "Checking. Done.");
        assert_eq!(deltas.iter().filter(|d| d.get("role").is_some()).count(), 1);
        let parts: Vec<_> = deltas
            .iter()
            .filter_map(|d| d["tool_calls"].as_array())
            .flatten()
            .collect();
        assert!(parts.iter().all(|part| part["index"] == 0));
        assert_eq!(parts[0]["id"], "x");
        assert_eq!(parts[0]["function"]["name"], "shell");
        let arguments: String = parts
            .iter()
            .filter_map(|part| part["function"]["arguments"].as_str())
            .collect();
        assert_eq!(arguments, "{}");
        let finishes: Vec<_> = chunks
            .iter()
            .filter_map(|chunk| chunk["choices"].get(0))
            .filter(|choice| !choice["finish_reason"].is_null())
            .collect();
        assert_eq!(finishes.len(), 1);
        assert_eq!(finishes[0]["finish_reason"], "tool_calls");
        let usages: Vec<_> = chunks.iter().filter(|c| c.get("usage").is_some()).collect();
        assert_eq!(usages.len(), 1);
        assert_eq!(
            usages[0]["usage"],
            json!({"prompt_tokens": 400, "completion_tokens": 12, "total_tokens": 412})
        );
        assert_eq!(chunks.last(), Some(usages[0]));

        let continuation = upstream.body(2);
        assert_eq!(continuation["stream"], true);
        let round = tail(&continuation, 2);
        assert_eq!(round[0]["content"], "Checking. ");
        assert_eq!(
            round[0]["tool_calls"][0]["function"]["arguments"],
            first_args
        );
        assert!(
            round[1]["content"]
                .as_str()
                .unwrap()
                .starts_with("[ctx-reap recall: 1 matching line]")
        );

        upstream.then(completion("c3", assistant(Some("ok"), &[]), 10));
        let rebuilt = json!({"role": "assistant", "content": "Checking. Done.",
            "tool_calls": [tool_call("x", "shell", "{}")]});
        let result = json!({"role": "tool", "tool_call_id": "x", "content": "files"});
        chat(&proxy, &push(&body, &[rebuilt, result.clone()])).await;
        let restored = tail(&upstream.body(3), 5);
        assert_eq!(restored[..2], round[..]);
        assert_eq!(restored[2]["content"], "Done.");
        let ids: Vec<_> = restored[2]["tool_calls"]
            .as_array()
            .unwrap()
            .iter()
            .map(|call| call["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["r2", "x"]);
        assert_eq!(restored[3]["tool_call_id"], "r2");
        assert_eq!(restored[4], result);
    }

    fn chunk(id: &str, delta: Value, finish: Value) -> Value {
        json!({"id": id, "object": "chat.completion.chunk", "created": 1, "model": "m",
               "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]})
    }

    fn streamed(index: usize, mut call: Value) -> Value {
        call["index"] = json!(index);
        call
    }

    fn streaming(body: &Value) -> Value {
        let mut body = body.clone();
        body["stream"] = json!(true);
        body
    }

    async fn events(response: reqwest::Response) -> Vec<String> {
        let text = String::from_utf8(response.bytes().await.unwrap().to_vec()).unwrap();
        text.split("\n\n")
            .filter(|event| !event.is_empty())
            .map(|event| event.strip_prefix("data: ").unwrap().to_owned())
            .collect()
    }

    #[tokio::test]
    async fn a_client_hanging_up_during_a_continuation_drops_the_upstream_request() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (body, refs) = archived_history(&proxy, &upstream).await;
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        upstream
            .then(Reply::Events(vec![
                chunk(
                    "s1",
                    json!({"role": "assistant", "content": "Checking. "}),
                    Value::Null,
                ),
                chunk(
                    "s1",
                    json!({"tool_calls": [streamed(0, recall_call("r1", &refs[0], "tool"))]}),
                    json!("tool_calls"),
                ),
            ]))
            .then(Reply::Hang(Arc::clone(&dropped)));

        let mut response = send(&proxy, &streaming(&body), "Bearer a", "c1", None).await;
        let first = response.chunk().await.unwrap().unwrap();
        assert!(String::from_utf8_lossy(&first).contains("Checking. "));
        upstream.wait_for(3).await;
        assert!(!dropped_within(&dropped, Duration::from_millis(50)).await);

        drop(response);

        assert!(
            dropped_within(&dropped, Duration::from_secs(2)).await,
            "the continuation kept running after the client hung up"
        );
    }

    #[tokio::test]
    async fn a_streamed_call_whose_name_never_arrives_reaches_the_client_at_the_end_of_the_round() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (body, _) = archived_history(&proxy, &upstream).await;
        upstream.then(Reply::Events(vec![
            chunk(
                "s1",
                json!({"role": "assistant", "content": "Running."}),
                Value::Null,
            ),
            chunk(
                "s1",
                json!({"tool_calls": [{"index": 0, "id": "x", "type": "function",
                    "function": {"arguments": "{\"a\":"}}]}),
                Value::Null,
            ),
            chunk(
                "s1",
                json!({"tool_calls": [{"index": 0, "function": {"arguments": "1}"}}]}),
                Value::Null,
            ),
            chunk("s1", json!({}), json!("tool_calls")),
        ]));

        let events = events(send(&proxy, &streaming(&body), "Bearer a", "c1", None).await).await;

        assert_eq!(upstream.count(), 2);
        assert_eq!(events.len(), 4, "{events:?}");
        assert_eq!(events[3], "[DONE]");
        let chunks: Vec<Value> = events[..3]
            .iter()
            .map(|event| serde_json::from_str(event).unwrap())
            .collect();
        assert_eq!(chunks[0]["choices"][0]["delta"]["content"], "Running.");
        assert_eq!(chunks[1]["id"], "s1");
        assert_eq!(
            chunks[1]["choices"][0]["delta"]["tool_calls"],
            json!([{"index": 0, "id": "x", "type": "function",
                    "function": {"name": "", "arguments": "{\"a\":1}"}}])
        );
        assert_eq!(chunks[2]["choices"][0]["finish_reason"], "tool_calls");
    }

    #[tokio::test]
    async fn identical_histories_in_one_scope_keep_only_the_first_returned_turn() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (body, refs) = archived_history(&proxy, &upstream).await;
        let (call_a, call_b) = (tool_call("a", "shell", "{}"), tool_call("b", "shell", "{}"));
        let recall_a = recall_call("ra", &refs[0], "tool");
        upstream
            .then(completion(
                "c1",
                assistant(None, &[call_a.clone(), recall_a.clone()]),
                100,
            ))
            .then(completion(
                "c2",
                assistant(None, &[call_b.clone(), recall_call("rb", &refs[0], "tool")]),
                100,
            ));

        let a = chat(&proxy, &body).await;
        let b = chat(&proxy, &body).await;
        assert_eq!(a["choices"][0]["message"]["tool_calls"], json!([call_a]));
        assert_eq!(b["choices"][0]["message"]["tool_calls"], json!([call_b]));

        upstream
            .then(completion("c3", assistant(Some("a done"), &[]), 10))
            .then(completion("c4", assistant(Some("b done"), &[]), 10));
        let result = |id: &str| json!({"role": "tool", "tool_call_id": id, "content": "done"});
        let next_a = push(
            &body,
            &[assistant(None, std::slice::from_ref(&call_a)), result("a")],
        );
        let next_b = push(
            &body,
            &[assistant(None, std::slice::from_ref(&call_b)), result("b")],
        );
        chat(&proxy, &next_a).await;
        chat(&proxy, &next_b).await;

        let restored = tail(&upstream.body(3), 3);
        assert_eq!(restored[0]["tool_calls"], json!([call_a, recall_a]));
        assert_eq!(restored[1]["tool_call_id"], "ra");
        assert_eq!(restored[2], result("a"));
        // A's history replaced B's message on the shared branch, so B forks without its turn
        // and the provider sees B's history as the client sent it
        let forwarded_b = upstream.body(4);
        assert_eq!(tail(&forwarded_b, 2), tail(&next_b, 2));
        assert!(!forwarded_b.to_string().contains(r#""rb""#));
    }

    /// advances `body` in `conversation` and returns the refs of its receipts
    async fn archive(
        proxy: &str,
        upstream: &Upstream,
        body: &Value,
        conversation: &str,
    ) -> Vec<RefId> {
        upstream.then(completion("archive", assistant(Some("ok"), &[]), 10));
        send(proxy, body, "Bearer a", conversation, Some("0"))
            .await
            .bytes()
            .await
            .unwrap();
        receipt_refs(&upstream.last()["messages"])
    }

    async fn dropped_within(flag: &std::sync::atomic::AtomicBool, wait: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + wait;
        while tokio::time::Instant::now() < deadline {
            if flag.load(std::sync::atomic::Ordering::SeqCst) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    }

    #[tokio::test]
    async fn answers_bad_missing_truncated_and_foreign_references_as_tool_results() {
        let limits = RecallLimits {
            max_result_tokens: 120,
            ..RecallLimits::default()
        };
        let (proxy, upstream) = scripted_proxy(limits).await;
        let (body, refs) = archived_history(&proxy, &upstream).await;
        let mut sibling = history(3);
        sibling["messages"][0]["content"] = json!("another task");
        let other_branch = archive(&proxy, &upstream, &sibling, "c1").await;
        let other_owner = archive(&proxy, &upstream, &history(3), "c2").await;
        let calls = [
            recall_call("truncated", &refs[0], "tool"),
            recall_call("missing", &refs[0], "absent"),
            tool_call("unparsable", RECALL_TOOL, "not json"),
            tool_call(
                "bad_ref",
                RECALL_TOOL,
                r#"{"ref_id":"xyz","grep_pattern":"a"}"#,
            ),
            recall_call("other_branch", &other_branch[0], "tool"),
            recall_call("other_owner", &other_owner[0], "tool"),
        ];
        upstream
            .then(completion("c1", assistant(None, &calls), 100))
            .then(completion("c2", assistant(Some("done"), &[]), 100));

        let response = send(&proxy, &body, "Bearer a", "c1", None).await;

        assert_eq!(response.status(), StatusCode::OK);
        let response: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
        assert_eq!(response["choices"][0]["message"]["content"], "done");
        let results: Vec<_> = tail(&upstream.last(), 6)
            .iter()
            .map(|result| result["content"].as_str().unwrap().to_owned())
            .collect();
        assert!(results[0].starts_with("[ctx-reap recall: 1 matching line]\n1: tool result"));
        assert!(results[0].contains(" [line cut]") && results[0].contains("result size limit"));
        assert!(results[0].len() <= 120 * 4);
        assert_eq!(
            results[1],
            "[ctx-reap recall: no lines contain the pattern]\n"
        );
        assert!(results[2].starts_with("[ctx-reap recall error: arguments"));
        assert!(results[3].starts_with("[ctx-reap recall error: ref_id"));
        assert_eq!(results[4], Recall::UNAVAILABLE);
        assert_eq!(results[5], Recall::UNAVAILABLE);
    }

    #[tokio::test]
    async fn leaves_responses_alone_when_recall_was_not_offered() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (body, refs) = archived_history(&proxy, &upstream).await;
        let own = recall_call("own", &refs[0], "tool");
        let mut collision = body.clone();
        collision["tools"] = json!([{"type": "function", "function": {"name": RECALL_TOOL}}]);
        let mut several = body.clone();
        several["n"] = json!(2);
        let choices = json!([
            {"index": 0, "message": assistant(None, std::slice::from_ref(&own)), "finish_reason": "tool_calls"},
            {"index": 1, "message": assistant(None, std::slice::from_ref(&own)), "finish_reason": "tool_calls"}
        ]);
        let replies = [
            json!({"id": "c1", "choices": [choices[0]], "usage": {"prompt_tokens": 1}}),
            json!({"id": "c2", "choices": choices, "usage": {"prompt_tokens": 1}}),
        ];

        for (request, reply) in [collision, several].iter().zip(replies) {
            upstream.then(Reply::Json(reply.clone()));
            let before = upstream.count();
            let response = chat(&proxy, request).await;
            assert_eq!(response, reply);
            assert_eq!(upstream.count(), before + 1);
            assert_eq!(upstream.last()["tools"], request["tools"]);
        }
    }

    #[tokio::test]
    async fn mixed_parallel_batches_keep_the_callers_calls_and_restore_every_result() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (body, refs) = archived_history(&proxy, &upstream).await;
        let (a, b) = (tool_call("a", "shell", "{}"), tool_call("b", "read", "{}"));
        let (r1, r2) = (
            recall_call("r1", &refs[0], "tool"),
            recall_call("r2", &refs[1], "result"),
        );
        let batch = [a.clone(), r1.clone(), b.clone(), r2.clone()];
        upstream.then(completion("c1", assistant(None, &batch), 100));

        let response = chat(&proxy, &body).await;
        assert_eq!(upstream.count(), 2);
        assert_eq!(
            response["choices"][0]["message"]["tool_calls"],
            json!([a, b])
        );

        let result = |id: &str| json!({"role": "tool", "tool_call_id": id, "content": id});
        let returned = push(
            &body,
            &[
                json!({"role": "assistant", "tool_calls": [a, b]}),
                result("b"),
                result("a"),
            ],
        );
        upstream.then(completion("c2", assistant(Some("both done"), &[]), 100));
        chat(&proxy, &returned).await;
        let restored = tail(&upstream.last(), 5);
        assert_eq!(restored[0]["tool_calls"], json!(batch));
        let ids: Vec<_> = restored[1..]
            .iter()
            .map(|m| m["tool_call_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["r1", "r2", "b", "a"]);

        // the turn stays reconciled on every later request of the branch
        let later = push(
            &returned,
            &[
                json!({"role": "assistant", "content": "both done"}),
                json!({"role": "user", "content": "and now?"}),
            ],
        );
        upstream.then(completion("c3", assistant(Some("ok"), &[]), 100));
        chat(&proxy, &later).await;
        assert_eq!(tail(&upstream.last(), 7)[..5], restored[..]);
    }

    #[tokio::test]
    async fn renumbers_the_callers_streamed_calls_around_suppressed_recall_calls() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (body, refs) = archived_history(&proxy, &upstream).await;
        let part = |index: usize, fields: Value| {
            let mut part = fields;
            part["index"] = json!(index);
            chunk("s1", json!({"tool_calls": [part]}), Value::Null)
        };
        upstream.then(Reply::Events(vec![
            chunk("s1", json!({"role": "assistant", "content": null}), Value::Null),
            part(0, recall_call("r1", &refs[0], "tool")),
            part(1, json!({"id": "a", "type": "function", "function": {"arguments": "{\"x\""}})),
            part(1, json!({"function": {"name": "shell", "arguments": ":1"}})),
            part(2, recall_call("r2", &refs[1], "tool")),
            part(3, json!({"id": "b", "type": "function", "function": {"name": "read", "arguments": ""}})),
            part(1, json!({"function": {"arguments": "}"}})),
            part(3, json!({"function": {"arguments": "{}"}})),
            chunk("s1", json!({}), json!("tool_calls")),
        ]));

        let events = events(send(&proxy, &streaming(&body), "Bearer a", "c1", None).await).await;

        assert_eq!(upstream.count(), 2);
        assert!(!events.iter().any(|event| event.contains(RECALL_TOOL)));
        let mut calls: BTreeMap<u64, (String, String, String)> = BTreeMap::new();
        for event in &events[..events.len() - 1] {
            let chunk: Value = serde_json::from_str(event).unwrap();
            for part in chunk["choices"][0]["delta"]["tool_calls"]
                .as_array()
                .into_iter()
                .flatten()
            {
                let call = calls.entry(part["index"].as_u64().unwrap()).or_default();
                call.0.push_str(part["id"].as_str().unwrap_or_default());
                call.1
                    .push_str(part["function"]["name"].as_str().unwrap_or_default());
                call.2
                    .push_str(part["function"]["arguments"].as_str().unwrap_or_default());
            }
        }
        let expected = |id: &str, name: &str, arguments: &str| {
            (id.to_owned(), name.to_owned(), arguments.to_owned())
        };
        assert_eq!(
            calls.into_iter().collect::<Vec<_>>(),
            [
                (0, expected("a", "shell", "{\"x\":1}")),
                (1, expected("b", "read", "{}")),
            ]
        );

        let returned = push(
            &body,
            &[
                json!({"role": "assistant", "content": null, "tool_calls": [
                    tool_call("a", "shell", "{\"x\":1}"), tool_call("b", "read", "{}")]}),
                json!({"role": "tool", "tool_call_id": "a", "content": "a"}),
                json!({"role": "tool", "tool_call_id": "b", "content": "b"}),
            ],
        );
        upstream.then(completion("c2", assistant(Some("ok"), &[]), 10));
        chat(&proxy, &returned).await;
        let restored = tail(&upstream.last(), 5);
        let ids: Vec<_> = restored[0]["tool_calls"]
            .as_array()
            .unwrap()
            .iter()
            .map(|call| call["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["r1", "a", "r2", "b"]);
        assert_eq!(restored[1]["tool_call_id"], "r1");
        assert_eq!(restored[2]["tool_call_id"], "r2");
    }

    #[tokio::test]
    async fn a_client_hanging_up_during_a_non_streaming_continuation_drops_the_upstream_request() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let (body, refs) = archived_history(&proxy, &upstream).await;
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        upstream
            .then(completion(
                "c1",
                assistant(None, &[recall_call("r1", &refs[0], "tool")]),
                100,
            ))
            .then(Reply::Hang(Arc::clone(&dropped)));

        let request = tokio::spawn({
            let (proxy, body) = (proxy.clone(), body.clone());
            async move { send(&proxy, &body, "Bearer a", "c1", None).await }
        });
        upstream.wait_for(3).await;
        assert!(!dropped_within(&dropped, Duration::from_millis(50)).await);

        request.abort();

        assert!(
            dropped_within(&dropped, Duration::from_secs(2)).await,
            "the continuation kept running after the client hung up"
        );
    }

    #[tokio::test]
    async fn outlines_a_source_read_and_recalls_lines_from_its_elided_bodies() {
        let (proxy, upstream) = scripted_proxy(RecallLimits::default()).await;
        let source: String = (0..6)
            .map(|n| {
                format!(
                    "/// Adds {n}.\npub fn add_{n}(x: u64) -> u64 {{\n{}    x + {n}\n}}\n\n",
                    "    let unused = x * 2;\n".repeat(8)
                )
            })
            .collect();
        let read = tool_call("read", "read_file", r#"{"path":"src/add.rs"}"#);
        let mut body = history(1);
        let messages = body["messages"].as_array_mut().unwrap();
        messages.splice(
            0..0,
            [
                json!({"role": "user", "content": "read src/add.rs"}),
                assistant(None, std::slice::from_ref(&read)),
                json!({"role": "tool", "tool_call_id": "read", "content": source}),
                json!({"role": "assistant", "content": "read it"}),
            ],
        );
        upstream.then(completion("c0", assistant(Some("ok"), &[]), 10));
        send(&proxy, &body, "Bearer a", "c1", Some("0"))
            .await
            .bytes()
            .await
            .unwrap();

        let forwarded = upstream.body(0);
        let outlined = forwarded["messages"][2]["content"].as_str().unwrap();
        assert!(outlined.starts_with("[ctx-reap: abbreviated Rust source of src/add.rs, 78 lines"));
        assert!(outlined.contains("pub fn add_1(x: u64) -> u64 { /* … lines 15-25 */ }"));
        let refs = receipt_refs(&forwarded["messages"]);

        let next = push(
            &body,
            &[
                json!({"role": "assistant", "content": "ok"}),
                json!({"role": "user", "content": "what does add_1 return?"}),
            ],
        );
        upstream
            .then(completion(
                "c1",
                assistant(None, &[recall_call("r", &refs[0], "x + 1")]),
                100,
            ))
            .then(completion("c2", assistant(Some("x + 1"), &[]), 100));
        chat(&proxy, &next).await;

        assert_eq!(
            tail(&upstream.body(2), 1)[0]["content"],
            "[ctx-reap recall: 1 matching line]\n24:     x + 1\n"
        );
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
