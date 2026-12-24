//! answers ctx_reap_recall calls locally so the client sees only its own tools

mod messages;

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, StatusCode, header},
    response::Response,
};
use ctx_reap_core::Protocol;
use ctx_reap_core::projection::{Owner, RefId};
use ctx_reap_core::recall::RECALL_TOOL;
use futures_util::{Stream, StreamExt};
use reqwest::{Client, Url};
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

use crate::{Epochs, Projected, calibrate, error, usage};

/// a Chat Completions or Messages request that was offered the recall tool
pub(crate) struct Session {
    pub protocol: Protocol,
    pub client: Client,
    pub url: Url,
    /// the forwarded request headers, reused for continuations
    pub headers: HeaderMap,
    pub epochs: Arc<Epochs>,
    pub projected: Projected,
    pub owner: Owner,
    /// where the delivered assistant message will sit in the client's history
    pub position: usize,
    /// the forwarded request; continuations append to its messages
    pub payload: Value,
}

/// state carried across the rounds of one client request
#[derive(Default)]
struct Rounds {
    /// recall rounds answered so far
    round: usize,
    /// messages of the recall-only rounds the client never sees
    internal: Vec<Value>,
    first_id: Option<String>,
    usage: Option<Value>,
}

impl Rounds {
    fn observe_usage(&mut self, session: &Session, usage: &Value) {
        if usage.is_null() {
            return;
        }
        // later rounds re-send the prompt, so only the first measures the estimate
        if self.round == 0
            && let Some(prompt_tokens) = usage::prompt_tokens(usage)
        {
            calibrate(
                Arc::clone(&session.epochs),
                session.projected,
                prompt_tokens,
            );
        }
        match &mut self.usage {
            Some(total) => add_usage(total, usage),
            None => self.usage = Some(usage.clone()),
        }
    }

    /// the turn that replaces the delivered message, if it differs from what the provider produced
    fn turn(&self, last: Value, results: Vec<Value>) -> Option<Vec<Value>> {
        if self.internal.is_empty() && results.is_empty() {
            return None;
        }
        let mut messages = self.internal.clone();
        messages.push(last);
        messages.extend(results);
        Some(messages)
    }
}

impl Session {
    pub(crate) async fn respond(self, first: reqwest::Response, headers: HeaderMap) -> Response {
        match (self.protocol, self.payload["stream"] == true) {
            (Protocol::Messages, true) => messages::stream(self, first, headers),
            (Protocol::Messages, false) => messages::complete(self, first, headers).await,
            (_, true) => stream(self, first, headers),
            (_, false) => complete(self, first, headers).await,
        }
    }

    async fn answer(&self, calls: &[Value], round: usize) -> Vec<Value> {
        let calls = calls
            .iter()
            .map(|call| {
                let arguments = call["function"]["arguments"].as_str().unwrap_or_default();
                (call["id"].clone(), arguments.to_owned())
            })
            .collect();
        self.answer_calls(calls, round)
            .await
            .into_iter()
            .map(|(id, content)| json!({"role": "tool", "tool_call_id": id, "content": content}))
            .collect()
    }

    /// the result text for each `(call id, arguments)`, in order
    async fn answer_calls(
        &self,
        calls: Vec<(Value, String)>,
        round: usize,
    ) -> Vec<(Value, String)> {
        let epochs = Arc::clone(&self.epochs);
        let (owner, branch) = (self.owner, self.projected.branch);
        let answered = tokio::task::spawn_blocking(move || {
            calls
                .into_iter()
                .map(|(id, arguments)| {
                    let answer = epochs.projector.answer_recall(
                        &owner,
                        branch,
                        &arguments,
                        round,
                        &epochs.limits,
                    );
                    let ref_id = serde_json::from_str::<Value>(&arguments)
                        .ok()
                        .and_then(|args| args["ref_id"].as_str().and_then(RefId::parse));
                    tracing::info!(
                        branch = branch.0,
                        round,
                        ref_id = ref_id.map(|id| id.to_string()).unwrap_or_else(|| "-".into()),
                        outcome = ?answer.outcome,
                        result_bytes = answer.content.len(),
                        "answered recall"
                    );
                    (id, answer.content)
                })
                .collect::<Vec<_>>()
        })
        .await;
        answered.unwrap_or_else(|err| {
            tracing::warn!(%err, "recall task failed");
            Vec::new()
        })
    }

    /// appends a recall-only round and asks the provider to continue
    async fn continue_after(
        &mut self,
        assistant: Value,
        results: &[Value],
        round: usize,
    ) -> Option<reqwest::Response> {
        if let Some(messages) = self.payload["messages"].as_array_mut() {
            messages.push(assistant);
            messages.extend_from_slice(results);
        }
        // with the recall budget spent, the continuation must answer in text
        if round >= self.epochs.limits.max_rounds {
            self.payload["tool_choice"] = match self.protocol {
                Protocol::Messages => json!({"type": "none"}),
                Protocol::ChatCompletions | Protocol::Responses => json!("none"),
            };
        }
        let sent = self
            .client
            .post(self.url.clone())
            .headers(self.headers.clone())
            .body(self.payload.to_string())
            .send()
            .await;
        match sent {
            Ok(response) => Some(response),
            Err(err) => {
                tracing::warn!(%err, "recall continuation failed");
                None
            }
        }
    }

    async fn record(&self, delivered: Value, messages: Vec<Value>) {
        let epochs = Arc::clone(&self.epochs);
        let (branch, position) = (self.projected.branch, self.position);
        let recorded = tokio::task::spawn_blocking(move || {
            epochs
                .projector
                .record_turn(branch, position, &delivered, messages)
        })
        .await;
        match recorded {
            Ok(Ok(())) => {}
            Ok(Err(err)) => tracing::warn!(branch = branch.0, %err, "recording a turn failed"),
            Err(err) => tracing::warn!(branch = branch.0, %err, "turn task failed"),
        }
    }
}

fn is_recall(call: &Value) -> bool {
    call["function"]["name"] == RECALL_TOOL
}

/// sums every number in `more` into `total`, field by field
fn add_usage(total: &mut Value, more: &Value) {
    match (total, more) {
        (Value::Object(total), Value::Object(more)) => {
            for (key, value) in more {
                match total.get_mut(key) {
                    Some(existing) => add_usage(existing, value),
                    None => {
                        total.insert(key.clone(), value.clone());
                    }
                }
            }
        }
        (total @ Value::Number(_), Value::Number(more)) => {
            if let (Some(a), Some(b)) = (total.as_u64(), more.as_u64()) {
                *total = json!(a + b);
            } else if let (Some(a), Some(b)) = (total.as_f64(), more.as_f64()) {
                *total = json!(a + b);
            }
        }
        (total @ Value::Null, more) => *total = more.clone(),
        _ => {}
    }
}

fn reply(status: StatusCode, mut headers: HeaderMap, body: impl Into<Body>) -> Response {
    headers.remove(header::CONTENT_LENGTH);
    let mut response = Response::new(body.into());
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

async fn complete(mut session: Session, first: reqwest::Response, headers: HeaderMap) -> Response {
    let mut rounds = Rounds::default();
    let mut upstream = first;
    loop {
        let status = upstream.status();
        let mut round_headers = upstream.headers().clone();
        let bytes = match upstream.bytes().await {
            Ok(bytes) => bytes,
            Err(err) => {
                tracing::warn!(%err, "reading the upstream response failed");
                return error(
                    StatusCode::BAD_GATEWAY,
                    "ctx-reap could not read the upstream response",
                );
            }
        };
        if !status.is_success() {
            crate::strip_hop_headers(&mut round_headers);
            return reply(status, round_headers, bytes);
        }
        let Some(mut body) = serde_json::from_slice::<Value>(&bytes)
            .ok()
            .filter(Value::is_object)
        else {
            return reply(status, headers, bytes);
        };
        match &rounds.first_id {
            None => rounds.first_id = body["id"].as_str().map(str::to_owned),
            Some(id) => body["id"] = json!(id),
        }
        rounds.observe_usage(&session, &body["usage"]);
        if !body["choices"][0]["message"].is_object() {
            if rounds.round == 0 {
                return reply(status, headers, bytes);
            }
            return reply(status, headers, body.to_string());
        }
        if let Some(usage) = &rounds.usage {
            body["usage"] = usage.clone();
        }

        let choice = &mut body["choices"][0];
        let message = choice["message"].take();
        let calls = message["tool_calls"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let (recall, caller): (Vec<_>, Vec<_>) = calls.into_iter().partition(is_recall);
        let next = rounds.round + 1;
        let results = if recall.is_empty() {
            Vec::new()
        } else {
            session.answer(&recall, next).await
        };

        if !recall.is_empty()
            && caller.is_empty()
            && rounds.round < session.epochs.limits.max_rounds
        {
            rounds.round = next;
            rounds.internal.push(message.clone());
            rounds.internal.extend(results.iter().cloned());
            match session.continue_after(message, &results, next).await {
                Some(response) => {
                    upstream = response;
                    continue;
                }
                None => {
                    return error(
                        StatusCode::BAD_GATEWAY,
                        "ctx-reap could not reach the upstream provider",
                    );
                }
            }
        }

        let mut delivered = message.clone();
        if !recall.is_empty() {
            strip_calls(&mut delivered, caller, &mut choice["finish_reason"]);
        }
        choice["message"] = delivered.clone();
        if let Some(turn) = rounds.turn(message, results) {
            session.record(delivered, turn).await;
        }
        return reply(status, headers, body.to_string());
    }
}

/// leaves only the caller's calls; a message left without calls finished with text
fn strip_calls(message: &mut Value, caller: Vec<Value>, finish_reason: &mut Value) {
    let Some(object) = message.as_object_mut() else {
        return;
    };
    if caller.is_empty() {
        object.remove("tool_calls");
        if object.get("content").is_none_or(Value::is_null) {
            object.insert("content".into(), json!(""));
        }
        if *finish_reason == "tool_calls" {
            *finish_reason = json!("stop");
        }
    } else {
        object.insert("tool_calls".into(), Value::Array(caller));
    }
}

#[derive(Default)]
struct Call {
    id: String,
    name: String,
    arguments: String,
    route: Route,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Route {
    /// held until its function name arrives
    #[default]
    Pending,
    /// forwarded under this contiguous client index
    Caller(usize),
    Recall,
}

impl Call {
    fn message(&self) -> Value {
        json!({
            "id": self.id,
            "type": "function",
            "function": {"name": self.name, "arguments": self.arguments},
        })
    }
}

struct ClientGone;

struct Relay {
    tx: mpsc::Sender<Result<Bytes, io::Error>>,
    rounds: Rounds,
    /// content forwarded across all rounds, which the client joins into one message
    content: String,
    next_index: usize,
    /// fields every synthesized chunk copies, taken from the first chunk
    template: Map<String, Value>,
}

impl Relay {
    async fn send(&self, data: &str) -> Result<(), ClientGone> {
        self.tx
            .send(Ok(Bytes::from(format!("data: {data}\n\n"))))
            .await
            .map_err(|_| ClientGone)
    }

    /// a client that hangs up drops the response body and with it the receiver; upstream
    /// may keep the stream open with keep-alives, so waiting must not depend on a send failing
    async fn unless_gone<T>(&self, work: impl Future<Output = T>) -> Result<T, ClientGone> {
        tokio::select! {
            biased;
            () = self.tx.closed() => Err(ClientGone),
            value = work => Ok(value),
        }
    }

    fn chunk(&self, choices: Value) -> Value {
        let mut chunk = self.template.clone();
        chunk.insert("choices".into(), choices);
        Value::Object(chunk)
    }

    async fn fail(&self, message: &str) {
        let _ = self
            .send(&json!({"error": {"message": message, "type": "ctx_reap_error"}}).to_string())
            .await;
    }
}

fn stream(session: Session, first: reqwest::Response, headers: HeaderMap) -> Response {
    let (tx, mut rx) = mpsc::channel(16);
    tokio::spawn(async move {
        let relay = Relay {
            tx,
            rounds: Rounds::default(),
            content: String::new(),
            next_index: 0,
            template: Map::new(),
        };
        // returning drops the upstream response, which closes that request
        let _ = relay_rounds(session, relay, first).await;
    });
    let body = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
    reply(StatusCode::OK, headers, Body::from_stream(body))
}

async fn relay_rounds(
    mut session: Session,
    mut relay: Relay,
    first: reqwest::Response,
) -> Result<(), ClientGone> {
    let mut upstream = first;
    loop {
        let mut events = Events::new(upstream.bytes_stream());
        let mut calls: BTreeMap<u64, Call> = BTreeMap::new();
        let mut round_content = String::new();
        let mut finish: Option<Value> = None;
        let mut done = false;

        while let Some(event) = relay.unless_gone(events.next()).await? {
            let data = match event {
                Ok(data) => data,
                Err(err) => {
                    let _ = relay.tx.send(Err(io::Error::other(err))).await;
                    return Ok(());
                }
            };
            if data.trim() == "[DONE]" {
                done = true;
                break;
            }
            let Ok(mut chunk) = serde_json::from_str::<Value>(&data) else {
                relay.send(&data).await?;
                continue;
            };
            if !chunk.is_object() || !chunk["error"].is_null() {
                relay.send(&data).await?;
                continue;
            }
            match &relay.rounds.first_id {
                None => {
                    relay.rounds.first_id = chunk["id"].as_str().map(str::to_owned);
                    if let Some(object) = chunk.as_object() {
                        relay.template = object
                            .iter()
                            .filter(|(key, _)| !matches!(key.as_str(), "choices" | "usage"))
                            .map(|(key, value)| (key.clone(), value.clone()))
                            .collect();
                    }
                }
                Some(id) => chunk["id"] = json!(id),
            }
            if let Some(usage) = chunk.as_object_mut().and_then(|c| c.remove("usage")) {
                relay.rounds.observe_usage(&session, &usage);
            }
            let Some(choice) = chunk["choices"].get_mut(0) else {
                continue;
            };

            let delta = &mut choice["delta"];
            if relay.rounds.round > 0
                && let Some(delta) = delta.as_object_mut()
            {
                delta.remove("role");
            }
            if let Some(text) = delta["content"].as_str() {
                round_content.push_str(text);
                relay.content.push_str(text);
            }
            if let Some(parts) = delta.as_object_mut().and_then(|d| d.remove("tool_calls")) {
                let mut forwarded = Vec::new();
                for part in parts.as_array().into_iter().flatten() {
                    let call = calls
                        .entry(part["index"].as_u64().unwrap_or(0))
                        .or_default();
                    call.id.push_str(part["id"].as_str().unwrap_or_default());
                    let function = &part["function"];
                    call.name
                        .push_str(function["name"].as_str().unwrap_or_default());
                    call.arguments
                        .push_str(function["arguments"].as_str().unwrap_or_default());
                    match call.route {
                        Route::Caller(index) => {
                            let mut part = part.clone();
                            part["index"] = json!(index);
                            forwarded.push(part);
                        }
                        Route::Recall => {}
                        Route::Pending if call.name == RECALL_TOOL => call.route = Route::Recall,
                        Route::Pending if !call.name.is_empty() => {
                            call.route = Route::Caller(relay.next_index);
                            let mut first = call.message();
                            first["index"] = json!(relay.next_index);
                            relay.next_index += 1;
                            forwarded.push(first);
                        }
                        Route::Pending => {}
                    }
                }
                if !forwarded.is_empty() {
                    delta["tool_calls"] = Value::Array(forwarded);
                }
            }
            if !choice["finish_reason"].is_null() {
                finish = Some(choice["finish_reason"].take());
            }
            if choice["delta"].as_object().is_some_and(|d| !d.is_empty())
                || !choice["logprobs"].is_null()
            {
                relay.send(&chunk.to_string()).await?;
            }
        }

        // a stream cut off upstream is relayed as it is, without the end that marks it complete
        if !done {
            return Ok(());
        }

        // a call whose name never arrived cannot be recall's, so the client receives it
        let unnamed: Vec<_> = calls
            .values_mut()
            .filter(|call| call.route == Route::Pending)
            .map(|call| {
                call.route = Route::Caller(relay.next_index);
                let mut part = call.message();
                part["index"] = json!(relay.next_index);
                relay.next_index += 1;
                part
            })
            .collect();
        if !unnamed.is_empty() {
            let chunk = relay.chunk(
                json!([{"index": 0, "delta": {"tool_calls": unnamed}, "finish_reason": null}]),
            );
            relay.send(&chunk.to_string()).await?;
        }

        let all: Vec<_> = calls.values().map(Call::message).collect();
        let mut full = json!({"role": "assistant", "content": null});
        if !round_content.is_empty() {
            full["content"] = json!(round_content);
        }
        if !all.is_empty() {
            full["tool_calls"] = Value::Array(all);
        }
        let recall: Vec<_> = calls
            .values()
            .filter(|call| call.route == Route::Recall)
            .map(Call::message)
            .collect();
        let mut caller: Vec<_> = calls
            .values()
            .filter_map(|call| match call.route {
                Route::Caller(index) => Some((index, call.message())),
                _ => None,
            })
            .collect();
        caller.sort_by_key(|(index, _)| *index);
        let caller: Vec<_> = caller.into_iter().map(|(_, call)| call).collect();

        let next = relay.rounds.round + 1;
        let results = if recall.is_empty() {
            Vec::new()
        } else {
            session.answer(&recall, next).await
        };
        if !recall.is_empty()
            && caller.is_empty()
            && relay.rounds.round < session.epochs.limits.max_rounds
        {
            relay.rounds.round = next;
            relay.rounds.internal.push(full.clone());
            relay.rounds.internal.extend(results.iter().cloned());
            match relay
                .unless_gone(session.continue_after(full, &results, next))
                .await?
            {
                Some(response) if response.status().is_success() => {
                    upstream = response;
                    continue;
                }
                Some(response) => {
                    tracing::warn!(status = %response.status(), "recall continuation was rejected");
                    relay
                        .fail("the upstream provider rejected the recall continuation")
                        .await;
                    return Ok(());
                }
                None => {
                    relay
                        .fail("ctx-reap could not reach the upstream provider")
                        .await;
                    return Ok(());
                }
            }
        }

        let mut delivered = json!({"role": "assistant", "content": null});
        if !relay.content.is_empty() {
            delivered["content"] = json!(relay.content);
        }
        if !caller.is_empty() {
            delivered["tool_calls"] = Value::Array(caller.clone());
        }
        if let Some(turn) = relay.rounds.turn(full, results) {
            session.record(delivered, turn).await;
        }

        if let Some(mut reason) = finish {
            if caller.is_empty() && reason == "tool_calls" {
                reason = json!("stop");
            }
            let chunk = relay.chunk(json!([{"index": 0, "delta": {}, "finish_reason": reason}]));
            relay.send(&chunk.to_string()).await?;
        }
        if let Some(usage) = relay.rounds.usage.clone() {
            let mut chunk = relay.chunk(json!([]));
            chunk["usage"] = usage;
            relay.send(&chunk.to_string()).await?;
        }
        return relay.send("[DONE]").await;
    }
}

/// the data of each server-sent event, with `\r` line endings normalized
struct Events<S> {
    bytes: S,
    buffer: Vec<u8>,
    done: bool,
}

impl<S> Events<S>
where
    S: Stream<Item = Result<Bytes, reqwest::Error>> + Unpin,
{
    fn new(bytes: S) -> Self {
        Self {
            bytes,
            buffer: Vec::new(),
            done: false,
        }
    }

    async fn next(&mut self) -> Option<Result<String, reqwest::Error>> {
        loop {
            if let Some(end) = self.buffer.windows(2).position(|pair| pair == b"\n\n") {
                let event: Vec<u8> = self.buffer.drain(..end + 2).collect();
                if let Some(data) = data_of(&event) {
                    return Some(Ok(data));
                }
                continue;
            }
            if self.done {
                let event = std::mem::take(&mut self.buffer);
                return data_of(&event).map(Ok);
            }
            match self.bytes.next().await {
                Some(Ok(bytes)) => self
                    .buffer
                    .extend(bytes.iter().copied().filter(|&byte| byte != b'\r')),
                Some(Err(err)) => return Some(Err(err)),
                None => self.done = true,
            }
        }
    }
}

fn data_of(event: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(event);
    let lines: Vec<_> = text
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(|data| data.strip_prefix(' ').unwrap_or(data))
        .collect();
    (!lines.is_empty()).then(|| lines.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sums_usage_field_by_field() {
        let mut total = json!({"prompt_tokens": 10, "completion_tokens": 2, "prompt_tokens_details": {"cached_tokens": 4}});

        add_usage(
            &mut total,
            &json!({"prompt_tokens": 15, "completion_tokens": 3, "total_tokens": 18, "prompt_tokens_details": {"cached_tokens": 8}}),
        );

        assert_eq!(
            total,
            json!({"prompt_tokens": 25, "completion_tokens": 5, "prompt_tokens_details": {"cached_tokens": 12}, "total_tokens": 18})
        );
    }

    #[tokio::test]
    async fn splits_events_across_chunks_and_line_endings() {
        let parts: Vec<Result<Bytes, reqwest::Error>> = vec![
            Ok(Bytes::from_static(b": keep-alive\r\n\r\ndata: {\"a\"")),
            Ok(Bytes::from_static(b":1}\r\n\r\ndata: [DONE]")),
        ];
        let mut events = Events::new(futures_util::stream::iter(parts));

        assert_eq!(events.next().await.unwrap().unwrap(), r#"{"a":1}"#);
        assert_eq!(events.next().await.unwrap().unwrap(), "[DONE]");
        assert!(events.next().await.is_none());
    }
}
