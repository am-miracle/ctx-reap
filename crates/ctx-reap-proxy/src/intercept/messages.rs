//! recall rounds in Anthropic Messages responses, whose calls are `tool_use` blocks
//! and whose streams are typed events

use std::collections::BTreeMap;
use std::io;

use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use ctx_reap_core::recall::RECALL_TOOL;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use super::{ClientGone, Events, Rounds, Session, reply};
use crate::error;

fn is_recall(block: &Value) -> bool {
    block["type"] == "tool_use" && block["name"] == RECALL_TOOL
}

fn is_caller_call(block: &Value) -> bool {
    block["type"] == "tool_use" && block["name"] != RECALL_TOOL
}

/// the user message answering `calls`, which is where Messages carries tool results
async fn results(session: &Session, calls: &[Value], round: usize) -> Value {
    let calls = calls
        .iter()
        .map(|call| (call["id"].clone(), call["input"].to_string()))
        .collect();
    let content: Vec<_> = session
        .answer_calls(calls, round)
        .await
        .into_iter()
        .map(|(id, content)| json!({"type": "tool_result", "tool_use_id": id, "content": content}))
        .collect();
    json!({"role": "user", "content": content})
}

/// one upstream response's blocks, with its recall calls answered
struct Round {
    message: Value,
    /// the user message of recall results, if the round called recall
    answered: Option<Value>,
    /// the round also called the caller's tools, so the client must see it
    caller: bool,
}

impl Round {
    /// a round cut off by `max_tokens` may hold a recall call with partial input, so
    /// only a round that stopped for its tool calls is answered
    async fn answer(
        session: &Session,
        rounds: &Rounds,
        mut content: Vec<Value>,
        stop_reason: &Value,
    ) -> Self {
        let recall: Vec<_> = content.iter().filter(|b| is_recall(b)).cloned().collect();
        let answered = if recall.is_empty() {
            None
        } else if *stop_reason == "tool_use" {
            Some(results(session, &recall, rounds.round + 1).await)
        } else {
            // a replayed turn must not hold a call without its result
            content.retain(|block| !is_recall(block));
            None
        };
        Self {
            caller: content.iter().any(is_caller_call),
            message: json!({"role": "assistant", "content": content}),
            answered,
        }
    }

    /// when the round called only recall and rounds remain, enters the next round
    /// and returns the messages and round number to continue with
    fn continuation(
        &self,
        session: &Session,
        rounds: &mut Rounds,
    ) -> Option<(Value, Value, usize)> {
        let answered = self
            .answered
            .as_ref()
            .filter(|_| !self.caller && rounds.round < session.epochs.limits.max_rounds)?;
        rounds.round += 1;
        rounds.internal.push(self.message.clone());
        rounds.internal.push(answered.clone());
        Some((self.message.clone(), answered.clone(), rounds.round))
    }

    /// a round whose only calls were recall's ends the turn for the client
    fn adjust_stop_reason(&self, reason: &mut Value) {
        if self.answered.is_some() && !self.caller && *reason == "tool_use" {
            *reason = json!("end_turn");
        }
    }

    async fn finish(self, session: &Session, rounds: &Rounds, delivered: Value) {
        if let Some(turn) = rounds.turn(self.message, self.answered.into_iter().collect()) {
            session.record(delivered, turn).await;
        }
    }
}

pub(super) async fn complete(
    mut session: Session,
    first: reqwest::Response,
    headers: HeaderMap,
) -> Response {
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
        let Some(content) = body["content"].as_array().cloned() else {
            if rounds.round == 0 {
                return reply(status, headers, bytes);
            }
            return reply(status, headers, body.to_string());
        };
        if let Some(usage) = &rounds.usage {
            body["usage"] = usage.clone();
        }

        let kept: Vec<_> = content.iter().filter(|b| !is_recall(b)).cloned().collect();
        let round = Round::answer(&session, &rounds, content, &body["stop_reason"]).await;
        if let Some((message, answered, next)) = round.continuation(&session, &mut rounds) {
            match session
                .continue_after(message, std::slice::from_ref(&answered), next)
                .await
            {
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

        round.adjust_stop_reason(&mut body["stop_reason"]);
        body["content"] = json!(kept);
        let delivered = json!({"role": "assistant", "content": kept});
        round.finish(&session, &rounds, delivered).await;
        return reply(status, headers, body.to_string());
    }
}

struct Relay {
    tx: mpsc::Sender<Result<Bytes, io::Error>>,
    rounds: Rounds,
    /// the next content block index the client sees, contiguous across rounds
    next_index: usize,
    /// the blocks forwarded across all rounds, which the client joins into one message
    delivered: Vec<Value>,
}

impl Relay {
    async fn send(&self, event: &Value) -> Result<(), ClientGone> {
        let kind = event["type"].as_str().unwrap_or("message");
        self.tx
            .send(Ok(Bytes::from(format!("event: {kind}\ndata: {event}\n\n"))))
            .await
            .map_err(|_| ClientGone)
    }

    async fn unless_gone<T>(&self, work: impl Future<Output = T>) -> Result<T, ClientGone> {
        tokio::select! {
            biased;
            () = self.tx.closed() => Err(ClientGone),
            value = work => Ok(value),
        }
    }

    async fn fail(&self, message: &str) {
        let _ = self
            .send(&json!({"type": "error", "error": {"type": "api_error", "message": message}}))
            .await;
    }
}

/// one content block of a round, rebuilt from its start event and deltas
struct Block {
    block: Value,
    partial_json: String,
    /// the index the client sees, or `None` for a recall call the client never sees
    client_index: Option<usize>,
}

fn append(field: &mut Value, text: &str) {
    match field {
        Value::String(existing) => existing.push_str(text),
        _ => *field = json!(text),
    }
}

impl Block {
    fn apply(&mut self, delta: &Value) {
        let text = |field: &str| delta[field].as_str().unwrap_or_default();
        match delta["type"].as_str() {
            Some("text_delta") => append(&mut self.block["text"], text("text")),
            Some("thinking_delta") => append(&mut self.block["thinking"], text("thinking")),
            Some("signature_delta") => append(&mut self.block["signature"], text("signature")),
            Some("input_json_delta") => self.partial_json.push_str(text("partial_json")),
            Some("citations_delta") => match &mut self.block["citations"] {
                Value::Array(citations) => citations.push(delta["citation"].clone()),
                citations => *citations = json!([delta["citation"]]),
            },
            _ => {}
        }
    }

    fn finish(&mut self) {
        if !self.partial_json.is_empty()
            && let Ok(input) = serde_json::from_str::<Value>(&self.partial_json)
        {
            self.block["input"] = input;
        }
    }
}

pub(super) fn stream(session: Session, first: reqwest::Response, headers: HeaderMap) -> Response {
    let (tx, mut rx) = mpsc::channel(16);
    tokio::spawn(async move {
        let relay = Relay {
            tx,
            rounds: Rounds::default(),
            next_index: 0,
            delivered: Vec::new(),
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
        let mut blocks: BTreeMap<u64, Block> = BTreeMap::new();
        let mut usage = Value::Null;
        let mut stop = None;
        let mut stopped = false;

        while let Some(event) = relay.unless_gone(events.next()).await? {
            let data = match event {
                Ok(data) => data,
                Err(err) => {
                    let _ = relay.tx.send(Err(io::Error::other(err))).await;
                    return Ok(());
                }
            };
            let Ok(mut event) = serde_json::from_str::<Value>(&data) else {
                continue;
            };
            let index = event["index"].as_u64().unwrap_or(0);
            match event["type"].as_str() {
                Some("message_start") => {
                    usage = event["message"]["usage"].take();
                    if relay.rounds.round == 0 {
                        relay.rounds.first_id = event["message"]["id"].as_str().map(str::to_owned);
                        event["message"]["usage"] = usage.clone();
                        relay.send(&event).await?;
                    }
                }
                Some("content_block_start") => {
                    let block = event["content_block"].clone();
                    let client_index = (!is_recall(&block)).then(|| {
                        relay.next_index += 1;
                        relay.next_index - 1
                    });
                    blocks.insert(
                        index,
                        Block {
                            block,
                            partial_json: String::new(),
                            client_index,
                        },
                    );
                    if let Some(client_index) = client_index {
                        event["index"] = json!(client_index);
                        relay.send(&event).await?;
                    }
                }
                Some(kind @ ("content_block_delta" | "content_block_stop")) => {
                    let Some(block) = blocks.get_mut(&index) else {
                        continue;
                    };
                    if kind == "content_block_delta" {
                        block.apply(&event["delta"]);
                    } else {
                        block.finish();
                    }
                    if let Some(client_index) = block.client_index {
                        event["index"] = json!(client_index);
                        relay.send(&event).await?;
                    }
                }
                Some("message_delta") => {
                    stop = Some(event["delta"].take());
                    // the delta's counts are cumulative for the round, so they replace the start's
                    if let (Value::Object(round), Value::Object(delta)) =
                        (&mut usage, event["usage"].take())
                    {
                        round.extend(delta);
                    }
                }
                Some("message_stop") => {
                    stopped = true;
                    break;
                }
                Some("error") => {
                    relay.send(&event).await?;
                    return Ok(());
                }
                _ => relay.send(&event).await?,
            }
        }

        relay.rounds.observe_usage(&session, &usage);
        let content: Vec<Value> = blocks.values().map(|b| b.block.clone()).collect();
        relay.delivered.extend(
            blocks
                .values()
                .filter(|b| b.client_index.is_some())
                .map(|b| b.block.clone()),
        );
        let stop_reason = stop
            .as_ref()
            .map_or(&Value::Null, |delta| &delta["stop_reason"]);
        let round = Round::answer(&session, &relay.rounds, content, stop_reason).await;
        // a stream cut off before message_stop is relayed as it is, not continued
        let continuation = stopped
            .then(|| round.continuation(&session, &mut relay.rounds))
            .flatten();
        if let Some((message, answered, next)) = continuation {
            match relay
                .unless_gone(session.continue_after(message, std::slice::from_ref(&answered), next))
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

        let stop = stop.map(|mut delta| {
            round.adjust_stop_reason(&mut delta["stop_reason"]);
            delta
        });
        // recorded before the client sees the end, so its next request finds the turn
        let delivered = json!({"role": "assistant", "content": relay.delivered});
        round.finish(&session, &relay.rounds, delivered).await;
        if let Some(delta) = stop {
            let mut event = json!({"type": "message_delta", "delta": delta});
            if let Some(usage) = relay.rounds.usage.clone() {
                event["usage"] = usage;
            }
            relay.send(&event).await?;
        }
        if stopped {
            relay.send(&json!({"type": "message_stop"})).await?;
        }
        return Ok(());
    }
}
