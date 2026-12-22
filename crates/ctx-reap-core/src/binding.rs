use serde::Deserialize;
use serde_json::{Value, json};

use crate::{Policy, Protocol, compact_chat_messages, compact_messages, compact_responses_input};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    protocol: Protocol,
    items: Vec<Value>,
    min_output_bytes: usize,
    retain_recent_exchanges: usize,
}

/// Compacts a JSON request with a protocol, history items, and policy limits.
///
/// Returns JSON with the compacted `items`, `receipts`, and `omitted_bytes`.
pub fn compact_json(request_json: &str) -> serde_json::Result<String> {
    let mut request: Request = serde_json::from_str(request_json)?;
    let policy = Policy {
        min_output_bytes: request.min_output_bytes,
        retain_recent_exchanges: request.retain_recent_exchanges,
    };
    let result = match request.protocol {
        Protocol::ChatCompletions => compact_chat_messages(&mut request.items, policy),
        Protocol::Responses => compact_responses_input(&mut request.items, policy),
        Protocol::Messages => compact_messages(&mut request.items, policy),
    };

    serde_json::to_string(&json!({
        "items": request.items,
        "receipts": result.receipts,
        "omitted_bytes": result.omitted_bytes,
    }))
}
