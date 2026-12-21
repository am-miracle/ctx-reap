//! compacts tool results in chat and responses histories

mod binding;
pub mod outline;
pub mod projection;
pub mod recall;

pub use binding::compact_json;

use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};

const RECEIPT_PREFIX: &str = "[ctx-reap: ";

#[derive(Clone, Copy, Debug)]
pub struct Policy {
    pub min_output_bytes: usize,
    /// how many recent closed exchanges to keep in full
    pub retain_recent_exchanges: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Compaction {
    pub receipts: usize,
    pub omitted_bytes: usize,
}

enum Item<'a> {
    Calls(Vec<&'a str>),
    Output(&'a str),
    Answer,
    Boundary,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    ChatCompletions,
    Responses,
}

impl Protocol {
    /// request field holding the history
    pub fn items_field(self) -> &'static str {
        match self {
            Self::ChatCompletions => "messages",
            Self::Responses => "input",
        }
    }

    fn output_field(self) -> &'static str {
        match self {
            Self::ChatCompletions => "content",
            Self::Responses => "output",
        }
    }

    fn classify(self, item: &Value) -> Item<'_> {
        match self {
            Self::ChatCompletions => classify_chat(item),
            Self::Responses => classify_responses(item),
        }
    }
}

/// compacts tool results in a Chat Completions `messages` array
pub fn compact_chat_messages(messages: &mut [Value], policy: Policy) -> Compaction {
    compact(messages, policy, Protocol::ChatCompletions)
}

/// compacts tool results in a Responses API `input` array
/// reasoning and hosted tool items do not open or close an exchange
pub fn compact_responses_input(items: &mut [Value], policy: Policy) -> Compaction {
    compact(items, policy, Protocol::Responses)
}

fn classify_chat(message: &Value) -> Item<'_> {
    match message["role"].as_str() {
        Some("assistant") => {
            let calls = message["tool_calls"].as_array();
            if let Some(calls) = calls.filter(|calls| !calls.is_empty()) {
                Item::Calls(
                    calls
                        .iter()
                        .filter_map(|call| call["id"].as_str())
                        .collect(),
                )
            } else if (message["tool_calls"].is_null() || calls.is_some())
                && message["function_call"].is_null()
                && message["content"]
                    .as_str()
                    .is_some_and(|text| !text.trim().is_empty())
            {
                Item::Answer
            } else {
                Item::Other
            }
        }
        Some("tool") => message["tool_call_id"]
            .as_str()
            .map_or(Item::Other, Item::Output),
        _ => Item::Boundary,
    }
}

/// the arguments of the call whose output is `items[position]`
fn call_arguments(items: &[Value], protocol: Protocol, position: usize) -> Option<&str> {
    let Item::Output(id) = protocol.classify(items.get(position)?) else {
        return None;
    };
    items[..position]
        .iter()
        .rev()
        .find_map(|item| match protocol {
            Protocol::ChatCompletions => item["tool_calls"]
                .as_array()?
                .iter()
                .find(|call| call["id"] == id)
                .and_then(|call| call["function"]["arguments"].as_str()),
            Protocol::Responses => {
                if item["call_id"] != id {
                    return None;
                }
                match item["type"].as_str()? {
                    "function_call" => item["arguments"].as_str(),
                    "custom_tool_call" => item["input"].as_str(),
                    _ => None,
                }
            }
        })
}

fn classify_responses(item: &Value) -> Item<'_> {
    match item["type"]
        .as_str()
        .or(item["role"].as_str().map(|_| "message"))
    {
        Some("function_call" | "custom_tool_call") => item["call_id"]
            .as_str()
            .map_or(Item::Other, |id| Item::Calls(vec![id])),
        Some("function_call_output" | "custom_tool_call_output") => {
            item["call_id"].as_str().map_or(Item::Other, Item::Output)
        }
        Some("message") if item["role"] == "assistant" => {
            if has_response_text(&item["content"]) {
                Item::Answer
            } else {
                Item::Other
            }
        }
        Some("message") => Item::Boundary,
        _ => Item::Other,
    }
}

fn has_response_text(content: &Value) -> bool {
    let non_empty = |text: &Value| text.as_str().is_some_and(|text| !text.trim().is_empty());
    non_empty(content)
        || content.as_array().is_some_and(|parts| {
            parts.iter().any(|part| {
                matches!(part["type"].as_str(), Some("output_text" | "text"))
                    && non_empty(&part["text"])
            })
        })
}

struct Exchange {
    /// the first item that declared a call
    start: usize,
    outputs: Vec<usize>,
}

/// closed exchanges, oldest first, with their output positions sorted
fn closed_exchanges(items: &[Value], protocol: Protocol) -> Vec<Exchange> {
    let mut start = None;
    let mut declared = HashSet::new();
    let mut outputs = HashMap::new();
    let mut completed = Vec::new();

    for (index, item) in items.iter().enumerate() {
        match protocol.classify(item) {
            Item::Calls(ids) => {
                start.get_or_insert(index);
                declared.extend(ids);
            }
            Item::Output(id) => {
                if declared.contains(id) {
                    outputs.entry(id).or_insert(index);
                }
            }
            Item::Answer => {
                if let Some(start) = start
                    && !declared.is_empty()
                    && declared.len() == outputs.len()
                {
                    let mut positions: Vec<_> = outputs.values().copied().collect();
                    positions.sort_unstable();
                    completed.push(Exchange {
                        start,
                        outputs: positions,
                    });
                }
                start = None;
                declared.clear();
                outputs.clear();
            }
            Item::Boundary => {
                start = None;
                declared.clear();
                outputs.clear();
            }
            Item::Other => {}
        }
    }
    completed
}

/// the item's tool output, if it is large enough to replace with a receipt
fn compactable_output(item: &Value, protocol: Protocol, policy: Policy) -> Option<&str> {
    let text = item[protocol.output_field()].as_str()?;
    (text.len() >= policy.min_output_bytes && !text.starts_with(RECEIPT_PREFIX)).then_some(text)
}

/// the item with an output of `output_bytes` replaced by `receipt`, and the bytes that saves
fn with_receipt(
    item: &Value,
    protocol: Protocol,
    output_bytes: usize,
    receipt: String,
) -> Option<(Value, usize)> {
    let omitted = output_bytes.checked_sub(receipt.len()).filter(|&n| n > 0)?;
    let mut compacted = item.clone();
    compacted[protocol.output_field()] = json!(receipt);
    Some((compacted, omitted))
}

fn compact(items: &mut [Value], policy: Policy, protocol: Protocol) -> Compaction {
    let completed = closed_exchanges(items, protocol);
    let eligible = completed
        .len()
        .saturating_sub(policy.retain_recent_exchanges);
    let mut compaction = Compaction::default();
    for exchange in &completed[..eligible] {
        for &index in &exchange.outputs {
            let Some(output) = compactable_output(&items[index], protocol, policy) else {
                continue;
            };
            let replaced = with_receipt(
                &items[index],
                protocol,
                output.len(),
                receipt(output.len(), None, false),
            );
            if let Some((compacted, omitted)) = replaced {
                compaction.receipts += 1;
                compaction.omitted_bytes += omitted;
                items[index] = compacted;
            }
        }
    }
    compaction
}

fn outline_receipt(
    source: &str,
    path: &str,
    language: outline::SourceLanguage,
    outline: &outline::Outline,
    ref_id: &projection::RefId,
    recall: bool,
) -> String {
    let recover = if recall {
        format!(
            "To read a body, call {} with this ref_id and a literal string from it, or repeat the tool call.",
            recall::RECALL_TOOL
        )
    } else {
        "Repeat the tool call if you need a body.".to_owned()
    };
    format!(
        "{RECEIPT_PREFIX}abbreviated {} source of {path}, {} lines and {} bytes. Function bodies are elided and marked with their original line numbers; ref_id {ref_id} holds the exact source. {recover}]\n{}",
        language.name(),
        source.lines().count(),
        source.len(),
        outline.text
    )
}

fn summary_receipt(
    output: &str,
    summary: &ctx_reap_summarizer::Summary,
    ref_id: &projection::RefId,
    recall: bool,
) -> String {
    let recover = if recall {
        format!(
            "To read other lines, call {} with this ref_id and a literal string they contain, or repeat the tool call.",
            recall::RECALL_TOOL
        )
    } else {
        "Repeat the tool call if you need the rest.".to_owned()
    };
    format!(
        "{RECEIPT_PREFIX}partial excerpt of completed tool output: {} of {} lines, quoted exactly after their original line numbers; lines starting with … mark what is left out. ref_id {ref_id} holds all {} bytes. {recover}]\n{}",
        summary.kept_lines,
        summary.total_lines,
        output.len(),
        summary.text
    )
}

/// `recall` names the recall tool in an archived receipt, so the model recovers lines
/// without re-running a tool that may be slow or have side effects
fn receipt(omitted_bytes: usize, archived: Option<&projection::RefId>, recall: bool) -> String {
    match archived {
        Some(ref_id) if recall => format!(
            "{RECEIPT_PREFIX}{omitted_bytes} bytes of completed tool output archived as ref_id {ref_id}. To read lines from it, call {} with this ref_id and a literal string they contain, or repeat the tool call.]",
            recall::RECALL_TOOL
        ),
        Some(ref_id) => format!(
            "{RECEIPT_PREFIX}{omitted_bytes} bytes of completed tool output archived as ref_id {ref_id}. Repeat the tool call if you need it.]"
        ),
        None => format!(
            "{RECEIPT_PREFIX}{omitted_bytes} bytes of completed tool output omitted. Repeat the tool call if you need it.]"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(retain_recent_exchanges: usize) -> Policy {
        Policy {
            min_output_bytes: 100,
            retain_recent_exchanges,
        }
    }

    fn exchange(id: &str, output: &str, answer: &str) -> [Value; 4] {
        [
            json!({"role": "user", "content": "Request"}),
            json!({"role": "assistant", "tool_calls": [{"id": id}]}),
            json!({"role": "tool", "tool_call_id": id, "content": output}),
            json!({"role": "assistant", "content": answer}),
        ]
    }

    fn receipts(messages: &mut [Value], policy: Policy) -> usize {
        compact_chat_messages(messages, policy).receipts
    }

    #[test]
    fn compacts_closed_exchange_and_preserves_pending_tool_output() {
        let output = "tool result ".repeat(100);
        let mut messages = exchange("call_1", &output, "First answer").to_vec();
        messages.extend([
            json!({"role": "user", "content": "Follow-up"}),
            json!({"role": "assistant", "tool_calls": [{"id": "call_2"}]}),
            json!({"role": "tool", "tool_call_id": "call_2", "content": output}),
        ]);
        let pending = messages[6].clone();

        assert_eq!(
            compact_chat_messages(&mut messages, policy(0)),
            Compaction {
                receipts: 1,
                omitted_bytes: output.len() - receipt(output.len(), None, false).len(),
            }
        );
        assert_eq!(messages[2]["tool_call_id"], "call_1");
        assert_eq!(messages[2]["content"], receipt(output.len(), None, false));
        assert_eq!(messages[6], pending);
        assert_eq!(receipts(&mut messages, policy(0)), 0);
    }

    #[test]
    fn retains_the_most_recent_closed_exchanges() {
        let output = "tool result ".repeat(100);
        let mut messages = exchange("call_1", &output, "First answer").to_vec();
        messages.extend(exchange("call_2", &output, "Second answer"));
        messages.extend(exchange("call_3", &output, "Third answer"));

        assert_eq!(receipts(&mut messages, policy(2)), 1);
        assert_eq!(messages[2]["content"], receipt(output.len(), None, false));
        assert_eq!(messages[6]["content"], output);
        assert_eq!(messages[10]["content"], output);
    }

    #[test]
    fn retained_window_ignores_exchanges_without_tools() {
        let output = "tool result ".repeat(100);
        let mut messages = exchange("call_1", &output, "First answer").to_vec();
        messages.extend([
            json!({"role": "user", "content": "Thanks"}),
            json!({"role": "assistant", "content": "You're welcome"}),
        ]);

        assert_eq!(receipts(&mut messages, policy(1)), 0);
        assert_eq!(messages[2]["content"], output);
    }

    #[test]
    fn does_not_compact_receipts_again() {
        let output = "tool result ".repeat(100);
        let mut messages = exchange("call_1", &output, "Answer").to_vec();
        let tiny = Policy {
            min_output_bytes: 1,
            retain_recent_exchanges: 0,
        };

        assert_eq!(receipts(&mut messages, tiny), 1);
        assert_eq!(receipts(&mut messages, tiny), 0);
        assert_eq!(messages[2]["content"], receipt(output.len(), None, false));
    }

    #[test]
    fn preserves_results_when_a_parallel_call_is_missing() {
        let mut messages = vec![
            json!({"role": "assistant", "tool_calls": [{"id": "a"}, {"id": "b"}]}),
            json!({"role": "tool", "tool_call_id": "a", "content": "result".repeat(100)}),
            json!({"role": "assistant", "content": "Incomplete exchange"}),
        ];
        let original = messages.clone();

        assert_eq!(receipts(&mut messages, policy(0)), 0);
        assert_eq!(messages, original);
    }

    #[test]
    fn compacts_closed_responses_exchange() {
        let output = "file contents ".repeat(100);
        let mut items = vec![
            json!({"role": "user", "content": "Read the file"}),
            json!({"type": "reasoning", "id": "rs_1", "summary": []}),
            json!({"type": "function_call", "call_id": "call_1", "name": "shell", "arguments": "{}"}),
            json!({"type": "custom_tool_call", "call_id": "call_2", "name": "apply_patch", "input": ""}),
            json!({"type": "function_call_output", "call_id": "call_1", "output": output}),
            json!({"type": "custom_tool_call_output", "call_id": "call_2", "output": output}),
            json!({"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Done"}]}),
            json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Next"}]}),
            json!({"type": "function_call", "call_id": "call_3", "name": "shell", "arguments": "{}"}),
            json!({"type": "function_call_output", "call_id": "call_3", "output": output}),
        ];

        assert_eq!(compact_responses_input(&mut items, policy(0)).receipts, 2);
        assert_eq!(items[4]["output"], receipt(output.len(), None, false));
        assert_eq!(items[5]["output"], receipt(output.len(), None, false));
        assert_eq!(items[5]["call_id"], "call_2");
        assert_eq!(items[9]["output"], output);
    }

    #[test]
    fn responses_user_message_interrupts_exchange() {
        let output = "file contents ".repeat(100);
        let mut items = vec![
            json!({"type": "function_call", "call_id": "call_1", "name": "shell", "arguments": "{}"}),
            json!({"type": "function_call_output", "call_id": "call_1", "output": output}),
            json!({"role": "user", "content": "Stop"}),
            json!({"role": "assistant", "content": "Stopped"}),
        ];
        let original = items.clone();

        assert_eq!(compact_responses_input(&mut items, policy(0)).receipts, 0);
        assert_eq!(items, original);
    }
}
