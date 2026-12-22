//! the proxy-owned recall tool offered on archive-backed branches

use serde_json::{Value, json};

use crate::Protocol;
use crate::projection::{Recall, RefId, StoreError};

pub const RECALL_TOOL: &str = "ctx_reap_recall";
pub const MAX_PATTERN_LEN: usize = 256;

// the definition is part of the provider's cached prefix, so its text must not vary
const DESCRIPTION: &str = "Recall lines from a tool output that ctx-reap archived. Pass the ref_id from a [ctx-reap: ...] receipt and a case-sensitive literal string; returns the matching lines with their original line numbers.";

fn parameters() -> Value {
    json!({
        "type": "object",
        "properties": {
            "ref_id": {
                "type": "string",
                "description": "ref_id named in the receipt",
                "pattern": "^[0-9a-f]{32}$"
            },
            "grep_pattern": {
                "type": "string",
                "description": "case-sensitive literal text; lines containing it are returned",
                "minLength": 1,
                "maxLength": MAX_PATTERN_LEN
            }
        },
        "required": ["ref_id", "grep_pattern"],
        "additionalProperties": false
    })
}

/// bounds on one recall call; the pattern limit is fixed by the tool definition
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecallLimits {
    /// bytes of the archived output searched, from its start
    pub max_scan_bytes: usize,
    pub max_lines: usize,
    /// at roughly four bytes per token, like the request estimate
    pub max_result_tokens: usize,
    /// recall rounds answered within one client request
    pub max_rounds: usize,
}

impl Default for RecallLimits {
    fn default() -> Self {
        Self {
            max_scan_bytes: 1 << 20,
            max_lines: 200,
            max_result_tokens: 2_000,
            max_rounds: 4,
        }
    }
}

/// how a recall call was answered, for the proxy's log
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Found,
    Unavailable,
    /// malformed arguments or the round limit; the lookup never ran
    Rejected,
    Failed,
}

/// the tool result text and how it was reached
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Answer {
    pub content: String,
    pub outcome: Outcome,
}

/// room kept for the summary and notes around the matched lines
const NOTES_BYTES: usize = 400;
const CUT: &str = " [line cut]";

/// answers a recall call with tool result text; a bad call or a store failure is
/// reported to the model rather than failing the client's request
pub fn answer(
    arguments: &str,
    round: usize,
    limits: &RecallLimits,
    lookup: impl FnOnce(&RefId) -> Result<Recall, StoreError>,
) -> Answer {
    let rejected = |reason| Answer {
        content: failure(reason),
        outcome: Outcome::Rejected,
    };
    if round > limits.max_rounds {
        return rejected("the recall round limit is reached; continue without recalling");
    }
    let Ok(arguments) = serde_json::from_str::<Value>(arguments) else {
        return rejected("arguments must be a JSON object with ref_id and grep_pattern");
    };
    let (Some(ref_id), Some(pattern)) = (
        arguments["ref_id"].as_str(),
        arguments["grep_pattern"].as_str(),
    ) else {
        return rejected("arguments must be a JSON object with ref_id and grep_pattern");
    };
    let Some(ref_id) = RefId::parse(ref_id) else {
        return rejected("ref_id must be the 32 hex characters named in a receipt");
    };
    if pattern.is_empty() || pattern.chars().count() > MAX_PATTERN_LEN {
        return rejected("grep_pattern must be 1 to 256 characters");
    }
    if pattern.contains(['\n', '\r']) {
        return rejected("grep_pattern matches within one line and cannot contain a line break");
    }
    let (content, outcome) = match lookup(&ref_id) {
        Ok(Recall::Original(content)) => (search(&content, pattern, limits), Outcome::Found),
        Ok(Recall::Unavailable) => (Recall::UNAVAILABLE.to_owned(), Outcome::Unavailable),
        Err(_) => (
            failure("the archive could not be read; repeat the tool call if you need it"),
            Outcome::Failed,
        ),
    };
    Answer { content, outcome }
}

fn failure(reason: &str) -> String {
    format!("[ctx-reap recall error: {reason}]")
}

/// lines of `content` containing `pattern`, case-sensitively and literally, each
/// prefixed with its line number in the original output
pub fn search(content: &str, pattern: &str, limits: &RecallLimits) -> String {
    enum Stop {
        Lines,
        Size,
    }

    let scanned = &content[..content.floor_char_boundary(limits.max_scan_bytes)];
    let budget = (limits.max_result_tokens * 4).saturating_sub(NOTES_BYTES);
    let mut body = String::new();
    let mut shown = 0;
    let mut stop = None;
    for (index, line) in scanned.lines().enumerate() {
        if !line.contains(pattern) {
            continue;
        }
        if shown == limits.max_lines {
            stop = Some(Stop::Lines);
            break;
        }
        let number = format!("{}: ", index + 1);
        let remaining = budget - body.len();
        if number.len() + line.len() + 1 > remaining {
            // a long line is cut rather than dropped, so its match still shows
            let room = remaining.saturating_sub(number.len() + CUT.len() + 1);
            if room > 0 {
                body.push_str(&number);
                body.push_str(&line[..line.floor_char_boundary(room)]);
                body.push_str(CUT);
                body.push('\n');
                shown += 1;
            }
            stop = Some(Stop::Size);
            break;
        }
        body.push_str(&number);
        body.push_str(line);
        body.push('\n');
        shown += 1;
    }

    let mut result = match shown {
        0 => "[ctx-reap recall: no lines contain the pattern]\n".to_owned(),
        1 => "[ctx-reap recall: 1 matching line]\n".to_owned(),
        n => format!("[ctx-reap recall: {n} matching lines]\n"),
    };
    result.push_str(&body);
    match stop {
        Some(Stop::Lines) => result.push_str(&format!(
            "[ctx-reap recall: stopped after {} lines; more lines match, so narrow the pattern]\n",
            limits.max_lines
        )),
        Some(Stop::Size) => result.push_str(
            "[ctx-reap recall: stopped at the result size limit; more output matches, so narrow the pattern]\n",
        ),
        None => {}
    }
    if scanned.len() < content.len() {
        result.push_str(&format!(
            "[ctx-reap recall: searched the first {} of {} bytes; later lines were not searched]\n",
            scanned.len(),
            content.len()
        ));
    }
    result
}

pub fn recall_tool(protocol: Protocol) -> Value {
    match protocol {
        Protocol::ChatCompletions => json!({
            "type": "function",
            "function": {
                "name": RECALL_TOOL,
                "description": DESCRIPTION,
                "parameters": parameters()
            }
        }),
        Protocol::Responses => json!({
            "type": "function",
            "name": RECALL_TOOL,
            "description": DESCRIPTION,
            "parameters": parameters()
        }),
        Protocol::Messages => json!({
            "name": RECALL_TOOL,
            "description": DESCRIPTION,
            "input_schema": parameters()
        }),
    }
}

/// appends the recall definition after the caller's tools and reports whether it did;
/// requests asking for several choices or defining a tool of the same name are left
/// alone, since the proxy could not own every choice or tell the calls apart
pub fn offer_recall(request: &mut Value, protocol: Protocol) -> bool {
    let Some(object) = request.as_object_mut() else {
        return false;
    };
    if object
        .get("n")
        .and_then(Value::as_u64)
        .is_some_and(|n| n > 1)
    {
        return false;
    }
    let tools = object
        .entry("tools")
        .or_insert_with(|| Value::Array(Vec::new()));
    let Some(tools) = tools.as_array_mut() else {
        return false;
    };
    let collides = tools.iter().any(|tool| {
        [&tool["name"], &tool["function"]["name"]]
            .iter()
            .any(|name| name.as_str() == Some(RECALL_TOOL))
    });
    if collides {
        return false;
    }
    tools.push(recall_tool(protocol));
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(request: &Value) -> Vec<&str> {
        request["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| {
                tool["name"]
                    .as_str()
                    .or(tool["function"]["name"].as_str())
                    .unwrap()
            })
            .collect()
    }

    #[test]
    fn appends_after_the_callers_tools_in_each_protocol_shape() {
        let mut chat = json!({
            "model": "m",
            "tools": [{"type": "function", "function": {"name": "shell"}}],
            "n": 1
        });
        let mut responses = json!({
            "tools": [{"type": "custom", "name": "apply_patch"}, {"type": "web_search"}]
        });

        assert!(offer_recall(&mut chat, Protocol::ChatCompletions));
        assert!(offer_recall(&mut responses, Protocol::Responses));

        assert_eq!(names(&chat), ["shell", RECALL_TOOL]);
        assert_eq!(chat["tools"][1], recall_tool(Protocol::ChatCompletions));
        assert_eq!(
            chat["tools"][1]["function"]["parameters"]["required"],
            json!(["ref_id", "grep_pattern"])
        );
        assert_eq!(responses["tools"][2], recall_tool(Protocol::Responses));
        assert_eq!(responses["tools"][2]["name"], RECALL_TOOL);
    }

    #[test]
    fn adds_a_tools_array_when_the_caller_has_none() {
        let mut request = json!({"model": "m", "messages": []});

        assert!(offer_recall(&mut request, Protocol::ChatCompletions));
        assert_eq!(names(&request), [RECALL_TOOL]);
        assert_eq!(
            serde_json::to_string(&request).unwrap()[..30],
            *r#"{"model":"m","messages":[],"to"#
        );
    }

    #[test]
    fn skips_several_choices_name_collisions_and_malformed_tools() {
        let collisions = [
            json!({"tools": [{"type": "function", "function": {"name": RECALL_TOOL}}]}),
            json!({"tools": [{"type": "function", "name": RECALL_TOOL}]}),
            json!({"tools": [{"type": "custom", "name": RECALL_TOOL}]}),
        ];
        for original in collisions.into_iter().chain([
            json!({"n": 2, "tools": []}),
            json!({"n": 3}),
            json!({"tools": {"shell": {}}}),
        ]) {
            let mut request = original.clone();
            assert!(
                !offer_recall(&mut request, Protocol::ChatCompletions),
                "{original}"
            );
            assert_eq!(request, original);
        }
    }
    fn limits() -> RecallLimits {
        RecallLimits::default()
    }

    #[test]
    fn filters_lines_literally_and_case_sensitively_with_line_numbers() {
        let content = "alpha\r\nError: a.b\nerror: lower\nError: axb\n\nlast Error: a.b";

        assert_eq!(
            search(content, "Error: a.b", &limits()),
            "[ctx-reap recall: 2 matching lines]\n2: Error: a.b\n6: last Error: a.b\n"
        );
        assert_eq!(
            search(content, "missing", &limits()),
            "[ctx-reap recall: no lines contain the pattern]\n"
        );
    }

    #[test]
    fn stops_after_the_line_limit() {
        let content = "hit\n".repeat(5);
        let limits = RecallLimits {
            max_lines: 3,
            ..limits()
        };

        let result = search(&content, "hit", &limits);

        assert!(
            result.starts_with("[ctx-reap recall: 3 matching lines]\n1: hit\n2: hit\n3: hit\n")
        );
        assert!(result.contains("stopped after 3 lines"));
    }

    #[test]
    fn searches_only_the_scan_limit_and_says_so() {
        let content = format!("{}\nhit late", "é".repeat(10));
        let limits = RecallLimits {
            max_scan_bytes: 7,
            ..limits()
        };

        let result = search(&content, "hit", &limits);

        assert!(result.starts_with("[ctx-reap recall: no lines contain the pattern]\n"));
        assert!(result.contains(&format!("searched the first 6 of {} bytes", content.len())));
    }

    #[test]
    fn keeps_the_result_within_the_token_limit() {
        let limits = RecallLimits {
            max_result_tokens: 200,
            ..limits()
        };
        let many = format!("{}\n", "hit ".repeat(20)).repeat(100);
        let huge = format!("{}hit{}", "é".repeat(5_000), "x".repeat(5_000));

        for content in [many, huge] {
            let result = search(&content, "hit", &limits);
            assert!(result.len() <= 800, "{}", result.len());
            assert!(result.contains("stopped at the result size limit"));
            assert!(result.lines().nth(1).unwrap().starts_with("1: "));
        }
        assert!(search(&"é".repeat(5_000), "é", &limits).contains(CUT));
    }

    #[test]
    fn answers_bad_calls_with_bounded_errors_and_skips_the_lookup() {
        let ref_id = "ab".repeat(16);
        let long = "x".repeat(MAX_PATTERN_LEN + 1);
        let calls = [
            "not json".to_owned(),
            json!({"ref_id": ref_id}).to_string(),
            json!({"ref_id": "zz", "grep_pattern": "x"}).to_string(),
            json!({"ref_id": ref_id, "grep_pattern": ""}).to_string(),
            json!({"ref_id": ref_id, "grep_pattern": long}).to_string(),
            json!({"ref_id": ref_id, "grep_pattern": "a\nb"}).to_string(),
        ];

        for call in &calls {
            let Answer {
                content: result,
                outcome,
            } = answer(call, 1, &limits(), |_| panic!("looked up {call}"));
            assert_eq!(outcome, Outcome::Rejected);
            assert!(result.starts_with("[ctx-reap recall error: "), "{result}");
            assert!(result.len() < 120 && !result.contains(&long));
        }
        let ok = json!({"ref_id": ref_id, "grep_pattern": "é".repeat(MAX_PATTERN_LEN)}).to_string();
        let exhausted = answer(&ok, 5, &limits(), |_| panic!("looked up"));
        assert_eq!(exhausted.outcome, Outcome::Rejected);
        assert!(exhausted.content.contains("round limit"));
    }

    #[test]
    fn answers_found_unavailable_and_failed_lookups() {
        let ref_id = RefId([7; 16]);
        let call = json!({"ref_id": ref_id.to_string(), "grep_pattern": "b"}).to_string();

        let found = answer(&call, 4, &limits(), |id| {
            assert_eq!(*id, ref_id);
            Ok(Recall::Original("a\nb".into()))
        });
        assert_eq!(found.content, "[ctx-reap recall: 1 matching line]\n2: b\n");
        assert_eq!(found.outcome, Outcome::Found);
        assert_eq!(
            answer(&call, 1, &limits(), |_| Ok(Recall::Unavailable)),
            Answer {
                content: Recall::UNAVAILABLE.to_owned(),
                outcome: Outcome::Unavailable
            }
        );
        let failed = answer(&call, 1, &limits(), |_| Err(StoreError::InvalidArchive));
        assert_eq!(failed.outcome, Outcome::Failed);
        assert!(
            failed
                .content
                .starts_with("[ctx-reap recall error: the archive could not be read")
        );
    }
}
