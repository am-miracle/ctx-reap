//! restores archived source that a new user message names, so recovering it does
//! not depend on the model calling a tool

use serde_json::{Value, json};

use super::RefId;
use crate::outline::{OutlineLimits, SourceLanguage, outline};
use crate::{Protocol, RECEIPT_PREFIX};

pub struct Named<'a> {
    pub path: &'a str,
    pub language: SourceLanguage,
    pub ref_id: &'a RefId,
    pub source: &'a str,
}

/// the user message's text, if `item` is one
pub fn user_text(item: &Value, protocol: Protocol) -> Option<String> {
    let is_message = match protocol {
        Protocol::ChatCompletions => true,
        Protocol::Responses => item["type"].as_str().is_none_or(|kind| kind == "message"),
        // a message that returns tool results is part of the agent's turn, even with
        // text the client appended after them
        Protocol::Messages => item["content"][0]["type"] != "tool_result",
    };
    if !is_message || item["role"] != "user" {
        return None;
    }
    match &item["content"] {
        Value::String(text) => Some(text.clone()),
        Value::Array(parts) => Some(
            parts
                .iter()
                .filter_map(|part| part["text"].as_str())
                .collect::<Vec<_>>()
                .join("\n"),
        ),
        _ => None,
    }
}

/// the user message with `text` appended after its own content
pub fn append_text(item: &Value, protocol: Protocol, text: &str) -> Option<Value> {
    let mut message = item.clone();
    // a block of its own keeps the user's words apart from what ctx-reap added
    if protocol == Protocol::Messages
        && let Some(content) = item["content"].as_str()
    {
        message["content"] = json!([
            {"type": "text", "text": content},
            {"type": "text", "text": text},
        ]);
        return Some(message);
    }
    match &mut message["content"] {
        Value::String(content) => {
            content.push_str("\n\n");
            content.push_str(text);
        }
        Value::Array(parts) => {
            let kind = match protocol {
                Protocol::ChatCompletions | Protocol::Messages => "text",
                Protocol::Responses => "input_text",
            };
            parts.push(json!({"type": kind, "text": text}));
        }
        _ => return None,
    }
    Some(message)
}

/// the restored source to append to `message`, at most `budget` bytes: each named
/// file whole if it fits, otherwise the functions the message names
pub fn restoration(
    message: &str,
    named: &[Named],
    limits: &OutlineLimits,
    budget: usize,
) -> Option<(String, usize)> {
    let identifiers = identifiers(message);
    let mut blocks = Vec::new();
    let mut remaining = budget;
    let mut restored = 0;
    let mut push = |block: String, remaining: &mut usize| {
        if block.len() > *remaining {
            return false;
        }
        *remaining -= block.len();
        blocks.push(block);
        true
    };
    for file in named {
        let whole = format!("{}\n{}", whole_header(file.path, file.ref_id), file.source);
        if push(whole, &mut remaining) {
            restored += 1;
            continue;
        }
        let mut any = false;
        for (first, last) in sections(file.source, file.language, limits, &identifiers) {
            let lines: Vec<_> = file
                .source
                .lines()
                .skip(first - 1)
                .take(last - first + 1)
                .collect();
            let block = format!(
                "{RECEIPT_PREFIX}lines {first}-{last} of {}, restored from ref_id {} because this message names them]\n{}",
                file.path,
                file.ref_id,
                lines.join("\n")
            );
            any |= push(block, &mut remaining);
        }
        restored += usize::from(any);
    }
    (restored > 0).then(|| (blocks.join("\n\n"), restored))
}

/// the line that opens a whole restored file, by which later messages see it is there
pub fn whole_header(path: &str, ref_id: &RefId) -> String {
    format!(
        "{RECEIPT_PREFIX}exact source of {path}, restored from ref_id {ref_id} because this message names it]"
    )
}

/// names in backticks, and words that read as code because they contain an
/// underscore, a digit or an inner capital
fn identifiers(message: &str) -> Vec<&str> {
    let quoted: Vec<_> = message.split('`').skip(1).step_by(2).collect();
    let mut found = Vec::new();
    for word in message.split(|c: char| !is_identifier_char(c)) {
        let code_like = word.contains('_')
            || word.chars().any(|c| c.is_ascii_digit())
            || word.chars().skip(1).any(char::is_uppercase);
        let in_quotes = quoted.iter().any(|span| contains_word(span, word));
        if word.len() >= 3
            && word.starts_with(|c: char| !c.is_ascii_digit())
            && (code_like || in_quotes)
            && !found.contains(&word)
        {
            found.push(word);
        }
    }
    found
}

fn is_identifier_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

fn contains_word(text: &str, word: &str) -> bool {
    text.match_indices(word).any(|(start, _)| {
        let before = text[..start].chars().next_back();
        let after = text[start + word.len()..].chars().next();
        !before.is_some_and(is_identifier_char) && !after.is_some_and(is_identifier_char)
    })
}

/// inclusive 1-based line ranges, each from the last line of a function's declaration
/// that names an identifier through the end of its elided body
fn sections(
    source: &str,
    language: SourceLanguage,
    limits: &OutlineLimits,
    identifiers: &[&str],
) -> Vec<(usize, usize)> {
    if identifiers.is_empty() {
        return Vec::new();
    }
    let limits = OutlineLimits {
        max_ratio: f64::INFINITY,
        ..*limits
    };
    let Some(parsed) = outline(source, language, &limits) else {
        return Vec::new();
    };
    let lines: Vec<_> = source.lines().collect();
    parsed
        .elided
        .iter()
        .filter_map(|elided| {
            let (first, last) = elided.declaration;
            let named = (first..=last.min(lines.len())).rev().find(|&line| {
                identifiers
                    .iter()
                    .any(|identifier| contains_word(lines[line - 1], identifier))
            })?;
            Some((named, elided.body.1))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const SOURCE: &str = "import os\n\ndef load_journal(key: str, limit: int = 4) -> int:\n    spread = 9896\n    return spread\n\ndef seal_lease(key: str) -> int:\n    total = 1234\n    return total\n";

    fn named(source: &str) -> Named<'_> {
        static REF_ID: RefId = RefId([7; 16]);
        Named {
            path: "inventory/helpers.py",
            language: SourceLanguage::Python,
            ref_id: &REF_ID,
            source,
        }
    }

    #[test]
    fn restores_a_named_file_whole_when_it_fits() {
        let (text, restored) = restoration(
            "What does `load_journal` assign?",
            &[named(SOURCE)],
            &OutlineLimits::default(),
            1_000,
        )
        .unwrap();

        assert_eq!(restored, 1);
        assert!(text.starts_with(
            "[ctx-reap: exact source of inventory/helpers.py, restored from ref_id 0707"
        ));
        assert!(text.ends_with(SOURCE));
    }

    #[test]
    fn restores_only_the_named_functions_when_the_file_does_not_fit() {
        let (text, restored) = restoration(
            "In inventory/helpers.py, what value does the function `load_journal` assign to `spread`?",
            &[named(SOURCE)],
            &OutlineLimits::default(),
            250,
        )
        .unwrap();

        assert_eq!(restored, 1);
        assert_eq!(
            text,
            "[ctx-reap: lines 3-5 of inventory/helpers.py, restored from ref_id 07070707070707070707070707070707 because this message names them]\ndef load_journal(key: str, limit: int = 4) -> int:\n    spread = 9896\n    return spread"
        );
    }

    #[test]
    fn matches_brace_declarations_and_ignores_comments_between_functions() {
        let rust = "// see load_journal below\nfn seal_lease() {\n    let total = 1234;\n    total;\n}\n\nfn load_journal() {\n    let spread = 9896;\n    spread;\n}\n";
        let typescript = "const loadJournal =\n  async (key: string) => {\n    const spread = 9896;\n    return spread;\n  };\n";
        let limits = OutlineLimits::default();

        assert_eq!(
            sections(rust, SourceLanguage::Rust, &limits, &["load_journal"]),
            [(7, 10)]
        );
        assert_eq!(
            sections(
                typescript,
                SourceLanguage::TypeScript,
                &limits,
                &["loadJournal"]
            ),
            [(1, 5)]
        );
        assert_eq!(
            sections(SOURCE, SourceLanguage::Python, &limits, &["spread"]),
            []
        );
    }

    #[test]
    fn restores_nothing_beyond_the_budget_or_without_a_named_function() {
        let limits = OutlineLimits::default();
        assert_eq!(
            restoration(
                "What does `load_journal` do?",
                &[named(SOURCE)],
                &limits,
                100
            ),
            None
        );
        assert_eq!(
            restoration(
                "Summarise inventory/helpers.py",
                &[named(SOURCE)],
                &limits,
                150
            ),
            None
        );
    }

    #[test]
    fn reads_code_like_words_and_quoted_names_as_identifiers() {
        assert_eq!(
            identifiers("Why does `parse` call load_journal, readFile and v2 but not the parser?"),
            ["parse", "load_journal", "readFile"]
        );
        assert!(contains_word("def load(x)", "load"));
        assert!(!contains_word("def load_all(x)", "load"));
    }

    #[test]
    fn reads_and_extends_user_messages_in_both_protocols() {
        let chat = json!({"role": "user", "content": "Why?"});
        let parts = json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Why?"}]});

        assert_eq!(user_text(&chat, Protocol::ChatCompletions).unwrap(), "Why?");
        assert_eq!(user_text(&parts, Protocol::Responses).unwrap(), "Why?");
        assert_eq!(
            user_text(
                &json!({"role": "assistant", "content": "x"}),
                Protocol::ChatCompletions
            ),
            None
        );
        assert_eq!(
            append_text(&chat, Protocol::ChatCompletions, "src").unwrap()["content"],
            "Why?\n\nsrc"
        );
        assert_eq!(
            append_text(&parts, Protocol::Responses, "src").unwrap()["content"][1],
            json!({"type": "input_text", "text": "src"})
        );
        assert_eq!(
            append_text(&chat, Protocol::Messages, "src").unwrap()["content"],
            json!([{"type": "text", "text": "Why?"}, {"type": "text", "text": "src"}])
        );
    }
}
