//! abbreviated source outlines built with Tree-sitter grammar queries

use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use serde_json::Value;
use streaming_iterator::StreamingIterator;
use tree_sitter::{Language, Node, ParseOptions, Parser, Query, QueryCursor};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceLanguage {
    Python,
    TypeScript,
    Tsx,
    Rust,
}

// only outermost captures are elided, so nested functions go with their parent's body
const PYTHON_QUERY: &str = "(function_definition body: (block) @body)";
const TYPESCRIPT_QUERY: &str = "
(function_declaration body: (statement_block) @body)
(generator_function_declaration body: (statement_block) @body)
(function_expression body: (statement_block) @body)
(arrow_function body: (statement_block) @body)
(method_definition body: (statement_block) @body)
";
const RUST_QUERY: &str = "(function_item body: (block) @body)";

impl SourceLanguage {
    pub fn of_path(path: &str) -> Option<Self> {
        let extension = path.rsplit_once('.')?.1;
        match extension {
            "py" | "pyi" => Some(Self::Python),
            "ts" | "mts" | "cts" => Some(Self::TypeScript),
            "tsx" => Some(Self::Tsx),
            "rs" => Some(Self::Rust),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Python => "Python",
            Self::TypeScript => "TypeScript",
            Self::Tsx => "TSX",
            Self::Rust => "Rust",
        }
    }

    fn grammar(self) -> Language {
        match self {
            Self::Python => tree_sitter_python::LANGUAGE.into(),
            Self::TypeScript => tree_sitter_typescript::LANGUAGE_TYPESCRIPT.into(),
            Self::Tsx => tree_sitter_typescript::LANGUAGE_TSX.into(),
            Self::Rust => tree_sitter_rust::LANGUAGE.into(),
        }
    }

    fn query(self) -> &'static Query {
        static QUERIES: [OnceLock<Query>; 4] = [const { OnceLock::new() }; 4];
        let (slot, source) = match self {
            Self::Python => (0, PYTHON_QUERY),
            Self::TypeScript => (1, TYPESCRIPT_QUERY),
            Self::Tsx => (2, TYPESCRIPT_QUERY),
            Self::Rust => (3, RUST_QUERY),
        };
        QUERIES[slot].get_or_init(|| {
            Query::new(&self.grammar(), source).expect("outline queries match their grammars")
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OutlineLimits {
    pub max_source_bytes: usize,
    pub max_parse_time: Duration,
    /// largest outline worth sending, as a fraction of the source
    pub max_ratio: f64,
}

impl Default for OutlineLimits {
    fn default() -> Self {
        Self {
            max_source_bytes: 512 * 1024,
            max_parse_time: Duration::from_millis(50),
            max_ratio: 0.75,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outline {
    pub text: String,
    pub elided: Vec<Elided>,
}

/// inclusive 1-based line ranges in the source
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Elided {
    /// the function's declaration, through the line its body opens on
    pub declaration: (usize, usize),
    pub body: (usize, usize),
}

/// the source with its function bodies elided, or `None` unless the source parses
/// without errors and the outline is clearly smaller
pub fn outline(source: &str, language: SourceLanguage, limits: &OutlineLimits) -> Option<Outline> {
    if source.len() > limits.max_source_bytes {
        return None;
    }
    let mut parser = Parser::new();
    parser.set_language(&language.grammar()).ok()?;
    let deadline = Instant::now() + limits.max_parse_time;
    let mut give_up = |_: &_| {
        if Instant::now() > deadline {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    };
    let bytes = source.as_bytes();
    let tree = parser.parse_with_options(
        &mut |offset, _| &bytes[offset.min(bytes.len())..],
        None,
        Some(ParseOptions::new().progress_callback(&mut give_up)),
    )?;
    let root = tree.root_node();
    if root.has_error() {
        return None;
    }

    let query = language.query();
    let mut cursor = QueryCursor::new();
    let mut matches = cursor.matches(query, root, bytes);
    let mut bodies = Vec::new();
    while let Some(found) = matches.next() {
        bodies.extend(found.captures().iter().map(|capture| capture.node));
    }
    bodies.sort_by_key(|node| (node.start_byte(), std::cmp::Reverse(node.end_byte())));

    let mut text = String::with_capacity(source.len() / 2);
    let mut elided = Vec::new();
    let mut copied = 0;
    for body in bodies {
        if body.start_byte() < copied {
            continue;
        }
        let Some((start, replacement, lines)) = elision(body, language) else {
            continue;
        };
        text.push_str(&source[copied..start]);
        text.push_str(&replacement);
        copied = body.end_byte();
        elided.push(Elided {
            declaration: declaration(body, language),
            body: lines,
        });
    }
    if elided.is_empty() {
        return None;
    }
    text.push_str(&source[copied..]);
    if text.len() as f64 > source.len() as f64 * limits.max_ratio {
        return None;
    }
    Some(Outline { text, elided })
}

/// where the elision of `body` starts, what replaces it, and the lines it covers
fn elision(body: Node, language: SourceLanguage) -> Option<(usize, String, (usize, usize))> {
    let last = body.end_position().row + 1;
    match language {
        SourceLanguage::Python => {
            let docstring = body.named_child(0).filter(|first| {
                first.kind() == "expression_statement"
                    && first
                        .named_child(0)
                        .is_some_and(|value| value.kind() == "string")
            });
            let first_elided = match docstring {
                Some(docstring) => docstring.next_named_sibling()?,
                None => body,
            };
            let first = first_elided.start_position().row + 1;
            if last <= first {
                return None;
            }
            // the line break and indentation before the first elided statement stay as
            // the source wrote them, so a docstring keeps its own line ending
            Some((
                first_elided.start_byte(),
                format!("...  # lines {first}-{last}"),
                (first, last),
            ))
        }
        SourceLanguage::TypeScript | SourceLanguage::Tsx | SourceLanguage::Rust => {
            let first = body.start_position().row + 1;
            if last <= first {
                return None;
            }
            Some((
                body.start_byte(),
                format!("{{ /* … lines {first}-{last} */ }}"),
                (first, last),
            ))
        }
    }
}

/// arguments that make a read tool return part of a file
const PARTIAL_READ_KEYS: &[&str] = &[
    "offset",
    "limit",
    "start_line",
    "end_line",
    "line_start",
    "line_end",
    "lines",
    "line_range",
    "view_range",
    "range",
    "head",
    "tail",
    "max_lines",
];

/// commands whose output is a selection or transformation of a file, not the file
const SELECTING_COMMANDS: &[&str] = &[
    "head", "tail", "sed", "awk", "grep", "egrep", "fgrep", "rg", "cut", "nl", "sort", "uniq",
    "tr", "diff", "git", "less", "more",
];

fn declaration(body: Node, language: SourceLanguage) -> (usize, usize) {
    let function = body.parent().unwrap_or(body);
    // an anonymous function takes the name it is bound to, which may sit on an earlier line
    let named = match function.kind() {
        "arrow_function" | "function_expression" => function.parent().filter(|binding| {
            matches!(
                binding.kind(),
                "variable_declarator"
                    | "public_field_definition"
                    | "pair"
                    | "assignment_expression"
            )
        }),
        _ => None,
    };
    let first = named.unwrap_or(function).start_position().row + 1;
    // a Python block starts at its first statement, a brace block on its declaration's line
    let opens = match language {
        SourceLanguage::Python => body.start_position().row,
        _ => body.start_position().row + 1,
    };
    (first, opens.max(first))
}

/// the one source file a tool call's arguments name, if they name exactly one and
/// read it whole: no line ranges, flags, selecting commands, pipes, redirects or chains
pub fn source_path(arguments: &str) -> Option<(SourceLanguage, String)> {
    let parsed = serde_json::from_str::<Value>(arguments).ok();
    let mut strings = Vec::new();
    match &parsed {
        Some(value) if names_a_range(value) => return None,
        Some(value) => collect_strings(value, &mut strings),
        None => strings.push(arguments),
    }
    let mut paths = BTreeSet::new();
    for text in strings {
        let tokens: Vec<_> = text
            .split_whitespace()
            .map(|token| token.trim_matches(['"', '\'']))
            .collect();
        if tokens.iter().any(|token| {
            ["|", "||", "&&", ";", ">", ">>", "<"].contains(token)
                || (token.len() > 1 && token.starts_with('-'))
                || SELECTING_COMMANDS.contains(&token.rsplit('/').next().unwrap_or(token))
        }) || text.contains(['|', ';', '>', '`', '$'])
        {
            return None;
        }
        for token in tokens {
            if SourceLanguage::of_path(token).is_some() {
                paths.insert(token);
            }
        }
    }
    let mut paths = paths.into_iter();
    let path = paths.next()?;
    if paths.next().is_some() {
        return None;
    }
    Some((SourceLanguage::of_path(path)?, path.to_owned()))
}

fn names_a_range(value: &Value) -> bool {
    match value {
        Value::Array(items) => items.iter().any(names_a_range),
        Value::Object(map) => map.iter().any(|(key, item)| {
            (PARTIAL_READ_KEYS.contains(&key.as_str()) && !item.is_null()) || names_a_range(item)
        }),
        _ => false,
    }
}

fn collect_strings<'a>(value: &'a Value, strings: &mut Vec<&'a str>) {
    match value {
        Value::String(text) => strings.push(text),
        Value::Array(items) => items.iter().for_each(|item| collect_strings(item, strings)),
        Value::Object(map) => map.values().for_each(|item| collect_strings(item, strings)),
        _ => {}
    }
}

#[cfg(test)]
pub(crate) mod fixtures;

#[cfg(test)]
mod tests {
    use super::fixtures::{FIXTURES, assert_maps_back, crlf};
    use super::*;

    const RUST: &str = FIXTURES[0].source;

    fn lenient() -> OutlineLimits {
        OutlineLimits {
            max_ratio: 1.0,
            ..OutlineLimits::default()
        }
    }

    #[test]
    fn outlines_keep_declarations_through_nesting_and_unicode() {
        for fixture in &FIXTURES {
            assert_eq!(
                SourceLanguage::of_path(fixture.path),
                Some(fixture.language)
            );
            for (source, kept) in [
                (
                    fixture.source.to_owned(),
                    fixture
                        .kept
                        .iter()
                        .map(|kept| kept.to_string())
                        .collect::<Vec<_>>(),
                ),
                (
                    crlf(fixture.source),
                    fixture.kept.iter().map(|kept| crlf(kept)).collect(),
                ),
            ] {
                let outline = outline(&source, fixture.language, &lenient())
                    .unwrap_or_else(|| panic!("no outline for {}", fixture.path));

                let bodies: Vec<_> = outline.elided.iter().map(|e| e.body).collect();
                assert_eq!(bodies, fixture.elided, "{}", fixture.path);
                for kept in &kept {
                    assert!(
                        outline.text.contains(kept.as_str()),
                        "missing {kept:?} in\n{}",
                        outline.text
                    );
                }
                for dropped in fixture.dropped {
                    assert!(
                        !outline.text.contains(dropped),
                        "{dropped:?} survived in\n{}",
                        outline.text
                    );
                }
                assert_eq!(
                    assert_maps_back(&source, &outline.text, fixture.language),
                    fixture.elided
                );
            }
        }
    }

    #[test]
    fn line_mapping_check_catches_shifted_ranges_and_altered_bytes() {
        for (fixture, (good, bad)) in FIXTURES.iter().zip([
            (
                "lines 12-15",
                ["lines 11-15", "lines 13-15", "lines 12-14", "lines 12-16"],
            ),
            (
                "lines 23-25",
                ["lines 22-25", "lines 24-25", "lines 23-24", "lines 23-26"],
            ),
            (
                "lines 15-19",
                ["lines 14-19", "lines 16-19", "lines 15-18", "lines 15-20"],
            ),
            (
                "lines 4-10",
                ["lines 3-10", "lines 5-10", "lines 4-9", "lines 4-11"],
            ),
        ]) {
            let text = outline(fixture.source, fixture.language, &lenient())
                .unwrap()
                .text;
            let altered = text
                .replacen("ü", "u", 1)
                .replacen("é", "e", 1)
                .replacen("ä", "a", 1);
            let tampered = bad.map(|bad| text.replacen(good, bad, 1));
            for wrong in tampered.iter().chain([&altered]) {
                assert_ne!(wrong, &text);
                let mapped = std::panic::catch_unwind(|| {
                    assert_maps_back(fixture.source, wrong, fixture.language)
                });
                assert!(mapped.is_err(), "{} accepted\n{wrong}", fixture.path);
            }
        }
    }

    #[test]
    fn rejects_broken_and_truncated_fixtures() {
        for fixture in &FIXTURES {
            let broken = fixture.broken();
            let cut = fixture
                .source
                .char_indices()
                .map(|(at, _)| at)
                .nth(fixture.source.chars().count() / 2)
                .unwrap();
            for source in [
                broken.clone(),
                crlf(&broken),
                fixture.source[..cut].to_owned(),
            ] {
                assert_eq!(
                    outline(&source, fixture.language, &lenient()),
                    None,
                    "{}:\n{source}",
                    fixture.path
                );
            }
        }
        assert!(outline(FIXTURES[3].source, SourceLanguage::TypeScript, &lenient()).is_none());
    }

    #[test]
    fn rejects_sources_that_are_not_clearly_code_or_have_nothing_to_elide() {
        for (source, language) in [
            (
                "diff --git a/x.rs b/x.rs\n@@ -1,3 +1,3 @@\n-fn a() {\n+fn b() {\n     1\n }\n",
                SourceLanguage::Rust,
            ),
            (
                "2025-01-01 12:00:00 INFO started\n2025-01-01 12:00:01 WARN slow\n",
                SourceLanguage::Python,
            ),
            (FIXTURES[0].source, SourceLanguage::TypeScript),
            (FIXTURES[1].source, SourceLanguage::Rust),
            ("use std::fmt;\nconst N: u8 = 1;\n", SourceLanguage::Rust),
        ] {
            assert_eq!(outline(source, language, &lenient()), None, "{source}");
        }
    }

    #[test]
    fn respects_size_time_and_reduction_limits() {
        let big = format!("{}\n", RUST).repeat(4_000);
        let bounded = |limits| outline(&big, SourceLanguage::Rust, &limits);

        assert!(
            bounded(OutlineLimits {
                max_source_bytes: usize::MAX,
                max_parse_time: Duration::from_secs(10),
                max_ratio: 1.0
            })
            .is_some()
        );
        assert!(
            bounded(OutlineLimits {
                max_source_bytes: big.len() - 1,
                ..lenient()
            })
            .is_none()
        );
        assert!(
            bounded(OutlineLimits {
                max_source_bytes: usize::MAX,
                max_parse_time: Duration::ZERO,
                max_ratio: 1.0
            })
            .is_none()
        );

        let documented = "/// Docs that outweigh the body.\n".repeat(20)
            + "fn f() -> u64 {\n    let total = 40 + 2;\n    total\n}\n";
        assert!(outline(&documented, SourceLanguage::Rust, &OutlineLimits::default()).is_none());
        assert!(outline(&documented, SourceLanguage::Rust, &lenient()).is_some());
    }

    #[test]
    fn source_path_requires_exactly_one_supported_file_and_no_shell_plumbing() {
        let found = |path: &str, language| Some((language, path.to_owned()));

        assert_eq!(
            source_path(r#"{"path": "src/lib.rs"}"#),
            found("src/lib.rs", SourceLanguage::Rust)
        );
        assert_eq!(
            source_path(r#"{"file_path": "/a/b.py", "limit": null}"#),
            found("/a/b.py", SourceLanguage::Python)
        );
        assert_eq!(
            source_path(r#"{"cmd": ["cat", "web/app.tsx"]}"#),
            found("web/app.tsx", SourceLanguage::Tsx)
        );
        assert_eq!(
            source_path(r#"{"command": "cat 'src/x.mts'"}"#),
            found("src/x.mts", SourceLanguage::TypeScript)
        );
        for arguments in [
            r#"{"file_path": "/a/b.py", "limit": 200}"#,
            r#"{"path": "a.rs", "view_range": [1, 40]}"#,
            r#"{"command": "head -n 100 src/example.py"}"#,
            r#"{"cmd": ["/usr/bin/tail", "a.rs"]}"#,
            r#"{"command": "cat -n a.rs"}"#,
            r#"{"command": "git show HEAD:a.rs"}"#,
            "sed -n 1,80p main.py",
            r#"{"path": "README.md"}"#,
            r#"{"paths": ["a.rs", "b.rs"]}"#,
            r#"{"command": "cat a.rs | head -20"}"#,
            r#"{"command": "cat a.rs > b.txt"}"#,
            r#"{"command": "cd src && cat a.rs"}"#,
            r#"{"command": "cat $(find . -name a.rs)"}"#,
            r#"{"pattern": "fn", "path": "."}"#,
            "",
        ] {
            assert_eq!(source_path(arguments), None, "{arguments}");
        }
    }

    #[test]
    #[ignore = "measurement: cargo test --release -p ctx-reap-core measure -- --ignored --nocapture"]
    fn measure_outlines_on_this_workspace() {
        fn walk(dir: &std::path::Path, files: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).unwrap().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, files);
                } else if path.extension().is_some_and(|ext| ext == "rs") {
                    files.push(path);
                }
            }
        }
        let mut files = Vec::new();
        walk(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(".."),
            &mut files,
        );
        files.sort();
        let (mut source_bytes, mut outline_bytes) = (0, 0);
        for path in files {
            let source = std::fs::read_to_string(&path).unwrap();
            let started = Instant::now();
            let result = outline(&source, SourceLanguage::Rust, &OutlineLimits::default());
            let elapsed = started.elapsed();
            let size = result.as_ref().map_or(source.len(), |o| o.text.len());
            source_bytes += source.len();
            outline_bytes += size;
            println!(
                "{:>7} -> {:>7} bytes ({:>3}%) in {:>6.2} ms  {}",
                source.len(),
                size,
                size * 100 / source.len().max(1),
                elapsed.as_secs_f64() * 1e3,
                path.display()
            );
        }
        println!("total {source_bytes} -> {outline_bytes} bytes");
    }
}
