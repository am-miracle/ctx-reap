//! summaries of tool output built from exact lines, chosen by fixed rules

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;

/// substrings, matched case-insensitively, that mark a line as reporting a failure;
/// fixed rather than configured until summaries are seen to miss something
const FAILURE_MARKERS: &[&str] = &[
    "error",
    "fail",
    "panic",
    "traceback",
    "exception",
    "warning",
    "assert",
    "fatal",
    "abort",
    "exit code",
    "exit status",
    "segmentation fault",
    "timed out",
];
const HEAD_LINES: usize = 5;
const TAIL_LINES: usize = 5;
const CONTEXT_LINES: usize = 1;
/// a longer line is left in a gap, so one line cannot spend the whole budget
const MAX_LINE_BYTES: usize = 512;
/// reserved for each gap marker, which is written after selection; fits two
/// eight-digit line numbers
const GAP_BYTES: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SummaryLimits {
    pub max_output_bytes: usize,
    /// largest summary text, gap markers included
    pub max_bytes: usize,
    /// largest summary worth sending, as a fraction of the output
    pub max_ratio: f64,
}

impl Default for SummaryLimits {
    fn default() -> Self {
        Self {
            max_output_bytes: 8 * 1024 * 1024,
            max_bytes: 2_048,
            max_ratio: 0.75,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Summary {
    /// kept lines as `N: line`, numbered from 1 as recall numbers them; every other
    /// line starts with `…`
    pub text: String,
    pub kept_lines: usize,
    pub total_lines: usize,
}

/// the first and last lines and the lines that report failures, each with a line of
/// context, within `limits`; `None` if nothing fits or the summary saves too little
pub fn summarize(output: &str, limits: &SummaryLimits) -> Option<Summary> {
    if output.len() > limits.max_output_bytes {
        return None;
    }
    let lines: Vec<&str> = output.lines().collect();
    let total = lines.len();
    let mut groups: Vec<Range<usize>> = vec![
        0..HEAD_LINES.min(total),
        total.saturating_sub(TAIL_LINES)..total,
    ];
    let mut first_of: HashMap<&str, usize> = HashMap::new();
    let mut repeats: BTreeMap<usize, usize> = BTreeMap::new();
    for (index, line) in lines.iter().enumerate() {
        if !reports_failure(line) {
            continue;
        }
        match first_of.get(line) {
            Some(&first) => *repeats.entry(first).or_default() += 1,
            None => {
                first_of.insert(line, index);
                groups.push(
                    index.saturating_sub(CONTEXT_LINES)..(index + CONTEXT_LINES + 1).min(total),
                );
            }
        }
    }

    let mut kept = BTreeSet::new();
    // one more gap than kept lines can follow the last of them
    let mut spent = GAP_BYTES;
    for group in groups {
        let added: Vec<_> = group
            .filter(|&index| {
                // a repeat is counted under its first occurrence rather than shown again
                let repeat = first_of
                    .get(lines[index])
                    .is_some_and(|&first| first != index);
                !kept.contains(&index) && !repeat && lines[index].len() <= MAX_LINE_BYTES
            })
            .collect();
        let cost: usize = added
            .iter()
            .map(|&index| {
                let notice = repeats
                    .get(&index)
                    .map_or(0, |&count| repeat_notice(index, count).len());
                line_bytes(index, lines[index]) + notice + GAP_BYTES
            })
            .sum();
        if spent + cost <= limits.max_bytes {
            spent += cost;
            kept.extend(added);
        }
    }
    if kept.is_empty() {
        return None;
    }

    let mut text = String::with_capacity(spent);
    let mut next = 0;
    for &index in &kept {
        if index > next {
            text.push_str(&gap(next, index));
        }
        text.push_str(&format!("{}: {}\n", index + 1, lines[index]));
        if let Some(&count) = repeats.get(&index) {
            text.push_str(&repeat_notice(index, count));
        }
        next = index + 1;
    }
    if next < total {
        text.push_str(&gap(next, total));
    }
    if text.len() as f64 > output.len() as f64 * limits.max_ratio {
        return None;
    }
    Some(Summary {
        text,
        kept_lines: kept.len(),
        total_lines: total,
    })
}

fn reports_failure(line: &str) -> bool {
    let bytes = line.as_bytes();
    FAILURE_MARKERS.iter().any(|marker| {
        bytes
            .windows(marker.len())
            .any(|window| window.eq_ignore_ascii_case(marker.as_bytes()))
    })
}

fn line_bytes(index: usize, line: &str) -> usize {
    format!("{}: ", index + 1).len() + line.len() + 1
}

fn repeat_notice(index: usize, count: usize) -> String {
    format!("… {count} more lines identical to line {}\n", index + 1)
}

/// marks the omitted lines `from..to`, numbered from 1
fn gap(from: usize, to: usize) -> String {
    if to - from == 1 {
        format!("… line {to}\n")
    } else {
        format!("… lines {}-{to}\n", from + 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn numbered(lines: &[&str]) -> String {
        lines.iter().map(|line| format!("{line}\n")).collect()
    }

    fn filler(count: usize) -> Vec<String> {
        (1..=count)
            .map(|n| format!("tests/test_mod_{n}.py::test_case PASSED [{n}%]"))
            .collect()
    }

    fn pytest_run() -> String {
        let mut lines = vec!["============ test session starts ============".to_owned()];
        lines.extend(filler(30));
        lines.extend([
            "____________ test_seal_lease ____________".to_owned(),
            "    def test_seal_lease():".to_owned(),
            ">       assert seal_lease(\"k\") == 1234".to_owned(),
            "E       AssertionError: assert 4821 == 1234".to_owned(),
            "tests/test_lease.py:9: AssertionError".to_owned(),
        ]);
        lines.extend(filler(30));
        lines.push("======= 1 failed, 60 passed in 0.42s =======".to_owned());
        lines.join("\n")
    }

    /// every kept line must be the original line at that number
    fn assert_exact(output: &str, summary: &Summary) {
        let lines: Vec<_> = output.lines().collect();
        for line in summary.text.lines() {
            if line.starts_with('…') {
                continue;
            }
            let (number, text) = line.split_once(": ").unwrap();
            let number: usize = number.parse().unwrap();
            assert_eq!(lines[number - 1], text, "line {number}");
        }
    }

    #[test]
    fn keeps_the_ends_and_the_failure_with_its_context() {
        let output = pytest_run();
        let summary = summarize(&output, &SummaryLimits::default()).unwrap();

        assert_exact(&output, &summary);
        let failure = [
            "33:     def test_seal_lease():",
            "34: >       assert seal_lease(\"k\") == 1234",
            "35: E       AssertionError: assert 4821 == 1234",
            "36: tests/test_lease.py:9: AssertionError\n",
        ]
        .join("\n");
        assert!(summary.text.contains(&failure), "{}", summary.text);
        assert!(
            summary
                .text
                .starts_with("1: ============ test session starts")
        );
        assert!(
            summary
                .text
                .ends_with("67: ======= 1 failed, 60 passed in 0.42s =======\n")
        );
        assert!(summary.text.contains("… lines 6-32\n"));
        assert_eq!(summary.total_lines, 67);
        assert!(summary.text.len() < output.len() / 2);
    }

    #[test]
    fn keeps_the_failing_line_of_common_tools() {
        let cases = [
            (
                "cargo test",
                "test lease::tests::seals ... FAILED",
                "thread 'lease::tests::seals' panicked at src/lease.rs:9:5: left: 4821 right: 1234",
            ),
            (
                "jest",
                "  ● lease › seals with the default spread",
                "    Expected: 1234  Received: 4821  at Object.toBe (lease.test.ts:9:5)  [failed]",
            ),
            (
                "tsc",
                "src/lease.ts(9,5): error TS2322: Type 'string' is not assignable to type 'number'.",
                "Found 1 error in src/lease.ts:9",
            ),
            (
                "rustc",
                "error[E0308]: mismatched types",
                "  --> src/lease.rs:9:5",
            ),
            (
                "shell",
                "bash: ./deploy.sh: Permission denied",
                "make: *** [deploy] Error 126",
            ),
        ];
        for (tool, failure, detail) in cases {
            let mut lines = filler(30);
            lines.push(failure.to_owned());
            lines.push(detail.to_owned());
            lines.extend(filler(30));
            let output = lines.join("\n");

            let summary = summarize(&output, &SummaryLimits::default())
                .unwrap_or_else(|| panic!("no summary for {tool}"));

            assert_exact(&output, &summary);
            assert!(
                summary
                    .text
                    .contains(&format!("31: {failure}\n32: {detail}\n")),
                "{tool}:\n{}",
                summary.text
            );
        }
    }

    #[test]
    fn marks_every_gap_with_the_lines_it_covers() {
        let output = pytest_run();
        let summary = summarize(&output, &SummaryLimits::default()).unwrap();

        let mut covered = 0;
        for line in summary.text.lines() {
            covered += match line.strip_prefix("… line") {
                Some(rest) => match rest.trim_start_matches('s').trim().split_once('-') {
                    Some((from, to)) => {
                        to.parse::<usize>().unwrap() - from.parse::<usize>().unwrap() + 1
                    }
                    None => 1,
                },
                None => 1,
            };
        }
        assert_eq!(covered, summary.total_lines);
    }

    #[test]
    fn keeps_a_repeated_failure_once_with_a_count() {
        let mut lines = filler(20);
        for _ in 0..12 {
            lines.push("warning: unused variable `spread`".to_owned());
        }
        lines.extend(filler(20));
        let output = lines.join("\n");

        let summary = summarize(&output, &SummaryLimits::default()).unwrap();

        assert_exact(&output, &summary);
        assert_eq!(summary.text.matches("unused variable").count(), 1);
        assert!(summary.text.contains(
            "21: warning: unused variable `spread`\n… 11 more lines identical to line 21\n"
        ));
    }

    #[test]
    fn counts_only_exact_repeats() {
        let mut lines = filler(20);
        lines.extend([
            "error: lease expired".to_owned(),
            "    error: lease expired".to_owned(),
            "error: lease expired".to_owned(),
        ]);
        lines.extend(filler(20));
        let output = lines.join("\n");

        let summary = summarize(&output, &SummaryLimits::default()).unwrap();

        assert_exact(&output, &summary);
        assert!(summary.text.contains("22:     error: lease expired\n"));
        assert!(
            summary
                .text
                .contains("21: error: lease expired\n… 1 more lines identical to line 21\n")
        );
    }

    #[test]
    fn charges_repeat_notices_to_the_budget() {
        let failures: Vec<String> = (0..300).map(|n| format!("fail{n}")).collect();
        let output = [failures.clone(), failures].concat().join("\n");
        let limits = SummaryLimits::default();

        let summary = summarize(&output, &limits).unwrap();

        assert_exact(&output, &summary);
        assert!(summary.text.contains("more lines identical"));
        assert!(
            summary.text.len() <= limits.max_bytes,
            "{}",
            summary.text.len()
        );
    }

    #[test]
    fn keeps_only_the_ends_without_failures_and_keeps_crlf_and_unicode_exact() {
        let lines: Vec<String> = (1..=40).map(|n| format!("résultat {n} — ok ✓")).collect();
        let output = lines.join("\r\n");

        let summary = summarize(&output, &SummaryLimits::default()).unwrap();

        assert_exact(&output, &summary);
        assert_eq!(summary.kept_lines, HEAD_LINES + TAIL_LINES);
        assert!(!summary.text.contains('\r'));
        assert!(summary.text.contains("… lines 6-35\n"));
    }

    #[test]
    fn stays_within_the_budget_and_skips_long_lines() {
        let mut lines = filler(10);
        lines.push(format!("error: {}", "x".repeat(MAX_LINE_BYTES)));
        for n in 0..200 {
            lines.push(format!("error[E{n:04}]: mismatched types"));
            lines.extend(filler(3));
        }
        let output = lines.join("\n");
        let limits = SummaryLimits::default();

        let summary = summarize(&output, &limits).unwrap();

        assert_exact(&output, &summary);
        assert!(summary.text.len() <= limits.max_bytes);
        assert!(summary.text.contains("error[E0000]"));
        assert!(!summary.text.contains("xxxx"));
    }

    #[test]
    fn declines_output_it_cannot_shorten_or_that_is_too_large() {
        let limits = SummaryLimits::default();
        assert_eq!(summarize("", &limits), None);
        assert_eq!(summarize(&numbered(&["a", "error: b", "c"]), &limits), None);
        let every_line_fails = (0..40)
            .map(|n| format!("FAIL {n}"))
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(
            summarize(
                &every_line_fails,
                &SummaryLimits {
                    max_ratio: 0.1,
                    ..limits
                }
            ),
            None
        );
        let tiny = SummaryLimits {
            max_output_bytes: 10,
            ..limits
        };
        assert_eq!(summarize(&pytest_run(), &tiny), None);
    }
}
