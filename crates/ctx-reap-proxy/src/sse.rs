use serde_json::Value;

/// Splits an event stream into lines across chunks. A line longer than `max` is
/// skipped rather than held in memory.
pub struct Lines {
    line: Vec<u8>,
    overflowed: bool,
    max: usize,
}

impl Lines {
    pub fn new(max: usize) -> Self {
        Self {
            line: Vec::new(),
            overflowed: false,
            max,
        }
    }

    pub fn feed(&mut self, mut chunk: &[u8], mut on_line: impl FnMut(&[u8])) {
        while !chunk.is_empty() {
            let end = chunk.iter().position(|&byte| byte == b'\n');
            let (part, rest) = chunk.split_at(end.unwrap_or(chunk.len()));
            if !self.overflowed {
                if self.line.len() + part.len() > self.max {
                    self.overflowed = true;
                    self.line = Vec::new();
                } else {
                    self.line.extend_from_slice(part);
                }
            }
            let Some(rest) = rest.strip_prefix(b"\n") else {
                return;
            };
            if !self.overflowed {
                let line = std::mem::take(&mut self.line);
                on_line(line.strip_suffix(b"\r").unwrap_or(&line));
            }
            self.overflowed = false;
            self.line.clear();
            chunk = rest;
        }
    }
}

/// Watches an event stream for its protocol's final event. Providers report a failure
/// after a 200 status as an error event, or end the stream before the final event.
pub struct Completion {
    lines: Lines,
    finished: bool,
    failed: bool,
}

impl Default for Completion {
    fn default() -> Self {
        // error and final events are short
        Self {
            lines: Lines::new(64 * 1024),
            finished: false,
            failed: false,
        }
    }
}

impl Completion {
    pub fn completed(&self) -> bool {
        self.finished && !self.failed
    }

    pub fn feed(&mut self, chunk: &[u8]) {
        let (finished, failed) = (&mut self.finished, &mut self.failed);
        self.lines.feed(chunk, |line| match classify(line) {
            Some(Outcome::Finished) => *finished = true,
            Some(Outcome::Failed) => *failed = true,
            None => {}
        });
    }
}

enum Outcome {
    Finished,
    Failed,
}

fn classify(line: &[u8]) -> Option<Outcome> {
    if let Some(name) = line.strip_prefix(b"event:") {
        return match name.trim_ascii() {
            b"error" => Some(Outcome::Failed),
            _ => None,
        };
    }
    let data = line.strip_prefix(b"data:")?.trim_ascii();
    if data == b"[DONE]" {
        return Some(Outcome::Finished);
    }
    let contains = |needle: &[u8]| data.windows(needle.len()).any(|window| window == needle);
    if ![
        "error\"",
        "message_stop\"",
        ".completed\"",
        ".incomplete\"",
        ".failed\"",
    ]
    .iter()
    .any(|needle| contains(needle.as_bytes()))
    {
        return None;
    }
    let event = serde_json::from_slice::<Value>(data).ok()?;
    match event["type"].as_str() {
        Some("error" | "response.failed") => Some(Outcome::Failed),
        Some("message_stop" | "response.completed" | "response.incomplete") => {
            Some(Outcome::Finished)
        }
        _ if event["error"].is_object() => Some(Outcome::Failed),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn completed(chunks: &[&[u8]]) -> bool {
        let mut completion = Completion::default();
        for chunk in chunks {
            completion.feed(chunk);
        }
        completion.completed()
    }

    #[test]
    fn splits_lines_across_chunks_and_skips_overlong_ones() {
        let mut lines = Lines::new(4);
        let mut seen = Vec::new();
        for chunk in [&b"ab"[..], b"c\r\ntoolong\nd", b"e\n"] {
            lines.feed(chunk, |line| seen.push(line.to_vec()));
        }
        assert_eq!(seen, [b"abc".to_vec(), b"de".to_vec()]);
    }

    #[test]
    fn completes_on_each_protocols_final_event() {
        assert!(completed(&[
            b"data: {\"choices\":[]}\n\ndata: [DO",
            b"NE]\n\n"
        ]));
        assert!(completed(&[
            b"event: message_stop\r\ndata: {\"type\":\"message_stop\"}\r\n\r\n"
        ]));
        assert!(completed(&[
            b"data: {\"type\":\"response.completed\",\"response\":{}}\n\n"
        ]));
        assert!(completed(&[
            b"data: {\"type\":\"response.incomplete\",\"response\":{}}\n\n"
        ]));
    }

    #[test]
    fn errors_and_early_ends_are_not_complete() {
        assert!(!completed(&[b"data: {\"choices\":[]}\n\n"]));
        assert!(!completed(&[
            b"event: error\ndata: {\"type\":\"error\"}\n\ndata: [DONE]\n\n"
        ]));
        assert!(!completed(&[
            b"data: {\"error\": {\"message\": \"x\"}}\n\ndata: [DONE]\n\n"
        ]));
        assert!(!completed(&[
            b"data: {\"type\":\"response.failed\",\"response\":{}}\n\n"
        ]));
    }

    #[test]
    fn text_that_mentions_errors_or_stops_is_not_an_event() {
        assert!(completed(&[
            b"data: {\"choices\":[{\"delta\":{\"content\":\"\\\"error\\\"\"}}]}\n\n",
            b"data: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"error\"}}\n\n",
            b"data: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"message_stop\"}}\n\n",
            b"data: {\"error\": null}\n\ndata: [DONE]\n\n",
        ]));
    }
}
