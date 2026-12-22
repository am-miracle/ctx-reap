use serde_json::Value;

/// the prompt tokens a usage object reports under Chat Completions, Responses or
/// Messages names; Messages counts cache reads and writes outside `input_tokens`
pub fn prompt_tokens(usage: &Value) -> Option<u64> {
    usage["prompt_tokens"].as_u64().or_else(|| {
        let cache = ["cache_read_input_tokens", "cache_creation_input_tokens"]
            .iter()
            .filter_map(|field| usage[field].as_u64())
            .sum::<u64>();
        Some(usage["input_tokens"].as_u64()? + cache)
    })
}

pub fn cached_tokens(usage: &Value) -> Option<u64> {
    usage["prompt_tokens_details"]["cached_tokens"]
        .as_u64()
        .or_else(|| usage["input_tokens_details"]["cached_tokens"].as_u64())
        .or_else(|| usage["cache_read_input_tokens"].as_u64())
}

/// larger events or bodies are skipped rather than held in memory
const MAX_BUFFER: usize = 8 * 1024 * 1024;

/// Watches a response body for the provider's reported prompt tokens and calls
/// `report` once with them. Event streams are scanned line by line; a JSON body
/// is parsed when the tap is dropped at the end of the stream.
pub struct UsageTap<F: FnOnce(u64)> {
    event_stream: bool,
    buffer: Vec<u8>,
    overflowed: bool,
    report: Option<F>,
}

impl<F: FnOnce(u64)> UsageTap<F> {
    pub fn new(event_stream: bool, report: F) -> Self {
        Self {
            event_stream,
            buffer: Vec::new(),
            overflowed: false,
            report: Some(report),
        }
    }

    pub fn feed(&mut self, mut chunk: &[u8]) {
        if self.report.is_none() {
            return;
        }
        if self.event_stream {
            while let Some(newline) = chunk.iter().position(|&byte| byte == b'\n') {
                if !self.overflowed {
                    self.buffer.extend_from_slice(&chunk[..newline]);
                    let line = std::mem::take(&mut self.buffer);
                    self.event_line(&line);
                }
                self.overflowed = false;
                self.buffer.clear();
                chunk = &chunk[newline + 1..];
            }
        }
        if !self.overflowed {
            if self.buffer.len() + chunk.len() > MAX_BUFFER {
                self.overflowed = true;
                self.buffer = Vec::new();
            } else {
                self.buffer.extend_from_slice(chunk);
            }
        }
    }

    fn event_line(&mut self, line: &[u8]) {
        let Some(data) = line.strip_prefix(b"data:") else {
            return;
        };
        // most events carry no usage, so skip parsing unless a token count appears
        if data.windows(8).any(|window| window == b"_tokens\"")
            && let Ok(event) = serde_json::from_slice::<Value>(data.trim_ascii())
        {
            self.found(&event);
        }
    }

    fn found(&mut self, value: &Value) {
        let usage = if value["usage"].is_object() {
            &value["usage"]
        } else if value["message"]["usage"].is_object() {
            &value["message"]["usage"]
        } else {
            &value["response"]["usage"]
        };
        if let Some(tokens) = prompt_tokens(usage)
            && let Some(report) = self.report.take()
        {
            report(tokens);
        }
    }
}

impl<F: FnOnce(u64)> Drop for UsageTap<F> {
    fn drop(&mut self) {
        if !self.event_stream
            && !self.overflowed
            && self.report.is_some()
            && let Ok(body) = serde_json::from_slice::<Value>(&self.buffer)
        {
            self.found(&body);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    fn tapped(event_stream: bool, chunks: &[&[u8]]) -> Option<u64> {
        let seen = Cell::new(None);
        {
            let mut tap = UsageTap::new(event_stream, |tokens| {
                assert!(seen.replace(Some(tokens)).is_none());
            });
            for chunk in chunks {
                tap.feed(chunk);
            }
        }
        seen.get()
    }

    #[test]
    fn reads_chat_usage_from_a_json_body_split_across_chunks() {
        assert_eq!(
            tapped(
                false,
                &[
                    br#"{"id":"x","usage":{"prompt_"#,
                    br#"tokens":1234,"completion_tokens":5}}"#
                ]
            ),
            Some(1234)
        );
    }

    #[test]
    fn reads_responses_usage_from_a_json_body() {
        assert_eq!(
            tapped(
                false,
                &[br#"{"usage":{"input_tokens":77,"output_tokens":3}}"#]
            ),
            Some(77)
        );
    }

    #[test]
    fn reads_the_final_chat_chunk_of_an_event_stream() {
        assert_eq!(
            tapped(
                true,
                &[
                    b"data: {\"choices\":[{\"delta\":{}}],\"usage\":null}\r\n\r\n",
                    b"data: {\"choices\":[],\"usage\":{\"prompt_to",
                    b"kens\":42}}\r\n\r\ndata: [DONE]\r\n\r\n",
                ]
            ),
            Some(42)
        );
    }

    #[test]
    fn reads_the_responses_completed_event() {
        assert_eq!(
            tapped(
                true,
                &[
                    b"event: response.created\ndata: {\"response\":{\"usage\":null}}\n\n",
                    b"event: response.completed\ndata: {\"type\":\"response.completed\",",
                    b"\"response\":{\"usage\":{\"input_tokens\":900,\"output_tokens\":1}}}\n\n",
                ]
            ),
            Some(900)
        );
    }

    #[test]
    fn adds_cache_reads_and_writes_to_messages_input_tokens() {
        let usage = br#"{"type":"message","usage":{"input_tokens":12,"cache_creation_input_tokens":300,"cache_read_input_tokens":4000,"output_tokens":5}}"#;

        assert_eq!(tapped(false, &[usage]), Some(4312));
        assert_eq!(
            cached_tokens(&serde_json::from_slice::<Value>(usage).unwrap()["usage"]),
            Some(4000)
        );
    }

    #[test]
    fn reads_the_messages_start_event() {
        assert_eq!(
            tapped(
                true,
                &[
                    b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":",
                    b"{\"input_tokens\":7,\"cache_read_input_tokens\":93,\"output_tokens\":1}}}\n\n",
                    b"event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":40}}\n\n",
                ]
            ),
            Some(100)
        );
    }

    #[test]
    fn reports_nothing_without_usage_or_from_a_truncated_body() {
        assert_eq!(
            tapped(true, &[b"data: {\"choices\":[]}\n\ndata: [DONE]\n\n"]),
            None
        );
        assert_eq!(tapped(false, &[br#"{"usage":{"prompt_tokens":12"#]), None);
        assert_eq!(tapped(false, &[b"{}"]), None);
    }

    #[test]
    fn skips_an_oversized_event_but_reads_the_next_one() {
        let huge = vec![b'x'; MAX_BUFFER + 1];
        assert_eq!(
            tapped(
                true,
                &[
                    b"data: ",
                    &huge,
                    b"\n\ndata: {\"usage\":{\"prompt_tokens\":5}}\n\n",
                ]
            ),
            Some(5)
        );
    }
}
