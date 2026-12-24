//! Replays Anthropic Messages agent runs request by request through stateless
//! compaction. A thinking block is valid only while everything before it matches what
//! the provider saw when it produced the block, so every block ctx-reap forwards must
//! still have that exact prefix.

use std::collections::HashMap;

use ctx_reap_core::{Policy, compact_messages};
use serde_json::{Value, json};

struct Run {
    policy: Policy,
    history: Vec<Value>,
    /// per thinking signature, the projected messages and earlier blocks before it
    produced: HashMap<String, (Vec<Value>, Vec<Value>)>,
    next_id: usize,
    stripped: usize,
    kept_after_receipt: usize,
}

fn thinking(message: &Value) -> impl Iterator<Item = (usize, &Value)> {
    message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .filter(|(_, block)| block["type"] == "thinking")
}

fn is_receipt(message: &Value) -> bool {
    message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|block| {
            block["content"]
                .as_str()
                .is_some_and(|text| text.starts_with("[ctx-reap: "))
        })
}

impl Run {
    fn new(retain_recent_exchanges: usize) -> Self {
        Self {
            policy: Policy {
                min_output_bytes: 100,
                retain_recent_exchanges,
            },
            history: Vec::new(),
            produced: HashMap::new(),
            next_id: 0,
            stripped: 0,
            kept_after_receipt: 0,
        }
    }

    fn id(&mut self) -> String {
        self.next_id += 1;
        format!("t{}", self.next_id)
    }

    /// forwards the history and checks every thinking block in the projection
    fn request(&mut self) -> Vec<Value> {
        let mut projected = self.history.clone();
        compact_messages(&mut projected, self.policy);
        assert_eq!(projected.len(), self.history.len());
        let mut receipt_seen = false;
        for (index, message) in projected.iter().enumerate() {
            receipt_seen |= is_receipt(message);
            for (block, think) in thinking(message) {
                let signature = think["signature"].as_str().unwrap();
                let (prefix, earlier) = &self.produced[signature];
                assert_eq!(
                    &projected[..index],
                    prefix.as_slice(),
                    "thinking {signature} is forwarded after a prefix it was not produced against"
                );
                assert_eq!(
                    &message["content"].as_array().unwrap()[..block],
                    &earlier[..]
                );
                if receipt_seen {
                    self.kept_after_receipt += 1;
                }
            }
        }
        self.stripped += self.history.iter().flat_map(thinking).count()
            - projected.iter().flat_map(thinking).count();
        projected
    }

    /// one provider response, which a client may store as several assistant messages
    fn respond(&mut self, messages: Vec<Value>) {
        let mut prefix = self.request();
        for message in messages {
            for (block, think) in thinking(&message) {
                let earlier = message["content"].as_array().unwrap()[..block].to_vec();
                self.produced.insert(
                    think["signature"].as_str().unwrap().to_owned(),
                    (prefix.clone(), earlier),
                );
            }
            prefix.push(message.clone());
            self.history.push(message);
        }
    }

    fn thought(&mut self) -> Value {
        let signature = self.id();
        json!({"type": "thinking", "thinking": format!("reasoning {signature}"), "signature": signature})
    }
}

fn output(big: bool) -> String {
    if big { "x".repeat(300) } else { "ok".into() }
}

/// a deterministic generator, so a failing seed can be replayed
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }

    fn chance(&mut self) -> bool {
        self.below(2) == 0
    }
}

fn agent_run(seed: u64, retain: usize) -> Run {
    let mut rng = Lcg(seed);
    let mut run = Run::new(retain);
    for turn in 0..1 + rng.below(5) {
        run.history
            .push(json!({"role": "user", "content": format!("task {turn}")}));
        for _ in 0..rng.below(4) {
            let calls: Vec<String> = (0..1 + rng.below(2)).map(|_| run.id()).collect();
            let uses: Vec<Value> = calls
                .iter()
                .map(
                    |id| json!({"type": "tool_use", "id": id, "name": "read", "input": {"id": id}}),
                )
                .collect();
            let think = run.thought();
            let text = rng
                .chance()
                .then(|| json!({"type": "text", "text": "Checking."}));
            match (text, rng.chance()) {
                // a client storing the text and the calls as separate messages
                (Some(text), true) => run.respond(vec![
                    json!({"role": "assistant", "content": [think, text]}),
                    json!({"role": "assistant", "content": uses}),
                ]),
                (text, _) => {
                    let mut content = vec![think];
                    content.extend(text);
                    content.extend(uses);
                    run.respond(vec![json!({"role": "assistant", "content": content})]);
                }
            }
            let mut results: Vec<Value> = calls
                .iter()
                .map(|id| json!({"type": "tool_result", "tool_use_id": id, "content": output(rng.below(3) > 0)}))
                .collect();
            if rng.chance() {
                results.push(json!({"type": "text", "text": "<system-reminder>files changed</system-reminder>"}));
            }
            run.history
                .push(json!({"role": "user", "content": results}));
        }
        // some turns end without an answer when the user interrupts
        if rng.below(4) > 0 {
            let think = run.thought();
            let answer = json!({"type": "text", "text": format!("answer {turn}")});
            if rng.chance() {
                run.respond(vec![
                    json!({"role": "assistant", "content": [think]}),
                    json!({"role": "assistant", "content": [answer]}),
                ]);
            } else {
                run.respond(vec![
                    json!({"role": "assistant", "content": [think, answer]}),
                ]);
            }
        }
    }
    run.history
        .push(json!({"role": "user", "content": "anything else?"}));
    run.request();
    run
}

#[test]
fn every_forwarded_thinking_block_keeps_the_prefix_it_was_produced_against() {
    let (mut stripped, mut kept) = (0, 0);
    for seed in 0..400 {
        for retain in 0..3 {
            let run = agent_run(seed, retain);
            stripped += run.stripped;
            kept += run.kept_after_receipt;
        }
    }
    // the replay must exercise both sides of the cutoff to mean anything
    assert!(stripped > 0 && kept > 0, "stripped {stripped}, kept {kept}");
}

#[test]
fn the_request_that_first_replaces_an_output_strips_thinking_produced_against_it() {
    for retain in 0..2 {
        let mut run = Run::new(retain);
        for turn in 0..=retain {
            let id = run.id();
            run.history
                .push(json!({"role": "user", "content": format!("task {turn}")}));
            let think = run.thought();
            run.respond(vec![json!({"role": "assistant", "content": [
                think,
                {"type": "tool_use", "id": id, "name": "read", "input": {}},
            ]})]);
            run.history.push(json!({"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": id, "content": output(true)},
            ]}));
            // the first request forwards the full output and receives this thinking
            let think = run.thought();
            run.respond(vec![json!({"role": "assistant", "content": [
                think,
                {"type": "text", "text": "done"},
            ]})]);
        }
        run.history.push(json!({"role": "user", "content": "next"}));

        let projected = run.request();

        assert!(projected.iter().any(is_receipt), "retain {retain}");
        assert!(run.stripped > 0, "retain {retain}");
    }
}
