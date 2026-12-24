//! Anthropic Messages histories split into one item per tool result, so each
//! item holds at most one output, as in the OpenAI protocols

use serde_json::Value;

/// how split items map back onto the wire messages they came from
pub(crate) struct Layout(Vec<Piece>);

struct Piece {
    /// the wire message the item came from
    origin: usize,
    /// the `cache_control` taken off the item's content blocks
    breakpoints: Vec<Breakpoint>,
}

struct Breakpoint {
    /// counted without thinking blocks, which projection may strip
    block: usize,
    /// a block inside a tool result's content
    inner: Option<usize>,
    value: Value,
}

fn is_tool_result(block: &Value) -> bool {
    block["type"] == "tool_result"
}

fn is_thinking(block: &Value) -> bool {
    matches!(
        block["type"].as_str(),
        Some("thinking" | "redacted_thinking")
    )
}

/// removes an assistant message's thinking blocks; Anthropic checks each block against
/// the conversation before it, so a block that follows a rewritten message is invalid
pub(crate) fn strip_thinking(message: &mut Value) {
    if message["role"] == "assistant"
        && let Some(blocks) = message["content"].as_array_mut()
    {
        blocks.retain(|block| !is_thinking(block));
    }
}

/// the blocks of a user message that returns tool results, which is split per result
fn tool_result_blocks(message: &Value) -> Option<&Vec<Value>> {
    let blocks = message["content"].as_array()?;
    (message["role"] == "user" && blocks.first().is_some_and(is_tool_result)).then_some(blocks)
}

/// a user message that returns tool results belongs to the agent's turn, even with
/// text the client appended after them
pub(crate) fn returns_tool_results(message: &Value) -> bool {
    tool_result_blocks(message).is_some()
}

fn take_breakpoint(block: &mut Value) -> Option<Value> {
    block.as_object_mut()?.remove("cache_control")
}

/// takes `cache_control` off every content block, including those inside tool
/// results, so a client moving its breakpoint leaves the item unchanged
fn strip_breakpoints(item: &mut Value) -> Vec<Breakpoint> {
    let mut stripped = Vec::new();
    let blocks = item["content"].as_array_mut().into_iter().flatten();
    // the API accepts no breakpoint on a thinking block, so one there is left in place
    for (block, content) in blocks.filter(|block| !is_thinking(block)).enumerate() {
        if let Some(value) = take_breakpoint(content) {
            stripped.push(Breakpoint {
                block,
                inner: None,
                value,
            });
        }
        let inner_blocks = content.get_mut("content").and_then(Value::as_array_mut);
        for (inner, nested) in inner_blocks.into_iter().flatten().enumerate() {
            if let Some(value) = take_breakpoint(nested) {
                stripped.push(Breakpoint {
                    block,
                    inner: Some(inner),
                    value,
                });
            }
        }
    }
    stripped
}

/// splits each user message that starts with a tool result before each further
/// result, and takes the breakpoints off every item
pub(crate) fn split(messages: &[Value]) -> (Vec<Value>, Layout) {
    let mut items = Vec::with_capacity(messages.len());
    let mut layout = Vec::with_capacity(messages.len());
    for (origin, message) in messages.iter().enumerate() {
        let parts = match tool_result_blocks(message) {
            Some(blocks) => {
                let mut parts: Vec<Vec<Value>> = Vec::new();
                for block in blocks {
                    match parts.last_mut() {
                        Some(part) if !is_tool_result(block) => part.push(block.clone()),
                        _ => parts.push(vec![block.clone()]),
                    }
                }
                parts
                    .into_iter()
                    .map(|blocks| {
                        let mut item = message.clone();
                        item["content"] = Value::Array(blocks);
                        item
                    })
                    .collect()
            }
            None => vec![message.clone()],
        };
        for mut item in parts {
            let breakpoints = strip_breakpoints(&mut item);
            items.push(item);
            layout.push(Piece {
                origin,
                breakpoints,
            });
        }
    }
    (items, Layout(layout))
}

/// puts back the breakpoints [`split`] took off; one inside a tool result whose
/// blocks a receipt replaced moves to the result itself
fn restore(item: &mut Value, breakpoints: &[Breakpoint]) {
    for breakpoint in breakpoints {
        let block = item["content"].as_array_mut().and_then(|blocks| {
            blocks
                .iter_mut()
                .filter(|b| !is_thinking(b))
                .nth(breakpoint.block)
        });
        let Some(block) = block else {
            continue;
        };
        let target = match breakpoint.inner {
            Some(inner) if block["content"].get(inner).is_some_and(Value::is_object) => {
                &mut block["content"][inner]
            }
            _ => block,
        };
        if let Some(target) = target.as_object_mut() {
            target.insert("cache_control".into(), breakpoint.value.clone());
        }
    }
}

/// joins the projection of split items back into wire messages: `spans` counts the
/// projected messages each item became, and an item replaced by several, such as a
/// recall turn, keeps them as messages of their own; `None` if the counts do not
/// add up
pub(crate) fn join(items: Vec<Value>, spans: &[usize], layout: &Layout) -> Option<Vec<Value>> {
    if spans.len() != layout.0.len() || spans.iter().sum::<usize>() != items.len() {
        return None;
    }
    let mut items = items.into_iter();
    let mut messages: Vec<Value> = Vec::new();
    let mut previous = None;
    for (&span, piece) in spans.iter().zip(&layout.0) {
        if span != 1 {
            let start = messages.len();
            messages.extend(items.by_ref().take(span));
            // the turn's blocks do not line up with the delivered message's, but its end
            // is where the client's message ends upstream
            if let Some(breakpoint) = piece.breakpoints.last()
                && let Some(last) = messages[start..]
                    .last_mut()
                    .and_then(|message| message["content"].as_array_mut()?.last_mut())
                    .and_then(Value::as_object_mut)
            {
                last.insert("cache_control".into(), breakpoint.value.clone());
            }
            previous = None;
            continue;
        }
        let mut item = items.next()?;
        restore(&mut item, &piece.breakpoints);
        if previous == Some(piece.origin) {
            let message = messages.last_mut().expect("a previous item was joined");
            let (Some(joined), Value::Array(blocks)) =
                (message["content"].as_array_mut(), item["content"].take())
            else {
                return None;
            };
            joined.extend(blocks);
        } else {
            messages.push(item);
        }
        previous = Some(piece.origin);
    }
    Some(messages)
}

/// how many items [`split`] makes of `messages`
pub(crate) fn item_count(messages: &[Value]) -> usize {
    messages
        .iter()
        .map(|message| {
            tool_result_blocks(message).map_or(1, |blocks| {
                blocks.iter().filter(|block| is_tool_result(block)).count()
            })
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn result(id: &str, content: &str) -> Value {
        json!({"type": "tool_result", "tool_use_id": id, "content": content})
    }

    #[test]
    fn splits_before_each_result_and_keeps_trailing_text_with_the_last() {
        let reminder = json!({"type": "text", "text": "<reminder>"});
        let messages = vec![
            json!({"role": "user", "content": "go"}),
            json!({"role": "user", "content": [result("a", "1"), result("b", "2"), reminder]}),
            json!({"role": "user", "content": [{"type": "text", "text": "x"}, result("c", "3")]}),
        ];

        let (items, layout) = split(&messages);

        assert_eq!(
            items,
            vec![
                messages[0].clone(),
                json!({"role": "user", "content": [result("a", "1")]}),
                json!({"role": "user", "content": [result("b", "2"), reminder]}),
                messages[2].clone(),
            ]
        );
        assert_eq!(
            join(items, &vec![1; layout.0.len()], &layout).unwrap(),
            messages
        );
    }

    #[test]
    fn strips_breakpoints_and_restores_them_at_the_same_block() {
        let breakpoint = json!({"type": "ephemeral"});
        let mut marked = result("b", "2");
        marked["cache_control"] = breakpoint.clone();
        let messages = vec![
            json!({"role": "user", "content": [result("a", "1"), marked]}),
            json!({"role": "assistant", "content": [{"type": "text", "text": "ok", "cache_control": breakpoint}]}),
        ];

        let (items, layout) = split(&messages);
        let unmarked = split(&[
            json!({"role": "user", "content": [result("a", "1"), result("b", "2")]}),
            json!({"role": "assistant", "content": [{"type": "text", "text": "ok"}]}),
        ])
        .0;

        assert_eq!(items, unmarked);
        assert_eq!(
            join(items, &vec![1; layout.0.len()], &layout).unwrap(),
            messages
        );
    }

    #[test]
    fn declines_items_that_no_longer_line_up() {
        let messages =
            vec![json!({"role": "user", "content": [result("a", "1"), result("b", "2")]})];
        let (mut items, layout) = split(&messages);
        items.pop();

        assert_eq!(join(items.clone(), &[1, 1], &layout), None);
        assert_eq!(join(items, &[1], &layout), None);
    }

    #[test]
    fn moves_a_breakpoint_inside_a_replaced_result_onto_the_result() {
        let breakpoint = json!({"type": "ephemeral"});
        let messages = vec![json!({"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": "a", "content": [
                {"type": "text", "text": "one"},
                {"type": "text", "text": "two", "cache_control": breakpoint},
            ]},
        ]})];

        let (mut items, layout) = split(&messages);
        assert_eq!(
            items[0]["content"][0]["content"][1],
            json!({"type": "text", "text": "two"})
        );
        assert_eq!(join(items.clone(), &[1], &layout).unwrap(), messages);

        items[0]["content"][0]["content"] = json!("receipt");
        let joined = join(items, &[1], &layout).unwrap();
        assert_eq!(joined[0]["content"][0]["content"], "receipt");
        assert_eq!(joined[0]["content"][0]["cache_control"], breakpoint);
    }

    #[test]
    fn a_breakpoint_follows_its_block_when_thinking_before_it_is_stripped() {
        let breakpoint = json!({"type": "ephemeral"});
        let messages = vec![json!({"role": "assistant", "content": [
            {"type": "thinking", "thinking": "hm", "signature": "s"},
            {"type": "text", "text": "a"},
            {"type": "text", "text": "b", "cache_control": breakpoint},
        ]})];
        let (mut items, layout) = split(&messages);
        strip_thinking(&mut items[0]);

        let joined = join(items, &[1], &layout).unwrap();

        assert_eq!(
            joined[0]["content"],
            json!([
                {"type": "text", "text": "a"},
                {"type": "text", "text": "b", "cache_control": breakpoint},
            ])
        );
    }

    #[test]
    fn keeps_the_messages_an_item_expands_into_as_their_own() {
        let messages = vec![
            json!({"role": "user", "content": "go"}),
            json!({"role": "assistant", "content": [{"type": "text", "text": "done", "cache_control": {"type": "ephemeral"}}]}),
            json!({"role": "user", "content": [result("a", "1"), result("b", "2")]}),
        ];
        let (items, layout) = split(&messages);
        assert_eq!(item_count(&messages), items.len());
        let mut turn = vec![
            json!({"role": "assistant", "content": [{"type": "tool_use", "id": "r", "name": "recall", "input": {}}]}),
            json!({"role": "user", "content": [result("r", "lines")]}),
            items[1].clone(),
        ];
        let mut projected = vec![items[0].clone()];
        projected.extend(turn.iter().cloned());
        projected.extend(items[2..].iter().cloned());

        let joined = join(projected, &[1, 3, 1, 1], &layout).unwrap();

        turn[2] = messages[1].clone();
        let mut expected = vec![messages[0].clone()];
        expected.extend(turn);
        expected.push(messages[2].clone());
        assert_eq!(joined, expected);
    }
}
