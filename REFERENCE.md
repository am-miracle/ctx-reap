# ctx-reap reference

See [ctx-reap.toml](ctx-reap.toml) for the configuration settings and defaults. Without `CTX_REAP_CONFIG`, ctx-reap uses those defaults, including compaction off. The proxy forwards all `/v1/*` routes. Only `POST /v1/chat/completions`, `POST /v1/responses` and `POST /v1/messages` (Anthropic Messages) are eligible for compaction.

## Closed-exchange mode

Set `collection.mode = "closed_exchanges"` in the TOML configuration to activate compaction. An exchange is eligible once all declared tool calls have a matching tool result and an assistant text response completes the exchange. Responses `function_call` and `custom_tool_call` items count as tool calls, and reasoning or hosted tool items do not affect eligibility. In Messages, `tool_use` blocks count as tool calls, and each `tool_result` in a user message is a separate output. Text a client appends after the results, such as a reminder, stays part of the tool turn. Server tools and the text and tool calls of assistant messages are never changed. Models with preserved thinking reject a thinking block once anything before it is rewritten, so ctx-reap leaves out the thinking blocks a receipt invalidates. Without state, that is every thinking block from the first receipt through the last closed exchange. Thinking after that was produced against the same receipts and is kept. A result made of several text blocks is measured and archived as their text joined by line breaks, and a result holding an image or document stays whole. The most recent `retain_recent_exchanges` closed exchanges that used tools keep their outputs verbatim. In older exchanges, ctx-reap replaces string outputs at or above `min_tool_output_bytes` when a receipt is shorter than the original. The receipt states the omitted size, and message order and tool call IDs are preserved.

The receipt asks the model to repeat the tool call if it needs the details. Turning compaction off lets the client send its full history upstream again. When an exchange first falls outside the retained window, replacing its outputs changes the prompt from that point onward and can invalidate the provider's cached prefix. Compaction reduces the amount of history sent upstream. Its effect on cost and latency depends in part on how much of the original prompt the provider would have served from cache.

Compacted routes buffer the request body up to `max_request_bytes`. A rewritten body keeps the original key order and number formatting, though string escapes may be normalized. Other routes and requests with nothing to compact are forwarded byte for byte.

## Epoch mode

Set `collection.mode = "epochs"` to keep the projected history stable between compactions so the provider can keep reusing its cached prefix. ctx-reap tracks each conversation branch by digests of its messages. A request that extends a branch receives the same projection plus its new messages. Compaction happens only at an epoch boundary, when it would save at least `min_reduction_tokens` and one of the following conditions holds.

- The estimated prompt exceeds `high_watermark_tokens`. The oldest eligible exchanges are compacted until the estimate falls below `low_watermark_tokens`. The advance must also pay back the cache it gives up within `payback_requests` requests, with the tokens it saves weighted at `cached_token_cost_percent` of the uncached price (10 by default). Set it to 100 to turn the check off. Past `high_watermark_tokens` plus half the gap between the watermarks, pressure advances regardless.
- The branch has been idle longer than `cache_retention_secs`, or its model, instructions, or tools changed. Every eligible exchange is compacted.
- The client sends `x-ctx-reap-advance: <epoch>` naming the current epoch. Every eligible exchange is compacted. A stale epoch does not trigger a boundary.

Each response reports the branch's epoch in `x-ctx-reap-epoch` and the estimated prompt size in `x-ctx-reap-estimated-tokens`.

An advance rebuilds part of the prompt, and the provider may need to process that part again. Set `warm_advances = true` to warm the new prefix after replying to the client. The request that triggers a pressure advance is then sent on the previous, cached projection. Once its response has been sent, ctx-reap sends the new projection with a one-token output budget, so the provider can cache it before the client's next request. This sends one extra billed request per pressure advance, and it helps only when the client's next request comes after the warm-up has finished, for example while a tool runs.

Token estimates start at about four bytes of request JSON per token. When an upstream response reports `usage`, ctx-reap updates a per-branch ratio between the provider's prompt tokens and its own estimate, so the watermarks track the provider's tokenizer. Each new report moves the ratio halfway toward the observed value, and observations below 0.25 or above 4 are clamped to that range. JSON responses can report usage in the response body. Streamed Chat Completions carry it only when the client sets `stream_options.include_usage`. Streamed Responses carry it in the `response.completed` event, and streamed Messages in the `message_start` event. For Messages, prompt tokens include cache reads and writes. To keep usage readable, ctx-reap drops `Accept-Encoding` from epoch-mode requests, so those responses cross loopback uncompressed. Forks start with their parent's ratio.

Branches are scoped to an owner, which is a keyed digest of the `Authorization` header, or of `x-api-key` when `Authorization` is absent. The optional `x-ctx-reap-conversation` header narrows that scope further. The key is generated on first run at `owner_key_path`, which defaults to `owner.key` beside the database. ctx-reap removes its own headers before forwarding. Responses requests that use `previous_response_id` pass through unchanged. Messages branches ignore `cache_control` when comparing messages, so moving a breakpoint does not fork a branch, and the client's breakpoints are kept on the projected messages. A Messages warm-up is skipped when extended thinking has a token budget, and the advance still commits. Each advance also strips the thinking blocks between its first override and the end of the request that committed it, and later requests leave them out too, so the projected prefix stays stable. Thinking the model produces afterwards is kept. A deferred advance stays uncommitted when a streamed response carries an error event after its `200` status or ends before its final event (`[DONE]`, `message_stop`, `response.completed` or `response.incomplete`). A provider that never sends that event therefore never commits a deferred advance.

Branch state is stored in SQLite at `database_path`, which defaults to `$XDG_STATE_HOME/ctx-reap/projections.sqlite3` (under `~/.local/state` when `XDG_STATE_HOME` is unset), so projections survive a restart. The database holds message digests and the projected replacements, never credentials. Branches unused for `retain_branches_secs` (seven days by default) are deleted at startup and then at least hourly. A deleted branch starts again at epoch 0 on its next request.

### Archive storage

Set `archive_outputs = true` to keep the exact output each receipt replaces. The receipt then names an opaque `ref_id`, and the archived output is readable only by the owner, and only through branches whose projection contains that receipt. ctx-reap derives the `ref_id` from the owner, the history up to the exchange's tool call, the output's position, and its content. A retried or replayed advance reuses the stored record.

Archive entries and the new epoch commit in one transaction. If that write fails, ctx-reap forwards the request at the current epoch, without new receipts, and retries the advance on a later request. An archived output stays while any retained branch refers to it, and is deleted once none does. A purged record reads as unavailable. With archiving on, the database contains the original tool outputs, so protect it like the client's history.

### Source outlines

Set `outline_sources = true` as well to send archived source files as outlines instead of bare receipts. The tool call's arguments must name exactly one `.py`, `.pyi`, `.ts`, `.mts`, `.cts`, `.tsx` or `.rs` path, with no pipes, redirects or chained commands. The whole output must parse cleanly with that language's Tree-sitter grammar. Diffs, logs, truncated reads and line-numbered listings fail that test and get the ordinary receipt. A grammar query finds function and method bodies, and the outline replaces each outermost multi-line body with a marker naming its original lines, such as `{ /* … lines 15-25 */ }` or `...  # lines 15-25`, while imports, types, signatures, decorators, attributes, docstrings and comments outside bodies stay verbatim.

Outlines are built only when an epoch advances, within `outline_max_source_bytes` and `outline_max_parse_ms`, and are used only when they are at most three quarters of the source. The advance policy chooses a boundary based on what plain receipts would save. ctx-reap drops the costliest outlines until the advance meets its savings target. The exact source stays in the archive under the receipt's `ref_id`, and its line numbers match the markers, so `ctx_reap_recall` can fetch any elided line.

### Output summaries

Set `summarize_outputs = true`, with `archive_outputs`, to send other archived outputs, such as logs, test runs and command output, as summaries instead of bare receipts. Within its byte budget, a summary selects from the first and last five lines and lines that report a failure, such as one containing `error`, `failed`, `panic`, `Traceback`, `exception`, `warning` or `assert`, with one line of context on each side. Each kept line is copied exactly after its original line number, numbered as `ctx_reap_recall` numbers them, and each run of skipped lines becomes a line such as `… lines 6-32`.

A failure line that repeats exactly is shown once, followed by how many more identical lines there were. The summaries use exact excerpts and generated omission markers, without a model. The excerpt body is at most 2 KiB, skips lines longer than 512 bytes, and is used only when it is at most three quarters of the output.

Summaries are built at epoch advances and share the outlines budget. To meet the advance's savings target, ctx-reap drops summaries first, then outlines, starting with the costliest of each. Summary counts appear in the `advanced epoch` log or, for a warmed advance, in `committed the warmed advance`.

### Recall

Set `recall_tool = true` as well to let the model read archived outputs back. On Chat Completions and Anthropic Messages requests, ctx-reap appends a `ctx_reap_recall(ref_id, grep_pattern)` function after the caller's tools, starting with a branch's first request so that receipts appearing later do not change the tools section. Requests with `n` greater than 1, or that already define a tool named `ctx_reap_recall`, are forwarded without it, and Responses requests never get it.

Archived receipts and outline headers on those branches tell the model to call `ctx_reap_recall` with their `ref_id`. ctx-reap answers recall calls itself with the lines of the archived output that contain the pattern, matched literally and case-sensitively and numbered as in the original. Each answer is bounded by `recall_max_scan_bytes`, `recall_max_lines` and `recall_max_result_tokens`, and bad, cross-branch or purged references come back as short tool results rather than request errors.

The client never sees a recall call. When a response calls only `ctx_reap_recall`, ctx-reap sends the answers upstream in a continuation and returns only the final response, under the first completion's ID and with usage summed across rounds. When the model also calls the caller's tools, the client receives just those calls, and ctx-reap stores the complete assistant message and recall results as an internal turn. When the client sends its history back, the internal turn replaces the delivered message so the provider sees the complete sequence. If a retry replaces the delivered message, ctx-reap drops the internal turn.

Streamed responses forward content as it arrives, hold each tool call only until its name is known, renumber the caller's calls so their indices stay contiguous, and withhold the final chunk and `[DONE]` until no recall remains. After `recall_max_rounds` rounds, the continuation sets `tool_choice` to `"none"` (`{"type": "none"}` for Messages), so the model answers in text without calling any tool.

Messages responses carry recall calls as `tool_use` blocks and receive their answers as `tool_result` blocks in one user message. A stream sends one `message_start`, numbers the client's content blocks contiguously across rounds, and holds `message_delta` and `message_stop` until no recall remains. The continuation repeats each round's thinking blocks with their signatures. A recall call in a round that stopped for any reason other than `tool_use`, such as `max_tokens`, is not answered, and the client receives the round's other blocks and its stop reason. When the model also calls the caller's tools, the internal turn ends with a user message of recall results, and the client's own results follow in a second user message, which the Messages API combines into one turn. Each answered call is logged at info level as `answered recall`, with its `ref_id`, outcome and result size.

### Source restoration

Set `restore_named_sources = true`, with `archive_outputs`, so that recovering source does not depend on the model calling a tool. When the newest item in a request is a user message, ctx-reap checks it for the path of an archived source file, one that `outline_sources` would recognise. If the message names one, and the projection holds no full copy of that file, ctx-reap appends the exact archived source to the message.

- The whole file is appended if it fits in `restore_max_tokens`.
- Otherwise, ctx-reap appends each function whose declaration names an identifier from the message. Identifiers are backtick-quoted names or words containing an underscore, a digit or an inner capital.
- Each block opens with a `[ctx-reap: ...]` line naming the path and `ref_id`.

The edited message is stored like a recall turn, so later requests repeat it byte for byte and the cached prefix is kept. A file already restored whole is not restored again. It works with every protocol, and each restoration is logged at info level as `restored named sources`.

## Repository layout

| Path | Responsibility |
| --- | --- |
| [crates/ctx-reap-core](crates/ctx-reap-core) | Deterministic tool history compaction shared by callers |
| [crates/ctx-reap-proxy](crates/ctx-reap-proxy) | Axum server, configuration, and streaming HTTP forwarding |
| [crates/ctx-reap-summarizer](crates/ctx-reap-summarizer) | Summaries of archived tool output from exact first, last and failure lines |
| [crates/ctx-reap-store](crates/ctx-reap-store) | Owner key, SQLite projection store and output archive |
| [bindings/python](bindings/python) | PyO3 bindings for closed-exchange compaction |
| [bindings/node](bindings/node) | napi-rs bindings for closed-exchange compaction |
| [benchmarks](benchmarks) | Benchmark scope and measurement criteria |
| [examples](examples) | OpenAI SDK example |

## Native bindings

The v0.1 Python and Node.js bindings expose stateless closed-exchange compaction. The proxy provides epoch state, archiving, and recall.

Call `compact(request_json)` with a JSON object encoded as text. All four fields are required.

| Field | Meaning |
| --- | --- |
| `protocol` | `chat_completions`, `responses` or `messages` |
| `items` | The Chat Completions `messages` array, the Responses `input` array or the Anthropic Messages `messages` array |
| `min_output_bytes` | Minimum UTF-8 byte length for a string tool output to be eligible. Use a nonnegative integer. |
| `retain_recent_exchanges` | Number of most recent completed tool exchanges whose outputs stay intact. Use a nonnegative integer. |

An exchange completes when every declared tool call has a matching result and the assistant follows with a text answer. Eligible outputs are replaced only when the receipt is shorter than the original string. The return value is JSON text with the history in `items`, the number of replaced outputs in `receipts`, and the total UTF-8 bytes saved after subtracting receipt lengths in `omitted_bytes`. Pass JSON text directly to preserve integers outside JavaScript's safe integer range.

Invalid JSON or request fields raise `ValueError` in Python and an exception in Node.js. Exception messages may change between releases.

Before publishing, install the [Python wheel](bindings/python) and [Node.js tarball](bindings/node) built for the release platform. Run `python bindings/check.py --node-package /path/to/node_modules/ctx-reap` with the wheel's Python interpreter. The checker runs the same fixtures through Rust and both installed packages.
