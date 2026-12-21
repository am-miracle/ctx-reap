# ctx-reap

Long-running agents can resend large tool outputs long after the work that needed them is finished. A verbose test log or API response can take up space in every subsequent prompt.

ctx-reap is a local Rust proxy for OpenAI-compatible APIs. With compaction enabled, it replaces large tool outputs from older, completed exchanges with short receipts before forwarding Chat Completions and Responses requests. It keeps recent tool outputs available to the model, leaves the client's history intact, and streams upstream responses back to the client.

## Run locally

```sh
CTX_REAP_CONFIG=ctx-reap.toml cargo run --bin ctx-reap
```

Point your OpenAI SDK at `http://127.0.0.1:8080/v1` and keep using your provider API key. The proxy forwards the caller's authorization header. Set `upstream_base_url` in [ctx-reap.toml](ctx-reap.toml) to use another OpenAI-compatible provider. Without `CTX_REAP_CONFIG`, the proxy uses the defaults in the sample. Every `/v1/*` route is forwarded, and compaction applies to `POST /v1/chat/completions` and `POST /v1/responses`. Responses requests that rely on `previous_response_id` keep their server-side history, so only the submitted `input` is compacted.

Set `collection.mode = "closed_exchanges"` in the TOML configuration to activate compaction. An exchange is eligible once all declared tool calls have a matching tool result and an assistant text response completes the exchange. Responses `function_call` and `custom_tool_call` items count as tool calls, and reasoning or hosted tool items do not affect eligibility. The most recent `retain_recent_exchanges` closed exchanges that used tools keep their outputs verbatim. In older exchanges, ctx-reap replaces string outputs at or above `min_tool_output_bytes` with a receipt stating the omitted size, preserving message order and tool call IDs.

The receipt asks the model to repeat the tool call if it needs the details. Turning compaction off lets the client send its full history upstream again. When an exchange first falls outside the retained window, replacing its outputs changes the prompt from that point onward and can invalidate the provider's cached prefix. Compaction reduces the amount of history sent upstream. Its effect on cost and latency depends in part on how much of the original prompt the provider would have served from cache.

Compacted routes buffer the request body up to `max_request_bytes`. A rewritten body keeps the original key order and number formatting, though string escapes may be normalized. Other routes and requests with nothing to compact are forwarded byte for byte.

## Epoch mode

Set `collection.mode = "epochs"` to keep the projected history stable between compactions so the provider can keep reusing its cached prefix. ctx-reap tracks each conversation branch by digests of its messages. A request that extends a branch receives the same projection plus its new messages. Compaction happens only at an epoch boundary, when it would save at least `min_reduction_tokens` and one of these holds:

- The estimated prompt exceeds `high_watermark_tokens`. The oldest eligible exchanges are compacted until the estimate falls below `low_watermark_tokens`. The advance must also pay back the cache it gives up within `payback_requests` requests, with the tokens it saves weighted at `cached_token_cost_percent` of the uncached price (10 by default; 100 turns the check off). Past `high_watermark_tokens` plus half the gap between the watermarks, pressure advances regardless.
- The branch has been idle longer than `cache_retention_secs`, or its model, instructions, or tools changed. Every eligible exchange is compacted.
- The client sends `x-ctx-reap-advance: <epoch>` naming the current epoch. Every eligible exchange is compacted. A stale epoch does not trigger a boundary.

Each response reports the branch's epoch in `x-ctx-reap-epoch` and the estimated prompt size in `x-ctx-reap-estimated-tokens`.

An advance makes the request after it reprocess the rebuilt prefix. Set `warm_advances = true` to take that off the client's critical path. The request that triggers a pressure advance is then sent on the previous, cached projection. Once its response has been sent, ctx-reap sends the new projection with a one-token output budget, so the client's next request finds its prefix cached. This sends one extra billed request per pressure advance, and it helps only when the client's next request comes after the warm-up has finished, for example while a tool runs.

Token estimates start at about four bytes of request JSON per token. When an upstream response reports `usage`, ctx-reap updates a per-branch ratio between the provider's prompt tokens and its own estimate, so the watermarks track the provider's tokenizer. Each new report moves the ratio halfway toward the observed value, and observations below 0.25 or above 4 are clamped to that range. JSON responses always carry usage. Streamed Chat Completions carry it only when the client sets `stream_options.include_usage`. Streamed Responses carry it in the `response.completed` event. To keep usage readable, ctx-reap drops `Accept-Encoding` from epoch-mode requests, so those responses cross loopback uncompressed. Forks start with their parent's ratio. Branches are scoped to an owner, which is a keyed digest of the `Authorization` header. The optional `x-ctx-reap-conversation` header narrows that scope further. The key is generated on first run at `owner_key_path`, which defaults to `owner.key` beside the database. ctx-reap removes its own headers before forwarding. Responses requests that use `previous_response_id` pass through unchanged.

Branch state is stored in SQLite at `database_path`, which defaults to `$XDG_STATE_HOME/ctx-reap/projections.sqlite3`, so projections survive a restart. The database holds message digests and the projected replacements, never credentials. Branches unused for `retain_branches_secs` (seven days by default) are deleted at startup and then at least hourly. A deleted branch starts again at epoch 0 on its next request.

Set `archive_outputs = true` to keep the exact output each receipt replaces. The receipt then names an opaque `ref_id`, and the archived output is readable only by the owner, and only through branches whose projection contains that receipt. ctx-reap derives the `ref_id` from the owner, the history up to the exchange's tool call, the output's position, and its content, not from the tool-call ID, so a retried or replayed advance reuses the stored record. Archive entries and the new epoch commit in one transaction. If that write fails, ctx-reap forwards the request at the current epoch, without new receipts, and retries the advance on a later request. An archived output stays while any retained branch refers to it, and is deleted once none does. A purged record reads as unavailable. With archiving on, the database contains the original tool outputs, so protect it like the client's history.

Set `outline_sources = true` as well to send archived source files as outlines instead of bare receipts. An output qualifies only when it is clearly a Python, TypeScript or Rust file: the tool call's arguments name exactly one `.py`, `.pyi`, `.ts`, `.mts`, `.cts`, `.tsx` or `.rs` path without pipes, redirects or chained commands, and the whole output parses with that language's Tree-sitter grammar without a single error. Diffs, logs, truncated reads and line-numbered listings fail that test and get the ordinary receipt. A grammar query finds function and method bodies, and the outline replaces each outermost multi-line body with a marker naming its original lines, such as `{ /* … lines 15-25 */ }` or `...  # lines 15-25`, while imports, types, signatures, decorators, attributes, docstrings and comments outside bodies stay verbatim. Outlines are built only when an epoch advances, within `outline_max_source_bytes` and `outline_max_parse_ms`, and are used only when they are at most three quarters of the source. Because the advance policy chooses a boundary for what plain receipts would save, ctx-reap then turns the costliest outlines back into receipts until the boundary still makes the reduction it was chosen for: `min_reduction_tokens`, and under pressure enough to reach the low watermark. The exact source stays in the archive under the receipt's `ref_id`, and its line numbers match the markers, so `ctx_reap_recall` can fetch any elided line.

Set `summarize_outputs = true`, with `archive_outputs`, to send other archived outputs, such as logs, test runs and command output, as summaries instead of bare receipts. A summary keeps the first and last five lines and every line that reports a failure, such as one containing `error`, `failed`, `panic`, `Traceback`, `exception`, `warning` or `assert`, with one line of context on each side. Each kept line is copied exactly after its original line number, numbered as `ctx_reap_recall` numbers them, and each run of skipped lines becomes a line such as `… lines 6-32`. A failure line that repeats exactly is shown once, followed by how many more identical lines there were. No model is involved, so a summary never contains text the output did not. A summary is at most 2 KiB, skips lines longer than 512 bytes, and is used only when it is at most three quarters of the output. It is built when an epoch advances, and spends from the same budget as outlines: ctx-reap turns summaries back into receipts first, then outlines, costliest first, until the advance still makes the reduction it was chosen for, so a summary never displaces an outline that fits. The `advanced epoch` log line reports how many summaries an advance committed; a warmed advance reports them on its `committed the warmed advance` line instead.

Set `recall_tool = true` as well to let the model read archived outputs back. On Chat Completions requests, ctx-reap appends a `ctx_reap_recall(ref_id, grep_pattern)` function after the caller's tools, starting with a branch's first request so that receipts appearing later do not change the tools section. Requests with `n` greater than 1, or that already define a tool named `ctx_reap_recall`, are forwarded without it, and Responses requests never get it. Archived receipts and outline headers on those branches tell the model to call `ctx_reap_recall` with their `ref_id`. ctx-reap answers recall calls itself with the lines of the archived output that contain the pattern, matched literally and case-sensitively and numbered as in the original. Each answer is bounded by `recall_max_scan_bytes`, `recall_max_lines` and `recall_max_result_tokens`, and bad, cross-branch or purged references come back as short tool results rather than request errors.

The client never sees a recall call. When a response calls only `ctx_reap_recall`, ctx-reap sends the answers upstream in a continuation and returns only the final response, under the first completion's ID and with usage summed across rounds. When the model also calls the caller's tools, the client receives just those calls, and ctx-reap stores the complete assistant message and recall results as an internal turn. The turn replaces the delivered message once the client sends its history back, so the provider sees what the model actually did; a retry that replaces the delivered message drops it. Streamed responses forward content as it arrives, hold each tool call only until its name is known, renumber the caller's calls so their indices stay contiguous, and withhold the final chunk and `[DONE]` until no recall remains. After `recall_max_rounds` rounds, the continuation sets `tool_choice` to `"none"`, so the model answers in text without calling any tool. Each answered call is logged at info level as `answered recall`, with its `ref_id`, outcome and result size.

Set `restore_named_sources = true`, with `archive_outputs`, so that recovering source does not depend on the model calling a tool. When the newest item in a request is a user message, ctx-reap checks it for the path of an archived source file, one that `outline_sources` would recognise. If the message names one, and the projection holds no full copy of that file, ctx-reap appends the exact archived source to the message.
- The whole file is appended if it fits in `restore_max_tokens`.
- Otherwise, ctx-reap appends each function whose declaration names an identifier from the message: a name in backticks, or a word containing an underscore, a digit or an inner capital.
- Each block opens with a `[ctx-reap: ...]` line naming the path and `ref_id`.

The edited message is stored like a recall turn, so later requests repeat it byte for byte and the cached prefix is kept. A file already restored whole is not restored again. It works with both protocols, and each restoration is logged at info level as `restored named sources`.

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
| `protocol` | `chat_completions` or `responses` |
| `items` | The Chat Completions `messages` array or the Responses `input` array |
| `min_output_bytes` | Minimum UTF-8 byte length for a string tool output to be eligible. Use a nonnegative integer. |
| `retain_recent_exchanges` | Number of most recent completed tool exchanges whose outputs stay intact. Use a nonnegative integer. |

An exchange completes when every declared tool call has a matching result and the assistant follows with a text answer. Eligible outputs are replaced only when the receipt is shorter than the original string. The return value is JSON text with the history in `items`, the number of replaced outputs in `receipts`, and the total UTF-8 bytes saved after subtracting receipt lengths in `omitted_bytes`. Pass JSON text directly to preserve integers outside JavaScript's safe integer range.

Invalid JSON or request fields raise `ValueError` in Python and an exception in Node.js. Exception messages may change between releases.

Before publishing, install the [Python wheel](bindings/python) and [Node.js tarball](bindings/node) built for the release platform. Run `python bindings/check.py --node-package /path/to/node_modules/ctx-reap` with the wheel's Python interpreter. The checker runs the same fixtures through Rust and both installed packages.

## Rust tests

```sh
cargo test --workspace
```
