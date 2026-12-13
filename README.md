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

- The estimated prompt exceeds `high_watermark_tokens`. The oldest eligible exchanges are compacted until the estimate falls below `low_watermark_tokens`.
- The branch has been idle longer than `cache_retention_secs`, or its model, instructions, or tools changed. Every eligible exchange is compacted.
- The client sends `x-ctx-reap-advance: <epoch>` naming the current epoch. Every eligible exchange is compacted. A stale epoch does not trigger a boundary.

Each response reports the branch's epoch in `x-ctx-reap-epoch` and the estimated prompt size in `x-ctx-reap-estimated-tokens`.

Token estimates start at about four bytes of request JSON per token. When an upstream response reports `usage`, ctx-reap updates a per-branch ratio between the provider's prompt tokens and its own estimate, so the watermarks track the provider's tokenizer. Each new report moves the ratio halfway toward the observed value, and observations below 0.25 or above 4 are clamped to that range. JSON responses always carry usage. Streamed Chat Completions carry it only when the client sets `stream_options.include_usage`. Streamed Responses carry it in the `response.completed` event. To keep usage readable, ctx-reap drops `Accept-Encoding` from epoch-mode requests, so those responses cross loopback uncompressed. Forks start with their parent's ratio. Branches are scoped to an owner, which is a keyed digest of the `Authorization` header. The optional `x-ctx-reap-conversation` header narrows that scope further. The key is generated on first run at `owner_key_path`, which defaults to `owner.key` beside the database. ctx-reap removes its own headers before forwarding. Responses requests that use `previous_response_id` pass through unchanged.

Branch state is stored in SQLite at `database_path`, which defaults to `$XDG_STATE_HOME/ctx-reap/projections.sqlite3`, so projections survive a restart. The database holds message digests and the projected replacements, never credentials. Branches unused for `retain_branches_secs` (seven days by default) are deleted at startup and then at least hourly. A deleted branch starts again at epoch 0 on its next request.

Set `archive_outputs = true` to keep the exact output each receipt replaces. The receipt then names an opaque `ref_id`, and the archived output is readable only by the owner, and only through branches whose projection contains that receipt. ctx-reap derives the `ref_id` from the owner, the history up to the exchange's tool call, the output's position, and its content, not from the tool-call ID, so a retried or replayed advance reuses the stored record. Archive entries and the new epoch commit in one transaction. If that write fails, ctx-reap forwards the request at the current epoch, without new receipts, and retries the advance on a later request. An archived output stays while any retained branch refers to it, and is deleted once none does. A purged record reads as unavailable. With archiving on, the database contains the original tool outputs, so protect it like the client's history.

## Repository layout

| Path | Responsibility |
| --- | --- |
| [crates/ctx-reap-core](crates/ctx-reap-core) | Deterministic tool history compaction shared by callers |
| [crates/ctx-reap-proxy](crates/ctx-reap-proxy) | Axum server, configuration, and streaming HTTP forwarding |
| [crates/ctx-reap-summarizer](crates/ctx-reap-summarizer) | Reserved crate for summarization backends |
| [crates/ctx-reap-store](crates/ctx-reap-store) | Owner key, SQLite projection store and output archive |
| [bindings/python](bindings/python) | Reserved for PyO3 bindings |
| [bindings/node](bindings/node) | Reserved for napi-rs bindings |
| [benchmarks](benchmarks) | Benchmark scope and measurement criteria |
| [examples](examples) | OpenAI SDK example |

```sh
cargo test --workspace
```
