# ctx-reap

ctx-reap is a local Rust proxy for OpenAI-compatible APIs. It streams upstream responses and can trim large tool results from completed exchanges in the history sent to Chat Completions and Responses requests.

## Run locally

```sh
CTX_REAP_CONFIG=ctx-reap.toml cargo run --bin ctx-reap
```

Point your OpenAI SDK at `http://127.0.0.1:8080/v1` and keep using your provider API key. The proxy forwards the caller's authorization header. Set `upstream_base_url` in [ctx-reap.toml](ctx-reap.toml) to use another OpenAI-compatible provider. Without `CTX_REAP_CONFIG`, the proxy uses the defaults in the sample. Every `/v1/*` route is forwarded, and compaction applies to `POST /v1/chat/completions` and `POST /v1/responses`. Responses requests that rely on `previous_response_id` keep their server-side history, so only the submitted `input` is compacted.

Set `collection.mode = "closed_exchanges"` in the TOML configuration to activate compaction. An exchange is eligible once all declared tool calls have a matching tool result and an assistant text response completes the exchange. Responses `function_call` and `custom_tool_call` items count as tool calls, and reasoning or hosted tool items do not affect eligibility. The most recent `retain_recent_exchanges` closed exchanges that used tools keep their outputs verbatim. In older exchanges, ctx-reap replaces string outputs at or above `min_tool_output_bytes` with a receipt stating the omitted size, preserving message order and tool call IDs.

This mode has no archive. The model cannot see a replaced output again, and its receipt asks it to repeat the tool call when it needs the details. Your client's own history is unchanged, so turning the mode off restores the full context. Each exchange is rewritten once, when it leaves the retained window, which invalidates provider prompt caching from that exchange onward. A larger window keeps more detail but moves that invalidation further back in the prompt.

Compacted routes buffer the request body up to `max_request_bytes`. A rewritten body keeps the original key order and number formatting, though string escapes may be normalized. Other routes and requests with nothing to compact are forwarded byte for byte.

## Observability

When compaction is active, responses from compacted routes carry `x-ctx-reap-receipts` and `x-ctx-reap-omitted-bytes`, including zero values, so benchmarks can attribute savings per request. Each request that issues receipts also logs one line to stderr. Set `RUST_LOG` to adjust verbosity, for example `RUST_LOG=ctx_reap=debug`.

## Repository layout

| Path | Responsibility |
| --- | --- |
| [crates/ctx-reap-core](crates/ctx-reap-core) | Deterministic tool history compaction shared by callers |
| [crates/ctx-reap-proxy](crates/ctx-reap-proxy) | Axum server, configuration, and streaming HTTP forwarding |
| [crates/ctx-reap-summarizer](crates/ctx-reap-summarizer) | Reserved crate for summarization backends |
| [crates/ctx-reap-store](crates/ctx-reap-store) | Reserved crate for SQLite spillover |
| [bindings/python](bindings/python) | Reserved for PyO3 bindings |
| [bindings/node](bindings/node) | Reserved for napi-rs bindings |
| [benchmarks](benchmarks) | Benchmark scope and measurement criteria |
| [examples](examples) | OpenAI SDK example |

```sh
cargo test --workspace
```

## Architecture decisions

The [ADR index](docs/adr/README.md) lists the decisions and their implementation order. The [domain glossary](CONTEXT.md) defines the terms used across the records.
