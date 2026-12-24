<h1 align="center">ctx-reap</h1>

<p align="center"><strong>Smaller prompts for long-running agents.</strong></p>

<p align="center">
  A local Rust proxy that replaces bulky tool output from completed exchanges with compact receipts.
</p>

<p align="center">
  <a href="#quickstart"><strong>Quickstart</strong></a> ·
  <a href="#choose-a-mode">Modes</a> ·
  <a href="#benchmark-snapshot">Benchmarks</a> ·
  <a href="REFERENCE.md">Reference</a> ·
  <a href="#native-bindings">Bindings</a>
</p>

```mermaid
flowchart LR
    agent["AGENT HISTORY<br/>Old logs and file reads<br/>+ recent context"]
    proxy["ctx-reap<br/>Compact eligible results"]
    upstream["UPSTREAM REQUEST<br/>Short receipts<br/>+ recent context"]

    agent --> proxy --> upstream

    classDef history fill:#172235,stroke:#61758f,color:#f2f6fc
    classDef compact fill:#164e63,stroke:#22d3ee,color:#ecfeff
    class agent,upstream history
    class proxy compact
```

Your client keeps its full history. ctx-reap rewrites the forwarded request and relays the provider’s response, including streams. It supports **OpenAI Chat Completions**, **OpenAI Responses**, and **Anthropic Messages**. Responses requests that use `previous_response_id` pass through.

## Quickstart

**1. Enable compaction.** From the repository root, copy the [sample config](ctx-reap.toml). In the copy, change `mode` under `[collection]` from `"off"` to `"closed_exchanges"`.

```sh
cp ctx-reap.toml ctx-reap.local.toml
```

```toml
[collection]
mode = "closed_exchanges"
```

**2. Start the proxy.**

```sh
CTX_REAP_CONFIG=ctx-reap.local.toml cargo run --bin ctx-reap
```

**3. Point your SDK at the proxy.** Keep using your provider’s API key.

| Client | SDK `base_url` | Proxy `upstream_base_url` |
| :--- | :--- | :--- |
| OpenAI SDK | `http://127.0.0.1:8080/v1` | `https://api.openai.com/v1` (sample default) |
| Anthropic SDK | `http://127.0.0.1:8080` | `https://api.anthropic.com/v1` |

Try the [streaming Python example](examples/). On an agent run with older, completed tool exchanges, a `compacted request` log entry or a positive `x-ctx-reap-receipts` response header confirms that compaction ran.

## Choose a mode

| Mode | When to use it |
| :--- | :--- |
| `off` | Forward the full history. |
| `closed_exchanges` | Compact eligible outputs on each request without persistent state. |
| `epochs` | Keep a stable projection in SQLite between compactions so the provider can reuse its cached prefix. |

By default, ctx-reap keeps outputs under 1 KiB and preserves the most recent completed tool exchange.

### Keep details available

In epoch mode, set `archive_outputs = true` under `[collection.epochs]` to keep original tool outputs in local SQLite. Protect the database as you would the client’s history.

| Option | What the model can see |
| :--- | :--- |
| `outline_sources` | Declarations from eligible Python, TypeScript, and Rust files, with markers for omitted bodies. |
| `summarize_outputs` | Numbered excerpts from the opening, closing, and failure lines of older outputs. |
| `recall_tool` | Matching lines retrieved from the archive on eligible Chat Completions and Messages requests. |
| `restore_named_sources` | Archived source added when a new user message names its path. |

See the [reference](REFERENCE.md) for eligibility, cache behavior, storage, and tuning.

## Benchmark snapshot

| Six scripted sessions | Compaction off | Compaction on |
| :--- | ---: | ---: |
| Total input tokens | 3.31M | **2.36M · 29% fewer** |
| Task accuracy | 83% | 83% |
| p99 time to first token | 23.5 s | 100.4 s |

In this local Qwen2.5 3B run on llama.cpp, smaller prompts came with higher tail latency. Rewriting older context can invalidate part of the provider’s prompt cache. See the [raw run](benchmarks/results/20261215-155725-qwen2.5-3b-llamacpp/summary.md) and [benchmark workload](benchmarks/).

## Native bindings

[Python](bindings/python/) and [Node.js](bindings/node/) expose stateless compaction through `compact(request_json)`. See the [binding API and release checks](REFERENCE.md#native-bindings).

## Development

Run `cargo test --workspace`. See the [repository layout](REFERENCE.md#repository-layout) for the crates and bindings.
