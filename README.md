# ctx-reap

ctx-reap is a local Rust proxy for OpenAI-compatible APIs and the Anthropic Messages API. It reduces the tool output that long-running agents resend on every request. Once an older tool exchange is complete, ctx-reap can replace a large output with a short receipt in the request it forwards. Recent tool outputs stay available to the model, the client keeps its original history, and responses can still stream.

## Quickstart

1. From the repository root, copy the [sample configuration](ctx-reap.toml).

   ```sh
   cp ctx-reap.toml ctx-reap.local.toml
   ```

2. In the copy, change the mode under `[collection]` to `"closed_exchanges"`. The sample ships with compaction off.

   ```toml
   [collection]
   mode = "closed_exchanges"
   ```

3. Start the proxy.

   ```sh
   CTX_REAP_CONFIG=ctx-reap.local.toml cargo run --bin ctx-reap
   ```

Point your SDK or agent at `http://127.0.0.1:8080/v1` and keep using your provider's API key. The proxy forwards the authorization header. The sample uses OpenAI as the upstream. To use a different OpenAI-compatible provider, edit `upstream_base_url` in your config.

The [Python SDK example](examples/) makes a streaming request through the proxy. To see compaction on an agent run, look for `compacted request` in the proxy log or a positive `x-ctx-reap-receipts` response header after an older, completed exchange with a large tool output.

## Choose a mode

| `collection.mode` | Behavior |
| --- | --- |
| `off` | Forward requests without compaction. |
| `closed_exchanges` | Compact eligible outputs on each request. Use this to try the proxy without persistent state. |
| `epochs` | Keep a stable projection of the conversation in SQLite and compact at boundaries so requests can reuse the provider's cached prefix between advances. |

Compaction applies to Chat Completions, Responses and Anthropic Messages requests that carry their history. Responses requests chained with `previous_response_id` pass through. By default, outputs under 1 KiB and outputs in the most recent completed tool exchange are kept intact.

Compaction can reduce input tokens. Changing an older part of the prompt can also invalidate the provider's cached prefix, so the effect on cost and latency depends on cache hits. See the [benchmarks](benchmarks/) for measurements and a reproducible workload.

## Recover compacted output

In epoch mode, set `archive_outputs = true` under `[collection.epochs]` to save the original tool outputs in the local SQLite database. Protect that database as you would the client's history. Archiving also enables these options.

| Setting | Behavior |
| --- | --- |
| `outline_sources` | Keep the declarations of eligible Python, TypeScript, and Rust source files and mark where bodies were omitted. |
| `summarize_outputs` | Keep numbered excerpts from logs, test runs, and other outputs using opening, closing, and failure lines. |
| `recall_tool` | Let the model retrieve matching lines from archived outputs. Available on eligible Chat Completions and Anthropic Messages requests. |
| `restore_named_sources` | Restore archived source when a new user message names its path. |

See the [reference](REFERENCE.md) for epoch triggers, storage and retention, eligibility rules, and configuration details.

## Native bindings

The [Python](bindings/python/) and [Node.js](bindings/node/) bindings expose stateless closed-exchange compaction through `compact(request_json)`. See the [binding API and release checks](REFERENCE.md#native-bindings).

## Development

Run the Rust tests with `cargo test --workspace`. See the [repository layout](REFERENCE.md#repository-layout) for the crates and bindings.
