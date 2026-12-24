# Benchmarks

`run.py` compares ctx-reap with compaction off and on. Both arms run the same release binary, prompts, model and upstream settings. The only difference is `collection.mode`: `off`, or `epochs` with archiving, source outlines and the recall tool. The script needs only the Python standard library.

```sh
python3 benchmarks/run.py                      # local Ollama, llama3.2
python3 benchmarks/run.py --sessions 18 --repeats 2
python3 benchmarks/run.py --reads 40 --high-watermark 14000 --low-watermark 8400 --min-reduction 2000 \
    --warm-advances --tool-seconds 15
python3 benchmarks/run.py --upstream https://api.openai.com/v1 --model gpt-4.1-mini \
    --api-key-env OPENAI_API_KEY --reads 40 --sessions 18 --high-watermark 14000 --low-watermark 5600 \
    --min-reduction 2000 --cached-cost 25 --price-input 0.40 --price-cached 0.10 --price-output 1.60
python3 benchmarks/run.py --protocol messages --upstream https://api.anthropic.com/v1 \
    --model claude-haiku-5-5 --api-key-env ANTHROPIC_API_KEY
```

`--protocol messages` sends the same sessions as Anthropic Messages requests, with the system prompt in `system`, parallel results in one user message, and the key in `x-api-key`. Like an agent client, it marks cache breakpoints after the system prompt and on the newest block, and it sends no `temperature`, which current Claude models reject. Prompt tokens then include cache reads and writes, and cached tokens are cache reads.

A request that fails, including with an error event mid-stream or a stream that ends before `[DONE]` or `message_stop`, stops the run rather than counting as a response.

`--arms on` runs only the compaction-on arm, for comparing settings that do not affect the off arm, such as `--no-recall`, which removes `ctx_reap_recall`.

The script builds `target/release/ctx-reap` (or uses `--binary`). For each arm it starts the proxy on a free port with its own temporary database. It then replays the sessions over streaming Chat Completions, or Messages with `--protocol messages`, and writes `summary.md`, `summary.json`, `sessions.json` and the proxy logs to `benchmarks/results/<time>-<model>/`. Repeats alternate the order of the arms.

## Workload

`workload.py` generates deterministic sessions from `--seed`. Each session replays a scripted agent transcript with three source reads (Python, Rust, TypeScript) and one test run. Each read or run is closed by a short assistant reply. A request goes upstream after every tool result, so the context grows in steps the way it does for a real agent. These step requests are capped at `--step-tokens`, and their replies are replaced by the scripted ones.

The final user turn asks a question whose answer is in an earlier output. The model may then call `read_file` and `run_command`, which the harness answers from the session's files, for up to `--max-tool-rounds` rounds. With compaction on, the proxy can also answer `ctx_reap_recall` itself. Questions rotate through three kinds:

| Kind | Answer lives in | What compaction does to it |
|---|---|---|
| `body` | a value assigned inside a function body | the outline elides the body |
| `signature` | a parameter default | the outline keeps the signature |
| `log` | an error code in the test output | a plain receipt replaces the whole output |

Every value is a four-digit number that occurs once in the session. An answer counts as correct only if the expected value is the only four-digit value in it.

## Metrics

- **Input tokens:** `usage.prompt_tokens` reported upstream for every request, including the requests made while answering.
- **Cached tokens:** `usage.prompt_tokens_details.cached_tokens`, when the provider reports it.
- **Time to first token:** measured at the client, from sending the request to the first streamed chunk that carries content or a tool call. Reported as p50, p95, p99 and the sum over every request in the arm. `--tool-seconds` pauses before each request that follows a tool result, as if the tool ran, so that warm-ups can finish. It applies only with compaction on: with it off nothing runs in the pause, so it would not change the measurements.
- **Binary size:** `target/release/ctx-reap` as built, and a stripped copy.
- **Task accuracy:** share of sessions answered correctly, overall and by question kind.
- **Epoch advances:** counted from the proxy log.
- **Warm-ups:** requests that cached the new prefix after an advance with `--warm-advances`, from the proxy log.
- **Estimated cost:** with `--price-input`, `--price-cached` and `--price-output` in US dollars per million tokens. It counts uncached input, cached input and output tokens for every request, including warm-ups, whose usage the proxy logs. Check the provider's current prices.
- **Messages with restored sources:** user messages that `restore_named_sources` extended, from the proxy log. It is on by default with compaction on; `--no-restore-sources` turns it off.
- **Outputs sent as summaries:** archived outputs that `summarize_outputs` sent as their exact first, last and failure lines, from the proxy's `advanced epoch` and `committed the warmed advance` log lines, so a warmed advance that is never committed is not counted. It is off unless `--summarize-outputs` is passed.
- **Recalls:** `ctx_reap_recall` calls the proxy answered, from its `answered recall` log lines, by outcome. These never reach the client, so tool rounds alone cannot show them.

## Limits of the default setup

The defaults target a local Ollama model, so a run costs nothing. Ollama serves `llama3.2` with a 4096-token context and silently truncates longer prompts. The workload therefore keeps the uncompacted context below about 3000 tokens and lowers the watermarks to match: 2000 high, 1000 low, 300 minimum reduction. Absolute savings at this scale are smaller than in long agent sessions.

Time to first token on a laptop GPU is dominated by prompt processing. It reflects how compaction affects prefill and prefix caching, not the proxy's own overhead.

Use a hosted model with production-sized watermarks for numbers that transfer to real workloads.

## Results

### llama3.2 (3B) on Ollama 0.40.3, Apple M1, 8 GB

Run of 2026-12-13 at commit `dd8b35a`: 18 sessions, 2 repeats, defaults otherwise. The release binary is 16,306,160 bytes, or 14,130,888 bytes stripped.

| Metric | Compaction off | Compaction on |
|---|---|---|
| Sessions / requests | 36 / 202 | 36 / 215 |
| Input tokens (sum) | 334,454 | 283,462 |
| Input tokens (largest request) | 2,794 | 2,181 |
| Cached tokens (sum) | 245,298 | 157,755 |
| Cache hit ratio | 73.3% | 55.7% |
| TTFT p50 (ms) | 5449.1 | 5815.8 |
| TTFT p95 (ms) | 10410.7 | 16586.4 |
| TTFT p99 (ms) | 14284.5 | 28489.3 |
| Task accuracy | 78% | 97% |
| Accuracy: body | 33% | 100% |
| Accuracy: signature | 100% | 100% |
| Accuracy: log | 100% | 92% |
| Tool rounds while answering | 22 | 35 |
| Epoch advances | 0 | 36 |

How to read it:

- **Input tokens:** compaction cut input tokens by 15% overall, and the largest request by 22%. Each session advanced one epoch.
- **Caching:** cached tokens fell from 73% to 56% of input. Each advance rewrites the prefix once, so the request after it is processed almost from scratch.
- **Time to first token:** those uncached requests are the slow tail. The median moved little (5.4 s to 5.8 s), but p95 and p99 grew from 10.4 s and 14.3 s to 16.6 s and 28.5 s. With a 4096-token context the savings are too small to repay the cache miss within one session. Longer sessions with production watermarks are where this trade is meant to pay off.
- **Accuracy:** read with care. At temperature 0 both repeats gave identical answers, so there are 18 independent sessions per arm.
  - Every miss with compaction off is a `body` question where the model printed a pseudo tool call as text instead of answering. That is a 3B-model formatting failure with all the content in context, not lost information.
  - With compaction on, the elision marker led the model to re-read the file first, which avoided that failure.
  - The one miss with compaction on is a `log` question, answered with a malformed command after a plain receipt.
  - This does not show that compaction improves accuracy in general. It shows that, on this workload, elided bodies and receipts were recovered through tool calls. That took 35 answering rounds against 22.

### llama3.2 (3B), long sessions at a 32k context

Run of 2026-12-14 on the same machine. Ollama ran with `OLLAMA_CONTEXT_LENGTH=32768`, `OLLAMA_FLASH_ATTENTION=1` and `OLLAMA_KV_CACHE_TYPE=q8_0`; without the 8-bit KV cache only 22 of 29 layers fit on the GPU. Settings: `--reads 40 --sessions 6 --high-watermark 14000 --low-watermark 8400 --min-reduction 2000`, which keep the default 0.6 low-to-high ratio and minimum reduction. The release binary, built with LTO and stripped, is 12,641,840 bytes.

| Metric | Compaction off | Compaction on |
|---|---|---|
| Sessions / requests | 6 / 254 | 6 / 254 |
| Input tokens (sum) | 2,801,321 | 2,082,822 |
| Input tokens (largest request) | 21,606 | 13,961 |
| Uncached input tokens (sum) | 124,802 | 194,411 |
| Cache hit ratio | 95.5% | 90.7% |
| TTFT p50 (ms) | 5264.9 | 3575.3 |
| TTFT p95 (ms) | 9258.7 | 24414.7 |
| TTFT p99 (ms) | 11593.8 | 47371.4 |
| TTFT sum (s) | 1402 | 1588 |
| Task accuracy | 83% | 33% |
| Epoch advances | 0 | 12 |
| Recalls answered by the proxy | 0 | 0 |

How to read it:

- **Advances:** every session advanced twice, at the 27th and 40th request. Each advance saved 5,700 to 6,150 tokens per later request and rebuilt a prefix of about 7,400 tokens. Only 118 tokens stayed cached after the first advance and about 2,000 after the second.
- **Latency:** the request after each advance took 27 to 85 s to the first token. These 12 requests are the p95 and p99 tail. Between advances, requests were faster than without compaction (3.5 s against 5.6 s on average after the second advance), but not by enough to repay the rebuild. Total time to first token rose by 13%.
- **Cost on a hosted provider:** if cached tokens cost 10% of uncached ones, compaction comes out about 2% cheaper (383k against 392k uncached-equivalent tokens). It cut input tokens by 26%, but nearly all of the cut tokens would have been cached.
- **Accuracy:** with compaction on, every `body` and `signature` question was missed. The model neither recalled nor re-read the file; it answered with a value from another file. With compaction off it answered from its context. That workload reused function names across files. The run below has unique names and still misses every one of these questions, so the collisions were not the cause. `log` questions were all re-run and answered correctly in both arms.

### llama3.2 (3B), long sessions with warm-ups

Run of 2026-12-14, with the same Ollama settings as above. This run differs from it in four ways:
- function names are unique within a session;
- receipts and outlines name `ctx_reap_recall`;
- the payback check of [ADR 0006](../docs/adr/0006-advance-under-pressure-only-when-it-pays-back.md) is in force, with its defaults;
- `--warm-advances --tool-seconds 15` is set.

The release binary is 12,674,960 bytes.

| Metric | Compaction off | Compaction on |
|---|---|---|
| Sessions / requests | 6 / 254 | 6 / 254 |
| Input tokens (sum) | 2,805,254 | 2,203,338 |
| Input tokens (largest request) | 21,648 | 14,535 |
| Uncached input tokens (sum) | 124,981 | 125,710 |
| Cache hit ratio | 95.5% | 94.3% |
| TTFT p50 (ms) | 7019.4 | 4679.1 |
| TTFT p95 (ms) | 14393.4 | 19551.7 |
| TTFT p99 (ms) | 17288.8 | 72846.1 |
| TTFT sum (s) | 1943 | 2056 |
| Task accuracy | 83% | 33% |
| Epoch advances | 0 | 9 |
| Warm-ups after advances | 0 | 8 |
| Recalls answered by the proxy | 0 | 0 |

How to read it:

- **Payback check:** every advance passed it. At these watermarks an advance saves about 5,900 tokens and rebuilds about 7,400. With cached tokens at 10% of the uncached price, it repays within 12 requests, inside the 20-request horizon.
- **Warm-ups move the rebuild; they do not remove it.** The uncached tokens in the table exclude the warm-up requests, which the proxy sends itself. Those add one rebuilt prefix per warm-up, 60k to 70k tokens in all, so the prefill work is the same as in the run above.
- **The tail is still there.** Each warm-up took 44 s to 3 min: this machine prefills about 150 tokens/s, and less when memory is tight. That is much longer than the 15 s tool pause. Ollama serves one request at a time, so the next request queued behind the warm-up. It then found its prefix cached (7,200 to 7,400 tokens), but still waited 28 to 164 s for its first token. A warm-up hides the rebuild only when the gap between requests is longer than the prefill. That holds for a hosted provider with fast prefill and real tool latency, not for a laptop GPU.
- **Local prices:** on local hardware, cached tokens cost almost nothing in time, and only prefill counts. Setting `cached_token_cost_percent` to 1 or 2 makes the payback check hold pressure advances until the ceiling (16,800 tokens here), which is the setting to use against a local model. This run did not measure it.
- **Accuracy:** unchanged from the run above. With compaction on, every `body` and `signature` question was missed again, and nothing was recalled. At this context length llama3.2 produced no real tool calls in either arm. It printed a call as text, such as `{"name": "load_journal", "parameters": {"spread": "5039"}}`. With compaction off, that text contained the right value from context. With compaction on, the body had been elided to an outline, so the value was invented. The recall hint cannot help a model that does not make tool calls. Measuring whether it helps needs a model that does.


### qwen2.5 (3B), long sessions with restored sources

Run of 2026-12-15 on the same machine and Ollama settings, with `qwen2.5:3b`, which makes real tool calls. Settings: `--reads 40 --sessions 6 --high-watermark 14000 --low-watermark 5600 --min-reduction 2000 --cached-cost 2`. `restore_named_sources` is on, and warm-ups are off. Cost is estimated at gpt-4.1-mini prices ($0.40, $0.10 and $1.60 per million uncached input, cached input and output tokens), applied to the token counts Ollama reported. Raw data is in [results/20261215-133025-qwen2.5_3b](results/20261215-133025-qwen2.5_3b).

| Metric | Compaction off | Compaction on |
|---|---|---|
| Estimated cost (USD) | 0.3739 | 0.2864 |
| Input tokens (sum) | 3,270,914 | 2,309,122 |
| Input tokens (largest request) | 24,875 | 17,981 |
| Uncached input tokens (sum) | 143,043 | 171,770 |
| Cache hit ratio | 95.6% | 92.6% |
| TTFT p50 (ms) | 6538.2 | 7638.3 |
| TTFT p95 (ms) | 12090.8 | 18030.7 |
| TTFT p99 (ms) | 16024.5 | 47955.8 |
| TTFT sum (s) | 1737 | 2458 |
| Task accuracy | 50% | 67% |
| Accuracy: body | 50% | 100% |
| Accuracy: signature | 50% | 100% |
| Accuracy: log | 50% | 0% |
| Epoch advances | 0 | 6 |
| Messages with restored sources | 0 | 4 |
| Recalls answered by the proxy | 0 | 0 |

How to read it:

- **Restored sources:** every `body` and `signature` question named a file whose body had been elided, and every one was restored and answered correctly. That is 4 of 4, against 0 of 8 in the two long llama3.2 runs. With compaction off, the model missed half of these questions at 22k to 25k tokens of context, answering `1870` and `1` without re-reading the file.
- **Advances:** at a cached cost of 2%, the payback check held every advance until the ceiling of 18,200 tokens. Each session then advanced once, saving about 11,200 tokens per later request. The largest request fell by 28%.
- **Cost:** at gpt-4.1-mini prices, compaction was 23% cheaper. The uncached tokens it added (one rebuilt prefix per session) cost less than the cached tokens it removed from every later request.
- **Latency:** the request right after each advance reprocessed about 5,100 tokens. On this machine that took 41 to 100 s, which is the p99 tail and most of the 41% rise in total time to first token. On a hosted provider, prefilling 5,000 tokens takes well under a second.
- **`log` questions:** both missed with compaction on, with an empty answer. The replayed request showed that the model produced 33 tokens, which Ollama's tool-call parser dropped, so the client received neither text nor a call. With `ctx_reap_recall` removed from the same request, the model re-ran the tests instead, which recovers the answer. The recall hint on the plain receipt led this 3B model into a call it could not format. Path-based restoration does not apply, because the question names no file.

### qwen2.5 (3B) on llama.cpp, with and without the recall tool

Run of 2026-12-15 on the same machine with `llama-server` 1.1.1 and `qwen2.5-3b-instruct-q4_k_m.gguf` (`-c 32768 -np 1 -ngl 99 -fa on -ctk q8_0 -ctv q8_0 --jinja`), to check whether the empty `log` answers came from Ollama's tool-call parser. Settings as in the previous run. The first run compared both arms with `ctx_reap_recall` offered. The second ran only compaction on with `--arms on --no-recall`. Raw data is in [results/20261215-155725-qwen2.5-3b-llamacpp](results/20261215-155725-qwen2.5-3b-llamacpp) and [results/20261215-182355-qwen2.5-3b-llamacpp](results/20261215-182355-qwen2.5-3b-llamacpp).

| Metric | Off | On, recall tool | On, no recall tool |
|---|---|---|---|
| Estimated cost (USD) | 0.3781 | 0.2925 | 0.2812 |
| Input tokens (sum) | 3,310,306 | 2,364,854 | 2,265,822 |
| Input tokens (largest request) | 24,609 | 18,111 | 18,158 |
| Cache hit ratio | 95.7% | 92.7% | 92.5% |
| TTFT p50 (ms) | 6784.2 | 15105.9 | 11903.9 |
| TTFT p99 (ms) | 23499.6 | 100356.6 | 56982.5 |
| TTFT sum (s) | 1896 | 4368 | 3119 |
| Task accuracy | 83% | 83% | 67% |
| Accuracy: body | 100% | 50% | 100% |
| Accuracy: signature | 100% | 100% | 100% |
| Accuracy: log | 50% | 100% | 0% |
| Epoch advances | 0 | 6 | 6 |
| Messages with restored sources | 0 | 4 | 4 |
| Recalls answered by the proxy | 0 | 0 | 0 |

How to read it:

- **Empty answers were Ollama's:** with llama.cpp parsing the tool calls, no answer was empty. The model never called `ctx_reap_recall` in either run.
- **`log` questions depend on re-running the tests:** with the recall tool offered, the model called `run_command` for both `log` questions and found the code. Without it, the model called no tool and replied that no test output was available. Removing the recall tool did not help. Two questions per arm cannot show whether its hint is what prompted the re-run.
- **Restored sources:** all four `body` and `signature` questions were restored in both runs. One `body` answer was wrong anyway (`4909` instead of `9896`), with the restored function in the same message. That is a model error, not a missing source.
- **Cost:** compaction was 23% and 26% cheaper, as with Ollama.
- **Latency:** llama.cpp on this machine took 48 to 119 s for the slowest request of each session in the first run, so p50 and p99 rose more than with Ollama. This is local prefill speed, as in the earlier runs.
- **Small samples:** each arm has two questions of each kind, so a single answer moves a kind's accuracy by 50 points.
