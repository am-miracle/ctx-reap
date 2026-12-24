"""Compare ctx-reap with compaction off and on against an OpenAI-compatible upstream.

Both arms run the same release binary and the same scripted sessions; only
`collection.mode` and its epoch settings differ. See benchmarks/README.md.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import workload  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


def build(binary: Path | None) -> Path:
    if binary:
        return binary
    subprocess.run(
        ["cargo", "build", "--release", "--offline", "-p", "ctx-reap-proxy"],
        cwd=ROOT,
        check=True,
    )
    return ROOT / "target" / "release" / "ctx-reap"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def config(arm: str, port: int, args, state: Path) -> str:
    lines = [
        f'listen = "127.0.0.1:{port}"',
        f'upstream_base_url = "{args.upstream}"',
        "",
        "[collection]",
        f'mode = "{"off" if arm == "off" else "epochs"}"',
        f"min_tool_output_bytes = {args.min_output_bytes}",
        "retain_recent_exchanges = 1",
        "",
        "[collection.epochs]",
        f'database_path = "{state / "projections.sqlite3"}"',
        f'owner_key_path = "{state / "owner.key"}"',
        "archive_outputs = true",
        "outline_sources = true",
        f"summarize_outputs = {'true' if args.summarize_outputs else 'false'}",
        f"recall_tool = {'true' if args.recall else 'false'}",
        f"high_watermark_tokens = {args.high_watermark}",
        f"low_watermark_tokens = {args.low_watermark}",
        f"min_reduction_tokens = {args.min_reduction}",
        "cache_retention_secs = 3600",
        f"cached_token_cost_percent = {args.cached_cost}",
        f"payback_requests = {args.payback}",
        f"warm_advances = {'true' if args.warm_advances else 'false'}",
        f"restore_named_sources = {'true' if args.restore_sources else 'false'}",
        f"restore_max_tokens = {args.restore_tokens}",
    ]
    return "\n".join(lines) + "\n"


class Proxy:
    def __init__(self, binary: Path, arm: str, args, log: Path):
        self.state = tempfile.TemporaryDirectory(prefix=f"ctx-reap-bench-{arm}-")
        state = Path(self.state.name)
        self.port = free_port()
        path = state / "ctx-reap.toml"
        path.write_text(config(arm, self.port, args, state))
        self.log = open(log, "w")
        self.process = subprocess.Popen(
            [str(binary)],
            env={**os.environ, "CTX_REAP_CONFIG": str(path), "RUST_LOG": "info", "NO_COLOR": "1"},
            stdout=self.log,
            stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f"ctx-reap exited early; see {log}")
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=0.2).close()
                return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("ctx-reap did not start listening")

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.port}/v1"

    def close(self):
        self.process.terminate()
        self.process.wait(timeout=10)
        self.log.close()
        self.state.cleanup()


def events(url: str, body: dict, headers: dict, timeout: float, last: str | None = None):
    """the parsed data events of one streamed request, up to `[DONE]` or the event of type
    `last`; an HTTP error, an in-band error or a stream that ends early raises"""
    request = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        headers={"content-type": "application/json", **headers},
        method="POST",
    )
    try:
        response = urllib.request.urlopen(request, timeout=timeout)
    except urllib.error.HTTPError as error:
        raise RuntimeError(f"HTTP {error.code} from {url}: {error.read()[:500].decode(errors='replace')}") from None
    with response:
        for raw in response:
            line = raw.decode().strip()
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                return
            event = json.loads(data)
            if event.get("type") == "error" or event.get("error"):
                raise RuntimeError(f"stream error from {url}: {json.dumps(event.get('error'))[:500]}")
            yield event
            if last is not None and event.get("type") == last:
                return
    raise RuntimeError(f"stream from {url} ended before its final event")


def stream(base: str, payload: dict, headers: dict, timeout: float) -> dict:
    """one streamed Chat Completions request, timed at the client"""
    body = {**payload, "stream": True, "stream_options": {"include_usage": True}}
    started = time.perf_counter()
    first = None
    content, calls, usage = [], {}, None
    for chunk in events(f"{base}/chat/completions", body, headers, timeout):
        usage = chunk.get("usage") or usage
        for choice in chunk.get("choices") or []:
            delta = choice.get("delta") or {}
            if delta.get("content") or delta.get("tool_calls"):
                first = first if first is not None else time.perf_counter() - started
            content.append(delta.get("content") or "")
            for call in delta.get("tool_calls") or []:
                slot = calls.setdefault(call.get("index", 0), {"id": "", "name": "", "arguments": ""})
                slot["id"] = call.get("id") or slot["id"]
                function = call.get("function") or {}
                slot["name"] += function.get("name") or ""
                slot["arguments"] += function.get("arguments") or ""
    return {
        "ttft": first,
        "total": time.perf_counter() - started,
        "content": "".join(content),
        "tool_calls": [calls[i] for i in sorted(calls)],
        "prompt_tokens": (usage or {}).get("prompt_tokens"),
        "cached_tokens": ((usage or {}).get("prompt_tokens_details") or {}).get("cached_tokens"),
        "completion_tokens": (usage or {}).get("completion_tokens"),
    }


BREAKPOINT = {"type": "ephemeral"}


def as_messages(payload: dict) -> dict:
    """the Anthropic Messages form of a Chat Completions payload, with breakpoints after
    the system prompt and on the newest block, as agent clients set them"""
    # current Claude models reject sampling parameters, and Messages has no seed
    body = {key: value for key, value in payload.items()
            if key not in ("messages", "tools", "tool_choice", "seed", "temperature")}
    system, messages = [], []
    for message in payload["messages"]:
        role = message["role"]
        if role == "system":
            system.append(message["content"])
        elif role == "tool":
            result = {"type": "tool_result", "tool_use_id": message["tool_call_id"], "content": message["content"]}
            if messages and messages[-1]["role"] == "user" and isinstance(messages[-1]["content"], list):
                messages[-1]["content"].append(result)
            else:
                messages.append({"role": "user", "content": [result]})
        elif role == "assistant" and message.get("tool_calls"):
            blocks = [{"type": "text", "text": message["content"]}] if message.get("content") else []
            blocks += [{"type": "tool_use", "id": call["id"], "name": call["function"]["name"],
                        "input": json.loads(call["function"]["arguments"] or "{}")}
                       for call in message["tool_calls"]]
            messages.append({"role": "assistant", "content": blocks})
        else:
            messages.append({"role": role, "content": message["content"]})
    if messages:
        last = messages[-1]
        if isinstance(last["content"], str):
            last["content"] = [{"type": "text", "text": last["content"]}]
        last["content"][-1] = {**last["content"][-1], "cache_control": BREAKPOINT}
    body["messages"] = messages
    if system:
        body["system"] = [{"type": "text", "text": "\n\n".join(system), "cache_control": BREAKPOINT}]
    if payload.get("tools"):
        body["tools"] = [{"name": tool["function"]["name"], "description": tool["function"].get("description", ""),
                          "input_schema": tool["function"]["parameters"]} for tool in payload["tools"]]
    if payload.get("tool_choice") == "none":
        body["tool_choice"] = {"type": "none"}
    return body


def stream_messages(base: str, payload: dict, headers: dict, timeout: float) -> dict:
    """one streamed Anthropic Messages request, timed at the client, in the shape `stream` returns"""
    body = {**as_messages(payload), "stream": True}
    started = time.perf_counter()
    first = None
    content, calls, usage = [], {}, {}
    for event in events(f"{base}/messages", body, headers, timeout, last="message_stop"):
        kind = event.get("type")
        if kind == "message_start":
            usage.update(event["message"].get("usage") or {})
        elif kind == "message_delta":
            usage.update(event.get("usage") or {})
        elif kind == "content_block_start" and event["content_block"].get("type") == "tool_use":
            block = event["content_block"]
            calls[event["index"]] = {"id": block.get("id", ""), "name": block.get("name", ""), "arguments": ""}
        elif kind == "content_block_delta":
            delta = event["delta"]
            if delta.get("type") in ("text_delta", "input_json_delta"):
                first = first if first is not None else time.perf_counter() - started
            if delta.get("type") == "text_delta":
                content.append(delta.get("text", ""))
            elif delta.get("type") == "input_json_delta" and event["index"] in calls:
                calls[event["index"]]["arguments"] += delta.get("partial_json", "")
    cache_read = usage.get("cache_read_input_tokens") or 0
    prompt = usage.get("input_tokens")
    return {
        "ttft": first,
        "total": time.perf_counter() - started,
        "content": "".join(content),
        "tool_calls": [calls[i] for i in sorted(calls)],
        "prompt_tokens": None if prompt is None else prompt + cache_read + (usage.get("cache_creation_input_tokens") or 0),
        "cached_tokens": cache_read if "cache_read_input_tokens" in usage else None,
        "completion_tokens": usage.get("output_tokens"),
    }


def send(base: str, payload: dict, args, headers: dict | None = None) -> dict:
    """one streamed request in the protocol under test, with its credentials"""
    key = os.environ.get(args.api_key_env) or "local"
    if args.protocol == "messages":
        credentials = {"x-api-key": key, "anthropic-version": "2023-06-01"}
        return stream_messages(base, payload, {**credentials, **(headers or {})}, args.timeout)
    return stream(base, payload, {"authorization": f"Bearer {key}", **(headers or {})}, args.timeout)


def run_session(base: str, session: workload.Session, args, conversation: str, pause: float) -> dict:
    headers = {"x-ctx-reap-conversation": conversation}
    common = {"model": args.model, "temperature": 0, "seed": 7, "tools": workload.TOOLS}
    messages = [{"role": "system", "content": workload.SYSTEM}]
    requests = []

    for step, output in enumerate(session.outputs):
        call_id = f"call_{step}"
        request_text = "Run the tests." if output.tool == "run_command" else f"Read {output.arguments['path']}."
        messages += [
            {"role": "user", "content": request_text},
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [{
                    "id": call_id,
                    "type": "function",
                    "function": {"name": output.tool, "arguments": json.dumps(output.arguments)},
                }],
            },
            {"role": "tool", "tool_call_id": call_id, "content": output.text},
        ]
        time.sleep(pause)
        result = send(base, {**common, "messages": messages, "max_tokens": args.step_tokens}, args, headers)
        requests.append({"phase": "step", **without_text(result)})
        messages.append({"role": "assistant", "content": output.label})

    messages.append({"role": "user", "content": session.question})
    answer, tool_rounds = "", 0
    for round_ in range(args.max_tool_rounds + 1):
        payload = {**common, "messages": messages, "max_tokens": args.answer_tokens}
        if round_ == args.max_tool_rounds:
            payload["tool_choice"] = "none"
        if round_:
            time.sleep(pause)
        result = send(base, payload, args, headers)
        requests.append({"phase": "answer", **without_text(result)})
        if not result["tool_calls"]:
            answer = result["content"]
            break
        tool_rounds += 1
        messages.append({
            "role": "assistant",
            "content": result["content"] or None,
            "tool_calls": [
                {"id": c["id"] or f"answer_{round_}_{i}", "type": "function",
                 "function": {"name": c["name"], "arguments": c["arguments"] or "{}"}}
                for i, c in enumerate(result["tool_calls"])
            ],
        })
        for i, call in enumerate(result["tool_calls"]):
            try:
                arguments = json.loads(call["arguments"] or "{}")
            except json.JSONDecodeError:
                arguments = {}
            messages.append({
                "role": "tool",
                "tool_call_id": call["id"] or f"answer_{round_}_{i}",
                "content": workload.answer_tool(session, call["name"], arguments),
            })

    return {
        "session": session.index,
        "kind": session.kind,
        "question": session.question,
        "expected": session.expected,
        "answer": answer,
        "correct": correct(answer, session.expected),
        "tool_rounds": tool_rounds,
        "requests": requests,
    }


def without_text(result: dict) -> dict:
    return {k: v for k, v in result.items() if k not in ("content", "tool_calls")} | {
        "tool_calls": [c["name"] for c in result["tool_calls"]]
    }


def correct(answer: str, expected: str) -> bool:
    """the expected value must be the only four-digit value in the answer, so dumping
    a whole file or guessing several values does not count"""
    return set(re.findall(r"(?<!\d)\d{4}(?!\d)", answer)) == {expected.lstrip("E")}


def stripped_size(binary: Path) -> int | None:
    with tempfile.TemporaryDirectory() as scratch:
        copy = Path(scratch) / binary.name
        shutil.copy2(binary, copy)
        if subprocess.run(["strip", str(copy)], capture_output=True).returncode != 0:
            return None
        return copy.stat().st_size


def percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    rank = q / 100 * (len(ordered) - 1)
    low = int(rank)
    high = min(low + 1, len(ordered) - 1)
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


def summarize(sessions: list[dict]) -> dict:
    requests = [r for s in sessions for r in s["requests"]]
    ttfts = [r["ttft"] for r in requests if r["ttft"] is not None]
    prompt = [r["prompt_tokens"] for r in requests if r["prompt_tokens"] is not None]
    cached = [r["cached_tokens"] for r in requests if r["cached_tokens"] is not None]
    by_kind = {}
    for kind in workload.KINDS:
        chosen = [s for s in sessions if s["kind"] == kind]
        if chosen:
            by_kind[kind] = sum(s["correct"] for s in chosen) / len(chosen)
    return {
        "sessions": len(sessions),
        "requests": len(requests),
        "input_tokens": sum(prompt),
        "input_tokens_max": max(prompt, default=None),
        "cached_tokens": sum(cached) if cached else None,
        "uncached_tokens": sum(prompt) - sum(cached) if cached else None,
        "completion_tokens": sum(r.get("completion_tokens") or 0 for r in requests),
        "cache_hit_ratio": sum(cached) / sum(prompt) if cached and sum(prompt) else None,
        "ttft_p50_ms": ms(percentile(ttfts, 50)),
        "ttft_p95_ms": ms(percentile(ttfts, 95)),
        "ttft_p99_ms": ms(percentile(ttfts, 99)),
        "ttft_sum_s": round(sum(ttfts), 1),
        "accuracy": sum(s["correct"] for s in sessions) / len(sessions),
        "accuracy_by_kind": by_kind,
        "tool_rounds": sum(s["tool_rounds"] for s in sessions),
    }


def ms(seconds: float | None) -> float | None:
    return None if seconds is None else round(seconds * 1000, 1)


def stripped(size: int | None) -> str:
    return "" if size is None else f", {size:,} bytes stripped"


def advances(log: Path) -> int:
    return sum("advanced epoch" in line for line in log.read_text().splitlines())


def warmups(log: Path) -> tuple[int, int, int]:
    """warm-ups, and the prompt and cached tokens they reported"""
    count = prompt = cached = 0
    for line in log.read_text().splitlines():
        if "warmed the advanced projection" in line:
            count += 1
            found = re.search(r"prompt_tokens=(\d+)", line)
            prompt += int(found.group(1)) if found else 0
            found = re.search(r"cached_tokens=(\d+)", line)
            cached += int(found.group(1)) if found else 0
    return count, prompt, cached


def restorations(log: Path) -> int:
    return sum("restored named sources" in line for line in log.read_text().splitlines())


def summaries(log: Path) -> int:
    count = 0
    for line in log.read_text().splitlines():
        # a deferred advance logs zero and reports its summaries once committed
        committed = "advanced epoch" in line or "committed the warmed advance" in line
        found = committed and re.search(r"summaries=(\d+)", line)
        count += int(found.group(1)) if found else 0
    return count


def cost(arm: dict, args) -> float | None:
    """estimated US dollars for the arm's requests and warm-ups at the given prices"""
    if args.price_input is None or arm["cached_tokens"] is None:
        return None
    uncached = arm["uncached_tokens"] + arm["warmup_prompt_tokens"] - arm["warmup_cached_tokens"]
    cached = arm["cached_tokens"] + arm["warmup_cached_tokens"]
    cached_price = args.price_cached if args.price_cached is not None else args.price_input
    output = arm["completion_tokens"] * (args.price_output or 0)
    return (uncached * args.price_input + cached * cached_price + output) / 1e6


def recalls(log: Path) -> dict:
    """recall calls the proxy answered, by outcome, from its info log"""
    counts = {}
    for line in log.read_text().splitlines():
        if "answered recall" in line:
            outcome = re.search(r"outcome=(\w+)", line)
            key = outcome.group(1) if outcome else "unknown"
            counts[key] = counts.get(key, 0) + 1
    return counts


def recall_cell(counts: dict) -> str:
    total = sum(counts.values())
    if not total:
        return "0"
    return f"{total} (" + ", ".join(f"{n} {k.lower()}" for k, n in sorted(counts.items())) + ")"


def table(results: dict) -> str:
    arms = results["arms"]
    rows = [
        ("Estimated cost (USD)", lambda a: "n/a" if a["cost_usd"] is None else f"{a['cost_usd']:.4f}"),
        ("Sessions / requests", lambda a: f"{a['sessions']} / {a['requests']}"),
        ("Input tokens (sum)", lambda a: f"{a['input_tokens']:,}"),
        ("Input tokens (largest request)", lambda a: f"{a['input_tokens_max']:,}"),
        ("Cached tokens (sum)", lambda a: "not reported" if a["cached_tokens"] is None else f"{a['cached_tokens']:,}"),
        ("Uncached tokens (sum)", lambda a: "not reported" if a["uncached_tokens"] is None else f"{a['uncached_tokens']:,}"),
        ("Cache hit ratio", lambda a: "n/a" if a["cache_hit_ratio"] is None else f"{a['cache_hit_ratio']:.1%}"),
        ("TTFT p50 (ms)", lambda a: f"{a['ttft_p50_ms']}"),
        ("TTFT p95 (ms)", lambda a: f"{a['ttft_p95_ms']}"),
        ("TTFT p99 (ms)", lambda a: f"{a['ttft_p99_ms']}"),
        ("TTFT sum (s)", lambda a: f"{a['ttft_sum_s']}"),
        ("Task accuracy", lambda a: f"{a['accuracy']:.0%}"),
        *[
            (f"Accuracy: {kind}", (lambda kind: lambda a: f"{a['accuracy_by_kind'].get(kind, 0):.0%}")(kind))
            for kind in workload.KINDS
        ],
        ("Tool rounds while answering", lambda a: f"{a['tool_rounds']}"),
        ("Epoch advances", lambda a: f"{a['advances']}"),
        ("Warm-ups after advances", lambda a: f"{a['warmups']}" + (
            f" ({a['warmup_prompt_tokens']:,} prompt, {a['warmup_cached_tokens']:,} cached tokens)"
            if a["warmups"] else "")),
        ("Messages with restored sources", lambda a: f"{a['restorations']}"),
        ("Outputs sent as summaries", lambda a: f"{a['summaries']}"),
        ("Recalls answered by the proxy", lambda a: recall_cell(a["recalls"])),
    ]
    names = list(arms)
    out = ["| Metric | " + " | ".join(f"Compaction {n}" for n in names) + " |",
           "|---|" + "---|" * len(names)]
    for label, cell in rows:
        out.append(f"| {label} | " + " | ".join(cell(arms[n]) for n in names) + " |")
    return "\n".join(out)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--upstream", default="http://127.0.0.1:11434/v1")
    parser.add_argument("--model", default="llama3.2")
    parser.add_argument("--api-key-env", default="OPENAI_API_KEY")
    parser.add_argument("--protocol", choices=["chat", "messages"], default="chat",
                        help="send Chat Completions or Anthropic Messages requests")
    parser.add_argument("--sessions", type=int, default=12)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--reads", type=int, default=3, help="source reads per session; raise to lengthen sessions")
    parser.add_argument("--high-watermark", type=int, default=2000)
    parser.add_argument("--low-watermark", type=int, default=1000)
    parser.add_argument("--min-reduction", type=int, default=300)
    parser.add_argument("--cached-cost", type=int, default=10, help="cached_token_cost_percent")
    parser.add_argument("--payback", type=int, default=20, help="payback_requests")
    parser.add_argument("--warm-advances", action=argparse.BooleanOptionalAction, default=False)
    parser.add_argument("--tool-seconds", type=float, default=0,
                        help="pause before each request that follows a tool result, as if the tool ran; "
                             "applied with compaction on only, since nothing runs in the pause with it off")
    parser.add_argument("--min-output-bytes", type=int, default=1024)
    parser.add_argument("--arms", nargs="+", choices=["off", "on"], default=["off", "on"],
                        help="arms to run; repeat only the one whose settings changed")
    parser.add_argument("--recall", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--restore-sources", action=argparse.BooleanOptionalAction, default=True,
                        help="restore archived source a new user message names")
    parser.add_argument("--restore-tokens", type=int, default=2000)
    parser.add_argument("--summarize-outputs", action=argparse.BooleanOptionalAction, default=False,
                        help="send archived outputs that are not outlined source as summaries")
    parser.add_argument("--price-input", type=float, help="USD per million uncached input tokens")
    parser.add_argument("--price-cached", type=float, help="USD per million cached input tokens")
    parser.add_argument("--price-output", type=float, help="USD per million output tokens")
    parser.add_argument("--step-tokens", type=int, default=16)
    parser.add_argument("--answer-tokens", type=int, default=64)
    parser.add_argument("--max-tool-rounds", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--out", type=Path, default=ROOT / "benchmarks" / "results")
    args = parser.parse_args()

    binary = build(args.binary)
    stamp = time.strftime("%Y%m%d-%H%M%S")
    out = args.out / f"{stamp}-{args.model.replace('/', '_').replace(':', '_')}"
    out.mkdir(parents=True, exist_ok=True)

    sessions = [workload.session(i, args.seed, args.reads) for i in range(args.sessions)]
    raw = {arm: [] for arm in args.arms}
    logs = {arm: [] for arm in args.arms}
    for repeat in range(args.repeats):
        order = list(args.arms) if repeat % 2 == 0 else list(reversed(args.arms))
        for arm in order:
            log = out / f"proxy-{arm}-{repeat}.log"
            proxy = Proxy(binary, arm, args, log)
            try:
                # one throwaway request loads the model so the first session is not cold
                send(proxy.base, {"model": args.model, "messages": [{"role": "user", "content": "ok"}],
                                  "max_tokens": 1}, args)
                for session in sessions:
                    print(f"[{arm} r{repeat}] session {session.index} ({session.kind})", file=sys.stderr, flush=True)
                    pause = args.tool_seconds if arm == "on" else 0
                    raw[arm].append(run_session(proxy.base, session, args, f"bench-{stamp}-{repeat}-{session.index}",
                                                pause))
                    (out / "sessions.json").write_text(json.dumps(raw, indent=2))
            finally:
                proxy.close()
            logs[arm].append(log)

    results = {
        "settings": {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()},
        "host": {"platform": platform.platform(), "machine": platform.machine(), "python": platform.python_version()},
        "commit": subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True,
                                 text=True).stdout.strip(),
        "binary_bytes": binary.stat().st_size,
        "binary_stripped_bytes": stripped_size(binary),
        "arms": {},
    }
    for arm in args.arms:
        summary = summarize(raw[arm])
        summary["advances"] = sum(advances(log) for log in logs[arm])
        counted = [warmups(log) for log in logs[arm]]
        summary["warmups"] = sum(c[0] for c in counted)
        summary["warmup_prompt_tokens"] = sum(c[1] for c in counted)
        summary["warmup_cached_tokens"] = sum(c[2] for c in counted)
        summary["restorations"] = sum(restorations(log) for log in logs[arm])
        summary["summaries"] = sum(summaries(log) for log in logs[arm])
        summary["cost_usd"] = cost(summary, args)
        summary["recalls"] = {}
        for log in logs[arm]:
            for outcome, n in recalls(log).items():
                summary["recalls"][outcome] = summary["recalls"].get(outcome, 0) + n
        results["arms"][arm] = summary
    (out / "sessions.json").write_text(json.dumps(raw, indent=2))
    (out / "summary.json").write_text(json.dumps(results, indent=2))
    report = (
        f"Model `{args.model}` at `{args.upstream}` over {args.protocol}, {args.sessions} sessions x {args.repeats} repeats, "
        f"commit `{results['commit']}`. Release binary {results['binary_bytes']:,} bytes"
        f"{stripped(results['binary_stripped_bytes'])}.\n\n{table(results)}\n"
    )
    (out / "summary.md").write_text(report)
    print(report)
    print(f"results in {out}", file=sys.stderr)


if __name__ == "__main__":
    main()
