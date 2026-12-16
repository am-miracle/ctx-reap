"""Verify the same fixture cases against Rust and both built packages."""

import argparse
import json
import subprocess
from pathlib import Path

import ctx_reap

BINDINGS = Path(__file__).resolve().parent
FIXTURES = BINDINGS.parent / "crates/ctx-reap-core/tests/fixtures/compaction.json"
NODE_RUNNER = """
const fs = require('node:fs');
const { compact } = require(process.argv[1]);
const requests = JSON.parse(fs.readFileSync(0, 'utf8'));
const results = requests.map((request) => {
  try {
    return { output: compact(request) };
  } catch (error) {
    if (!(error instanceof Error)) throw error;
    return { rejected: true };
  }
});
process.stdout.write(JSON.stringify(results));
"""


def python_result(request):
    try:
        return {"output": ctx_reap.compact(request)}
    except ValueError:
        return {"rejected": True}


def check_results(runtime, fixtures, results):
    cases = fixtures["valid"] + fixtures["invalid"]
    if len(results) != len(cases):
        raise AssertionError(f"{runtime} returned {len(results)} results for {len(cases)} cases")
    for case, result in zip(cases, results):
        if "expected" in case:
            matches = "output" in result and json.dumps(
                json.loads(result["output"]), sort_keys=True
            ) == json.dumps(case["expected"], sort_keys=True)
        else:
            matches = result.get("rejected") is True
        if not matches:
            raise AssertionError(f"{runtime} failed {case['name']}: {result}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--node-package",
        type=Path,
        default=BINDINGS / "node",
        help="path to the built or installed Node.js package",
    )
    args = parser.parse_args()

    subprocess.run(
        ["cargo", "test", "--locked", "-p", "ctx-reap-core", "--test", "binding_fixtures"],
        cwd=BINDINGS.parent,
        check=True,
    )
    fixtures = json.loads(FIXTURES.read_text(encoding="utf-8"))
    requests = [json.dumps(case["request"], ensure_ascii=False) for case in fixtures["valid"]]
    requests.extend(case["request"] for case in fixtures["invalid"])
    check_results("Python", fixtures, [python_result(request) for request in requests])
    node = subprocess.run(
        ["node", "-e", NODE_RUNNER, str(args.node_package.resolve())],
        input=json.dumps(requests),
        capture_output=True,
        text=True,
    )
    if node.returncode:
        raise RuntimeError(node.stderr.strip())
    check_results("Node.js", fixtures, json.loads(node.stdout))
    print(f"Rust, Python, and Node.js matched all {len(requests)} shared fixtures.")


if __name__ == "__main__":
    main()
