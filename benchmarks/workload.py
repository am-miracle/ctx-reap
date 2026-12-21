"""Deterministic agent sessions for the compaction benchmark.

Each session replays a scripted coding-agent transcript: source reads and a test run,
each closed by a short assistant reply, then asks one question whose answer sits in an
earlier tool output. Questions come in three kinds:

- body: a value assigned inside a function body, which an outline elides
- signature: a parameter default, which an outline keeps
- log: an error code from a test run, which a receipt replaces entirely
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

KINDS = ("body", "signature", "log")

VERBS = ["load", "resolve", "flush", "merge", "probe", "drain", "rotate", "shard", "fold", "sweep",
         "seal", "trim", "pin", "spill"]
NOUNS = ["cache", "ledger", "socket", "batch", "cursor", "lease", "window", "replica", "bucket", "token",
         "journal", "quorum", "segment", "tenant"]
VARS = ["limit", "budget", "stride", "margin", "quota", "offset", "ceiling", "spread", "floor", "slack"]
PARAMS = ["attempts", "timeout_ms", "depth", "width", "retries", "capacity"]
MODULES = ["inventory", "billing", "routing", "search", "payments", "telemetry"]


@dataclass
class Function:
    name: str
    param: str
    default: int
    assigned: list[tuple[str, int]]


@dataclass
class Output:
    tool: str
    arguments: dict
    label: str
    text: str
    functions: list[Function] = field(default_factory=list)


@dataclass
class Session:
    index: int
    outputs: list[Output]
    question: str
    expected: str
    kind: str
    files: dict[str, str]
    log: str


class Names:
    """function names that occur once per session, so a question names one function"""

    def __init__(self, rng: random.Random):
        self.rng = rng
        self.free = [f"{v}_{n}" for v in VERBS for n in NOUNS]

    def take(self, count: int) -> list[str]:
        if count > len(self.free):
            raise ValueError(f"only {len(self.free)} unused function names remain; lower --reads")
        names = self.rng.sample(self.free, count)
        for name in names:
            self.free.remove(name)
        return names


class Values:
    """four-digit values that occur once per session, so a match cannot be a guess"""

    def __init__(self, rng: random.Random):
        self.rng = rng
        self.used: set[int] = set()

    def take(self) -> int:
        while True:
            value = self.rng.randrange(1000, 10000)
            if value not in self.used:
                self.used.add(value)
                return value


def functions(rng: random.Random, names: Names, values: Values, count: int, assignments: int) -> list[Function]:
    made = []
    for name in names.take(count):
        made.append(
            Function(
                name=name,
                param=rng.choice(PARAMS),
                default=values.take(),
                assigned=[(var, values.take()) for var in rng.sample(VARS, assignments)],
            )
        )
    return made


def python_source(module: str, made: list[Function]) -> str:
    parts = [f'"""{module.capitalize()} service helpers."""\nfrom __future__ import annotations\n\nimport math\n']
    for f in made:
        body = "".join(f"    {var} = {value}\n" for var, value in f.assigned)
        total = " + ".join(var for var, _ in f.assigned)
        parts.append(
            f"\ndef {f.name}(key: str, {f.param}: int = {f.default}) -> int:\n"
            f'    """{f.name.replace("_", " ").capitalize()} for one key."""\n'
            f"{body}"
            f"    return math.floor(({total}) / {f.param}) + len(key)\n"
        )
    return "\n".join(parts)


def rust_source(module: str, made: list[Function]) -> str:
    parts = [f"//! {module.capitalize()} service helpers.\nuse std::collections::HashMap;\n"]
    for f in made:
        body = "".join(f"    let {var}: u64 = {value};\n" for var, value in f.assigned)
        total = " + ".join(var for var, _ in f.assigned)
        parts.append(
            f"/// {f.name.replace('_', ' ').capitalize()} for one key.\n"
            f"pub fn {f.name}(seen: &HashMap<String, u64>, key: &str, {f.param}: u64) -> u64 {{\n"
            f"{body}"
            f"    ({total}) / {f.param}.max(1) + seen.get(key).copied().unwrap_or(0)\n"
            f"}}\n"
        )
    return "\n".join(parts)


def typescript_source(module: str, made: list[Function]) -> str:
    parts = [f'import type {{ Key }} from "./{module}";\n']
    for f in made:
        param = f.param.replace("_ms", "Ms")
        body = "".join(f"  const {var} = {value};\n" for var, value in f.assigned)
        total = " + ".join(var for var, _ in f.assigned)
        parts.append(
            f"/** {f.name.replace('_', ' ').capitalize()} for one key. */\n"
            f"export function {f.name}(key: Key, {param}: number = {f.default}): number {{\n"
            f"{body}"
            f"  return Math.floor(({total}) / {param}) + key.length;\n"
            f"}}\n"
        )
    return "\n".join(parts)


def test_log(rng: random.Random, values: Values, module: str, lines: int) -> tuple[str, str, str]:
    code = f"E{values.take()}"
    tests = [f"test_{v}_{n}" for v in VERBS for n in NOUNS]
    rng.shuffle(tests)
    failing = tests[0]
    rows = [f"============================= test session starts ==============================",
            f"collected {lines + 1} items", ""]
    fail_at = rng.randrange(lines // 3, lines)
    for i, name in enumerate(tests[1:lines + 1]):
        if i == fail_at:
            rows.append(f"tests/test_{module}.py::{failing} FAILED")
        rows.append(f"tests/test_{module}.py::{name} PASSED{'':>12}[{(i + 1) * 100 // lines:>3}%]")
    rows += [
        "",
        "=================================== FAILURES ===================================",
        f"_________________________ {failing} _________________________",
        f"    assert response.status == 200",
        f"E   AssertionError: {module} backend returned error code {code}",
        f"=========================== short test summary info ============================",
        f"FAILED tests/test_{module}.py::{failing} - AssertionError",
        f"========================= 1 failed, {lines} passed in 4.21s =========================",
    ]
    return "\n".join(rows) + "\n", failing, code


def session(index: int, seed: int = 0, reads: int = 3) -> Session:
    rng = random.Random(seed * 100_003 + index)
    values = Values(rng)
    names = Names(rng)
    module = MODULES[index % len(MODULES)]
    kind = KINDS[index % len(KINDS)]

    writers = [("{}/helpers{}.py", python_source), ("src/{}{}.rs", rust_source), ("web/{}{}.ts", typescript_source)]
    files, made_by_path = {}, {}
    for i in range(reads):
        pattern, write = writers[i % 3]
        path = pattern.format(module, "" if i < 3 else f"_{i // 3}")
        made = functions(rng, names, values, 4, 6)
        files[path] = write(module, made)
        made_by_path[path] = made
    log, failing, code = test_log(rng, values, module, 24)

    reads = [Output("read_file", {"path": path}, f"Read {path}.", text, made_by_path[path])
             for path, text in files.items()]
    run = Output("run_command", {"command": "pytest -q"}, "Ran the tests.", log)

    if kind == "log":
        outputs = [run] + reads
        question = "Which error code did the failing test in the test run report?"
        expected = code
    else:
        # the asked-about file is read first, so the newest exchanges never hold it
        target = reads[index % 3]
        if kind == "signature" and target.arguments["path"].endswith(".rs"):
            target = reads[0]
        outputs = [target] + [o for o in reads if o is not target] + [run]
        f = rng.choice(target.functions)
        path = target.arguments["path"]
        if kind == "body":
            var, value = rng.choice(f.assigned)
            question = f"In {path}, what value does the function `{f.name}` assign to `{var}`?"
            expected = str(value)
        else:
            param = f.param.replace("_ms", "Ms") if path.endswith(".ts") else f.param
            question = f"In {path}, what is the default value of the `{param}` parameter of `{f.name}`?"
            expected = str(f.default)

    return Session(index, outputs, question, expected, kind, files, log)


def answer_tool(session: Session, name: str, arguments: dict) -> str:
    if name == "read_file":
        path = str(arguments.get("path", "")).lstrip("./")
        return session.files.get(path, f"error: no such file: {path}")
    if name == "run_command":
        command = str(arguments.get("command", ""))
        if "test" in command:
            return session.log
        return f"error: command not available in this sandbox: {command}"
    return f"error: unknown tool {name}"


TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "read_file",
            "description": "Read a file from the repository.",
            "parameters": {
                "type": "object",
                "properties": {"path": {"type": "string"}},
                "required": ["path"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "run_command",
            "description": "Run a shell command in the repository, such as the test suite.",
            "parameters": {
                "type": "object",
                "properties": {"command": {"type": "string"}},
                "required": ["command"],
            },
        },
    },
]

SYSTEM = (
    "You are a coding assistant working in a repository. Use the tools when you need file "
    "contents or command output. Answer the user's final question with the exact value only."
)
