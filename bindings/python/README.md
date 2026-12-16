# Python bindings

The PyO3 extension exposes [closed-exchange compaction](../../README.md#native-bindings) from `ctx-reap-core` on CPython 3.9 and later. From the repository root, build and install the wheel for the current platform.

```sh
python3 -m venv target/bindings-venv
. target/bindings-venv/bin/activate
python -m pip install 'maturin>=1.9.4,<2'
maturin build --release --locked --manifest-path bindings/python/Cargo.toml --interpreter python
python -m pip install target/wheels/ctx_reap-*.whl
```

```python
import json
from ctx_reap import compact

result = json.loads(compact(json.dumps({
    "protocol": "chat_completions",
    "items": [{"role": "user", "content": "Hello"}],
    "min_output_bytes": 256,
    "retain_recent_exchanges": 1,
})))
```

Invalid request JSON or fields raise `ValueError`. Run the [shared fixture check](../../README.md#native-bindings) before publishing.
