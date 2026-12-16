# Node.js bindings

The napi-rs addon exposes [closed-exchange compaction](../../README.md#native-bindings) from `ctx-reap-core`. Build the addon for the current platform from the repository root with Node.js 22.13+ on the 22.x line or Node.js 24+.

```sh
npm --prefix bindings/node ci
npm --prefix bindings/node run build
```

```js
const { compact } = require('./bindings/node');

const result = JSON.parse(compact(JSON.stringify({
  protocol: 'responses',
  items: [{ role: 'user', content: 'Hello' }],
  min_output_bytes: 256,
  retain_recent_exchanges: 1,
})));
```

Invalid request JSON or fields throw an error. The local build produces an addon for the current platform and architecture. Run the [shared fixture check](../../README.md#native-bindings) before publishing.

To build a release tarball, run `npm pack` inside `bindings/node`. Install the resulting `.tgz` in a clean directory with `npm install /path/to/ctx-reap-0.1.0.tgz`, then pass that installation to the fixture checker.
