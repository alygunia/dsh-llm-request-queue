# dsh-llm-request-queue

A [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness) (DSH) host
bundle that serializes the model requests a profile sends to a **local**
inference server, so several agents sharing one engine stop paying invisible
queue wait.

DSH has no per-provider LLM throttle. This bundle adds one at the `llm/stream`
seam: one request in flight per gated provider, first come first served.

## Why serialize

Measured against a single local engine (`llama.cpp`-style server, 262k context,
`GET /props` → `total_slots: 1`):

- Prefill speed per request is unchanged at 1, 2 and 3 concurrent streams
  (~2200 tok/s) — streams **queue**, they do not batch.
- Wall time scales linearly with the number of streams: a 3-way fan-out of
  identical work took 3.0× the single-stream time, 2-way 2.0–2.2×.
- One serial agent vs three parallel agents doing the same total work: **67 s vs
  73 s** wall, with identical model busy time (63.7 s vs 62.9 s).
- Mid-length contexts get worse than linear: at 19k tokens, a second stream
  pushed one stream's prefill from 8.8 s to 11.0 s (**+24%**) as the engine
  evicted conversation cache and spilled it to SSD.

So concurrency buys nothing on one queue and costs cache hits. Serializing keeps
each request at its solo latency and makes the waiting visible in the log.

## Install

Requires a DSH profile. From a checkout:

```
# inside DSH: Plugin Manager → Install bundle → <absolute path to this directory>
# or ask the agent:
plugin_manager install_bundle target=/absolute/path/to/dsh-llm-request-queue
```

The bundle is pnpm-linked into the profile and applied live — no restart. Remove
it with `plugin_manager remove_bundle @local/dsh-llm-request-queue`. Every
`plugin_manager` action asks for approval, and it changes every session in the
profile.

## How it works

```js
export const inject = ['llm']

export function apply(ctx, config = {}) {
  const off = ctx.on('llm/stream', (options, next) => {
    if (!providers.includes(options.provider)) return next()
    return (async function* () {
      const release = await gate.acquire()   // wait for a slot
      try { yield* next() } finally { release() }
    })()
  })
  return () => { off(); for (const gate of gates.values()) gate.dispose() }
}
```

DSH builds every model call as
`ctx.waterfall(this, 'llm/stream', options, () => this.adapterStream(...))`. The
listener returns an **unstarted** async generator, and `adapterStream` resolves
the adapter and issues the HTTP request only on its first pull. So `await
gate.acquire()` runs before the request exists on the wire — the wait happens in
DSH, not in the server's queue.

A per-provider counting semaphore (`Map<provider, Gate>`) means a remote provider
is never blocked by local traffic. The permit returns in `finally`, so a throwing
or aborted stream cannot leak a slot. A held slot that never settles — an
abandoned stream — is force-released after `stallReleaseMs` with one warning,
because a leaked slot would otherwise deadlock every model call in the profile.
On reload or disable, `dispose()` grants queued waiters so their generators
settle instead of hanging.

## Configuration

Set on the plugin row in Plugin Manager; every field is optional and falls back
to its default if missing or malformed.

| Field | Default | Meaning |
| --- | --- | --- |
| `providers` | `['local']` | Provider ids to gate. |
| `maxConcurrent` | `1` | Requests in flight per provider. `1` = strictly serial. |
| `stallReleaseMs` | `900000` | Force-release a held slot after this long. Raise it if one request legitimately runs over 15 min (a 262k prefill plus long decode can). |
| `logWaitMs` | `2000` | Log an info line when a request waited longer than this. |

## Limits

- Only requests passing DSH's `llm` seam are gated. Scripts or other processes
  that hit the server directly are not queued.
- Subagent and workflow fan-out still *start* in parallel
  (`maxActiveSubagents`, `maxConcurrentAgents` are separate knobs); this bundle
  queues their model calls, so with `maxConcurrent: 1` a fan-out of N agents
  takes about N times longer. Lower those caps when latency matters more than
  context isolation.
- No priority, no retry, no token budget: first come, first served. Request
  content is never read or rewritten.

## Development

No dependencies, no build step. Logic checks run against a fake `ctx`:

```
node dev-selftest.mjs
```

They cover strict serialization, non-gated pass-through, slot release on a
throwing stream, `maxConcurrent: 2` (peak in flight exactly 2), and the stall
guard. [docs/DETAIL.md](docs/DETAIL.md) is the in-app detail page and carries the
live end-to-end measurement against the engine's own `/status` counters.

## License

MIT
