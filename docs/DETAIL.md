# Local model request queue

Serializes the model requests a profile sends to a **local** inference server, so
several agents sharing one engine stop paying queue wait.

## What it does

It wraps the `llm/stream` waterfall. For a gated provider a request waits for a
free permit before it is handed to its adapter, so the adapter only contacts the
server when a slot is free. Permits are tracked per provider id, so a remote
provider is never blocked by local traffic. A request that holds a permit and
never settles (an abandoned stream) is force-released after `stallReleaseMs`, so
the queue cannot deadlock the profile.

Requests are not dropped, reordered beyond arrival order, or re-tried, and no
request content is read or rewritten.

## Why serialize

Measured on this machine (`qwen3.8-flash-next-iq3_s`, single llama.cpp-style
server, 262k context):

- Prefill speed per request is unchanged at 1, 2 and 3 concurrent streams
  (~2200 tok/s) — the streams **queue**, they do not batch.
- Wall time therefore scales linearly: a 3-way fan-out of identical work took
  3.0× the single-stream time; 2-way took 2.0–2.2×.
- A/B of one serial agent vs three parallel agents doing the same total work:
  67 s vs 73 s wall, with identical model busy time (63.7 s vs 62.9 s).
- Mid-length contexts make it worse than linear: at 19k tokens, 2 streams pushed
  one stream's prefill from 8.8 s to 11.0 s (+24%) as the engine evicted and
  spilled conversation cache to SSD.

So concurrency buys nothing on one queue and costs cache hits; serializing keeps
each request at its solo latency. It does **not** make a fan-out faster — it
trades the mid-length thrash and the jitter for predictable pacing.

## Configuration

Set on the plugin row in Plugin Manager (all fields optional):

| Field | Default | Meaning |
| --- | --- | --- |
| `providers` | `['local']` | Provider ids to gate. The profile's local provider is `local`. |
| `maxConcurrent` | `1` | Requests in flight per provider. `1` = strictly serial. |
| `stallReleaseMs` | `900000` | Force-release a held slot after this long. Raise it if a single request legitimately runs longer than 15 minutes (a 262k-token prefill plus long decode can). |
| `logWaitMs` | `2000` | Log one info line when a request waited longer than this, so queueing is visible. |

To cap instead of fully serialize, set `maxConcurrent: 2`. To cover another
provider, add its id to `providers`.

## Limits

- Only requests going through DSH's `llm` seam are gated: a script or another
  process that hits the server directly is not queued and still costs the
  engine real work.
- Subagents and workflows still start in parallel (`maxActiveSubagents`,
  `maxConcurrentAgents` are separate); this plugin queues their model calls.
  With `maxConcurrent: 1` a fan-out of N agents takes about N times longer, so
  lower those caps when latency matters more than parallel context isolation.
- Queueing adds no retry and no priority: first come, first served.

## Verification

Logic (fake `ctx`, `node dev-selftest.mjs`, all checks pass):

- three concurrent gated requests run strictly back-to-back (no overlap);
- a request for a non-gated provider starts immediately (0 ms) and overlaps the
  held one — gating is per provider id;
- a stream that throws still releases its slot (next request proceeds);
- `maxConcurrent: 2` admits exactly two at once (peak in flight = 2);
- a stream that never settles is force-released at `stallReleaseMs` and the queue
  proceeds (one warn line logged).

Live, against the engine's own counters (`GET /status` → `busy`, `queued`;
`GET /props` → `total_slots: 1`):

| run | requests | sampled | `queued` max |
| --- | --- | --- | --- |
| control: 2 concurrent HTTP calls straight to the engine (bypasses DSH) | 2 | 36 | **1** (17 samples busy-queued; per-request 1.73 s vs 3.30 s) |
| through DSH: 2 subagents launched together, plus my own turns | 6 | 773 samples over 116 s | **0** (engine busy for 768 of them) |

In the DSH run the engine's busy timeline is strictly sequential and each block
is attributable by `prompt_tokens`: my turn (69,672 → 9.5 s), my turn (70,206 →
8.6 s), subagent A (14,446 → 28.3 s), subagent B (14,449 → 26.4 s, starting 0.2 s
after A ended), my turns (73,028; 76,852). The pair was launched at the same
instant and never reached the server together.

In the DSH log, activation prints `llm-request-queue: gating providers [local] at
1 concurrent model request(s)`, and each request that had to wait logs
`"local/<model>" waited X.X s for a free slot session=…`.
