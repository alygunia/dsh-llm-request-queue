import { apply } from './index.js'

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
const logs = []
const ctx = {
  on: (_seam, handler) => {
    listeners.push(handler)
    return () => {}
  },
  logger: { info: (m) => logs.push(['info', m]), warn: (m) => logs.push(['warn', m]) },
}
const listeners = []

const cleanup = apply(ctx, { logWaitMs: 10 })
if (listeners.length !== 1) throw new Error('expected exactly one llm/stream listener')
const stream = listeners[0]

/** Runs one gated request; returns its in-flight window. */
function request({ provider = 'local', model = 'm', holdMs = 60, fail = false }) {
  const w = { start: null, end: null, chunks: [] }
  const next = async function* () {
    w.start = Date.now()
    yield { type: 'text', text: 'a' }
    await sleep(holdMs)
    if (fail) throw new Error('boom')
    w.end = Date.now()
    yield { type: 'finish', reason: 'done' }
  }
  return (async () => {
    for await (const c of stream({ provider, model, sessionId: 's' }, next)) w.chunks.push(c.type)
    return w
  })()
}

const overlaps = (ws) => {
  const done = ws.filter((w) => w.start !== null && w.end !== null).sort((a, b) => a.start - b.start)
  let n = 0
  for (let i = 1; i < done.length; i++) if (done[i].start < done[i - 1].end) n++
  return n
}

// 1. three concurrent local requests must be strictly serialized
let ws = await Promise.all([request({}), request({}), request({})])
console.log('local windows ms:', ws.map((w) => w.end - w.start))
if (overlaps(ws) !== 0) throw new Error('FAIL: local requests overlapped')
if (!logs.some(([, m]) => m.includes('waited'))) throw new Error('FAIL: wait not logged')

// 2. a different provider is not blocked by the gated one
const t0 = Date.now()
const [a, b] = await Promise.all([request({ holdMs: 300 }), request({ provider: 'openai', holdMs: 300 })])
const remoteLatency = b.start - t0
console.log('remote started after', remoteLatency, 'ms while local held 300 ms')
if (remoteLatency > 100) throw new Error('FAIL: remote provider was gated')
if (a.start >= b.end) throw new Error('FAIL: remote and local should overlap')

// 3. a failing request still releases its slot
ws = await Promise.all([
  request({ fail: true }).catch(() => null),
  sleep(10).then(() => request({})),
])
if (ws[1] === null || ws[1].end === null) throw new Error('FAIL: slot leaked after a throwing stream')

// 4. maxConcurrent: 2 admits two at once
listeners.length = 0
logs.length = 0
apply({ ...ctx, on: (_s, h) => { listeners.push(h); return () => {} } }, { maxConcurrent: 2 })
const h2 = listeners[0]
const w2 = []
const mk = () => {
  const w = { start: null, end: null }
  const next = async function* () {
    w.start = Date.now()
    await sleep(120)
    w.end = Date.now()
    yield { type: 'finish' }
  }
  return (async () => {
    for await (const _c of h2({ provider: 'local' }, next)) void _c
    return w
  })()
}
const all = await Promise.all([mk(), mk(), mk()])
const peak = (() => {
  let peak = 0
  for (const w of all) peak = Math.max(peak, all.filter((o) => o.start <= w.start && o.end > w.start).length)
  return peak
})()
console.log('maxConcurrent=2 peak in flight:', peak)
if (peak !== 2) throw new Error('FAIL: maxConcurrent=2 did not admit two')

// 5. stall guard: a stream that never settles must not deadlock the queue
listeners.length = 0
logs.length = 0
const dispose = apply({ ...ctx, on: (_s, h) => { listeners.push(h); return () => {} } }, { stallReleaseMs: 120 })
const h3 = listeners[0]
const stuck = (async () => {
  for await (const _c of h3({ provider: 'local' }, async function* () {
    yield { type: 'text', text: 'x' }
    await new Promise(() => {})
  })) void _c
})()
const after = await Promise.race([
  (async () => {
    for await (const _c of h3({ provider: 'local' }, async function* () {
      yield { type: 'finish' }
    })) void _c
    return 'proceeded'
  })(),
  sleep(900).then(() => 'deadlocked'),
])
console.log('stall guard:', after, logs.filter(([k]) => k === 'warn').length, 'warn line(s)')
if (after !== 'proceeded') throw new Error('FAIL: queue deadlocked on a stalled stream')
if (!logs.some(([k, m]) => k === 'warn' && m.includes('force-released'))) throw new Error('FAIL: no stall warning')
cleanup()
dispose()

// 6. ungated provider passes straight through when 'local' is the only gate
listeners.length = 0
apply({ ...ctx, on: (_s, h) => { listeners.push(h); return () => {} } }, {})
const h4 = listeners[0]
const passthrough = h4({ provider: 'deepseek' }, async function* () {
  yield { type: 'finish' }
})
if (typeof passthrough[Symbol.asyncIterator] !== 'function') throw new Error('FAIL: passthrough is not a stream')

console.log('ALL CHECKS PASSED')
