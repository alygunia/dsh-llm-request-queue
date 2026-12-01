/**
 * Serializes model requests aimed at a local inference server.
 *
 * The `llm/stream` waterfall is wrapped so a gated request is not handed to its
 * adapter until a permit is free. A single-queue engine cannot prefill two
 * prompts at once, so concurrent requests only add queue wait and evict the
 * engine's prompt cache; serializing them keeps each request's latency at its
 * solo value. Permits are per provider, so a remote provider is never blocked
 * by local traffic.
 *
 * @module @local/llm-request-queue
 */

export const inject = ['llm']

/** Fallbacks used when the row's config omits or malforms a field. */
const DEFAULTS = {
  providers: ['local'],
  maxConcurrent: 1,
  stallReleaseMs: 900000,
  logWaitMs: 2000,
}

/**
 * Counting semaphore with a stall guard. A held slot that never settles — a
 * consumer that abandons its stream without closing it, say — is released after
 * `stallMs` so the queue cannot deadlock the whole profile.
 */
class Gate {
  /**
   * @param limit - permits available at once.
   * @param stallMs - force-release deadline for one held permit.
   */
  constructor(limit, stallMs) {
    this.limit = limit
    this.stallMs = stallMs
    this.held = 0
    /** @type {Array<() => void>} */
    this.waiting = []
    this.onStall = undefined
  }

  /** @returns a promise resolving to this holder's one-shot release function. */
  acquire() {
    return new Promise((resolve) => {
      if (this.held < this.limit) resolve(this.#grant())
      else this.waiting.push(() => resolve(this.#grant()))
    })
  }

  #grant() {
    this.held += 1
    let settled = false
    const timer = setTimeout(() => {
      if (settled) return
      settled = true
      this.#release()
      this.onStall?.()
    }, this.stallMs)
    timer.unref?.()
    return () => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      this.#release()
    }
  }

  #release() {
    this.held -= 1
    this.waiting.shift()?.()
  }

  /** Release queued waiters so their generators settle instead of hanging. */
  dispose() {
    const queued = this.waiting.splice(0, this.waiting.length)
    for (const grant of queued) grant()
  }
}

/**
 * Plugin entry: install the request gate.
 *
 * @param ctx - plugin context owning the `llm` seam and the logger.
 * @param config - the patch row's config; every field is optional.
 * @returns cleanup that withdraws the listener and drains the queues.
 */
export function apply(ctx, config = {}) {
  const providers = Array.isArray(config.providers) && config.providers.length > 0
    ? config.providers
    : DEFAULTS.providers
  const limit = Number.isInteger(config.maxConcurrent) && config.maxConcurrent > 0
    ? config.maxConcurrent
    : DEFAULTS.maxConcurrent
  const stallMs = Number.isFinite(config.stallReleaseMs) && config.stallReleaseMs > 0
    ? config.stallReleaseMs
    : DEFAULTS.stallReleaseMs
  const logWaitMs = Number.isFinite(config.logWaitMs) && config.logWaitMs >= 0
    ? config.logWaitMs
    : DEFAULTS.logWaitMs

  /** @type {Map<string, Gate>} */
  const gates = new Map()
  const gateFor = (provider) => {
    let gate = gates.get(provider)
    if (gate === undefined) {
      gate = new Gate(limit, stallMs)
      gate.onStall = () =>
        ctx.logger?.warn?.(`llm-request-queue: force-released a stalled "${provider}" slot after ${stallMs} ms`)
      gates.set(provider, gate)
    }
    return gate
  }

  const off = ctx.on('llm/stream', (options, next) => {
    if (!providers.includes(options.provider)) return next()
    const gate = gateFor(options.provider)
    const queuedAt = Date.now()
    return (async function* () {
      const release = await gate.acquire()
      const waitedMs = Date.now() - queuedAt
      if (waitedMs >= logWaitMs) {
        const session = options.sessionId === undefined ? '' : ` session=${options.sessionId}`
        ctx.logger?.info?.(
          `llm-request-queue: "${options.provider}/${options.model}" waited ${(waitedMs / 1000).toFixed(1)} s for a free slot${session}`,
        )
      }
      try {
        yield* next()
      } finally {
        release()
      }
    })()
  })

  ctx.logger?.info?.(
    `llm-request-queue: gating providers [${providers.join(', ')}] at ${limit} concurrent model request(s)`,
  )

  return () => {
    off()
    for (const gate of gates.values()) gate.dispose()
    gates.clear()
  }
}
