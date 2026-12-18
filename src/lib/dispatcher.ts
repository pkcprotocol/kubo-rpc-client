import http2 from 'node:http2'
import { isIP } from 'node:net'
import tls from 'node:tls'
import { logger } from '@libp2p/logger'
import { Agent, Client, Dispatcher } from 'undici'
import { StreamError } from './http/error.ts'

const log = logger('kubo-rpc-client:dispatcher')

/**
 * How a client talks to its Kubo node:
 *
 * - `h2c`: cleartext HTTP/2 (prior knowledge), for an `http:` URL whose node answers HTTP/2
 * - `h2`: HTTP/2 over TLS, for an `https:` URL whose server picks `h2` (ALPN)
 * - `http/1.1`: everything else
 */
export type HttpProtocol = 'h2c' | 'h2' | 'http/1.1'

export interface KuboDispatcherOptions {
  /**
   * `auto` (default) asks the node once whether it speaks HTTP/2 and uses it
   * if so. `never` always uses HTTP/1.1.
   */
  http2?: 'auto' | 'never'
  /**
   * How long the probe waits for the node before it gives up and leaves the
   * question open (ms, default 5000)
   */
  probeTimeout?: number
  /**
   * At most this many pubsub subscriptions are being opened at once (sent,
   * and not yet answered), the rest wait in turn (default 32)
   */
  maxOpeningSubscriptions?: number
  /**
   * undici sends an HTTP/2 PING this often on every connection, and resets a
   * connection whose previous PING is still unanswered by then (ms, default
   * 15000)
   */
  pingInterval?: number
  /**
   * HTTP/2 connections for requests that are not pubsub subscriptions
   * (default 4)
   */
  ordinaryConnections?: number
}

// What a server that announces no limit is assumed to allow: the lowest
// value RFC 9113 recommends a server to allow
const DEFAULT_MAX_CONCURRENT_STREAMS = 100

// Seconds of silence before TCP starts checking that the other end is still
// there (the operating system decides how it checks after that)
const KEEP_ALIVE_INITIAL_DELAY = 15_000

// Node.js reports 2^32 - 1 for a server that announces no limit. undici is
// never asked for more than MAX_STREAMS_PER_CONNECTION streams on a connection.
const MAX_STREAMS_PER_CONNECTION = 1000
const streamLimit = (announced: number | undefined): number => {
  if (announced == null || announced >= 2 ** 31) {
    return DEFAULT_MAX_CONCURRENT_STREAMS
  }
  return Math.min(Math.max(1, announced), MAX_STREAMS_PER_CONNECTION)
}

interface ProbeResult {
  protocol: HttpProtocol
  maxConcurrentStreams: number
}

interface Probe {
  /** undefined: the node gave no answer (down, or not listening yet) */
  result: Promise<ProbeResult | undefined>
  /** ends the probe now, with no answer, and releases its connection and timer */
  cancel(): void
}

/**
 * Asks the node at `url` which protocol it speaks, without sending a
 * request:
 *
 * - `http:` opens an HTTP/2 session by prior knowledge. A node that speaks h2c answers with its SETTINGS frame. One that does not answers the connection preface with an HTTP/1.1 error, which is a protocol error.
 * - `https:` offers `h2` and `http/1.1` in the TLS handshake and reads which one the server picked, then reads its SETTINGS if it picked `h2`.
 *
 * A connection that fails, one closed without a reply, or no answer within
 * `timeout`, is no answer.
 */
function probe (url: URL, timeout: number): Probe {
  let cancel = (): void => {}
  const result = new Promise<ProbeResult | undefined>((resolve) => {
    const host = url.hostname.replace(/^\[(.*)\]$/, '$1')
    const defaultPort = url.protocol === 'https:' ? 443 : 80
    const port = url.port !== '' ? Number(url.port) : defaultPort
    let session: http2.ClientHttp2Session | undefined
    const open: { socket?: tls.TLSSocket } = {}
    let connected = false
    let done = false

    const finish = (answer: ProbeResult | undefined): void => {
      if (done) {
        return
      }
      done = true
      clearTimeout(timer)
      session?.destroy()
      open.socket?.destroy()
      resolve(answer)
    }
    cancel = () => { finish(undefined) }
    const timer = setTimeout(() => { finish(undefined) }, timeout)

    // after a connection was made, a reply that is not HTTP/2 (an HTTP/1.1
    // status line, which Node reads as a protocol error) is a server that does
    // not speak it; a connection closed without a reply tells nothing
    const readSettings = (createConnection?: () => tls.TLSSocket): void => {
      session = http2.connect(url.origin, createConnection != null ? { createConnection } : {})
      session.on('connect', () => { connected = true })
      session.once('remoteSettings', (settings) => {
        finish({
          protocol: url.protocol === 'https:' ? 'h2' : 'h2c',
          maxConcurrentStreams: streamLimit(settings.maxConcurrentStreams)
        })
      })
      session.on('error', (err: Error & { code?: string }) => {
        finish(connected && err.code === 'ERR_HTTP2_ERROR' ? { protocol: 'http/1.1', maxConcurrentStreams: 1 } : undefined)
      })
      session.once('close', () => {
        finish(undefined)
      })
    }

    if (url.protocol !== 'https:') {
      readSettings()
      return
    }

    const socket = open.socket = tls.connect({
      host,
      port,
      servername: isIP(host) === 0 ? host : undefined,
      // the same offer, in the same order, as the connections of Http2Layout
      // make: a server that picks by the client's order then picks the same
      ALPNProtocols: ['h2', 'http/1.1']
    })
    socket.once('error', () => { finish(undefined) })
    socket.once('secureConnect', () => {
      if (socket.alpnProtocol !== 'h2') {
        finish({ protocol: 'http/1.1', maxConcurrentStreams: 1 })
        return
      }
      connected = true
      readSettings(() => socket)
    })
  })

  return { result, cancel }
}

const isPubsubSubscription = (options: Dispatcher.DispatchOptions): boolean => {
  const path = options.path ?? ''
  const query = path.indexOf('?')
  return (query < 0 ? path : path.slice(0, query)).endsWith('/pubsub/sub')
}

// The largest piece of a streamed request body written to an HTTP/2 stream
// at once. undici writes each chunk of a streamed body in one write, and Node
// counts what an HTTP/2 session has not sent yet against its memory limit
// (maxSessionMemory, 10 MB, which undici does not let us change): a chunk
// above it resets the stream with ENHANCE_YOUR_CALM. `add` with progress
// sends a whole file as one chunk.
const MAX_BODY_CHUNK = 64 * 1024

async function * split (source: AsyncIterable<Uint8Array | string>, over: () => boolean): AsyncGenerator<Uint8Array> {
  for await (const chunk of source) {
    const bytes = typeof chunk === 'string' ? new TextEncoder().encode(chunk) : chunk
    for (let start = 0; start < bytes.byteLength; start += MAX_BODY_CHUNK) {
      if (over()) {
        return
      }
      yield bytes.subarray(start, start + MAX_BODY_CHUNK)
    }
  }
}

interface Hooks {
  // the final response headers arrived (not an interim 1xx response)
  started?(): void
  // the response ended or failed, whichever happens first
  done?(): void
}

// A handler that passes every call on to `handler`
function forwarded (handler: Dispatcher.DispatchHandler): Dispatcher.DispatchHandler {
  return {
    onRequestStart: (controller, context) => handler.onRequestStart?.(controller, context),
    onRequestUpgrade: (controller, statusCode, headers, socket) => handler.onRequestUpgrade?.(controller, statusCode, headers, socket),
    onResponseStart: (controller, statusCode, headers, statusMessage) => handler.onResponseStart?.(controller, statusCode, headers, statusMessage),
    onResponseData: (controller, chunk) => handler.onResponseData?.(controller, chunk),
    onResponseStarted: () => handler.onResponseStarted?.(),
    onBodySent: (chunk) => handler.onBodySent?.(chunk),
    onRequestSent: () => handler.onRequestSent?.(),
    onResponseEnd: (controller, trailers) => handler.onResponseEnd?.(controller, trailers),
    onResponseError: (controller, error) => handler.onResponseError?.(controller, error)
  }
}

// The handler of a request with hooks for when its response starts and ends
function hooked (handler: Dispatcher.DispatchHandler, hooks: Hooks): Dispatcher.DispatchHandler {
  let started = false
  let done = false
  const start = (): void => {
    if (!started) {
      started = true
      hooks.started?.()
    }
  }
  const finish = (): void => {
    start()
    if (!done) {
      done = true
      hooks.done?.()
    }
  }
  return {
    ...forwarded(handler),
    onResponseStart: (controller, statusCode, headers, statusMessage) => {
      if (statusCode >= 200) {
        start()
      }
      handler.onResponseStart?.(controller, statusCode, headers, statusMessage)
    },
    onResponseEnd: (controller, trailers) => {
      try {
        handler.onResponseEnd?.(controller, trailers)
      } finally {
        finish()
      }
    },
    onResponseError: (controller, error) => {
      try {
        handler.onResponseError?.(controller, error)
      } finally {
        finish()
      }
    }
  }
}

/**
 * Dispatches a request over HTTP/2, a streamed body (what fetch passes) in
 * pieces no larger than MAX_BODY_CHUNK.
 *
 * undici is given the generator itself, not a Readable of it: it pipes a
 * Readable into the HTTP/2 stream, and a request that then fails while the
 * connection's flow-control window is full ends without an RST_STREAM. The
 * node would not learn that the request is over, and keep working on it.
 *
 * undici goes on reading a generator after its request is over, and does not
 * close it, so that is done here. It closes the source of the body as well.
 */
function dispatchInPieces (client: Client, options: Dispatcher.DispatchOptions, handler: Dispatcher.DispatchHandler): boolean {
  const body = options.body as unknown
  if (body == null || typeof body === 'string' || body instanceof Uint8Array || typeof (body as AsyncIterable<unknown>)[Symbol.asyncIterator] !== 'function') {
    return client.dispatch(options, handler)
  }
  let over = false
  const pieces = split(body as AsyncIterable<Uint8Array | string>, () => over)
  return client.dispatch({ ...options, body: pieces as unknown as Dispatcher.DispatchOptions['body'] }, hooked(handler, {
    done: () => {
      over = true
      pieces.return(undefined).catch(() => {})
    }
  }))
}

/**
 * Kubo reports an error that happens after a streamed response started in its
 * `X-Stream-Error` trailer (JSON with a `Message`), and then ends the response
 * as if it had succeeded. fetch gives no access to trailers, so the response
 * of a pubsub subscription fails here with that error instead, and reading
 * its body throws. Only there: other commands report what failed in their
 * body as well, as results (`QUERY_ERROR` events of `routing.findPeer`, the
 * error text of `files.rm`), and the trailer would take their place.
 */
function failOnStreamError (handler: Dispatcher.DispatchHandler): Dispatcher.DispatchHandler {
  return {
    ...forwarded(handler),
    onResponseEnd: (controller, trailers) => {
      const streamError = trailers?.['x-stream-error']
      if (streamError == null || streamError === '') {
        handler.onResponseEnd?.(controller, trailers)
        return
      }
      const text = Array.isArray(streamError) ? streamError.join(', ') : String(streamError)
      let message = text
      try {
        message = JSON.parse(text).Message ?? text
      } catch {}
      // Later, not now: undici's fetch hooks its response stream to errors a
      // few microtasks after the headers arrived, and a response that arrived
      // whole in one read ends before that. An error reported now would
      // leave the stream neither errored nor closed, and reading it would
      // never end.
      setImmediate(() => {
        handler.onResponseError?.(controller, new StreamError(message))
      })
    }
  }
}

/**
 * How requests reach the node once its protocol is known
 */
interface Layout {
  dispatch(options: Dispatcher.DispatchOptions, handler: Dispatcher.DispatchHandler): boolean
  dispatchSubscription(options: Dispatcher.DispatchOptions, handler: Dispatcher.DispatchHandler): boolean
  close(): Promise<void>
  destroy(error: Error | null): Promise<void>
}

/**
 * HTTP/1.1. A pubsub subscription is a request whose response does not end
 * while the topic is subscribed, so it keeps its connection busy all that
 * time. Each one gets a connection of its own, made for it and closed when
 * its response ends. Every other request goes through an `Agent`, which then
 * holds only the connections those requests use.
 */
class Http1Layout implements Layout {
  readonly #origin: string
  readonly #agent: Agent
  readonly #subscriptionClients = new Set<Client>()

  constructor (origin: string) {
    this.#origin = origin
    this.#agent = new Agent(Http1Layout.options())
  }

  static options (): Agent.Options {
    return {
      bodyTimeout: 0,
      // undici offers h2 over TLS unless told not to
      allowH2: false,
      connect: { keepAlive: true, keepAliveInitialDelay: KEEP_ALIVE_INITIAL_DELAY }
    }
  }

  dispatch (options: Dispatcher.DispatchOptions, handler: Dispatcher.DispatchHandler): boolean {
    return this.#agent.dispatch(options, handler)
  }

  dispatchSubscription (options: Dispatcher.DispatchOptions, handler: Dispatcher.DispatchHandler): boolean {
    const client = new Client(this.#origin, Http1Layout.options())
    this.#subscriptionClients.add(client)
    return client.dispatch(options, hooked(handler, {
      done: () => {
        if (this.#subscriptionClients.delete(client)) {
          // not from inside the client's own callback
          queueMicrotask(() => { client.destroy().catch(() => {}) })
        }
      }
    }))
  }

  async close (): Promise<void> {
    await Promise.all([this.#agent.close(), ...[...this.#subscriptionClients].map(async (client) => client.close())])
  }

  async destroy (error: Error | null): Promise<void> {
    await Promise.all([this.#agent.destroy(error), ...[...this.#subscriptionClients].map(async (client) => client.destroy(error))])
  }
}

interface Connection {
  client: Client
  // subscriptions open on it
  subscriptions: number
}

/**
 * HTTP/2 (h2c or h2). One connection carries many requests (streams), up to
 * the limit the server announces. Pubsub subscriptions get connections of
 * their own, each filled up to that limit, so that a request that fails, and
 * the connection it takes down with it, cannot end subscriptions. Every other
 * request goes on a few connections of its own.
 *
 * A connection whose network path died without being closed (the other end
 * is gone, a NAT forgot it) looks open forever, and so do the subscriptions
 * on it. undici sends a PING every `pingInterval`, and resets the connection
 * when the previous PING is still unanswered by then, which fails every
 * request on it: a dead connection is closed between one and two intervals
 * after it went silent.
 */
class Http2Layout implements Layout {
  readonly #origin: string
  readonly #protocol: 'h2c' | 'h2'
  readonly #streams: number
  readonly #pingInterval: number
  readonly #ordinary: Array<Connection | undefined>
  #nextOrdinary = 0
  readonly #subscriptionConnections = new Set<Connection>()
  // subscription connections with a stream to spare
  readonly #withRoom = new Set<Connection>()

  constructor (origin: string, protocol: 'h2c' | 'h2', maxConcurrentStreams: number, options: Required<KuboDispatcherOptions>) {
    this.#origin = origin
    this.#protocol = protocol
    this.#streams = Math.max(1, maxConcurrentStreams)
    this.#pingInterval = options.pingInterval
    this.#ordinary = new Array(Math.max(1, options.ordinaryConnections)).fill(undefined)
  }

  #newConnection (): Connection {
    const client = new Client(this.#origin, {
      allowH2: true,
      // 0 is no timeout. undici sets an HTTP/2 body timeout with setTimeout()
      // per request, which warns for a value above 32 bits
      bodyTimeout: 0,
      pipelining: this.#streams,
      h2Options: {
        useH2c: this.#protocol === 'h2c',
        maxConcurrentStreams: this.#streams,
        pingInterval: this.#pingInterval
      },
      // offer h2 before http/1.1 over TLS, as the probe does (undici offers
      // http/1.1 first by default)
      connect: { keepAlive: true, keepAliveInitialDelay: KEEP_ALIVE_INITIAL_DELAY, preferH2: true }
    })
    const connection: Connection = { client, subscriptions: 0 }
    client.on('disconnect', (_origin, _targets, error) => {
      if (connection.subscriptions > 0) {
        log.error('lost the HTTP/2 connection to %s carrying %d subscriptions: %s', this.#origin, connection.subscriptions, error?.message)
      }
    })
    return connection
  }

  dispatch (options: Dispatcher.DispatchOptions, handler: Dispatcher.DispatchHandler): boolean {
    const slot = this.#nextOrdinary
    this.#nextOrdinary = (slot + 1) % this.#ordinary.length
    let connection = this.#ordinary[slot]
    if (connection == null || connection.client.destroyed) {
      connection = this.#newConnection()
      this.#ordinary[slot] = connection
    }
    return dispatchInPieces(connection.client, options, handler)
  }

  dispatchSubscription (options: Dispatcher.DispatchOptions, handler: Dispatcher.DispatchHandler): boolean {
    let connection: Connection | undefined = this.#withRoom.values().next().value
    if (connection == null) {
      connection = this.#newConnection()
      this.#subscriptionConnections.add(connection)
      this.#withRoom.add(connection)
    }
    const taken = connection
    taken.subscriptions++
    if (taken.subscriptions >= this.#streams) {
      this.#withRoom.delete(taken)
    }
    return dispatchInPieces(taken.client, options, hooked(handler, {
      done: () => {
        taken.subscriptions--
        this.#withRoom.delete(taken)
        if (taken.subscriptions === 0 && this.#withRoom.size > 0) {
          // empty, and another connection has room: this one is not needed
          this.#subscriptionConnections.delete(taken)
          queueMicrotask(() => { taken.client.destroy().catch(() => {}) })
        } else {
          this.#withRoom.add(taken)
        }
      }
    }))
  }

  #connections (): Connection[] {
    return [...this.#subscriptionConnections, ...this.#ordinary.filter((connection): connection is Connection => connection != null)]
  }

  async close (): Promise<void> {
    await Promise.all(this.#connections().map(async ({ client }) => client.close()))
  }

  async destroy (error: Error | null): Promise<void> {
    await Promise.all(this.#connections().map(async ({ client }) => client.destroy(error)))
  }

  /** for tests */
  stats (): { subscriptionConnections: number[], ordinaryConnections: number } {
    return {
      subscriptionConnections: [...this.#subscriptionConnections].map(({ subscriptions }) => subscriptions),
      ordinaryConnections: this.#ordinary.filter((connection) => connection != null).length
    }
  }
}

type Pending = [Dispatcher.DispatchOptions, Dispatcher.DispatchHandler]

/**
 * The dispatcher a client sends its requests through in Node.js when none is
 * passed to `create()`. Each client gets its own, so the global dispatcher of
 * the process (`setGlobalDispatcher`) has no effect on it.
 *
 * Before its first request it asks the node which protocol it speaks (see
 * `probe()`), and keeps the answer for the rest of its life. A node that gave
 * no answer (down, or not listening yet) is asked again on the next request,
 * and the requests that waited go out over HTTP/1.1, where they fail the way
 * they would have without the probe.
 *
 * Over HTTP/1.1 every pubsub subscription takes a connection, and so a local
 * TCP port, of its own: a node runs out at a few tens of thousands. Over
 * HTTP/2 a few hundred subscriptions share one connection.
 *
 * Responses have no body timeout: undici's default ends a response body that
 * receives nothing for 300 seconds, and a pubsub subscription to a quiet
 * topic, or any other streaming command, can stay silent for much longer.
 *
 * At most `maxOpeningSubscriptions` subscriptions are opened at once. When a
 * connection carrying hundreds of them drops, all of them fail together and
 * are usually subscribed again at once; they then reach the node in turn.
 *
 * A request to another origin than the node's (fetch following a redirect)
 * goes through an undici `Agent`, over HTTP/1.1.
 */
export class KuboDispatcher extends Dispatcher {
  readonly #url: URL
  readonly #origin: string
  readonly #options: Required<KuboDispatcherOptions>
  #layout?: Layout
  #protocol?: HttpProtocol
  // for requests sent while the node has given no answer
  #http1?: Http1Layout
  #probing = false
  #pending: Pending[] = []
  #opening = 0
  readonly #waitingSubscriptions: Pending[] = []
  // for requests to another origin
  #elsewhere?: Agent
  // the probe running, if any
  #probed?: Promise<void>
  #cancelProbe?: () => void
  #closed = false
  #destroyed = false

  constructor (url: URL | string, options: KuboDispatcherOptions = {}) {
    super()
    this.#url = new URL(url)
    this.#origin = this.#url.origin
    this.#options = {
      http2: options.http2 ?? 'auto',
      probeTimeout: options.probeTimeout ?? 5_000,
      maxOpeningSubscriptions: Math.max(1, options.maxOpeningSubscriptions ?? 32),
      pingInterval: options.pingInterval ?? 15_000,
      ordinaryConnections: options.ordinaryConnections ?? 4
    }
    if (this.#options.http2 === 'never' || (this.#url.protocol !== 'http:' && this.#url.protocol !== 'https:')) {
      this.#choose('http/1.1', 1)
    }
  }

  /**
   * The protocol this dispatcher talks to its node with, once it is known
   */
  get protocol (): HttpProtocol | undefined {
    return this.#protocol
  }

  /** for tests */
  get layout (): Layout | undefined {
    return this.#layout
  }

  #choose (protocol: HttpProtocol, maxConcurrentStreams: number): void {
    this.#protocol = protocol
    if (protocol === 'http/1.1') {
      this.#layout = this.#http1 ?? new Http1Layout(this.#origin)
      this.#http1 = undefined
    } else {
      this.#layout = new Http2Layout(this.#origin, protocol, maxConcurrentStreams, this.#options)
    }
  }

  dispatch (options: Dispatcher.DispatchOptions, handler: Dispatcher.DispatchHandler): boolean {
    if (this.#closed) {
      queueMicrotask(() => { handler.onResponseError?.(null as unknown as Dispatcher.DispatchController, new Error('The dispatcher is closed')) })
      return false
    }
    if (!this.#isOwnOrigin(options.origin)) {
      this.#elsewhere ??= new Agent(Http1Layout.options())
      return this.#elsewhere.dispatch(options, handler)
    }
    if (this.#layout == null) {
      this.#pending.push([options, handler])
      this.#probe()
      return true
    }
    return this.#send(this.#layout, options, handler)
  }

  #isOwnOrigin (origin: Dispatcher.DispatchOptions['origin']): boolean {
    if (origin == null) {
      return true
    }
    const value = String(origin)
    if (value === this.#origin) {
      return true
    }
    try {
      return new URL(value).origin === this.#origin
    } catch {
      return true
    }
  }

  #probe (): void {
    if (this.#probing) {
      return
    }
    this.#probing = true
    const running = probe(this.#url, this.#options.probeTimeout)
    this.#cancelProbe = running.cancel
    this.#probed = running.result.then((answer) => {
      this.#probing = false
      this.#cancelProbe = undefined
      // closed but not destroyed: the requests still pending go out, and
      // close() waits for them
      if (this.#destroyed) {
        return
      }
      let layout: Layout
      if (answer == null) {
        log('%s gave no answer to the protocol probe, will ask again on the next request', this.#origin)
        this.#http1 ??= new Http1Layout(this.#origin)
        layout = this.#http1
      } else {
        this.#choose(answer.protocol, answer.maxConcurrentStreams)
        log('%s speaks %s%s', this.#origin, answer.protocol, answer.protocol === 'http/1.1' ? '' : `, ${answer.maxConcurrentStreams} streams per connection`)
        layout = this.#layout as Layout
      }
      const pending = this.#pending
      this.#pending = []
      for (const [options, handler] of pending) {
        this.#send(layout, options, handler)
      }
    })
  }

  #send (layout: Layout, options: Dispatcher.DispatchOptions, handler: Dispatcher.DispatchHandler): boolean {
    // only the handlers of fetch and of undici's own API: an old-style handler
    // is passed on as it is
    if (typeof handler.onRequestStart !== 'function') {
      return layout.dispatch(options, handler)
    }
    if (!isPubsubSubscription(options)) {
      return layout.dispatch(options, handler)
    }
    handler = failOnStreamError(handler)
    if (this.#opening >= this.#options.maxOpeningSubscriptions) {
      this.#waitingSubscriptions.push([options, handler])
      return true
    }
    return this.#openSubscription(layout, options, handler)
  }

  #openSubscription (layout: Layout, options: Dispatcher.DispatchOptions, handler: Dispatcher.DispatchHandler): boolean {
    this.#opening++
    return layout.dispatchSubscription(options, hooked(handler, {
      started: () => {
        this.#opening--
        // Later, not now: a connection that cannot be made fails every
        // request queued on it in one loop, and undici asserts that none was
        // added to it meanwhile. A waiting subscription sent from inside that
        // loop lands on that connection, and the assertion throws where
        // nothing can catch it.
        queueMicrotask(() => { this.#openWaitingSubscriptions() })
      }
    }))
  }

  #openWaitingSubscriptions (): void {
    while (this.#opening < this.#options.maxOpeningSubscriptions && this.#waitingSubscriptions.length > 0 && !this.#closed) {
      const [options, handler] = this.#waitingSubscriptions.shift() as Pending
      // the layout may have changed since it was queued (a node that gave no
      // answer, and answered since)
      this.#openSubscription(this.#layout ?? this.#http1 as Layout, options, handler)
    }
  }

  close (): Promise<void>
  close (callback: () => void): void
  close (callback?: () => void): Promise<void> | undefined {
    const closing = this.#end(async (target) => target.close(), null, true)
    if (callback == null) {
      return closing
    }
    closing.then(callback, callback)
  }

  destroy (): Promise<void>
  destroy (error: Error | null): Promise<void>
  destroy (callback: () => void): void
  destroy (error: Error | null, callback: () => void): void
  destroy (errorOrCallback?: Error | null | (() => void), callback?: () => void): Promise<void> | undefined {
    const error = typeof errorOrCallback === 'function' ? null : errorOrCallback ?? null
    const done = typeof errorOrCallback === 'function' ? errorOrCallback : callback
    const destroying = this.#end(async (target) => target.destroy(error), error, false)
    if (done == null) {
      return destroying
    }
    destroying.then(done, done)
  }

  /**
   * close() (`graceful`) sends the requests it accepted while the probe ran
   * once the probe answers, and waits for them, as undici's `close()` does.
   * A pubsub subscription does not end by itself, so one that has not been
   * sent yet fails instead: waiting for it could keep close() pending forever.
   * destroy() fails everything that has not been sent, and stops a probe
   * still running.
   */
  async #end (end: (target: Layout | Agent) => Promise<void>, error: Error | null, graceful: boolean): Promise<void> {
    this.#closed = true
    this.#destroyed ||= !graceful
    const failed = error ?? new Error('The dispatcher is closed')
    const unsent = [...this.#pending, ...this.#waitingSubscriptions.splice(0)]
    this.#pending = graceful ? unsent.filter(([options]) => !isPubsubSubscription(options)) : []
    for (const entry of unsent) {
      if (!this.#pending.includes(entry)) {
        entry[1].onResponseError?.(null as unknown as Dispatcher.DispatchController, failed)
      }
    }
    if (graceful) {
      await this.#probed
    } else {
      // nothing waits for its answer any more
      this.#cancelProbe?.()
    }
    const targets = [this.#layout, this.#http1, this.#elsewhere].filter((target): target is Layout | Agent => target != null)
    await Promise.all(targets.map(end))
  }
}

export function createDispatcher (url: URL, options: KuboDispatcherOptions = {}): Dispatcher {
  return new KuboDispatcher(url, options)
}
