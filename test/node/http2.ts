import fs from 'node:fs'
import http from 'node:http'
import http2 from 'node:http2'
import https from 'node:https'
import net from 'node:net'
import path from 'node:path'
import { Readable } from 'node:stream'
import tls from 'node:tls'
import { expect } from 'aegir/chai'
import { fetch, request } from 'undici'
import { create } from '../../src/index.ts'
import { KuboDispatcher } from '../../src/lib/dispatcher.ts'
import { factory } from '../utils/factory.ts'
import type { KuboRPCClient } from '../../src/index.ts'
import type { KuboDispatcherOptions } from '../../src/lib/dispatcher.ts'
import type { KuboNode } from 'ipfsd-ctl'

const f = factory()

async function pWaitFor (condition: () => boolean, { timeout = 10_000, interval = 10 }: { timeout?: number, interval?: number } = {}): Promise<void> {
  const deadline = Date.now() + timeout
  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error('timed out')
    }
    await new Promise(resolve => setTimeout(resolve, interval))
  }
}

const ID = 'QmfGBRT6BbWJd7yUc2uYdaUZJBbnEFvTqehPFoSMQ6wgdr'
const TLS = {
  cert: fs.readFileSync(path.join(process.cwd(), 'test/fixtures/tls/cert.pem')),
  key: fs.readFileSync(path.join(process.cwd(), 'test/fixtures/tls/key.pem'))
}

interface Server {
  url: string
  port: number
  close(): Promise<void>
}

async function listen (server: net.Server, port = 0): Promise<number> {
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject)
    server.listen(port, '127.0.0.1', () => { resolve() })
  })
  const address = server.address()
  if (address == null || typeof address === 'string') {
    throw new Error('no port')
  }
  return address.port
}

async function close (server: net.Server | http2.Http2Server | http2.Http2SecureServer): Promise<void> {
  if ('closeAllConnections' in server && typeof server.closeAllConnections === 'function') {
    server.closeAllConnections()
  }
  await new Promise<void>(resolve => server.close(() => { resolve() }))
}

const subscribe = async (ipfs: KuboRPCClient, topic: string, onError: (err: Error) => void = () => {}): Promise<void> =>
  ipfs.pubsub.subscribe(topic, () => {}, { onError })

/**
 * A fake node speaking h2c (Node's HTTP/2 server without TLS). It answers
 * `id`, and holds the response headers of every pubsub subscription until
 * the test answers it.
 */
async function startH2cServer (port = 0): Promise<Server & { subscriptions: http2.ServerHttp2Stream[], sessions: number }> {
  const server = http2.createServer()
  const sessions = new Set<http2.ServerHttp2Session>()
  const fake = {
    url: '',
    port: 0,
    subscriptions: [] as http2.ServerHttp2Stream[],
    sessions: 0,
    close: async () => {
      for (const session of sessions) {
        session.destroy()
      }
      await close(server)
    }
  }
  server.on('session', (session) => {
    sessions.add(session)
    fake.sessions++
    session.on('close', () => sessions.delete(session))
  })
  server.on('stream', (stream: http2.ServerHttp2Stream, headers) => {
    stream.on('error', () => {})
    const requestPath = String(headers[':path'])
    stream.resume()
    if (requestPath.startsWith('/api/v0/pubsub/sub')) {
      fake.subscriptions.push(stream)
      return
    }
    stream.respond({ ':status': 200, 'content-type': 'application/json' })
    stream.end(JSON.stringify({ ID, Addresses: [] }))
  })
  fake.port = await listen(server as unknown as net.Server, port)
  fake.url = `http://127.0.0.1:${fake.port}`
  return fake
}

/** A fake node that speaks only HTTP/1.1, and remembers whether it was sent an HTTP/2 preface */
async function startHttp1Server (): Promise<Server & { prefaces: number, requests: number }> {
  const server = http.createServer((req, res) => {
    fake.requests++
    req.resume()
    req.on('end', () => {
      res.writeHead(200, { 'content-type': 'application/json' })
      res.end(JSON.stringify({ ID, Addresses: [] }))
    })
  })
  server.on('connection', (socket) => {
    socket.once('data', (chunk) => {
      if (chunk.toString('latin1').startsWith('PRI * HTTP/2.0')) {
        fake.prefaces++
      }
    })
  })
  const fake = { url: '', port: 0, prefaces: 0, requests: 0, close: async () => { await close(server) } }
  fake.port = await listen(server)
  fake.url = `http://127.0.0.1:${fake.port}`
  return fake
}

/**
 * A TCP proxy in front of `target`, able to stop forwarding without closing
 * anything: to the client the connections look open and nothing answers
 */
async function startProxy (target: number): Promise<Server & { blackhole(from?: number): void, connections: number }> {
  const pairs: Array<[net.Socket, net.Socket]> = []
  let blackholed = false
  const server = net.createServer((client) => {
    proxy.connections++
    const upstream = net.connect(target, '127.0.0.1')
    client.on('error', () => {})
    upstream.on('error', () => {})
    client.pipe(upstream).pipe(client)
    pairs.push([client, upstream])
    if (blackholed) {
      client.unpipe(upstream)
      upstream.unpipe(client)
    }
  })
  const proxy = {
    url: '',
    port: 0,
    connections: 0,
    // the connections from the `from`-th accepted one on, and every later one
    blackhole: (from = 0) => {
      blackholed = true
      for (const [client, upstream] of pairs.slice(from)) {
        client.unpipe(upstream)
        upstream.unpipe(client)
        client.pause()
        upstream.pause()
      }
    },
    close: async () => {
      for (const [client, upstream] of pairs) {
        client.destroy()
        upstream.destroy()
      }
      await close(server)
    }
  }
  proxy.port = await listen(server)
  proxy.url = `http://127.0.0.1:${proxy.port}`
  return proxy
}

/**
 * A TLS reverse proxy in front of the Kubo RPC at `target`, speaking HTTP/2
 * (ALPN `h2` only, `maxConcurrentStreams` announced) or HTTP/1.1 only
 */
// undici destroys a stream it was given as a request body once sent, which for
// an incoming HTTP/2 stream would also end the response on it
async function * readAll (source: NodeJS.ReadableStream): AsyncGenerator<Uint8Array> {
  for await (const chunk of source) {
    yield typeof chunk === 'string' ? new TextEncoder().encode(chunk) : chunk
  }
}

async function startTlsProxy (target: string, protocol: 'h2' | 'http/1.1', maxConcurrentStreams = 10): Promise<Server> {
  const forward = (method: string, requestPath: string, headers: http.IncomingHttpHeaders, body: NodeJS.ReadableStream,
    respond: (status: number, headers: Record<string, string | string[]>, body: NodeJS.ReadableStream) => void, fail: () => void): void => {
    const forwarded: Record<string, string> = {}
    for (const [name, value] of Object.entries(headers)) {
      if (!name.startsWith(':') && name !== 'host' && name !== 'connection' && typeof value === 'string') {
        forwarded[name] = value
      }
    }
    request(`${target}${requestPath}`, { method: method as 'POST', headers: forwarded, body: Readable.from(readAll(body)), bodyTimeout: 0 })
      .then((response) => {
        const out: Record<string, string | string[]> = {}
        for (const [name, value] of Object.entries(response.headers)) {
          if (value != null && !['connection', 'transfer-encoding', 'keep-alive', 'trailer'].includes(name)) {
            out[name] = value
          }
        }
        respond(response.statusCode, out, response.body)
      }, fail)
  }

  let server: http2.Http2SecureServer | https.Server
  if (protocol === 'h2') {
    const h2 = http2.createSecureServer({ ...TLS, allowHTTP1: false, settings: { maxConcurrentStreams } })
    h2.on('stream', (stream: http2.ServerHttp2Stream, headers) => {
      stream.on('error', () => {})
      forward(String(headers[':method']), String(headers[':path']), headers, stream, (status, out, body) => {
        if (stream.destroyed) {
          return
        }
        stream.respond({ ':status': status, ...out })
        body.pipe(stream)
        stream.on('close', () => { (body as unknown as { destroy(): void }).destroy() })
      }, () => { stream.destroy() })
    })
    server = h2
  } else {
    server = https.createServer({ ...TLS, ALPNProtocols: ['http/1.1'] }, (req, res) => {
      forward(req.method ?? 'POST', req.url ?? '/', req.headers, req, (status, out, body) => {
        res.writeHead(status, out)
        // send the headers now: a pubsub subscription has no body until a
        // message arrives
        res.flushHeaders()
        body.pipe(res)
        res.on('close', () => { (body as unknown as { destroy(): void }).destroy() })
      }, () => { res.destroy() })
    })
  }
  const port = await listen(server as unknown as net.Server)
  return { url: `https://127.0.0.1:${port}`, port, close: async () => { await close(server) } }
}

function stats (dispatcher: KuboDispatcher): { subscriptionConnections: number[], ordinaryConnections: number } {
  const layout = dispatcher.layout as unknown as { stats?(): { subscriptionConnections: number[], ordinaryConnections: number } }
  if (layout?.stats == null) {
    throw new Error(`no HTTP/2 layout (protocol ${dispatcher.protocol})`)
  }
  return layout.stats()
}

// trusts the self-signed fixture certificate while `fn` runs, then puts the
// setting back the way it was
async function withSelfSignedCertificate (fn: () => Promise<void>): Promise<void> {
  const before = process.env.NODE_TLS_REJECT_UNAUTHORIZED
  process.env.NODE_TLS_REJECT_UNAUTHORIZED = '0'
  try {
    await fn()
  } finally {
    if (before == null) {
      delete process.env.NODE_TLS_REJECT_UNAUTHORIZED
    } else {
      process.env.NODE_TLS_REJECT_UNAUTHORIZED = before
    }
  }
}

/**
 * A fake node over TLS that offers `h2` and `http/1.1`, and records the
 * protocol of every request it answers. `pick` chooses among the protocols
 * the client offers, in the client's order (the default, Node's own
 * choice, prefers `h2`).
 */
async function startTlsServer (pick?: (offered: string[]) => string): Promise<Server & { protocols: string[] }> {
  const body = JSON.stringify({ ID, Addresses: [] })
  const h2 = http2.createServer((req, res) => {
    req.resume()
    req.on('end', () => {
      fake.protocols.push('h2')
      res.writeHead(200, { 'content-type': 'application/json' }).end(body)
    })
  })
  const h1 = http.createServer((req, res) => {
    req.resume()
    req.on('end', () => {
      fake.protocols.push('http/1.1')
      res.writeHead(200, { 'content-type': 'application/json' }).end(body)
    })
  })
  const server = tls.createServer({
    ...TLS,
    ...(pick != null
      ? { ALPNCallback: ({ protocols }: { protocols: string[] }) => pick(protocols) }
      : { ALPNProtocols: ['h2', 'http/1.1'] })
  }, (socket) => {
    socket.on('error', () => {})
    if (socket.alpnProtocol === 'h2') {
      h2.emit('connection', socket)
    } else {
      h1.emit('connection', socket)
    }
  })
  const fake = {
    url: '',
    port: 0,
    protocols: [] as string[],
    close: async () => {
      h1.closeAllConnections()
      await close(server)
    }
  }
  fake.port = await listen(server)
  fake.url = `https://127.0.0.1:${fake.port}`
  return fake
}

describe('http2', function () {
  this.timeout(120 * 1000)
  const dispatchers: KuboDispatcher[] = []
  const servers: Server[] = []

  const client = (url: string, options: KuboDispatcherOptions = {}): { ipfs: KuboRPCClient, dispatcher: KuboDispatcher } => {
    const dispatcher = new KuboDispatcher(url, options)
    dispatchers.push(dispatcher)
    return { ipfs: create({ url, dispatcher }), dispatcher }
  }

  afterEach(async () => {
    await Promise.all(dispatchers.splice(0).map(async (dispatcher) => dispatcher.destroy()))
    await Promise.all(servers.splice(0).map(async (server) => server.close()))
  })

  describe('probe', function () {
    it('picks HTTP/1.1 for a node that does not speak h2c', async () => {
      const server = await startHttp1Server()
      servers.push(server)
      const { ipfs, dispatcher } = client(server.url)

      const id = await ipfs.id()

      expect(id.id.toString()).to.equal(ID)
      expect(dispatcher.protocol).to.equal('http/1.1')
      expect(server.prefaces).to.equal(1)
    })

    it('asks only once', async () => {
      const server = await startHttp1Server()
      servers.push(server)
      const { ipfs } = client(server.url)

      await Promise.all([ipfs.id(), ipfs.id(), ipfs.id()])
      await ipfs.id()

      expect(server.prefaces).to.equal(1)
      expect(server.requests).to.equal(4)
    })

    it('does not ask with http2: never', async () => {
      const server = await startHttp1Server()
      servers.push(server)
      const { ipfs, dispatcher } = client(server.url, { http2: 'never' })

      await ipfs.id()

      expect(dispatcher.protocol).to.equal('http/1.1')
      expect(server.prefaces).to.equal(0)
    })

    it('is skipped by create() when a dispatcher is passed', async () => {
      const server = await startHttp1Server()
      servers.push(server)
      const { Agent } = await import('undici')
      const agent = new Agent()
      const ipfs = create({ url: server.url, dispatcher: agent })

      await ipfs.id()

      expect(server.prefaces).to.equal(0)
      await agent.close()
    })

    it('keeps no answer from a node that is not listening yet, and asks again', async () => {
      // a port nothing listens on
      const placeholder = net.createServer()
      const port = await listen(placeholder)
      await close(placeholder)
      const { ipfs, dispatcher } = client(`http://127.0.0.1:${port}`)

      await expect(ipfs.id()).to.eventually.be.rejected()
      expect(dispatcher.protocol).to.be.undefined()

      const server = await startH2cServer(port)
      servers.push(server)
      const id = await ipfs.id()

      expect(id.id.toString()).to.equal(ID)
      expect(dispatcher.protocol).to.equal('h2c')
    })

    it('keeps no answer from a node that closes the connection without replying, and asks again', async () => {
      // accepts the connection, reads the HTTP/2 preface, and closes without a word
      const silent = net.createServer((socket) => {
        socket.on('error', () => {})
        socket.once('data', () => { socket.destroy() })
      })
      const port = await listen(silent)
      const { ipfs, dispatcher } = client(`http://127.0.0.1:${port}`)

      await expect(ipfs.id()).to.eventually.be.rejected()
      expect(dispatcher.protocol).to.be.undefined()
      await close(silent)

      const server = await startH2cServer(port)
      servers.push(server)
      await ipfs.id()

      expect(dispatcher.protocol).to.equal('h2c')
    })

    it('is told http2: never by create()', async () => {
      const server = await startHttp1Server()
      servers.push(server)
      const ipfs = create({ url: server.url, http2: 'never' })

      await ipfs.id()

      expect(server.prefaces).to.equal(0)
      expect(server.requests).to.equal(1)
    })

    it('sends a request redirected to another origin there', async () => {
      const target = await startHttp1Server()
      servers.push(target)
      // a node speaking h2c that redirects every request to `target`
      const h2c = http2.createServer((req, res) => {
        req.resume()
        res.writeHead(307, { location: `${target.url}${req.url}` })
        res.end()
      })
      const port = await listen(h2c as unknown as net.Server)
      servers.push({ url: '', port, close: async () => { await close(h2c) } })
      const { ipfs, dispatcher } = client(`http://127.0.0.1:${port}`)

      const id = await ipfs.id()

      expect(dispatcher.protocol).to.equal('h2c')
      expect(id.id.toString()).to.equal(ID)
      expect(target.requests).to.equal(1)
    })

    describe('over TLS', function () {
      it('keeps HTTP/1.1 with http2: never, even when the server offers h2', async () => {
        await withSelfSignedCertificate(async () => {
          const server = await startTlsServer()
          servers.push(server)
          const { ipfs, dispatcher } = client(server.url, { http2: 'never' })

          await ipfs.id()
          await subscribe(ipfs, 'never').catch(() => {})

          expect(dispatcher.protocol).to.equal('http/1.1')
          expect(server.protocols).to.not.include('h2')
          expect(server.protocols).to.not.be.empty()
        })
      })

      it('sends its requests over the protocol the probe found, with a server that picks the client\'s first choice', async () => {
        await withSelfSignedCertificate(async () => {
          const server = await startTlsServer((offered) => offered[0])
          servers.push(server)
          const { ipfs, dispatcher } = client(server.url)

          await ipfs.id()

          expect(dispatcher.protocol).to.equal('h2')
          expect(server.protocols).to.deep.equal(['h2'])
        })
      })
    })
  })

  describe('close', function () {
    it('sends the requests it accepted while the probe ran before it closes', async () => {
      const server = await startHttp1Server()
      servers.push(server)
      const dispatcher = new KuboDispatcher(server.url)
      dispatchers.push(dispatcher)

      const answer = request(`${server.url}/api/v0/id`, { method: 'POST', dispatcher })
      await dispatcher.close()

      const response = await answer
      expect(response.statusCode).to.equal(200)
      expect(await response.body.json()).to.have.property('ID', ID)
    })

    it('fails the subscriptions waiting for the probe when it closes, rather than wait for them', async () => {
      const server = await startH2cServer()
      servers.push(server)
      const dispatcher = new KuboDispatcher(server.url)
      dispatchers.push(dispatcher)

      const failing = expect(request(`${server.url}/api/v0/pubsub/sub?arg=closing`, { method: 'POST', dispatcher }))
        .to.eventually.be.rejectedWith('The dispatcher is closed')
      await dispatcher.close()

      await failing
      expect(server.subscriptions).to.be.empty()
    })
  })

  describe('pacing', function () {
    it('opens at most maxOpeningSubscriptions subscriptions at once', async () => {
      const server = await startH2cServer()
      servers.push(server)
      const { ipfs } = client(server.url, { maxOpeningSubscriptions: 32 })

      const subscribing = Array.from({ length: 100 }, async (_, i) => subscribe(ipfs, `topic-${i}`))
      let answered = 0
      const highest: number[] = []
      while (answered < 100) {
        const before = answered
        await pWaitFor(() => server.subscriptions.length > before, { interval: 10 })
        // give the dispatcher time to send more than it should
        await new Promise(resolve => setTimeout(resolve, 50))
        highest.push(server.subscriptions.length - answered)
        for (const stream of server.subscriptions.slice(answered)) {
          stream.respond({ ':status': 200, 'content-type': 'application/json' })
        }
        answered = server.subscriptions.length
      }
      await Promise.all(subscribing)

      expect(Math.max(...highest)).to.equal(32)
      expect(server.subscriptions).to.have.lengthOf(100)
    })

    it('keeps a subscription opening until its final answer, not an interim one', async () => {
      const server = await startH2cServer()
      servers.push(server)
      const { ipfs } = client(server.url, { maxOpeningSubscriptions: 1 })

      const first = subscribe(ipfs, 'first')
      const second = subscribe(ipfs, 'second')
      await pWaitFor(() => server.subscriptions.length === 1)
      server.subscriptions[0].additionalHeaders({ ':status': 103, link: '</x>; rel=preload' })
      await new Promise(resolve => setTimeout(resolve, 200))

      expect(server.subscriptions).to.have.lengthOf(1)
      server.subscriptions[0].respond({ ':status': 200, 'content-type': 'application/json' })
      await pWaitFor(() => server.subscriptions.length === 2)
      server.subscriptions[1].respond({ ':status': 200, 'content-type': 'application/json' })
      await Promise.all([first, second])
    })

    it('fails the subscriptions of a node that went away, those waiting their turn included, without throwing', async () => {
      const server = await startH2cServer()
      servers.push(server)
      const { ipfs } = client(server.url, { maxOpeningSubscriptions: 32 })
      // the node is known to speak h2c, then goes away
      await ipfs.id()
      await server.close()
      servers.splice(servers.indexOf(server), 1)

      // undici fails every request queued on a connection that cannot be made
      // in one loop, and asserts that none was added to it meanwhile: a
      // subscription that waited its turn must not be sent from inside it
      const thrown: Error[] = []
      const onUncaught = (err: Error): void => { thrown.push(err) }
      const listeners = process.listeners('uncaughtException')
      process.removeAllListeners('uncaughtException')
      process.on('uncaughtException', onUncaught)
      try {
        const results = await Promise.allSettled(Array.from({ length: 200 }, async (_, i) => subscribe(ipfs, `topic-${i}`)))
        await new Promise(resolve => setTimeout(resolve, 200))

        expect(thrown.map(err => err.message)).to.deep.equal([])
        expect(results.filter(result => result.status === 'rejected')).to.have.lengthOf(200)
      } finally {
        process.off('uncaughtException', onUncaught)
        for (const listener of listeners) {
          process.on('uncaughtException', listener)
        }
      }
    })
  })

  describe('aborting uploads the node is not reading', function () {
    const UPLOADS = 6

    /**
     * A fake node that never reads a request body, so over HTTP/2 the first
     * upload fills the flow-control window of the connection. It counts the
     * uploads that started, and those it was told are over.
     */
    async function startUnreadingServer (protocol: 'h2c' | 'http/1.1'): Promise<Server & { started: number, ended: number, drain(): void }> {
      const sockets = new Set<net.Socket>()
      const requests: http.IncomingMessage[] = []
      const server = protocol === 'h2c' ? http2.createServer() : http.createServer()
      const fake = {
        url: '',
        port: 0,
        started: 0,
        ended: 0,
        drain: () => { requests.forEach(req => req.resume()) },
        close: async () => {
          for (const socket of sockets) {
            socket.destroy()
          }
          await close(server)
        }
      }
      server.on('connection', (socket: net.Socket) => {
        sockets.add(socket)
        socket.on('error', () => {})
        socket.on('close', () => sockets.delete(socket))
      })
      if (protocol === 'h2c') {
        server.on('stream', (stream: http2.ServerHttp2Stream) => {
          fake.started++
          stream.on('error', () => {})
          stream.on('aborted', () => { fake.ended++ })
        })
      } else {
        server.on('request', (req: http.IncomingMessage, res: http.ServerResponse) => {
          fake.started++
          requests.push(req)
          req.on('error', () => {})
          res.on('close', () => { fake.ended++ })
        })
      }
      fake.port = await listen(server as unknown as net.Server)
      fake.url = `http://127.0.0.1:${fake.port}`
      return fake
    }

    for (const protocol of ['h2c', 'http/1.1'] as const) {
      it(`tells the node about every one of them over ${protocol}`, async () => {
        const server = await startUnreadingServer(protocol)
        servers.push(server)
        const { ipfs, dispatcher } = client(server.url, { http2: protocol === 'h2c' ? 'auto' : 'never', ordinaryConnections: 1 })
        const controller = new AbortController()

        const uploads = Array.from({ length: UPLOADS }, async () => ipfs.add((async function * () {
          for (let i = 0; i < 32; i++) {
            yield new Uint8Array(64 * 1024)
          }
        })(), { signal: controller.signal }))
        const results = Promise.allSettled(uploads)
        await pWaitFor(() => server.started === UPLOADS)
        expect(dispatcher.protocol).to.equal(protocol)
        // time for the bodies to fill the window
        await new Promise(resolve => setTimeout(resolve, 500))
        expect(server.ended).to.equal(0)

        controller.abort()
        expect((await results).map(({ status }) => status)).to.deep.equal(new Array(UPLOADS).fill('rejected'))
        // over HTTP/1.1 the end of a connection comes after the bytes that were
        // not read yet; over HTTP/2 a reset does not wait for them
        server.drain()
        await pWaitFor(() => server.ended === UPLOADS, { timeout: 3000 }).catch(() => {})

        expect(server.ended).to.equal(UPLOADS, 'uploads the node was told are over')
      })
    }

    it('stops reading the body of one, and closes it, over h2c', async () => {
      const server = await startUnreadingServer('h2c')
      servers.push(server)
      const { dispatcher } = client(server.url, { ordinaryConnections: 1 })
      const controller = new AbortController()
      const chunks = 20_000
      let read = 0
      let closed = false

      const upload = fetch(server.url, {
        method: 'POST',
        body: (async function * () {
          try {
            for (; read < chunks; read++) {
              yield new Uint8Array(1024)
            }
          } finally {
            closed = true
          }
        })(),
        duplex: 'half',
        dispatcher,
        signal: controller.signal
      })
      const result = Promise.allSettled([upload])
      await pWaitFor(() => server.started === 1)
      await new Promise(resolve => setTimeout(resolve, 500))
      const readBefore = read
      expect(readBefore).to.be.lessThan(chunks)

      controller.abort()
      expect((await result)[0].status).to.equal('rejected')
      await pWaitFor(() => closed, { timeout: 3000 }).catch(() => {})

      expect(closed).to.be.true()
      expect(read - readBefore).to.be.lessThan(10, 'chunks read after the abort')
    })
  })

  describe('against Kubo', function () {
    let node: KuboNode
    let url: string
    let peerId: string

    before(async function () {
      node = await f.spawn({ start: { pubsub: true } })
      const endpoint = node.api.getEndpointConfig()
      url = `${endpoint.protocol}//${endpoint.host}:${endpoint.port}`
      peerId = (await node.api.id()).id.toString()
    })

    after(async function () {
      await f.clean()
    })

    it('picks h2c', async () => {
      const { ipfs, dispatcher } = client(url)

      await ipfs.id()

      expect(dispatcher.protocol).to.equal('h2c')
    })

    it('fills each subscription connection up to the 250 streams Kubo announces, and keeps other requests off them', async () => {
      const { ipfs, dispatcher } = client(url)

      await Promise.all(Array.from({ length: 600 }, async (_, i) => subscribe(ipfs, `fill-${i}`)))
      await ipfs.id()
      await ipfs.version()

      expect(stats(dispatcher).subscriptionConnections).to.deep.equal([250, 250, 100])
      expect(stats(dispatcher).ordinaryConnections).to.be.greaterThan(0)
      const topics = await ipfs.pubsub.ls()
      expect(topics.filter((topic) => topic.startsWith('fill-'))).to.have.lengthOf(600)
    })

    it('closes the subscription connections left empty, keeping one', async () => {
      const { ipfs, dispatcher } = client(url)
      const topics = Array.from({ length: 600 }, (_, i) => `empty-${i}`)

      await Promise.all(topics.map(async (topic) => subscribe(ipfs, topic)))
      expect(stats(dispatcher).subscriptionConnections).to.deep.equal([250, 250, 100])
      await Promise.all(topics.map(async (topic) => ipfs.pubsub.unsubscribe(topic)))

      const deadline = Date.now() + 5000
      while (stats(dispatcher).subscriptionConnections.length > 1 && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 50))
      }
      expect(stats(dispatcher).subscriptionConnections).to.deep.equal([0])
    })

    it('reports every subscription of a connection that stops answering, and only those', async () => {
      const proxy = await startProxy(Number(new URL(url).port))
      servers.push(proxy)
      const { ipfs, dispatcher } = client(proxy.url, { pingInterval: 500 })
      const errors: string[] = []
      const onError = (topic: string) => () => { errors.push(topic) }

      // a full first connection, then a second one: the proxy sees the probe, then one connection each
      await Promise.all(Array.from({ length: 250 }, async (_, i) => subscribe(ipfs, `first-${i}`, onError(`first-${i}`))))
      const second = proxy.connections
      await Promise.all(Array.from({ length: 50 }, async (_, i) => subscribe(ipfs, `second-${i}`, onError(`second-${i}`))))
      expect(stats(dispatcher).subscriptionConnections).to.deep.equal([250, 50])
      expect(proxy.connections).to.equal(second + 1)

      const started = Date.now()
      proxy.blackhole(second)
      await pWaitFor(() => errors.length >= 50, { timeout: 15_000, interval: 50 })
      // undici resets a connection whose PING is still unanswered at the next one: one to two intervals, plus slack
      expect(Date.now() - started).to.be.lessThan(2 * 500 + 1000)
      // and nothing else fails meanwhile
      await new Promise(resolve => setTimeout(resolve, 2000))

      expect(errors.sort()).to.deep.equal(Array.from({ length: 50 }, (_, i) => `second-${i}`).sort())
      expect(stats(dispatcher).subscriptionConnections).to.deep.equal([250, 0])
    })

    describe('over TLS', function () {
      it('picks h2 when the server offers it, and fills connections to the limit it announces', async () => {
        await withSelfSignedCertificate(async () => {
          const proxy = await startTlsProxy(url, 'h2', 10)
          servers.push(proxy)
          const { ipfs, dispatcher } = client(proxy.url)

          await Promise.all(Array.from({ length: 25 }, async (_, i) => subscribe(ipfs, `tls-${i}`)))
          const id = await ipfs.id()

          expect(id.id.toString()).to.equal(peerId)
          expect(dispatcher.protocol).to.equal('h2')
          expect(stats(dispatcher).subscriptionConnections).to.deep.equal([10, 10, 5])
        })
      })

      it('picks HTTP/1.1 when the server offers only that', async () => {
        await withSelfSignedCertificate(async () => {
          const proxy = await startTlsProxy(url, 'http/1.1')
          servers.push(proxy)
          const { ipfs, dispatcher } = client(proxy.url)

          await Promise.all(Array.from({ length: 5 }, async (_, i) => subscribe(ipfs, `tls1-${i}`)))
          const id = await ipfs.id()

          expect(id.id.toString()).to.equal(peerId)
          expect(dispatcher.protocol).to.equal('http/1.1')
        })
      })
    })
  })
})
