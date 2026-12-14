import http from 'node:http'
import { expect } from 'aegir/chai'
import { Agent } from 'undici'
import { create } from '../../src/index.ts'
import type { KuboRPCClient } from '../../src/index.ts'

type Answer = (req: http.IncomingMessage, res: http.ServerResponse) => void

// a fake node that answers pubsub/sub with `answer`
async function startServer (answer: Answer): Promise<{ ipfs: KuboRPCClient, close(): Promise<void> }> {
  const server = http.createServer((req, res) => {
    req.resume()
    answer(req, res)
  })
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))
  const address = server.address()
  if (address == null || typeof address === 'string') {
    throw new Error('no port')
  }
  return {
    // over HTTP/1.1: a Node.js HTTP/1.1 server lets the test write trailers
    ipfs: create({ url: `http://127.0.0.1:${address.port}`, http2: 'never' }),
    close: async () => {
      server.closeAllConnections()
      await new Promise<void>(resolve => server.close(() => { resolve() }))
    }
  }
}

const streaming = (res: http.ServerResponse, trailer = false): void => {
  res.writeHead(200, {
    'content-type': 'application/json',
    'x-chunked-output': '1',
    ...(trailer ? { trailer: 'X-Stream-Error' } : {})
  })
}

describe('pubsub.subscribe', function () {
  let close: (() => Promise<void>) | undefined

  afterEach(async () => {
    await close?.()
    close = undefined
  })

  it('rejects when the node refuses the subscription, however long it takes to answer', async () => {
    let requests = 0
    const server = await startServer((_req, res) => {
      requests++
      setTimeout(() => {
        res.writeHead(500, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ Message: 'pubsub is disabled', Code: 0, Type: 'error' }))
      }, 1500)
    })
    close = server.close

    const handler = (): void => {}

    await expect(server.ipfs.pubsub.subscribe('topic', handler)).to.eventually.be.rejectedWith(/pubsub is disabled/)
    // the refused subscription is forgotten: subscribing again with the same handler asks the node again
    await expect(server.ipfs.pubsub.subscribe('topic', handler)).to.eventually.be.rejectedWith(/pubsub is disabled/)
    expect(requests).to.equal(2)
  })

  it('in Firefox, resolves after a second with no answer, and reports a later refusal as fatal', async () => {
    // Firefox resolves fetch for a streamed response only once its first data
    // arrived: stand in for it
    const navigator = Object.getOwnPropertyDescriptor(globalThis, 'navigator')
    Object.defineProperty(globalThis, 'navigator', { value: { userAgent: 'Mozilla/5.0 Firefox/140.0' }, configurable: true })
    try {
      let requests = 0
      const server = await startServer((_req, res) => {
        requests++
        setTimeout(() => {
          res.writeHead(500, { 'content-type': 'application/json' })
          res.end(JSON.stringify({ Message: 'pubsub is disabled', Code: 0, Type: 'error' }))
        }, 1500)
      })
      close = server.close

      const handler = (): void => {}
      const reported = new Promise<{ err: Error, fatal: boolean }>((resolve) => {
        void server.ipfs.pubsub.subscribe('topic', handler, { onError: (err, fatal) => { resolve({ err, fatal }) } })
          .then(() => { resolvedAt = Date.now() })
      })
      const started = Date.now()
      let resolvedAt: number | undefined
      const { err, fatal } = await reported

      expect(resolvedAt, 'subscribe() resolved before the refusal').to.be.a('number')
      expect((resolvedAt ?? 0) - started).to.be.lessThan(1400)
      expect(err.message).to.match(/pubsub is disabled/)
      expect(fatal).to.be.true()
      // the refused subscription is forgotten: subscribing again with the same handler asks the node again
      await server.ipfs.pubsub.subscribe('topic', handler, { onError: () => {} })
      expect(requests).to.equal(2)
    } finally {
      if (navigator != null) {
        Object.defineProperty(globalThis, 'navigator', navigator)
      }
    }
  })

  it('sends none of the client-side options to the node', async () => {
    const urls: string[] = []
    const server = await startServer((req, res) => {
      urls.push(req.url ?? '')
      streaming(res)
      res.flushHeaders()
    })
    close = server.close

    const handler = (): void => {}
    await server.ipfs.pubsub.subscribe('topic', handler, {
      onError: (err, fatal) => { throw new Error(`not sent to the node: ${err.message} ${fatal}`) },
      headers: { authorization: 'Bearer YOLO' }
    })
    await server.ipfs.pubsub.unsubscribe('topic', handler)

    expect(urls).to.have.lengthOf(1)
    const params = new URL(urls[0], 'http://127.0.0.1').searchParams
    expect([...params.keys()]).to.deep.equal(['arg'])
  })

  it('resolves once the node answered, before any message', async () => {
    const server = await startServer((_req, res) => {
      streaming(res)
      res.flushHeaders()
    })
    close = server.close

    const started = Date.now()
    await server.ipfs.pubsub.subscribe('topic', () => {})

    expect(Date.now() - started).to.be.lessThan(900)
  })

  it('reports a subscription the node ended as fatal, after it was unsubscribed', async () => {
    const server = await startServer((_req, res) => {
      streaming(res)
      res.flushHeaders()
      setTimeout(() => res.end(), 100)
    })
    close = server.close
    const handler = (): void => {}

    const reported = new Promise<{ err: Error, fatal: boolean, resubscribed: boolean }>((resolve) => {
      void server.ipfs.pubsub.subscribe('topic', handler, {
        onError: (err, fatal) => {
          // subscribing again with the same handler from onError works: the lost one is gone
          server.ipfs.pubsub.subscribe('topic', handler).then(() => { resolve({ err, fatal, resubscribed: true }) }, () => { resolve({ err, fatal, resubscribed: false }) })
        }
      })
    })
    const { err, fatal, resubscribed } = await reported

    expect(err.message).to.equal('The node ended the pubsub subscription')
    expect(fatal).to.be.true()
    expect(resubscribed).to.be.true()
  })

  it('does not let the signal of a lost subscription end the one that replaced it', async () => {
    const answers: http.ServerResponse[] = []
    const server = await startServer((_req, res) => {
      answers.push(res)
      streaming(res)
      res.flushHeaders()
    })
    close = server.close
    const handler = (): void => {}
    const first = new AbortController()

    const lost = new Promise<void>((resolve) => {
      void server.ipfs.pubsub.subscribe('topic', handler, { signal: first.signal, onError: () => { resolve() } })
    })
    while (answers.length < 1) {
      await new Promise(resolve => setTimeout(resolve, 10))
    }
    answers[0].end()
    await lost
    await server.ipfs.pubsub.subscribe('topic', handler, { signal: new AbortController().signal })
    let ended = false
    answers[1].on('close', () => { ended = true })

    first.abort()
    await new Promise(resolve => setTimeout(resolve, 300))

    expect(ended).to.be.false()
  })

  it('does not let a subscription that was unsubscribed end the one that replaced it with the same handler', async () => {
    const answers: http.ServerResponse[] = []
    const server = await startServer((_req, res) => {
      answers.push(res)
      streaming(res)
      res.flushHeaders()
    })
    close = server.close
    const handler = (): void => {}

    await server.ipfs.pubsub.subscribe('topic', handler)
    await server.ipfs.pubsub.unsubscribe('topic', handler)
    await server.ipfs.pubsub.subscribe('topic', handler)
    while (answers.length < 2) {
      await new Promise(resolve => setTimeout(resolve, 10))
    }
    let ended = false
    answers[1].on('close', () => { ended = true })
    await new Promise(resolve => setTimeout(resolve, 300))

    expect(ended).to.be.false()
  })

  it('does not let a subscription unsubscribed before its answer end the one that replaced it with the same handler', async () => {
    const answers: http.ServerResponse[] = []
    const server = await startServer((_req, res) => {
      answers.push(res)
      // the first is not answered
      if (answers.length > 1) {
        streaming(res)
        res.flushHeaders()
      }
    })
    close = server.close
    const handler = (): void => {}

    const first = server.ipfs.pubsub.subscribe('topic', handler)
    while (answers.length < 1) {
      await new Promise(resolve => setTimeout(resolve, 10))
    }
    await server.ipfs.pubsub.unsubscribe('topic', handler)
    const second = server.ipfs.pubsub.subscribe('topic', handler)
    await expect(first).to.eventually.be.rejected()
    await second
    while (answers.length < 2) {
      await new Promise(resolve => setTimeout(resolve, 10))
    }
    let ended = false
    answers[1].on('close', () => { ended = true })
    await new Promise(resolve => setTimeout(resolve, 300))

    expect(ended).to.be.false()
  })

  it('reports the error of an X-Stream-Error trailer as fatal', async () => {
    const server = await startServer((_req, res) => {
      streaming(res, true)
      res.flushHeaders()
      setTimeout(() => {
        res.addTrailers({ 'X-Stream-Error': JSON.stringify({ Message: 'the topic was closed', Code: 0 }) })
        res.end()
      }, 100)
    })
    close = server.close

    const reported = new Promise<{ err: Error, fatal: boolean }>((resolve) => {
      void server.ipfs.pubsub.subscribe('topic', () => {}, { onError: (err, fatal) => { resolve({ err, fatal }) } })
    })
    const { err, fatal } = await reported

    expect(err).to.have.property('name', 'StreamError')
    expect(err).to.have.property('message', 'the topic was closed')
    expect(fatal).to.be.true()
  })

  it('reports the error of an X-Stream-Error trailer that arrives with the headers', async () => {
    const server = await startServer((_req, res) => {
      streaming(res, true)
      res.addTrailers({ 'X-Stream-Error': JSON.stringify({ Message: 'the topic was closed', Code: 0 }) })
      res.end()
    })
    close = server.close

    const reported = new Promise<{ err: Error, fatal: boolean }>((resolve) => {
      void server.ipfs.pubsub.subscribe('topic', () => {}, { onError: (err, fatal) => { resolve({ err, fatal }) } })
    })
    const { err, fatal } = await reported

    expect(err).to.have.property('message', 'the topic was closed')
    expect(fatal).to.be.true()
  })

  it('reports nothing for a subscription ended on this side', async () => {
    const server = await startServer((_req, res) => {
      streaming(res)
      res.flushHeaders()
    })
    close = server.close
    const errors: Error[] = []
    const handler = (): void => {}

    await server.ipfs.pubsub.subscribe('topic', handler, { onError: (err) => errors.push(err) })
    await server.ipfs.pubsub.unsubscribe('topic', handler)
    await new Promise(resolve => setTimeout(resolve, 300))

    expect(errors).to.be.empty()
  })

  it('reports a running subscription as lost when the client is closed', async () => {
    const server = await startServer((_req, res) => {
      streaming(res)
      res.flushHeaders()
    })
    close = server.close

    let lostResolve: (value: { err: Error, fatal?: boolean }) => void = () => {}
    const lost = new Promise<{ err: Error, fatal?: boolean }>((resolve) => { lostResolve = resolve })
    // running: the node has answered
    await server.ipfs.pubsub.subscribe('topic', () => {}, { onError: (err, fatal) => { lostResolve({ err, fatal }) } })
    await server.ipfs.close()

    const { fatal } = await lost
    expect(fatal).to.not.equal(false)
  })
})

// a fake node on a port of its own that can go away and come back on the same port
async function startRestartableServer (answer: Answer): Promise<{ url: string, requests(): number, down(): Promise<void>, up(): Promise<void>, drop(): void, setAnswer(answer: Answer): void }> {
  let requests = 0
  let current = answer
  const server = http.createServer((req, res) => {
    req.resume()
    requests++
    current(req, res)
  })
  // rejects when the port cannot be bound (another process took it while the node was away), where an
  // unhandled 'error' event would end the test process
  const listen = async (port: number): Promise<void> => new Promise<void>((resolve, reject) => {
    const onError = (err: Error): void => { reject(err) }
    server.once('error', onError)
    server.listen(port, '127.0.0.1', () => {
      server.off('error', onError)
      resolve()
    })
  })
  await listen(0)
  const address = server.address()
  if (address == null || typeof address === 'string') {
    throw new Error('no port')
  }
  const port = address.port
  return {
    url: `http://127.0.0.1:${port}`,
    requests: () => requests,
    down: async () => {
      if (!server.listening) {
        return
      }
      server.closeAllConnections()
      await new Promise<void>(resolve => server.close(() => { resolve() }))
    },
    up: async () => {
      await listen(port)
    },
    // ends every open response, as a node that lost the connection would
    drop: () => { server.closeAllConnections() },
    setAnswer: (answer) => { current = answer }
  }
}

const open: Answer = (_req, res) => {
  streaming(res)
  res.flushHeaders()
}

const until = async (condition: () => boolean, what: string, timeout = 5000): Promise<void> => {
  const start = Date.now()
  while (!condition()) {
    if (Date.now() - start > timeout) {
      throw new Error(`timed out waiting for ${what}`)
    }
    await new Promise(resolve => setTimeout(resolve, 5))
  }
}

describe('pubsub.subscribe with resubscribe', function () {
  let cleanup: Array<() => Promise<void>> = []

  afterEach(async () => {
    for (const fn of cleanup) {
      await fn()
    }
    cleanup = []
  })

  const quick = { minDelayMs: 10, maxDelayMs: 40 }

  it('subscribes again once a node that went away is back, and says so', async () => {
    const server = await startRestartableServer(open)
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    const events: string[] = []
    const errors: Array<{ err: Error, fatal: boolean }> = []
    const messages: string[] = []
    await ipfs.pubsub.subscribe('topic', (msg) => { messages.push(new TextDecoder().decode(msg.data)) }, {
      resubscribe: quick,
      onLost: (err) => { events.push(`lost:${err instanceof Error}`) },
      onRetry: (err, attempt) => { events.push(`retry:${attempt}:${err instanceof Error}`) },
      onRecovered: () => { events.push('recovered') },
      onError: (err, fatal) => { errors.push({ err, fatal }) }
    })
    expect(server.requests()).to.equal(1)

    // longer than the first steps of the backoff
    await server.down()
    await until(() => events.filter(e => e.startsWith('retry:')).length >= 3, 'three failed attempts')
    expect(events[0]).to.equal('lost:true')
    expect(events.slice(1, 4)).to.deep.equal(['retry:1:true', 'retry:2:true', 'retry:3:true'])

    // the node answers again, and sends a message on the new stream
    server.setAnswer((_req, res) => {
      streaming(res)
      res.write(JSON.stringify({ from: '12D3KooWHFKTMzwerBtsVmtz4ZZEQy2heafxzWw6wNn5PPYkBxJ5', data: 'uaGVsbG8', seqno: 'uAQ', topicIDs: ['udG9waWM'] }) + '\n')
    })
    await server.up()
    await until(() => events.includes('recovered'), 'the subscription to recover')
    await until(() => messages.length === 1, 'a message on the recovered subscription')

    expect(messages).to.deep.equal(['hello'])
    expect(events.filter(e => e.startsWith('lost:'))).to.have.lengthOf(1)
    expect(events.filter(e => e === 'recovered')).to.have.lengthOf(1)
    expect(events.at(-1)).to.equal('recovered')
    // a lost subscription that is kept is never reported as fatal
    expect(errors).to.be.empty()
  })

  it('recovers again each time the subscription is lost', async () => {
    const server = await startRestartableServer(open)
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    const seen = { lost: 0, recovered: 0 }
    await ipfs.pubsub.subscribe('topic', () => {}, {
      resubscribe: quick,
      onLost: () => { seen.lost++ },
      onRecovered: () => { seen.recovered++ }
    })
    const recoveredTimes = (times: number) => (): boolean => seen.recovered === times
    for (let round = 1; round <= 3; round++) {
      server.drop()
      await until(recoveredTimes(round), `recovery ${round}`)
      expect(seen.lost).to.equal(round)
    }
    expect(server.requests()).to.equal(4)
  })

  it('keeps trying, at most maxDelayMs apart, while the node refuses', async () => {
    const server = await startRestartableServer(open)
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    const retries: Array<{ attempt: number, at: number, message: string }> = []
    let recovered = 0
    await ipfs.pubsub.subscribe('topic', () => {}, {
      resubscribe: quick,
      onRetry: (err, attempt) => { retries.push({ attempt, at: Date.now(), message: err.message }) },
      onRecovered: () => { recovered++ }
    })
    // a live node that says no: nothing tells a refusal that will pass from one that will not
    server.setAnswer((_req, res) => {
      res.writeHead(500, { 'content-type': 'application/json' })
      res.end(JSON.stringify({ Message: 'pubsub is disabled', Code: 0, Type: 'error' }))
    })
    server.drop()
    await until(() => retries.length >= 12, 'twelve refused attempts')

    expect(retries.map(r => r.attempt)).to.deep.equal(retries.map((_r, i) => i + 1))
    expect(retries[0].message).to.match(/pubsub is disabled/)
    for (let i = 1; i < retries.length; i++) {
      // the delay, with room for the request and a busy machine
      expect(retries[i].at - retries[i - 1].at).to.be.below(quick.maxDelayMs + 500)
    }
    expect(recovered).to.equal(0)

    server.setAnswer(open)
    await until(() => recovered === 1, 'recovery once the node accepts again')
  })

  it('asks less and less often of a node that gives the subscription and ends it at once', async () => {
    // the longest wait each time, so the test does not depend on chance
    const random = Math.random
    Math.random = () => 1
    cleanup.push(async () => { Math.random = random })
    // a node, or a proxy in front of one, that answers and then ends the stream
    const flapping: Answer = (_req, res) => {
      streaming(res)
      res.flushHeaders()
      setTimeout(() => { res.end() }, 5)
    }
    const server = await startRestartableServer(flapping)
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    const seen = { lost: 0, recovered: 0, stable: false }
    await ipfs.pubsub.subscribe('topic', (msg) => { seen.stable = seen.stable || new TextDecoder().decode(msg.data) === 'stable' }, {
      resubscribe: { minDelayMs: 10, maxDelayMs: 200 },
      onLost: () => { seen.lost++ },
      onRecovered: () => { seen.recovered++ }
    })
    await new Promise(resolve => setTimeout(resolve, 2000))

    // waits of 10, 20, 40, 80, 160 ms, then 200 ms each: about 14 requests in
    // 2 s. Starting again from 10 ms after every reopening makes over 100
    expect(server.requests()).to.be.within(8, 25)
    expect(seen.recovered).to.be.greaterThan(5)

    // once a stream has stayed up, the next loss is a new one: asked for again at once
    // A request the node took while it was still ending every stream may be answered after this, and its
    // recovery must not be taken for the stream that stays: that one says so, in a message
    server.setAnswer((_req, res) => {
      streaming(res)
      res.write(JSON.stringify({ from: '12D3KooWHFKTMzwerBtsVmtz4ZZEQy2heafxzWw6wNn5PPYkBxJ5', data: 'uc3RhYmxl', seqno: 'uAQ', topicIDs: ['udG9waWM'] }) + '\n')
    })
    await until(() => seen.stable, 'a stream that stays')
    const stable = seen.recovered
    await new Promise(resolve => setTimeout(resolve, 500))
    expect(seen.recovered).to.equal(stable)
    const droppedAt = Date.now()
    server.drop()
    await until(() => seen.recovered === stable + 1, 'recovery after a stream that stayed')
    expect(Date.now() - droppedAt).to.be.below(120)
  })

  it('stops recovering when unsubscribed, and tells nothing more', async () => {
    const server = await startRestartableServer(open)
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    const events: string[] = []
    const handler = (): void => {}
    await ipfs.pubsub.subscribe('topic', handler, {
      resubscribe: quick,
      onLost: () => { events.push('lost') },
      onRetry: () => { events.push('retry') },
      onRecovered: () => { events.push('recovered') },
      onError: () => { events.push('error') }
    })
    await server.down()
    await until(() => events.includes('retry'), 'a failed attempt')

    // while it is being recovered the subscription is still held
    await expect(ipfs.pubsub.subscribe('topic', handler)).to.eventually.be.rejectedWith(/Already subscribed/)

    await ipfs.pubsub.unsubscribe('topic', handler)
    const eventsThen = events.length
    const requestsThen = server.requests()
    await server.up()
    await new Promise(resolve => setTimeout(resolve, 300))

    expect(events).to.have.lengthOf(eventsThen)
    expect(server.requests()).to.equal(requestsThen)
    // and it can be subscribed anew
    await ipfs.pubsub.subscribe('topic', handler)
    expect(server.requests()).to.equal(requestsThen + 1)
  })

  it('stops recovering when its signal aborts', async () => {
    const server = await startRestartableServer(open)
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    const controller = new AbortController()
    let retries = 0
    await ipfs.pubsub.subscribe('topic', () => {}, { resubscribe: quick, signal: controller.signal, onRetry: () => { retries++ } })
    await server.down()
    await until(() => retries >= 1, 'a failed attempt')
    controller.abort()
    const retriesThen = retries
    await new Promise(resolve => setTimeout(resolve, 300))
    expect(retries).to.equal(retriesThen)
  })

  it('ends a running subscription without a word when the client is closed', async () => {
    const server = await startRestartableServer(open)
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(server.down)

    const events: string[] = []
    await ipfs.pubsub.subscribe('topic', () => {}, {
      resubscribe: quick,
      onLost: () => { events.push('lost') },
      onRetry: () => { events.push('retry') },
      onRecovered: () => { events.push('recovered') },
      onError: () => { events.push('error') }
    })
    await ipfs.close()
    await new Promise(resolve => setTimeout(resolve, 300))

    expect(events).to.be.empty()
    expect(server.requests()).to.equal(1)
  })

  it('stops recovering when the client is closed', async () => {
    const server = await startRestartableServer(open)
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(server.down)

    const events: string[] = []
    await ipfs.pubsub.subscribe('topic', () => {}, {
      // long enough that the client is closed while an attempt waits its turn
      resubscribe: { minDelayMs: 200, maxDelayMs: 60_000 },
      onLost: () => { events.push('lost') },
      onRetry: () => { events.push('retry') },
      onRecovered: () => { events.push('recovered') },
      onError: () => { events.push('error') }
    })
    await server.down()
    await until(() => events.includes('lost'), 'the loss')
    await ipfs.close()
    const eventsThen = [...events]
    await server.up()
    await new Promise(resolve => setTimeout(resolve, 400))

    expect(events).to.deep.equal(eventsThen)
    expect(server.requests()).to.equal(1)
  })

  it('gives up an attempt the node has not answered yet when the client is closed, even with a dispatcher that is not its own', async () => {
    // close() leaves a dispatcher passed to create() alone, as a browser's fetch: nothing ends the request but the client
    const held: http.ServerResponse[] = []
    let aborted = 0
    const server = await startRestartableServer(open)
    const dispatcher = new Agent()
    const ipfs = create({ url: server.url, dispatcher })
    cleanup.push(async () => { await dispatcher.destroy() }, server.down)

    const events: string[] = []
    const messages: string[] = []
    const handler = (msg: { data: Uint8Array }): void => { messages.push(new TextDecoder().decode(msg.data)) }
    await ipfs.pubsub.subscribe('topic', handler, {
      resubscribe: quick,
      onLost: () => { events.push('lost') },
      onRetry: () => { events.push('retry') },
      onRecovered: () => { events.push('recovered') },
      onError: () => { events.push('error') }
    })
    // the node takes the next request and does not answer it
    server.setAnswer((_req, res) => {
      held.push(res)
      // the connection went before the response was ended
      res.on('close', () => { if (!res.writableEnded) { aborted++ } })
    })
    server.drop()
    await until(() => held.length === 1, 'the attempt to reach the node')
    expect(events).to.deep.equal(['lost'])

    await ipfs.close()
    await until(() => aborted === 1, 'the client to give the attempt up')

    // an answer that comes after all is not taken for a recovery
    if (!held[0].destroyed) {
      streaming(held[0])
      held[0].write(JSON.stringify({ from: '12D3KooWHFKTMzwerBtsVmtz4ZZEQy2heafxzWw6wNn5PPYkBxJ5', data: 'uaGVsbG8', seqno: 'uAQ', topicIDs: ['udG9waWM'] }) + '\n')
    }
    await new Promise(resolve => setTimeout(resolve, 300))

    expect(events).to.deep.equal(['lost'])
    expect(messages).to.be.empty()
    expect(server.requests()).to.equal(2)
    // it is no longer held: the same handler can be subscribed anew
    server.setAnswer(open)
    await ipfs.pubsub.subscribe('topic', handler)
    expect(server.requests()).to.equal(3)
  })

  it('does not subscribe with a signal that is already aborted', async () => {
    const server = await startRestartableServer(open)
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    const handler = (): void => {}
    for (const options of [{}, { resubscribe: quick }]) {
      const error = await ipfs.pubsub.subscribe('topic', handler, { ...options, signal: AbortSignal.abort() }).then(() => undefined, (err: Error) => err)
      expect(error?.name).to.equal('AbortError')
    }
    await new Promise(resolve => setTimeout(resolve, 100))

    // the node was not asked, and nothing is held: the handler can be subscribed
    expect(server.requests()).to.equal(0)
    await ipfs.pubsub.subscribe('topic', handler)
    expect(server.requests()).to.equal(1)
  })

  it('leaves the options object it was given as it was, so it can be used again', async () => {
    const server = await startRestartableServer(open)
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    const handler = (): void => {}
    for (const options of [{}, { resubscribe: quick }]) {
      await ipfs.pubsub.subscribe('topic', handler, options)
      expect(options).to.not.have.property('signal')
      await ipfs.pubsub.unsubscribe('topic', handler)
      // the subscription that was ended must not be taken for one the caller aborts
      await ipfs.pubsub.subscribe('topic', handler, options)
      await ipfs.pubsub.unsubscribe('topic', handler)
    }
    expect(server.requests()).to.equal(4)
  })

  it('rejects with the reason of a signal that is already aborted, whatever it is', async () => {
    const server = await startRestartableServer(open)
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    for (const reason of [null, 'stopped', new Error('stopped')]) {
      const outcome = await ipfs.pubsub.subscribe('topic', () => {}, { signal: AbortSignal.abort(reason) })
        .then(() => ({ rejectedWith: 'nothing' as unknown }), (err: unknown) => ({ rejectedWith: err }))
      expect(outcome.rejectedWith).to.equal(reason)
    }
    expect(server.requests()).to.equal(0)
  })

  it('goes on recovering when an async callback rejects, with no unhandled rejection', async () => {
    const server = await startRestartableServer(open)
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }
    const listeners = process.listeners('unhandledRejection')
    process.removeAllListeners('unhandledRejection')
    process.on('unhandledRejection', onUnhandled)
    cleanup.push(async () => {
      process.off('unhandledRejection', onUnhandled)
      for (const listener of listeners) {
        process.on('unhandledRejection', listener)
      }
    })

    let recovered = 0
    await ipfs.pubsub.subscribe('topic', () => {}, {
      resubscribe: quick,
      onLost: async () => { throw new Error('rejected by onLost') },
      onRetry: async () => { throw new Error('rejected by onRetry') },
      onRecovered: async () => { recovered++; throw new Error('rejected by onRecovered') }
    })
    await server.down()
    await new Promise(resolve => setTimeout(resolve, 150))
    await server.up()
    await until(() => recovered === 1, 'recovery')
    // an unhandled rejection is reported after the microtasks that could still handle it
    await new Promise(resolve => setTimeout(resolve, 100))

    expect(unhandled).to.deep.equal([])
  })

  it('uses its default waits for delays that are no numbers', async () => {
    const server = await startRestartableServer(open)
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    let retries = 0
    await ipfs.pubsub.subscribe('topic', () => {}, {
      resubscribe: { minDelayMs: NaN, maxDelayMs: Infinity },
      onRetry: () => { retries++ }
    })
    await server.down()
    await new Promise(resolve => setTimeout(resolve, 1000))

    // waits of at most 250 ms, then at most the time lost: a handful of attempts in a second. A wait that is
    // no number is a timer of 1 ms, and hundreds of attempts
    expect(retries).to.be.within(1, 40)
  })

  it('still rejects a first subscription the node refuses, and forgets it', async () => {
    const server = await startRestartableServer((_req, res) => {
      res.writeHead(500, { 'content-type': 'application/json' })
      res.end(JSON.stringify({ Message: 'pubsub is disabled', Code: 0, Type: 'error' }))
    })
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    const events: string[] = []
    const handler = (): void => {}
    const options = { resubscribe: quick, onLost: () => { events.push('lost') }, onRetry: () => { events.push('retry') } }
    await expect(ipfs.pubsub.subscribe('topic', handler, { ...options })).to.eventually.be.rejectedWith(/pubsub is disabled/)
    await new Promise(resolve => setTimeout(resolve, 200))
    expect(server.requests()).to.equal(1)
    expect(events).to.be.empty()
    await expect(ipfs.pubsub.subscribe('topic', handler, { ...options })).to.eventually.be.rejectedWith(/pubsub is disabled/)
  })

  it('sends none of its options to the node', async () => {
    const urls: string[] = []
    const server = await startRestartableServer((req, res) => {
      urls.push(req.url ?? '')
      open(req, res)
    })
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    let recovered = 0
    await ipfs.pubsub.subscribe('topic', () => {}, { resubscribe: quick, onLost: () => {}, onRetry: () => {}, onRecovered: () => { recovered++ } })
    server.drop()
    await until(() => recovered === 1, 'recovery')

    expect(urls).to.have.lengthOf(2)
    for (const url of urls) {
      expect(new URL(url, server.url).search).to.equal('?arg=udG9waWM')
    }
  })

  it('goes on recovering when a callback throws', async () => {
    const server = await startRestartableServer(open)
    const ipfs = create({ url: server.url, http2: 'never' })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    let recovered = 0
    await ipfs.pubsub.subscribe('topic', () => {}, {
      resubscribe: quick,
      onLost: () => { throw new Error('thrown by onLost') },
      onRetry: () => { throw new Error('thrown by onRetry') },
      onRecovered: () => { recovered++; throw new Error('thrown by onRecovered') }
    })
    await server.down()
    await new Promise(resolve => setTimeout(resolve, 150))
    await server.up()
    await until(() => recovered === 1, 'recovery')
    server.drop()
    await until(() => recovered === 2, 'a second recovery')
  })

  it('in Firefox, keeps a subscription whose refusal comes after the wait, and asks again', async () => {
    const navigator = Object.getOwnPropertyDescriptor(globalThis, 'navigator')
    Object.defineProperty(globalThis, 'navigator', { value: { userAgent: 'Mozilla/5.0 Firefox/140.0' }, configurable: true })
    try {
      // refuses the first request after 1.5 s, when subscribe() has resolved; accepts the next ones
      const server = await startRestartableServer((_req, res) => {
        setTimeout(() => {
          res.writeHead(500, { 'content-type': 'application/json' })
          res.end(JSON.stringify({ Message: 'pubsub is disabled', Code: 0, Type: 'error' }))
        }, 1500)
      })
      const ipfs = create({ url: server.url, http2: 'never' })
      cleanup.push(async () => { await ipfs.close() }, server.down)

      const events: string[] = []
      const handler = (): void => {}
      await ipfs.pubsub.subscribe('topic', handler, {
        resubscribe: quick,
        onLost: (err) => { events.push(`lost:${err.message}`) },
        onRecovered: () => { events.push('recovered') },
        onError: () => { events.push('error') }
      })
      server.setAnswer(open)
      await until(() => events.includes('recovered'), 'recovery')

      expect(events).to.deep.equal(['lost:pubsub is disabled', 'recovered'])
      expect(server.requests()).to.equal(2)
      await expect(ipfs.pubsub.subscribe('topic', handler)).to.eventually.be.rejectedWith(/Already subscribed/)
    } finally {
      if (navigator != null) {
        Object.defineProperty(globalThis, 'navigator', navigator)
      }
    }
  })

  it('opens at most maxOpeningSubscriptions subscriptions at once', async () => {
    let opening = 0
    let most = 0
    const server = await startRestartableServer((_req, res) => {
      opening++
      most = Math.max(most, opening)
      setTimeout(() => {
        opening--
        streaming(res)
        res.flushHeaders()
      }, 50)
    })
    const ipfs = create({ url: server.url, http2: 'never', maxOpeningSubscriptions: 2 })
    cleanup.push(async () => { await ipfs.close() }, server.down)

    await Promise.all(Array.from({ length: 8 }, async (_v, i) => ipfs.pubsub.subscribe(`topic-${i}`, () => {})))
    expect(most).to.equal(2)
  })
})
