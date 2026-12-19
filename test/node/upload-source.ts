import fs from 'node:fs'
import http from 'node:http'
import http2 from 'node:http2'
import os from 'node:os'
import path from 'node:path'
import { Readable } from 'node:stream'
import { expect } from 'aegir/chai'
import all from 'it-all'
import drain from 'it-drain'
import { create } from '../../src/index.ts'
import { HTTP } from '../../src/lib/http.ts'
import { factory } from '../utils/factory.ts'
import type { KuboRPCClient, Options } from '../../src/index.ts'
import type net from 'node:net'
import type { Duplex } from 'node:stream'

const PROTOCOLS = ['HTTP/1.1', 'HTTP/2'] as const
type Protocol = typeof PROTOCOLS[number]
/**
 * What the fake node does with an upload: read it and never answer, leave it
 * unread and never answer, answer with an error at once, or read it and answer
 * with a first result while more may follow
 */
type Behaviour = 'reads' | 'stalls' | 'refuses' | 'streams'

interface FakeNode {
  url: string
  uploads: number
  close(): Promise<void>
}

const sleep = async (ms: number): Promise<void> => { await new Promise(resolve => setTimeout(resolve, ms)) }

async function waitUntil (condition: () => boolean, ms = 3000): Promise<void> {
  const deadline = Date.now() + ms
  while (!condition() && Date.now() < deadline) {
    await sleep(10)
  }
}

async function startNode (protocol: Protocol, behaviour: Behaviour): Promise<FakeNode> {
  const sockets = new Set<net.Socket>()
  const server = protocol === 'HTTP/2' ? http2.createServer() : http.createServer()
  const node: FakeNode = {
    url: '',
    uploads: 0,
    close: async () => {
      for (const socket of sockets) {
        socket.destroy()
      }
      await new Promise<void>(resolve => server.close(() => { resolve() }))
    }
  }
  server.on('connection', (socket: net.Socket) => {
    sockets.add(socket)
    socket.on('error', () => {})
    socket.on('close', () => sockets.delete(socket))
  })
  server.on('request', (req: Duplex, res: http.ServerResponse) => {
    node.uploads++
    req.on('error', () => {})
    if (behaviour !== 'stalls') {
      req.resume()
    }
    if (behaviour === 'streams') {
      res.writeHead(200, { 'content-type': 'application/json', 'x-chunked-output': '1' })
      res.write('{"Name":"a","Hash":"bafkqaaa","Size":"1"}\n')
    }
    if (behaviour === 'refuses') {
      res.writeHead(500, { 'content-type': 'application/json' })
      res.end(JSON.stringify({ Message: 'refused', Code: 0, Type: 'error' }))
    }
  })
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => { resolve() }))
  node.url = `http://127.0.0.1:${(server.address() as net.AddressInfo).port}`
  return node
}

interface Source {
  content: AsyncGenerator<Uint8Array>
  chunks: number
  closed: boolean
}

/** Content that never ends */
function endless (): Source {
  const state = { chunks: 0, closed: false }
  const content = (async function * () {
    try {
      while (true) {
        state.chunks++
        yield new Uint8Array(16 * 1024)
        await sleep(1)
      }
    } finally {
      state.closed = true
    }
  })()
  return Object.assign(state, { content })
}

/**
 * An iterator that gives `values` and then waits for more, until `return()`
 * ends that wait, as a queue does. A generator cannot do this
 */
class Queue<T> implements AsyncIterableIterator<T> {
  closed = 0
  readonly #values: T[]
  #stopWaiting = (): void => {}

  constructor (...values: T[]) {
    this.#values = values
  }

  async next (): Promise<IteratorResult<T, undefined>> {
    const value = this.#values.shift()
    if (value !== undefined) {
      return { done: false, value }
    }
    await new Promise<void>(resolve => { this.#stopWaiting = resolve })
    return { done: true, value: undefined }
  }

  async return (): Promise<IteratorResult<T, undefined>> {
    this.closed++
    this.#stopWaiting()
    return { done: true, value: undefined }
  }

  [Symbol.asyncIterator] (): this {
    return this
  }
}

async function expectClosed (source: Source): Promise<void> {
  await waitUntil(() => source.closed)
  expect(source.closed).to.equal(true, 'the source was closed')
  const { chunks } = source
  await sleep(100)
  expect(source.chunks).to.equal(chunks, 'chunks read after the source was closed')
}

describe('source of an upload', function () {
  this.timeout(30_000)

  let node: FakeNode | undefined
  let ipfs: KuboRPCClient | undefined
  let file: string
  const unhandled: unknown[] = []
  const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }

  before(async () => {
    const dir = await fs.promises.mkdtemp(path.join(os.tmpdir(), 'upload-source-'))
    file = path.join(dir, 'file')
    await fs.promises.writeFile(file, new Uint8Array(32 * 1024 * 1024))
  })

  after(async () => {
    await fs.promises.rm(path.dirname(file), { recursive: true })
  })

  beforeEach(() => {
    unhandled.length = 0
    process.on('unhandledRejection', onUnhandled)
  })

  afterEach(async () => {
    await ipfs?.close()
    await node?.close()
    node = undefined
    process.off('unhandledRejection', onUnhandled)
    expect(unhandled).to.be.empty()
  })

  const start = async (protocol: Protocol, behaviour: Behaviour, options: Options = {}): Promise<{ ipfs: KuboRPCClient, node: FakeNode }> => {
    node = await startNode(protocol, behaviour)
    ipfs = create({ url: node.url, http2: protocol === 'HTTP/2' ? 'auto' : 'never', ...options })
    return { ipfs, node }
  }

  // small reads, so that the file does not end before an abort
  const openFile = (): fs.ReadStream => fs.createReadStream(file, { highWaterMark: 1024 })

  /** Runs `upload`, aborts it once it is under way, and waits for it to fail */
  const abort = async (node: FakeNode, upload: (signal: AbortSignal) => Promise<unknown>): Promise<void> => {
    const controller = new AbortController()
    const result = Promise.allSettled([upload(controller.signal)])
    await waitUntil(() => node.uploads === 1)
    // time to send what the node and the connection take
    await sleep(200)
    controller.abort()
    expect((await result)[0].status).to.equal('rejected')
  }

  for (const protocol of PROTOCOLS) {
    describe(`over ${protocol}`, () => {
      for (const behaviour of ['reads', 'stalls'] as const) {
        describe(`with a node that ${behaviour}`, () => {
          it('is closed when add is aborted', async () => {
            const { ipfs, node } = await start(protocol, behaviour)
            const source = endless()
            await abort(node, async signal => ipfs.add(source.content, { signal }))
            await expectClosed(source)
          })

          it('is closed when it is a file stream and add is aborted', async () => {
            const { ipfs, node } = await start(protocol, behaviour)
            const stream = openFile()
            await abort(node, async signal => ipfs.add(stream, { signal }))
            await waitUntil(() => stream.closed)
            expect(stream.closed).to.equal(true, 'the file was closed')
            expect(stream.bytesRead).to.be.lessThan(32 * 1024 * 1024)
          })

          it('is closed, and so is the list of files, when addAll is aborted', async () => {
            const { ipfs, node } = await start(protocol, behaviour)
            const source = endless()
            let listClosed = false
            const files = async function * (): AsyncGenerator<{ path: string, content: AsyncGenerator<Uint8Array> }> {
              try {
                yield { path: 'a', content: source.content }
                yield { path: 'b', content: endless().content }
              } finally {
                listClosed = true
              }
            }
            await abort(node, async signal => drain(ipfs.addAll(files(), { signal })))
            await expectClosed(source)
            await waitUntil(() => listClosed)
            expect(listClosed).to.be.true()
          })

          it('is closed when files.write is aborted', async () => {
            const { ipfs, node } = await start(protocol, behaviour)
            const source = endless()
            await abort(node, async signal => ipfs.files.write('/file', source.content, { signal }))
            await expectClosed(source)
          })

          it('is closed when dag.import is aborted', async () => {
            const { ipfs, node } = await start(protocol, behaviour)
            const source = endless()
            await abort(node, async signal => drain(ipfs.dag.import([source.content], { signal })))
            await expectClosed(source)
          })
        })
      }

      describe('that is waiting for data', () => {
        // has sent something, and has no more for now
        const waiting = (): Readable => {
          const stream = new Readable({ read () {} })
          stream.push(new Uint8Array(10))
          return stream
        }
        const uploads: Record<string, (ipfs: KuboRPCClient, stream: Readable, signal: AbortSignal) => Promise<unknown>> = {
          'add(stream)': async (ipfs, stream, signal) => ipfs.add(stream, { signal }),
          'add({ content })': async (ipfs, stream, signal) => ipfs.add({ path: 'a', content: stream }, { signal }),
          'addAll([stream])': async (ipfs, stream, signal) => drain(ipfs.addAll([stream], { signal })),
          'files.write': async (ipfs, stream, signal) => ipfs.files.write('/file', stream, { signal }),
          'dag.import': async (ipfs, stream, signal) => drain(ipfs.dag.import([stream], { signal }))
        }

        for (const [name, upload] of Object.entries(uploads)) {
          it(`is destroyed when it is a Node.js stream and ${name} is aborted`, async () => {
            const { ipfs, node } = await start(protocol, 'reads')
            const stream = waiting()
            await abort(node, async signal => upload(ipfs, stream, signal))
            await waitUntil(() => stream.destroyed, 1000)
            expect(stream.destroyed).to.be.true()
            expect(stream.errored).to.be.null()
          })
        }

        it('is cancelled when it is a web stream and add is aborted', async () => {
          const { ipfs, node } = await start(protocol, 'reads')
          let cancelled = false
          const stream = new ReadableStream<Uint8Array>({
            start (controller) { controller.enqueue(new Uint8Array(10)) },
            cancel () { cancelled = true }
          })
          await abort(node, async signal => ipfs.add(stream, { signal }))
          await waitUntil(() => cancelled, 1000)
          expect(cancelled).to.be.true()
        })

        it('is cancelled when it is a web stream, the second file, and has sent nothing yet', async () => {
          const { ipfs, node } = await start(protocol, 'reads')
          let cancelled = false
          const files = async function * (): AsyncGenerator<{ path: string, content: ReadableStream<Uint8Array> | string }> {
            yield { path: 'a', content: 'text' }
            yield { path: 'b', content: new ReadableStream<Uint8Array>({ cancel () { cancelled = true } }) }
          }
          await abort(node, async signal => drain(ipfs.addAll(files(), { signal })))
          await waitUntil(() => cancelled, 1000)
          expect(cancelled).to.be.true()
        })

        it('is closed once when its return() can end the wait', async () => {
          const { ipfs, node } = await start(protocol, 'reads')
          const content = new Queue(new Uint8Array(10))
          await abort(node, async signal => ipfs.add(content, { signal }))
          await waitUntil(() => content.closed > 0, 1000)
          expect(content.closed).to.equal(1)
        })

        it('is closed once when its return() can end the wait, it is the second file, and has sent nothing yet', async () => {
          const { ipfs, node } = await start(protocol, 'reads')
          const content = new Queue<Uint8Array>()
          await abort(node, async signal => drain(ipfs.addAll([{ path: 'a', content: 'text' }, { path: 'b', content }], { signal })))
          await waitUntil(() => content.closed > 0, 1000)
          expect(content.closed).to.equal(1)
        })

        it('is closed once when it is the list of files and its return() can end the wait', async () => {
          const { ipfs, node } = await start(protocol, 'reads')
          const files = new Queue({ path: 'a', content: 'text' })
          await abort(node, async signal => drain(ipfs.addAll(files, { signal })))
          await waitUntil(() => files.closed > 0, 1000)
          expect(files.closed).to.equal(1)
        })

        it('is closed once when it is an array with an iterator of its own whose return() can end the wait', async () => {
          const { ipfs, node } = await start(protocol, 'reads')
          const files = new Queue({ path: 'a', content: 'text' })
          const list = Object.assign([], { [Symbol.asyncIterator]: () => files })
          await abort(node, async signal => drain(ipfs.addAll(list, { signal })))
          await waitUntil(() => files.closed > 0, 1000)
          expect(files.closed).to.equal(1)
        })

        it('is cancelled when it is a web stream of files', async () => {
          const { ipfs, node } = await start(protocol, 'reads')
          let cancelled = false
          const files = new ReadableStream<{ path: string, content: string }>({
            start (controller) { controller.enqueue({ path: 'a', content: 'text' }) },
            cancel () { cancelled = true }
          })
          await abort(node, async signal => drain(ipfs.addAll(files, { signal })))
          await waitUntil(() => cancelled, 1000)
          expect(cancelled).to.be.true()
        })

        it('is destroyed when it is the second file and has sent nothing yet', async () => {
          const { ipfs, node } = await start(protocol, 'reads')
          const stream = new Readable({ read () {} })
          const files = async function * (): AsyncGenerator<{ path: string, content: Readable | string }> {
            yield { path: 'a', content: 'text' }
            yield { path: 'b', content: stream }
          }
          await abort(node, async signal => drain(ipfs.addAll(files(), { signal })))
          await waitUntil(() => stream.destroyed, 1000)
          expect(stream.destroyed).to.be.true()
        })
      })

      it('is closed, and so are the files not reached yet, when addAll of an array is aborted', async () => {
        const { ipfs, node } = await start(protocol, 'reads')
        const streams = [openFile(), openFile(), openFile(), openFile()]
        const web = { cancelled: false }
        const files = [
          { path: 'a', content: streams[0] },
          { path: 'b', content: streams[1] },
          streams[2],
          { path: 'd', content: streams[3] },
          { path: 'e', content: new ReadableStream<Uint8Array>({ cancel () { web.cancelled = true } }) }
        ]
        await abort(node, async signal => drain(ipfs.addAll(files, { signal })))
        await waitUntil(() => streams.every(stream => stream.closed) && web.cancelled, 1000)
        expect(streams.map(stream => stream.closed)).to.deep.equal([true, true, true, true])
        expect(web.cancelled).to.be.true()
      })

      it('is closed when it was replaced in the array after addAll started', async () => {
        const { ipfs, node } = await start(protocol, 'reads')
        const original = openFile()
        const replacement = openFile()
        const files = [{ path: 'a', content: openFile() }, { path: 'b', content: original }]
        try {
          await abort(node, async signal => {
            const upload = drain(ipfs.addAll(files, { signal }))
            await waitUntil(() => node.uploads === 1)
            files[1] = { path: 'b', content: replacement }
            return upload
          })
          await waitUntil(() => original.closed, 1000)
          expect(original.closed).to.be.true()
          expect(replacement.destroyed).to.be.false()
        } finally {
          replacement.destroy()
          original.destroy()
        }
      })

      it('is closed when addAll is aborted while nobody reads its results', async () => {
        const { ipfs } = await start(protocol, 'streams')
        const source = endless()
        const controller = new AbortController()
        const results = ipfs.addAll([{ path: 'a', content: source.content }], { signal: controller.signal })[Symbol.asyncIterator]()
        expect((await results.next()).value).to.have.property('path', 'a')
        expect(source.closed).to.be.false()
        controller.abort()
        await expectClosed(source)
        await expect(results.next()).to.eventually.be.rejected()
      })

      it('is not read again after an abort when it has no return() and gives numbers', async () => {
        const { ipfs, node } = await start(protocol, 'reads')
        let reads = 0
        const numbers: AsyncIterableIterator<number> = {
          next: async () => {
            reads++
            await sleep(1)
            return { done: false, value: 1 }
          },
          [Symbol.asyncIterator]: () => numbers
        }

        // the second file: the request is sent once the first one has data
        await abort(node, async signal => drain(ipfs.addAll([{ path: 'a', content: 'text' }, { path: 'b', content: numbers as any }], { signal })))
        expect(reads).to.be.greaterThan(0)
        // a read may have been under way
        await sleep(50)
        const after = reads
        await sleep(200)
        expect(reads).to.equal(after)
      })

      it('is not asked for more files when addAll is aborted', async () => {
        const { ipfs, node } = await start(protocol, 'reads')
        const streams: fs.ReadStream[] = []
        const files = async function * (): AsyncGenerator<{ path: string, content: fs.ReadStream }> {
          while (true) {
            const content = openFile()
            streams.push(content)
            yield { path: `file-${streams.length}`, content }
          }
        }
        await abort(node, async signal => drain(ipfs.addAll(files(), { signal })))
        await waitUntil(() => streams.every(stream => stream.closed), 1000)
        await sleep(100)
        expect(streams).to.have.lengthOf(1)
        expect(streams[0].closed).to.be.true()
      })

      it('is closed when the request times out', async () => {
        const { ipfs } = await start(protocol, 'stalls', { timeout: 300 })
        const source = endless()
        await expect(ipfs.add(source.content)).to.eventually.be.rejected().with.property('name', 'TimeoutError')
        await expectClosed(source)
      })

      it('is closed when the node answers with an error', async () => {
        const { ipfs } = await start(protocol, 'refuses')
        const source = endless()
        await expect(ipfs.add(source.content)).to.eventually.be.rejectedWith(/refused/)
        await expectClosed(source)
      })

      it('does not hold up an abort while it waits for data', async () => {
        const { ipfs, node } = await start(protocol, 'reads')
        const stuck = (async function * () {
          yield new Uint8Array(1)
          await new Promise(() => {})
        })()
        await abort(node, async signal => ipfs.add(stuck, { signal }))
      })
    })
  }

  it('is closed when the node cannot be reached', async () => {
    const { ipfs, node } = await start('HTTP/1.1', 'reads')
    await node.close()
    const source = endless()
    const stream = fs.createReadStream(file)
    await expect(ipfs.add(source.content)).to.eventually.be.rejected()
    await expect(ipfs.add(stream)).to.eventually.be.rejected()
    await expectClosed(source)
    await waitUntil(() => stream.closed)
    expect(stream.closed).to.be.true()
  })

  it('is closed when another file of the array is not valid', async () => {
    const { ipfs } = await start('HTTP/1.1', 'reads')
    const stream = openFile()
    // @ts-expect-error not a valid content
    await expect(drain(ipfs.addAll([{ path: 'a', content: 5 }, { path: 'b', content: stream }]))).to.eventually.be.rejected()
    await waitUntil(() => stream.closed, 1000)
    expect(stream.closed).to.be.true()
  })

  it('is closed when the request cannot be made', async () => {
    const { ipfs, node } = await start('HTTP/1.1', 'reads')
    const stream = openFile()
    await expect(ipfs.add(stream, { headers: { 'not a header name': 'value' } })).to.eventually.be.rejected()
    await waitUntil(() => stream.closed, 1000)
    expect(stream.closed).to.be.true()
    expect(node.uploads).to.equal(0)
  })

  it('is closed once, however the request ends', async () => {
    const { node } = await start('HTTP/1.1', 'streams')
    const http = new HTTP()
    const controller = new AbortController()
    let closed = 0
    const response = await http.post(node.url, { signal: controller.signal, closeBody: () => { closed++ } })
    expect(closed).to.equal(0)
    controller.abort()
    await waitUntil(() => closed > 0, 1000)
    expect(closed).to.equal(1)
    await expect(drain(response.ndjson())).to.eventually.be.rejected()
    expect(closed).to.equal(1)
  })

  it('is closed by the closeBody given to the HTTP constructor, unless the request has its own', async () => {
    const closed: string[] = []
    const client = new HTTP({ closeBody: () => { closed.push('client') } })

    await expect(client.post('http://127.0.0.1:1')).to.eventually.be.rejected()
    expect(closed).to.deep.equal(['client'])
    await expect(client.post('http://127.0.0.1:1', { closeBody: () => { closed.push('request') } })).to.eventually.be.rejected()
    expect(closed).to.deep.equal(['client', 'request'])
  })

  it('may be a list with an undefined Symbol.asyncIterator', async () => {
    const { ipfs } = await start('HTTP/1.1', 'refuses')
    const list = Object.assign([new Uint8Array([1])], { [Symbol.asyncIterator]: undefined })
    // it gets as far as the node
    await expect(ipfs.add(list as Uint8Array[])).to.eventually.be.rejectedWith(/refused/)
  })

  it('gives the same CIDs from file streams as from bytes', async () => {
    const f = factory()
    try {
      const kubo = await f.spawn()
      const bytes = [new Uint8Array(600_000).fill(1), new Uint8Array(10).fill(2), new Uint8Array(0)]
      const paths = bytes.map((_, i) => path.join(path.dirname(file), `small-${i}`))
      await Promise.all(bytes.map(async (content, i) => fs.promises.writeFile(paths[i], content)))
      const options = { cidVersion: 1, rawLeaves: true, chunker: 'size-262144' } as const
      const cids = async (files: Array<{ path: string, content: Uint8Array | fs.ReadStream }>): Promise<string[]> =>
        (await all(kubo.api.addAll(files, options))).map(({ path, cid }) => `${path} ${cid}`)

      const streams = paths.map(path => fs.createReadStream(path))
      const errors: Error[] = []
      streams.forEach(stream => stream.on('error', err => { errors.push(err) }))
      const fromStreams = await cids(streams.map((content, i) => ({ path: `${i}`, content })))

      expect(fromStreams).to.have.lengthOf(3)
      expect(fromStreams).to.deep.equal(await cids(bytes.map((content, i) => ({ path: `${i}`, content }))))
      expect(errors).to.be.empty()
    } finally {
      await f.clean()
    }
  })

  it('fails the upload when it throws', async () => {
    const { ipfs } = await start('HTTP/1.1', 'reads')
    const failing = (async function * () {
      yield new Uint8Array(1)
      throw new Error('cannot read')
    })()
    await expect(ipfs.add(failing)).to.eventually.be.rejected()
  })

  it('is sent whole, followed by the closing boundary', async () => {
    let received = Buffer.alloc(0)
    let contentType = ''
    const server = http.createServer((req, res) => {
      contentType = req.headers['content-type'] ?? ''
      const parts: Buffer[] = []
      req.on('data', (part: Buffer) => { parts.push(part) })
      req.on('end', () => {
        received = Buffer.concat(parts)
        res.writeHead(200, { 'content-type': 'application/json' })
        res.end('{"Name":"b","Hash":"bafkqaaa","Size":"0"}\n')
      })
    })
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => { resolve() }))
    ipfs = create({ url: `http://127.0.0.1:${(server.address() as net.AddressInfo).port}`, http2: 'never' })
    const chunks = async function * (): AsyncGenerator<Uint8Array> {
      yield new Uint8Array(100_000).fill(0x61)
      yield new Uint8Array(3).fill(0x62)
    }

    try {
      await drain(ipfs.addAll([{ path: 'a', content: chunks() }, { path: 'b', content: 'text' }]))
    } finally {
      await ipfs.close()
      await new Promise<void>(resolve => server.close(() => { resolve() }))
    }

    const boundary = contentType.slice(contentType.indexOf('=') + 1)
    const part = (name: string, filename: string, content: string): string =>
      `--${boundary}\r\nContent-Disposition: form-data; name="${name}"; filename="${filename}"\r\nContent-Type: application/octet-stream\r\n\r\n${content}`
    expect(received.toString()).to.equal(`${part('file', 'a', 'a'.repeat(100_000) + 'bbb')}\r\n${part('file-1', 'b', 'text')}\r\n--${boundary}--\r\n`)
  })
})
