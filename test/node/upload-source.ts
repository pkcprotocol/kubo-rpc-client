import fs from 'node:fs'
import http from 'node:http'
import http2 from 'node:http2'
import os from 'node:os'
import path from 'node:path'
import { expect } from 'aegir/chai'
import drain from 'it-drain'
import { create } from '../../src/index.ts'
import type { KuboRPCClient, Options } from '../../src/index.ts'
import type net from 'node:net'
import type { Duplex } from 'node:stream'

const PROTOCOLS = ['HTTP/1.1', 'HTTP/2'] as const
type Protocol = typeof PROTOCOLS[number]
/**
 * What the fake node does with an upload: read it and never answer, leave it
 * unread and never answer, or answer with an error at once
 */
type Behaviour = 'reads' | 'stalls' | 'refuses'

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

    await drain(ipfs.addAll([{ path: 'a', content: chunks() }, { path: 'b', content: 'text' }]))
    await ipfs.close()
    await new Promise<void>(resolve => server.close(() => { resolve() }))

    const boundary = contentType.slice(contentType.indexOf('=') + 1)
    const part = (name: string, filename: string, content: string): string =>
      `--${boundary}\r\nContent-Disposition: form-data; name="${name}"; filename="${filename}"\r\nContent-Type: application/octet-stream\r\n\r\n${content}`
    expect(received.toString()).to.equal(`${part('file', 'a', 'a'.repeat(100_000) + 'bbb')}\r\n${part('file-1', 'b', 'text')}\r\n--${boundary}--\r\n`)
  })
})
