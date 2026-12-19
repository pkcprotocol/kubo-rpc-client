import crypto from 'node:crypto'
import { expect } from 'aegir/chai'
import all from 'it-all'
import { create } from '../../src/index.ts'
import { KuboDispatcher } from '../../src/lib/dispatcher.ts'
import { factory } from '../utils/factory.ts'
import type { KuboDispatcherOptions } from '../../src/lib/dispatcher.ts'
import type { KuboNode } from 'ipfsd-ctl'

const KIB = 1024
const MIB = 1024 * KIB
// the client spreads its requests over 4 HTTP/2 connections, so this puts 2
// uploads on each one, the connection of the slow upload included
const UPLOADS_BEHIND_GC = 8
// how long the node gets to answer everything (it takes well under a second)
const ANSWERED_WITHIN = 15_000

const sleep = async (ms: number): Promise<void> => { await new Promise(resolve => setTimeout(resolve, ms)) }

/**
 * How many of the node's goroutines have every one of `frames` in their stack
 */
async function goroutines (apiUrl: string, ...frames: string[]): Promise<number> {
  const response = await fetch(new URL('/debug/pprof/goroutine?debug=2', apiUrl))
  const stacks = (await response.text()).split('\n\n')
  return stacks.filter(stack => frames.every(frame => stack.includes(frame))).length
}

async function waitForGoroutines (apiUrl: string, atLeast: number, ...frames: string[]): Promise<void> {
  const deadline = Date.now() + 10_000
  while (await goroutines(apiUrl, ...frames) < atLeast) {
    if (Date.now() > deadline) {
      throw new Error(`the node never had ${atLeast} goroutine(s) in ${frames.join(' <- ')}`)
    }
    await sleep(50)
  }
}

/**
 * `add` holds Kubo's pin lock while it reads its request body, and a `repo gc`
 * waits for that lock and makes every later `add` wait behind it. Those do not
 * read their bodies while they wait. Over HTTP/2 the unread bodies use up the
 * flow-control window of the connection, and the rest of the first body, which
 * everything is waiting for, can then not be sent on it.
 *
 * @see https://github.com/pkcprotocol/kubo/issues/20
 */
describe('repo.gc during uploads', function () {
  this.timeout(60_000)

  const f = factory()
  let node: KuboNode
  let dispatcher: KuboDispatcher | undefined

  // a node of its own: the failure blocks every write on the node
  beforeEach(async () => {
    node = await f.spawn()
  })

  afterEach(async () => {
    // closing the connections is what frees a blocked node, so before stopping it
    await dispatcher?.destroy()
    dispatcher = undefined
    await f.clean()
  })

  const gcDuringUploads = async (http2: KuboDispatcherOptions['http2']): Promise<string> => {
    const endpoint = node.api.getEndpointConfig()
    const url = `${endpoint.protocol}//${endpoint.host}:${endpoint.port}`
    dispatcher = new KuboDispatcher(url, { http2 })
    const ipfs = create({ url, dispatcher })
    await ipfs.version()
    expect(dispatcher.protocol).to.equal(http2 === 'never' ? 'http/1.1' : 'h2c')

    // an upload that has started and has more to send
    let sendTheRest = (): void => {}
    const held = new Promise<void>(resolve => { sendTheRest = resolve })
    const slowUpload = ipfs.add((async function * () {
      yield crypto.randomBytes(64 * KIB)
      await held
      yield crypto.randomBytes(2 * MIB)
    })())
    const requests: Array<Promise<unknown>> = [slowUpload]
    // rejections are looked at in the end, and must not go unhandled until then
    slowUpload.catch(() => {})
    await waitForGoroutines(url, 1, 'AddAllAndPin', 'multipart')

    const gc = all(ipfs.repo.gc())
    gc.catch(() => {})
    requests.push(gc)
    await waitForGoroutines(url, 1, 'GCLock')

    for (let i = 0; i < UPLOADS_BEHIND_GC; i++) {
      const upload = ipfs.add(crypto.randomBytes(2 * MIB))
      upload.catch(() => {})
      requests.push(upload)
    }
    // at least one on each connection
    await waitForGoroutines(url, 4, 'PinLock', 'AddAllAndPin')
    // and time for their bodies to arrive
    await sleep(500)

    sendTheRest()

    return Promise.race([
      Promise.allSettled(requests).then(results => {
        const failed = results.filter(result => result.status === 'rejected')
        return failed.length === 0 ? 'answered' : `failed: ${failed.map(({ reason }) => reason).join(', ')}`
      }),
      sleep(ANSWERED_WITHIN).then(() => 'blocked')
    ])
  }

  it('answers every request over HTTP/1.1', async () => {
    expect(await gcDuringUploads('never')).to.equal('answered')
  })

  it('answers every request over HTTP/2', async () => {
    expect(await gcDuringUploads('auto')).to.equal('answered')
  })
})
