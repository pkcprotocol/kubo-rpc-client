/* eslint-disable no-console */
// Kept pubsub subscriptions across a restart of a real Kubo (issue #8): how long until every one is open again,
// and what the client does while the node is down.
//
//   node --experimental-strip-types --experimental-transform-types test/benchmarks/resubscribe-restart.ts
//
// BENCH_SUBSCRIPTIONS (10000), BENCH_HTTP2 (auto | never, default auto), BENCH_DOWN_MS (5000),
// BENCH_KUBO_BIN (node_modules/@pkcprotocol/kubo/kubo/ipfs), BENCH_DIR (.bench), BENCH_API_PORT (15611),
// BENCH_START_TIMEOUT_MS (60000)
import { spawn, execFileSync } from 'node:child_process'
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs'
import path from 'node:path'
import { create } from '../../src/index.ts'
import { KuboDispatcher } from '../../src/lib/dispatcher.ts'
import type { ChildProcess } from 'node:child_process'

const subscriptions = Number(process.env.BENCH_SUBSCRIPTIONS ?? 10_000)
const http2 = process.env.BENCH_HTTP2 === 'never' ? 'never' : 'auto'
const downMs = Number(process.env.BENCH_DOWN_MS ?? 5000)
const bin = path.resolve(process.env.BENCH_KUBO_BIN ?? 'node_modules/@pkcprotocol/kubo/kubo/ipfs')
const apiPort = Number(process.env.BENCH_API_PORT ?? 15611)
const url = `http://127.0.0.1:${apiPort}/api/v0`
// how long the daemon may take to say it is ready
const startTimeout = Number(process.env.BENCH_START_TIMEOUT_MS ?? 60_000)

const kill = async (daemon: ChildProcess): Promise<void> => {
  if (daemon.exitCode != null || daemon.signalCode != null) {
    return
  }
  await new Promise<void>((resolve) => { daemon.once('exit', () => { resolve() }); daemon.kill('SIGKILL') })
}

async function startDaemon (env: NodeJS.ProcessEnv): Promise<ChildProcess> {
  const daemon = spawn(bin, ['daemon'], { env, stdio: ['ignore', 'pipe', 'ignore'] })
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    await new Promise<void>((resolve, reject) => {
      timer = setTimeout(() => { reject(new Error(`the daemon was not ready after ${startTimeout} ms`)) }, startTimeout)
      // the line may come in pieces
      let output = ''
      daemon.stdout?.on('data', (data: Buffer) => {
        output = (output + data.toString()).slice(-4096)
        if (output.includes('Daemon is ready')) { resolve() }
      })
      daemon.once('error', reject)
      daemon.once('exit', (code) => { reject(new Error(`the daemon exited with ${code}`)) })
    })
  } catch (err) {
    // not left running when it did not start
    await kill(daemon)
    throw err
  } finally {
    clearTimeout(timer)
  }
  return daemon
}
const cpuMs = (since: NodeJS.CpuUsage): number => { const used = process.cpuUsage(since); return Math.round((used.user + used.system) / 1000) }
const connections = (): number => execFileSync('ss', ['-tnH', 'state', 'established', `dport = :${apiPort}`]).toString().split('\n').filter(Boolean).length

// what the run made, to be undone whatever fails, in this order
let repo: string | undefined
let daemon: ChildProcess | undefined
let dispatcher: KuboDispatcher | undefined
let failed = false
try {
  // a directory of this run's own: one that was there already is not touched, and two runs do not share one
  const root = path.resolve(process.env.BENCH_DIR ?? '.bench')
  mkdirSync(root, { recursive: true })
  repo = mkdtempSync(path.join(root, `repo-${http2}-`))
  // over HTTP/1.1 every subscription is a connection of the node's
  const env = { ...process.env, IPFS_PATH: repo, IPFS_FD_MAX: String(subscriptions * 2 + 4096) }
  execFileSync(bin, ['init', '--profile', 'test'], { env, stdio: 'ignore' })
  const config = (key: string, value: unknown): void => { execFileSync(bin, ['config', '--json', key, JSON.stringify(value)], { env }) }
  config('Addresses.API', `/ip4/127.0.0.1/tcp/${apiPort}`)
  config('Addresses.Gateway', `/ip4/127.0.0.1/tcp/${apiPort + 1}`)
  config('Addresses.Swarm', [`/ip4/127.0.0.1/tcp/${apiPort + 2}`])
  config('Pubsub.Enabled', true)
  config('Bootstrap', [])

  // a dispatcher of the run's own, to read the protocol it ends up talking: with BENCH_HTTP2=auto and a Kubo that
  // does not speak h2c, that is HTTP/1.1
  dispatcher = new KuboDispatcher(url, { http2 })
  const client = create({ url, dispatcher })
  const startAgain = async (): Promise<ChildProcess> => startDaemon(env)
  daemon = await startAgain()
  // the subscriptions that are open now: one that recovers, is lost again and recovers again counts once
  const open = new Set<number>()
  const seen = { lost: 0, retries: 0, recoveries: 0, fatal: 0, allOpenAt: 0, firstRecoveredAt: 0 }

  let started = performance.now()
  await Promise.all(Array.from({ length: subscriptions }, async (_value, i) => {
    await client.pubsub.subscribe(`bench-${i}`, () => {}, {
      resubscribe: true,
      onLost: () => {
        seen.lost++
        open.delete(i)
      },
      onRetry: () => { seen.retries++ },
      onRecovered: () => {
        seen.recoveries++
        open.add(i)
        const now = performance.now()
        if (seen.firstRecoveredAt === 0) { seen.firstRecoveredAt = now }
        if (open.size === subscriptions) { seen.allOpenAt = now }
      },
      onError: (_err, fatal) => { if (fatal) { seen.fatal++ } }
    })
    open.add(i)
  }))
  const subscribeMs = Math.round(performance.now() - started)
  const result: Record<string, number | string> = {
    protocol: dispatcher.protocol ?? 'unknown',
    asked: http2,
    subscriptions,
    subscribeMs,
    connectionsBefore: connections(),
    topicsBefore: (await client.pubsub.ls()).length
  }

  // only what follows the restart is measured: a subscription lost and recovered while the others were being
  // opened is not this run's first recovery
  seen.lost = 0
  seen.retries = 0
  seen.recoveries = 0
  seen.firstRecoveredAt = 0
  seen.allOpenAt = 0
  await kill(daemon)
  started = performance.now()
  let cpu = process.cpuUsage()
  await new Promise(resolve => setTimeout(resolve, downMs))
  result.downMs = downMs
  result.lostWhileDown = subscriptions - open.size
  result.failedAttemptsWhileDown = seen.retries
  result.clientCpuMsWhileDown = cpuMs(cpu)

  cpu = process.cpuUsage()
  daemon = await startAgain()
  const readyAt = performance.now()
  while (open.size < subscriptions) {
    if (performance.now() - readyAt > 300_000) { break }
    await new Promise(resolve => setTimeout(resolve, 20))
  }
  result.recovered = open.size
  // -1: none recovered, or not all of them, before the wait was given up
  result.firstRecoveredMsAfterReady = seen.firstRecoveredAt === 0 ? -1 : Math.round(seen.firstRecoveredAt - readyAt)
  result.allRecoveredMsAfterReady = open.size === subscriptions ? Math.round(seen.allOpenAt - readyAt) : -1
  result.clientCpuMsRecovering = cpuMs(cpu)
  result.failedAttemptsTotal = seen.retries
  result.lossesTotal = seen.lost
  result.recoveriesTotal = seen.recoveries
  result.fatalErrors = seen.fatal
  result.connectionsAfter = connections()
  result.topicsAfter = (await client.pubsub.ls()).length

  console.log(JSON.stringify(result, null, 2))
} catch (err) {
  failed = true
  console.error(err)
} finally {
  // whatever failed, the daemon is not left running, nor its repo behind
  await dispatcher?.destroy().catch(() => {})
  if (daemon != null) {
    await kill(daemon)
  }
  if (repo != null) {
    rmSync(repo, { recursive: true, force: true })
  }
}
process.exit(failed ? 1 : 0)
