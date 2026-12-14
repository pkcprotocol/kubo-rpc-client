/* eslint-disable no-console */
// Kept pubsub subscriptions across a restart of a real Kubo (issue #8): how long until every one is open again,
// and what the client does while the node is down.
//
//   node --experimental-strip-types --experimental-transform-types test/benchmarks/resubscribe-restart.ts
//
// BENCH_SUBSCRIPTIONS (10000), BENCH_HTTP2 (auto | never, default auto), BENCH_DOWN_MS (5000),
// BENCH_KUBO_BIN (node_modules/@pkcprotocol/kubo/kubo/ipfs), BENCH_DIR (.bench), BENCH_API_PORT (15611)
import { spawn, execFileSync } from 'node:child_process'
import { mkdirSync, rmSync } from 'node:fs'
import path from 'node:path'
import { create } from '../../src/index.ts'
import type { ChildProcess } from 'node:child_process'

const subscriptions = Number(process.env.BENCH_SUBSCRIPTIONS ?? 10_000)
const http2 = process.env.BENCH_HTTP2 === 'never' ? 'never' : 'auto'
const downMs = Number(process.env.BENCH_DOWN_MS ?? 5000)
const bin = path.resolve(process.env.BENCH_KUBO_BIN ?? 'node_modules/@pkcprotocol/kubo/kubo/ipfs')
const apiPort = Number(process.env.BENCH_API_PORT ?? 15611)
const repo = path.resolve(process.env.BENCH_DIR ?? '.bench', `repo-${http2}`)
// over HTTP/1.1 every subscription is a connection of the node's
const env = { ...process.env, IPFS_PATH: repo, IPFS_FD_MAX: String(subscriptions * 2 + 4096) }

rmSync(repo, { recursive: true, force: true })
mkdirSync(repo, { recursive: true })
execFileSync(bin, ['init', '--profile', 'test'], { env, stdio: 'ignore' })
const config = (key: string, value: unknown): void => { execFileSync(bin, ['config', '--json', key, JSON.stringify(value)], { env }) }
config('Addresses.API', `/ip4/127.0.0.1/tcp/${apiPort}`)
config('Addresses.Gateway', `/ip4/127.0.0.1/tcp/${apiPort + 1}`)
config('Addresses.Swarm', [`/ip4/127.0.0.1/tcp/${apiPort + 2}`])
config('Pubsub.Enabled', true)
config('Bootstrap', [])

async function startDaemon (): Promise<ChildProcess> {
  const daemon = spawn(bin, ['daemon'], { env, stdio: ['ignore', 'pipe', 'ignore'] })
  await new Promise<void>((resolve, reject) => {
    // the line may come in pieces
    let output = ''
    daemon.stdout?.on('data', (data: Buffer) => {
      output = (output + data.toString()).slice(-4096)
      if (output.includes('Daemon is ready')) { resolve() }
    })
    daemon.once('exit', (code) => { reject(new Error(`the daemon exited with ${code}`)) })
  })
  return daemon
}
const kill = async (daemon: ChildProcess): Promise<void> => {
  if (daemon.exitCode != null || daemon.signalCode != null) {
    return
  }
  await new Promise<void>((resolve) => { daemon.once('exit', () => { resolve() }); daemon.kill('SIGKILL') })
}
const cpuMs = (since: NodeJS.CpuUsage): number => { const used = process.cpuUsage(since); return Math.round((used.user + used.system) / 1000) }
const connections = (): number => execFileSync('ss', ['-tnH', 'state', 'established', `dport = :${apiPort}`]).toString().split('\n').filter(Boolean).length

let daemon: ChildProcess | undefined
const client = create({ url: `http://127.0.0.1:${apiPort}/api/v0`, http2 })
let failed = false
try {
  daemon = await startDaemon()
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
    protocol: http2 === 'auto' ? 'h2c' : 'http/1.1',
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
  daemon = await startDaemon()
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
  await client.close().catch(() => {})
  if (daemon != null) {
    await kill(daemon)
  }
  rmSync(repo, { recursive: true, force: true })
}
process.exit(failed ? 1 : 0)
