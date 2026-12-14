import { publicKeyFromProtobuf } from '@libp2p/crypto/keys'
import { logger } from '@libp2p/logger'
import { peerIdFromString } from '@libp2p/peer-id'
import { isBrowser, isElectronRenderer, isWebWorker } from 'wherearewe'
import { textToUrlSafeRpc, rpcToText, rpcToBytes, rpcToBigInt } from '../lib/http-rpc-wire-format.ts'
import { toUrlSearchParams } from '../lib/to-url-search-params.ts'
import type { PubSubAPI, PubSubSubscribeOptions, PubsubApiErrorHandlerFn, Message } from './index.ts'
import type { SubscriptionTracker } from './subscription-tracker.ts'
import type { HTTPRPCClient } from '../lib/core.ts'
import type { AbortError } from '../lib/errors.ts'
import type { ExtendedResponse } from '../lib/http.ts'

const log = logger('js-kubo-rpc-client:pubsub:subscribe')

const isFirefox = (): boolean => globalThis.navigator?.userAgent?.toLowerCase().includes('firefox') === true
const FIREFOX_ANSWER_WAIT = 1000

const DEFAULT_MIN_DELAY = 250
const DEFAULT_MAX_DELAY = 30_000

interface Backoff {
  minDelayMs: number
  maxDelayMs: number
}

// the longest wait a timer takes: a longer one fires at once
const MAX_TIMER_DELAY = 2 ** 31 - 1

// a delay that is no positive, finite number (NaN, Infinity, a string) would be given to a timer as it is
const delayOr = (value: unknown, fallback: number): number =>
  typeof value === 'number' && Number.isFinite(value) && value > 0 ? Math.min(value, MAX_TIMER_DELAY) : fallback

function backoffOf (resubscribe: PubSubSubscribeOptions['resubscribe']): Backoff | undefined {
  if (resubscribe == null || resubscribe === false) {
    return undefined
  }
  const given = resubscribe === true ? {} : resubscribe
  const minDelayMs = delayOr(given.minDelayMs, DEFAULT_MIN_DELAY)
  return { minDelayMs, maxDelayMs: Math.max(minDelayMs, delayOr(given.maxDelayMs, DEFAULT_MAX_DELAY)) }
}

/**
 * What a kept subscription has been through since it was first lost: the
 * waits before each attempt grow with the time since then, until a stream
 * stays up
 */
interface Trouble {
  // times of a clock that never goes back (performance.now()): the system's
  // clock can, and a subscription lost for long would then count as just lost.
  // when it was lost, the first time
  since: number
  // when the node last gave it back, and the limit of the wait before that
  reopenedAt: number
  reopenedAfterLimit: number
}

// a callback of the caller must not end the recovery it is told about
function tell<Args extends unknown[]> (callback: ((...args: Args) => void) | undefined, ...args: Args): void {
  try {
    // an async function may have been passed: its rejection is nobody's to
    // handle but ours, and unhandled it can end the process
    const returned: unknown = callback?.(...args)
    if (returned instanceof Promise) {
      returned.catch((err) => { log.error('a pubsub subscription callback rejected', err) })
    }
  } catch (err) {
    log.error('a pubsub subscription callback threw', err)
  }
}

/**
 * Resolves true after `ms`, false as soon as one of the signals aborts. It
 * leaves no listener on either signal: both outlive many waits
 */
async function wait (ms: number, signals: AbortSignal[]): Promise<boolean> {
  if (signals.some(signal => signal.aborted)) {
    return false
  }
  return new Promise<boolean>((resolve) => {
    const done = (waited: boolean): void => {
      clearTimeout(timer)
      for (const signal of signals) {
        signal.removeEventListener('abort', onAbort)
      }
      resolve(waited)
    }
    const onAbort = (): void => { done(false) }
    const timer = setTimeout(() => { done(true) }, ms)
    for (const signal of signals) {
      signal.addEventListener('abort', onAbort)
    }
  })
}

export function createSubscribe (client: HTTPRPCClient, subsTracker: SubscriptionTracker): PubSubAPI['subscribe'] {
  return async function subscribe (topic, handler, options = {}) {
    // what is for this client alone never goes to the node
    const { resubscribe, onLost, onRetry, onRecovered, onError, headers, signal: callerSignal, ...nodeOptions } = options
    const backoff = backoffOf(resubscribe)
    // The tracker listens for the caller's signal to abort, which one that
    // is aborted already never does: the subscription would be made, and
    // with `resubscribe` kept, although the caller had ended it.
    if (callerSignal?.aborted === true) {
      // its reason as it is, `null` included; none at all only where signals have no reasons
      throw callerSignal.reason === undefined ? new DOMException('This operation was aborted', 'AbortError') : callerSignal.reason
    }
    // aborted when the subscription is ended on this side: unsubscribe(), or
    // the caller's signal. A subscription that is kept (`resubscribe`) has one
    // signal for all the streams it goes through
    // kept here, and not written to the caller's options: used again after
    // unsubscribe(), they would carry this subscription's aborted signal
    const signal = subsTracker.subscribe(topic, handler, callerSignal)
    const closed = (): boolean => client.closeSignal?.aborted === true

    /**
     * Asks the node for the subscription. Resolves once it is open, after
     * calling `opened`, and rejects when the node refuses or cannot be
     * reached. A stream that is lost afterwards is given to `lose`.
     */
    const open = async (opened?: () => void): Promise<void> => {
      // Resolves once the node answered: Kubo sends the response headers as soon
      // as it has subscribed, before any message. A refused subscription
      // (an error status, or no connection) rejects.
      const answer = client.post('pubsub/sub', {
        signal,
        searchParams: toUrlSearchParams({
          arg: textToUrlSafeRpc(topic),
          ...nodeOptions
        }),
        headers,
        // in browsers the client's timeout does not apply: Firefox resolves
        // fetch for a streamed response only once its first data has come,
        // and a topic may stay quiet for ever, so there the timeout cannot
        // tell a node that does not answer from a quiet topic
        timeout: isBrowser || isWebWorker || isElectronRenderer ? 0 : undefined
      })

      const read = (response: ExtendedResponse): void => {
        void readMessages(response, {
          signal,
          onMessage: (message) => {
            if (handler == null) {
              return
            }

            if (typeof handler === 'function') {
              handler(message)
              return
            }

            if (typeof handler.handleEvent === 'function') {
              handler.handleEvent(message)
            }
          },
          onEnd: (lost) => {
            if (lost != null) {
              lose(lost)
            } else if (!signal.aborted) {
              // its request was aborted, and not by this subscription
              if (backoff != null) {
                lose(new Error('The pubsub subscription was aborted'))
              } else {
                subsTracker.end(topic, signal)
              }
            }
          },
          onError
        })
      }

      // Firefox resolves fetch for a streamed response only once its first data
      // arrived, which for a subscription is its first message. There the
      // subscription counts as open after a second with no answer, as before,
      // and a refusal that comes later is a lost subscription.
      if (isFirefox()) {
        let waited = false
        let timer: ReturnType<typeof setTimeout> | undefined
        const settled = answer.then((response) => {
          if (!waited) {
            opened?.()
          }
          read(response)
        }, (err) => {
          if (!waited) {
            throw err
          }
          if (!signal.aborted && !isAbortError(err)) {
            lose(err)
          }
        })
        try {
          await Promise.race([
            settled,
            new Promise<void>(resolve => {
              timer = setTimeout(() => {
                waited = true
                opened?.()
                resolve()
              }, FIREFOX_ANSWER_WAIT)
            })
          ])
        } finally {
          clearTimeout(timer)
        }
        return
      }

      const response = await answer
      opened?.()
      read(response)
    }

    /**
     * The stream ended, and not on this side. Without `resubscribe` the
     * subscription is forgotten and reported as fatal. With it the
     * subscription stays held, and is asked for again until the node gives
     * it, or until it is ended on this side or the client is closed.
     */
    let trouble: Trouble | undefined
    const lose = (err: Error): void => {
      if (backoff == null) {
        subsTracker.end(topic, signal)
        ;(onError ?? log)(err, true)
        return
      }
      if (closed()) {
        // close() ended it: the caller did
        subsTracker.end(topic, signal)
        return
      }
      // A stream that stayed up for less than the wait that preceded it has
      // not ended the trouble: a node, or a proxy in front of one, that gives
      // the subscription and ends it at once would otherwise be asked again
      // at the shortest wait for as long as it does. The time lost goes on
      // counting from the first loss, and so do the waits.
      const now = performance.now()
      if (trouble == null || now - trouble.reopenedAt >= trouble.reopenedAfterLimit) {
        trouble = { since: now, reopenedAt: now, reopenedAfterLimit: 0 }
      }
      tell(onLost, err)
      void recover(backoff, trouble)
    }

    const recover = async (backoff: Backoff, trouble: Trouble): Promise<void> => {
      // close() ends a subscription that is being recovered, wherever it is:
      // waiting for its next attempt, or with a request out that the node has
      // not answered. The dispatcher may not be the client's to close (one
      // passed to create(), or a browser's fetch), and then nothing else
      // would end that request: its answer would be taken for a recovery, of
      // a client that was closed. Ending the subscription aborts its signal,
      // and the request with it.
      const endOnClose = (): void => { subsTracker.end(topic, signal) }
      client.closeSignal?.addEventListener('abort', endOnClose)
      try {
        await retry(backoff, trouble)
      } finally {
        // not kept on a signal that outlives every recovery
        client.closeSignal?.removeEventListener('abort', endOnClose)
      }
    }

    const retry = async (backoff: Backoff, trouble: Trouble): Promise<void> => {
      const signals = client.closeSignal != null ? [signal, client.closeSignal] : [signal]
      for (let attempt = 0; ; attempt++) {
        // A random wait, so subscriptions lost together do not come back
        // together, of at most the time the subscription has been lost so
        // far: the node is asked less and less often while it stays away, and
        // once it is back no subscription waits longer than the node was gone.
        // (Doubling the limit with each attempt instead lets a subscription
        // that drew a few short waits reach long ones within seconds.)
        const limit = Math.min(backoff.maxDelayMs, Math.max(backoff.minDelayMs, performance.now() - trouble.since))
        if (!await wait(Math.random() * limit, signals)) {
          break
        }
        try {
          await open(() => {
            trouble.reopenedAt = performance.now()
            trouble.reopenedAfterLimit = limit
            // not when it was ended or closed just as the node answered:
            // its signal is aborted, which ends the response as well
            if (!signal.aborted) {
              tell(onRecovered)
            }
          })
          return
        } catch (err: any) {
          if (signal.aborted || closed()) {
            break
          }
          tell(onRetry, err, attempt + 1)
        }
      }
      // ended on this side, which has dropped it already, or by close()
      subsTracker.end(topic, signal)
    }

    try {
      await open()
    } catch (err) {
      subsTracker.end(topic, signal)
      throw err
    }
  }
}

interface ReadMessagesOptions {
  // aborted when the subscription is ended on this side (unsubscribe, or the caller's signal)
  signal: AbortSignal
  onMessage(message: Message): void
  // the stream ended. `lost`: and not on this side, see readMessages
  onEnd(lost?: Error): void
  // receives the messages that cannot be parsed
  onError?: PubsubApiErrorHandlerFn
}

/**
 * A subscription that ends without being ended on this side is lost: the
 * stream failed (the connection dropped), or the node ended it, cleanly or
 * with an error in its `X-Stream-Error` trailer.
 */
async function readMessages (response: ExtendedResponse, { signal, onMessage, onEnd, onError }: ReadMessagesOptions): Promise<void> {
  onError = onError ?? log
  let lost: Error | undefined

  try {
    for await (const msg of response.ndjson()) {
      try {
        if (msg.from == null) {
          continue
        }

        if (msg.from != null && msg.seqno != null) {
          onMessage({
            type: 'signed',
            from: peerIdFromString(msg.from),
            data: rpcToBytes(msg.data),
            sequenceNumber: rpcToBigInt(msg.seqno),
            topic: rpcToText(msg.topicIDs[0]),
            // @ts-expect-error kubo does not supply the key
            key: msg.key != null ? publicKeyFromProtobuf(rpcToBytes(msg.key ?? 'u')) : undefined,
            signature: rpcToBytes(msg.signature ?? 'u')
          })
        } else {
          onMessage({
            type: 'unsigned',
            data: rpcToBytes(msg.data),
            topic: rpcToText(msg.topicIDs[0])
          })
        }
      } catch (err: any) {
        err.message = `Failed to parse pubsub message: ${err.message}`
        onError(err, false, msg) // Not fatal
      }
    }
    if (!signal.aborted) {
      lost = new Error('The node ended the pubsub subscription')
    }
  } catch (err: any) {
    if (!isAbortError(err) && !signal.aborted) {
      lost = err
    }
  }

  onEnd(lost)
}

const isAbortError = (error: any): error is AbortError => {
  switch (error.type) {
    case 'aborted':
      return true
    // It is `abort` in Electron instead of `aborted`
    case 'abort':
      return true
    default:
      // FIXME: In testing with Chrome, err.type is undefined (should not be!)
      // Temporarily use the name property instead.
      return error.name === 'AbortError'
  }
}
