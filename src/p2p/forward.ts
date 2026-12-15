import { objectToCamel } from '../lib/object-to-camel.ts'
import { toUrlSearchParams } from '../lib/to-url-search-params.ts'
import type { P2PAPI, P2PForwardOptions, P2PForwardResult } from './index.ts'
import type { HTTPRPCClient } from '../lib/core.ts'
import type { ExtendedResponse } from '../lib/http.ts'

export function createForward (client: HTTPRPCClient): P2PAPI['forward'] {
  return function forward (
    protocol: string,
    listenAddress: string,
    targetAddress: string,
    options: P2PForwardOptions = {}
  ): Promise<P2PForwardResult | undefined> | AsyncIterable<P2PForwardResult> {
    const request = async (): Promise<ExtendedResponse> => client.post('p2p/forward', {
      signal: options.signal,
      searchParams: toUrlSearchParams({
        arg: [
          protocol,
          listenAddress,
          targetAddress
        ],
        ...options
      }),
      headers: options.headers
    })

    if (options.foreground === true) {
      return (async function * () {
        const res = await request()
        for await (const status of res.ndjson()) {
          yield objectToCamel<P2PForwardResult>(status)
        }
      })()
    }

    return (async () => {
      const res = await request()
      const body = await res.text()

      if (body.trim() === '') {
        return undefined
      }

      return objectToCamel<P2PForwardResult>(JSON.parse(body))
    })()
  } as P2PAPI['forward']
}
