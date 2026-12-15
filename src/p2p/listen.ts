import { objectToCamel } from '../lib/object-to-camel.ts'
import { toUrlSearchParams } from '../lib/to-url-search-params.ts'
import type { P2PAPI, P2PListenOptions, P2PListenResult } from './index.ts'
import type { HTTPRPCClient } from '../lib/core.ts'
import type { ExtendedResponse } from '../lib/http.ts'

export function createListen (client: HTTPRPCClient): P2PAPI['listen'] {
  return function listen (
    protocol: string,
    targetAddress: string,
    options: P2PListenOptions = {}
  ): Promise<P2PListenResult | undefined> | AsyncIterable<P2PListenResult> {
    const request = async (): Promise<ExtendedResponse> => client.post('p2p/listen', {
      signal: options.signal,
      searchParams: toUrlSearchParams({
        arg: [
          protocol,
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
          yield objectToCamel<P2PListenResult>(status)
        }
      })()
    }

    return (async () => {
      const res = await request()
      const body = await res.text()

      if (body.trim() === '') {
        return undefined
      }

      return objectToCamel<P2PListenResult>(JSON.parse(body))
    })()
  } as P2PAPI['listen']
}
