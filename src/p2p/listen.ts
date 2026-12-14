import { objectToCamel } from '../lib/object-to-camel.ts'
import { toUrlSearchParams } from '../lib/to-url-search-params.ts'
import type { P2PAPI } from './index.ts'
import type { HTTPRPCClient } from '../lib/core.ts'

export function createListen (client: HTTPRPCClient): P2PAPI['listen'] {
  return async function listen (protocol, targetAddress, options = {}) {
    const res = await client.post('p2p/listen', {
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

    const body = await res.text()

    if (body.trim() === '') {
      return undefined
    }

    return objectToCamel(JSON.parse(body))
  }
}
