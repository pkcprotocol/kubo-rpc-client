import { objectToCamel } from '../lib/object-to-camel.ts'
import { toUrlSearchParams } from '../lib/to-url-search-params.ts'
import type { P2PAPI } from './index.ts'
import type { HTTPRPCClient } from '../lib/core.ts'

export function createForward (client: HTTPRPCClient): P2PAPI['forward'] {
  return async function forward (protocol, listenAddress, targetAddress, options = {}) {
    const res = await client.post('p2p/forward', {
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

    const body = await res.text()

    if (body.trim() === '') {
      return undefined
    }

    return objectToCamel(JSON.parse(body))
  }
}
