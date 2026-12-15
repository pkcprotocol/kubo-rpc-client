import { toUrlSearchParams } from '../lib/to-url-search-params.ts'
import type { P2PAPI } from './index.ts'
import type { HTTPRPCClient } from '../lib/core.ts'

export function createClose (client: HTTPRPCClient): P2PAPI['close'] {
  return async function close (options = {}) {
    const res = await client.post('p2p/close', {
      signal: options.signal,
      searchParams: toUrlSearchParams(options),
      headers: options.headers
    })

    return JSON.parse(await res.text())
  }
}
