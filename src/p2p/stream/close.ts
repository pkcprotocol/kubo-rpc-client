import { toUrlSearchParams } from '../../lib/to-url-search-params.ts'
import type { P2PStreamAPI, P2PStreamCloseOptions } from './index.ts'
import type { HTTPRPCClient } from '../../lib/core.ts'

export function createClose (client: HTTPRPCClient): P2PStreamAPI['close'] {
  return async function close (idOrOptions?: string | P2PStreamCloseOptions, options: P2PStreamCloseOptions = {}) {
    const id = typeof idOrOptions === 'string' ? idOrOptions : undefined
    if (typeof idOrOptions === 'object') {
      options = idOrOptions
    }

    const res = await client.post('p2p/stream/close', {
      signal: options.signal,
      searchParams: toUrlSearchParams({
        arg: id,
        ...options
      }),
      headers: options.headers
    })

    await res.text()
  }
}
