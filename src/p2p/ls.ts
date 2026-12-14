import { objectToCamel } from '../lib/object-to-camel.ts'
import { toUrlSearchParams } from '../lib/to-url-search-params.ts'
import type { P2PAPI } from './index.ts'
import type { HTTPRPCClient } from '../lib/core.ts'

export function createLs (client: HTTPRPCClient): P2PAPI['ls'] {
  return async function ls (options = {}) {
    const searchParams = toUrlSearchParams({
      ...options,
      headers: undefined
    })
    if (typeof options.headers === 'boolean') {
      searchParams.set('headers', String(options.headers))
    }

    const res = await client.post('p2p/ls', {
      signal: options.signal,
      searchParams,
      headers: typeof options.headers === 'boolean' ? undefined : options.headers
    })
    const { Listeners } = await res.json()

    return (Listeners ?? []).map((listener: any) => objectToCamel(listener))
  }
}
