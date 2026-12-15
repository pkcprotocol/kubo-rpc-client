import { toUrlSearchParams } from '../../lib/to-url-search-params.ts'
import type { P2PStreamAPI } from './index.ts'
import type { HTTPRPCClient } from '../../lib/core.ts'

export function createLs (client: HTTPRPCClient): P2PStreamAPI['ls'] {
  return async function ls (options = {}) {
    const searchParams = toUrlSearchParams({
      ...options,
      headers: undefined
    })
    if (typeof options.headers === 'boolean') {
      searchParams.set('headers', String(options.headers))
    }

    const res = await client.post('p2p/stream/ls', {
      signal: options.signal,
      searchParams,
      headers: typeof options.headers === 'boolean' ? undefined : options.headers
    })
    const { Streams } = await res.json()

    return (Streams ?? []).map((stream: any) => ({
      handlerId: String(stream.HandlerID),
      originAddress: stream.OriginAddress,
      protocol: stream.Protocol,
      targetAddress: stream.TargetAddress
    }))
  }
}
