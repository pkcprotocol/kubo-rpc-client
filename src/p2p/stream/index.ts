import { createClose } from './close.ts'
import { createLs } from './ls.ts'
import type { HTTPRPCOptions } from '../../index.ts'
import type { HTTPRPCClient } from '../../lib/core.ts'
import type { P2PLsOptions } from '../index.ts'

export interface P2PStreamAPI {
  close(options?: P2PStreamCloseOptions): Promise<void>
  close(id: string, options?: P2PStreamCloseOptions): Promise<void>
  ls(options?: P2PStreamLsOptions): Promise<P2PStream[]>
}

export interface P2PStreamCloseOptions extends HTTPRPCOptions {
  all?: boolean
}

export type P2PStreamLsOptions = P2PLsOptions

export interface P2PStream {
  handlerId: string
  originAddress: string
  protocol: string
  targetAddress: string
}

export function createStream (client: HTTPRPCClient): P2PStreamAPI {
  return {
    close: createClose(client),
    ls: createLs(client)
  }
}
