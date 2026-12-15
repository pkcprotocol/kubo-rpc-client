import { createClose } from './close.ts'
import { createForward } from './forward.ts'
import { createListen } from './listen.ts'
import { createLs } from './ls.ts'
import { createStream } from './stream/index.ts'
import type { HTTPRPCOptions } from '../index.ts'
import type { HTTPRPCClient } from '../lib/core.ts'
import type { P2PStreamAPI } from './stream/index.ts'

export interface P2PAPI {
  close(options?: P2PCloseOptions): Promise<number>
  forward<F extends boolean | undefined = undefined>(
    protocol: string,
    listenAddress: string,
    targetAddress: string,
    options?: P2PForwardOptions & { foreground?: F }
  ): F extends true ? AsyncIterable<P2PForwardResult> : Promise<P2PForwardResult | undefined>
  listen<F extends boolean | undefined = undefined>(
    protocol: string,
    targetAddress: string,
    options?: P2PListenOptions & { foreground?: F }
  ): F extends true ? AsyncIterable<P2PListenResult> : Promise<P2PListenResult | undefined>
  ls(options?: P2PLsOptions): Promise<P2PListener[]>
  stream: P2PStreamAPI
}

export interface P2PCloseOptions extends HTTPRPCOptions {
  all?: boolean
  protocol?: string
  listenAddress?: string
  targetAddress?: string
}

export interface P2PForwardOptions extends HTTPRPCOptions {
  allowCustomProtocol?: boolean
  foreground?: boolean
}

export type P2PForwardResult = P2PListenResult

export interface P2PListenOptions extends HTTPRPCOptions {
  allowCustomProtocol?: boolean
  reportPeerId?: boolean
  foreground?: boolean
}

export interface P2PListenResult {
  address: string
  protocol: string
  status: string
}

export interface P2PLsOptions extends Omit<HTTPRPCOptions, 'headers'> {
  headers?: boolean | HTTPRPCOptions['headers']
}

export interface P2PListener {
  listenAddress: string
  protocol: string
  targetAddress: string
}

export function createP2P (client: HTTPRPCClient): P2PAPI {
  return {
    close: createClose(client),
    forward: createForward(client),
    listen: createListen(client),
    ls: createLs(client),
    stream: createStream(client)
  }
}

export * from './stream/index.ts'
