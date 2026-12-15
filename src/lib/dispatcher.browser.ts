import type { KuboDispatcherOptions } from './dispatcher.ts'

/**
 * Browsers send requests through their own fetch, which takes no dispatcher
 */
export function createDispatcher (url: URL, options?: KuboDispatcherOptions): undefined {
  return undefined
}
