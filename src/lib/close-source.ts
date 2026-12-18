/**
 * A Node.js stream. Told by its methods: not every stream comes from the
 * `node:stream` of this process, and this is also loaded in browsers
 */
function isNodeStream (source: any): source is { destroy(): void } {
  return typeof source?.destroy === 'function' && typeof source.pipe === 'function'
}

/**
 * Closes a stream, also one that is waiting for data: closing the iterator of
 * such a stream does nothing until the data arrives. Returns whether `source`
 * is a stream. Anything else is left alone.
 */
export function closeStream (source: any): boolean {
  if (isNodeStream(source)) {
    // without an error, which would be emitted as an event
    source.destroy()
    return true
  }
  if (typeof source?.getReader === 'function') {
    // fails for a stream that is being read, which its reader has to cancel
    (source as ReadableStream).cancel().catch(() => {})
    return true
  }
  return false
}

/**
 * Reads a web stream. Closing it cancels the stream at once, unlike a
 * generator, which would first wait for the read under way
 */
export function readWebStream <T> (stream: ReadableStream<T>): AsyncIterableIterator<T> {
  const reader = stream.getReader()
  let released = false
  const release = (): void => {
    released = true
    reader.releaseLock()
  }
  const iterator: AsyncIterableIterator<T> = {
    next: async () => {
      if (!released) {
        const { done, value } = await reader.read()
        if (!done) {
          return { done: false, value }
        }
        release()
      }
      return { done: true, value: undefined }
    },
    return: async () => {
      if (!released) {
        try {
          await reader.cancel()
        } finally {
          release()
        }
      }
      return { done: true, value: undefined }
    },
    [Symbol.asyncIterator]: () => iterator
  }
  return iterator
}
