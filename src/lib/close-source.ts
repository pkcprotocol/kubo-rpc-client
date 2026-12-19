import { isBlob, isBytes, isReadableStream } from './files/utils.ts'

/**
 * A Node.js stream. Told by its methods: not every stream comes from the
 * `node:stream` of this process, and this is also loaded in browsers
 */
function isNodeStream (source: any): source is { destroy(): void } {
  return typeof source?.destroy === 'function' && typeof source.pipe === 'function'
}

export function isStream (source: any): boolean {
  return isNodeStream(source) || isReadableStream(source)
}

/**
 * Closes a stream, also one that is waiting for data: closing the iterator of
 * such a stream does nothing until the data arrives
 */
export function closeStream (source: any): void {
  if (isNodeStream(source)) {
    // without an error, which would be emitted as an event
    source.destroy()
  } else if (isReadableStream(source)) {
    // fails for a stream that is being read, which its reader has to cancel
    source.cancel().catch(() => {})
  }
}

/**
 * Takes the iterator of a source, so that the source can be closed while a read
 * from it is under way: its `return()` goes straight to the source, once, and
 * not at all when the source has ended. What is not read through an iterator,
 * such as a string or bytes, is returned as it is, and so is an array, unless it
 * has an async iterator of its own.
 */
export function closeable (source: any): any {
  if (typeof source !== 'object' || source == null || source instanceof String || isBytes(source) || isBlob(source) || (Array.isArray(source) && (source as any)[Symbol.asyncIterator] == null)) {
    return source
  }
  if (isReadableStream(source)) {
    return readWebStream(source)
  }
  const open = source[Symbol.asyncIterator] ?? source[Symbol.iterator]
  if (open == null) {
    return source
  }
  const iterator: AsyncIterator<unknown> | Iterator<unknown> = open.call(source)
  let over = false
  const self: AsyncIterableIterator<unknown> = {
    next: async () => {
      // one without a return() would go on giving values after it was closed
      if (over) {
        return { done: true, value: undefined }
      }
      const result = await iterator.next()
      over ||= result.done === true
      return result
    },
    return: async () => {
      if (!over) {
        over = true
        if (isNodeStream(source)) {
          closeStream(source)
        } else {
          await iterator.return?.()
        }
      }
      return { done: true, value: undefined }
    },
    [Symbol.asyncIterator]: () => self
  }
  return self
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
