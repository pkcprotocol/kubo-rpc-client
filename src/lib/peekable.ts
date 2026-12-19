import itPeekable from 'it-peekable'
import { closeStream, isStream } from './close-source.ts'

export interface Peekable<T> extends AsyncIterableIterator<T> {
  peek(): Promise<IteratorResult<T, any>>
  push(value: T): void
  /**
   * Closes the source
   */
  return(): Promise<IteratorResult<T, any>>
}

/**
 * `it-peekable`, except that leaving or closing it closes its source as well:
 * the object `it-peekable` returns has no `return()`, so a generator behind it
 * never ran its `finally`, and a file stream stayed open.
 */
export function peekable <T> (source: AsyncIterable<T> | Iterable<T>): Peekable<T> {
  const iterator: AsyncIterator<T> | Iterator<T> = (source as AsyncIterable<T>)[Symbol.asyncIterator] != null
    ? (source as AsyncIterable<T>)[Symbol.asyncIterator]()
    : (source as Iterable<T>)[Symbol.iterator]()
  const inner = itPeekable<T>({ [Symbol.asyncIterator]: () => iterator } as unknown as AsyncIterable<T>)
  const self: Peekable<T> = {
    peek: async () => inner.peek(),
    push: (value) => { inner.push(value) },
    next: async () => inner.next(),
    return: async () => {
      if (isStream(source)) {
        closeStream(source)
      } else {
        await iterator.return?.()
      }
      return { done: true, value: undefined }
    },
    [Symbol.asyncIterator]: () => self
  }
  return self
}
