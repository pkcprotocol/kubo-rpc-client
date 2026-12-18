import { InvalidParametersError } from '@libp2p/interface'
import blobToIt from 'blob-to-it'
import browserStreamToIt from 'browser-readablestream-to-it'
import all from 'it-all'
import { fromString as uint8ArrayFromString } from 'uint8arrays/from-string'
import { peekable as toPeekable } from '../peekable.ts'
import {
  isBytes,
  isReadableStream,
  isBlob
} from './utils.ts'
import type { ToContent } from '../../index.ts'

async function * toAsyncIterable <T> (thing: T): AsyncIterable<T> {
  yield thing
}

export async function normaliseContent (input: ToContent): Promise<AsyncIterable<Uint8Array>> {
  // Bytes | String
  if (isBytes(input)) {
    return toAsyncIterable(toBytes(input))
  }

  if (typeof input === 'string' || input instanceof String) {
    return toAsyncIterable(toBytes(input.toString()))
  }

  // Blob
  if (isBlob(input)) {
    return blobToIt(input)
  }

  // Browser stream
  if (isReadableStream(input)) {
    input = browserStreamToIt(input)
  }

  // (Async)Iterator<?>
  if (Symbol.iterator in input || Symbol.asyncIterator in input) {
    const peekable = toPeekable(input)
    const { value, done } = await peekable.peek()

    if (done === true) {
      // make sure empty iterators result in empty files
      return toAsyncIterable(new Uint8Array(0))
    }

    peekable.push(value)

    // (Async)Iterable<Number>
    if (Number.isInteger(value)) {
      return toAsyncIterable(Uint8Array.from(await all(peekable)))
    }

    // (Async)Iterable<Bytes|String>
    if (isBytes(value) || typeof value === 'string' || value instanceof String) {
      // an iterator of its own rather than a generator: closing a generator
      // that was not started yet does not close what it would have read
      const content: AsyncIterableIterator<Uint8Array> = {
        next: async () => {
          const result = await peekable.next()
          return result.done === true ? { done: true, value: undefined } : { done: false, value: toBytes(result.value as any) }
        },
        return: async () => {
          await peekable.return()
          return { done: true, value: undefined }
        },
        [Symbol.asyncIterator]: () => content
      }
      return content
    }
  }

  throw new InvalidParametersError(`Unexpected input: ${input}`)
}

function toBytes (chunk: ArrayBuffer | ArrayBufferView | string | InstanceType<typeof window.String> | number[]): Uint8Array {
  if (chunk instanceof Uint8Array) {
    return chunk
  }

  if (ArrayBuffer.isView(chunk)) {
    return new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength)
  }

  if (chunk instanceof ArrayBuffer) {
    return new Uint8Array(chunk)
  }

  if (Array.isArray(chunk)) {
    return Uint8Array.from(chunk)
  }

  return uint8ArrayFromString(chunk.toString())
}
