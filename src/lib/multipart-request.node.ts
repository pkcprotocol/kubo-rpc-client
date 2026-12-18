import { logger } from '@libp2p/logger'
// @ts-expect-error no types
import toStream from 'it-to-stream'
// @ts-expect-error needs https://github.com/schnittstabil/merge-options/pull/28
import mergeOpts from 'merge-options'
import { nanoid } from 'nanoid'
import { closeStream, readWebStream } from './close-source.ts'
import { normaliseCandidateMultiple } from './files/normalise-candidate-multiple.ts'
import { normaliseContent } from './files/normalise-content.ts'
import { isReadableStream } from './files/utils.ts'
import { modeToString } from './mode-to-string.ts'
import { peekable as toPeekable } from './peekable.ts'
import type { MultipartRequest } from './multipart-request.ts'
import type { ImportCandidate, ImportCandidateStream, ToContent } from '../index.ts'

const merge = mergeOpts.bind({ ignoreUndefined: true })
const log = logger('ipfs:core-utils:multipart-request')

/**
 * @typedef {import('ipfs-core-types/src/utils').ImportCandidateStream} ImportCandidateStream
 */

async function * readUntil <T> (source: AsyncIterable<T> | Iterable<T>, closed: () => boolean): AsyncGenerator<T> {
  for await (const chunk of source) {
    if (closed()) {
      return
    }
    yield chunk
  }
}

/**
 * Closes an iterator without waiting for it: one that is waiting for data
 * itself closes only when that arrives
 */
function closeIterator (iterator: unknown): void {
  void (async () => (iterator as Partial<AsyncIterator<unknown>> | undefined)?.return?.())()
    .catch(err => { log('could not close the source of an upload', err) })
}

/**
 * @param {ImportCandidateStream} source
 * @param {AbortController} abortController
 * @param {Headers|Record<string, string>} [headers]
 * @param {string} [boundary]
 */
export async function multipartRequest (source: ImportCandidateStream, abortController: AbortController, headers: Headers | Record<string, string> = {}, boundary: string = `-----------------------------${nanoid()}`): Promise<MultipartRequest> {
  let closed = false
  const isClosed = (): boolean => closed
  // the content being read, or about to be
  let current: unknown
  // closes what that is made from: until its first data arrived, there is no
  // `current` to close it through
  let closeOpened = (): void => {}
  const list = isReadableStream(source) ? readWebStream(source as ReadableStream<ImportCandidate>) : source

  const openContent = async (content: ToContent): Promise<AsyncIterable<Uint8Array>> => {
    if (closed) {
      // the list had this file under way when the request ended
      if (!closeStream(content)) {
        closeIterator(content)
      }
      return normaliseContent('')
    }
    current = undefined
    if (isReadableStream(content)) {
      const chunks = readWebStream(content)
      closeOpened = () => { closeIterator(chunks) }
      return normaliseContent(chunks)
    }
    closeOpened = () => { closeStream(content) }
    return normaliseContent(content)
  }

  const closeBody = (): void => {
    closed = true
    closeOpened()
    closeIterator(current)
    closeIterator(peekable)
    if (list !== source) {
      closeIterator(list)
    }
    // an array is all there is: the streams in it that were not reached yet
    // are closed as well. Any other list may make its streams as it is read,
    // and is not read on to find them
    if (Array.isArray(source)) {
      for (const file of source) {
        closeStream(file?.content ?? file)
      }
    }
  }

  async function * streamFiles (source: ImportCandidateStream): AsyncGenerator<Uint8Array | string> {
    try {
      let index = 0

      // @ts-expect-error source may not be async iterable
      for await (const { content, path, mode, mtime } of source) {
        current = content
        // closed while this file was being opened
        if (closed) {
          closeIterator(content)
          return
        }

        let fileSuffix = ''
        const type = content != null ? 'file' : 'dir'

        if (index > 0) {
          yield '\r\n'

          fileSuffix = `-${index}`
        }

        let fieldName = type + fileSuffix
        const qs = []

        if (mode !== null && mode !== undefined) {
          qs.push(`mode=${modeToString(mode)}`)
        }

        if (mtime != null) {
          const { secs, nsecs } = mtime

          qs.push(`mtime=${secs}`)

          if (nsecs != null) {
            qs.push(`mtime-nsecs=${nsecs}`)
          }
        }

        if (qs.length > 0) {
          fieldName = `${fieldName}?${qs.join('&')}`
        }

        yield `--${boundary}\r\n`
        yield `Content-Disposition: form-data; name="${fieldName}"; filename="${encodeURIComponent(path ?? '')}"\r\n`
        yield `Content-Type: ${content != null ? 'application/octet-stream' : 'application/x-directory'}\r\n`
        yield '\r\n'

        if (content != null) {
          yield * readUntil(content, isClosed)
        }

        index++
      }
    } catch (err) {
      // nobody is waiting for the request any more
      if (closed) {
        return
      }
      log(err)
      // workaround for https://github.com/node-fetch/node-fetch/issues/753
      abortController.abort()
    } finally {
      if (!closed) {
        yield `\r\n--${boundary}--\r\n`
      }
    }
  }

  // peek at the first value in order to get the input stream moving
  // and to validate its contents.
  // We cannot do this in the `for await..of` in streamFiles due to
  // https://github.com/node-fetch/node-fetch/issues/753
  const peekable = toPeekable(normaliseCandidateMultiple(list, openContent))
  let first: IteratorResult<ImportCandidate>

  try {
    first = await peekable.peek()
  } catch (err) {
    closeBody()
    throw err
  }

  const { value, done } = first

  if (done !== true) {
    peekable.push(value)
    // what the list yields is always an object with the content, if any
    current = (value as { content?: unknown }).content
  }

  return {
    // @ts-expect-error streaming upload so parts are unknown
    parts: null,
    total: -1,
    headers: merge(headers, {
      'Content-Type': `multipart/form-data; boundary=${boundary}`
    }),
    body: toStream(streamFiles(peekable as AsyncIterable<ImportCandidate>)),
    closeBody
  }
}
