import { afterEach, describe, expect, it, vi } from 'vitest'
import { ApiError, STATUS_ENDPOINT, fetchRuntimeStatus, parseStatusResponse } from './client'
import { jsonResponse, makeStatus } from '../test/fixtures'

function mockFetch(implementation: (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>) {
  const fn = vi.fn(implementation)
  vi.stubGlobal('fetch', fn)
  return fn
}

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('api client', () => {
  it('fetches and validates a successful status response', async () => {
    const status = makeStatus()
    const fetchMock = mockFetch(async () => jsonResponse(status))

    const result = await fetchRuntimeStatus()

    expect(result.runtime.state).toBe('running')
    expect(result.progress.chain_head).toBe(21500000)
    expect(result.sink.buffer?.entities).toHaveLength(2)
    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(fetchMock).toHaveBeenCalledWith(STATUS_ENDPOINT, {
      method: 'GET',
      headers: { Accept: 'application/json' },
      cache: 'no-store',
      signal: undefined,
    })
  })

  it('throws a structured ApiError for HTTP errors with JSON envelopes', async () => {
    mockFetch(async () =>
      jsonResponse(
        { error: 'status_unavailable', message: 'status provider is not configured', timestamp: '2026-12-18T17:40:00Z' },
        503,
      ),
    )

    await expect(fetchRuntimeStatus()).rejects.toMatchObject({
      name: 'ApiError',
      status: 503,
      code: 'status_unavailable',
      message: 'status provider is not configured',
    })
  })

  it('falls back to status-based error for non-JSON error bodies', async () => {
    mockFetch(async () => new Response('upstream unavailable', { status: 500 }))

    await expect(fetchRuntimeStatus()).rejects.toMatchObject({
      name: 'ApiError',
      status: 500,
      code: 'http_error',
    })
  })

  it('rejects invalid JSON responses', async () => {
    mockFetch(async () => new Response('{not json', { status: 200 }))

    await expect(fetchRuntimeStatus()).rejects.toMatchObject({
      name: 'ApiError',
      code: 'invalid_json',
      message: 'Invalid JSON response from RPCStream API',
    })
  })

  it('rejects schema mismatches', async () => {
    mockFetch(async () => jsonResponse({ timestamp: '2026-12-18T17:40:00Z' }))

    await expect(fetchRuntimeStatus()).rejects.toMatchObject({
      name: 'ApiError',
      code: 'invalid_response',
    })
    expect(() => parseStatusResponse({ nope: true })).toThrow(ApiError)
  })

  it('wraps network failures', async () => {
    mockFetch(async () => {
      throw new TypeError('Failed to fetch')
    })

    await expect(fetchRuntimeStatus()).rejects.toMatchObject({
      name: 'ApiError',
      code: 'network_error',
      message: 'Failed to fetch',
    })
  })

  it('propagates AbortError without wrapping it as an API error', async () => {
    const controller = new AbortController()
    mockFetch(
      (_input, init) =>
        new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener('abort', () => {
            reject(new DOMException('The operation was aborted.', 'AbortError'))
          })
        }),
    )

    const promise = fetchRuntimeStatus(controller.signal)
    controller.abort()

    await expect(promise).rejects.toMatchObject({ name: 'AbortError' })
  })
})
