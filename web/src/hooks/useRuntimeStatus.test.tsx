import { act, renderHook, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { fetchRuntimeStatus } from '../api/client'
import { makeStatus } from '../test/fixtures'
import { POLL_INTERVAL_MS, useRuntimeStatus } from './useRuntimeStatus'

vi.mock('../api/client', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../api/client')>()
  return { ...actual, fetchRuntimeStatus: vi.fn() }
})

const fetchMock = vi.mocked(fetchRuntimeStatus)

beforeEach(() => {
  fetchMock.mockReset()
})

afterEach(() => {
  vi.useRealTimers()
})

describe('useRuntimeStatus polling', () => {
  it('fetches immediately on mount and becomes connected', async () => {
    const status = makeStatus()
    fetchMock.mockResolvedValue(status)

    const { result } = renderHook(() => useRuntimeStatus())

    await waitFor(() => expect(result.current.connection).toBe('connected'))
    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(result.current.status).toBe(status)
    expect(result.current.error).toBeNull()
    expect(result.current.lastSuccessAt).toBeInstanceOf(Date)
  })

  it('refreshes automatically and never overlaps requests', async () => {
    vi.useFakeTimers()
    let resolveFirst: ((value: Awaited<ReturnType<typeof fetchRuntimeStatus>>) => void) | null = null
    const firstPromise = new Promise<Awaited<ReturnType<typeof fetchRuntimeStatus>>>((resolve) => {
      resolveFirst = resolve
    })
    fetchMock.mockReturnValueOnce(firstPromise).mockResolvedValue(makeStatus({ timestamp: '2026-12-18T17:40:01.500Z' }))

    const { result } = renderHook(() => useRuntimeStatus())

    expect(fetchMock).toHaveBeenCalledTimes(1)
    await act(async () => {
      await vi.advanceTimersByTimeAsync(POLL_INTERVAL_MS)
    })
    // Still waiting for the first request: no overlapping poll.
    expect(fetchMock).toHaveBeenCalledTimes(1)

    await act(async () => {
      resolveFirst?.(makeStatus({ timestamp: '2026-12-18T17:40:00.000Z' }))
      await Promise.resolve()
    })
    expect(result.current.connection).toBe('connected')
    expect(fetchMock).toHaveBeenCalledTimes(1)

    await act(async () => {
      await vi.advanceTimersByTimeAsync(POLL_INTERVAL_MS)
    })
    expect(fetchMock).toHaveBeenCalledTimes(2)
    expect(result.current.status?.timestamp).toBe('2026-12-18T17:40:01.500Z')
  })

  it('cleans up timers and aborts pending requests on unmount', async () => {
    vi.useFakeTimers()
    let capturedSignal: AbortSignal | undefined
    fetchMock.mockImplementation((signal) => {
      capturedSignal = signal
      return new Promise((_resolve, reject) => {
        signal?.addEventListener('abort', () => {
          reject(new DOMException('Aborted', 'AbortError'))
        })
      })
    })

    const { unmount } = renderHook(() => useRuntimeStatus())
    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(capturedSignal?.aborted).toBe(false)

    unmount()
    expect(capturedSignal?.aborted).toBe(true)
    await act(async () => {
      await vi.advanceTimersByTimeAsync(POLL_INTERVAL_MS * 3)
    })
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('preserves the last snapshot during an outage and recovers automatically', async () => {
    vi.useFakeTimers()
    const first = makeStatus({ timestamp: '2026-12-18T17:40:00.000Z' })
    const recovered = makeStatus({ timestamp: '2026-12-18T17:40:03.000Z' })
    fetchMock
      .mockResolvedValueOnce(first)
      .mockRejectedValueOnce(new Error('Failed to fetch'))
      .mockResolvedValueOnce(recovered)

    const { result } = renderHook(() => useRuntimeStatus())
    await act(async () => {
      await Promise.resolve()
    })
    expect(result.current.connection).toBe('connected')
    expect(result.current.status?.timestamp).toBe(first.timestamp)
    const firstSuccess = result.current.lastSuccessAt

    await act(async () => {
      await vi.advanceTimersByTimeAsync(POLL_INTERVAL_MS)
    })
    expect(result.current.connection).toBe('disconnected')
    expect(result.current.error).toBe('Failed to fetch')
    expect(result.current.status?.timestamp).toBe(first.timestamp)
    expect(result.current.lastSuccessAt).toBe(firstSuccess)

    await act(async () => {
      await vi.advanceTimersByTimeAsync(POLL_INTERVAL_MS)
    })
    expect(result.current.connection).toBe('connected')
    expect(result.current.error).toBeNull()
    expect(result.current.status?.timestamp).toBe(recovered.timestamp)
  })

})
