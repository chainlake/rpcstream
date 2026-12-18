import { act, renderHook, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { fetchRuntimeStatus } from '../api/client'
import { MAX_HISTORY_SAMPLES } from '../lib/history'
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
    expect(result.current.samples).toHaveLength(1)
    // HTTP success alone never produces runtime events.
    expect(result.current.events).toHaveLength(0)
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
    const recovered = makeStatus({
      timestamp: '2026-12-18T17:40:03.000Z',
      progress: {
        commit_watermark: 21500010,
        last_watermark_advance_at: '2026-12-18T17:40:02.900Z',
      },
    })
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
    expect(result.current.samples).toHaveLength(2)
    expect(result.current.events).toHaveLength(1)
    expect(result.current.events[0]?.kind).toBe('commit_watermark_advanced')
  })

  it('samples only successful responses and distinguishes stalled vs fresh progress', async () => {
    vi.useFakeTimers()
    const stalled = makeStatus({
      timestamp: '2026-12-18T17:41:40.000Z',
      progress: { last_watermark_advance_at: '2026-12-18T17:39:58.000Z' },
      performance: { last_successful_processing_at: '2026-12-18T17:39:59.000Z' },
    })
    const fresh = makeStatus({
      timestamp: '2026-12-18T17:41:42.000Z',
      progress: {
        commit_watermark: 21500010,
        last_watermark_advance_at: '2026-12-18T17:41:41.500Z',
      },
      performance: { last_successful_processing_at: '2026-12-18T17:41:41.500Z' },
    })
    fetchMock.mockResolvedValueOnce(stalled).mockRejectedValueOnce(new Error('offline')).mockResolvedValueOnce(fresh)

    const { result } = renderHook(() => useRuntimeStatus())
    await act(async () => {
      await Promise.resolve()
    })
    expect(result.current.samples).toHaveLength(1)
    expect(result.current.samples[0]?.heartbeatStatus).toBe('warning')

    await act(async () => {
      await vi.advanceTimersByTimeAsync(POLL_INTERVAL_MS)
    })
    // Failure preserves history and does not sample HTTP polling as healthy.
    expect(result.current.samples).toHaveLength(1)
    expect(result.current.connection).toBe('disconnected')

    await act(async () => {
      await vi.advanceTimersByTimeAsync(POLL_INTERVAL_MS)
    })
    expect(result.current.samples).toHaveLength(2)
    expect(result.current.samples[1]?.heartbeatStatus).toBe('healthy')
    expect(result.current.events.some((event) => event.kind === 'commit_watermark_advanced')).toBe(
      true,
    )
  })

  it('accumulates runtime events in chronological order and keeps samples bounded', async () => {
    vi.useFakeTimers()
    const base = Date.parse('2026-12-18T17:40:00.000Z')
    let poll = 0
    fetchMock.mockImplementation(async () => {
      poll += 1
      const iso = new Date(base + poll * 1500).toISOString()
      return makeStatus({
        timestamp: iso,
        progress: {
          commit_watermark: 21499990 + poll,
          last_watermark_advance_at: iso,
        },
      })
    })
    const { result } = renderHook(() => useRuntimeStatus())
    await act(async () => {
      await Promise.resolve()
    })
    for (let i = 0; i < 10; i += 1) {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(POLL_INTERVAL_MS)
      })
    }
    expect(result.current.events.length).toBeGreaterThan(0)
    expect(result.current.samples.length).toBeLessThanOrEqual(MAX_HISTORY_SAMPLES)
    const timestamps = result.current.events.map((event) => event.timestampMs)
    expect(timestamps).toEqual([...timestamps].sort((a, b) => a - b))
  })

  it('starts a new browser session with empty history', () => {
    fetchMock.mockReturnValue(new Promise(() => {}))
    const first = renderHook(() => useRuntimeStatus())
    expect(first.result.current.samples).toHaveLength(0)
    expect(first.result.current.events).toHaveLength(0)
    first.unmount()
    const second = renderHook(() => useRuntimeStatus())
    expect(second.result.current.samples).toHaveLength(0)
    expect(second.result.current.events).toHaveLength(0)
  })
})
