import { act, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { STATUS_ENDPOINT } from '../api/client'
import Dashboard from '../App'
import { POLL_INTERVAL_MS } from '../hooks/useRuntimeStatus'
import { makeStatus, jsonResponse } from '../test/fixtures'

beforeEach(() => {
  vi.useFakeTimers()
})

afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

async function flushPromises() {
  await act(async () => {
    await Promise.resolve()
    await Promise.resolve()
  })
}

describe('Dashboard integration', () => {
  it('shows a loading state without fake metrics while the first request is pending', async () => {
    let resolveFetch: (response: Response) => void = () => {}
    vi.stubGlobal(
      'fetch',
      vi.fn(
        () =>
          new Promise<Response>((resolve) => {
            resolveFetch = resolve
          }),
      ),
    )
    const { unmount } = render(<Dashboard />)
    expect(screen.getByText('Connecting to RPCStream API…')).toBeInTheDocument()
    expect(screen.queryByText('Chain Head')).not.toBeInTheDocument()
    expect(screen.queryByText('4,800')).not.toBeInTheDocument()
    unmount()
    resolveFetch(jsonResponse(makeStatus()))
  })

  it('shows connection error without fabricated metrics', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => {
        throw new TypeError('Failed to fetch')
      }),
    )
    render(<Dashboard />)
    await flushPromises()
    expect(screen.getByText('Unable to connect to RPCStream API')).toBeInTheDocument()
    expect(screen.queryByText('Chain Head')).not.toBeInTheDocument()
    expect(screen.queryByText('0')).not.toBeInTheDocument()
  })

  it('renders real status data, preserves last snapshot when stale, and recovers', async () => {
    const first = makeStatus({ timestamp: '2026-12-18T17:40:00.000Z' })
    const recovered = makeStatus({ timestamp: '2026-12-18T17:40:03.000Z' })
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(jsonResponse(first))
      .mockRejectedValueOnce(new TypeError('Network down'))
      .mockResolvedValueOnce(jsonResponse(recovered))
    vi.stubGlobal('fetch', fetchMock)

    render(<Dashboard />)
    await flushPromises()
    expect(screen.getByText('Runtime Overview')).toBeInTheDocument()
    expect(screen.getByText('21,499,990')).toBeInTheDocument()
    expect(screen.getByText('API Connected')).toBeInTheDocument()
    expect(screen.queryByText('Stale data')).not.toBeInTheDocument()

    await act(async () => {
      await vi.advanceTimersByTimeAsync(POLL_INTERVAL_MS)
    })
    expect(screen.getAllByText('Stale data').length).toBeGreaterThanOrEqual(2)
    expect(screen.getByText('API Disconnected')).toBeInTheDocument()
    expect(screen.getByText('21,499,990')).toBeInTheDocument()

    await act(async () => {
      await vi.advanceTimersByTimeAsync(POLL_INTERVAL_MS)
    })
    expect(screen.queryAllByText('Stale data')).toHaveLength(0)
    expect(screen.getByText('API Connected')).toBeInTheDocument()
    expect(screen.getByText('17:40:03 UTC')).toBeInTheDocument()
  })

  it('uses only /api/v1/status GET requests, exposes no mutation controls, and does not leak secrets or raw errors', async () => {
    const status = makeStatus({
      runtime: { error: 'RAW_ERROR_SENTINEL' },
    })
    const payload = {
      ...status,
      rpc_url: 'https://RPC_URL_SENTINEL',
      api_key: 'API_KEY_SENTINEL',
      credentials: { password: 'PASSWORD_SENTINEL' },
      pipeline: {
        ...status.pipeline,
        raw_yaml: 'RAW_YAML_SENTINEL',
      },
    }
    const fetchMock = vi.fn(async () => jsonResponse(payload))
    vi.stubGlobal('fetch', fetchMock)

    render(<Dashboard />)
    await flushPromises()

    expect(screen.getByText('Runtime Overview')).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledTimes(1)
    for (const call of fetchMock.mock.calls) {
      const [url, init] = call as unknown as [string, RequestInit | undefined]
      expect(url).toBe(STATUS_ENDPOINT)
      expect(url).not.toContain('/api/public/v1/overview')
      expect(init?.method).toBe('GET')
    }

    const bodyText = document.body.textContent ?? ''
    expect(bodyText).not.toContain('RAW_ERROR_SENTINEL')
    expect(bodyText).not.toContain('RPC_URL_SENTINEL')
    expect(bodyText).not.toContain('API_KEY_SENTINEL')
    expect(bodyText).not.toContain('PASSWORD_SENTINEL')
    expect(bodyText).not.toContain('RAW_YAML_SENTINEL')

    expect(screen.queryAllByRole('button')).toHaveLength(0)
    for (const forbiddenAction of [
      'Start Pipeline',
      'Stop Pipeline',
      'Restart Pipeline',
      'Force Flush',
      'Retry Failed Batch',
      'Replay Cursor',
      'Reset Checkpoint',
    ]) {
      expect(screen.queryByText(forbiddenAction)).not.toBeInTheDocument()
    }
  })

  it('does not render entity table for non-micro-batch sinks', async () => {
    const status = makeStatus({
      pipeline: { sink: 'kafka' },
      sink: {
        name: 'kafka',
        supported: false,
        capability: 'none',
        state: null,
        buffer: null,
        policy: null,
        flush: null,
      },
    })
    vi.stubGlobal('fetch', vi.fn(async () => jsonResponse(status)))
    render(<Dashboard />)
    await flushPromises()
    expect(screen.getByText('Micro-batch metrics unavailable for this sink')).toBeInTheDocument()
    expect(screen.queryByText('Per-Entity Buffers')).not.toBeInTheDocument()
    expect(screen.queryByText('Successful Flush Batches')).not.toBeInTheDocument()
  })
})
