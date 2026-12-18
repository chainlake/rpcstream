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
  it('shows loading state without fake metrics while the first request is pending', async () => {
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
    expect(screen.queryByText('Key Metrics')).not.toBeInTheDocument()
    expect(screen.queryByText('Runtime Heartbeat')).not.toBeInTheDocument()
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
    expect(screen.queryByText('Key Metrics')).not.toBeInTheDocument()
    expect(screen.queryByText('0')).not.toBeInTheDocument()
  })

  it('renders real status data, preserves last snapshot when stale, stops breathing, and recovers', async () => {
    const first = makeStatus({
      timestamp: '2026-12-18T17:40:00.000Z',
      progress: {
        commit_watermark: 21499990,
        last_watermark_advance_at: '2026-12-18T17:39:58.000Z',
      },
      performance: {
        last_successful_processing_at: '2026-12-18T17:39:59.900Z',
      },
    })
    const recovered = makeStatus({
      timestamp: '2026-12-18T17:40:03.000Z',
      progress: {
        commit_watermark: 21500010,
        last_watermark_advance_at: '2026-12-18T17:40:02.900Z',
      },
      performance: {
        last_successful_processing_at: '2026-12-18T17:40:02.900Z',
      },
    })
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(jsonResponse(first))
      .mockRejectedValueOnce(new TypeError('Network down'))
      .mockResolvedValueOnce(jsonResponse(recovered))
    vi.stubGlobal('fetch', fetchMock)

    const { container } = render(<Dashboard />)
    await flushPromises()
    expect(screen.getByText('Runtime Heartbeat')).toBeInTheDocument()
    expect(screen.getByText('Key Metrics')).toBeInTheDocument()
    expect(screen.getByText('Live Performance')).toBeInTheDocument()
    expect(screen.getByText('Operations Overview')).toBeInTheDocument()
    expect(screen.queryByText('Recent Events')).not.toBeInTheDocument()
    expect(screen.getByText('API Connected')).toBeInTheDocument()
    expect(screen.getAllByText('RUNNING').length).toBeGreaterThan(0)
    expect(container.querySelector('[data-breathing]')).toHaveAttribute('data-breathing', 'true')
    expect(screen.getAllByText('21,499,990').length).toBeGreaterThan(0)
    expect(screen.queryByText('Stale data')).not.toBeInTheDocument()
    expect(container.querySelectorAll('[data-event-marker]')).toHaveLength(0)

    await act(async () => {
      await vi.advanceTimersByTimeAsync(POLL_INTERVAL_MS)
    })
    expect(screen.getByText('Stale data')).toBeInTheDocument()
    expect(screen.getByText('API Disconnected')).toBeInTheDocument()
    expect(container.querySelector('[data-breathing]')).toHaveAttribute('data-breathing', 'false')
    expect(screen.getAllByText('21,499,990').length).toBeGreaterThan(0)
    expect(screen.queryByText('Key Metrics')).toBeInTheDocument()

    await act(async () => {
      await vi.advanceTimersByTimeAsync(POLL_INTERVAL_MS)
    })
    expect(screen.queryByText('Stale data')).not.toBeInTheDocument()
    expect(screen.getByText('API Connected')).toBeInTheDocument()
    expect(container.querySelector('[data-breathing]')).toHaveAttribute('data-breathing', 'true')
    expect(screen.getAllByText('17:40:03 UTC').length).toBeGreaterThan(0)
    expect(
      container.querySelector(
        '[data-event-marker][data-event-kind="commit_watermark_advanced"]',
      ),
    ).not.toBeNull()
  })

  it('uses only /api/v1/status GET requests, exposes only read-only range controls, and does not leak secrets or raw errors', async () => {
    const status = makeStatus({ runtime: { error: 'RAW_ERROR_SENTINEL' } })
    const payload = {
      ...status,
      rpc_url: 'https://RPC_URL_SENTINEL',
      api_key: 'API_KEY_SENTINEL',
      credentials: { password: 'PASSWORD_SENTINEL' },
      pipeline: { ...status.pipeline, raw_yaml: 'RAW_YAML_SENTINEL' },
    }
    const fetchMock = vi.fn(async () => jsonResponse(payload))
    vi.stubGlobal('fetch', fetchMock)

    render(<Dashboard />)
    await flushPromises()

    expect(screen.getByText('Runtime Heartbeat')).toBeInTheDocument()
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

    // Only read-only chart range buttons exist; no pipeline mutation controls.
    const buttonLabels = screen.getAllByRole('button').map((button) => button.textContent)
    expect(buttonLabels).toEqual(['5 MIN', '15 MIN', '1 HOUR'])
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

  it('shows capability message instead of fake micro-batch metrics for non-micro-batch sinks', async () => {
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
    expect(
      screen.getByTitle(/Micro-batch metrics unavailable for this sink/),
    ).toBeInTheDocument()
    expect(screen.queryByText('Per-Entity Buffers')).not.toBeInTheDocument()
    expect(screen.queryByText(/Buffered .* rows/)).not.toBeInTheDocument()
    expect(screen.queryByText('Successful Flushes')).toBeInTheDocument()
    expect(screen.getAllByText('—').length).toBeGreaterThanOrEqual(4)
  })
})
