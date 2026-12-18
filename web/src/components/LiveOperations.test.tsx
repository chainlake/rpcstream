import { fireEvent, render, screen, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import type { HistorySample } from '../lib/history'
import type { RuntimeEvent } from '../lib/runtimeEvents'
import { CHART_HEIGHT, CHART_MAX_POINTS, findNearestPlottedPoint } from '../lib/charts'
import { formatRate, formatTimestampUtc } from '../lib/format'
import { makeStatus, nonMicroBatchSink } from '../test/fixtures'
import { Header } from './layout/Header'
import { RuntimeHeartbeat } from './runtime/RuntimeHeartbeat'
import { KeyMetrics } from './metrics/KeyMetrics'
import { MetricChart } from './charts/MetricChart'
import { LivePerformance } from './charts/LivePerformance'
import { OperationsOverview } from './operations/OperationsOverview'
import { DetailsSection } from './details/DetailsSection'

const baseMs = Date.parse('2026-12-18T17:40:00.000Z')

function sampleAt(offsetMs: number, overrides: Partial<HistorySample> = {}): HistorySample {
  return {
    timestampMs: baseMs + offsetMs,
    timestamp: new Date(baseMs + offsetMs).toISOString(),
    blocksPerSecond: 1,
    rowsPerSecond: 10,
    lagBlocks: 5,
    heartbeatStatus: 'healthy',
    ...overrides,
  }
}

function watermarkEvent(overrides: Partial<RuntimeEvent> = {}): RuntimeEvent {
  const timestampMs = Date.parse('2026-12-18T17:39:58.000Z')
  return {
    id: 'watermark-1',
    kind: 'commit_watermark_advanced',
    timestampMs,
    timestamp: new Date(timestampMs).toISOString(),
    observedAtMs: baseMs,
    observedAt: new Date(baseMs).toISOString(),
    previousWatermark: 12345678,
    newWatermark: 12345679,
    watermarkDelta: 1,
    elapsedSincePreviousMs: 12100,
    ...overrides,
  }
}

describe('Header runtime status and breathing indicator', () => {
  it('breathes only for connected, fresh, running and active ingestion progress', () => {
    const { container } = render(
      <Header status={makeStatus()} connection="connected" stale={false} pollIntervalMs={1500} />,
    )
    const dot = container.querySelector('[data-breathing]')
    expect(dot).toHaveAttribute('data-breathing', 'true')
    expect(dot).toHaveClass('heartbeat-dot')
    expect(screen.getByText('RUNNING')).toBeInTheDocument()
    expect(screen.getByText('API Connected')).toBeInTheDocument()
    expect(screen.getByText('Ethereum Mainnet')).toBeInTheDocument()
    expect(screen.getByText('Auto-refresh: On')).toBeInTheDocument()
  })

  it('stops breathing and warns when progress is stale despite HTTP connectivity', () => {
    const staleProgress = makeStatus({
      timestamp: '2026-12-18T17:41:40.000Z',
      progress: { last_watermark_advance_at: '2026-12-18T17:39:58.000Z' },
      performance: { last_successful_processing_at: '2026-12-18T17:39:59.000Z' },
    })
    const { container } = render(
      <Header status={staleProgress} connection="connected" stale={false} pollIntervalMs={1500} />,
    )
    const dot = container.querySelector('[data-breathing]')
    expect(dot).toHaveAttribute('data-breathing', 'false')
    expect(dot).not.toHaveClass('heartbeat-dot')
    expect(screen.getByText('STALLED')).toBeInTheDocument()
    expect(container.querySelector('[data-runtime-health]')).toHaveAttribute(
      'data-runtime-health',
      'warning',
    )
  })

  it('does not breathe when runner is inactive', () => {
    const status = makeStatus({ runtime: { state: 'running', runner_active: false } })
    const { container } = render(
      <Header status={status} connection="connected" stale={false} pollIntervalMs={1500} />,
    )
    expect(container.querySelector('[data-breathing]')).toHaveAttribute('data-breathing', 'false')
  })

  it('uses static indicators for error and stopped states', () => {
    const { container, rerender } = render(
      <Header
        status={makeStatus({ runtime: { state: 'error', error: 'boom' } })}
        connection="connected"
        stale={false}
        pollIntervalMs={1500}
      />,
    )
    expect(screen.getByText('ERROR')).toBeInTheDocument()
    expect(screen.getByText('Runtime error')).toBeInTheDocument()
    expect(screen.queryByText('boom')).not.toBeInTheDocument()
    expect(container.querySelector('[data-breathing]')).toHaveAttribute('data-breathing', 'false')

    rerender(
      <Header
        status={makeStatus({ runtime: { state: 'stopped', runner_active: false } })}
        connection="connected"
        stale={false}
        pollIntervalMs={1500}
      />,
    )
    expect(screen.getByText('STOPPED')).toBeInTheDocument()
    expect(container.querySelector('[data-breathing]')).toHaveAttribute('data-breathing', 'false')
  })

  it('stops healthy animation when API disconnects and marks data stale', () => {
    const { container } = render(
      <Header status={makeStatus()} connection="disconnected" stale pollIntervalMs={1500} />,
    )
    expect(container.querySelector('[data-breathing]')).toHaveAttribute('data-breathing', 'false')
    expect(screen.getByText('API Disconnected')).toBeInTheDocument()
    expect(screen.getByText('STALE')).toBeInTheDocument()
  })

  it('shows unknown runtime and connecting API when no status exists', () => {
    const { container } = render(
      <Header status={null} connection="connecting" stale={false} pollIntervalMs={1500} />,
    )
    expect(screen.getByText('UNKNOWN')).toBeInTheDocument()
    expect(screen.getByText('API Connecting')).toBeInTheDocument()
    expect(container.querySelector('[data-breathing]')).toHaveAttribute('data-breathing', 'false')
  })
})

describe('RuntimeHeartbeat event timeline', () => {
  it('renders chronological event markers with legend, tooltips, and summary row', () => {
    const status = makeStatus({
      timestamp: '2026-12-18T17:40:00.000Z',
      progress: {
        last_watermark_advance_at: '2026-12-18T17:39:58.000Z',
      },
      sink: {
        flush: {
          ...makeStatus().sink.flush!,
          last_successful_flush_at: '2026-12-18T17:39:22.000Z',
        },
      },
    })
    const events: RuntimeEvent[] = [
      watermarkEvent({
        id: 'old-event',
        timestampMs: Date.parse('2026-12-18T17:20:00.000Z'),
      }),
      watermarkEvent({ id: 'watermark-1' }),
      {
        id: 'flush-ok-1',
        kind: 'parquet_flush_succeeded',
        timestampMs: Date.parse('2026-12-18T17:39:20.000Z'),
        timestamp: '2026-12-18T17:39:20.000Z',
        observedAtMs: baseMs,
        observedAt: '2026-12-18T17:40:00.000Z',
        batches: 1,
        rowsFlushed: 48720,
        filesCreated: 1,
        durationMs: 2300,
        aggregated: false,
      },
      {
        id: 'flush-fail-1',
        kind: 'parquet_flush_failed',
        timestampMs: Date.parse('2026-12-18T17:39:10.000Z'),
        timestamp: '2026-12-18T17:39:10.000Z',
        observedAtMs: baseMs,
        observedAt: '2026-12-18T17:40:00.000Z',
        batches: 1,
        errorMessage: 'sanitized disk full error',
        aggregated: false,
      },
    ]
    const { container } = render(<RuntimeHeartbeat events={events} status={status} />)

    // Legend
    expect(screen.getByText('Commit watermark advanced')).toBeInTheDocument()
    expect(screen.getByText('Parquet flush succeeded')).toBeInTheDocument()
    expect(screen.getByText('Flush failed')).toBeInTheDocument()
    expect(screen.getByText('No event')).toBeInTheDocument()

    // Default range is Last 10 minutes; old event is outside the window.
    const range = screen.getByLabelText('Heartbeat time range')
    expect(range).toHaveValue('10m')
    const markers = Array.from(container.querySelectorAll('[data-event-marker]'))
    expect(markers).toHaveLength(3)
    expect(markers.map((m) => m.getAttribute('data-event-kind'))).toEqual([
      'parquet_flush_failed',
      'parquet_flush_succeeded',
      'commit_watermark_advanced',
    ])
    const lefts = markers.map((m) => parseFloat((m as HTMLElement).style.left))
    expect(lefts[0]).toBeLessThan(lefts[1]!)
    expect(lefts[1]).toBeLessThan(lefts[2]!)

    // Compact vertical bar dimensions and subtle glow on the latest marker.
    const bars = markers.map((m) => m.querySelector('span')!)
    for (const bar of bars) {
      expect(bar).toHaveClass('w-[5px]')
      expect(bar).toHaveClass('h-[28px]')
      expect(bar).toHaveClass('rounded-[2.5px]')
    }
    expect(bars[2]!.style.boxShadow).toContain('rgb')
    expect(bars[0]!.style.boxShadow).toBe('')

    // Hover tooltip for watermark event.
    fireEvent.mouseEnter(markers[2]!)
    let tooltip = screen.getByRole('tooltip')
    expect(within(tooltip).getByText('17:39:58 UTC')).toBeInTheDocument()
    expect(within(tooltip).getByText('Commit watermark advanced')).toBeInTheDocument()
    expect(within(tooltip).getByText('Block: 12,345,678 → 12,345,679')).toBeInTheDocument()
    expect(within(tooltip).getByText('Elapsed: 12.1s')).toBeInTheDocument()
    fireEvent.mouseLeave(markers[2]!)
    expect(screen.queryByRole('tooltip')).not.toBeInTheDocument()

    // Click pins tooltip; hover blue flush event shows flush details.
    fireEvent.click(markers[2]!)
    expect(screen.getByRole('tooltip')).toBeInTheDocument()
    fireEvent.mouseLeave(markers[2]!)
    expect(screen.getByRole('tooltip')).toBeInTheDocument()
    fireEvent.mouseEnter(markers[1]!)
    tooltip = screen.getByRole('tooltip')
    expect(within(tooltip).getByText('Parquet flush succeeded')).toBeInTheDocument()
    expect(within(tooltip).getByText('Rows: 48,720')).toBeInTheDocument()
    expect(within(tooltip).getByText('Files: 1')).toBeInTheDocument()
    expect(within(tooltip).getByText(/Duration: 2.3 s/)).toBeInTheDocument()
    fireEvent.mouseEnter(markers[0]!)
    tooltip = screen.getByRole('tooltip')
    expect(within(tooltip).getByText('Parquet flush failed')).toBeInTheDocument()
    expect(within(tooltip).getByText('Failed batches: 1')).toBeInTheDocument()
    expect(within(tooltip).getByText(/sanitized disk full error/)).toBeInTheDocument()

    // Summary row uses actual backend state.
    expect(within(screen.getByText('Runtime').closest('[data-summary-item]')!).getByText('RUNNING')).toBeInTheDocument()
    const wmItem = container.querySelector('[data-summary-item="Last watermark advance"]')!
    expect(within(wmItem as HTMLElement).getByText('2s ago')).toBeInTheDocument()
    const flushItem = container.querySelector('[data-summary-item="Last Parquet flush"]')!
    expect(within(flushItem as HTMLElement).getByText('38s ago')).toBeInTheDocument()
    const flushStatusItem = container.querySelector('[data-summary-item="Flush status"]')!
    expect(within(flushStatusItem as HTMLElement).getByText('Healthy')).toBeInTheDocument()

    // 30-minute range includes the older event.
    fireEvent.change(range, { target: { value: '30m' } })
    expect(container.querySelectorAll('[data-event-marker]')).toHaveLength(4)
  })

  it('keeps empty timeline periods neutral and renders summary even with no events', () => {
    const status = makeStatus()
    const { container } = render(<RuntimeHeartbeat events={[]} status={status} />)
    expect(container.querySelectorAll('[data-event-marker]')).toHaveLength(0)
    expect(screen.getByText('No event')).toBeInTheDocument()
    expect(container.querySelector('[data-summary-item="Runtime"]')).toBeInTheDocument()
  })

  it('shows stalled runtime warning in summary when progress is stale', () => {
    const status = makeStatus({
      timestamp: '2026-12-18T17:41:40.000Z',
      progress: { last_watermark_advance_at: '2026-12-18T17:39:58.000Z' },
      performance: { last_successful_processing_at: '2026-12-18T17:39:59.000Z' },
    })
    const { container } = render(<RuntimeHeartbeat events={[]} status={status} />)
    const runtime = container.querySelector('[data-summary-item="Runtime"]')!
    expect(within(runtime as HTMLElement).getByText('STALLED')).toBeInTheDocument()
    const wm = container.querySelector('[data-summary-item="Last watermark advance"]')!
    expect(within(wm as HTMLElement).getByText(/m ago/)).toBeInTheDocument()
  })

  it('shows failed and unknown flush status honestly', () => {
    const failed = makeStatus({ sink: { state: 'flush_failed' } })
    const { rerender } = render(<RuntimeHeartbeat events={[]} status={failed} />)
    expect(
      within(
        document.querySelector('[data-summary-item="Flush status"]') as HTMLElement,
      ).getByText('Failed'),
    ).toBeInTheDocument()

    const unknown = makeStatus({
      sink: {
        supported: false,
        capability: 'none',
        state: null,
        buffer: null,
        policy: null,
        flush: null,
      },
    })
    rerender(<RuntimeHeartbeat events={[]} status={unknown} />)
    expect(
      within(
        document.querySelector('[data-summary-item="Flush status"]') as HTMLElement,
      ).getByText('Unknown'),
    ).toBeInTheDocument()
  })
})

describe('KeyMetrics', () => {
  it('shows compact tiles with real values, sparklines and 60s tooltips', () => {
    const samples = [
      sampleAt(-3000, { blocksPerSecond: 1, rowsPerSecond: 60, lagBlocks: 8 }),
      sampleAt(-1500, { blocksPerSecond: 1.5, rowsPerSecond: 68, lagBlocks: 9 }),
      sampleAt(0, { blocksPerSecond: 1.8, rowsPerSecond: 72, lagBlocks: 10 }),
    ]
    const { container } = render(<KeyMetrics status={makeStatus()} samples={samples} />)
    expect(screen.getByText('Blocks / s')).toBeInTheDocument()
    expect(screen.getByText('Rows / s')).toBeInTheDocument()
    expect(screen.getByText('1.8')).toBeInTheDocument()
    expect(screen.getByText('72')).toBeInTheDocument()
    expect(screen.getByText('10')).toBeInTheDocument()
    expect(screen.getByText('21,499,990')).toBeInTheDocument()
    expect(screen.getAllByText('4,800').length).toBeGreaterThan(0)
    expect(container.querySelectorAll('[title*="Rolling 60-second window"]').length).toBe(2)
    expect(container.querySelectorAll('[data-sparkline="true"]').length).toBe(3)
    expect(document.body.textContent ?? '').not.toContain('%')
  })

  it('renders unavailable values as dashes without fake zeroes or sublabel clutter', () => {
    const status = makeStatus({
      performance: { blocks_per_second: null, rows_per_second: null },
      progress: { lag_blocks: null, commit_watermark: null },
      sink: nonMicroBatchSink,
    })
    const { container } = render(<KeyMetrics status={status} />)
    expect(screen.queryByText('0 blocks/s')).not.toBeInTheDocument()
    expect(screen.queryByText('0 rows/s')).not.toBeInTheDocument()
    expect(screen.getAllByText('—').length).toBeGreaterThanOrEqual(4)
    expect(container.querySelectorAll('[data-sparkline="true"]')).toHaveLength(0)
  })
})

describe('MetricChart', () => {
  const formatValue = (value: number | null) =>
    value === null ? '—' : `${formatRate(value)} blocks/s`

  it('draws real samples and shows latest value with tooltip inspection', () => {
    const samples = [
      sampleAt(0, { blocksPerSecond: 1 }),
      sampleAt(1500, { blocksPerSecond: 2 }),
      sampleAt(3000, { blocksPerSecond: 3 }),
    ]
    const { container } = render(
      <MetricChart
        title="Blocks / s"
        samples={samples}
        rangeMs={5 * 60 * 1000}
        accessor={(sample) => sample.blocksPerSecond}
        latestValue={3}
        formatValue={formatValue}
        formatAxis={formatRate}
        color="#22c55e"
      />,
    )
    expect(screen.getByText('3 blocks/s')).toBeInTheDocument()
    expect(container.querySelector('polyline')).not.toBeNull()
    expect(container.querySelector('polygon')).not.toBeNull()
    const svg = container.querySelector('svg')!
    Object.defineProperty(svg, 'getBoundingClientRect', {
      value: () => ({
        left: 0,
        top: 0,
        width: 600,
        height: CHART_HEIGHT,
        right: 600,
        bottom: CHART_HEIGHT,
        toJSON: () => ({}),
      }),
    })
    fireEvent.mouseMove(svg, { clientX: 594 })
    const tooltip = screen.getByRole('status')
    expect(within(tooltip).getByText(formatTimestampUtc(new Date(samples[2]!.timestampMs)))).toBeInTheDocument()
    expect(within(tooltip).getByText('3 blocks/s')).toBeInTheDocument()
    fireEvent.mouseLeave(svg)
    expect(screen.queryByRole('status')).not.toBeInTheDocument()
  })

  it('does not connect across null values and shows empty state when all samples are null', () => {
    const nullSamples = [sampleAt(0, { blocksPerSecond: null }), sampleAt(1500, { blocksPerSecond: null })]
    const { container, rerender } = render(
      <MetricChart
        title="Blocks / s"
        samples={nullSamples}
        rangeMs={5 * 60 * 1000}
        accessor={(sample) => sample.blocksPerSecond}
        latestValue={null}
        formatValue={formatValue}
        formatAxis={formatRate}
        color="#22c55e"
      />,
    )
    expect(screen.getByText(/No numeric samples in the selected range/)).toBeInTheDocument()
    expect(container.querySelector('svg')).toBeNull()

    rerender(
      <MetricChart
        title="Blocks / s"
        samples={[]}
        rangeMs={5 * 60 * 1000}
        accessor={(sample) => sample.blocksPerSecond}
        latestValue={null}
        formatValue={formatValue}
        formatAxis={formatRate}
        color="#22c55e"
      />,
    )
    expect(screen.getByText(/Waiting for browser-session samples/)).toBeInTheDocument()
  })

  it('keeps tooltip timestamps and values accurate after downsampling', () => {
    const base = Date.parse('2026-12-18T16:40:00.000Z')
    const samples: HistorySample[] = Array.from({ length: 900 }, (_, i) => ({
      timestampMs: base + i * 4000,
      timestamp: new Date(base + i * 4000).toISOString(),
      blocksPerSecond: i,
      rowsPerSecond: 0,
      lagBlocks: 0,
      heartbeatStatus: 'healthy',
    }))
    const { container } = render(
      <MetricChart
        title="Blocks / s"
        samples={samples}
        rangeMs={60 * 60 * 1000}
        accessor={(sample) => sample.blocksPerSecond}
        latestValue={899}
        formatValue={formatValue}
        formatAxis={formatRate}
        color="#22c55e"
      />,
    )
    expect(
      Number(container.querySelector('[data-point-count]')?.getAttribute('data-point-count')),
    ).toBeLessThanOrEqual(CHART_MAX_POINTS)
    const svg = container.querySelector('svg')!
    Object.defineProperty(svg, 'getBoundingClientRect', {
      value: () => ({
        left: 0,
        top: 0,
        width: 600,
        height: CHART_HEIGHT,
        right: 600,
        bottom: CHART_HEIGHT,
        toJSON: () => ({}),
      }),
    })
    fireEvent.mouseMove(svg, { clientX: 594 })
    const tooltip = screen.getByRole('status')
    const last = samples[samples.length - 1]!
    expect(within(tooltip).getByText(formatTimestampUtc(new Date(last.timestampMs)))).toBeInTheDocument()
    expect(within(tooltip).getByText('899 blocks/s')).toBeInTheDocument()
  })

  it('finds nearest plotted points', () => {
    const points = [
      { timestampMs: 1, value: 1, x: 10, y: 20 },
      { timestampMs: 2, value: 2, x: 50, y: 10 },
    ]
    expect(findNearestPlottedPoint(points, 45)?.timestampMs).toBe(2)
    expect(findNearestPlottedPoint(points, 5)?.timestampMs).toBe(1)
    expect(findNearestPlottedPoint([], 5)).toBeNull()
  })
})

describe('LivePerformance', () => {
  it('keeps stable compact geometry and filters ranges with real samples', () => {
    const samples = [
      sampleAt(-10 * 60 * 1000, { blocksPerSecond: 1, rowsPerSecond: 10, lagBlocks: 5 }),
      sampleAt(-2000, { blocksPerSecond: 2, rowsPerSecond: 20, lagBlocks: 4 }),
      sampleAt(0, { blocksPerSecond: 3, rowsPerSecond: 30, lagBlocks: 3 }),
    ]
    const { container } = render(<LivePerformance status={makeStatus()} samples={samples} />)
    expect(screen.getByText('Blocks / s')).toBeInTheDocument()
    expect(screen.getByText('Rows / s')).toBeInTheDocument()
    expect(screen.getByText('Blockchain Lag')).toBeInTheDocument()
    expect(screen.queryByText(/Chart history is browser-session only/)).not.toBeInTheDocument()
    expect(screen.getByText('UTC')).toBeInTheDocument()

    const chartPanels = Array.from(container.querySelectorAll('[data-point-count]'))
    expect(chartPanels).toHaveLength(3)
    expect(chartPanels.map((el) => el.getAttribute('data-point-count'))).toEqual(['3', '3', '3'])
    expect(chartPanels.map((el) => el.getAttribute('data-chart-height'))).toEqual([
      String(CHART_HEIGHT),
      String(CHART_HEIGHT),
      String(CHART_HEIGHT),
    ])
    const svgHeights = () =>
      Array.from(container.querySelectorAll('svg[role="img"]')).map((el) =>
        el.getAttribute('height'),
      )
    expect(svgHeights()).toEqual([String(CHART_HEIGHT), String(CHART_HEIGHT), String(CHART_HEIGHT)])

    fireEvent.click(screen.getByRole('button', { name: '5 MIN' }))
    expect(screen.getByRole('button', { name: '5 MIN' })).toHaveAttribute('aria-pressed', 'true')
    expect(
      Array.from(container.querySelectorAll('[data-point-count]')).map((el) =>
        el.getAttribute('data-point-count'),
      ),
    ).toEqual(['2', '2', '2'])
    expect(svgHeights()).toEqual([String(CHART_HEIGHT), String(CHART_HEIGHT), String(CHART_HEIGHT)])

    fireEvent.click(screen.getByRole('button', { name: '1 HOUR' }))
    expect(screen.getByRole('button', { name: '1 HOUR' })).toHaveAttribute('aria-pressed', 'true')
    expect(svgHeights()).toEqual([String(CHART_HEIGHT), String(CHART_HEIGHT), String(CHART_HEIGHT)])
  })

  it('keeps 1 HOUR geometry stable while downsampling large histories', () => {
    const base = Date.parse('2026-12-18T16:40:00.000Z')
    const samples: HistorySample[] = Array.from({ length: 900 }, (_, i) => ({
      timestampMs: base + i * 4000,
      timestamp: new Date(base + i * 4000).toISOString(),
      blocksPerSecond: 1 + (i % 7) * 0.1,
      rowsPerSecond: 50 + (i % 11) * 5,
      lagBlocks: i % 20,
      heartbeatStatus: 'healthy',
    }))
    const { container } = render(<LivePerformance status={makeStatus()} samples={samples} />)
    fireEvent.click(screen.getByRole('button', { name: '1 HOUR' }))
    const chartPanels = Array.from(container.querySelectorAll('[data-point-count]'))
    for (const panel of chartPanels) {
      const count = Number(panel.getAttribute('data-point-count'))
      expect(count).toBeGreaterThan(0)
      expect(count).toBeLessThanOrEqual(CHART_MAX_POINTS)
      expect(panel.getAttribute('data-chart-height')).toBe(String(CHART_HEIGHT))
    }
    expect(
      Array.from(container.querySelectorAll('svg[role="img"]')).map((el) =>
        el.getAttribute('height'),
      ),
    ).toEqual([String(CHART_HEIGHT), String(CHART_HEIGHT), String(CHART_HEIGHT)])
  })
})

describe('OperationsOverview and DetailsSection', () => {
  it('renders compact operational status rows from real backend fields', () => {
    const status = makeStatus()
    render(<OperationsOverview status={status} samples={[sampleAt(0)]} />)
    expect(screen.getByText('RPC Health')).toBeInTheDocument()
    expect(screen.getByText('Storage Activity')).toBeInTheDocument()
    expect(screen.getByText('Checkpoint Progress')).toBeInTheDocument()
    expect(screen.getByText('Healthy')).toBeInTheDocument()
    expect(screen.getByText('Normal')).toBeInTheDocument()
    expect(screen.getByText('Up to date')).toBeInTheDocument()
    expect(screen.getByTitle(/Limit 12/)).toBeInTheDocument()
    expect(screen.getByTitle(/Buffered 4,800 rows/)).toBeInTheDocument()
    expect(screen.getByTitle(/Lag 10/)).toBeInTheDocument()
  })

  it('reports unknown and warning states without fake metrics', () => {
    const nullRPC = makeStatus({
      rpc: { current_limit: null, inflight: null, breaker_state: null, tripped: null },
      sink: nonMicroBatchSink,
    })
    const { rerender } = render(<OperationsOverview status={nullRPC} />)
    expect(screen.getAllByText('Unknown').length).toBeGreaterThanOrEqual(2)
    expect(screen.getByTitle(/capability none/i)).toBeInTheDocument()
    expect(screen.queryByText(/Buffered .* rows/)).not.toBeInTheDocument()

    const delayed = makeStatus({
      timestamp: '2026-12-18T17:41:40.000Z',
      progress: { last_watermark_advance_at: '2026-12-18T17:39:58.000Z' },
      performance: { last_successful_processing_at: '2026-12-18T17:39:59.000Z' },
    })
    rerender(<OperationsOverview status={delayed} />)
    expect(screen.getByText('Delayed')).toBeInTheDocument()
  })

  it('keeps detailed metrics inside the single collapsible Details & Configuration section', () => {
    render(<DetailsSection status={makeStatus()} />)
    expect(screen.getByText('Details & Configuration')).toBeInTheDocument()
    expect(screen.getByText('Runtime & Performance Details')).toBeInTheDocument()
    expect(screen.getByText('Operations Details')).toBeInTheDocument()
    expect(screen.getByText('Pipeline Configuration')).toBeInTheDocument()
    expect(screen.getByText('Per-Entity Buffers')).toBeInTheDocument()
    expect(screen.getByText('Storage Flush Policy')).toBeInTheDocument()
    expect(screen.getByText('RPC Current Limit')).toBeInTheDocument()
    expect(screen.getByText('Successful Flush Batches')).toBeInTheDocument()
    expect(screen.getByText('Last Flush Cursor Range')).toBeInTheDocument()
    expect(screen.getByText('ethereum-mainnet-realtime')).toBeInTheDocument()
    expect(screen.getAllByText('log').length).toBeGreaterThan(0)
  })

  it('omits micro-batch details for unsupported sinks', () => {
    const status = makeStatus({ sink: nonMicroBatchSink })
    render(<DetailsSection status={status} />)
    expect(screen.getByText('Operations Details')).toBeInTheDocument()
    expect(screen.queryByText('Per-Entity Buffers')).not.toBeInTheDocument()
    expect(screen.queryByText('Storage Flush Policy')).not.toBeInTheDocument()
  })
})
