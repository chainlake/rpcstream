import { describe, expect, it } from 'vitest'
import {
  CHART_MAX_GAP_MS,
  MAX_HISTORY_SAMPLES,
  PROGRESS_STALE_WARNING_MS,
  appendSample,
  buildChartSeries,
  classifyHeartbeat,
  createHistorySample,
  latestProgressTimestamp,
  parseTimestampMs,
  splitLineSegments,
  type HistorySample,
} from './history'
import { makeStatus } from '../test/fixtures'

function ts(iso: string): number {
  return Date.parse(iso)
}

describe('history timestamp helpers', () => {
  it('parses valid ISO timestamps and returns null for invalid values', () => {
    expect(parseTimestampMs('2026-12-18T17:40:00.000Z')).toBe(Date.parse('2026-12-18T17:40:00.000Z'))
    expect(parseTimestampMs('not-a-date')).toBeNull()
    expect(parseTimestampMs(null)).toBeNull()
    expect(parseTimestampMs(undefined)).toBeNull()
  })

  it('uses the newest real progress timestamp without substituting poll time', () => {
    const status = makeStatus({
      progress: { last_watermark_advance_at: '2026-12-18T17:39:58.000Z' },
      performance: { last_successful_processing_at: '2026-12-18T17:39:59.500Z' },
    })
    expect(latestProgressTimestamp(status)).toEqual({
      timestamp: '2026-12-18T17:39:59.500Z',
      timestampMs: ts('2026-12-18T17:39:59.500Z'),
    })

    const none = makeStatus({
      progress: { last_watermark_advance_at: null },
      performance: { last_successful_processing_at: null },
    })
    expect(latestProgressTimestamp(none)).toBeNull()
  })
})

describe('heartbeat classification', () => {
  const sampleTime = ts('2026-12-18T17:40:00.000Z')

  it('classifies running active fresh progress as healthy', () => {
    const status = makeStatus({
      performance: { last_successful_processing_at: '2026-12-18T17:39:59.000Z' },
    })
    expect(classifyHeartbeat(status, sampleTime)).toBe('healthy')
  })

  it('does not treat a running process without fresh progress as healthy', () => {
    const runningNoProgress = makeStatus({
      runtime: { state: 'running', runner_active: true },
      progress: { last_watermark_advance_at: null },
      performance: { last_successful_processing_at: null },
    })
    expect(classifyHeartbeat(runningNoProgress, sampleTime)).toBe('unknown')

    const inactive = makeStatus({ runtime: { state: 'running', runner_active: false } })
    expect(classifyHeartbeat(inactive, sampleTime)).toBe('unknown')

    const stopped = makeStatus({ runtime: { state: 'stopped', runner_active: false } })
    expect(classifyHeartbeat(stopped, sampleTime)).toBe('unknown')
  })

  it('marks runtime error as error even if progress timestamp is present', () => {
    const error = makeStatus({ runtime: { state: 'error', error: 'boom' } })
    expect(classifyHeartbeat(error, sampleTime)).toBe('error')
    const errorField = makeStatus({ runtime: { state: 'running', error: 'boom' } })
    expect(classifyHeartbeat(errorField, sampleTime)).toBe('error')
  })

  it('becomes warning only after the conservative staleness threshold', () => {
    const status = makeStatus({
      progress: { last_watermark_advance_at: null },
      performance: { last_successful_processing_at: '2026-12-18T17:39:00.000Z' },
    })
    const threshold = PROGRESS_STALE_WARNING_MS
    expect(classifyHeartbeat(status, ts('2026-12-18T17:39:00.000Z') + threshold)).toBe('healthy')
    expect(classifyHeartbeat(status, ts('2026-12-18T17:39:00.000Z') + threshold + 1)).toBe(
      'warning',
    )
  })
})

describe('history sampling and bounds', () => {
  it('creates samples from successful response timestamps and preserves null metrics', () => {
    const status = makeStatus({
      timestamp: '2026-12-18T17:40:00.000Z',
      performance: { blocks_per_second: null, rows_per_second: 12.5 },
      progress: { lag_blocks: null },
    })
    const sample = createHistorySample(status)
    expect(sample).toEqual({
      timestampMs: ts('2026-12-18T17:40:00.000Z'),
      timestamp: '2026-12-18T17:40:00.000Z',
      blocksPerSecond: null,
      rowsPerSecond: 12.5,
      lagBlocks: null,
      heartbeatStatus: 'healthy',
      commitWatermark: 21499990,
      rpcLimit: 12,
      rpcInflight: 3,
      bufferedRows: 4800,
      successfulFlushes: 4,
    })
    expect(createHistorySample(makeStatus({ timestamp: 'invalid' }))).toBeNull()
  })

  it('appends samples in time order, ignores duplicates and enforces bounds', () => {
    const base = ts('2026-12-18T17:40:00.000Z')
    const make = (offset: number): HistorySample => ({
      timestampMs: base + offset,
      timestamp: new Date(base + offset).toISOString(),
      blocksPerSecond: 1,
      rowsPerSecond: 2,
      lagBlocks: 3,
      heartbeatStatus: 'healthy',
    })
    let samples: HistorySample[] = []
    samples = appendSample(samples, make(0), 3)
    samples = appendSample(samples, make(0), 3)
    expect(samples).toHaveLength(1)
    samples = appendSample(samples, make(1500), 3)
    samples = appendSample(samples, make(3000), 3)
    samples = appendSample(samples, make(4500), 3)
    expect(samples).toHaveLength(3)
    expect(samples.map((s) => s.timestampMs)).toEqual([base + 1500, base + 3000, base + 4500])
    expect(MAX_HISTORY_SAMPLES).toBeGreaterThanOrEqual(2400)
  })
})

describe('chart series and missing data handling', () => {
  const base = ts('2026-12-18T17:40:00.000Z')
  const sampleAt = (offset: number, value: number | null): HistorySample => ({
    timestampMs: base + offset,
    timestamp: new Date(base + offset).toISOString(),
    blocksPerSecond: value,
    rowsPerSecond: null,
    lagBlocks: null,
    heartbeatStatus: 'healthy',
  })

  it('filters samples by the selected time range', () => {
    const samples = [
      sampleAt(0, 1),
      sampleAt(10 * 60 * 1000, 2),
      sampleAt(20 * 60 * 1000, 3),
    ]
    const range5m = buildChartSeries(samples, 5 * 60 * 1000, (s) => s.blocksPerSecond)
    expect(range5m.points.map((p) => p.value)).toEqual([3])
    const range15m = buildChartSeries(samples, 15 * 60 * 1000, (s) => s.blocksPerSecond)
    expect(range15m.points.map((p) => p.value)).toEqual([2, 3])
    const empty = buildChartSeries([], 5 * 60 * 1000, (s) => s.blocksPerSecond)
    expect(empty).toEqual({ endMs: null, startMs: null, points: [] })
  })

  it('keeps null values as null and never interpolates across nulls or long gaps', () => {
    const samples = [
      sampleAt(0, 1),
      sampleAt(1500, null),
      sampleAt(3000, 2),
      sampleAt(3000 + CHART_MAX_GAP_MS + 5000, 3),
      sampleAt(3000 + CHART_MAX_GAP_MS + 6500, 4),
    ]
    const series = buildChartSeries(samples, 5 * 60 * 1000, (s) => s.blocksPerSecond)
    expect(series.points.map((p) => p.value)).toEqual([1, null, 2, 3, 4])
    const segments = splitLineSegments(series.points)
    expect(segments.map((seg) => seg.map((p) => p.value))).toEqual([[1], [2], [3, 4]])
  })
})
