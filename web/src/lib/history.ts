import type { StatusResponse } from '../api/types'

export const MAX_HISTORY_SAMPLES = 2500
export const MAX_EVENTS = 100
export const HEARTBEAT_WINDOW_MS = 10 * 60 * 1000
/**
 * Conservative generic warning threshold used by the browser-side heartbeat.
 * The Status API does not expose a chain-specific expected block interval, so
 * 90 seconds avoids assuming all pipelines have the same cadence.
 */
export const PROGRESS_STALE_WARNING_MS = 90 * 1000
/** Break chart lines across gaps longer than this instead of interpolating. */
export const CHART_MAX_GAP_MS = 10 * 1000

export const HISTORY_RANGES = [
  { id: '5m', label: '5 MIN', durationMs: 5 * 60 * 1000 },
  { id: '15m', label: '15 MIN', durationMs: 15 * 60 * 1000 },
  { id: '1h', label: '1 HOUR', durationMs: 60 * 60 * 1000 },
] as const

export type HistoryRangeId = (typeof HISTORY_RANGES)[number]['id']

export type HeartbeatStatus = 'healthy' | 'warning' | 'error' | 'unknown'

export interface HistorySample {
  timestampMs: number
  timestamp: string
  blocksPerSecond: number | null
  rowsPerSecond: number | null
  lagBlocks: number | null
  heartbeatStatus: HeartbeatStatus
  // Additional actual status fields used by compact sparklines.
  commitWatermark?: number | null
  rpcLimit?: number | null
  rpcInflight?: number | null
  bufferedRows?: number | null
  successfulFlushes?: number | null
}

export function parseTimestampMs(value: string | null | undefined): number | null {
  if (!value) return null
  const parsed = Date.parse(value)
  if (Number.isNaN(parsed)) return null
  return parsed
}

export interface LatestProgress {
  timestamp: string
  timestampMs: number
}

/**
 * Returns the newest real progress timestamp from the Status API, choosing
 * between last successful cursor processing and last watermark advancement.
 * Returns null when neither metric is available (never substitutes poll time).
 */
export function latestProgressTimestamp(status: StatusResponse): LatestProgress | null {
  const candidates: LatestProgress[] = []
  const processed = parseTimestampMs(status.performance.last_successful_processing_at)
  if (processed !== null && status.performance.last_successful_processing_at) {
    candidates.push({
      timestamp: status.performance.last_successful_processing_at,
      timestampMs: processed,
    })
  }
  const watermark = parseTimestampMs(status.progress.last_watermark_advance_at)
  if (watermark !== null && status.progress.last_watermark_advance_at) {
    candidates.push({
      timestamp: status.progress.last_watermark_advance_at,
      timestampMs: watermark,
    })
  }
  if (candidates.length === 0) return null
  return candidates.reduce((latest, item) => (item.timestampMs > latest.timestampMs ? item : latest))
}

/**
 * Classifies one observed status snapshot for the heartbeat timeline:
 * - error: runtime error / failure
 * - healthy: running + active runner + fresh observed progress
 * - warning: running + active runner + progress older than the warning threshold
 * - unknown: inactive runtime or no progress timestamp available
 */
export function classifyHeartbeat(
  status: StatusResponse,
  sampleTimeMs: number,
  warningThresholdMs: number = PROGRESS_STALE_WARNING_MS,
): HeartbeatStatus {
  if (status.runtime.state === 'error' || status.runtime.error !== null) return 'error'
  if (status.runtime.state !== 'running' || !status.runtime.runner_active) return 'unknown'
  const progress = latestProgressTimestamp(status)
  if (progress === null) return 'unknown'
  const ageMs = sampleTimeMs - progress.timestampMs
  if (ageMs > warningThresholdMs) return 'warning'
  return 'healthy'
}

export function createHistorySample(status: StatusResponse): HistorySample | null {
  const timestampMs = parseTimestampMs(status.timestamp)
  if (timestampMs === null) return null
  return {
    timestampMs,
    timestamp: status.timestamp,
    blocksPerSecond: status.performance.blocks_per_second,
    rowsPerSecond: status.performance.rows_per_second,
    lagBlocks: status.progress.lag_blocks,
    heartbeatStatus: classifyHeartbeat(status, timestampMs),
    commitWatermark: status.progress.commit_watermark,
    rpcLimit: status.rpc.current_limit,
    rpcInflight: status.rpc.inflight,
    bufferedRows: status.sink.buffer?.total_buffered_rows ?? null,
    successfulFlushes: status.sink.flush?.successful_flush_batches ?? null,
  }
}

export function appendSample(
  samples: HistorySample[],
  sample: HistorySample,
  maxSamples: number = MAX_HISTORY_SAMPLES,
): HistorySample[] {
  const last = samples[samples.length - 1]
  if (last && sample.timestampMs <= last.timestampMs) return samples
  const next = [...samples, sample]
  if (next.length <= maxSamples) return next
  return next.slice(next.length - maxSamples)
}

export interface SeriesPoint {
  timestampMs: number
  value: number | null
}

export interface ChartSeries {
  endMs: number | null
  startMs: number | null
  points: SeriesPoint[]
}

export function buildChartSeries(
  samples: HistorySample[],
  rangeMs: number,
  accessor: (sample: HistorySample) => number | null,
): ChartSeries {
  if (samples.length === 0) return { endMs: null, startMs: null, points: [] }
  const endMs = samples[samples.length - 1]!.timestampMs
  const windowStart = endMs - rangeMs
  const points: SeriesPoint[] = []
  for (const sample of samples) {
    if (sample.timestampMs < windowStart || sample.timestampMs > endMs) continue
    points.push({ timestampMs: sample.timestampMs, value: accessor(sample) })
  }
  return { endMs, startMs: windowStart, points }
}

/**
 * Splits non-null points into contiguous segments. Null values and gaps longer
 * than maxGapMs break the line; no synthetic values are interpolated.
 */
export function splitLineSegments(
  points: SeriesPoint[],
  maxGapMs: number = CHART_MAX_GAP_MS,
): SeriesPoint[][] {
  const segments: SeriesPoint[][] = []
  let current: SeriesPoint[] = []
  let lastTimestamp: number | null = null
  for (const point of points) {
    if (point.value === null || !Number.isFinite(point.value)) {
      if (current.length > 0) {
        segments.push(current)
        current = []
      }
      lastTimestamp = null
      continue
    }
    if (lastTimestamp !== null && point.timestampMs - lastTimestamp > maxGapMs) {
      if (current.length > 0) segments.push(current)
      current = []
    }
    current.push(point)
    lastTimestamp = point.timestampMs
  }
  if (current.length > 0) segments.push(current)
  return segments
}
