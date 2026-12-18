import type { StatusResponse } from '../api/types'
import { parseTimestampMs } from './history'

export const MAX_RUNTIME_EVENTS = 500

export type RuntimeEventKind =
  | 'commit_watermark_advanced'
  | 'parquet_flush_succeeded'
  | 'parquet_flush_failed'

export interface RuntimeEvent {
  id: string
  kind: RuntimeEventKind
  /** Actual event timestamp (backend timestamp when available, else observation time). */
  timestampMs: number
  timestamp: string
  /** Snapshot observation timestamp when the event was detected. */
  observedAtMs: number
  observedAt: string
  // Commit watermark details
  previousWatermark?: number | null
  newWatermark?: number | null
  watermarkDelta?: number | null
  elapsedSincePreviousMs?: number | null
  // Parquet flush details
  batches?: number | null
  rowsFlushed?: number | null
  filesCreated?: number | null
  durationMs?: number | null
  errorMessage?: string | null
  aggregated?: boolean
}

export const TIMELINE_RANGES = [
  { id: '10m', label: 'Last 10 minutes', durationMs: 10 * 60 * 1000 },
  { id: '30m', label: 'Last 30 minutes', durationMs: 30 * 60 * 1000 },
  { id: '60m', label: 'Last 60 minutes', durationMs: 60 * 60 * 1000 },
] as const

export type TimelineRangeId = (typeof TIMELINE_RANGES)[number]['id']

function eventOrder(kind: RuntimeEventKind): number {
  switch (kind) {
    case 'commit_watermark_advanced':
      return 0
    case 'parquet_flush_succeeded':
      return 1
    case 'parquet_flush_failed':
      return 2
  }
}

export function sortRuntimeEvents(events: RuntimeEvent[]): RuntimeEvent[] {
  return [...events].sort(
    (a, b) =>
      a.timestampMs - b.timestampMs ||
      a.observedAtMs - b.observedAtMs ||
      eventOrder(a.kind) - eventOrder(b.kind) ||
      a.id.localeCompare(b.id),
  )
}

export function appendRuntimeEvents(
  existing: RuntimeEvent[],
  incoming: RuntimeEvent[],
  maxEvents: number = MAX_RUNTIME_EVENTS,
): RuntimeEvent[] {
  if (incoming.length === 0) return existing
  const combined = sortRuntimeEvents([...existing, ...incoming])
  if (combined.length <= maxEvents) return combined
  return combined.slice(combined.length - maxEvents)
}

/**
 * Derives runtime events from two successive valid Status API snapshots.
 *
 * - Commit watermark: emitted only when previous commit_watermark is known
 *   and next commit_watermark is greater. Uses last_watermark_advance_at as
 *   the event timestamp when available (falling back to snapshot time), and
 *   computes elapsed time since the previous advancement timestamp.
 * - Parquet flush success: emitted when successful_flush_batches increases.
 *   Multiple increments between snapshots become one aggregated event using
 *   last_successful_flush_at (no fabricated intermediate timestamps).
 * - Parquet flush failure: emitted when failed_flush_batches increases.
 *   The backend does not expose a failure timestamp, so the snapshot timestamp
 *   is used and the earliest available sanitized last_flush_error is attached.
 * - A buffered-row change alone never produces a flush event.
 * - HTTP success without real status changes never produces events.
 */
export function deriveRuntimeEvents(
  previous: StatusResponse | null,
  next: StatusResponse,
): RuntimeEvent[] {
  if (previous === null) return []
  const events: RuntimeEvent[] = []
  const observedAtMs = parseTimestampMs(next.timestamp)
  if (observedAtMs === null) return events

  const push = (event: Omit<RuntimeEvent, 'id' | 'observedAtMs' | 'observedAt'>) => {
    events.push({
      ...event,
      id: `${event.kind}:${event.timestampMs}:${observedAtMs}:${events.length}`,
      observedAtMs,
      observedAt: next.timestamp,
    })
  }

  const prevWatermark = previous.progress.commit_watermark
  const nextWatermark = next.progress.commit_watermark
  if (prevWatermark !== null && nextWatermark !== null && nextWatermark > prevWatermark) {
    const actualAdvanceMs = parseTimestampMs(next.progress.last_watermark_advance_at)
    const timestampMs = actualAdvanceMs ?? observedAtMs
    const timestamp =
      actualAdvanceMs !== null && next.progress.last_watermark_advance_at
        ? next.progress.last_watermark_advance_at
        : next.timestamp
    const previousAdvanceMs = parseTimestampMs(previous.progress.last_watermark_advance_at)
    let elapsedSincePreviousMs: number | null = null
    if (
      actualAdvanceMs !== null &&
      previousAdvanceMs !== null &&
      actualAdvanceMs >= previousAdvanceMs
    ) {
      elapsedSincePreviousMs = actualAdvanceMs - previousAdvanceMs
    }
    const delta = nextWatermark - prevWatermark
    push({
      kind: 'commit_watermark_advanced',
      timestampMs,
      timestamp,
      previousWatermark: prevWatermark,
      newWatermark: nextWatermark,
      watermarkDelta: delta,
      elapsedSincePreviousMs,
      aggregated: delta > 1,
    })
  }

  const prevFlush = previous.sink.flush
  const nextFlush = next.sink.flush
  if (prevFlush && nextFlush) {
    const successDelta = nextFlush.successful_flush_batches - prevFlush.successful_flush_batches
    if (successDelta > 0) {
      const actualFlushMs = parseTimestampMs(nextFlush.last_successful_flush_at)
      const timestampMs = actualFlushMs ?? observedAtMs
      const timestamp =
        actualFlushMs !== null && nextFlush.last_successful_flush_at
          ? nextFlush.last_successful_flush_at
          : next.timestamp
      const rowsFlushed =
        nextFlush.rows_flushed >= prevFlush.rows_flushed
          ? nextFlush.rows_flushed - prevFlush.rows_flushed
          : null
      const filesCreated =
        nextFlush.parquet_files_published >= prevFlush.parquet_files_published
          ? nextFlush.parquet_files_published - prevFlush.parquet_files_published
          : null
      push({
        kind: 'parquet_flush_succeeded',
        timestampMs,
        timestamp,
        batches: successDelta,
        rowsFlushed,
        filesCreated,
        durationMs: nextFlush.last_flush_duration_ms,
        aggregated: successDelta > 1,
      })
    }

    const failedDelta = nextFlush.failed_flush_batches - prevFlush.failed_flush_batches
    if (failedDelta > 0) {
      // The backend does not expose a flush-failure timestamp; the first
      // snapshot observing the failed counter increase is the honest timestamp.
      push({
        kind: 'parquet_flush_failed',
        timestampMs: observedAtMs,
        timestamp: next.timestamp,
        batches: failedDelta,
        errorMessage: nextFlush.last_flush_error,
        aggregated: failedDelta > 1,
      })
    }
  }

  return sortRuntimeEvents(events)
}
