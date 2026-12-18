import type { RuntimeEvent } from './runtimeEvents'

export const TIMELINE_MARKER_WIDTH = 5
export const TIMELINE_MARKER_GAP = 4
export const TIMELINE_PADDING = 10

export interface TimelineMarker {
  event: RuntimeEvent
  x: number
}

/**
 * Positions events chronologically by actual timestamp within [startMs, endMs].
 * Events that are very close in time receive a minimal display separation so
 * they remain individually discoverable; tooltips always show true timestamps.
 */
export function layoutTimelineMarkers(
  events: RuntimeEvent[],
  startMs: number,
  endMs: number,
  width: number,
  padding: number = TIMELINE_PADDING,
  markerWidth: number = TIMELINE_MARKER_WIDTH,
  minGap: number = TIMELINE_MARKER_GAP,
): TimelineMarker[] {
  if (!Number.isFinite(width) || width <= 0 || endMs <= startMs) return []
  const plotLeft = padding + markerWidth / 2
  const plotRight = Math.max(plotLeft, width - padding - markerWidth / 2)
  const plotWidth = plotRight - plotLeft
  if (plotWidth <= 0) return []

  const visible = events
    .filter((event) => event.timestampMs >= startMs && event.timestampMs <= endMs)
    .slice()
    .sort(
      (a, b) =>
        a.timestampMs - b.timestampMs ||
        a.observedAtMs - b.observedAtMs ||
        a.kind.localeCompare(b.kind) ||
        a.id.localeCompare(b.id),
    )
  if (visible.length === 0) return []

  const span = endMs - startMs
  const rawX = visible.map(
    (event) => plotLeft + ((event.timestampMs - startMs) / span) * plotWidth,
  )
  const desiredSeparation = markerWidth + minGap
  const separation =
    visible.length > 1
      ? Math.min(desiredSeparation, plotWidth / (visible.length - 1))
      : desiredSeparation

  const xs = rawX.slice()
  for (let i = 1; i < xs.length; i += 1) {
    if (xs[i]! < xs[i - 1]! + separation) xs[i] = xs[i - 1]! + separation
  }
  if (xs[xs.length - 1]! > plotRight) {
    const overflow = xs[xs.length - 1]! - plotRight
    for (let i = 0; i < xs.length; i += 1) xs[i] = xs[i]! - overflow
    if (xs[0]! < plotLeft) {
      const underflow = plotLeft - xs[0]!
      for (let i = 0; i < xs.length; i += 1) xs[i] = xs[i]! + underflow
    }
  }
  return visible.map((event, index) => ({
    event,
    x: Math.max(plotLeft, Math.min(plotRight, xs[index] ?? plotLeft)),
  }))
}

const NICE_TICK_STEPS_MS = [
  30 * 1000,
  60 * 1000,
  2 * 60 * 1000,
  3 * 60 * 1000,
  5 * 60 * 1000,
  10 * 60 * 1000,
  15 * 60 * 1000,
  30 * 60 * 1000,
  60 * 60 * 1000,
]

/**
 * Selects compact time-axis ticks ending at the latest timestamp (always
 * visible), choosing a nice interval so labels stay readable at any width.
 */
export function selectTimelineTicks(startMs: number, endMs: number, width: number): number[] {
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) {
    return Number.isFinite(endMs) ? [endMs] : []
  }
  const maxTicks = Math.max(2, Math.min(12, Math.floor(width / 72)))
  const range = endMs - startMs
  const targetStep = range / Math.max(1, maxTicks - 1)
  const step =
    NICE_TICK_STEPS_MS.find((candidate) => candidate >= targetStep) ??
    NICE_TICK_STEPS_MS[NICE_TICK_STEPS_MS.length - 1]!
  const ticks: number[] = []
  let ts = endMs
  while (ts >= startMs && ticks.length < maxTicks) {
    ticks.push(Math.round(ts))
    ts -= step
  }
  // Always keep ticks in ascending chronological order for left-to-right display.
  return ticks.reverse()
}
