import { CHART_MAX_GAP_MS, type SeriesPoint } from './history'

export interface PlottedPoint {
  timestampMs: number
  value: number
  x: number
  y: number
}

export const CHART_HEIGHT = 56
export const CHART_MARGIN = { left: 30, right: 6, top: 4, bottom: 12 } as const
export const CHART_MAX_POINTS = 400

export function findNearestPlottedPoint(
  points: PlottedPoint[],
  x: number,
): PlottedPoint | null {
  if (points.length === 0) return null
  let nearest = points[0]!
  let bestDistance = Math.abs(nearest.x - x)
  for (const point of points) {
    const distance = Math.abs(point.x - x)
    if (distance < bestDistance) {
      nearest = point
      bestDistance = distance
    }
  }
  return nearest
}

/**
 * Display point budget per chart. Desktop charts allow up to 400 rendered
 * points; narrow mobile charts get a reduced budget to avoid dense/expensive
 * SVG output while keeping the original history intact.
 */
export function chartPointBudget(width: number): number {
  if (!Number.isFinite(width) || width <= 0) return 200
  if (width >= 420) return CHART_MAX_POINTS
  if (width <= 300) return 140
  return Math.round(140 + ((width - 300) / 120) * (CHART_MAX_POINTS - 140))
}

type SeriesGroup =
  | { kind: 'segment'; points: SeriesPoint[] }
  | { kind: 'null'; point: SeriesPoint }

function groupSeriesPoints(points: SeriesPoint[], maxGapMs: number): SeriesGroup[] {
  const groups: SeriesGroup[] = []
  let segment: SeriesPoint[] = []
  let lastNonNullTs: number | null = null
  let inNullRun = false

  const flushSegment = () => {
    if (segment.length > 0) {
      groups.push({ kind: 'segment', points: segment })
      segment = []
    }
    lastNonNullTs = null
  }

  for (const point of points) {
    const valid = point.value !== null && Number.isFinite(point.value)
    if (!valid) {
      flushSegment()
      if (!inNullRun) {
        groups.push({ kind: 'null', point })
        inNullRun = true
      }
      continue
    }
    inNullRun = false
    if (lastNonNullTs !== null && point.timestampMs - lastNonNullTs > maxGapMs) {
      flushSegment()
    }
    segment.push(point)
    lastNonNullTs = point.timestampMs
  }
  flushSegment()
  return groups
}

function allocateSegmentBudgets(lengths: number[], maxPoints: number): number[] {
  const budgets = lengths.map((length) => Math.min(length, 2))
  let used = budgets.reduce((sum, value) => sum + value, 0)

  if (used > maxPoints) {
    for (let i = lengths.length - 1; i >= 0 && used > maxPoints; i -= 1) {
      while ((budgets[i] ?? 0) > 1 && used > maxPoints) {
        budgets[i] = (budgets[i] ?? 0) - 1
        used -= 1
      }
    }
    for (let i = lengths.length - 1; i >= 0 && used > maxPoints; i -= 1) {
      if ((budgets[i] ?? 0) > 0) {
        budgets[i] = 0
        used -= 1
      }
    }
    return budgets
  }

  let remaining = maxPoints - used
  while (remaining > 0) {
    let totalWeight = 0
    for (let i = 0; i < lengths.length; i += 1) {
      totalWeight += Math.max(0, (lengths[i] ?? 0) - (budgets[i] ?? 0))
    }
    if (totalWeight === 0) break
    let progressed = false
    for (let i = 0; i < lengths.length && remaining > 0; i += 1) {
      const extra = Math.max(0, (lengths[i] ?? 0) - (budgets[i] ?? 0))
      if (extra === 0) continue
      const share = Math.max(1, Math.floor((remaining * extra) / totalWeight))
      const add = Math.min(extra, share, remaining)
      budgets[i] = (budgets[i] ?? 0) + add
      remaining -= add
      progressed = true
    }
    if (!progressed) break
  }
  return budgets
}

function downsampleSegment(points: SeriesPoint[], budget: number): SeriesPoint[] {
  if (budget <= 0 || points.length === 0) return []
  if (points.length <= budget) return points.slice()
  if (budget === 1) return [points[Math.floor(points.length / 2)]!]
  const lastIndex = points.length - 1
  if (budget === 2) return [points[0]!, points[lastIndex]!]

  const bucketCount = Math.floor((budget - 2) / 2)
  const selected = new Map<number, SeriesPoint>()
  selected.set(0, points[0]!)
  selected.set(lastIndex, points[lastIndex]!)
  for (let bucket = 0; bucket < bucketCount; bucket += 1) {
    const start = Math.floor((bucket * points.length) / bucketCount)
    const end = Math.floor(((bucket + 1) * points.length) / bucketCount)
    if (end <= start) continue
    let minIdx = start
    let maxIdx = start
    let minVal = points[start]!.value ?? 0
    let maxVal = minVal
    for (let i = start + 1; i < end; i += 1) {
      const value = points[i]!.value
      if (value === null) continue
      if (value < minVal) {
        minVal = value
        minIdx = i
      }
      if (value > maxVal) {
        maxVal = value
        maxIdx = i
      }
    }
    selected.set(minIdx, points[minIdx]!)
    selected.set(maxIdx, points[maxIdx]!)
  }
  return Array.from(selected.entries())
    .sort((a, b) => a[0] - b[0])
    .map(([, point]) => point)
}

/**
 * Produces a display-only downsampled series from raw observed points.
 * - Returns original points when already within budget.
 * - Compresses consecutive null runs to one null marker (gap preserved).
 * - Breaks segments on time gaps and nulls (never interpolates).
 * - Uses min/max bucket downsampling per segment so local peaks/valleys that
 *   exist in the original data are preserved as actual original samples.
 * - Selected output points are always actual original samples (accurate tooltip).
 */
export function downsampleChartSeries(
  points: SeriesPoint[],
  maxPoints: number,
  maxGapMs: number = CHART_MAX_GAP_MS,
): SeriesPoint[] {
  if (points.length <= maxPoints) return points.slice()
  const groups = groupSeriesPoints(points, maxGapMs)
  const segments: SeriesPoint[][] = []
  for (const group of groups) {
    if (group.kind === 'segment') segments.push(group.points)
  }
  const totalNonNull = segments.reduce((sum, segment) => sum + segment.length, 0)

  if (totalNonNull <= maxPoints) {
    const output: SeriesPoint[] = []
    for (const group of groups) {
      if (group.kind === 'null') output.push(group.point)
      else output.push(...group.points)
    }
    return output
  }

  const budgets = allocateSegmentBudgets(
    segments.map((segment) => segment.length),
    Math.max(1, maxPoints),
  )
  const downsampled = segments.map((segment, index) =>
    downsampleSegment(segment, budgets[index] ?? 0),
  )
  const output: SeriesPoint[] = []
  let segmentIndex = 0
  for (const group of groups) {
    if (group.kind === 'null') output.push(group.point)
    else {
      output.push(...(downsampled[segmentIndex] ?? []))
      segmentIndex += 1
    }
  }
  return output
}

/**
 * Selects evenly spaced UTC time ticks based on available width. The latest
 * timestamp is always the final tick. Tick count is capped to avoid overlap.
 */
export function selectTimeTicks(startMs: number, endMs: number, width: number): number[] {
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) {
    return Number.isFinite(endMs) ? [endMs] : []
  }
  const maxTicks = Math.max(2, Math.min(5, Math.floor(width / 85)))
  const ticks: number[] = []
  const range = endMs - startMs
  for (let i = 0; i < maxTicks; i += 1) {
    const ts = i === maxTicks - 1 ? endMs : Math.round(startMs + (range * i) / (maxTicks - 1))
    ticks.push(ts)
  }
  return ticks
}
