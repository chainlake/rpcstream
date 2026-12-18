import { describe, expect, it } from 'vitest'
import { CHART_MAX_GAP_MS, type SeriesPoint } from './history'
import {
  CHART_MAX_POINTS,
  chartPointBudget,
  downsampleChartSeries,
  selectTimeTicks,
} from './charts'

function points(count: number, startMs: number, stepMs: number, valueFn: (i: number) => number | null): SeriesPoint[] {
  return Array.from({ length: count }, (_, i) => {
    const timestampMs = startMs + i * stepMs
    return { timestampMs, value: valueFn(i) }
  })
}

describe('chartPointBudget', () => {
  it('caps desktop charts at 400 points and reduces the budget on narrow screens', () => {
    expect(CHART_MAX_POINTS).toBe(400)
    expect(chartPointBudget(1000)).toBe(400)
    expect(chartPointBudget(420)).toBe(400)
    expect(chartPointBudget(326)).toBeLessThan(400)
    expect(chartPointBudget(300)).toBe(140)
    expect(chartPointBudget(200)).toBeLessThanOrEqual(chartPointBudget(326))
  })
})

describe('downsampleChartSeries', () => {
  it('does not modify or downsample series already within budget', () => {
    const input = points(50, 0, 1000, (i) => i)
    const snapshot = JSON.stringify(input)
    const output = downsampleChartSeries(input, 400)
    expect(output).toEqual(input)
    expect(JSON.stringify(input)).toBe(snapshot)
    expect(output).not.toBe(input)
  })

  it('bounds large series, preserves actual samples, endpoints and spikes', () => {
    const input = points(2500, 0, 1440, (i) => {
      if (i === 1234) return 9999
      if (i === 800) return 0.01
      return Math.sin(i / 20) * 10 + 10
    })
    const output = downsampleChartSeries(input, 200)
    const nonNull = output.filter((p) => p.value !== null)
    expect(nonNull.length).toBeLessThanOrEqual(200)
    expect(nonNull.length).toBeGreaterThan(10)
    // Every rendered point is an actual original sample (timestamp + value pair).
    const original = new Map(input.map((p) => [p.timestampMs, p.value]))
    for (const point of output) {
      expect(original.has(point.timestampMs)).toBe(true)
      expect(original.get(point.timestampMs)).toBe(point.value)
    }
    expect(output[0]).toEqual(input[0])
    expect(output[output.length - 1]).toEqual(input[input.length - 1])
    // Global/local peaks preserved.
    expect(nonNull.some((p) => p.value === 9999)).toBe(true)
    expect(nonNull.some((p) => p.value === 0.01)).toBe(true)
    // Output stays chronological.
    for (let i = 1; i < output.length; i += 1) {
      expect(output[i]!.timestampMs).toBeGreaterThan(output[i - 1]!.timestampMs)
    }
  })

  it('preserves null values and time gaps without interpolation', () => {
    const start = 0
    const input: SeriesPoint[] = [
      { timestampMs: start, value: 1 },
      { timestampMs: start + 1000, value: 2 },
      { timestampMs: start + 2000, value: null },
      { timestampMs: start + 3000, value: null },
      { timestampMs: start + 4000, value: 3 },
      // Gap > CHART_MAX_GAP_MS without a null marker.
      { timestampMs: start + 4000 + CHART_MAX_GAP_MS + 5000, value: 4 },
      { timestampMs: start + 4000 + CHART_MAX_GAP_MS + 6000, value: 5 },
    ]
    // Force the downsample path with a tiny budget/output.
    const repeated = [...input]
    for (let i = 0; i < 50; i += 1) {
      repeated.push(
        { timestampMs: start + 4000 + CHART_MAX_GAP_MS + 6000 + (i + 1) * 1000, value: 6 + i },
      )
    }
    const output = downsampleChartSeries(repeated, 20)
    const nulls = output.filter((p) => p.value === null)
    expect(nulls.length).toBeGreaterThanOrEqual(1)
    expect(nulls.every((p) => p.timestampMs === start + 2000)).toBe(true)
    // Both sides of the gap remain represented; no invented timestamp/value.
    expect(output.some((p) => p.timestampMs <= start + 1000 && p.value === 2)).toBe(true)
    expect(output.some((p) => p.timestampMs >= start + 4000 && p.value === 3)).toBe(true)
    // Null marker still breaks the line in the original order.
    const nullIndex = output.findIndex((p) => p.value === null)
    expect(nullIndex).toBeGreaterThan(0)
    expect(output.slice(0, nullIndex).every((p) => p.value !== null)).toBe(true)
    expect(output.slice(nullIndex + 1).every((p) => p.value !== null)).toBe(true)
  })
})

describe('selectTimeTicks', () => {
  it('keeps the latest timestamp visible and avoids overlapping labels', () => {
    const start = Date.parse('2026-12-18T16:40:00.000Z')
    const end = start + 60 * 60 * 1000
    for (const width of [280, 340, 600, 900]) {
      const ticks = selectTimeTicks(start, end, width)
      expect(ticks.length).toBeGreaterThanOrEqual(2)
      expect(ticks.length).toBeLessThanOrEqual(5)
      expect(ticks[0]).toBe(start)
      expect(ticks[ticks.length - 1]).toBe(end)
      for (let i = 1; i < ticks.length; i += 1) {
        expect(ticks[i]!).toBeGreaterThan(ticks[i - 1]!)
      }
    }
    expect(selectTimeTicks(100, 100, 600)).toEqual([100])
  })
})
