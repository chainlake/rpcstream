import { describe, expect, it } from 'vitest'
import type { RuntimeEvent } from './runtimeEvents'
import { layoutTimelineMarkers, selectTimelineTicks } from './timeline'

function makeEvent(overrides: Partial<RuntimeEvent> & { id: string; timestampMs: number }): RuntimeEvent {
  return {
    kind: 'commit_watermark_advanced',
    timestamp: new Date(overrides.timestampMs).toISOString(),
    observedAtMs: overrides.timestampMs,
    observedAt: new Date(overrides.timestampMs).toISOString(),
    ...overrides,
  }
}

describe('timeline marker layout', () => {
  const start = Date.parse('2026-12-18T17:30:00.000Z')
  const end = Date.parse('2026-12-18T17:40:00.000Z')

  it('positions markers chronologically by actual timestamps', () => {
    const events = [
      makeEvent({ id: 'c', timestampMs: start + 50_000 }),
      makeEvent({ id: 'a', timestampMs: start + 10_000 }),
      makeEvent({ id: 'b', timestampMs: start + 30_000 }),
    ]
    const markers = layoutTimelineMarkers(events, start, end, 600)
    expect(markers.map((m) => m.event.id)).toEqual(['a', 'b', 'c'])
    expect(markers[0]!.x).toBeLessThan(markers[1]!.x)
    expect(markers[1]!.x).toBeLessThan(markers[2]!.x)
  })

  it('keeps very close events individually discoverable with minimal separation', () => {
    const sameTime = start + 300_000
    const events = [
      makeEvent({ id: 'w', timestampMs: sameTime, kind: 'commit_watermark_advanced' }),
      makeEvent({ id: 'f', timestampMs: sameTime, kind: 'parquet_flush_succeeded' }),
      makeEvent({ id: 'e', timestampMs: sameTime, kind: 'parquet_flush_failed' }),
    ]
    const markers = layoutTimelineMarkers(events, start, end, 600)
    expect(markers).toHaveLength(3)
    expect(markers[1]!.x - markers[0]!.x).toBeGreaterThanOrEqual(5 + 4 - 0.001)
    expect(markers[2]!.x - markers[1]!.x).toBeGreaterThanOrEqual(5 + 4 - 0.001)
    const xs = markers.map((m) => m.x)
    expect(new Set(xs).size).toBe(3)
  })

  it('filters events outside the selected window', () => {
    const events = [
      makeEvent({ id: 'old', timestampMs: start - 1000 }),
      makeEvent({ id: 'inside', timestampMs: start + 1000 }),
      makeEvent({ id: 'future', timestampMs: end + 1000 }),
    ]
    const markers = layoutTimelineMarkers(events, start, end, 600)
    expect(markers.map((m) => m.event.id)).toEqual(['inside'])
  })
})

describe('timeline tick selection', () => {
  it('produces readable UTC ticks ending at the latest timestamp', () => {
    const start = Date.parse('2026-12-18T17:30:00.000Z')
    const end = Date.parse('2026-12-18T17:40:00.000Z')
    const desktopTicks = selectTimelineTicks(start, end, 1100)
    expect(desktopTicks.length).toBeGreaterThanOrEqual(6)
    expect(desktopTicks.length).toBeLessThanOrEqual(12)
    expect(desktopTicks[desktopTicks.length - 1]).toBe(end)
    for (let i = 1; i < desktopTicks.length; i += 1) {
      expect(desktopTicks[i]!).toBeGreaterThan(desktopTicks[i - 1]!)
    }
    const mobileTicks = selectTimelineTicks(start, end, 320)
    expect(mobileTicks.length).toBeGreaterThanOrEqual(2)
    expect(mobileTicks.length).toBeLessThanOrEqual(4)
    expect(mobileTicks[mobileTicks.length - 1]).toBe(end)
  })
})
