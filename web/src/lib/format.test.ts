import { describe, expect, it } from 'vitest'
import {
  formatBytes,
  formatClockUtc,
  formatCursor,
  formatCursorRange,
  formatDurationMs,
  formatInteger,
  formatRate,
  formatTimestampUtc,
} from './format'

describe('formatters', () => {
  it('formats large integers with separators and handles null', () => {
    expect(formatInteger(4800)).toBe('4,800')
    expect(formatInteger(21500000)).toBe('21,500,000')
    expect(formatInteger(null)).toBe('—')
    expect(formatInteger(undefined)).toBe('—')
    expect(formatInteger(Number.NaN)).toBe('—')
  })

  it('formats rates without fake precision', () => {
    expect(formatRate(1.8)).toBe('1.8')
    expect(formatRate(72)).toBe('72')
    expect(formatRate(0)).toBe('0')
    expect(formatRate(null)).toBe('—')
  })

  it('formats byte sizes with binary units', () => {
    expect(formatBytes(512)).toBe('512 B')
    expect(formatBytes(2129920)).toBe('2.03 MB')
    expect(formatBytes(18973440)).toBe('18.09 MB')
    expect(formatBytes(134217728)).toBe('128 MB')
    expect(formatBytes(null)).toBe('—')
    expect(formatBytes(-1)).toBe('—')
  })

  it('formats durations and flush intervals', () => {
    expect(formatDurationMs(842.5)).toBe('842.5 ms')
    expect(formatDurationMs(300000)).toBe('5m 0s')
    expect(formatDurationMs(0)).toBe('0 ms')
    expect(formatDurationMs(null)).toBe('—')
  })

  it('formats timestamps unambiguously in UTC', () => {
    expect(formatTimestampUtc('2026-12-18T17:40:00.000Z')).toBe('2026-12-18 17:40:00 UTC')
    expect(formatClockUtc('2026-12-18T17:40:00.123Z')).toBe('17:40:00 UTC')
    expect(formatTimestampUtc('not-a-date')).toBe('—')
    expect(formatTimestampUtc(null)).toBe('—')
    expect(formatClockUtc(new Date('2026-12-18T17:40:00.000Z'))).toBe('17:40:00 UTC')
  })

  it('formats cursors and cursor ranges', () => {
    expect(formatCursor(21500000)).toBe('21,500,000')
    expect(formatCursor(null)).toBe('—')
    expect(formatCursorRange({ first: 21410000, last: 21499990 })).toBe(
      '21,410,000 – 21,499,990',
    )
    expect(formatCursorRange(null)).toBe('—')
  })
})

import { formatCompactNumber, formatElapsed, formatRelativeTime } from './format'

describe('Phase 4.5 formatters', () => {
  it('formats compact numbers only for large values', () => {
    expect(formatCompactNumber(12500)).toBe('12.5K')
    expect(formatCompactNumber(48720)).toBe('48.7K')
    expect(formatCompactNumber(1982)).toBe('1,982')
    expect(formatCompactNumber(0.08)).toBe('0.08')
    expect(formatCompactNumber(null)).toBe('—')
  })

  it('formats relative times against an explicit reference timestamp', () => {
    const ref = Date.parse('2026-12-18T17:40:00.000Z')
    expect(formatRelativeTime('2026-12-18T17:39:58.000Z', ref)).toBe('2s ago')
    expect(formatRelativeTime('2026-12-18T17:39:22.000Z', ref)).toBe('38s ago')
    expect(formatRelativeTime('2026-12-18T17:35:00.000Z', ref)).toBe('5m ago')
    expect(formatRelativeTime('2026-12-18T17:39:59.500Z', ref)).toBe('just now')
    expect(formatRelativeTime(null, ref)).toBe('—')
    expect(formatRelativeTime('invalid', ref)).toBe('—')
  })

  it('formats elapsed durations compactly', () => {
    expect(formatElapsed(12_100)).toBe('12.1s')
    expect(formatElapsed(1250)).toBe('1.3s')
    expect(formatElapsed(90_000)).toBe('1m 30s')
    expect(formatElapsed(null)).toBe('—')
  })
})
