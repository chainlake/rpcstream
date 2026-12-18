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
