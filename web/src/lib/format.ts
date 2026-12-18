import type { CursorRange } from '../api/types'

export const EMPTY_VALUE = '—'

const integerFormatter = new Intl.NumberFormat('en-US', { maximumFractionDigits: 0 })

function formatTrimmed(value: number, maxFractionDigits: number): string {
  if (!Number.isFinite(value)) return EMPTY_VALUE
  const rounded = Number(value.toFixed(maxFractionDigits))
  return new Intl.NumberFormat('en-US', {
    minimumFractionDigits: 0,
    maximumFractionDigits: maxFractionDigits,
  }).format(rounded)
}

export function formatInteger(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return EMPTY_VALUE
  return integerFormatter.format(value)
}

export function formatRate(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return EMPTY_VALUE
  return formatTrimmed(value, 2)
}

export function formatBytes(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value) || value < 0) {
    return EMPTY_VALUE
  }
  if (value < 1024) return `${formatTrimmed(value, 0)} B`
  const units = ['KB', 'MB', 'GB', 'TB', 'PB'] as const
  let scaled = value / 1024
  let unitIndex = 0
  while (scaled >= 1024 && unitIndex < units.length - 1) {
    scaled /= 1024
    unitIndex += 1
  }
  const unit = units[unitIndex] ?? 'KB'
  return `${formatTrimmed(scaled, 2)} ${unit}`
}

export function formatDurationMs(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value) || value < 0) {
    return EMPTY_VALUE
  }
  if (value < 1000) return `${formatTrimmed(value, 1)} ms`
  const totalSeconds = value / 1000
  if (totalSeconds < 60) return `${formatTrimmed(totalSeconds, 1)} s`
  const wholeSeconds = Math.round(totalSeconds)
  const hours = Math.floor(wholeSeconds / 3600)
  const minutes = Math.floor((wholeSeconds % 3600) / 60)
  const seconds = wholeSeconds % 60
  if (hours > 0) return `${hours}h ${minutes}m ${seconds}s`
  return `${minutes}m ${seconds}s`
}

export function parseUtcTimestamp(value: string | null | undefined): Date | null {
  if (!value) return null
  const parsed = new Date(value)
  if (Number.isNaN(parsed.getTime())) return null
  return parsed
}

function pad2(value: number): string {
  return String(value).padStart(2, '0')
}

export function formatClockUtc(value: string | Date | null | undefined): string {
  if (value === null || value === undefined) return EMPTY_VALUE
  const date = value instanceof Date ? value : parseUtcTimestamp(value)
  if (!date || Number.isNaN(date.getTime())) return EMPTY_VALUE
  return `${pad2(date.getUTCHours())}:${pad2(date.getUTCMinutes())}:${pad2(date.getUTCSeconds())} UTC`
}

export function formatTimestampUtc(value: string | Date | null | undefined): string {
  if (value === null || value === undefined) return EMPTY_VALUE
  const date = value instanceof Date ? value : parseUtcTimestamp(value)
  if (!date || Number.isNaN(date.getTime())) return EMPTY_VALUE
  const year = date.getUTCFullYear()
  const month = pad2(date.getUTCMonth() + 1)
  const day = pad2(date.getUTCDate())
  return `${year}-${month}-${day} ${formatClockUtc(date)}`
}

export function formatCursor(value: number | null | undefined): string {
  return formatInteger(value)
}

export function formatCursorRange(range: CursorRange | null | undefined): string {
  if (!range) return EMPTY_VALUE
  return `${formatInteger(range.first)} – ${formatInteger(range.last)}`
}

export function formatBoolean(value: boolean | null | undefined): string {
  if (value === null || value === undefined) return EMPTY_VALUE
  return value ? 'Yes' : 'No'
}

export function formatCompactNumber(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return EMPTY_VALUE
  const abs = Math.abs(value)
  const units = [
    { threshold: 1e9, divisor: 1e9, suffix: 'B' },
    { threshold: 1e6, divisor: 1e6, suffix: 'M' },
    { threshold: 10_000, divisor: 1e3, suffix: 'K' },
  ]
  for (const unit of units) {
    if (abs >= unit.threshold) {
      return `${formatTrimmed(value / unit.divisor, 1)}${unit.suffix}`
    }
  }
  if (Number.isInteger(value)) return integerFormatter.format(value)
  return formatTrimmed(value, 2)
}

export function formatRelativeTime(
  target: string | null | undefined,
  referenceMs: number | null | undefined,
): string {
  if (referenceMs === null || referenceMs === undefined || !Number.isFinite(referenceMs)) {
    return EMPTY_VALUE
  }
  const targetMs = parseUtcTimestamp(target)
  if (!targetMs) return EMPTY_VALUE
  const diffMs = Math.max(0, referenceMs - targetMs.getTime())
  if (diffMs < 1000) return 'just now'
  const seconds = Math.floor(diffMs / 1000)
  if (seconds < 60) return `${seconds}s ago`
  const minutes = Math.floor(seconds / 60)
  if (minutes < 60) return `${minutes}m ago`
  const hours = Math.floor(minutes / 60)
  if (hours < 24) return `${hours}h ago`
  return `${Math.floor(hours / 24)}d ago`
}

export function formatElapsed(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || !Number.isFinite(ms) || ms < 0) return EMPTY_VALUE
  if (ms < 60_000) return `${formatTrimmed(ms / 1000, 1)}s`
  const minutes = Math.floor(ms / 60_000)
  const seconds = (ms % 60_000) / 1000
  if (minutes < 60) {
    const sec = formatTrimmed(seconds, 1)
    return seconds > 0 ? `${minutes}m ${sec}s` : `${minutes}m`
  }
  const hours = Math.floor(minutes / 60)
  const remMinutes = minutes % 60
  return `${hours}h ${remMinutes}m`
}
