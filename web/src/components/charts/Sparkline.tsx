import { useMemo } from 'react'
import { buildChartSeries, splitLineSegments, type HistorySample } from '../../lib/history'
import { downsampleChartSeries } from '../../lib/charts'

interface SparklineProps {
  samples: HistorySample[]
  accessor: (sample: HistorySample) => number | null
  color: string
  width?: number
  height?: number
  rangeMs?: number
}

export function Sparkline({
  samples,
  accessor,
  color,
  width = 56,
  height = 22,
  rangeMs = 5 * 60 * 1000,
}: SparklineProps) {
  const segments = useMemo(() => {
    if (samples.length === 0) {
      return { segments: [] as Array<Array<{ x: number; y: number }>>, count: 0 }
    }
    const firstMs = samples[0]!.timestampMs
    const lastMs = samples[samples.length - 1]!.timestampMs
    const effectiveRange = Math.min(rangeMs, Math.max(1000, lastMs - firstMs))
    const series = buildChartSeries(samples, effectiveRange, accessor)
    const display = downsampleChartSeries(series.points, 48)
    const nonNull = display.filter(
      (point): point is { timestampMs: number; value: number } =>
        point.value !== null && Number.isFinite(point.value),
    )
    if (nonNull.length === 0) {
      return { segments: [] as Array<Array<{ x: number; y: number }>>, count: 0 }
    }
    const maxValue = Math.max(...nonNull.map((point) => point.value))
    const yMax = maxValue > 0 ? maxValue : 1
    const start = series.startMs ?? nonNull[0]!.timestampMs
    const end = series.endMs ?? nonNull[nonNull.length - 1]!.timestampMs
    const span = Math.max(1, end - start)
    const padding = 2
    const plotWidth = width - padding * 2
    const plotHeight = height - padding * 2
    const edgePadding = 2
    const segments = splitLineSegments(display, 10_000)
      .map((segment) =>
        segment
          .filter(
            (point): point is { timestampMs: number; value: number } =>
              point.value !== null && Number.isFinite(point.value),
          )
          .map((point) => ({
            x:
              edgePadding +
              ((point.timestampMs - start) / span) * Math.max(1, plotWidth - edgePadding * 2),
            y: padding + plotHeight - (point.value / yMax) * plotHeight,
          })),
      )
      .filter((segment) => segment.length > 0)
    return { segments, count: nonNull.length }
  }, [samples, accessor, rangeMs, width, height])

  return (
    <svg
      width={width}
      height={height}
      viewBox={`0 0 ${width} ${height}`}
      data-sparkline={segments.count > 0 ? 'true' : 'false'}
      aria-hidden="true"
      className="block shrink-0"
    >
      {segments.segments.map((segment, index) =>
        segment.length >= 2 ? (
          <polyline
            key={`spark-${index}`}
            points={segment.map((point) => `${point.x},${point.y}`).join(' ')}
            fill="none"
            stroke={color}
            strokeWidth="1.5"
            strokeLinecap="round"
            strokeLinejoin="round"
          />
        ) : (
          <circle
            key={`spark-dot-${index}`}
            cx={segment[0]!.x}
            cy={segment[0]!.y}
            r="1.5"
            fill={color}
          />
        ),
      )}
    </svg>
  )
}
