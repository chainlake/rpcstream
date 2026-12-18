import { useId, useMemo, useRef, useState, type MouseEvent } from 'react'
import {
  CHART_MAX_GAP_MS,
  buildChartSeries,
  splitLineSegments,
  type HistorySample,
} from '../../lib/history'
import { formatTimestampUtc } from '../../lib/format'
import {
  CHART_HEIGHT,
  CHART_MARGIN,
  chartPointBudget,
  downsampleChartSeries,
  findNearestPlottedPoint,
  selectTimeTicks,
  type PlottedPoint,
} from '../../lib/charts'
import { useElementWidth } from '../../hooks/useElementWidth'

interface MetricChartProps {
  title: string
  samples: HistorySample[]
  rangeMs: number
  accessor: (sample: HistorySample) => number | null
  latestValue: number | null
  formatValue: (value: number | null) => string
  formatLatest?: (value: number | null) => string
  formatAxis: (value: number) => string
  color: string
}

function niceMax(value: number): number {
  if (!Number.isFinite(value) || value <= 0) return 1
  const magnitude = 10 ** Math.floor(Math.log10(value))
  const normalized = value / magnitude
  const step =
    normalized <= 1 ? 1 : normalized <= 2 ? 2 : normalized <= 2.5 ? 2.5 : normalized <= 5 ? 5 : 10
  return step * magnitude
}

function formatAxisTime(timestampMs: number, rangeMs: number): string {
  const date = new Date(timestampMs)
  const hh = String(date.getUTCHours()).padStart(2, '0')
  const mm = String(date.getUTCMinutes()).padStart(2, '0')
  const ss = String(date.getUTCSeconds()).padStart(2, '0')
  return rangeMs <= 15 * 60 * 1000 ? `${hh}:${mm}:${ss}` : `${hh}:${mm}`
}

export function MetricChart({
  title,
  samples,
  rangeMs,
  accessor,
  latestValue,
  formatValue,
  formatLatest,
  formatAxis,
  color,
}: MetricChartProps) {
  const { ref, width } = useElementWidth<HTMLDivElement>(600)
  const gradientId = useId().replace(/:/g, '')
  const latestText = formatLatest ? formatLatest(latestValue) : formatValue(latestValue)
  const svgRef = useRef<SVGSVGElement | null>(null)
  const [hoverX, setHoverX] = useState<number | null>(null)

  const series = useMemo(
    () => buildChartSeries(samples, rangeMs, accessor),
    [samples, rangeMs, accessor],
  )

  const layout = useMemo(() => {
    const height = CHART_HEIGHT
    const margin = CHART_MARGIN
    const innerWidth = Math.max(80, width - margin.left - margin.right)
    const innerHeight = height - margin.top - margin.bottom
    const startMs = series.startMs ?? 0
    const endMs = series.endMs ?? 0
    const timeSpan = Math.max(1, rangeMs)

    // Downsampling is display-only; original browser-session history remains
    // untouched in useRuntimeStatus.
    const pointBudget = chartPointBudget(width)
    const displayPoints = downsampleChartSeries(series.points, pointBudget)

    const nonNullPoints: Array<{ timestampMs: number; value: number }> = []
    for (const point of displayPoints) {
      if (point.value !== null && Number.isFinite(point.value)) {
        nonNullPoints.push({ timestampMs: point.timestampMs, value: point.value })
      }
    }
    const maxValue =
      nonNullPoints.length > 0 ? Math.max(...nonNullPoints.map((point) => point.value)) : 0
    const yMax = niceMax(maxValue)
    const xFor = (timestampMs: number) =>
      margin.left + ((timestampMs - startMs) / timeSpan) * innerWidth
    const yFor = (value: number) =>
      margin.top + innerHeight - (Math.min(yMax, Math.max(0, value)) / yMax) * innerHeight

    const plottedPoints: PlottedPoint[] = nonNullPoints.map((point) => ({
      timestampMs: point.timestampMs,
      value: point.value,
      x: xFor(point.timestampMs),
      y: yFor(point.value),
    }))

    const segments = splitLineSegments(displayPoints, CHART_MAX_GAP_MS)
      .map((segment) =>
        segment
          .filter(
            (point): point is { timestampMs: number; value: number } =>
              point.value !== null && Number.isFinite(point.value),
          )
          .map((point) => ({
            timestampMs: point.timestampMs,
            value: point.value,
            x: xFor(point.timestampMs),
            y: yFor(point.value),
          })),
      )
      .filter((segment) => segment.length > 0)

    return {
      height,
      margin,
      innerWidth,
      startMs,
      endMs,
      hasSampleWindow: series.startMs !== null && series.endMs !== null,
      yMax,
      yFor,
      plottedPoints,
      segments,
      ticks: [0, 0.5, 1].map((fraction) => fraction * yMax),
      timeTicks:
        series.startMs !== null && series.endMs !== null
          ? selectTimeTicks(series.startMs, series.endMs, width)
          : [],
      renderedPointCount: plottedPoints.length,
    }
  }, [series, width, rangeMs])

  const hoverPoint =
    hoverX !== null ? findNearestPlottedPoint(layout.plottedPoints, hoverX) : null
  const hasChart = layout.plottedPoints.length > 0 && series.points.length > 0
  const hoverLeftPercent =
    hoverPoint && width > 0
      ? Math.min(88, Math.max(12, (hoverPoint.x / width) * 100))
      : 50

  const handleMouseMove = (event: MouseEvent<SVGSVGElement>) => {
    const svg = svgRef.current
    if (!svg) return
    const rect = svg.getBoundingClientRect()
    if (rect.width <= 0) return
    const localX = (event.clientX - rect.left) * (width / rect.width)
    setHoverX(localX)
  }

  return (
    <div
      ref={ref}
      className="relative min-w-0"
      data-point-count={hasChart ? layout.renderedPointCount : 0}
      data-chart-height={layout.height}
    >
      <div className="flex items-center justify-between gap-3">
        <h3 className="flex items-center gap-1.5 text-[11px] font-medium text-slate-300">
          <span className="h-1.5 w-1.5 rounded-full" style={{ backgroundColor: color }} aria-hidden="true" />
          {title}
        </h3>
        <div className="font-mono text-sm font-semibold text-slate-100">{latestText}</div>
      </div>

      {!hasChart ? (
        <div
          className="mt-2 flex items-center justify-center rounded-md border border-dashed border-slate-800 bg-slate-950/20 px-3 text-center text-[11px] text-slate-500"
          style={{ height: CHART_HEIGHT }}
        >
          {samples.length === 0
            ? 'Waiting for browser-session samples…'
            : 'No numeric samples in the selected range'}
        </div>
      ) : (
        <div className="relative mt-1.5">
          <svg
            ref={svgRef}
            width={width}
            height={layout.height}
            viewBox={`0 0 ${width} ${layout.height}`}
            role="img"
            aria-label={`${title} rolling time-series chart within ${Math.round(rangeMs / 60000)} minutes`}
            className="block w-full select-none"
            onMouseMove={handleMouseMove}
            onMouseLeave={() => setHoverX(null)}
          >
            <defs>
              <linearGradient id={gradientId} x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stopColor={color} stopOpacity="0.26" />
                <stop offset="100%" stopColor={color} stopOpacity="0" />
              </linearGradient>
            </defs>
            {layout.ticks.map((tick, index) => {
              const y = layout.yFor(tick)
              return (
                <g key={`${tick}-${index}`}>
                  <line
                    x1={layout.margin.left}
                    x2={width - layout.margin.right}
                    y1={y}
                    y2={y}
                    stroke="#1e293b"
                    strokeWidth={1}
                    strokeDasharray={index === 0 ? undefined : '2 4'}
                  />
                  <text
                    x={layout.margin.left - 6}
                    y={y + 3}
                    textAnchor="end"
                    fontSize="9"
                    fill="#64748b"
                    fontFamily="ui-monospace, SFMono-Regular, Menlo, monospace"
                  >
                    {formatAxis(tick)}
                  </text>
                </g>
              )
            })}

            {layout.timeTicks.map((timestampMs, index) => {
              const isLast = index === layout.timeTicks.length - 1
              const x =
                layout.margin.left +
                ((timestampMs - layout.startMs) / Math.max(1, rangeMs)) * layout.innerWidth
              return (
                <text
                  key={`${timestampMs}-${index}`}
                  x={x}
                  y={layout.height - 7}
                  textAnchor={index === 0 ? 'start' : isLast ? 'end' : 'middle'}
                  fontSize="9"
                  fill="#64748b"
                  fontFamily="ui-monospace, SFMono-Regular, Menlo, monospace"
                >
                  {formatAxisTime(timestampMs, rangeMs)}
                </text>
              )
            })}

            {layout.segments.map((segment, index) =>
              segment.length >= 2 ? (
                <g key={`segment-${index}`}>
                  <polygon
                    points={`${segment.map((point) => `${point.x},${point.y}`).join(' ')} ${segment[segment.length - 1]!.x},${layout.height - layout.margin.bottom} ${segment[0]!.x},${layout.height - layout.margin.bottom}`}
                    fill={`url(#${gradientId})`}
                    stroke="none"
                  />
                  <polyline
                    points={segment.map((point) => `${point.x},${point.y}`).join(' ')}
                    fill="none"
                    stroke={color}
                    strokeWidth="1.5"
                    strokeLinecap="round"
                    strokeLinejoin="round"
                  />
                </g>
              ) : (
                <circle
                  key={`point-${segment[0]!.timestampMs}`}
                  cx={segment[0]!.x}
                  cy={segment[0]!.y}
                  r="2"
                  fill={color}
                />
              ),
            )}

            {layout.plottedPoints.length > 0 ? (
              <circle
                cx={layout.plottedPoints[layout.plottedPoints.length - 1]!.x}
                cy={layout.plottedPoints[layout.plottedPoints.length - 1]!.y}
                r="2.4"
                fill={color}
                stroke="#0b111b"
                strokeWidth="1.5"
              />
            ) : null}

            {hoverPoint ? (
              <circle
                cx={hoverPoint.x}
                cy={hoverPoint.y}
                r="3.5"
                fill={color}
                stroke="#f8fafc"
                strokeWidth="1.2"
              />
            ) : null}
          </svg>

          {hoverPoint ? (
            <div
              className="pointer-events-none absolute top-1 z-10 -translate-x-1/2 rounded border border-slate-700 bg-slate-950/95 px-2 py-1 text-[11px] shadow-lg"
              style={{ left: `${hoverLeftPercent}%` }}
              role="status"
            >
              <div className="whitespace-nowrap font-mono text-slate-400">
                {formatTimestampUtc(new Date(hoverPoint.timestampMs))}
              </div>
              <div className="mt-0.5 whitespace-nowrap font-mono text-slate-100">
                {formatValue(hoverPoint.value)}
              </div>
            </div>
          ) : null}
        </div>
      )}
    </div>
  )
}
