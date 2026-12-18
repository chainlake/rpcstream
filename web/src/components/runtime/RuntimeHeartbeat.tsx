import { useMemo, useState } from 'react'
import { Activity, ChevronDown } from 'lucide-react'
import type { StatusResponse } from '../../api/types'
import {
  formatClockUtc,
  formatDurationMs,
  formatElapsed,
  formatInteger,
  formatTimestampUtc,
} from '../../lib/format'
import { parseTimestampMs } from '../../lib/history'
import {
  TIMELINE_RANGES,
  type RuntimeEvent,
  type RuntimeEventKind,
  type TimelineRangeId,
} from '../../lib/runtimeEvents'
import { layoutTimelineMarkers, selectTimelineTicks } from '../../lib/timeline'
import { useElementWidth } from '../../hooks/useElementWidth'
import { RuntimeSummary } from './RuntimeSummary'

interface RuntimeHeartbeatProps {
  events: RuntimeEvent[]
  status: StatusResponse
}

const eventColors: Record<RuntimeEventKind, string> = {
  commit_watermark_advanced: '#34d399',
  parquet_flush_succeeded: '#38bdf8',
  parquet_flush_failed: '#fb7185',
}

const eventTitles: Record<RuntimeEventKind, string> = {
  commit_watermark_advanced: 'Commit watermark advanced',
  parquet_flush_succeeded: 'Parquet flush succeeded',
  parquet_flush_failed: 'Parquet flush failed',
}

const legendItems: Array<{ kind: RuntimeEventKind | 'none'; label: string; color: string }> = [
  { kind: 'commit_watermark_advanced', label: 'Commit watermark advanced', color: '#34d399' },
  { kind: 'parquet_flush_succeeded', label: 'Parquet flush succeeded', color: '#38bdf8' },
  { kind: 'parquet_flush_failed', label: 'Flush failed', color: '#fb7185' },
  { kind: 'none', label: 'No event', color: '#475569' },
]

function formatTimelineTick(timestampMs: number): string {
  const date = new Date(timestampMs)
  const hh = String(date.getUTCHours()).padStart(2, '0')
  const mm = String(date.getUTCMinutes()).padStart(2, '0')
  return `${hh}:${mm}`
}

function EventTooltip({ event }: { event: RuntimeEvent }) {
  const color = eventColors[event.kind]
  return (
    <div className="min-w-[170px] max-w-[240px] rounded-lg border border-slate-700 bg-[#0b111b]/95 px-3 py-2 text-[11px] shadow-xl backdrop-blur">
      <div className="flex items-center gap-1.5 text-[10px] font-mono text-slate-400">
        <span className="h-2 w-2 rounded-full" style={{ backgroundColor: color }} aria-hidden="true" />
        {formatClockUtc(new Date(event.timestampMs))}
      </div>
      <div className="mt-1 flex items-center gap-1.5 font-medium text-slate-100">
        <span className="h-1.5 w-1.5 rounded-full" style={{ backgroundColor: color }} aria-hidden="true" />
        {eventTitles[event.kind]}
      </div>
      <div className="mt-1.5 space-y-0.5 font-mono text-[11px] text-slate-300">
        {event.kind === 'commit_watermark_advanced' ? (
          <>
            <div>
              Block: {formatInteger(event.previousWatermark)} → {formatInteger(event.newWatermark)}
            </div>
            {event.elapsedSincePreviousMs !== null && event.elapsedSincePreviousMs !== undefined ? (
              <div>Elapsed: {formatElapsed(event.elapsedSincePreviousMs)}</div>
            ) : null}
            {event.watermarkDelta !== null && event.watermarkDelta !== undefined && event.watermarkDelta > 1 ? (
              <div>Advanced: {formatInteger(event.watermarkDelta)} positions</div>
            ) : null}
          </>
        ) : null}
        {event.kind === 'parquet_flush_succeeded' ? (
          <>
            {event.batches !== null && event.batches !== undefined && event.batches > 1 ? (
              <div>Batches: {formatInteger(event.batches)}</div>
            ) : null}
            {event.rowsFlushed !== null && event.rowsFlushed !== undefined ? (
              <div>Rows: {formatInteger(event.rowsFlushed)}</div>
            ) : null}
            {event.filesCreated !== null && event.filesCreated !== undefined ? (
              <div>Files: {formatInteger(event.filesCreated)}</div>
            ) : null}
            {event.durationMs !== null && event.durationMs !== undefined ? (
              <div>{event.batches && event.batches > 1 ? 'Last duration' : 'Duration'}: {formatDurationMs(event.durationMs)}</div>
            ) : null}
          </>
        ) : null}
        {event.kind === 'parquet_flush_failed' ? (
          <>
            {event.batches !== null && event.batches !== undefined ? (
              <div>Failed batches: {formatInteger(event.batches)}</div>
            ) : null}
            {event.errorMessage ? <div className="break-words">Error: {event.errorMessage}</div> : null}
          </>
        ) : null}
      </div>
    </div>
  )
}

export function RuntimeHeartbeat({ events, status }: RuntimeHeartbeatProps) {
  const { ref, width } = useElementWidth<HTMLDivElement>(960)
  const [rangeId, setRangeId] = useState<TimelineRangeId>('10m')
  const [hoveredId, setHoveredId] = useState<string | null>(null)
  const [pinnedId, setPinnedId] = useState<string | null>(null)

  const range = TIMELINE_RANGES.find((item) => item.id === rangeId) ?? TIMELINE_RANGES[0]
  const referenceMs =
    parseTimestampMs(status.timestamp) ??
    (events.length > 0 ? events[events.length - 1]!.timestampMs : 0)
  const startMs = referenceMs - range.durationMs
  const markers = useMemo(
    () => layoutTimelineMarkers(events, startMs, referenceMs, width),
    [events, startMs, referenceMs, width],
  )
  const ticks = useMemo(
    () => selectTimelineTicks(startMs, referenceMs, width),
    [startMs, referenceMs, width],
  )
  const activeId = hoveredId ?? pinnedId
  const activeMarker = markers.find((marker) => marker.event.id === activeId) ?? null

  const togglePin = (id: string) => {
    setPinnedId((existing) => (existing === id ? null : id))
  }

  return (
    <section className="rounded-xl border border-slate-800/70 bg-[#0b111b] px-4 py-3 sm:px-5">
      <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
        <div className="flex items-center gap-2">
          <Activity className="h-4 w-4 text-emerald-400" aria-hidden="true" />
          <h2 className="text-sm font-semibold tracking-tight text-slate-100">Runtime Heartbeat</h2>
        </div>
        <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-[11px] text-slate-400">
          {legendItems.map((item) => (
            <span key={item.label} className="inline-flex items-center gap-1.5">
              <span
                className="h-2 w-2 rounded-full"
                style={{ backgroundColor: item.color }}
                aria-hidden="true"
              />
              {item.label}
            </span>
          ))}
        </div>
        <div className="relative ml-auto">
          <select
            aria-label="Heartbeat time range"
            value={rangeId}
            onChange={(event) => setRangeId(event.target.value as TimelineRangeId)}
            className="appearance-none rounded-full border border-slate-700/80 bg-slate-900/60 py-1 pl-3 pr-7 text-[11px] text-slate-300 outline-none hover:border-slate-600 focus:border-sky-500"
          >
            {TIMELINE_RANGES.map((item) => (
              <option key={item.id} value={item.id} className="bg-slate-900 text-slate-200">
                {item.label}
              </option>
            ))}
          </select>
          <ChevronDown
            className="pointer-events-none absolute right-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-slate-500"
            aria-hidden="true"
          />
        </div>
      </div>

      <div ref={ref} className="relative mt-1 h-[118px] w-full select-none">
        <div
          className="absolute left-0 right-0 top-[76px] h-px bg-slate-800/90"
          aria-hidden="true"
        />
        {ticks.map((tickMs, index) => {
          const x = Math.max(
            0,
            Math.min(width, ((tickMs - startMs) / Math.max(1, referenceMs - startMs)) * width),
          )
          const isFirst = index === 0
          const isLast = index === ticks.length - 1
          return (
            <div key={tickMs} className="absolute top-0" style={{ left: `${x}px` }}>
              <div
                className="absolute left-0 top-[76px] h-2 w-px -translate-x-1/2 bg-slate-700/80"
                aria-hidden="true"
              />
              <div
                className={`absolute top-[91px] whitespace-nowrap font-mono text-[10px] text-slate-500 ${
                  isFirst ? '' : isLast ? '-translate-x-full' : '-translate-x-1/2'
                }`}
                title={`${formatTimestampUtc(new Date(tickMs))} (UTC)`}
              >
                {formatTimelineTick(tickMs)}
              </div>
            </div>
          )
        })}

        {markers.map(({ event, x }, index) => {
          const color = eventColors[event.kind]
          const isLatest = index === markers.length - 1
          const isActive = activeId === event.id
          const label = `${eventTitles[event.kind]} at ${formatClockUtc(
            new Date(event.timestampMs),
          )}`
          return (
            <button
              key={event.id}
              type="button"
              data-event-marker="true"
              data-event-kind={event.kind}
              data-event-timestamp={event.timestampMs}
              aria-label={label}
              aria-pressed={pinnedId === event.id}
              className="absolute top-[56px] z-10 flex h-[38px] w-5 -translate-x-1/2 items-center justify-center rounded bg-transparent p-0 outline-none focus-visible:ring-2 focus-visible:ring-sky-400/70"
              style={{ left: `${x}px` }}
              onMouseEnter={() => setHoveredId(event.id)}
              onMouseLeave={() => setHoveredId((current) => (current === event.id ? null : current))}
              onFocus={() => setHoveredId(event.id)}
              onBlur={() => setHoveredId((current) => (current === event.id ? null : current))}
              onClick={() => togglePin(event.id)}
            >
              <span
                className={`block h-[28px] w-[5px] rounded-[2.5px] transition-transform duration-150 ${
                  isActive ? 'scale-y-110 ring-1 ring-white/30' : ''
                }`}
                style={{
                  backgroundColor: color,
                  boxShadow: isLatest
                    ? `0 0 12px ${color}`
                    : isActive
                      ? `0 0 8px ${color}`
                      : undefined,
                }}
              />
            </button>
          )
        })}

        {activeMarker ? (
          <div
            className="pointer-events-none absolute top-0 z-20 -translate-x-1/2"
            role="tooltip"
            data-event-tooltip={activeMarker.event.kind}
            style={{
              left: `${Math.min(Math.max(118, activeMarker.x), Math.max(118, width - 118))}px`,
            }}
          >
            <EventTooltip event={activeMarker.event} />
          </div>
        ) : null}
      </div>

      <RuntimeSummary status={status} />
    </section>
  )
}
