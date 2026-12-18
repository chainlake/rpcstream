import { Activity, AlertTriangle, CheckCircle2, Clock, Database } from 'lucide-react'
import type { StatusResponse } from '../../api/types'
import { formatRelativeTime } from '../../lib/format'
import { classifyHeartbeat, parseTimestampMs } from '../../lib/history'
import {
  checkpointHealthMeta,
  deriveCheckpointHealth,
  deriveFlushHealth,
  flushHealthMeta,
  type Tone,
} from '../../lib/status'

interface RuntimeSummaryProps {
  status: StatusResponse
}

const valueToneClasses: Record<Tone, string> = {
  green: 'text-emerald-400',
  blue: 'text-sky-400',
  amber: 'text-amber-400',
  slate: 'text-slate-300',
  red: 'text-rose-400',
  violet: 'text-violet-400',
}

interface SummaryItemProps {
  icon: typeof Activity
  iconClass: string
  label: string
  value: string
  valueClass?: string
  suffix?: string
  suffixClass?: string
  title?: string
  divider?: boolean
}

function SummaryItem({
  icon: Icon,
  iconClass,
  label,
  value,
  valueClass = 'text-slate-200',
  suffix,
  suffixClass = 'text-amber-300',
  title,
  divider = false,
}: SummaryItemProps) {
  return (
    <div
      className={`flex min-w-0 items-center gap-2 ${
        divider ? 'sm:border-l sm:border-slate-800/70 sm:pl-4' : ''
      }`}
      data-summary-item={label}
      title={title}
    >
      <Icon className={`h-4 w-4 shrink-0 ${iconClass}`} aria-hidden="true" />
      <div className="min-w-0">
        <span className="text-[10px] text-slate-500">{label}</span>{' '}
        <span className={`font-mono text-[11px] font-medium ${valueClass}`}>{value}</span>
        {suffix ? (
          <span className={`ml-1.5 text-[10px] font-medium uppercase tracking-wide ${suffixClass}`}>
            {suffix}
          </span>
        ) : null}
      </div>
    </div>
  )
}

export function RuntimeSummary({ status }: RuntimeSummaryProps) {
  const referenceMs = parseTimestampMs(status.timestamp) ?? 0
  const heartbeat =
    referenceMs > 0 ? classifyHeartbeat(status, referenceMs) : 'unknown'
  const runtimeState = status.runtime.state
  const runningActive = runtimeState === 'running' && status.runtime.runner_active

  const runtimeLabel = runtimeState.toUpperCase()
  let runtimeTone: Tone = 'slate'
  if (runtimeState === 'running') {
    if (!status.runtime.runner_active) {
      runtimeTone = 'slate'
    } else if (heartbeat === 'healthy') {
      runtimeTone = 'green'
    } else if (heartbeat === 'warning' || heartbeat === 'error') {
      runtimeTone = heartbeat === 'error' ? 'red' : 'amber'
    } else {
      runtimeTone = 'amber'
    }
  } else if (runtimeState === 'starting') runtimeTone = 'blue'
  else if (runtimeState === 'stopping') runtimeTone = 'amber'
  else if (runtimeState === 'completed') runtimeTone = 'green'
  else if (runtimeState === 'error') runtimeTone = 'red'

  const flushLevel = deriveFlushHealth(status.sink)
  const flushMeta = flushHealthMeta(flushLevel)
  const checkpointLevel = deriveCheckpointHealth(status, heartbeat)
  const checkpointMeta = checkpointHealthMeta(checkpointLevel)
  const lastWatermark = formatRelativeTime(status.progress.last_watermark_advance_at, referenceMs)
  const lastFlush = status.sink.flush
    ? formatRelativeTime(status.sink.flush.last_successful_flush_at, referenceMs)
    : '—'
  const stalled = runningActive && heartbeat === 'warning'

  return (
    <div className="mt-3 flex flex-wrap items-center gap-x-5 gap-y-2.5 border-t border-slate-800/60 pt-3 text-xs">
      <SummaryItem
        icon={Activity}
        iconClass={valueToneClasses[runtimeTone]}
        label="Runtime"
        value={runtimeLabel}
        valueClass={valueToneClasses[runtimeTone]}
        suffix={stalled ? 'STALLED' : undefined}
        title={
          runningActive
            ? 'Healthy runtime requires running state, active runner, API connection and recent real ingestion progress (90s warning threshold).'
            : undefined
        }
      />
      <SummaryItem
        icon={Clock}
        iconClass="text-slate-500"
        label="Last watermark advance"
        value={lastWatermark}
        valueClass={heartbeat === 'warning' ? 'text-amber-300' : 'text-slate-300'}
        title="Based on progress.last_watermark_advance_at; stale threshold is 90s."
        divider
      />
      <SummaryItem
        icon={Database}
        iconClass="text-sky-400"
        label="Last Parquet flush"
        value={lastFlush}
        valueClass="text-slate-300"
        title="Based on sink.flush.last_successful_flush_at"
        divider
      />
      <SummaryItem
        icon={flushLevel === 'healthy' ? CheckCircle2 : AlertTriangle}
        iconClass={valueToneClasses[flushMeta.tone]}
        label="Flush status"
        value={flushMeta.label}
        valueClass={valueToneClasses[flushMeta.tone]}
        title={`Storage capability: ${status.sink.capability}; checkpoint health: ${checkpointMeta.label}`}
        divider
      />
    </div>
  )
}
