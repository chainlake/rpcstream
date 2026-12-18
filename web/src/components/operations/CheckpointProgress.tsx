import { TrendingUp } from 'lucide-react'
import type { StatusResponse } from '../../api/types'
import { formatCompactNumber, formatInteger } from '../../lib/format'
import { classifyHeartbeat, parseTimestampMs, type HistorySample } from '../../lib/history'
import { checkpointHealthMeta, deriveCheckpointHealth, type Tone } from '../../lib/status'
import { Sparkline } from '../charts/Sparkline'

interface CheckpointProgressProps {
  status: StatusResponse
  samples?: HistorySample[]
}

const toneText: Record<Tone, string> = {
  green: 'text-emerald-400',
  blue: 'text-sky-400',
  amber: 'text-amber-400',
  slate: 'text-slate-400',
  red: 'text-rose-400',
  violet: 'text-violet-400',
}

const checkpointAccessor = (sample: HistorySample) => sample.commitWatermark ?? null

export function CheckpointProgress({ status, samples = [] }: CheckpointProgressProps) {
  const referenceMs = parseTimestampMs(status.timestamp) ?? 0
  const heartbeat = referenceMs > 0 ? classifyHeartbeat(status, referenceMs) : 'unknown'
  const level = deriveCheckpointHealth(status, heartbeat)
  const meta = checkpointHealthMeta(level)
  const progress = status.progress
  const detail =
    progress.commit_watermark === null
      ? 'Watermark unavailable'
      : [
          `Lag ${formatInteger(progress.lag_blocks)}`,
          `Gaps ${formatInteger(progress.failed_gaps)}`,
          `Pending ${formatInteger(progress.pending_completed_cursors)}`,
        ].join(' · ')
  return (
    <div
      className="flex flex-1 items-center justify-between gap-3 px-4 py-3"
      title={`${detail} · commit watermark ${formatCompactNumber(
        progress.commit_watermark,
      )} · processed cursor is not exposed by the current status API`}
    >
      <div className="flex min-w-0 items-center gap-3">
        <TrendingUp className="h-4 w-4 shrink-0 text-emerald-400" aria-hidden="true" />
        <div className="min-w-0">
          <div className="text-xs font-medium text-slate-200">Checkpoint Progress</div>
          <div className={`mt-0.5 text-[11px] font-medium ${toneText[meta.tone]}`}>
            {meta.label}
          </div>
        </div>
      </div>
      <Sparkline
        samples={samples}
        accessor={checkpointAccessor}
        color="#34d399"
        width={64}
        height={20}
      />
    </div>
  )
}
