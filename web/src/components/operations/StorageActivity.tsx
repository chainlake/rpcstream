import { Database } from 'lucide-react'
import type { SinkStatus } from '../../api/types'
import { formatCompactNumber, formatInteger } from '../../lib/format'
import type { HistorySample } from '../../lib/history'
import { deriveFlushHealth, storageActivityMeta, type Tone } from '../../lib/status'
import { Sparkline } from '../charts/Sparkline'

interface StorageActivityProps {
  sink: SinkStatus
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

const storageAccessor = (sample: HistorySample) => sample.bufferedRows ?? null

export function StorageActivity({ sink, samples = [] }: StorageActivityProps) {
  const level = deriveFlushHealth(sink)
  const meta = storageActivityMeta(level)
  const flush = sink.flush
  const buffer = sink.buffer
  const detail = !sink.supported || sink.capability !== 'micro_batch'
    ? `Capability ${sink.capability || 'unknown'}`
    : [
        buffer ? `Buffered ${formatCompactNumber(buffer.total_buffered_rows)} rows` : null,
        flush ? `Flush ${formatInteger(flush.successful_flush_batches)} ok` : null,
        flush && flush.failed_flush_batches > 0
          ? `${formatInteger(flush.failed_flush_batches)} failed`
          : null,
      ]
        .filter(Boolean)
        .join(' · ')

  return (
    <div
      className="flex flex-1 items-center justify-between gap-3 px-4 py-3"
      title={
        sink.supported && sink.capability === 'micro_batch'
          ? `${detail} · state ${sink.state ?? 'unknown'} · estimated buffered payload ${formatInteger(
              buffer?.estimated_buffered_bytes ?? 0,
            )} bytes (not process RAM)`
          : `Micro-batch metrics unavailable for this sink · capability ${sink.capability || 'unknown'}`
      }
    >
      <div className="flex min-w-0 items-center gap-3">
        <Database className="h-4 w-4 shrink-0 text-sky-400" aria-hidden="true" />
        <div className="min-w-0">
          <div className="text-xs font-medium text-slate-200">Storage Activity</div>
          <div className={`mt-0.5 text-[11px] font-medium ${toneText[meta.tone]}`}>
            {meta.label}
          </div>
        </div>
      </div>
      <Sparkline samples={samples} accessor={storageAccessor} color="#38bdf8" width={64} height={20} />
    </div>
  )
}
