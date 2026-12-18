import { Activity, AlertTriangle } from 'lucide-react'
import type { LifecycleSnapshot } from '../../api/types'
import { formatTimestampUtc } from '../../lib/format'
import { runtimeStateMeta } from '../../lib/status'
import { Badge } from '../common/Badge'
import { BoolChip } from '../common/BoolChip'
import { Card } from '../common/Card'
import { KeyValue } from '../common/KeyValue'

interface RuntimeOverviewProps {
  // Accept a broader string so unknown/future lifecycle values render safely.
  runtime: Omit<LifecycleSnapshot, 'state'> & { state: string }
}

export function RuntimeOverview({ runtime }: RuntimeOverviewProps) {
  const meta = runtimeStateMeta(runtime.state)
  return (
    <Card
      title="Runtime Overview"
      subtitle="Ingestion lifecycle reported by the runner, independent of HTTP readiness"
      icon={Activity}
      headerRight={<Badge tone={meta.tone} dot>{meta.label}</Badge>}
    >
      <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <KeyValue label="Runtime State" value={<Badge tone={meta.tone} dot>{meta.label}</Badge>} />
        <KeyValue label="Execution Mode" value={runtime.mode || '—'} mono />
        <KeyValue label="Lifecycle Stage" value={runtime.stage || '—'} mono />
        <KeyValue label="Runtime Started" value={formatTimestampUtc(runtime.started_at)} mono />
      </div>

      <div className="mt-4 flex flex-wrap gap-2 border-t border-slate-800/70 pt-4">
        <BoolChip label="Tracker initialized" value={runtime.tracker_initialized} />
        <BoolChip label="Runner active" value={runtime.runner_active} />
        <BoolChip label="Shutdown requested" value={runtime.shutdown_requested} />
        <BoolChip label="Interrupted" value={runtime.interrupted} />
      </div>

      <div className="mt-4 flex flex-wrap items-center justify-between gap-2 border-t border-slate-800/70 pt-4 text-xs">
        {runtime.error !== null ? (
          <span className="inline-flex items-center gap-2 text-rose-300" role="status">
            <AlertTriangle className="h-4 w-4" aria-hidden="true" />
            Runtime error reported. Raw internal error details are not shown in this console.
          </span>
        ) : (
          <span className="inline-flex items-center gap-2 text-slate-500">
            <span className="h-1.5 w-1.5 rounded-full bg-slate-600" aria-hidden="true" />
            No runtime error reported
          </span>
        )}
        <span className="font-mono text-slate-500">
          State updated: {formatTimestampUtc(runtime.updated_at)}
        </span>
      </div>
    </Card>
  )
}
