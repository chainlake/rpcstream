import { TrendingUp } from 'lucide-react'
import type { PipelineStatus, ProgressStatus } from '../../api/types'
import { EMPTY_VALUE, formatCursor, formatInteger, formatTimestampUtc } from '../../lib/format'
import { Card } from '../common/Card'
import { MetricCard } from '../common/MetricCard'

interface ProgressOverviewProps {
  progress: ProgressStatus
  pipeline: PipelineStatus
}

function nullableCursor(value: number | null, formatter = formatCursor): string {
  return value === null ? EMPTY_VALUE : formatter(value)
}

export function ProgressOverview({ progress, pipeline }: ProgressOverviewProps) {
  const lagAccent = progress.lag_blocks !== null && progress.lag_blocks > 0 ? 'amber' : 'default'
  return (
    <Card
      title="Progress Overview"
      subtitle="Observed chain head and durable contiguous commit frontier"
      icon={TrendingUp}
      headerRight={
        <span className="font-mono text-xs text-slate-500">
          {pipeline.chain} · {pipeline.network}
        </span>
      }
    >
      <div className="grid gap-3 sm:grid-cols-3">
        <MetricCard
          label="Chain Head"
          value={nullableCursor(progress.chain_head)}
          accent="blue"
          title={
            progress.chain_head === null
              ? 'Unknown: no chain-head observation yet'
              : 'Latest chain-head position observed by the tracker'
          }
          hint="Latest chain-head position observed by the chain tracker. This is not a local processed cursor."
        />
        <MetricCard
          label="Processed Cursor"
          value={EMPTY_VALUE}
          sublabel="Not exposed by current internal status API"
          title="Highest successfully processed cursor is not available in /api/v1/status"
          hint="The internal status API does not currently expose a processed_cursor field. No value is inferred or substituted."
        />
        <MetricCard
          label="Commit Watermark"
          value={nullableCursor(progress.commit_watermark)}
          accent="green"
          title={
            progress.commit_watermark === null
              ? 'Unknown: no committed watermark yet'
              : 'Contiguous durable commit watermark'
          }
          hint="Durable contiguous commit frontier. This is never derived from chain head or processed cursor counts."
        />
      </div>

      <div className="mt-3 grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
        <MetricCard
          label="Lag Blocks"
          value={formatInteger(progress.lag_blocks)}
          accent={lagAccent}
          title={
            progress.lag_blocks === null
              ? 'Unknown: chain head and commit watermark are not both available'
              : 'max(0, chain_head - commit_watermark)'
          }
        />
        <MetricCard label="Failed Gaps" value={formatInteger(progress.failed_gaps)} />
        <MetricCard
          label="Pending Completed Cursors"
          value={formatInteger(progress.pending_completed_cursors)}
          hint="Out-of-order completed cursors waiting for earlier contiguity"
        />
        <MetricCard
          label="Last Watermark Advancement"
          value={formatTimestampUtc(progress.last_watermark_advance_at)}
        />
      </div>

      <p className="mt-4 text-xs leading-relaxed text-slate-500">
        Chain Head is the latest observed chain position. Processed Cursor is the highest
        successfully processed cursor within the current run and can be ahead of Commit Watermark;
        it is not a contiguous completion frontier. Commit Watermark represents durable contiguous
        commit progress. No watermark is calculated from the other values, and null metrics are
        shown as {EMPTY_VALUE}.
      </p>
    </Card>
  )
}
