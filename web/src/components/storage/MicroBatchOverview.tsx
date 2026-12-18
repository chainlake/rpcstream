import { AlertTriangle, Database } from 'lucide-react'
import type { SinkStatus } from '../../api/types'
import {
  EMPTY_VALUE,
  formatBoolean,
  formatBytes,
  formatCursorRange,
  formatDurationMs,
  formatInteger,
  formatTimestampUtc,
} from '../../lib/format'
import { capabilityLabel, sinkStateMeta } from '../../lib/status'
import { Badge } from '../common/Badge'
import { Card } from '../common/Card'
import { MetricCard } from '../common/MetricCard'

interface MicroBatchOverviewProps {
  sink: SinkStatus
}

function UnavailableLine({ message }: { message: string }) {
  return (
    <div className="rounded-md border border-slate-800 bg-slate-900/30 px-3 py-4 text-sm text-slate-500">
      {message}
    </div>
  )
}

export function MicroBatchOverview({ sink }: MicroBatchOverviewProps) {
  const microBatchSupported = sink.supported && sink.capability === 'micro_batch'
  if (!microBatchSupported) {
    return (
      <Card
        title="Parquet Micro-Batch"
        subtitle="Aggregate buffering, flush activity and flush policy metrics"
        icon={Database}
        headerRight={<Badge tone="slate">{capabilityLabel(sink.capability)}</Badge>}
      >
        <div className="flex flex-col items-center justify-center rounded-md border border-slate-800 bg-slate-900/30 px-4 py-8 text-center">
          <Database className="h-6 w-6 text-slate-500" aria-hidden="true" />
          <p className="mt-3 text-sm font-medium text-slate-200">
            Micro-batch metrics unavailable for this sink
          </p>
          <p className="mt-1 max-w-xl text-xs leading-relaxed text-slate-500">
            The backend reports sink capability{' '}
            <span className="font-mono text-slate-400">{sink.capability || 'unknown'}</span>
            {sink.name ? (
              <>
                {' '}
                for <span className="font-mono text-slate-400">{sink.name}</span>
              </>
            ) : null}
            . Buffer, flush and policy metrics are not fabricated for sinks without micro-batch
            observability.
          </p>
        </div>
      </Card>
    )
  }

  const stateMeta = sinkStateMeta(sink.state)
  return (
    <Card
      title="Parquet Micro-Batch"
      subtitle="Buffer, flush and policy metrics from the storage sink snapshot"
      icon={Database}
      headerRight={
        <div className="flex flex-wrap items-center gap-2">
          <Badge tone="blue">{capabilityLabel(sink.capability)}</Badge>
          <Badge tone={stateMeta.tone} dot>
            {stateMeta.label}
          </Badge>
        </div>
      }
    >
      <div className="space-y-5">
        <section>
          <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-400">Buffer</h3>
          {sink.buffer ? (
            <div className="mt-2 grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
              <MetricCard
                label="Total Buffered Rows"
                value={formatInteger(sink.buffer.total_buffered_rows)}
                hint="Rows currently buffered in memory across entities"
              />
              <MetricCard
                label="Estimated Buffered Bytes"
                value={formatBytes(sink.buffer.estimated_buffered_bytes)}
                sublabel="Estimated buffered payload size, not process RAM"
                hint="Heuristic estimate of buffered payload size. This is not actual process memory usage or RSS."
              />
              <MetricCard
                label="Buffered Entities"
                value={formatInteger(sink.buffer.entity_count)}
                hint="Number of entities currently holding buffered rows"
              />
              <MetricCard
                label="Sink State"
                value={
                  <Badge tone={stateMeta.tone} dot>
                    {stateMeta.label}
                  </Badge>
                }
                hint="buffering, flushing, flush_failed (retry pending) or idle"
              />
            </div>
          ) : (
            <div className="mt-2">
              <UnavailableLine message="Buffer snapshot is not available in this status response." />
            </div>
          )}
        </section>

        <section>
          <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-400">
            Flush Activity
          </h3>
          {sink.flush ? (
            <>
              <div className="mt-2 grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
                <MetricCard
                  label="Successful Flush Batches"
                  value={formatInteger(sink.flush.successful_flush_batches)}
                  accent="green"
                  hint="Committed micro-batch count for this process; updates only after objects are durably published and the checkpoint advances"
                />
                <MetricCard
                  label="Failed Flush Batches"
                  value={formatInteger(sink.flush.failed_flush_batches)}
                  accent={sink.flush.failed_flush_batches > 0 ? 'red' : 'default'}
                />
                <MetricCard
                  label="Parquet Files Published"
                  value={formatInteger(sink.flush.parquet_files_published)}
                />
                <MetricCard
                  label="Rows Flushed"
                  value={formatInteger(sink.flush.rows_flushed)}
                />
                <MetricCard
                  label="Bytes Written"
                  value={formatBytes(sink.flush.bytes_written)}
                />
                <MetricCard
                  label="Last Successful Flush"
                  value={formatTimestampUtc(sink.flush.last_successful_flush_at)}
                />
                <MetricCard
                  label="Last Flush Duration"
                  value={formatDurationMs(sink.flush.last_flush_duration_ms)}
                />
                <MetricCard
                  label="Last Flush Cursor Range"
                  value={formatCursorRange(sink.flush.last_flush_cursor_range)}
                  hint="Cursor range of the last successfully committed batch"
                />
              </div>
              {sink.flush.last_flush_error !== null ? (
                <div className="mt-3 flex items-start gap-2 rounded-md border border-rose-500/30 bg-rose-500/10 px-3 py-2.5 text-xs text-rose-200">
                  <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0 text-rose-400" aria-hidden="true" />
                  <div className="min-w-0">
                    <div className="font-medium uppercase tracking-wider text-rose-300">
                      Last Flush Error
                    </div>
                    <p className="mt-1 break-words font-mono text-[11px] text-rose-200/90">
                      {sink.flush.last_flush_error}
                    </p>
                  </div>
                </div>
              ) : null}
            </>
          ) : (
            <div className="mt-2">
              <UnavailableLine message="Flush activity snapshot is not available in this status response." />
            </div>
          )}
        </section>

        <section>
          <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-400">
            Flush Policy
          </h3>
          {sink.policy ? (
            <div className="mt-2 grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
              <MetricCard
                label="Flush Interval"
                value={formatDurationMs(sink.policy.max_flush_interval_ms)}
                hint="Maximum flush interval for the micro-batch buffer"
              />
              <MetricCard
                label="Target File Size"
                value={formatBytes(sink.policy.target_file_bytes)}
                hint="Preferred Parquet file size / size-based flush trigger"
              />
              <MetricCard
                label="Maximum File Size"
                value={formatBytes(sink.policy.max_file_bytes)}
                hint="Hard per-file size cap"
              />
              <MetricCard
                label="Flush On Shutdown"
                value={formatBoolean(sink.policy.flush_on_shutdown)}
                hint="Whether the sink flushes buffered tail data and advances the checkpoint on shutdown"
              />
              <MetricCard
                label="Active Trigger Policy"
                value={sink.policy.active_trigger_policy || EMPTY_VALUE}
                hint="Configured micro-batch flush triggers reported by the backend"
              />
              <MetricCard
                label="Maximum Buffer Records"
                value={formatInteger(sink.policy.max_buffer_records)}
                hint="Safety cap on total buffered rows"
              />
              {sink.policy.max_rows !== undefined ? (
                <MetricCard
                  label="Max Rows"
                  value={formatInteger(sink.policy.max_rows)}
                />
              ) : null}
              {sink.policy.max_blocks !== undefined ? (
                <MetricCard
                  label="Max Blocks"
                  value={formatInteger(sink.policy.max_blocks)}
                />
              ) : null}
            </div>
          ) : (
            <div className="mt-2">
              <UnavailableLine message="Flush policy snapshot is not available in this status response." />
            </div>
          )}
        </section>
      </div>
    </Card>
  )
}
