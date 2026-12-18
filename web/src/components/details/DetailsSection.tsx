import type { StatusResponse } from '../../api/types'
import {
  formatBoolean,
  formatBytes,
  formatCursorRange,
  formatDurationMs,
  formatInteger,
  formatTimestampUtc,
} from '../../lib/format'
import { capabilityLabel, sinkStateMeta } from '../../lib/status'
import { EntityBufferTable } from '../storage/EntityBufferTable'
import { PipelineConfig } from '../pipeline/PipelineConfig'

interface DetailsSectionProps {
  status: StatusResponse
}

function DetailItem({ label, value }: { label: string; value: string }) {
  return (
    <div className="min-w-0">
      <dt className="text-[10px] uppercase tracking-wider text-slate-500">{label}</dt>
      <dd className="mt-0.5 break-words font-mono text-xs text-slate-300">{value}</dd>
    </div>
  )
}

function DetailGroup({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <section>
      <h3 className="mb-2 text-[11px] font-semibold uppercase tracking-wider text-slate-400">
        {title}
      </h3>
      {children}
    </section>
  )
}

export function DetailsSection({ status }: DetailsSectionProps) {
  const { pipeline, sink, runtime, performance, rpc, progress } = status
  const microBatchSupported = sink.supported && sink.capability === 'micro_batch'
  const buffer = sink.buffer
  const flush = sink.flush
  const policy = sink.policy
  const sinkState = sinkStateMeta(sink.state)

  return (
    <details className="rounded-xl border border-slate-800/70 bg-[#0b111b]">
      <summary className="flex cursor-pointer list-none items-center justify-between gap-3 px-4 py-2.5 text-xs font-medium text-slate-400 select-none hover:text-slate-200">
        <span>Details &amp; Configuration</span>
        <span className="font-mono text-[10px] text-slate-600">
          runtime · operations · pipeline · buffers
        </span>
      </summary>
      <div className="space-y-5 border-t border-slate-800/60 p-4">
        <DetailGroup title="Runtime & Performance Details">
          <dl className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
            <DetailItem label="Lifecycle State" value={runtime.state} />
            <DetailItem label="Execution Mode" value={runtime.mode || '—'} />
            <DetailItem label="Lifecycle Stage" value={runtime.stage || '—'} />
            <DetailItem label="Runtime Started At" value={formatTimestampUtc(runtime.started_at)} />
            <DetailItem label="Tracker Initialized" value={formatBoolean(runtime.tracker_initialized)} />
            <DetailItem label="Runner Active" value={formatBoolean(runtime.runner_active)} />
            <DetailItem label="Shutdown Requested" value={formatBoolean(runtime.shutdown_requested)} />
            <DetailItem label="Interrupted" value={formatBoolean(runtime.interrupted)} />
            <DetailItem label="Runtime Error Reported" value={formatBoolean(runtime.error !== null)} />
            <DetailItem label="State Updated At" value={formatTimestampUtc(runtime.updated_at)} />
            <DetailItem label="Processed Cursors" value={formatInteger(performance.processed_cursors)} />
            <DetailItem label="Failed Cursors" value={formatInteger(performance.failed_cursors)} />
            <DetailItem label="Processed Rows" value={formatInteger(performance.processed_rows)} />
            <DetailItem label="Runtime Started" value={formatTimestampUtc(performance.runtime_started_at)} />
            <DetailItem
              label="Last Successful Processing"
              value={formatTimestampUtc(performance.last_successful_processing_at)}
            />
          </dl>
        </DetailGroup>

        <DetailGroup title="Operations Details">
          <dl className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
            <DetailItem label="RPC Current Limit" value={formatInteger(rpc.current_limit)} />
            <DetailItem label="RPC Inflight" value={formatInteger(rpc.inflight)} />
            <DetailItem label="Circuit Breaker" value={rpc.breaker_state ?? '—'} />
            <DetailItem
              label="Breaker Tripped"
              value={rpc.tripped === null ? '—' : rpc.tripped ? 'Yes' : 'No'}
            />
            <DetailItem label="Sink Capability" value={capabilityLabel(sink.capability)} />
            <DetailItem label="Sink State" value={sink.state ?? sinkState.label} />
            <DetailItem label="Buffered Rows" value={buffer ? formatInteger(buffer.total_buffered_rows) : '—'} />
            <DetailItem
              label="Estimated Buffered Bytes"
              value={buffer ? formatBytes(buffer.estimated_buffered_bytes) : '—'}
            />
            <DetailItem label="Buffered Entities" value={buffer ? formatInteger(buffer.entity_count) : '—'} />
            <DetailItem
              label="Successful Flush Batches"
              value={flush ? formatInteger(flush.successful_flush_batches) : '—'}
            />
            <DetailItem
              label="Failed Flush Batches"
              value={flush ? formatInteger(flush.failed_flush_batches) : '—'}
            />
            <DetailItem
              label="Parquet Files Published"
              value={flush ? formatInteger(flush.parquet_files_published) : '—'}
            />
            <DetailItem label="Rows Flushed" value={flush ? formatInteger(flush.rows_flushed) : '—'} />
            <DetailItem label="Bytes Written" value={flush ? formatBytes(flush.bytes_written) : '—'} />
            <DetailItem
              label="Last Successful Flush"
              value={formatTimestampUtc(flush?.last_successful_flush_at)}
            />
            <DetailItem
              label="Last Flush Duration"
              value={formatDurationMs(flush?.last_flush_duration_ms)}
            />
            <DetailItem
              label="Last Flush Cursor Range"
              value={formatCursorRange(flush?.last_flush_cursor_range)}
            />
            <DetailItem label="Last Flush Error" value={flush?.last_flush_error ?? '—'} />
            <DetailItem label="Chain Head" value={formatInteger(progress.chain_head)} />
            <DetailItem label="Commit Watermark" value={formatInteger(progress.commit_watermark)} />
            <DetailItem
              label="Last Watermark Advance"
              value={formatTimestampUtc(progress.last_watermark_advance_at)}
            />
            <DetailItem label="Failed Gaps" value={formatInteger(progress.failed_gaps)} />
            <DetailItem
              label="Pending Completed Cursors"
              value={formatInteger(progress.pending_completed_cursors)}
            />
          </dl>
        </DetailGroup>

        <DetailGroup title="Pipeline Configuration">
          <PipelineConfig pipeline={pipeline} embedded />
        </DetailGroup>

        {microBatchSupported && buffer ? (
          <DetailGroup title="Per-Entity Buffers">
            <div className="overflow-hidden rounded-md border border-slate-800/70">
              <EntityBufferTable buffer={buffer} embedded />
            </div>
          </DetailGroup>
        ) : null}

        {microBatchSupported && policy ? (
          <DetailGroup title="Storage Flush Policy">
            <dl className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
              <DetailItem label="Flush Interval" value={formatDurationMs(policy.max_flush_interval_ms)} />
              <DetailItem label="Target File Size" value={formatBytes(policy.target_file_bytes)} />
              <DetailItem label="Maximum File Size" value={formatBytes(policy.max_file_bytes)} />
              <DetailItem label="Flush On Shutdown" value={formatBoolean(policy.flush_on_shutdown)} />
              <DetailItem label="Active Trigger Policy" value={policy.active_trigger_policy || '—'} />
              <DetailItem label="Max Buffer Records" value={formatInteger(policy.max_buffer_records)} />
            </dl>
          </DetailGroup>
        ) : null}
      </div>
    </details>
  )
}
