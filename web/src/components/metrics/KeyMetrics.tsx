import { Gauge } from 'lucide-react'
import type { StatusResponse } from '../../api/types'
import { formatCompactNumber, formatInteger, formatRate } from '../../lib/format'
import type { HistorySample } from '../../lib/history'
import { Card } from '../common/Card'
import { Sparkline } from '../charts/Sparkline'

interface KeyMetricsProps {
  status: StatusResponse
  samples?: HistorySample[]
}

const blocksAccessor = (sample: HistorySample) => sample.blocksPerSecond
const rowsAccessor = (sample: HistorySample) => sample.rowsPerSecond
const lagAccessor = (sample: HistorySample) => sample.lagBlocks

export function KeyMetrics({ status, samples = [] }: KeyMetricsProps) {
  const buffer = status.sink.buffer
  const flush = status.sink.flush
  const metrics = [
    {
      label: 'Blocks / s',
      value: status.performance.blocks_per_second === null ? '—' : formatRate(status.performance.blocks_per_second),
      tooltip: 'Rolling 60-second window of successful processed cursors',
      accessor: blocksAccessor,
      sparkline: true,
    },
    {
      label: 'Rows / s',
      value:
        status.performance.rows_per_second === null
          ? '—'
          : formatCompactNumber(status.performance.rows_per_second),
      tooltip:
        'Rolling 60-second window of successfully processed rows across enabled entities (ingestion workload, not Kafka message throughput)',
      accessor: rowsAccessor,
      sparkline: true,
    },
    {
      label: 'Blockchain Lag',
      value:
        status.progress.lag_blocks === null
          ? '—'
          : formatInteger(status.progress.lag_blocks),
      tooltip: 'Chain head minus durable commit watermark',
      accessor: lagAccessor,
      sparkline: true,
    },
    {
      label: 'Commit Watermark',
      value:
        status.progress.commit_watermark === null
          ? '—'
          : formatInteger(status.progress.commit_watermark),
      tooltip: 'Durable contiguous commit frontier',
    },
    {
      label: 'Buffered Rows',
      value: buffer ? formatCompactNumber(buffer.total_buffered_rows) : '—',
      tooltip: buffer
        ? `Rows currently buffered for Parquet micro-batch (estimated payload ${formatInteger(
            buffer.estimated_buffered_bytes,
          )} bytes, not process RAM)`
        : 'Micro-batch buffer unavailable for this sink',
    },
    {
      label: 'Successful Flushes',
      value: flush ? formatInteger(flush.successful_flush_batches) : '—',
      tooltip: flush
        ? `Parquet flush batches committed (${formatInteger(
            flush.failed_flush_batches,
          )} failed batches)`
        : 'Micro-batch flush unavailable for this sink',
    },
  ]

  return (
    <Card title="Key Metrics" icon={Gauge} iconClassName="text-sky-400">
      <div className="my-auto grid grid-cols-2 gap-2.5 sm:grid-cols-3">
        {metrics.map((metric) => (
          <div
            key={metric.label}
            title={metric.tooltip}
            className="flex min-h-[68px] flex-col justify-between rounded-md border border-slate-800/70 bg-slate-900/45 px-2.5 py-2"
          >
            <div className="text-[10px] leading-tight text-slate-500">{metric.label}</div>
            <div className="mt-1 flex items-end justify-between gap-1.5">
              <span className="font-mono text-[15px] font-semibold leading-none tracking-tight text-slate-100">
                {metric.value}
              </span>
              {metric.sparkline && metric.accessor ? (
                <Sparkline
                  samples={samples}
                  accessor={metric.accessor}
                  color="#22c55e"
                  width={46}
                  height={22}
                />
              ) : null}
            </div>
          </div>
        ))}
      </div>
    </Card>
  )
}
