import { Gauge } from 'lucide-react'
import type { PerformanceStatus } from '../../api/types'
import {
  formatInteger,
  formatRate,
  formatTimestampUtc,
} from '../../lib/format'
import { Card } from '../common/Card'
import { MetricCard } from '../common/MetricCard'

interface PerformanceOverviewProps {
  performance: PerformanceStatus
}

function formatRateWithUnit(value: number | null, unit: string): string {
  return value === null ? '—' : `${formatRate(value)} ${unit}`
}

export function PerformanceOverview({ performance }: PerformanceOverviewProps) {
  return (
    <Card
      title="Performance Overview"
      subtitle="Live runner throughput and cumulative counters for the current process"
      icon={Gauge}
    >
      <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
        <MetricCard
          label="Blocks / Second"
          value={formatRateWithUnit(performance.blocks_per_second, 'blocks/s')}
          sublabel="Rolling 10-second window"
          accent="green"
          hint="Rolling-window estimate from runner stats, not cumulative rows divided by uptime. Shown as unavailable until measurable."
        />
        <MetricCard
          label="Rows / Second"
          value={formatRateWithUnit(performance.rows_per_second, 'rows/s')}
          sublabel="Rolling 10-second window"
          accent="green"
          hint="Rolling-window estimate from runner stats, not cumulative rows divided by uptime."
        />
        <MetricCard
          label="Processed Cursors"
          value={formatInteger(performance.processed_cursors)}
          hint="Successfully processed cursors in the current run"
        />
        <MetricCard
          label="Failed Cursors"
          value={formatInteger(performance.failed_cursors)}
          accent={performance.failed_cursors > 0 ? 'red' : 'default'}
          hint="Cursors that failed processing in the current run"
        />
        <MetricCard
          label="Processed Rows"
          value={formatInteger(performance.processed_rows)}
          hint="Rows acknowledged through the runner processing path in this process; storage rows may still be buffered until flushed"
        />
        <MetricCard
          label="Runtime Started At"
          value={formatTimestampUtc(performance.runtime_started_at)}
        />
        <MetricCard
          label="Last Successful Processing"
          value={formatTimestampUtc(performance.last_successful_processing_at)}
        />
      </div>
      <p className="mt-3 text-xs text-slate-500">
        Rates are rolling-window estimates (10-second window, 500 ms buckets) from the backend.
        Unavailable rates are shown as — rather than zero.
      </p>
    </Card>
  )
}
