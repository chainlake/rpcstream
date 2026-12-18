import { useState } from 'react'
import { TrendingUp } from 'lucide-react'
import type { StatusResponse } from '../../api/types'
import { formatCompactNumber, formatInteger, formatRate } from '../../lib/format'
import { HISTORY_RANGES, type HistoryRangeId, type HistorySample } from '../../lib/history'
import { Card } from '../common/Card'
import { MetricChart } from './MetricChart'

interface LivePerformanceProps {
  status: StatusResponse
  samples: HistorySample[]
}

const blocksAccessor = (sample: HistorySample) => sample.blocksPerSecond
const rowsAccessor = (sample: HistorySample) => sample.rowsPerSecond
const lagAccessor = (sample: HistorySample) => sample.lagBlocks

function formatRateLatest(value: number | null): string {
  return value === null ? '—' : formatRate(value)
}

function formatRowsLatest(value: number | null): string {
  return value === null ? '—' : formatCompactNumber(value)
}

function formatLagLatest(value: number | null): string {
  return value === null ? '—' : formatInteger(value)
}

export function LivePerformance({ status, samples }: LivePerformanceProps) {
  const [rangeId, setRangeId] = useState<HistoryRangeId>('15m')
  const range = HISTORY_RANGES.find((item) => item.id === rangeId) ?? HISTORY_RANGES[1]!
  const rangeMs = range.durationMs

  return (
    <Card
      title="Live Performance"
      icon={TrendingUp}
      iconClassName="text-sky-400"
      headerRight={
        <div className="flex items-center gap-2">
          <span className="text-[10px] text-slate-600">UTC</span>
          <div
            className="inline-flex rounded-full border border-slate-800/80 bg-slate-900/60 p-0.5"
            role="group"
            aria-label="Chart time range"
          >
            {HISTORY_RANGES.map((item) => (
              <button
                key={item.id}
                type="button"
                aria-pressed={item.id === rangeId}
                onClick={() => setRangeId(item.id)}
                className={`rounded-full px-2 py-0.5 font-mono text-[10px] font-medium tracking-wide transition-colors ${
                  item.id === rangeId
                    ? 'bg-sky-600 text-white'
                    : 'text-slate-500 hover:text-slate-300'
                }`}
              >
                {item.label}
              </button>
            ))}
          </div>
        </div>
      }
    >
      <div className="space-y-3">
        <MetricChart
          title="Blocks / s"
          samples={samples}
          rangeMs={rangeMs}
          accessor={blocksAccessor}
          latestValue={status.performance.blocks_per_second}
          formatValue={(value) => (value === null ? '—' : `${formatRate(value)} blocks/s`)}
          formatLatest={formatRateLatest}
          formatAxis={(value) => formatRate(value)}
          color="#22c55e"
        />
        <MetricChart
          title="Rows / s"
          samples={samples}
          rangeMs={rangeMs}
          accessor={rowsAccessor}
          latestValue={status.performance.rows_per_second}
          formatValue={(value) =>
            value === null ? '—' : `${formatCompactNumber(value)} rows/s`
          }
          formatLatest={formatRowsLatest}
          formatAxis={(value) => formatCompactNumber(value)}
          color="#38bdf8"
        />
        <MetricChart
          title="Blockchain Lag"
          samples={samples}
          rangeMs={rangeMs}
          accessor={lagAccessor}
          latestValue={status.progress.lag_blocks}
          formatValue={(value) => (value === null ? '—' : `${formatInteger(value)} blocks`)}
          formatLatest={formatLagLatest}
          formatAxis={(value) => formatInteger(value)}
          color="#a78bfa"
        />
      </div>
    </Card>
  )
}
