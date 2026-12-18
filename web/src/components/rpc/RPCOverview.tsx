import { Radio } from 'lucide-react'
import type { RPCStatus } from '../../api/types'
import { formatInteger } from '../../lib/format'
import { breakerStateMeta } from '../../lib/status'
import { Badge } from '../common/Badge'
import { Card } from '../common/Card'
import { MetricCard } from '../common/MetricCard'

interface RPCOverviewProps {
  rpc: RPCStatus
}

export function RPCOverview({ rpc }: RPCOverviewProps) {
  const breaker = breakerStateMeta(rpc.breaker_state)
  return (
    <Card
      title="RPC Runtime"
      subtitle="Adaptive scheduler admission and circuit-breaker state"
      icon={Radio}
    >
      <div className="grid gap-3 sm:grid-cols-2">
        <MetricCard
          label="Current Concurrency Limit"
          value={formatInteger(rpc.current_limit)}
          hint="Current adaptive scheduler concurrency limit"
        />
        <MetricCard
          label="Inflight Requests"
          value={formatInteger(rpc.inflight)}
          hint="RPC requests currently executing"
        />
        <MetricCard
          label="Circuit Breaker State"
          value={
            <Badge tone={breaker.tone} dot>
              {breaker.label}
            </Badge>
          }
        />
        <MetricCard
          label="Tripped"
          value={
            rpc.tripped === null ? (
              <Badge tone="slate">Unknown</Badge>
            ) : (
              <Badge tone={rpc.tripped ? 'red' : 'green'} dot>
                {rpc.tripped ? 'Tripped' : 'Not tripped'}
              </Badge>
            )
          }
          accent={rpc.tripped === true ? 'red' : 'default'}
        />
      </div>
      <p className="mt-3 text-xs text-slate-500">
        Read-only scheduler state. Endpoint URLs and credentials are not part of this API.
      </p>
    </Card>
  )
}
