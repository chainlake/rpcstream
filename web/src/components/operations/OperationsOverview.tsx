import { SlidersHorizontal } from 'lucide-react'
import type { StatusResponse } from '../../api/types'
import type { HistorySample } from '../../lib/history'
import { Card } from '../common/Card'
import { CheckpointProgress } from './CheckpointProgress'
import { RPCHealth } from './RPCHealth'
import { StorageActivity } from './StorageActivity'

interface OperationsOverviewProps {
  status: StatusResponse
  samples?: HistorySample[]
}

export function OperationsOverview({ status, samples = [] }: OperationsOverviewProps) {
  return (
    <Card
      title="Operations Overview"
      icon={SlidersHorizontal}
      iconClassName="text-sky-400"
      contentClassName="p-0 sm:p-0"
    >
      <div className="flex flex-1 flex-col divide-y divide-slate-800/60">
        <RPCHealth rpc={status.rpc} samples={samples} />
        <StorageActivity sink={status.sink} samples={samples} />
        <CheckpointProgress status={status} samples={samples} />
      </div>
    </Card>
  )
}
