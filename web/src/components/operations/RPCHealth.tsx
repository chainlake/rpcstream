import { Radio } from 'lucide-react'
import type { RPCStatus } from '../../api/types'
import { formatInteger } from '../../lib/format'
import type { HistorySample } from '../../lib/history'
import { deriveRPCHealth, rpcHealthMeta, type Tone } from '../../lib/status'
import { Sparkline } from '../charts/Sparkline'

interface RPCHealthProps {
  rpc: RPCStatus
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

const rpcAccessor = (sample: HistorySample) => sample.rpcInflight ?? sample.rpcLimit ?? null

export function RPCHealth({ rpc, samples = [] }: RPCHealthProps) {
  const level = deriveRPCHealth(rpc)
  const meta = rpcHealthMeta(level)
  const detail = [
    `Limit ${formatInteger(rpc.current_limit)}`,
    `Inflight ${formatInteger(rpc.inflight)}`,
    `Breaker ${rpc.breaker_state ?? '—'}`,
    `Tripped ${rpc.tripped === null ? '—' : rpc.tripped ? 'Yes' : 'No'}`,
  ].join(' · ')

  return (
    <div className="flex flex-1 items-center justify-between gap-3 px-4 py-3" title={detail}>
      <div className="flex min-w-0 items-center gap-3">
        <Radio className="h-4 w-4 shrink-0 text-sky-400" aria-hidden="true" />
        <div className="min-w-0">
          <div className="text-xs font-medium text-slate-200">RPC Health</div>
          <div className={`mt-0.5 text-[11px] font-medium ${toneText[meta.tone]}`}>
            {meta.label}
          </div>
        </div>
      </div>
      <Sparkline samples={samples} accessor={rpcAccessor} color="#34d399" width={64} height={20} />
    </div>
  )
}
