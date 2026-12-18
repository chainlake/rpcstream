import { Activity, AlertTriangle, Clock } from 'lucide-react'
import type { ConnectionState, StatusResponse } from '../../api/types'
import { formatClockUtc } from '../../lib/format'
import { connectionMeta, runtimeStateMeta } from '../../lib/status'
import { Badge } from '../common/Badge'

interface HeaderProps {
  status: StatusResponse | null
  connection: ConnectionState
  stale: boolean
  pollIntervalMs: number
}

function formatRefreshInterval(ms: number): string {
  const seconds = ms / 1000
  return `${Number.isInteger(seconds) ? seconds : seconds.toFixed(1)}s`
}

export function Header({ status, connection, stale, pollIntervalMs }: HeaderProps) {
  const runtimeBadge = status
    ? runtimeStateMeta(status.runtime.state)
    : { label: 'Runtime Unknown', tone: 'slate' as const }
  const apiBadge = connectionMeta(connection)
  const chainLabel = status
    ? `${status.pipeline.chain} / ${status.pipeline.network}`
    : 'Chain unavailable'
  const chainId = status?.pipeline.chain_id

  return (
    <header className="rounded-lg border border-slate-800/80 bg-[#0c121c] px-4 py-4 sm:px-5">
      <div className="flex flex-col gap-4 lg:flex-row lg:items-start lg:justify-between">
        <div className="min-w-0">
          <div className="flex flex-wrap items-center gap-3">
            <div className="flex h-9 w-9 items-center justify-center rounded-md border border-emerald-500/30 bg-emerald-500/10">
              <Activity className="h-5 w-5 text-emerald-400" aria-hidden="true" />
            </div>
            <div>
              <div className="flex flex-wrap items-center gap-2">
                <h1 className="text-lg font-semibold tracking-tight text-slate-100">RPCStream</h1>
                <Badge tone="slate">Web Console</Badge>
              </div>
              <p className="mt-1 text-xs text-slate-500">
                Internal runtime observability · read-only
              </p>
            </div>
          </div>
          <div className="mt-3 flex flex-wrap items-center gap-x-3 gap-y-1 text-sm text-slate-300">
            <span className="font-medium capitalize">{chainLabel}</span>
            {chainId ? (
              <span className="font-mono text-xs text-slate-500">chain ID {chainId}</span>
            ) : null}
            {status?.pipeline.sink ? (
              <span className="font-mono text-xs text-slate-500">sink: {status.pipeline.sink}</span>
            ) : null}
          </div>
        </div>

        <div className="flex flex-col items-start gap-3 lg:items-end">
          <div className="flex flex-wrap items-center gap-2">
            <Badge tone={runtimeBadge.tone} dot title="Ingestion runtime lifecycle state">
              {runtimeBadge.label}
            </Badge>
            {stale ? (
              <Badge tone="amber" title="The last API request failed; displayed metrics are stale">
                <AlertTriangle className="h-3 w-3" aria-hidden="true" />
                Stale data
              </Badge>
            ) : null}
            <Badge tone={apiBadge.tone} dot title="HTTP API connection state">
              {apiBadge.label}
            </Badge>
          </div>
          <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-slate-400">
            <span className="inline-flex items-center gap-1.5">
              <Clock className="h-3.5 w-3.5 text-slate-500" aria-hidden="true" />
              Updated{' '}
              <span className="font-mono text-slate-300">
                {status ? formatClockUtc(status.timestamp) : '—'}
              </span>
            </span>
            <span className="font-mono text-slate-500">
              Auto-refresh: {formatRefreshInterval(pollIntervalMs)}
            </span>
          </div>
        </div>
      </div>
    </header>
  )
}
