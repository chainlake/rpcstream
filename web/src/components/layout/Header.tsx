import { Activity, AlertTriangle, Clock, RefreshCw } from 'lucide-react'
import type { ConnectionState, StatusResponse } from '../../api/types'
import { formatClockUtc } from '../../lib/format'
import { classifyHeartbeat, parseTimestampMs } from '../../lib/history'
import { connectionMeta, runtimeStateMeta, type Tone } from '../../lib/status'

interface HeaderProps {
  status: StatusResponse | null
  connection: ConnectionState
  stale: boolean
  pollIntervalMs: number
}

const runtimeToneClasses: Record<Tone, string> = {
  green: 'border-emerald-500/40 bg-emerald-500/10 text-emerald-300',
  blue: 'border-sky-500/40 bg-sky-500/10 text-sky-300',
  amber: 'border-amber-500/40 bg-amber-500/10 text-amber-300',
  slate: 'border-slate-700 bg-slate-800/60 text-slate-300',
  red: 'border-rose-500/40 bg-rose-500/10 text-rose-300',
  violet: 'border-violet-500/40 bg-violet-500/10 text-violet-300',
}

const dotToneClasses: Record<Tone, string> = {
  green: 'bg-emerald-400',
  blue: 'bg-sky-400',
  amber: 'bg-amber-400',
  slate: 'bg-slate-400',
  red: 'bg-rose-400',
  violet: 'bg-violet-400',
}

const connectionToneClasses: Record<Tone, string> = {
  green: 'border-emerald-500/30 bg-emerald-500/5 text-emerald-300',
  blue: 'border-sky-500/30 bg-sky-500/5 text-sky-300',
  amber: 'border-amber-500/30 bg-amber-500/5 text-amber-300',
  slate: 'border-slate-700 bg-slate-800/40 text-slate-400',
  red: 'border-rose-500/30 bg-rose-500/5 text-rose-300',
  violet: 'border-violet-500/30 bg-violet-500/5 text-violet-300',
}

function titleCase(value: string | undefined | null): string {
  if (!value) return '—'
  return value.charAt(0).toUpperCase() + value.slice(1)
}

function Divider() {
  return <span className="hidden h-6 w-px bg-slate-800/80 sm:block" aria-hidden="true" />
}

function formatRefreshInterval(ms: number): string {
  const seconds = ms / 1000
  return `${Number.isInteger(seconds) ? seconds : seconds.toFixed(1)}s`
}

export function Header({ status, connection, stale, pollIntervalMs }: HeaderProps) {
  const api = connectionMeta(connection)
  const statusMs = parseTimestampMs(status?.timestamp)
  const heartbeat =
    status && statusMs !== null ? classifyHeartbeat(status, statusMs) : 'unknown'
  const runningActive = status?.runtime.state === 'running' && status.runtime.runner_active
  const runtime = runtimeStateMeta(status?.runtime.state)

  let runtimeTone: Tone = runtime.tone
  if (runningActive && connection === 'connected' && !stale) {
    if (heartbeat === 'warning') runtimeTone = 'amber'
    else if (heartbeat === 'unknown') runtimeTone = 'slate'
  }
  const runtimeLabel = (runtime.label || 'Unknown').toUpperCase()
  const liveHeartbeat =
    status !== null &&
    status.runtime.state === 'running' &&
    status.runtime.runner_active &&
    connection === 'connected' &&
    !stale &&
    heartbeat === 'healthy'
  const stalled =
    runningActive && connection === 'connected' && !stale && heartbeat === 'warning'

  const chainLabel = status
    ? `${titleCase(status.pipeline.chain)} ${titleCase(status.pipeline.network)}`
    : 'Chain unavailable'
  const chainId = status?.pipeline.chain_id
  const mode = status?.pipeline.mode

  return (
    <header className="flex flex-wrap items-center gap-x-3 gap-y-2 rounded-xl border border-slate-800/70 bg-[#0b111b] px-3.5 py-2.5">
      <div className="flex items-center gap-2.5">
        <div className="flex h-8 w-8 items-center justify-center rounded-lg border border-sky-500/40 bg-sky-500/15">
          <Activity className="h-4 w-4 text-sky-400" aria-hidden="true" />
        </div>
        <div>
          <div className="text-[15px] font-semibold leading-tight tracking-tight text-slate-100">
            RPCStream
          </div>
          <div className="text-[10px] leading-tight text-slate-500">Web Console</div>
        </div>
      </div>

      <Divider />

      <div
        className="flex items-center gap-1.5 text-xs font-medium text-slate-200"
        title={chainId ? `Chain ID ${chainId}` : 'Chain identity'}
      >
        <span className="capitalize">{chainLabel}</span>
      </div>

      <Divider />

      <span className="text-xs text-slate-400" title="Pipeline mode">
        {mode ? titleCase(mode) : '—'}
      </span>

      <div className="ml-auto flex flex-wrap items-center gap-x-3 gap-y-2">
        <div
          className={`inline-flex items-center gap-2 rounded-full border px-3 py-1 font-mono text-[11px] font-semibold uppercase tracking-wider ${runtimeToneClasses[runtimeTone]}`}
          title="Ingestion runtime lifecycle state (separate from API connectivity)"
          data-runtime-health={heartbeat}
        >
          <span
            className={`h-2 w-2 rounded-full ${dotToneClasses[runtimeTone]} ${
              liveHeartbeat ? 'heartbeat-dot' : ''
            }`}
            data-breathing={liveHeartbeat ? 'true' : 'false'}
            aria-hidden="true"
          />
          {runtimeLabel}
          {stalled ? (
            <span className="inline-flex items-center gap-1 rounded border border-amber-500/40 bg-amber-500/15 px-1.5 py-0.5 font-sans text-[10px] font-medium normal-case tracking-normal text-amber-300">
              <AlertTriangle className="h-3 w-3" aria-hidden="true" />
              STALLED
            </span>
          ) : null}
          {stale ? (
            <span className="inline-flex items-center gap-1 rounded border border-amber-500/40 bg-amber-500/15 px-1.5 py-0.5 font-sans text-[10px] font-medium normal-case tracking-normal text-amber-300">
              <AlertTriangle className="h-3 w-3" aria-hidden="true" />
              STALE
            </span>
          ) : null}
        </div>

        <div
          className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-1 text-[11px] font-medium ${connectionToneClasses[api.tone]}`}
          title="HTTP Status API connection state (independent of ingestion progress)"
        >
          <span className={`h-1.5 w-1.5 rounded-full ${dotToneClasses[api.tone]}`} aria-hidden="true" />
          {api.label}
        </div>

        <Divider />

        <span className="inline-flex items-center gap-1.5 text-[11px] text-slate-500">
          <Clock className="h-3.5 w-3.5 text-slate-500" aria-hidden="true" />
          Updated{' '}
          <span className="font-mono text-slate-300">
            {status ? formatClockUtc(status.timestamp) : '—'}
          </span>
        </span>

        <span
          className="inline-flex items-center gap-1.5 text-[11px] text-emerald-300/90"
          title={`Auto-refresh every ${formatRefreshInterval(pollIntervalMs)}`}
        >
          <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
          Auto-refresh: On
        </span>

        {status?.runtime.error ? (
          <span
            className="inline-flex items-center gap-1 text-[11px] text-rose-300"
            title="Runtime reported an error; raw internal details are not exposed"
          >
            <AlertTriangle className="h-3.5 w-3.5" aria-hidden="true" />
            Runtime error
          </span>
        ) : null}
      </div>
    </header>
  )
}
