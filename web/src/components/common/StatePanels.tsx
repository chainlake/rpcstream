import { AlertTriangle, LoaderCircle } from 'lucide-react'
import { formatTimestampUtc } from '../../lib/format'

export function LoadingState() {
  return (
    <div
      className="mt-5 rounded-lg border border-slate-800/80 bg-[#0c121c] p-5"
      role="status"
      aria-busy="true"
    >
      <div className="flex items-center gap-2 text-sm font-medium text-slate-200">
        <LoaderCircle className="h-4 w-4 text-sky-400" aria-hidden="true" />
        Connecting to RPCStream API…
      </div>
      <p className="mt-1 text-xs text-slate-500">
        Waiting for the first status snapshot from the backend.
      </p>
      <div className="mt-5 grid gap-3 sm:grid-cols-2 xl:grid-cols-4" aria-hidden="true">
        {Array.from({ length: 4 }, (_, index) => (
          <div
            key={index}
            className="h-20 animate-pulse rounded-md border border-slate-800/70 bg-slate-900/40"
          />
        ))}
      </div>
      <div className="mt-3 h-24 animate-pulse rounded-md border border-slate-800/70 bg-slate-900/30" aria-hidden="true" />
    </div>
  )
}

interface ConnectionErrorProps {
  error: string | null
  lastSuccessAt: Date | null
}

export function ConnectionError({ error, lastSuccessAt }: ConnectionErrorProps) {
  return (
    <div
      className="mt-5 rounded-lg border border-rose-500/30 bg-rose-500/5 p-5"
      role="alert"
    >
      <div className="flex items-start gap-3">
        <AlertTriangle className="mt-0.5 h-5 w-5 shrink-0 text-rose-400" aria-hidden="true" />
        <div>
          <h2 className="text-sm font-semibold text-rose-200">
            Unable to connect to RPCStream API
          </h2>
          <p className="mt-1 text-xs text-rose-200/80">
            No runtime metrics are available yet. Automatic retry is active.
          </p>
          {error ? (
            <p className="mt-2 break-words rounded border border-rose-500/20 bg-slate-950/40 px-2.5 py-1.5 font-mono text-[11px] text-rose-200/90">
              {error}
            </p>
          ) : null}
          <p className="mt-2 text-xs text-slate-400">
            Last successful update:{' '}
            <span className="font-mono">
              {lastSuccessAt ? formatTimestampUtc(lastSuccessAt) : 'Never'}
            </span>
          </p>
        </div>
      </div>
    </div>
  )
}

interface StaleBannerProps {
  lastSuccessAt: Date | null
  error: string | null
}

export function StaleBanner({ lastSuccessAt, error }: StaleBannerProps) {
  return (
    <div
      className="mt-5 flex items-start gap-3 rounded-lg border border-amber-500/35 bg-amber-500/10 px-4 py-3"
      role="status"
    >
      <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0 text-amber-400" aria-hidden="true" />
      <div className="min-w-0 text-xs">
        <div className="flex flex-wrap items-center gap-2">
          <span className="font-semibold uppercase tracking-wider text-amber-300">Stale data</span>
          <span className="text-amber-200/80">
            API request failed; showing the last successful snapshot.
          </span>
        </div>
        <p className="mt-1 text-slate-400">
          Last successful update:{' '}
          <span className="font-mono text-slate-300">
            {lastSuccessAt ? formatTimestampUtc(lastSuccessAt) : 'Never'}
          </span>
          {' · '}Automatic retry is active.
        </p>
        {error ? (
          <p className="mt-1 break-words font-mono text-[11px] text-amber-200/70">{error}</p>
        ) : null}
      </div>
    </div>
  )
}
