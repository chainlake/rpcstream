import { ConnectionError, LoadingState, StaleBanner } from '../components/common/StatePanels'
import { Header } from '../components/layout/Header'
import { PerformanceOverview } from '../components/performance/PerformanceOverview'
import { PipelineConfig } from '../components/pipeline/PipelineConfig'
import { ProgressOverview } from '../components/progress/ProgressOverview'
import { RPCOverview } from '../components/rpc/RPCOverview'
import { RuntimeOverview } from '../components/runtime/RuntimeOverview'
import { EntityBufferTable } from '../components/storage/EntityBufferTable'
import { MicroBatchOverview } from '../components/storage/MicroBatchOverview'
import { POLL_INTERVAL_MS, useRuntimeStatus } from '../hooks/useRuntimeStatus'

export function Dashboard() {
  const { status, connection, error, lastSuccessAt } = useRuntimeStatus()
  const stale = status !== null && connection === 'disconnected'
  const microBatchSupported =
    status !== null && status.sink.supported && status.sink.capability === 'micro_batch'

  return (
    <div className="min-h-screen bg-[#070b12] text-slate-200 antialiased">
      <div className="mx-auto max-w-[1600px] px-4 py-4 sm:px-6 lg:px-8 lg:py-6">
        <Header
          status={status}
          connection={connection}
          stale={stale}
          pollIntervalMs={POLL_INTERVAL_MS}
        />

        {stale ? <StaleBanner lastSuccessAt={lastSuccessAt} error={error} /> : null}

        {status === null && connection === 'connecting' ? <LoadingState /> : null}

        {status === null && connection === 'disconnected' ? (
          <ConnectionError error={error} lastSuccessAt={lastSuccessAt} />
        ) : null}

        {status !== null ? (
          <main className="mt-5 space-y-5">
            <RuntimeOverview runtime={status.runtime} />
            <ProgressOverview progress={status.progress} pipeline={status.pipeline} />
            <PerformanceOverview performance={status.performance} />
            <MicroBatchOverview sink={status.sink} />
            {microBatchSupported ? <EntityBufferTable buffer={status.sink.buffer} /> : null}
            <div className="grid gap-5 xl:grid-cols-2">
              <RPCOverview rpc={status.rpc} />
              <PipelineConfig pipeline={status.pipeline} />
            </div>
            <footer className="flex flex-wrap items-center justify-between gap-2 border-t border-slate-800/60 pt-4 text-[11px] text-slate-600">
              <span>
                Read-only observability console · Internal API{' '}
                <span className="font-mono text-slate-500">/api/v1/status</span>
              </span>
              <span className="font-mono">UTC timestamps · Auto-refresh 1.5s</span>
            </footer>
          </main>
        ) : null}
      </div>
    </div>
  )
}
