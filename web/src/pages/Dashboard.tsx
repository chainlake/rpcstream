import { ConnectionError, LoadingState, StaleBanner } from '../components/common/StatePanels'
import { LivePerformance } from '../components/charts/LivePerformance'
import { DetailsSection } from '../components/details/DetailsSection'
import { Header } from '../components/layout/Header'
import { KeyMetrics } from '../components/metrics/KeyMetrics'
import { OperationsOverview } from '../components/operations/OperationsOverview'
import { RuntimeHeartbeat } from '../components/runtime/RuntimeHeartbeat'
import { POLL_INTERVAL_MS, useRuntimeStatus } from '../hooks/useRuntimeStatus'

export function Dashboard() {
  const { status, connection, error, lastSuccessAt, samples, events } = useRuntimeStatus()
  const stale = status !== null && connection === 'disconnected'

  return (
    <div className="min-h-screen bg-[#070b12] text-slate-200 antialiased">
      <div className="mx-auto max-w-[1600px] px-4 py-3 sm:px-6 lg:px-8">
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
          <main className="mt-3 space-y-3.5">
            <RuntimeHeartbeat events={events} status={status} />
            <div className="grid gap-3.5 lg:grid-cols-[minmax(0,1fr)_minmax(0,1.35fr)_minmax(0,0.9fr)]">
              <KeyMetrics status={status} samples={samples} />
              <LivePerformance status={status} samples={samples} />
              <OperationsOverview status={status} samples={samples} />
            </div>
            <DetailsSection status={status} />
          </main>
        ) : null}
      </div>
    </div>
  )
}
