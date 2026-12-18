import { SlidersHorizontal } from 'lucide-react'
import type { PipelineStatus } from '../../api/types'
import { EMPTY_VALUE, formatBytes, formatDurationMs, formatInteger } from '../../lib/format'
import { Card } from '../common/Card'
import { KeyValue } from '../common/KeyValue'

interface PipelineConfigProps {
  pipeline: PipelineStatus
  embedded?: boolean
}

export function PipelineConfig({ pipeline, embedded = false }: PipelineConfigProps) {
  const content = (
    <>
      <dl className="grid gap-4 sm:grid-cols-2">
        <KeyValue label="Pipeline Name" value={pipeline.name || EMPTY_VALUE} mono />
        <KeyValue label="Chain" value={pipeline.chain || EMPTY_VALUE} />
        <KeyValue label="Network" value={pipeline.network || EMPTY_VALUE} />
        <KeyValue label="Chain ID" value={pipeline.chain_id || EMPTY_VALUE} mono />
        <KeyValue label="Mode" value={pipeline.mode || EMPTY_VALUE} mono />
        <KeyValue label="Sink Type" value={pipeline.sink || EMPTY_VALUE} mono />
        <KeyValue
          label="Engine Concurrency"
          value={formatInteger(pipeline.engine_concurrency)}
          hint="0 means adaptive concurrency driven by the scheduler"
          mono
        />
        <KeyValue
          label="RPC Max Inflight"
          value={formatInteger(pipeline.rpc_max_inflight)}
          mono
        />
        <KeyValue
          label="Flush Interval"
          value={formatDurationMs(pipeline.flush_interval_ms)}
          mono
        />
        <KeyValue
          label="Target File Size"
          value={formatBytes(pipeline.target_file_size_bytes)}
          mono
        />
        <KeyValue
          label="Maximum File Size"
          value={formatBytes(pipeline.max_file_size_bytes)}
          mono
        />
        <div className="min-w-0 sm:col-span-2">
          <dt className="text-[11px] font-medium uppercase tracking-wider text-slate-500">
            Configured Entities
          </dt>
          <dd className="mt-1.5 flex flex-wrap gap-1.5">
            {pipeline.entities.length === 0 ? (
              <span className="text-sm text-slate-400">{EMPTY_VALUE}</span>
            ) : (
              pipeline.entities.map((entity) => (
                <span
                  key={entity}
                  className="rounded border border-slate-700 bg-slate-800/50 px-2 py-0.5 font-mono text-xs text-slate-300"
                >
                  {entity}
                </span>
              ))
            )}
          </dd>
        </div>
      </dl>
      <p className="mt-4 text-xs text-slate-500">
        Only sanitized configuration fields are shown. RPC URLs, credentials, environment variables,
        filesystem paths and raw pipeline YAML are never exposed.
      </p>
    </>
  )
  if (embedded) return <div>{content}</div>
  return (
    <Card
      title="Pipeline Configuration"
      subtitle="Sanitized runtime configuration from the internal status API"
      icon={SlidersHorizontal}
    >
      {content}
    </Card>
  )
}
