import type { RPCStatus, SinkStatus, StatusResponse } from '../api/types'
import type { HeartbeatStatus } from './history'

export type Tone = 'green' | 'blue' | 'amber' | 'slate' | 'red' | 'violet'

export interface BadgeMeta {
  label: string
  tone: Tone
}

const runtimeMeta: Record<string, BadgeMeta> = {
  starting: { label: 'Starting', tone: 'blue' },
  running: { label: 'Running', tone: 'green' },
  stopping: { label: 'Stopping', tone: 'amber' },
  stopped: { label: 'Stopped', tone: 'slate' },
  completed: { label: 'Completed', tone: 'green' },
  error: { label: 'Error', tone: 'red' },
  unknown: { label: 'Unknown', tone: 'slate' },
}

export function runtimeStateMeta(state: string | null | undefined): BadgeMeta {
  if (!state) return { label: 'Unknown', tone: 'slate' }
  return runtimeMeta[state] ?? { label: state, tone: 'slate' }
}

export function connectionMeta(connection: 'connecting' | 'connected' | 'disconnected'): BadgeMeta {
  switch (connection) {
    case 'connected':
      return { label: 'API Connected', tone: 'green' }
    case 'connecting':
      return { label: 'API Connecting', tone: 'blue' }
    case 'disconnected':
      return { label: 'API Disconnected', tone: 'red' }
  }
}

export function sinkStateMeta(state: string | null | undefined): BadgeMeta {
  switch (state) {
    case 'buffering':
      return { label: 'Buffering', tone: 'blue' }
    case 'flushing':
      return { label: 'Flushing', tone: 'amber' }
    case 'flush_failed':
      return { label: 'Flush failed / retry pending', tone: 'red' }
    case 'idle':
      return { label: 'Idle', tone: 'slate' }
    case null:
    case undefined:
    case '':
      return { label: 'Unknown', tone: 'slate' }
    default:
      return { label: state, tone: 'slate' }
  }
}

export function breakerStateMeta(state: string | null | undefined): BadgeMeta {
  switch (state) {
    case 'closed':
      return { label: 'Closed', tone: 'green' }
    case 'half_open':
      return { label: 'Half-open', tone: 'amber' }
    case 'open':
      return { label: 'Open', tone: 'red' }
    case null:
    case undefined:
    case '':
      return { label: 'Unknown', tone: 'slate' }
    default:
      return { label: state, tone: 'slate' }
  }
}

export function capabilityLabel(capability: string | null | undefined): string {
  switch (capability) {
    case 'micro_batch':
      return 'Micro-batch'
    case 'none':
      return 'None'
    case 'unknown':
      return 'Unknown'
    case null:
    case undefined:
    case '':
      return 'Unknown'
    default:
      return capability
  }
}

export type HealthLevel = 'healthy' | 'warning' | 'failed' | 'unknown'

export function deriveFlushHealth(sink: SinkStatus): HealthLevel {
  if (!sink.supported || sink.capability !== 'micro_batch' || !sink.flush) return 'unknown'
  const flush = sink.flush
  if (sink.state === 'flush_failed') return 'failed'
  if (flush.successful_flush_batches === 0 && flush.failed_flush_batches > 0) return 'failed'
  if (flush.failed_flush_batches > 0) return 'warning'
  if (flush.successful_flush_batches > 0) return 'healthy'
  return 'unknown'
}

export function flushHealthMeta(level: HealthLevel): BadgeMeta {
  switch (level) {
    case 'healthy':
      return { label: 'Healthy', tone: 'green' }
    case 'warning':
      return { label: 'Warning', tone: 'amber' }
    case 'failed':
      return { label: 'Failed', tone: 'red' }
    case 'unknown':
      return { label: 'Unknown', tone: 'slate' }
  }
}

export function storageActivityMeta(level: HealthLevel): BadgeMeta {
  switch (level) {
    case 'healthy':
      return { label: 'Normal', tone: 'green' }
    case 'warning':
      return { label: 'Warning', tone: 'amber' }
    case 'failed':
      return { label: 'Failed', tone: 'red' }
    case 'unknown':
      return { label: 'Unknown', tone: 'slate' }
  }
}

export function deriveRPCHealth(rpc: RPCStatus): HealthLevel {
  if (
    rpc.breaker_state === null &&
    rpc.current_limit === null &&
    rpc.inflight === null &&
    rpc.tripped === null
  ) {
    return 'unknown'
  }
  if (rpc.tripped === true || rpc.breaker_state === 'open') return 'failed'
  if (rpc.breaker_state === 'half_open') return 'warning'
  if (rpc.breaker_state === 'closed') return 'healthy'
  return 'unknown'
}

export function rpcHealthMeta(level: HealthLevel): BadgeMeta {
  switch (level) {
    case 'healthy':
      return { label: 'Healthy', tone: 'green' }
    case 'warning':
      return { label: 'Warning', tone: 'amber' }
    case 'failed':
      return { label: 'Failed', tone: 'red' }
    case 'unknown':
      return { label: 'Unknown', tone: 'slate' }
  }
}

export function deriveCheckpointHealth(
  status: StatusResponse,
  heartbeat: HeartbeatStatus,
): HealthLevel {
  if (status.progress.commit_watermark === null) return 'unknown'
  if (heartbeat === 'error') return 'failed'
  if (heartbeat === 'warning') return 'warning'
  if (heartbeat === 'healthy') return 'healthy'
  return 'unknown'
}

export function checkpointHealthMeta(level: HealthLevel): BadgeMeta {
  switch (level) {
    case 'healthy':
      return { label: 'Up to date', tone: 'green' }
    case 'warning':
      return { label: 'Delayed', tone: 'amber' }
    case 'failed':
      return { label: 'Failed', tone: 'red' }
    case 'unknown':
      return { label: 'Unknown', tone: 'slate' }
  }
}
