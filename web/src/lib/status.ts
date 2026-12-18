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
