import type {
  ApiErrorEnvelope,
  BufferSnapshot,
  CursorRange,
  EntityBufferSnapshot,
  FlushActivitySnapshot,
  FlushPolicySnapshot,
  LifecycleSnapshot,
  PerformanceStatus,
  PipelineStatus,
  ProgressStatus,
  RPCStatus,
  RuntimeState,
  SinkStatus,
  StatusResponse,
} from './types'

export const STATUS_ENDPOINT = '/api/v1/status'

export class ApiError extends Error {
  readonly status: number | undefined
  readonly code: string

  constructor(message: string, options: { status?: number; code?: string } = {}) {
    super(message)
    this.name = 'ApiError'
    this.status = options.status
    this.code = options.code ?? 'api_error'
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function invalid(path: string): never {
  throw new ApiError(`Invalid API response field: ${path}`, { code: 'invalid_response' })
}

function record(value: unknown, path: string): Record<string, unknown> {
  if (!isRecord(value)) invalid(path)
  return value
}

function stringField(obj: Record<string, unknown>, key: string, path: string): string {
  const value = obj[key]
  if (typeof value !== 'string') invalid(`${path}.${key}`)
  return value
}

function optionalStringField(obj: Record<string, unknown>, key: string, path: string): string | null {
  const value = obj[key]
  if (value === null) return null
  if (typeof value !== 'string') invalid(`${path}.${key}`)
  return value
}

function booleanField(obj: Record<string, unknown>, key: string, path: string): boolean {
  const value = obj[key]
  if (typeof value !== 'boolean') invalid(`${path}.${key}`)
  return value
}

function optionalBooleanField(obj: Record<string, unknown>, key: string, path: string): boolean | null {
  const value = obj[key]
  if (value === null) return null
  if (typeof value !== 'boolean') invalid(`${path}.${key}`)
  return value
}

function numberField(obj: Record<string, unknown>, key: string, path: string): number {
  const value = obj[key]
  if (typeof value !== 'number' || !Number.isFinite(value)) invalid(`${path}.${key}`)
  return value
}

function optionalNumberField(obj: Record<string, unknown>, key: string, path: string): number | null {
  const value = obj[key]
  if (value === null) return null
  if (typeof value !== 'number' || !Number.isFinite(value)) invalid(`${path}.${key}`)
  return value
}

function optionalNumberOrUndefined(obj: Record<string, unknown>, key: string, path: string): number | undefined {
  if (!(key in obj) || obj[key] === undefined) return undefined
  return numberField(obj, key, path)
}

const runtimeStates: readonly RuntimeState[] = [
  'starting',
  'running',
  'stopping',
  'stopped',
  'completed',
  'error',
]

function isRuntimeState(value: string): value is RuntimeState {
  return (runtimeStates as readonly string[]).includes(value)
}

function parseLifecycle(value: unknown): LifecycleSnapshot {
  const obj = record(value, 'runtime')
  const state = stringField(obj, 'state', 'runtime')
  if (!isRuntimeState(state)) invalid('runtime.state')
  return {
    state,
    mode: stringField(obj, 'mode', 'runtime'),
    stage: stringField(obj, 'stage', 'runtime'),
    started_at: optionalStringField(obj, 'started_at', 'runtime'),
    updated_at: optionalStringField(obj, 'updated_at', 'runtime'),
    tracker_initialized: booleanField(obj, 'tracker_initialized', 'runtime'),
    runner_active: booleanField(obj, 'runner_active', 'runtime'),
    shutdown_requested: booleanField(obj, 'shutdown_requested', 'runtime'),
    interrupted: booleanField(obj, 'interrupted', 'runtime'),
    error: optionalStringField(obj, 'error', 'runtime'),
  }
}

function parsePipeline(value: unknown): PipelineStatus {
  const obj = record(value, 'pipeline')
  const entitiesRaw = obj['entities']
  if (!Array.isArray(entitiesRaw) || !entitiesRaw.every((item) => typeof item === 'string')) {
    invalid('pipeline.entities')
  }
  return {
    name: stringField(obj, 'name', 'pipeline'),
    chain: stringField(obj, 'chain', 'pipeline'),
    network: stringField(obj, 'network', 'pipeline'),
    chain_id: optionalStringField(obj, 'chain_id', 'pipeline'),
    mode: stringField(obj, 'mode', 'pipeline'),
    sink: stringField(obj, 'sink', 'pipeline'),
    entities: entitiesRaw,
    engine_concurrency: numberField(obj, 'engine_concurrency', 'pipeline'),
    rpc_max_inflight: numberField(obj, 'rpc_max_inflight', 'pipeline'),
    flush_interval_ms: numberField(obj, 'flush_interval_ms', 'pipeline'),
    target_file_size_bytes: numberField(obj, 'target_file_size_bytes', 'pipeline'),
    max_file_size_bytes: numberField(obj, 'max_file_size_bytes', 'pipeline'),
  }
}

function parseProgress(value: unknown): ProgressStatus {
  const obj = record(value, 'progress')
  return {
    chain_head: optionalNumberField(obj, 'chain_head', 'progress'),
    commit_watermark: optionalNumberField(obj, 'commit_watermark', 'progress'),
    lag_blocks: optionalNumberField(obj, 'lag_blocks', 'progress'),
    failed_gaps: optionalNumberField(obj, 'failed_gaps', 'progress'),
    pending_completed_cursors: optionalNumberField(obj, 'pending_completed_cursors', 'progress'),
    last_watermark_advance_at: optionalStringField(obj, 'last_watermark_advance_at', 'progress'),
  }
}

function parsePerformance(value: unknown): PerformanceStatus {
  const obj = record(value, 'performance')
  return {
    processed_cursors: numberField(obj, 'processed_cursors', 'performance'),
    failed_cursors: numberField(obj, 'failed_cursors', 'performance'),
    processed_rows: numberField(obj, 'processed_rows', 'performance'),
    blocks_per_second: optionalNumberField(obj, 'blocks_per_second', 'performance'),
    rows_per_second: optionalNumberField(obj, 'rows_per_second', 'performance'),
    runtime_started_at: optionalStringField(obj, 'runtime_started_at', 'performance'),
    last_successful_processing_at: optionalStringField(
      obj,
      'last_successful_processing_at',
      'performance',
    ),
  }
}

function parseRPC(value: unknown): RPCStatus {
  const obj = record(value, 'rpc')
  return {
    current_limit: optionalNumberField(obj, 'current_limit', 'rpc'),
    inflight: optionalNumberField(obj, 'inflight', 'rpc'),
    breaker_state: optionalStringField(obj, 'breaker_state', 'rpc'),
    tripped: optionalBooleanField(obj, 'tripped', 'rpc'),
  }
}

function parseEntityBuffer(value: unknown, index: number): EntityBufferSnapshot {
  const path = `sink.buffer.entities[${index}]`
  const obj = record(value, path)
  return {
    entity: stringField(obj, 'entity', path),
    buffered_rows: numberField(obj, 'buffered_rows', path),
    estimated_bytes: numberField(obj, 'estimated_bytes', path),
    first_cursor: optionalNumberField(obj, 'first_cursor', path),
    last_cursor: optionalNumberField(obj, 'last_cursor', path),
  }
}

function parseBuffer(value: unknown): BufferSnapshot {
  const obj = record(value, 'sink.buffer')
  const entitiesRaw = obj['entities']
  if (!Array.isArray(entitiesRaw)) invalid('sink.buffer.entities')
  return {
    total_buffered_rows: numberField(obj, 'total_buffered_rows', 'sink.buffer'),
    estimated_buffered_bytes: numberField(obj, 'estimated_buffered_bytes', 'sink.buffer'),
    entity_count: numberField(obj, 'entity_count', 'sink.buffer'),
    entities: entitiesRaw.map((item, index) => parseEntityBuffer(item, index)),
  }
}

function parsePolicy(value: unknown): FlushPolicySnapshot {
  const obj = record(value, 'sink.policy')
  const out: FlushPolicySnapshot = {
    max_flush_interval_ms: numberField(obj, 'max_flush_interval_ms', 'sink.policy'),
    target_file_bytes: numberField(obj, 'target_file_bytes', 'sink.policy'),
    max_file_bytes: numberField(obj, 'max_file_bytes', 'sink.policy'),
    flush_on_shutdown: booleanField(obj, 'flush_on_shutdown', 'sink.policy'),
    active_trigger_policy: stringField(obj, 'active_trigger_policy', 'sink.policy'),
  }
  const maxRows = optionalNumberOrUndefined(obj, 'max_rows', 'sink.policy')
  if (maxRows !== undefined) out.max_rows = maxRows
  const maxBlocks = optionalNumberOrUndefined(obj, 'max_blocks', 'sink.policy')
  if (maxBlocks !== undefined) out.max_blocks = maxBlocks
  const maxBufferRecords = optionalNumberOrUndefined(obj, 'max_buffer_records', 'sink.policy')
  if (maxBufferRecords !== undefined) out.max_buffer_records = maxBufferRecords
  return out
}

function parseCursorRange(value: unknown): CursorRange {
  const obj = record(value, 'sink.flush.last_flush_cursor_range')
  return {
    first: numberField(obj, 'first', 'sink.flush.last_flush_cursor_range'),
    last: numberField(obj, 'last', 'sink.flush.last_flush_cursor_range'),
  }
}

function parseFlush(value: unknown): FlushActivitySnapshot {
  const obj = record(value, 'sink.flush')
  const rangeRaw = obj['last_flush_cursor_range']
  return {
    successful_flush_batches: numberField(obj, 'successful_flush_batches', 'sink.flush'),
    failed_flush_batches: numberField(obj, 'failed_flush_batches', 'sink.flush'),
    parquet_files_published: numberField(obj, 'parquet_files_published', 'sink.flush'),
    rows_flushed: numberField(obj, 'rows_flushed', 'sink.flush'),
    bytes_written: numberField(obj, 'bytes_written', 'sink.flush'),
    last_successful_flush_at: optionalStringField(
      obj,
      'last_successful_flush_at',
      'sink.flush',
    ),
    last_flush_duration_ms: optionalNumberField(obj, 'last_flush_duration_ms', 'sink.flush'),
    last_flush_cursor_range: rangeRaw === null ? null : parseCursorRange(rangeRaw),
    last_flush_error: optionalStringField(obj, 'last_flush_error', 'sink.flush'),
  }
}

function parseSink(value: unknown): SinkStatus {
  const obj = record(value, 'sink')
  const out: SinkStatus = {
    supported: booleanField(obj, 'supported', 'sink'),
    capability: stringField(obj, 'capability', 'sink'),
    state: optionalStringField(obj, 'state', 'sink'),
    buffer: obj['buffer'] === null ? null : parseBuffer(obj['buffer']),
    policy: obj['policy'] === null ? null : parsePolicy(obj['policy']),
    flush: obj['flush'] === null ? null : parseFlush(obj['flush']),
  }
  if (typeof obj['name'] === 'string') out.name = obj['name']
  else if (obj['name'] !== undefined && obj['name'] !== null) invalid('sink.name')
  return out
}

export function parseStatusResponse(value: unknown): StatusResponse {
  const obj = record(value, 'response')
  return {
    timestamp: stringField(obj, 'timestamp', 'response'),
    runtime: parseLifecycle(obj['runtime']),
    pipeline: parsePipeline(obj['pipeline']),
    progress: parseProgress(obj['progress']),
    performance: parsePerformance(obj['performance']),
    rpc: parseRPC(obj['rpc']),
    sink: parseSink(obj['sink']),
  }
}

function isAbortError(error: unknown): boolean {
  return (
    (error instanceof DOMException && error.name === 'AbortError') ||
    (error instanceof Error && error.name === 'AbortError')
  )
}

function errorFromEnvelope(value: unknown): ApiErrorEnvelope | null {
  if (!isRecord(value)) return null
  const { error, message, timestamp } = value
  if (typeof error !== 'string' || typeof message !== 'string' || typeof timestamp !== 'string') {
    return null
  }
  return { error, message, timestamp }
}

export async function fetchRuntimeStatus(signal?: AbortSignal): Promise<StatusResponse> {
  let response: Response
  try {
    response = await fetch(STATUS_ENDPOINT, {
      method: 'GET',
      headers: { Accept: 'application/json' },
      cache: 'no-store',
      signal,
    })
  } catch (error) {
    if (isAbortError(error)) throw error
    const message = error instanceof Error ? error.message : 'Network request failed'
    throw new ApiError(message, { code: 'network_error' })
  }

  if (!response.ok) {
    let code = 'http_error'
    let message = `API request failed with HTTP ${response.status}`
    try {
      const body: unknown = await response.json()
      const envelope = errorFromEnvelope(body)
      if (envelope) {
        code = envelope.error
        message = envelope.message
      }
    } catch {
      // Non-JSON error body: keep the status-based fallback message.
    }
    throw new ApiError(message, { status: response.status, code })
  }

  let body: unknown
  try {
    body = await response.json()
  } catch {
    throw new ApiError('Invalid JSON response from RPCStream API', {
      status: response.status,
      code: 'invalid_json',
    })
  }
  return parseStatusResponse(body)
}
