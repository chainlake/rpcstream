export type RuntimeState =
  | 'starting'
  | 'running'
  | 'stopping'
  | 'stopped'
  | 'completed'
  | 'error'

export interface LifecycleSnapshot {
  state: RuntimeState
  mode: string
  stage: string
  started_at: string | null
  updated_at: string | null
  tracker_initialized: boolean
  runner_active: boolean
  shutdown_requested: boolean
  interrupted: boolean
  error: string | null
}

export interface PipelineStatus {
  name: string
  chain: string
  network: string
  chain_id: string | null
  mode: string
  sink: string
  entities: string[]
  engine_concurrency: number
  rpc_max_inflight: number
  flush_interval_ms: number
  target_file_size_bytes: number
  max_file_size_bytes: number
}

export interface ProgressStatus {
  chain_head: number | null
  commit_watermark: number | null
  lag_blocks: number | null
  failed_gaps: number | null
  pending_completed_cursors: number | null
  last_watermark_advance_at: string | null
}

export interface PerformanceStatus {
  processed_cursors: number
  failed_cursors: number
  processed_rows: number
  blocks_per_second: number | null
  rows_per_second: number | null
  runtime_started_at: string | null
  last_successful_processing_at: string | null
}

export interface RPCStatus {
  current_limit: number | null
  inflight: number | null
  breaker_state: string | null
  tripped: boolean | null
}

export interface EntityBufferSnapshot {
  entity: string
  buffered_rows: number
  estimated_bytes: number
  first_cursor: number | null
  last_cursor: number | null
}

export interface BufferSnapshot {
  total_buffered_rows: number
  estimated_buffered_bytes: number
  entity_count: number
  entities: EntityBufferSnapshot[]
}

export interface FlushPolicySnapshot {
  max_flush_interval_ms: number
  target_file_bytes: number
  max_file_bytes: number
  flush_on_shutdown: boolean
  active_trigger_policy: string
  max_rows?: number
  max_blocks?: number
  max_buffer_records?: number
}

export interface CursorRange {
  first: number
  last: number
}

export interface FlushActivitySnapshot {
  successful_flush_batches: number
  failed_flush_batches: number
  parquet_files_published: number
  rows_flushed: number
  bytes_written: number
  last_successful_flush_at: string | null
  last_flush_duration_ms: number | null
  last_flush_cursor_range: CursorRange | null
  last_flush_error: string | null
}

export interface SinkStatus {
  name?: string
  supported: boolean
  capability: string
  state: string | null
  buffer: BufferSnapshot | null
  policy: FlushPolicySnapshot | null
  flush: FlushActivitySnapshot | null
}

export interface StatusResponse {
  timestamp: string
  runtime: LifecycleSnapshot
  pipeline: PipelineStatus
  progress: ProgressStatus
  performance: PerformanceStatus
  rpc: RPCStatus
  sink: SinkStatus
}

export interface ApiErrorEnvelope {
  error: string
  message: string
  timestamp: string
}

export type ConnectionState = 'connecting' | 'connected' | 'disconnected'
