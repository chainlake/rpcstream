import type {
  LifecycleSnapshot,
  PerformanceStatus,
  PipelineStatus,
  ProgressStatus,
  RPCStatus,
  SinkStatus,
  StatusResponse,
} from '../api/types'

export interface StatusOverrides {
  timestamp?: string
  runtime?: Partial<LifecycleSnapshot>
  pipeline?: Partial<PipelineStatus>
  progress?: Partial<ProgressStatus>
  performance?: Partial<PerformanceStatus>
  rpc?: Partial<RPCStatus>
  sink?: Partial<SinkStatus>
}

const baseRuntime: LifecycleSnapshot = {
  state: 'running',
  mode: 'realtime',
  stage: 'runner_running',
  started_at: '2026-12-18T17:35:00.000Z',
  updated_at: '2026-12-18T17:39:59.500Z',
  tracker_initialized: true,
  runner_active: true,
  shutdown_requested: false,
  interrupted: false,
  error: null,
}

const basePipeline: PipelineStatus = {
  name: 'ethereum-mainnet-realtime',
  chain: 'ethereum',
  network: 'mainnet',
  chain_id: '1',
  mode: 'realtime',
  sink: 'parquet_s3',
  entities: ['block', 'log', 'token_transfer', 'transaction'],
  engine_concurrency: 0,
  rpc_max_inflight: 20,
  flush_interval_ms: 300000,
  target_file_size_bytes: 134217728,
  max_file_size_bytes: 536870912,
}

const baseProgress: ProgressStatus = {
  chain_head: 21500000,
  commit_watermark: 21499990,
  lag_blocks: 10,
  failed_gaps: 0,
  pending_completed_cursors: 2,
  last_watermark_advance_at: '2026-12-18T17:39:58.000Z',
}

const basePerformance: PerformanceStatus = {
  processed_cursors: 120,
  failed_cursors: 0,
  processed_rows: 4800,
  blocks_per_second: 1.8,
  rows_per_second: 72,
  runtime_started_at: '2026-12-18T17:35:02.000Z',
  last_successful_processing_at: '2026-12-18T17:39:59.900Z',
}

const baseRPC: RPCStatus = {
  current_limit: 12,
  inflight: 3,
  breaker_state: 'closed',
  tripped: false,
}

const baseSink: SinkStatus = {
  name: 'parquet_s3',
  supported: true,
  capability: 'micro_batch',
  state: 'buffering',
  buffer: {
    total_buffered_rows: 4800,
    estimated_buffered_bytes: 2129920,
    entity_count: 2,
    entities: [
      { entity: 'block', buffered_rows: 120, estimated_bytes: 64000, first_cursor: 21499991, last_cursor: 21500110 },
      { entity: 'log', buffered_rows: 4680, estimated_bytes: 2065920, first_cursor: 21499991, last_cursor: 21500110 },
    ],
  },
  policy: {
    max_flush_interval_ms: 300000,
    target_file_bytes: 134217728,
    max_file_bytes: 536870912,
    flush_on_shutdown: true,
    active_trigger_policy: 'time_interval+target_file_size',
    max_buffer_records: 1000000,
  },
  flush: {
    successful_flush_batches: 4,
    failed_flush_batches: 0,
    parquet_files_published: 8,
    rows_flushed: 45000,
    bytes_written: 18973440,
    last_successful_flush_at: '2026-12-18T17:35:00.000Z',
    last_flush_duration_ms: 842.5,
    last_flush_cursor_range: { first: 21410000, last: 21499990 },
    last_flush_error: null,
  },
}

export function makeStatus(overrides: StatusOverrides = {}): StatusResponse {
  return {
    timestamp: overrides.timestamp ?? '2026-12-18T17:40:00.000Z',
    runtime: { ...baseRuntime, ...overrides.runtime },
    pipeline: { ...basePipeline, ...overrides.pipeline },
    progress: { ...baseProgress, ...overrides.progress },
    performance: { ...basePerformance, ...overrides.performance },
    rpc: { ...baseRPC, ...overrides.rpc },
    sink: { ...baseSink, ...overrides.sink },
  }
}

export const nonMicroBatchSink: Partial<SinkStatus> = {
  name: 'kafka',
  supported: false,
  capability: 'none',
  state: null,
  buffer: null,
  policy: null,
  flush: null,
}

export function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}
