# Read-Only Runtime Status API

`GET /api/v1/status` is served by the existing health HTTP server on
`HEALTH_PORT` (default `8080`, `HEALTH_PORT=0` disables the server). It is
strictly read-only and aggregates in-memory runtime state only:

- no additional listener or process
- no RPC, S3, Kafka or Databricks requests from the handler
- no change to micro-batch commit, checkpoint or Kafka EOS behavior
- no sensitive configuration, credentials or raw YAML

Existing endpoints remain compatible: `GET /healthz` and `GET /health`
(Uptime Kuma stall-detection payload) and `GET /readyz` (HTTP readiness flag,
independent of the ingestion lifecycle state).

The public, separately allowlisted metrics endpoint is
`GET /api/public/v1/overview`. It uses a dedicated DTO, public lifecycle status
mapping and public cache headers; see `docs/public_api.md`. It shares the same
in-memory runtime state as `/api/v1/status` but does not expose this internal
response or relax access to it. Internal status responses remain
`Cache-Control: no-store`.

## Example response

```json
{
  "timestamp": "2026-12-18T17:40:00.123456Z",
  "runtime": {
    "state": "running",
    "mode": "realtime",
    "stage": "runner_running",
    "started_at": "2026-12-18T17:39:55.000000Z",
    "updated_at": "2026-12-18T17:39:59.500000Z",
    "tracker_initialized": true,
    "runner_active": true,
    "shutdown_requested": false,
    "interrupted": false,
    "error": null
  },
  "pipeline": {
    "name": "ethereum-mainnet-realtime",
    "chain": "ethereum",
    "network": "mainnet",
    "chain_id": "1",
    "mode": "realtime",
    "sink": "parquet_s3",
    "entities": ["block", "log", "token_transfer", "transaction"],
    "engine_concurrency": 0,
    "rpc_max_inflight": 20,
    "flush_interval_ms": 300000,
    "target_file_size_bytes": 134217728,
    "max_file_size_bytes": 536870912
  },
  "progress": {
    "chain_head": 21500000,
    "commit_watermark": 21499990,
    "lag_blocks": 10,
    "failed_gaps": 0,
    "pending_completed_cursors": 2,
    "last_watermark_advance_at": "2026-12-18T17:39:58.000000Z"
  },
  "performance": {
    "processed_cursors": 120,
    "failed_cursors": 0,
    "processed_rows": 4800,
    "blocks_per_second": 1.8,
    "rows_per_second": 72.0,
    "runtime_started_at": "2026-12-18T17:39:56.000000Z",
    "last_successful_processing_at": "2026-12-18T17:39:59.900000Z"
  },
  "rpc": {
    "current_limit": 12,
    "inflight": 3,
    "breaker_state": "closed",
    "tripped": false
  },
  "sink": {
    "name": "parquet_s3",
    "supported": true,
    "capability": "micro_batch",
    "state": "buffering",
    "buffer": {
      "total_buffered_rows": 4800,
      "estimated_buffered_bytes": 2129920,
      "entity_count": 4,
      "entities": [
        {
          "entity": "block",
          "buffered_rows": 120,
          "estimated_bytes": 64000,
          "first_cursor": 21499991,
          "last_cursor": 21500110
        }
      ]
    },
    "policy": {
      "max_flush_interval_ms": 300000,
      "target_file_bytes": 134217728,
      "max_file_bytes": 536870912,
      "flush_on_shutdown": true,
      "active_trigger_policy": "time_interval+target_file_size",
      "max_buffer_records": 1000000
    },
    "flush": {
      "successful_flush_batches": 4,
      "failed_flush_batches": 0,
      "parquet_files_published": 8,
      "rows_flushed": 45000,
      "bytes_written": 18973440,
      "last_successful_flush_at": "2026-12-18T17:35:00.000000Z",
      "last_flush_duration_ms": 842.5,
      "last_flush_cursor_range": {"first": 21410000, "last": 21499990},
      "last_flush_error": null
    }
  }
}
```

## Performance rate semantics

`performance.blocks_per_second` and `performance.rows_per_second` are computed
from successfully processed cursor and row counts in a bounded **60-second
rolling window** with 1-second buckets. During warm-up (less than 60 seconds
elapsed in the run) the actual elapsed duration is used as the denominator so
startup does not artificially under-report throughput. Once the window is full,
a period with no processing events returns a genuine `0` (not `null`); before
the runner session starts the rate fields are `null`.

## Lifecycle values

`runtime.state`: `starting`, `running`, `stopping`, `stopped`, `completed`,
`error`.

`runtime.stage` distinguishes finer steps: `process_started`,
`tracker_initialized`, `runner_running`, `shutdown_requested`,
`runtime_stopped`, `finalizing`, `completed`, `interrupted`, `failed`.

Realtime moves `starting` -> `running` (when the runner is actively
executing) -> `stopping` -> `stopped`. Bounded backfill moves `starting` ->
`running` -> `completed`, or `stopped` with `interrupted: true` on shutdown,
or `error` on failure.

## Sink states and capabilities

`sink.state`: `buffering`, `flushing`, `flush_failed` (retry pending), `idle`.

`Sink.Snapshot()` counters are updated only after the full micro-batch commit
boundary succeeds (all Parquet objects durably published, checkpoint advanced,
journal removed). A partially failed batch increments `failed_flush_batches`
and never reports files/rows/bytes as successfully flushed. `last_flush_error`
is sanitized and bounded to 256 characters.

Sinks without micro-batch observability report `supported: false`,
`capability: "none"` and `null` for `state`, `buffer`, `policy` and `flush`.

## Unknown values and errors

Unknown chain head, commit watermark, lag, last watermark advance, rates and
timestamps are `null`, never zero. `failed_gaps` and
`pending_completed_cursors` are counts from the watermark manager.

API errors use one JSON envelope for unknown routes (404), wrong method (405)
and unavailable status provider (503):

```json
{
  "error": "not_found",
  "message": "unknown route",
  "timestamp": "2026-12-18T17:40:00.123456Z"
}
```
