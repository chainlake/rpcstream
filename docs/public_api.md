# Public Overview API

## 1. Endpoint

```http
GET /api/public/v1/overview
```

Served by the existing health HTTP listener on `HEALTH_PORT` (default `8080`,
`HEALTH_PORT=0` disables the listener). It is read-only, performs no external
I/O (no RPC, Kafka, S3, Databricks or sink flushing), and returns a dedicated
public DTO that is separate from the internal `/api/v1/status` response.

Unsupported methods return HTTP `405`; unknown routes return the existing JSON
error envelope:

```json
{
  "error": "not_found",
  "message": "unknown route",
  "timestamp": "2026-12-18T17:40:00.000Z"
}
```

## 2. Public response schema

```json
{
  "schema_version": "1.0",
  "updated_at": "2026-12-18T17:40:00.000Z",
  "runtime": {
    "status": "running",
    "mode": "realtime",
    "last_progress_at": "2026-12-18T17:39:58.000Z"
  },
  "network": {
    "chain": "ethereum",
    "network": "mainnet",
    "chain_id": "1"
  },
  "progress": {
    "chain_head": 21500000,
    "processed_cursor": 21500000,
    "commit_watermark": 21499990,
    "lag_blocks": 10
  },
  "performance": {
    "blocks_per_second": 1.8,
    "rows_per_second": 72.0,
    "processed_rows_session": 4800
  },
  "storage": {
    "capability": "micro_batch",
    "buffered_rows": 4800,
    "estimated_buffered_bytes": 2129920,
    "last_successful_flush_at": "2026-12-18T17:35:00.000Z",
    "successful_flush_batches_session": 4,
    "rows_flushed_session": 45000,
    "bytes_written_session": 18973440
  }
}
```

### Root fields

| Field | Description |
| --- | --- |
| `schema_version` | Fixed public contract version, currently `"1.0"`. |
| `updated_at` | UTC timestamp when this public snapshot was assembled. This is API snapshot freshness, not data-processing freshness. |
| `runtime` | Mapped lifecycle status, public mode and durable progress timestamp. |
| `network` | Non-sensitive network identity only. |
| `progress` | Chain head, processed cursor and durable commit watermark. |
| `performance` | 60-second rolling-window rates and current-session processed rows. |
| `storage` | Aggregate micro-batch buffering and committed flush counters. |

### Runtime

| Field | Description |
| --- | --- |
| `status` | Public lifecycle status enum (see mapping below). |
| `mode` | Supported execution mode: `realtime`, `backfill`, or `null` when unavailable/unsupported. |
| `last_progress_at` | Last durable watermark advancement timestamp, or `null` when unavailable. Not substituted with API time or HTTP server update time. |

Internal lifecycle state mapping:

| Internal state | Public `runtime.status` |
| --- | --- |
| `starting` | `starting` |
| `running` | `running` |
| `stopping` | `stopping` |
| `stopped` | `stopped` |
| `completed` | `completed` |
| `error` | `degraded` |
| missing / unrecognized | `unknown` |

Internal error strings, failed stages and raw lifecycle stages are never exposed.

### Network

| Field | Description |
| --- | --- |
| `chain` | Chain name from the sanitized runtime configuration, or `null`. |
| `network` | Network name, or `null`. |
| `chain_id` | Chain identifier derived from the resolved chain UID, or `null`. |

### Progress

| Field | Description | Semantics |
| --- | --- | --- |
| `chain_head` | Latest chain-head observation from the tracker. | Null when the tracker has no observation. |
| `processed_cursor` | Highest cursor successfully processed by the runner in the current run. | Process/session value; can be ahead of `commit_watermark` with concurrent/out-of-order completion. Never used as `commit_watermark`. |
| `commit_watermark` | Contiguous durable commit watermark from the watermark manager. | Null before the first committed watermark. |
| `lag_blocks` | `max(0, chain_head - commit_watermark)`. | Null unless both chain head and commit watermark are known. |

### Performance

| Field | Description | Semantics |
| --- | --- | --- |
| `blocks_per_second` | Successful processed blocks per second. | 60-second rolling window (1-second buckets) from runner stats; warm-up uses actual elapsed observation time; `null` before session start. A fully populated idle window returns 0. |
| `rows_per_second` | Processed rows per second. | Same 60-second rolling window and warm-up semantics; `null` before session start. |
| `processed_rows_session` | Rows reported by the runner in the current process/session. | Session cumulative; `null` until the runner session has started; resets on process restart. Not a historical total. |

Reported rows are rows acknowledged through the runner processing path; for
micro-batch storage sinks they may still be buffered until flushed, which is
why `storage.rows_flushed_session` is exposed separately.

### Storage

| Field | Description | Semantics |
| --- | --- | --- |
| `capability` | `micro_batch`, `none`, or `unknown`. | `micro_batch` when the sink provides a micro-batch snapshot; `none` for configured sinks without micro-batch observability; `unknown` when no sink or snapshot is available. |
| `buffered_rows` | Total rows currently buffered across entities. | Session instantaneous value; `null` when unsupported/unavailable. |
| `estimated_buffered_bytes` | Estimated buffered payload bytes. | Heuristic row-size estimate, not process RAM usage; `null` when unsupported/unavailable. |
| `last_successful_flush_at` | UTC time of the last fully committed micro-batch. | Durable batch boundary; `null` before first successful flush or when unsupported. |
| `successful_flush_batches_session` | Successful flush batches in the current process/session. | Process/session cumulative; updates only after all objects are durably published and the checkpoint advance succeeds. Resets on restart. |
| `rows_flushed_session` | Rows flushed in successful batches in the current session. | Process/session cumulative; resets on restart. |
| `bytes_written_session` | Encoded Parquet bytes written in successful batches in the current session. | Process/session cumulative; resets on restart. |

For `capability: "none"` and `capability: "unknown"`, all storage numeric and
timestamp metrics are `null`, never fabricated zeroes. For supported
`micro_batch` sinks, a known zero session counter is serialized as `0`.

## 3. Null and unknown-value behavior

- Unknown numeric metrics serialize as `null`, never `0`.
- Unknown timestamps serialize as `null`, never the API request time.
- Unsupported sink metrics serialize as `null`.
- Nullable fields are always present in JSON so consumers have a stable schema.
- All timestamps are UTC RFC3339/RFC3339Nano-compatible strings.
- Field names use `snake_case`.

## 4. Cache headers

Successful `200` public overview responses include:

```http
Cache-Control: public, max-age=3, stale-while-revalidate=5
Content-Type: application/json
```

Error responses (`404`, `405`, `503`) are not publicly cached and use
`Cache-Control: no-store`. The internal `/api/v1/status` response remains
`Cache-Control: no-store`. No CORS headers are added by this API.

## 5. Security allowlist

Only these top-level sections and fields are approved for public exposure:

```text
schema_version, updated_at
runtime: status, mode, last_progress_at
network: chain, network, chain_id
progress: chain_head, processed_cursor, commit_watermark, lag_blocks
performance: blocks_per_second, rows_per_second, processed_rows_session
storage: capability, buffered_rows, estimated_buffered_bytes,
         last_successful_flush_at, successful_flush_batches_session,
         rows_flushed_session, bytes_written_session
```

The DTO is constructed explicitly from in-memory snapshots. It does not
serialize internal status structs, does not use reflection-based redaction, and
does not automatically pick up new internal fields.

### Explicitly excluded information

- RPC endpoints, URLs, API keys, auth headers, provider identifiers
- Environment variable values, AWS/S3 credentials, Kafka SASL credentials,
  Databricks tokens, database credentials, private keys, connection strings
- Pipeline name, full pipeline YAML or configuration objects, entities list,
  configuration limits and sink type/name
- Per-entity buffer rows/bytes, per-entity cursor positions, cursor ranges
- RPC scheduler limits, inflight counts, circuit breaker internals
- Failed gaps, pending/failed cursor lists, recovery state
- Raw error messages, lifecycle stages, stack traces
- Filesystem paths, journal paths, staging paths, object keys, bucket names
- Internal health/readiness fields and metrics

## 6. Example responses

### Running realtime pipeline

```json
{
  "schema_version": "1.0",
  "updated_at": "2026-12-18T17:40:00.000Z",
  "runtime": {
    "status": "running",
    "mode": "realtime",
    "last_progress_at": "2026-12-18T17:39:58.000Z"
  },
  "network": {"chain": "ethereum", "network": "mainnet", "chain_id": "1"},
  "progress": {
    "chain_head": 21500000,
    "processed_cursor": 21500000,
    "commit_watermark": 21499990,
    "lag_blocks": 10
  },
  "performance": {
    "blocks_per_second": 1.8,
    "rows_per_second": 72.0,
    "processed_rows_session": 4800
  },
  "storage": {
    "capability": "micro_batch",
    "buffered_rows": 4800,
    "estimated_buffered_bytes": 2129920,
    "last_successful_flush_at": "2026-12-18T17:35:00.000Z",
    "successful_flush_batches_session": 4,
    "rows_flushed_session": 45000,
    "bytes_written_session": 18973440
  }
}
```

### Starting pipeline

```json
{
  "schema_version": "1.0",
  "updated_at": "2026-12-18T17:39:55.000Z",
  "runtime": {
    "status": "starting",
    "mode": "realtime",
    "last_progress_at": null
  },
  "network": {"chain": "ethereum", "network": "mainnet", "chain_id": "1"},
  "progress": {
    "chain_head": null,
    "processed_cursor": null,
    "commit_watermark": null,
    "lag_blocks": null
  },
  "performance": {
    "blocks_per_second": null,
    "rows_per_second": null,
    "processed_rows_session": null
  },
  "storage": {
    "capability": "micro_batch",
    "buffered_rows": 0,
    "estimated_buffered_bytes": 0,
    "last_successful_flush_at": null,
    "successful_flush_batches_session": 0,
    "rows_flushed_session": 0,
    "bytes_written_session": 0
  }
}
```

### Stopped pipeline

```json
{
  "schema_version": "1.0",
  "updated_at": "2026-12-18T18:05:00.000Z",
  "runtime": {
    "status": "stopped",
    "mode": "realtime",
    "last_progress_at": "2026-12-18T18:04:58.000Z"
  },
  "network": {"chain": "ethereum", "network": "mainnet", "chain_id": "1"},
  "progress": {
    "chain_head": 21501000,
    "processed_cursor": 21501000,
    "commit_watermark": 21501000,
    "lag_blocks": 0
  },
  "performance": {
    "blocks_per_second": 0.0,
    "rows_per_second": 0.0,
    "processed_rows_session": 48320
  },
  "storage": {
    "capability": "micro_batch",
    "buffered_rows": 0,
    "estimated_buffered_bytes": 0,
    "last_successful_flush_at": "2026-12-18T18:04:59.000Z",
    "successful_flush_batches_session": 5,
    "rows_flushed_session": 53120,
    "bytes_written_session": 22401024
  }
}
```

### Non-micro-batch sink (e.g. Kafka or blackhole)

```json
{
  "schema_version": "1.0",
  "updated_at": "2026-12-18T17:40:00.000Z",
  "runtime": {
    "status": "running",
    "mode": "realtime",
    "last_progress_at": "2026-12-18T17:39:58.000Z"
  },
  "network": {"chain": "ethereum", "network": "mainnet", "chain_id": "1"},
  "progress": {
    "chain_head": 21500000,
    "processed_cursor": 21500000,
    "commit_watermark": 21500000,
    "lag_blocks": 0
  },
  "performance": {
    "blocks_per_second": 1.8,
    "rows_per_second": 72.0,
    "processed_rows_session": 4800
  },
  "storage": {
    "capability": "none",
    "buffered_rows": null,
    "estimated_buffered_bytes": null,
    "last_successful_flush_at": null,
    "successful_flush_batches_session": null,
    "rows_flushed_session": null,
    "bytes_written_session": null
  }
}
```

### Partially unavailable metrics

```json
{
  "schema_version": "1.0",
  "updated_at": "2026-12-18T17:40:00.000Z",
  "runtime": {
    "status": "degraded",
    "mode": null,
    "last_progress_at": null
  },
  "network": {"chain": null, "network": null, "chain_id": null},
  "progress": {
    "chain_head": null,
    "processed_cursor": 21500000,
    "commit_watermark": null,
    "lag_blocks": null
  },
  "performance": {
    "blocks_per_second": null,
    "rows_per_second": null,
    "processed_rows_session": 4800
  },
  "storage": {
    "capability": "unknown",
    "buffered_rows": null,
    "estimated_buffered_bytes": null,
    "last_successful_flush_at": null,
    "successful_flush_batches_session": null,
    "rows_flushed_session": null,
    "bytes_written_session": null
  }
}
```

## 7. Relationship to `/api/v1/status`

The internal status API remains a separate security boundary:

- `/api/v1/status` exposes detailed operational fields for the internal Web
  Console (pipeline summary, entities, RPC scheduler, sink state/policy,
  per-entity buffers, gaps, errors, lifecycle stages).
- `/api/public/v1/overview` exposes only the allowlisted public DTO documented
  above, with a `schema_version` and public lifecycle status mapping.
- Adding a new internal status field never automatically adds it to the public
  response.
- The public endpoint does not replace or relax access to `/api/v1/status`.

## 8. Deployment and future integration

The existing HTTP server listens on `HEALTH_PORT` on all interfaces (`:8080`
by default in the container, `EXPOSE 8080`). This phase does not open a new
port, add a listener, change firewall rules, or alter deployment behavior.
Both internal and public routes share that listener; deployment protection
(for example restricting `/api/v1/status` and health routes at the proxy,
firewall or tunnel boundary) is required separately.

The intended future integration is:

```text
Browser -> Cloudflare Pages -> Cloudflare Worker / API proxy -> RPCStream VPS
                                                             +-- /api/public/v1/overview
                                                             +-- internal APIs (restricted)
```

The public endpoint is transport-agnostic, has no Cloudflare-specific code,
and includes conservative `Cache-Control` headers so a future edge proxy can
apply its own caching policy. No frontend, Worker or Cloudflare configuration
is implemented in this phase.
