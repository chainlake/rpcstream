# RPCStream Web Console

Read-only React Web Console for inspecting the live RPCStream ingestion runtime.
It consumes the internal observability endpoint `GET /api/v1/status` only. The
public endpoint `/api/public/v1/overview` is intentionally not used by this
console.

## Technology

- React 19 + TypeScript
- Vite 8
- Tailwind CSS 4
- Lucide React icons
- Vitest + Testing Library + jsdom
- ESLint + TypeScript ESLint

No chart library is used because the backend does not expose time-series
history; the console does not fabricate historical throughput charts.

## Directory structure

```text
web/
├── package.json
├── vite.config.ts          # Vite dev server + /api, /healthz, /readyz proxy + Vitest config
├── tsconfig.json
├── eslint.config.js
├── index.html
├── public/
│   └── favicon.svg
└── src/
    ├── api/
    │   ├── client.ts       # GET /api/v1/status client + response validation + ApiError
    │   └── types.ts        # Explicit TypeScript interfaces for the Go JSON schema
    ├── hooks/
    │   └── useRuntimeStatus.ts  # 1.5s non-overlapping polling + abort cleanup
    ├── lib/
    │   ├── format.ts       # Integer, rate, byte, duration, cursor and UTC formatters
    │   └── status.ts       # Runtime / API / sink / breaker status mappings
    ├── components/
    │   ├── common/         # Card, Badge, MetricCard, BoolChip, KeyValue, state panels
    │   ├── layout/         # Header
    │   ├── runtime/        # RuntimeOverview
    │   ├── progress/       # ProgressOverview
    │   ├── performance/    # PerformanceOverview
    │   ├── storage/        # MicroBatchOverview, EntityBufferTable
    │   ├── rpc/            # RPCOverview
    │   └── pipeline/       # PipelineConfig
    ├── pages/
    │   └── Dashboard.tsx   # Page composition + loading/error/stale states
    ├── App.tsx
    ├── main.tsx
    └── index.css
```

## Local development

Requirements: the repository Go toolchain (`go 1.26`) and Node.js with npm
(verified with Node 24).

### 1. Run the Go backend

The status API is served by the existing health HTTP server on `HEALTH_PORT`
(default `8080`). `HEALTH_PORT=0` disables it.

From the repository root:

```bash
HEALTH_PORT=8080 go run ./cmd/rpcstream --config pipeline.yaml run
```

For a local backend that does not need external S3/Kafka/RPC connectivity, the
`run` subcommand can override the sink:

```bash
HEALTH_PORT=8080 go run ./cmd/rpcstream --config pipeline.yaml run --sink blackhole
```

Then check the API directly:

```bash
curl -s http://localhost:8080/api/v1/status | python3 -m json.tool
```

`pipeline.yaml` needs valid chain profiles. If you run from another directory,
set `CHAIN_PROFILES_PATH` and `PIPELINE_CONFIG` as documented in the repository
README. Backends often require the normal S3/Kafka/RPC environment variables
from `pipeline.yaml`.

### 2. Run the Vite frontend

```bash
cd web
npm install
npm run dev
```

Open `http://localhost:5173`.

The Vite dev server proxies relative requests to `http://localhost:8080`
(`HEALTH_PORT` default):

- `/api` → `http://localhost:8080`
- `/healthz` → `http://localhost:8080`
- `/readyz` → `http://localhost:8080`

The frontend uses relative paths and never hardcodes a VPS hostname or IP.
If your Go backend uses a different `HEALTH_PORT`, update the proxy targets in
`web/vite.config.ts`. Production deployment is expected to serve the frontend
on the same origin as the Go API; a separate frontend deployment requirement is
not introduced in this phase. Do not add permissive CORS to the Go backend.

## Polling behavior

- Poll interval: **1500 ms**.
- Initial fetch runs immediately when the dashboard mounts.
- The next poll is scheduled only after the previous request settles
  (recursive `setTimeout`), so requests never overlap.
- Every request uses an `AbortController`; pending requests and timers are
  cleaned up on unmount.
- The last successful snapshot is preserved if a request fails.
- API connection state (`connecting` / `connected` / `disconnected`) is shown
  separately from the ingestion runtime lifecycle badge. A stale snapshot keeps
  the last known runtime badge but adds an explicit `STALE DATA` warning.
- If the API recovers, the console automatically returns to `connected` and
  replaces the snapshot without requiring a page refresh.
- Timestamps are rendered in UTC; `—` is used for unknown/null values, never
  zero.

## Dashboard sections

- **Header**: branding, chain/network identity, runtime status badge, API
  connection badge, last update timestamp, auto-refresh indicator, and stale
  warning when applicable.
- **Runtime Overview**: runtime state, execution mode, lifecycle stage, start
  time, tracker/runner/shutdown/interrupted flags, and an error indicator
  without raw internal error details.
- **Progress Overview**: chain head, processed cursor (unavailable in the
  current internal API — shown honestly as `—`), commit watermark, lag blocks,
  failed gaps, pending completed cursors, last watermark advancement, and
  semantic notes explaining that processed cursor is not a durable contiguous
  frontier.
- **Performance Overview**: rolling-window blocks/rows per second, processed and
  failed cursor counters, processed rows, runtime start time, last successful
  processing time.
- **Parquet Micro-Batch Overview**: buffer metrics, flush activity and flush
  policy for micro-batch sinks; explanatory empty state for unsupported sinks.
  `Estimated Buffered Bytes` is explicitly labelled as an estimate of payload
  size, not process RAM.
- **Per-Entity Buffers**: table sorted by buffered rows descending, with
  formatted byte sizes, monospace cursors, empty state and null cursor handling.
- **RPC Runtime**: current concurrency limit, inflight requests, circuit-breaker
  state, tripped status. Read-only; no URLs or credentials.
- **Pipeline Configuration**: sanitized fields only (pipeline name, chain,
  network, chain id, mode, sink type, entities, concurrency, max inflight, flush
  interval, target/max file size).

### Known backend field limitation

The internal status API (`GET /api/v1/status`) does not currently expose a
`progress.processed_cursor` field; only `progress.chain_head`,
`progress.commit_watermark` and `progress.lag_blocks` are available. The
console therefore displays **Processed Cursor** as `—` with a note that it is
not exposed by the current internal status API. It does not fabricate a value
or substitute chain head or watermark. The public API exposes a separate
`processed_cursor` field, but this console intentionally does not use the
public endpoint.

## Read-only behavior

The console is observability-only:

- Only `GET /api/v1/status` is requested.
- No mutation endpoints or controls exist: no Start/Stop/Restart, flush,
  retry/replay, checkpoint reset, watermark change, scheduler change, config
  edit or backfill triggers.
- No credentials, RPC URLs, raw YAML, filesystem paths or environment values
  are rendered. Raw `runtime.error` strings are not displayed; the console only
  shows that an error was reported.
- `last_flush_error` is shown only when the backend provides its sanitized,
  bounded value.

This is an internal engineering view. Deployment must restrict access to the
internal API and health routes at the network/proxy/tunnel boundary.

## Tests and build

```bash
cd web
npm run typecheck   # tsc --noEmit
npm run lint        # eslint src
npm test            # vitest run
npm run build       # tsc --noEmit && vite build
```

The production build output is written to `web/dist/`.

## Production packaging

The production `Dockerfile` builds the frontend with `npm ci && npm run build`
and embeds the output into the Go binary (`internal/webui`) via `go:embed`. The
runtime container is distroless and serves the console and APIs from the
existing `HEALTH_PORT` listener with no Node.js, npm, Nginx or separate
frontend container. Running plain `go run`/`go test` uses the tracked
placeholder in `internal/webui/dist/index.html` until the frontend is built.
