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

- Poll interval: **1500 ms**. Successful responses also feed the bounded browser-session sample/event history used by runtime timeline, charts and summary.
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

The console is organized as a Live Operations Console with fewer, larger sections:

- **Header**: branding, chain/network, pipeline mode/sink, prominent runtime
  status, API connection state, last update timestamp and auto-refresh indicator.
  The `RUNNING` indicator has a subtle CSS breathing glow only when the runtime
  is `running`, `runner_active === true`, the API is connected and data is fresh.
  It respects `prefers-reduced-motion` and stops on stale/disconnected states.
- **Runtime Heartbeat**: event-driven chronological timeline for the last 10
  minutes (selectable 10/30/60 minutes) with event markers positioned by actual
  event timestamps, compact 5px × 28px vertical markers, hover/click-pinned
  tooltips, and a neutral baseline for empty periods:
  - green: commit watermark advanced (actual `last_watermark_advance_at`, previous
    → new watermark, elapsed since previous advancement)
  - blue: Parquet flush succeeded (actual `last_successful_flush_at`, rows/files
    deltas, flush duration; multiple increments between snapshots are aggregated)
  - red: Parquet flush failed (`failed_flush_batches` increase, sanitized error
    if provided; snapshot timestamp used because backend exposes no failure time)
  - grey: no event in the interval (no data is fabricated)
  A compact summary row under the timeline shows Runtime, Last watermark advance
  (relative), Last Parquet flush (relative) and Flush status
  (Healthy/Warning/Failed/Unknown) derived from real backend fields. The healthy
  `RUNNING` breathing condition additionally requires fresh real ingestion
  progress (90s warning threshold); HTTP success alone is never treated as
  healthy progress. The standalone Recent Events list has been removed.
- **Key Metrics**: compact 3×2 tiles for Blocks / s, Rows / s, Blockchain Lag,
  Commit Watermark, Buffered Rows and Successful Flushes, with real-data
  sparklines for the first three. Blocks/s and Rows/s use the backend
  **60-second rolling window** (1-second buckets; warm-up uses actual elapsed
  time); details live in tooltips. Null values render as `—`; no fake trends or
  percentages are shown.
- **Live Performance**: three stacked compact custom SVG charts (Blocks / s,
  Rows / s, Blockchain Lag) with fixed 56px chart height, stable margins/plot
  geometry, 5 MIN / 15 MIN / 1 HOUR range controls, adaptive non-overlapping UTC
  time ticks, hover tooltip showing actual observed samples, empty states and
  missing-data breaking. Long ranges are display-downsampled (min/max bucket
  selection, max 400 rendered points on desktop, reduced budget on narrow
  mobile) without changing stored history; nulls and gaps >10s are never
  interpolated and no synthetic values are added.
- **Operations Overview**: compact status rows for RPC Health, Storage Activity
  and Checkpoint Progress with actual-data sparklines and honest status labels
  (Healthy/Warning/Failed/Unknown, Normal, Up to date/Delayed). Full RPC,
  buffer, flush and checkpoint numbers are available in the collapsible details
  section; estimated buffered bytes remain explicitly labeled as estimated
  payload size, not process RAM.
- **Collapsible details**: single "Details & Configuration" panel containing
  Runtime & Performance details, Operations details (RPC, buffer, flush,
  checkpoint), sanitized Pipeline Configuration, Per-Entity Buffers and Storage
  Flush Policy.

### Browser-session history semantics

- Polling remains 1500ms with no overlapping requests and AbortController cleanup.
- History is sampled inside the single polling hook only after successful
  responses; failed polls preserve the last snapshot without sampling.
- Retention is bounded in memory: up to 2500 samples (~62 minutes at 1.5s) and
  up to 500 runtime events. Nothing is persisted; reloading resets history and events.
- Heartbeat events are derived only from successive valid snapshots (watermark
  advancement, successful flush counter increase, failed flush counter
  increase); repeated identical snapshots produce no events and HTTP success
  alone produces none. Multiple counter jumps between snapshots become one
  aggregated event without fabricated timestamps.
- Heartbeat stall warning threshold: **90 seconds** (generic conservative
  default because the Status API does not expose a chain-specific expected block
  interval). Stale progress stops the breathing animation and surfaces a
  STALLED warning in header/summary.
- Throughput rates: backend 60-second rolling window (1s buckets), calculated
  from successfully processed block/row counts; warm-up divides by actual
  observed elapsed duration; a fully populated idle window returns genuine zero.
- Charts break lines on null values and gaps longer than **10 seconds**;
  display points are capped (max 400 desktop, lower on narrow widths) via
  min/max downsampling of actual samples; no synthetic values or demo data are
  generated.
- Events are emitted only when snapshot fields change; repeated identical
  snapshots do not produce duplicate events.

### Known backend field limitation

The internal status API (`GET /api/v1/status`) does not expose
`progress.processed_cursor`; only `chain_head`, `commit_watermark`,
`lag_blocks`, gap counters and watermark advancement time are available. The UI
keeps Processed Cursor distinct and clearly notes it is unavailable rather than
substituting chain head or commit watermark. RPC provider latency, P95,
success-rate and per-provider history are also not exposed by the current
Status API and are not invented.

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
