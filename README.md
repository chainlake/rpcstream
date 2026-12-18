# Chainlake Flow

Chainlake Flow is a high-performance blockchain ingestion runtime built around `rpcstream` — a Go-native, deterministic streaming engine for EVM chains.

It supports:

- realtime streaming from chainhead or from saved progress
- bounded historical backfill
- Kafka delivery with optional EOS (exactly-once)
- **direct lakehouse delivery without Kafka**: Parquet files to S3-compatible storage (`parquet_s3`) or straight into a Databricks Unity Catalog volume (`databricks`)
- DLQ retry and replay
- EVM entity parsing and enrichment

The primary target is low-latency blockchain ingestion over RPC, without requiring self-hosted archive nodes.

It uses an append-only, versioned data model with `block_number` + `block_hash` to represent chain state, similar to SCD Type 2 but extended for fork-aware history.

## Status

Production runtime is **Go** (`go 1.26`, `291` tests, `16` packages). Verified live on ETH mainnet via `erpc :4000 + SeaweedFS :9000 + Redpanda :9092`.

- **EVM full** (`block, transaction, receipt, log, trace → token_transfer`) + Sui stubs
- **Three sinks** selected by `pipeline.yaml` → `sink`, overridable with `SINK_TYPE` env:
  - `kafka` — Avro via `hamba/avro` + Confluent Schema Registry, `0x00+id+avro` wire format, EOS transactional
  - `parquet_s3` — Parquet objects via `parquet-go` on MinIO / SeaweedFS / any S3 API store
  - `databricks` — Parquet objects via Files API to a Unity Catalog volume
- `commit_watermark` and `cursor_state` based recovery (Kafka topics for `kafka` sink, local JSON checkpoint file for object-store sinks)
- `franz-go` Kafka client (pure Go, no `cgo`), `aws-sdk-go-v2` for S3, `parquet-go` for Parquet

### Go Performance — Measured on Same WSL Host, Same `pipeline.yaml` (ETH `26584740-26584750`, 11 blocks, 4 entities)

All measurements via `docker stats --no-stream` (0.5s interval, peak) and `docker images`, same `erpc :4000` (public RPC) and `SeaweedFS :9000`.

| Metric | Python `rpcstream:latest` `python:3.11 + librdkafka + Rust` | Go `rpcstream-go:latest` `distroless/static` | Delta |
|---|---|---|---|
| **Image size** | 923 MB / 210 MB compressed | **52.8 MB / 12.5 MB** | **17x smaller** — faster `k8s` pull & `watchtower` update |
| **Idle RSS** `run --from chainhead` waiting for head 10s | 94.8-95.4 MiB @ 0.6% CPU | **13.3-14.4 MiB @ 0.4% CPU** | **7x smaller** |
| **Backfill peak RSS** `parquet_s3` 11 blocks, 10908 rows | 168.2 MiB @ 35.65% CPU | **45.3 MiB @ 4.67% CPU** | **3.7x smaller / 87% less CPU** |
| **Backfill wall clock** 11 blocks | 12.84s | **8.29s** `took_ms=8290` | **35% faster** |
| **Backfill wall clock** 6 blocks | 5.92s | **4.47s** | **24% faster** |
| **Blackhole** `run-backfill` 3 blocks, 5151 rows (RPC + parse only) | `benchmark --window` (RPC-only) | **1.6s** | Same order, Go saves `GIL` |
| **Cold start** | >1s (`venv` + `Rust pyo3`) | **<0.1s** single static binary | **10x faster** |
| **Memory growth** | `112 MB/day` → `OOMKilled` in 22h at `512Mi` (`pending 11k` incident) | **<50 MiB stable** at `256Mi request`, 750+ days to limit | No 3am page |

> Sampling `docker stats` peak; `parquet_s3` verified via `pyarrow` (`3599 log` rows, `id=log_<tx>_<idx>` deterministic); `kafka` verified via `rpk` + `confluent_kafka AvroDeserializer` (`GO→PYTHON OK`).

## Docker Quickstart (No Kafka Needed)

One command starts eRPC + S3 storage + rpcstream; realtime blocks land as Parquet within a minute or two:

```bash
# S3-compatible storage (SeaweedFS stands in for MinIO here):
S3_ACCESS_KEY=minioadmin S3_SECRET_KEY=minioadmin \
  docker compose up -d --build

# ...or straight into Databricks (needs a volume + PAT, see below):
SINK_TYPE=databricks DATABRICKS_HOST=https://<ws>.cloud.databricks.com \
  DATABRICKS_TOKEN=dapi... ERPC_BASE_URL=http://clv001:30041 \
  docker compose up -d --build

docker compose logs -f rpcstream   # engine.processed rows, *_sink.flushed files
```

eRPC upstreams are rendered at container start from the public endpoint catalog (https://evm-public-endpoints.erpc.cloud/), with a committed snapshot fallback (`docker/erpc/upstreams.fallback.yaml`), so a dead catalog can never break gateway startup. See `erpc.yaml` / `docker/erpc/`.

## CI Images (Push to Main -> Pull on VPS)

Pushing to `main` triggers GitHub Actions: it builds the Go image and pushes `:<sha>` plus `:latest` to Alibaba Cloud ACR (`.github/workflows/`). Local `docker compose up --build` is only needed for dev validation.

On a VPS (e.g. clv001), run prebuilt images instead of building:

```bash
docker login <acr-registry>   # one time; see repo Settings -> Secrets for creds
docker build -f deploy/docker/Dockerfile -t <acr-registry>/chainlake/rpcstream-go:latest .
docker push <acr-registry>/chainlake/rpcstream-go:latest
# or via compose override:
RPCSTREAM_IMAGE=<acr-registry>/chainlake/rpcstream-go:latest \
  docker compose -f docker-compose.yml -f deploy/docker/compose.go.yml pull rpcstream && docker compose up -d
```

`RPCSTREAM_IMAGE` overrides the default local image name; without it, compose builds/uses the local image as before. The exact pull command for each release is also printed in the Actions run summary.

## Install

From the repository root:

```bash
go build -o /tmp/rpcstream ./cmd/rpcstream
/tmp/rpcstream --config pipeline.yaml config-validate
/tmp/rpcstream --config pipeline.yaml run-backfill --from 26584740 --to 26584742 --workers 4
# or via Docker:
docker build -f deploy/docker/Dockerfile -t rpcstream-go:latest .
```

## Configuration

The single default runtime config lives at:

[pipeline.yaml](pipeline.yaml)

By default, `rpcstream` looks for `pipeline.yaml` in the current working directory.

Typical local usage is therefore:

```bash
./bin/rpcstream --config pipeline.yaml run --from checkpoint
```

If you run from another directory, pass the config explicitly:

```bash
/tmp/rpcstream --config pipeline.yaml run --from checkpoint
```

Environment variables are loaded from the nearest `.env` discovered from the config path upward. For local environment switching, prefer one `pipeline.yaml` plus explicit env files loaded in the shell.

## CLI

The root command handles ingestion directly.

### Realtime from Checkpoint

Resume from saved `commit_watermark` when present. If no checkpoint exists yet, start from the current chainhead.

```bash
/tmp/rpcstream run --from checkpoint
```

Equivalent to:
```bash
/tmp/rpcstream run
```

### Realtime from Chainhead

Ignore saved progress and start from the current chainhead.

```bash
/tmp/rpcstream run --from chainhead
```

`--from latest` is still accepted as a compatibility alias, but `chainhead` is the canonical form.

### Realtime from a Specific Cursor

```bash
/tmp/rpcstream run --from 95000000
```

### Bounded Backfill

```bash
/tmp/rpcstream run-backfill --from 95000000 --to 95000100 --workers 4
```

### Benchmark

`rpcstream benchmark` runs the benchmark path and prints a JSON summary. EOS is disabled by default unless you pass `--eos`.

```bash
/tmp/rpcstream benchmark --from 26584740 --to 26584750 --workers 4 --output-file benchmark.json
/tmp/rpcstream benchmark --from 26584740 --to 26584750 --eos
```

### DLQ Workflows

```bash
/tmp/rpcstream run-backfill --help
# DLQ via kafka direct (rpk) or via Go DLQ package
```

### Config Inspection

```bash
/tmp/rpcstream config-validate
/tmp/rpcstream config-print
/tmp/rpcstream plan
```

## Pipeline Semantics

`pipeline.yaml` describes:

- sink selector (`sink: kafka | parquet_s3 | databricks | databricks_volume`, or `SINK_TYPE` env; a mapping `sink: {type: ..., flush: {...}}` is also accepted)
- chain and network
- entities to ingest
- RPC endpoint and inflight settings (`ERPC_BASE_URL` env overrides `erpc.base_url`, e.g. a fast remote gateway over tailnet)
- object-store settings (`s3:` for `parquet_s3`, `databricks:` for `databricks`; credentials always come from env vars, never from the file)
- Kafka connection and topic pattern (only used by `sink: kafka`)
- schema registry settings (`enabled`, `type: avro`, `url`)
- EOS settings
- telemetry

The runtime mode is inferred from `from` and `to`:

- `from: checkpoint` or `from: chainhead` or `from: <cursor>` with no `to`: realtime
- `from: <cursor>` with `to: <cursor>`: backfill

Example:

```yaml
sink: parquet_s3   # or kafka | databricks (SINK_TYPE env wins)

pipeline:
  from: "checkpoint"

chain:
  name: "ethereum"
  network: "mainnet"

entities:
  - "block"
  - "transaction"
  - "token_transfer"
  - "log"
```

## Sinks in Detail

### parquet_s3 — Parquet on S3-Compatible Storage

Raw rows are buffered per entity and flushed as one Parquet object per flush under hive-style keys:

```
{prefix}/chain=<chain>-<network>/entity=<entity>/event_date=<date>/part-<first>-<last>.parquet
```

Files are **Parquet + Snappy** named with their zero-padded block range (`part-<first>-<last>.parquet`), so replaying the same backfill/reorg range overwrites the same object (downstream bronze also dedupes on `(block_number, id)`). Writes are micro-batched: flush when the max interval is reached (default 5 min) or buffered data reaches the target size (default 128MB, configurable 128–256MB; hard cap 512MB), plus flush on shutdown:

```yaml
sink:
  type: parquet_s3
  flush:
    interval_seconds: 300
    target_file_size_mb: 128
    max_file_size_mb: 512
    flush_on_shutdown: true
```

Each batch writes ALL temporary Parquet files locally under `<checkpoint dir>/staging/<prefix>/_staging/<batch-id>/...` first, then atomically publishes them to final Hive keys (`PutObject` / Databricks `PUT ?overwrite=true`), deletes the local temp files, persists a local journal, and only then advances the checkpoint (local atomic rename + `_checkpoint/` mirror). SeaweedFS/S3 and Databricks only store final Parquet files and `_checkpoint/checkpoint.json` (no remote `_staging/`). On restart the journal promotes staged objects / skips already-committed ones / discards unrecoverable partial batches so checkpoints never pass missing data. See [docs/parquet_microbatch.md](docs/parquet_microbatch.md) for the full protocol, failure matrix, and Docker E2E tests (`./test/e2e/run.sh`). Legacy `s3.flush_*` flat fields remain supported with lower precedence.

Works against MinIO, SeaweedFS, RustFS, or real S3 — only the endpoint and credentials change. The local stack (`docker-compose.yml`) runs SeaweedFS on `:9000` with a filer file-browser on `:8888`.

### databricks — Straight into a Unity Catalog Volume

Same Parquet layout as `parquet_s3`, but uploaded with the Files API to `/Volumes/<catalog>/<schema>/<volume>/...`, so Databricks SQL / dbt can query the raw layer with no local Spark cluster. Verified flow: create the volume once (`CREATE VOLUME raw.ethereum.landing`), mint a PAT (User Settings -> Developer -> Access tokens), then run with the sink selected:

```bash
SINK_TYPE=databricks DATABRICKS_HOST=https://<ws>.cloud.databricks.com \
  DATABRICKS_TOKEN=dapi... docker compose up -d --build
```

Uses the same micro-batch flush policy (`sink.type: databricks_volume` is accepted as an alias) and crash-recovery commit protocol as `parquet_s3`; temporary Parquet files stay on the local persistent checkpoint volume (`<checkpoint dir>/staging/...`), and each final object is published by one atomic `PUT ...?overwrite=true` (only final Parquet files and `_checkpoint/checkpoint.json` live in the Databricks Volume). Credentials are only ever read from the environment and never logged or committed.

## Backfills: Scheduled or On-Demand

Realtime ingestion runs 24/7 in docker compose. For **bounded historical backfills**, range selection is validated and normalized by `internal/utils/blockrange.go` (block range *or* `YYYY-MM-DD` date range, resolved to blocks via eRPC binary search), then executed through the same runner code path. Three ways to trigger, pick by need:

**A. Manual one-off (no extra infra).** Same command everywhere, works now:

```bash
/tmp/rpcstream run-backfill --from 26570000 --to 26570100 --workers 4
```

**B. Prefect (legacy, Python removed).** Previously `flows/backfill.py` shelled out to Go via `USE_GO=1`. With Python deleted, use **A** or **C** directly. If you still need Prefect Cloud, recreate a minimal flow that `subprocess` calls `/app/rpcstream run-backfill`.

**C. Request-file + cron poller (recommended: zero new infra, no inbound network needed).** Databricks writes a request JSON to `/Volumes/raw/ethereum/landing/_requests/backfill-<ts>.json` (`from_block/to_block` *or* `from_date/to_date`, plus `entities`); a small cron job on the ingestion host polls the volume every few minutes and runs one bounded backfill per request file (`/app/rpcstream run-backfill ...`), then writes back `<ts>.done.json` / `<ts>.error.json`. No inbound connectivity needed and reruns are idempotent thanks to cursor-ranged filenames.

## Kafka Topics

Applies to `sink: kafka` only (object-store sinks use Parquet paths instead, see above).

For EVM, the runtime can produce topics such as:

- `bsc.raw_block`
- `bsc.enriched_transaction`
- `bsc.raw_logs`
- `bsc.raw_trace`
- `bsc.token_transfer`

Progress and recovery use:

- `bsc.commit_watermark`
- `bsc.cursor_state`
- `dlq.ingestion`

High-level meaning:

- `commit_watermark`: the last contiguous successfully committed cursor
- `cursor_state`: gap-only state used to explain and recover holes
- `dlq.ingestion`: failure records used for retry and replay

Detailed behavior is documented in:

[docs/watermark_recovery.md](docs/watermark_recovery.md)

## EOS and Recovery

When Kafka EOS is enabled (`kafka.eos.enabled: true`):

- business topic rows
- `cursor_state`
- `commit_watermark`

are committed transactionally (`franz-go` `TransactionalID`, `TransactionTimeout` 60s).

When EOS is disabled, the same logical model is preserved, but commits are not atomic across topics.

The recovery rule is the same in both modes:

- the durable resume point is `commit_watermark`
- it only advances when all earlier cursors are contiguous and successful

## EVM Entity Model

Current EVM ingestion uses:

- `internal/chain/evm` fetcher/parser/decode/enrich
- final sink schema defined in `internal/kafka/schema.go` (Avro `0x00+id+avro` wire format via `hamba/avro`, verified `GO→PYTHON OK` via `confluent_kafka AvroDeserializer`)

Notable behaviors:

- `transaction` is emitted as `enriched_transaction` (joined with receipt)
- `receipt` is treated as an internal dependency and is not emitted as a final raw topic
- `log` and `trace` are enriched with block context

More detail:

[docs/pipeline.md](docs/pipeline.md)

## Repository Layout

```text
rpcstream/                          # Go streaming engine (single static binary)
├── pipeline.yaml          # single pipeline file; `sink:` selects the target
├── docker-compose.yml     # erpc + seaweed + rpcstream (Go)
├── deploy/
│   ├── docker/Dockerfile  # Go distroless image (52.8 MB)
│   └── k8s/rpcstream-go-deploy.yaml  # minimal sample; full examples in k8s/realtime-ingestion-kafka and k8s/batch-ingestion-s3
├── k8s/
│   ├── realtime-ingestion-kafka/  # Ethereum realtime -> Kafka (Deployment)
│   └── batch-ingestion-s3/        # Ethereum backfill -> Parquet S3 (Job + PVC)
├── erpc.yaml              # eRPC gateway config (upstreams rendered at start)
├── docker/
│   ├── erpc/              # upstream catalog renderer + template + snapshot
│   └── seaweed/           # S3-compatible storage image
├── docs/
├── internal/              # Go packages (291 tests, 16 packages)
│   ├── chain/evm,sui/     # fetcher/parser/decode/enrich
│   ├── config/            # pipeline.yaml + env overrides
│   ├── kafka/             # franz-go + Avro Registry + EOS
│   ├── storage/           # parquet-go + S3/Databricks
│   ├── watermark/         # contiguous commit + gap bounds
│   └── runner/            # worker-pool + sink_gate
├── cmd/rpcstream/         # Go CLI (cobra)
└── go.mod / go.sum
```

## Web Console

A read-only React Web Console lives in [`web/`](web/README.md). It consumes the internal
`GET /api/v1/status` API and provides a dark engineering dashboard for runtime lifecycle,
progress, throughput, Parquet micro-batch buffering/flushing, per-entity buffers, RPC scheduler
state and sanitized pipeline configuration.

### Development

```bash
# Go backend (HEALTH_PORT defaults to 8080; status API is served by the health server)
HEALTH_PORT=8080 go run ./cmd/rpcstream --config pipeline.yaml run

# Vite frontend (proxies /api, /healthz and /readyz to http://localhost:8080)
cd web
npm ci
npm run dev
```

The Go build works without a frontend build by embedding a small placeholder
`internal/webui/dist/index.html`. Run `cd web && npm ci && npm run build` for real local assets
or build the production Docker image, which builds the frontend from source.

### Production packaging (single container)

The production image is built by the multi-stage `Dockerfile` (and the same file at
`deploy/docker/Dockerfile`):

1. Node.js stage: `npm ci` + `npm run build` from `web/`.
2. Go stage: compiles the React production build into `internal/webui` and embeds it in the static
   binary with `go:embed`.
3. Distroless runtime stage: only the `rpcstream` executable, `pipeline.yaml` and chain profiles.
   No Node.js, npm, Go compiler, `node_modules`, Nginx or separate frontend container is present at
   runtime.

```bash
docker build -t rpcstream:latest .
# or with the local compose stack (erpc + SeaweedFS + rpcstream):
S3_ACCESS_KEY=minioadmin S3_SECRET_KEY=minioadmin \
  docker compose --profile s3 up -d --build
```

The existing HTTP listener on `HEALTH_PORT` (default `8080`, `EXPOSE 8080`) serves:

| Route | Purpose |
| --- | --- |
| `/` | Embedded React Web Console (SPA fallback for client-side navigation paths) |
| `/assets/*` | Embedded hashed Vite assets (immutable cache) |
| `/favicon.svg` | Embedded favicon when present |
| `/api/v1/status` | Internal Runtime Status API (`Cache-Control: no-store`) |
| `/api/public/v1/overview` | Public Metrics API (`public, max-age=3, stale-while-revalidate=5`) |
| `/healthz`, `/health`, `/readyz` | Existing health/readiness endpoints |

Unknown `/api/*` and `/health*` routes return JSON errors, not SPA HTML. Missing static assets
return 404. No additional port, process or listener is introduced.

### Security note

Embedding the frontend does **not** add authentication. `/api/v1/status` is an internal operator
endpoint and must be protected at the firewall, reverse proxy or tunnel boundary; only the
allowlisted `/api/public/v1/overview` contract is intended for public consumption. The HTTP
listener keeps its existing all-interface binding (`HEALTH_PORT`); production deployment must
restrict access appropriately. Cloudflare Worker integration remains a separate future phase.

See [web/README.md](web/README.md), [docs/status_api.md](docs/status_api.md),
[docs/public_api.md](docs/public_api.md) and [docs/docker.md](docs/docker.md) for details.

## Useful Docs

- [docs/README.md](docs/README.md)
- [docs/ingestion_flow.md](docs/ingestion_flow.md)
- [docs/watermark_recovery.md](docs/watermark_recovery.md)
- [docs/dlq.md](docs/dlq.md)
- [docs/async_rpc_scheduler.md](docs/async_rpc_scheduler.md)
- [docs/observability.md](docs/observability.md)

## Current Focus

The project is currently optimized for:

- sub-second realtime ingestion latency
- low `ingestion_lag`
- deterministic recovery
- Kafka-native downstream integration
- direct lakehouse landing (Parquet on S3 / Databricks Volumes) for Spark + dbt medallion pipelines without operating Kafka

For BSC-style fast block intervals, the current architecture prioritizes stable realtime ingestion over maximum backfill throughput. The Go engine's `franz-go` + `queue_wait` adaptive scheduler keeps `ingestion_lag` bounded without manual per-chain tuning.

> CI note: Go image built from root Dockerfile (golang:1.26-bookworm → distroless/static).
