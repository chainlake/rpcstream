# Uptime Kuma Monitoring

Uptime Kuma is an optional, independent monitoring service for RPCStream. It is not required by
RPCStream and does not run as part of the default startup.

## Architecture and defaults

- Compose profile: `monitoring`
- Service / container: `uptime-kuma`
- Image: `louislam/uptime-kuma:2.5.13` (pinned stable tag)
- Volume: `uptime-data` mounted at `/app/data` (Kuma SQLite database, monitor definitions, history)
- Local UI binding: `127.0.0.1:3001:3001` only (never published to all interfaces)
- Network: Compose default network (`rpcstream_default`), same network as `rpcstream`
- RPCStream service URL from inside Kuma: `http://rpcstream:8080` (Compose service DNS; do **not**
  use `localhost:8080` from inside the Kuma container)
- Docker socket: not mounted into Kuma
- RPCStream does not depend on Kuma; Kuma can be started/restarted/stopped independently

Kuma monitors use only the existing RPCStream HTTP APIs:

| API | Purpose |
| --- | --- |
| `GET /healthz` | Watermark/stall-aware health (`200` ok or `503` stalled) |
| `GET /readyz` | HTTP readiness flag (`200 {"status":"ready"}` / `503 {"status":"starting"}`) |
| `GET /api/public/v1/overview` | Allowlisted public metrics for JSON Query monitors |

The internal `/api/v1/status` endpoint is **not** exposed publicly for Kuma and must remain
restricted to trusted operators.

## Start / stop

The local Compose stack uses `s3` for the local SeaweedFS S3 endpoint. Start RPCStream first:

```bash
# local parquet_s3 stack (eRPC + SeaweedFS + RPCStream, API-only)
docker compose --profile s3 up -d --build rpcstream

# optional monitoring service
docker compose --profile monitoring up -d uptime-kuma
```

Open the UI at:

`http://localhost:3001`

Stop only Kuma without affecting RPCStream:

```bash
docker compose --profile monitoring stop uptime-kuma
```

Restart only Kuma (monitor definitions and history persist in `uptime-data`):

```bash
docker compose --profile monitoring restart uptime-kuma
```

## First-time Kuma setup

1. Open `http://localhost:3001`.
2. On the initial database page choose **SQLite** and click **Next**. (Kuma 2.5.13 also offers
   Embedded MariaDB; this deployment uses the persisted SQLite file in the `uptime-data` volume.)
3. Create the initial admin account on the setup page. Use a local test password for local
   development; never commit real credentials or Push tokens.
4. Kuma stores the account, monitors and history inside `/app/data` in the `uptime-data` volume.
   Do not edit Kuma's SQLite database directly.

For a clean local test environment, remove the container and volume through Docker (not by editing
SQLite):

```bash
docker compose --profile monitoring stop uptime-kuma
docker compose --profile monitoring rm -f uptime-kuma
docker volume rm rpcstream_uptime-data
docker compose --profile monitoring up -d uptime-kuma
```

Run the volume removal only when you intentionally want to reset all Kuma configuration/history.

## Where monitor definitions are stored

Monitor definitions are **not** loaded from a file in this repository. Uptime Kuma 2.5.13 does not
offer a supported declarative file/env provisioning mechanism for monitors, and the old JSON
backup-import UI/handler is not available in this image. Definitions created in the Kuma UI are
persisted inside Kuma's SQLite database in the `uptime-data` Docker volume (`/app/data`), together
with history and the admin account. They survive Kuma restarts/recreations that keep the volume, but
a fresh/empty volume requires repeating the first-time setup and monitor creation above. Do not
edit Kuma's SQLite database directly; the supported backup approach is to back up the `data`
volume/directory. Never commit a volume backup or export containing Push tokens or password hashes.
This document and its monitor table are the version-controlled configuration reference; Push token
and operator credentials stay outside source control (`.env` is gitignored).

## Keeping the Push heartbeat Up

`RPCStream Heartbeat` is a Push monitor with a 90 second window: it becomes Down if no heartbeat is
sent for 90s. Run `scripts/kuma-heartbeat.mjs` continuously as an external process, for example
under systemd/user service:

```ini
[Unit]
Description=RPCStream Uptime Kuma heartbeat
After=network-online.target

[Service]
WorkingDirectory=/path/to/rpcstream
EnvironmentFile=/path/to/rpcstream/.env
ExecStart=/usr/bin/node scripts/kuma-heartbeat.mjs
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

For a one-off local test run `node scripts/kuma-heartbeat.mjs` in a terminal (or via the `node`
container used during verification). If the heartbeat process is stopped for more than 90 seconds,
Kuma intentionally records `No heartbeat in the time window` / Down until the next successful push.

## Monitor configuration (verified on Uptime Kuma 2.5.13)

All monitors are created through the normal Kuma UI (**Add New Monitor**). Kuma 2.5.13's HTTP JSON
Query monitor uses **JSONata** expressions and compares the extracted value with a condition and
expected value.

| Monitor | Kuma type | URL | Interval | Condition |
| --- | --- | --- | --- | --- |
| `RPCStream Heartbeat` | Push | Generated Push URL (see below) | 90s | heartbeat received within interval |
| `RPCStream Health` | HTTP(s) | `http://rpcstream:8080/healthz` | 60s | HTTP 2xx = Up; 503 = Down |
| `RPCStream Readiness` | HTTP(s) | `http://rpcstream:8080/readyz` | 60s | HTTP 200 = Up; 503 = Down |
| `RPCStream Runtime State` | HTTP(s) - Json Query | `http://rpcstream:8080/api/public/v1/overview` | 60s | JSONata `runtime.status`, condition `==`, expected `running` |
| `RPCStream Parquet Sink` | HTTP(s) - Json Query | `http://rpcstream:8080/api/public/v1/overview` | 60s | JSONata `storage.capability`, condition `==`, expected `micro_batch` |

### Monitor A: RPCStream Heartbeat (Push)

Create a **Push** monitor named `RPCStream Heartbeat` with heartbeat interval `90` seconds. Kuma
generates a Push URL containing a secret token; copy it through the UI, never commit it.

The repository includes a dependency-free Node.js heartbeat sender:

```bash
# one-time local configuration; .env is gitignored
cp .env.example .env
# edit .env and set KUMA_PUSH_URL from the Kuma Push monitor UI and optionally
# KUMA_HEARTBEAT_INTERVAL_SEC (default 90 seconds)
node scripts/kuma-heartbeat.mjs
```

The script reads `KUMA_PUSH_URL` and `KUMA_HEARTBEAT_INTERVAL_SEC` from the environment first, then
from a local untracked `.env` file (override path with `KUMA_ENV_FILE`). It sends an initial
heartbeat immediately and then every configured interval (default 90s), never logs the token, and
exits non-zero when the URL is missing or still contains the placeholder.

Kuma Push URLs are secret. `.env` is gitignored; `.env.example` contains placeholders only. Rotate
a Push token in the Kuma UI with **Reset Token**, then update your local `.env`/secret store and
restart the heartbeat process. Treat any previously shared token as exposed.

RPCStream also retains the optional `KUMA_PUSH_URL` environment hook (`docker-compose.yml`): when
set, successful Parquet micro-batch flushes send a fire-and-forget push with the flushed block range.
That is separate from the periodic Node.js heartbeat monitor above; do not confuse it with durable
progress monitoring.

### Monitor B: RPCStream Health

- Type: `HTTP(s)`
- URL: `http://rpcstream:8080/healthz`
- Interval: `60` seconds
- Actual response: `{"status":"ok","uptime_sec":...,"stalled":false,"stalled_sec":0,"stale_threshold_sec":300,"watermark_cursor":...}`
  with HTTP `200`; returns HTTP `503` and `"status":"stalled","stalled":true` when the commit
  watermark has not advanced past the stall threshold (`HEALTH_STALE_SEC`, default 300s).

### Monitor C: RPCStream Readiness

- Type: `HTTP(s)`
- URL: `http://rpcstream:8080/readyz`
- Interval: `60` seconds
- Actual response: HTTP `200` `{"status":"ready"}` after the health server starts; HTTP `503`
  `{"status":"starting"}` before ready.

Readiness is independent from ingestion lifecycle progress; it checks the HTTP server readiness
flag, not whether blocks are currently arriving.

### Monitor D: Runtime State (JSON Query)

- Type: `HTTP(s) - Json Query`
- URL: `http://rpcstream:8080/api/public/v1/overview`
- JSONata expression: `runtime.status`
- Condition: `==`
- Expected value: `running`
- Interval: `60` seconds

Actual public response includes `"runtime":{"status":"running","mode":"realtime","last_progress_at":"..."}`.
The public lifecycle mapping is `starting`, `running`, `stopping`, `stopped`, `completed`,
`degraded`, `unknown`; only `running` evaluates Up here. If the API is unreachable the monitor is
Down.

Verified failure test: with RPCStream stopped, Kuma recorded `Down` with message
`connect EHOSTUNREACH 172.18.0.4:8080`; after restarting RPCStream the next cycle recorded `Up`.

Verified JSON Query invalid/valid test: temporarily changing the expected value to `stopped`
produced `Down — JSON query does not pass (comparing running == stopped)`; restoring expected
`running` produced `Up — JSON query passes (comparing running == running)`.

### Monitor E: Commit Progress — documented limitation

A separate watermark-advancement monitor is **not** configured as a misleading static field check.
The public overview exposes:

- `progress.chain_head`
- `progress.processed_cursor`
- `progress.commit_watermark`
- `progress.lag_blocks`
- `runtime.last_progress_at`

However, Kuma's JSON Query evaluates only one response snapshot per request; it cannot compare a
watermark across time or prove continuous advancement from a single response. Low-volume/idle
periods are normal, and a non-empty `commit_watermark` does not prove the watermark is currently
advancing. The existing `/healthz` endpoint already implements stall detection (HTTP 503 when the
watermark stalls beyond `stale_threshold_sec`), so **Monitor B (`/healthz`)** covers stalled-progress
detection without exposing internal status or adding a polling service.

### Monitor F: Parquet Sink

- Type: `HTTP(s) - Json Query`
- URL: `http://rpcstream:8080/api/public/v1/overview`
- JSONata expression: `storage.capability`
- Condition: `==`
- Expected value: `micro_batch`
- Interval: `60` seconds

Actual public storage fields include:
`{"storage":{"capability":"micro_batch","buffered_rows":...,"estimated_buffered_bytes":...,"last_successful_flush_at":...,"successful_flush_batches_session":...,"rows_flushed_session":...,"bytes_written_session":...}}`.

This monitor verifies the public overview is reachable and the Parquet micro-batch sink capability
is advertised. Explicit flush failure state/last flush error is intentionally **not** exposed by
the public overview contract (`/api/v1/status` contains internal `sink.state` / `last_flush_error`,
which must remain internal). `last_successful_flush_at` is `null` before the first flush and idle
periods are normal, so this guide does not classify an idle sink as failed. For explicit sink
failure investigation, use trusted internal status/log access rather than weakening the public API.

## Local verification results (this environment)

- API-only image started successfully; `GET /healthz` `200`, `GET /readyz` `200`,
  `GET /api/v1/status` `200`, `GET /api/public/v1/overview` `200`, `GET /` `404` JSON.
- Network check from another container on `rpcstream_default`:
  `http://rpcstream:8080/healthz` returned HTTP `200`.
- Monitors `RPCStream Health`, `RPCStream Readiness`, `RPCStream Runtime State`,
  `RPCStream Parquet Sink` reached `Up`/`100%` initially; the Push monitor became `Up` after the
  heartbeat script sent `msg=rpcstream heartbeat` (tested with a placeholder-free local test URL).
- Failure test: stopping `rpcstream` made Health, Readiness, Runtime State and Parquet Sink report
  `Down` on the next cycle (`EHOSTUNREACH`); restarting RPCStream restored all four to `Up`.
- Persistence test: `docker compose --profile monitoring restart uptime-kuma` preserved all five
  monitor definitions and history; the RPCStream container ID/start time did not change.

## Production notes

- Keep `127.0.0.1:3001:3001` for local access. For remote production access, use an authenticated
  reverse proxy/tunnel or SSH port forwarding instead of publishing Kuma on all interfaces.
- Do not expose `/api/v1/status` publicly just to monitor; use `/api/public/v1/overview`,
  `/healthz` and `/readyz`.
- Do not mount `/var/run/docker.sock` into Kuma.
- Store Push Monitor tokens in an untracked `.env`/secret store or environment variables; rotate
  tokens if ever exposed.
- Kuma's data is in the named `uptime-data` volume; persistent restart is independent from
  RPCStream.
