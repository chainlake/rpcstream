# Docker notes

From the repository root:

```bash
# Production image (multi-stage: React build -> Go embed build -> distroless runtime)
docker build -t rpcstream:latest .
# Same Dockerfile also lives at the deployment path:
docker build -f deploy/docker/Dockerfile -t rpcstream:latest .

# Local compose stack (erpc + SeaweedFS S3 + rpcstream)
S3_ACCESS_KEY=minioadmin S3_SECRET_KEY=minioadmin \
  docker compose --profile s3 up -d --build
```

## Build shape

Multi-stage `Dockerfile`:

| Stage | Base | Purpose |
| --- | --- | --- |
| Frontend | `node:24-bookworm-slim` | `npm ci` from `web/package-lock.json` + `npm run build` |
| Go build | `golang:1.26-bookworm` | copies fresh `web/dist` into `internal/webui/dist` and builds static binary with embedded React assets |
| Runtime | `gcr.io/distroless/static-debian12:nonroot` | only `/app/rpcstream`, `pipeline.yaml` and `chain_profiles.yaml` |

The runtime image contains no Node.js, npm, Go compiler, `node_modules`, Nginx or frontend
source/build directories. Go embedding is compiled into `/app/rpcstream`; serving is performed by
the existing HTTP listener on `HEALTH_PORT`.

## Runtime routes

The single listener serves:

- `/` and client-side navigation paths: embedded React Web Console (`index.html`, `Cache-Control: no-cache`)
- `/assets/*`: embedded hashed Vite assets (`Cache-Control: public, max-age=31536000, immutable`)
- `/favicon.svg`: embedded favicon when present
- `/api/v1/status`: internal Runtime Status API (`Cache-Control: no-store`)
- `/api/public/v1/overview`: public allowlisted metrics (`Cache-Control: public, max-age=3, stale-while-revalidate=5`)
- `/healthz`, `/health`, `/readyz`: existing health/readiness endpoints

Unknown `/api/*` and `/health*` routes return the existing JSON error envelope and are never
served as SPA HTML. Missing `.js`/`.css`/other static assets return 404.

## Development without Docker

```bash
HEALTH_PORT=8080 go run ./cmd/rpcstream --config pipeline.yaml run
cd web && npm ci && npm run dev
```

Vite proxies `/api`, `/healthz`, `/readyz` to `http://localhost:8080`. Normal `go build` /
`go test` works without a frontend build because a tracked placeholder exists at
`internal/webui/dist/index.html`; the Docker build always replaces it with fresh frontend output.

## Existing runtime properties

- Entrypoint `/app/rpcstream`, default command `run`.
- `HEALTH_PORT=8080`, `EXPOSE 8080`.
- Non-root `nonroot:nonroot` distroless user.
- Existing environment (`PIPELINE_CONFIG`, `CHAIN_PROFILES_PATH`) and compose volumes
  (`pipeline.yaml` and `rpcstream-data`) are unchanged.

## Security note

Frontend embedding is not authentication. `/api/v1/status` is intended for trusted operators and
must be restricted at the network/proxy/tunnel boundary in production. `/api/public/v1/overview`
is the limited public contract. The listener keeps existing all-interface binding by default;
Cloudflare Worker integration and VPS access protection are separate future work.
