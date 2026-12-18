# Docker notes

From the repository root:

```bash
# Production image (Go build -> distroless runtime; API-only service)
docker build -t rpcstream:latest .
# Same Dockerfile also lives at the deployment path:
docker build -f deploy/docker/Dockerfile -t rpcstream:latest .

# Local compose stack (eRPC + SeaweedFS S3 + RPCStream)
docker compose --profile s3 up -d --build rpcstream

# Optional Uptime Kuma monitoring (UI bound to 127.0.0.1:3001)
docker compose --profile monitoring up -d uptime-kuma
```

## Build shape

Multi-stage `Dockerfile`:

| Stage | Base | Purpose |
| --- | --- | --- |
| Go build | `golang:1.26-bookworm` | builds static binary from `./cmd/rpcstream` |
| Runtime | `gcr.io/distroless/static-debian12:nonroot` | only `/app/rpcstream`, `pipeline.yaml` and `chain_profiles.yaml` |

There is no Node.js/npm/frontend stage. The runtime image contains no `web/`, `node_modules/`,
compiler, Nginx or custom Web Console assets.

## Runtime routes

The single listener serves JSON APIs only:

- `/healthz`, `/health`: existing health/stall endpoints
- `/readyz`: existing readiness endpoint
- `/api/v1/status`: internal Runtime Status API (`Cache-Control: no-store`)
- `/api/public/v1/overview`: public allowlisted metrics (`Cache-Control: public, max-age=3, stale-while-revalidate=5`)

Unknown routes (including `/`, `/dashboard`, `/assets/*`) return the JSON 404 error envelope and
never serve HTML.

## Compose networking

`rpcstream` joins the Compose default network so it reaches `erpc:4000` and `seaweed:8333` by
service name, and the optional `uptime-kuma` service reaches it at `rpcstream:8080`. Host port
8080 is published for local API checks. Uptime Kuma is under the independent `monitoring` profile
and binds only `127.0.0.1:3001:3001`; it has no Docker socket access and is not required by
`rpcstream`.

## Development without Docker

```bash
HEALTH_PORT=8080 go run ./cmd/rpcstream --config pipeline.yaml run
```

`go build` / `go test` has no frontend or Node.js dependency.

## Existing runtime properties

- Entrypoint `/app/rpcstream`, default command `run`.
- `HEALTH_PORT=8080`, `EXPOSE 8080`.
- Non-root `nonroot:nonroot` distroless user.
- Existing environment (`PIPELINE_CONFIG`, `CHAIN_PROFILES_PATH`) and compose volumes
  (`pipeline.yaml` and `rpcstream-data`) are unchanged.

## Security note

This service does not provide authentication. `/api/v1/status` is intended for trusted operators
and must be restricted at the network/proxy/tunnel boundary in production. `/api/public/v1/overview`
is the limited public contract. Keep the Kuma UI bound to localhost (or behind an authenticated
tunnel/reverse proxy); never expose the Docker socket or commit Push Monitor tokens. See
[docs/monitoring/uptime-kuma.md](monitoring/uptime-kuma.md).
