# Docker notes

From the repository root:

**Go (production, `52.8 MB`):**
```bash
docker build -f deploy/docker/Dockerfile -t ghcr.io/chainlake/rpcstream-go:latest .
```

**Python (reference):**
```bash
docker build -t ghcr.io/chainlake/rpcstream:v0.2.0 .
```

## Local image workflow

```bash
docker build -f deploy/docker/Dockerfile -t rpcstream:dev .   # Go
# or
docker build -t rpcstream:dev .                                # Python
docker save rpcstream:dev -o rpcstream.tar
sudo k3s ctr images import rpcstream.tar
kubectl rollout restart deployment bsc-block-transaction -n ingestion
```

## Build shape

**Go (`deploy/docker/Dockerfile`):**

| Stage   | Purpose                                      |
| ------- | -------------------------------------------- |
| Builder | `golang:1.26` compiles static binary         |
| Runtime | `distroless/static` single binary only       |

**Python (`Dockerfile`):**

| Stage   | Purpose                                      |
| ------- | -------------------------------------------- |
| Builder | installs build tools and compiles deps       |
| Runtime | copies installed packages into a clean image |

The runtime image should contain the application and compiled dependencies, but not build tools.

## Dependency lockfile

**Go:** `go.mod` / `go.sum` (run `go mod tidy`).

**Python:** After changing `pyproject.toml`, run `uv lock` to refresh `uv.lock`, then `uv sync` to update the local environment.
