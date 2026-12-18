#!/usr/bin/env bash
# Docker-backed Parquet micro-batch S3 e2e tests.
#
# Requires a running Docker daemon. Builds the local SeaweedFS image once if it
# is not already present, then runs ./test/e2e against it. Extra arguments are
# forwarded to `go test` (e.g. `./test/e2e/run.sh -run TestE2ES3`).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

IMAGE="${SEAWEED_IMAGE:-seaweedfs-local:latest}"
if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
  echo "building SeaweedFS image: $IMAGE" >&2
  docker build -t "$IMAGE" docker/seaweed
fi

export RPCSTREAM_E2E_DOCKER=1
go test ./test/e2e -count=1 -v -timeout 10m "$@"
