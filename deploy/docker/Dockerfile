# syntax=docker/dockerfile:1
# rpcstream-go production image: static binary on distroless.
ARG GO_VERSION=1.26

FROM golang:${GO_VERSION}-bookworm AS build
WORKDIR /src
# proxy.golang.org HTTP/2 stream errors (INTERNAL_ERROR) are common on
# constrained links. Disable HTTP/2 and fall back between proxies.
ENV GODEBUG=http2client=0 \
    GOPROXY=https://proxy.golang.org,https://goproxy.cn,direct
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build \
    -trimpath \
    -ldflags="-s -w" \
    -o /out/rpcstream \
    ./cmd/rpcstream \
    || { echo "=== GO BUILD FAILED ==="; go version; go env GOPATH GOMODCACHE GOCACHE GOFLAGS; ls -la ./cmd/rpcstream/; go build ./cmd/rpcstream 2>&1 | head -50; exit 1; }

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=build /out/rpcstream /app/rpcstream
COPY pipeline.yaml /app/pipeline.yaml
COPY internal/config/profiles/chain_profiles.yaml /app/chain_profiles.yaml
ENV PIPELINE_CONFIG=/app/pipeline.yaml \
    CHAIN_PROFILES_PATH=/app/chain_profiles.yaml \
    HEALTH_PORT=8080
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/app/rpcstream"]
CMD ["run"]
