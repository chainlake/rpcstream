# syntax=docker/dockerfile:1
# rpcstream-go production image: static binary on distroless.
ARG GO_VERSION=1.26

FROM golang:${GO_VERSION}-bookworm AS build
WORKDIR /src
# Vendored deps (go mod vendor) make the build fully offline and immune to
# proxy.golang.org HTTP/2 stream errors on constrained links.
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -mod=vendor \
    -trimpath \
    -ldflags="-s -w" \
    -o /out/rpcstream \
    ./cmd/rpcstream \
    || { echo "=== VENDOR BUILD FAILED ==="; ls -la vendor/ | head -5; cat vendor/modules.txt | head -5; go build -mod=vendor ./cmd/rpcstream 2>&1 | head -40; exit 1; }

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
