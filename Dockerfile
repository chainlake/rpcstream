# syntax=docker/dockerfile:1
# rpcstream production image: static Go binary on distroless.
ARG GO_VERSION=1.26

FROM golang:${GO_VERSION}-bookworm AS build
WORKDIR /src
# proxy.golang.org intermittently fails with HTTP/2 "stream error: INTERNAL_ERROR"
# on constrained links; disabling HTTP/2 makes module download reliable.
ENV GODEBUG=http2client=0
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build \
    -trimpath \
    -ldflags="-s -w" \
    -o /out/rpcstream \
    ./cmd/rpcstream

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
