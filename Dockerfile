# syntax=docker/dockerfile:1
# rpcstream production image: React Web Console embedded in a static Go binary.
ARG GO_VERSION=1.26
ARG NODE_VERSION=24

FROM node:${NODE_VERSION}-bookworm-slim AS frontend
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/ ./
RUN npm run build

FROM golang:${GO_VERSION}-bookworm AS build
WORKDIR /src
# GOPROXY is a build-arg so each environment picks its fastest mirror:
#   CI (overseas):  proxy.golang.org,direct
#   local (CN/WG):  goproxy.cn,direct   (proxy.golang.org is blocked by tunnel)
# GODEBUG disables HTTP/2 to avoid proxy "stream error: INTERNAL_ERROR".
ARG GOPROXY_URL=https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY_URL} \
    GODEBUG=http2client=0
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# Replace the development placeholder with the fresh React production build.
RUN rm -rf ./internal/webui/dist && mkdir -p ./internal/webui/dist
COPY --from=frontend /src/web/dist/ ./internal/webui/dist/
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
