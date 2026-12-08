# rpcstream-go · 批次一：生产级骨架 + 确定性核心

> 目标：完全基于 Go 的高可用、稳定、高性能 `RPC-native deterministic blockchain streaming engine`。
> Python (`rpcstream/*.py`) 在批次一切换完成前保留为对照实现，不删除。

## 本批次交付（Batch 1）

- `go.mod`：`github.com/chainlake/rpcstream`，go 1.23，依赖只有 `cobra + yaml.v3`
- `cmd/rpcstream`：`config-validate / config-print / plan / version`
  - `pipeline.yaml` 解析语义与 Python `loader.py + schema.py` 一致
  - 已验证：`go run ./cmd/rpcstream --config pipeline.yaml config-validate` → OK
- `internal/config`：`config.go / naming.go / loader.go / profiles.go / resolver.go`
  - `pipeline.from/to/mode` 推断、`chain_profiles.yaml` 解析、`topic/commit_watermark/cursor_state/DLQ` 派生
  - `SINK_TYPE / ERPC_BASE_URL / CHAIN_PROFILES_PATH` 环境覆盖
- `internal/watermark`：`WatermarkManager`（`state/checkpoint.py` 核心移植）
  - 连续水位、`max_gap_age/count/pending_completed` 强制解决、`RequiresCursorState` 窗口、`tombstone` 回收口
  - 单测：`TestContiguousAdvance / TestGapCountBoundForceResolves / TestIdempotentReplays`
- `internal/planner`：`Backfill / Realtime CursorSource`（`planner/cursor_source.py` 移植）
- `internal/engine`：流水线契约（`fetch->process->decode->enrich->sink->checkpoint`）+ `PhaseTimings`
- `internal/logger`：JSON 日志，字段兼容 Python `JsonLogger`
- `internal/health`：`/healthz / /readyz`

## 验证

```sh
export PATH=/tmp/opencode/go/bin:$PATH GOPATH=/tmp/opencode/gopath GOCACHE=/tmp/opencode/gocache
go test ./...
go build ./...
go run ./cmd/rpcstream --config pipeline.yaml config-validate
go run ./cmd/rpcstream --config pipeline.yaml config-print
```

## 下一步（Batch 2 预告）

1. `internal/rpc`：`jsonrpc client + AdaptiveScheduler + 熔断器`（对标 `client/* + scheduler/adaptive.py`）
2. `internal/chain/evm`：`fetcher + parser + enrich + schema`（对标 `adapters/evm/*`）
3. `internal/engine/runner`：`worker-pool + sink_gate + checkpoint finalize` 真正可跑 `backfill -> blackhole`
4. `internal/sink`：`kafka (franz-go) + parquet_s3 + file_checkpoint`

## 确定性公约（Go/Python 必须一致）

- `pipeline.name` 生成、`commit_watermark` 为唯一恢复点、`cursor_state key = key|cursor=N`
- `token_transfer` 直写、`receipt` 为内部依赖、`block` 上下文自动补齐
- 时间字段全部 `ms`，ID 生成后续批次与 Python `event_id_calculator` 对齐后加 golden 测试
