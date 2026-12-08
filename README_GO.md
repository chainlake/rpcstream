# rpcstream-go · 批次二：可跑链路（RPC + 调度 + EVM + Runner + Blackhole）

> 目标：完全基于 Go 的高可用、稳定、高性能 `RPC-native deterministic blockchain streaming engine`。
> Python (`rpcstream/*.py`) 在批次一切换完成前保留为对照实现，不删除。

## 批次一回顾

- `go.mod`：`github.com/chainlake/rpcstream`，go 1.23，依赖只有 `cobra + yaml.v3`
- `cmd/rpcstream`：`config-validate / config-print / plan / version`
- `internal/config`：`pipeline.from/to/mode` 推断、`chain_profiles.yaml`、`topic/commit_watermark/cursor_state/DLQ` 派生
- `internal/watermark`：连续水位 + `max_gap_age/count/pending_completed` 强制解决
- `internal/planner`：`Backfill / Realtime CursorSource`
- `internal/engine`：流水线契约 + `PhaseTimings`

## 本批次交付（Batch 2）

- `internal/rpc`：`jsonrpc client + ResponseError/expected-warning + AdaptiveScheduler/熔断器`
  - 对标 `client/jsonrpc.py + client/models.py + scheduler/base.py + scheduler/adaptive.py`
  - 拥塞主信号=queue_wait，`latency_floor` 自适应目标，`expected warning(block-not-ready/not-synced)` 不收缩窗口不进熔断
- `internal/chain/evm`：`hex_to_dec + ParseBlock/ParseTransactions + Block/Tx Processor + Enrich(join receipt + block context)`
  - 与 `parser/parse_blocks.py + parse_transactions.py + processors.py + enrich.py` 语义一致
- `internal/runner`：`worker-pool + sink_gate(游标级背压) + watermark提交 + blackhole扇出`
  - 对标 `engine.py run_stream/_run_one/_finalize_checkpoint` 非EOS路径
- `internal/sink`：`Blackhole`（对标 `sinks/blackhole.py`），Kafka/Parquet/Databricks在批次三接同一接口
- `internal/tracker`：`eth_blockNumber` 轮询（realtime头，批次二先验证接线，完整realtime循环在批次三）
- `cmd/rpcstream`：新增 `run / run-backfill --from --to --workers`
  - 例：`go run ./cmd/rpcstream --config pipeline.yaml run-backfill --from 22000000 --to 22000005`

## 验证

```sh
export PATH=/tmp/opencode/go/bin:$PATH GOPATH=/tmp/opencode/gopath GOCACHE=/tmp/opencode/gocache
go test ./...
go build ./...
go run ./cmd/rpcstream --config pipeline.yaml config-validate
go run ./cmd/rpcstream --config pipeline.yaml run-backfill --from 22000000 --to 22000002
# 需要可达的 ERPC_BASE_URL；无网环境用单测的 fake fetcher 覆盖确定性
```

## 确定性公约（Go/Python 必须一致）

- `pipeline.name` 生成、`commit_watermark` 为唯一恢复点、`cursor_state key = key|cursor=N`
- `token_transfer` 直写、`receipt` 为内部依赖、`block` 上下文自动补齐
- 时间字段全部 `ms`，ID 生成后续批次与 Python `event_id_calculator` 对齐后加 golden 测试

## 下一步（Batch 3 预告）

1. `internal/sink/kafka`：`franz-go + Avro/Protobuf SchemaRegistry + EOS事务 + DLQ`
2. `internal/sink/storage`：`parquet_s3 + databricks + file_checkpoint`
3. `internal/chain/evm`：`receipt/log/trace + token_transfer` 全实体
4. `realtime` 完整循环：`tracker -> cursor_source -> runner -> watermark -> healthz/otel`
