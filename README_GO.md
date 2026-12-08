# rpcstream-go · 批次三：全实体 + DLQ + 文件检查点 + realtime

> 目标：完全基于 Go 的高可用、稳定、高性能 `RPC-native deterministic blockchain streaming engine`。
> Python (`rpcstream/*.py`) 在批次一切换完成前保留为对照实现，不删除。

## 批次三交付（Batch 3）

- `internal/chain/evm/receipts.go`：`ParseReceipts`（receipt+log扁平化，`null` receipts/`logs:null`视为空，绝不打断游标）
- `internal/chain/evm/traces.go`：`ParseTraceBlock`（parity）+ `ParseDebugTraceBlock`（geth callTracer递归`flattenCall`）+ `ParseTracesAuto`分发
- `internal/chain/evm/decode.go`：`DecodeLogs`（ERC20/721/1155 single/batch，topic/word算术与Python一致）
- `internal/chain/evm/identity.go`：`EventID/EventTimestampMs/FinalizeRow`（sink交付前统一打`id + ingest_timestamp`，下游按`(block_number,id)`去重）
- `internal/chain/evm/evm.go/fetcher.go`：全实体扇出（block/tx复用一次`getBlock`，receipt/log走`getBlockReceipts`，trace走`debug_traceBlockByNumber`，`token_transfer`由log派生）+ `type`字段补齐（与Python `asdict`一致）
- `internal/dlq/dlq.go`：统一DLQ记录（确定性id、指数退避`next_retry_at`、`ShouldRetry`、replay过滤）
- `internal/checkpoint/`：`FileStore`（原子写tmp+rename，identity失配从零开始；比Python多比对`chain_uid/type/network`，文件格式完全兼容）+ key helpers
- `internal/runner/realtime.go` + runner升级：`RunRealtime`（tracker头跟随，ctrl-C优雅停）、`WithDLQ`（fetch失败即写DLQ记录）、`OnAdvance`（水位推进回调）、交付前`FinalizeRow`
- `cmd/rpcstream/run.go`：真接线——`wireRunner`（checkpoint resume + tracker + runner + DLQ + file-checkpoint持久化）；`run`走realtime，`run-backfill`支持断点续跑（watermark+1优先于`--from`）

## 验证

```sh
export PATH=/tmp/opencode/go/bin:$PATH GOPATH=/tmp/opencode/gopath GOCACHE=/tmp/opencode/gocache
go test ./...   # 全绿，含 httptest 端到端
go build ./...
```

端到端（`internal/runner/e2e_test.go`，httptest stubbed JSON-RPC）：
`scheduler -> Fetch(6实体) -> runner(2 workers) -> blackhole`，
2个游标 ×（block/tx/receipt/log/token_transfer各1 + trace 2）= 14 rows，水位=101。

## 确定性公约（Go/Python 必须一致）

- `pipeline.name`、`commit_watermark`唯一恢复点、`cursor_state key`
- `token_transfer`直写、`receipt`内部依赖、`block`上下文自动补齐
- `id`算法（`block_/enriched_transaction_/log_/token_transfer_/trace_`前缀）与Python `EventIdCalculator`一致
- 文件检查点JSON字段与Python `FileCheckpointReader`互认

## 下一步（Batch 4 预告）

1. `internal/sink/kafka`：`franz-go`生产者 + SchemaRegistry（Avro/Protobuf）+ EOS事务 + DLQ topic
2. `internal/sink/storage`：`parquet_s3` + `databricks volume` + S3镜像checkpoint
3. `internal/chain/sui`：Sui checkpoint/tx/event/object解析
4. `benchmark/dlq-replay/config`命令 + OTel（trace/metrics）+ Dockerfile/k8s
