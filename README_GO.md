# rpcstream-go · 批次五：Kafka resume + 存储 sink + Sui + benchmark/OTel/Docker

> 目标：完全基于 Go 的高可用、稳定、高性能 `RPC-native deterministic blockchain streaming engine`。
> Python (`rpcstream/*.py`) 在批次一切换完成前保留为对照实现，不删除。

## 本批次交付（Batch 5）

- `internal/kafka/resume.go`：Kafka resume（对标`KafkaCheckpointReader/WatermarkStateReader`）
  - metadata + ListOffsets(-2/-1) 求分区起止（替代`get_watermark_offsets`）
  - checkpoint渐进tail-scan（1/500/full）按`pipeline|entities` key取最新
  - `StateLoader`常驻direct consumer，`Load`只返回delta（`updated_at_ms`版本守卫，`committed`以下剪枝）
  - 冷启动全量bootstrap（对标Python legacy fallback）
- `internal/watermark`：`MergeExternal/HydrateExternal`（版本守卫合并）+ `stateVersions`随水位推进产出`tombstone`
- `cmd/rpcstream/run.go`：kafka模式冷启动（checkpoint→resume→state hydrate）+ `kafkaMaintenance`
  （1s外部state刷新merge + checkpoint flush + tombstone压实 + 退出时最终flush）
- `internal/storage`：对象存储sink（对标`parquet_s3/databricks_writer`）
  - `EncodeRows`：parquet-go编码（schema列顺序用`Lookup`+行内值按列升序，repeated/rep-def正确）
  - `Sink`：按entity缓冲→hive key `chain=<slug>/entity=<e>/event_date=<d>/part-<f>-<l>.parquet`→上传；
    future在**flush时**resolve（水位只推进已持久化数据）；checkpoint+`_checkpoint`镜像
  - `S3Uploader`（aws-sdk-go-v2，path-style兼容MinIO/SeaweedFS）和`DatabricksUploader`（Files API PUT）
- `internal/chain/sui` + `internal/chain`：Sui JSON-RPC请求层 + 链路由（`evm`全量/`sui`显式未实现，与Python一致）
- `cmd benchmark`：有界backfill压测，JSON摘要（cursors/rows、cursors_per_s、rows_per_s、水位）
- `internal/obs` + 接线：OTLP/gRPC trace（TraceIDRatio采样）+ metrics（5s），各信号独立env门控，关闭时noop
- `deploy/docker/Dockerfile`（distroless静态镜像）+ `deploy/k8s/rpcstream-go-deploy.yaml`（单写者/health探针/资源）

## 验证

```sh
export PATH=/tmp/opencode/go/bin:$PATH GOPATH=/tmp/opencode/gopath GOCACHE=/tmp/opencode/gocache
go test ./...   # 全绿；kafka/storage需broker/对象存储才做e2e（单测覆盖编码+策略）
go build ./...
go run ./cmd/rpcstream benchmark --from 22000000 --to 22000002 --workers 4
docker build -f deploy/docker/Dockerfile -t rpcstream-go:batch5 .
```

调试记录：parquet-go行内值必须按列索引升序排列（Group是map），否则writer分流错乱panic；
空值必须用`NullValue()`；repeated空列表记def 0。

## 确定性公约（Go/Python 必须一致）

- key规则、log timestamp、Avro字段/顺序、`transactional.id`模板变量
- hive文件名携带cursor区间（重跑覆盖同一对象，bronze按`(block_number,id)`去重）
- `protobuf` registry模式暂不支持（factory明确报错）

## E2E 已验证（WSL/ETH 主网实测，2026-12-08）

- 基建：`docker compose --profile s3 up erpc-init erpc seaweed`（本地 eRPC :4000 + SeaweedFS :9000/:8888）
- `run-backfill 3块 blackhole`：5151 行，水位连续，~2s（含公网上游 RPC）
- `run-backfill 3块 parquet_s3`：2s 落盘，hive key `chain=ethereum-mainnet/entity=*/event_date=*/part-<f>-<l>.parquet`，pyarrow 验 3599 行 log、确定性 id 俱全，`_checkpoint/checkpoint.json` 镜像同步
- `run 45s realtime`：跟头 6 块 7037 行，水位连续
- `docker build -f deploy/docker/Dockerfile` + 容器内 backfill：2044 行通过
- 修掉的真 bug：eRPC path 后缀（`/main/evm/1`）、gzip 重复 Accept-Encoding、backfill 尾部 flush、Send 入队即 resolve（此前逐实体卡 60s）、文件名区间 min/max

## 后续（按需，不阻塞生产切换）

1. Kafka/对象存储的e2e冒烟（redpanda + MinIO docker-compose）
2. `protobuf` Schema Registry支持
3. realtime dashboard（对标Python benchmark TUI）
4. Sui解析/装饰（等Python侧先定schema）
