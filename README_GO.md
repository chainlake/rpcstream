# rpcstream-go · 批次四：Kafka sink（franz-go + Registry + EOS）

> 目标：完全基于 Go 的高可用、稳定、高性能 `RPC-native deterministic blockchain streaming engine`。
> Python (`rpcstream/*.py`) 在批次一切换完成前保留为对照实现，不删除。

## 本批次交付（Batch 4）

- `internal/kafka/schema.go`：Avro schema（`["null",T]` + repeated array，字段顺序与Python一致）+ EVM 6实体 + DLQ/checkpoint/watermark_state系统schema
- `internal/kafka/registry.go`：最小Confluent Registry客户端（register-once per topic-value subject + id缓存 + `0x00+id+avro` wire format，与Python `AvroSerializer`输出字节兼容）+ 注册表关闭时JSON回退
- `internal/kafka/sink.go`：franz-go生产者
  - `key = kafka_partition_key（弹出） or id`，log timestamp = event ms
  - SASL PLAIN/SCRAM + TLS（含自签CA）、lz4/zstd/gzip/snappy、linger/batch
  - `Send`异步回调future、`SendCheckpoint`同步、`SendTombstone`（null value压实）、`SendTransaction`（EOS单事务，`eosMu`串行）
  - `slots`信号量实现`enqueue_timeout`背压（mirror `streaming.enqueue_timeout_ms`）
- `internal/kafka/factory.go`：从`pipeline.yaml`+env构建（`KAFKA_BOOTSTRAP_SERVERS/_SECURITY_PROTOCOL/_SASL_MECHANISM/_COMPRESSION_TYPE/_SCHEMA_REGISTRY_*`，用户名/密码/CA按配置中的env名读取），`transactional.id`模板渲染与Python `build_transactional_id`一致
- `internal/runner/eos.go`：EOS分支（business + checkpoint同一事务，`PreviewCompleted`决定水位行，提交后`MarkCompleted`+`OnAdvance`），`WithTransactor` + `TxRows`
- `internal/watermark`：新增`PreviewCompleted`（只读预演，不推进）
- `cmd/rpcstream/run.go`：`sink==kafka`时走真实Kafka；EOS强制`concurrency=1`单worker（串行语义）；`--sink blackhole`仍可无broker联调

## 验证

```sh
export PATH=/tmp/opencode/go/bin:$PATH GOPATH=/tmp/opencode/gopath GOCACHE=/tmp/opencode/gocache
go test ./...   # 全绿；kafka单测用httptest Registry stub，无需broker
go build ./...
```

- Registry roundtrip：encode→5字节头→decode，`kafka_partition_key`不进Avro
- EOS fake-transactor：2游标→2事务，各含business+checkpoint行，水位=51

## 确定性公约（Go/Python 必须一致）

- key规则、log timestamp、Avro字段/顺序、`transactional.id`模板变量
- `protobuf`模式暂不支持（factory明确报错，批次五处理）

## 下一步（Batch 5 预告）

1. Kafka resume：`checkpoint tail-scan reader` + `watermark_state`增量merge（对标`KafkaCheckpointReader/WatermarkStateReader`）
2. `internal/sink/storage`：`parquet_s3` + `databricks volume` + S3镜像checkpoint
3. `internal/chain/sui`：checkpoint/tx/event/object解析
4. `benchmark`（吞吐/延迟看板数据）+ OTel（trace/metrics/logs）+ Dockerfile/k8s
