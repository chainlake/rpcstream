package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
)

func loadYAML(t *testing.T, body string) *config.PipelineConfig {
	t.Helper()
	dir := t.TempDir()
	p := filepath.Join(dir, "pipeline.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHAIN_PROFILES_PATH", "profiles/chain_profiles.yaml")
	cfg, err := config.LoadPipelineConfig(p)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	return cfg
}

const baseYAML = `
pipeline:
  from: "checkpoint"
chain:
  name: "ethereum"
  network: "mainnet"
entities: ["block"]
erpc:
  project_id: main
  base_url: http://localhost:4000
  timeout_sec: 10
  max_retries: 1
  inflight: {max_inflight: 4, min_inflight: 1}
`

func TestSinkMappingWithFlushPolicy(t *testing.T) {
	cfg := loadYAML(t, baseYAML+`
sink:
  type: databricks_volume
  flush:
    interval_seconds: 300
    target_file_size_mb: 128
    max_file_size_mb: 512
    flush_on_shutdown: true
databricks:
  host: ""
  catalog: raw
  schema: ethereum
  volume: landing
`)
	if cfg.Sink != "databricks" {
		t.Fatalf("sink alias not normalized: %q", cfg.Sink)
	}
	rt, err := config.Resolve(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if rt.SinkType != "databricks" {
		t.Fatalf("runtime sink = %q", rt.SinkType)
	}
	if rt.Flush.IntervalSeconds != 300 || rt.Flush.TargetFileSizeMB != 128 || rt.Flush.MaxFileSizeMB != 512 {
		t.Fatalf("flush policy = %+v", rt.Flush)
	}
	if rt.Flush.FlushOnShutdown == nil || !*rt.Flush.FlushOnShutdown {
		t.Fatalf("flush_on_shutdown should default true, got %v", rt.Flush.FlushOnShutdown)
	}
}

func TestFlushPolicyPrecedenceAndExplicitFalse(t *testing.T) {
	cfg := loadYAML(t, baseYAML+`
sink: parquet_s3
flush:
  interval_seconds: 30
  max_file_size_mb: 32
s3:
  endpoint: http://localhost:9000
  bucket: lakehouse
  flush:
    interval_seconds: 45
    max_buffer_records: 5000
    flush_on_shutdown: false
`)
	f := cfg.EffectiveFlush("parquet_s3")
	if f.IntervalSeconds != 45 {
		t.Fatalf("sink-specific flush should win over root: %+v", f)
	}
	if f.MaxFileSizeMB != 32 {
		t.Fatalf("root max_file_size_mb lost: %+v", f)
	}
	if f.MaxBufferRecords != 5000 {
		t.Fatalf("max_buffer_records = %d", f.MaxBufferRecords)
	}
	if f.FlushOnShutdown == nil || *f.FlushOnShutdown {
		t.Fatalf("explicit false flush_on_shutdown lost: %+v", f)
	}
}

func TestLegacyFlatFlushStillWorks(t *testing.T) {
	cfg := loadYAML(t, baseYAML+`
sink: parquet_s3
s3:
  endpoint: http://localhost:9000
  bucket: lakehouse
  flush_interval_sec: 120
  flush_max_rows: 200000
  flush_max_blocks: 300
`)
	f := cfg.EffectiveFlush("parquet_s3")
	if f.IntervalSeconds != 120 || f.MaxRows != 200000 || f.MaxBlocks != 300 {
		t.Fatalf("legacy fields not preserved: %+v", f)
	}
	if f.TargetFileSizeMB != 128 || f.MaxFileSizeMB != 512 {
		t.Fatalf("new defaults not applied: %+v", f)
	}
}

func TestMaxBufferBytesMBConfigAndPrecedence(t *testing.T) {
	cfg := loadYAML(t, baseYAML+`
sink: parquet_s3
flush:
  max_buffer_bytes_mb: 16
s3:
  endpoint: http://localhost:9000
  bucket: lakehouse
  flush:
    max_buffer_bytes_mb: 24
`)
	f := cfg.EffectiveFlush("parquet_s3")
	if f.MaxBufferBytesMB != 24 {
		t.Fatalf("max_buffer_bytes_mb sink override lost: %+v", f)
	}
}

func TestMaxBufferBytesMBDefault(t *testing.T) {
	cfg := loadYAML(t, baseYAML+`
sink: parquet_s3
s3:
  endpoint: http://localhost:9000
  bucket: lakehouse
`)
	f := cfg.EffectiveFlush("parquet_s3")
	if f.MaxBufferBytesMB != 32 {
		t.Fatalf("max_buffer_bytes_mb default = %v, want 32", f.MaxBufferBytesMB)
	}
}

func TestNegativeMaxBufferBytesMBRejected(t *testing.T) {
	p := filepath.Join(t.TempDir(), "pipeline.yaml")
	body := baseYAML + `
sink: parquet_s3
s3:
  endpoint: http://localhost:9000
  bucket: lakehouse
  flush:
    max_buffer_bytes_mb: -1
`
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHAIN_PROFILES_PATH", "profiles/chain_profiles.yaml")
	if _, err := config.LoadPipelineConfig(p); err == nil {
		t.Fatal("expected negative max_buffer_bytes_mb to fail validation")
	}
}

func TestInlineSinkMaxBufferBytesMB(t *testing.T) {
	cfg := loadYAML(t, baseYAML+`
sink:
  type: parquet_s3
  flush:
    max_buffer_bytes_mb: 20
s3:
  endpoint: http://localhost:9000
  bucket: lakehouse
`)
	if got := cfg.EffectiveFlush("parquet_s3").MaxBufferBytesMB; got != 20 {
		t.Fatalf("inline max_buffer_bytes_mb = %v, want 20", got)
	}
}
