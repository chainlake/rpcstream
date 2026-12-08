package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
)

func makeBaseConfig(t *testing.T) *config.PipelineConfig {
	t.Helper()
	t.Setenv("CHAIN_PROFILES_PATH", "/home/ubuntu/repos/rpcstream/internal/config/profiles/chain_profiles.yaml")
	dir := t.TempDir()
	p := filepath.Join(dir, "pipeline.yaml")
	content := `
logLevel: info
pipeline:
  name: base_pipe
  from: checkpoint
chain:
  name: bsc
  network: mainnet
entities: [block, transaction]
erpc:
  project_id: main
  base_url: http://localhost:30040
  timeout_sec: 10
  max_retries: 1
  inflight:
    min_inflight: 1
    max_inflight: 10
    initial_inflight: 5
    latency_target_ms: 100
engine:
  concurrency: 1
kafka:
  connection: {bootstrap_servers: "localhost:9092"}
  common: {topic_template: "{namespace}.{kind}_{entity}"}
  producer: {linger_ms: 50, batch_size: 65536, compression_type: lz4}
  streaming: {batch_size: 100, flush_interval_ms: 50, queue_maxsize: 100}
  schemaRegistry: {enabled: false, type: avro, url: "http://localhost:30081"}
  eos: {enabled: true, transactional_id_template: "{pipeline}.{chain_uid}.{entities}.{hostname}.{pid}", transaction_timeout_ms: 60000}
`
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	cfg, err := config.LoadPipelineConfig(p)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	return cfg
}

func TestApplyRuntimeOverridesBackfillAndPipelineName(t *testing.T) {
	cfg := makeBaseConfig(t)
	mode := "backfill"
	from := any(int64(10))
	to := any(int64(20))
	opts := config.OverrideOptions{
		Mode:        &mode,
		From:        from,
		FromSet:     true,
		To:          to,
		ToSet:       true,
		Entities:    []string{"trace"},
		EntitiesSet: true,
	}
	eff, err := config.ApplyRuntimeOverrides(cfg, opts)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if eff.Pipeline.Mode == nil || *eff.Pipeline.Mode != "backfill" {
		t.Fatalf("mode got %v want backfill", eff.Pipeline.Mode)
	}
	if eff.Pipeline.From != int64(10) {
		t.Fatalf("from got %v %T want 10", eff.Pipeline.From, eff.Pipeline.From)
	}
	if toVal, ok := eff.Pipeline.To.(int64); !ok || toVal != 20 {
		t.Fatalf("to got %v %T want 20", eff.Pipeline.To, eff.Pipeline.To)
	}
	if eff.Pipeline.Name == nil || *eff.Pipeline.Name != "bsc_mainnet_backfill_10_20" {
		t.Fatalf("name got %v want bsc_mainnet_backfill_10_20", eff.Pipeline.Name)
	}
	if len(eff.Entities) != 1 || eff.Entities[0] != "trace" {
		t.Fatalf("entities got %v want [trace]", eff.Entities)
	}
}

func TestApplyRuntimeOverridesClearsEndBlockForRealtime(t *testing.T) {
	cfg := makeBaseConfig(t)
	// First go to backfill.
	modeBF := "backfill"
	bf, err := config.ApplyRuntimeOverrides(cfg, config.OverrideOptions{
		Mode:    &modeBF,
		From:    int64(10),
		FromSet: true,
		To:      int64(20),
		ToSet:   true,
	})
	if err != nil {
		t.Fatalf("backfill apply: %v", err)
	}
	// Now switch to realtime.
	modeRT := "realtime"
	eff, err := config.ApplyRuntimeOverrides(bf, config.OverrideOptions{
		Mode:    &modeRT,
		From:    "chainhead",
		FromSet: true,
	})
	if err != nil {
		t.Fatalf("realtime apply: %v", err)
	}
	if eff.Pipeline.Mode == nil || *eff.Pipeline.Mode != "realtime" {
		t.Fatalf("mode got %v", eff.Pipeline.Mode)
	}
	if eff.Pipeline.From != "chainhead" {
		t.Fatalf("from got %v want chainhead", eff.Pipeline.From)
	}
	if eff.Pipeline.To != nil {
		t.Fatalf("to should be nil in realtime, got %v", eff.Pipeline.To)
	}
	if eff.Pipeline.Name == nil || *eff.Pipeline.Name != "bsc_mainnet_realtime_chainhead" {
		t.Fatalf("name got %v want bsc_mainnet_realtime_chainhead", eff.Pipeline.Name)
	}
}

func TestApplyRuntimeOverridesCanDisableEOS(t *testing.T) {
	cfg := makeBaseConfig(t)
	if !cfg.Kafka.EOS.Enabled {
		t.Fatalf("base should have eos enabled")
	}
	disabled := false
	eff, err := config.ApplyRuntimeOverrides(cfg, config.OverrideOptions{EOSEnabled: &disabled})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if eff.Kafka.EOS.Enabled {
		t.Fatalf("expected eos disabled")
	}
}

func TestApplyRuntimeOverridesCanOverrideEngineConcurrency(t *testing.T) {
	cfg := makeBaseConfig(t)
	v := 3
	eff, err := config.ApplyRuntimeOverrides(cfg, config.OverrideOptions{EngineConcurrency: &v})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if eff.Engine.Concurrency != 3 {
		t.Fatalf("got %d want 3", eff.Engine.Concurrency)
	}
}

func TestSinkTypeAndErpcBaseURLEnvOverridesViaResolver(t *testing.T) {
	t.Setenv("CHAIN_PROFILES_PATH", "/home/ubuntu/repos/rpcstream/internal/config/profiles/chain_profiles.yaml")
	t.Setenv("SINK_TYPE", "parquet_s3")
	t.Setenv("ERPC_BASE_URL", "http://override:30040")
	dir := t.TempDir()
	p := filepath.Join(dir, "pipeline.yaml")
	content := `
logLevel: info
pipeline:
  from: checkpoint
chain:
  name: bsc
  network: mainnet
entities: [block]
erpc:
  project_id: main
  base_url: http://localhost:30040
  timeout_sec: 10
  max_retries: 1
  inflight: {max_inflight: 5}
kafka:
  connection: {bootstrap_servers: localhost:9092}
  common: {topic_template: "{namespace}.{kind}_{entity}"}
  producer: {linger_ms: 5, batch_size: 16384}
  streaming: {batch_size: 100, flush_interval_ms: 50, queue_maxsize: 400, enqueue_timeout_ms: 2000}
  schemaRegistry: {enabled: false, type: avro, url: "http://localhost:30081"}
  eos: {enabled: false}
sink: kafka
`
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	cfg, err := config.LoadPipelineConfig(p)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	rt, err := config.Resolve(cfg)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if rt.SinkType != "parquet_s3" {
		t.Fatalf("sink got %q want parquet_s3 via env", rt.SinkType)
	}
	if rt.Client.BaseURL != "http://override:30040/main/evm/56" {
		t.Fatalf("erpc base got %q", rt.Client.BaseURL)
	}
	if rt.S3 == nil {
		t.Fatalf("S3 should be populated when sink is parquet_s3")
	}
}
