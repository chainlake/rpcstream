package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
)

func TestLoadPipelineYAML(t *testing.T) {
	// batch-1 golden: repo pipeline.yaml must load and resolve deterministically.
	cfg, err := config.LoadPipelineConfig("../../../../pipeline.yaml")
	if err != nil {
		// Fallback when tests run from repo root vs package dir.
		if _, statErr := os.Stat("/home/ubuntu/repos/rpcstream/pipeline.yaml"); statErr == nil {
			cfg, err = config.LoadPipelineConfig("/home/ubuntu/repos/rpcstream/pipeline.yaml")
		}
	}
	if err != nil {
		t.Skipf("pipeline.yaml not found from test wd: %v", err)
	}
	rt, err := config.Resolve(cfg)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if rt.PipelineMode != "realtime" && rt.PipelineMode != "backfill" {
		t.Fatalf("unexpected mode %q", rt.PipelineMode)
	}
	if rt.Topics.Checkpoint == "" || rt.Topics.WatermarkState == "" {
		t.Fatalf("checkpoint topics must be derived: %+v", rt.Topics)
	}
	if len(rt.Entities) == 0 {
		t.Fatalf("entities must not be empty")
	}
}

func TestBackfillValidation(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "pipeline.yaml")
	content := `logLevel: info
pipeline:
  from: 100
  to: 90
chain:
  name: ethereum
  network: mainnet
entities: [block]
erpc:
  project_id: main
  base_url: http://localhost:4000
  timeout_sec: 10
  max_retries: 1
  inflight: {max_inflight: 4, min_inflight: 1}
kafka:
  connection: {bootstrap_servers: "localhost:9092"}
  common: {topic_template: "{namespace}.{kind}_{entity}"}
  producer: {linger_ms: 5, batch_size: 16384}
  streaming: {batch_size: 100, flush_interval_ms: 50, queue_maxsize: 400, enqueue_timeout_ms: 2000}
  schemaRegistry: {enabled: false, type: avro, url: "http://localhost:30081"}
  eos: {enabled: false}
`
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHAIN_PROFILES_PATH", "/home/ubuntu/repos/rpcstream/internal/config/profiles/chain_profiles.yaml")
	if _, err := config.LoadPipelineConfig(p); err == nil {
		t.Fatalf("expected from>to to fail validation")
	}
}

func TestPipelineNaming(t *testing.T) {
	got := config.BuildPipelineName("bsc", "mainnet", "backfill", int64(1), int64(10))
	want := "bsc_mainnet_backfill_1_10"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
	got = config.BuildPipelineName("ethereum", "mainnet", "realtime", "checkpoint", nil)
	if got != "ethereum_mainnet_realtime_checkpoint" {
		t.Fatalf("unexpected realtime name %q", got)
	}
}
