package config_test

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
)

func writePipelineYAML(t *testing.T, content string) string {
	t.Helper()
	dir := t.TempDir()
	p := filepath.Join(dir, "pipeline.yaml")
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatalf("write pipeline: %v", err)
	}
	return p
}

func chainProfilesEnv(t *testing.T) {
	t.Helper()
	t.Setenv("CHAIN_PROFILES_PATH", "/home/ubuntu/repos/rpcstream/internal/config/profiles/chain_profiles.yaml")
}

func TestLoadPipelineConfigResolvesChainProfileFields(t *testing.T) {
	chainProfilesEnv(t)
	p := writePipelineYAML(t, `
logLevel: info
pipeline:
  from: checkpoint
tracker:
  poll_interval: 0.5
chain:
  name: bsc
  network: mainnet
entities:
  - block
erpc:
  project_id: main
  base_url: http://localhost:30040
  timeout_sec: 10
  max_retries: 1
  inflight:
    max_inflight: 5
    latency_target_ms: 1000
kafka:
  connection:
    bootstrap_servers: localhost:9092
  common: {}
  producer:
    linger_ms: 50
    batch_size: 1024
  streaming: {}
`)

	cfg, err := config.LoadPipelineConfig(p)
	if err != nil {
		t.Fatalf("LoadPipelineConfig: %v", err)
	}
	if cfg.Chain.UID != "evm:56" {
		t.Fatalf("chain uid got %q want evm:56", cfg.Chain.UID)
	}
	if cfg.Chain.Type != "evm" {
		t.Fatalf("chain type got %q want evm", cfg.Chain.Type)
	}
	if cfg.Chain.Name != "bsc" {
		t.Fatalf("chain name got %q", cfg.Chain.Name)
	}
	if cfg.Chain.Network != "mainnet" {
		t.Fatalf("network got %q", cfg.Chain.Network)
	}
	if cfg.Pipeline.Name == nil || *cfg.Pipeline.Name != "bsc_mainnet_realtime_checkpoint" {
		t.Fatalf("pipeline name got %v want bsc_mainnet_realtime_checkpoint", cfg.Pipeline.Name)
	}
	rt, err := config.Resolve(cfg)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if rt.Scheduler.MinInflight != 1 {
		t.Fatalf("min_inflight got %d", rt.Scheduler.MinInflight)
	}
	if rt.Scheduler.MaxInflight != 5 {
		t.Fatalf("max_inflight got %d", rt.Scheduler.MaxInflight)
	}
	if rt.Scheduler.InitialInflight != 2 {
		t.Fatalf("initial_inflight got %d want 2 (max/2)", rt.Scheduler.InitialInflight)
	}
	if rt.Engine.Concurrency != 0 {
		t.Fatalf("engine concurrency got %d want 0 adaptive", rt.Engine.Concurrency)
	}
	if rt.Engine.MaxInflight != 5 {
		t.Fatalf("engine max_inflight got %d want 5", rt.Engine.MaxInflight)
	}
	wantPoll := 0.225 // 0.45 * 0.5
	if math.Abs(rt.Tracker.PollInterval-wantPoll) > 1e-6 {
		t.Fatalf("poll_interval got %f want %f", rt.Tracker.PollInterval, wantPoll)
	}
}

func TestBuildPipelineNameRealtimeAndBackfill(t *testing.T) {
	got := config.BuildPipelineName("bsc", "mainnet", "realtime", "chainhead", nil)
	if got != "bsc_mainnet_realtime_chainhead" {
		t.Fatalf("got %q want bsc_mainnet_realtime_chainhead", got)
	}
	got = config.BuildPipelineName("bsc", "mainnet", "realtime", "checkpoint", nil)
	if got != "bsc_mainnet_realtime_checkpoint" {
		t.Fatalf("got %q", got)
	}
	got = config.BuildPipelineName("bsc", "mainnet", "backfill", int64(100), int64(200))
	if got != "bsc_mainnet_backfill_100_200" {
		t.Fatalf("got %q want bsc_mainnet_backfill_100_200", got)
	}
	// Also with int values.
	got = config.BuildPipelineName("bsc", "mainnet", "backfill", 100, 200)
	if got != "bsc_mainnet_backfill_100_200" {
		t.Fatalf("int variant got %q", got)
	}
}

func TestTrackerPollIntervalScalesWithChainBlockTime(t *testing.T) {
	chainProfilesEnv(t)
	p := writePipelineYAML(t, `
logLevel: info
pipeline:
  from: checkpoint
chain:
  name: ethereum
  network: mainnet
entities:
  - block
erpc:
  project_id: main
  base_url: http://localhost:30040
  timeout_sec: 10
  max_retries: 1
  inflight:
    max_inflight: 5
    latency_target_ms: 1000
tracker:
  poll_interval: 0.5
kafka:
  connection:
    bootstrap_servers: localhost:9092
  common: {}
  producer:
    linger_ms: 50
    batch_size: 1024
  streaming: {}
`)
	cfg, err := config.LoadPipelineConfig(p)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	rt, err := config.Resolve(cfg)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if math.Abs(rt.Tracker.PollInterval-6.0) > 1e-6 {
		t.Fatalf("poll got %f want 6.0 (ethereum 12 *0.5)", rt.Tracker.PollInterval)
	}
}

func TestTrackerPollIntervalDefaultsWhenSectionOmitted(t *testing.T) {
	chainProfilesEnv(t)
	p := writePipelineYAML(t, `
logLevel: info
pipeline:
  from: checkpoint
chain:
  name: bsc
  network: mainnet
entities:
  - block
erpc:
  project_id: main
  base_url: http://localhost:30040
  timeout_sec: 10
  max_retries: 1
  inflight:
    max_inflight: 5
    latency_target_ms: 1000
kafka:
  connection:
    bootstrap_servers: localhost:9092
  common: {}
  producer:
    linger_ms: 50
    batch_size: 1024
  streaming: {}
`)
	cfg, err := config.LoadPipelineConfig(p)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	rt, err := config.Resolve(cfg)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if cfg.Pipeline.Name == nil || *cfg.Pipeline.Name != "bsc_mainnet_realtime_checkpoint" {
		t.Fatalf("pipeline name got %v", cfg.Pipeline.Name)
	}
	if math.Abs(rt.Tracker.PollInterval-0.225) > 1e-6 {
		t.Fatalf("poll got %f want 0.225 default", rt.Tracker.PollInterval)
	}
}

func TestBuildErpcEndpointUsesChainProfileLookup(t *testing.T) {
	chainProfilesEnv(t)
	cfg := &config.PipelineConfig{
		Chain: config.ChainConfig{Name: "bsc", Network: "mainnet"},
		Erpc:  config.ErpcConfig{ProjectID: "main", BaseURL: "http://localhost:30040"},
	}
	// Ensure CHAIN_PROFILES_PATH set.
	got := config.BuildErpcEndpoint(cfg)
	want := "http://localhost:30040/main/evm/56"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}

func TestBuildErpcEndpointOverrideViaEnv(t *testing.T) {
	chainProfilesEnv(t)
	t.Setenv("ERPC_BASE_URL", "http://override:4000")
	cfg := &config.PipelineConfig{
		Chain: config.ChainConfig{Name: "bsc", Network: "mainnet"},
		Erpc:  config.ErpcConfig{ProjectID: "main", BaseURL: "http://localhost:30040"},
	}
	got := config.BuildErpcEndpoint(cfg)
	want := "http://override:4000/main/evm/56"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
	// Also via Resolve.
	p := writePipelineYAML(t, `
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
`)
	cfg2, err := config.LoadPipelineConfig(p)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	rt, err := config.Resolve(cfg2)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if rt.Client.BaseURL != want {
		t.Fatalf("Resolve client BaseURL got %q want %q", rt.Client.BaseURL, want)
	}
}
