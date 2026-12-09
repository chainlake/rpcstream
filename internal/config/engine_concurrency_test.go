package config_test

import (
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
)

func TestEngineConfigConcurrencyValidation(t *testing.T) {
	cfg := &config.PipelineConfig{
		Entities: []string{"block"},
		Chain:    config.ChainConfig{Name: "bsc", Network: "mainnet"},
		Erpc:     config.ErpcConfig{Inflight: config.ErpcInflight{MaxInflight: 5, MinInflight: 1}},
		Engine:   config.EngineConfig{Concurrency: -1},
	}
	if err := cfg.Validate(); err == nil {
		t.Fatalf("negative concurrency should fail")
	}
	cfg.Engine.Concurrency = 0
	if err := cfg.Validate(); err != nil {
		t.Fatalf("zero should be valid: %v", err)
	}
	cfg.Engine.Concurrency = 1
	if err := cfg.Validate(); err != nil {
		t.Fatalf("1 should be valid: %v", err)
	}
	cfg.Engine.Concurrency = 3
	if err := cfg.Validate(); err != nil {
		t.Fatalf("3 should be valid")
	}
}

func TestResolverKeepsZeroAsAdaptive(t *testing.T) {
	t.Setenv("CHAIN_PROFILES_PATH", "/home/ubuntu/repos/rpcstream/internal/config/profiles/chain_profiles.yaml")
	cfg := &config.PipelineConfig{
		Pipeline: config.PipelineModel{Mode: strPtr2("realtime"), From: "checkpoint"},
		Chain:    config.ChainConfig{Name: "bsc", Network: "mainnet", Type: "evm", UID: "evm:56"},
		Entities: []string{"block"},
		Erpc:     config.ErpcConfig{ProjectID: "main", BaseURL: "http://localhost:4000", Inflight: config.ErpcInflight{MaxInflight: 20, MinInflight: 1}},
		Kafka:    config.KafkaConfig{},
		Engine:   config.EngineConfig{Concurrency: 0},
	}
	rt, err := config.Resolve(cfg)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if rt.Engine.Concurrency != 0 {
		t.Fatalf("should keep 0 as adaptive, got %d", rt.Engine.Concurrency)
	}
	if rt.Engine.MaxInflight != 20 {
		t.Fatalf("max inflight %d", rt.Engine.MaxInflight)
	}
}

func strPtr2(s string) *string { return &s }
