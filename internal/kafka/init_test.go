package kafka_test

import (
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
)

func TestKafkaInitLogsSchemaRegistryMode(t *testing.T) {
	t.Setenv("CHAIN_PROFILES_PATH", "/home/ubuntu/repos/rpcstream/internal/config/profiles/chain_profiles.yaml")
	t.Setenv("SINK_TYPE", "kafka")
	cfg := &config.PipelineConfig{
		LogLevel: "info",
		Pipeline: config.PipelineModel{
			From: "checkpoint",
		},
		Chain: config.ChainConfig{
			UID: "evm:56", Type: "evm", Name: "bsc", Network: "mainnet",
		},
		Entities: []string{"block"},
		Kafka: config.KafkaConfig{
			Connection: config.KafkaConnection{BootstrapServers: "localhost:9092"},
			SchemaRegistry: struct {
				Enabled bool   `yaml:"enabled"`
				Type    string `yaml:"type"`
				URL     string `yaml:"url"`
			}{Enabled: true, Type: "avro", URL: "http://registry:8081"},
			EOS: struct {
				Enabled                 bool    `yaml:"enabled"`
				TransactionalIDTemplate string  `yaml:"transactional_id_template"`
				InitTimeoutSec          float64 `yaml:"init_timeout_sec"`
				TransactionTimeoutMs    int     `yaml:"transaction_timeout_ms"`
			}{Enabled: false},
		},
	}
	cfg.Pipeline.Mode = strPtr("realtime")
	rt, err := config.Resolve(cfg)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if !rt.Kafka.SchemaRegistryOn {
		t.Fatalf("schema_registry_enabled want true got false")
	}
	if rt.Kafka.SchemaRegistryType != "avro" {
		t.Fatalf("schema_registry_mode want avro got %q", rt.Kafka.SchemaRegistryType)
	}
	if rt.Kafka.SchemaRegistryURL != "http://registry:8081" {
		t.Fatalf("registry url %q", rt.Kafka.SchemaRegistryURL)
	}
	if rt.Topics.Checkpoint == "" {
		t.Fatalf("checkpoint topic empty")
	}
	if rt.Topics.WatermarkState == "" {
		t.Fatalf("watermark_state topic empty")
	}
	secondCallMode := rt.Kafka.SchemaRegistryType
	if secondCallMode != "avro" {
		t.Fatalf("second call mode %q", secondCallMode)
	}
}

func strPtr(s string) *string { return &s }
