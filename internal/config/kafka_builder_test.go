package config_test

import (
	"os"
	"strings"
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
)

func TestBuildKafkaConfigEnablesCompression(t *testing.T) {
	t.Setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
	t.Setenv("KAFKA_USERNAME", "user")
	t.Setenv("KAFKA_PASSWORD", "pass")
	t.Setenv("KAFKA_CA_PATH", "/tmp/ca.pem")
	t.Setenv("KAFKA_COMPRESSION_TYPE", "lz4")

	cfg := &config.PipelineConfig{
		Chain:    config.ChainConfig{Type: "evm", Name: "bsc", Network: "mainnet"},
		Entities: []string{"block"},
	}
	cfg.Kafka.Connection.BootstrapServers = "localhost:9092"
	cfg.Kafka.Connection.SecurityProtocol = "SASL_SSL"
	cfg.Kafka.Connection.SASLMechanism = "PLAIN"
	cfg.Kafka.Connection.Auth.UsernameEnv = "KAFKA_USERNAME"
	cfg.Kafka.Connection.Auth.PasswordEnv = "KAFKA_PASSWORD"
	cfg.Kafka.Connection.SSL.CAPathEnv = "KAFKA_CA_PATH"
	cfg.Kafka.Producer.LingerMs = 50
	cfg.Kafka.Producer.BatchSize = 1024
	cfg.Kafka.Producer.CompressionType = "zstd"
	cfg.Kafka.EOS.Enabled = false
	cfg.Kafka.EOS.TransactionalIDTemplate = "unused"

	result := config.BuildKafkaConfig(cfg)

	if result["bootstrap.servers"] != "localhost:9092" {
		t.Fatalf("bootstrap got %v", result["bootstrap.servers"])
	}
	if result["compression.type"] != "lz4" {
		t.Fatalf("compression got %v want lz4 env override", result["compression.type"])
	}
	if result["security.protocol"] != "SASL_SSL" {
		t.Fatalf("security.protocol got %v", result["security.protocol"])
	}
	if result["sasl.mechanism"] != "PLAIN" {
		t.Fatalf("sasl.mechanism got %v", result["sasl.mechanism"])
	}
	if result["sasl.username"] != "user" {
		t.Fatalf("sasl.username got %v", result["sasl.username"])
	}
	if result["sasl.password"] != "pass" {
		t.Fatalf("sasl.password got %v", result["sasl.password"])
	}
	if result["ssl.ca.location"] != "/tmp/ca.pem" {
		t.Fatalf("ca got %v", result["ssl.ca.location"])
	}
}

func TestBuildSchemaRegistryURLSupportsExistingEnvName(t *testing.T) {
	t.Setenv("KAFAK_SCHEMA_REGISTRY", "registry.example.com:8081")
	t.Setenv("KAFKA_SCHEMA_REGISTRY", "")
	cfg := &config.PipelineConfig{}
	cfg.Kafka.SchemaRegistry.Enabled = true
	cfg.Kafka.SchemaRegistry.Type = "avro"
	cfg.Kafka.SchemaRegistry.URL = "http://localhost:30081"

	cfg.Kafka.SchemaRegistry.Enabled = true
	// Ensure the typo env is picked.
	url := config.BuildSchemaRegistryURL(cfg)
	if url != "https://registry.example.com:8081" {
		t.Fatalf("got %q want https://registry.example.com:8081", url)
	}
}

func TestBuildSchemaRegistryURLFallsBackToPipelineConfig(t *testing.T) {
	t.Setenv("KAFAK_SCHEMA_REGISTRY", "")
	t.Setenv("KAFKA_SCHEMA_REGISTRY", "")
	t.Setenv("KAFKA_SCHEMA_REGISTRY_URL", "")
	cfg := &config.PipelineConfig{}
	cfg.Kafka.SchemaRegistry.Enabled = true
	cfg.Kafka.SchemaRegistry.Type = "avro"
	cfg.Kafka.SchemaRegistry.URL = "http://localhost:30081"
	url := config.BuildSchemaRegistryURL(cfg)
	if url != "http://localhost:30081" {
		t.Fatalf("got %q want http://localhost:30081", url)
	}
}

func TestBuildSchemaRegistryConfigUsesNewBlock(t *testing.T) {
	t.Setenv("KAFAK_SCHEMA_REGISTRY", "")
	t.Setenv("KAFKA_SCHEMA_REGISTRY", "registry.example.com:8081")
	t.Setenv("KAFKA_SCHEMA_REGISTRY_TYPE", "")
	cfg := &config.PipelineConfig{}
	cfg.Kafka.SchemaRegistry.Enabled = true
	cfg.Kafka.SchemaRegistry.Type = "protobuf"
	cfg.Kafka.SchemaRegistry.URL = "registry.example.com:8081"
	view := config.BuildSchemaRegistryConfig(cfg)
	if view == nil {
		t.Fatalf("expected non-nil")
	}
	if !view.Enabled || view.Type != "protobuf" || view.URL != "https://registry.example.com:8081" {
		t.Fatalf("got %+v", view)
	}
}

func TestBuildSchemaRegistryConfigDisablesWhenFlagFalse(t *testing.T) {
	cfg := &config.PipelineConfig{}
	cfg.Kafka.SchemaRegistry.Enabled = false
	cfg.Kafka.SchemaRegistry.Type = "avro"
	cfg.Kafka.SchemaRegistry.URL = "registry.example.com:8081"
	view := config.BuildSchemaRegistryConfig(cfg)
	if view != nil {
		t.Fatalf("expected nil when disabled, got %+v", view)
	}
	if url := config.BuildSchemaRegistryURL(cfg); url != "" {
		t.Fatalf("expected empty url when disabled, got %q", url)
	}
}

func TestBuildTopicMapsIncludesMainAndSystemTopics(t *testing.T) {
	cfg := &config.PipelineConfig{
		Chain:    config.ChainConfig{Type: "evm", Name: "bsc", Network: "mainnet"},
		Entities: []string{"block", "trace"},
	}
	cfg.Kafka.Common.TopicTemplate = "{namespace}.{kind}_{entity}"
	m := config.BuildTopicMaps(cfg)
	if m.Main["block"] != "bsc.raw_block" {
		t.Fatalf("block topic got %q want bsc.raw_block", m.Main["block"])
	}
	if m.Main["trace"] != "bsc.raw_trace" {
		t.Fatalf("trace got %q", m.Main["trace"])
	}
	if m.DLQ != "dlq.ingestion" {
		t.Fatalf("dlq got %q", m.DLQ)
	}
	if m.Checkpoint != "bsc.commit_watermark" {
		t.Fatalf("checkpoint got %q", m.Checkpoint)
	}
	if m.WatermarkState != "bsc.cursor_state" {
		t.Fatalf("watermark got %q", m.WatermarkState)
	}
}

func TestBuildTopicMapsUsesEnrichedForTransactions(t *testing.T) {
	cfg := &config.PipelineConfig{
		Chain:    config.ChainConfig{Type: "evm", Name: "bsc", Network: "mainnet"},
		Entities: []string{"transaction"},
	}
	cfg.Kafka.Common.TopicTemplate = "{namespace}.{kind}_{entity}"
	m := config.BuildTopicMaps(cfg)
	if m.Main["transaction"] != "bsc.enriched_transaction" {
		t.Fatalf("got %q want bsc.enriched_transaction", m.Main["transaction"])
	}
}

func TestBuildTopicMapsSupportsTokenTransfer(t *testing.T) {
	cfg := &config.PipelineConfig{
		Chain:    config.ChainConfig{Type: "evm", Name: "bsc", Network: "mainnet"},
		Entities: []string{"token_transfer"},
	}
	cfg.Kafka.Common.TopicTemplate = "{namespace}.{kind}_{entity}"
	m := config.BuildTopicMaps(cfg)
	if m.Main["token_transfer"] != "bsc.token_transfer" {
		t.Fatalf("got %q want bsc.token_transfer", m.Main["token_transfer"])
	}
}

func TestBuildTopicMapsSupportsCustomCheckpointTopic(t *testing.T) {
	cfg := &config.PipelineConfig{
		Chain:    config.ChainConfig{Type: "sui", Name: "sui", Network: "mainnet"},
		Entities: []string{"checkpoint"},
	}
	cfg.Kafka.Common.TopicTemplate = "{namespace}.{kind}_{entity}"
	// custom pipeline checkpoint topic via pipeline.checkpoint.topic
	cfg.Pipeline.Checkpoint.Topic = "custom.checkpoints"
	m := config.BuildTopicMaps(cfg)
	if m.Checkpoint != "custom.checkpoints" {
		t.Fatalf("checkpoint got %q want custom.checkpoints", m.Checkpoint)
	}
	if m.WatermarkState != "custom.checkpoints.cursor_state" {
		t.Fatalf("watermark got %q", m.WatermarkState)
	}
	// Also test via root checkpoint.
	cfg2 := &config.PipelineConfig{
		Chain:    config.ChainConfig{Type: "sui", Name: "sui", Network: "mainnet"},
		Entities: []string{"checkpoint"},
	}
	cfg2.Kafka.Common.TopicTemplate = "{namespace}.{kind}_{entity}"
	cfg2.Checkpoint.Topic = "custom.checkpoints"
	m2 := config.BuildTopicMaps(cfg2)
	if m2.Checkpoint != "custom.checkpoints" {
		t.Fatalf("root checkpoint got %q", m2.Checkpoint)
	}
}

func TestBuildKafkaConfigEOS(t *testing.T) {
	t.Setenv("HOSTNAME", "host-a")
	// pid is os.Getpid(), we will check suffix.
	cfg := &config.PipelineConfig{
		Chain:    config.ChainConfig{UID: "evm:56", Type: "evm", Name: "bsc", Network: "mainnet"},
		Entities: []string{"transaction", "block"},
	}
	cfg.Pipeline.Name = strPtr("pipe")
	mode := "realtime"
	cfg.Pipeline.Mode = &mode
	cfg.Kafka.Connection.BootstrapServers = "localhost:9092"
	cfg.Kafka.Producer.LingerMs = 50
	cfg.Kafka.Producer.BatchSize = 1024
	cfg.Kafka.Producer.CompressionType = "zstd"
	cfg.Kafka.EOS.Enabled = true
	cfg.Kafka.EOS.TransactionalIDTemplate = "{pipeline}.{chain_uid}.{entities}.{hostname}.{pid}"
	cfg.Kafka.EOS.TransactionTimeoutMs = 60000

	result := config.BuildKafkaConfig(cfg)
	if result["enable.idempotence"] != true {
		t.Fatalf("idempotence got %v", result["enable.idempotence"])
	}
	if result["acks"] != "all" {
		t.Fatalf("acks got %v", result["acks"])
	}
	if result["transaction.timeout.ms"] != 60000 {
		t.Fatalf("timeout got %v", result["transaction.timeout.ms"])
	}
	txid, ok := result["transactional.id"].(string)
	if !ok {
		t.Fatalf("transactional.id missing")
	}
	// entities sorted: block,transaction
	wantPrefix := "pipe.evm:56.block,transaction.host-a."
	if !strings.HasPrefix(txid, wantPrefix) {
		t.Fatalf("transactional.id got %q want prefix %q", txid, wantPrefix)
	}
	// suffix should be pid
	pid := os.Getenv("HOSTNAME")
	_ = pid
	if !strings.HasSuffix(txid, "."+strings.TrimSpace(os.Getenv("HOSTNAME"))) && !strings.Contains(txid, "host-a") {
		t.Fatalf("txid host not matched: %q", txid)
	}
	// Check pid is numeric suffix after last dot.
	parts := strings.Split(txid, ".")
	last := parts[len(parts)-1]
	if last == "" {
		t.Fatalf("txid missing pid: %q", txid)
	}
	for _, r := range last {
		if r < '0' || r > '9' {
			t.Fatalf("pid not numeric: %q txid %q", last, txid)
		}
	}
}

func strPtr(s string) *string { return &s }
