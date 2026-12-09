package runner_test

import (
	"context"
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/engine"
	"github.com/chainlake/rpcstream/internal/logger"
	"github.com/chainlake/rpcstream/internal/planner"
	"github.com/chainlake/rpcstream/internal/rpc"
	"github.com/chainlake/rpcstream/internal/runner"
	"github.com/chainlake/rpcstream/internal/sink"
	"github.com/chainlake/rpcstream/internal/watermark"
)

// TestRuntimeUsesEOSEvenWithoutCheckpoint mirrors Python test_runtime_uses_eos_even_without_checkpoint.
// It verifies that EOS mode wires a transactional sink, preserves producer config, and
// the watermark manager is always present with correct topics — even when no
// checkpoint record exists yet.
func TestRuntimeUsesEOSEvenWithoutCheckpoint(t *testing.T) {
	t.Setenv("CHAIN_PROFILES_PATH", "/home/ubuntu/repos/rpcstream/internal/config/profiles/chain_profiles.yaml")

	// Build a minimal PipelineConfig with EOS enabled (mirrors fake_runtime.kafka.eos_enabled=True)
	// Using BuildKafkaConfig to verify producer config propagation.
	cfg := &config.PipelineConfig{
		Pipeline: config.PipelineModel{
			Mode: strPtr("realtime"),
			From: "checkpoint",
		},
		Chain:    config.ChainConfig{Name: "bsc", Network: "mainnet", Type: "evm", UID: "evm:56"},
		Entities: []string{"trace"},
		Erpc: config.ErpcConfig{
			ProjectID: "main", BaseURL: "http://localhost:4000", TimeoutSec: 10, MaxRetries: 1,
			Inflight: config.ErpcInflight{MaxInflight: 1, MinInflight: 1, InitialInflight: intPtr(1), LatencyTargetMs: 1000},
		},
		Kafka: config.KafkaConfig{
			Connection: config.KafkaConnection{BootstrapServers: "localhost:9092"},
			Common: struct {
				TopicTemplate string `yaml:"topic_template"`
			}{TopicTemplate: "{namespace}.{kind}_{entity}"},
			Producer: struct {
				LingerMs        int    `yaml:"linger_ms"`
				BatchSize       int    `yaml:"batch_size"`
				CompressionType string `yaml:"compression_type"`
			}{LingerMs: 50, BatchSize: 65536, CompressionType: "lz4"},
			Streaming: struct {
				BatchSize        int `yaml:"batch_size"`
				FlushIntervalMs  int `yaml:"flush_interval_ms"`
				QueueMaxSize     int `yaml:"queue_maxsize"`
				EnqueueTimeoutMs int `yaml:"enqueue_timeout_ms"`
				NSinkWorkers     int `yaml:"n_sink_workers"`
			}{BatchSize: 1, FlushIntervalMs: 1, QueueMaxSize: 1},
			SchemaRegistry: struct {
				Enabled bool   `yaml:"enabled"`
				Type    string `yaml:"type"`
				URL     string `yaml:"url"`
			}{Enabled: false, Type: "avro", URL: "http://localhost:30081"},
			EOS: struct {
				Enabled                 bool    `yaml:"enabled"`
				TransactionalIDTemplate string  `yaml:"transactional_id_template"`
				InitTimeoutSec          float64 `yaml:"init_timeout_sec"`
				TransactionTimeoutMs    int     `yaml:"transaction_timeout_ms"`
			}{Enabled: true, TransactionalIDTemplate: "{pipeline}.{chain_uid}.{entities}.{hostname}.{pid}", TransactionTimeoutMs: 60000},
		},
		Engine:  config.EngineConfig{Concurrency: 1},
		Tracker: config.TrackerConfig{PollInterval: 1.0},
		Sink:    "kafka",
	}
	// Pipeline name derived like Python's build_pipeline_name
	name := config.BuildPipelineName("bsc", "mainnet", "realtime", "checkpoint", nil)
	cfg.Pipeline.Name = &name

	rt, err := config.Resolve(cfg)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if !rt.Kafka.EOSEnabled {
		t.Fatalf("expected EOS enabled")
	}
	// Verify producer config contains transactional.id and timeout (mirrors Python's producer_config assertions)
	kafkaConf := config.BuildKafkaConfig(cfg)
	if kafkaConf["transactional.id"] == "" || kafkaConf["transactional.id"] == nil {
		t.Fatalf("transactional.id missing: %v", kafkaConf)
	}
	if kafkaConf["transaction.timeout.ms"] != 60000 {
		t.Fatalf("transaction.timeout.ms = %v, want 60000", kafkaConf["transaction.timeout.ms"])
	}
	if kafkaConf["enable.idempotence"] != true {
		t.Fatalf("enable.idempotence should be true")
	}
	if kafkaConf["acks"] != "all" {
		t.Fatalf("acks should be all")
	}
	// Verify checkpoint topics derived (mirrors runtime.checkpoint.topic etc.)
	if rt.Topics.Checkpoint == "" || rt.Topics.WatermarkState == "" {
		t.Fatalf("checkpoint topics must be derived: %+v", rt.Topics)
	}
	if rt.Topics.DLQ != "dlq.ingestion" {
		t.Fatalf("dlq topic should be dlq.ingestion, got %s", rt.Topics.DLQ)
	}
	// Wire runner with watermark manager (mirrors Python's watermark_manager not None, flush_on_advance=False under EOS)
	wm := watermark.NewManager(watermark.Identity{
		Pipeline: rt.PipelineName, ChainUID: rt.ChainUID, ChainType: rt.ChainType,
		Network: rt.Network, Mode: rt.PipelineMode, PrimaryUnit: "block", Entities: rt.Entities,
	}, nil, rt.Checkpoint.MaxGapAgeSec, rt.Checkpoint.MaxGapCount, rt.Checkpoint.MaxPendingCompleted, rt.Checkpoint.StatePersistWindow)
	if wm == nil {
		t.Fatalf("watermark manager should not be nil even without checkpoint")
	}
	// Simulate EOS wiring: WithTransactor should attach and force serial execution
	blackhole := sink.NewBlackhole()
	fetch := func(_ context.Context, c int64) (engine.RowBundle, rpc.PhaseStat, error) {
		return engine.RowBundle{"trace": {{"type": "trace", "block_number": c}}}, rpc.PhaseStat{}, nil
	}
	r := runner.New(runner.Config{Concurrency: 1, MaxInflight: 1, SinkInflightCursors: 1},
		nil, fetch, blackhole, map[string]string{"trace": "bsc.trace"}, wm, logger.New("test", "error"))
	fakeTx := &fakeTxForApp{}
	r.WithTransactor(fakeTx, rt.Topics.Checkpoint, rt.Topics.WatermarkState)

	// Run a single cursor to prove EOS path writes checkpoint row transactionally
	src, _ := planner.NewBackfill(42, 42)
	stats := r.RunBackfill(context.Background(), src)
	if stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("stats = %+v, want 1 processed", stats)
	}
	if len(fakeTx.batches) != 1 {
		t.Fatalf("EOS should produce 1 transaction, got %d", len(fakeTx.batches))
	}
	// Transaction must contain business rows + checkpoint row (mirrors eosCommit logic)
	foundTrace, foundCheckpoint := false, false
	for _, b := range fakeTx.batches[0] {
		switch b.Topic {
		case "bsc.trace":
			foundTrace = len(b.Rows) == 1
		case rt.Topics.Checkpoint:
			foundCheckpoint = len(b.Rows) == 1
		}
	}
	if !foundTrace {
		t.Fatalf("transaction missing trace rows: %+v", fakeTx.batches[0])
	}
	if !foundCheckpoint {
		t.Fatalf("transaction missing checkpoint row (watermark): %+v", fakeTx.batches[0])
	}
	// Watermark must have advanced (cursor == 42)
	cur := wm.Cursor()
	if cur == nil || *cur != 42 {
		t.Fatalf("watermark = %v, want 42", cur)
	}
}

func TestBuildKafkaConfigWithoutEOSOmitsTransactionalFields(t *testing.T) {
	cfg := &config.PipelineConfig{
		Pipeline: config.PipelineModel{Mode: strPtr("realtime"), From: "checkpoint"},
		Chain:    config.ChainConfig{Name: "bsc", Network: "mainnet", Type: "evm", UID: "evm:56"},
		Entities: []string{"block"},
		Kafka: config.KafkaConfig{
			Connection: config.KafkaConnection{BootstrapServers: "localhost:9092"},
			EOS: struct {
				Enabled                 bool    `yaml:"enabled"`
				TransactionalIDTemplate string  `yaml:"transactional_id_template"`
				InitTimeoutSec          float64 `yaml:"init_timeout_sec"`
				TransactionTimeoutMs    int     `yaml:"transaction_timeout_ms"`
			}{Enabled: false},
		},
	}
	conf := config.BuildKafkaConfig(cfg)
	if _, ok := conf["transactional.id"]; ok {
		t.Fatalf("transactional.id should not be set when EOS disabled")
	}
	if _, ok := conf["enable.idempotence"]; ok {
		t.Fatalf("enable.idempotence should not be set when EOS disabled")
	}
}

func TestWatermarkManagerCreatedEvenWithoutInitialCursor(t *testing.T) {
	t.Setenv("CHAIN_PROFILES_PATH", "/home/ubuntu/repos/rpcstream/internal/config/profiles/chain_profiles.yaml")
	cfg := &config.PipelineConfig{
		Pipeline: config.PipelineModel{Mode: strPtr("realtime"), From: "chainhead"},
		Chain:    config.ChainConfig{Name: "bsc", Network: "mainnet", Type: "evm", UID: "evm:56"},
		Entities: []string{"block"},
		Erpc:     config.ErpcConfig{ProjectID: "main", BaseURL: "http://localhost:4000"},
		Kafka: config.KafkaConfig{
			Connection: config.KafkaConnection{BootstrapServers: "localhost:9092"},
			Common: struct {
				TopicTemplate string `yaml:"topic_template"`
			}{TopicTemplate: "{namespace}.{kind}_{entity}"},
		},
		Engine: config.EngineConfig{Concurrency: 1},
	}
	rt, err := config.Resolve(cfg)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	wm := watermark.NewManager(watermark.Identity{
		Pipeline: rt.PipelineName, ChainUID: rt.ChainUID, ChainType: rt.ChainType,
		Network: rt.Network, Mode: rt.PipelineMode, PrimaryUnit: "block", Entities: rt.Entities,
	}, nil, rt.Checkpoint.MaxGapAgeSec, rt.Checkpoint.MaxGapCount, rt.Checkpoint.MaxPendingCompleted, rt.Checkpoint.StatePersistWindow)
	if wm == nil {
		t.Fatalf("watermark manager should not be nil")
	}
	if wm.Cursor() != nil {
		t.Fatalf("initial cursor should be nil without checkpoint")
	}
}

// Helpers
func strPtr(s string) *string { return &s }
func intPtr(i int) *int       { return &i }

type fakeTxForApp struct{ batches [][]runner.TxRows }

func (f *fakeTxForApp) SendTransaction(_ context.Context, b []runner.TxRows) (engine.DeliveryFuture, error) {
	f.batches = append(f.batches, b)
	return nil, nil
}
