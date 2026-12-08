// Package config mirrors rpcstream/config/schema.py + loader + resolver + naming.
//
// Determinism rule: pipeline.from/to/mode inference and checkpoint topic
// derivation must stay byte-identical to the Python implementation so Go
// and Python can share the same pipeline.yaml and Kafka topics.
package config

import (
	"fmt"
	"strings"
)

// ---- Pipeline ----

type CheckpointConfig struct {
	Topic               string  `yaml:"topic"`
	FlushIntervalMs     int     `yaml:"flush_interval_ms"`
	CommitBatchSize     int     `yaml:"commit_batch_size"`
	MaxGapAgeSec        float64 `yaml:"max_gap_age_sec"`
	MaxGapCount         int     `yaml:"max_gap_count"`
	MaxPendingCompleted int     `yaml:"max_pending_completed"`
	StatePersistWindow  int     `yaml:"state_persist_window"`
}

func defaultCheckpointConfig() CheckpointConfig {
	return CheckpointConfig{
		FlushIntervalMs: 100,
		CommitBatchSize: 100,
		MaxGapAgeSec:    900.0,
		MaxGapCount:     1000,
	}
}

type PipelineModel struct {
	Name       *string          `yaml:"name"`
	Mode       *string          `yaml:"mode"`
	From       any              `yaml:"from"`
	To         any              `yaml:"to"`
	Checkpoint CheckpointConfig `yaml:"checkpoint"`
}

// NormalizedPipeline is the validated form (mirrors PipelineConfigModel).
type NormalizedPipeline struct {
	Name       string
	Mode       string // realtime | backfill
	From       any    // string chainhead/checkpoint or int64
	To         *int64 // nil in realtime
	Checkpoint CheckpointConfig
}

// ---- Chain ----

type ChainConfig struct {
	UID     string `yaml:"uid"`
	Type    string `yaml:"type"`
	Name    string `yaml:"name"`
	Network string `yaml:"network"`
}

// ---- eRPC ----

type ErpcInflight struct {
	MaxInflight           int     `yaml:"max_inflight"`
	LatencyTargetMs       int     `yaml:"latency_target_ms"`
	MinInflight           int     `yaml:"min_inflight"`
	InitialInflight       *int    `yaml:"initial_inflight"`
	TargetMultiplier      float64 `yaml:"target_multiplier"`
	QueueWaitTargetMs     int     `yaml:"queue_wait_target_ms"`
	AdjustCooldownWindows int     `yaml:"adjust_cooldown_windows"`
	CircuitBreakerEnabled bool    `yaml:"circuit_breaker_enabled"`
	TripConsecutiveFail   int     `yaml:"trip_consecutive_failures"`
	TripFailureRate       float64 `yaml:"trip_failure_rate"`
	BackoffBaseSec        float64 `yaml:"backoff_base_sec"`
	BackoffMaxSec         float64 `yaml:"backoff_max_sec"`
	ProbeBudget           int     `yaml:"probe_budget"`
}

type ErpcConfig struct {
	ProjectID  string       `yaml:"project_id"`
	BaseURL    string       `yaml:"base_url"`
	TimeoutSec int          `yaml:"timeout_sec"`
	MaxRetries int          `yaml:"max_retries"`
	Inflight   ErpcInflight `yaml:"inflight"`
}

// ---- Kafka ----

type KafkaConnection struct {
	BootstrapServers string `yaml:"bootstrap_servers"`
	SecurityProtocol string `yaml:"security_protocol"`
	SASLMechanism    string `yaml:"sasl_mechanism"`
	Auth             struct {
		UsernameEnv string `yaml:"username_env"`
		PasswordEnv string `yaml:"password_env"`
	} `yaml:"auth"`
	SSL struct {
		CAPathEnv string `yaml:"ca_path_env"`
	} `yaml:"ssl"`
}

type KafkaConfig struct {
	Connection KafkaConnection `yaml:"connection"`
	Common     struct {
		TopicTemplate string `yaml:"topic_template"`
	} `yaml:"common"`
	Producer struct {
		LingerMs        int    `yaml:"linger_ms"`
		BatchSize       int    `yaml:"batch_size"`
		CompressionType string `yaml:"compression_type"`
	} `yaml:"producer"`
	Streaming struct {
		BatchSize        int `yaml:"batch_size"`
		FlushIntervalMs  int `yaml:"flush_interval_ms"`
		QueueMaxSize     int `yaml:"queue_maxsize"`
		EnqueueTimeoutMs int `yaml:"enqueue_timeout_ms"`
		NSinkWorkers     int `yaml:"n_sink_workers"`
	} `yaml:"streaming"`
	SchemaRegistry struct {
		Enabled bool   `yaml:"enabled"`
		Type    string `yaml:"type"`
		URL     string `yaml:"url"`
	} `yaml:"schemaRegistry"`
	EOS struct {
		Enabled                 bool    `yaml:"enabled"`
		TransactionalIDTemplate string  `yaml:"transactional_id_template"`
		InitTimeoutSec          float64 `yaml:"init_timeout_sec"`
		TransactionTimeoutMs    int     `yaml:"transaction_timeout_ms"`
	} `yaml:"eos"`
}

// ---- Sinks ----

type S3Config struct {
	Endpoint         string  `yaml:"endpoint"`
	Bucket           string  `yaml:"bucket"`
	Prefix           string  `yaml:"prefix"`
	AccessKeyEnv     string  `yaml:"access_key_env"`
	SecretKeyEnv     string  `yaml:"secret_key_env"`
	Region           string  `yaml:"region"`
	UseSSL           bool    `yaml:"use_ssl"`
	FlushMaxBlocks   int     `yaml:"flush_max_blocks"`
	FlushIntervalSec float64 `yaml:"flush_interval_sec"`
	FlushMaxRows     int     `yaml:"flush_max_rows"`
	CheckpointPath   string  `yaml:"checkpoint_path"`
}

type DatabricksConfig struct {
	Host             string  `yaml:"host"`
	HostEnv          string  `yaml:"host_env"`
	TokenEnv         string  `yaml:"token_env"`
	Catalog          string  `yaml:"catalog"`
	Schema           string  `yaml:"schema"`
	Volume           string  `yaml:"volume"`
	Prefix           string  `yaml:"prefix"`
	FlushMaxBlocks   int     `yaml:"flush_max_blocks"`
	FlushIntervalSec float64 `yaml:"flush_interval_sec"`
	FlushMaxRows     int     `yaml:"flush_max_rows"`
	CheckpointPath   string  `yaml:"checkpoint_path"`
}

type TrackerConfig struct {
	PollInterval float64 `yaml:"poll_interval"`
	WebsocketURL *string `yaml:"websocket_url"`
}

type EngineConfig struct {
	Concurrency           int     `yaml:"concurrency"`
	SinkFailureTimeoutSec float64 `yaml:"sink_failure_timeout_sec"`
	SinkCooldownSec       float64 `yaml:"sink_cooldown_sec"`
	SinkInflightCursors   int     `yaml:"sink_inflight_cursors"`
}

type TelemetryConfig struct {
	Tracing struct {
		Enabled  bool    `yaml:"enabled"`
		Endpoint string  `yaml:"endpoint"`
		Sample   float64 `yaml:"sampleRate"`
	} `yaml:"tracing"`
	Metrics struct {
		Enabled  bool   `yaml:"enabled"`
		Endpoint string `yaml:"endpoint"`
	} `yaml:"metrics"`
	Logs struct {
		Enabled  bool   `yaml:"enabled"`
		Endpoint string `yaml:"endpoint"`
	} `yaml:"logs"`
}

// PipelineConfig is the raw file model (mirrors PipelineConfig pydantic model).
type PipelineConfig struct {
	LogLevel   string           `yaml:"logLevel"`
	Pipeline   PipelineModel    `yaml:"pipeline"`
	Chain      ChainConfig      `yaml:"chain"`
	Entities   []string         `yaml:"entities"`
	Erpc       ErpcConfig       `yaml:"erpc"`
	Tracker    TrackerConfig    `yaml:"tracker"`
	Engine     EngineConfig     `yaml:"engine"`
	Checkpoint CheckpointConfig `yaml:"checkpoint"`
	Kafka      KafkaConfig      `yaml:"kafka"`
	Sink       string           `yaml:"sink"`
	S3         S3Config         `yaml:"s3"`
	Databricks DatabricksConfig `yaml:"databricks"`
	Telemetry  TelemetryConfig  `yaml:"telemetry"`
}

// Validate performs the same checks as the pydantic validators.
func (c *PipelineConfig) Validate() error {
	if c.Sink == "" {
		c.Sink = "kafka"
	}
	c.Sink = strings.ToLower(strings.TrimSpace(c.Sink))
	switch c.Sink {
	case "kafka", "parquet_s3", "databricks":
	default:
		return fmt.Errorf("sink must be 'kafka', 'parquet_s3' or 'databricks', got %q", c.Sink)
	}
	if len(c.Entities) == 0 {
		return fmt.Errorf("entities must not be empty")
	}
	if c.Erpc.Inflight.MaxInflight < c.Erpc.Inflight.MinInflight {
		return fmt.Errorf("erpc.inflight.max_inflight must be >= min_inflight")
	}
	if c.Engine.Concurrency < 0 {
		return fmt.Errorf("engine.concurrency must be >= 0 (0 = adaptive)")
	}
	if c.Checkpoint.MaxGapAgeSec < 0 || c.Checkpoint.MaxGapCount < 0 || c.Checkpoint.MaxPendingCompleted < 0 {
		return fmt.Errorf("checkpoint gap bounds must be >= 0")
	}
	srType := strings.ToLower(strings.TrimSpace(c.Kafka.SchemaRegistry.Type))
	if srType != "" && srType != "avro" && srType != "protobuf" {
		return fmt.Errorf("kafka.schemaRegistry.type must be avro or protobuf")
	}
	return nil
}
