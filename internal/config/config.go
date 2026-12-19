// Package config mirrors rpcstream/config/schema.py + loader + resolver + naming.
//
// Determinism rule: pipeline.from/to/mode inference and checkpoint topic
// derivation must stay byte-identical to the Python implementation so Go
// and Python can share the same pipeline.yaml and Kafka topics.
package config

import (
	"fmt"
	"strings"

	"gopkg.in/yaml.v3"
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

// FlushConfig controls micro-batch buffering for object-store sinks.
//
// It is accepted in three places (more specific wins):
//   - root level:        flush: {...}
//   - sink block:        s3.flush: {...} / databricks.flush: {...}
//   - inline sink map:   sink: {type: databricks_volume, flush: {...}}
//
// A zero value means "not set" so legacy flat fields (flush_interval_sec /
// flush_max_rows / flush_max_blocks) keep working. FlushOnShutdown is a
// pointer so an explicit `false` can override the default `true`.
type FlushConfig struct {
	IntervalSeconds  float64 `yaml:"interval_seconds"` // max flush interval
	TargetFileSizeMB float64 `yaml:"target_file_size_mb"`
	MaxFileSizeMB    float64 `yaml:"max_file_size_mb"`
	MaxBufferRecords int     `yaml:"max_buffer_records"`  // optional safety trigger (0 = auto)
	MaxBufferBytesMB float64 `yaml:"max_buffer_bytes_mb"` // estimated buffered payload budget
	MaxBlocks        int64   `yaml:"max_blocks"`
	MaxRows          int     `yaml:"max_rows"`
	FlushOnShutdown  *bool   `yaml:"flush_on_shutdown"`
}

func (f FlushConfig) isZero() bool {
	return f.IntervalSeconds == 0 && f.TargetFileSizeMB == 0 && f.MaxFileSizeMB == 0 &&
		f.MaxBufferRecords == 0 && f.MaxBufferBytesMB == 0 && f.MaxBlocks == 0 && f.MaxRows == 0 &&
		f.FlushOnShutdown == nil
}

// merge overlays non-zero fields from other onto f.
func (f FlushConfig) merge(other FlushConfig) FlushConfig {
	if other.IntervalSeconds > 0 {
		f.IntervalSeconds = other.IntervalSeconds
	}
	if other.TargetFileSizeMB > 0 {
		f.TargetFileSizeMB = other.TargetFileSizeMB
	}
	if other.MaxFileSizeMB > 0 {
		f.MaxFileSizeMB = other.MaxFileSizeMB
	}
	if other.MaxBufferRecords > 0 {
		f.MaxBufferRecords = other.MaxBufferRecords
	}
	if other.MaxBufferBytesMB > 0 {
		f.MaxBufferBytesMB = other.MaxBufferBytesMB
	}
	if other.MaxBlocks > 0 {
		f.MaxBlocks = other.MaxBlocks
	}
	if other.MaxRows > 0 {
		f.MaxRows = other.MaxRows
	}
	if other.FlushOnShutdown != nil {
		v := *other.FlushOnShutdown
		f.FlushOnShutdown = &v
	}
	return f
}

// NormalizeSinkType canonicalizes sink aliases used in configs.
func NormalizeSinkType(v string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "databricks_volume", "databricks-volumes", "databricks_volumes":
		return "databricks"
	case "s3", "parquet", "parquet-s3":
		return "parquet_s3"
	default:
		return strings.ToLower(strings.TrimSpace(v))
	}
}

type S3Config struct {
	Endpoint         string      `yaml:"endpoint"`
	Bucket           string      `yaml:"bucket"`
	Prefix           string      `yaml:"prefix"`
	AccessKeyEnv     string      `yaml:"access_key_env"`
	SecretKeyEnv     string      `yaml:"secret_key_env"`
	Region           string      `yaml:"region"`
	UseSSL           bool        `yaml:"use_ssl"`
	FlushMaxBlocks   int         `yaml:"flush_max_blocks"`
	FlushIntervalSec float64     `yaml:"flush_interval_sec"`
	FlushMaxRows     int         `yaml:"flush_max_rows"`
	Flush            FlushConfig `yaml:"flush"`
	CheckpointPath   string      `yaml:"checkpoint_path"`
}

type DatabricksConfig struct {
	Host                  string      `yaml:"host"`
	HostEnv               string      `yaml:"host_env"`
	TokenEnv              string      `yaml:"token_env"`
	Catalog               string      `yaml:"catalog"`
	Schema                string      `yaml:"schema"`
	Volume                string      `yaml:"volume"`
	Prefix                string      `yaml:"prefix"`
	IncludeChainPartition *bool       `yaml:"include_chain_partition"`
	FlushMaxBlocks        int         `yaml:"flush_max_blocks"`
	FlushIntervalSec      float64     `yaml:"flush_interval_sec"`
	FlushMaxRows          int         `yaml:"flush_max_rows"`
	Flush                 FlushConfig `yaml:"flush"`
	CheckpointPath        string      `yaml:"checkpoint_path"`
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
	// Flush is the root-level micro-batch policy shared by all object sinks.
	Flush FlushConfig `yaml:"flush"`
	// SinkFlush is populated when `sink:` is a mapping:
	//   sink: {type: databricks_volume, flush: {...}}
	// It is not a YAML field of its own; UnmarshalYAML fills it.
	SinkFlush FlushConfig `yaml:"-"`
}

// UnmarshalYAML accepts both the legacy scalar sink selector and the richer
// mapping form with an embedded flush policy.
func (c *PipelineConfig) UnmarshalYAML(value *yaml.Node) error {
	sinkType := ""
	var sinkFlush FlushConfig
	if value.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(value.Content); i += 2 {
			if value.Content[i].Value != "sink" {
				continue
			}
			n := value.Content[i+1]
			switch n.Kind {
			case yaml.ScalarNode:
				sinkType = n.Value
			case yaml.MappingNode:
				var spec struct {
					Type  string      `yaml:"type"`
					Flush FlushConfig `yaml:"flush"`
				}
				if err := n.Decode(&spec); err != nil {
					return err
				}
				sinkType = spec.Type
				sinkFlush = spec.Flush
			}
		}
	}
	// Decode everything else through an alias to avoid recursion. If sink was
	// a mapping, replace that node with its scalar `type` value first.
	type plain PipelineConfig
	node := value
	if sinkType != "" && value.Kind == yaml.MappingNode {
		content := append([]*yaml.Node(nil), value.Content...)
		for i := 0; i+1 < len(content); i += 2 {
			if content[i].Value == "sink" {
				content[i+1] = &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: sinkType}
			}
		}
		node = &yaml.Node{Kind: value.Kind, Tag: value.Tag, Content: content}
	}
	var p plain
	if err := node.Decode(&p); err != nil {
		return err
	}
	*c = PipelineConfig(p)
	if sinkType != "" {
		c.Sink = sinkType
	}
	c.SinkFlush = sinkFlush
	return nil
}

// EffectiveFlush resolves the micro-batch policy for a sink. Precedence:
// legacy flat fields < root flush < sink-specific flush < inline sink.flush.
func (c *PipelineConfig) EffectiveFlush(sinkType string) FlushConfig {
	// Legacy flat fields are the base layer; root `flush:` overrides them and
	// sink-specific / inline sink.flush override the root.
	var out FlushConfig
	switch NormalizeSinkType(sinkType) {
	case "parquet_s3":
		if c.S3.FlushIntervalSec > 0 {
			out.IntervalSeconds = c.S3.FlushIntervalSec
		}
		if c.S3.FlushMaxRows > 0 {
			out.MaxRows = c.S3.FlushMaxRows
		}
		if c.S3.FlushMaxBlocks > 0 {
			out.MaxBlocks = int64(c.S3.FlushMaxBlocks)
		}
	case "databricks":
		if c.Databricks.FlushIntervalSec > 0 {
			out.IntervalSeconds = c.Databricks.FlushIntervalSec
		}
		if c.Databricks.FlushMaxRows > 0 {
			out.MaxRows = c.Databricks.FlushMaxRows
		}
		if c.Databricks.FlushMaxBlocks > 0 {
			out.MaxBlocks = int64(c.Databricks.FlushMaxBlocks)
		}
	}
	out = out.merge(c.Flush)
	switch NormalizeSinkType(sinkType) {
	case "parquet_s3":
		out = out.merge(c.S3.Flush)
	case "databricks":
		out = out.merge(c.Databricks.Flush)
	}
	out = out.merge(c.SinkFlush)
	// Micro-batch defaults: flush when the max interval (5min) is reached or
	// the buffered data reaches the target Parquet size (128-256MB). 512MB is
	// the hard per-file cap. Legacy flat fields remain lower-precedence
	// fallbacks and explicit max_buffer_records/max_rows stay opt-in.
	if out.IntervalSeconds <= 0 {
		out.IntervalSeconds = 300
	}
	if out.MaxFileSizeMB <= 0 {
		out.MaxFileSizeMB = 512
	}
	if out.TargetFileSizeMB <= 0 {
		out.TargetFileSizeMB = 128
		if out.MaxFileSizeMB < out.TargetFileSizeMB {
			out.TargetFileSizeMB = out.MaxFileSizeMB
		}
	}
	if out.MaxFileSizeMB < out.TargetFileSizeMB {
		out.MaxFileSizeMB = out.TargetFileSizeMB
	}
	if out.MaxBufferBytesMB <= 0 {
		out.MaxBufferBytesMB = 32
	}
	if out.FlushOnShutdown == nil {
		v := true
		out.FlushOnShutdown = &v
	}
	return out
}

// Validate performs the same checks as the pydantic validators.
func (c *PipelineConfig) Validate() error {
	if c.Sink == "" {
		c.Sink = "kafka"
	}
	c.Sink = NormalizeSinkType(c.Sink)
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
	for name, f := range map[string]FlushConfig{"flush": c.Flush, "s3.flush": c.S3.Flush, "databricks.flush": c.Databricks.Flush, "sink.flush": c.SinkFlush} {
		if f.IntervalSeconds < 0 || f.TargetFileSizeMB < 0 || f.MaxFileSizeMB < 0 || f.MaxBufferRecords < 0 || f.MaxBufferBytesMB < 0 || f.MaxBlocks < 0 || f.MaxRows < 0 {
			return fmt.Errorf("%s values must be >= 0", name)
		}
		if f.TargetFileSizeMB > 0 && f.MaxFileSizeMB > 0 && f.TargetFileSizeMB > f.MaxFileSizeMB {
			return fmt.Errorf("%s target_file_size_mb must be <= max_file_size_mb", name)
		}
	}
	srType := strings.ToLower(strings.TrimSpace(c.Kafka.SchemaRegistry.Type))
	if srType != "" && srType != "avro" && srType != "protobuf" {
		return fmt.Errorf("kafka.schemaRegistry.type must be avro or protobuf")
	}
	return nil
}
