package config

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

var envLineRe = regexp.MustCompile(`^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$`)

// LoadPipelineConfig mirrors config/loader.py: .env discovery + YAML + chain resolve + pipeline name fill.
func LoadPipelineConfig(path string) (*PipelineConfig, error) {
	if path == "" {
		path = os.Getenv("PIPELINE_CONFIG")
		if path == "" {
			path = "pipeline.yaml"
		}
	}
	loadEnvFile(path)

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	var raw map[string]any
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("parse yaml %s: %w", path, err)
	}
	if raw == nil {
		raw = map[string]any{}
	}

	profilesPath := os.Getenv("CHAIN_PROFILES_PATH")
	if profilesPath == "" {
		profilesPath = DefaultChainProfilesPath()
	}
	chainRaw, _ := raw["chain"].(map[string]any)
	if chainRaw == nil {
		// Re-marshal typed path: yaml.v3 into map[string]any nests map[string]any.
		chainRaw = map[string]any{}
	}
	resolvedChain, err := ResolveChainConfig(chainRaw, profilesPath)
	if err != nil {
		return nil, err
	}
	raw["chain"] = resolvedChain
	pipeRaw, _ := raw["pipeline"].(map[string]any)
	if pipeRaw == nil {
		pipeRaw = map[string]any{}
	}
	raw["pipeline"] = fillPipelineName(pipeRaw, resolvedChain)

	// Re-encode to YAML then decode into typed struct (keeps `from`/`to` flexible).
	enc, err := yaml.Marshal(raw)
	if err != nil {
		return nil, err
	}
	var cfg PipelineConfig
	dec := yaml.NewDecoder(strings.NewReader(string(enc)))
	dec.KnownFields(false)
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("decode pipeline config: %w", err)
	}
	// Apply defaults mirroring pydantic defaults.
	applyDefaults(&cfg)
	if _, err := NormalizePipeline(cfg.Pipeline); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func applyDefaults(c *PipelineConfig) {
	if c.Sink == "" {
		c.Sink = "kafka"
	}
	if c.Kafka.Common.TopicTemplate == "" {
		c.Kafka.Common.TopicTemplate = "{namespace}.{kind}_{entity}"
	}
	if c.Kafka.Producer.CompressionType == "" {
		c.Kafka.Producer.CompressionType = "zstd"
	}
	if c.Kafka.SchemaRegistry.Type == "" {
		c.Kafka.SchemaRegistry.Type = "avro"
	}
	if c.Kafka.SchemaRegistry.URL == "" {
		c.Kafka.SchemaRegistry.URL = "http://localhost:30081"
	}
	if c.S3.Endpoint == "" {
		c.S3.Endpoint = "http://localhost:9000"
	}
	if c.S3.Bucket == "" {
		c.S3.Bucket = "lakehouse"
	}
	if c.S3.Prefix == "" {
		c.S3.Prefix = "raw"
	}
	if c.S3.Region == "" {
		c.S3.Region = "us-east-1"
	}
	if c.S3.CheckpointPath == "" {
		c.S3.CheckpointPath = "./data/checkpoint.json"
	}
	if c.Engine.SinkInflightCursors < 1 {
		c.Engine.SinkInflightCursors = 2
	}
	if c.Checkpoint.FlushIntervalMs == 0 {
		c.Checkpoint.FlushIntervalMs = 100
	}
	if c.Checkpoint.CommitBatchSize == 0 {
		c.Checkpoint.CommitBatchSize = 100
	}
	if c.Tracker.PollInterval == 0 {
		c.Tracker.PollInterval = 0.5
	}
}

func fillPipelineName(pipe, chain map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range pipe {
		out[k] = v
	}
	if name, ok := out["name"].(string); ok && strings.TrimSpace(name) != "" {
		return out
	}
	mode, _ := out["mode"].(string)
	if mode == "" {
		if out["to"] != nil {
			mode = "backfill"
		} else {
			mode = "realtime"
		}
	}
	chainName, _ := chain["name"].(string)
	network, _ := chain["network"].(string)
	out["name"] = BuildPipelineName(chainName, network, mode, out["from"], out["to"])
	return out
}

func loadEnvFile(configPath string) {
	p := findEnvPath(configPath)
	if p == "" {
		return
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return
	}
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		m := envLineRe.FindStringSubmatch(trimmed)
		if m == nil {
			continue
		}
		key, val := m[1], cleanEnvValue(m[2])
		if _, exists := os.LookupEnv(key); !exists {
			_ = os.Setenv(key, val)
		}
	}
}

func findEnvPath(configPath string) string {
	abs, err := filepath.Abs(configPath)
	if err != nil {
		abs = configPath
	}
	dir := filepath.Dir(abs)
	for {
		candidate := filepath.Join(dir, ".env")
		if st, err := os.Stat(candidate); err == nil && !st.IsDir() {
			return candidate
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	if st, err := os.Stat(filepath.Join(".", ".env")); err == nil && !st.IsDir() {
		return filepath.Join(".", ".env")
	}
	return ""
}

func cleanEnvValue(v string) string {
	c := strings.TrimSpace(v)
	if len(c) >= 2 && c[0] == c[len(c)-1] && (c[0] == '\'' || c[0] == '"') {
		return c[1 : len(c)-1]
	}
	return c
}

// Exported wrappers for testing (mirror Python _clean_env_value etc.).

func FindEnvPath(configPath string) string { return findEnvPath(configPath) }

func CleanEnvValue(v string) string { return cleanEnvValue(v) }

func LoadEnvFile(configPath string) { loadEnvFile(configPath) }
