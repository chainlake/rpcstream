package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
)

func TestCleanEnvValueUnwrapsQuotes(t *testing.T) {
	if got := config.CleanEnvValue(`"hello"`); got != "hello" {
		t.Fatalf("got %q want hello", got)
	}
	if got := config.CleanEnvValue(`'world'`); got != "world" {
		t.Fatalf("got %q want world", got)
	}
	if got := config.CleanEnvValue(`plain`); got != "plain" {
		t.Fatalf("got %q want plain", got)
	}
}

func TestLoadEnvFileIgnoresShellCommands(t *testing.T) {
	dir := t.TempDir()
	envFile := filepath.Join(dir, ".env")
	content := strings.Join([]string{
		"FOO=bar",
		"export BAR=baz",
		"kubectl create secret generic kafka-credentials -n ingestion\\",
		"  --from-literal=BAR=baz",
	}, "\n")
	if err := os.WriteFile(envFile, []byte(content), 0o644); err != nil {
		t.Fatalf("write env: %v", err)
	}
	cfgDir := filepath.Join(dir, "rpcstream")
	if err := os.MkdirAll(cfgDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	cfgFile := filepath.Join(cfgDir, "pipeline.yaml")
	if err := os.WriteFile(cfgFile, []byte("pipeline: {}\n"), 0o644); err != nil {
		t.Fatalf("write cfg: %v", err)
	}
	t.Setenv("FOO", "")
	t.Setenv("BAR", "")
	// Ensure they are unset.
	_ = os.Unsetenv("FOO")
	_ = os.Unsetenv("BAR")

	config.LoadEnvFile(cfgFile)

	if got := os.Getenv("FOO"); got != "bar" {
		t.Fatalf("FOO got %q want bar", got)
	}
	if got := os.Getenv("BAR"); got != "baz" {
		t.Fatalf("BAR got %q want baz", got)
	}
	// kubectl line should be ignored.
	if _, ok := os.LookupEnv("kubectl create secret generic kafka-credentials -n ingestion\\"); ok {
		t.Fatalf("kubectl line should be ignored")
	}
}

func TestFindEnvPathPrefersConfigAncestors(t *testing.T) {
	repoRoot := t.TempDir()
	nested := filepath.Join(repoRoot, "rpcstream", "config")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	envFile := filepath.Join(repoRoot, ".env")
	if err := os.WriteFile(envFile, []byte("FOO=bar\n"), 0o644); err != nil {
		t.Fatalf("write env: %v", err)
	}
	cfgFile := filepath.Join(nested, "pipeline.yaml")
	if err := os.WriteFile(cfgFile, []byte("pipeline: {}\n"), 0o644); err != nil {
		t.Fatalf("write cfg: %v", err)
	}
	got := config.FindEnvPath(cfgFile)
	if got != envFile {
		t.Fatalf("got %q want %q", got, envFile)
	}
}

func TestPipelineNameFillViaLoader(t *testing.T) {
	t.Setenv("CHAIN_PROFILES_PATH", "/home/ubuntu/repos/rpcstream/internal/config/profiles/chain_profiles.yaml")
	dir := t.TempDir()
	p := filepath.Join(dir, "pipeline.yaml")
	content := `
logLevel: info
pipeline:
  from: 100
  to: 200
chain:
  name: bsc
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
		t.Fatalf("write: %v", err)
	}
	cfg, err := config.LoadPipelineConfig(p)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Pipeline.Name == nil || *cfg.Pipeline.Name != "bsc_mainnet_backfill_100_200" {
		t.Fatalf("name got %v want bsc_mainnet_backfill_100_200", cfg.Pipeline.Name)
	}
	// Mode is inferred at resolve time; LoadPipelineConfig leaves Mode nil (inference deferred to Normalize/Resolve).
	rt, err := config.Resolve(cfg)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if rt.PipelineMode != "backfill" {
		t.Fatalf("mode got %q want backfill", rt.PipelineMode)
	}
}
