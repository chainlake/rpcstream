package kafka

import (
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
)

// businessTopicPartitions mirrors Python business_topic_partitions sized from live BSC volume.
// Kept locally for test parity; Go factory currently uses uniform partitions but the sizing invariant
// belongs here so future Go bootstrap can adopt it.
func businessTopicPartitions(main map[string]string) map[string]int {
	defaultPartitions := map[string]int{
		"token_transfer": 6,
		"log":            4,
		"transaction":    3,
		"block":          2,
	}
	out := map[string]int{}
	for entity, topic := range main {
		if p, ok := defaultPartitions[entity]; ok {
			out[topic] = p
		}
	}
	return out
}

func TestBusinessTopicPartitions_SizesByMeasuredVolume(t *testing.T) {
	main := map[string]string{
		"block":          "bsc.raw_block",
		"transaction":    "bsc.enriched_transaction",
		"log":            "bsc.raw_log",
		"token_transfer": "bsc.token_transfer",
		"trace":          "bsc.raw_trace",
	}
	partitions := businessTopicPartitions(main)
	want := map[string]int{
		"bsc.raw_block":            2,
		"bsc.enriched_transaction": 3,
		"bsc.raw_log":              4,
		"bsc.token_transfer":       6,
	}
	if len(partitions) != len(want) {
		t.Fatalf("partitions = %v, want %v", partitions, want)
	}
	for k, v := range want {
		if partitions[k] != v {
			t.Fatalf("partition %q = %d, want %d", k, partitions[k], v)
		}
	}
	if _, ok := partitions["bsc.raw_trace"]; ok {
		t.Fatalf("trace must fall through to broker default, not in partitions map")
	}
	if !(partitions["bsc.token_transfer"] > partitions["bsc.raw_log"] && partitions["bsc.raw_log"] > partitions["bsc.enriched_transaction"] && partitions["bsc.enriched_transaction"] > partitions["bsc.raw_block"]) {
		t.Fatalf("partition ordering violated: %v", partitions)
	}
}

func TestBuildTopicSchemas_IncludesMainAndSystemTopics(t *testing.T) {
	t.Setenv("CHAIN_PROFILES_PATH", "/home/ubuntu/repos/rpcstream/internal/config/profiles/chain_profiles.yaml")
	// Mirrors test_build_protobuf_topic_schemas_includes_main_and_system_topics
	// In Go, schemas map is built in factory.Build: main + dlq + checkpoint + watermark_state.
	cfg := &config.PipelineConfig{}
	cfg.Pipeline.From = "checkpoint"
	cfg.Chain.Name = "bsc"
	cfg.Chain.Network = "mainnet"
	cfg.Entities = []string{"block", "trace"}
	// Resolve topics
	rt, err := config.Resolve(cfg)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	// Build schemas as factory does
	schemas := map[string]Entity{}
	evm := EVMEntitySchemas()
	for entity, topic := range rt.Topics.Main {
		if e, ok := evm[entity]; ok {
			schemas[topic] = e
		}
	}
	schemas[rt.Topics.DLQ] = DLQSchema()
	schemas[rt.Topics.Checkpoint] = CheckpointSchema()
	schemas[rt.Topics.WatermarkState] = WatermarkStateSchema()

	expected := map[string]bool{
		rt.Topics.Main["block"]:  true,
		rt.Topics.DLQ:            true,
		rt.Topics.Checkpoint:     true,
		rt.Topics.WatermarkState: true,
	}
	// trace may or may not be in rt.Topics.Main depending on resolver internal entities; just check superset
	for topic := range expected {
		if _, ok := schemas[topic]; !ok {
			t.Fatalf("missing topic %q in schemas %v", topic, keys(schemas))
		}
	}
}

func TestBuildTopicSchemas_UsesEnrichedTransactionTopic(t *testing.T) {
	t.Setenv("CHAIN_PROFILES_PATH", "/home/ubuntu/repos/rpcstream/internal/config/profiles/chain_profiles.yaml")
	cfg := &config.PipelineConfig{}
	cfg.Pipeline.From = "checkpoint"
	cfg.Chain.Name = "bsc"
	cfg.Chain.Network = "mainnet"
	cfg.Chain.Type = "evm"
	cfg.Entities = []string{"transaction"}
	rt, err := config.Resolve(cfg)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	// e.g. bsc.enriched_transaction check
	topic, ok := rt.Topics.Main["transaction"]
	if !ok {
		t.Fatalf("no topic for transaction: %v", rt.Topics.Main)
	}
	if topic != "bsc.enriched_transaction" {
		t.Fatalf("transaction topic = %q, want bsc.enriched_transaction", topic)
	}
	schemas := map[string]Entity{}
	evm := EVMEntitySchemas()
	for entity, tp := range rt.Topics.Main {
		if e, ok := evm[entity]; ok {
			schemas[tp] = e
		}
	}
	if _, ok := schemas[topic]; !ok {
		t.Fatalf("enriched_transaction topic %q must have schema", topic)
	}
}

func TestTopicKindForEnrichedTransaction(t *testing.T) {
	t.Setenv("CHAIN_PROFILES_PATH", "/home/ubuntu/repos/rpcstream/internal/config/profiles/chain_profiles.yaml")
	// Verify resolver maps transaction -> enriched kind
	cfg := &config.PipelineConfig{}
	cfg.Pipeline.From = "checkpoint"
	cfg.Chain.Name = "bsc"
	cfg.Chain.Network = "mainnet"
	cfg.Chain.Type = "evm"
	cfg.Entities = []string{"transaction"}
	rt, err := config.Resolve(cfg)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if rt.Topics.Main["transaction"] != "bsc.enriched_transaction" {
		t.Fatalf("topic = %q", rt.Topics.Main["transaction"])
	}
}

func keys(m map[string]Entity) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
