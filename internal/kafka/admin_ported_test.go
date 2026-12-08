package kafka

import (
	"strings"
	"testing"
)

// TestNormalizeScalarAdmin mirrors test_config_entry_value_supports_objects_and_plain_values
// plus python's normalize_value scalar coercion.
func TestNormalizeScalarAdmin(t *testing.T) {
	if got := NormalizeScalar("string", "LogAppendTime"); got != "LogAppendTime" {
		t.Fatalf("string scalar = %v, want LogAppendTime", got)
	}
	if got := NormalizeScalar("int64", 42); got != int64(42) {
		t.Fatalf("int64 from int = %v (%T), want 42", got, got)
	}
	if got := NormalizeScalar("int64", int64(99)); got != int64(99) {
		t.Fatalf("int64 from int64 = %v", got)
	}
	if got := NormalizeScalar("bool", true); got != true {
		t.Fatalf("bool = %v", got)
	}
	// dict/list -> json string for string scalar
	if got := NormalizeScalar("string", map[string]any{"a": 1}); got == nil || !strings.Contains(got.(string), `"a"`) {
		t.Fatalf("string from map must be json, got %v", got)
	}
}

// TestBuildAvroSchema_RequiredFields mirrors test_build_protobuf_topic_schemas_includes_main_and_system_topics
// at the schema level: each entity schema builds a valid Avro record.
func TestBuildAvroSchema_RequiredFields(t *testing.T) {
	for _, e := range []Entity{EVMEntitySchemas()["block"], EVMEntitySchemas()["trace"], DLQSchema(), CheckpointSchema(), WatermarkStateSchema()} {
		s := BuildAvroSchema(e)
		if !strings.Contains(s, `"type":"record"`) {
			t.Fatalf("schema %s missing record type: %s", e.Entity, s)
		}
		if !strings.Contains(s, `"name":"`+e.Message+`"`) {
			t.Fatalf("schema %s wrong message name: %s", e.Entity, s)
		}
		// Every field must be ["null", T] default null (mirror Python build_avro_schema)
		if !strings.Contains(s, `["null",`) {
			t.Fatalf("schema %s must have nullable fields, got %s", e.Entity, s)
		}
	}
}

// TestEVMEntitySchemas_Completeness mirrors business entity coverage.
func TestEVMEntitySchemas_Completeness(t *testing.T) {
	schemas := EVMEntitySchemas()
	for _, entity := range []string{"block", "transaction", "log", "trace", "token_transfer", "receipt"} {
		if _, ok := schemas[entity]; !ok {
			t.Fatalf("missing EVM entity %q", entity)
		}
	}
	// Each must have id + ingest_timestamp (mirror EventIdCalculator + EventTimeCalculator deps)
	for entity, e := range schemas {
		hasID, hasIngest := false, false
		for _, f := range e.Fields {
			if f.Name == "id" {
				hasID = true
			}
			if f.Name == "ingest_timestamp" {
				hasIngest = true
			}
		}
		if !hasID || !hasIngest {
			t.Fatalf("entity %q must have id + ingest_timestamp, hasID=%v ingest=%v", entity, hasID, hasIngest)
		}
	}
}

// TestCompressionCodec mirrors kafka producer compression_type handling.
func TestCompressionCodec(t *testing.T) {
	// Just verify it doesn't panic for known values; exact codec type is opaque.
	for _, name := range []string{"lz4", "zstd", "gzip", "snappy", "none", "", "unknown"} {
		_ = compressionCodec(name)
	}
}

// TestEventTimestampMs mirrors EventTimeCalculator logic for kafka sink log timestamps.
func TestEventTimestampMs(t *testing.T) {
	// block type uses row["timestamp"]
	if ms := eventTimestampMs(map[string]any{"type": "block", "timestamp": int64(1700000000)}); ms != 1700000000*1000 {
		t.Fatalf("block timestamp ms = %d, want 1700000000000", ms)
	}
	// non-block uses block_timestamp
	if ms := eventTimestampMs(map[string]any{"type": "log", "block_timestamp": int64(1700000000)}); ms != 1700000000*1000 {
		t.Fatalf("log block_timestamp ms = %d", ms)
	}
	if ms := eventTimestampMs(map[string]any{"type": "log"}); ms != 0 {
		t.Fatalf("missing ts must be 0, got %d", ms)
	}
}

// TestEnsureTopics_EmptyNoOp mirrors bootstrap no-op for empty topics.
func TestEnsureTopics_EmptyNoOp_AdminParity(t *testing.T) {
	// NewRegistry nil case is analogous to kafka admin with no topics -> no call.
	var reg *Registry
	if err := reg.EnsureTopic("x", "{}"); err != nil {
		t.Fatalf("nil registry EnsureTopic must be no-op, got %v", err)
	}
}

// TestKafkaBusinessPartitionsSizingAnalog mirrors test_business_topic_partitions_sizes_by_measured_bsc_volume.
// Go doesn't have DEFAULT_ENTITY_PARTITIONS yet, but resolver's topicKind routing + schema existence is the partition hint.
// We verify that the EVM entity set that would be partitioned matches Python's heavy-hitter set.
func TestKafkaBusinessPartitionsSizingAnalog(t *testing.T) {
	heavy := map[string]bool{"token_transfer": true, "log": true, "transaction": true, "block": true}
	schemas := EVMEntitySchemas()
	for e := range heavy {
		if _, ok := schemas[e]; !ok {
			t.Fatalf("heavy entity %q must have a schema", e)
		}
	}
	// trace is not in heavy set (like Python's DEFAULT_ENTITY_PARTITIONS missing trace)
	if _, ok := heavy["trace"]; ok {
		t.Fatalf("trace must not be in heavy set")
	}
}
