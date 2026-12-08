package kafka

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestEVMEntitySchemasCoverAllPythonEntities(t *testing.T) {
	schemas := EVMEntitySchemas()
	// Python's EVM_ENTITY_SCHEMAS has exactly 5; Go adds receipt as extra but must contain all 5.
	want := []string{"block", "transaction", "log", "token_transfer", "trace"}
	for _, k := range want {
		if _, ok := schemas[k]; !ok {
			t.Fatalf("missing schema %s", k)
		}
	}
	// Ensure every Python entity has non-empty fields
	for _, k := range want {
		if len(schemas[k].Fields) == 0 {
			t.Fatalf("schema %s has no fields", k)
		}
	}
	// Go intentionally has receipt as extra (internal)
	if _, ok := schemas["receipt"]; !ok {
		t.Fatalf("Go should have receipt schema")
	}
}

func TestTraceSchemaContainsTraceAddressAndIngestTimestamp(t *testing.T) {
	// Mirrors Python test_protobuf_message_class_contains_trace_address_field
	trace := EVMEntitySchemas()["trace"]
	foundAddr, foundIngest := false, false
	for _, f := range trace.Fields {
		if f.Name == "trace_address" {
			foundAddr = true
			if !f.Repeated || f.Scalar != "int64" {
				t.Fatalf("trace_address should be repeated int64, got %+v", f)
			}
		}
		if f.Name == "ingest_timestamp" {
			foundIngest = true
		}
	}
	if !foundAddr {
		t.Fatalf("trace_address field missing")
	}
	if !foundIngest {
		t.Fatalf("ingest_timestamp missing")
	}
}

func TestBlockSchemaFieldCountAndKeyFields(t *testing.T) {
	block := EVMEntitySchemas()["block"]
	// Python BLOCK_SCHEMA has 26 fields (type, number, hash, parent_hash, nonce, sha3_uncles, logs_bloom, transactions_root, state_root, receipts_root, miner, difficulty, total_difficulty, size, extra_data, gas_limit, gas_used, timestamp, transaction_count, base_fee_per_gas, withdrawals_root, withdrawals, blob_gas_used, excess_blob_gas, id, ingest_timestamp)
	if len(block.Fields) != 26 {
		t.Fatalf("block fields %d, want 26", len(block.Fields))
	}
	// Check presence of key fields
	names := map[string]bool{}
	for _, f := range block.Fields {
		names[f.Name] = true
	}
	for _, want := range []string{"number", "hash", "parent_hash", "gas_limit", "timestamp", "id", "ingest_timestamp"} {
		if !names[want] {
			t.Fatalf("block missing %s", want)
		}
	}
}

func TestTransactionSchemaHasReceiptFields(t *testing.T) {
	tx := EVMEntitySchemas()["transaction"]
	names := map[string]bool{}
	for _, f := range tx.Fields {
		names[f.Name] = true
	}
	for _, want := range []string{"receipt_gas_used", "receipt_status", "receipt_contract_address", "blob_versioned_hashes"} {
		if !names[want] {
			t.Fatalf("transaction missing %s", want)
		}
	}
	// blob_versioned_hashes should be repeated string
	for _, f := range tx.Fields {
		if f.Name == "blob_versioned_hashes" && !f.Repeated {
			t.Fatalf("blob_versioned_hashes should be repeated")
		}
	}
}

func TestLogSchemaTopicsRepeatedAndRemovedBool(t *testing.T) {
	log := EVMEntitySchemas()["log"]
	var topicsF, removedF *Field
	for i := range log.Fields {
		if log.Fields[i].Name == "topics" {
			topicsF = &log.Fields[i]
		}
		if log.Fields[i].Name == "removed" {
			removedF = &log.Fields[i]
		}
	}
	if topicsF == nil || !topicsF.Repeated || topicsF.Scalar != "string" {
		t.Fatalf("topics should be repeated string, got %+v", topicsF)
	}
	if removedF == nil || removedF.Scalar != "bool" {
		t.Fatalf("removed should be bool, got %+v", removedF)
	}
}

func TestBuildAvroSchemaNullableAndTraceAddressArray(t *testing.T) {
	// Mirrors Python test_build_avro_schema_uses_nullable_fields_and_arrays
	trace := EVMEntitySchemas()["trace"]
	schema := BuildAvroSchema(trace)
	if !strings.Contains(schema, `"name":"trace_address"`) {
		t.Fatalf("schema missing trace_address: %s", schema)
	}
	if !strings.Contains(schema, `"type":["null",{"type":"array","items":"long"}]`) {
		t.Fatalf("repeated int64 should be array<long> nullable, got %s", schema)
	}
	// Every field must be ["null", type] default null
	var parsed struct {
		Fields []struct {
			Name string `json:"name"`
			Type []any  `json:"type"`
		} `json:"fields"`
	}
	if err := json.Unmarshal([]byte(schema), &parsed); err != nil {
		t.Fatal(err)
	}
	for _, f := range parsed.Fields {
		if len(f.Type) != 2 || f.Type[0] != "null" {
			t.Fatalf("field %s not nullable: %v", f.Name, f.Type)
		}
	}
}

func TestNormalizeScalarComplexValuesAsJSONString(t *testing.T) {
	// Mirrors Python test_normalize_scalar_serializes_complex_values_as_json_strings
	if got := NormalizeScalar("string", map[string]any{"hello": "world"}); got != `{"hello":"world"}` {
		t.Fatalf("dict normalize = %v", got)
	}
	if got := NormalizeScalar("string", []any{"a", "b"}); got != `["a","b"]` {
		t.Fatalf("slice normalize = %v", got)
	}
	if got := NormalizeScalar("int64", int64(42)); got != int64(42) {
		t.Fatalf("int64 = %v", got)
	}
	if got := NormalizeScalar("bool", true); got != true {
		t.Fatalf("bool = %v", got)
	}
}

func TestSchemaRegistryConfBasicAuthOnly(t *testing.T) {
	// Mirrors Python test_schema_registry_conf_uses_basic_auth_user_info_only
	conf := SchemaRegistryConf("https://registry.example.com", "user:pass")
	if conf["url"] != "https://registry.example.com" || conf["basic.auth.user.info"] != "user:pass" {
		t.Fatalf("conf = %v", conf)
	}
	if len(conf) != 2 {
		t.Fatalf("conf should have 2 keys, got %v", conf)
	}
	conf2 := SchemaRegistryConf("https://registry.example.com", "")
	if _, ok := conf2["basic.auth.user.info"]; ok {
		t.Fatalf("should not have auth when empty")
	}
	if conf2["url"] != "https://registry.example.com" {
		t.Fatalf("url missing")
	}
}

func TestAvroSchemaValidJSONForAllEntities(t *testing.T) {
	for name, ent := range EVMEntitySchemas() {
		schema := BuildAvroSchema(ent)
		var v any
		if err := json.Unmarshal([]byte(schema), &v); err != nil {
			t.Fatalf("entity %s schema not valid JSON: %v", name, err)
		}
	}
}

func TestTokenTransferSchemaHasTransferFields(t *testing.T) {
	xf := EVMEntitySchemas()["token_transfer"]
	names := map[string]bool{}
	for _, f := range xf.Fields {
		names[f.Name] = true
	}
	for _, want := range []string{"transfer_type", "token_address", "from_address", "to_address", "amount", "transfer_index"} {
		if !names[want] {
			t.Fatalf("token_transfer missing %s", want)
		}
	}
}
