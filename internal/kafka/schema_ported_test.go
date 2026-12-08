package kafka

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func TestEVMEntitySchemasCoverAllEntities(t *testing.T) {
	schemas := EVMEntitySchemas()
	// Python has 5, Go has 6 (adds receipt). Ensure at least the 5 core are present.
	want := []string{"block", "transaction", "log", "token_transfer", "trace"}
	for _, k := range want {
		if _, ok := schemas[k]; !ok {
			t.Fatalf("missing schema %s", k)
		}
	}
	// Also receipt should exist in Go (extra)
	if _, ok := schemas["receipt"]; !ok {
		t.Fatalf("Go should have receipt schema")
	}
}

func TestTraceSchemaHasTraceAddressAndIngest(t *testing.T) {
	trace := EVMEntitySchemas()["trace"]
	foundAddr := false
	foundIngest := false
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

func TestBuildAvroSchemaNullableAndArray(t *testing.T) {
	trace := EVMEntitySchemas()["trace"]
	schema := BuildAvroSchema(trace)
	if !strings.Contains(schema, `"name":"trace_address"`) {
		t.Fatalf("schema missing trace_address: %s", schema)
	}
	if !strings.Contains(schema, `"type":["null",{"type":"array","items":"long"}]`) {
		t.Fatalf("repeated int64 should be array<long> nullable, got %s", schema)
	}
	// Verify valid JSON and all fields are nullable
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

func TestNormalizeScalarPorted(t *testing.T) {
	got := NormalizeScalar("string", map[string]any{"hello": "world"})
	want := `{"hello":"world"}`
	if got != want {
		t.Fatalf("NormalizeScalar string dict = %v, want %s", got, want)
	}
	if NormalizeScalar("int64", int64(5)) != int64(5) {
		t.Fatalf("int64 scalar failed")
	}
	if NormalizeScalar("bool", true) != true {
		t.Fatalf("bool scalar failed")
	}
}

func TestSchemaRegistryConfUsesBasicAuthOnly(t *testing.T) {
	conf := SchemaRegistryConf("https://registry.example.com", "user:pass")
	if conf["url"] != "https://registry.example.com" || conf["basic.auth.user.info"] != "user:pass" {
		t.Fatalf("conf = %v", conf)
	}
	if len(conf) != 2 {
		t.Fatalf("conf should have 2 keys, got %v", conf)
	}
	// No auth case
	conf2 := SchemaRegistryConf("https://registry.example.com", "")
	if _, ok := conf2["basic.auth.user.info"]; ok {
		t.Fatalf("should not have auth when empty")
	}
}

func TestSchemaRegistryHostBypassesProxy(t *testing.T) {
	origNoProxy := os.Getenv("NO_PROXY")
	orignoProxy := os.Getenv("no_proxy")
	t.Cleanup(func() {
		os.Setenv("NO_PROXY", origNoProxy)
		os.Setenv("no_proxy", orignoProxy)
	})
	os.Setenv("NO_PROXY", "localhost,127.0.0.1,192.168.122.0/24")
	os.Setenv("no_proxy", "localhost,127.0.0.1,192.168.122.0/24")

	EnsureSchemaRegistryHostBypassesProxy("http://192.168.122.50:30081")

	if !strings.Contains(os.Getenv("NO_PROXY"), "192.168.122.50") {
		t.Fatalf("NO_PROXY missing host: %s", os.Getenv("NO_PROXY"))
	}
	if !strings.Contains(os.Getenv("no_proxy"), "192.168.122.50") {
		t.Fatalf("no_proxy missing")
	}
}

func TestSchemaRegistryProxyIdempotent(t *testing.T) {
	origNoProxy := os.Getenv("NO_PROXY")
	orignoProxy := os.Getenv("no_proxy")
	t.Cleanup(func() {
		os.Setenv("NO_PROXY", origNoProxy)
		os.Setenv("no_proxy", orignoProxy)
	})
	os.Setenv("NO_PROXY", "localhost,192.168.122.50")
	os.Unsetenv("no_proxy")

	EnsureSchemaRegistryHostBypassesProxy("http://192.168.122.50:30081")
	EnsureSchemaRegistryHostBypassesProxy("http://192.168.122.50:30081")

	if strings.Count(os.Getenv("NO_PROXY"), "192.168.122.50") != 1 {
		t.Fatalf("NO_PROXY duplicate: %s", os.Getenv("NO_PROXY"))
	}
	if os.Getenv("no_proxy") != "192.168.122.50" {
		t.Fatalf("no_proxy = %s", os.Getenv("no_proxy"))
	}
}

func TestCoerceRowDropsUnknownAndNull(t *testing.T) {
	schema := EVMEntitySchemas()["log"]
	row := map[string]any{
		"type": "log", "log_index": int64(1), "unknown_field": "should be dropped",
		"transaction_hash": "0xabc", "topics": []string{"a"},
	}
	encoded := coerceRow(schema, row)
	if _, ok := encoded["unknown_field"]; ok {
		t.Fatalf("unknown field should be dropped")
	}
	if encoded["log_index"] != int64(1) {
		t.Fatalf("log_index = %v", encoded["log_index"])
	}
	// missing field should be nil
	if encoded["block_number"] != nil {
		t.Fatalf("missing should be nil")
	}
}
