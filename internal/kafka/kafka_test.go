package kafka

import (
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestBuildAvroSchemaParity(t *testing.T) {
	s := BuildAvroSchema(EVMEntitySchemas()["log"])
	var parsed struct {
		Type      string `json:"type"`
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
		Fields    []struct {
			Name    string `json:"name"`
			Type    []any  `json:"type"`
			Default *any   `json:"default"`
		} `json:"fields"`
	}
	if err := json.Unmarshal([]byte(s), &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed.Name != "EvmLog" || parsed.Namespace != "rpcstream.evm" {
		t.Fatalf("bad record header: %+v", parsed)
	}
	if len(parsed.Fields) == 0 {
		t.Fatalf("no fields")
	}
	for _, f := range parsed.Fields {
		if len(f.Type) != 2 || f.Type[0] != "null" {
			t.Fatalf("field %s must be [null, T], got %v", f.Name, f.Type)
		}
	}
	// repeated topics -> array.
	for _, f := range parsed.Fields {
		if f.Name == "topics" {
			m, ok := f.Type[1].(map[string]any)
			if !ok || m["type"] != "array" || m["items"] != "string" {
				t.Fatalf("topics must be array<string>, got %v", f.Type[1])
			}
		}
	}
}

// stubRegistry emulates POST /subjects/{s}/versions and GET latest.
func stubRegistry(t *testing.T) (*httptest.Server, *int32, *sync.Mutex) {
	t.Helper()
	var mu sync.Mutex
	var nextID int32 = 42
	registered := map[string]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/versions") {
			var body struct {
				Schema string `json:"schema"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			subject := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/subjects/"), "/versions")
			registered[subject] = body.Schema
			id := nextID
			nextID++
			_ = json.NewEncoder(w).Encode(map[string]any{"id": id})
			return
		}
		if r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/versions/latest") {
			subject := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/subjects/"), "/versions/latest")
			if schema, ok := registered[subject]; ok {
				_ = json.NewEncoder(w).Encode(map[string]any{"id": int32(7), "schema": schema})
				return
			}
			w.WriteHeader(404)
			return
		}
		w.WriteHeader(404)
	}))
	return srv, &nextID, &mu
}

func TestRegistryEncodeRoundtrip(t *testing.T) {
	srv, _, _ := stubRegistry(t)
	defer srv.Close()
	reg := NewRegistry(srv.URL, "")
	schemas := EVMEntitySchemas()
	topic := "test.raw_log"
	if err := reg.EnsureTopic(topic, BuildAvroSchema(schemas["log"])); err != nil {
		t.Fatal(err)
	}
	row := map[string]any{
		"type": "log", "log_index": int64(0), "transaction_hash": "0xt",
		"transaction_index": int64(0), "block_hash": "0xb", "block_number": int64(16),
		"block_timestamp": int64(1700000000), "address": "0xtoken", "data": "0x",
		"topics": []string{"0xabc"}, "removed": false,
		"kafka_partition_key": "ignored-popped-by-sink", // must not leak into avro
		"id":                  "log_0xt_0", "ingest_timestamp": int64(1700000001),
	}
	payload, err := reg.EncodeTopic(topic, schemas["log"], row)
	if err != nil {
		t.Fatal(err)
	}
	if len(payload) < 6 || payload[0] != 0x00 {
		t.Fatalf("bad framing: %x", payload[:5])
	}
	if id := binary.BigEndian.Uint32(payload[1:5]); id == 0 {
		t.Fatalf("schema id must be non-zero")
	}
	back, err := reg.DecodeValue(topic, payload)
	if err != nil {
		t.Fatal(err)
	}
	if back["id"] != "log_0xt_0" || back["block_number"] != int64(16) {
		t.Fatalf("roundtrip mismatch: %v", back)
	}
	if _, leaked := back["kafka_partition_key"]; leaked {
		t.Fatalf("partition key must not be encoded")
	}
}

func TestRegistryNilFallsBackToJSON(t *testing.T) {
	var reg *Registry
	payload, err := reg.EncodeTopic("t", Entity{}, map[string]any{"a": 1})
	if err != nil {
		t.Fatal(err)
	}
	var back map[string]any
	if err := json.Unmarshal(payload, &back); err != nil {
		t.Fatal(err)
	}
	if back["a"] != float64(1) {
		t.Fatalf("json fallback broken: %s", payload)
	}
}
