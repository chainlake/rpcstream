package storage

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/chainlake/rpcstream/internal/checkpoint"
)

// TestHiveKey_EmptyPrefixNoLeadingSlash mirrors test_empty_prefix_has_no_leading_slash.
func TestHiveKey_EmptyPrefixNoLeadingSlash(t *testing.T) {
	key := HiveKey("", "ethereum-mainnet", "block", 100, 100, time.Date(2025, 12, 29, 12, 0, 0, 0, time.UTC))
	if strings.HasPrefix(key, "/") {
		t.Fatalf("HiveKey with empty prefix must not start with '/', got %q", key)
	}
	wantPrefix := "chain=ethereum-mainnet/entity=block/event_date=2025-12-29/part-0000000100-0000000100.parquet"
	if key != wantPrefix {
		t.Fatalf("HiveKey = %q, want %q", key, wantPrefix)
	}
}

func TestHiveKey_WithPrefix(t *testing.T) {
	key := HiveKey("raw", "ethereum-mainnet", "block", 1, 1, time.Date(2025, 12, 29, 0, 0, 0, 0, time.UTC))
	if !strings.HasPrefix(key, "raw/chain=") {
		t.Fatalf("HiveKey with prefix must start with raw/chain=, got %q", key)
	}
	if strings.HasPrefix(key, "/") {
		t.Fatalf("HiveKey must not start with '/'")
	}
}

func TestHiveKey_DLQEntity(t *testing.T) {
	// DLQ rows go under entity=_dlq (mirrors Python _entity_of dlq -> _dlq).
	key := HiveKey("raw", "bsc-mainnet", "_dlq", 5, 5, time.Date(2025, 12, 29, 0, 0, 0, 0, time.UTC))
	if !strings.Contains(key, "/entity=_dlq/") {
		t.Fatalf("DLQ HiveKey must contain /entity=_dlq/, got %q", key)
	}
}

func TestHiveKey_DateFromEventTime(t *testing.T) {
	// block_timestamp 1767000000 + 100*12 = 1767001200 -> 2025-12-29 in UTC (same as Python fake_block).
	ts := time.Unix(1767001200, 0).UTC()
	key := HiveKey("raw", "ethereum-mainnet", "block", 100, 100, ts)
	if !strings.Contains(key, "event_date=2025-12-29") {
		t.Fatalf("expected event_date=2025-12-29, got %q", key)
	}
}

// TestDatabricksUploader_BaseDir mirrors volume_root construction.
func TestDatabricksUploader_BaseDir(t *testing.T) {
	u := NewDatabricksUploader("https://test.cloud.databricks.com/", "dapi-test", "raw", "ethereum", "landing", "raw")
	if u.host != "https://test.cloud.databricks.com" {
		t.Fatalf("host trim failed, got %q", u.host)
	}
	if u.baseDir != "/Volumes/raw/ethereum/landing/raw" {
		t.Fatalf("baseDir = %q, want /Volumes/raw/ethereum/landing/raw", u.baseDir)
	}
	u2 := NewDatabricksUploader("https://test.cloud.databricks.com", "dapi-test", "raw", "ethereum", "landing", "")
	if u2.baseDir != "/Volumes/raw/ethereum/landing" {
		t.Fatalf("empty prefix baseDir = %q, want /Volumes/raw/ethereum/landing", u2.baseDir)
	}
	// Trim prefix slashes
	u3 := NewDatabricksUploader("https://host", "tok", "c", "s", "v", "/raw/")
	if u3.baseDir != "/Volumes/c/s/v/raw" {
		t.Fatalf("prefix trim failed, got %q", u3.baseDir)
	}
}

// TestDatabricksUploader_PutURLAndAuth mirrors test_put_url_auth_and_overwrite + test_client_carries_bearer_auth.
func TestDatabricksUploader_PutURLAndAuth(t *testing.T) {
	var gotURL string
	var gotHeader http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotURL = r.URL.String()
		gotHeader = r.Header
		w.WriteHeader(200)
	}))
	defer srv.Close()

	u := NewDatabricksUploader(srv.URL, "dapi-test", "raw", "ethereum", "landing", "raw")
	// Override host to httptest server (NewDatabricksUploader trims trailing slash).
	u.host = srv.URL
	// Keep baseDir as constructed above.
	key := HiveKey("raw", "ethereum-mainnet", "block", 100, 100, time.Date(2025, 12, 29, 0, 0, 0, 0, time.UTC))
	// HiveKey already includes prefix, so strip to avoid double prefix in objectPath?
	// In Sink, HiveKey prefix==uploader baseDir suffix handling is combined.
	// For direct Put, key is hive key suffix after prefix: test with full hive key.
	_ = key
	// Simulate sink key: chain=.../entity=block/... (without duplicate raw prefix) -> use HiveKey empty prefix path
	rel := "chain=ethereum-mainnet/entity=block/event_date=2025-12-29/part-0000000100-0000000100.parquet"
	// But uploader's baseDir already has raw prefix, so objectPath will be /Volumes/.../raw/chain=...
	if err := u.Put(context.Background(), rel, []byte("parquet-bytes")); err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	if !strings.Contains(gotURL, "/api/2.0/fs/files/") || !strings.Contains(gotURL, "Volumes/raw/ethereum/landing/raw/") {
		t.Fatalf("PUT URL must contain Volumes path, got %q", gotURL)
	}
	if !strings.Contains(gotURL, "chain%3Dethereum-mainnet") && !strings.Contains(gotURL, "chain=ethereum-mainnet") {
		// Accept either escaped or raw depending on PathEscape.
		t.Fatalf("PUT URL must contain chain segment, got %q", gotURL)
	}
	if !strings.HasSuffix(gotURL, "?overwrite=true") {
		t.Fatalf("PUT URL must end with ?overwrite=true, got %q", gotURL)
	}
	if strings.Contains(gotURL, "dapi-test") {
		t.Fatalf("token must not leak in URL, got %q", gotURL)
	}
	if gotHeader.Get("Content-Type") != "application/octet-stream" {
		t.Fatalf("Content-Type = %q, want application/octet-stream", gotHeader.Get("Content-Type"))
	}
	if gotHeader.Get("Authorization") != "Bearer dapi-test" {
		t.Fatalf("Authorization = %q, want Bearer dapi-test", gotHeader.Get("Authorization"))
	}
}

// TestStorageSink_DLQSendsToUnderscoreDLQ mirrors test_dlq_goes_to_underscore_dlq_prefix.
func TestStorageSink_DLQSendsToUnderscoreDLQ(t *testing.T) {
	up := &fakeUploader{}
	s := NewSink(SinkConfig{
		Name: "databricks", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushMaxRows: 1_000_000, FlushMaxBlock: 10, FlushInterval: 0,
		Checkpoint: nil, CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	// Map DLQ topic to _dlq entity (sink's SetTopics handles business topics; DLQ is explicit via dlqTopic).
	s.SetTopics(map[string]string{"test.dlq": "_dlq"})
	row := map[string]any{"cursor": int64(5), "entity": "block", "block_number": int64(5)}
	if _, err := s.Send(context.Background(), "test.dlq", []map[string]any{row}); err != nil {
		t.Fatalf("Send dlq: %v", err)
	}
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	up.mu.Lock()
	defer up.mu.Unlock()
	found := false
	for k := range up.puts {
		if strings.Contains(k, "entity=_dlq") {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected a put with entity=_dlq, got keys %v", keysOf(up.puts))
	}
}

// TestStorageSink_CheckpointMirrored mirrors checkpoint mirror part of test_put_url_auth_and_overwrite.
func TestStorageSink_CheckpointMirrored(t *testing.T) {
	up := &fakeUploader{}
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := checkpoint.Identity{Pipeline: "p", ChainUID: "evm:1", ChainType: "evm", Network: "mainnet", Mode: "realtime", PrimaryUnit: "block", Entities: []string{"block"}}
	s := NewSink(SinkConfig{
		Name: "databricks", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushMaxRows: 10, FlushMaxBlock: 10, FlushInterval: 0,
		Checkpoint: store, CheckpointID: id,
		CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"raw.test.bsc.raw_block": "block"})
	row := map[string]any{"type": "canonical", "number": int64(100), "block_number": int64(100), "hash": "0xhash100", "block_timestamp": int64(1767000000), "id": "block-100", "ingest_timestamp": int64(1767000000000)}
	if _, err := s.Send(context.Background(), "raw.test.bsc.raw_block", []map[string]any{row}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if _, err := s.SendCheckpoint(context.Background(), "test.checkpoint", map[string]any{"cursor": int64(100)}); err != nil {
		t.Fatalf("SendCheckpoint: %v", err)
	}
	up.mu.Lock()
	defer up.mu.Unlock()
	found := false
	for k := range up.puts {
		if strings.Contains(k, "_checkpoint/checkpoint.json") {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected checkpoint mirror put with _checkpoint/checkpoint.json, got %v", keysOf(up.puts))
	}
	// Local file also written
	rec, err := store.Load(id)
	if err != nil || rec == nil || rec.Cursor != 100 {
		t.Fatalf("checkpoint file = %+v err %v want cursor 100", rec, err)
	}
}

func keysOf(m map[string][]byte) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
