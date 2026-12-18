package storage

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// Mirrors Python's kuma.push URL shape:
// GET {url}?status=up&msg=blocks <first>-<last>&ping=<ms>
func TestKumaPushURLShape(t *testing.T) {
	var mu sync.Mutex
	var gotPath, gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	s := NewSink(SinkConfig{
		Name: "parquet_s3", ChainSlug: "c", Prefix: "raw",
		KumaPushURL: srv.URL + "/api/push/abc123",
	})
	s.pushKuma(100, 149, 5000)
	// pushKuma is fire-and-forget; poll briefly for the async GET.
	deadline := time.Now().Add(3 * time.Second)
	for {
		mu.Lock()
		done := gotQuery != ""
		mu.Unlock()
		if done || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	path, query := gotPath, gotQuery
	mu.Unlock()
	if !strings.Contains(path, "/api/push/abc123") {
		t.Fatalf("path = %q", path)
	}
	if !strings.Contains(query, "status=up") {
		t.Fatalf("missing status=up: %q", query)
	}
	if !strings.Contains(query, "msg=blocks+100-149") && !strings.Contains(query, "msg=blocks%20100-149") {
		t.Fatalf("missing msg blocks range: %q", query)
	}
	if !strings.Contains(query, "ping=") {
		t.Fatalf("missing ping: %q", query)
	}
}

func TestKumaPushDisabledWhenEmpty(t *testing.T) {
	s := NewSink(SinkConfig{Name: "x", ChainSlug: "c"})
	// Must not panic or block when disabled.
	s.pushKuma(1, 2, 3)
}

func TestKumaPushUsesAmpersandWhenURLHasQuery(t *testing.T) {
	var mu sync.Mutex
	var gotRaw string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotRaw = r.URL.String()
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	s := NewSink(SinkConfig{
		Name: "x", ChainSlug: "c",
		KumaPushURL: srv.URL + "/api/push/abc123?foo=bar",
	})
	s.pushKuma(5, 9, 10)
	deadline := time.Now().Add(3 * time.Second)
	for {
		mu.Lock()
		done := gotRaw != ""
		mu.Unlock()
		if done || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	raw := gotRaw
	mu.Unlock()
	// "?" already present -> append with "&", not a second "?".
	if strings.Count(raw, "?") != 1 || !strings.Contains(raw, "&status=up") {
		t.Fatalf("query join wrong: %q", raw)
	}
}
