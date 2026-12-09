package storage

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Mirrors Python's kuma.push URL shape:
// GET {url}?status=up&msg=blocks <first>-<last>&ping=<ms>
func TestKumaPushURLShape(t *testing.T) {
	var gotPath, gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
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
	for time.Now().Before(deadline) && gotQuery == "" {
		time.Sleep(50 * time.Millisecond)
	}
	if !strings.Contains(gotPath, "/api/push/abc123") {
		t.Fatalf("path = %q", gotPath)
	}
	if !strings.Contains(gotQuery, "status=up") {
		t.Fatalf("missing status=up: %q", gotQuery)
	}
	if !strings.Contains(gotQuery, "msg=blocks+100-149") && !strings.Contains(gotQuery, "msg=blocks%20100-149") {
		t.Fatalf("missing msg blocks range: %q", gotQuery)
	}
	if !strings.Contains(gotQuery, "ping=") {
		t.Fatalf("missing ping: %q", gotQuery)
	}
}

func TestKumaPushDisabledWhenEmpty(t *testing.T) {
	s := NewSink(SinkConfig{Name: "x", ChainSlug: "c"})
	// Must not panic or block when disabled.
	s.pushKuma(1, 2, 3)
}

func TestKumaPushUsesAmpersandWhenURLHasQuery(t *testing.T) {
	var gotRaw string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotRaw = r.URL.String()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	s := NewSink(SinkConfig{
		Name: "x", ChainSlug: "c",
		KumaPushURL: srv.URL + "/api/push/abc123?foo=bar",
	})
	s.pushKuma(5, 9, 10)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && gotRaw == "" {
		time.Sleep(50 * time.Millisecond)
	}
	// "?" already present -> append with "&", not a second "?".
	if strings.Count(gotRaw, "?") != 1 || !strings.Contains(gotRaw, "&status=up") {
		t.Fatalf("query join wrong: %q", gotRaw)
	}
}
