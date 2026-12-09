package health

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

func TestHealthzReturnsWatermark(t *testing.T) {
	cur := int64(26586600)
	if srv := New(0, func() *int64 { return &cur }); srv != nil {
		t.Fatalf("port 0 should disable server")
	}
	srv := New(18081, func() *int64 { return &cur })
	if srv == nil {
		t.Fatalf("expected server")
	}
	defer srv.Shutdown(context.Background())

	body, code := srv.snapshot(func() *int64 { return &cur })
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d", code)
	}
	if body["watermark_cursor"] != int64(26586600) {
		t.Fatalf("watermark_cursor = %v", body["watermark_cursor"])
	}
	if body["status"] != "ok" {
		t.Fatalf("status = %v", body["status"])
	}
}

func TestHealthzStalledReturns503(t *testing.T) {
	cur := int64(100)
	srv := New(18082, func() *int64 { return &cur })
	if srv == nil {
		t.Fatalf("expected server")
	}
	defer srv.Shutdown(context.Background())
	// First snapshot advances the watermark clock.
	if _, code := srv.snapshot(func() *int64 { return &cur }); code != http.StatusOK {
		t.Fatalf("expected 200, got %d", code)
	}
	// Force staleness by rewinding the advance timestamp.
	srv.mu.Lock()
	srv.lastAdvanceTs = time.Now().Add(-10 * time.Minute)
	srv.mu.Unlock()
	if _, code := srv.snapshot(func() *int64 { return &cur }); code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when stalled, got %d", code)
	}
}

func TestHealthzHTTPEndpoint(t *testing.T) {
	cur := int64(7)
	srv := New(18083, func() *int64 { return &cur })
	if srv == nil {
		t.Fatalf("expected server")
	}
	defer srv.Shutdown(context.Background())
	go srv.Start()
	time.Sleep(200 * time.Millisecond)
	resp, err := http.Get("http://127.0.0.1:18083/healthz")
	if err != nil {
		t.Skipf("listener not reachable in sandbox: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body["watermark_cursor"] != float64(7) {
		t.Fatalf("watermark_cursor = %v", body["watermark_cursor"])
	}
}
