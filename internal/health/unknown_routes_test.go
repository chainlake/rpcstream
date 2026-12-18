package health

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/dashboard"
)

func TestUnknownRoutesReturnJSON404WithoutFrontend(t *testing.T) {
	srv := statusTestServer(t, true)
	srv.SetReady(true)
	paths := []string{
		"/", "/dashboard", "/console/pipeline", "/assets/index.js", "/favicon.svg",
		"/api/unknown", "/api/v1/unknown", "/health/unknown", "/healthz/extra", "/readyz/extra",
	}
	for _, path := range paths {
		rec := serve(srv, http.MethodGet, path)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s status = %d, want 404", path, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
			t.Fatalf("%s content-type = %q, want JSON", path, ct)
		}
		if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("%s cache-control = %q, want no-store", path, cc)
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("%s invalid JSON: %v (%s)", path, err, rec.Body.String())
		}
		if body["error"] != "not_found" || body["message"] == "" || body["timestamp"] == nil {
			t.Fatalf("%s error body = %+v", path, body)
		}
		if strings.Contains(strings.ToLower(rec.Body.String()), "<html") {
			t.Fatalf("%s served HTML", path)
		}
	}
}

func TestAPIsPreservedWithoutFrontendAssets(t *testing.T) {
	cfg := &config.RuntimeConfig{
		PipelineName: "p", PipelineMode: "realtime", ChainName: "ethereum", Network: "mainnet",
		ChainUID: "evm:1", Entities: []string{"block"}, SinkType: "blackhole",
	}
	lc := dashboard.NewLifecycle("realtime")
	agg := dashboard.NewAggregator(dashboard.Components{Config: cfg, Lifecycle: lc})
	srv := publicServer(t, agg)
	srv.SetStatusFunc(agg.Status)
	srv.SetReady(true)

	// Internal status API remains available, JSON, and no-store.
	rec := serve(srv, http.MethodGet, "/api/v1/status")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("/api/v1/status status=%d content-type=%q", rec.Code, rec.Header().Get("Content-Type"))
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("status cache-control = %q", rec.Header().Get("Cache-Control"))
	}
	var status map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &status); err != nil || status["runtime"] == nil {
		t.Fatalf("invalid status response: %v %s", err, rec.Body.String())
	}

	// Public overview keeps its existing public cache policy.
	rec = serve(srv, http.MethodGet, "/api/public/v1/overview")
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/public/v1/overview status=%d", rec.Code)
	}
	if got := rec.Header().Get("Cache-Control"); got != "public, max-age=3, stale-while-revalidate=5" {
		t.Fatalf("public cache-control = %q", got)
	}

	// Existing health/readiness endpoints stay JSON and retain their status codes.
	for _, path := range []string{"/healthz", "/health", "/readyz"} {
		rec = serve(srv, http.MethodGet, path)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status=%d", path, rec.Code)
		}
		if !strings.Contains(rec.Header().Get("Content-Type"), "application/json") {
			t.Fatalf("%s content-type=%q", path, rec.Header().Get("Content-Type"))
		}
	}
	if rec := serve(srv, http.MethodPost, "/api/v1/status"); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /api/v1/status status=%d", rec.Code)
	}
}
