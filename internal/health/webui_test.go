package health

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/dashboard"
)

func TestWebConsoleAndSPARoutesThroughHealthServer(t *testing.T) {
	srv := statusTestServer(t, true)

	// Root and client-side navigation paths return embedded index.html.
	for _, path := range []string{"/", "/dashboard", "/console/pipeline"} {
		rec := serve(srv, http.MethodGet, path)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d", path, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/html") {
			t.Fatalf("%s content-type = %q", path, ct)
		}
		if cc := rec.Header().Get("Cache-Control"); cc != "no-cache" {
			t.Fatalf("%s cache-control = %q", path, cc)
		}
		if !strings.Contains(rec.Body.String(), "RPCStream Web Console") {
			t.Fatalf("%s did not return embedded index.html", path)
		}
	}

	// Missing static assets are 404 and never fall back to index.html.
	for _, path := range []string{"/assets/missing.js", "/missing.css", "/favicon.svg"} {
		rec := serve(srv, http.MethodGet, path)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s status = %d, want 404", path, rec.Code)
		}
		if strings.Contains(rec.Body.String(), "RPCStream Web Console") {
			t.Fatalf("%s fell back to index.html", path)
		}
	}

	// Unsupported methods do not serve the SPA document.
	rec := serve(srv, http.MethodPost, "/")
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST / status = %d, want 405", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "RPCStream Web Console") {
		t.Fatal("POST / served SPA HTML")
	}
}

func TestAPIsAndHealthRoutesTakePrecedenceOverSPA(t *testing.T) {
	agg := dashboard.NewAggregator(dashboard.Components{
		Config:    &config.RuntimeConfig{ChainName: "ethereum", Network: "mainnet", ChainUID: "evm:1"},
		Lifecycle: dashboard.NewLifecycle("realtime"),
	})
	srv := publicServer(t, agg)
	srv.SetReady(true)

	// Internal status API remains JSON + no-store.
	rec := serve(srv, http.MethodGet, "/api/v1/status")
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/v1/status = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("/api/v1/status content-type = %q", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("/api/v1/status cache-control = %q", cc)
	}
	var status map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &status); err != nil {
		t.Fatalf("status invalid json: %v", err)
	}
	if _, ok := status["runtime"]; !ok {
		t.Fatalf("status missing runtime: %s", rec.Body.String())
	}

	// Public overview retains public cache policy.
	rec = serve(srv, http.MethodGet, "/api/public/v1/overview")
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/public/v1/overview = %d", rec.Code)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "public, max-age=3, stale-while-revalidate=5" {
		t.Fatalf("/api/public/v1/overview cache-control = %q", cc)
	}

	// Health routes remain JSON and do not get static cache headers.
	for _, path := range []string{"/healthz", "/health", "/readyz"} {
		rec = serve(srv, http.MethodGet, path)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s = %d", path, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
			t.Fatalf("%s content-type = %q", path, ct)
		}
		if cc := rec.Header().Get("Cache-Control"); strings.Contains(cc, "max-age=31536000") || cc == "no-cache" {
			t.Fatalf("%s got static cache-control %q", path, cc)
		}
		if strings.Contains(rec.Body.String(), "RPCStream Web Console") {
			t.Fatalf("%s served SPA HTML", path)
		}
	}

	// Unknown API and health routes keep the JSON error envelope and never SPA.
	unknownPaths := []string{
		"/api/unknown",
		"/api/v1/unknown",
		"/health/unknown",
		"/healthz/extra",
		"/readyz/extra",
	}
	for _, path := range unknownPaths {
		rec = serve(srv, http.MethodGet, path)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s status = %d, want 404", path, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
			t.Fatalf("%s content-type = %q", path, ct)
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("%s invalid json: %v", path, err)
		}
		if body["error"] != "not_found" {
			t.Fatalf("%s body = %+v", path, body)
		}
		if strings.Contains(rec.Body.String(), "RPCStream Web Console") {
			t.Fatalf("%s served SPA HTML", path)
		}
	}
}
