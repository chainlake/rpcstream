package health

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/dashboard"
)

func publicServer(t *testing.T, agg *dashboard.Aggregator) *Server {
	t.Helper()
	cur := int64(321)
	srv := NewWithProviders(19100, func() *int64 { return &cur }, agg.Status, agg.PublicOverview)
	if srv == nil {
		t.Fatal("expected server")
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })
	return srv
}

func TestPublicOverviewEndpointSuccessHooksAndSchema(t *testing.T) {
	cfg := &config.RuntimeConfig{
		PipelineName: "p", PipelineMode: "realtime", ChainName: "ethereum", Network: "mainnet",
		ChainUID: "evm:1", Entities: []string{"block"}, SinkType: "parquet_s3",
	}
	lc := dashboard.NewLifecycle("realtime")
	agg := dashboard.NewAggregator(dashboard.Components{Config: cfg, Lifecycle: lc})
	srv := publicServer(t, agg)

	rec := serve(srv, http.MethodGet, "/api/public/v1/overview")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("content-type = %q", ct)
	}
	if got, want := rec.Header().Get("Cache-Control"), "public, max-age=3, stale-while-revalidate=5"; got != want {
		t.Fatalf("cache-control = %q, want %q", got, want)
	}
	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatal(err)
	}
	if raw["schema_version"] != "1.0" {
		t.Fatalf("schema_version = %v", raw["schema_version"])
	}
	if _, ok := raw["updated_at"]; !ok {
		t.Fatalf("missing updated_at: %s", rec.Body.String())
	}
	for _, section := range []string{"runtime", "network", "progress", "performance", "storage"} {
		if _, ok := raw[section]; !ok {
			t.Fatalf("missing section %q", section)
		}
	}
	var ov dashboard.PublicOverview
	if err := json.Unmarshal(rec.Body.Bytes(), &ov); err != nil {
		t.Fatal(err)
	}
	if ov.Runtime.Status != "starting" || ov.Runtime.Mode == nil || *ov.Runtime.Mode != "realtime" {
		t.Fatalf("runtime = %+v", ov.Runtime)
	}
	if ov.Network.Chain == nil || *ov.Network.Chain != "ethereum" ||
		ov.Network.Network == nil || *ov.Network.Network != "mainnet" ||
		ov.Network.ChainID == nil || *ov.Network.ChainID != "1" {
		t.Fatalf("network = %+v", ov.Network)
	}
	if ov.Progress.ChainHead != nil || ov.Progress.CommitWatermark != nil ||
		ov.Progress.ProcessedCursor != nil || ov.Progress.LagBlocks != nil {
		t.Fatalf("progress = %+v", ov.Progress)
	}
	if ov.Performance.BlocksPerSecond != nil || ov.Performance.RowsPerSecond != nil ||
		ov.Performance.ProcessedRowsSession != nil {
		t.Fatalf("performance = %+v", ov.Performance)
	}
	if ov.Storage.Capability != "unknown" || ov.Storage.BufferedRows != nil {
		t.Fatalf("storage = %+v", ov.Storage)
	}
}

func TestPublicOverviewUnavailableComponentsNoPanic(t *testing.T) {
	agg := dashboard.NewAggregator(dashboard.Components{})
	srv := publicServer(t, agg)
	rec := serve(srv, http.MethodGet, "/api/public/v1/overview")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	var ov dashboard.PublicOverview
	if err := json.Unmarshal(rec.Body.Bytes(), &ov); err != nil {
		t.Fatal(err)
	}
	if ov.Runtime.Status != "unknown" || ov.Runtime.Mode != nil || ov.Runtime.LastProgressAt != nil {
		t.Fatalf("runtime = %+v", ov.Runtime)
	}
	if ov.Network.Chain != nil || ov.Progress.CommitWatermark != nil ||
		ov.Performance.ProcessedRowsSession != nil || ov.Storage.Capability != "unknown" {
		t.Fatalf("unavailable components should be null/unknown: %+v", ov)
	}
}

func TestPublicOverviewErrorsAndCacheHeaders(t *testing.T) {
	agg := dashboard.NewAggregator(dashboard.Components{Config: &config.RuntimeConfig{ChainName: "ethereum", Network: "mainnet"}})
	srv := publicServer(t, agg)

	// POST only: 405 with JSON envelope, not publicly cached.
	rec := serve(srv, http.MethodPost, "/api/public/v1/overview")
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != http.MethodGet {
		t.Fatalf("POST status = %d allow=%q", rec.Code, rec.Header().Get("Allow"))
	}
	if cc := rec.Header().Get("Cache-Control"); strings.Contains(cc, "public") || cc != "no-store" {
		t.Fatalf("error cache-control = %q", cc)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["error"] != "method_not_allowed" || body["message"] == "" || body["timestamp"] == "" {
		t.Fatalf("POST error body = %+v", body)
	}

	// Unknown routes continue to return the existing JSON error envelope.
	for _, path := range []string{"/api/public/v2/overview", "/api/public/v1/unknown", "/api/unknown"} {
		rec = serve(srv, http.MethodGet, path)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s status = %d", path, rec.Code)
		}
		if cc := rec.Header().Get("Cache-Control"); strings.Contains(cc, "public") {
			t.Fatalf("%s error cache-control = %q", path, cc)
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if body["error"] != "not_found" || body["message"] == "" || body["timestamp"] == "" {
			t.Fatalf("%s error body = %+v", path, body)
		}
	}

	// Missing public provider -> consistent JSON 503, not cached as success.
	srvNoPublic := statusTestServer(t, true)
	rec = serve(srvNoPublic, http.MethodGet, "/api/public/v1/overview")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("nil provider status = %d", rec.Code)
	}
	if cc := rec.Header().Get("Cache-Control"); strings.Contains(cc, "public") {
		t.Fatalf("503 cache-control = %q", cc)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["error"] != "status_unavailable" || body["message"] == "" || body["timestamp"] == "" {
		t.Fatalf("unavailable error body = %+v", body)
	}
}

func TestInternalStatusAndHealthEndpointsUnchangedWithPublicAPI(t *testing.T) {
	cfg := &config.RuntimeConfig{
		PipelineName: "p", PipelineMode: "realtime", ChainName: "ethereum", Network: "mainnet",
		ChainUID: "evm:1", Entities: []string{"block"}, SinkType: "blackhole",
	}
	agg := dashboard.NewAggregator(dashboard.Components{Config: cfg, Lifecycle: dashboard.NewLifecycle("realtime")})
	srv := publicServer(t, agg)

	// Internal /api/v1/status contract remains intact and is not publicly cached.
	rec := serve(srv, http.MethodGet, "/api/v1/status")
	if rec.Code != http.StatusOK {
		t.Fatalf("internal status = %d", rec.Code)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("internal cache-control = %q", got)
	}
	var internal map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &internal); err != nil {
		t.Fatal(err)
	}
	if _, ok := internal["schema_version"]; ok {
		t.Fatalf("internal status unexpectedly contains public schema_version: %s", rec.Body.String())
	}
	for _, section := range []string{"timestamp", "runtime", "pipeline", "progress", "performance", "rpc", "sink"} {
		if _, ok := internal[section]; !ok {
			t.Fatalf("internal status missing %q", section)
		}
	}
	runtimeSection := internal["runtime"].(map[string]any)
	if runtimeSection["state"] != "starting" {
		t.Fatalf("internal runtime section = %+v", runtimeSection)
	}

	// Existing health endpoints preserve payloads and do not get public cache headers.
	rec = serve(srv, http.MethodGet, "/healthz")
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz = %d", rec.Code)
	}
	if cc := rec.Header().Get("Cache-Control"); strings.Contains(cc, "public") {
		t.Fatalf("healthz cache-control = %q", cc)
	}
	var h map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &h); err != nil {
		t.Fatal(err)
	}
	if h["status"] != "ok" || h["watermark_cursor"] != float64(321) {
		t.Fatalf("healthz body = %+v", h)
	}
	rec = serve(srv, http.MethodGet, "/health")
	if rec.Code != http.StatusOK {
		t.Fatalf("health = %d", rec.Code)
	}
	rec = serve(srv, http.MethodGet, "/readyz")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz before ready = %d", rec.Code)
	}
	srv.SetReady(true)
	rec = serve(srv, http.MethodGet, "/readyz")
	if rec.Code != http.StatusOK {
		t.Fatalf("readyz after ready = %d", rec.Code)
	}
}

func TestPublicOverviewConcurrentRequests(t *testing.T) {
	lc := dashboard.NewLifecycle("realtime")
	agg := dashboard.NewAggregator(dashboard.Components{
		Config:    &config.RuntimeConfig{ChainName: "ethereum", Network: "mainnet", ChainUID: "evm:1"},
		Lifecycle: lc,
	})
	srv := publicServer(t, agg)
	const workers = 32
	var wg sync.WaitGroup
	wg.Add(workers + 1)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				rec := serve(srv, http.MethodGet, "/api/public/v1/overview")
				if rec.Code != http.StatusOK {
					t.Errorf("status = %d", rec.Code)
					return
				}
				var ov dashboard.PublicOverview
				if err := json.Unmarshal(rec.Body.Bytes(), &ov); err != nil {
					t.Errorf("decode: %v", err)
					return
				}
			}
		}()
	}
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			lc.SetRunnerActive(true)
			lc.RequestShutdown()
			lc.Stop(dashboard.StageRuntimeStopped)
		}
	}()
	wg.Wait()

	// Direct recorder concurrency without helper state sharing is also covered by dashboard race tests.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/public/v1/overview", nil)
	srv.srv.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("final status = %d", rec.Code)
	}
}
