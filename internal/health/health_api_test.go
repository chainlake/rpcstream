package health

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/dashboard"
)

func statusTestServer(t *testing.T, withProvider bool) *Server {
	t.Helper()
	cur := int64(123)
	wm := func() *int64 { return &cur }
	var srv *Server
	if withProvider {
		cfg := &config.RuntimeConfig{
			PipelineName: "p", PipelineMode: "realtime", ChainName: "bsc", Network: "mainnet",
			ChainUID: "evm:56", Entities: []string{"block"}, SinkType: "blackhole",
		}
		lc := dashboard.NewLifecycle("realtime")
		agg := dashboard.NewAggregator(dashboard.Components{Config: cfg, Lifecycle: lc})
		srv = NewWithStatus(19000, wm, agg.Status)
	} else {
		srv = New(19001, wm)
	}
	if srv == nil {
		t.Fatal("expected server")
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })
	return srv
}

func serve(srv *Server, method, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(method, path, nil)
	srv.srv.Handler.ServeHTTP(rec, req)
	return rec
}

func TestStatusAPIShape(t *testing.T) {
	srv := statusTestServer(t, true)
	rec := serve(srv, http.MethodGet, "/api/v1/status")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("content-type = %q", ct)
	}
	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatal(err)
	}
	for _, section := range []string{"timestamp", "runtime", "pipeline", "progress", "performance", "rpc", "sink"} {
		if _, ok := raw[section]; !ok {
			t.Fatalf("missing section %q in %s", section, rec.Body.String())
		}
	}
	var st dashboard.Status
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatal(err)
	}
	if st.Timestamp.IsZero() {
		t.Fatal("timestamp missing")
	}
	if st.Runtime.State != dashboard.StateStarting || st.Runtime.Stage != dashboard.StageProcessStarted {
		t.Fatalf("runtime = %+v", st.Runtime)
	}
	if st.Pipeline.Name != "p" || st.Pipeline.Chain != "bsc" || st.Pipeline.Sink != "blackhole" {
		t.Fatalf("pipeline = %+v", st.Pipeline)
	}
	if st.Progress.ChainHead != nil || st.Progress.CommitWatermark != nil || st.Progress.LagBlocks != nil {
		t.Fatalf("unknown progress should be null: %+v", st.Progress)
	}
	// Undecodable type check for the nullable fields in the raw JSON map.
	prog := raw["progress"].(map[string]any)
	if prog["chain_head"] != nil || prog["commit_watermark"] != nil || prog["lag_blocks"] != nil {
		t.Fatalf("progress nulls wrong: %+v", prog)
	}
	// Unsupported blackhole sink reports capability, not fake values.
	if st.Sink.Supported || st.Sink.Capability != "none" || st.Sink.State != nil || st.Sink.Buffer != nil {
		t.Fatalf("sink = %+v", st.Sink)
	}
}

func TestStatusAPIUnknownRoutesAndErrors(t *testing.T) {
	srv := statusTestServer(t, true)
	for _, path := range []string{"/api/unknown", "/api/v1/unknown", "/api/v2/status"} {
		rec := serve(srv, http.MethodGet, path)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s status = %d", path, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
			t.Fatalf("%s content-type = %q", path, ct)
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("%s invalid json: %v", path, err)
		}
		if body["error"] != "not_found" || body["message"] == "" || body["timestamp"] == "" {
			t.Fatalf("%s error body = %+v", path, body)
		}
	}

	rec := serve(srv, http.MethodPost, "/api/v1/status")
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != http.MethodGet {
		t.Fatalf("POST status = %d allow=%q", rec.Code, rec.Header().Get("Allow"))
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["error"] != "method_not_allowed" {
		t.Fatalf("method error = %+v", body)
	}

	// No provider configured -> consistent JSON 503.
	srvNil := statusTestServer(t, false)
	rec = serve(srvNil, http.MethodGet, "/api/v1/status")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("nil provider status = %d", rec.Code)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["error"] != "status_unavailable" || body["message"] == "" || body["timestamp"] == "" {
		t.Fatalf("unavailable error body = %+v", body)
	}
}

func TestExistingHealthEndpointsCompatibleWithStatusServer(t *testing.T) {
	srv := statusTestServer(t, true)
	cur := int64(123)
	_ = cur

	rec := serve(srv, http.MethodGet, "/healthz")
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz status = %d", rec.Code)
	}
	var h map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &h); err != nil {
		t.Fatal(err)
	}
	if h["status"] != "ok" || h["watermark_cursor"] != float64(123) {
		t.Fatalf("healthz body = %+v", h)
	}
	if _, ok := h["uptime_sec"]; !ok {
		t.Fatalf("healthz missing uptime_sec: %+v", h)
	}

	rec = serve(srv, http.MethodGet, "/health")
	if rec.Code != http.StatusOK {
		t.Fatalf("health status = %d", rec.Code)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &h); err != nil {
		t.Fatal(err)
	}
	if h["status"] != "ok" || h["watermark_cursor"] != float64(123) {
		t.Fatalf("health body = %+v", h)
	}

	rec = serve(srv, http.MethodGet, "/readyz")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz before ready = %d", rec.Code)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &h); err != nil {
		t.Fatal(err)
	}
	if h["status"] != "starting" {
		t.Fatalf("readyz starting body = %+v", h)
	}
	srv.SetReady(true)
	rec = serve(srv, http.MethodGet, "/readyz")
	if rec.Code != http.StatusOK {
		t.Fatalf("readyz after ready = %d", rec.Code)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &h); err != nil {
		t.Fatal(err)
	}
	if h["status"] != "ready" {
		t.Fatalf("readyz ready body = %+v", h)
	}

	// Readiness is independent from ingestion lifecycle state.
	if st := srv.statusSnapshot(); st.Runtime.State == dashboard.StateRunning {
		t.Fatalf("lifecycle should not be inferred from HTTP readiness: %+v", st.Runtime)
	}
}
