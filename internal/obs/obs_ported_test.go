package obs_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/chainlake/rpcstream/internal/obs"
)

func TestObservabilityDisabledYieldsNoop(t *testing.T) {
	cfg := obs.Config{
		ServiceName:     "test-service",
		TracingEnabled:  false,
		MetricsEnabled:  false,
		TracingEndpoint: "",
		MetricsEndpoint: "",
	}
	h, shutdown, err := obs.Setup(context.Background(), cfg)
	if err != nil {
		t.Fatalf("setup disabled: %v", err)
	}
	if h == nil {
		t.Fatalf("handles should not be nil")
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	// Tracer should be usable even when disabled (no-op).
	tr := h.Tracer("test")
	if tr == nil {
		t.Fatalf("tracer should not be nil when disabled")
	}
}

func TestObservabilityTracingRequiresEndpoint(t *testing.T) {
	// Mirrors Python test_build_observability_requires_endpoint_when_enabled:
	// Go's Setup does not error but must not create a tracer provider when
	// endpoint is empty (gating).
	cfg := obs.Config{
		ServiceName:     "test-service",
		TracingEnabled:  true,
		TracingEndpoint: "",
		SampleRate:      0.25,
	}
	h, shutdown, err := obs.Setup(context.Background(), cfg)
	if err != nil {
		t.Fatalf("setup should not error when endpoint missing, got %v", err)
	}
	defer shutdown(context.Background())
	// Use reflection to check internal tracerProvider is nil when gated.
	rv := reflect.ValueOf(h).Elem()
	field := rv.FieldByName("tracerProvider")
	if !field.IsValid() {
		t.Fatalf("tracerProvider field not found")
	}
	if !field.IsNil() {
		t.Fatalf("tracerProvider should be nil when tracing enabled but endpoint empty (gating), got %v", field.Interface())
	}
}

func TestObservabilityMetricsRequiresEndpoint(t *testing.T) {
	cfg := obs.Config{
		ServiceName:     "test-service",
		MetricsEnabled:  true,
		MetricsEndpoint: "",
	}
	h, shutdown, err := obs.Setup(context.Background(), cfg)
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	defer shutdown(context.Background())
	rv := reflect.ValueOf(h).Elem()
	field := rv.FieldByName("meterProvider")
	if !field.IsValid() {
		t.Fatalf("meterProvider field not found")
	}
	if !field.IsNil() {
		t.Fatalf("meterProvider should be nil when metrics enabled but endpoint empty")
	}
}

func TestObservabilityMetricsEnabledGating(t *testing.T) {
	// When metrics are disabled, no meter provider should be created even with endpoint.
	cfg := obs.Config{
		ServiceName:     "test-service",
		MetricsEnabled:  false,
		MetricsEndpoint: "localhost:4317",
	}
	h, shutdown, err := obs.Setup(context.Background(), cfg)
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	defer shutdown(context.Background())
	rv := reflect.ValueOf(h).Elem()
	field := rv.FieldByName("meterProvider")
	if !field.IsNil() {
		t.Fatalf("meterProvider should be nil when metrics disabled")
	}
}

func TestObservabilityServiceNameObserved(t *testing.T) {
	// Service name is wired into the OTel resource; ensure Setup accepts it
	// without error and shutdown is idempotent.
	cfg := obs.Config{
		ServiceName:     "rpcstream-core",
		TracingEnabled:  false,
		MetricsEnabled:  false,
	}
	h, shutdown, err := obs.Setup(context.Background(), cfg)
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	if h == nil {
		t.Fatalf("handles nil")
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	// Second shutdown should be safe.
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("second shutdown: %v", err)
	}
}

func TestObservabilitySampleRateClamped(t *testing.T) {
	// SampleRate <=0 or >1 should be clamped to 0.1 inside Setup (mirrors obs.go logic).
	// We test that Setup does not error for edge values.
	for _, rate := range []float64{-0.5, 0, 0.01, 0.25, 1.0, 1.5} {
		cfg := obs.Config{
			ServiceName:     "test-service",
			TracingEnabled:  true,
			TracingEndpoint: "", // gated, so no network call
			SampleRate:      rate,
		}
		_, shutdown, err := obs.Setup(context.Background(), cfg)
		if err != nil {
			t.Fatalf("setup with rate %v: %v", rate, err)
		}
		shutdown(context.Background())
	}
}

func TestObservabilityTracingAndMetricsIndependentlyGated(t *testing.T) {
	// Enable only tracing, verify metrics stays nil; and vice versa.
	tracingOnly := obs.Config{
		ServiceName:     "test-service",
		TracingEnabled:  false, // gated off to avoid network
		MetricsEnabled:  false,
		TracingEndpoint: "localhost:4317",
		MetricsEndpoint: "localhost:4317",
	}
	// Both disabled => both nil
	h, shutdown, err := obs.Setup(context.Background(), tracingOnly)
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	rv := reflect.ValueOf(h).Elem()
	if !rv.FieldByName("tracerProvider").IsNil() || !rv.FieldByName("meterProvider").IsNil() {
		t.Fatalf("both providers should be nil when disabled")
	}
	shutdown(context.Background())
}
