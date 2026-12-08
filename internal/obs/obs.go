// Package obs wires OpenTelemetry tracing + metrics (mirror
// runtime/observability/* + telemetry: config).
//
// Gating mirrors Python: each signal is independently enabled and points at
// an OTLP/gRPC endpoint. When disabled, the global no-op providers are used
// so instrumented code paths stay identical in dev and prod.
package obs

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	metricsdk "go.opentelemetry.io/otel/sdk/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// Config mirrors telemetry.tracing/metrics (logs reuse the JSON logger).
type Config struct {
	TracingEnabled  bool
	TracingEndpoint string
	SampleRate      float64
	MetricsEnabled  bool
	MetricsEndpoint string
	ServiceName     string
}

// Handles holds the configured providers (zero value = no-op).
type Handles struct {
	tracerProvider *sdktrace.TracerProvider
	meterProvider  *metricsdk.MeterProvider
}

// Setup installs global providers per cfg. Shutdown flushes them.
func Setup(ctx context.Context, cfg Config) (*Handles, func(context.Context) error, error) {
	h := &Handles{}
	shutdowns := []func(context.Context) error{}
	res, err := resource.New(ctx,
		resource.WithAttributes(semconv.ServiceName(cfg.ServiceName)),
	)
	if err != nil {
		res = resource.Default()
	}
	if cfg.TracingEnabled && cfg.TracingEndpoint != "" {
		exp, err := otlptracegrpc.New(ctx,
			otlptracegrpc.WithEndpoint(cfg.TracingEndpoint),
			otlptracegrpc.WithInsecure(),
		)
		if err != nil {
			return nil, nil, err
		}
		ratio := cfg.SampleRate
		if ratio <= 0 || ratio > 1 {
			ratio = 0.1
		}
		tp := sdktrace.NewTracerProvider(
			sdktrace.WithBatcher(exp),
			sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))),
			sdktrace.WithResource(res),
		)
		otel.SetTracerProvider(tp)
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
			propagation.TraceContext{}, propagation.Baggage{},
		))
		h.tracerProvider = tp
		shutdowns = append(shutdowns, tp.Shutdown)
	}
	if cfg.MetricsEnabled && cfg.MetricsEndpoint != "" {
		exp, err := otlpmetricgrpc.New(ctx,
			otlpmetricgrpc.WithEndpoint(cfg.MetricsEndpoint),
			otlpmetricgrpc.WithInsecure(),
		)
		if err != nil {
			return nil, nil, err
		}
		mp := sdkmetric.NewMeterProvider(
			sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exp, sdkmetric.WithInterval(5*time.Second))),
			sdkmetric.WithResource(res),
		)
		otel.SetMeterProvider(mp)
		h.meterProvider = mp
		shutdowns = append(shutdowns, mp.Shutdown)
	}
	shutdown := func(ctx context.Context) error {
		var first error
		for _, fn := range shutdowns {
			if err := fn(ctx); err != nil && first == nil {
				first = err
			}
		}
		return first
	}
	return h, shutdown, nil
}

// Tracer returns a tracer (no-op when tracing disabled).
func (h *Handles) Tracer(name string) trace.Tracer {
	return otel.Tracer(name)
}
