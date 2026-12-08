package main

import (
	"context"
	"time"

	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/obs"
)

// setupObs builds OTel providers from pipeline.yaml telemetry (mirror
// runtime/observability/provider.py). Disabled signals stay no-op.
func setupObs(ctx context.Context, cfg *config.PipelineConfig, log logIface) (*obs.Handles, func()) {
	ocfg := obs.Config{
		TracingEnabled:  cfg.Telemetry.Tracing.Enabled,
		TracingEndpoint: cfg.Telemetry.Tracing.Endpoint,
		SampleRate:      cfg.Telemetry.Tracing.Sample,
		MetricsEnabled:  cfg.Telemetry.Metrics.Enabled,
		MetricsEndpoint: cfg.Telemetry.Metrics.Endpoint,
		ServiceName:     "rpcstream",
	}
	h, shutdown, err := obs.Setup(ctx, ocfg)
	if err != nil {
		log.Warn("obs.setup_failed", "error", err.Error())
		return &obs.Handles{}, func() {}
	}
	return h, func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdown(sctx)
	}
}
