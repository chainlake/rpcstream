// Package engine defines the deterministic streaming core interfaces.
// Batch 1 ships the contracts + phase timing + backpressure skeleton;
// batch 2 wires RPC/scheduler/sink implementations.
//
// The pipeline order is fixed (mirrors IngestionEngine._run_one):
// fetch -> process -> decode -> enrich -> sink.send -> finalize_checkpoint.
package engine

import (
	"context"
	"time"
)

// PhaseTimings mirrors engine _run_one phase_timings dict.
type PhaseTimings struct {
	FetchMs        float64
	RPCQueueMs     float64
	RPCMs          float64
	RPCRequests    int
	ProcessMs      float64
	DecodeMs       float64
	EnrichMs       float64
	SinkEnqueueMs  float64
	SinkDeliveryMs float64
}

// Total returns end-to-end processing ms for one cursor.
func (p PhaseTimings) Total() float64 {
	return p.FetchMs + p.ProcessMs + p.DecodeMs + p.EnrichMs + p.SinkEnqueueMs + p.SinkDeliveryMs
}

// RowBundle is entity -> rows for one cursor (opaque to the engine).
type RowBundle map[string][]map[string]any

// Fetcher fetches raw RPC data for one cursor.
type Fetcher interface {
	Fetch(ctx context.Context, cursor int64) (map[string]any, error)
}

// Processor converts raw RPC payloads into row bundles.
type Processor interface {
	Name() string
	Process(cursor int64, raw any) (RowBundle, error)
}

// Enricher adds block context / IDs / timestamps (must be pure & deterministic).
type Enricher interface {
	Enrich(bundle RowBundle) RowBundle
}

// DeliveryFuture resolves when a sink acknowledges a cursor batch.
type DeliveryFuture interface {
	Wait(ctx context.Context) error
}

// Sink accepts finalized row bundles (or checkpoint rows) for delivery.
type Sink interface {
	Name() string
	Start(ctx context.Context) error
	Send(ctx context.Context, topic string, rows []map[string]any) (DeliveryFuture, error)
	SendCheckpoint(ctx context.Context, topic string, row map[string]any) (DeliveryFuture, error)
	Close() error
}

// CursorSource yields cursors; ok=false ends a bounded (backfill) run.
type CursorSource interface {
	NextCursor(ctx context.Context) (cursor int64, ok bool, err error)
}

// Config mirrors EngineRuntime tunables.
type Config struct {
	Concurrency         int // 0 = adaptive, 1 = serial (EOS), N = fixed
	MaxInflight         int
	SinkFailureTimeout  time.Duration
	SinkCooldown        time.Duration
	SinkInflightCursors int
}

// DefaultConfig mirrors pipeline.yaml engine defaults.
func DefaultConfig() Config {
	return Config{
		MaxInflight:         20,
		SinkFailureTimeout:  300 * time.Second,
		SinkCooldown:        15 * time.Second,
		SinkInflightCursors: 10,
	}
}

// Outcome is the per-cursor result recorded for checkpoint/DLQ/metrics.
type Outcome struct {
	Cursor       int64
	Success      bool
	Timings      PhaseTimings
	MessageCount int
	Error        string
}
