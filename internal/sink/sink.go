// Package sink provides deterministic delivery targets.
// Batch 2: Blackhole (benchmark/parity) + in-memory recording for tests.
// Kafka / Parquet-S3 / Databricks land in batch 3 behind the same interface.
package sink

import (
	"context"
	"sync"
)

// Future is an already-resolved delivery handle.
type future struct{ err error }

func (f future) Wait(_ context.Context) error { return f.err }

// Interface mirrors engine.Sink.
type Interface interface {
	Name() string
	Start(ctx context.Context) error
	Send(ctx context.Context, topic string, rows []map[string]any) (Waiter, error)
	SendCheckpoint(ctx context.Context, topic string, row map[string]any) (Waiter, error)
	Close() error
}

type Waiter interface {
	Wait(ctx context.Context) error
}

// Blackhole mirrors sinks/blackhole.py: counts only, never fails.
type Blackhole struct {
	mu         sync.Mutex
	Messages   int
	Batches    int
	TopicCount map[string]int
}

func NewBlackhole() *Blackhole { return &Blackhole{TopicCount: map[string]int{}} }

func (b *Blackhole) Name() string { return "blackhole" }

func (b *Blackhole) Start(_ context.Context) error { return nil }

func (b *Blackhole) Send(_ context.Context, topic string, rows []map[string]any) (Waiter, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.Batches++
	b.Messages += len(rows)
	b.TopicCount[topic] += len(rows)
	return future{}, nil
}

func (b *Blackhole) SendCheckpoint(_ context.Context, topic string, row map[string]any) (Waiter, error) {
	return b.Send(context.Background(), topic, []map[string]any{row})
}

func (b *Blackhole) Close() error { return nil }
