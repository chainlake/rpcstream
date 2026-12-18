// Package runner is the Go port of ingestion/engine.py run_stream/_run_one/_finalize.
//
// Determinism contract:
//   - one cursor = one unit of work; workers never share mutable cursor state
//   - contiguous commit via watermark.Manager; out-of-order completions held
//   - sink backpressure at cursor boundary (sinkInflight semaphore)
//   - EOS mode (batch 3) will force concurrency=1; batch 2 runs non-EOS
package runner

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/chainlake/rpcstream/internal/chain/evm"
	"github.com/chainlake/rpcstream/internal/engine"
	"github.com/chainlake/rpcstream/internal/logger"
	"github.com/chainlake/rpcstream/internal/planner"
	"github.com/chainlake/rpcstream/internal/rpc"
	"github.com/chainlake/rpcstream/internal/sink"
	"github.com/chainlake/rpcstream/internal/watermark"
)

// FetchFunc fetches+parses one cursor (wired to evm.FetchBlock in prod,
// faked in tests).
type FetchFunc func(ctx context.Context, cursor int64) (engine.RowBundle, rpc.PhaseStat, error)

// Config mirrors EngineRuntime tunables.
type Config struct {
	Concurrency         int
	MaxInflight         int
	SinkTimeout         time.Duration
	SinkCooldown        time.Duration
	SinkInflightCursors int
}

// Stats aggregates run totals (mirror benchmark dashboard inputs).
type Stats struct {
	Processed int64
	Failed    int64
	Rows      int64
	Took      time.Duration
}

// Runner executes cursors from a planner.CursorSource through fetch->sink.
type Runner struct {
	cfg    Config
	sched  *rpc.Scheduler
	fetch  FetchFunc
	sink   sink.Interface
	topics map[string]string
	wm     *watermark.Manager
	log    *logger.Logger
	dlq    *DLQConfig
	// EOS transaction path (nil = disabled).
	tx                Transactor
	txCheckpointTopic string
	txStateTopic      string
	// tracer is nil when tracing is disabled (zero overhead, same code path).
	tracer trace.Tracer
	// OnAdvance fires after the watermark advances past cursor (used by the
	// file-checkpoint writer; Kafka mode persists via watermark topics).
	OnAdvance func(cursor int64)
	// runtimeStats is the thread-safe live statistics store read by the
	// read-only status API.
	runtimeStats *RuntimeStats
}

// New wires the runner. topics maps entity->kafka topic (or blackhole topic).
func New(cfg Config, sched *rpc.Scheduler, fetch FetchFunc, s sink.Interface, topics map[string]string, wm *watermark.Manager, log *logger.Logger) *Runner {
	if cfg.MaxInflight < 1 {
		cfg.MaxInflight = 1
	}
	if cfg.SinkInflightCursors < 1 {
		cfg.SinkInflightCursors = 1
	}
	if cfg.SinkTimeout <= 0 {
		cfg.SinkTimeout = 300 * time.Second
	}
	if cfg.SinkCooldown <= 0 {
		cfg.SinkCooldown = 15 * time.Second
	}
	return &Runner{
		cfg: cfg, sched: sched, fetch: fetch, sink: s, topics: topics, wm: wm, log: log,
		runtimeStats: newRuntimeStats(),
	}
}

// WithTracer enables per-cursor spans (nil = disabled, mirrors sampleRate=0).
func (r *Runner) WithTracer(t trace.Tracer) *Runner {
	r.tracer = t
	return r
}

// WithDLQ attaches best-effort DLQ delivery (mirror engine _send_dlq).
func (r *Runner) WithDLQ(d *DLQConfig) *Runner {
	r.dlq = d
	return r
}

// Close shuts down the sink (owned by the run layer, after final flush).
func (r *Runner) Close() error { return r.sink.Close() }

// Sink returns the configured sink (read-only wiring accessor for status
// aggregation; callers must not mutate it).
func (r *Runner) Sink() sink.Interface { return r.sink }

// StatsSnapshot returns the live runtime statistics without waiting for the
// runner to exit.
func (r *Runner) StatsSnapshot() RuntimeStatsSnapshot {
	if r == nil || r.runtimeStats == nil {
		return RuntimeStatsSnapshot{}
	}
	return r.runtimeStats.Snapshot()
}

// FetchEVM adapts evm.FetchBlock to FetchFunc with a fixed entity set.
func FetchEVM(s *rpc.Scheduler, entities []string) FetchFunc {
	return func(ctx context.Context, cursor int64) (engine.RowBundle, rpc.PhaseStat, error) {
		return evm.FetchBlock(ctx, s, cursor, entities)
	}
}

// RunBackfill drains a bounded source with a worker pool (mirror run_stream).
func (r *Runner) RunBackfill(ctx context.Context, src planner.CursorSource) Stats {
	if err := r.sink.Start(ctx); err != nil && r.log != nil {
		r.log.Warn("sink.start_failed", "error", err.Error())
	}
	// NOTE: Close is owned by the caller (run.go): final FlushCheckpoint
	// must run before the client shuts down.
	start := time.Now()
	if r.runtimeStats != nil {
		r.runtimeStats.Start(start)
	}
	workers := r.cfg.Concurrency
	if r.tx != nil {
		workers = 1
	} else if workers <= 0 {
		workers = r.cfg.MaxInflight
		if workers < 1 {
			workers = 4
		}
	}
	type job struct{ cursor int64 }
	jobs := make(chan job, workers*2)

	var wg sync.WaitGroup
	var mu sync.Mutex
	stats := Stats{}
	sinkGate := make(chan struct{}, r.cfg.SinkInflightCursors)

	worker := func() {
		defer wg.Done()
		for j := range jobs {
			out := r.processOne(ctx, j.cursor, sinkGate)
			now := time.Now()
			mu.Lock()
			if out.Success {
				stats.Processed++
			} else {
				stats.Failed++
			}
			stats.Rows += int64(out.MessageCount)
			mu.Unlock()
			if r.runtimeStats != nil {
				r.runtimeStats.RecordCursor(out.Success, j.cursor, out.MessageCount, now)
			}
		}
	}
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go worker()
	}
dispatch:
	for {
		c, ok, err := src.NextCursor(ctx)
		if err != nil || !ok {
			break
		}
		select {
		case jobs <- job{cursor: c}:
		case <-ctx.Done():
			break dispatch
		}
	}
	close(jobs)
	wg.Wait()
	stats.Took = time.Since(start)
	return stats
}

func (r *Runner) processOne(ctx context.Context, cursor int64, gate chan struct{}) engine.Outcome {
	t0 := time.Now()
	out := engine.Outcome{Cursor: cursor}
	if r.tracer != nil {
		var span trace.Span
		ctx, span = r.tracer.Start(ctx, "engine.processOne",
			trace.WithAttributes(attribute.Int64("cursor", cursor)))
		defer func() {
			if out.Error != "" {
				span.RecordError(fmtError(out.Error))
				span.SetStatus(codes.Error, out.Error)
			}
			span.End()
		}()
	}
	// Backpressure at cursor boundary (mirror sink_gate semaphore).
	select {
	case gate <- struct{}{}:
		defer func() { <-gate }()
	case <-ctx.Done():
		out.Error = ctx.Err().Error()
		return out
	}
	fetchT := time.Now()
	bundle, stat, err := r.fetch(ctx, cursor)
	out.Timings.FetchMs = float64(time.Since(fetchT).Microseconds()) / 1000.0
	out.Timings.RPCMs = stat.RPCMs
	out.Timings.RPCQueueMs = stat.RPCQueueMs
	out.Timings.RPCRequests = stat.RPCRequests
	if err != nil {
		if r.wm != nil {
			r.wm.MarkFailed(cursor)
		}
		if r.log != nil {
			r.log.Warn("engine.cursor_failed", "cursor", cursor, "error", err.Error())
		}
		r.emitDLQ(ctx, "unknown", cursor, "rpc", "RpcError", err.Error(), nil, nil)
		out.Error = err.Error()
		return out
	}
	bundle = finalizeRows(bundle)
	// Sink fan-out per entity (non-EOS path; EOS uses SendTransaction below).
	enqT := time.Now()
	if r.tx != nil {
		if r.wm == nil {
			out.Error = "eos mode requires watermark manager"
			return out
		}
		commit, txErr := r.eosCommit(ctx, cursor, bundle)
		if txErr != nil {
			r.wm.MarkFailed(cursor)
			if r.log != nil {
				r.log.Warn("engine.eos_commit_failed", "cursor", cursor, "error", txErr.Error())
			}
			r.emitDLQ(ctx, "transaction", cursor, "sink", "SinkError", txErr.Error(), nil, nil)
			out.Error = txErr.Error()
			return out
		}
		out.Timings.SinkEnqueueMs = float64(time.Since(enqT).Microseconds()) / 1000.0
		out.MessageCount = commit.rows
		out.Success = true
		r.wm.MarkCompleted(cursor)
		if adv := r.wm.Cursor(); adv != nil && *adv == commit.watermark && r.OnAdvance != nil {
			r.OnAdvance(*adv)
		}
		if r.log != nil {
			r.log.Info("engine.processed", "cursor", cursor, "rows", commit.rows, "eos", true)
		}
		return out
	}
	count := 0
	for entity, rows := range bundle {
		topic, ok := r.topics[entity]
		if !ok || len(rows) == 0 {
			continue
		}
		count += len(rows)
		rowsAny := make([]map[string]any, 0, len(rows))
		for _, row := range rows {
			if row == nil {
				continue
			}
			rowsAny = append(rowsAny, map[string]any(row))
		}
		sctx, cancel := context.WithTimeout(ctx, r.cfg.SinkTimeout)
		w, serr := r.sink.Send(sctx, topic, rowsAny)
		if serr != nil {
			cancel()
			if r.wm != nil {
				r.wm.MarkFailed(cursor)
			}
			if r.log != nil {
				r.log.Warn("engine.sink_send_failed", "cursor", cursor, "entity", entity, "topic", topic, "error", serr.Error())
			}
			out.Error = serr.Error()
			return out
		}
		if w != nil {
			// NOTE: sctx must stay alive until Wait resolves — franz-go
			// aborts the in-flight produce if the Produce ctx is canceled.
			werr := w.Wait(sctx)
			cancel()
			if werr != nil {
				if r.wm != nil {
					r.wm.MarkFailed(cursor)
				}
				if r.log != nil {
					r.log.Warn("engine.sink_delivery_failed", "cursor", cursor, "entity", entity, "topic", topic, "error", werr.Error())
				}
				out.Error = werr.Error()
				return out
			}
		} else {
			cancel()
		}
	}
	out.Timings.SinkEnqueueMs = float64(time.Since(enqT).Microseconds()) / 1000.0
	out.MessageCount = count
	out.Success = true
	if r.wm != nil {
		if r.wm.MarkEmitted(cursor) != nil {
			// contiguous advance already handled inside manager
		}
		if adv := r.wm.MarkCompleted(cursor); adv != nil && r.OnAdvance != nil {
			r.OnAdvance(*adv)
		}
	}
	if r.log != nil {
		r.log.Info("engine.processed", "cursor", cursor, "rows", count,
			"fetch_ms", round1(out.Timings.FetchMs), "total_ms", round1(float64(time.Since(t0).Microseconds())/1000.0))
		// Detailed per-entity breakdown at debug level (mirrors Python per-entity engine.processed)
		if r.log != nil && len(bundle) > 0 {
			// Build entity -> count map for debug
			entities := make(map[string]int)
			for e, rows := range bundle {
				entities[e] = len(rows)
			}
			r.log.Debug("engine.processed_detail", "cursor", cursor, "entities", entities,
				"fetch_ms", round1(out.Timings.FetchMs), "rpc_ms", round1(out.Timings.RPCMs), "rpc_queue_ms", round1(out.Timings.RPCQueueMs))
		}
	}
	return out
}

func fmtError(s string) error { return errors.New(s) }

func round1(v float64) float64 { return float64(int(v*10)) / 10 }

// FlushCheckpoint persists the current watermark through the sink.
// Storage sinks flush buffered objects first (durability boundary);
// Kafka produces the checkpoint row (+ tombstones via maintenance loop).
// Mirrors WatermarkManager.mark_completed_run / flush(force=True).
func (r *Runner) FlushCheckpoint(ctx context.Context, topic, status string) error {
	if r.wm == nil {
		return nil
	}
	cur := r.wm.Cursor()
	if cur == nil {
		return nil
	}
	if status == "" {
		status = "running"
	}
	row := r.wm.Identity().CheckpointRow(*cur, status)
	row["ingest_timestamp"] = time.Now().UnixMilli()
	if id, ok := row["id"].(string); !ok || id == "" {
		row["id"] = row["kafka_partition_key"]
	}
	fut, err := r.sink.SendCheckpoint(ctx, topic, row)
	if err != nil {
		return err
	}
	if fut != nil {
		return fut.Wait(ctx)
	}
	return nil
}
