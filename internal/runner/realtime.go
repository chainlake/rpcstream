package runner

import (
	"context"
	"time"

	"github.com/chainlake/rpcstream/internal/chain/evm"
	"github.com/chainlake/rpcstream/internal/dlq"
	"github.com/chainlake/rpcstream/internal/planner"
)

// DLQConfig wires failure records to a DLQ topic (best-effort, never blocks).
type DLQConfig struct {
	Topic    string
	Chain    string
	Network  string
	Pipeline string
	MaxRetry int
}

// RunRealtime follows the chainhead via src until ctx cancels (mirror
// realtime run_stream). Each cursor goes through the same processOne path as
// backfill, so ordering/dedup guarantees are identical.
func (r *Runner) RunRealtime(ctx context.Context, src planner.CursorSource) Stats {
	if err := r.sink.Start(ctx); err != nil && r.log != nil {
		r.log.Warn("sink.start_failed", "error", err.Error())
	}
	// NOTE: Close is owned by the caller (run.go): final FlushCheckpoint
	// must run before the client shuts down.
	start := time.Now()
	if r.runtimeStats != nil {
		r.runtimeStats.Start(start)
	}
	stats := Stats{}
	gate := make(chan struct{}, r.cfg.SinkInflightCursors)
	for {
		select {
		case <-ctx.Done():
			stats.Took = time.Since(start)
			return stats
		default:
		}
		c, ok, err := src.NextCursor(ctx)
		if err != nil {
			if ctx.Err() != nil {
				stats.Took = time.Since(start)
				return stats
			}
			if r.log != nil {
				r.log.Warn("realtime.cursor_error", "error", err.Error())
			}
			select {
			case <-ctx.Done():
				stats.Took = time.Since(start)
				return stats
			case <-time.After(200 * time.Millisecond):
				continue
			}
		}
		if !ok {
			stats.Took = time.Since(start)
			return stats
		}
		out := r.processOne(ctx, c, gate)
		now := time.Now()
		if out.Success {
			stats.Processed++
		} else {
			stats.Failed++
		}
		stats.Rows += int64(out.MessageCount)
		if r.runtimeStats != nil {
			r.runtimeStats.RecordCursor(out.Success, c, out.MessageCount, now)
		}
	}
}

// emitDLQ builds a unified DLQ record and sinks it best-effort (mirror _send_dlq).
func (r *Runner) emitDLQ(ctx context.Context, entity string, cursor int64, stage, errType, errMsg string, payload any, fctx map[string]any) {
	if r.dlq == nil || r.dlq.Topic == "" {
		return
	}
	rec := dlq.Build(dlq.Params{
		Chain: r.dlq.Chain, Network: r.dlq.Network, Pipeline: r.dlq.Pipeline,
		Entity: entity, Cursor: &cursor, Stage: stage,
		ErrorType: errType, ErrorMessage: errMsg,
		Payload: payload, Context: fctx,
		MaxRetry: r.dlq.MaxRetry, Status: dlq.Pending,
	})
	sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows := []map[string]any{map[string]any(rec)}
	if _, err := r.sink.Send(sctx, r.dlq.Topic, rows); err != nil && r.log != nil {
		r.log.Warn("dlq.send_failed", "cursor", cursor, "error", err.Error())
	}
}

// finalizeRows assigns deterministic id + ingest_timestamp before delivery
// (mirror KafkaWriter id_calculator/time_calculator path).
func finalizeRows(bundle map[string][]map[string]any) map[string][]map[string]any {
	now := evm.NowMs()
	for _, rows := range bundle {
		for _, row := range rows {
			evm.FinalizeRow(row, now)
		}
	}
	return bundle
}
