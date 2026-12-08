package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/chainlake/rpcstream/internal/checkpoint"
	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/kafka"
	"github.com/chainlake/rpcstream/internal/planner"
	"github.com/chainlake/rpcstream/internal/rpc"
	"github.com/chainlake/rpcstream/internal/runner"
	"github.com/chainlake/rpcstream/internal/sink"
	"github.com/chainlake/rpcstream/internal/tracker"
	"github.com/chainlake/rpcstream/internal/watermark"
)

type logIface interface {
	Info(string, ...any)
	Warn(string, ...any)
}

func schedulerFromRT(rt *config.RuntimeConfig, cfg *config.PipelineConfig) *rpc.Scheduler {
	scfg := rpc.DefaultSchedulerConfig()
	scfg.MinInflight = rt.Scheduler.MinInflight
	scfg.MaxInflight = rt.Scheduler.MaxInflight
	scfg.InitialInflight = rt.Scheduler.InitialInflight
	scfg.LatencyTargetMs = float64(rt.Scheduler.LatencyTargetMs)
	inflight := cfg.Erpc.Inflight
	scfg.TargetMultiplier = inflight.TargetMultiplier
	if scfg.TargetMultiplier == 0 {
		scfg.TargetMultiplier = 3.0
	}
	scfg.QueueWaitTargetMs = float64(inflight.QueueWaitTargetMs)
	scfg.AdjustCooldownWindow = inflight.AdjustCooldownWindows
	scfg.BreakerEnabled = inflight.CircuitBreakerEnabled
	scfg.TripConsecutive = inflight.TripConsecutiveFail
	if scfg.TripConsecutive == 0 {
		scfg.TripConsecutive = 5
	}
	scfg.TripFailureRate = inflight.TripFailureRate
	scfg.BackoffBaseSec = inflight.BackoffBaseSec
	scfg.BackoffMaxSec = inflight.BackoffMaxSec
	scfg.ProbeBudget = inflight.ProbeBudget
	client := rpc.NewClient(rt.Client.BaseURL, rt.Client.TimeoutSec, rt.Client.MaxRetries)
	return rpc.NewScheduler(client, scfg)
}

// wireRunner builds scheduler + watermark (+file-checkpoint resume) + runner.
// Returns runner, cursor source thunk, file store (nil for kafka mode) and resume cursor.
func wireRunner(ctx context.Context, rt *config.RuntimeConfig, cfg *config.PipelineConfig, log logIface, sched *rpc.Scheduler) (*runner.Runner, *watermark.Manager, *checkpoint.FileStore, *int64, error) {
	id := watermark.Identity{
		Pipeline: rt.PipelineName, ChainUID: rt.ChainUID, ChainType: rt.ChainType,
		Network: rt.Network, Mode: rt.PipelineMode, PrimaryUnit: "block", Entities: rt.Entities,
	}
	cid := checkpoint.Identity{
		Pipeline: id.Pipeline, ChainUID: id.ChainUID, ChainType: id.ChainType,
		Network: id.Network, Mode: id.Mode, PrimaryUnit: id.PrimaryUnit, Entities: id.Entities,
	}
	var store *checkpoint.FileStore
	var resume *int64
	if rt.SinkType == "parquet_s3" || rt.SinkType == "databricks" {
		path := "./data/checkpoint.json"
		if rt.SinkType == "parquet_s3" && rt.S3 != nil && rt.S3.CheckpointPath != "" {
			path = rt.S3.CheckpointPath
		}
		if rt.SinkType == "databricks" && rt.Databricks != nil && rt.Databricks.CheckpointPath != "" {
			path = rt.Databricks.CheckpointPath
		}
		// Secrets never come from the file for paths either: allow env override.
		if env := os.Getenv("CHECKPOINT_PATH"); env != "" {
			path = env
		}
		store = checkpoint.NewFileStore(path)
		rec, err := store.Load(cid)
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("load checkpoint: %w", err)
		}
		if rec != nil {
			c := rec.Cursor
			resume = &c
			log.Info("checkpoint.loaded", "path", path, "cursor", c, "status", rec.Status)
		}
		_ = cfg
	}
	wm := watermark.NewManager(id, resume, rt.Checkpoint.MaxGapAgeSec, rt.Checkpoint.MaxGapCount,
		rt.Checkpoint.MaxPendingCompleted, rt.Checkpoint.StatePersistWindow)
	var snk sink.Interface = sink.NewBlackhole()
	if rt.SinkType == "kafka" {
		adapter, err := kafka.Build(ctx, rt, cfg)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		snk = adapter
	} else if rt.SinkType != "blackhole" {
		log.Warn("sink.storage_deferred",
			"configured", rt.SinkType,
			"note", "parquet_s3/databricks sinks land in batch-5; running on blackhole, file checkpoint still persists")
	}
	topics := map[string]string{}
	for e, t := range rt.Topics.Main {
		topics[e] = t
	}
	r := runner.New(runner.Config{
		Concurrency: rt.Engine.Concurrency, MaxInflight: rt.Engine.MaxInflight,
		SinkTimeout: 300 * time.Second, SinkCooldown: 15 * time.Second,
		SinkInflightCursors: rt.Engine.SinkInflightCursors,
	}, sched, runner.FetchEVM(sched, rt.Internal), snk, topics, wm, nilLogger(log))
	if tx, ok := snk.(runner.Transactor); ok && rt.Kafka.EOSEnabled {
		if rt.Engine.Concurrency != 1 {
			log.Warn("eos.force_serial", "concurrency", rt.Engine.Concurrency, "note", "EOS requires concurrency=1; overriding")
			r = runner.New(runner.Config{
				Concurrency: 1, MaxInflight: 1,
				SinkTimeout: 300 * time.Second, SinkCooldown: 15 * time.Second,
				SinkInflightCursors: 1,
			}, sched, runner.FetchEVM(sched, rt.Internal), snk, topics, wm, nilLogger(log))
		}
		r.WithTransactor(tx, rt.Topics.Checkpoint, rt.Topics.WatermarkState)
	}
	r.WithDLQ(&runner.DLQConfig{
		Topic: rt.Topics.DLQ, Chain: rt.ChainName, Network: rt.Network,
		Pipeline: rt.PipelineName, MaxRetry: 0,
	})
	if store != nil {
		cidCopy := cid
		r.OnAdvance = func(cursor int64) {
			_ = store.Save(&checkpoint.Record{
				Cursor: cursor, Status: "running",
				UpdatedAtMs: nowMs(), Identity: cidCopy,
			})
		}
	}
	return r, wm, store, resume, nil
}

func runCmd() *cobra.Command {
	var sinkName string
	cmd := &cobra.Command{
		Use:   "run",
		Short: "Run realtime ingestion (tracker + engine + sink)",
		RunE: func(_ *cobra.Command, _ []string) error {
			cfg, rt, log, err := loadCfg()
			_ = cfg
			if err != nil {
				return err
			}
			if sinkName != "" {
				rt.SinkType = sinkName
			}
			return runRealtime(rt, log)
		},
	}
	cmd.Flags().StringVar(&sinkName, "sink", "", "override sink (blackhole|kafka|parquet_s3)")
	return cmd
}

func runRealtime(rt *config.RuntimeConfig, log logIface) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	cfg := mustCfg()
	sched := schedulerFromRT(rt, cfg)
	r, wm, _, resume, err := wireRunner(ctx, rt, cfg, log, sched)
	if err != nil {
		return err
	}
	if rt.PipelineMode == "backfill" {
		return runBackfillRange(ctx, rt, sched, r, wm, log)
	}
	tr := tracker.New(sched, time.Duration(rt.Tracker.PollInterval*float64(time.Second)))
	tctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go tr.Run(tctx)
	src := planner.NewRealtime(tr, rt.StartCursor, resume)
	log.Info("realtime.start",
		"pipeline", rt.PipelineName, "chain", rt.NetworkLabel,
		"start", fmt.Sprintf("%v", rt.StartCursor), "resume", resumeVal(resume))
	stats := r.RunRealtime(ctx, src)
	cur := wm.Cursor()
	log.Info("realtime.stopped",
		"processed", stats.Processed, "failed", stats.Failed, "rows", stats.Rows,
		"watermark", resumeVal(cur))
	return nil
}

func mustCfg() *config.PipelineConfig {
	cfg, _, _, err := loadCfg()
	if err != nil {
		panic(err)
	}
	return cfg
}

func benchmarkCmd() *cobra.Command {
	var from, to int64
	var workers int
	cmd := &cobra.Command{
		Use:   "run-backfill",
		Short: "Bounded backfill to sink (e2e engine proof, mirrors benchmark --sink blackhole)",
		RunE: func(_ *cobra.Command, _ []string) error {
			_, rt, log, err := loadCfg()
			if err != nil {
				return err
			}
			if from > 0 && to >= from {
				rt.PipelineMode = "backfill"
				rt.StartCursor = from
				rt.EndCursor = &to
			}
			if rt.PipelineMode != "backfill" || rt.EndCursor == nil {
				return fmt.Errorf("run-backfill needs a bounded range: --from N --to M or pipeline.to set")
			}
			if workers > 0 {
				rt.Engine.Concurrency = workers
			}
			ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()
			cfg := mustCfg()
			sched := schedulerFromRT(rt, cfg)
			r, wm, _, _, err := wireRunner(ctx, rt, cfg, log, sched)
			if err != nil {
				return err
			}
			return runBackfillRange(ctx, rt, sched, r, wm, log)
		},
	}
	cmd.Flags().Int64Var(&from, "from", 0, "start cursor (overrides pipeline.from)")
	cmd.Flags().Int64Var(&to, "to", 0, "end cursor inclusive (overrides pipeline.to)")
	cmd.Flags().IntVar(&workers, "workers", 0, "override engine.concurrency")
	return cmd
}

func runBackfillRange(ctx context.Context, rt *config.RuntimeConfig, _ *rpc.Scheduler, r *runner.Runner, wm *watermark.Manager, log logIface) error {
	var start int64
	switch v := rt.StartCursor.(type) {
	case int64:
		start = v
	case int:
		start = int64(v)
	default:
		return fmt.Errorf("backfill needs integer start, got %v", rt.StartCursor)
	}
	// Resume: checkpoint cursor+1 wins over pipeline.from (mirror build_cursor_source).
	if cur := wm.Cursor(); cur != nil && *cur+1 > start {
		start = *cur + 1
	}
	src, err := planner.NewBackfill(start, *rt.EndCursor)
	if err != nil {
		return err
	}
	stats := r.RunBackfill(ctx, src)
	cur := wm.Cursor()
	var curVal int64 = -1
	if cur != nil {
		curVal = *cur
	}
	log.Info("backfill.done",
		"processed", stats.Processed, "failed", stats.Failed, "rows", stats.Rows,
		"took_ms", stats.Took.Milliseconds(), "watermark", curVal)
	if stats.Failed > 0 {
		return fmt.Errorf("backfill completed with %d failed cursors (watermark=%d)", stats.Failed, curVal)
	}
	if os.Getenv("RPCSTREAM_STRICT_WATERMARK") != "" && curVal != *rt.EndCursor {
		return fmt.Errorf("watermark %d != end %d", curVal, *rt.EndCursor)
	}
	return nil
}

func resumeVal(v *int64) any {
	if v == nil {
		return nil
	}
	return *v
}

func nowMs() int64 { return time.Now().UnixMilli() }
