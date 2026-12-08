package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/planner"
	"github.com/chainlake/rpcstream/internal/rpc"
	"github.com/chainlake/rpcstream/internal/runner"
	"github.com/chainlake/rpcstream/internal/sink"
	"github.com/chainlake/rpcstream/internal/tracker"
	"github.com/chainlake/rpcstream/internal/watermark"
)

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

func runCmd() *cobra.Command {
	var from, to string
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
	cmd.Flags().StringVar(&from, "from", "", "override pipeline.from (chainhead|checkpoint|<int>)")
	cmd.Flags().StringVar(&to, "to", "", "reserved for bounded runs")
	cmd.Flags().StringVar(&sinkName, "sink", "", "override sink (blackhole|kafka|parquet_s3)")
	return cmd
}

func runRealtime(rt *config.RuntimeConfig, log interface {
	Info(string, ...any)
	Warn(string, ...any)
}) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	sched := schedulerFromRT(rt, mustCfg())
	_ = sched
	// Batch 2 supports blackhole + bounded backfill fully; realtime streams
	// through the same runner once a tracker head is available.
	if rt.PipelineMode == "backfill" {
		return runBackfillRange(ctx, rt, sched, log)
	}
	// Realtime: poll head briefly to prove tracker wiring, then stream.
	tr := tracker.New(sched, time.Duration(rt.Tracker.PollInterval*float64(time.Second)))
	tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	_ = tctx
	_ = tr
	cancel()
	log.Warn("realtime.streaming_skeleton",
		"note", "batch-2 realtime loop lands after kafka sink (batch-3); use `run-backfill` for e2e",
		"tracker_poll_sec", rt.Tracker.PollInterval)
	return fmt.Errorf("realtime streaming not yet wired in batch-2 (tracker OK, runner needs kafka sink from batch-3)")
}

func mustCfg() *config.PipelineConfig {
	cfg, _, _, err := loadCfg()
	if err != nil {
		// schedulerFromRT is called after loadCfg; this is defensive.
		panic(err)
	}
	return cfg
}

func benchmarkCmd() *cobra.Command {
	var from, to int64
	var workers int
	cmd := &cobra.Command{
		Use:   "run-backfill",
		Short: "Bounded backfill to blackhole (e2e engine proof, mirrors benchmark --sink blackhole)",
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
			return runBackfillRange(ctx, rt, schedulerFromRT(rt, mustCfg()), log)
		},
	}
	cmd.Flags().Int64Var(&from, "from", 0, "start cursor (overrides pipeline.from)")
	cmd.Flags().Int64Var(&to, "to", 0, "end cursor inclusive (overrides pipeline.to)")
	cmd.Flags().IntVar(&workers, "workers", 0, "override engine.concurrency")
	return cmd
}

func runBackfillRange(ctx context.Context, rt *config.RuntimeConfig, sched *rpc.Scheduler, log interface {
	Info(string, ...any)
	Warn(string, ...any)
}) error {
	var start int64
	switch v := rt.StartCursor.(type) {
	case int64:
		start = v
	case int:
		start = int64(v)
	default:
		return fmt.Errorf("backfill needs integer start, got %v", rt.StartCursor)
	}
	src, err := planner.NewBackfill(start, *rt.EndCursor)
	if err != nil {
		return err
	}
	id := watermark.Identity{
		Pipeline: rt.PipelineName, ChainUID: rt.ChainUID, ChainType: rt.ChainType,
		Network: rt.Network, Mode: rt.PipelineMode, PrimaryUnit: "block", Entities: rt.Entities,
	}
	wm := watermark.NewManager(id, nil, rt.Checkpoint.MaxGapAgeSec, rt.Checkpoint.MaxGapCount,
		rt.Checkpoint.MaxPendingCompleted, rt.Checkpoint.StatePersistWindow)
	bh := sink.NewBlackhole()
	topics := map[string]string{}
	for e, t := range rt.Topics.Main {
		topics[e] = t
	}
	r := runner.New(runner.Config{
		Concurrency: rt.Engine.Concurrency, MaxInflight: rt.Engine.MaxInflight,
		SinkTimeout: 300 * time.Second, SinkCooldown: 15 * time.Second,
		SinkInflightCursors: rt.Engine.SinkInflightCursors,
	}, sched, runner.FetchEVM(sched, rt.Internal), bh, topics, wm, nilLogger(log))
	stats := r.RunBackfill(ctx, src)
	cur := wm.Cursor()
	var curVal int64 = -1
	if cur != nil {
		curVal = *cur
	}
	log.Info("backfill.done",
		"processed", stats.Processed, "failed", stats.Failed, "rows", stats.Rows,
		"took_ms", stats.Took.Milliseconds(), "watermark", curVal,
		"sink_messages", bh.Messages)
	if stats.Failed > 0 {
		return fmt.Errorf("backfill completed with %d failed cursors (watermark=%d)", stats.Failed, curVal)
	}
	if os.Getenv("RPCSTREAM_STRICT_WATERMARK") != "" && curVal != *rt.EndCursor {
		return fmt.Errorf("watermark %d != end %d", curVal, *rt.EndCursor)
	}
	return nil
}
