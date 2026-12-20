package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/chainlake/rpcstream/internal/chain"
	"github.com/chainlake/rpcstream/internal/checkpoint"
	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/dashboard"
	"github.com/chainlake/rpcstream/internal/health"
	"github.com/chainlake/rpcstream/internal/kafka"
	"github.com/chainlake/rpcstream/internal/logger"
	"github.com/chainlake/rpcstream/internal/planner"
	"github.com/chainlake/rpcstream/internal/rpc"
	"github.com/chainlake/rpcstream/internal/runner"
	"github.com/chainlake/rpcstream/internal/sink"
	"github.com/chainlake/rpcstream/internal/storage"
	"github.com/chainlake/rpcstream/internal/tracker"
	"github.com/chainlake/rpcstream/internal/watermark"
)

type logIface interface {
	Debug(string, ...any)
	Info(string, ...any)
	Warn(string, ...any)
	Error(string, ...any)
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

// wired bundles everything runRealtime/runBackfill need.
type wired struct {
	runner *runner.Runner
	wm     *watermark.Manager
	store  *checkpoint.FileStore
	resume *int64
	kafka  *kafka.Adapter
	kstate *kafka.StateLoader
	cid    checkpoint.Identity
	wid    watermark.Identity
	sched  *rpc.Scheduler
	sink   sink.Interface
}

// fetchEntities returns the deduplicated union of internal (RPC-fetch) entities
// and requested sink entities. Derived entities such as token_transfer are not
// fetched over RPC, but the EVM fetcher must still see them so it decodes them
// from logs.
func fetchEntities(internal, requested []string) []string {
	seen := make(map[string]bool, len(internal)+len(requested))
	out := make([]string, 0, len(internal)+len(requested))
	for _, list := range [][]string{internal, requested} {
		for _, e := range list {
			e = strings.ToLower(strings.TrimSpace(e))
			if e != "" && !seen[e] {
				seen[e] = true
				out = append(out, e)
			}
		}
	}
	return out
}

// wireRunner builds scheduler + watermark (+checkpoint resume) + runner.
func wireRunner(ctx context.Context, rt *config.RuntimeConfig, cfg *config.PipelineConfig, log logIface, sched *rpc.Scheduler) (*wired, error) {
	id := watermark.Identity{
		Pipeline: rt.PipelineName, ChainUID: rt.ChainUID, ChainType: rt.ChainType,
		Network: rt.Network, Mode: rt.PipelineMode, PrimaryUnit: "block", Entities: rt.Entities,
	}
	cid := checkpoint.Identity{
		Pipeline: id.Pipeline, ChainUID: id.ChainUID, ChainType: id.ChainType,
		Network: id.Network, Mode: id.Mode, PrimaryUnit: id.PrimaryUnit, Entities: id.Entities,
	}
	w := &wired{cid: cid, wid: id, sched: sched}
	// ---- checkpoint resume (file or kafka) ----
	if rt.SinkType == "parquet_s3" || rt.SinkType == "databricks" {
		path := "./data/checkpoint.json"
		if rt.SinkType == "parquet_s3" && rt.S3 != nil && rt.S3.CheckpointPath != "" {
			path = rt.S3.CheckpointPath
		}
		if rt.SinkType == "databricks" && rt.Databricks != nil && rt.Databricks.CheckpointPath != "" {
			path = rt.Databricks.CheckpointPath
		}
		if env := os.Getenv("CHECKPOINT_PATH"); env != "" {
			path = env
		}
		w.store = checkpoint.NewFileStore(path)
		rec, err := w.store.Load(cid)
		if err != nil {
			return nil, fmt.Errorf("load checkpoint: %w", err)
		}
		if rec != nil {
			c := rec.Cursor
			w.resume = &c
			log.Info("checkpoint.loaded", "path", path, "cursor", c, "status", rec.Status)
		}
	}
	var snk sink.Interface = sink.NewBlackhole()
	if rt.SinkType == "kafka" {
		adapter, err := kafka.Build(ctx, rt, cfg)
		if err != nil {
			return nil, err
		}
		snk = adapter
		w.kafka = adapter
		bootCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
		rec, err := adapter.Resume().Checkpoint(bootCtx, adapter.Registry(), rt.Topics.Checkpoint, cid)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("load kafka checkpoint: %w", err)
		}
		if rec != nil {
			c := rec.Cursor
			w.resume = &c
			log.Info("checkpoint.loaded", "topic", rt.Topics.Checkpoint, "cursor", c, "status", rec.Status)
		}
		loader, err := adapter.Resume().NewStateLoader(bootCtx, adapter.Registry(), rt.Topics.WatermarkState, cid, nil)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("init watermark state reader: %w", err)
		}
		w.kstate = loader
	} else if rt.SinkType == "parquet_s3" || rt.SinkType == "databricks" {
		adapter, err := buildStorageSink(ctx, rt, cfg, w.store, w.cid, log)
		if err != nil {
			return nil, err
		}
		snk = adapter
	} else if rt.SinkType != "blackhole" {
		log.Warn("sink.storage_deferred",
			"configured", rt.SinkType,
			"note", "parquet_s3/databricks sinks land later in batch-5; running on blackhole, file checkpoint still persists")
	}
	w.sink = snk
	w.wm = watermark.NewManager(id, w.resume, rt.Checkpoint.MaxGapAgeSec, rt.Checkpoint.MaxGapCount,
		rt.Checkpoint.MaxPendingCompleted, rt.Checkpoint.StatePersistWindow)
	if wmSink, ok := snk.(interface{ SetWatermarkSource(func() *int64) }); ok {
		wmSink.SetWatermarkSource(w.wm.Cursor)
	}
	// ---- watermark_state bootstrap (kafka only) ----
	if w.kstate != nil {
		dloadCtx, dlcancel := context.WithTimeout(ctx, 120*time.Second)
		delta, _, err := w.kstate.Load(dloadCtx, w.resume)
		dlcancel()
		if err != nil {
			return nil, fmt.Errorf("load watermark state: %w", err)
		}
		if len(delta) > 0 {
			log.Info("watermark_state.loaded", "topic", rt.Topics.WatermarkState, "records", len(delta))
			w.wm.HydrateExternal(delta)
		}
	}
	topics := map[string]string{}
	for e, t := range rt.Topics.Main {
		topics[e] = t
	}
	fetch, err := chain.ForChain(rt.ChainType, sched, fetchEntities(rt.Internal, rt.Entities))
	if err != nil {
		return nil, err
	}
	r := runner.New(runner.Config{
		Concurrency: rt.Engine.Concurrency, MaxInflight: rt.Engine.MaxInflight,
		SinkTimeout: 300 * time.Second, SinkCooldown: 15 * time.Second,
		SinkInflightCursors: rt.Engine.SinkInflightCursors,
	}, sched, fetch, snk, topics, w.wm, nilLogger(log))
	log.Info("eos.wire", "transactor", func() bool { _, ok := snk.(runner.Transactor); return ok }(), "eos_enabled", rt.Kafka.EOSEnabled)
	if tx, ok := snk.(runner.Transactor); ok && rt.Kafka.EOSEnabled {
		if rt.Engine.Concurrency != 1 {
			log.Warn("eos.force_serial", "concurrency", rt.Engine.Concurrency, "note", "EOS requires concurrency=1; overriding")
			r = runner.New(runner.Config{
				Concurrency: 1, MaxInflight: 1,
				SinkTimeout: 300 * time.Second, SinkCooldown: 15 * time.Second,
				SinkInflightCursors: 1,
			}, sched, fetch, snk, topics, w.wm, nilLogger(log))
		}
		r.WithTransactor(tx, rt.Topics.Checkpoint, rt.Topics.WatermarkState)
	}
	r.WithDLQ(&runner.DLQConfig{
		Topic: rt.Topics.DLQ, Chain: rt.ChainName, Network: rt.Network,
		Pipeline: rt.PipelineName, MaxRetry: 0,
	})
	// NOTE: no per-cursor file save here. The file checkpoint is owned by the
	// storage sink (SendCheckpoint flushes first, then advances the file past
	// persisted data only) and by kafkaMaintenance for the kafka sink.
	w.runner = r
	return w, nil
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
			if fromFlag != "" {
				// Explicit --from overrides pipeline.yaml `from:`.
				// checkpoint = resume from commit_watermark (resume from saved checkpoint),
				// chainhead = ignore history, start at current head.
				rt.StartCursor = fromFlag
				if rt.EndCursor == nil {
					rt.PipelineMode = "realtime"
				}
			}
			return runRealtime(rt, log)
		},
	}
	cmd.Flags().StringVar(&sinkName, "sink", "", "override sink (blackhole|kafka|parquet_s3)")
	cmd.Flags().StringVar(&fromFlag, "from", "", "realtime start: checkpoint | chainhead | <cursor>")
	return cmd
}

func runRealtime(rt *config.RuntimeConfig, log logIface) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	cfg := mustCfg()
	obsHandles, shutdownObs := setupObs(ctx, cfg, log)
	defer shutdownObs()
	sched := schedulerFromRT(rt, cfg)
	w, err := wireRunner(ctx, rt, cfg, log, sched)
	if err != nil {
		return err
	}
	w.runner.WithTracer(obsHandles.Tracer("rpcstream"))
	if rt.PipelineMode == "backfill" {
		return runBackfillRange(ctx, rt, sched, w.runner, w.wm, log)
	}
	lc := dashboard.NewLifecycle("realtime")
	// Chain-head tracker is initialized before the runner starts executing.
	tr := tracker.New(sched, time.Duration(rt.Tracker.PollInterval*float64(time.Second)))
	lc.SetTrackerInitialized()
	// Existing health/status server on HEALTH_PORT (mirrors Python serve_health):
	// GET /healthz -> {"status","uptime_sec","watermark_cursor",...};
	// GET /api/v1/status -> read-only runtime observability.
	// HEALTH_PORT=0 disables it (prefect-worker sets 0).
	healthSrv := startHealthServer(ctx, rt, sched, w.runner, w.wm, tr, lc, log)
	if healthSrv != nil {
		defer func() {
			cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = healthSrv.Shutdown(cctx)
		}()
	}
	// Kafka maintenance: external state refresh + checkpoint flush + tombstones
	// (mirror WatermarkManager._refresh_loop/_flush_loop/_write_tombstones).
	if w.kafka != nil {
		go kafkaMaintenance(ctx, rt, w, log)
	}
	// Storage micro-batch flushing is owned by the sink itself (interval +
	// size triggers + flush_on_shutdown). The old per-second checkpoint loop
	// flushed every block and produced tiny files; do not start it here.
	tctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go tr.Run(tctx)
	src := planner.NewRealtime(tr, rt.StartCursor, w.resume)
	log.Info("realtime.start",
		"pipeline", rt.PipelineName, "chain", rt.NetworkLabel,
		"start", fmt.Sprintf("%v", rt.StartCursor), "resume", resumeVal(w.resume))
	lc.SetRunnerActive(true)
	stats := w.runner.RunRealtime(ctx, src)
	cur := w.wm.Cursor()
	if ctx.Err() != nil {
		lc.RequestShutdown()
		log.Info("shutdown.signal", "reason", ctx.Err().Error(), "stage", "stopped_accepting_new_cursors")
	} else {
		lc.MarkStopping(dashboard.StageFinalizing)
	}
	log.Info("realtime.stopped",
		"processed", stats.Processed, "failed", stats.Failed, "rows", stats.Rows,
		"watermark", resumeVal(cur))
	// Final flush on shutdown (storage tail + atomic publish + checkpoint row).
	log.Info("shutdown.flush_start", "watermark", resumeVal(cur))
	fctx, fcancel := context.WithTimeout(context.Background(), storage.UploadTimeout())
	if err := w.runner.FlushCheckpoint(fctx, rt.Topics.Checkpoint, "running"); err != nil {
		log.Warn("realtime.checkpoint_flush_failed", "error", err.Error())
	}
	fcancel()
	if err := w.runner.Close(); err != nil {
		lc.Fail(err.Error())
		log.Warn("realtime.shutdown_flush_failed", "error", err.Error())
		return err
	}
	lc.Stop(dashboard.StageRuntimeStopped)
	log.Info("shutdown.complete", "watermark", resumeVal(w.wm.Cursor()))
	return nil
}

// kafkaMaintenance runs refresh/flush loops until ctx cancels, then does a
// final checkpoint flush (mirror stop(status)+flush(force=True)).
func kafkaMaintenance(ctx context.Context, rt *config.RuntimeConfig, w *wired, log logIface) {
	refresh := time.NewTicker(1 * time.Second)
	defer refresh.Stop()
	flushEvery := time.Duration(rt.Checkpoint.FlushIntervalMs) * time.Millisecond
	if flushEvery <= 0 {
		flushEvery = 100 * time.Millisecond
	}
	flush := time.NewTicker(flushEvery)
	defer flush.Stop()
	flushCheckpoint := func(force bool) {
		cur := w.wm.Cursor()
		if cur == nil {
			return
		}
		row := w.wid.CheckpointRow(*cur, "running")
		row["ingest_timestamp"] = nowMs()
		fctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		fut, err := w.kafka.SendCheckpoint(fctx, rt.Topics.Checkpoint, row)
		if err != nil {
			log.Warn("watermark.checkpoint_flush_failed", "cursor", *cur, "error", err.Error())
			return
		}
		if fut != nil {
			_ = fut.Wait(fctx)
		}
		for _, tomb := range w.wm.TakeTombstones() {
			key := checkpoint.CursorStateKey(w.cid, tomb)
			_ = w.kafka.SendTombstone(fctx, rt.Topics.WatermarkState, key)
		}
		_ = force
	}
	for {
		select {
		case <-ctx.Done():
			flushCheckpoint(true)
			return
		case <-refresh.C:
			rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			delta, _, err := w.kstate.Load(rctx, w.wm.Cursor())
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					log.Warn("watermark.refresh_failed", "error", err.Error())
				}
				continue
			}
			if len(delta) > 0 {
				w.wm.MergeExternal(delta)
			}
		case <-flush.C:
			flushCheckpoint(false)
		}
	}
}

func mustCfg() *config.PipelineConfig {
	cfg, _, _, err := loadCfg()
	if err != nil {
		panic(err)
	}
	return cfg
}

func runBackfillCmd() *cobra.Command {
	var from, to int64
	var workers int
	var entityOverride string
	cmd := &cobra.Command{
		Use:   "run-backfill",
		Short: "Bounded backfill to sink (e2e engine proof, mirrors benchmark --sink blackhole)",
		RunE: func(_ *cobra.Command, _ []string) error {
			cfg, rt, log, err := loadCfg()
			if err != nil {
				return err
			}
			rt, err = applyBackfillEntityOverride(cfg, rt, entityOverride)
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
			obsHandles, shutdownObs := setupObs(ctx, cfg, log)
			defer shutdownObs()
			sched := schedulerFromRT(rt, cfg)
			w, err := wireRunner(ctx, rt, cfg, log, sched)
			if err != nil {
				return err
			}
			w.runner.WithTracer(obsHandles.Tracer("rpcstream"))
			return runBackfillRange(ctx, rt, sched, w.runner, w.wm, log)
		},
	}
	cmd.Flags().Int64Var(&from, "from", 0, "start cursor (overrides pipeline.from)")
	cmd.Flags().Int64Var(&to, "to", 0, "end cursor inclusive (overrides pipeline.to)")
	cmd.Flags().IntVar(&workers, "workers", 0, "override engine.concurrency")
	cmd.Flags().StringVar(&entityOverride, "entity", "", "comma-separated entity override (default: pipeline.yaml entities)")
	return cmd
}

// applyBackfillEntityOverride re-resolves the runtime config when --entity is
// set so entities, internal fetch dependencies, topic maps and checkpoint
// identity all reflect the requested entity subset.
func applyBackfillEntityOverride(cfg *config.PipelineConfig, rt *config.RuntimeConfig, override string) (*config.RuntimeConfig, error) {
	override = strings.TrimSpace(override)
	if override == "" {
		return rt, nil
	}
	cfg.Entities = splitEntities(override)
	return config.Resolve(cfg)
}

// runBackfillWithRT wires and executes a bounded backfill from root --from/--to.
func runBackfillWithRT(rt *config.RuntimeConfig) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	cfg := mustCfg()
	obsHandles, shutdownObs := setupObs(ctx, cfg, nilLoggerFromRT())
	defer shutdownObs()
	sched := schedulerFromRT(rt, cfg)
	w, err := wireRunner(ctx, rt, cfg, nilLoggerFromRT(), sched)
	if err != nil {
		return err
	}
	w.runner.WithTracer(obsHandles.Tracer("rpcstream"))
	return runBackfillRange(ctx, rt, sched, w.runner, w.wm, nilLoggerFromRT())
}

// nilLoggerFromRT returns a logger for the root ingest path.
func nilLoggerFromRT() logIface {
	cfg, _, log, err := loadCfg()
	if err != nil {
		return logger.New("rpcstream", "info")
	}
	_ = cfg
	return log
}

func runBackfillRange(ctx context.Context, rt *config.RuntimeConfig, sched *rpc.Scheduler, r *runner.Runner, wm *watermark.Manager, log logIface) error {
	lc := dashboard.NewLifecycle("backfill")
	var start int64
	switch v := rt.StartCursor.(type) {
	case int64:
		start = v
	case int:
		start = int64(v)
	default:
		err := fmt.Errorf("backfill needs integer start, got %v", rt.StartCursor)
		lc.Fail(err.Error())
		return err
	}
	// Resume: checkpoint cursor+1 wins over pipeline.from (mirror build_cursor_source).
	if cur := wm.Cursor(); cur != nil && *cur+1 > start {
		start = *cur + 1
	}
	src, err := planner.NewBackfill(start, *rt.EndCursor)
	if err != nil {
		lc.Fail(err.Error())
		return err
	}
	healthSrv := startHealthServer(ctx, rt, sched, r, wm, nil, lc, log)
	if healthSrv != nil {
		defer func() {
			cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = healthSrv.Shutdown(cctx)
		}()
	}
	lc.SetRunnerActive(true)
	stats := r.RunBackfill(ctx, src)
	cur := wm.Cursor()
	var curVal int64 = -1
	if cur != nil {
		curVal = *cur
	}
	interrupted := ctx.Err() != nil
	log.Info("backfill.done",
		"processed", stats.Processed, "failed", stats.Failed, "rows", stats.Rows,
		"took_ms", stats.Took.Milliseconds(), "watermark", curVal, "interrupted", interrupted)
	if interrupted {
		log.Info("shutdown.signal", "reason", ctx.Err().Error(), "stage", "stopped_accepting_new_cursors")
		lc.RequestShutdown()
	} else {
		lc.MarkStopping(dashboard.StageFinalizing)
	}
	// Final durability boundary: always flush buffered rows/checkpoint and
	// close the sink even when SIGTERM/SIGINT interrupted the range.
	log.Info("shutdown.flush_start", "watermark", curVal)
	status := "completed"
	if interrupted {
		status = "running"
	}
	fctx, cancel := context.WithTimeout(context.Background(), storage.UploadTimeout())
	defer cancel()
	if err := r.FlushCheckpoint(fctx, rt.Topics.Checkpoint, status); err != nil {
		lc.Fail(err.Error())
		_ = r.Close()
		return fmt.Errorf("final checkpoint flush: %w", err)
	}
	if err := r.Close(); err != nil {
		lc.Fail(err.Error())
		return fmt.Errorf("shutdown flush: %w", err)
	}
	log.Info("shutdown.complete", "watermark", curVal, "interrupted", interrupted)
	if interrupted {
		lc.Interrupt()
		return nil
	}
	if stats.Failed > 0 {
		err := fmt.Errorf("backfill completed with %d failed cursors (watermark=%d)", stats.Failed, curVal)
		lc.Fail(err.Error())
		return err
	}
	if os.Getenv("RPCSTREAM_STRICT_WATERMARK") != "" && curVal != *rt.EndCursor {
		err := fmt.Errorf("watermark %d != end %d", curVal, *rt.EndCursor)
		lc.Fail(err.Error())
		return err
	}
	lc.Complete()
	return nil
}

func resumeVal(v *int64) any {
	if v == nil {
		return nil
	}
	return *v
}

func nowMs() int64 { return time.Now().UnixMilli() }

// startHealthServer mirrors Python's serve_health(engine) background task:
// GET /healthz -> commit watermark + lag + stall detection (Uptime Kuma target).
// HEALTH_PORT=0 disables it (prefect-worker sets 0). Returns nil when disabled.
func startHealthServer(ctx context.Context, rt *config.RuntimeConfig, sched *rpc.Scheduler, r *runner.Runner, wm *watermark.Manager, tr dashboard.TrackerSource, lc *dashboard.Lifecycle, log logIface) *health.Server {
	port := 8080
	if v := strings.TrimSpace(os.Getenv("HEALTH_PORT")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			log.Warn("health.bad_port", "HEALTH_PORT", v, "error", err.Error())
			return nil
		}
		port = n
	}
	comps := dashboard.Components{
		Config:    rt,
		Lifecycle: lc,
	}
	if tr != nil {
		comps.Tracker = tr
	}
	if wm != nil {
		comps.Watermark = wm
	}
	if sched != nil {
		comps.Scheduler = sched
	}
	if r != nil {
		comps.Runner = r
		comps.Sink = r.Sink()
	}
	agg := dashboard.NewAggregator(comps)
	srv := health.NewWithProviders(port, func() *int64 {
		if wm == nil {
			return nil
		}
		return wm.Cursor()
	}, agg.Status, agg.PublicOverview)
	if srv == nil {
		return nil
	}
	go func() {
		if err := srv.Start(); err != nil {
			log.Warn("health.serve_failed", "error", err.Error())
		}
	}()
	srv.SetReady(true)
	return srv
}
