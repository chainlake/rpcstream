package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/chainlake/rpcstream/internal/planner"
)

// benchmarkCmd mirrors `rpcstream benchmark` (summary JSON, no TUI in batch-5).
func benchmarkCmd() *cobra.Command {
	var from, to int64
	var workers int
	var outputFile string
	var eos bool
	cmd := &cobra.Command{
		Use:   "benchmark",
		Short: "Bounded backfill benchmark, prints JSON summary (mirror benchmark --output-file)",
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
				return fmt.Errorf("benchmark needs a bounded range: --from N --to M or pipeline.to set")
			}
			if workers > 0 {
				rt.Engine.Concurrency = workers
			}
			if eos {
				rt.Kafka.EOSEnabled = true
			}
			ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()
			cfg := mustCfg()
			obsHandles, shutdownObs := setupObs(ctx, cfg, log)
			defer shutdownObs()
			sched := schedulerFromRT(rt, cfg)
			t0 := time.Now()
			w, err := wireRunner(ctx, rt, cfg, log, sched)
			if err != nil {
				return err
			}
			w.runner.WithTracer(obsHandles.Tracer("rpcstream"))
			buildMs := time.Since(t0).Milliseconds()
			var start int64
			switch v := rt.StartCursor.(type) {
			case int64:
				start = v
			case int:
				start = int64(v)
			}
			if cur := w.wm.Cursor(); cur != nil && *cur+1 > start {
				start = *cur + 1
			}
			src, err := planner.NewBackfill(start, *rt.EndCursor)
			if err != nil {
				return err
			}
			stats := w.runner.RunBackfill(ctx, src)
			cur := w.wm.Cursor()
			summary := map[string]any{
				"pipeline":      rt.PipelineName,
				"chain":         rt.NetworkLabel,
				"sink":          rt.SinkType,
				"mode":          "backfill",
				"from":          start,
				"to":            *rt.EndCursor,
				"cursors":       stats.Processed + stats.Failed,
				"processed":     stats.Processed,
				"failed":        stats.Failed,
				"rows":          stats.Rows,
				"took_ms":       stats.Took.Milliseconds(),
				"cursors_per_s": float64(stats.Processed) / maxf(stats.Took.Seconds(), 1e-9),
				"rows_per_s":    float64(stats.Rows) / maxf(stats.Took.Seconds(), 1e-9),
				"wire_ms":       buildMs,
				"watermark":     resumeVal(cur),
				"eos":           rt.Kafka.EOSEnabled,
			}
			out, _ := json.MarshalIndent(summary, "", "  ")
			fmt.Println(string(out))
			if outputFile != "" {
				if err := os.WriteFile(outputFile, out, 0o644); err != nil {
					return fmt.Errorf("write %s: %w", outputFile, err)
				}
			}
			if stats.Failed > 0 {
				return fmt.Errorf("benchmark completed with %d failed cursors", stats.Failed)
			}
			return nil
		},
	}
	cmd.Flags().Int64Var(&from, "from", 0, "start cursor")
	cmd.Flags().Int64Var(&to, "to", 0, "end cursor inclusive")
	cmd.Flags().IntVar(&workers, "workers", 0, "override engine.concurrency")
	cmd.Flags().StringVar(&outputFile, "output-file", "", "write JSON summary to file")
	cmd.Flags().BoolVar(&eos, "eos", false, "enable EOS transactional mode for the run")
	return cmd
}

func maxf(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
