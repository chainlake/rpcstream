package runner_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	enginepkg "github.com/chainlake/rpcstream/internal/engine"
	"github.com/chainlake/rpcstream/internal/logger"
	"github.com/chainlake/rpcstream/internal/planner"
	"github.com/chainlake/rpcstream/internal/rpc"
	"github.com/chainlake/rpcstream/internal/runner"
	"github.com/chainlake/rpcstream/internal/sink"
	"github.com/chainlake/rpcstream/internal/watermark"
)

func concurrencyFetch(active, maxActive *int64, delay time.Duration) func(context.Context, int64) (enginepkg.RowBundle, rpc.PhaseStat, error) {
	return func(_ context.Context, c int64) (enginepkg.RowBundle, rpc.PhaseStat, error) {
		cur := atomic.AddInt64(active, 1)
		for {
			m := atomic.LoadInt64(maxActive)
			if cur > m {
				if atomic.CompareAndSwapInt64(maxActive, m, cur) {
					break
				}
			} else {
				break
			}
		}
		time.Sleep(delay)
		atomic.AddInt64(active, -1)
		return enginepkg.RowBundle{"block": {{"number": c}}}, rpc.PhaseStat{RPCRequests: 1}, nil
	}
}

func TestRunnerAdaptiveSpawnsMaxInflightWorkers(t *testing.T) {
	src, _ := planner.NewBackfill(1, 20)
	wm := watermark.NewManager(watermark.Identity{Pipeline: "test"}, nil, 900, 1000, 0, 0)
	bh := sink.NewBlackhole()
	var active, maxActive int64
	fetch := concurrencyFetch(&active, &maxActive, 20*time.Millisecond)
	r := runner.New(runner.Config{Concurrency: 0, MaxInflight: 5, SinkInflightCursors: 10}, nil, fetch, bh, map[string]string{"block": "t.block"}, wm, logger.New("test", "error"))
	stats := r.RunBackfill(context.Background(), src)
	if stats.Processed != 20 {
		t.Fatalf("processed %d want 20", stats.Processed)
	}
	if maxActive < 3 {
		t.Fatalf("adaptive with MaxInflight 5 should have high concurrency, got max %d", maxActive)
	}
	if maxActive > 5 {
		t.Fatalf("max %d exceeds MaxInflight 5", maxActive)
	}
}

func TestRunnerFixedConcurrency(t *testing.T) {
	src, _ := planner.NewBackfill(1, 10)
	wm := watermark.NewManager(watermark.Identity{Pipeline: "test"}, nil, 900, 1000, 0, 0)
	bh := sink.NewBlackhole()
	var active, maxActive int64
	fetch := concurrencyFetch(&active, &maxActive, 15*time.Millisecond)
	r := runner.New(runner.Config{Concurrency: 3, MaxInflight: 10, SinkInflightCursors: 10}, nil, fetch, bh, map[string]string{"block": "t.block"}, wm, logger.New("test", "error"))
	stats := r.RunBackfill(context.Background(), src)
	if stats.Processed != 10 {
		t.Fatalf("processed %d", stats.Processed)
	}
	if maxActive > 3 {
		t.Fatalf("fixed 3 should not exceed 3, got %d", maxActive)
	}
}

func TestRunnerSerialSingleWorker(t *testing.T) {
	src, _ := planner.NewBackfill(1, 5)
	wm := watermark.NewManager(watermark.Identity{Pipeline: "test"}, nil, 900, 1000, 0, 0)
	bh := sink.NewBlackhole()
	var active, maxActive int64
	fetch := concurrencyFetch(&active, &maxActive, 10*time.Millisecond)
	r := runner.New(runner.Config{Concurrency: 1, MaxInflight: 10, SinkInflightCursors: 5}, nil, fetch, bh, map[string]string{"block": "t.block"}, wm, logger.New("test", "error"))
	stats := r.RunBackfill(context.Background(), src)
	if stats.Processed != 5 {
		t.Fatalf("processed %d", stats.Processed)
	}
	if maxActive != 1 {
		t.Fatalf("serial should have max 1, got %d", maxActive)
	}
}

func TestRunnerEOSSerialPath(t *testing.T) {
	// Already covered in eos_test, but verify concurrency 1 still works with transactor
	src, _ := planner.NewBackfill(10, 11)
	wm := watermark.NewManager(watermark.Identity{Pipeline: "eos", ChainUID: "evm:56", ChainType: "evm", Network: "mainnet", Mode: "backfill", PrimaryUnit: "block", Entities: []string{"block"}}, nil, 900, 1000, 0, 0)
	bh := sink.NewBlackhole()
	fetch := func(_ context.Context, c int64) (enginepkg.RowBundle, rpc.PhaseStat, error) {
		return enginepkg.RowBundle{"block": {{"type": "block", "number": c, "hash": "0xh"}}}, rpc.PhaseStat{}, nil
	}
	r := runner.New(runner.Config{Concurrency: 1, MaxInflight: 1, SinkInflightCursors: 1}, nil, fetch, bh, map[string]string{"block": "t.block"}, wm, logger.New("test", "error"))
	tx := &fakeTx{}
	r.WithTransactor(tx, "t.commit", "t.state")
	stats := r.RunBackfill(context.Background(), src)
	if stats.Processed != 2 {
		t.Fatalf("eos processed %d", stats.Processed)
	}
	if len(tx.batches) != 2 {
		t.Fatalf("batches %d", len(tx.batches))
	}
}

func TestRunnerMaxInflightClamped(t *testing.T) {
	src, _ := planner.NewBackfill(1, 3)
	wm := watermark.NewManager(watermark.Identity{Pipeline: "test"}, nil, 0, 1000, 0, 0)
	bh := sink.NewBlackhole()
	fetch := func(_ context.Context, c int64) (enginepkg.RowBundle, rpc.PhaseStat, error) {
		return enginepkg.RowBundle{"block": {{"number": c}}}, rpc.PhaseStat{}, nil
	}
	// MaxInflight 0 should be clamped to 1
	r := runner.New(runner.Config{Concurrency: 0, MaxInflight: 0, SinkInflightCursors: 1}, nil, fetch, bh, map[string]string{"block": "t.block"}, wm, logger.New("test", "error"))
	stats := r.RunBackfill(context.Background(), src)
	if stats.Processed != 3 {
		t.Fatalf("clamped processed %d", stats.Processed)
	}
}

func TestRunnerSinkInflightClamped(t *testing.T) {
	src, _ := planner.NewBackfill(1, 2)
	wm := watermark.NewManager(watermark.Identity{Pipeline: "test"}, nil, 0, 1000, 0, 0)
	bh := sink.NewBlackhole()
	fetch := func(_ context.Context, c int64) (enginepkg.RowBundle, rpc.PhaseStat, error) {
		return enginepkg.RowBundle{"block": {{"number": c}}}, rpc.PhaseStat{}, nil
	}
	r := runner.New(runner.Config{Concurrency: 1, MaxInflight: 2, SinkInflightCursors: 0}, nil, fetch, bh, map[string]string{"block": "t.block"}, wm, logger.New("test", "error"))
	stats := r.RunBackfill(context.Background(), src)
	if stats.Processed != 2 {
		t.Fatalf("processed %d", stats.Processed)
	}
}
