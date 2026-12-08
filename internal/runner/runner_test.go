package runner_test

import (
	"context"
	"fmt"
	"testing"

	enginepkg "github.com/chainlake/rpcstream/internal/engine"
	"github.com/chainlake/rpcstream/internal/logger"
	"github.com/chainlake/rpcstream/internal/planner"
	"github.com/chainlake/rpcstream/internal/rpc"
	"github.com/chainlake/rpcstream/internal/runner"
	"github.com/chainlake/rpcstream/internal/sink"
	"github.com/chainlake/rpcstream/internal/watermark"
)

func TestBackfillBlackhole(t *testing.T) {
	src, _ := planner.NewBackfill(100, 104)
	wm := watermark.NewManager(watermark.Identity{
		Pipeline: "test", ChainUID: "evm:56", ChainType: "evm",
		Network: "mainnet", Mode: "backfill", PrimaryUnit: "block",
		Entities: []string{"block", "transaction"},
	}, nil, 900, 1000, 0, 0)
	blackhole := sink.NewBlackhole()
	fetch := func(_ context.Context, c int64) (enginepkg.RowBundle, rpc.PhaseStat, error) {
		return enginepkg.RowBundle{
			"block":       {{"number": c}},
			"transaction": {{"block_number": c}},
		}, rpc.PhaseStat{RPCRequests: 1}, nil
	}
	r := runner.New(runner.Config{Concurrency: 2, MaxInflight: 4, SinkInflightCursors: 2},
		nil, fetch, blackhole,
		map[string]string{"block": "t.block", "transaction": "t.tx"},
		wm, logger.New("test", "error"))
	stats := r.RunBackfill(context.Background(), src)
	if stats.Processed != 5 || stats.Failed != 0 {
		t.Fatalf("stats = %+v, want 5 processed 0 failed", stats)
	}
	if blackhole.Messages != 10 {
		t.Fatalf("messages = %d, want 10", blackhole.Messages)
	}
	cur := wm.Cursor()
	if cur == nil || *cur != 104 {
		t.Fatalf("watermark = %v, want 104", cur)
	}
}

func TestBackfillFetchErrorGoesToFailed(t *testing.T) {
	src, _ := planner.NewBackfill(1, 3)
	wm := watermark.NewManager(watermark.Identity{Pipeline: "t"}, nil, 0, 1000, 0, 0)
	blackhole := sink.NewBlackhole()
	fetch := func(_ context.Context, c int64) (enginepkg.RowBundle, rpc.PhaseStat, error) {
		if c == 2 {
			return nil, rpc.PhaseStat{}, fmt.Errorf("boom")
		}
		return enginepkg.RowBundle{"block": {{"number": c}}}, rpc.PhaseStat{}, nil
	}
	r := runner.New(runner.Config{Concurrency: 1, MaxInflight: 1, SinkInflightCursors: 1},
		nil, fetch, blackhole, map[string]string{"block": "t.block"}, wm, logger.New("test", "error"))
	stats := r.RunBackfill(context.Background(), src)
	if stats.Processed != 2 || stats.Failed != 1 {
		t.Fatalf("stats = %+v", stats)
	}
}
