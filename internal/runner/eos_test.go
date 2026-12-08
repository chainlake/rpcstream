package runner_test

import (
	"context"
	"testing"

	"github.com/chainlake/rpcstream/internal/engine"
	"github.com/chainlake/rpcstream/internal/logger"
	"github.com/chainlake/rpcstream/internal/planner"
	"github.com/chainlake/rpcstream/internal/rpc"
	"github.com/chainlake/rpcstream/internal/runner"
	"github.com/chainlake/rpcstream/internal/sink"
	"github.com/chainlake/rpcstream/internal/watermark"
)

// fakeTx records transaction batches without a broker.
type fakeTx struct {
	batches [][]runner.TxRows
}

func (f *fakeTx) SendTransaction(_ context.Context, b []runner.TxRows) (engine.DeliveryFuture, error) {
	f.batches = append(f.batches, b)
	return nil, nil
}

func TestEOSSerialPath(t *testing.T) {
	src, _ := planner.NewBackfill(50, 51)
	wm := watermark.NewManager(watermark.Identity{
		Pipeline: "eos", ChainUID: "evm:56", ChainType: "evm",
		Network: "mainnet", Mode: "backfill", PrimaryUnit: "block",
		Entities: []string{"block"},
	}, nil, 900, 1000, 0, 0)
	bh := sink.NewBlackhole() // unused for delivery in EOS, keeps sink non-nil
	fetch := func(_ context.Context, c int64) (engine.RowBundle, rpc.PhaseStat, error) {
		return engine.RowBundle{"block": {{"type": "block", "number": c, "hash": "0xh"}}}, rpc.PhaseStat{}, nil
	}
	r := runner.New(runner.Config{Concurrency: 1, MaxInflight: 1, SinkInflightCursors: 1},
		nil, fetch, bh, map[string]string{"block": "t.block"},
		wm, logger.New("test", "error"))
	tx := &fakeTx{}
	r.WithTransactor(tx, "t.commit", "t.state")
	stats := r.RunBackfill(context.Background(), src)
	if stats.Processed != 2 || stats.Failed != 0 {
		t.Fatalf("stats = %+v", stats)
	}
	if len(tx.batches) != 2 {
		t.Fatalf("want 2 transactions, got %d", len(tx.batches))
	}
	// First txn must carry business rows + checkpoint row (contiguous).
	foundBiz, foundCkpt := false, false
	for _, b := range tx.batches[0] {
		switch b.Topic {
		case "t.block":
			foundBiz = len(b.Rows) == 1
		case "t.commit":
			foundCkpt = len(b.Rows) == 1 && b.Rows[0]["cursor"] == int64(50)
		}
	}
	if !foundBiz || !foundCkpt {
		t.Fatalf("txn must include business + checkpoint rows: %+v", tx.batches[0])
	}
	cur := wm.Cursor()
	if cur == nil || *cur != 51 {
		t.Fatalf("watermark = %v, want 51", cur)
	}
}
