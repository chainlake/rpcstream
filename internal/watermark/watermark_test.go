package watermark_test

import (
	"testing"

	"github.com/chainlake/rpcstream/internal/watermark"
)

func testID() watermark.Identity {
	return watermark.Identity{
		Pipeline: "bsc_mainnet_realtime_chainhead", ChainUID: "evm:56",
		ChainType: "evm", Network: "mainnet", Mode: "realtime",
		PrimaryUnit: "block", Entities: []string{"block", "transaction"},
	}
}

func TestContiguousAdvance(t *testing.T) {
	m := watermark.NewManager(testID(), nil, 900, 1000, 0, 0)
	m.MarkEmitted(10)
	if got := m.MarkCompleted(10); got == nil || *got != 10 {
		t.Fatalf("expected advance to 10, got %v", got)
	}
	if got := m.MarkCompleted(12); got != nil {
		t.Fatalf("gap at 11 must pin watermark, got advance %v", got)
	}
	if got := m.MarkCompleted(11); got == nil || *got != 12 {
		t.Fatalf("expected catch-up to 12, got %v", got)
	}
	cur := m.Cursor()
	if cur == nil || *cur != 12 {
		t.Fatalf("cursor must be 12, got %v", cur)
	}
}

func TestGapCountBoundForceResolves(t *testing.T) {
	m := watermark.NewManager(testID(), nil, 0, 1, 0, 0) // maxGapCount=1, age disabled
	m.MarkEmitted(20)
	m.MarkCompleted(20)
	m.MarkFailed(21)
	m.MarkFailed(22) // overflow: oldest gap (21) forced to completed -> advance to 21
	cur := m.Cursor()
	if cur == nil || *cur != 21 {
		t.Fatalf("gap bound should have force-resolved 21, cursor=%v", cur)
	}
	// Unblock the rest deterministically: complete the remaining cursors.
	m.MarkCompleted(22)
	m.MarkCompleted(23)
	cur = m.Cursor()
	if cur == nil || *cur != 23 {
		t.Fatalf("gap bound should have force-resolved 21, cursor=%v", cur)
	}
}

func TestIdempotentReplays(t *testing.T) {
	m := watermark.NewManager(testID(), nil, 900, 1000, 0, 0)
	m.MarkEmitted(5)
	m.MarkCompleted(5)
	if got := m.MarkCompleted(5); got != nil {
		t.Fatalf("replay of committed cursor must be ignored, got %v", got)
	}
}

func TestIdentityKeys(t *testing.T) {
	id := testID()
	if id.Key() != "pipeline=bsc_mainnet_realtime_chainhead|entities=block,transaction" {
		t.Fatalf("unexpected key %q", id.Key())
	}
	if id.CursorStateKey(7) != id.Key()+"|cursor=7" {
		t.Fatalf("unexpected state key")
	}
}
