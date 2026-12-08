package planner_test

import (
	"context"
	"testing"

	"github.com/chainlake/rpcstream/internal/planner"
)

type staticTracker struct{ head *int64 }

func (s staticTracker) GetLatest() *int64 { return s.head }

func ptr(n int64) *int64 { return &n }

func TestBackfillDeterministic(t *testing.T) {
	s, err := planner.NewBackfill(5, 7)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, want := range []int64{5, 6, 7} {
		got, ok, err := s.NextCursor(ctx)
		if err != nil || !ok || got != want {
			t.Fatalf("got %d,%v,%v want %d", got, ok, err, want)
		}
	}
	if _, ok, _ := s.NextCursor(ctx); ok {
		t.Fatalf("expected EOF after end")
	}
}

func TestRealtimeResume(t *testing.T) {
	tr := staticTracker{head: ptr(100)}
	src := planner.NewRealtime(tr, "checkpoint", ptr(95))
	ctx := context.Background()
	got, ok, err := src.NextCursor(ctx)
	if err != nil || !ok || got != 96 {
		t.Fatalf("resume from checkpoint must emit 96, got %d,%v,%v", got, ok, err)
	}
	got, _, _ = src.NextCursor(ctx)
	if got != 97 {
		t.Fatalf("expected contiguous 97, got %d", got)
	}
}

func TestRealtimeChainhead(t *testing.T) {
	tr := staticTracker{head: ptr(42)}
	src := planner.NewRealtime(tr, "chainhead", nil)
	got, ok, err := src.NextCursor(context.Background())
	if err != nil || !ok || got != 42 {
		t.Fatalf("chainhead must emit head 42, got %d,%v,%v", got, ok, err)
	}
}
