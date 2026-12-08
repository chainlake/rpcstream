package planner_test

import (
	"context"
	"testing"

	"github.com/chainlake/rpcstream/internal/planner"
)

type seqTracker struct {
	values []int64
	idx    int
}

func (s *seqTracker) GetLatest() *int64 {
	if len(s.values) == 0 {
		return nil
	}
	if s.idx >= len(s.values) {
		return &s.values[len(s.values)-1]
	}
	v := s.values[s.idx]
	s.idx++
	return &v
}

func TestBackfillBoundedRange(t *testing.T) {
	src, err := planner.NewBackfill(10, 12)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, want := range []int64{10, 11, 12} {
		got, ok, err := src.NextCursor(ctx)
		if err != nil || !ok || got != want {
			t.Fatalf("got %d ok %v err %v want %d", got, ok, err, want)
		}
	}
	if _, ok, _ := src.NextCursor(ctx); ok {
		t.Fatalf("expected EOF")
	}
}

func TestBackfillValidation(t *testing.T) {
	if _, err := planner.NewBackfill(90, 10); err == nil {
		t.Fatalf("should reject start>end")
	}
}

func TestRealtimeChainheadStartsFromHead(t *testing.T) {
	tr := &seqTracker{values: []int64{100, 100, 101}}
	src := planner.NewRealtime(tr, "chainhead", nil)
	ctx := context.Background()
	got, ok, err := src.NextCursor(ctx)
	if err != nil || !ok || got != 100 {
		t.Fatalf("first %d %v %v", got, ok, err)
	}
	got, ok, err = src.NextCursor(ctx)
	if err != nil || !ok || got != 101 {
		t.Fatalf("second %d %v %v", got, ok, err)
	}
}

func TestRealtimeNumericStartCatchesUpThenTails(t *testing.T) {
	tr := &seqTracker{values: []int64{105, 105, 106, 107}}
	src := planner.NewRealtime(tr, int64(103), nil)
	ctx := context.Background()
	// Python test expects [103,104,105,106,107] but our seq tracker starts at 105
	// We feed tracker as [105,...] so first 103 should be emitted even though head is 105, then 104,105 etc.
	// Simulate: first call head 105, start 103 <= head, so emit 103, then next requires head >=104 etc.
	// Our seq tracker will consume one head per NextCursor call.
	// Let's do 5 calls.
	want := []int64{103, 104, 105, 106, 107}
	for i, w := range want {
		got, ok, err := src.NextCursor(ctx)
		if err != nil || !ok || got != w {
			t.Fatalf("step %d: got %d ok %v err %v want %d", i, got, ok, err, w)
		}
	}
}

func TestBuildCursorSourceResumesBackfill(t *testing.T) {
	resume := int64(12)
	end := int64(15)
	src, err := planner.BuildCursorSource("backfill", int64(10), &end, nil, &resume)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	got, _, _ := src.NextCursor(ctx)
	if got != 13 {
		t.Fatalf("got %d want 13", got)
	}
	got, _, _ = src.NextCursor(ctx)
	if got != 14 {
		t.Fatalf("got %d want 14", got)
	}
}

func TestBuildCursorSourceResumesRealtimeAfterCheckpoint(t *testing.T) {
	tr := &seqTracker{values: []int64{105, 106}}
	resume := int64(103)
	src, err := planner.BuildCursorSource("realtime", "checkpoint", nil, tr, &resume)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	got, _, _ := src.NextCursor(ctx)
	if got != 104 {
		t.Fatalf("got %d want 104", got)
	}
	got, _, _ = src.NextCursor(ctx)
	if got != 105 {
		t.Fatalf("got %d want 105", got)
	}
}

func TestBuildCursorSourceChainheadIgnoresSavedWatermark(t *testing.T) {
	tr := &seqTracker{values: []int64{105, 106}}
	resume := int64(103)
	src, err := planner.BuildCursorSource("realtime", "chainhead", nil, tr, &resume)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	got, _, _ := src.NextCursor(ctx)
	if got != 105 {
		t.Fatalf("chainhead should ignore resume, got %d", got)
	}
	got, _, _ = src.NextCursor(ctx)
	if got != 106 {
		t.Fatalf("got %d want 106", got)
	}
}

func TestBuildCursorSourceExplicitStartIgnoresSavedWatermark(t *testing.T) {
	tr := &seqTracker{values: []int64{105, 106, 107}}
	resume := int64(103)
	src, err := planner.BuildCursorSource("realtime", int64(100), nil, tr, &resume)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	got, _, _ := src.NextCursor(ctx)
	if got != 100 {
		t.Fatalf("explicit start should ignore resume, got %d", got)
	}
	got, _, _ = src.NextCursor(ctx)
	if got != 101 {
		t.Fatalf("got %d want 101", got)
	}
	got, _, _ = src.NextCursor(ctx)
	if got != 102 {
		t.Fatalf("got %d want 102", got)
	}
}

func TestRealtimeResumeFromCheckpoint(t *testing.T) {
	tr := staticTracker{head: ptr(100)}
	src := planner.NewRealtime(tr, "checkpoint", ptr(95))
	got, ok, err := src.NextCursor(context.Background())
	if err != nil || !ok || got != 96 {
		t.Fatalf("resume checkpoint got %d %v %v", got, ok, err)
	}
}

func TestRealtimeChainheadNilResume(t *testing.T) {
	tr := staticTracker{head: ptr(42)}
	src := planner.NewRealtime(tr, "chainhead", nil)
	got, ok, _ := src.NextCursor(context.Background())
	if !ok || got != 42 {
		t.Fatalf("chainhead nil resume got %d", got)
	}
	// checkpoint with nil resume should behave as chainhead
	tr2 := staticTracker{head: ptr(99)}
	src2 := planner.NewRealtime(tr2, "checkpoint", nil)
	got2, ok2, _ := src2.NextCursor(context.Background())
	if !ok2 || got2 != 99 {
		t.Fatalf("checkpoint nil resume should be chainhead, got %d", got2)
	}
}
