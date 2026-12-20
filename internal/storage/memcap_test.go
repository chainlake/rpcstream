package storage

import (
	"context"
	"fmt"
	"sync"
	"testing"
)

// fakeUp2 counts puts (separate from storage_test.go's fakeUploader).
type fakeUp2 struct {
	mu   sync.Mutex
	puts int
}

func (f *fakeUp2) Put(_ context.Context, _ string, _ []byte) error {
	f.mu.Lock()
	f.puts++
	f.mu.Unlock()
	return nil
}

// TestMaxTotalRowsBoundsMemory verifies that buffering across entities is
// capped: a long flush_interval must not let the buffer grow unbounded.
func TestMaxTotalRowsBoundsMemory(t *testing.T) {
	up := &fakeUp2{}
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "c", Prefix: "raw",
		FlushMaxRows: 500_000, FlushMaxBlock: 10_000, FlushInterval: 0,
		MaxTotalRows: 100, ChainUID: "evm:1", // cap at 100 rows across all entities
	})
	s.SetTopics(map[string]string{"t.block": "block", "t.log": "log"})
	mk := func(n int64) map[string]any {
		return map[string]any{"type": "x", "block_number": n, "number": n, "hash": "0x1", "id": fmt.Sprintf("a%d", n)}
	}
	// 60 + 60 rows across two entities = 120 > 100 cap -> must flush mid-way.
	for i := int64(0); i < 60; i++ {
		if _, err := s.Send(context.Background(), "t.block", []map[string]any{mk(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Send(context.Background(), "t.log", []map[string]any{mk(0)}); err != nil {
		t.Fatal(err)
	}
	// Remaining 59 rows push total past 100.
	for i := int64(0); i < 59; i++ {
		if _, err := s.Send(context.Background(), "t.log", []map[string]any{mk(i)}); err != nil {
			t.Fatal(err)
		}
	}
	s.mu.Lock()
	total := s.totalBuffered
	s.mu.Unlock()
	if total > 100 {
		t.Fatalf("totalBuffered %d exceeds cap 100 (memory unbounded)", total)
	}
	up.mu.Lock()
	puts := up.puts
	up.mu.Unlock()
	if puts == 0 {
		t.Fatalf("expected at least one flush triggered by row cap, got 0 puts")
	}
}

// TestFlushResetsTotalBuffered ensures the counter is decremented on flush.
func TestFlushResetsTotalBuffered(t *testing.T) {
	up := &fakeUp2{}
	s := NewSink(SinkConfig{
		Name: "x", Uploader: up, ChainSlug: "c", Prefix: "raw",
		FlushMaxRows: 1000, FlushMaxBlock: 10_000, FlushInterval: 0, MaxTotalRows: 50_000, ChainUID: "evm:1",
	})
	s.SetTopics(map[string]string{"t.block": "block"})
	row := map[string]any{"type": "x", "block_number": int64(1), "number": int64(1), "hash": "0x1", "id": "a1"}
	for i := 0; i < 5; i++ {
		_, _ = s.Send(context.Background(), "t.block", []map[string]any{row})
	}
	s.mu.Lock()
	before := s.totalBuffered
	s.mu.Unlock()
	if before != 5 {
		t.Fatalf("totalBuffered before flush = %d, want 5", before)
	}
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	after := s.totalBuffered
	s.mu.Unlock()
	if after != 0 {
		t.Fatalf("totalBuffered after flush = %d, want 0", after)
	}
}
