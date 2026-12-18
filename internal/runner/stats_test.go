package runner

import (
	"sync"
	"testing"
	"time"
)

func TestRuntimeStatsConcurrentUpdates(t *testing.T) {
	s := newRuntimeStats()
	s.Start(time.Now().Add(-time.Second))
	const workers = 8
	const perWorker = 200
	var wg sync.WaitGroup
	wg.Add(workers + 1)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				success := (id+i)%5 != 0
				rows := i % 4
				s.Record(success, rows, time.Now())
			}
		}(w)
	}
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			_ = s.Snapshot()
		}
	}()
	wg.Wait()

	snap := s.Snapshot()
	if snap.ProcessedCursors+snap.FailedCursors != workers*perWorker {
		t.Fatalf("total cursors = %d, want %d", snap.ProcessedCursors+snap.FailedCursors, workers*perWorker)
	}
	var wantRows int64
	for w := 0; w < workers; w++ {
		for i := 0; i < perWorker; i++ {
			wantRows += int64(i % 4)
		}
	}
	if snap.ProcessedRows != wantRows {
		t.Fatalf("rows = %d, want %d", snap.ProcessedRows, wantRows)
	}
	if snap.StartedAt == nil || snap.LastSuccessfulProcessingAt == nil {
		t.Fatalf("expected timestamps: %+v", snap)
	}
	if snap.BlocksPerSecond == nil || snap.RowsPerSecond == nil {
		t.Fatalf("expected live rates: %+v", snap)
	}
}

func TestRuntimeStatsRateIsWindowed(t *testing.T) {
	s := newRuntimeStats()
	base := time.Unix(1700000000, 0)
	s.Start(base)
	s.Record(true, 10, base.Add(2*time.Second))
	s.Record(true, 20, base.Add(3*time.Second))
	s.Record(false, 0, base.Add(4*time.Second))

	snap := s.SnapshotAt(base.Add(5 * time.Second))
	if snap.ProcessedCursors != 2 || snap.FailedCursors != 1 || snap.ProcessedRows != 30 {
		t.Fatalf("totals = %+v", snap)
	}
	if snap.LastSuccessfulProcessingAt == nil || !snap.LastSuccessfulProcessingAt.Equal(base.Add(3*time.Second)) {
		t.Fatalf("last success = %v", snap.LastSuccessfulProcessingAt)
	}
	if snap.BlocksPerSecond == nil || snap.RowsPerSecond == nil {
		t.Fatalf("expected rates: %+v", snap)
	}
	if got, want := *snap.BlocksPerSecond, 2.0/5.0; got < want-1e-9 || got > want+1e-9 {
		t.Fatalf("blocks/sec = %v, want %v", got, want)
	}
	if got, want := *snap.RowsPerSecond, 30.0/5.0; got < want-1e-9 || got > want+1e-9 {
		t.Fatalf("rows/sec = %v, want %v", got, want)
	}

	// Far past the 10s window: totals stay, window rates drop to zero.
	late := s.SnapshotAt(base.Add(30 * time.Second))
	if late.ProcessedCursors != 2 || late.ProcessedRows != 30 {
		t.Fatalf("late totals = %+v", late)
	}
	if late.BlocksPerSecond == nil || *late.BlocksPerSecond != 0 {
		t.Fatalf("late blocks/sec = %v", late.BlocksPerSecond)
	}
	if late.RowsPerSecond == nil || *late.RowsPerSecond != 0 {
		t.Fatalf("late rows/sec = %v", late.RowsPerSecond)
	}
}

func TestRuntimeStatsUnknownBeforeStart(t *testing.T) {
	s := newRuntimeStats()
	snap := s.Snapshot()
	if snap.StartedAt != nil || snap.BlocksPerSecond != nil || snap.RowsPerSecond != nil || snap.LastSuccessfulProcessingAt != nil {
		t.Fatalf("unexpected pre-start snapshot: %+v", snap)
	}
	if snap.ProcessedCursors != 0 || snap.FailedCursors != 0 || snap.ProcessedRows != 0 {
		t.Fatalf("pre-start totals should be zero: %+v", snap)
	}
}

func TestRuntimeStatsProcessedCursorTracksSuccessesOnly(t *testing.T) {
	s := newRuntimeStats()
	base := time.Unix(1700000000, 0)
	s.Start(base)
	s.RecordCursor(true, 100, 1, base.Add(time.Second))
	s.RecordCursor(true, 102, 1, base.Add(2*time.Second))
	s.RecordCursor(false, 103, 0, base.Add(3*time.Second))
	s.RecordCursor(true, 101, 1, base.Add(4*time.Second))
	snap := s.SnapshotAt(base.Add(5 * time.Second))
	if snap.ProcessedCursor == nil || *snap.ProcessedCursor != 102 {
		t.Fatalf("processed cursor = %v, want 102", snap.ProcessedCursor)
	}
	if snap.ProcessedCursors != 3 || snap.FailedCursors != 1 {
		t.Fatalf("counters = %+v", snap)
	}
	// Pre-start snapshot has no processed cursor.
	empty := newRuntimeStats().Snapshot()
	if empty.ProcessedCursor != nil {
		t.Fatalf("pre-start processed cursor should be nil, got %v", *empty.ProcessedCursor)
	}
}
