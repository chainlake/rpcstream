package runner

import (
	"math"
	"sync"
	"testing"
	"time"
)

func rateAt(t *testing.T, s *RuntimeStats, now time.Time) (blocks, rows float64) {
	t.Helper()
	snap := s.SnapshotAt(now)
	if snap.BlocksPerSecond == nil || snap.RowsPerSecond == nil {
		t.Fatalf("expected rates at %v, got %+v", now, snap)
	}
	return *snap.BlocksPerSecond, *snap.RowsPerSecond
}

func TestRuntimeStatsConcurrentUpdates(t *testing.T) {
	s := newRuntimeStats()
	s.Start(time.Now().Add(-time.Second))
	const workers = 8
	const perWorker = 200
	var wg sync.WaitGroup
	wg.Add(workers + 2)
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
	for r := 0; r < 2; r++ {
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				_ = s.Snapshot()
			}
		}()
	}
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

func TestRuntimeStatsConcurrentSnapshotReads(t *testing.T) {
	s := newRuntimeStats()
	base := time.Unix(1700000000, 0)
	s.Start(base)
	var wg sync.WaitGroup
	wg.Add(9)
	for i := 0; i < 4; i++ {
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 250; j++ {
				s.RecordCursor(j%3 != 0, int64(j), j%5, base.Add(time.Duration(worker*250+j)*time.Millisecond))
			}
		}(i)
	}
	for i := 0; i < 5; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				_ = s.SnapshotAt(base.Add(30 * time.Second))
			}
		}()
	}
	wg.Wait()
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
	bps, rps := rateAt(t, s, base.Add(5*time.Second))
	if math.Abs(bps-2.0/5.0) > 1e-9 {
		t.Fatalf("blocks/sec = %v, want %v", bps, 2.0/5.0)
	}
	if math.Abs(rps-30.0/5.0) > 1e-9 {
		t.Fatalf("rows/sec = %v, want %v", rps, 30.0/5.0)
	}

	// Warm-up uses actual elapsed duration (30s, not 60s).
	warmBlocks, warmRows := rateAt(t, s, base.Add(30*time.Second))
	if math.Abs(warmBlocks-2.0/30.0) > 1e-9 {
		t.Fatalf("warm-up blocks/sec = %v, want %v", warmBlocks, 2.0/30.0)
	}
	if math.Abs(warmRows-30.0/30.0) > 1e-9 {
		t.Fatalf("warm-up rows/sec = %v, want %v", warmRows, 30.0/30.0)
	}

	// Past the 60s window: totals stay, rates are a genuine zero.
	late := s.SnapshotAt(base.Add(65 * time.Second))
	if late.ProcessedCursors != 2 || late.ProcessedRows != 30 {
		t.Fatalf("late totals = %+v", late)
	}
	lateBlocks, lateRows := rateAt(t, s, base.Add(65*time.Second))
	if lateBlocks != 0 || lateRows != 0 {
		t.Fatalf("late rates = %v/%v, want 0/0", lateBlocks, lateRows)
	}
}

func TestRuntimeStatsEthereum12SecondBlocksStayStable(t *testing.T) {
	s := newRuntimeStats()
	base := time.Unix(1700000000, 0)
	s.Start(base)
	for sec := 1; sec <= 300; sec++ {
		if sec%12 == 0 {
			s.Record(true, 100, base.Add(time.Duration(sec)*time.Second))
		}
		if sec < 13 {
			continue
		}
		now := base.Add(time.Duration(sec) * time.Second)
		blocks, rows := rateAt(t, s, now)
		if blocks <= 0 || rows <= 0 {
			t.Fatalf("sec=%d dropped to zero: blocks=%v rows=%v", sec, blocks, rows)
		}
		if sec >= 60 {
			const want = 1.0 / 12.0
			if math.Abs(blocks-want) > 0.01 {
				t.Fatalf("sec=%d blocks/sec=%v, want ~%v", sec, blocks, want)
			}
			if math.Abs(rows-want*100) > 1.0 {
				t.Fatalf("sec=%d rows/sec=%v, want ~%v", sec, rows, want*100)
			}
		}
	}
}

func TestRuntimeStatsTwoSecondBlocksAndBurstyProcessing(t *testing.T) {
	s := newRuntimeStats()
	base := time.Unix(1700000000, 0)
	s.Start(base)
	checkpoints := map[int]bool{60: true, 62: true, 90: true, 120: true}
	for sec := 1; sec <= 120; sec++ {
		if sec%2 == 0 {
			s.Record(true, 5, base.Add(time.Duration(sec)*time.Second))
		}
		if checkpoints[sec] {
			blocks, _ := rateAt(t, s, base.Add(time.Duration(sec)*time.Second))
			if math.Abs(blocks-0.5) > 0.02 {
				t.Fatalf("2s blocks at sec=%d rate=%v, want ~0.5", sec, blocks)
			}
		}
	}

	// Bursty processing: all 10 blocks in one second, then idle.
	s2 := newRuntimeStats()
	s2.Start(base)
	for i := 0; i < 10; i++ {
		s2.Record(true, 100, base.Add(time.Second))
	}
	blocksAt2, rowsAt2 := rateAt(t, s2, base.Add(2*time.Second))
	if math.Abs(blocksAt2-5.0) > 1e-9 || math.Abs(rowsAt2-500.0) > 1e-9 {
		t.Fatalf("burst early rates = %v/%v, want 5/500", blocksAt2, rowsAt2)
	}
	blocksAt31, rowsAt31 := rateAt(t, s2, base.Add(31*time.Second))
	if math.Abs(blocksAt31-10.0/31.0) > 1e-9 || math.Abs(rowsAt31-1000.0/31.0) > 1e-9 {
		t.Fatalf("burst mid rates = %v/%v", blocksAt31, rowsAt31)
	}
	blocksAfter, rowsAfter := rateAt(t, s2, base.Add(62*time.Second))
	if blocksAfter != 0 || rowsAfter != 0 {
		t.Fatalf("burst expired rates = %v/%v, want 0/0", blocksAfter, rowsAfter)
	}
	snap := s2.SnapshotAt(base.Add(62 * time.Second))
	if snap.ProcessedCursors != 10 || snap.ProcessedRows != 1000 {
		t.Fatalf("session totals changed: %+v", snap)
	}
}

func TestRuntimeStatsFullyPopulatedWindowNoEventsIsZero(t *testing.T) {
	s := newRuntimeStats()
	base := time.Unix(1700000000, 0)
	s.Start(base)
	blocks, rows := rateAt(t, s, base.Add(61*time.Second))
	if blocks != 0 || rows != 0 {
		t.Fatalf("idle window rates = %v/%v, want real zero", blocks, rows)
	}
	// Warm-up with no events is also a real zero, not nil.
	blocks, rows = rateAt(t, s, base.Add(5*time.Second))
	if blocks != 0 || rows != 0 {
		t.Fatalf("warm-up idle rates = %v/%v", blocks, rows)
	}
}

func TestRuntimeStatsWindowExpiration(t *testing.T) {
	s := newRuntimeStats()
	base := time.Unix(1700000000, 0)
	s.Start(base)
	s.Record(true, 10, base.Add(2*time.Second))
	blocks, _ := rateAt(t, s, base.Add(3*time.Second))
	if math.Abs(blocks-1.0/3.0) > 1e-9 {
		t.Fatalf("warm-up rate = %v, want 1/3", blocks)
	}
	blocks, rows := rateAt(t, s, base.Add(62*time.Second))
	if blocks != 0 || rows != 0 {
		t.Fatalf("expired window rates = %v/%v, want 0/0", blocks, rows)
	}
}

func TestRuntimeStatsRuntimeRestartResetsSession(t *testing.T) {
	s := newRuntimeStats()
	base := time.Unix(1700000000, 0)
	s.Start(base)
	s.RecordCursor(true, 42, 10, base.Add(time.Second))
	before := s.SnapshotAt(base.Add(2 * time.Second))
	if before.ProcessedCursors != 1 || before.ProcessedRows != 10 || before.ProcessedCursor == nil {
		t.Fatalf("pre-restart snapshot = %+v", before)
	}

	restartBase := base.Add(100 * time.Second)
	s.Start(restartBase)
	after := s.SnapshotAt(restartBase.Add(5 * time.Second))
	if after.ProcessedCursors != 0 || after.FailedCursors != 0 || after.ProcessedRows != 0 {
		t.Fatalf("restart counters should reset: %+v", after)
	}
	if after.ProcessedCursor != nil || after.LastSuccessfulProcessingAt != nil {
		t.Fatalf("restart cursor/timestamp should reset: %+v", after)
	}
	if after.StartedAt == nil || !after.StartedAt.Equal(restartBase) {
		t.Fatalf("restart startedAt = %v, want %v", after.StartedAt, restartBase)
	}
	blocks, rows := rateAt(t, s, restartBase.Add(5*time.Second))
	if blocks != 0 || rows != 0 {
		t.Fatalf("restart idle warm-up rates = %v/%v", blocks, rows)
	}

	// Old pre-restart event must not leak into the new window.
	s.RecordCursor(true, 43, 10, restartBase.Add(2*time.Second))
	blocks, rows = rateAt(t, s, restartBase.Add(4*time.Second))
	if math.Abs(blocks-1.0/4.0) > 1e-9 || math.Abs(rows-10.0/4.0) > 1e-9 {
		t.Fatalf("post-restart rates = %v/%v, want 0.25/2.5", blocks, rows)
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

func TestRuntimeStatsPreStartRecordStartsSessionAtRecordTime(t *testing.T) {
	s := newRuntimeStats()
	base := time.Unix(1700000000, 0)
	s.Record(true, 4, base)
	blocks, rows := rateAt(t, s, base.Add(2*time.Second))
	if math.Abs(blocks-0.5) > 1e-9 || math.Abs(rows-2.0) > 1e-9 {
		t.Fatalf("implicit-start rates = %v/%v, want 0.5/2", blocks, rows)
	}
}
