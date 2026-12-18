package runner

import (
	"sync"
	"time"
)

const (
	rateWindow       = 10 * time.Second
	rateBucketMillis = 500
	rateBucketCount  = int(rateWindow/time.Millisecond) / rateBucketMillis
)

// RuntimeStatsSnapshot is a point-in-time view of the live runner statistics.
// Pointer fields are nil when the metric is not yet known (for example the
// rate before the runner has started or when no time has elapsed).
type RuntimeStatsSnapshot struct {
	StartedAt                  *time.Time `json:"started_at"`
	ProcessedCursors           int64      `json:"processed_cursors"`
	FailedCursors              int64      `json:"failed_cursors"`
	ProcessedRows              int64      `json:"processed_rows"`
	BlocksPerSecond            *float64   `json:"blocks_per_second"`
	RowsPerSecond              *float64   `json:"rows_per_second"`
	LastSuccessfulProcessingAt *time.Time `json:"last_successful_processing_at"`
	// ProcessedCursor is the highest cursor successfully processed in the
	// current run. It may be ahead of the contiguous commit watermark.
	ProcessedCursor *int64 `json:"processed_cursor"`
}

type rateBucket struct {
	valid     bool
	startMs   int64
	processed int64
	rows      int64
}

// RuntimeStats is a goroutine-safe accumulator for live ingestion counters
// and a sliding-window throughput estimate. Rates are computed from per-bucket
// deltas within the last rateWindow, never from lifetime totals / uptime.
type RuntimeStats struct {
	mu          sync.Mutex
	started     bool
	startedAt   time.Time
	processed   int64
	failed      int64
	rows        int64
	lastSuccess time.Time
	buckets     [rateBucketCount]rateBucket

	maxProcessedCursor int64
	hasProcessedCursor bool
}

func newRuntimeStats() *RuntimeStats {
	return &RuntimeStats{}
}

// Start marks the beginning of a run and resets the sliding window. Counters
// are preserved (they are zero on a fresh runner and the runner is not reused).
func (s *RuntimeStats) Start(at time.Time) {
	if s == nil {
		return
	}
	if at.IsZero() {
		at = time.Now()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.started = true
	s.startedAt = at
	s.buckets = [rateBucketCount]rateBucket{}
	s.maxProcessedCursor = 0
	s.hasProcessedCursor = false
}

// Record updates the counters for one processed cursor. A cursor with
// success=false increments FailedCursors (and still accounts for any rows the
// caller reported, matching the existing final Stats semantics).
func (s *RuntimeStats) Record(success bool, rows int, at time.Time) {
	s.record(false, 0, success, rows, at)
}

// RecordCursor updates the counters for one processed cursor and, on success,
// tracks the highest successfully processed cursor in the current run.
func (s *RuntimeStats) RecordCursor(success bool, cursor int64, rows int, at time.Time) {
	s.record(true, cursor, success, rows, at)
}

func (s *RuntimeStats) record(hasCursor bool, cursor int64, success bool, rows int, at time.Time) {
	if s == nil {
		return
	}
	if at.IsZero() {
		at = time.Now()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.started {
		s.started = true
		s.startedAt = at
	}
	var addedRows int64
	if rows > 0 {
		addedRows = int64(rows)
		s.rows += addedRows
	}
	if success {
		s.processed++
		s.lastSuccess = at
		if hasCursor && (!s.hasProcessedCursor || cursor > s.maxProcessedCursor) {
			s.maxProcessedCursor = cursor
			s.hasProcessedCursor = true
		}
	} else {
		s.failed++
	}
	ms := at.UnixMilli()
	bucketStart := ms - ((ms%rateBucketMillis)+rateBucketMillis)%rateBucketMillis
	idx := (bucketStart / rateBucketMillis) % int64(rateBucketCount)
	if idx < 0 {
		idx += int64(rateBucketCount)
	}
	b := &s.buckets[idx]
	if !b.valid || b.startMs != bucketStart {
		*b = rateBucket{valid: true, startMs: bucketStart}
	}
	if success {
		b.processed++
	}
	b.rows += addedRows
}

// Snapshot returns a consistent view of the live statistics at time.Now().
func (s *RuntimeStats) Snapshot() RuntimeStatsSnapshot {
	if s == nil {
		return RuntimeStatsSnapshot{}
	}
	return s.SnapshotAt(time.Now())
}

// SnapshotAt returns a consistent view of the live statistics at the given
// instant. Exposed for deterministic rate tests.
func (s *RuntimeStats) SnapshotAt(now time.Time) RuntimeStatsSnapshot {
	if s == nil {
		return RuntimeStatsSnapshot{}
	}
	if now.IsZero() {
		now = time.Now()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := RuntimeStatsSnapshot{
		ProcessedCursors: s.processed,
		FailedCursors:    s.failed,
		ProcessedRows:    s.rows,
	}
	if s.started {
		start := s.startedAt
		snap.StartedAt = &start
	}
	if !s.lastSuccess.IsZero() {
		ls := s.lastSuccess
		snap.LastSuccessfulProcessingAt = &ls
	}
	if s.hasProcessedCursor {
		c := s.maxProcessedCursor
		snap.ProcessedCursor = &c
	}
	if !s.started {
		return snap
	}
	elapsed := now.Sub(s.startedAt)
	if elapsed <= 0 {
		return snap
	}
	window := rateWindow
	if elapsed < window {
		window = elapsed
	}
	windowStartMs := now.Add(-window).UnixMilli()
	nowMs := now.UnixMilli()
	var p, r int64
	for i := range s.buckets {
		b := &s.buckets[i]
		if !b.valid {
			continue
		}
		bEndMs := b.startMs + rateBucketMillis
		if bEndMs <= windowStartMs || b.startMs > nowMs {
			continue
		}
		p += b.processed
		r += b.rows
	}
	sec := window.Seconds()
	if sec <= 0 {
		return snap
	}
	bps := float64(p) / sec
	rps := float64(r) / sec
	snap.BlocksPerSecond = &bps
	snap.RowsPerSecond = &rps
	return snap
}
