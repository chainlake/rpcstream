package runner

import (
	"sync"
	"time"
)

const (
	// 60 seconds spans several typical EVM block intervals and avoids the
	// artificial zero-rate gaps a 10-second window produces on 12s blocks.
	rateWindow       = 60 * time.Second
	rateBucketMillis = 1000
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
	offsetMs  int64 // bucket start offset since startedAt, aligned to rateBucketMillis
	processed int64
	rows      int64
}

// RuntimeStats is a goroutine-safe accumulator for live ingestion counters
// and a sliding-window throughput estimate. Rates are computed from per-bucket
// counts within the last rateWindow (60s, 1s buckets), never from lifetime
// totals / uptime. During warm-up (<60s elapsed) the actual elapsed duration is
// used as the denominator.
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

// Start marks the beginning of a run/session and resets counters and the
// sliding rate window. It is safe to call again for a runtime restart.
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
	s.processed = 0
	s.failed = 0
	s.rows = 0
	s.lastSuccess = time.Time{}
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
	offsetMs := at.Sub(s.startedAt).Milliseconds()
	bucketStart := floorDiv(offsetMs, rateBucketMillis) * rateBucketMillis
	idx := floorDiv(bucketStart, rateBucketMillis) % int64(rateBucketCount)
	if idx < 0 {
		idx += int64(rateBucketCount)
	}
	b := &s.buckets[idx]
	if !b.valid || b.offsetMs != bucketStart {
		*b = rateBucket{valid: true, offsetMs: bucketStart}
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
	fullWindow := elapsed >= rateWindow
	if elapsed < window {
		window = elapsed
	}
	elapsedMs := elapsed.Milliseconds()
	windowStartOffsetMs := elapsedMs - window.Milliseconds()
	var p, r int64
	for i := range s.buckets {
		b := &s.buckets[i]
		if !b.valid || b.offsetMs < 0 || b.offsetMs > elapsedMs {
			continue
		}
		if fullWindow && b.offsetMs <= windowStartOffsetMs {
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

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}
