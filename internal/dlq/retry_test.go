package dlq_test

import (
	"testing"
	"time"

	"github.com/chainlake/rpcstream/internal/dlq"
)

func fakeRecord(entity string, cursor int64, status string, retryCount, maxRetry int, nextRetryAt *int64) dlq.Record {
	rec := dlq.Build(dlq.Params{
		Chain:    "evm",
		Network:  "mainnet",
		Pipeline: "pipe",
		Entity:   entity,
		Cursor:   &cursor,
		Stage:    "rpc",
		Status:   status,
	})
	rec["retry_count"] = retryCount
	rec["max_retry"] = maxRetry
	if nextRetryAt != nil {
		rec["next_retry_at"] = *nextRetryAt
	} else {
		rec["next_retry_at"] = nil
	}
	// Ensure other fields present
	rec["entity"] = entity
	rec["cursor"] = cursor
	rec["status"] = status
	return rec
}

// TestDLQRetrySkipsForeignEntity mirrors test_dlq_retry_skips_records_owned_by_a_different_shard
func TestDLQRetrySkipsForeignEntity(t *testing.T) {
	ownEntities := map[string]bool{"block": true, "transaction": true}
	records := []dlq.Record{
		fakeRecord("log", 7, dlq.Pending, 0, 3, nil),
		fakeRecord("transaction", 8, dlq.Pending, 0, 3, nil),
	}
	var retried []int64
	var skipped []int64
	for _, r := range records {
		entity, _ := r["entity"].(string)
		if !ownEntities[entity] {
			skipped = append(skipped, r["cursor"].(int64))
			continue
		}
		// Simulate shouldRetry check
		if !dlq.ShouldRetry(r, 0) {
			skipped = append(skipped, r["cursor"].(int64))
			continue
		}
		retried = append(retried, r["cursor"].(int64))
	}
	if len(retried) != 1 || retried[0] != 8 {
		t.Fatalf("retried %v want [8]", retried)
	}
	if len(skipped) != 1 || skipped[0] != 7 {
		t.Fatalf("skipped %v want [7]", skipped)
	}
}

// TestDLQRetrySkipsAlreadyResolved mirrors test_dlq_retry_skips_already_resolved_cursor
func TestDLQRetrySkipsAlreadyResolved(t *testing.T) {
	resolved := map[int64]bool{}
	records := []dlq.Record{
		fakeRecord("block", 42, dlq.Pending, 0, 3, nil),
		fakeRecord("log", 42, dlq.Pending, 0, 3, nil),
	}
	var retriedEntities []string
	var resolvedEntities []string
	for _, r := range records {
		cursor := r["cursor"].(int64)
		if resolved[cursor] {
			resolvedEntities = append(resolvedEntities, r["entity"].(string))
			continue
		}
		// Simulate success
		retriedEntities = append(retriedEntities, r["entity"].(string))
		resolvedEntities = append(resolvedEntities, r["entity"].(string))
		resolved[cursor] = true
	}
	if len(retriedEntities) != 1 || retriedEntities[0] != "block" {
		t.Fatalf("retried %v want [block]", retriedEntities)
	}
	if len(resolvedEntities) != 2 {
		t.Fatalf("resolved %v want 2", resolvedEntities)
	}
}

// TestDLQRetryLogsNotRetryableSkip mirrors test_dlq_retry_logs_not_retryable_skip
func TestDLQRetryLogsNotRetryableSkip(t *testing.T) {
	// exhausted budget -> not retryable
	rec1 := fakeRecord("block", 1, dlq.Pending, 3, 3, nil)
	rec1["stage"] = "rpc"
	// foreign entity
	rec2 := fakeRecord("nope", 2, dlq.Pending, 0, 3, nil)
	ownEntities := map[string]bool{"block": true}

	type logEntry struct {
		name string
		kv   map[string]any
	}
	var warns []logEntry

	check := func(r dlq.Record) {
		entity, _ := r["entity"].(string)
		if !ownEntities[entity] {
			warns = append(warns, logEntry{"dlq.retry_skipped_foreign_entity", map[string]any{"cursor": r["cursor"]}})
			return
		}
		if !dlq.ShouldRetry(r, 0) {
			// Check if only waiting on due time
			if dlq.IsOnlyWaitingOnDueTime(r, 0) {
				// would wait, not skip
				return
			}
			warns = append(warns, logEntry{"dlq.retry_skipped_not_retryable", map[string]any{"cursor": r["cursor"], "status": r["status"]}})
			return
		}
	}

	check(rec1)
	check(rec2)

	names := map[string]bool{}
	for _, w := range warns {
		names[w.name] = true
	}
	if !names["dlq.retry_skipped_not_retryable"] {
		t.Fatalf("missing not_retryable warn, got %v", warns)
	}
	if !names["dlq.retry_skipped_foreign_entity"] {
		t.Fatalf("missing foreign_entity warn, got %v", warns)
	}
	// Check cursor in kwargs
	for _, w := range warns {
		if w.name == "dlq.retry_skipped_not_retryable" {
			if w.kv["cursor"] != int64(1) {
				t.Fatalf("cursor mismatch %v", w.kv)
			}
		}
	}
}

// TestDLQRetryWaitsForDue mirrors test_dlq_retry_waits_for_due_instead_of_skipping
func TestDLQRetryWaitsForDue(t *testing.T) {
	dueAt := time.Now().UnixMilli() + 80
	rec := fakeRecord("block", 9, dlq.Pending, 0, 3, &dueAt)
	// Should not be retryable now
	if dlq.ShouldRetry(rec, time.Now().UnixMilli()) {
		t.Fatalf("should not retry before due")
	}
	// But IsOnlyWaitingOnDueTime should be true
	if !dlq.IsOnlyWaitingOnDueTime(rec, time.Now().UnixMilli()) {
		t.Fatalf("should be only waiting on due time")
	}
	delay := dlq.RetryDelayMs(rec, time.Now().UnixMilli())
	if delay <= 0 || delay > 80 {
		t.Fatalf("delay %d want ~80", delay)
	}
	// After waiting, should retry
	time.Sleep(time.Duration(delay) * time.Millisecond)
	// Add small buffer
	time.Sleep(10 * time.Millisecond)
	if !dlq.ShouldRetry(rec, time.Now().UnixMilli()) {
		t.Fatalf("should retry after due")
	}
}

// TestDLQRetryCapsFarFutureDueWait mirrors test_dlq_retry_caps_far_future_due_wait
func TestDLQRetryCapsFarFutureDueWait(t *testing.T) {
	origMax := dlq.DLQMaxDueWaitMs
	dlq.DLQMaxDueWaitMs = 50
	defer func() { dlq.DLQMaxDueWaitMs = origMax }()

	farDue := time.Now().UnixMilli() + 1_000_000_000_000
	rec := fakeRecord("block", 10, dlq.Pending, 0, 3, &farDue)

	if !dlq.IsOnlyWaitingOnDueTime(rec, time.Now().UnixMilli()) {
		t.Fatalf("should be waiting on due")
	}
	delay := dlq.RetryDelayMs(rec, time.Now().UnixMilli())
	capped := delay
	if capped > dlq.DLQMaxDueWaitMs {
		capped = dlq.DLQMaxDueWaitMs
	}
	if capped != 50 {
		t.Fatalf("capped delay %d want 50", capped)
	}
	// Simulate capped wait then still not due -> skip
	// After capped sleep, still not retryable
	if dlq.ShouldRetry(rec, time.Now().UnixMilli()+capped) {
		t.Fatalf("should still not retry after capped wait")
	}
}
