package dlq

import "time"

// DLQMaxDueWaitMs caps waiting for a future next_retry_at.
// Mirrors dlq_retry.DLQ_MAX_DUE_WAIT_MS (60s default).
var DLQMaxDueWaitMs int64 = 60_000

// IsOnlyWaitingOnDueTime mirrors _is_only_waiting_on_due_time.
// True when record is retryable except next_retry_at is in the future.
func IsOnlyWaitingOnDueTime(rec Record, nowMs int64) bool {
	status, _ := rec["status"].(string)
	if status != Pending && status != Retrying {
		return false
	}
	retryCount := toInt(rec["retry_count"])
	maxRetry := toInt(rec["max_retry"])
	if retryCount >= maxRetry {
		return false
	}
	due, ok := rec["next_retry_at"]
	if !ok || due == nil {
		return false
	}
	if toInt64(due) == 0 {
		return false
	}
	if nowMs == 0 {
		nowMs = time.Now().UnixMilli()
	}
	return toInt64(due) > nowMs
}

// ShouldRetryRecord is an alias for ShouldRetry with current time.
func ShouldRetryRecord(rec Record) bool { return ShouldRetry(rec, 0) }
