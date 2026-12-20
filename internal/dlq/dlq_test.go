package dlq_test

import (
	"testing"

	"github.com/chainlake/rpcstream/internal/dlq"
)

func ptr(n int64) *int64 { return &n }

func TestBuildAndIDDeterministic(t *testing.T) {
	p := dlq.Params{
		Chain: "bsc", Network: "mainnet", Pipeline: "p", Entity: "log",
		Cursor: ptr(7), Stage: "rpc", ErrorType: "RpcError", ErrorMessage: "boom",
		FirstSeenAt: ptr(1_000), LastAttemptAt: ptr(1_000), IngestTs: ptr(1_000),
	}
	a := dlq.Build(p)
	b := dlq.Build(p)
	if a["id"] != b["id"] {
		t.Fatalf("record id must be deterministic")
	}
	if len(a["id"].(string)) != 32 {
		t.Fatalf("id must be 32 hex chars, got %v", a["id"])
	}
	if a["kafka_partition_key"] != "bsc_log_7" {
		t.Fatalf("bad partition key: %v", a["kafka_partition_key"])
	}
	if a["status"] != dlq.Pending {
		t.Fatalf("default status pending, got %v", a["status"])
	}
}

func TestRetryBackoff(t *testing.T) {
	next := dlq.ComputeNextRetryAt(1, 1000, 10_000)
	if next != 11_000 {
		t.Fatalf("retry1: %d", next)
	}
	next = dlq.ComputeNextRetryAt(3, 1000, 10_000)
	if next != 14_000 { // 2^2 * 1000
		t.Fatalf("retry3: %d", next)
	}
	rec := dlq.Build(dlq.Params{Chain: "c", Entity: "e", Stage: "s", Status: dlq.Pending, MaxRetry: 2})
	if !dlq.ShouldRetry(rec, 0) {
		t.Fatalf("pending without due date must be retryable")
	}
	rec["status"] = dlq.Resolved
	if dlq.ShouldRetry(rec, 0) {
		t.Fatalf("resolved must not retry")
	}
}

func TestReplayFilter(t *testing.T) {
	rec := dlq.Build(dlq.Params{Chain: "bsc", Entity: "log", Stage: "rpc", Status: dlq.Pending})
	if !dlq.MatchesReplayFilter(rec, "log", "pending", "", "", "") {
		t.Fatalf("should match")
	}
	if dlq.MatchesReplayFilter(rec, "trace", "", "", "", "") {
		t.Fatalf("entity mismatch must not match")
	}
}
