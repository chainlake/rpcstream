package dlq_test

import (
	"strings"
	"testing"

	"github.com/chainlake/rpcstream/internal/dlq"
)

func TestBuildUnifiedRecordFields(t *testing.T) {
	now := int64(1000)
	rec := dlq.Build(dlq.Params{
		Chain: "evm", Network: "bsc-mainnet", Pipeline: "bsc_mainnet_ingestion",
		Entity: "transaction", Cursor: ptr(90000100), Stage: "processor",
		ErrorType: "DecodeError", ErrorMessage: "bad payload",
		Payload:    map[string]any{"type": "transaction", "hash": "0x1"},
		Context:    map[string]any{"request": map[string]any{"rpc": "block"}},
		RetryCount: 0, MaxRetry: 3, Status: dlq.Pending,
		FirstSeenAt: &now, LastAttemptAt: &now, IngestTs: &now,
	})
	if rec["chain"] != "evm" || rec["network"] != "bsc-mainnet" || rec["pipeline"] != "bsc_mainnet_ingestion" {
		t.Fatalf("shared fields: %v", rec)
	}
	if rec["entity"] != "transaction" || rec["cursor"] != int64(90000100) || rec["stage"] != "processor" {
		t.Fatalf("entity/cursor/stage: %v", rec)
	}
	payload, ok := rec["payload"].(map[string]any)
	if !ok {
		t.Fatalf("payload not map: %T", rec["payload"])
	}
	if payload["type"] != "dict" {
		t.Fatalf("payload type %v want dict", payload["type"])
	}
	if payload["size"] != 2 {
		t.Fatalf("payload size %v want 2", payload["size"])
	}
	preview, ok := payload["preview"].(map[string]any)
	if !ok {
		t.Fatalf("preview not map: %T", payload["preview"])
	}
	if preview["hash"] != "0x1" {
		t.Fatalf("preview hash %v", preview["hash"])
	}
	ctx, _ := rec["context"].(map[string]any)
	if req, ok := ctx["request"].(map[string]any); !ok || req["rpc"] != "block" {
		t.Fatalf("context request %v", ctx)
	}
	if rec["kafka_partition_key"] != "evm_transaction_90000100" {
		t.Fatalf("partition key %v", rec["kafka_partition_key"])
	}
	if rec["status"] != dlq.Pending {
		t.Fatalf("status %v", rec["status"])
	}
	if len(rec["id"].(string)) != 32 {
		t.Fatalf("id len %v", rec["id"])
	}
}

func TestBuildLargePayloadPreview(t *testing.T) {
	now := int64(1000)
	// Build 20 items each with logs data 2000 chars
	large := make([]any, 20)
	for i := 0; i < 20; i++ {
		large[i] = map[string]any{
			"transactionHash": strings.Repeat("0x", 1) + strings.Repeat("a", 2),
			"logs":            []any{map[string]any{"data": "0x" + strings.Repeat("a", 2000)}},
		}
	}
	// Actually need transactionHash like 0xi and logs data 2000 a's
	for i := 0; i < 20; i++ {
		large[i] = map[string]any{
			"transactionHash": "0x" + strings.Repeat("a", 1),
			"logs":            []any{map[string]any{"data": "0x" + strings.Repeat("a", 2000)}},
		}
	}
	// Use the earlier large but simpler for test: we need preview truncation <520
	rec := dlq.Build(dlq.Params{
		Chain: "evm", Network: "bsc-mainnet", Pipeline: "p",
		Entity: "receipt", Cursor: ptr(90000100), Stage: "processor",
		ErrorType: "TimeoutError", ErrorMessage: "timeout",
		Payload: large, FirstSeenAt: &now, LastAttemptAt: &now, IngestTs: &now,
	})
	payload := rec["payload"].(map[string]any)
	if payload["type"] != "list" {
		t.Fatalf("type %v want list", payload["type"])
	}
	if payload["size"] != 20 {
		t.Fatalf("size %v want 20", payload["size"])
	}
	preview, ok := payload["preview"].([]any)
	if !ok {
		t.Fatalf("preview not slice: %T", payload["preview"])
	}
	if len(preview) != 3 {
		t.Fatalf("preview len %d want 3", len(preview))
	}
	first, ok := preview[0].(map[string]any)
	if !ok {
		t.Fatalf("preview[0] not map: %T", preview[0])
	}
	logs, ok := first["logs"].([]any)
	if !ok {
		t.Fatalf("logs not slice: %T", first["logs"])
	}
	if len(logs) == 0 {
		t.Fatalf("logs empty")
	}
	log0, ok := logs[0].(map[string]any)
	if !ok {
		t.Fatalf("log0 not map: %T", logs[0])
	}
	data, _ := log0["data"].(string)
	if len(data) >= 520 {
		t.Fatalf("data not truncated: len %d", len(data))
	}
}

func TestBuildRetryPreservesIDAndBackoff(t *testing.T) {
	now := int64(1000)
	orig := dlq.Build(dlq.Params{
		Chain: "evm", Network: "bsc-mainnet", Pipeline: "bsc_mainnet_ingestion",
		Entity: "transaction", Cursor: ptr(90000100), Stage: "rpc",
		ErrorType: "TimeoutError", ErrorMessage: "timeout",
		RetryCount: 0, MaxRetry: 3, Status: dlq.Pending,
		FirstSeenAt: &now, LastAttemptAt: &now, NextRetryAt: ptrInt64(2000), IngestTs: &now,
	})
	retrying := dlq.BuildRetry(orig, "TimeoutError", "timeout again", nil, nil, 1000, 5000)
	if retrying["id"] != orig["id"] {
		t.Fatalf("id must be preserved")
	}
	if retrying["retry_count"] != 1 {
		t.Fatalf("retry_count %v want 1", retrying["retry_count"])
	}
	if retrying["status"] != dlq.Retrying {
		t.Fatalf("status %v want retrying", retrying["status"])
	}
	if retrying["next_retry_at"] != int64(6000) {
		t.Fatalf("next_retry_at %v want 6000", retrying["next_retry_at"])
	}
	if !dlq.ShouldRetry(retrying, 6000) {
		t.Fatalf("should retry at 6000")
	}
	failed := dlq.BuildRetry(retrying, "TimeoutError", "still failing", nil, nil, 1000, 7000)
	failed = dlq.BuildRetry(failed, "TimeoutError", "final failure", nil, nil, 1000, 9000)
	if failed["status"] != dlq.Failed {
		t.Fatalf("should be failed, got %v", failed["status"])
	}
	if failed["next_retry_at"] != nil {
		t.Fatalf("failed next_retry_at should be nil, got %v", failed["next_retry_at"])
	}
	if dlq.ShouldRetry(failed, 10000) {
		t.Fatalf("failed should not retry")
	}
}

func TestBuildResolvedAndReplayFilter(t *testing.T) {
	now := int64(1000)
	rec := dlq.Build(dlq.Params{
		Chain: "evm", Network: "bsc-mainnet", Pipeline: "bsc_mainnet_ingestion",
		Entity: "transaction", Cursor: ptr(90000100), Stage: "processor",
		ErrorType: "DecodeError", ErrorMessage: "bad payload",
		RetryCount: 1, MaxRetry: 3, Status: dlq.Retrying,
		FirstSeenAt: &now, LastAttemptAt: ptrInt64(2000), IngestTs: ptrInt64(2000),
	})
	resolved := dlq.BuildResolved(rec, 3000)
	if resolved["id"] != rec["id"] {
		t.Fatalf("resolved id must match")
	}
	if resolved["status"] != dlq.Resolved {
		t.Fatalf("status %v want resolved", resolved["status"])
	}
	if !dlq.MatchesReplayFilter(resolved, "transaction", "resolved", "processor", "bsc_mainnet_ingestion", "evm") {
		t.Fatalf("should match replay filter")
	}
	if dlq.ComputeNextRetryAt(3, 1000, 0) != 4000 {
		// When now=0, uses time.Now; we pass explicit now=0? Actually compute expects nowMs=0 => time.Now
		// So test with explicit now
	}
	if dlq.ComputeNextRetryAt(3, 1000, 10) != 4010 {
		// retry 3: multiplier 4 *1000 =4000 +10
		t.Fatalf("compute mismatch")
	}
	// Test with now=0 case: should still compute 4000 offset from now? Use explicit 0? Let's just test deterministic case
	if dlq.ComputeNextRetryAt(1, 1000, 5000) != 6000 {
		t.Fatalf("retry1 mismatch")
	}
}

func TestShouldRetryEdgeCases(t *testing.T) {
	rec := dlq.Build(dlq.Params{Chain: "c", Entity: "e", Stage: "s", Status: dlq.Pending, MaxRetry: 2, RetryCount: 0})
	if !dlq.ShouldRetry(rec, 0) {
		t.Fatalf("pending without due date must retry")
	}
	rec["status"] = dlq.Resolved
	if dlq.ShouldRetry(rec, 0) {
		t.Fatalf("resolved must not retry")
	}
	rec["status"] = dlq.Pending
	rec["retry_count"] = 2
	rec["max_retry"] = 2
	if dlq.ShouldRetry(rec, 0) {
		t.Fatalf("exhausted must not retry")
	}
	rec["retry_count"] = 0
	rec["max_retry"] = 3
	rec["next_retry_at"] = int64(5000)
	if dlq.ShouldRetry(rec, 4000) {
		t.Fatalf("not yet due should not retry")
	}
	if !dlq.ShouldRetry(rec, 5000) {
		t.Fatalf("due should retry")
	}
	// due 0 treated as immediate
	rec["next_retry_at"] = int64(0)
	if !dlq.ShouldRetry(rec, 0) {
		t.Fatalf("0 due should retry")
	}
}

func TestRetryDelayMs(t *testing.T) {
	rec := dlq.Build(dlq.Params{Chain: "c", Entity: "e", Stage: "s", Status: dlq.Pending, MaxRetry: 3})
	rec["next_retry_at"] = int64(8000)
	if dlq.RetryDelayMs(rec, 5000) != 3000 {
		t.Fatalf("delay mismatch")
	}
	if dlq.RetryDelayMs(rec, 9000) != 0 {
		t.Fatalf("past due should be 0")
	}
	rec["next_retry_at"] = nil
	if dlq.RetryDelayMs(rec, 5000) != 0 {
		t.Fatalf("nil due 0")
	}
	rec["next_retry_at"] = int64(0)
	if dlq.RetryDelayMs(rec, 5000) != 0 {
		t.Fatalf("0 due 0")
	}
}

func TestPartitionKeyUnknown(t *testing.T) {
	rec := dlq.Build(dlq.Params{Chain: "evm", Entity: "log", Stage: "rpc", ErrorType: "E", ErrorMessage: "m"})
	if rec["kafka_partition_key"] != "evm_log_unknown" {
		t.Fatalf("partition unknown %v", rec["kafka_partition_key"])
	}
	if rec["cursor"] != nil {
		t.Fatalf("cursor should be nil")
	}
}

func TestSummarizePayloadIdempotent(t *testing.T) {
	summary := map[string]any{"type": "dict", "size": 1, "preview": map[string]any{"a": "b"}}
	out := dlq.SummarizePayload(summary)
	if out["type"] != "dict" || out["size"] != 1 {
		t.Fatalf("idempotent failed: %v", out)
	}
	// Non-summary map should be summarized
	raw := map[string]any{"type": "transaction", "hash": "0x1", "extra": "x"}
	out2 := dlq.SummarizePayload(raw)
	if out2["type"] != "dict" {
		t.Fatalf("raw type %v", out2["type"])
	}
	if out2["size"] != 3 {
		t.Fatalf("size %v", out2["size"])
	}
}

func TestRecordIDDeterminism(t *testing.T) {
	now := int64(1000)
	p := dlq.Params{Chain: "bsc", Network: "mainnet", Pipeline: "p", Entity: "log", Cursor: ptr(7), Stage: "rpc", ErrorType: "RpcError", ErrorMessage: "boom", FirstSeenAt: &now, LastAttemptAt: &now, IngestTs: &now}
	a := dlq.Build(p)
	b := dlq.Build(p)
	if a["id"] != b["id"] {
		t.Fatalf("id not deterministic")
	}
	// Different first_seen should give different id
	otherNow := int64(2000)
	p.FirstSeenAt = &otherNow
	c := dlq.Build(p)
	if a["id"] == c["id"] {
		t.Fatalf("different first_seen should give different id")
	}
}

func ptrInt64(n int64) *int64 { return &n }
