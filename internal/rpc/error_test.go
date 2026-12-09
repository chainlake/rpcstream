package rpc

import (
	"testing"
)

func TestRPCSummarizesUpstreamBlockNotReady(t *testing.T) {
	err := &ResponseError{
		Method:  "eth_getBlockReceipts",
		Code:    -32603,
		Message: "upstream does not have the requested block yet",
		Data: map[string]any{
			"code": "ErrUpstreamsExhausted",
			"details": map[string]any{
				"networkId":  "evm:56",
				"projectId":  "main",
				"upstreams":  31,
				"durationMs": 2009,
			},
			"cause": []any{
				map[string]any{
					"code":    "ErrUpstreamBlockUnavailable",
					"message": "upstream does not have the requested block yet",
					"details": map[string]any{"blockNumber": 94349617, "latestBlock": 94349610, "finalizedBlock": 94349605},
				},
				map[string]any{
					"code":    "ErrUpstreamBlockUnavailable",
					"message": "upstream does not have the requested block yet",
					"details": map[string]any{"blockNumber": 94349617, "latestBlock": 94349616, "finalizedBlock": 94349605},
				},
			},
		},
		Meta: map[string]any{"cursor": 94349617},
	}
	if !err.IsUpstreamBlockNotReady() {
		t.Fatalf("should be block not ready")
	}
	if !err.IsExpectedWarning() || !IsExpectedWarning(err) {
		t.Fatalf("should be expected")
	}
	if got := err.Summary(); got != "rpc_response_error(method=eth_getBlockReceipts, code=-32603, message=upstream does not have the requested block yet, cursor=94349617)" {
		t.Fatalf("summary mismatch: %q", got)
	}
	fields := err.LogFields()
	if fields["cursor"] != 94349617 {
		t.Fatalf("cursor field")
	}
	if fields["network_id"] != "evm:56" || fields["project_id"] != "main" || fields["upstreams_total"] != 31 {
		t.Fatalf("basic fields: %v", fields)
	}
	if fields["not_ready_upstreams"] != 2 {
		t.Fatalf("not_ready count")
	}
	if fields["min_latest_cursor"] != int64(94349610) || fields["max_latest_cursor"] != int64(94349616) {
		t.Fatalf("latest cursors: %v", fields)
	}
	if SummarizeException(err) != err.Summary() {
		t.Fatalf("summarize mismatch")
	}
}

func TestRPCNonExpectedKeepsBasicFields(t *testing.T) {
	err := &ResponseError{
		Method:  "eth_blockNumber",
		Code:    -32000,
		Message: "execution reverted",
		Data:    map[string]any{},
	}
	if err.IsUpstreamBlockNotReady() || IsExpectedWarning(err) {
		t.Fatalf("should not be expected")
	}
	fields := err.LogFields()
	if len(fields) != 2 || fields["rpc_error_code"] != -32000 || fields["rpc_error_message"] != "execution reverted" {
		t.Fatalf("fields: %v", fields)
	}
}

func TestRPCUpstreamNotSyncedIsExpected(t *testing.T) {
	err := &ResponseError{
		Method:  "eth_getBlockReceipts",
		Code:    -32603,
		Message: "gave up retrying on network-level after 468.345186ms: 1 upstream not synced",
		Meta:    map[string]any{"cursor": 118376228},
		Data:    map[string]any{},
	}
	if !err.IsUpstreamNotSynced() {
		t.Fatalf("should be not synced")
	}
	if err.IsUpstreamBlockNotReady() {
		t.Fatalf("should not be block not ready")
	}
	if !err.IsExpectedWarning() {
		t.Fatalf("should be expected")
	}
}
