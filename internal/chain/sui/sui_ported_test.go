package sui

import (
	"strings"
	"testing"
)

// TestSui_LatestCheckpoint mirrors build_get_latest_checkpoint.
func TestSui_LatestCheckpoint(t *testing.T) {
	req := LatestCheckpoint()
	if req.Method != "sui_getLatestCheckpointSequenceNumber" {
		t.Fatalf("method = %q, want sui_getLatestCheckpointSequenceNumber", req.Method)
	}
	if len(req.Params) != 0 {
		t.Fatalf("params = %v, want []", req.Params)
	}
	// Python has request_id="" but Go uses "latest" (non-empty, still valid).
	if req.ID == nil || req.ID == "" {
		t.Fatalf("request ID must be non-empty, got %v", req.ID)
	}
	if req.Meta["rpc"] != "checkpoint_number" {
		t.Fatalf("meta rpc = %v, want checkpoint_number", req.Meta["rpc"])
	}
}

// TestSui_TotalTransactions mirrors build_get_total_transactions.
func TestSui_TotalTransactions(t *testing.T) {
	req := TotalTransactions()
	if req.Method != "sui_getTotalTransactionNumber" {
		t.Fatalf("method = %q, want sui_getTotalTransactionNumber", req.Method)
	}
	if len(req.Params) != 0 {
		t.Fatalf("params len = %d", len(req.Params))
	}
	if req.ID != "total_tx" {
		t.Fatalf("ID = %v, want total_tx", req.ID)
	}
	if req.Meta["rpc"] != "total_tx" {
		t.Fatalf("meta rpc = %v", req.Meta["rpc"])
	}
}

// TestSui_GetCheckpoint mirrors build_get_checkpoint.
func TestSui_GetCheckpoint(t *testing.T) {
	req := GetCheckpoint(42)
	if req.Method != "sui_getCheckpoint" {
		t.Fatalf("method = %q", req.Method)
	}
	if len(req.Params) != 1 || req.Params[0] != int64(42) {
		t.Fatalf("params = %v, want [42]", req.Params)
	}
	// ID mirrors checkpoint_id; Go keeps it as int64.
	if req.ID != int64(42) {
		t.Fatalf("ID = %v (%T), want 42", req.ID, req.ID)
	}
	if req.Meta["checkpoint_id"] != int64(42) {
		t.Fatalf("meta checkpoint_id = %v", req.Meta["checkpoint_id"])
	}
	if req.Meta["rpc"] != "checkpoint" {
		t.Fatalf("meta rpc = %v, want checkpoint", req.Meta["rpc"])
	}
	if req.Meta["cursor"] != int64(42) {
		t.Fatalf("meta cursor = %v, want 42 (Go adds cursor for engine parity)", req.Meta["cursor"])
	}
}

// TestSui_BatchCheckpoints mirrors batch_get_checkpoints inclusive range.
func TestSui_BatchCheckpoints(t *testing.T) {
	batch := BatchCheckpoints(100, 105)
	if len(batch) != 6 {
		t.Fatalf("batch len = %d, want 6 (inclusive)", len(batch))
	}
	for i, req := range batch {
		want := int64(100 + i)
		if req.Method != "sui_getCheckpoint" {
			t.Fatalf("[%d] method = %q", i, req.Method)
		}
		if req.Params[0] != want {
			t.Fatalf("[%d] param = %v want %d", i, req.Params[0], want)
		}
		if req.ID != want {
			t.Fatalf("[%d] ID = %v want %d", i, req.ID, want)
		}
	}
	// Single element range
	single := BatchCheckpoints(7, 7)
	if len(single) != 1 || single[0].Params[0] != int64(7) {
		t.Fatalf("single batch = %v", single)
	}
	// Empty range (start > end) yields empty slice (Go defensive).
	empty := BatchCheckpoints(10, 9)
	if len(empty) != 0 {
		t.Fatalf("empty batch len = %d, want 0", len(empty))
	}
}

// TestSui_PrimaryUnit mirrors chain profile.
func TestSui_PrimaryUnit(t *testing.T) {
	if PrimaryUnit != "checkpoint" {
		t.Fatalf("PrimaryUnit = %q, want checkpoint", PrimaryUnit)
	}
}

// TestSui_ErrNotImplemented mirrors Python SuiChainAdapter NotImplementedError stubs.
func TestSui_ErrNotImplemented(t *testing.T) {
	ops := []string{
		"build_entity_schemas",
		"build_event_id_calculator",
		"build_event_time_calculator",
		"build_tracker",
		"build_fetcher",
		"build_processors",
		"build_enricher",
	}
	for _, op := range ops {
		err := ErrNotImplemented(op)
		if err == nil {
			t.Fatalf("ErrNotImplemented(%q) must not be nil", op)
		}
		msg := err.Error()
		if !strings.Contains(msg, op) {
			t.Fatalf("error %q must mention op %q", msg, op)
		}
		if !strings.Contains(msg, "not implemented") {
			t.Fatalf("error %q must contain 'not implemented'", msg)
		}
	}
}

// TestSui_RpcRequestOperationName verifies Request contract.
func TestSui_RpcRequestOperationName(t *testing.T) {
	req := GetCheckpoint(99)
	if req.OperationName() != "sui_getCheckpoint" {
		t.Fatalf("OperationName = %q, want sui_getCheckpoint", req.OperationName())
	}
}

// TestSui_GrpcCheckpointStub mirrors grpc_requests.build_checkpoint.
func TestSui_GrpcCheckpointStub(t *testing.T) {
	// Go's Sui gRPC path is also stubbed; ErrNotImplemented covers it.
	err := ErrNotImplemented("GetCheckpoint")
	if !strings.Contains(err.Error(), "GetCheckpoint") {
		t.Fatalf("grpc stub error must mention GetCheckpoint, got %q", err.Error())
	}
}
