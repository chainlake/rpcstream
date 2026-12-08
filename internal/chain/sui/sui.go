// Package sui ports adapters/sui request builders.
//
// Status mirrors Python: the JSON-RPC checkpoint flow is defined
// (sui_getLatestCheckpointSequenceNumber / sui_getCheckpoint), while
// parsing/enrichment raises not-implemented — the Sui adapter in Python is
// identically stubbed (NotImplementedError on every build_* method).
package sui

import (
	"fmt"

	"github.com/chainlake/rpcstream/internal/rpc"
)

// LatestCheckpoint mirrors build_get_latest_checkpoint.
func LatestCheckpoint() rpc.Request {
	return rpc.Request{
		Method: "sui_getLatestCheckpointSequenceNumber",
		Params: []any{}, ID: "latest",
		Meta: map[string]any{"rpc": "checkpoint_number"},
	}
}

// TotalTransactions mirrors build_get_total_transactions.
func TotalTransactions() rpc.Request {
	return rpc.Request{
		Method: "sui_getTotalTransactionNumber",
		Params: []any{}, ID: "total_tx",
		Meta: map[string]any{"rpc": "total_tx"},
	}
}

// GetCheckpoint mirrors build_get_checkpoint.
func GetCheckpoint(seq int64) rpc.Request {
	return rpc.Request{
		Method: "sui_getCheckpoint",
		Params: []any{seq}, ID: seq,
		Meta: map[string]any{"checkpoint_id": seq, "cursor": seq, "rpc": "checkpoint"},
	}
}

// BatchCheckpoints mirrors batch_get_checkpoints.
func BatchCheckpoints(start, end int64) []rpc.Request {
	out := make([]rpc.Request, 0, end-start+1)
	for i := start; i <= end; i++ {
		out = append(out, GetCheckpoint(i))
	}
	return out
}

// PrimaryUnit is the Sui cursor unit (mirror chain profile: checkpoint).
const PrimaryUnit = "checkpoint"

// ErrNotImplemented mirrors the Python SuiChainAdapter stubs.
func ErrNotImplemented(op string) error {
	return fmt.Errorf("sui chain adapter: %s is not implemented yet (mirrors Python NotImplementedError)", op)
}
