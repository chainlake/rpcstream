// Fetcher mirrors adapters/evm/fetcher.py EvmRpcFetcher: fan out the minimal
// RPC set for the requested entities and merge results deterministically.
//
// Request sharing (mirrors Python):
//
//	transaction+block -> one eth_getBlockByNumber(full=true)
//	block only        -> one eth_getBlockByNumber(full=false)
//	receipt/log       -> + eth_getBlockReceipts (block context auto-included)
//	trace             -> + debug_traceBlockByNumber
package evm

import (
	"context"
	"fmt"

	"github.com/chainlake/rpcstream/internal/rpc"
)

// FetchBlock fetches {block, transaction} via a single eth_getBlockByNumber(full=true)
// or {block} only, then runs the matching processors.
func FetchBlock(ctx context.Context, s *rpc.Scheduler, cursor int64, entities []string) (map[string][]map[string]any, rpc.PhaseStat, error) {
	return Fetch(ctx, s, cursor, entities)
}

// Fetch is the full-entity entry point.
func Fetch(ctx context.Context, s *rpc.Scheduler, cursor int64, entities []string) (map[string][]map[string]any, rpc.PhaseStat, error) {
	needTx := contains(entities, "transaction")
	needBlock := contains(entities, "block")
	needReceipt := contains(entities, "receipt")
	needLog := contains(entities, "log")
	needTrace := contains(entities, "trace")

	if !needTx && !needBlock && !needReceipt && !needLog && !needTrace {
		return map[string][]map[string]any{}, rpc.PhaseStat{}, nil
	}

	var stat rpc.PhaseStat
	bundle := map[string][]map[string]any{}

	// Block (+tx) fetch. Receipt/log imply block context.
	fullTx := needTx
	if needTx || needBlock || needReceipt || needLog {
		res, errRes := s.Submit(ctx, rpc.GetBlockByNumber(cursor, fullTx))
		if errRes != nil {
			return nil, stat, errRes
		}
		stat.RPCRequests++
		stat.RPCMs += res.LatencyMs
		stat.RPCQueueMs += res.QueueMs
		block, _ := res.Value.(map[string]any)
		if block == nil {
			return nil, stat, fmt.Errorf("eth_getBlockByNumber returned non-object for %d", cursor)
		}
		if needBlock {
			b, err := ProcessBlock(cursor, block)
			if err != nil {
				return nil, stat, err
			}
			mergeBundle(bundle, b)
		}
		if needTx {
			t, err := ProcessTransaction(cursor, block)
			if err != nil {
				return nil, stat, err
			}
			mergeBundle(bundle, t)
		}
	}

	// Receipts + logs.
	if needReceipt || needLog {
		res, errRes := s.Submit(ctx, rpc.GetBlockReceipts(cursor))
		if errRes != nil {
			return nil, stat, errRes
		}
		stat.RPCRequests++
		stat.RPCMs += res.LatencyMs
		stat.RPCQueueMs += res.QueueMs
		raw, _ := res.Value.([]any) // null -> nil -> treated as empty
		receipts, logs := ParseReceipts(raw)
		if needReceipt {
			bundle["receipt"] = append(bundle["receipt"], receipts...)
		}
		if needLog {
			bundle["log"] = append(bundle["log"], logs...)
		}
	}

	// Traces (geth callTracer, mirrors build_debug_trace_block).
	if needTrace {
		res, errRes := s.Submit(ctx, rpc.DebugTraceBlock(cursor))
		if errRes != nil {
			return nil, stat, errRes
		}
		stat.RPCRequests++
		stat.RPCMs += res.LatencyMs
		stat.RPCQueueMs += res.QueueMs
		raw, _ := res.Value.([]any)
		traces, err := ParseTracesAuto(raw, cursor, "debug_trace")
		if err != nil {
			return nil, stat, err
		}
		bundle["trace"] = append(bundle["trace"], traces...)
	}

	if len(bundle["log"]) > 0 && (contains(entities, "token_transfer")) {
		bundle["token_transfer"] = append(bundle["token_transfer"], DecodeLogs(bundle["log"])...)
	}

	EnrichTransactions(bundle)
	InjectBlockContext(bundle)
	return bundle, stat, nil
}

func contains(list []string, v string) bool {
	for _, e := range list {
		if e == v {
			return true
		}
	}
	return false
}

func mergeBundle(dst, src map[string][]map[string]any) {
	for k, rows := range src {
		dst[k] = append(dst[k], rows...)
	}
}
