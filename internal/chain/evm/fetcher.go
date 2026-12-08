// Fetcher mirrors adapters/evm/fetcher.py EvmRpcFetcher: fan out the minimal
// RPC set for the requested entities and merge results deterministically.
package evm

import (
	"context"
	"fmt"

	"github.com/chainlake/rpcstream/internal/rpc"
)

// FetchBlock fetches {block, transaction} via a single eth_getBlockByNumber(full=true)
// or {block} only, then runs the matching processors.
func FetchBlock(ctx context.Context, s *rpc.Scheduler, cursor int64, entities []string) (map[string][]map[string]any, rpc.PhaseStat, error) {
	needTx := contains(entities, "transaction")
	needBlock := contains(entities, "block")
	if !needTx && !needBlock {
		return map[string][]map[string]any{}, rpc.PhaseStat{}, nil
	}
	fullTx := needTx
	res, errRes := s.Submit(ctx, rpc.GetBlockByNumber(cursor, fullTx))
	if errRes != nil {
		return nil, rpc.PhaseStat{}, errRes
	}
	block, _ := res.Value.(map[string]any)
	if block == nil {
		return nil, rpc.PhaseStat{}, fmt.Errorf("eth_getBlockByNumber returned non-object for %d", cursor)
	}
	stat := rpc.PhaseStat{RPCRequests: 1, RPCMs: res.LatencyMs, RPCQueueMs: res.QueueMs}
	bundle := map[string][]map[string]any{}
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
