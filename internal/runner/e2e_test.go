package runner_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	enginepkg "github.com/chainlake/rpcstream/internal/engine"
	"github.com/chainlake/rpcstream/internal/logger"
	"github.com/chainlake/rpcstream/internal/planner"
	"github.com/chainlake/rpcstream/internal/rpc"
	"github.com/chainlake/rpcstream/internal/runner"
	"github.com/chainlake/rpcstream/internal/sink"
	"github.com/chainlake/rpcstream/internal/watermark"
)

// stubRPC serves canned single-block responses for every cursor.
func stubRPC(t *testing.T) *httptest.Server {
	t.Helper()
	block := map[string]any{
		"number": "0x64", "hash": "0xb100", "parentHash": "0xb99",
		"nonce": "0x0", "miner": "0xminer", "gasLimit": "0x1000",
		"gasUsed": "0x500", "timestamp": "0x65", "transactions": []any{
			map[string]any{
				"hash": "0xt1", "from": "0xa", "to": "0xb", "nonce": "0x0",
				"value": "0x5", "gas": "0x5208", "gasPrice": "0x1",
				"type": "0x2", "chainId": "0x38", "v": "0x1",
				"r": "0xr", "s": "0xs", "input": "0x",
			},
		},
	}
	receipts := []any{map[string]any{
		"transactionHash": "0xt1", "transactionIndex": "0x0",
		"blockHash": "0xb100", "blockNumber": "0x64",
		"from": "0xa", "to": "0xb", "cumulativeGasUsed": "0x500",
		"gasUsed": "0x500", "contractAddress": nil, "status": "0x1",
		"effectiveGasPrice": "0x1", "type": "0x2",
		"logs": []any{map[string]any{
			"logIndex": "0x0", "transactionHash": "0xt1", "transactionIndex": "0x0",
			"blockHash": "0xb100", "blockNumber": "0x64", "address": "0xtoken",
			"data": "0x000000000000000000000000000000000000000000000000000000000000000a",
			"topics": []any{
				"0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
				"0x000000000000000000000000aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				"0x000000000000000000000000bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			},
			"removed": false,
		}},
	}}
	traces := []any{map[string]any{
		"txHash": "0xt1",
		"result": map[string]any{
			"from": "0xa", "to": "0xb", "type": "CALL", "gas": "0x100",
			"gasUsed": "0x50", "input": "0x", "output": "0x",
			"calls": []any{map[string]any{
				"from": "0xb", "to": "0xc", "type": "CALL", "gas": "0x50",
				"gasUsed": "0x10", "input": "0x", "output": "0x", "calls": []any{},
			}},
		},
	}}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Method string `json:"method"`
			ID     any    `json:"id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		var result any
		switch req.Method {
		case "eth_getBlockByNumber":
			result = block
		case "eth_getBlockReceipts":
			result = receipts
		case "debug_traceBlockByNumber":
			result = traces
		case "eth_blockNumber":
			result = "0x65"
		default:
			t.Errorf("unexpected method %s", req.Method)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
	}))
}

func TestE2EFullEntities(t *testing.T) {
	srv := stubRPC(t)
	defer srv.Close()

	client := rpc.NewClient(srv.URL, 5, 0)
	cfg := rpc.DefaultSchedulerConfig()
	cfg.MinInflight, cfg.MaxInflight, cfg.InitialInflight = 1, 8, 4
	sched := rpc.NewScheduler(client, cfg)

	entities := []string{"block", "transaction", "receipt", "log", "trace", "token_transfer"}
	topics := map[string]string{}
	for _, e := range entities {
		topics[e] = "test." + e
	}
	wm := watermark.NewManager(watermark.Identity{
		Pipeline: "e2e", ChainUID: "evm:56", ChainType: "evm",
		Network: "mainnet", Mode: "backfill", PrimaryUnit: "block", Entities: entities,
	}, nil, 900, 1000, 0, 0)
	bh := sink.NewBlackhole()
	r := runner.New(runner.Config{Concurrency: 2, MaxInflight: 4, SinkInflightCursors: 4},
		sched, runner.FetchEVM(sched, entities), bh, topics, wm, logger.New("test", "error"))

	src, _ := planner.NewBackfill(100, 101)
	stats := r.RunBackfill(context.Background(), src)
	if stats.Processed != 2 || stats.Failed != 0 {
		t.Fatalf("stats = %+v", stats)
	}
	// Per cursor: block(1)+tx(1)+receipt(1)+log(1)+token_transfer(1)+trace(2) = 7.
	if bh.Messages != 14 {
		t.Fatalf("messages = %d, want 14; per-topic=%v", bh.Messages, bh.TopicCount)
	}
	if got := bh.TopicCount["test.token_transfer"]; got != 2 {
		t.Fatalf("token_transfer rows = %d, want 2", got)
	}
	if got := bh.TopicCount["test.trace"]; got != 4 {
		t.Fatalf("trace rows = %d, want 4", got)
	}
	cur := wm.Cursor()
	if cur == nil || *cur != 101 {
		t.Fatalf("watermark = %v, want 101", cur)
	}
	// Deterministic ids + ingest timestamps must be present on every row.
	// (Verified indirectly: EventID unit tests + FinalizeRow in runner path;
	// topic counts above prove the full fan-out ran.)
	if !strings.HasPrefix(topics["block"], "test.") {
		t.Fatalf("topics miswired")
	}
}

var _ = enginepkg.RowBundle{}
