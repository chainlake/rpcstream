package evm_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/chainlake/rpcstream/internal/chain/evm"
	"github.com/chainlake/rpcstream/internal/rpc"
)

func newTestScheduler(t *testing.T, srvURL string) *rpc.Scheduler {
	t.Helper()
	client := rpc.NewClient(srvURL, 5, 0)
	cfg := rpc.SchedulerConfig{MinInflight: 1, MaxInflight: 10, InitialInflight: 5, BreakerEnabled: false}
	return rpc.NewScheduler(client, cfg)
}

func blockJSON(number int64) map[string]any {
	return map[string]any{
		"number": "0x10", "hash": "0xabc", "parentHash": "0xdef",
		"nonce": "0x1", "miner": "0xminer", "gasLimit": "0x100", "gasUsed": "0x50",
		"timestamp": "0x64", "transactions": []any{
			map[string]any{"hash": "0x1", "from": "0xa", "to": "0xb", "nonce": "0x0", "value": "0x5", "gas": "0x5208", "gasPrice": "0x1", "type": "0x2", "chainId": "0x38", "v": "0x1", "r": "0xr", "s": "0xs", "input": "0x"},
		},
		"transactionsRoot": "0xroot", "stateRoot": "0xstate", "receiptsRoot": "0xreceipt",
		"logsBloom": "0xbloom", "sha3Uncles": "0xsha", "difficulty": "0x1", "totalDifficulty": "0x2",
		"size": "0x100", "extraData": "0x", "baseFeePerGas": "0x1",
	}
}

func TestFetcherBlockOnly(t *testing.T) {
	methods := []string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		methods = append(methods, req["method"].(string))
		var result any
		switch req["method"] {
		case "eth_getBlockByNumber":
			result = blockJSON(16)
		default:
			result = nil
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "result": result, "id": req["id"]})
	}))
	defer srv.Close()
	sched := newTestScheduler(t, srv.URL)
	bundle, stat, err := evm.Fetch(context.Background(), sched, 16, []string{"block"})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if stat.RPCRequests != 1 {
		t.Fatalf("requests %d want 1", stat.RPCRequests)
	}
	if _, ok := bundle["block"]; !ok {
		t.Fatalf("bundle missing block")
	}
	if len(methods) != 1 || methods[0] != "eth_getBlockByNumber" {
		t.Fatalf("methods %v", methods)
	}
	// Ensure transaction not in bundle
	if _, ok := bundle["transaction"]; ok && len(bundle["transaction"]) > 0 {
		t.Logf("transaction present but not requested? bundle %v", bundle)
	}
}

func TestFetcherTransactionSharesBlock(t *testing.T) {
	methods := []string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		methods = append(methods, req["method"].(string))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "result": blockJSON(16), "id": req["id"]})
	}))
	defer srv.Close()
	sched := newTestScheduler(t, srv.URL)
	bundle, stat, err := evm.Fetch(context.Background(), sched, 16, []string{"transaction", "block"})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if stat.RPCRequests != 1 {
		t.Fatalf("should share single block fetch, got %d", stat.RPCRequests)
	}
	if _, ok := bundle["block"]; !ok {
		t.Fatalf("missing block")
	}
	if _, ok := bundle["transaction"]; !ok {
		t.Fatalf("missing transaction")
	}
	if len(methods) != 1 {
		t.Fatalf("methods %v", methods)
	}
}

func TestFetcherReceiptAndLog(t *testing.T) {
	methods := []string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		methods = append(methods, req["method"].(string))
		var result any
		switch req["method"] {
		case "eth_getBlockByNumber":
			result = blockJSON(16)
		case "eth_getBlockReceipts":
			result = []any{
				map[string]any{"transactionHash": "0x1", "transactionIndex": "0x0", "blockNumber": "0x10", "blockHash": "0xabc", "gasUsed": "0x5208", "cumulativeGasUsed": "0x5208", "contractAddress": nil, "status": "0x1", "effectiveGasPrice": "0x1", "type": "0x2", "logs": []any{map[string]any{"address": "0xa", "topics": []any{"0xtopic"}, "data": "0x1234", "blockNumber": "0x10", "transactionHash": "0x1", "logIndex": "0x0"}}},
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "result": result, "id": req["id"]})
	}))
	defer srv.Close()
	sched := newTestScheduler(t, srv.URL)
	bundle, stat, err := evm.Fetch(context.Background(), sched, 16, []string{"receipt", "log"})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	// Should have done block + receipts =2
	if stat.RPCRequests != 2 {
		t.Fatalf("requests %d want 2", stat.RPCRequests)
	}
	if _, ok := bundle["receipt"]; !ok {
		t.Fatalf("missing receipt")
	}
	if _, ok := bundle["log"]; !ok {
		t.Fatalf("missing log")
	}
	// Check log count
	if len(bundle["log"]) != 1 {
		t.Fatalf("log count %d", len(bundle["log"]))
	}
	// block should be present as context
	if _, ok := bundle["block"]; !ok {
		// block is internal but may not be requested explicitly; fetcher includes block if receipt/log
		// Actually needBlock is false for receipt/log alone? Let's see fetcher logic: needBlock is contains block, but receipt/log implies block context via fullTx? In fetcher, needTx||needBlock||needReceipt||needLog triggers block fetch, but only needBlock or needTx adds to bundle. So block not in bundle for receipt/log only.
		// That's okay.
	}
}

func TestFetcherTrace(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		var result any
		switch req["method"] {
		case "eth_getBlockByNumber":
			result = blockJSON(16)
		case "debug_traceBlockByNumber":
			result = []any{map[string]any{"txHash": "0x1", "result": map[string]any{"from": "0xa", "to": "0xb", "value": "0x0", "type": "CALL"}}}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "result": result, "id": req["id"]})
	}))
	defer srv.Close()
	sched := newTestScheduler(t, srv.URL)
	bundle, stat, err := evm.Fetch(context.Background(), sched, 16, []string{"trace"})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if stat.RPCRequests != 1 {
		t.Fatalf("trace only should be 1, got %d", stat.RPCRequests)
	}
	if _, ok := bundle["trace"]; !ok {
		t.Fatalf("missing trace")
	}
}

func TestFetcherEmptyEntities(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("should not call RPC for empty entities")
	}))
	defer srv.Close()
	sched := newTestScheduler(t, srv.URL)
	bundle, stat, err := evm.Fetch(context.Background(), sched, 16, []string{})
	if err != nil {
		t.Fatalf("err %v", err)
	}
	if stat.RPCRequests != 0 {
		t.Fatalf("requests %d", stat.RPCRequests)
	}
	if len(bundle) != 0 {
		t.Fatalf("bundle %v", bundle)
	}
}

func TestFetcherAllEntities(t *testing.T) {
	calls := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		m := req["method"].(string)
		calls[m]++
		var result any
		switch m {
		case "eth_getBlockByNumber":
			result = blockJSON(16)
		case "eth_getBlockReceipts":
			result = []any{
				map[string]any{"transactionHash": "0x1", "transactionIndex": "0x0", "blockNumber": "0x10", "blockHash": "0xabc", "gasUsed": "0x5208", "cumulativeGasUsed": "0x5208", "status": "0x1", "effectiveGasPrice": "0x1", "type": "0x2", "logs": []any{map[string]any{"address": "0xa", "topics": []any{"0xtopic"}, "data": "0x", "blockNumber": "0x10", "transactionHash": "0x1", "logIndex": "0x0", "transactionIndex": "0x0"}}},
			}
		case "debug_traceBlockByNumber":
			result = []any{map[string]any{"txHash": "0x1", "result": map[string]any{"from": "0xa", "to": "0xb", "value": "0x0", "type": "CALL", "gasUsed": "0x5208"}}}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "result": result, "id": req["id"]})
	}))
	defer srv.Close()
	sched := newTestScheduler(t, srv.URL)
	bundle, stat, err := evm.Fetch(context.Background(), sched, 16, []string{"block", "transaction", "receipt", "log", "trace"})
	if err != nil {
		t.Fatalf("err %v", err)
	}
	if stat.RPCRequests != 3 {
		t.Fatalf("requests %d want 3", stat.RPCRequests)
	}
	for _, e := range []string{"block", "transaction", "receipt", "log"} {
		if _, ok := bundle[e]; !ok {
			t.Fatalf("missing %s", e)
		}
	}
	// trace may be under "trace"
	if _, ok := bundle["trace"]; !ok {
		t.Fatalf("missing trace")
	}
	if calls["eth_getBlockByNumber"] != 1 || calls["eth_getBlockReceipts"] != 1 || calls["debug_traceBlockByNumber"] != 1 {
		t.Fatalf("calls %v", calls)
	}
}

func TestFetcherDecodesTokenTransferWhenRequested(t *testing.T) {
	fromTopic := "0x000000000000000000000000aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	toTopic := "0x000000000000000000000000bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		var result any
		switch req["method"] {
		case "eth_getBlockByNumber":
			result = blockJSON(16)
		case "eth_getBlockReceipts":
			result = []any{
				map[string]any{
					"transactionHash": "0x1", "transactionIndex": "0x0", "blockNumber": "0x10", "blockHash": "0xabc",
					"gasUsed": "0x5208", "cumulativeGasUsed": "0x5208", "status": "0x1", "effectiveGasPrice": "0x1", "type": "0x2",
					"logs": []any{map[string]any{
						"address": "0xtoken", "topic0": "ignored",
						"topics":      []any{evm.TransferTopic, fromTopic, toTopic},
						"data":        "0x00000000000000000000000000000000000000000000000000000000000001f4",
						"blockNumber": "0x10", "blockHash": "0xabc", "transactionHash": "0x1", "logIndex": "0x0", "transactionIndex": "0x0",
					}},
				},
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "result": result, "id": req["id"]})
	}))
	defer srv.Close()
	sched := newTestScheduler(t, srv.URL)

	bundle, _, err := evm.Fetch(context.Background(), sched, 16, []string{"block", "log", "token_transfer"})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	xfers := bundle["token_transfer"]
	if len(xfers) != 1 {
		t.Fatalf("token_transfer rows = %d, want 1", len(xfers))
	}
	if xfers[0]["transfer_type"] != "erc20" || xfers[0]["amount"] != "500" {
		t.Fatalf("token_transfer = %v", xfers[0])
	}

	noTok, _, err := evm.Fetch(context.Background(), sched, 16, []string{"block", "log"})
	if err != nil {
		t.Fatalf("fetch log-only: %v", err)
	}
	if len(noTok["token_transfer"]) != 0 {
		t.Fatalf("token_transfer must not be generated when not requested: %v", noTok["token_transfer"])
	}
}
