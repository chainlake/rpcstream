package evm_test

import (
	"encoding/json"
	"testing"

	"github.com/chainlake/rpcstream/internal/chain/evm"
)

func mustJSON(t *testing.T, raw string) any {
	t.Helper()
	var v any
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestParseReceiptsNullSafe(t *testing.T) {
	// null receipts (upstream) and "logs": null must not fail the cursor.
	receipts, logs := evm.ParseReceipts(nil)
	if len(receipts) != 0 || len(logs) != 0 {
		t.Fatalf("null input must yield empty rows")
	}
	raw := mustJSON(t, `[{
		"transactionHash":"0xabc","transactionIndex":"0x0",
		"blockHash":"0xb","blockNumber":"0x10",
		"from":"0xf","to":"0xd",
		"cumulativeGasUsed":"0x100","gasUsed":"0x50",
		"contractAddress":null,"status":"0x1",
		"effectiveGasPrice":"0x5","type":"0x2",
		"logs":null
	}]`).([]any)
	receiptRows, logRows := evm.ParseReceipts(raw)
	if len(receiptRows) != 1 || len(logRows) != 0 {
		t.Fatalf("got %d receipts %d logs", len(receiptRows), len(logRows))
	}
	r := receiptRows[0]
	if r["type"] != "receipt" || r["block_number"] != int64(16) || r["status"] != int64(1) {
		t.Fatalf("bad receipt row: %v", r)
	}
}

func TestParseReceiptsLogs(t *testing.T) {
	raw := mustJSON(t, `[{
		"transactionHash":"0xabc","transactionIndex":"0x0",
		"blockHash":"0xb","blockNumber":"0x10",
		"from":"0xf","to":"0xd","cumulativeGasUsed":"0x100","gasUsed":"0x50",
		"contractAddress":null,"status":"0x1","effectiveGasPrice":"0x5","type":"0x2",
		"logs":[{
			"logIndex":"0x0","transactionHash":"0xabc","transactionIndex":"0x0",
			"blockHash":"0xb","blockNumber":"0x10",
			"address":"0xtoken","data":"0x0000000000000000000000000000000000000000000000000000000000000064",
			"topics":["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
				"0x000000000000000000000000aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				"0x000000000000000000000000bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"],
			"removed":false
		}]
	}]`).([]any)
	receipts, logs := evm.ParseReceipts(raw)
	if len(receipts) != 1 || len(logs) != 1 {
		t.Fatalf("got %d/%d", len(receipts), len(logs))
	}
	if logs[0]["type"] != "log" || logs[0]["address"] != "0xtoken" {
		t.Fatalf("bad log row: %v", logs[0])
	}
	// ERC20 decode: 3-topic Transfer + data amount 100.
	xfers := evm.DecodeLogs(logs)
	if len(xfers) != 1 {
		t.Fatalf("want 1 transfer, got %d", len(xfers))
	}
	x := xfers[0]
	if x["transfer_type"] != "erc20" || x["amount"] != "100" {
		t.Fatalf("bad transfer: %v", x)
	}
	if x["from_address"] != "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" {
		t.Fatalf("bad from: %v", x["from_address"])
	}
	if x["to_address"] != "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" {
		t.Fatalf("bad to: %v", x["to_address"])
	}
	if x["id"] != "token_transfer_0xabc_0_0" {
		t.Fatalf("bad transfer id: %v", x["id"])
	}
}

func TestDecodeERC1155Batch(t *testing.T) {
	// TransferBatch(from, to, ids=[7,8], values=[10,20]): topics len==4 -> erc721 path
	// is NOT taken (topic0 is batch selector), batch arrays decoded from data.
	ids := "0000000000000000000000000000000000000000000000000000000000000007" +
		"0000000000000000000000000000000000000000000000000000000000000008"
	vals := "000000000000000000000000000000000000000000000000000000000000000a" +
		"0000000000000000000000000000000000000000000000000000000000000014"
	// offsets: array0 at 0x40, array1 at 0xa0 (two dynamic arrays).
	data := "0x" +
		"0000000000000000000000000000000000000000000000000000000000000040" +
		"00000000000000000000000000000000000000000000000000000000000000a0" +
		"0000000000000000000000000000000000000000000000000000000000000002" + ids +
		"0000000000000000000000000000000000000000000000000000000000000002" + vals
	log := map[string]any{
		"type": "log", "address": "0x1155", "data": data,
		"transaction_hash": "0xtx", "log_index": int64(3),
		"topics": []any{
			"0x4a39dc06d0c0d9e9a0b2f2e1a5e6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2", // batch selector prefix
			"0x0000000000000000000000001111111111111111111111111111111111111111",
			"0x0000000000000000000000002222222222222222222222222222222222222222",
			"0x0000000000000000000000003333333333333333333333333333333333333333",
		},
	}
	xfers := evm.DecodeLogs([]map[string]any{log})
	if len(xfers) != 2 {
		t.Fatalf("want 2 batch transfers, got %d", len(xfers))
	}
	if xfers[0]["token_id"] != "7" || xfers[0]["amount"] != "10" {
		t.Fatalf("bad first: %v", xfers[0])
	}
	if xfers[1]["token_id"] != "8" || xfers[1]["amount"] != "20" {
		t.Fatalf("bad second: %v", xfers[1])
	}
	if xfers[1]["transfer_index"] != 1 {
		t.Fatalf("bad transfer_index: %v", xfers[1]["transfer_index"])
	}
}

func TestParseDebugTraceNested(t *testing.T) {
	raw := mustJSON(t, `[{
		"txHash":"0xtx",
		"result":{
			"from":"0xa","to":"0xb","type":"CALL","value":"0x1","gas":"0x100","gasUsed":"0x50",
			"input":"0x","output":"0x",
			"calls":[{
				"from":"0xb","to":"0xc","type":"CALL","value":"0x0","gas":"0x50","gasUsed":"0x10",
				"input":"0x","output":"0x","calls":[]
			}]
		}
	}]`).([]any)
	rows, err := evm.ParseTracesAuto(raw, 99, "debug_trace")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("want 2 rows (root+child), got %d", len(rows))
	}
	if rows[0]["trace_id"] != "0xtx_root" {
		t.Fatalf("root id: %v", rows[0]["trace_id"])
	}
	if rows[1]["trace_id"] != "0xtx_0" || rows[1]["parent_trace_id"] != "0xtx_root" {
		t.Fatalf("child ids: %v / %v", rows[1]["trace_id"], rows[1]["parent_trace_id"])
	}
	if rows[1]["depth"] != 1 || rows[0]["depth"] != 0 {
		t.Fatalf("bad depth")
	}
	if rows[0]["trace_source"] != "geth" || rows[0]["trace_method"] != "debug_trace" {
		t.Fatalf("bad source: %v", rows[0])
	}
	if rows[0]["block_number"] != int64(99) {
		t.Fatalf("bad block_number: %v", rows[0]["block_number"])
	}
	if _, err := evm.ParseTracesAuto(raw, 99, "nope"); err == nil {
		t.Fatalf("unknown trace_type must error")
	}
}

func TestEventIDParity(t *testing.T) {
	block := evm.ParseBlock(mustJSON(t, `{"number":"0x1","hash":"0xh","transactions":[]}`).(map[string]any))
	if evm.EventID(block) != "block_0xh" {
		t.Fatalf("block id: %v", evm.EventID(block))
	}
	tx := map[string]any{"type": "transaction", "hash": "0xt", "block_hash": "0xb", "transaction_index": 3}
	if evm.EventID(tx) != "enriched_transaction_0xb_3" {
		t.Fatalf("tx id: %v", evm.EventID(tx))
	}
	lg := map[string]any{"type": "log", "transaction_hash": "0xt", "log_index": int64(0)}
	if evm.EventID(lg) != "log_0xt_0" {
		t.Fatalf("log id: %v", evm.EventID(lg))
	}
	tr := map[string]any{"type": "trace", "trace_id": "0xt_root"}
	if evm.EventID(tr) != "trace_0xt_root" {
		t.Fatalf("trace id: %v", evm.EventID(tr))
	}
	// ingest timestamp units.
	row := map[string]any{"type": "transaction", "block_timestamp": int64(1700000000)}
	ms := evm.EventTimestampMs(row)
	if ms == nil || *ms != int64(1700000000)*1000 {
		t.Fatalf("event ts ms: %v", ms)
	}
}
