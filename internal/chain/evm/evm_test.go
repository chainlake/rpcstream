package evm_test

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/chainlake/rpcstream/internal/chain/evm"
)

func loadFixture(t *testing.T, name string) map[string]any {
	t.Helper()
	// Prefer repo-local fixture if present; else use inline minimal block.
	paths := []string{
		"../../../../tests/fixtures/" + name,
		"/home/ubuntu/repos/rpcstream/tests/fixtures/" + name,
	}
	for _, p := range paths {
		if data, err := os.ReadFile(p); err == nil {
			var v map[string]any
			if err := json.Unmarshal(data, &v); err == nil {
				return v
			}
		}
	}
	// Inline golden: BSC-style block with 2 txs (deterministic parity check).
	raw := `{"number":"0x10","hash":"0xabc","parentHash":"0xdef","nonce":"0x1","miner":"0xminer",
"gasLimit":"0x100","gasUsed":"0x50","timestamp":"0x64","transactions":[
{"hash":"0x1","from":"0xa","to":"0xb","nonce":"0x0","value":"0x5","gas":"0x5208","gasPrice":"0x1","type":"0x2","chainId":"0x38","v":"0x1","r":"0xr","s":"0xs","input":"0x"},
{"hash":"0x2","from":"0xc","to":null,"nonce":"0x1","value":"0x0","gas":"0x5208","gasPrice":"0x2","type":"0x2","chainId":"0x38","v":"0x0","r":"0xr2","s":"0xs2","input":"0x00"}]}`
	var v map[string]any
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestParseBlockNumber(t *testing.T) {
	block := loadFixture(t, "block.json")
	row := evm.ParseBlock(block)
	if row["number"] != int64(16) {
		t.Fatalf("block number = %v, want 16", row["number"])
	}
	if row["hash"] != "0xabc" {
		t.Fatalf("hash = %v", row["hash"])
	}
	if row["transaction_count"] != 2 {
		t.Fatalf("tx count = %v", row["transaction_count"])
	}
}

func TestParseTransactionsEnrich(t *testing.T) {
	block := loadFixture(t, "block.json")
	txs := evm.ParseTransactions(block)
	if len(txs) != 2 {
		t.Fatalf("txs = %d, want 2", len(txs))
	}
	if txs[0]["block_number"] != int64(16) {
		t.Fatalf("block_number = %v", txs[0]["block_number"])
	}
	bundle := map[string][]map[string]any{"transaction": txs, "block": {evm.ParseBlock(block)}}
	evm.EnrichTransactions(bundle)
	// No receipts: receipt_* must exist and be nil (Python parity).
	if _, ok := bundle["transaction"][0]["receipt_status"]; !ok {
		t.Fatalf("receipt_status key must exist (nil) for parity")
	}
	evm.InjectBlockContext(bundle)
}
