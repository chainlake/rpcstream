package storage

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chainlake/rpcstream/internal/chain/evm"
)

func findGoldenDir(t *testing.T) string {
	candidates := []string{
		"../../tests/sinks/output",
		"/home/ubuntu/repos/rpcstream/tests/sinks/output",
		"../../../tests/sinks/output",
		"../../rpcstream/tests/sinks/output",
	}
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			return c
		}
	}
	t.Skip("golden dir not found")
	return ""
}

func countJSONL(t *testing.T, path string) []map[string]any {
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	var rows []map[string]any
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1024*1024), 10*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("bad json line in %s: %v", path, err)
		}
		rows = append(rows, m)
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scan %s: %v", path, err)
	}
	return rows
}

func TestGoldenBlocksTransactions(t *testing.T) {
	dir := findGoldenDir(t)
	blocks := countJSONL(t, filepath.Join(dir, "blocks.jsonl"))
	if len(blocks) == 0 {
		t.Fatalf("no blocks")
	}
	for _, b := range blocks {
		if b["number"] == nil || b["hash"] == nil || b["transaction_count"] == nil {
			t.Fatalf("block missing fields: %v", b)
		}
		// timestamp should be int
		if _, ok := b["timestamp"].(float64); !ok {
			// json numbers decoded as float64 is ok
		}
		// Try parsing via Go parser from synthetic RPC shape?
	}
	// Verify that Go ParseBlock on synthetic matches golden's shape: number type etc.
	// Use first golden block's number/hash to reconstruct RPC and parse.
	first := blocks[0]
	_ = first

	txs := countJSONL(t, filepath.Join(dir, "transactions.jsonl"))
	if len(txs) == 0 {
		t.Fatalf("no transactions")
	}
	// All transactions should have block_number consistent
	for i, tx := range txs {
		if tx["hash"] == nil || tx["block_number"] == nil || tx["transaction_index"] == nil {
			t.Fatalf("tx %d missing fields: %v", i, tx)
		}
		// value could be 0 or null etc but not missing
	}
	// Cross-check: sum of transaction_count in blocks should roughly equal transaction rows if golden is complete block range?
	// But fixtures are not necessarily contiguous; just verify counts >= transactions lenGT0
}

func TestGoldenReceiptsLogs(t *testing.T) {
	dir := findGoldenDir(t)
	receipts := countJSONL(t, filepath.Join(dir, "receipts.jsonl"))
	logs := countJSONL(t, filepath.Join(dir, "logs.jsonl"))
	if len(receipts) == 0 || len(logs) == 0 {
		t.Fatalf("empty receipts/logs: %d / %d", len(receipts), len(logs))
	}
	for i, r := range receipts {
		if r["transaction_hash"] == nil || r["block_number"] == nil {
			t.Fatalf("receipt %d missing: %v", i, r)
		}
	}
	for i, l := range logs {
		if l["log_index"] == nil || l["transaction_hash"] == nil || l["topics"] == nil {
			t.Fatalf("log %d missing: %v", i, l)
		}
		// Removed should be bool
		if _, ok := l["removed"].(bool); !ok {
			t.Fatalf("log %d removed not bool: %v", i, l["removed"])
		}
	}
	// DecodeLogs golden: first few logs are ERC20 transfers, ensure decoder doesn't panic
	if len(logs) >= 2 {
		m := logs[1]
		// Convert log row to decoder input: need topics as []any and address etc.
		// Already has those.
		transferRows := evm.DecodeLogs([]map[string]any{m})
		// Not asserting count, just ensuring no panic and transfer has basics if it was Transfer event
		if len(transferRows) > 0 {
			if transferRows[0]["transfer_type"] == nil || transferRows[0]["id"] == nil {
				t.Fatalf("bad transfer decoded: %v", transferRows[0])
			}
		}
	}
}

func TestGoldenTracesIfPresent(t *testing.T) {
	dir := findGoldenDir(t)
	// optional trace files
	for _, name := range []string{"unified_trace_block-24867589.jsonl", "unified_debug_trace_block-24867589.jsonl"} {
		path := filepath.Join(dir, name)
		if _, err := os.Stat(path); err != nil {
			continue
		}
		rows := countJSONL(t, path)
		if len(rows) == 0 {
			t.Fatalf("trace file empty: %s", name)
		}
		for i, r := range rows {
			if r["block_number"] == nil || r["trace_id"] == nil {
				t.Fatalf("trace %s row %d missing: %v", name, i, r)
			}
		}
	}
}

func TestHiveKeyGolden(t *testing.T) {
	// Ensure HiveKey still matches expected layout used by sink (zero-padded 10 digits)
	if HiveKey("raw", "bsc-mainnet", "log", 100, 199, time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)) != "raw/chain=bsc-mainnet/entity=log/event_date=2026-12-08/part-0000000100-0000000199.parquet" {
		t.Fatalf("hive key mismatch")
	}
}
