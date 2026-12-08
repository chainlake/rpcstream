// Package evm ports adapters/evm parsing to Go with byte-identical semantics.
//
// Batch 2 covers block + transaction (the realtime backbone). Receipt/log/
// trace land in batch 3 behind the same Processor interface.
package evm

import (
	"fmt"
	"strconv"
	"strings"
)

// HexToDec mirrors utils.hex_to_dec: nil-safe, returns nil on bad input.
func HexToDec(v any) *int64 {
	switch t := v.(type) {
	case nil:
		return nil
	case string:
		s := strings.TrimSpace(t)
		if s == "" {
			return nil
		}
		neg := false
		if strings.HasPrefix(s, "-") {
			neg = true
			s = s[1:]
		}
		s = strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X")
		if s == "" {
			z := int64(0)
			return &z
		}
		n, err := strconv.ParseInt(s, 16, 64)
		if err != nil {
			// Fall back to decimal (defensive; mirrors int(x,16) failing -> None).
			if d, err2 := strconv.ParseInt(strings.TrimSpace(t), 10, 64); err2 == nil {
				if neg {
					d = -d
				}
				return &d
			}
			return nil
		}
		if neg {
			n = -n
		}
		return &n
	case float64:
		n := int64(t)
		return &n
	case int:
		n := int64(t)
		return &n
	case int64:
		return &t
	default:
		return nil
	}
}

func hexStr(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprintf("%v", v)
}

func decVal(v *int64) any {
	if v == nil {
		return nil
	}
	return *v
}

// ParseBlock mirrors parser/parse_blocks.py.
func ParseBlock(block map[string]any) map[string]any {
	txs, _ := block["transactions"].([]any)
	return map[string]any{
		"type":              "block",
		"number":            decVal(HexToDec(block["number"])),
		"hash":              hexStr(block["hash"]),
		"parent_hash":       hexStr(block["parentHash"]),
		"nonce":             decVal(HexToDec(block["nonce"])),
		"sha3_uncles":       hexStr(block["sha3Uncles"]),
		"logs_bloom":        hexStr(block["logsBloom"]),
		"transactions_root": hexStr(block["transactionsRoot"]),
		"state_root":        hexStr(block["stateRoot"]),
		"receipts_root":     hexStr(block["receiptsRoot"]),
		"miner":             hexStr(block["miner"]),
		"difficulty":        decVal(HexToDec(block["difficulty"])),
		"total_difficulty":  decVal(HexToDec(block["totalDifficulty"])),
		"size":              decVal(HexToDec(block["size"])),
		"extra_data":        hexStr(block["extraData"]),
		"gas_limit":         decVal(HexToDec(block["gasLimit"])),
		"gas_used":          decVal(HexToDec(block["gasUsed"])),
		"timestamp":         decVal(HexToDec(block["timestamp"])),
		"transaction_count": len(txs),
		"base_fee_per_gas":  decVal(HexToDec(block["baseFeePerGas"])),
		"withdrawals_root":  hexStr(block["withdrawalsRoot"]),
		"withdrawals":       block["withdrawals"],
		"blob_gas_used":     decVal(HexToDec(block["blobGasUsed"])),
		"excess_blob_gas":   decVal(HexToDec(block["excessBlobGas"])),
	}
}

// ParseTransactions mirrors parser/parse_transactions.py.
func ParseTransactions(block map[string]any) []map[string]any {
	raw, _ := block["transactions"].([]any)
	out := make([]map[string]any, 0, len(raw))
	bnum := HexToDec(block["number"])
	bts := HexToDec(block["timestamp"])
	bhash := hexStr(block["hash"])
	for i, item := range raw {
		tx, _ := item.(map[string]any)
		if tx == nil {
			continue
		}
		out = append(out, map[string]any{
			"type":                     "transaction",
			"hash":                     hexStr(tx["hash"]),
			"block_hash":               bhash,
			"transaction_index":        i,
			"from_address":             hexStr(tx["from"]),
			"to_address":               hexStr(tx["to"]),
			"nonce":                    decVal(HexToDec(tx["nonce"])),
			"block_number":             decVal(bnum),
			"block_timestamp":          decVal(bts),
			"value":                    decVal(HexToDec(tx["value"])),
			"gas":                      decVal(HexToDec(tx["gas"])),
			"gas_price":                decVal(HexToDec(tx["gasPrice"])),
			"max_fee_per_gas":          decVal(HexToDec(tx["maxFeePerGas"])),
			"max_priority_fee_per_gas": decVal(HexToDec(tx["maxPriorityFeePerGas"])),
			"max_fee_per_blob_gas":     decVal(HexToDec(tx["maxFeePerBlobGas"])),
			"transaction_type":         decVal(HexToDec(tx["type"])),
			"chain_id":                 decVal(HexToDec(tx["chainId"])),
			"v":                        decVal(HexToDec(tx["v"])),
			"r":                        hexStr(tx["r"]),
			"s":                        hexStr(tx["s"]),
			"input":                    hexStr(tx["input"]),
			"blob_versioned_hashes":    tx["blobVersionedHashes"],
		})
	}
	return out
}

// Processors mirror adapters/evm/processors.py (batch-2 subset).
func ProcessBlock(cursor int64, value any) (map[string][]map[string]any, error) {
	block, _ := value.(map[string]any)
	if block == nil {
		return nil, fmt.Errorf("block processor: expected object for cursor %d", cursor)
	}
	return map[string][]map[string]any{"block": {ParseBlock(block)}}, nil
}

func ProcessTransaction(cursor int64, value any) (map[string][]map[string]any, error) {
	block, _ := value.(map[string]any)
	if block == nil {
		return nil, fmt.Errorf("transaction processor: expected object for cursor %d", cursor)
	}
	return map[string][]map[string]any{"transaction": ParseTransactions(block)}, nil
}

// EnrichTransactions mirrors EvmEnricher._enrich_transactions (receipt join).
// Batch 2: receipt_* fields default to nil when no receipt bundle is present,
// exactly like Python (row[f"receipt_{f}"] = receipt.get(f) -> None).
func EnrichTransactions(bundle map[string][]map[string]any) map[string][]map[string]any {
	receipts := bundle["receipt"]
	byHash := map[string]map[string]any{}
	for _, r := range receipts {
		if h, ok := r["transaction_hash"].(string); ok && h != "" {
			byHash[h] = r
		}
	}
	fields := []string{"cumulative_gas_used", "gas_used", "contract_address", "status",
		"effective_gas_price", "transaction_type", "l1_fee", "l1_gas_used",
		"l1_gas_price", "l1_fee_scalar", "blob_gas_price", "blob_gas_used"}
	txs := bundle["transaction"]
	out := make([]map[string]any, 0, len(txs))
	for _, tx := range txs {
		row := copyRow(tx)
		var rec map[string]any
		if h, ok := tx["hash"].(string); ok {
			rec = byHash[h]
		}
		for _, f := range fields {
			key := "receipt_" + f
			if rec != nil {
				row[key] = rec[f]
			} else {
				row[key] = nil
			}
		}
		out = append(out, row)
	}
	bundle["transaction"] = out
	return bundle
}

// InjectBlockContext mirrors _inject_block_context for receipt/log/token_transfer/trace.
func InjectBlockContext(bundle map[string][]map[string]any) map[string][]map[string]any {
	byNumber := map[int64]map[string]any{}
	for _, b := range bundle["block"] {
		if n, ok := toInt64(b["number"]); ok {
			byNumber[n] = b
		}
	}
	for _, entity := range []string{"receipt", "log", "token_transfer", "trace"} {
		rows := bundle[entity]
		for _, r := range rows {
			n, ok := toInt64(r["block_number"])
			if !ok {
				continue
			}
			if b, ok := byNumber[n]; ok {
				r["block_hash"] = b["hash"]
				r["block_timestamp"] = b["timestamp"]
			}
		}
	}
	return bundle
}

func copyRow(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func toInt64(v any) (int64, bool) {
	switch t := v.(type) {
	case int:
		return int64(t), true
	case int64:
		return t, true
	case float64:
		return int64(t), true
	}
	return 0, false
}
