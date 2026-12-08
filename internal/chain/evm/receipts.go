// Receipts + logs flatten. Mirrors parser/parse_receipts_logs.py.
//
// eth_getBlockReceipts returns null (not []) for blocks without transactions
// on some upstreams; some receipts carry "logs": null. Both are treated as
// empty, never failing the whole cursor.
package evm

// ParseReceipts flattens eth_getBlockReceipts into receipt + log rows.
func ParseReceipts(receipts []any) (receiptRows, logRows []map[string]any) {
	receiptRows = []map[string]any{}
	logRows = []map[string]any{}
	for _, item := range receipts {
		r, _ := item.(map[string]any)
		if r == nil {
			continue
		}
		blockNumber := decVal(HexToDec(r["blockNumber"]))
		blockHash := hexStr(r["blockHash"])
		receiptRows = append(receiptRows, map[string]any{
			"type":                "receipt",
			"transaction_hash":    hexStr(r["transactionHash"]),
			"transaction_index":   decVal(HexToDec(r["transactionIndex"])),
			"block_hash":          blockHash,
			"block_number":        blockNumber,
			"from_address":        hexStr(r["from"]),
			"to_address":          hexStr(r["to"]),
			"cumulative_gas_used": decVal(HexToDec(r["cumulativeGasUsed"])),
			"gas_used":            decVal(HexToDec(r["gasUsed"])),
			"contract_address":    strOrNil(r["contractAddress"]),
			"status":              decVal(HexToDec(r["status"])),
			"effective_gas_price": decVal(HexToDec(r["effectiveGasPrice"])),
			"transaction_type":    decVal(HexToDec(r["type"])),
			"l1_fee":              decVal(HexToDec(r["l1Fee"])),
			"l1_gas_used":         decVal(HexToDec(r["l1GasUsed"])),
			"l1_gas_price":        decVal(HexToDec(r["l1GasPrice"])),
			"l1_fee_scalar":       strOrNil(r["l1FeeScalar"]),
			"blob_gas_price":      decVal(HexToDec(r["blobGasPrice"])),
			"blob_gas_used":       decVal(HexToDec(r["blobGasUsed"])),
		})
		logs, _ := r["logs"].([]any)
		for _, litem := range logs {
			l, _ := litem.(map[string]any)
			if l == nil {
				continue
			}
			topics := strSlice(l["topics"])
			logRows = append(logRows, map[string]any{
				"type":              "log",
				"log_index":         decVal(HexToDec(l["logIndex"])),
				"transaction_hash":  hexStr(l["transactionHash"]),
				"transaction_index": decVal(HexToDec(l["transactionIndex"])),
				"block_hash":        hexStr(l["blockHash"]),
				"block_number":      decVal(HexToDec(l["blockNumber"])),
				"address":           hexStr(l["address"]),
				"data":              hexStr(l["data"]),
				"topics":            topics,
				"removed":           boolOr(l["removed"], false),
			})
		}
	}
	return receiptRows, logRows
}

func strOrNil(v any) any {
	if v == nil {
		return nil
	}
	if s, ok := v.(string); ok {
		return s
	}
	return hexStr(v)
}

func strSlice(v any) []string {
	arr, _ := v.([]any)
	out := make([]string, 0, len(arr))
	for _, item := range arr {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func boolOr(v any, d bool) bool {
	if b, ok := v.(bool); ok {
		return b
	}
	return d
}
