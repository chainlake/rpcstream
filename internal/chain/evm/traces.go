// Trace parsers. Mirrors parser/parse_traces.py (trace_block + debug_traceBlockByNumber).
package evm

import (
	"fmt"
	"strings"
)

// BuildTraceID mirrors build_trace_id: root call gets "<tx>_root".
func BuildTraceID(txHash string, traceAddress []int) string {
	if len(traceAddress) == 0 {
		return txHash + "_root"
	}
	parts := make([]string, len(traceAddress))
	for i, n := range traceAddress {
		parts[i] = fmt.Sprintf("%d", n)
	}
	return txHash + "_" + strings.Join(parts, "_")
}

// ParseTraceBlock flattens OpenEthereum `trace_block` output.
func ParseTraceBlock(traces []any, blockNumber int64) []map[string]any {
	rows := []map[string]any{}
	for _, item := range traces {
		t, _ := item.(map[string]any)
		if t == nil {
			continue
		}
		action, _ := t["action"].(map[string]any)
		if action == nil {
			action = map[string]any{}
		}
		result, _ := t["result"].(map[string]any)
		if result == nil {
			result = map[string]any{} // result None is NORMAL
		}
		addr := intSlice(t["traceAddress"])
		txHash := hexStr(t["transactionHash"])
		traceID := BuildTraceID(txHash, addr)
		var parentID any
		if len(addr) > 0 {
			parentID = BuildTraceID(txHash, addr[:len(addr)-1])
		}
		rows = append(rows, map[string]any{
			"type":             "trace",
			"block_number":     blockNumber,
			"transaction_hash": txHash,
			"trace_id":         traceID,
			"parent_trace_id":  parentID,
			"trace_index":      t["transactionPosition"],
			"from_address":     strOrNil(action["from"]),
			"to_address":       strOrNil(action["to"]),
			"value":            decVal(HexToDec(action["value"])),
			"input":            strOrNil(action["input"]),
			"output":           strOrNil(result["output"]),
			"call_type":        strOrNil(action["callType"]),
			"trace_type":       strOrNil(t["type"]),
			"status":           strOrNil(result["status"]),
			"error":            strOrNil(t["error"]),
			"gas":              decVal(HexToDec(action["gas"])),
			"gas_used":         decVal(HexToDec(result["gasUsed"])),
			"depth":            len(addr),
			"subtraces":        t["subtraces"],
			"reward_type":      strOrNil(action["rewardType"]),
			"trace_address":    addr,
			"trace_source":     "parity",
			"trace_method":     "trace_block",
		})
	}
	return rows
}

// ParseDebugTraceBlock flattens geth `debug_traceBlockByNumber` (callTracer) output.
func ParseDebugTraceBlock(txs []any, blockNumber int64) []map[string]any {
	rows := []map[string]any{}
	for _, item := range txs {
		tx, _ := item.(map[string]any)
		if tx == nil {
			continue
		}
		txHash := hexStr(tx["txHash"])
		if txHash == "" {
			txHash = hexStr(tx["transactionHash"])
		}
		result, _ := tx["result"].(map[string]any)
		if result == nil {
			continue
		}
		rows = append(rows, flattenCall(result, blockNumber, txHash, 0, nil, []int{})...)
	}
	return rows
}

func flattenCall(call map[string]any, blockNumber int64, txHash string, depth int, parentID any, addr []int) []map[string]any {
	traceID := BuildTraceID(txHash, addr)
	var traceAddr any = append([]int{}, addr...)
	calls, _ := call["calls"].([]any)
	row := map[string]any{
		"type":             "trace",
		"block_number":     blockNumber,
		"block_hash":       nil, // injected later by InjectBlockContext
		"block_timestamp":  nil,
		"transaction_hash": txHash,
		"trace_id":         traceID,
		"parent_trace_id":  parentID,
		"trace_index":      nil,
		"from_address":     strOrNil(call["from"]),
		"to_address":       strOrNil(call["to"]),
		"value":            decVal(HexToDec(call["value"])),
		"input":            strOrNil(call["input"]),
		"output":           strOrNil(call["output"]),
		"call_type":        strOrNil(call["type"]),
		"trace_type":       "call",
		"status":           nil,
		"error":            strOrNil(call["error"]),
		"gas":              decVal(HexToDec(call["gas"])),
		"gas_used":         decVal(HexToDec(call["gasUsed"])),
		"depth":            depth,
		"subtraces":        len(calls),
		"reward_type":      nil,
		"trace_address":    traceAddr,
		"trace_source":     "geth",
		"trace_method":     "debug_trace",
	}
	rows := []map[string]any{row}
	for i, sub := range calls {
		subcall, _ := sub.(map[string]any)
		if subcall == nil {
			continue
		}
		next := append(append([]int{}, addr...), i)
		rows = append(rows, flattenCall(subcall, blockNumber, txHash, depth+1, traceID, next)...)
	}
	return rows
}

// ParseTracesAuto mirrors parse_traces_auto dispatcher.
func ParseTracesAuto(value []any, blockNumber int64, traceType string) ([]map[string]any, error) {
	switch traceType {
	case "trace_block":
		return ParseTraceBlock(value, blockNumber), nil
	case "debug_trace":
		return ParseDebugTraceBlock(value, blockNumber), nil
	default:
		return nil, fmt.Errorf("unknown trace_type: %s", traceType)
	}
}

func intSlice(v any) []int {
	arr, _ := v.([]any)
	out := make([]int, 0, len(arr))
	for _, item := range arr {
		switch n := item.(type) {
		case float64:
			out = append(out, int(n))
		case int:
			out = append(out, n)
		case int64:
			out = append(out, int(n))
		}
	}
	return out
}
