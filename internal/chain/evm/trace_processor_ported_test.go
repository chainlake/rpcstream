package evm

import (
	"testing"
)

// TestTraceProcessor_AcceptsDebugTraceResultList mirrors test_trace_processor_accepts_debug_trace_result_list.
func TestTraceProcessor_AcceptsDebugTraceResultList(t *testing.T) {
	rawValue := []any{
		map[string]any{
			"txHash": "0xabc",
			"result": map[string]any{
				"type":    "CALL",
				"from":    "0xfrom",
				"to":      "0xto",
				"value":   "0x0",
				"gas":     "0x5208",
				"gasUsed": "0x5208",
				"input":   "0x",
				"output":  "0x",
				"calls": []any{
					map[string]any{
						"type":    "STATICCALL",
						"from":    "0xto",
						"to":      "0xsub",
						"value":   "0x0",
						"gas":     "0x1000",
						"gasUsed": "0x100",
						"input":   "0x",
						"output":  "0x",
					},
				},
			},
		},
	}
	rows, err := ParseTracesAuto(rawValue, 123, "debug_trace")
	if err != nil {
		t.Fatalf("ParseTracesAuto: %v", err)
	}
	// Wrap as processor output shape {"trace": rows} for parity
	result := map[string][]map[string]any{"trace": rows}
	if len(result["trace"]) != 2 {
		t.Fatalf("trace len = %d, want 2", len(result["trace"]))
	}
	if result["trace"][0]["trace_id"] != "0xabc_root" {
		t.Fatalf("root trace_id = %v, want 0xabc_root", result["trace"][0]["trace_id"])
	}
	if result["trace"][1]["parent_trace_id"] != "0xabc_root" {
		t.Fatalf("child parent_trace_id = %v, want 0xabc_root", result["trace"][1]["parent_trace_id"])
	}
	// Verify depth and block_number propagation
	if result["trace"][0]["depth"] != 0 {
		t.Fatalf("root depth = %v, want 0", result["trace"][0]["depth"])
	}
	if result["trace"][1]["depth"] != 1 {
		t.Fatalf("child depth = %v, want 1", result["trace"][1]["depth"])
	}
	if result["trace"][0]["block_number"] != int64(123) {
		t.Fatalf("block_number = %v, want 123", result["trace"][0]["block_number"])
	}
	// Trace source/method parity
	if result["trace"][0]["trace_source"] != "geth" || result["trace"][0]["trace_method"] != "debug_trace" {
		t.Fatalf("source/method = %v/%v, want geth/debug_trace", result["trace"][0]["trace_source"], result["trace"][0]["trace_method"])
	}
}

func TestParseTracesAuto_UnknownTypeErrors(t *testing.T) {
	_, err := ParseTracesAuto(nil, 1, "unknown")
	if err == nil {
		t.Fatalf("unknown trace_type must error")
	}
}

func TestBuildTraceID(t *testing.T) {
	if got := BuildTraceID("0xabc", nil); got != "0xabc_root" {
		t.Fatalf("empty addr = %q, want 0xabc_root", got)
	}
	if got := BuildTraceID("0xabc", []int{}); got != "0xabc_root" {
		t.Fatalf("empty slice = %q", got)
	}
	if got := BuildTraceID("0xabc", []int{0, 1}); got != "0xabc_0_1" {
		t.Fatalf("addr [0,1] = %q, want 0xabc_0_1", got)
	}
}
