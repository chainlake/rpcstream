// Deterministic row identity. Mirrors
// adapters/evm/identity/event_id_calculator.py + event_time_calculator.py.
//
// The sink assigns id/ingest_timestamp right before delivery so every row is
// deduplicable downstream on (block_number, id) — same contract as Python's
// KafkaWriter id_calculator/time_calculator.
package evm

import (
	"fmt"
	"time"
)

// EventID mirrors EventIdCalculator.calculate_event_id.
func EventID(row map[string]any) any {
	if row == nil {
		return nil
	}
	typ, _ := row["type"].(string)
	concat := func(parts ...any) string {
		s := ""
		for i, p := range parts {
			if i > 0 {
				s += "_"
			}
			s += fmt.Sprintf("%v", p)
		}
		return s
	}
	switch typ {
	case "block":
		if h, ok := row["hash"].(string); ok && h != "" {
			return concat("block", h)
		}
	case "transaction":
		if bh, ok := row["block_hash"].(string); ok && bh != "" {
			if idx, ok := row["transaction_index"]; ok && idx != nil {
				return concat("enriched_transaction", bh, idx)
			}
		}
		if h, ok := row["hash"].(string); ok && h != "" {
			return concat("transaction", h)
		}
	case "receipt":
		if h, ok := row["transaction_hash"].(string); ok && h != "" {
			return concat("receipt", h)
		}
	case "log":
		h, hok := row["transaction_hash"].(string)
		li, liok := row["log_index"]
		if hok && h != "" && liok && li != nil {
			return concat("log", h, li)
		}
	case "token_transfer":
		h, hok := row["transaction_hash"].(string)
		li, liok := row["log_index"]
		if hok && h != "" && liok && li != nil {
			if ti, ok := row["transfer_index"]; ok && ti != nil {
				return concat("token_transfer", h, li, ti)
			}
			return concat("token_transfer", h, li)
		}
		if id, ok := row["id"].(string); ok && id != "" {
			return id // decoder-assigned transfer id
		}
	case "trace":
		if id, ok := row["trace_id"].(string); ok && id != "" {
			return concat("trace", id)
		}
	}
	return nil
}

// EventTimestampMs mirrors calculate_event_timestamp_ms.
func EventTimestampMs(row map[string]any) *int64 {
	if row == nil {
		return nil
	}
	var ts any
	if row["type"] == "block" {
		ts = row["timestamp"]
	} else {
		ts = row["block_timestamp"]
	}
	switch n := ts.(type) {
	case int:
		v := int64(n) * 1000
		return &v
	case int64:
		v := n * 1000
		return &v
	case float64:
		v := int64(n) * 1000
		return &v
	}
	return nil
}

// FinalizeRow assigns id + ingest_timestamp (mirror sink delivery path).
// Existing decoder-assigned ids (token_transfer) are preserved.
func FinalizeRow(row map[string]any, ingestMs int64) map[string]any {
	if _, ok := row["id"]; !ok || row["id"] == nil || row["id"] == "" {
		row["id"] = EventID(row)
	}
	row["ingest_timestamp"] = ingestMs
	return row
}

// NowMs mirrors calculate_ingest_timestamp.
func NowMs() int64 { return time.Now().UnixMilli() }
