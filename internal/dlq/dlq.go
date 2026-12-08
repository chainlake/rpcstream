// Package dlq ports rpcstream/ingestion/dlq.py: unified DLQ record builders
// with deterministic id + exponential-backoff retry bookkeeping.
package dlq

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
)

const (
	Pending  = "pending"
	Retrying = "retrying"
	Failed   = "failed"
	Resolved = "resolved"

	PayloadPreviewLimit = 512
)

// Record mirrors build_unified_dlq_record output.
type Record map[string]any

// Params for Build.
type Params struct {
	Chain         string
	Network       string
	Pipeline      string
	Entity        string
	Cursor        *int64
	Stage         string // rpc | processor | sink
	ErrorType     string
	ErrorMessage  string
	Payload       any
	Context       map[string]any
	RetryCount    int
	MaxRetry      int
	Status        string
	FirstSeenAt   *int64
	LastAttemptAt *int64
	NextRetryAt   *int64
	IngestTs      *int64
	RecordID      string
}

// Build mirrors build_unified_dlq_record.
func Build(p Params) Record {
	now := time.Now().UnixMilli()
	firstSeen := now
	if p.FirstSeenAt != nil {
		firstSeen = *p.FirstSeenAt
	}
	lastAttempt := now
	if p.LastAttemptAt != nil {
		lastAttempt = *p.LastAttemptAt
	}
	ingestTs := now
	if p.IngestTs != nil {
		ingestTs = *p.IngestTs
	}
	status := p.Status
	if status == "" {
		status = Pending
	}
	var cursor any
	if p.Cursor != nil {
		cursor = *p.Cursor
	}
	ctx := map[string]any{}
	for k, v := range p.Context {
		ctx[k] = v
	}
	rec := Record{
		"chain": p.Chain, "network": p.Network, "pipeline": p.Pipeline,
		"entity": p.Entity, "cursor": cursor, "stage": p.Stage,
		"error_type": p.ErrorType, "error_message": p.ErrorMessage,
		"payload": SummarizePayload(p.Payload), "context": ctx,
		"retry_count": p.RetryCount, "max_retry": p.MaxRetry,
		"status": status, "first_seen_at": firstSeen,
		"last_attempt_at": lastAttempt, "next_retry_at": p.NextRetryAt,
		"ingest_timestamp": ingestTs,
	}
	partitionCursor := "unknown"
	if p.Cursor != nil {
		partitionCursor = fmt.Sprintf("%d", *p.Cursor)
	}
	rec["kafka_partition_key"] = fmt.Sprintf("%s_%s_%s", p.Chain, p.Entity, partitionCursor)
	if p.RecordID != "" {
		rec["id"] = p.RecordID
	} else {
		rec["id"] = recordID(rec)
	}
	return rec
}

// ComputeNextRetryAt mirrors compute_next_retry_at (2^(n-1) * base).
func ComputeNextRetryAt(retryCount int, baseDelayMs int64, nowMs int64) int64 {
	if nowMs == 0 {
		nowMs = time.Now().UnixMilli()
	}
	if baseDelayMs <= 0 {
		baseDelayMs = 1000
	}
	mult := int64(1) << max(retryCount-1, 0)
	return nowMs + mult*baseDelayMs
}

// ShouldRetry mirrors should_retry_record.
func ShouldRetry(rec Record, nowMs int64) bool {
	status, _ := rec["status"].(string)
	if status != Pending && status != Retrying {
		return false
	}
	retryCount := toInt(rec["retry_count"])
	maxRetry := toInt(rec["max_retry"])
	if retryCount >= maxRetry {
		return false
	}
	due, ok := rec["next_retry_at"]
	if !ok || due == nil {
		return true
	}
	if nowMs == 0 {
		nowMs = time.Now().UnixMilli()
	}
	return nowMs >= toInt64(due)
}

// MatchesReplayFilter mirrors matches_replay_filter.
func MatchesReplayFilter(rec Record, entity, status, stage, pipeline, chain string) bool {
	checks := []struct {
		field string
		want  string
	}{{"entity", entity}, {"status", status}, {"stage", stage}, {"pipeline", pipeline}, {"chain", chain}}
	for _, c := range checks {
		if c.want == "" {
			continue
		}
		if v, _ := rec[c.field].(string); v != c.want {
			return false
		}
	}
	return true
}

// SummarizePayload mirrors summarize_payload (+ preview truncation).
func SummarizePayload(payload any) map[string]any {
	if payload == nil {
		return map[string]any{}
	}
	if m, ok := payload.(map[string]any); ok {
		if _, hasType := m["type"]; hasType {
			allowed := true
			for k := range m {
				if k != "type" && k != "size" && k != "preview" {
					allowed = false
				}
			}
			if allowed {
				return m
			}
		}
	}
	summary := map[string]any{"type": fmt.Sprintf("%T", payload)}
	if preview := payloadPreview(payload); preview != nil {
		summary["preview"] = preview
	}
	return summary
}

func payloadPreview(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := map[string]any{}
		i := 0
		for k, item := range t {
			if i >= 10 {
				break
			}
			out[k] = truncate(item)
			i++
		}
		return out
	case []any:
		out := make([]any, 0, 3)
		for i := 0; i < 3 && i < len(t); i++ {
			out = append(out, truncate(t[i]))
		}
		return out
	default:
		return truncate(v)
	}
}

func truncate(v any) any {
	switch t := v.(type) {
	case string:
		if len(t) > PayloadPreviewLimit {
			return t[:PayloadPreviewLimit] + "..."
		}
		return t
	case nil, bool, int, int64, float64:
		return v
	default:
		s := fmt.Sprintf("%v", v)
		if len(s) > PayloadPreviewLimit {
			return s[:PayloadPreviewLimit] + "..."
		}
		return s
	}
}

func recordID(rec Record) string {
	canonical, _ := json.Marshal(map[string]any{
		"chain": rec["chain"], "network": rec["network"], "pipeline": rec["pipeline"],
		"entity": rec["entity"], "cursor": rec["cursor"], "stage": rec["stage"],
		"error_type": rec["error_type"], "error_message": rec["error_message"],
		"first_seen_at": rec["first_seen_at"],
	})
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:])[:32]
}

func toInt(v any) int { return int(toInt64(v)) }

func toInt64(v any) int64 {
	switch n := v.(type) {
	case int:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
	case json.Number:
		i, _ := n.Int64()
		return i
	}
	return 0
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
