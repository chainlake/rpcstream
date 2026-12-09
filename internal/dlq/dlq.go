// Package dlq ports rpcstream/ingestion/dlq.py: unified DLQ record builders
// with deterministic id + exponential-backoff retry bookkeeping.
package dlq

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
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
	var nextRetry any
	if p.NextRetryAt != nil {
		nextRetry = *p.NextRetryAt
	}
	rec := Record{
		"chain": p.Chain, "network": p.Network, "pipeline": p.Pipeline,
		"entity": p.Entity, "cursor": cursor, "stage": p.Stage,
		"error_type": p.ErrorType, "error_message": p.ErrorMessage,
		"payload": SummarizePayload(p.Payload), "context": ctx,
		"retry_count": p.RetryCount, "max_retry": p.MaxRetry,
		"status": status, "first_seen_at": firstSeen,
		"last_attempt_at": lastAttempt, "next_retry_at": nextRetry,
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
	if toInt64(due) == 0 {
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
	summary := map[string]any{"type": pythonTypeName(payload)}
	if sz, ok := payloadSize(payload); ok {
		summary["size"] = sz
	}
	if preview := payloadPreview(payload); preview != nil {
		summary["preview"] = preview
	}
	return summary
}

func pythonTypeName(v any) string {
	switch v.(type) {
	case map[string]any:
		return "dict"
	case []any:
		return "list"
	case []map[string]any:
		return "list"
	case string:
		return "str"
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return "int"
	case float32, float64:
		return "float"
	case bool:
		return "bool"
	default:
		rv := reflect.ValueOf(v)
		switch rv.Kind() {
		case reflect.Slice, reflect.Array:
			return "list"
		case reflect.Map:
			return "dict"
		case reflect.String:
			return "str"
		default:
			return fmt.Sprintf("%T", v)
		}
	}
}

func payloadSize(v any) (int, bool) {
	switch t := v.(type) {
	case map[string]any:
		return len(t), true
	case []any:
		return len(t), true
	case []map[string]any:
		return len(t), true
	case string:
		return len(t), true
	default:
		rv := reflect.ValueOf(v)
		switch rv.Kind() {
		case reflect.Slice, reflect.Array, reflect.Map, reflect.String:
			return rv.Len(), true
		}
	}
	return 0, false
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
		if len(out) == 0 {
			return nil
		}
		return out
	case []any:
		out := make([]any, 0, 3)
		for i := 0; i < 3 && i < len(t); i++ {
			out = append(out, truncate(t[i]))
		}
		if len(out) == 0 {
			return nil
		}
		return out
	case []map[string]any:
		out := make([]any, 0, 3)
		for i := 0; i < 3 && i < len(t); i++ {
			out = append(out, truncate(t[i]))
		}
		if len(out) == 0 {
			return nil
		}
		return out
	default:
		rv := reflect.ValueOf(v)
		switch rv.Kind() {
		case reflect.Slice, reflect.Array:
			n := rv.Len()
			limit := 3
			if n < limit {
				limit = n
			}
			if limit == 0 {
				return nil
			}
			out := make([]any, 0, limit)
			for i := 0; i < limit; i++ {
				out = append(out, truncate(rv.Index(i).Interface()))
			}
			return out
		case reflect.Map:
			out := map[string]any{}
			keys := rv.MapKeys()
			for i, k := range keys {
				if i >= 10 {
					break
				}
				ks := fmt.Sprintf("%v", k.Interface())
				out[ks] = truncate(rv.MapIndex(k).Interface())
			}
			if len(out) == 0 {
				return nil
			}
			return out
		}
		tr := truncate(v)
		// If truncate returns empty string for empty preview, treat as nil?
		if s, ok := tr.(string); ok && s == "" {
			return nil
		}
		return tr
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
	case []map[string]any:
		out := make([]any, 0, 3)
		for i := 0; i < 3 && i < len(t); i++ {
			out = append(out, truncate(t[i]))
		}
		return out
	default:
		rv := reflect.ValueOf(v)
		switch rv.Kind() {
		case reflect.Map:
			out := map[string]any{}
			keys := rv.MapKeys()
			for i, k := range keys {
				if i >= 10 {
					break
				}
				ks := fmt.Sprintf("%v", k.Interface())
				out[ks] = truncate(rv.MapIndex(k).Interface())
			}
			return out
		case reflect.Slice, reflect.Array:
			n := rv.Len()
			limit := 3
			if n < limit {
				limit = n
			}
			out := make([]any, 0, limit)
			for i := 0; i < limit; i++ {
				out = append(out, truncate(rv.Index(i).Interface()))
			}
			return out
		case reflect.String:
			s := rv.String()
			if len(s) > PayloadPreviewLimit {
				return s[:PayloadPreviewLimit] + "..."
			}
			return s
		}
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
	case *int64:
		if n != nil {
			return *n
		}
		return 0
	case *int:
		if n != nil {
			return int64(*n)
		}
		return 0
	case float64:
		return int64(n)
	case json.Number:
		i, _ := n.Int64()
		return i
	}
	return 0
}

// BuildRetry mirrors build_retry_record.
func BuildRetry(prev Record, errorType, errorMessage string, payload any, fctx map[string]any, baseDelayMs int64, nowMs int64) Record {
	if nowMs == 0 {
		nowMs = time.Now().UnixMilli()
	}
	if baseDelayMs <= 0 {
		baseDelayMs = 1000
	}
	retryCount := toInt(prev["retry_count"]) + 1
	maxRetry := toInt(prev["max_retry"])
	exhausted := retryCount >= maxRetry
	var nextRetry *int64
	if !exhausted {
		nxt := ComputeNextRetryAt(retryCount, baseDelayMs, nowMs)
		nextRetry = &nxt
	}
	id, _ := prev["id"].(string)
	// _normalize_optional_int: 0 or "" => nil
	var firstSeen *int64
	if v := prev["first_seen_at"]; v != nil && toInt64(v) != 0 {
		nv := toInt64(v)
		firstSeen = &nv
	}
	if payload == nil {
		if p, ok := prev["payload"]; ok {
			payload = p
		}
	}
	if fctx == nil {
		if c, ok := prev["context"].(map[string]any); ok {
			fctx = c
		}
	}
	chain, _ := prev["chain"].(string)
	network, _ := prev["network"].(string)
	pipeline, _ := prev["pipeline"].(string)
	entity, _ := prev["entity"].(string)
	stage, _ := prev["stage"].(string)
	var cursor *int64
	if cur := prev["cursor"]; cur != nil {
		v := toInt64(cur)
		// distinguish 0-cursor vs nil: if original was nil, don't set
		// but toInt64(0)==0 ambiguous; check nil already handled
		// For non-nil, set cursor even if 0
		cursor = &v
		// If original was nil, prev["cursor"] is nil, already returned
		// So this path means it was non-nil
		if prev["cursor"] == nil {
			cursor = nil
		}
	}
	// Correct cursor handling: if prev["cursor"] is nil, keep nil; else use value
	if prev["cursor"] == nil {
		cursor = nil
	}
	status := Retrying
	if exhausted {
		status = Failed
	}
	return Build(Params{
		Chain: chain, Network: network, Pipeline: pipeline,
		Entity: entity, Cursor: cursor, Stage: stage,
		ErrorType: errorType, ErrorMessage: errorMessage,
		Payload: payload, Context: fctx,
		RetryCount: retryCount, MaxRetry: maxRetry,
		Status:        status,
		FirstSeenAt:   firstSeen,
		LastAttemptAt: &nowMs,
		NextRetryAt:   nextRetry,
		IngestTs:      &nowMs,
		RecordID:      id,
	})
}

// BuildResolved mirrors build_resolved_record.
func BuildResolved(prev Record, nowMs int64) Record {
	if nowMs == 0 {
		nowMs = time.Now().UnixMilli()
	}
	id, _ := prev["id"].(string)
	var firstSeen *int64
	if v := prev["first_seen_at"]; v != nil && toInt64(v) != 0 {
		nv := toInt64(v)
		firstSeen = &nv
	}
	chain, _ := prev["chain"].(string)
	network, _ := prev["network"].(string)
	pipeline, _ := prev["pipeline"].(string)
	entity, _ := prev["entity"].(string)
	stage, _ := prev["stage"].(string)
	errType, _ := prev["error_type"].(string)
	if errType == "" {
		errType = "Resolved"
	}
	errMsg, _ := prev["error_message"].(string)
	if errMsg == "" {
		errMsg = "resolved"
	}
	var cursor *int64
	if prev["cursor"] != nil {
		v := toInt64(prev["cursor"])
		cursor = &v
	}
	var payload any
	if p, ok := prev["payload"]; ok {
		payload = p
	}
	var fctx map[string]any
	if c, ok := prev["context"].(map[string]any); ok {
		fctx = c
	}
	return Build(Params{
		Chain: chain, Network: network, Pipeline: pipeline,
		Entity: entity, Cursor: cursor, Stage: stage,
		ErrorType: errType, ErrorMessage: errMsg,
		Payload: payload, Context: fctx,
		RetryCount: toInt(prev["retry_count"]), MaxRetry: toInt(prev["max_retry"]),
		Status:        Resolved,
		FirstSeenAt:   firstSeen,
		LastAttemptAt: &nowMs,
		NextRetryAt:   nil,
		IngestTs:      &nowMs,
		RecordID:      id,
	})
}

// RetryDelayMs mirrors retry_delay_ms.
func RetryDelayMs(rec Record, nowMs int64) int64 {
	due, ok := rec["next_retry_at"]
	if !ok || due == nil {
		return 0
	}
	if toInt64(due) == 0 {
		return 0
	}
	if nowMs == 0 {
		nowMs = time.Now().UnixMilli()
	}
	delay := toInt64(due) - nowMs
	if delay < 0 {
		return 0
	}
	return delay
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
