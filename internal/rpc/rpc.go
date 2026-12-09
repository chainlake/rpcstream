// Package rpc ports rpcstream/client + scheduler to Go.
//
// Batch 2: JSON-RPC transport, expected-warning classification and the
// adaptive scheduler with circuit breaker. Mirrors:
//
//	client/jsonrpc.py, client/models.py, scheduler/base.py, scheduler/adaptive.py
package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Request mirrors protocol/request.py BaseRpcRequest + adapters/evm/rpc_requests.py.
type Request struct {
	Method string
	Params []any
	ID     any
	Meta   map[string]any
}

func (r Request) OperationName() string { return r.Method }

// EVM builders (mirror rpc_requests.py).
func BlockNumber() Request {
	return Request{Method: "eth_blockNumber", Params: []any{}, ID: "latest", Meta: map[string]any{"rpc": "blockNumber"}}
}

func GetBlockByNumber(n int64, fullTx bool) Request {
	return Request{
		Method: "eth_getBlockByNumber",
		Params: []any{fmt.Sprintf("0x%x", n), fullTx},
		ID:     n,
		Meta:   map[string]any{"block_number": n, "cursor": n, "rpc": "block"},
	}
}

func GetBlockReceipts(n int64) Request {
	return Request{
		Method: "eth_getBlockReceipts",
		Params: []any{fmt.Sprintf("0x%x", n)},
		ID:     n,
		Meta:   map[string]any{"block_number": n, "cursor": n, "rpc": "receipts"},
	}
}

func DebugTraceBlock(n int64) Request {
	return Request{
		Method: "debug_traceBlockByNumber",
		Params: []any{fmt.Sprintf("0x%x", n), map[string]any{"tracer": "callTracer"}},
		ID:     n,
		Meta:   map[string]any{"block_number": n, "cursor": n, "rpc": "trace"},
	}
}

// ResponseError mirrors client/models.py RpcResponseError.
type ResponseError struct {
	Method  string
	Code    any
	Message string
	Data    map[string]any
	Meta    map[string]any
}

func (e *ResponseError) Error() string {
	return fmt.Sprintf("rpc_response_error(method=%s, code=%v, message=%s)", e.Method, e.Code, e.Message)
}

// IsExpectedWarning mirrors is_expected_warning: transient upstream gaps that
// must NOT shrink the window or trip the breaker.
func (e *ResponseError) IsExpectedWarning() bool {
	return e.IsUpstreamBlockNotReady() || e.IsUpstreamNotSynced()
}

func (e *ResponseError) IsUpstreamBlockNotReady() bool {
	msg := strings.ToLower(fmt.Sprintf("%v", e.Message))
	if strings.Contains(msg, "upstream does not have the requested block yet") {
		return true
	}
	// Check cause list for ErrUpstreamBlockUnavailable
	if causes, ok := e.Data["cause"]; ok {
		if list, ok := causes.([]any); ok {
			for _, item := range list {
				if m, ok := item.(map[string]any); ok {
					if m["code"] == "ErrUpstreamBlockUnavailable" {
						return true
					}
					if nested, ok := m["cause"].(map[string]any); ok {
						if nested["code"] == "ErrUpstreamBlockUnavailable" {
							return true
						}
					}
				}
			}
		}
	}
	return false
}

func (e *ResponseError) IsUpstreamNotSynced() bool {
	msg := strings.ToLower(fmt.Sprintf("%v", e.Message))
	return strings.Contains(msg, "not synced")
}

func (e *ResponseError) Summary() string {
	cursor := ""
	if e.Meta != nil {
		if c, ok := e.Meta["cursor"]; ok {
			cursor = fmt.Sprintf(", cursor=%v", c)
		}
	}
	return fmt.Sprintf("rpc_response_error(method=%s, code=%v, message=%s%s)", e.Method, e.Code, e.Message, cursor)
}

func (e *ResponseError) LogFields() map[string]any {
	fields := map[string]any{
		"rpc_error_code":    e.Code,
		"rpc_error_message": e.Message,
	}
	if e.Meta != nil {
		if c, ok := e.Meta["cursor"]; ok {
			fields["cursor"] = c
		}
	}
	if details, ok := e.Data["details"].(map[string]any); ok {
		for src, dst := range map[string]string{
			"networkId":  "network_id",
			"projectId":  "project_id",
			"upstreams":  "upstreams_total",
			"durationMs": "duration_ms",
			"retries":    "retries",
			"attempts":   "attempts",
			"hedges":     "hedges",
		} {
			if v, ok := details[src]; ok {
				fields[dst] = v
			}
		}
	}
	// not_ready_upstreams and min/max latest
	if e.IsUpstreamBlockNotReady() {
		causes := []map[string]any{}
		if list, ok := e.Data["cause"].([]any); ok {
			for _, item := range list {
				if m, ok := item.(map[string]any); ok {
					if m["code"] == "ErrUpstreamBlockUnavailable" {
						causes = append(causes, m)
					} else if nested, ok := m["cause"].(map[string]any); ok && nested["code"] == "ErrUpstreamBlockUnavailable" {
						causes = append(causes, nested)
					}
				}
			}
		}
		if len(causes) > 0 {
			fields["not_ready_upstreams"] = len(causes)
			var latestBlocks []int64
			var finalizedBlocks []int64
			for _, c := range causes {
				if details, ok := c["details"].(map[string]any); ok {
					if v, ok := details["latestBlock"]; ok {
						switch n := v.(type) {
						case int:
							latestBlocks = append(latestBlocks, int64(n))
						case float64:
							latestBlocks = append(latestBlocks, int64(n))
						case int64:
							latestBlocks = append(latestBlocks, n)
						}
					}
					if v, ok := details["finalizedBlock"]; ok {
						switch n := v.(type) {
						case int:
							finalizedBlocks = append(finalizedBlocks, int64(n))
						case float64:
							finalizedBlocks = append(finalizedBlocks, int64(n))
						case int64:
							finalizedBlocks = append(finalizedBlocks, n)
						}
					}
				}
			}
			if len(latestBlocks) > 0 {
				min, max := latestBlocks[0], latestBlocks[0]
				for _, v := range latestBlocks[1:] {
					if v < min {
						min = v
					}
					if v > max {
						max = v
					}
				}
				fields["min_latest_cursor"] = min
				fields["max_latest_cursor"] = max
			}
			if len(finalizedBlocks) > 0 {
				min, max := finalizedBlocks[0], finalizedBlocks[0]
				for _, v := range finalizedBlocks[1:] {
					if v < min {
						min = v
					}
					if v > max {
						max = v
					}
				}
				fields["min_finalized_cursor"] = min
				fields["max_finalized_cursor"] = max
			}
		}
	}
	out := map[string]any{}
	for k, v := range fields {
		if v != nil {
			out[k] = v
		}
	}
	return out
}

// IsExpectedWarningFunc mirrors is_expected_rpc_warning
func IsExpectedWarning(err error) bool {
	if re, ok := err.(*ResponseError); ok {
		return re.IsExpectedWarning()
	}
	return false
}

func SummarizeException(err error) string {
	if re, ok := err.(*ResponseError); ok {
		return re.Summary()
	}
	return fmt.Sprintf("%v", err)
}

// Result mirrors RpcTaskMeta-bearing success: value + latency metadata.
type Result struct {
	Value     any
	LatencyMs float64
	QueueMs   float64
	Inflight  int
}

// ErrorResult mirrors RpcErrorResult.
type ErrorResult struct {
	Err      error
	Expected bool
	Meta     map[string]any
}

func (e *ErrorResult) Error() string { return e.Err.Error() }

// Client is the JSON-RPC transport (mirror JsonRpcClient).
type Client struct {
	baseURL string
	http    *http.Client
	retries int
}

// NewClient builds a keep-alive pooled client (mirror pool_limit/dns ttl).
func NewClient(baseURL string, timeoutSec, maxRetries int) *Client {
	if timeoutSec <= 0 {
		timeoutSec = 10
	}
	transport := &http.Transport{
		MaxIdleConns:        200,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     30 * time.Second,
	}
	return &Client{
		baseURL: baseURL,
		http:    &http.Client{Transport: transport, Timeout: time.Duration(timeoutSec) * time.Second},
		retries: maxRetries,
	}
}

type rpcWireReq struct {
	JSONRPC string `json:"jsonrpc"`
	ID      any    `json:"id"`
	Method  string `json:"method"`
	Params  []any  `json:"params"`
}

type rpcWireResp struct {
	ID     any             `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    any            `json:"code"`
		Message string         `json:"message"`
		Data    map[string]any `json:"data"`
	} `json:"error"`
}

// Execute performs one JSON-RPC call with retry on transport errors only
// (application-level RPC errors are returned as *ResponseError, no retry here;
// the scheduler/engine decides retry vs DLQ, mirroring Python).
func (c *Client) Execute(ctx context.Context, req Request) (any, error) {
	var lastErr error
	attempts := c.retries + 1
	if attempts < 1 {
		attempts = 1
	}
	for i := 0; i < attempts; i++ {
		v, err := c.once(ctx, req)
		if err == nil {
			return v, nil
		}
		if _, ok := err.(*ResponseError); ok {
			return nil, err
		}
		lastErr = err
	}
	return nil, lastErr
}

func (c *Client) once(ctx context.Context, req Request) (any, error) {
	body, _ := json.Marshal(rpcWireReq{JSONRPC: "2.0", ID: req.ID, Method: req.Method, Params: req.Params})
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	// NOTE: do NOT set Accept-Encoding manually — net/http adds gzip itself
	// and transparently decodes; a manual header disables that.
	resp, err := c.http.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("http status %d for %s", resp.StatusCode, req.Method)
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var wire rpcWireResp
	if err := json.Unmarshal(raw, &wire); err != nil {
		return nil, fmt.Errorf("decode rpc response: %w", err)
	}
	if wire.Error != nil {
		data := map[string]any{}
		if wire.Error.Data != nil {
			data = wire.Error.Data
		}
		return nil, &ResponseError{Method: req.Method, Code: wire.Error.Code, Message: wire.Error.Message, Data: data, Meta: req.Meta}
	}
	var v any
	if len(wire.Result) == 0 || string(wire.Result) == "null" {
		return nil, nil
	}
	if err := json.Unmarshal(wire.Result, &v); err != nil {
		return nil, fmt.Errorf("decode rpc result: %w", err)
	}
	return v, nil
}
