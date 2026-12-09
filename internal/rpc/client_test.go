package rpc

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// countingTransport fails first N times then succeeds
type failNTimes struct {
	n       int
	calls   int
	success string
}

func (f *failNTimes) RoundTrip(req *http.Request) (*http.Response, error) {
	f.calls++
	if f.calls <= f.n {
		return nil, fmt.Errorf("connection failed")
	}
	body := fmt.Sprintf(`{"jsonrpc":"2.0","result":%s,"id":"1"}`, f.success)
	rec := httptest.NewRecorder()
	rec.Header().Set("Content-Type", "application/json")
	rec.WriteString(body)
	resp := rec.Result()
	resp.Request = req
	return resp, nil
}

func TestClientSuccess(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "result": 42, "id": req["id"]})
	}))
	defer srv.Close()
	c := NewClient(srv.URL, 5, 0)
	got, err := c.Execute(context.Background(), Request{Method: "eth_blockNumber", Params: []any{}})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if got != float64(42) {
		t.Fatalf("got %v want 42", got)
	}
}

func TestClientErrorResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "error": map[string]any{"code": -32603, "message": "upstream does not have the requested block yet", "data": map[string]any{}}, "id": req["id"]})
	}))
	defer srv.Close()
	c := NewClient(srv.URL, 5, 0)
	_, err := c.Execute(context.Background(), Request{Method: "eth_getBlockReceipts", Params: []any{"0x1"}, Meta: map[string]any{"cursor": 1}})
	if err == nil {
		t.Fatalf("expected error")
	}
	re, ok := err.(*ResponseError)
	if !ok {
		t.Fatalf("expected ResponseError, got %T", err)
	}
	if !re.IsUpstreamBlockNotReady() {
		t.Fatalf("should be block not ready")
	}
	if !re.IsExpectedWarning() {
		t.Fatalf("should be expected warning")
	}
}

func TestClientTransportRetry(t *testing.T) {
	// Server fails first 2 times with connection error via custom transport, then succeeds
	c := NewClient("http://fake", 5, 2)
	// Replace transport
	ft := &failNTimes{n: 2, success: "99"}
	c.http.Transport = ft
	// Need to bypass baseURL check: we set baseURL to fake but transport will return success after 2 fails
	// However NewClient's transport is http.Transport with pooling; we replace with our failing one
	got, err := c.Execute(context.Background(), Request{Method: "eth_blockNumber", Params: []any{}})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if got != float64(99) {
		t.Fatalf("got %v want 99", got)
	}
	if ft.calls != 3 {
		t.Fatalf("calls %d want 3", ft.calls)
	}
}

func TestClientMaxRetriesExhausted(t *testing.T) {
	c := NewClient("http://fake", 5, 2)
	ft := &failNTimes{n: 10, success: "1"}
	c.http.Transport = ft
	_, err := c.Execute(context.Background(), Request{Method: "eth_blockNumber", Params: []any{}})
	if err == nil {
		t.Fatalf("expected error")
	}
	if !strings.Contains(err.Error(), "connection failed") {
		t.Fatalf("error %v", err)
	}
	if ft.calls != 3 { // max_retries 2 => 3 attempts
		t.Fatalf("calls %d want 3", ft.calls)
	}
}

func TestClientHTTPStatusErrorIsRetried(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls <= 2 {
			w.WriteHeader(500)
			return
		}
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "result": 123, "id": req["id"]})
	}))
	defer srv.Close()
	c := NewClient(srv.URL, 5, 2)
	got, err := c.Execute(context.Background(), Request{Method: "eth_blockNumber", Params: []any{}})
	if err != nil {
		t.Fatalf("err %v", err)
	}
	if got != float64(123) {
		t.Fatalf("got %v", got)
	}
	if calls != 3 {
		t.Fatalf("calls %d", calls)
	}
}

func TestClientResponseErrorNotRetried(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "error": map[string]any{"code": -32000, "message": "execution reverted"}, "id": req["id"]})
	}))
	defer srv.Close()
	c := NewClient(srv.URL, 5, 5)
	_, err := c.Execute(context.Background(), Request{Method: "eth_call", Params: []any{}})
	if err == nil {
		t.Fatalf("expected error")
	}
	if calls != 1 {
		t.Fatalf("should not retry on ResponseError, calls %d", calls)
	}
}

func TestClientBlockNotReadyClassification(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		resp := map[string]any{
			"jsonrpc": "2.0",
			"id":      req["id"],
			"error": map[string]any{
				"code":    -32603,
				"message": "upstream does not have the requested block yet",
				"data": map[string]any{
					"code":    "ErrUpstreamsExhausted",
					"details": map[string]any{"networkId": "evm:56", "projectId": "main", "upstreams": 30, "durationMs": 1318},
					"cause": []any{
						map[string]any{"code": "ErrUpstreamBlockUnavailable", "message": "upstream does not have the requested block yet", "details": map[string]any{"latestBlock": 100924465, "finalizedBlock": 100924464}},
						map[string]any{"code": "ErrUpstreamBlockUnavailable", "message": "upstream does not have the requested block yet", "details": map[string]any{"latestBlock": 102218345, "finalizedBlock": 102218306}},
					},
				},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()
	c := NewClient(srv.URL, 5, 0)
	_, err := c.Execute(context.Background(), Request{Method: "eth_getBlockReceipts", Params: []any{"latest"}, Meta: map[string]any{"cursor": 94349617}})
	if err == nil {
		t.Fatalf("expected error")
	}
	re, ok := err.(*ResponseError)
	if !ok {
		t.Fatalf("type %T", err)
	}
	if !re.IsExpectedWarning() {
		t.Fatalf("should be expected warning")
	}
	if re.IsUpstreamNotSynced() {
		t.Fatalf("should not be not synced")
	}
	fields := re.LogFields()
	if fields["cursor"] != 94349617 {
		t.Fatalf("cursor field %v", fields)
	}
	if fields["not_ready_upstreams"] != 2 {
		t.Fatalf("not ready %v", fields)
	}
}

func TestClientLatencyContextCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "result": 1, "id": "1"})
	}))
	defer srv.Close()
	c := NewClient(srv.URL, 1, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err := c.Execute(ctx, Request{Method: "eth_blockNumber", Params: []any{}})
	if err == nil {
		t.Fatalf("expected timeout")
	}
}
