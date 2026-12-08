package utils_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/chainlake/rpcstream/internal/utils"
)

func mockTransport(timestamps map[int64]int64, head int64) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Method string `json:"method"`
			Params []any  `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if req.Method == "eth_blockNumber" {
			hexHead := "0x" + itoaHex(head)
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": 1, "result": hexHead})
			return
		}
		var n int64
		if len(req.Params) > 0 {
			if s, ok := req.Params[0].(string); ok {
				n, _ = parseHex(s)
			}
		}
		ts, ok := timestamps[n]
		var result any
		if ok {
			result = map[string]any{"number": "0x" + itoaHex(n), "timestamp": "0x" + itoaHex(ts)}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": 1, "result": result})
	}))
}

func itoaHex(n int64) string {
	if n == 0 {
		return "0"
	}
	const digits = "0123456789abcdef"
	var buf [16]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = digits[n%16]
		n /= 16
	}
	return string(buf[i:])
}

func parseHex(s string) (int64, error) {
	hexStr := strings.TrimPrefix(strings.ToLower(s), "0x")
	var v int64
	for _, c := range hexStr {
		v <<= 4
		if c >= '0' && c <= '9' {
			v += int64(c - '0')
		} else if c >= 'a' && c <= 'f' {
			v += int64(c - 'a' + 10)
		}
	}
	return v, nil
}

func TestResolveRangeBlockMode(t *testing.T) {
	fb := int64(100)
	tb := int64(109)
	fbOut, tbOut, err := utils.ResolveRange(&fb, &tb, nil, nil, "http://x")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if fbOut != 100 || tbOut != 109 {
		t.Fatalf("got %d %d want 100 109", fbOut, tbOut)
	}
}

func TestResolveRangeRejectsBothModes(t *testing.T) {
	fb := int64(1)
	tb := int64(2)
	fromDate := "2026-01-01"
	toDate := "2026-01-02"
	_, _, err := utils.ResolveRange(&fb, &tb, &fromDate, &toDate, "http://x")
	if err == nil || !strings.Contains(err.Error(), "not both") {
		t.Fatalf("expected not both error, got %v", err)
	}
}

func TestResolveRangeRejectsNeither(t *testing.T) {
	_, _, err := utils.ResolveRange(nil, nil, nil, nil, "http://x")
	if err == nil || !strings.Contains(err.Error(), "not neither") {
		t.Fatalf("expected not neither error, got %v", err)
	}
}

func TestResolveRangeRejectsHalfOpen(t *testing.T) {
	fb := int64(1)
	_, _, err := utils.ResolveRange(&fb, nil, nil, nil, "http://x")
	if err == nil || !strings.Contains(err.Error(), "need both from_block") {
		t.Fatalf("expected need both from_block, got %v", err)
	}
	fromDate := "2026-01-01"
	_, _, err = utils.ResolveRange(nil, nil, &fromDate, nil, "http://x")
	if err == nil || !strings.Contains(err.Error(), "need both from_date") {
		t.Fatalf("expected need both from_date, got %v", err)
	}
}

func TestResolveRangeRejectsEmpty(t *testing.T) {
	fb := int64(200)
	tb := int64(100)
	_, _, err := utils.ResolveRange(&fb, &tb, nil, nil, "http://x")
	if err == nil || !strings.Contains(err.Error(), "empty range") {
		t.Fatalf("expected empty range, got %v", err)
	}
}

func TestResolveDateToBlock(t *testing.T) {
	small := map[int64]int64{}
	for n := int64(0); n < 100; n++ {
		small[n] = n * 12
	}
	srv := mockTransport(small, 99)
	defer srv.Close()
	client := srv.Client()

	got, err := utils.ResolveDateToBlockWithClient(client, "1970-01-01", srv.URL, "from", "ethereum")
	if err != nil {
		t.Fatalf("from err: %v", err)
	}
	if got != 0 {
		t.Fatalf("from got %d want 0", got)
	}
	got, err = utils.ResolveDateToBlockWithClient(client, "1970-01-01", srv.URL, "to", "ethereum")
	if err != nil {
		t.Fatalf("to err: %v", err)
	}
	if got != 99 {
		t.Fatalf("to got %d want 99", got)
	}
	got, err = utils.ResolveDateToBlockWithClient(client, "2030-01-01", srv.URL, "from", "ethereum")
	if err != nil {
		t.Fatalf("future from err: %v", err)
	}
	if got != 99 {
		t.Fatalf("future from got %d want 99", got)
	}
}

func TestResolveRangeDateMode(t *testing.T) {
	small := map[int64]int64{}
	for n := int64(0); n < 100; n++ {
		small[n] = n * 12
	}
	srv := mockTransport(small, 99)
	defer srv.Close()
	fd := "1970-01-01"
	td := "1970-01-01"
	fb, tb, err := utils.ResolveRangeWithClient(srv.Client(), nil, nil, &fd, &td, srv.URL)
	if err != nil {
		t.Fatalf("resolve range date err: %v", err)
	}
	if fb != 0 || tb != 99 {
		t.Fatalf("got %d %d want 0 99", fb, tb)
	}
}
