// Package utils provides block-range helpers shared by backfill entrypoints.
// Mirrors rpcstream/utils/block_range.py.
package utils

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const ethRPCTimeoutSec = 30 * time.Second

func parseDay(value string) (int64, error) {
	v := strings.TrimSpace(value)
	// Expect YYYY-MM-DD
	if len(v) != 10 {
		return 0, fmt.Errorf("expected YYYY-MM-DD, got %q", value)
	}
	// Use time.Parse with UTC
	t, err := time.Parse("2006-01-02", v)
	if err != nil {
		return 0, fmt.Errorf("expected YYYY-MM-DD, got %q", value)
	}
	return t.Unix(), nil
}

func rpcBlockNumber(client *http.Client, baseURL string) (string, error) {
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "eth_blockNumber", "params": []any{}, "id": 1})
	req, err := http.NewRequest("POST", strings.TrimRight(baseURL, "/")+"/main/evm/1", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return "", fmt.Errorf("eth_blockNumber status %d", resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	var payload struct {
		Result string `json:"result"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return "", err
	}
	return payload.Result, nil
}

func rpcBlockTimestamp(client *http.Client, baseURL string, number int64) (*int64, error) {
	body, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  "eth_getBlockByNumber",
		"params":  []any{fmt.Sprintf("0x%x", number), false},
		"id":      1,
	})
	req, err := http.NewRequest("POST", strings.TrimRight(baseURL, "/")+"/main/evm/1", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("eth_getBlockByNumber status %d", resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var payload struct {
		Result *struct {
			Timestamp string `json:"timestamp"`
		} `json:"result"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return nil, err
	}
	if payload.Result == nil || payload.Result.Timestamp == "" {
		return nil, nil
	}
	var ts int64
	if _, err := fmt.Sscanf(payload.Result.Timestamp, "0x%x", &ts); err != nil {
		// fallback hex parse
		var n int64
		if _, err2 := fmt.Sscanf(strings.TrimPrefix(payload.Result.Timestamp, "0x"), "%x", &n); err2 != nil {
			return nil, err
		}
		ts = n
	}
	return &ts, nil
}

// ResolveDateToBlock maps a UTC day to a block number via binary search.
// side="from" -> first block with timestamp >= day start.
// side="to"   -> last block with timestamp < next-day start.
func ResolveDateToBlock(dateStr, erpcBaseURL string, side string) (int64, error) {
	return ResolveDateToBlockWithClient(&http.Client{Timeout: ethRPCTimeoutSec}, dateStr, erpcBaseURL, side, "ethereum")
}

// ResolveDateToBlockWithClient allows injecting a custom http.Client (for tests).
func ResolveDateToBlockWithClient(client *http.Client, dateStr, erpcBaseURL, side, chain string) (int64, error) {
	if chain != "ethereum" {
		return 0, fmt.Errorf("date ranges currently support ethereum only, got %q", chain)
	}
	if side != "from" && side != "to" {
		return 0, fmt.Errorf("side must be 'from' or 'to'")
	}
	dayStart, err := parseDay(dateStr)
	if err != nil {
		return 0, err
	}
	var target int64
	if side == "from" {
		target = dayStart
	} else {
		target = dayStart + 86400
	}
	hexHead, err := rpcBlockNumber(client, erpcBaseURL)
	if err != nil {
		return 0, err
	}
	var head int64
	if _, err := fmt.Sscanf(hexHead, "0x%x", &head); err != nil {
		if _, err2 := fmt.Sscanf(strings.TrimPrefix(hexHead, "0x"), "%x", &head); err2 != nil {
			return 0, fmt.Errorf("invalid blockNumber %q", hexHead)
		}
	}
	if target <= 0 {
		return 0, nil
	}
	lo, hi := int64(0), head
	if side == "from" {
		for lo < hi {
			mid := (lo + hi) / 2
			ts, err := rpcBlockTimestamp(client, erpcBaseURL, mid)
			if err != nil {
				return 0, err
			}
			if ts == nil || *ts < target {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo > head {
			lo = head
		}
		return lo, nil
	}
	// side == "to"
	for lo < hi {
		mid := (lo + hi + 1) / 2
		ts, err := rpcBlockTimestamp(client, erpcBaseURL, mid)
		if err != nil {
			return 0, err
		}
		if ts != nil && *ts < target {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	if lo < 0 {
		lo = 0
	}
	return lo, nil
}

// ResolveRange validates inputs and returns an inclusive (from, to) pair.
func ResolveRange(fromBlock *int64, toBlock *int64, fromDate *string, toDate *string, erpcBaseURL string) (int64, int64, error) {
	return ResolveRangeWithClient(&http.Client{Timeout: ethRPCTimeoutSec}, fromBlock, toBlock, fromDate, toDate, erpcBaseURL)
}

// ResolveRangeWithClient allows injecting http.Client.
func ResolveRangeWithClient(client *http.Client, fromBlock *int64, toBlock *int64, fromDate *string, toDate *string, erpcBaseURL string) (int64, int64, error) {
	byBlock := fromBlock != nil || toBlock != nil
	fromDateStr := ""
	toDateStr := ""
	if fromDate != nil {
		fromDateStr = strings.TrimSpace(*fromDate)
	}
	if toDate != nil {
		toDateStr = strings.TrimSpace(*toDate)
	}
	byDate := fromDateStr != "" || toDateStr != ""
	if byBlock == byDate {
		return 0, 0, fmt.Errorf("provide either a block range (from_block+to_block) or a date range (from_date+to_date, YYYY-MM-DD), not both and not neither")
	}
	var resolvedFrom, resolvedTo int64
	if byDate {
		if fromDateStr == "" || toDateStr == "" {
			return 0, 0, fmt.Errorf("date ranges need both from_date and to_date")
		}
		fb, err := ResolveDateToBlockWithClient(client, fromDateStr, erpcBaseURL, "from", "ethereum")
		if err != nil {
			return 0, 0, err
		}
		tb, err := ResolveDateToBlockWithClient(client, toDateStr, erpcBaseURL, "to", "ethereum")
		if err != nil {
			return 0, 0, err
		}
		resolvedFrom, resolvedTo = fb, tb
	} else {
		if fromBlock == nil || toBlock == nil {
			return 0, 0, fmt.Errorf("block ranges need both from_block and to_block")
		}
		resolvedFrom, resolvedTo = *fromBlock, *toBlock
	}
	if resolvedFrom < 0 || resolvedTo < 0 {
		return 0, 0, fmt.Errorf("block numbers must be >= 0")
	}
	if resolvedFrom > resolvedTo {
		return 0, 0, fmt.Errorf("empty range: from %d > to %d (nothing to ingest)", resolvedFrom, resolvedTo)
	}
	return resolvedFrom, resolvedTo, nil
}
