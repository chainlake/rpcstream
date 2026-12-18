package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"time"
)

type encodedChunk struct {
	rows  []map[string]any
	first int64
	last  int64
	body  []byte
}

type dateGroup struct {
	rows      []map[string]any
	eventTime time.Time
}

// groupByEventDate partitions rows by the Hive event_date derived from the
// row's block_timestamp (fallback: buffer start time). Using row time instead
// of flush time makes reruns and reorg replays land in the same partition
// even when they happen on a different wall-clock day.
func groupByEventDate(rows []map[string]any, fallback time.Time) []dateGroup {
	if len(rows) == 0 {
		return nil
	}
	if fallback.IsZero() {
		fallback = time.Now()
	}
	// Sort by cursor so concurrent completion/replay order cannot change
	// chunk boundaries or row order inside a file. That keeps keys and
	// contents deterministic for restart replay and reorg replacement.
	ordered := append([]map[string]any(nil), rows...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return cursorOf(ordered[i]) < cursorOf(ordered[j])
	})
	byDate := map[string]*dateGroup{}
	var order []string
	for _, row := range ordered {
		et := fallback
		if ts, ok := rowEventTime(row); ok {
			et = ts
		}
		date := et.UTC().Format("2006-01-02")
		g := byDate[date]
		if g == nil {
			g = &dateGroup{eventTime: et}
			byDate[date] = g
			order = append(order, date)
		}
		g.rows = append(g.rows, row)
	}
	sort.Strings(order)
	out := make([]dateGroup, 0, len(order))
	for _, d := range order {
		out = append(out, *byDate[d])
	}
	return out
}

func rowEventTime(row map[string]any) (time.Time, bool) {
	for _, key := range []string{"block_timestamp", "timestamp"} {
		v, ok := row[key]
		if !ok || v == nil {
			continue
		}
		var n int64
		switch x := v.(type) {
		case int:
			n = int64(x)
		case int64:
			n = x
		case float64:
			n = int64(x)
		default:
			continue
		}
		if n <= 0 {
			continue
		}
		if n > 1_000_000_000_000 { // milliseconds
			n /= 1000
		}
		return time.Unix(n, 0).UTC(), true
	}
	return time.Time{}, false
}

// encodeChunks encodes rows to Parquet and splits the result when it exceeds
// maxBytes. targetBytes is the preferred chunk size used for the cheap
// pre-split estimate; maxBytes is the hard encoded-size cap. A single row
// larger than maxBytes is emitted alone (the size cap is best-effort for
// pathological rows, never drops data).
func encodeChunks(entity string, rows []map[string]any, targetBytes, maxBytes int64) ([]encodedChunk, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	if maxBytes <= 0 || len(rows) == 1 {
		return encodeRange(entity, rows, maxBytes)
	}
	if targetBytes <= 0 {
		targetBytes = maxBytes
	}
	if targetBytes > maxBytes {
		targetBytes = maxBytes
	}
	// Pre-split by the cheap row-size estimate so we do not encode a huge
	// buffer in one allocation before discovering it is over the limit.
	target := targetBytes * 3 / 4
	if target < 1 {
		target = 1
	}
	var groups [][]map[string]any
	start := 0
	var est int64
	for i, row := range rows {
		e := estimateRowBytes(row)
		if i > start && est+e > target {
			groups = append(groups, rows[start:i])
			start = i
			est = 0
		}
		est += e
	}
	if start < len(rows) {
		groups = append(groups, rows[start:])
	}
	var out []encodedChunk
	for _, g := range groups {
		chunks, err := encodeRange(entity, g, maxBytes)
		if err != nil {
			return nil, err
		}
		out = append(out, chunks...)
	}
	return out, nil
}

func encodeRange(entity string, rows []map[string]any, maxBytes int64) ([]encodedChunk, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	body, err := EncodeRows(entity, rows)
	if err != nil {
		return nil, err
	}
	if maxBytes <= 0 || int64(len(body)) <= maxBytes || len(rows) <= 1 {
		first, last := rangeOfRows(rows)
		return []encodedChunk{{rows: rows, first: first, last: last, body: body}}, nil
	}
	mid := len(rows) / 2
	left, err := encodeRange(entity, rows[:mid], maxBytes)
	if err != nil {
		return nil, err
	}
	right, err := encodeRange(entity, rows[mid:], maxBytes)
	if err != nil {
		return nil, err
	}
	return append(left, right...), nil
}

func rangeOfRows(rows []map[string]any) (int64, int64) {
	if len(rows) == 0 {
		return 0, 0
	}
	first := cursorOf(rows[0])
	last := first
	for _, r := range rows[1:] {
		c := cursorOf(r)
		if c < first {
			first = c
		}
		if c > last {
			last = c
		}
	}
	return first, last
}

// estimateRowsBytes is a cheap pre-encode size estimate used to trigger
// size-based flush before Parquet encoding. The authoritative cap is checked
// on the encoded bytes in encodeChunks.
func estimateRowsBytes(rows []map[string]any) int64 {
	var n int64
	for _, row := range rows {
		n += estimateRowBytes(row)
	}
	return n
}

func estimateRowBytes(row map[string]any) int64 {
	var n int64 = 64 // parquet/map overhead per row
	for k, v := range row {
		n += int64(len(k)) + 8
		switch x := v.(type) {
		case string:
			n += int64(len(x))
		case []string:
			for _, s := range x {
				n += int64(len(s))
			}
		case []any:
			for _, it := range x {
				if s, ok := it.(string); ok {
					n += int64(len(s))
				} else {
					n += 16
				}
			}
		case []byte:
			n += int64(len(x))
		case int, int64, int32, uint64, float64, bool:
			n += 8
		case nil:
		default:
			// fallback: rough fixed cost; avoid fmt allocations on hot path
			n += 32
		}
	}
	return n
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
