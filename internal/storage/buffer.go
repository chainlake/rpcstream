package storage

import "time"

// entityBuffer holds rows for one entity before the next micro-batch flush.
//
// Known entities use the compact column-aligned layout below: each row keeps
// only the schema-field values in a flat []any (plus cursor, event-date
// seconds and its payload-size estimate) instead of a full map[string]any per
// row. This removes the per-row Go map overhead while preserving the original
// value types needed by the Parquet encoder. Unknown entities fall back to
// raw []map[string]any so the existing flush-time schema error/requeue path is
// unchanged.
type entityBuffer struct {
	layout *parquetLayout // non-nil => compact storage below; nil => raw rows
	rows   []map[string]any

	vals    []any   // len = count * len(layout.fields)
	cursors []int64 // one per compact row
	times   []int64 // event-date unix seconds per compact row; 0 = fallback
	sizes   []int64 // per-row estimateRowBytes at enqueue

	first int64 // min cursor in buffer (filenames must be monotonic for idempotent reruns)
	last  int64 // max cursor in buffer
	bytes int64
	since time.Time
}

func (b *entityBuffer) count() int {
	if b == nil {
		return 0
	}
	if b.layout != nil {
		return len(b.cursors)
	}
	return len(b.rows)
}

// rowEventUnixSec extracts the row event timestamp used for Hive
// event_date partitioning, returning 0 when absent (fallback to buffer since).
func rowEventUnixSec(row map[string]any) int64 {
	if ts, ok := rowEventTime(row); ok {
		return ts.Unix()
	}
	return 0
}

func (b *entityBuffer) noteCursor(cursor int64, now time.Time) {
	if b.count() == 0 {
		b.first = cursor
		b.last = cursor
		b.since = now
		return
	}
	if cursor < b.first {
		b.first = cursor
	}
	if cursor > b.last {
		b.last = cursor
	}
}

func (b *entityBuffer) appendCompactRow(layout *parquetLayout, row map[string]any, cursor, eventSec, size int64, now time.Time) {
	if b.layout == nil {
		b.layout = layout
	}
	b.noteCursor(cursor, now)
	for _, f := range layout.fields {
		b.vals = append(b.vals, row[f.Name])
	}
	b.cursors = append(b.cursors, cursor)
	b.times = append(b.times, eventSec)
	b.sizes = append(b.sizes, size)
	b.bytes += size
}

func (b *entityBuffer) appendRawRow(row map[string]any, cursor, size int64, now time.Time) {
	b.noteCursor(cursor, now)
	b.rows = append(b.rows, row)
	b.bytes += size
}

// splitEntityBufferByCursor partitions a detached buffer into rows at or below
// target and rows above it. It is only used for the mixed reorg/replay case
// where the buffer contains cursors on both sides of the watermark.
func splitEntityBufferByCursor(buf *entityBuffer, target int64) (*entityBuffer, *entityBuffer) {
	take := &entityBuffer{layout: buf.layout, since: buf.since}
	keep := &entityBuffer{layout: buf.layout, since: buf.since}
	if buf.layout == nil {
		for _, row := range buf.rows {
			c := cursorOf(row)
			sz := estimateRowBytes(row)
			dst := keep
			if c <= target {
				dst = take
			}
			dst.appendRawRow(row, c, sz, buf.since)
		}
	} else {
		width := len(buf.layout.fields)
		for i, c := range buf.cursors {
			dst := keep
			if c <= target {
				dst = take
			}
			dst.noteCursor(c, buf.since)
			start := i * width
			dst.vals = append(dst.vals, buf.vals[start:start+width]...)
			dst.cursors = append(dst.cursors, c)
			dst.times = append(dst.times, buf.times[i])
			sz := buf.sizes[i]
			dst.sizes = append(dst.sizes, sz)
			dst.bytes += sz
		}
	}
	if take.count() == 0 {
		take = nil
	}
	if keep.count() == 0 {
		keep = nil
	}
	return take, keep
}

// prependBuffer merges added rows in front of cur rows, matching the legacy
// requeue ordering (failed batch rows before newly arrived rows).
func prependBuffer(cur, added *entityBuffer) {
	if cur == nil || added == nil || added.count() == 0 {
		return
	}
	if cur.count() == 0 {
		cur.layout = added.layout
		cur.rows = added.rows
		cur.vals = added.vals
		cur.cursors = added.cursors
		cur.times = added.times
		cur.sizes = added.sizes
		cur.first = added.first
		cur.last = added.last
		cur.bytes = added.bytes
		return
	}
	if cur.layout != nil && added.layout != nil {
		vals := make([]any, 0, len(added.vals)+len(cur.vals))
		vals = append(vals, added.vals...)
		vals = append(vals, cur.vals...)
		cur.vals = vals
		cur.cursors = append(append([]int64(nil), added.cursors...), cur.cursors...)
		cur.times = append(append([]int64(nil), added.times...), cur.times...)
		cur.sizes = append(append([]int64(nil), added.sizes...), cur.sizes...)
	} else {
		cur.rows = append(added.rows, cur.rows...)
	}
	if added.first < cur.first {
		cur.first = added.first
	}
	if added.last > cur.last {
		cur.last = added.last
	}
	cur.bytes += added.bytes
}

// releaseRows drops references to buffered values so the GC can reclaim them
// once a batch has been encoded and committed to its journal.
func (b *entityBuffer) releaseRows() {
	if b == nil {
		return
	}
	b.rows = nil
	b.vals = nil
	b.cursors = nil
	b.times = nil
	b.sizes = nil
	b.bytes = 0
	b.first = 0
	b.last = 0
}
