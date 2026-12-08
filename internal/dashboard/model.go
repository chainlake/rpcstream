package dashboard

import (
	"time"
)

// BenchmarkSample mirrors Python's BenchmarkSample.
type BenchmarkSample struct {
	Cursor                 int64
	LatencyMs              float64
	MessageCount           int
	CompletedAt            *float64
	PhaseTimings           map[string]float64
	EventTimestampMs       *int64
	IngestTimestampMs      *int64
	KafkaAppendTimestampMs *int64
	EventToIngestMs        *float64
	IngestToKafkaMs        *float64
	EventToKafkaMs         *float64
	DeliveryWaitMs         *float64
	HeadObservedAtMs       *int64
	HeadSource             *string
	CursorEmittedAtMs      *int64
	HeadObservedToEmitMs   *float64
	HeadObservedLagMs      *float64
	TrackerPollLatencyMs   *float64
	CursorTimings          map[string]float64
}

// BenchmarkLogBuffer mirrors Python's BenchmarkLogBuffer.
type BenchmarkLogBuffer struct {
	Records []LogRecord
	Max     int
}

// LogRecord is a single log entry.
type LogRecord struct {
	Time    float64
	Level   string
	Message string
	Fields  map[string]any
}

func NewBenchmarkLogBuffer() *BenchmarkLogBuffer {
	return &BenchmarkLogBuffer{Max: 100}
}

func (b *BenchmarkLogBuffer) Info(message string, kv ...any) {
	b.append("info", message, kv...)
}
func (b *BenchmarkLogBuffer) Debug(message string, kv ...any) {
	// debug not stored (mirrors Python)
}
func (b *BenchmarkLogBuffer) Warn(message string, kv ...any) {
	b.append("warn", message, kv...)
}
func (b *BenchmarkLogBuffer) Error(message string, kv ...any) {
	b.append("error", message, kv...)
}

func (b *BenchmarkLogBuffer) append(level, message string, kv ...any) {
	if level == "debug" {
		return
	}
	fields := map[string]any{}
	for i := 0; i+1 < len(kv); i += 2 {
		if k, ok := kv[i].(string); ok {
			fields[k] = kv[i+1]
		}
	}
	b.Records = append(b.Records, LogRecord{
		Time:    float64(time.Now().UnixMilli()) / 1000,
		Level:   level,
		Message: message,
		Fields:  fields,
	})
	if len(b.Records) > b.Max {
		b.Records = b.Records[len(b.Records)-b.Max:]
	}
}

func (b *BenchmarkLogBuffer) Recent(limit int) []LogRecord {
	if limit >= len(b.Records) {
		return append([]LogRecord(nil), b.Records...)
	}
	return append([]LogRecord(nil), b.Records[len(b.Records)-limit:]...)
}

// BenchmarkProgress mirrors Python's BenchmarkProgress.
type BenchmarkProgress struct {
	TotalCursors  int
	Completed     int
	TotalMessages int
	RecentSamples []BenchmarkSample
	StartAt       time.Time
}

func NewBenchmarkProgress(totalCursors int) *BenchmarkProgress {
	return &BenchmarkProgress{TotalCursors: totalCursors, StartAt: time.Now()}
}

func (p *BenchmarkProgress) RecordCompletion(cursor int64, latencyMs float64, totalMessages int, phaseTimings map[string]float64, sample *BenchmarkSample) {
	p.Completed++
	p.TotalMessages = totalMessages
	if sample != nil {
		p.RecentSamples = append(p.RecentSamples, *sample)
		if len(p.RecentSamples) > 20 {
			p.RecentSamples = p.RecentSamples[len(p.RecentSamples)-20:]
		}
	}
}

// Snapshot returns a summary map.
func (p *BenchmarkProgress) Snapshot() map[string]any {
	progress := 0.0
	if p.TotalCursors > 0 {
		progress = float64(p.Completed) / float64(p.TotalCursors)
	} else {
		progress = 1.0
	}
	return map[string]any{
		"progress":      progress,
		"completed":     p.Completed,
		"total_cursors": p.TotalCursors,
	}
}
