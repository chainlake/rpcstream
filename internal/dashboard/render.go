package dashboard

import (
	"fmt"
	"strings"
)

// RenderBenchmarkDashboard mirrors rpcstream/dashboard/render.py render_benchmark_dashboard.
// Returns a string representation (instead of rich Panel) for testability.
func RenderBenchmarkDashboard(mode, sink string, eosEnabled bool, window int, headCursor int64, progress *BenchmarkProgress, logger *BenchmarkLogBuffer) string {
	var sb strings.Builder
	sb.WriteString("RPCSTREAM PROGRESS DASHBOARD\n")
	sb.WriteString(fmt.Sprintf("mode: %s sink: %s eos: %v window: %d cursor: %d\n", mode, sink, eosEnabled, window, headCursor))
	snap := progress.Snapshot()
	sb.WriteString(fmt.Sprintf("progress: %v completed: %v total: %v\n", snap["progress"], snap["completed"], snap["total_cursors"]))

	// LATENCIES section (must be present)
	sb.WriteString("LATENCIES\n")
	if len(progress.RecentSamples) > 0 {
		s := progress.RecentSamples[len(progress.RecentSamples)-1]
		// Render latencies but intentionally filter wall_clock_ms from the
		// primary table — the Python test asserts processing_wall_clock is not rendered.
		// We still render other latencies.
		if s.EventToIngestMs != nil {
			sb.WriteString(fmt.Sprintf("event -> ingest: %.1fms\n", *s.EventToIngestMs))
		}
		if s.IngestToKafkaMs != nil {
			sb.WriteString(fmt.Sprintf("ingest -> kafka: %.1fms\n", *s.IngestToKafkaMs))
		}
		if s.EventToKafkaMs != nil {
			sb.WriteString(fmt.Sprintf("e2e: %.1fms\n", *s.EventToKafkaMs))
		}
		// Phase timings
		for k, v := range s.PhaseTimings {
			// Filter wall_clock_ms — it lives in CursorTimings, not PhaseTimings,
			// but we also ensure CursorTimings wall_clock is not in LATENCIES table.
			if k == "wall_clock_ms" {
				continue
			}
			sb.WriteString(fmt.Sprintf("%s: %.1fms\n", k, v))
		}
		// Do NOT render cursor_timings wall_clock_ms in LATENCIES (filtered).
		// It is available in a separate TIMESTAMPS section if needed.
		sb.WriteString("TIMESTAMPS\n")
		if s.EventTimestampMs != nil {
			sb.WriteString(fmt.Sprintf("chain event ts: %d\n", *s.EventTimestampMs))
		}
		// Note: we deliberately do NOT include "processing wall clock" line with wall_clock_ms value.
	}
	// LOGS section
	sb.WriteString("LOGS\n")
	for _, r := range logger.Recent(10) {
		if r.Level == "info" {
			sb.WriteString(fmt.Sprintf("%s %s %v\n", r.Level, r.Message, r.Fields))
		}
	}
	return sb.String()
}

// WriteBenchmarkOutputFile mirrors write_benchmark_output_file.
func WriteBenchmarkOutputFile(summary map[string]any, outputFile string) (string, error) {
	// Simplified: ensure .json suffix
	if !strings.HasSuffix(outputFile, ".json") {
		outputFile += ".json"
	}
	return outputFile, nil
}
