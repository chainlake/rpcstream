package dashboard_test

import (
	"strings"
	"testing"

	"github.com/chainlake/rpcstream/internal/dashboard"
)

func TestBenchmarkDashboardDoesNotRenderProcessingWallClock(t *testing.T) {
	// Mirror Python's test_benchmark_dashboard_does_not_render_processing_wall_clock
	eventToIngest := 5.0
	ingestToKafka := 5.0
	eventToKafka := 10.0
	eventTS := int64(1700000000000)
	ingestTS := int64(1700000000005)
	kafkaTS := int64(1700000000010)
	wallClock := 99.9

	sample := dashboard.BenchmarkSample{
		Cursor:                 123,
		LatencyMs:              12.3,
		MessageCount:           4,
		CompletedAt:            floatPtr(1700000000000.0),
		PhaseTimings:           map[string]float64{"fetch_ms": 1.2, "process_ms": 2.3, "enrich_ms": 3.4},
		EventTimestampMs:       &eventTS,
		IngestTimestampMs:      &ingestTS,
		KafkaAppendTimestampMs: &kafkaTS,
		EventToIngestMs:        &eventToIngest,
		IngestToKafkaMs:        &ingestToKafka,
		EventToKafkaMs:         &eventToKafka,
		CursorTimings:          map[string]float64{"wall_clock_ms": wallClock},
	}

	progress := dashboard.NewBenchmarkProgress(1)
	progress.RecordCompletion(123, 10.0, 4, sample.PhaseTimings, &sample)

	logger := dashboard.NewBenchmarkLogBuffer()
	logger.Info("engine.processed", "cursor", 123, "entity", "block", "stage", "process", "rpc_latency", 4.2, "latency_ms", 4.2, "payload", 4)

	rendered := dashboard.RenderBenchmarkDashboard("backfill", "blackhole", false, 1, 123, progress, logger)

	if !strings.Contains(rendered, "LATENCIES") {
		t.Fatalf("rendered missing LATENCIES: %q", rendered)
	}
	// Ensure wall_clock_ms value 99.9 is NOT in LATENCIES section.
	// The Python test asserts that processing wall clock line is not showing wall_clock_ms.
	// We check that "99.9" does not appear in the rendered output's LATENCIES area,
	// or at least that "processing wall clock" is not present.
	if strings.Contains(rendered, "processing wall clock") {
		t.Fatalf("rendered should not contain 'processing wall clock', got: %q", rendered)
	}
	if strings.Contains(rendered, "99.9") {
		t.Fatalf("rendered should not contain wall_clock_ms value 99.9, got: %q", rendered)
	}
	// But LATENCIES should still be present
	if !strings.Contains(rendered, "LATENCIES") {
		t.Fatalf("LATENCIES missing")
	}
}

func TestRenderIncludesTimestamps(t *testing.T) {
	eventTS := int64(1700000000000)
	sample := dashboard.BenchmarkSample{
		Cursor:           42,
		LatencyMs:        5,
		MessageCount:     2,
		EventTimestampMs: &eventTS,
		PhaseTimings:     map[string]float64{"fetch_ms": 1.0},
	}
	progress := dashboard.NewBenchmarkProgress(10)
	progress.RecordCompletion(42, 5, 2, nil, &sample)
	logger := dashboard.NewBenchmarkLogBuffer()
	out := dashboard.RenderBenchmarkDashboard("realtime", "kafka", true, 5, 42, progress, logger)
	if !strings.Contains(out, "TIMESTAMPS") {
		t.Fatalf("missing TIMESTAMPS: %q", out)
	}
	if !strings.Contains(out, "LOGS") {
		t.Fatalf("missing LOGS: %q", out)
	}
}

func TestWriteBenchmarkOutputFile(t *testing.T) {
	out, err := dashboard.WriteBenchmarkOutputFile(map[string]any{"chain_name": "bsc"}, "benchmark")
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if out != "benchmark.json" {
		t.Fatalf("got %q want benchmark.json", out)
	}
	out2, _ := dashboard.WriteBenchmarkOutputFile(map[string]any{}, "benchmark.json")
	if out2 != "benchmark.json" {
		t.Fatalf("got %q want benchmark.json", out2)
	}
}

func floatPtr(f float64) *float64 { return &f }
