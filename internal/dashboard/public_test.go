package dashboard

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/runner"
	"github.com/chainlake/rpcstream/internal/storage"
	"github.com/chainlake/rpcstream/internal/watermark"
)

func publicTestConfig() *config.RuntimeConfig {
	return &config.RuntimeConfig{
		PipelineName: "PIPE_SENTINEL",
		PipelineMode: "realtime",
		ChainName:    "ethereum",
		Network:      "mainnet",
		ChainUID:     "evm:1",
		Entities:     []string{"ENTITY_SENTINEL"},
		SinkType:     "parquet_s3",
		Client: config.ClientRuntimeView{
			BaseURL: "https://RPC_USER_SENTINEL:RPC_PASS_SENTINEL@rpc.example.invalid/v1?apikey=RPC_API_KEY_SENTINEL",
		},
		Kafka: config.KafkaRuntimeView{
			BootstrapServers:    "KAFKA_USER_SENTINEL:KAFKA_PASS_SENTINEL@kafka.example.invalid:9092",
			TransactionalIDTmpl: "KAFKA_TMPL_SENTINEL",
		},
		S3: &config.S3Config{
			Endpoint:       "http://S3_ENDPOINT_SENTINEL:9000",
			Bucket:         "S3_BUCKET_SENTINEL",
			Prefix:         "S3_PREFIX_SENTINEL",
			AccessKeyEnv:   "S3_ACCESS_KEY_SENTINEL",
			SecretKeyEnv:   "S3_SECRET_KEY_SENTINEL",
			CheckpointPath: "/var/lib/FILESYSTEM_PATH_SENTINEL/checkpoint.json",
		},
		Databricks: &config.DatabricksConfig{
			Host:           "DATABRICKS_HOST_SENTINEL",
			TokenEnv:       "DATABRICKS_TOKEN_ENV_SENTINEL",
			Prefix:         "DATABRICKS_PREFIX_SENTINEL",
			CheckpointPath: "DATABRICKS_PATH_SENTINEL",
		},
		Flush: config.FlushConfig{IntervalSeconds: 300, TargetFileSizeMB: 128, MaxFileSizeMB: 512},
	}
}

func wmIdentityPublic() watermark.Identity {
	return watermark.Identity{
		Pipeline: "p", ChainUID: "evm:1", ChainType: "evm",
		Network: "mainnet", Mode: "realtime", PrimaryUnit: "block", Entities: []string{"block"},
	}
}

func publicKeys(t *testing.T, m map[string]any) map[string]bool {
	t.Helper()
	out := make(map[string]bool, len(m))
	for k := range m {
		out[k] = true
	}
	return out
}

func assertExactKeys(t *testing.T, name string, obj map[string]any, want ...string) {
	t.Helper()
	got := publicKeys(t, obj)
	if len(got) != len(want) {
		t.Fatalf("%s keys = %v, want %v", name, got, want)
	}
	for _, k := range want {
		if !got[k] {
			t.Fatalf("%s missing key %q; got %v", name, k, got)
		}
	}
}

func TestPublicOverviewSchemaAndApprovedFields(t *testing.T) {
	base := int64(100)
	wm := watermark.NewManager(wmIdentityPublic(), &base, 900, 1000, 0, 0)
	wm.MarkCompleted(101)
	head := int64(200)
	rateB := 1.8
	rateR := 72.0
	started := time.Now().Add(-time.Minute).UTC()
	lastProgressExpected := wm.LastAdvance()
	if lastProgressExpected == nil {
		t.Fatal("expected watermark advancement timestamp")
	}
	flushAt := time.Now().Add(-5 * time.Minute).UTC()
	procCursor := int64(150)
	agg := NewAggregator(Components{
		Config:    publicTestConfig(),
		Lifecycle: func() *Lifecycle { lc := NewLifecycle("realtime"); lc.SetRunnerActive(true); return lc }(),
		Tracker:   fakeTracker{head: &head},
		Watermark: wm,
		Runner: fakeRunnerStats{snap: runner.RuntimeStatsSnapshot{
			StartedAt: &started, ProcessedCursors: 3, FailedCursors: 1, ProcessedRows: 4800,
			BlocksPerSecond: &rateB, RowsPerSecond: &rateR, ProcessedCursor: &procCursor,
			LastSuccessfulProcessingAt: &started,
		}},
		Sink: fakeSink{name: "parquet_s3", supp: true, snap: &storage.SinkSnapshot{
			State: "buffering",
			Buffer: storage.BufferSnapshot{
				TotalBufferedRows: 4800, EstimatedBufferedBytes: 2129920, EntityCount: 1,
				Entities: []storage.EntityBufferSnapshot{{Entity: "block", BufferedRows: 4800, EstimatedBytes: 2129920}},
			},
			Policy: storage.FlushPolicySnapshot{MaxFlushIntervalMs: 300000},
			Flush: storage.FlushActivitySnapshot{
				SuccessfulFlushBatches: 4, FailedFlushBatches: 2, ParquetFilesPublished: 8,
				RowsFlushed: 45000, BytesWritten: 18973440, LastSuccessfulFlushAt: &flushAt,
				LastFlushCursorRange: &storage.CursorRange{First: 1, Last: 2},
				LastFlushError:       func() *string { s := "SINK_ERROR_SENTINEL"; return &s }(),
			},
		}},
	})
	ov := agg.PublicOverview()
	if ov.SchemaVersion != "1.0" {
		t.Fatalf("schema_version = %q", ov.SchemaVersion)
	}
	if ov.UpdatedAt.IsZero() || ov.UpdatedAt.Location() != time.UTC {
		t.Fatalf("updated_at = %v", ov.UpdatedAt)
	}
	raw, err := json.Marshal(ov)
	if err != nil {
		t.Fatal(err)
	}
	var top map[string]any
	if err := json.Unmarshal(raw, &top); err != nil {
		t.Fatal(err)
	}
	assertExactKeys(t, "top", top, "schema_version", "updated_at", "runtime", "network", "progress", "performance", "storage")
	assertExactKeys(t, "runtime", top["runtime"].(map[string]any), "status", "mode", "last_progress_at")
	assertExactKeys(t, "network", top["network"].(map[string]any), "chain", "network", "chain_id")
	assertExactKeys(t, "progress", top["progress"].(map[string]any), "chain_head", "processed_cursor", "commit_watermark", "lag_blocks")
	assertExactKeys(t, "performance", top["performance"].(map[string]any), "blocks_per_second", "rows_per_second", "processed_rows_session")
	assertExactKeys(t, "storage", top["storage"].(map[string]any), "capability", "buffered_rows", "estimated_buffered_bytes", "last_successful_flush_at", "successful_flush_batches_session", "rows_flushed_session", "bytes_written_session")

	// Timestamps serialize as UTC RFC3339-compatible strings.
	updated, ok := top["updated_at"].(string)
	if !ok || !strings.HasSuffix(updated, "Z") {
		t.Fatalf("updated_at json = %v", top["updated_at"])
	}
	if _, err := time.Parse(time.RFC3339Nano, updated); err != nil {
		t.Fatalf("updated_at not RFC3339: %v", err)
	}
	if ov.Runtime.Status != "running" || ov.Runtime.Mode == nil || *ov.Runtime.Mode != "realtime" {
		t.Fatalf("runtime = %+v", ov.Runtime)
	}
	if ov.Runtime.LastProgressAt == nil || !ov.Runtime.LastProgressAt.Equal(lastProgressExpected.UTC()) {
		t.Fatalf("last_progress_at = %v want %v", ov.Runtime.LastProgressAt, lastProgressExpected.UTC())
	}
	if ov.Network.Chain == nil || *ov.Network.Chain != "ethereum" ||
		ov.Network.Network == nil || *ov.Network.Network != "mainnet" ||
		ov.Network.ChainID == nil || *ov.Network.ChainID != "1" {
		t.Fatalf("network = %+v", ov.Network)
	}
	if ov.Progress.ChainHead == nil || *ov.Progress.ChainHead != 200 ||
		ov.Progress.ProcessedCursor == nil || *ov.Progress.ProcessedCursor != 150 ||
		ov.Progress.CommitWatermark == nil || *ov.Progress.CommitWatermark != 101 ||
		ov.Progress.LagBlocks == nil || *ov.Progress.LagBlocks != 99 {
		t.Fatalf("progress = %+v", ov.Progress)
	}
	if ov.Performance.BlocksPerSecond == nil || *ov.Performance.BlocksPerSecond != 1.8 ||
		ov.Performance.RowsPerSecond == nil || *ov.Performance.RowsPerSecond != 72.0 ||
		ov.Performance.ProcessedRowsSession == nil || *ov.Performance.ProcessedRowsSession != 4800 {
		t.Fatalf("performance = %+v", ov.Performance)
	}
	if ov.Storage.Capability != "micro_batch" ||
		ov.Storage.BufferedRows == nil || *ov.Storage.BufferedRows != 4800 ||
		ov.Storage.EstimatedBufferedBytes == nil || *ov.Storage.EstimatedBufferedBytes != 2129920 ||
		ov.Storage.LastSuccessfulFlushAt == nil || !ov.Storage.LastSuccessfulFlushAt.Equal(flushAt.UTC()) ||
		ov.Storage.SuccessfulFlushBatchesSession == nil || *ov.Storage.SuccessfulFlushBatchesSession != 4 ||
		ov.Storage.RowsFlushedSession == nil || *ov.Storage.RowsFlushedSession != 45000 ||
		ov.Storage.BytesWrittenSession == nil || *ov.Storage.BytesWrittenSession != 18973440 {
		t.Fatalf("storage = %+v", ov.Storage)
	}
}

func TestPublicRuntimeStatusMapping(t *testing.T) {
	cases := []struct {
		name string
		lc   *Lifecycle
		want string
	}{
		{"starting", NewLifecycle("realtime"), "starting"},
		{"running", func() *Lifecycle { lc := NewLifecycle("realtime"); lc.SetRunnerActive(true); return lc }(), "running"},
		{"stopping", func() *Lifecycle {
			lc := NewLifecycle("realtime")
			lc.SetRunnerActive(true)
			lc.RequestShutdown()
			return lc
		}(), "stopping"},
		{"stopped", func() *Lifecycle {
			lc := NewLifecycle("realtime")
			lc.SetRunnerActive(true)
			lc.Stop(StageRuntimeStopped)
			return lc
		}(), "stopped"},
		{"completed", func() *Lifecycle { lc := NewLifecycle("backfill"); lc.SetRunnerActive(true); lc.Complete(); return lc }(), "completed"},
		{"error", func() *Lifecycle {
			lc := NewLifecycle("realtime")
			lc.SetRunnerActive(true)
			lc.Fail("RAW_ERROR_SENTINEL")
			return lc
		}(), "degraded"},
		{"unknown-unexpected", func() *Lifecycle {
			lc := NewLifecycle("realtime")
			lc.mu.Lock()
			lc.state = State("unexpected-internal-state")
			lc.mu.Unlock()
			return lc
		}(), "unknown"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			agg := NewAggregator(Components{Config: publicTestConfig(), Lifecycle: tc.lc})
			ov := agg.PublicOverview()
			if ov.Runtime.Status != tc.want {
				t.Fatalf("status = %q, want %q", ov.Runtime.Status, tc.want)
			}
			raw, _ := json.Marshal(ov)
			if strings.Contains(string(raw), "RAW_ERROR_SENTINEL") || strings.Contains(string(raw), "unexpected-internal-state") {
				t.Fatalf("internal error/state leaked: %s", raw)
			}
		})
	}
	// Unavailable lifecycle -> unknown, no fabricated mode.
	agg := NewAggregator(Components{Config: publicTestConfig()})
	ov := agg.PublicOverview()
	if ov.Runtime.Status != "unknown" || ov.Runtime.Mode != nil {
		t.Fatalf("nil lifecycle runtime = %+v", ov.Runtime)
	}
	// Only supported public modes are exposed.
	for _, mode := range []string{"realtime", "backfill"} {
		lc := NewLifecycle(mode)
		ov := NewAggregator(Components{Lifecycle: lc}).PublicOverview()
		if ov.Runtime.Mode == nil || *ov.Runtime.Mode != mode {
			t.Fatalf("mode %q = %v", mode, ov.Runtime.Mode)
		}
	}
	ov = NewAggregator(Components{Lifecycle: NewLifecycle("internal-secret-mode")}).PublicOverview()
	if ov.Runtime.Mode != nil {
		t.Fatalf("unsupported mode should be null, got %q", *ov.Runtime.Mode)
	}
}

func TestPublicUnknownValuesSerializeAsNull(t *testing.T) {
	agg := NewAggregator(Components{})
	ov := agg.PublicOverview()
	if ov.Runtime.Status != "unknown" || ov.Runtime.Mode != nil || ov.Runtime.LastProgressAt != nil {
		t.Fatalf("runtime = %+v", ov.Runtime)
	}
	if ov.Network.Chain != nil || ov.Network.Network != nil || ov.Network.ChainID != nil {
		t.Fatalf("network = %+v", ov.Network)
	}
	if ov.Progress.ChainHead != nil || ov.Progress.ProcessedCursor != nil ||
		ov.Progress.CommitWatermark != nil || ov.Progress.LagBlocks != nil {
		t.Fatalf("progress = %+v", ov.Progress)
	}
	if ov.Performance.BlocksPerSecond != nil || ov.Performance.RowsPerSecond != nil ||
		ov.Performance.ProcessedRowsSession != nil {
		t.Fatalf("performance = %+v", ov.Performance)
	}
	if ov.Storage.Capability != "unknown" || ov.Storage.BufferedRows != nil ||
		ov.Storage.EstimatedBufferedBytes != nil || ov.Storage.LastSuccessfulFlushAt != nil ||
		ov.Storage.SuccessfulFlushBatchesSession != nil || ov.Storage.RowsFlushedSession != nil ||
		ov.Storage.BytesWrittenSession != nil {
		t.Fatalf("storage = %+v", ov.Storage)
	}
	raw, err := json.Marshal(ov)
	if err != nil {
		t.Fatal(err)
	}
	js := string(raw)
	for _, want := range []string{
		`"mode":null`, `"last_progress_at":null`,
		`"chain":null`, `"network":null`, `"chain_id":null`,
		`"chain_head":null`, `"processed_cursor":null`, `"commit_watermark":null`, `"lag_blocks":null`,
		`"blocks_per_second":null`, `"rows_per_second":null`, `"processed_rows_session":null`,
		`"buffered_rows":null`, `"estimated_buffered_bytes":null`, `"last_successful_flush_at":null`,
		`"successful_flush_batches_session":null`, `"rows_flushed_session":null`, `"bytes_written_session":null`,
	} {
		if !strings.Contains(js, want) {
			t.Fatalf("missing null field %s in %s", want, js)
		}
	}
}

func TestPublicMetricSemantics(t *testing.T) {
	base := int64(100)
	wm := watermark.NewManager(wmIdentityPublic(), &base, 900, 1000, 0, 0)
	head := int64(200)
	proc := int64(150)
	agg := NewAggregator(Components{
		Config:    publicTestConfig(),
		Tracker:   fakeTracker{head: &head},
		Watermark: wm,
		Runner: fakeRunnerStats{snap: runner.RuntimeStatsSnapshot{
			ProcessedCursor: &proc,
			ProcessedRows:   42,
			// No StartedAt -> session counter not yet known.
		}},
	})
	ov := agg.PublicOverview()
	// Commit watermark is durable cursor (100), never processed cursor (150).
	if ov.Progress.CommitWatermark == nil || *ov.Progress.CommitWatermark != 100 {
		t.Fatalf("commit watermark = %v", ov.Progress.CommitWatermark)
	}
	if ov.Progress.ProcessedCursor == nil || *ov.Progress.ProcessedCursor != 150 {
		t.Fatalf("processed cursor = %v", ov.Progress.ProcessedCursor)
	}
	if ov.Progress.ChainHead == nil || *ov.Progress.ChainHead != 200 {
		t.Fatalf("chain head = %v", ov.Progress.ChainHead)
	}
	if ov.Progress.LagBlocks == nil || *ov.Progress.LagBlocks != 100 {
		t.Fatalf("lag = %v, want head-commit=100", ov.Progress.LagBlocks)
	}
	// Last progress not fabricated from snapshot/updated_at or last processing.
	if ov.Runtime.LastProgressAt != nil {
		t.Fatalf("last_progress_at should be null, got %v", ov.Runtime.LastProgressAt)
	}
	if ov.Performance.ProcessedRowsSession != nil {
		t.Fatalf("session rows should be null before runner start: %v", *ov.Performance.ProcessedRowsSession)
	}
	// Watermark unavailable -> commit/lag null even when processed cursor is known.
	aggNoWM := NewAggregator(Components{
		Tracker: fakeTracker{head: &head},
		Runner:  fakeRunnerStats{snap: runner.RuntimeStatsSnapshot{ProcessedCursor: &proc}},
	})
	ov = aggNoWM.PublicOverview()
	if ov.Progress.CommitWatermark != nil || ov.Progress.LagBlocks != nil {
		t.Fatalf("watermark unavailable must be null: %+v", ov.Progress)
	}
	if ov.Progress.ProcessedCursor == nil || *ov.Progress.ProcessedCursor != 150 {
		t.Fatalf("processed cursor = %v", ov.Progress.ProcessedCursor)
	}
	// Head unavailable -> lag null.
	init := int64(100)
	aggNoHead := NewAggregator(Components{Watermark: watermark.NewManager(wmIdentityPublic(), &init, 900, 1000, 0, 0)})
	ov = aggNoHead.PublicOverview()
	if ov.Progress.ChainHead != nil || ov.Progress.LagBlocks != nil {
		t.Fatalf("chain head unavailable must null chain_head/lag: %+v", ov.Progress)
	}
	// Rolling rates passed through; zeros are preserved only when actually known.
	started := time.Now().Add(-time.Minute).UTC()
	bps, rps := 0.0, 0.0
	aggRates := NewAggregator(Components{Runner: fakeRunnerStats{snap: runner.RuntimeStatsSnapshot{
		StartedAt: &started, ProcessedRows: 0, BlocksPerSecond: &bps, RowsPerSecond: &rps,
	}}})
	ov = aggRates.PublicOverview()
	if ov.Performance.BlocksPerSecond == nil || *ov.Performance.BlocksPerSecond != 0 ||
		ov.Performance.RowsPerSecond == nil || *ov.Performance.RowsPerSecond != 0 ||
		ov.Performance.ProcessedRowsSession == nil || *ov.Performance.ProcessedRowsSession != 0 {
		t.Fatalf("known zero rates/session rows = %+v", ov.Performance)
	}
}

type nameOnlySink struct{}

func (nameOnlySink) Name() string { return "name-only" }

func TestPublicStorageCapabilities(t *testing.T) {
	// Non-micro-batch sink: capability none, all metrics null.
	aggNone := NewAggregator(Components{Sink: nameOnlySink{}})
	ov := aggNone.PublicOverview()
	if ov.Storage.Capability != "none" || ov.Storage.BufferedRows != nil ||
		ov.Storage.EstimatedBufferedBytes != nil || ov.Storage.LastSuccessfulFlushAt != nil ||
		ov.Storage.SuccessfulFlushBatchesSession != nil || ov.Storage.RowsFlushedSession != nil ||
		ov.Storage.BytesWrittenSession != nil {
		t.Fatalf("unsupported storage = %+v", ov.Storage)
	}
	// Snapshotter returning nil -> unknown, not fabricated zero/none.
	aggSnapNil := NewAggregator(Components{Sink: snapNilSink{}})
	ov = aggSnapNil.PublicOverview()
	if ov.Storage.Capability != "unknown" || ov.Storage.BufferedRows != nil {
		t.Fatalf("nil snapshot storage = %+v", ov.Storage)
	}
	// Micro-batch supported with known zero counters (pointers to zero, not null).
	aggZero := NewAggregator(Components{Sink: fakeSink{name: "parquet_s3", supp: true, snap: &storage.SinkSnapshot{}}})
	ov = aggZero.PublicOverview()
	if ov.Storage.Capability != "micro_batch" {
		t.Fatalf("capability = %q", ov.Storage.Capability)
	}
	if ov.Storage.BufferedRows == nil || *ov.Storage.BufferedRows != 0 ||
		ov.Storage.SuccessfulFlushBatchesSession == nil || *ov.Storage.SuccessfulFlushBatchesSession != 0 ||
		ov.Storage.RowsFlushedSession == nil || *ov.Storage.RowsFlushedSession != 0 ||
		ov.Storage.BytesWrittenSession == nil || *ov.Storage.BytesWrittenSession != 0 {
		t.Fatalf("zero micro-batch counters should be known zeros: %+v", ov.Storage)
	}
	if ov.Storage.LastSuccessfulFlushAt != nil {
		t.Fatalf("last flush should be null before first flush")
	}
}

type snapNilSink struct{}

func (snapNilSink) Name() string                    { return "nil-snap" }
func (snapNilSink) Snapshot() *storage.SinkSnapshot { return nil }

func TestPublicSecurityAllowlist(t *testing.T) {
	lc := NewLifecycle("realtime")
	lc.SetRunnerActive(true)
	lc.Fail("RAW_ERROR_SENTINEL https://rawuser:rawpass@internal.invalid/?token=RAW_TOKEN_SENTINEL")
	head := int64(200)
	proc := int64(150)
	base := int64(100)
	wm := watermark.NewManager(wmIdentityPublic(), &base, 900, 1000, 0, 0)
	sinkSnap := &storage.SinkSnapshot{
		State: "flushing",
		Buffer: storage.BufferSnapshot{
			TotalBufferedRows: 10, EstimatedBufferedBytes: 1024, EntityCount: 1,
			Entities: []storage.EntityBufferSnapshot{{
				Entity: "ENTITY_SENTINEL", BufferedRows: 10, EstimatedBytes: 1024,
				FirstCursor: func() *int64 { v := int64(11); return &v }(),
				LastCursor:  func() *int64 { v := int64(22); return &v }(),
			}},
		},
		Policy: storage.FlushPolicySnapshot{
			MaxFlushIntervalMs: 300000, ActiveTriggerPolicy: "POLICY_SENTINEL",
		},
		Flush: storage.FlushActivitySnapshot{
			SuccessfulFlushBatches: 2, RowsFlushed: 10, BytesWritten: 100,
			LastFlushError:       func() *string { s := "SINK_ERROR_SENTINEL"; return &s }(),
			LastFlushCursorRange: &storage.CursorRange{First: 33, Last: 44},
		},
	}
	agg := NewAggregator(Components{
		Config:    publicTestConfig(),
		Lifecycle: lc,
		Tracker:   fakeTracker{head: &head},
		Watermark: wm,
		Runner:    fakeRunnerStats{snap: runner.RuntimeStatsSnapshot{ProcessedCursor: &proc, StartedAt: &time.Time{}, ProcessedRows: 10}},
		Sink:      fakeSink{name: "SINK_NAME_SENTINEL", supp: true, snap: sinkSnap},
	})
	raw, err := json.Marshal(agg.PublicOverview())
	if err != nil {
		t.Fatal(err)
	}
	js := string(raw)
	sentinels := []string{
		"PIPE_SENTINEL", "ENTITY_SENTINEL",
		"RPC_USER_SENTINEL", "RPC_PASS_SENTINEL", "RPC_API_KEY_SENTINEL", "rpc.example.invalid",
		"KAFKA_USER_SENTINEL", "KAFKA_PASS_SENTINEL", "KAFKA_TMPL_SENTINEL", "kafka.example.invalid",
		"S3_ENDPOINT_SENTINEL", "S3_BUCKET_SENTINEL", "S3_PREFIX_SENTINEL", "S3_ACCESS_KEY_SENTINEL", "S3_SECRET_KEY_SENTINEL",
		"FILESYSTEM_PATH_SENTINEL", "DATABRICKS_HOST_SENTINEL", "DATABRICKS_TOKEN_ENV_SENTINEL",
		"DATABRICKS_PREFIX_SENTINEL", "DATABRICKS_PATH_SENTINEL",
		"RAW_ERROR_SENTINEL", "RAW_TOKEN_SENTINEL", "SINK_ERROR_SENTINEL", "SINK_NAME_SENTINEL",
		"POLICY_SENTINEL",
	}
	for _, s := range sentinels {
		if strings.Contains(js, s) {
			t.Fatalf("public response leaked sentinel %q: %s", s, js)
		}
	}
	// Internal-only field names must not appear in the public JSON.
	for _, internalName := range []string{
		`"state"`, `"stage"`, `"error"`, `"rpc"`, `"pipeline"`, `"sink"`, `"entities"`,
		`"failed_gaps"`, `"pending_completed_cursors"`, `"failed_cursors"`, `"processed_cursors"`,
		`"current_limit"`, `"inflight"`, `"breaker_state"`, `"policy"`, `"flush"`,
	} {
		if strings.Contains(js, internalName) {
			t.Fatalf("public response contains internal field %s: %s", internalName, js)
		}
	}
}

func TestPublicConcurrentSnapshotsAndUpdates(t *testing.T) {
	lc := NewLifecycle("realtime")
	head := int64(500)
	base := int64(400)
	wm := watermark.NewManager(wmIdentityPublic(), &base, 900, 1000, 0, 0)
	proc := int64(450)
	agg := NewAggregator(Components{
		Config:    publicTestConfig(),
		Lifecycle: lc,
		Tracker:   fakeTracker{head: &head},
		Watermark: wm,
		Runner:    fakeRunnerStats{snap: runner.RuntimeStatsSnapshot{StartedAt: &time.Time{}, ProcessedRows: 10, ProcessedCursor: &proc}},
		Sink:      fakeSink{name: "parquet_s3", supp: true, snap: &storage.SinkSnapshot{Buffer: storage.BufferSnapshot{TotalBufferedRows: 10}}},
	})
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			lc.SetRunnerActive(true)
			lc.RequestShutdown()
			lc.Stop(StageRuntimeStopped)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			wm.MarkCompleted(int64(401 + i))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			ov := agg.PublicOverview()
			if ov == nil || ov.Runtime.Status == "" || ov.SchemaVersion != PublicSchemaVersion {
				t.Errorf("bad overview: %+v", ov)
				return
			}
		}
	}()
	wg.Wait()
}
