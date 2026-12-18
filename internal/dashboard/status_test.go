package dashboard

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/rpc"
	"github.com/chainlake/rpcstream/internal/runner"
	"github.com/chainlake/rpcstream/internal/storage"
	"github.com/chainlake/rpcstream/internal/tracker"
	"github.com/chainlake/rpcstream/internal/watermark"
)

type fakeTracker struct {
	head *int64
}

func (f fakeTracker) GetLatest() *int64 { return f.head }

type fakeRunnerStats struct {
	snap runner.RuntimeStatsSnapshot
}

func (f fakeRunnerStats) StatsSnapshot() runner.RuntimeStatsSnapshot { return f.snap }

type fakeSink struct {
	name string
	snap *storage.SinkSnapshot
	supp bool
}

func (f fakeSink) Name() string { return f.name }
func (f fakeSink) Snapshot() *storage.SinkSnapshot {
	if !f.supp {
		return nil
	}
	return f.snap
}

func wmIdentity() watermark.Identity {
	return watermark.Identity{
		Pipeline: "p", ChainUID: "evm:56", ChainType: "evm",
		Network: "mainnet", Mode: "realtime", PrimaryUnit: "block", Entities: []string{"block"},
	}
}

func TestAggregatorUnknownHeadAndWatermark(t *testing.T) {
	cfg := &config.RuntimeConfig{
		PipelineName: "p", PipelineMode: "realtime", ChainName: "bsc", Network: "mainnet",
		ChainUID: "evm:56", Entities: []string{"block"}, SinkType: "parquet_s3",
		Scheduler: config.SchedulerRuntimeView{MaxInflight: 20},
		Engine:    config.EngineRuntimeView{Concurrency: 2},
		Flush:     config.FlushConfig{IntervalSeconds: 300, TargetFileSizeMB: 128, MaxFileSizeMB: 512},
	}
	lc := NewLifecycle("realtime")
	wm := watermark.NewManager(wmIdentity(), nil, 900, 1000, 0, 0)
	tr := tracker.New(nil, time.Second)
	agg := NewAggregator(Components{
		Config:    cfg,
		Lifecycle: lc,
		Tracker:   tr,
		Watermark: wm,
		Scheduler: rpc.NewScheduler(nil, rpc.DefaultSchedulerConfig()),
	})
	st := agg.Status()
	if st.Runtime.State != StateStarting || st.Runtime.Stage != StageProcessStarted {
		t.Fatalf("runtime = %+v", st.Runtime)
	}
	if st.Progress.ChainHead != nil || st.Progress.CommitWatermark != nil || st.Progress.LagBlocks != nil {
		t.Fatalf("unknown progress should be null: %+v", st.Progress)
	}
	if st.Progress.LastWatermarkAdvanceAt != nil {
		t.Fatalf("last advance should be null: %+v", st.Progress)
	}
	if st.Progress.FailedGaps == nil || *st.Progress.FailedGaps != 0 ||
		st.Progress.PendingCompletedCursors == nil || *st.Progress.PendingCompletedCursors != 0 {
		t.Fatalf("gap counters = %+v", st.Progress)
	}
	raw, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	js := string(raw)
	for _, want := range []string{`"chain_head":null`, `"commit_watermark":null`, `"lag_blocks":null`, `"last_watermark_advance_at":null`} {
		if !strings.Contains(js, want) {
			t.Fatalf("missing %s in %s", want, js)
		}
	}
	// Unknown chain head while watermark known: lag stays null.
	init := int64(100)
	agg2 := NewAggregator(Components{
		Config:    cfg,
		Lifecycle: lc,
		Tracker:   fakeTracker{head: nil},
		Watermark: watermark.NewManager(wmIdentity(), &init, 900, 1000, 0, 0),
	})
	p2 := agg2.Status().Progress
	if p2.ChainHead != nil || p2.LagBlocks != nil {
		t.Fatalf("chain head/lag should be null: %+v", p2)
	}
	if p2.CommitWatermark == nil || *p2.CommitWatermark != 100 {
		t.Fatalf("commit watermark = %v", p2.CommitWatermark)
	}
	// Unknown watermark while chain head known: lag stays null.
	head := int64(200)
	agg3 := NewAggregator(Components{
		Config:    cfg,
		Tracker:   fakeTracker{head: &head},
		Watermark: watermark.NewManager(wmIdentity(), nil, 900, 1000, 0, 0),
	})
	p3 := agg3.Status().Progress
	if p3.ChainHead == nil || *p3.ChainHead != 200 {
		t.Fatalf("chain head = %v", p3.ChainHead)
	}
	if p3.CommitWatermark != nil || p3.LagBlocks != nil {
		t.Fatalf("watermark/lag should be null: %+v", p3)
	}
}

func TestAggregatorProgressPerformanceRPCSink(t *testing.T) {
	cfg := &config.RuntimeConfig{
		PipelineName: "p", PipelineMode: "realtime", ChainName: "bsc", Network: "mainnet",
		ChainUID: "evm:56", Entities: []string{"block"},
		Scheduler: config.SchedulerRuntimeView{MaxInflight: 20},
	}
	base := int64(100)
	wm := watermark.NewManager(wmIdentity(), &base, 900, 1000, 0, 0)
	wm.MarkFailed(102)
	wm.MarkCompleted(101)
	wm.MarkCompleted(104)
	head := int64(110)
	sc := rpc.NewScheduler(nil, rpc.SchedulerConfig{MinInflight: 1, MaxInflight: 20, InitialInflight: 5, BreakerEnabled: false})
	rate := 1.5
	rowsRate := 25.5
	started := time.Now().Add(-time.Minute)
	lastOK := time.Now().Add(-time.Second)
	lc := NewLifecycle("realtime")
	lc.SetRunnerActive(true)
	sinkSnap := &storage.SinkSnapshot{
		State:  "buffering",
		Buffer: storage.BufferSnapshot{TotalBufferedRows: 10, EstimatedBufferedBytes: 1024, EntityCount: 1},
		Policy: storage.FlushPolicySnapshot{MaxFlushIntervalMs: 300000, TargetFileBytes: 128 << 20, MaxFileBytes: 512 << 20, FlushOnShutdown: true},
		Flush:  storage.FlushActivitySnapshot{SuccessfulFlushBatches: 2, RowsFlushed: 50},
	}
	agg := NewAggregator(Components{
		Config:    cfg,
		Lifecycle: lc,
		Tracker:   fakeTracker{head: &head},
		Watermark: wm,
		Scheduler: sc,
		Runner: fakeRunnerStats{snap: runner.RuntimeStatsSnapshot{
			StartedAt: &started, ProcessedCursors: 7, FailedCursors: 1, ProcessedRows: 42,
			BlocksPerSecond: &rate, RowsPerSecond: &rowsRate, LastSuccessfulProcessingAt: &lastOK,
		}},
		Sink: fakeSink{name: "parquet_s3", supp: true, snap: sinkSnap},
	})
	st := agg.Status()
	if st.Timestamp.IsZero() {
		t.Fatal("missing timestamp")
	}
	if st.Progress.ChainHead == nil || *st.Progress.ChainHead != 110 ||
		st.Progress.CommitWatermark == nil || *st.Progress.CommitWatermark != 101 ||
		st.Progress.LagBlocks == nil || *st.Progress.LagBlocks != 9 {
		t.Fatalf("progress = %+v", st.Progress)
	}
	if st.Progress.FailedGaps == nil || *st.Progress.FailedGaps != 1 ||
		st.Progress.PendingCompletedCursors == nil || *st.Progress.PendingCompletedCursors != 1 {
		t.Fatalf("gap progress = %+v", st.Progress)
	}
	if st.Progress.LastWatermarkAdvanceAt == nil {
		t.Fatal("expected last watermark advance timestamp")
	}
	if st.Performance.ProcessedCursors != 7 || st.Performance.ProcessedRows != 42 ||
		st.Performance.BlocksPerSecond == nil || *st.Performance.BlocksPerSecond != 1.5 {
		t.Fatalf("performance = %+v", st.Performance)
	}
	if st.RPC.CurrentLimit == nil || *st.RPC.CurrentLimit != 5 ||
		st.RPC.Inflight == nil || *st.RPC.Inflight != 0 ||
		st.RPC.BreakerState == nil || *st.RPC.BreakerState != "closed" ||
		st.RPC.Tripped == nil || *st.RPC.Tripped {
		t.Fatalf("rpc = %+v", st.RPC)
	}
	if !st.Sink.Supported || st.Sink.Capability != "micro_batch" || st.Sink.State == nil || *st.Sink.State != "buffering" ||
		st.Sink.Buffer == nil || st.Sink.Buffer.TotalBufferedRows != 10 ||
		st.Sink.Flush == nil || st.Sink.Flush.SuccessfulFlushBatches != 2 {
		t.Fatalf("sink = %+v", st.Sink)
	}
	// Sink without snapshot capability reports capability none, not fake values.
	aggUnsup := NewAggregator(Components{Config: cfg, Sink: fakeSink{name: "kafka", supp: false}})
	ss := aggUnsup.Status().Sink
	if ss.Supported || ss.Capability != "none" || ss.State != nil || ss.Buffer != nil || ss.Policy != nil || ss.Flush != nil {
		t.Fatalf("unsupported sink = %+v", ss)
	}
}

func TestAggregatorSanitizedConfiguration(t *testing.T) {
	cfg := &config.RuntimeConfig{
		PipelineName: "pipe-secret-safe",
		PipelineMode: "realtime",
		ChainName:    "bsc",
		Network:      "mainnet",
		ChainUID:     "evm:56",
		Entities:     []string{"block", "log"},
		SinkType:     "parquet_s3",
		Engine:       config.EngineRuntimeView{Concurrency: 4},
		Scheduler:    config.SchedulerRuntimeView{MaxInflight: 20},
		Client:       config.ClientRuntimeView{BaseURL: "https://rpcuser:rpcpass@rpc.example.com/v1?apikey=RPC_SECRET"},
		Kafka:        config.KafkaRuntimeView{BootstrapServers: "kafka://user:kafkapass@broker:9092", TransactionalIDTmpl: "tmpl-secret"},
		S3: &config.S3Config{
			Endpoint: "http://miniouser:miniopass@minio:9000", Bucket: "lakehouse",
			AccessKeyEnv: "S3_ACCESS_KEY", SecretKeyEnv: "S3_SECRET_KEY",
		},
		Databricks: &config.DatabricksConfig{Host: "https://dbc.example.com", TokenEnv: "DATABRICKS_TOKEN"},
		Flush: config.FlushConfig{
			IntervalSeconds: 300, TargetFileSizeMB: 128, MaxFileSizeMB: 512,
		},
	}
	agg := NewAggregator(Components{
		Config:    cfg,
		Lifecycle: NewLifecycle("realtime"),
	})
	st := agg.Status()
	raw, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	js := string(raw)
	for _, secret := range []string{
		"rpcuser", "rpcpass", "RPC_SECRET", "kafkapass", "miniopass",
		"rpc.example.com", "broker:9092", "minio:9000", "dbc.example.com",
		"S3_ACCESS_KEY", "DATABRICKS_TOKEN", "tmpl-secret",
	} {
		if strings.Contains(js, secret) {
			t.Fatalf("status JSON leaked %q: %s", secret, js)
		}
	}
	p := st.Pipeline
	if p.Name != "pipe-secret-safe" || p.Chain != "bsc" || p.Network != "mainnet" || p.Mode != "realtime" ||
		p.Sink != "parquet_s3" || p.EngineConcurrency != 4 || p.RPCMaxInflight != 20 {
		t.Fatalf("pipeline summary = %+v", p)
	}
	if p.ChainID == nil || *p.ChainID != "56" {
		t.Fatalf("chain_id = %v", p.ChainID)
	}
	if len(p.Entities) != 2 || p.Entities[0] != "block" || p.Entities[1] != "log" {
		t.Fatalf("entities = %v", p.Entities)
	}
	if p.FlushIntervalMs != 300000 || p.TargetFileSizeBytes != 128<<20 || p.MaxFileSizeBytes != 512<<20 {
		t.Fatalf("flush summary = %+v", p)
	}
}
