// Package dashboard provides read-only runtime observability aggregation for
// the Web Console. Nothing in this package participates in ingestion control.
package dashboard

import (
	"math"
	"strings"
	"time"

	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/rpc"
	"github.com/chainlake/rpcstream/internal/runner"
	"github.com/chainlake/rpcstream/internal/storage"
)

// Status is the JSON response of GET /api/v1/status.
//
// Schema overview (all timestamps are RFC3339 UTC, unknown values are null):
//
//	runtime:     lifecycle state, mode, stage, started_at, updated_at,
//	             tracker_initialized, runner_active, shutdown_requested,
//	             interrupted, error
//	pipeline:    sanitized configuration summary (name, chain, network,
//	             chain_id, mode, sink, entities, engine_concurrency,
//	             rpc_max_inflight, flush_interval_ms, target_file_size_bytes,
//	             max_file_size_bytes)
//	progress:    chain_head, commit_watermark, lag_blocks, failed_gaps,
//	             pending_completed_cursors, last_watermark_advance_at
//	performance: processed_cursors, failed_cursors, processed_rows,
//	             blocks_per_second, rows_per_second, runtime_started_at,
//	             last_successful_processing_at
//	rpc:         current_limit, inflight, breaker_state, tripped
//	sink:        name, supported, capability, state, buffer, policy, flush
type Status struct {
	Timestamp   time.Time         `json:"timestamp"`
	Runtime     LifecycleSnapshot `json:"runtime"`
	Pipeline    PipelineStatus    `json:"pipeline"`
	Progress    ProgressStatus    `json:"progress"`
	Performance PerformanceStatus `json:"performance"`
	RPC         RPCStatus         `json:"rpc"`
	Sink        SinkStatus        `json:"sink"`
}

// PipelineStatus is an explicit whitelist of sanitized configuration values.
// It never contains RPC URLs, credentials, raw environment values or YAML.
type PipelineStatus struct {
	Name                string   `json:"name"`
	Chain               string   `json:"chain"`
	Network             string   `json:"network"`
	ChainID             *string  `json:"chain_id"`
	Mode                string   `json:"mode"`
	Sink                string   `json:"sink"`
	Entities            []string `json:"entities"`
	EngineConcurrency   int      `json:"engine_concurrency"`
	RPCMaxInflight      int      `json:"rpc_max_inflight"`
	FlushIntervalMs     int64    `json:"flush_interval_ms"`
	TargetFileSizeBytes int64    `json:"target_file_size_bytes"`
	MaxFileSizeBytes    int64    `json:"max_file_size_bytes"`
}

// ProgressStatus exposes the observed chain head and the contiguous durable
// commit watermark (never the highest processed cursor).
type ProgressStatus struct {
	ChainHead               *int64     `json:"chain_head"`
	CommitWatermark         *int64     `json:"commit_watermark"`
	LagBlocks               *int64     `json:"lag_blocks"`
	FailedGaps              *int       `json:"failed_gaps"`
	PendingCompletedCursors *int       `json:"pending_completed_cursors"`
	LastWatermarkAdvanceAt  *time.Time `json:"last_watermark_advance_at"`
}

// PerformanceStatus exposes live runner statistics.
type PerformanceStatus struct {
	ProcessedCursors           int64      `json:"processed_cursors"`
	FailedCursors              int64      `json:"failed_cursors"`
	ProcessedRows              int64      `json:"processed_rows"`
	BlocksPerSecond            *float64   `json:"blocks_per_second"`
	RowsPerSecond              *float64   `json:"rows_per_second"`
	RuntimeStartedAt           *time.Time `json:"runtime_started_at"`
	LastSuccessfulProcessingAt *time.Time `json:"last_successful_processing_at"`
}

// RPCStatus exposes the existing adaptive scheduler getters.
type RPCStatus struct {
	CurrentLimit *int    `json:"current_limit"`
	Inflight     *int    `json:"inflight"`
	BreakerState *string `json:"breaker_state"`
	Tripped      *bool   `json:"tripped"`
}

// SinkStatus exposes micro-batch sink observability. Sinks without
// micro-batching report supported=false, capability="none" and null sections.
type SinkStatus struct {
	Name       string                         `json:"name,omitempty"`
	Supported  bool                           `json:"supported"`
	Capability string                         `json:"capability"`
	State      *string                        `json:"state"`
	Buffer     *storage.BufferSnapshot        `json:"buffer"`
	Policy     *storage.FlushPolicySnapshot   `json:"policy"`
	Flush      *storage.FlushActivitySnapshot `json:"flush"`
}

// TrackerSource supplies the latest observed chain head.
type TrackerSource interface {
	GetLatest() *int64
}

// WatermarkSource supplies the contiguous commit watermark and gap counts.
type WatermarkSource interface {
	Snapshot() (cursor *int64, gaps int, pending int)
	LastAdvance() *time.Time
}

// SchedulerSource supplies the adaptive RPC scheduler getters.
type SchedulerSource interface {
	CurrentLimit() int
	Inflight() int
	BreakerState() rpc.BreakerState
	IsTripped() bool
}

// RunnerStatsSource supplies live runner statistics.
type RunnerStatsSource interface {
	StatsSnapshot() runner.RuntimeStatsSnapshot
}

// SinkSnapshotter is implemented by micro-batch storage sinks.
type SinkSnapshotter interface {
	Snapshot() *storage.SinkSnapshot
}

// Components wires the read-only data sources for status aggregation.
type Components struct {
	Config    *config.RuntimeConfig
	Lifecycle *Lifecycle
	Tracker   TrackerSource
	Watermark WatermarkSource
	Scheduler SchedulerSource
	Runner    RunnerStatsSource
	Sink      any
}

// Aggregator builds immutable, fast status snapshots from in-memory state. It
// performs no network, S3, Kafka, Databricks or RPC I/O.
type Aggregator struct {
	pipeline  PipelineStatus
	lifecycle *Lifecycle
	tracker   TrackerSource
	watermark WatermarkSource
	scheduler SchedulerSource
	runner    RunnerStatsSource
	sink      any
}

// NewAggregator constructs an aggregator. Configuration is sanitized once at
// construction time so HTTP handlers never touch raw config.
func NewAggregator(c Components) *Aggregator {
	return &Aggregator{
		pipeline:  buildPipelineStatus(c.Config),
		lifecycle: c.Lifecycle,
		tracker:   c.Tracker,
		watermark: c.Watermark,
		scheduler: c.Scheduler,
		runner:    c.Runner,
		sink:      c.Sink,
	}
}

// Status returns a fresh read-only snapshot with a server-generated timestamp.
func (a *Aggregator) Status() *Status {
	now := time.Now().UTC()
	return &Status{
		Timestamp:   now,
		Runtime:     a.runtimeStatus(),
		Pipeline:    clonePipeline(a.pipeline),
		Progress:    a.progressStatus(),
		Performance: a.performanceStatus(),
		RPC:         a.rpcStatus(),
		Sink:        a.sinkStatus(),
	}
}

func buildPipelineStatus(cfg *config.RuntimeConfig) PipelineStatus {
	out := PipelineStatus{Entities: []string{}}
	if cfg == nil {
		return out
	}
	out.Name = cfg.PipelineName
	out.Chain = cfg.ChainName
	out.Network = cfg.Network
	out.Mode = cfg.PipelineMode
	out.Sink = cfg.SinkType
	if len(cfg.Entities) > 0 {
		out.Entities = append([]string{}, cfg.Entities...)
	}
	out.EngineConcurrency = cfg.Engine.Concurrency
	out.RPCMaxInflight = cfg.Scheduler.MaxInflight
	if id := chainIDFromUID(cfg.ChainUID); id != "" {
		out.ChainID = &id
	}
	out.FlushIntervalMs = int64(math.Round(cfg.Flush.IntervalSeconds * 1000))
	out.TargetFileSizeBytes = int64(math.Round(cfg.Flush.TargetFileSizeMB * 1024 * 1024))
	out.MaxFileSizeBytes = int64(math.Round(cfg.Flush.MaxFileSizeMB * 1024 * 1024))
	return out
}

func chainIDFromUID(uid string) string {
	uid = strings.TrimSpace(uid)
	if uid == "" {
		return ""
	}
	if i := strings.LastIndex(uid, ":"); i >= 0 {
		uid = uid[i+1:]
	}
	return strings.TrimSpace(uid)
}

func clonePipeline(p PipelineStatus) PipelineStatus {
	out := p
	out.Entities = append([]string{}, p.Entities...)
	if out.Entities == nil {
		out.Entities = []string{}
	}
	if p.ChainID != nil {
		id := *p.ChainID
		out.ChainID = &id
	}
	return out
}

func (a *Aggregator) runtimeStatus() LifecycleSnapshot {
	if a.lifecycle == nil {
		now := time.Now().UTC()
		return LifecycleSnapshot{
			State:     StateStarting,
			Mode:      a.pipeline.Mode,
			Stage:     StageProcessStarted,
			StartedAt: &now,
			UpdatedAt: &now,
		}
	}
	return a.lifecycle.Snapshot()
}

func (a *Aggregator) progressStatus() ProgressStatus {
	var out ProgressStatus
	if a.tracker != nil {
		if head := a.tracker.GetLatest(); head != nil {
			h := *head
			out.ChainHead = &h
		}
	}
	if a.watermark != nil {
		cursor, gaps, pending := a.watermark.Snapshot()
		if cursor != nil {
			c := *cursor
			out.CommitWatermark = &c
		}
		g := gaps
		p := pending
		out.FailedGaps = &g
		out.PendingCompletedCursors = &p
		if last := a.watermark.LastAdvance(); last != nil {
			t := last.UTC()
			out.LastWatermarkAdvanceAt = &t
		}
		if out.ChainHead != nil && out.CommitWatermark != nil {
			lag := *out.ChainHead - *out.CommitWatermark
			if lag < 0 {
				lag = 0
			}
			out.LagBlocks = &lag
		}
	}
	return out
}

func (a *Aggregator) performanceStatus() PerformanceStatus {
	var snap runner.RuntimeStatsSnapshot
	if a.runner != nil {
		snap = a.runner.StatsSnapshot()
	}
	out := PerformanceStatus{
		ProcessedCursors: snap.ProcessedCursors,
		FailedCursors:    snap.FailedCursors,
		ProcessedRows:    snap.ProcessedRows,
	}
	if snap.StartedAt != nil {
		t := snap.StartedAt.UTC()
		out.RuntimeStartedAt = &t
	}
	if snap.LastSuccessfulProcessingAt != nil {
		t := snap.LastSuccessfulProcessingAt.UTC()
		out.LastSuccessfulProcessingAt = &t
	}
	if snap.BlocksPerSecond != nil {
		v := *snap.BlocksPerSecond
		out.BlocksPerSecond = &v
	}
	if snap.RowsPerSecond != nil {
		v := *snap.RowsPerSecond
		out.RowsPerSecond = &v
	}
	return out
}

func (a *Aggregator) rpcStatus() RPCStatus {
	var out RPCStatus
	if a.scheduler == nil {
		return out
	}
	tripped := a.scheduler.IsTripped()
	state := string(a.scheduler.BreakerState())
	limit := a.scheduler.CurrentLimit()
	inflight := a.scheduler.Inflight()
	out.CurrentLimit = &limit
	out.Inflight = &inflight
	out.BreakerState = &state
	out.Tripped = &tripped
	return out
}

func (a *Aggregator) sinkStatus() SinkStatus {
	out := SinkStatus{Capability: "none"}
	if a.sink == nil {
		return out
	}
	if named, ok := a.sink.(interface{ Name() string }); ok {
		out.Name = named.Name()
	}
	ss, ok := a.sink.(SinkSnapshotter)
	if !ok {
		return out
	}
	snap := ss.Snapshot()
	if snap == nil {
		return out
	}
	out.Supported = true
	out.Capability = "micro_batch"
	state := snap.State
	buf := snap.Buffer
	pol := snap.Policy
	fl := snap.Flush
	out.State = &state
	out.Buffer = &buf
	out.Policy = &pol
	out.Flush = &fl
	return out
}
