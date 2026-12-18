package dashboard

import (
	"strings"
	"time"

	"github.com/chainlake/rpcstream/internal/runner"
)

// PublicSchemaVersion is the stable version of the public overview contract.
// Change only for an intentional public API contract change.
const PublicSchemaVersion = "1.0"

// PublicOverview is the dedicated, explicitly whitelisted response DTO for
// GET /api/public/v1/overview. It is constructed only from the public fields
// of the underlying runtime state and never embeds or serializes the internal
// Status DTO. Unknown values are pointers and serialize as JSON null.
type PublicOverview struct {
	SchemaVersion string            `json:"schema_version"`
	UpdatedAt     time.Time         `json:"updated_at"`
	Runtime       PublicRuntime     `json:"runtime"`
	Network       PublicNetwork     `json:"network"`
	Progress      PublicProgress    `json:"progress"`
	Performance   PublicPerformance `json:"performance"`
	Storage       PublicStorage     `json:"storage"`
}

// PublicRuntime exposes the mapped lifecycle status and public execution mode.
// Status is one of: starting, running, stopping, stopped, completed, degraded,
// unknown.
type PublicRuntime struct {
	Status         string     `json:"status"`
	Mode           *string    `json:"mode"`
	LastProgressAt *time.Time `json:"last_progress_at"`
}

// PublicNetwork exposes only non-sensitive network identity.
type PublicNetwork struct {
	Chain   *string `json:"chain"`
	Network *string `json:"network"`
	ChainID *string `json:"chain_id"`
}

// PublicProgress exposes the observed chain head, processed cursor and durable
// contiguous commit watermark as separate fields. Lag is computed only when
// both chain head and commit watermark are known.
type PublicProgress struct {
	ChainHead       *int64 `json:"chain_head"`
	ProcessedCursor *int64 `json:"processed_cursor"`
	CommitWatermark *int64 `json:"commit_watermark"`
	LagBlocks       *int64 `json:"lag_blocks"`
}

// PublicPerformance exposes rolling-window rates and the current session's
// processed rows. Session values reset when the process restarts.
type PublicPerformance struct {
	BlocksPerSecond      *float64 `json:"blocks_per_second"`
	RowsPerSecond        *float64 `json:"rows_per_second"`
	ProcessedRowsSession *int64   `json:"processed_rows_session"`
}

// PublicStorage exposes aggregate storage capability and session counters only.
// Per-entity buffers, policy details, cursor ranges, paths, errors and object
// storage identifiers are deliberately excluded.
type PublicStorage struct {
	Capability                    string     `json:"capability"`
	BufferedRows                  *int64     `json:"buffered_rows"`
	EstimatedBufferedBytes        *int64     `json:"estimated_buffered_bytes"`
	LastSuccessfulFlushAt         *time.Time `json:"last_successful_flush_at"`
	SuccessfulFlushBatchesSession *int64     `json:"successful_flush_batches_session"`
	RowsFlushedSession            *int64     `json:"rows_flushed_session"`
	BytesWrittenSession           *int64     `json:"bytes_written_session"`
}

// PublicOverview assembles a fresh public snapshot with a server-generated
// updated_at timestamp. It performs only in-memory snapshot reads and never
// mutates runtime, checkpoint, watermark or sink state.
func (a *Aggregator) PublicOverview() *PublicOverview {
	now := time.Now().UTC()

	var stats runner.RuntimeStatsSnapshot
	hasStats := a.runner != nil
	if hasStats {
		stats = a.runner.StatsSnapshot()
	}

	var chainHead *int64
	if a.tracker != nil {
		if head := a.tracker.GetLatest(); head != nil {
			v := *head
			chainHead = &v
		}
	}

	var commitWatermark *int64
	var lastProgress *time.Time
	if a.watermark != nil {
		if cursor, _, _ := a.watermark.Snapshot(); cursor != nil {
			v := *cursor
			commitWatermark = &v
		}
		if advanced := a.watermark.LastAdvance(); advanced != nil {
			t := advanced.UTC()
			lastProgress = &t
		}
	}

	return &PublicOverview{
		SchemaVersion: PublicSchemaVersion,
		UpdatedAt:     now,
		Runtime:       a.publicRuntime(lastProgress),
		Network:       a.publicNetwork(),
		Progress:      buildPublicProgress(chainHead, commitWatermark, stats, hasStats),
		Performance:   buildPublicPerformance(stats, hasStats),
		Storage:       a.publicStorage(),
	}
}

func (a *Aggregator) publicRuntime(lastProgress *time.Time) PublicRuntime {
	out := PublicRuntime{Status: "unknown", LastProgressAt: lastProgress}
	if a.lifecycle == nil {
		return out
	}
	snap := a.lifecycle.Snapshot()
	out.Status = mapPublicRuntimeStatus(snap.State)
	out.Mode = publicMode(snap.Mode)
	return out
}

func mapPublicRuntimeStatus(state State) string {
	switch state {
	case StateStarting:
		return "starting"
	case StateRunning:
		return "running"
	case StateStopping:
		return "stopping"
	case StateStopped:
		return "stopped"
	case StateCompleted:
		return "completed"
	case StateError:
		return "degraded"
	default:
		return "unknown"
	}
}

func publicMode(mode string) *string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "realtime":
		v := "realtime"
		return &v
	case "backfill":
		v := "backfill"
		return &v
	default:
		return nil
	}
}

func (a *Aggregator) publicNetwork() PublicNetwork {
	out := PublicNetwork{
		Chain:   publicText(a.pipeline.Chain),
		Network: publicText(a.pipeline.Network),
	}
	if a.pipeline.ChainID != nil {
		if id := strings.TrimSpace(*a.pipeline.ChainID); id != "" {
			v := id
			out.ChainID = &v
		}
	}
	return out
}

func publicText(v string) *string {
	v = strings.TrimSpace(v)
	if v == "" {
		return nil
	}
	return &v
}

func buildPublicProgress(chainHead, commitWatermark *int64, stats runner.RuntimeStatsSnapshot, hasStats bool) PublicProgress {
	out := PublicProgress{
		ChainHead:       chainHead,
		CommitWatermark: commitWatermark,
	}
	if hasStats && stats.ProcessedCursor != nil {
		v := *stats.ProcessedCursor
		out.ProcessedCursor = &v
	}
	if chainHead != nil && commitWatermark != nil {
		lag := *chainHead - *commitWatermark
		if lag < 0 {
			lag = 0
		}
		out.LagBlocks = &lag
	}
	return out
}

func buildPublicPerformance(stats runner.RuntimeStatsSnapshot, hasStats bool) PublicPerformance {
	var out PublicPerformance
	if !hasStats {
		return out
	}
	if stats.BlocksPerSecond != nil {
		v := *stats.BlocksPerSecond
		out.BlocksPerSecond = &v
	}
	if stats.RowsPerSecond != nil {
		v := *stats.RowsPerSecond
		out.RowsPerSecond = &v
	}
	if stats.StartedAt != nil {
		rows := stats.ProcessedRows
		out.ProcessedRowsSession = &rows
	}
	return out
}

func (a *Aggregator) publicStorage() PublicStorage {
	out := PublicStorage{Capability: "unknown"}
	if a.sink == nil {
		return out
	}
	ss, ok := a.sink.(SinkSnapshotter)
	if !ok {
		out.Capability = "none"
		return out
	}
	snap := ss.Snapshot()
	if snap == nil {
		return out
	}
	out.Capability = "micro_batch"
	buffered := snap.Buffer.TotalBufferedRows
	out.BufferedRows = &buffered
	estimatedBytes := snap.Buffer.EstimatedBufferedBytes
	out.EstimatedBufferedBytes = &estimatedBytes
	if snap.Flush.LastSuccessfulFlushAt != nil {
		t := snap.Flush.LastSuccessfulFlushAt.UTC()
		out.LastSuccessfulFlushAt = &t
	}
	batches := snap.Flush.SuccessfulFlushBatches
	out.SuccessfulFlushBatchesSession = &batches
	rowsFlushed := snap.Flush.RowsFlushed
	out.RowsFlushedSession = &rowsFlushed
	bytesWritten := snap.Flush.BytesWritten
	out.BytesWrittenSession = &bytesWritten
	return out
}
