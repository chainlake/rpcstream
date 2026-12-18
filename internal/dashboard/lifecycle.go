package dashboard

import (
	"sync"
	"time"

	"github.com/chainlake/rpcstream/internal/utils"
)

// State is the explicit ingestion runtime lifecycle state. It is independent
// of the HTTP server readiness flag: the HTTP server can be ready while the
// runner is still starting or already stopped.
type State string

const (
	StateStarting  State = "starting"
	StateRunning   State = "running"
	StateStopping  State = "stopping"
	StateStopped   State = "stopped"
	StateCompleted State = "completed"
	StateError     State = "error"
)

// Lifecycle stages distinguish the finer-grained steps inside a state.
const (
	StageProcessStarted     = "process_started"
	StageTrackerInitialized = "tracker_initialized"
	StageRunnerRunning      = "runner_running"
	StageShutdownRequested  = "shutdown_requested"
	StageRuntimeStopped     = "runtime_stopped"
	StageFinalizing         = "finalizing"
	StageCompleted          = "completed"
	StageInterrupted        = "interrupted"
	StageFailed             = "failed"
)

// LifecycleSnapshot is the serializable view of the runtime lifecycle.
type LifecycleSnapshot struct {
	State              State      `json:"state"`
	Mode               string     `json:"mode"`
	Stage              string     `json:"stage"`
	StartedAt          *time.Time `json:"started_at"`
	UpdatedAt          *time.Time `json:"updated_at"`
	TrackerInitialized bool       `json:"tracker_initialized"`
	RunnerActive       bool       `json:"runner_active"`
	ShutdownRequested  bool       `json:"shutdown_requested"`
	Interrupted        bool       `json:"interrupted"`
	Error              *string    `json:"error"`
}

// Lifecycle tracks the ingestion runtime lifecycle in a thread-safe way.
type Lifecycle struct {
	mu                 sync.RWMutex
	mode               string
	state              State
	stage              string
	startedAt          time.Time
	updatedAt          time.Time
	trackerInitialized bool
	runnerActive       bool
	shutdownRequested  bool
	interrupted        bool
	errMsg             string
}

// NewLifecycle creates a realtime/backfill lifecycle in the starting state.
func NewLifecycle(mode string) *Lifecycle {
	now := time.Now().UTC()
	return &Lifecycle{
		mode:      mode,
		state:     StateStarting,
		stage:     StageProcessStarted,
		startedAt: now,
		updatedAt: now,
	}
}

// SetTrackerInitialized records that the chain-head tracker has been created
// and started. The runtime remains in the starting state until the runner is
// actively executing.
func (l *Lifecycle) SetTrackerInitialized() {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.trackerInitialized = true
	if l.state == StateStarting {
		l.stage = StageTrackerInitialized
	}
	l.updatedAt = time.Now().UTC()
}

// SetRunnerActive marks the runner as actively executing (state running when
// active=true) or no longer executing (other fields unchanged).
func (l *Lifecycle) SetRunnerActive(active bool) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.runnerActive = active
	if active {
		l.state = StateRunning
		l.stage = StageRunnerRunning
		l.shutdownRequested = false
	}
	l.updatedAt = time.Now().UTC()
}

// RequestShutdown records a shutdown signal (SIGINT/SIGTERM) and moves the
// runtime to stopping.
func (l *Lifecycle) RequestShutdown() {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.shutdownRequested = true
	l.runnerActive = false
	if l.state != StateStopped && l.state != StateCompleted && l.state != StateError {
		l.state = StateStopping
		l.stage = StageShutdownRequested
	}
	l.updatedAt = time.Now().UTC()
}

// MarkStopping moves the runtime to stopping with an explicit stage (for
// example finalizing the bounded backfill checkpoint).
func (l *Lifecycle) MarkStopping(stage string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.runnerActive = false
	if l.state != StateStopped && l.state != StateCompleted && l.state != StateError {
		l.state = StateStopping
		if stage == "" {
			stage = StageFinalizing
		}
		l.stage = stage
	}
	l.updatedAt = time.Now().UTC()
}

// Stop moves the runtime to the stopped state (graceful stop of realtime).
func (l *Lifecycle) Stop(stage string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.runnerActive = false
	l.state = StateStopped
	if stage == "" {
		stage = StageRuntimeStopped
	}
	l.stage = stage
	l.updatedAt = time.Now().UTC()
}

// Complete marks a bounded backfill that finished its full range.
func (l *Lifecycle) Complete() {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.runnerActive = false
	l.state = StateCompleted
	l.stage = StageCompleted
	l.updatedAt = time.Now().UTC()
}

// Interrupt marks a bounded backfill stopped by a shutdown signal.
func (l *Lifecycle) Interrupt() {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.runnerActive = false
	l.interrupted = true
	l.state = StateStopped
	l.stage = StageInterrupted
	l.updatedAt = time.Now().UTC()
}

// Fail marks the runtime as failed with a sanitized, bounded error message.
func (l *Lifecycle) Fail(errMsg string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.runnerActive = false
	l.state = StateError
	l.stage = StageFailed
	l.errMsg = utils.SanitizeMessage(errMsg, 256)
	l.updatedAt = time.Now().UTC()
}

// Snapshot returns a consistent copy of the lifecycle state.
func (l *Lifecycle) Snapshot() LifecycleSnapshot {
	if l == nil {
		return LifecycleSnapshot{State: StateStarting, Stage: StageProcessStarted}
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	snap := LifecycleSnapshot{
		State:              l.state,
		Mode:               l.mode,
		Stage:              l.stage,
		TrackerInitialized: l.trackerInitialized,
		RunnerActive:       l.runnerActive,
		ShutdownRequested:  l.shutdownRequested,
		Interrupted:        l.interrupted,
	}
	if !l.startedAt.IsZero() {
		t := l.startedAt
		snap.StartedAt = &t
	}
	if !l.updatedAt.IsZero() {
		t := l.updatedAt
		snap.UpdatedAt = &t
	}
	if l.errMsg != "" {
		e := l.errMsg
		snap.Error = &e
	}
	return snap
}
