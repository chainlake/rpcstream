package rpc

import (
	"context"
	"math/rand"
	"reflect"
	"sync"
	"time"
)

// BreakerState mirrors scheduler/base.py CB states.
type BreakerState string

const (
	Closed   BreakerState = "closed"
	HalfOpen BreakerState = "half_open"
	Open     BreakerState = "open"
)

// SchedulerConfig mirrors ErpcInflight + SchedulerRuntime.
type SchedulerConfig struct {
	MinInflight          int
	MaxInflight          int
	InitialInflight      int
	LatencyTargetMs      float64
	TargetMultiplier     float64
	QueueWaitTargetMs    float64
	AdjustCooldownWindow int
	// Breaker
	BreakerEnabled     bool
	TripConsecutive    int
	TripFailureRate    float64
	BackoffBaseSec     float64
	BackoffMaxSec      float64
	ProbeBudget        int
	HalfOpenTimeoutSec float64
}

func DefaultSchedulerConfig() SchedulerConfig {
	return SchedulerConfig{
		MinInflight: 1, MaxInflight: 20, InitialInflight: 10,
		TargetMultiplier: 3.0, AdjustCooldownWindow: 3,
		BreakerEnabled: true, TripConsecutive: 5, TripFailureRate: 0.5,
		BackoffBaseSec: 1.0, BackoffMaxSec: 30.0, ProbeBudget: 3,
		HalfOpenTimeoutSec: 30.0,
	}
}

// Scheduler is the Go port of AdaptiveRpcScheduler: semaphore admission,
// queue-wait-primary congestion signal, latency-floor adaptive target and a
// failure-aware circuit breaker. All state guarded by mu; currentLimit
// changes fan out to listeners (engine worker pool).
type Scheduler struct {
	mu  sync.Mutex
	cfg SchedulerConfig

	client *Client

	currentLimit int
	inflight     int
	sem          chan struct{}

	success int64
	errors  int64

	alpha         float64
	latencyEMA    *float64
	queueWaitEMA  *float64
	latencyFloor  *float64
	floorMin      *float64
	floorRecovery float64
	congestedWin  int

	cbState           BreakerState
	cbConsecFail      int
	cbRateEMA         float64
	cbAlpha           float64
	cbAttempt         int
	cbCooldownUntil   time.Time
	cbProbesRemaining int
	cbProbeSuccess    int
	cbHalfOpenExpiry  time.Time

	listeners []func(int)
}

// NewScheduler mirrors AdaptiveRpcScheduler.__init__.
func NewScheduler(client *Client, cfg SchedulerConfig) *Scheduler {
	if cfg.MinInflight < 1 {
		cfg.MinInflight = 1
	}
	if cfg.MaxInflight < cfg.MinInflight {
		cfg.MaxInflight = cfg.MinInflight
	}
	init := cfg.InitialInflight
	if init < cfg.MinInflight {
		init = cfg.MinInflight
	}
	if init > cfg.MaxInflight {
		init = cfg.MaxInflight
	}
	if cfg.TargetMultiplier <= 0 {
		cfg.TargetMultiplier = 3.0
	}
	if cfg.AdjustCooldownWindow < 1 {
		cfg.AdjustCooldownWindow = 3
	}
	if cfg.HalfOpenTimeoutSec <= 0 {
		cfg.HalfOpenTimeoutSec = 30.0
	}
	return &Scheduler{
		cfg: cfg, client: client,
		currentLimit: init,
		sem:          make(chan struct{}, init),
		alpha:        0.2, floorRecovery: 1.0008,
		cbState: Closed, cbAlpha: 0.3,
	}
}

func (s *Scheduler) CurrentLimit() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.currentLimit
}

func (s *Scheduler) Inflight() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inflight
}

func (s *Scheduler) BreakerState() BreakerState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cbState
}

// IsTripped mirrors is_tripped: OPEN pauses the producer; half-open allows probes.
func (s *Scheduler) IsTripped() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.cfg.BreakerEnabled {
		return false
	}
	s.refreshBreakerLocked()
	return s.cbState == Open
}

func (s *Scheduler) AddListener(fn func(int)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listeners = append(s.listeners, fn)
}

func (s *Scheduler) RemoveListener(fn func(int)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	target := reflect.ValueOf(fn).Pointer()
	for i, l := range s.listeners {
		if reflect.ValueOf(l).Pointer() == target {
			s.listeners = append(s.listeners[:i], s.listeners[i+1:]...)
			return
		}
	}
}

// SetLimit is the exported mutation point (mirrors _set_current_limit).
func (s *Scheduler) SetLimit(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setLimitLocked(n)
}

// Trip forces a circuit-breaker trip (mirrors _cb_trip) for testing.
func (s *Scheduler) Trip() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tripLocked()
}

func (s *Scheduler) setLimitLocked(n int) {
	if n < s.cfg.MinInflight {
		n = s.cfg.MinInflight
	}
	if n > s.cfg.MaxInflight {
		n = s.cfg.MaxInflight
	}
	if n == s.currentLimit {
		return
	}
	s.currentLimit = n
	// Replace admission semaphore (mirror Python: old holders release normally).
	nsem := make(chan struct{}, n)
	// Preserve occupancy: fill with min(inflight, n) tokens.
	occ := s.inflight
	if occ > n {
		occ = n
	}
	for i := 0; i < occ; i++ {
		nsem <- struct{}{}
	}
	s.sem = nsem
	for _, l := range append([]func(int){}, s.listeners...) {
		// fire synchronously like Python; guard against listener panic.
		func() {
			defer func() { _ = recover() }()
			l(n)
		}()
	}
}

// Submit mirrors submit_request: admission + execute + window adjust + outcome.
func (s *Scheduler) Submit(ctx context.Context, req Request) (Result, *ErrorResult) {
	enqueue := time.Now()
	if err := s.acquire(ctx); err != nil {
		return Result{}, &ErrorResult{Err: err, Meta: req.Meta}
	}
	queueMs := float64(time.Since(enqueue).Microseconds()) / 1000.0
	s.mu.Lock()
	inflight := s.inflight
	s.mu.Unlock()

	start := time.Now()
	v, err := s.client.Execute(ctx, req)
	latencyMs := float64(time.Since(start).Microseconds()) / 1000.0

	if err != nil {
		expected := false
		if re, ok := err.(*ResponseError); ok && re.IsExpectedWarning() {
			expected = true
		}
		s.mu.Lock()
		s.errors++
		s.updateLatencyLocked(latencyMs)
		if !expected {
			s.adjustWindowLocked(false)
			s.recordOutcomeLocked(false)
		}
		s.mu.Unlock()
		s.release()
		return Result{}, &ErrorResult{Err: err, Expected: expected, Meta: req.Meta}
	}
	s.mu.Lock()
	s.success++
	s.updateLatencyLocked(latencyMs)
	s.updateQueueLocked(queueMs)
	s.adjustWindowLocked(true)
	s.recordOutcomeLocked(true)
	s.mu.Unlock()
	s.release()
	return Result{Value: v, LatencyMs: latencyMs, QueueMs: queueMs, Inflight: inflight}, nil
}

// --- admission ---

func (s *Scheduler) acquire(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		s.mu.Lock()
		if s.cfg.BreakerEnabled && s.cbState == Open {
			if time.Now().Before(s.cbCooldownUntil) {
				s.mu.Unlock()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(50 * time.Millisecond):
					continue
				}
			}
			s.refreshBreakerLocked()
		}
		if s.cbState == HalfOpen {
			if time.Now().After(s.cbHalfOpenExpiry) {
				s.tripLocked() // probes never resolved; restart cycle (mirror Python)
				s.mu.Unlock()
				continue
			}
			if s.cbProbesRemaining <= 0 {
				s.mu.Unlock()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(10 * time.Millisecond):
					continue
				}
			} else {
				s.cbProbesRemaining--
			}
		}
		sem := s.sem
		if s.inflight >= s.currentLimit {
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Millisecond):
				continue
			}
		}
		s.mu.Unlock()
		select {
		case sem <- struct{}{}:
			s.mu.Lock()
			s.inflight++
			s.mu.Unlock()
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
			// re-evaluate (sem replaced on window change)
		}
	}
}

func (s *Scheduler) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inflight > 0 {
		s.inflight--
	}
	select {
	case <-s.sem:
	default:
	}
}

// --- adaptive window (mirror adaptive.py _adjust_window) ---

func (s *Scheduler) adjustWindowLocked(success bool) {
	prev := s.currentLimit
	target := s.effectiveTargetLocked()
	queueTarget := s.effectiveQueueTargetLocked()
	qwait := 0.0
	if s.queueWaitEMA != nil {
		qwait = *s.queueWaitEMA
	}
	lat := 0.0
	if s.latencyEMA != nil {
		lat = *s.latencyEMA
	}
	rawCongested := qwait > queueTarget
	latencyOver := lat > target
	rawHeadroom := !rawCongested && !latencyOver && lat <= target

	if rawCongested || latencyOver {
		s.congestedWin++
	} else {
		s.congestedWin = 0
	}
	congested := s.congestedWin >= s.cfg.AdjustCooldownWindow

	switch {
	case !success:
		s.setLimitLocked(int(float64(s.currentLimit) * 0.85))
	case congested && rawCongested:
		n := s.currentLimit - 1
		if m := int(float64(s.currentLimit) * 0.95); m < n {
			n = m
		}
		s.setLimitLocked(n)
	case congested && latencyOver:
		s.setLimitLocked(int(float64(s.currentLimit) * 0.85))
	case rawHeadroom:
		step := s.currentLimit / 10
		if step < 1 {
			step = 1
		}
		s.setLimitLocked(s.currentLimit + step)
	default:
		_ = prev
	}
}

func (s *Scheduler) updateLatencyLocked(ms float64) {
	if s.latencyEMA == nil {
		v := ms
		s.latencyEMA = &v
	} else {
		v := s.alpha*ms + (1-s.alpha)**s.latencyEMA
		s.latencyEMA = &v
	}
	// floor tracking (mirror _update_floor)
	if s.floorMin == nil {
		v := ms
		s.floorMin = &v
	} else {
		v := *s.floorMin
		if ms < v {
			v = ms
		}
		v *= s.floorRecovery
		s.floorMin = &v
	}
	if s.latencyFloor == nil {
		v := ms
		s.latencyFloor = &v
		return
	}
	if s.currentLimit <= s.cfg.MinInflight {
		v := 0.2*ms + 0.8**s.latencyFloor
		f := v
		if floor := *s.floorMin / s.floorRecovery; floor > f {
			f = floor
		}
		s.latencyFloor = &f
	} else if cand := *s.floorMin / s.floorRecovery; cand < *s.latencyFloor {
		v := cand
		s.latencyFloor = &v
	}
}

func (s *Scheduler) updateQueueLocked(ms float64) {
	if s.queueWaitEMA == nil {
		v := ms
		s.queueWaitEMA = &v
	} else {
		v := s.alpha*ms + (1-s.alpha)**s.queueWaitEMA
		s.queueWaitEMA = &v
	}
}

func (s *Scheduler) effectiveTargetLocked() float64 {
	floor := 0.0
	if s.latencyFloor != nil {
		floor = *s.latencyFloor
	} else if s.latencyEMA != nil {
		floor = *s.latencyEMA
	}
	adaptive := floor * s.cfg.TargetMultiplier
	if s.cfg.LatencyTargetMs > 0 && s.cfg.LatencyTargetMs > adaptive {
		return s.cfg.LatencyTargetMs
	}
	return adaptive
}

func (s *Scheduler) effectiveQueueTargetLocked() float64 {
	if s.cfg.QueueWaitTargetMs > 0 {
		return s.cfg.QueueWaitTargetMs
	}
	if t := s.effectiveTargetLocked() * 0.15; t > 1.0 {
		return t
	}
	return 1.0
}

// --- breaker (mirror base.py) ---

func (s *Scheduler) refreshBreakerLocked() {
	if s.cbState != Open {
		return
	}
	if time.Now().Before(s.cbCooldownUntil) {
		return
	}
	s.cbState = HalfOpen
	s.cbProbesRemaining = s.cfg.ProbeBudget
	s.cbProbeSuccess = 0
	s.cbHalfOpenExpiry = time.Now().Add(time.Duration(s.cfg.HalfOpenTimeoutSec * float64(time.Second)))
}

func (s *Scheduler) tripLocked() {
	s.cbState = Open
	s.cbAttempt++
	base := s.cfg.BackoffBaseSec
	for i := 1; i < s.cbAttempt; i++ {
		base *= 2
	}
	if base > s.cfg.BackoffMaxSec {
		base = s.cfg.BackoffMaxSec
	}
	base *= 1.0 + rand.Float64()*0.5
	s.cbCooldownUntil = time.Now().Add(time.Duration(base * float64(time.Second)))
	s.cbProbesRemaining = 0
	s.cbProbeSuccess = 0
	s.setLimitLocked(s.cfg.MinInflight)
}

func (s *Scheduler) recordOutcomeLocked(success bool) {
	if !s.cfg.BreakerEnabled {
		return
	}
	if success {
		s.cbConsecFail = 0
		s.cbRateEMA *= (1 - s.cbAlpha)
		if s.cbState == HalfOpen {
			s.cbProbeSuccess++
			if s.cbProbeSuccess >= s.cfg.ProbeBudget {
				s.cbState = Closed
				s.cbAttempt = 0
				s.cbConsecFail = 0
				s.cbRateEMA = 0
			}
		}
		return
	}
	s.cbConsecFail++
	s.cbRateEMA = s.cbAlpha + (1-s.cbAlpha)*s.cbRateEMA
	if s.cbState == HalfOpen {
		s.tripLocked()
	} else if s.cbState == Closed {
		if s.cbConsecFail >= s.cfg.TripConsecutive || s.cbRateEMA >= s.cfg.TripFailureRate {
			s.tripLocked()
		}
	}
}
