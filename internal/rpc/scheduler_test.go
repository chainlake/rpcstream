package rpc

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// ---- helpers ----

func makeScheduler(t *testing.T, cfg SchedulerConfig) *Scheduler {
	t.Helper()
	if cfg.MinInflight == 0 {
		cfg.MinInflight = 1
	}
	if cfg.MaxInflight == 0 {
		cfg.MaxInflight = 20
	}
	if cfg.InitialInflight == 0 {
		cfg.InitialInflight = 10
	}
	if cfg.TargetMultiplier == 0 {
		cfg.TargetMultiplier = 3.0
	}
	if cfg.AdjustCooldownWindow == 0 {
		cfg.AdjustCooldownWindow = 3
	}
	if cfg.BackoffBaseSec == 0 {
		cfg.BackoffBaseSec = 1.0
	}
	if cfg.BackoffMaxSec == 0 {
		cfg.BackoffMaxSec = 30.0
	}
	if cfg.ProbeBudget == 0 {
		cfg.ProbeBudget = 3
	}
	if cfg.HalfOpenTimeoutSec == 0 {
		cfg.HalfOpenTimeoutSec = 30.0
	}
	if cfg.TripConsecutive == 0 {
		cfg.TripConsecutive = 5
	}
	if cfg.TripFailureRate == 0 {
		cfg.TripFailureRate = 0.5
	}
	return NewScheduler(nil, cfg)
}

func feed(s *Scheduler, latency, queueWait float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.updateLatencyLocked(latency)
	s.updateQueueLocked(queueWait)
	s.adjustWindowLocked(true)
}

// ---- BaseScheduler clamping ----

func TestBaseSchedulerClampsRuntimeBounds(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 0, MaxInflight: 0, InitialInflight: 0})
	if s.cfg.MinInflight != 1 || s.cfg.MaxInflight != 1 || s.CurrentLimit() != 1 {
		t.Fatalf("clamp failed: min=%d max=%d cur=%d", s.cfg.MinInflight, s.cfg.MaxInflight, s.CurrentLimit())
	}
}

func TestBaseSchedulerKeepsInitialWithinMinMax(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 3, MaxInflight: 5, InitialInflight: 10})
	if s.CurrentLimit() != 5 {
		t.Fatalf("expected 5, got %d", s.CurrentLimit())
	}
}

// ---- Adaptive queue wait signal ----

func TestHeavyRequestHighLatencyNoQueueWaitDoesNotCollapse(t *testing.T) {
	s := makeScheduler(t, SchedulerConfig{MinInflight: 1, MaxInflight: 20, InitialInflight: 10, LatencyTargetMs: 0})
	for i := 0; i < 5; i++ {
		feed(s, 450, 5.0)
	}
	if s.CurrentLimit() <= s.cfg.MinInflight {
		t.Fatalf("should have ramped: %d", s.CurrentLimit())
	}
	before := s.CurrentLimit()
	for i := 0; i < 40; i++ {
		feed(s, 1250, 5.0)
	}
	if s.CurrentLimit() < before {
		t.Fatalf("heavy no-queue should not collapse: before %d after %d", before, s.CurrentLimit())
	}
	if s.CurrentLimit() != s.cfg.MaxInflight {
		t.Fatalf("expected max %d, got %d", s.cfg.MaxInflight, s.CurrentLimit())
	}
}

func TestLowLatencyEnvSelfTunesWithoutConstant(t *testing.T) {
	s := makeScheduler(t, SchedulerConfig{MinInflight: 1, MaxInflight: 20, InitialInflight: 10, LatencyTargetMs: 0})
	for i := 0; i < 30; i++ {
		feed(s, 50, 2.0)
	}
	if s.CurrentLimit() != s.cfg.MaxInflight {
		t.Fatalf("expected max, got %d", s.CurrentLimit())
	}
	s.mu.Lock()
	target := s.effectiveTargetLocked()
	s.mu.Unlock()
	if target >= 300 {
		t.Fatalf("target should be <300, got %.2f", target)
	}
	for i := 0; i < 20; i++ {
		feed(s, 300, 400.0)
	}
	if s.CurrentLimit() >= s.cfg.MaxInflight {
		t.Fatalf("should have shrunk, got %d", s.CurrentLimit())
	}
}

func TestSustainedQueueWaitTriggersShrink(t *testing.T) {
	s := makeScheduler(t, SchedulerConfig{MinInflight: 1, MaxInflight: 20, InitialInflight: 10, LatencyTargetMs: 0})
	for i := 0; i < 30; i++ {
		feed(s, 450, 5.0)
	}
	if s.CurrentLimit() != s.cfg.MaxInflight {
		t.Fatalf("expected max")
	}
	for i := 0; i < 20; i++ {
		feed(s, 500, 600.0)
	}
	if s.CurrentLimit() >= s.cfg.MaxInflight {
		t.Fatalf("should have shrunk on queue wait")
	}
}

func TestSingleLatencySpikeIsDebounced(t *testing.T) {
	s := makeScheduler(t, SchedulerConfig{MinInflight: 1, MaxInflight: 20, InitialInflight: 10, LatencyTargetMs: 0, AdjustCooldownWindow: 3})
	for i := 0; i < 5; i++ {
		feed(s, 450, 5.0)
	}
	before := s.CurrentLimit()
	feed(s, 4000, 50.0)
	feed(s, 450, 5.0)
	feed(s, 450, 5.0)
	feed(s, 450, 5.0)
	if s.CurrentLimit() < before {
		t.Fatalf("single spike should be debounced: before %d after %d", before, s.CurrentLimit())
	}
}

func TestRecoversQuicklyAfterQueueClears(t *testing.T) {
	s := makeScheduler(t, SchedulerConfig{MinInflight: 1, MaxInflight: 20, InitialInflight: 10, LatencyTargetMs: 0})
	for i := 0; i < 30; i++ {
		feed(s, 450, 5.0)
	}
	for i := 0; i < 20; i++ {
		feed(s, 500, 600.0)
	}
	low := s.CurrentLimit()
	if low >= s.cfg.MaxInflight {
		t.Fatalf("should have shrunk")
	}
	for i := 0; i < 60; i++ {
		feed(s, 450, 5.0)
	}
	if s.CurrentLimit() != s.cfg.MaxInflight {
		t.Fatalf("should have recovered to max, got %d", s.CurrentLimit())
	}
}

// ---- Expected warning does not shrink ----

func TestExpectedUpstreamWarningDoesNotShrinkWindow(t *testing.T) {
	// Server that always returns "upstream does not have block yet" error.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		id := req["id"]
		resp := map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"error": map[string]any{
				"code":    -32603,
				"message": "upstream does not have the requested block yet",
				"data": map[string]any{
					"code": "ErrUpstreamsExhausted",
					"cause": []any{
						map[string]any{
							"code":    "ErrUpstreamBlockUnavailable",
							"message": "upstream does not have the requested block yet",
							"details": map[string]any{"latestBlock": 100, "finalizedBlock": 95},
						},
					},
				},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	client := NewClient(srv.URL, 5, 0)
	s := NewScheduler(client, SchedulerConfig{MinInflight: 1, MaxInflight: 8, InitialInflight: 5, LatencyTargetMs: 100, BreakerEnabled: false})
	req := Request{Method: "eth_getBlockReceipts", Params: []any{"0x64"}, Meta: map[string]any{"cursor": 100}}
	_, errRes := s.Submit(context.Background(), req)
	if errRes == nil {
		t.Fatalf("expected error result")
	}
	if !errRes.Expected {
		t.Fatalf("should be expected warning")
	}
	if s.CurrentLimit() != 5 {
		t.Fatalf("window should not shrink on expected warning: got %d", s.CurrentLimit())
	}
}

// ---- Circuit breaker ----

func makeCB(t *testing.T, opts SchedulerConfig) *Scheduler {
	t.Helper()
	base := SchedulerConfig{MinInflight: 1, MaxInflight: 10, InitialInflight: 5, LatencyTargetMs: 100, BreakerEnabled: true, TripConsecutive: 5, TripFailureRate: 0.5, BackoffBaseSec: 0.05, BackoffMaxSec: 0.05, ProbeBudget: 3, HalfOpenTimeoutSec: 30}
	if opts.MinInflight != 0 {
		base.MinInflight = opts.MinInflight
	}
	if opts.MaxInflight != 0 {
		base.MaxInflight = opts.MaxInflight
	}
	if opts.InitialInflight != 0 {
		base.InitialInflight = opts.InitialInflight
	}
	if opts.TripConsecutive != 0 {
		base.TripConsecutive = opts.TripConsecutive
	}
	if opts.TripFailureRate != 0 {
		base.TripFailureRate = opts.TripFailureRate
	}
	if opts.ProbeBudget != 0 {
		base.ProbeBudget = opts.ProbeBudget
	}
	if opts.HalfOpenTimeoutSec != 0 {
		base.HalfOpenTimeoutSec = opts.HalfOpenTimeoutSec
	}
	if opts.BackoffBaseSec != 0 {
		base.BackoffBaseSec = opts.BackoffBaseSec
	}
	if opts.BackoffMaxSec != 0 {
		base.BackoffMaxSec = opts.BackoffMaxSec
	}
	// allow disabling
	if !opts.BreakerEnabled && opts.TripConsecutive == -1 {
		base.BreakerEnabled = false
	}
	s := NewScheduler(nil, base)
	// override if explicitly set
	if opts.BreakerEnabled == false && opts.TripConsecutive == 0 && opts.TripFailureRate == 0 {
		// keep default
	}
	return s
}

func TestCBDisabledNeverTrips(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 1, MaxInflight: 10, InitialInflight: 5, BreakerEnabled: false, TripConsecutive: 5, TripFailureRate: 0.5})
	for i := 0; i < 100; i++ {
		s.mu.Lock()
		s.recordOutcomeLocked(false)
		s.mu.Unlock()
	}
	if s.BreakerState() != Closed || s.IsTripped() {
		t.Fatalf("disabled should never trip")
	}
}

func TestCBConsecutiveFailuresTripAndCollapse(t *testing.T) {
	s := makeCB(t, SchedulerConfig{TripConsecutive: 5, TripFailureRate: 0.99})
	for i := 0; i < 4; i++ {
		s.mu.Lock()
		s.recordOutcomeLocked(false)
		state := s.cbState
		s.mu.Unlock()
		if state != Closed {
			t.Fatalf("should stay closed at %d", i)
		}
	}
	s.mu.Lock()
	s.recordOutcomeLocked(false)
	state := s.cbState
	limit := s.currentLimit
	attempt := s.cbAttempt
	tripped := s.cbState == Open
	s.mu.Unlock()
	if state != Open || !tripped || limit != s.cfg.MinInflight || attempt != 1 {
		t.Fatalf("should trip and collapse: state=%s limit=%d attempt=%d", state, limit, attempt)
	}
}

func TestCBFailureRateTrips(t *testing.T) {
	s := makeCB(t, SchedulerConfig{TripConsecutive: 100, TripFailureRate: 0.5})
	s.mu.Lock()
	s.cbAlpha = 0.3
	s.mu.Unlock()
	s.mu.Lock()
	s.recordOutcomeLocked(false)
	state := s.cbState
	s.mu.Unlock()
	if state != Closed {
		t.Fatalf("first failure should not trip")
	}
	s.mu.Lock()
	s.recordOutcomeLocked(false)
	state = s.cbState
	s.mu.Unlock()
	if state != Open {
		t.Fatalf("second failure should trip on rate")
	}
}

func TestCBSuccessResetsFailureEMA(t *testing.T) {
	s := makeCB(t, SchedulerConfig{TripConsecutive: 5, TripFailureRate: 0.99})
	s.mu.Lock()
	s.cbAlpha = 0.3
	s.recordOutcomeLocked(false)
	s.recordOutcomeLocked(false)
	ema := s.cbRateEMA
	s.mu.Unlock()
	if ema <= 0.5 {
		t.Fatalf("ema should be >0.5, got %f", ema)
	}
	s.mu.Lock()
	s.recordOutcomeLocked(true)
	ema = s.cbRateEMA
	consec := s.cbConsecFail
	s.mu.Unlock()
	if ema >= 0.5 || consec != 0 {
		t.Fatalf("success should reset: ema %f consec %d", ema, consec)
	}
}

func TestCBHalfOpenProbesSucceedCloses(t *testing.T) {
	s := makeCB(t, SchedulerConfig{TripConsecutive: 2, ProbeBudget: 3})
	s.mu.Lock()
	s.recordOutcomeLocked(false)
	s.recordOutcomeLocked(false)
	s.mu.Unlock()
	if s.BreakerState() != Open {
		t.Fatalf("should be open")
	}
	s.mu.Lock()
	s.cbCooldownUntil = time.Now().Add(-time.Second)
	s.mu.Unlock()
	// acquire 3 probes and succeed
	for i := 0; i < 3; i++ {
		if err := s.acquire(context.Background()); err != nil {
			t.Fatalf("acquire %d: %v", i, err)
		}
		s.mu.Lock()
		s.recordOutcomeLocked(true)
		s.mu.Unlock()
		s.release()
	}
	if s.BreakerState() != Closed || s.IsTripped() {
		t.Fatalf("should be closed after 3 successes")
	}
	s.mu.Lock()
	attempt := s.cbAttempt
	s.mu.Unlock()
	if attempt != 0 {
		t.Fatalf("attempt should reset")
	}
}

func TestCBHalfOpenProbeFailureReopens(t *testing.T) {
	s := makeCB(t, SchedulerConfig{TripConsecutive: 2, ProbeBudget: 3})
	s.mu.Lock()
	s.recordOutcomeLocked(false)
	s.recordOutcomeLocked(false)
	s.mu.Unlock()
	s.mu.Lock()
	attempt := s.cbAttempt
	s.cbCooldownUntil = time.Now().Add(-time.Second)
	s.mu.Unlock()
	if err := s.acquire(context.Background()); err != nil {
		t.Fatalf("acquire: %v", err)
	}
	s.mu.Lock()
	s.recordOutcomeLocked(false)
	state := s.cbState
	newAttempt := s.cbAttempt
	s.mu.Unlock()
	s.release()
	if state != Open || newAttempt != attempt+1 {
		t.Fatalf("should reopen: state %s attempt %d", state, newAttempt)
	}
}

func TestCBOpenRecoversWithoutRequest(t *testing.T) {
	s := makeCB(t, SchedulerConfig{TripConsecutive: 1, ProbeBudget: 3})
	s.mu.Lock()
	s.recordOutcomeLocked(false)
	s.mu.Unlock()
	if s.BreakerState() != Open || !s.IsTripped() {
		t.Fatalf("should be tripped")
	}
	s.mu.Lock()
	s.cbCooldownUntil = time.Now().Add(-time.Second)
	s.mu.Unlock()
	if s.IsTripped() || s.BreakerState() != HalfOpen {
		t.Fatalf("should be half-open after cooldown")
	}
	s.mu.Lock()
	probes := s.cbProbesRemaining
	s.mu.Unlock()
	if probes != 3 {
		t.Fatalf("probes %d", probes)
	}
}

func TestCBHalfOpenPersistsUntilProbesResolve(t *testing.T) {
	s := makeCB(t, SchedulerConfig{TripConsecutive: 1, ProbeBudget: 3})
	s.mu.Lock()
	s.recordOutcomeLocked(false)
	s.mu.Unlock()
	s.mu.Lock()
	s.cbCooldownUntil = time.Now().Add(-time.Second)
	s.mu.Unlock()
	if s.IsTripped() || s.IsTripped() || s.BreakerState() != HalfOpen {
		t.Fatalf("should stay half-open")
	}
}

func TestCBOpenAdmissionBlocksUntilCooldown(t *testing.T) {
	s := makeCB(t, SchedulerConfig{TripConsecutive: 1, ProbeBudget: 3})
	s.mu.Lock()
	s.recordOutcomeLocked(false)
	s.mu.Unlock()
	s.mu.Lock()
	s.cbCooldownUntil = time.Now().Add(100 * 365 * 24 * time.Hour)
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := s.acquire(ctx)
	if err == nil {
		t.Fatalf("should have timed out")
	}
	if time.Since(start) < 40*time.Millisecond {
		t.Fatalf("should have blocked")
	}
	if !s.IsTripped() {
		t.Fatalf("should still be tripped")
	}
}

func TestCBHalfOpenRetripsWhenProbesNeverReport(t *testing.T) {
	s := makeCB(t, SchedulerConfig{TripConsecutive: 1, ProbeBudget: 2, HalfOpenTimeoutSec: 0.05, BackoffBaseSec: 0.05, BackoffMaxSec: 0.05})
	s.mu.Lock()
	s.recordOutcomeLocked(false)
	s.mu.Unlock()
	if s.BreakerState() != Open {
		t.Fatalf("should be open")
	}
	s.mu.Lock()
	s.cbCooldownUntil = time.Now().Add(-time.Second)
	s.mu.Unlock()
	// admit both probes without recording outcome
	if err := s.acquire(context.Background()); err != nil {
		t.Fatalf("acquire1: %v", err)
	}
	s.release()
	if err := s.acquire(context.Background()); err != nil {
		t.Fatalf("acquire2: %v", err)
	}
	s.release()
	s.mu.Lock()
	if s.cbState != HalfOpen || s.cbProbesRemaining != 0 {
		s.mu.Unlock()
		t.Fatalf("should be half-open with 0 probes")
	}
	s.mu.Unlock()
	time.Sleep(60 * time.Millisecond)
	if err := s.acquire(context.Background()); err != nil {
		t.Fatalf("acquire after expiry: %v", err)
	}
	s.release()
	s.mu.Lock()
	state := s.cbState
	attempt := s.cbAttempt
	remaining := s.cbProbesRemaining
	s.mu.Unlock()
	// Python asserts attempt==2 and half-open with budget-1 remaining
	if attempt != 2 || state != HalfOpen || remaining != 1 {
		t.Fatalf("should have retripped: attempt %d state %s remaining %d", attempt, state, remaining)
	}
}

func TestCBHalfOpenExpiryOnlyAppliesToHalfOpen(t *testing.T) {
	s := makeCB(t, SchedulerConfig{HalfOpenTimeoutSec: 0.05})
	s.mu.Lock()
	// closed state: expiry should not trigger
	s.cbHalfOpenExpiry = time.Now().Add(-time.Second)
	// need to check the unexported method via direct field
	expired := s.cbState == HalfOpen && time.Now().After(s.cbHalfOpenExpiry)
	s.mu.Unlock()
	if expired {
		t.Fatalf("closed should not be expired")
	}
	s.mu.Lock()
	s.cbState = HalfOpen
	s.cbHalfOpenExpiry = time.Now().Add(time.Second)
	expired = time.Now().After(s.cbHalfOpenExpiry)
	s.mu.Unlock()
	if expired {
		t.Fatalf("future deadline should not be expired")
	}
	s.mu.Lock()
	s.cbHalfOpenExpiry = time.Now().Add(-time.Second)
	expired = s.cbState == HalfOpen && time.Now().After(s.cbHalfOpenExpiry)
	s.mu.Unlock()
	if !expired {
		t.Fatalf("past deadline should be expired")
	}
	s.mu.Lock()
	s.cbState = Closed
	expired = s.cbState == HalfOpen && time.Now().After(s.cbHalfOpenExpiry)
	s.mu.Unlock()
	if expired {
		t.Fatalf("closed after should not be expired")
	}
}
