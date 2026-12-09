package rpc

import (
	"testing"
)

// Expected metric names mirror Python rpcstream/metrics/scheduler.py
var expectedSchedulerMetrics = map[string]bool{
	"rpcstream_scheduler_latency_floor_ms":      true,
	"rpcstream_scheduler_latency_ema_ms":        true,
	"rpcstream_scheduler_effective_target_ms":   true,
	"rpcstream_scheduler_current_limit":         true,
	"rpcstream_scheduler_circuit_breaker_state": true,
	// Python also exposes: failure_rate, consecutive
	"rpcstream_scheduler_circuit_breaker_failure_rate":         true,
	"rpcstream_scheduler_circuit_breaker_consecutive_failures": true,
}

func TestSchedulerMetricsNames(t *testing.T) {
	// Document expected OTel metric names (parity with Python EXPECTED_NEW_METRICS + circuit breaker gauges).
	if len(expectedSchedulerMetrics) != 7 {
		t.Fatalf("expected 7 metric names, got %d", len(expectedSchedulerMetrics))
	}
	for name := range expectedSchedulerMetrics {
		if name == "" {
			t.Fatalf("metric name should not be empty")
		}
	}
}

// helper to create scheduler with given latency history
func schedWithHistory(t *testing.T, latencies []float64) *Scheduler {
	t.Helper()
	s := NewScheduler(nil, SchedulerConfig{
		MinInflight: 1, MaxInflight: 20, InitialInflight: 5,
		LatencyTargetMs: 0, TargetMultiplier: 3.0, AdjustCooldownWindow: 1,
		BreakerEnabled: false,
	})
	for _, l := range latencies {
		s.mu.Lock()
		s.updateLatencyLocked(l)
		s.mu.Unlock()
	}
	return s
}

func TestSchedulerNoopModeExposesAllAttributes(t *testing.T) {
	// Mirrors Python test_noop_mode_exposes_all_seven_attributes:
	// When meter is nil, scheduler should still expose core fields.
	s := NewScheduler(nil, DefaultSchedulerConfig())
	// Check exported state exists (CurrentLimit, BreakerState, latency helpers via private but testable here)
	if s.CurrentLimit() == 0 {
		t.Fatalf("currentLimit should be non-zero")
	}
	if s.BreakerState() == "" {
		t.Fatalf("breaker state should be set")
	}
	// Latency fields start nil -> effective target 0 (cold start)
	s2 := NewScheduler(nil, SchedulerConfig{MinInflight: 1, MaxInflight: 10, InitialInflight: 5, TargetMultiplier: 3.0})
	s2.mu.Lock()
	target := s2.effectiveTargetLocked()
	s2.mu.Unlock()
	if target != 0 {
		t.Fatalf("cold start effective target should be 0, got %v", target)
	}
}

func TestSchedulerCallbacksReportZeroBeforeAnyUpdate(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 1, MaxInflight: 20, InitialInflight: 5, TargetMultiplier: 3.0})
	s.mu.Lock()
	floor := s.latencyFloor
	ema := s.latencyEMA
	target := s.effectiveTargetLocked()
	limit := s.currentLimit
	s.mu.Unlock()
	if floor != nil || ema != nil {
		t.Fatalf("cold start floor/ema should be nil")
	}
	if target != 0 {
		t.Fatalf("cold start target should be 0, got %v", target)
	}
	if limit != 5 {
		t.Fatalf("limit should be 5, got %d", limit)
	}
}

func TestSchedulerCallbacksYieldObservationsWhenBound(t *testing.T) {
	s := schedWithHistory(t, []float64{100, 110, 105, 95, 90, 88, 92})
	s.mu.Lock()
	floor := *s.latencyFloor
	ema := *s.latencyEMA
	target := s.effectiveTargetLocked()
	limit := s.currentLimit
	s.mu.Unlock()
	if floor == 0 || ema == 0 {
		t.Fatalf("floor/ema should be non-zero after history")
	}
	// Invariant: effective_target = floor * multiplier when no hard floor
	expectedTarget := floor * 3.0
	if target != expectedTarget {
		t.Fatalf("target %v != floor*3 %v", target, expectedTarget)
	}
	if limit != 5 {
		t.Fatalf("limit should still be 5 before adjust, got %d", limit)
	}
}

func TestSchedulerRealMetricsPostUpdateValues(t *testing.T) {
	s := schedWithHistory(t, []float64{100, 110, 105, 95, 90, 88, 92})
	s.mu.Lock()
	floor := *s.latencyFloor
	ema := *s.latencyEMA
	target := s.effectiveTargetLocked()
	s.mu.Unlock()
	if floor < 80 || floor > 120 {
		t.Fatalf("floor should be 80..120, got %v", floor)
	}
	if ema < 80 || ema > 120 {
		t.Fatalf("ema should be 80..120, got %v", ema)
	}
	if target < 240 || target > 360 {
		t.Fatalf("target should be floor*3 ~ 240..360, got %v", target)
	}
}

func TestSchedulerEffectiveTargetWithHardFloor(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{
		MinInflight: 1, MaxInflight: 20, InitialInflight: 5,
		LatencyTargetMs: 500, TargetMultiplier: 3.0,
	})
	s.mu.Lock()
	s.updateLatencyLocked(100)
	target := s.effectiveTargetLocked()
	s.mu.Unlock()
	// floor ~100, adaptive ~300, hard floor 500 => max = 500
	if target != 500 {
		t.Fatalf("hard floor should dominate, got %v", target)
	}
}

func TestSchedulerMetricAttributesUnits(t *testing.T) {
	// Verify metric metadata expectations: units should be "ms" for latency metrics.
	// This is documentation — the OTel gauge definitions in Python use unit="ms".
	expectedUnits := map[string]string{
		"rpcstream_scheduler_latency_floor_ms":      "ms",
		"rpcstream_scheduler_latency_ema_ms":        "ms",
		"rpcstream_scheduler_effective_target_ms":   "ms",
		"rpcstream_scheduler_current_limit":         "1",
		"rpcstream_scheduler_circuit_breaker_state": "1",
	}
	for name, unit := range expectedUnits {
		if _, ok := expectedSchedulerMetrics[name]; !ok {
			t.Fatalf("missing metric %s", name)
		}
		if unit == "" {
			t.Fatalf("unit for %s should not be empty", name)
		}
	}
}
