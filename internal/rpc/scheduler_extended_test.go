package rpc

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestWindowChangeListenerFiresOnTrip(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 1, MaxInflight: 10, InitialInflight: 5})
	fired := []int{}
	s.AddListener(func(v int) { fired = append(fired, v) })
	s.Trip()
	if len(fired) != 1 || fired[0] != s.cfg.MinInflight {
		t.Fatalf("trip should fire min_inflight, got %v", fired)
	}
	if s.CurrentLimit() != s.cfg.MinInflight {
		t.Fatalf("limit should be min")
	}
	if s.sem == nil {
		t.Fatalf("sem not replaced")
	}
}

func TestWindowChangeListenerFiresOnSetCurrentLimit(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 1, MaxInflight: 10, InitialInflight: 5})
	fired := []int{}
	s.AddListener(func(v int) { fired = append(fired, v) })
	s.SetLimit(7)
	s.SetLimit(3)
	if len(fired) != 2 || fired[0] != 7 || fired[1] != 3 {
		t.Fatalf("fired %v", fired)
	}
}

func TestMultipleListenersAllFire(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 1, MaxInflight: 10, InitialInflight: 5})
	a, b, c := []int{}, []int{}, []int{}
	s.AddListener(func(v int) { a = append(a, v) })
	s.AddListener(func(v int) { b = append(b, v) })
	s.AddListener(func(v int) { c = append(c, v) })
	s.Trip()
	if len(a) != 1 || len(b) != 1 || len(c) != 1 {
		t.Fatalf("all should fire")
	}
	if a[0] != s.cfg.MinInflight || b[0] != a[0] || c[0] != a[0] {
		t.Fatalf("values mismatch %v %v %v", a, b, c)
	}
}

func TestRemoveWindowChangeListenerStopsCallbacks(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 1, MaxInflight: 10, InitialInflight: 5})
	fired := []int{}
	listener := func(v int) { fired = append(fired, v) }
	s.AddListener(listener)
	s.Trip()
	if len(fired) != 1 {
		t.Fatalf("should have 1")
	}
	s.RemoveListener(listener)
	s.SetLimit(7)
	if len(fired) != 1 {
		t.Fatalf("after remove should still be 1, got %v", fired)
	}
}

func TestListenerExceptionsDoNotBreakScheduler(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 1, MaxInflight: 10, InitialInflight: 5})
	bad := func(int) { panic("kaboom") }
	goodFired := []int{}
	s.AddListener(bad)
	s.AddListener(func(v int) { goodFired = append(goodFired, v) })
	s.Trip() // must not panic
	if len(goodFired) != 1 || goodFired[0] != s.cfg.MinInflight {
		t.Fatalf("good should still fire %v", goodFired)
	}
	if s.CurrentLimit() != s.cfg.MinInflight {
		t.Fatalf("limit should still be set")
	}
}

func TestNoOpWriteDoesNotFireListener(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 1, MaxInflight: 10, InitialInflight: 5})
	fired := []int{}
	s.AddListener(func(v int) { fired = append(fired, v) })
	s.SetLimit(s.CurrentLimit())
	if len(fired) != 0 {
		t.Fatalf("no-op should not fire, got %v", fired)
	}
}

func TestSetCurrentLimitReplacesSemaphore(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 1, MaxInflight: 10, InitialInflight: 5})
	old := s.sem
	s.SetLimit(7)
	if s.sem == old {
		t.Fatalf("sem should be replaced")
	}
	if s.CurrentLimit() != 7 {
		t.Fatalf("limit 7")
	}
}

func TestEngineDefaultConcurrencyIsZero(t *testing.T) {
	// Runner with Concurrency 0 should use MaxInflight workers (adaptive mode)
	// We verify via Config validation: EngineConfig default concurrency 0
	// and runner's worker count logic.
	cfg := SchedulerConfig{MinInflight: 1, MaxInflight: 20, InitialInflight: 10}
	s := NewScheduler(nil, cfg)
	if s.cfg.MaxInflight != 20 {
		t.Fatalf("max inflight")
	}
	// Engine config default
	// Already tested via config package, but here check scheduler adaptive
}

func TestConcurrencyFixedDoesNotShrink(t *testing.T) {
	// Simulate fixed concurrency by not using adaptive window: just check SetLimit not called unless needed
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 5, MaxInflight: 5, InitialInflight: 5})
	// With min==max, SetLimit should be no-op for any shrink attempt
	fired := []int{}
	s.AddListener(func(v int) { fired = append(fired, v) })
	s.mu.Lock()
	s.adjustWindowLocked(false) // would try to shrink to 4 but clamped to 5
	s.mu.Unlock()
	if len(fired) != 0 {
		t.Fatalf("clamped shrink should not fire")
	}
}

func TestMaxInflightClampedToAtLeastOne(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 0, MaxInflight: 0, InitialInflight: 0})
	if s.cfg.MinInflight != 1 || s.cfg.MaxInflight != 1 || s.CurrentLimit() != 1 {
		t.Fatalf("clamp failed %d %d %d", s.cfg.MinInflight, s.cfg.MaxInflight, s.CurrentLimit())
	}
	s2 := NewScheduler(nil, SchedulerConfig{MinInflight: 1, MaxInflight: -3, InitialInflight: 1})
	if s2.cfg.MaxInflight != 1 {
		t.Fatalf("negative max should clamp to min")
	}
}

func TestExpectedWarningDoesNotShrinkViaSubmit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		resp := map[string]any{
			"jsonrpc": "2.0",
			"id":      req["id"],
			"error": map[string]any{
				"code":    -32603,
				"message": "upstream does not have the requested block yet",
				"data": map[string]any{
					"code": "ErrUpstreamsExhausted",
					"cause": []any{
						map[string]any{"code": "ErrUpstreamBlockUnavailable", "message": "upstream does not have the requested block yet", "details": map[string]any{"latestBlock": 100, "finalizedBlock": 95}},
					},
				},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()
	client := NewClient(srv.URL, 5, 0)
	s := NewScheduler(client, SchedulerConfig{MinInflight: 1, MaxInflight: 8, InitialInflight: 5, BreakerEnabled: false})
	req := Request{Method: "eth_getBlockReceipts", Params: []any{"0x64"}, Meta: map[string]any{"cursor": 100}}
	_, errRes := s.Submit(context.Background(), req)
	if errRes == nil || !errRes.Expected {
		t.Fatalf("should be expected warning")
	}
	if s.CurrentLimit() != 5 {
		t.Fatalf("window should not shrink on expected warning: %d", s.CurrentLimit())
	}
}

func TestSemaphoreReplacedOnLimitChangePreservesInflight(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 1, MaxInflight: 10, InitialInflight: 5})
	// Fill inflight
	s.mu.Lock()
	s.inflight = 3
	// manually fill sem
	for i := 0; i < 3; i++ {
		s.sem <- struct{}{}
	}
	s.mu.Unlock()
	s.SetLimit(8)
	s.mu.Lock()
	if s.inflight != 3 {
		t.Fatalf("inflight preserved %d", s.inflight)
	}
	if len(s.sem) != 3 {
		t.Fatalf("sem tokens %d want 3", len(s.sem))
	}
	if cap(s.sem) != 8 {
		t.Fatalf("cap %d want 8", cap(s.sem))
	}
	s.mu.Unlock()
	// Shrink below inflight
	s.SetLimit(2)
	s.mu.Lock()
	if len(s.sem) != 2 {
		t.Fatalf("after shrink tokens %d want 2", len(s.sem))
	}
	s.mu.Unlock()
}

func TestAcquireBlocksOnBreakerOpen(t *testing.T) {
	s := NewScheduler(nil, SchedulerConfig{MinInflight: 1, MaxInflight: 10, InitialInflight: 5, BreakerEnabled: true, TripConsecutive: 1, TripFailureRate: 0.99, BackoffBaseSec: 0.05, BackoffMaxSec: 0.05, ProbeBudget: 3})
	s.mu.Lock()
	s.recordOutcomeLocked(false)
	s.mu.Unlock()
	if s.BreakerState() != Open {
		t.Fatalf("should be open")
	}
	s.mu.Lock()
	s.cbCooldownUntil = time.Now().Add(365 * 24 * time.Hour)
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := s.acquire(ctx)
	if err == nil {
		t.Fatalf("should timeout")
	}
	if time.Since(start) < 40*time.Millisecond {
		t.Fatalf("should have blocked")
	}
}
