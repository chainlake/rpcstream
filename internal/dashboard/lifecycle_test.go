package dashboard

import (
	"strings"
	"sync"
	"testing"
)

func TestLifecycleRealtimeTransitions(t *testing.T) {
	lc := NewLifecycle("realtime")
	snap := lc.Snapshot()
	if snap.State != StateStarting || snap.Stage != StageProcessStarted || snap.Mode != "realtime" {
		t.Fatalf("initial snapshot = %+v", snap)
	}
	if snap.StartedAt == nil || snap.UpdatedAt == nil {
		t.Fatalf("expected timestamps: %+v", snap)
	}
	if snap.TrackerInitialized || snap.RunnerActive || snap.ShutdownRequested || snap.Interrupted {
		t.Fatalf("unexpected initial flags: %+v", snap)
	}

	lc.SetTrackerInitialized()
	snap = lc.Snapshot()
	if snap.State != StateStarting || snap.Stage != StageTrackerInitialized || !snap.TrackerInitialized {
		t.Fatalf("after tracker init = %+v", snap)
	}
	if snap.RunnerActive {
		t.Fatalf("runner should not be active yet")
	}

	lc.SetRunnerActive(true)
	snap = lc.Snapshot()
	if snap.State != StateRunning || snap.Stage != StageRunnerRunning || !snap.RunnerActive {
		t.Fatalf("after runner start = %+v", snap)
	}

	lc.RequestShutdown()
	snap = lc.Snapshot()
	if snap.State != StateStopping || snap.Stage != StageShutdownRequested || !snap.ShutdownRequested || snap.RunnerActive {
		t.Fatalf("after shutdown request = %+v", snap)
	}

	lc.Stop(StageRuntimeStopped)
	snap = lc.Snapshot()
	if snap.State != StateStopped || snap.Stage != StageRuntimeStopped || snap.RunnerActive {
		t.Fatalf("after stop = %+v", snap)
	}
}

func TestLifecycleBackfillOutcomes(t *testing.T) {
	lc := NewLifecycle("backfill")
	lc.SetRunnerActive(true)
	if snap := lc.Snapshot(); snap.State != StateRunning || snap.Mode != "backfill" {
		t.Fatalf("backfill running = %+v", snap)
	}
	lc.Complete()
	if snap := lc.Snapshot(); snap.State != StateCompleted || snap.Stage != StageCompleted || snap.Interrupted {
		t.Fatalf("backfill complete = %+v", snap)
	}

	lc2 := NewLifecycle("backfill")
	lc2.SetRunnerActive(true)
	lc2.Interrupt()
	if snap := lc2.Snapshot(); snap.State != StateStopped || snap.Stage != StageInterrupted || !snap.Interrupted || snap.RunnerActive {
		t.Fatalf("backfill interrupted = %+v", snap)
	}

	lc3 := NewLifecycle("backfill")
	lc3.SetRunnerActive(true)
	lc3.Fail("boom https://user:pass@rpc.example/v1?apikey=SECRET password=verysecret " + strings.Repeat("x", 400))
	snap := lc3.Snapshot()
	if snap.State != StateError || snap.Stage != StageFailed || snap.RunnerActive {
		t.Fatalf("backfill failed = %+v", snap)
	}
	if snap.Error == nil || len(*snap.Error) > 256 {
		t.Fatalf("error should be bounded: %v", snap.Error)
	}
	if strings.Contains(*snap.Error, "pass@") || strings.Contains(*snap.Error, "SECRET") || strings.Contains(*snap.Error, "verysecret") {
		t.Fatalf("error leaked secret: %q", *snap.Error)
	}
}

func TestLifecycleConcurrentSnapshots(t *testing.T) {
	lc := NewLifecycle("realtime")
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			lc.SetTrackerInitialized()
			lc.SetRunnerActive(true)
			lc.RequestShutdown()
			lc.Stop(StageRuntimeStopped)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			_ = lc.Snapshot()
		}
	}()
	wg.Wait()
}
