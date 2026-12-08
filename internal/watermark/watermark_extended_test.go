package watermark_test

import (
	"testing"
	"time"

	"github.com/chainlake/rpcstream/internal/watermark"
)

func testID2() watermark.Identity {
	return watermark.Identity{
		Pipeline: "pipe", ChainUID: "evm:56", ChainType: "evm",
		Network: "mainnet", Mode: "realtime", PrimaryUnit: "block",
		Entities: []string{"block"},
	}
}

// Ports test_watermark_manager_advances_only_contiguous_completed_cursors
func TestAdvancesOnlyContiguous(t *testing.T) {
	initial := int64(99)
	m := watermark.NewManager(testID2(), &initial, 900, 1000, 0, 0)
	m.MarkEmitted(100)
	m.MarkEmitted(101)
	m.MarkEmitted(102)
	m.MarkCompleted(100)
	m.MarkCompleted(102)
	if cur := m.Cursor(); cur == nil || *cur != 100 {
		t.Fatalf("expected 100, got %v", cur)
	}
	m.MarkCompleted(101)
	if cur := m.Cursor(); cur == nil || *cur != 102 {
		t.Fatalf("expected 102, got %v", cur)
	}
}

// Ports test_watermark_manager_waits_for_first_emitted_cursor_before_advancing
func TestWaitsForFirstEmitted(t *testing.T) {
	m := watermark.NewManager(testID2(), nil, 900, 1000, 0, 0)
	m.MarkCompleted(101)
	if cur := m.Cursor(); cur != nil {
		t.Fatalf("should be nil before emit, got %v", *cur)
	}
	m.MarkEmitted(100)
	if cur := m.Cursor(); cur != nil {
		t.Fatalf("should still be nil, got %v", *cur)
	}
	m.MarkCompleted(100)
	if cur := m.Cursor(); cur == nil || *cur != 101 {
		t.Fatalf("expected 101, got %v", cur)
	}
}

// Ports test_watermark_manager_preview_does_not_jump_failed_gap
func TestPreviewDoesNotJumpFailedGap(t *testing.T) {
	initial := int64(99)
	m := watermark.NewManager(testID2(), &initial, 900, 1000, 0, 0)
	m.MarkEmitted(100)
	m.MarkEmitted(101)
	if v := m.PreviewCompleted(101); v != nil {
		t.Fatalf("preview 101 should be nil, got %d", *v)
	}
	if v := m.MarkCompleted(101); v != nil {
		t.Fatalf("mark 101 should be nil")
	}
	if cur := m.Cursor(); cur == nil || *cur != 99 {
		t.Fatalf("cursor should stay 99")
	}
	if v := m.PreviewCompleted(100); v == nil || *v != 101 {
		t.Fatalf("preview 100 should be 101, got %v", v)
	}
	if v := m.MarkCompleted(100); v == nil || *v != 101 {
		t.Fatalf("mark 100 should advance to 101")
	}
	if cur := m.Cursor(); cur == nil || *cur != 101 {
		t.Fatalf("cursor should be 101")
	}
}

// Ports test_gap_is_force_resolved_once_it_exceeds_max_gap_age
func TestGapForceResolvedByAge(t *testing.T) {
	initial := int64(99)
	m := watermark.NewManager(testID2(), &initial, 0.05, 0, 0, 0)
	m.MarkFailed(100)
	if cur := m.Cursor(); cur == nil || *cur != 99 {
		t.Fatalf("should not advance yet")
	}
	if _, gaps, _ := m.Snapshot(); gaps != 1 {
		t.Fatalf("gap count should be 1")
	}
	time.Sleep(60 * time.Millisecond)
	m.MarkFailed(101)
	if cur := m.Cursor(); cur == nil || *cur != 100 {
		t.Fatalf("should have force-resolved 100, got %v", cur)
	}
	if _, gaps, _ := m.Snapshot(); gaps != 1 {
		t.Fatalf("should keep fresh gap 101")
	}
	// 100 should be completed, not pending
	if _, _, pending := m.Snapshot(); pending != 0 {
		t.Fatalf("pending should be 0 after resolve, got %d", pending)
	}
}

// Ports test_gap_count_bound_sheds_the_oldest_gaps
func TestGapCountBoundShedsOldest(t *testing.T) {
	initial := int64(99)
	m := watermark.NewManager(testID2(), &initial, 0, 2, 0, 0)
	m.MarkFailed(100)
	m.MarkFailed(101)
	if _, gaps, _ := m.Snapshot(); gaps != 2 {
		t.Fatalf("should have 2 gaps")
	}
	m.MarkFailed(102)
	if cur := m.Cursor(); cur == nil || *cur != 100 {
		t.Fatalf("should have shed 100, got %v", cur)
	}
	if _, gaps, _ := m.Snapshot(); gaps != 2 {
		t.Fatalf("should keep 101,102")
	}
}

// Ports test_gap_policy_can_be_disabled
func TestGapPolicyDisabled(t *testing.T) {
	initial := int64(99)
	m := watermark.NewManager(testID2(), &initial, 0, 0, 0, 0)
	m.MarkFailed(100)
	m.MarkFailed(101)
	m.MarkEmitted(102)
	m.MarkCompleted(102)
	if cur := m.Cursor(); cur == nil || *cur != 99 {
		t.Fatalf("should not advance with disabled bounds")
	}
	if _, gaps, _ := m.Snapshot(); gaps != 2 {
		t.Fatalf("gaps should stay 2")
	}
}

// Ports test_pending_hole_is_shed_when_completed_set_exceeds_bound
func TestPendingHoleShed(t *testing.T) {
	initial := int64(99)
	m := watermark.NewManager(testID2(), &initial, 0, 0, 3, 0)
	m.MarkEmitted(100)
	for _, c := range []int64{101, 102, 103} {
		m.MarkCompleted(c)
	}
	if cur := m.Cursor(); cur == nil || *cur != 99 {
		t.Fatalf("hole should pin at 99")
	}
	if _, _, pending := m.Snapshot(); pending != 3 {
		t.Fatalf("pending should be 3")
	}
	m.MarkCompleted(104)
	if cur := m.Cursor(); cur == nil || *cur != 104 {
		t.Fatalf("should have jumped to 104, got %v", cur)
	}
	if _, _, pending := m.Snapshot(); pending != 0 {
		t.Fatalf("pending should be 0 after shed")
	}
}

// Ports test_pending_hole_bound_can_be_disabled
func TestPendingHoleBoundDisabled(t *testing.T) {
	initial := int64(99)
	m := watermark.NewManager(testID2(), &initial, 0, 0, 0, 0)
	m.MarkEmitted(100)
	for _, c := range []int64{101, 102, 103, 104} {
		m.MarkCompleted(c)
	}
	if cur := m.Cursor(); cur == nil || *cur != 99 {
		t.Fatalf("should stay pinned")
	}
}

// Ports test_requires_cursor_state_respects_persist_window
func TestRequiresCursorStateRespectsWindow(t *testing.T) {
	initial := int64(99)
	m := watermark.NewManager(testID2(), &initial, 0, 0, 0, 5)
	m.MarkEmitted(100)
	m.MarkCompleted(100)
	// cursor 100, next 101, window 5 => 101+5=106
	if m.RequiresCursorState(104) {
		t.Fatalf("104 should be false inside window")
	}
	if !m.RequiresCursorState(110) {
		t.Fatalf("110 should be true beyond window")
	}
	m.MarkFailed(108)
	if !m.RequiresCursorState(108) {
		t.Fatalf("failed cursor always true")
	}
}

// Ports test_zero_persist_window_keeps_legacy_behaviour
func TestZeroPersistWindowLegacy(t *testing.T) {
	initial := int64(99)
	m := watermark.NewManager(testID2(), &initial, 0, 0, 0, 0)
	m.MarkEmitted(100)
	m.MarkCompleted(100)
	// window 0 => legacy: any > next is true
	if m.RequiresCursorState(101) {
		t.Fatalf("101 should be false (next is 101, not >)")
	}
	if !m.RequiresCursorState(102) {
		t.Fatalf("102 should be true")
	}
}

// Ports test_hydrate_skips_committed_cursors_before_recording_versions
func TestHydrateSkipsCommitted(t *testing.T) {
	initial := int64(100)
	m := watermark.NewManager(testID2(), &initial, 0, 0, 0, 0)
	records := map[int64]watermark.ExternalState{
		50:  {Cursor: 50, Status: "completed", UpdatedAtMs: 1},
		100: {Cursor: 100, Status: "completed", UpdatedAtMs: 1},
		150: {Cursor: 150, Status: "completed", UpdatedAtMs: 1},
	}
	m.HydrateExternal(records)
	// 50 and 100 are <= committed 100, so only 150 should remain
	if _, gaps, pending := m.Snapshot(); gaps != 0 || pending != 1 {
		t.Fatalf("pending should be 1, gaps 0, got %d %d", gaps, pending)
	}
	// Check via RequiresCursorState that 150 is pending and 50 is not
	if m.RequiresCursorState(50) {
		t.Fatalf("50 should not be pending")
	}
}

// Ports test_merge_external_state_skips_committed_cursors
func TestMergeExternalSkipsCommitted(t *testing.T) {
	initial := int64(100)
	m := watermark.NewManager(testID2(), &initial, 0, 0, 0, 0)
	m.MergeExternal(map[int64]watermark.ExternalState{
		50:  {Cursor: 50, Status: "completed", UpdatedAtMs: 1},
		102: {Cursor: 102, Status: "completed", UpdatedAtMs: 1},
	})
	// 50 skipped, 102 pending but 101 missing so cursor stays 100
	if cur := m.Cursor(); cur == nil || *cur != 100 {
		t.Fatalf("cursor should stay 100, got %v", cur)
	}
	if _, gaps, pending := m.Snapshot(); gaps != 0 || pending != 1 {
		t.Fatalf("pending should be 1")
	}
}

// Ports test_watermark_manager_merges_external_state_records
func TestMergesExternalStateRecords(t *testing.T) {
	initial := int64(99)
	m := watermark.NewManager(testID2(), &initial, 0, 0, 0, 0)
	m.MarkEmitted(100)
	m.MarkEmitted(101)
	m.MarkCompleted(101)
	if cur := m.Cursor(); cur == nil || *cur != 99 {
		t.Fatalf("should pin at 99")
	}
	m.MergeExternal(map[int64]watermark.ExternalState{
		100: {Cursor: 100, Status: "completed", UpdatedAtMs: 1},
	})
	if cur := m.Cursor(); cur == nil || *cur != 101 {
		t.Fatalf("should advance to 101, got %v", cur)
	}
}
