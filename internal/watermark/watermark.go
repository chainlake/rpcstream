// Package watermark ports rpcstream/state/checkpoint.py WatermarkManager.
//
// Determinism rules (must not drift from Python):
//   - durable resume point = commit_watermark (contiguous completed frontier)
//   - out-of-order completions accumulate in completed; failed cursors pin the
//     frontier until gap bounds force-resolve them as accepted data holes
//   - tombstones prune cursor_state keys after commit so cold start stays O(window)
package watermark

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// Identity mirrors CheckpointIdentity.
type Identity struct {
	Pipeline    string
	ChainUID    string
	ChainType   string
	Network     string
	Mode        string
	PrimaryUnit string
	Entities    []string
}

// Key mirrors CheckpointIdentity.key.
func (id Identity) Key() string {
	cp := append([]string{}, id.Entities...)
	sort.Strings(cp)
	return fmt.Sprintf("pipeline=%s|entities=%s", id.Pipeline, strings.Join(cp, ","))
}

// CursorStateKey mirrors build_watermark_state_key.
func (id Identity) CursorStateKey(cursor int64) string {
	return fmt.Sprintf("%s|cursor=%d", id.Key(), cursor)
}

// CheckpointRow mirrors build_checkpoint_row payload keys.
func (id Identity) CheckpointRow(cursor int64, status string) map[string]any {
	ents := append([]string{}, id.Entities...)
	return map[string]any{
		"cursor":              cursor,
		"status":              status,
		"updated_at_ms":       time.Now().UnixMilli(),
		"pipeline":            id.Pipeline,
		"chain_uid":           id.ChainUID,
		"chain_type":          id.ChainType,
		"network":             id.Network,
		"mode":                id.Mode,
		"primary_unit":        id.PrimaryUnit,
		"entities":            ents,
		"id":                  id.Key(),
		"kafka_partition_key": id.Key(),
	}
}

// Manager is the goroutine-safe contiguous watermark tracker.
type Manager struct {
	mu sync.Mutex

	identity Identity
	cursor   *int64
	next     *int64

	completed   map[int64]struct{}
	failed      map[int64]struct{}
	failedSince map[int64]time.Time
	// stateVersions deduplicates external cursor_state rows (mirror _state_versions).
	stateVersions map[int64]int64

	maxGapAgeSec        float64
	maxGapCount         int
	maxPendingCompleted int
	statePersistWindow  int

	pendingTombstones []int64
	lastAdvance       time.Time

	// observability hooks (wired by engine; default no-op)
	OnGapForced func(forced int, oldest, newest int64)
	OnAdvance   func(cursor int64)
}

// NewManager mirrors WatermarkManager.__init__.
func NewManager(id Identity, initial *int64, maxGapAgeSec float64, maxGapCount, maxPendingCompleted, statePersistWindow int) *Manager {
	m := &Manager{
		identity:            id,
		completed:           map[int64]struct{}{},
		failed:              map[int64]struct{}{},
		failedSince:         map[int64]time.Time{},
		stateVersions:       map[int64]int64{},
		maxGapAgeSec:        maxGapAgeSec,
		maxGapCount:         maxGapCount,
		maxPendingCompleted: maxPendingCompleted,
		statePersistWindow:  statePersistWindow,
	}
	if initial != nil {
		c := *initial
		m.cursor = &c
		n := c + 1
		m.next = &n
	}
	return m
}

func (m *Manager) Identity() Identity { return m.identity }

// Cursor returns the durable commit watermark (nil before first commit).
func (m *Manager) Cursor() *int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cursor == nil {
		return nil
	}
	c := *m.cursor
	return &c
}

// MarkCompleted records a successful cursor; returns newly advanced watermark.
func (m *Manager) MarkCompleted(cursor int64) *int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cursor != nil && cursor <= *m.cursor {
		return nil
	}
	prev := m.cursor
	m.completed[cursor] = struct{}{}
	delete(m.failed, cursor)
	delete(m.failedSince, cursor)
	m.resolveExpiredGapsLocked(time.Now())
	m.advanceLocked()
	_ = prev
	if m.cursor == nil {
		return nil
	}
	c := *m.cursor
	if prev != nil && c == *prev {
		return nil
	}
	if m.OnAdvance != nil {
		m.OnAdvance(c)
	}
	return &c
}

// MarkFailed records a failed cursor.
func (m *Manager) MarkFailed(cursor int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cursor != nil && cursor <= *m.cursor {
		return
	}
	m.failed[cursor] = struct{}{}
	if _, ok := m.failedSince[cursor]; !ok {
		m.failedSince[cursor] = time.Now()
	}
	m.resolveExpiredGapsLocked(time.Now())
}

// RequiresCursorState mirrors requires_cursor_state (window gate for state rows).
// ExternalState is one cursor_state row from another writer (mirror
// WatermarkStateRecord for merge purposes).
type ExternalState struct {
	Cursor      int64
	Status      string // completed | failed
	UpdatedAtMs int64
}

// MergeExternal mirrors merge_external_state_records: fold another writer's
// cursor states in, version-guarded by updated_at_ms. Returns newly advanced watermark.
func (m *Manager) MergeExternal(records map[int64]ExternalState) *int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	for cursor, rec := range records {
		if m.cursor != nil && cursor <= *m.cursor {
			continue
		}
		prev, ok := m.stateVersions[cursor]
		if ok && rec.UpdatedAtMs <= prev {
			continue
		}
		m.stateVersions[cursor] = rec.UpdatedAtMs
		switch rec.Status {
		case "completed":
			m.completed[cursor] = struct{}{}
			delete(m.failed, cursor)
			delete(m.failedSince, cursor)
		case "failed":
			m.failed[cursor] = struct{}{}
			if _, ok := m.failedSince[cursor]; !ok {
				m.failedSince[cursor] = time.Now()
			}
		}
	}
	m.resolveExpiredGapsLocked(time.Now())
	return m.advanceLocked()
}

// HydrateExternal mirrors _hydrate_state_records (cold-start bulk load).
func (m *Manager) HydrateExternal(records map[int64]ExternalState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for cursor, rec := range records {
		if m.cursor != nil && cursor <= *m.cursor {
			continue
		}
		m.stateVersions[cursor] = rec.UpdatedAtMs
		switch rec.Status {
		case "completed":
			m.completed[cursor] = struct{}{}
			delete(m.failed, cursor)
			delete(m.failedSince, cursor)
		case "failed":
			m.failed[cursor] = struct{}{}
			if _, ok := m.failedSince[cursor]; !ok {
				m.failedSince[cursor] = time.Now()
			}
		}
	}
	m.advanceLocked()
}

// PreviewCompleted returns the contiguous watermark if cursor completed,
// without mutating (mirror preview_completed for the EOS transaction path).
func (m *Manager) PreviewCompleted(cursor int64) *int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cursor != nil && cursor <= *m.cursor {
		return nil
	}
	completed := make(map[int64]struct{}, len(m.completed)+1)
	for c := range m.completed {
		completed[c] = struct{}{}
	}
	completed[cursor] = struct{}{}
	next := m.next
	if next == nil {
		if len(completed) == 0 {
			return nil
		}
		min := int64(-1)
		for c := range completed {
			if min < 0 || c < min {
				min = c
			}
		}
		n := min
		next = &n
	}
	var advanced *int64
	for {
		if _, ok := completed[*next]; !ok {
			break
		}
		delete(completed, *next)
		c := *next
		advanced = &c
		n := c + 1
		next = &n
	}
	return advanced
}

func (m *Manager) RequiresCursorState(cursor int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.failed[cursor]; ok {
		return true
	}
	if m.next == nil {
		return false
	}
	if m.statePersistWindow > 0 {
		return cursor > *m.next+int64(m.statePersistWindow)
	}
	return cursor > *m.next
}

// MarkEmitted advances next-cursor bookkeeping (producer side).
func (m *Manager) MarkEmitted(cursor int64) *int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.next == nil {
		m.next = &cursor
	}
	advanced := m.advanceLocked()
	return advanced
}

// Snapshot for metrics/debug.
func (m *Manager) Snapshot() (cursor *int64, gaps int, pending int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cursor != nil {
		c := *m.cursor
		cursor = &c
	}
	return cursor, len(m.failed), len(m.completed)
}

// LastAdvance returns the last time the contiguous watermark advanced, or nil
// if it has never advanced.
func (m *Manager) LastAdvance() *time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lastAdvance.IsZero() {
		return nil
	}
	t := m.lastAdvance
	return &t
}

// TakeTombstones drains committed cursor keys needing compaction tombstones.
func (m *Manager) TakeTombstones() []int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := m.pendingTombstones
	m.pendingTombstones = nil
	return out
}

func (m *Manager) advanceLocked() *int64 {
	if m.next == nil {
		return nil
	}
	var advanced *int64
	for {
		if _, ok := m.completed[*m.next]; !ok {
			break
		}
		delete(m.completed, *m.next)
		c := *m.next
		m.cursor = &c
		n := c + 1
		m.next = &n
		cc := c
		advanced = &cc
	}
	if advanced != nil {
		m.lastAdvance = time.Now()
	}
	if advanced != nil && len(m.stateVersions) > 0 {
		// Prune committed versions for compaction tombstones (mirror Python:
		// _pending_tombstones feed cursor_state compaction).
		committed := *m.cursor
		kept := make(map[int64]int64, len(m.stateVersions))
		for c, v := range m.stateVersions {
			if c <= committed {
				m.pendingTombstones = append(m.pendingTombstones, c)
			} else {
				kept[c] = v
			}
		}
		m.stateVersions = kept
	}
	return advanced
}

// resolveExpiredGapsLocked ports _resolve_expired_gaps_locked + hole skipping.
func (m *Manager) resolveExpiredGapsLocked(now time.Time) []int64 {
	// Bound 1: pending hole (cursors that never complete at all).
	if m.maxPendingCompleted > 0 && m.next != nil && len(m.completed) > m.maxPendingCompleted {
		frontier := int64(-1)
		for c := range m.completed {
			if frontier < 0 || c < frontier {
				frontier = c
			}
		}
		if frontier > *m.next {
			m.next = &frontier
		}
	}
	// Bound 2: expired/overflow gaps.
	candidates := map[int64]struct{}{}
	if len(m.failed) > 0 {
		if m.maxGapCount > 0 && len(m.failed) > m.maxGapCount {
			overflow := len(m.failed) - m.maxGapCount
			sorted := sortedKeys(m.failed)
			for i := 0; i < overflow && i < len(sorted); i++ {
				candidates[sorted[i]] = struct{}{}
			}
		}
		if m.maxGapAgeSec > 0 {
			cutoff := now.Add(-time.Duration(m.maxGapAgeSec * float64(time.Second)))
			for c, since := range m.failedSince {
				if !since.After(cutoff) {
					candidates[c] = struct{}{}
				}
			}
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	resolved := make([]int64, 0, len(candidates))
	for c := range candidates {
		resolved = append(resolved, c)
	}
	sort.Slice(resolved, func(i, j int) bool { return resolved[i] < resolved[j] })
	for _, c := range resolved {
		delete(m.failed, c)
		delete(m.failedSince, c)
		if m.cursor == nil || c > *m.cursor {
			m.completed[c] = struct{}{}
		}
	}
	if m.OnGapForced != nil {
		m.OnGapForced(len(resolved), resolved[0], resolved[len(resolved)-1])
	}
	m.advanceLocked()
	return resolved
}

func sortedKeys(set map[int64]struct{}) []int64 {
	out := make([]int64, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
