// Package planner provides deterministic cursor sources.
// Mirrors rpcstream/planner/cursor_source.py.
package planner

import (
	"context"
	"fmt"
	"time"
)

// Tracker is the minimal chainhead interface (mirrors tracker.get_latest()).
type Tracker interface {
	GetLatest() *int64
}

// CursorSource returns the next cursor or io.EOF-equivalent (ok=false) when done.
type CursorSource interface {
	NextCursor(ctx context.Context) (cursor int64, ok bool, err error)
}

// BackfillCursorSource replays start..end inclusive, deterministically.
type BackfillCursorSource struct {
	cur int64
	end int64
}

func NewBackfill(start, end int64) (*BackfillCursorSource, error) {
	if start > end {
		return nil, fmt.Errorf("pipeline.from must be <= pipeline.to in backfill mode")
	}
	return &BackfillCursorSource{cur: start, end: end}, nil
}

func (s *BackfillCursorSource) NextCursor(_ context.Context) (int64, bool, error) {
	if s.cur > s.end {
		return 0, false, nil
	}
	c := s.cur
	s.cur++
	return c, true, nil
}

// RealtimeCursorSource follows the tracker head, emitting a contiguous sequence.
type RealtimeCursorSource struct {
	tracker     Tracker
	next        *int64 // next cursor to emit; nil until head observed
	resumeAfter *int64 // when resuming from checkpoint: start at resume+1
	chainhead   bool
	poll        time.Duration
}

func NewRealtime(t Tracker, start any, resume *int64) *RealtimeCursorSource {
	s := &RealtimeCursorSource{tracker: t, poll: 50 * time.Millisecond}
	switch v := start.(type) {
	case string:
		if v == "chainhead" || v == "latest" {
			s.chainhead = true
		} else if v == "checkpoint" {
			if resume != nil {
				n := *resume + 1
				s.resumeAfter = &n
			} else {
				s.chainhead = true
			}
		}
	case int64:
		n := v
		s.resumeAfter = &n
		s.next = &n
	case int:
		n := int64(v)
		s.resumeAfter = &n
		s.next = &n
	}
	if resume != nil && s.next == nil && s.resumeAfter == nil && !s.chainhead {
		n := *resume + 1
		s.resumeAfter = &n
		s.next = &n
	}
	return s
}

// BuildCursorSource mirrors planner/cursor_source.py build_cursor_source.
func BuildCursorSource(mode string, start any, end *int64, tracker Tracker, resume *int64) (CursorSource, error) {
	if mode == "backfill" {
		var s int64
		switch v := start.(type) {
		case int:
			s = int64(v)
		case int64:
			s = v
		case float64:
			s = int64(v)
		default:
			return nil, fmt.Errorf("backfill start must be int, got %T", start)
		}
		if resume != nil && *resume+1 > s {
			s = *resume + 1
		}
		if end == nil {
			return nil, fmt.Errorf("backfill end required")
		}
		return NewBackfill(s, *end)
	}
	// realtime
	switch v := start.(type) {
	case string:
		if v == "checkpoint" && resume != nil {
			n := *resume + 1
			return NewRealtime(tracker, n, nil), nil
		} else if v == "checkpoint" {
			return NewRealtime(tracker, "chainhead", nil), nil
		}
		return NewRealtime(tracker, v, nil), nil
	case int, int64:
		// explicit start ignores saved watermark (like Python)
		return NewRealtime(tracker, v, nil), nil
	default:
		if resume != nil {
			n := *resume + 1
			return NewRealtime(tracker, n, nil), nil
		}
		return NewRealtime(tracker, "chainhead", nil), nil
	}
}

func (s *RealtimeCursorSource) NextCursor(ctx context.Context) (int64, bool, error) {
	for {
		select {
		case <-ctx.Done():
			return 0, false, ctx.Err()
		default:
		}
		head := s.tracker.GetLatest()
		if head == nil {
			if err := sleepCtx(ctx, 100*time.Millisecond); err != nil {
				return 0, false, err
			}
			continue
		}
		if s.next == nil {
			if s.chainhead {
				n := *head
				s.next = &n
				out := n
				nn := n + 1
				s.next = &nn
				return out, true, nil
			}
			if s.resumeAfter != nil {
				if *s.resumeAfter > *head {
					if err := sleepCtx(ctx, 50*time.Millisecond); err != nil {
						return 0, false, err
					}
					continue
				}
				out := *s.resumeAfter
				nn := out + 1
				s.next = &nn
				s.resumeAfter = nil
				return out, true, nil
			}
			// Should not happen; wait for head to advance.
			if err := sleepCtx(ctx, 50*time.Millisecond); err != nil {
				return 0, false, err
			}
			continue
		}
		if *head >= *s.next {
			out := *s.next
			nn := out + 1
			s.next = &nn
			return out, true, nil
		}
		if err := sleepCtx(ctx, 50*time.Millisecond); err != nil {
			return 0, false, err
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
