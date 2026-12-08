// Package tracker polls eth_blockNumber (mirror adapters/evm adapter tracker).
package tracker

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/chainlake/rpcstream/internal/rpc"
)

// Poller keeps the latest observed chainhead.
type Poller struct {
	sched    *rpc.Scheduler
	interval time.Duration
	latest   atomic.Int64 // -1 = unknown
	running  atomic.Bool
}

func New(s *rpc.Scheduler, interval time.Duration) *Poller {
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	p := &Poller{sched: s, interval: interval}
	p.latest.Store(-1)
	return p
}

// GetLatest mirrors tracker.get_latest().
func (p *Poller) GetLatest() *int64 {
	v := p.latest.Load()
	if v < 0 {
		return nil
	}
	return &v
}

// Run polls until ctx cancels.
func (p *Poller) Run(ctx context.Context) {
	p.running.Store(true)
	defer p.running.Store(false)
	t := time.NewTicker(p.interval)
	defer t.Stop()
	p.poll(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			p.poll(ctx)
		}
	}
}

func (p *Poller) poll(ctx context.Context) {
	res, errRes := p.sched.Submit(ctx, rpc.BlockNumber())
	if errRes != nil {
		return
	}
	n := parseHead(res.Value)
	if n != nil {
		p.latest.Store(*n)
	}
}

func parseHead(v any) *int64 {
	switch t := v.(type) {
	case string:
		var n int64
		s := t
		if len(s) >= 2 && (s[:2] == "0x" || s[:2] == "0X") {
			s = s[2:]
		}
		var err error
		var u uint64
		for _, c := range s {
			var d uint64
			switch {
			case c >= '0' && c <= '9':
				d = uint64(c - '0')
			case c >= 'a' && c <= 'f':
				d = uint64(c-'a') + 10
			case c >= 'A' && c <= 'F':
				d = uint64(c-'A') + 10
			default:
				return nil
			}
			u = u*16 + d
			_ = err
		}
		n = int64(u)
		return &n
	case float64:
		n := int64(t)
		return &n
	}
	return nil
}
