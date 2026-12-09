package health

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Server exposes /healthz and /readyz (mirrors rpcstream/utils/health.py serve_health).
// Payload mirrors Python: {"status","uptime_sec","watermark_cursor",...} with
// HTTP 503 when the watermark has stalled past the stale threshold.
type Server struct {
	addr  string
	ready atomic.Bool

	mu            sync.Mutex
	startTs       time.Time
	lastWatermark *int64
	lastAdvanceTs time.Time
	staleSec      int64

	srv *http.Server
}

// WatermarkFunc returns the current commit watermark, or nil if unknown.
type WatermarkFunc func() *int64

// New creates a health server; port 0 disables it (mirrors HEALTH_PORT=0).
// wm supplies the current commit watermark for the payload; nil disables
// watermark reporting (plain {"status":"ok"}).
func New(port int, wm WatermarkFunc) *Server {
	if port <= 0 {
		return nil
	}
	mux := http.NewServeMux()
	now := time.Now()
	s := &Server{addr: addrOf(port), startTs: now, lastAdvanceTs: now, staleSec: 300}
	if v := os.Getenv("HEALTH_STALE_SEC"); v != "" {
		if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil && n > 0 {
			s.staleSec = n
		}
	}
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		body, code := s.snapshot(wm)
		if code != http.StatusOK {
			w.WriteHeader(code)
		}
		writeJSON(w, body)
	})
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		body, code := s.snapshot(wm)
		if code != http.StatusOK {
			w.WriteHeader(code)
		}
		writeJSON(w, body)
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if s.ready.Load() {
			writeJSON(w, map[string]any{"status": "ready"})
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		writeJSON(w, map[string]any{"status": "starting"})
	})
	s.srv = &http.Server{Addr: s.addr, Handler: mux}
	return s
}

func (s *Server) SetReady(v bool) { s.ready.Store(v) }

// snapshot builds the Python-compatible payload, tracking watermark
// progress so a stalled pipeline is visible (and returns HTTP 503).
func (s *Server) snapshot(wm WatermarkFunc) (map[string]any, int) {
	now := time.Now()
	var cursor *int64
	if wm != nil {
		cursor = wm()
	}
	s.mu.Lock()
	if cursor != nil && (s.lastWatermark == nil || *cursor != *s.lastWatermark) {
		// Any change (including reorg rollback) counts as progress.
		s.lastWatermark = cursor
		s.lastAdvanceTs = now
	}
	stalledSec := int(now.Sub(s.lastAdvanceTs).Seconds())
	stalled := s.lastWatermark != nil && int64(stalledSec) > s.staleSec
	s.mu.Unlock()

	out := map[string]any{
		"status":              "ok",
		"uptime_sec":          round1(now.Sub(s.startTs).Seconds()),
		"stalled":             stalled,
		"stalled_sec":         stalledSec,
		"stale_threshold_sec": s.staleSec,
	}
	if cursor != nil {
		out["watermark_cursor"] = *cursor
	} else {
		out["watermark_cursor"] = nil
	}
	if stalled {
		out["status"] = "stalled"
		return out, http.StatusServiceUnavailable
	}
	return out, http.StatusOK
}

// Start runs until ctx-cancel; call in a goroutine.
func (s *Server) Start() error {
	if s == nil || s.srv == nil {
		return nil
	}
	if err := s.srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

// Shutdown gracefully stops the server (mirror aiohttp cleanup on cancel).
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil || s.srv == nil {
		return nil
	}
	return s.srv.Shutdown(ctx)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func round1(v float64) float64 { return float64(int(v*10)) / 10 }

func addrOf(port int) string {
	if port == 0 {
		return ""
	}
	return netJoin(port)
}
