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

	"github.com/chainlake/rpcstream/internal/dashboard"
	"github.com/chainlake/rpcstream/internal/webui"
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

	statusMu sync.RWMutex
	statusFn StatusFunc

	publicMu sync.RWMutex
	publicFn PublicFunc

	web http.Handler

	srv *http.Server
}

// WatermarkFunc returns the current commit watermark, or nil if unknown.
type WatermarkFunc func() *int64

// StatusFunc returns a read-only status snapshot for GET /api/v1/status.
type StatusFunc func() *dashboard.Status

// PublicFunc returns a read-only public overview for
// GET /api/public/v1/overview.
type PublicFunc func() *dashboard.PublicOverview

// New creates a health server; port 0 disables it (mirrors HEALTH_PORT=0).
// wm supplies the current commit watermark for the payload; nil disables
// watermark reporting (plain {"status":"ok"}).
func New(port int, wm WatermarkFunc) *Server {
	return NewWithStatus(port, wm, nil)
}

// NewWithStatus creates the health + read-only status server on one listener.
// The status provider is optional; when absent /api/v1/status returns a
// consistent JSON 503 error.
func NewWithStatus(port int, wm WatermarkFunc, status StatusFunc) *Server {
	return NewWithProviders(port, wm, status, nil)
}

// NewWithProviders creates the health + internal status + public overview
// server on one listener. Both providers are optional and read-only.
func NewWithProviders(port int, wm WatermarkFunc, status StatusFunc, public PublicFunc) *Server {
	if port <= 0 {
		return nil
	}
	mux := http.NewServeMux()
	now := time.Now()
	s := &Server{
		addr: addrOf(port), startTs: now, lastAdvanceTs: now, staleSec: 300,
		statusFn: status, publicFn: public, web: webui.Handler(),
	}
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
	mux.HandleFunc("/api/v1/status", s.handleStatus)
	mux.HandleFunc("/api/public/v1/overview", s.handlePublicOverview)
	mux.HandleFunc("/", s.handleFallback)
	s.srv = &http.Server{Addr: s.addr, Handler: mux}
	return s
}

func (s *Server) SetReady(v bool) { s.ready.Store(v) }

// SetStatusFunc attaches or replaces the read-only status provider.
func (s *Server) SetStatusFunc(fn StatusFunc) {
	if s == nil {
		return
	}
	s.statusMu.Lock()
	s.statusFn = fn
	s.statusMu.Unlock()
}

// SetPublicFunc attaches or replaces the read-only public overview provider.
func (s *Server) SetPublicFunc(fn PublicFunc) {
	if s == nil {
		return
	}
	s.publicMu.Lock()
	s.publicFn = fn
	s.publicMu.Unlock()
}

func (s *Server) publicSnapshot() *dashboard.PublicOverview {
	s.publicMu.RLock()
	fn := s.publicFn
	s.publicMu.RUnlock()
	if fn == nil {
		return nil
	}
	return fn()
}

func (s *Server) handlePublicOverview(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "only GET is supported")
		return
	}
	overview := s.publicSnapshot()
	if overview == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "status_unavailable", "public overview provider is not configured")
		return
	}
	w.Header().Set("Cache-Control", "public, max-age=3, stale-while-revalidate=5")
	writeJSON(w, overview)
}

func (s *Server) statusSnapshot() *dashboard.Status {
	s.statusMu.RLock()
	fn := s.statusFn
	s.statusMu.RUnlock()
	if fn == nil {
		return nil
	}
	return fn()
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "only GET is supported")
		return
	}
	st := s.statusSnapshot()
	if st == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "status_unavailable", "status provider is not configured")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, st)
}

func (s *Server) handleFallback(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Path
	if p == "/api" || strings.HasPrefix(p, "/api/") ||
		strings.HasPrefix(p, "/health") || strings.HasPrefix(p, "/readyz") {
		s.handleNotFound(w, r)
		return
	}
	if s.web == nil {
		s.handleNotFound(w, r)
		return
	}
	s.web.ServeHTTP(w, r)
}

func (s *Server) handleNotFound(w http.ResponseWriter, _ *http.Request) {
	writeAPIError(w, http.StatusNotFound, "not_found", "unknown route")
}

// APIError is the consistent JSON error envelope used by API routes.
type APIError struct {
	Error     string    `json:"error"`
	Message   string    `json:"message"`
	Timestamp time.Time `json:"timestamp"`
}

func writeAPIError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(APIError{
		Error:     code,
		Message:   message,
		Timestamp: time.Now().UTC(),
	})
}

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
