package health

import (
	"encoding/json"
	"net/http"
	"sync/atomic"
)

// Server exposes /healthz and /readyz (mirrors rpcstream/utils/health.py serve_health).
type Server struct {
	addr  string
	ready atomic.Bool
	srv   *http.Server
}

// New creates a health server; port 0 disables it (mirrors HEALTH_PORT=0).
func New(port int) *Server {
	if port <= 0 {
		return nil
	}
	mux := http.NewServeMux()
	s := &Server{addr: addrOf(port)}
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"status": "ok"})
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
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

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func addrOf(port int) string {
	if port == 0 {
		return ""
	}
	return netJoin(port)
}
