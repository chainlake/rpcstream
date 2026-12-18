package webui

import (
	"bytes"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"strings"
)

var contentTypes = map[string]string{
	".html":  "text/html; charset=utf-8",
	".js":    "text/javascript; charset=utf-8",
	".mjs":   "text/javascript; charset=utf-8",
	".css":   "text/css; charset=utf-8",
	".svg":   "image/svg+xml",
	".json":  "application/json",
	".png":   "image/png",
	".jpg":   "image/jpeg",
	".jpeg":  "image/jpeg",
	".gif":   "image/gif",
	".ico":   "image/x-icon",
	".woff":  "font/woff",
	".woff2": "font/woff2",
	".map":   "application/json",
	".txt":   "text/plain; charset=utf-8",
}

// Handler returns an HTTP handler backed by the embedded production frontend.
func Handler() http.Handler {
	files, err := Files()
	if err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "Web Console assets are not available", http.StatusServiceUnavailable)
		})
	}
	return NewHandler(files)
}

// NewHandler serves static files from files and provides SPA fallback for
// extensionless client-side navigation paths. Missing assets (including
// /assets/* and any path with a file extension) return 404 and never fall back
// to index.html.
func NewHandler(files fs.FS) http.Handler {
	if files == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "Web Console assets are not available", http.StatusServiceUnavailable)
		})
	}
	return &staticHandler{files: files}
}

type staticHandler struct {
	files fs.FS
}

func (h *staticHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	raw := r.URL.Path
	if raw == "" {
		raw = "/"
	}
	if strings.ContainsRune(raw, '\\') || strings.ContainsRune(raw, 0) || hasDotDotSegment(raw) {
		http.NotFound(w, r)
		return
	}
	clean := path.Clean("/" + raw)
	name := strings.TrimPrefix(clean, "/")
	if name == "" || !isAssetPath(name) {
		h.serveFile(w, r, "index.html")
		return
	}
	h.serveFile(w, r, name)
}

func hasDotDotSegment(p string) bool {
	for _, seg := range strings.Split(p, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

func isAssetPath(name string) bool {
	if name == "assets" || strings.HasPrefix(name, "assets/") {
		return true
	}
	return path.Ext(name) != ""
}

func (h *staticHandler) serveFile(w http.ResponseWriter, r *http.Request, name string) {
	if !fs.ValidPath(name) {
		http.NotFound(w, r)
		return
	}
	info, err := fs.Stat(h.files, name)
	if err != nil || info.IsDir() {
		http.NotFound(w, r)
		return
	}
	data, err := fs.ReadFile(h.files, name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	switch {
	case strings.HasPrefix(name, "assets/"):
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	case name == "index.html":
		w.Header().Set("Cache-Control", "no-cache")
	default:
		w.Header().Set("Cache-Control", "public, max-age=3600")
	}
	w.Header().Set("Content-Type", contentTypeFor(name))
	http.ServeContent(w, r, name, info.ModTime(), bytes.NewReader(data))
}

func contentTypeFor(name string) string {
	ext := strings.ToLower(path.Ext(name))
	if ct, ok := contentTypes[ext]; ok {
		return ct
	}
	if ct := mime.TypeByExtension(ext); ct != "" {
		return ct
	}
	return "application/octet-stream"
}
