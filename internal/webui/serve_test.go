package webui

import (
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
)

const testIndex = `<!doctype html><html><head><title>Console</title><link rel="stylesheet" href="/assets/index-abc123.css"><link rel="icon" href="/favicon.svg"></head><body><div id="root"></div><script type="module" src="/assets/index-abc123.js"></script></body></html>`

func testFiles() fstest.MapFS {
	return fstest.MapFS{
		"index.html":              &fstest.MapFile{Data: []byte(testIndex)},
		"assets/index-abc123.js":  &fstest.MapFile{Data: []byte("console.log('ok')")},
		"assets/index-abc123.css": &fstest.MapFile{Data: []byte("body{color:#fff}")},
		"favicon.svg":             &fstest.MapFile{Data: []byte("<svg xmlns='http://www.w3.org/2000/svg'></svg>")},
		"nested/readme.txt":       &fstest.MapFile{Data: []byte("nested")},
	}
}

func request(h http.Handler, method, target string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(method, target, nil)
	h.ServeHTTP(rec, req)
	return rec
}

func TestEmbeddedFilesAreAvailable(t *testing.T) {
	files, err := Files()
	if err != nil {
		t.Fatalf("Files: %v", err)
	}
	info, err := fs.Stat(files, "index.html")
	if err != nil {
		t.Fatalf("embedded index.html: %v", err)
	}
	if info.IsDir() {
		t.Fatal("embedded index.html is a directory")
	}
	data, err := fs.ReadFile(files, "index.html")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "RPCStream") {
		t.Fatalf("unexpected embedded index.html: %s", data)
	}
}

func TestStaticAssetsAndContentTypes(t *testing.T) {
	h := NewHandler(testFiles())

	cases := []struct {
		path        string
		contentType string
		cache       string
		body        string
	}{
		{"/assets/index-abc123.js", "javascript", "public, max-age=31536000, immutable", "console.log('ok')"},
		{"/assets/index-abc123.css", "text/css", "public, max-age=31536000, immutable", "body{color:#fff}"},
		{"/favicon.svg", "image/svg+xml", "public, max-age=3600", "<svg"},
		{"/nested/readme.txt", "text/plain", "public, max-age=3600", "nested"},
	}
	for _, tc := range cases {
		rec := request(h, http.MethodGet, tc.path)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d", tc.path, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, tc.contentType) {
			t.Fatalf("%s content-type = %q, want %q", tc.path, ct, tc.contentType)
		}
		if cc := rec.Header().Get("Cache-Control"); cc != tc.cache {
			t.Fatalf("%s cache-control = %q, want %q", tc.path, cc, tc.cache)
		}
		if !strings.Contains(rec.Body.String(), tc.body) {
			t.Fatalf("%s body = %q", tc.path, rec.Body.String())
		}
	}
}

func TestSPAFallbackForNavigationPaths(t *testing.T) {
	h := NewHandler(testFiles())
	for _, path := range []string{"/", "/dashboard", "/pipeline/ethereum/mainnet", "/dashboard/", "/index.html"} {
		rec := request(h, http.MethodGet, path)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d", path, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/html") {
			t.Fatalf("%s content-type = %q", path, ct)
		}
		if cc := rec.Header().Get("Cache-Control"); cc != "no-cache" {
			t.Fatalf("%s cache-control = %q", path, cc)
		}
		if !strings.Contains(rec.Body.String(), `<div id="root"></div>`) {
			t.Fatalf("%s did not return index.html: %q", path, rec.Body.String())
		}
	}

	head := request(h, http.MethodHead, "/")
	if head.Code != http.StatusOK {
		t.Fatalf("HEAD / status = %d", head.Code)
	}
	if head.Body.Len() != 0 {
		t.Fatalf("HEAD / returned body %q", head.Body.String())
	}
}

func TestMissingAssetsReturn404NotIndex(t *testing.T) {
	h := NewHandler(testFiles())
	for _, path := range []string{
		"/assets/missing.js",
		"/assets/missing.css",
		"/missing.css",
		"/missing.js",
		"/missing.svg",
		"/missing.png",
		"/assets/",
		"/assets",
		"/unknown.file",
	} {
		rec := request(h, http.MethodGet, path)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s status = %d, want 404", path, rec.Code)
		}
		if strings.Contains(rec.Body.String(), `<div id="root"></div>`) || strings.Contains(rec.Body.String(), "/assets/index-abc123.js") {
			t.Fatalf("%s leaked index.html: %q", path, rec.Body.String())
		}
	}
}

func TestUnsupportedMethodsDoNotServeSPA(t *testing.T) {
	h := NewHandler(testFiles())
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/"},
		{http.MethodPut, "/dashboard"},
		{http.MethodDelete, "/assets/index-abc123.js"},
		{http.MethodPatch, "/"},
	} {
		rec := request(h, tc.method, tc.path)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s %s status = %d, want 405", tc.method, tc.path, rec.Code)
		}
		if allow := rec.Header().Get("Allow"); !strings.Contains(allow, http.MethodGet) || !strings.Contains(allow, http.MethodHead) {
			t.Fatalf("%s %s Allow = %q", tc.method, tc.path, allow)
		}
		if strings.Contains(rec.Body.String(), "<div id=\"root\">") {
			t.Fatalf("%s %s returned index.html", tc.method, tc.path)
		}
	}
}

func TestPathTraversalAndDirectoryListingPrevented(t *testing.T) {
	h := NewHandler(testFiles())
	paths := []string{
		"/../index.html",
		"/assets/../index.html",
		"/assets/../../secret.txt",
	}
	for _, p := range paths {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.URL.Path = p
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s status = %d, want 404", p, rec.Code)
		}
		if strings.Contains(rec.Body.String(), `<div id="root"></div>`) {
			t.Fatalf("%s returned index.html", p)
		}
	}

	// A directory request must never list files or fall back to the SPA.
	rec := request(h, http.MethodGet, "/assets/")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("/assets/ status = %d", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "index-abc123") {
		t.Fatalf("/assets/ leaked directory listing: %q", rec.Body.String())
	}
}
