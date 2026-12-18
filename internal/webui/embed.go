// Package webui embeds and serves the production React Web Console build.
//
// The tracked dist/index.html is a minimal placeholder so normal Go builds and
// tests work without a frontend build. The production Docker build replaces
// the contents of dist/ with the fresh output of `npm ci && npm run build`.
package webui

import (
	"embed"
	"io/fs"
)

//go:embed all:dist
var embedded embed.FS

// Files returns the embedded Web Console filesystem rooted at the build output
// directory (the equivalent of web/dist).
func Files() (fs.FS, error) {
	return fs.Sub(embedded, "dist")
}
