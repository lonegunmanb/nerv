package webui

import (
	"embed"
	"io/fs"
)

//go:embed all:dist
var distFS embed.FS

// DistFS returns the built WebUI or the checked-in placeholder, rooted at dist.
func DistFS() (fs.FS, error) {
	return fs.Sub(distFS, "dist")
}
