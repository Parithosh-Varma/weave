// Package web embeds the committed production bundle of the owner
// dashboard (web/dist, built with `npm run build` in this directory).
// It is served by internal/api at `/` so Go-only contributors never
// need Node. Iterate with `cd web && npm run dev`, then rebuild to
// refresh the committed bundle.
package web

import "embed"

//go:embed dist
var Dist embed.FS
