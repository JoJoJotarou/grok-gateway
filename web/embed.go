package web

import "embed"

// FS contains the zero-build embedded single-page frontend assets.
//
//go:embed *.html
var FS embed.FS
