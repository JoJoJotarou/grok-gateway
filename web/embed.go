package web

import "embed"

// FS contains the zero-build embedded single-page frontend assets and tree-shaken Lucide icons.
//
//go:embed *.html *.js
var FS embed.FS
