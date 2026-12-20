// Package migrations embeds the SQL migration files so the binary can apply
// them without needing the source tree at runtime.
package migrations

import "embed"

// FS contains every *.sql migration in this directory.
//
//go:embed *.sql
var FS embed.FS
