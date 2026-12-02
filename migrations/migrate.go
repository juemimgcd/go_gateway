package migrations

import _ "embed"

//go:embed 001_usage.sql
var Schema string
