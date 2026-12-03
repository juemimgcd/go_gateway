package migrations

import _ "embed"

//go:embed 001_usage.sql
var Schema string

//go:embed 002_execution.sql
var Execution string

//go:embed 003_applications.sql
var Applications string

func All() string { return Schema + Execution + Applications }
