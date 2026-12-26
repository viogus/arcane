package migrations

import "github.com/pressly/goose/v3"

const (
	v146Up   = `CREATE INDEX idx_events_environment_severity ON events (environment_id, severity);`
	v146Down = `DROP INDEX idx_events_environment_severity;`
)

func init() {
	goose.AddMigrationContext(run(v146Up, v146Up), run(v146Down, v146Down))
}
