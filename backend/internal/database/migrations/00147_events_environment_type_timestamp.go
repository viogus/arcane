package migrations

import "github.com/pressly/goose/v3"

const (
	v147Up   = `CREATE INDEX idx_events_environment_type_timestamp ON events (environment_id, type, timestamp DESC, id ASC);`
	v147Down = `DROP INDEX idx_events_environment_type_timestamp;`
)

func init() {
	goose.AddMigrationContext(run(v147Up, v147Up), run(v147Down, v147Down))
}
