package migrations

import "github.com/pressly/goose/v3"

const (
	v135Up   = `ALTER TABLE environments ADD COLUMN paired_swarm_manager_id TEXT;`
	v135Down = `ALTER TABLE environments DROP COLUMN paired_swarm_manager_id;`
)

func init() {
	goose.AddMigrationContext(run(v135Up, v135Up), run(v135Down, v135Down))
}
