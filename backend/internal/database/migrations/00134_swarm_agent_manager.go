package migrations

import "github.com/pressly/goose/v3"

const (
	v134Up   = `ALTER TABLE environments ADD COLUMN swarm_manager_node_id TEXT;`
	v134Down = `ALTER TABLE environments DROP COLUMN swarm_manager_node_id;`
)

func init() {
	goose.AddMigrationContext(run(v134Up, v134Up), run(v134Down, v134Down))
}
