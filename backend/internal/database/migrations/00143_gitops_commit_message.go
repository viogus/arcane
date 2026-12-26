package migrations

import "github.com/pressly/goose/v3"

const (
	v143Up   = `ALTER TABLE gitops_syncs ADD COLUMN commit_message TEXT NOT NULL DEFAULT '';`
	v143Down = `ALTER TABLE gitops_syncs DROP COLUMN commit_message;`
)

func init() {
	goose.AddMigrationContext(run(v143Up, v143Up), run(v143Down, v143Down))
}
