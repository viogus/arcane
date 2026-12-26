package migrations

import "github.com/pressly/goose/v3"

const (
	v150Up   = `ALTER TABLE groups ADD COLUMN scim_external_id TEXT;`
	v150Down = `ALTER TABLE groups DROP COLUMN scim_external_id;`
)

func init() {
	goose.AddMigrationContext(run(v150Up, v150Up), run(v150Down, v150Down))
}
