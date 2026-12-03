package migrations

import (
	"github.com/pressly/goose/v3"
)

const (
	v131SQLiteUp = `
ALTER TABLE gitops_syncs ADD COLUMN redeploy_policy TEXT NOT NULL DEFAULT 'running';
UPDATE gitops_syncs SET redeploy_policy = 'always' WHERE redeploy_after_sync = 1;
`
	v131SQLiteDown = `
ALTER TABLE gitops_syncs DROP COLUMN redeploy_policy;
`
	v131PostgresUp = `
ALTER TABLE gitops_syncs ADD COLUMN IF NOT EXISTS redeploy_policy text NOT NULL DEFAULT 'running';
UPDATE gitops_syncs SET redeploy_policy = 'always' WHERE redeploy_after_sync = true;
`
	v131PostgresDown = `
ALTER TABLE gitops_syncs DROP COLUMN IF EXISTS redeploy_policy;
`
)

func init() {
	goose.AddMigrationContext(run(v131SQLiteUp, v131PostgresUp), run(v131SQLiteDown, v131PostgresDown))
}
