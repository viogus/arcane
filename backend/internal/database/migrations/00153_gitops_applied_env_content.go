package migrations

import "github.com/pressly/goose/v3"

const (
	v153Up = `
ALTER TABLE gitops_syncs ADD COLUMN applied_env_content TEXT;
UPDATE gitops_syncs SET applied_env_content = env_content WHERE mode = 'deploy' AND last_sync_status = 'success';
`
	v153Down = `
ALTER TABLE gitops_syncs DROP COLUMN applied_env_content;
`
)

func init() {
	goose.AddMigrationContext(run(v153Up, v153Up), run(v153Down, v153Down))
}
