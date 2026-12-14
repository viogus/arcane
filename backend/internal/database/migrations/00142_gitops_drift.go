package migrations

import "github.com/pressly/goose/v3"

const (
	v142Up = `
ALTER TABLE gitops_syncs ADD COLUMN managed_hashes TEXT;
ALTER TABLE gitops_syncs ADD COLUMN deployed_services TEXT;
ALTER TABLE gitops_syncs ADD COLUMN drift TEXT;`
	v142Down = `
ALTER TABLE gitops_syncs DROP COLUMN drift;
ALTER TABLE gitops_syncs DROP COLUMN deployed_services;
ALTER TABLE gitops_syncs DROP COLUMN managed_hashes;`
)

func init() {
	goose.AddMigrationContext(run(v142Up, v142Up), run(v142Down, v142Down))
}
