package migrations

import "github.com/pressly/goose/v3"

const (
	v138Up   = `ALTER TABLE image_patches ADD COLUMN patched_image_id TEXT NOT NULL DEFAULT '';`
	v138Down = `ALTER TABLE image_patches DROP COLUMN patched_image_id;`
)

func init() {
	goose.AddMigrationContext(run(v138Up, v138Up), run(v138Down, v138Down))
}
