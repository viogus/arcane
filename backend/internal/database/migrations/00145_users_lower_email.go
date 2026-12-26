package migrations

import "github.com/pressly/goose/v3"

const (
	v145Up   = `CREATE INDEX idx_users_lower_email ON users (LOWER(email));`
	v145Down = `DROP INDEX idx_users_lower_email;`
)

func init() {
	goose.AddMigrationContext(run(v145Up, v145Up), run(v145Down, v145Down))
}
