package migrations

import "github.com/pressly/goose/v3"

const (
	v149Up = `
ALTER TABLE users ADD COLUMN scim_external_id TEXT;
ALTER TABLE users ADD COLUMN scim_email_type TEXT;
ALTER TABLE users ADD COLUMN scim_given_name TEXT;
ALTER TABLE users ADD COLUMN scim_family_name TEXT;
CREATE INDEX idx_users_scim_external_id ON users(scim_external_id);
`
	v149Down = `
DROP INDEX idx_users_scim_external_id;
ALTER TABLE users DROP COLUMN scim_family_name;
ALTER TABLE users DROP COLUMN scim_given_name;
ALTER TABLE users DROP COLUMN scim_email_type;
ALTER TABLE users DROP COLUMN scim_external_id;
`
)

func init() {
	goose.AddMigrationContext(run(v149Up, v149Up), run(v149Down, v149Down))
}
