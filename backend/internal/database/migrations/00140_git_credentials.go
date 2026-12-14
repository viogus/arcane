package migrations

import "github.com/pressly/goose/v3"

const (
	v140SQLiteUp = `
CREATE TABLE git_credentials (
    id TEXT NOT NULL PRIMARY KEY,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME,` + v140CredentialFields
	v140PostgresUp = `
CREATE TABLE git_credentials (
    id TEXT NOT NULL PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ,` + v140CredentialFields
	v140CredentialFields = `
    name TEXT NOT NULL UNIQUE,
    host TEXT NOT NULL,
    auth_type TEXT NOT NULL,
    secret TEXT NOT NULL,
    managed BOOLEAN NOT NULL DEFAULT FALSE
);
ALTER TABLE git_repositories ADD COLUMN credential_id TEXT REFERENCES git_credentials(id) ON DELETE RESTRICT;
CREATE INDEX idx_git_repositories_credential_id ON git_repositories(credential_id);`
	v140Down = `
DROP INDEX idx_git_repositories_credential_id;
ALTER TABLE git_repositories DROP COLUMN credential_id;
DROP TABLE git_credentials;`
)

func init() {
	goose.AddMigrationContext(run(v140SQLiteUp, v140PostgresUp), run(v140Down, v140Down))
}
