package migrations

import "github.com/pressly/goose/v3"

const (
	v139SQLiteUp = `
CREATE TABLE project_revisions (
    id TEXT NOT NULL PRIMARY KEY,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME,` + v139RevisionFields
	v139PostgresUp = `
CREATE TABLE project_revisions (
    id TEXT NOT NULL PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ,` + v139RevisionFields
	v139RevisionFields = `
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    content TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    created_by TEXT NOT NULL,
    source TEXT NOT NULL
);
CREATE INDEX idx_project_revisions_project_created ON project_revisions(project_id, created_at, id);`
	v139Down = `DROP TABLE project_revisions;`
)

func init() {
	goose.AddMigrationContext(run(v139SQLiteUp, v139PostgresUp), run(v139Down, v139Down))
}
