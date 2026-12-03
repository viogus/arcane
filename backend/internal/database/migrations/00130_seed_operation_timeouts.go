package migrations

import (
	"github.com/pressly/goose/v3"
)

const (
	// These calls used dockerApiTimeout before they got their own settings, so a customized value carries over.
	v130Up = `
INSERT INTO settings (key, value)
SELECT added.key, api.value
FROM settings api
JOIN (
	SELECT 'containerOperationTimeout' AS key
	UNION ALL SELECT 'imageOperationTimeout'
	UNION ALL SELECT 'volumeOperationTimeout'
	UNION ALL SELECT 'networkOperationTimeout'
	UNION ALL SELECT 'swarmOperationTimeout'
	UNION ALL SELECT 'projectOperationTimeout'
) added ON api.key = 'dockerApiTimeout'
WHERE NOT EXISTS (SELECT 1 FROM settings existing WHERE existing.key = added.key);
`
	v130Down = `
DELETE FROM settings WHERE key IN (
	'containerOperationTimeout',
	'imageOperationTimeout',
	'volumeOperationTimeout',
	'networkOperationTimeout',
	'swarmOperationTimeout',
	'projectOperationTimeout'
);
`
)

func init() {
	goose.AddMigrationContext(run(v130Up, v130Up), run(v130Down, v130Down))
}
