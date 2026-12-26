package migrations

import "github.com/pressly/goose/v3"

const (
	v151Permissions = `["plugins:list","plugins:read","plugins:execute"]`
	// Migration 137 was the last change to the permission catalog.
	v151SQLitePrior = `SELECT value FROM json_each('` + v137PriorPermissions + `')
    UNION ALL SELECT value FROM json_each('` + v137ProviderPermissions + `')`
	v151PostgresPrior = `('` + v137PriorPermissions + `'::jsonb || '` + v137ProviderPermissions + `'::jsonb)`

	v151SQLiteUUID = `lower(hex(randomblob(4)) || '-' || hex(randomblob(2)) || '-4' || substr(hex(randomblob(2)), 2) || '-' ||
        substr('89ab', 1 + (abs(random()) % 4), 1) || substr(hex(randomblob(2)), 2) || '-' || hex(randomblob(6)))`
	// Grant only Plugin User to split-role admins. Changing a shared partial role would affect other users.
	// Role names are unique, so a custom role already using the name moves aside with its grants and members.
	// It keeps the new name on rollback, because a name alone cannot show which roles this migration changed.
	v151GlobalRoles = `
UPDATE roles SET name = 'Plugin User (' || id || ')' WHERE name = 'Plugin User' AND id <> 'role_plugin_user';

INSERT INTO roles (id, name, description, permissions, built_in)
VALUES ('role_plugin_user', 'Plugin User', 'List, open and run environment plugins', '` + v151Permissions + `', TRUE)
ON CONFLICT (id) DO NOTHING;

WITH global_roles AS (
    SELECT user_id, role_id FROM user_role_assignments WHERE environment_id IS NULL
    UNION
    SELECT gm.user_id, gra.role_id FROM group_members gm
    JOIN group_role_assignments gra ON gra.group_id = gm.group_id
    WHERE gra.environment_id IS NULL
)`
	v151RemovePluginRole = `
DELETE FROM user_role_assignments WHERE role_id = 'role_plugin_user';
DELETE FROM roles WHERE id = 'role_plugin_user' AND built_in;
`

	v151SQLiteUp = `
UPDATE roles
SET permissions = (
    SELECT json_group_array(value) FROM (
        SELECT value FROM json_each(roles.permissions)
        UNION SELECT value FROM json_each('` + v151Permissions + `')
    )
)
WHERE NOT EXISTS (
    ` + v151SQLitePrior + `
    EXCEPT SELECT value FROM json_each(roles.permissions)
);
` + v151GlobalRoles + `, grants AS (
    SELECT g.user_id, json_group_array(p.value) AS permissions
    FROM global_roles g
    JOIN roles r ON r.id = g.role_id
    CROSS JOIN json_each(r.permissions) p
    GROUP BY g.user_id
)
INSERT INTO user_role_assignments (id, user_id, role_id)
SELECT ` + v151SQLiteUUID + `, user_id, 'role_plugin_user'
FROM grants
WHERE NOT EXISTS (
    ` + v151SQLitePrior + `
    EXCEPT SELECT value FROM json_each(grants.permissions)
) AND EXISTS (
    SELECT value FROM json_each('` + v151Permissions + `')
    EXCEPT SELECT value FROM json_each(grants.permissions)
);

INSERT INTO api_key_permissions (id, api_key_id, permission, environment_id, created_at)
SELECT
    ` + v151SQLiteUUID + `,
    admins.api_key_id, granted.value, admins.environment_id, CURRENT_TIMESTAMP
FROM (
    SELECT api_key_id, MIN(environment_id) AS environment_id
    FROM api_key_permissions
    WHERE COALESCE(environment_id, '') = '' AND permission IN (` + v151SQLitePrior + `)
    GROUP BY api_key_id
    HAVING COUNT(DISTINCT permission) = (SELECT COUNT(*) FROM (` + v151SQLitePrior + `))
) AS admins
CROSS JOIN json_each('` + v151Permissions + `') AS granted
WHERE NOT EXISTS (
    SELECT 1 FROM api_key_permissions AS existing
    WHERE existing.api_key_id = admins.api_key_id AND existing.permission = granted.value
        AND COALESCE(existing.environment_id, '') = ''
);
`
	v151PostgresUp = `
UPDATE roles
SET permissions = permissions || (
    SELECT COALESCE(jsonb_agg(granted), '[]'::jsonb)
    FROM jsonb_array_elements_text('` + v151Permissions + `'::jsonb) AS granted
    WHERE NOT roles.permissions @> jsonb_build_array(granted)
)
WHERE permissions @> ` + v151PostgresPrior + `;
` + v151GlobalRoles + `
INSERT INTO user_role_assignments (id, user_id, role_id)
SELECT gen_random_uuid()::text, g.user_id, 'role_plugin_user'
FROM global_roles g
JOIN roles r ON r.id = g.role_id
CROSS JOIN LATERAL jsonb_array_elements_text(r.permissions) AS p
GROUP BY g.user_id
HAVING jsonb_agg(p) @> ` + v151PostgresPrior + `
   AND NOT jsonb_agg(p) @> '` + v151Permissions + `'::jsonb;

INSERT INTO api_key_permissions (id, api_key_id, permission, environment_id, created_at)
SELECT gen_random_uuid()::text, admins.api_key_id, granted, admins.environment_id, CURRENT_TIMESTAMP
FROM (
    SELECT api_key_id, MIN(environment_id) AS environment_id
    FROM api_key_permissions
    WHERE COALESCE(environment_id, '') = ''
    GROUP BY api_key_id
    HAVING jsonb_agg(permission) @> ` + v151PostgresPrior + `
) AS admins
CROSS JOIN jsonb_array_elements_text('` + v151Permissions + `'::jsonb) AS granted
WHERE NOT EXISTS (
    SELECT 1 FROM api_key_permissions AS existing
    WHERE existing.api_key_id = admins.api_key_id AND existing.permission = granted
        AND COALESCE(existing.environment_id, '') = ''
);
`
	v151SQLiteDown = v151RemovePluginRole + `
UPDATE roles
SET permissions = (
    SELECT json_group_array(value) FROM json_each(roles.permissions) WHERE value NOT LIKE 'plugins:%'
)
WHERE EXISTS (SELECT 1 FROM json_each(roles.permissions) WHERE value LIKE 'plugins:%');
DELETE FROM api_key_permissions WHERE permission LIKE 'plugins:%';
`
	v151PostgresDown = v151RemovePluginRole + `
UPDATE roles
SET permissions = permissions - ARRAY['plugins:list', 'plugins:read', 'plugins:execute']
WHERE permissions ?| ARRAY['plugins:list', 'plugins:read', 'plugins:execute'];
DELETE FROM api_key_permissions WHERE permission LIKE 'plugins:%';
`
)

func init() {
	goose.AddMigrationContext(run(v151SQLiteUp, v151PostgresUp), run(v151SQLiteDown, v151PostgresDown))
}
