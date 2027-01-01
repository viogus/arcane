-- +goose Up
ALTER TABLE image_updates ADD COLUMN IF NOT EXISTS environment_id text NOT NULL DEFAULT '0';
-- The primary key keeps whatever name it was created with (installs upgraded from
-- older schema versions still carry image_update_table_pkey), so drop it by lookup
-- instead of guessing the constraint name.
-- +goose StatementBegin
DO $$
DECLARE constraint_name text;
BEGIN
    FOR constraint_name IN
        SELECT conname FROM pg_constraint
        WHERE conrelid = 'image_updates'::regclass AND contype = 'p'
    LOOP
        EXECUTE format('ALTER TABLE image_updates DROP CONSTRAINT %I', constraint_name);
    END LOOP;
END $$;
-- +goose StatementEnd
ALTER TABLE image_updates ADD PRIMARY KEY (id, environment_id);
CREATE INDEX IF NOT EXISTS idx_image_updates_environment_id ON image_updates(environment_id);

-- +goose Down
DROP INDEX IF EXISTS idx_image_updates_environment_id;
DELETE FROM image_updates WHERE environment_id <> '0';
-- Rollback hits the same naming hazard as the upgrade: drop whatever primary key exists.
-- +goose StatementBegin
DO $$
DECLARE constraint_name text;
BEGIN
    FOR constraint_name IN
        SELECT conname FROM pg_constraint
        WHERE conrelid = 'image_updates'::regclass AND contype = 'p'
    LOOP
        EXECUTE format('ALTER TABLE image_updates DROP CONSTRAINT %I', constraint_name);
    END LOOP;
END $$;
-- +goose StatementEnd
ALTER TABLE image_updates ADD PRIMARY KEY (id);
ALTER TABLE image_updates DROP COLUMN IF EXISTS environment_id;
