-- +goose Up
CREATE INDEX IF NOT EXISTS idx_image_updates_container_id ON image_updates(container_id);
CREATE INDEX IF NOT EXISTS idx_image_updates_image_id ON image_updates(image_id);
CREATE INDEX IF NOT EXISTS idx_image_updates_project_id ON image_updates(project_id);

-- +goose Down
SELECT 1;
