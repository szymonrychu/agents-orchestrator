-- The create-time origin of each overridden spec field (S-128): {field: {value, origin}}.
-- NULL = no overrides; sessions created before this migration stay NULL.
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS overrides jsonb;
