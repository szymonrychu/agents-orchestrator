-- Cross-project preset proposals (S-302): the proposer session's home project at filing, so the
-- human review shows where a proposal came from (a regular leader may now propose on a preset of
-- any project). NULL on proposals filed before this migration. Written once by the api's insert.
ALTER TABLE change_proposals ADD COLUMN IF NOT EXISTS proposer_project text NULL;
