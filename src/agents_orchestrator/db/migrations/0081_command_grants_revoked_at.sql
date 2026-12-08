-- Command grants (S-230 hardening): when the reconciler revoked an expired grant. The row stays, so
-- UNIQUE(approval_id) keeps blocking a second grant from the same approval for good (a deleted row
-- would let repeated grants extend the allow rule indefinitely). NULL: not revoked yet.
ALTER TABLE command_grants ADD COLUMN IF NOT EXISTS revoked_at timestamptz NULL;
