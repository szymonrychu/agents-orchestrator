-- spec.openwebui is gone (S-219 step 1, no alias): strip the key from stored rows. Idempotent.
UPDATE sessions SET spec = spec - 'openwebui' WHERE spec ? 'openwebui';
UPDATE presets SET spec = spec - 'openwebui' WHERE spec ? 'openwebui';
-- Proposals: an item whose path is the removed field goes with it; the revision base and the
-- item before/after values lose the key at the top level and under a nested `spec` key.
DELETE FROM change_proposal_items WHERE path = 'openwebui';
UPDATE change_proposal_revisions SET base = base - 'openwebui' WHERE base ? 'openwebui';
UPDATE change_proposal_revisions
SET base = jsonb_set(base, '{spec}', (base -> 'spec') - 'openwebui')
WHERE jsonb_typeof(base -> 'spec') = 'object' AND (base -> 'spec') ? 'openwebui';
UPDATE change_proposal_items SET before = before - 'openwebui'
WHERE jsonb_typeof(before) = 'object' AND before ? 'openwebui';
UPDATE change_proposal_items
SET before = jsonb_set(before, '{spec}', (before -> 'spec') - 'openwebui')
WHERE jsonb_typeof(before) = 'object' AND jsonb_typeof(before -> 'spec') = 'object'
  AND (before -> 'spec') ? 'openwebui';
UPDATE change_proposal_items SET after = after - 'openwebui'
WHERE jsonb_typeof(after) = 'object' AND after ? 'openwebui';
UPDATE change_proposal_items
SET after = jsonb_set(after, '{spec}', (after -> 'spec') - 'openwebui')
WHERE jsonb_typeof(after) = 'object' AND jsonb_typeof(after -> 'spec') = 'object'
  AND (after -> 'spec') ? 'openwebui';
