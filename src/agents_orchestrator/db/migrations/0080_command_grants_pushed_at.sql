-- Command grants (S-230 step 2): when the reconciler last got the grant onto every ready pod of its
-- session. NULL: not pushed yet, so the next reconcile pass pushes the session's overlay. The api
-- inserts rows with it NULL; the reconciler sets it (guarded on NULL) and deletes expired rows.
ALTER TABLE command_grants ADD COLUMN IF NOT EXISTS pushed_at timestamptz NULL;
