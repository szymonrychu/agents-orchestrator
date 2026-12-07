-- A fresh_start hook (S-271) outlives its owner: fired after the owner is gone, it starts a new
-- session from the owner's preset in the owner's project and moves into it. The owner columns are
-- a snapshot taken at create. Every other hook still goes with its owner: the purge deletes them
-- before the session row (db.sessions.purge); a gone target or recipient still cascades.
ALTER TABLE session_hooks
    ADD COLUMN fresh_start boolean NOT NULL DEFAULT false,
    ADD COLUMN owner_preset_id uuid,
    ADD COLUMN owner_project text,
    ADD COLUMN owner_slug text,
    ADD COLUMN owner_created_by_session uuid,
    ADD CONSTRAINT session_hooks_fresh_owner CHECK (
        NOT fresh_start OR (owner_preset_id IS NOT NULL AND owner_project IS NOT NULL
        AND owner_slug IS NOT NULL)),
    ALTER COLUMN session_id DROP NOT NULL,
    DROP CONSTRAINT session_hooks_session_id_fkey,
    ADD CONSTRAINT session_hooks_session_id_fkey
        FOREIGN KEY (session_id) REFERENCES sessions (id) ON DELETE SET NULL;
