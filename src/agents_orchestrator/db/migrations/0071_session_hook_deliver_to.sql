-- A superleader's hook may be delivered into another session (S-215). The hook dies with its
-- recipient as it does with its owner.
ALTER TABLE session_hooks
    ADD COLUMN deliver_to_session_id uuid REFERENCES sessions (id) ON DELETE CASCADE;
CREATE INDEX session_hooks_deliver_to ON session_hooks (deliver_to_session_id)
    WHERE deliver_to_session_id IS NOT NULL;
