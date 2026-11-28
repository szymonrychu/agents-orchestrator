-- Where the session stands against the account's weekly usage limits: ok, soft (at or above the
-- weekly soft limit) or hard (at or above the hard quota). Written only by agents-orchestrator.
ALTER TABLE sessions
    ADD COLUMN usage_state text NOT NULL DEFAULT 'ok' CHECK (usage_state IN ('ok', 'soft', 'hard'));
