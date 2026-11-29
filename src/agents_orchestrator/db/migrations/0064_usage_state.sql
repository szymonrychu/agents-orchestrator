-- Where the session stands against the account's weekly usage limits: ok, soft (at or above the
-- weekly soft limit) or hard (at or above the hard quota). Written only by agents-orchestrator.
-- Idempotent, forward only.
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS usage_state text NOT NULL DEFAULT 'ok';
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'sessions'::regclass AND conname = 'sessions_usage_state_check'
    ) THEN
        ALTER TABLE sessions ADD CONSTRAINT sessions_usage_state_check
            CHECK (usage_state IN ('ok', 'soft', 'hard'));
    END IF;
END $$;
