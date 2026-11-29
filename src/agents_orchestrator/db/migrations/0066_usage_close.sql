-- Weekly usage limits (S-101): the soft, hard and lifted notices, and the usage close kind (an
-- orchestrator ask armed from the agent's ACK of the hard notice, then forceful).
ALTER TABLE messages DROP CONSTRAINT IF EXISTS messages_notice_check;
ALTER TABLE messages ADD CONSTRAINT messages_notice_check
    CHECK (notice IN (
        'inactivity_reminder', 'inactivity_close', 'handover', 'proposal', 'project_grant',
        'handoff_notice', 'handoff_request', 'handoff_return', 'autoclose', 'runaway_parked',
        'handoff_nudge', 'handoff_escalation', 'usage_soft', 'usage_hard', 'usage_lifted'));

ALTER TABLE sessions DROP CONSTRAINT IF EXISTS sessions_close_kind_check;
ALTER TABLE sessions ADD CONSTRAINT sessions_close_kind_check
    CHECK (close_kind IN ('self', 'inactivity', 'autoclose', 'usage'));

-- The weekly reading that last moved usage_state. Usage only grows inside a window, so within
-- this window a lower reading (a replica's stale cache) never moves the session down.
ALTER TABLE sessions ADD COLUMN usage_percent double precision, ADD COLUMN usage_resets_at timestamptz;
