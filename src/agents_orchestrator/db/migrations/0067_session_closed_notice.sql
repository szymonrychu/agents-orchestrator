-- The session_closed notice (S-114, decision 1027): a session closed without answering a
-- requester's messages, or its late envelope was refused while closing.
ALTER TABLE messages DROP CONSTRAINT IF EXISTS messages_notice_check;
ALTER TABLE messages ADD CONSTRAINT messages_notice_check
    CHECK (notice IN (
        'inactivity_reminder', 'inactivity_close', 'handover', 'proposal', 'project_grant',
        'handoff_notice', 'handoff_request', 'handoff_return', 'autoclose', 'runaway_parked',
        'handoff_nudge', 'handoff_escalation', 'usage_soft', 'usage_hard', 'usage_lifted',
        'session_closed'));
