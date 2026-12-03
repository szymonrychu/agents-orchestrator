-- Session event hooks (S-215): a session registers a prompt to be queued into itself when an event
-- happens (a time, an interval, a usage threshold, another session stopping, a taskboard spec or
-- decision event). The orchestrator is the only writer; firing claims rows by guarded updates.
-- Hooks die with their session and with their target session.
CREATE TABLE session_hooks (
    id bigserial PRIMARY KEY,
    session_id uuid NOT NULL REFERENCES sessions (id) ON DELETE CASCADE,
    kind text NOT NULL CHECK (kind IN (
        'at', 'every', 'usage', 'session_stopped', 'spec_created', 'spec_updated',
        'decision_answered')),
    project text,
    target_session_id uuid REFERENCES sessions (id) ON DELETE CASCADE,
    spec_key text,
    task_key text,
    metric text CHECK (metric IN ('seven_day', 'five_hour')),
    threshold_pct integer CHECK (threshold_pct BETWEEN 1 AND 100),
    armed boolean NOT NULL DEFAULT true,
    interval_seconds integer CHECK (interval_seconds >= 60),
    next_fire_at timestamptz,
    remaining_count integer CHECK (remaining_count > 0),
    by_user boolean NOT NULL DEFAULT true,
    once boolean NOT NULL DEFAULT false,
    prompt text NOT NULL CHECK (char_length(prompt) BETWEEN 1 AND 2000),
    fire_count integer NOT NULL DEFAULT 0,
    last_fired_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX session_hooks_session ON session_hooks (session_id, id);
CREATE INDEX session_hooks_due ON session_hooks (next_fire_at) WHERE next_fire_at IS NOT NULL;
CREATE INDEX session_hooks_target ON session_hooks (target_session_id)
    WHERE target_session_id IS NOT NULL;
CREATE INDEX session_hooks_kind ON session_hooks (kind);

ALTER TABLE messages DROP CONSTRAINT IF EXISTS messages_notice_check;
ALTER TABLE messages ADD CONSTRAINT messages_notice_check
    CHECK (notice IN (
        'inactivity_reminder', 'inactivity_close', 'handover', 'proposal', 'project_grant',
        'handoff_notice', 'handoff_request', 'handoff_return', 'autoclose', 'runaway_parked',
        'handoff_nudge', 'handoff_escalation', 'usage_soft', 'usage_hard', 'usage_lifted',
        'session_closed', 'hook'));
