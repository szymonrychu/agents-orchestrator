-- Command grants (S-230): an owner-answered Go on a command approval, turned by a superleader into
-- an exact-command, expiring allow grant for the asking session. The orchestrator is the only
-- writer. One grant per approval; the rows go with the session.
CREATE TABLE IF NOT EXISTS command_grants (
    id bigserial PRIMARY KEY,
    session_id uuid NOT NULL REFERENCES sessions (id) ON DELETE CASCADE,
    approval_id bigint NOT NULL UNIQUE,
    task_key text NOT NULL,
    command text NOT NULL,
    rule text NOT NULL,
    confirmed_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS command_grants_session_expires_idx
    ON command_grants (session_id, expires_at);
