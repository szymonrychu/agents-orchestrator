-- The owner's weekly usage notice tasks (S-101) as a durable outbox: one row per level and
-- weekly window (reset to the minute), written in the transaction of the session's usage state
-- move, so a restart or a discarded session cannot lose it. The autoclose sweep posts pending
-- rows to the taskboard and marks them sent through a status-guarded update.
CREATE TABLE usage_notices (
    level text NOT NULL CHECK (level IN ('soft', 'hard')),
    window_at timestamptz NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'sent', 'expired')),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (level, window_at)
);
CREATE INDEX usage_notices_pending ON usage_notices (window_at) WHERE status = 'pending';
