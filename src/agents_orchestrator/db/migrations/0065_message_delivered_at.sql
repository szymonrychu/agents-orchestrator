-- When the prompt reached the model: a fresh non-queued turn, or the wrapper's prompt_delivered
-- event for a text typed into a running turn. Written only by agents-orchestrator.
ALTER TABLE messages ADD COLUMN IF NOT EXISTS delivered_at timestamptz;
