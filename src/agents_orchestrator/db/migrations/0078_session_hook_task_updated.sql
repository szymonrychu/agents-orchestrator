-- A task_updated event hook (S-271): fires on a taskboard task's status, assignee or comment
-- change. Only the kind check of session_hooks widens.
ALTER TABLE session_hooks DROP CONSTRAINT session_hooks_kind_check;
ALTER TABLE session_hooks ADD CONSTRAINT session_hooks_kind_check CHECK (kind IN (
    'at', 'every', 'usage', 'session_stopped', 'spec_created', 'spec_updated',
    'decision_answered', 'task_updated'));
