-- S-160 (T-1118): the watchdog's successor check runs once per accepted submit, stamped here.
-- Closed rows are stamped now so a deploy never re-drives an old handover.
ALTER TABLE agent_handoffs ADD COLUMN successor_checked_at timestamptz;
UPDATE agent_handoffs SET successor_checked_at = now() WHERE phase IN ('done', 'cancelled');
