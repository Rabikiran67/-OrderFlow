-- Set when a compensation is running (payment failed, waiting for the inventory release).
ALTER TABLE customer_order ADD COLUMN compensation_reason VARCHAR(50);
-- When the saga last received a reply for this order (shown to clients as lastEventAt).
ALTER TABLE customer_order ADD COLUMN last_event_at TIMESTAMPTZ;
