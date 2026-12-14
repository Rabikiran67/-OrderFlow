CREATE TABLE notification (
    id        UUID PRIMARY KEY,
    order_id  UUID         NOT NULL,
    type      VARCHAR(30)  NOT NULL CHECK (type IN ('ORDER_CONFIRMED', 'ORDER_CANCELLED')),
    recipient VARCHAR(255) NOT NULL,
    subject   VARCHAR(255) NOT NULL,
    body      TEXT         NOT NULL,
    status    VARCHAR(20)  NOT NULL CHECK (status IN ('SENT', 'FAILED')),
    sent_at   TIMESTAMPTZ  NOT NULL
);

CREATE INDEX idx_notification_order_id ON notification (order_id, sent_at);
