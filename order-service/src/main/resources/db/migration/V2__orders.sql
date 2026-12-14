CREATE TABLE customer_order (
    id              UUID PRIMARY KEY,
    customer_id     UUID           NOT NULL,
    customer_email  VARCHAR(255)   NOT NULL,
    status          VARCHAR(30)    NOT NULL,
    cancel_reason   VARCHAR(50),
    total           NUMERIC(19, 2) NOT NULL,
    currency        CHAR(3)        NOT NULL,
    idempotency_key VARCHAR(100) UNIQUE,
    created_at      TIMESTAMPTZ    NOT NULL,
    updated_at      TIMESTAMPTZ    NOT NULL,
    version         BIGINT         NOT NULL
);

-- Used by the saga timeout job (find stuck orders) and by status filters.
CREATE INDEX idx_customer_order_status_updated_at ON customer_order (status, updated_at);
CREATE INDEX idx_customer_order_customer_id ON customer_order (customer_id, created_at DESC);

CREATE TABLE order_line (
    id         UUID PRIMARY KEY,
    order_id   UUID           NOT NULL REFERENCES customer_order (id),
    product_id UUID           NOT NULL,
    quantity   INT            NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(19, 2) NOT NULL CHECK (unit_price > 0)
);

CREATE INDEX idx_order_line_order_id ON order_line (order_id);

CREATE TABLE order_status_history (
    id          UUID PRIMARY KEY,
    order_id    UUID        NOT NULL REFERENCES customer_order (id),
    from_status VARCHAR(30),
    to_status   VARCHAR(30) NOT NULL,
    reason      VARCHAR(50),
    occurred_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_order_status_history_order_id ON order_status_history (order_id, occurred_at);
