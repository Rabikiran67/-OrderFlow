CREATE TABLE payment (
    id             UUID PRIMARY KEY,
    -- One payment per order: the database itself refuses a second charge.
    order_id       UUID           NOT NULL UNIQUE,
    customer_id    UUID           NOT NULL,
    amount         NUMERIC(19, 2) NOT NULL,
    currency       CHAR(3)        NOT NULL,
    status         VARCHAR(20)    NOT NULL CHECK (status IN ('COMPLETED', 'FAILED', 'REFUNDED')),
    failure_reason VARCHAR(50),
    created_at     TIMESTAMPTZ    NOT NULL,
    refunded_at    TIMESTAMPTZ
);

CREATE TABLE customer_wallet (
    customer_id UUID PRIMARY KEY,
    balance     NUMERIC(19, 2) NOT NULL CHECK (balance >= 0),
    version     BIGINT         NOT NULL
);

-- Demo customers (see README): 1111... can pay, 3333... has too little money (PAYMENT_FAILED demo).
INSERT INTO customer_wallet (customer_id, balance, version) VALUES
    ('11111111-1111-1111-1111-111111111111', 1000.00, 0),
    ('33333333-3333-3333-3333-333333333333',    5.00, 0);
