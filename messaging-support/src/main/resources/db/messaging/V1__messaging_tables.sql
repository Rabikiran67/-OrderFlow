-- Shared messaging tables. Every service includes classpath:db/messaging in spring.flyway.locations;
-- its own migrations start at V2.

-- Transactional outbox: rows are written in the same transaction as the business change
-- and published to Kafka afterwards by the OutboxRelay.
CREATE TABLE outbox_event (
    id             UUID PRIMARY KEY,
    -- Insertion order. created_at alone is not unique enough to keep one order's messages in sequence.
    seq            BIGINT GENERATED ALWAYS AS IDENTITY,
    aggregate_id   UUID         NOT NULL,
    topic          VARCHAR(200) NOT NULL,
    message_key    VARCHAR(200) NOT NULL,
    message_type   VARCHAR(100) NOT NULL,
    payload        TEXT         NOT NULL,
    correlation_id VARCHAR(64),
    -- W3C trace context of the transaction that wrote the row, so the trace continues across the relay.
    traceparent    VARCHAR(100),
    created_at     TIMESTAMPTZ  NOT NULL,
    published_at   TIMESTAMPTZ,
    attempts       INT          NOT NULL DEFAULT 0,
    last_error     VARCHAR(500)
);

CREATE INDEX idx_outbox_event_unpublished ON outbox_event (seq) WHERE published_at IS NULL;
CREATE INDEX idx_outbox_event_published_at ON outbox_event (published_at) WHERE published_at IS NOT NULL;

-- Idempotent consumer: one row per (message, consumer) that was processed successfully.
CREATE TABLE processed_message (
    event_id     UUID         NOT NULL,
    consumer     VARCHAR(100) NOT NULL,
    processed_at TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (event_id, consumer)
);

-- Messages that exhausted their retries (or could never be processed), kept for inspection and replay.
CREATE TABLE dead_letter (
    id                UUID PRIMARY KEY,
    topic             VARCHAR(200) NOT NULL,
    dlt_topic         VARCHAR(200) NOT NULL,
    message_key       VARCHAR(200),
    message_type      VARCHAR(100),
    payload           TEXT,
    exception_class   VARCHAR(300),
    exception_message TEXT,
    correlation_id    VARCHAR(64),
    failed_at         TIMESTAMPTZ  NOT NULL,
    replayed_at       TIMESTAMPTZ
);

CREATE INDEX idx_dead_letter_failed_at ON dead_letter (failed_at DESC);
