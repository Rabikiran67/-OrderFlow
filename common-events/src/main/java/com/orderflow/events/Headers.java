package com.orderflow.events;

/** Kafka and HTTP header names shared by all services. */
public final class Headers {

    /** Request/message correlation id, generated at the gateway and propagated through every hop. */
    public static final String CORRELATION_ID = "X-Correlation-Id";

    /** Logical message type (see {@link MessageTypes}), used by consumers to pick the target record. */
    public static final String MESSAGE_TYPE = "message-type";

    private Headers() {
    }
}
