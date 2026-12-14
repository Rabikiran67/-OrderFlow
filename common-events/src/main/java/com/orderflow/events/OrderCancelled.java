package com.orderflow.events;

import java.time.Instant;
import java.util.UUID;

/** Event from order-service: the order was cancelled and any compensation is done. */
public record OrderCancelled(
        UUID eventId,
        UUID orderId,
        Instant occurredAt,
        String customerEmail,
        String reason)
        implements SagaMessage {

    public static final String TYPE = "OrderCancelled";

    public static OrderCancelled of(UUID orderId, String customerEmail, String reason) {
        return new OrderCancelled(UUID.randomUUID(), orderId, Instant.now(), customerEmail, reason);
    }

    @Override
    public String type() {
        return TYPE;
    }
}
