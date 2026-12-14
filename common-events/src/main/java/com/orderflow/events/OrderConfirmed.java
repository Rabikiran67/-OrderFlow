package com.orderflow.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Event from order-service: the saga finished successfully. */
public record OrderConfirmed(
        UUID eventId,
        UUID orderId,
        Instant occurredAt,
        String customerEmail,
        BigDecimal total)
        implements SagaMessage {

    public static final String TYPE = "OrderConfirmed";

    public static OrderConfirmed of(UUID orderId, String customerEmail, BigDecimal total) {
        return new OrderConfirmed(UUID.randomUUID(), orderId, Instant.now(), customerEmail, total);
    }

    @Override
    public String type() {
        return TYPE;
    }
}
