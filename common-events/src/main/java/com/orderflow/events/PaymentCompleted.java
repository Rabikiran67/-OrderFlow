package com.orderflow.events;

import java.time.Instant;
import java.util.UUID;

/** Reply from payment-service: the customer was charged. */
public record PaymentCompleted(
        UUID eventId,
        UUID orderId,
        Instant occurredAt,
        UUID paymentId)
        implements SagaMessage {

    public static final String TYPE = "PaymentCompleted";

    public static PaymentCompleted of(UUID orderId, UUID paymentId) {
        return new PaymentCompleted(UUID.randomUUID(), orderId, Instant.now(), paymentId);
    }

    @Override
    public String type() {
        return TYPE;
    }
}
