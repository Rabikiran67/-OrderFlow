package com.orderflow.events;

import java.time.Instant;
import java.util.UUID;

/** Reply from payment-service: the payment was declined (business failure, not retried). */
public record PaymentFailed(
        UUID eventId,
        UUID orderId,
        Instant occurredAt,
        String reason,
        boolean retryable)
        implements SagaMessage {

    public static final String TYPE = "PaymentFailed";

    public static PaymentFailed of(UUID orderId, String reason, boolean retryable) {
        return new PaymentFailed(UUID.randomUUID(), orderId, Instant.now(), reason, retryable);
    }

    @Override
    public String type() {
        return TYPE;
    }
}
