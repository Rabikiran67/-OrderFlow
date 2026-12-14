package com.orderflow.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Command to payment-service: give the money back. Sent when a payment succeeds for an order that the
 * saga has already cancelled (for example by timeout), so the customer is never charged for nothing.
 */
public record RefundPaymentCommand(UUID eventId, UUID orderId, Instant occurredAt, String reason)
        implements SagaMessage {

    public static final String TYPE = "RefundPaymentCommand";

    public static RefundPaymentCommand of(UUID orderId, String reason) {
        return new RefundPaymentCommand(UUID.randomUUID(), orderId, Instant.now(), reason);
    }

    @Override
    public String type() {
        return TYPE;
    }
}
