package com.orderflow.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Command to payment-service: charge the customer for the order. */
public record ProcessPaymentCommand(
        UUID eventId,
        UUID orderId,
        Instant occurredAt,
        UUID customerId,
        BigDecimal amount,
        String currency)
        implements SagaMessage {

    public static final String TYPE = "ProcessPaymentCommand";

    public static ProcessPaymentCommand of(UUID orderId, UUID customerId, BigDecimal amount, String currency) {
        return new ProcessPaymentCommand(UUID.randomUUID(), orderId, Instant.now(), customerId, amount, currency);
    }

    @Override
    public String type() {
        return TYPE;
    }
}
