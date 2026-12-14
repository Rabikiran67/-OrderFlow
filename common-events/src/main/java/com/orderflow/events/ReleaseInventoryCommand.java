package com.orderflow.events;

import java.time.Instant;
import java.util.UUID;

/** Compensation command to inventory-service: give back the stock reserved for an order. */
public record ReleaseInventoryCommand(
        UUID eventId,
        UUID orderId,
        Instant occurredAt,
        String reason)
        implements SagaMessage {

    public static final String TYPE = "ReleaseInventoryCommand";

    public static ReleaseInventoryCommand of(UUID orderId, String reason) {
        return new ReleaseInventoryCommand(UUID.randomUUID(), orderId, Instant.now(), reason);
    }

    @Override
    public String type() {
        return TYPE;
    }
}
