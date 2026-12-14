package com.orderflow.events;

import java.time.Instant;
import java.util.UUID;

/** Reply from inventory-service: the reservation was refused (for example OUT_OF_STOCK); nothing was changed. */
public record InventoryRejected(
        UUID eventId,
        UUID orderId,
        Instant occurredAt,
        String reason)
        implements SagaMessage {

    public static final String TYPE = "InventoryRejected";

    public static InventoryRejected of(UUID orderId, String reason) {
        return new InventoryRejected(UUID.randomUUID(), orderId, Instant.now(), reason);
    }

    @Override
    public String type() {
        return TYPE;
    }
}
