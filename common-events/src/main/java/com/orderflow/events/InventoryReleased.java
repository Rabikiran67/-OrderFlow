package com.orderflow.events;

import java.time.Instant;
import java.util.UUID;

/** Reply from inventory-service: reserved stock was released (also sent when there was nothing to release). */
public record InventoryReleased(UUID eventId, UUID orderId, Instant occurredAt) implements SagaMessage {

    public static final String TYPE = "InventoryReleased";

    public static InventoryReleased of(UUID orderId) {
        return new InventoryReleased(UUID.randomUUID(), orderId, Instant.now());
    }

    @Override
    public String type() {
        return TYPE;
    }
}
