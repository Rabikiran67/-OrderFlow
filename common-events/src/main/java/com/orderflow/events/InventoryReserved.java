package com.orderflow.events;

import java.time.Instant;
import java.util.UUID;

/** Reply from inventory-service: stock for every line was reserved. */
public record InventoryReserved(UUID eventId, UUID orderId, Instant occurredAt) implements SagaMessage {

    public static final String TYPE = "InventoryReserved";

    public static InventoryReserved of(UUID orderId) {
        return new InventoryReserved(UUID.randomUUID(), orderId, Instant.now());
    }

    @Override
    public String type() {
        return TYPE;
    }
}
