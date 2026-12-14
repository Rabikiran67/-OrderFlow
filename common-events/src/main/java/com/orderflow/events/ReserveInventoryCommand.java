package com.orderflow.events;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Command to inventory-service: reserve stock for all lines of an order, all or nothing. */
public record ReserveInventoryCommand(
        UUID eventId,
        UUID orderId,
        Instant occurredAt,
        List<OrderLine> lines)
        implements SagaMessage {

    public static final String TYPE = "ReserveInventoryCommand";

    public static ReserveInventoryCommand of(UUID orderId, List<OrderLine> lines) {
        return new ReserveInventoryCommand(UUID.randomUUID(), orderId, Instant.now(), List.copyOf(lines));
    }

    @Override
    public String type() {
        return TYPE;
    }
}
