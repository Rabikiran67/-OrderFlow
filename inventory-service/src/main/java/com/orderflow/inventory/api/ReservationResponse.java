package com.orderflow.inventory.api;

import com.orderflow.inventory.domain.ReservationStatus;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record ReservationResponse(UUID orderId, ReservationStatus status, List<Line> lines, Instant createdAt,
                                  Instant releasedAt) {

    public record Line(UUID productId, int quantity) {
    }
}
