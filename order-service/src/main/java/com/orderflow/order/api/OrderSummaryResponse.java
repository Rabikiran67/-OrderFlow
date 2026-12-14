package com.orderflow.order.api;

import com.orderflow.order.domain.CancelReason;
import com.orderflow.order.domain.OrderStatus;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** List view of an order, without lines, so the paged list needs a single query. */
public record OrderSummaryResponse(
        UUID id,
        UUID customerId,
        OrderStatus status,
        CancelReason cancelReason,
        BigDecimal total,
        String currency,
        Instant createdAt,
        Instant updatedAt) {
}
