package com.orderflow.order.api;

import com.orderflow.order.domain.CancelReason;
import com.orderflow.order.domain.OrderStatus;
import com.orderflow.order.domain.SagaStep;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record OrderResponse(
        UUID id,
        UUID customerId,
        String customerEmail,
        OrderStatus status,
        CancelReason cancelReason,
        SagaStep sagaStep,
        Instant lastEventAt,
        BigDecimal total,
        String currency,
        List<OrderLineResponse> lines,
        Instant createdAt,
        Instant updatedAt) {

    public record OrderLineResponse(UUID productId, int quantity, BigDecimal unitPrice) {
    }
}
