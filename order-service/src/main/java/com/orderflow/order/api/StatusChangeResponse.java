package com.orderflow.order.api;

import com.orderflow.order.domain.OrderStatus;
import java.time.Instant;

public record StatusChangeResponse(OrderStatus fromStatus, OrderStatus toStatus, String reason, Instant occurredAt) {
}
