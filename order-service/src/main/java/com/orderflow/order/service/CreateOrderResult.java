package com.orderflow.order.service;

import com.orderflow.order.api.OrderResponse;

/** @param created {@code false} when an earlier order with the same Idempotency-Key was returned */
public record CreateOrderResult(OrderResponse order, boolean created) {
}
