package com.orderflow.order.service;

import com.orderflow.order.api.OrderResponse;
import com.orderflow.order.api.OrderSummaryResponse;
import com.orderflow.order.api.StatusChangeResponse;
import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderStatusHistory;

/** Entity to DTO mapping, so entities never leave the service layer. */
final class OrderMapper {

    private OrderMapper() {
    }

    static OrderResponse toResponse(Order order) {
        return new OrderResponse(order.getId(), order.getCustomerId(), order.getCustomerEmail(), order.getStatus(),
                order.getCancelReason(), order.getSagaStep(), order.getLastEventAt(), order.getTotal(),
                order.getCurrency(),
                order.getLines().stream()
                        .map(l -> new OrderResponse.OrderLineResponse(l.getProductId(), l.getQuantity(), l.getUnitPrice()))
                        .toList(),
                order.getCreatedAt(), order.getUpdatedAt());
    }

    static OrderSummaryResponse toSummary(Order order) {
        return new OrderSummaryResponse(order.getId(), order.getCustomerId(), order.getStatus(), order.getCancelReason(),
                order.getTotal(), order.getCurrency(), order.getCreatedAt(), order.getUpdatedAt());
    }

    static StatusChangeResponse toStatusChange(OrderStatusHistory h) {
        return new StatusChangeResponse(h.getFromStatus(), h.getToStatus(), h.getReason(), h.getOccurredAt());
    }
}
