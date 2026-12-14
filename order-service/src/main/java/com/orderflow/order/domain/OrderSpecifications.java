package com.orderflow.order.domain;

import java.util.UUID;
import org.springframework.data.jpa.domain.Specification;

/** Optional filters for the order list. A {@code null} argument means "no filter". */
public final class OrderSpecifications {

    private OrderSpecifications() {
    }

    public static Specification<Order> filter(UUID customerId, OrderStatus status) {
        return (root, query, cb) -> cb.and(
                customerId == null ? cb.conjunction() : cb.equal(root.get("customerId"), customerId),
                status == null ? cb.conjunction() : cb.equal(root.get("status"), status));
    }
}
