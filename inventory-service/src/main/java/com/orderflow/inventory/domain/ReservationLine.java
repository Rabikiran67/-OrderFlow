package com.orderflow.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;
import java.util.UUID;

@Embeddable
public record ReservationLine(
        @Column(name = "product_id", nullable = false) UUID productId,
        @Column(nullable = false) int quantity) {
}
