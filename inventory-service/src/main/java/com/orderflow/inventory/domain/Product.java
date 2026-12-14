package com.orderflow.inventory.domain;

import com.orderflow.messaging.persistence.AssignedIdEntity;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.math.BigDecimal;

/**
 * A product and its stock. {@code @Version} gives optimistic locking: two transactions reserving the
 * same product concurrently cannot both win; the loser fails and its message is retried.
 */
@Entity
@Table(name = "product")
public class Product extends AssignedIdEntity {

    @Column(nullable = false, unique = true)
    private String sku;

    @Column(nullable = false)
    private String name;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal price;

    @Column(name = "available_quantity", nullable = false)
    private int availableQuantity;

    @Column(name = "reserved_quantity", nullable = false)
    private int reservedQuantity;

    @Version
    private Long version;

    protected Product() {
        // for JPA
    }

    public Product(String sku, String name, BigDecimal price, int availableQuantity) {
        if (availableQuantity < 0) {
            throw new IllegalArgumentException("Initial quantity cannot be negative");
        }
        this.sku = sku;
        this.name = name;
        this.price = price;
        this.availableQuantity = availableQuantity;
    }

    public boolean canReserve(int quantity) {
        return availableQuantity >= quantity;
    }

    /** Moves {@code quantity} from available to reserved. */
    public void reserve(int quantity) {
        if (!canReserve(quantity)) {
            throw new IllegalStateException("Not enough stock for product " + getId());
        }
        availableQuantity -= quantity;
        reservedQuantity += quantity;
    }

    /** Moves {@code quantity} back from reserved to available (compensation). */
    public void release(int quantity) {
        if (reservedQuantity < quantity) {
            throw new IllegalStateException("Cannot release more than reserved for product " + getId());
        }
        reservedQuantity -= quantity;
        availableQuantity += quantity;
    }

    /** Adds (or, with a negative delta, removes) available stock. */
    public void adjustStock(int delta) {
        if (availableQuantity + delta < 0) {
            throw new IllegalStateException("Stock of product " + getId() + " cannot go below zero");
        }
        availableQuantity += delta;
    }

    public String getSku() {
        return sku;
    }

    public String getName() {
        return name;
    }

    public BigDecimal getPrice() {
        return price;
    }

    public int getAvailableQuantity() {
        return availableQuantity;
    }

    public int getReservedQuantity() {
        return reservedQuantity;
    }
}
