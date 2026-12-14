package com.orderflow.order.domain;

import jakarta.persistence.CascadeType;
import com.orderflow.messaging.persistence.AssignedIdEntity;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

/**
 * Order aggregate. All status changes go through the transition methods below, which enforce the saga's
 * state machine and record each change in the status history:
 *
 * <pre>
 * PENDING -> INVENTORY_RESERVED -> CONFIRMED
 *    |               |
 *    +---------------+----------> CANCELLED (reason)
 * </pre>
 */
@Entity(name = "CustomerOrder") // "Order" is a reserved word in JPQL
@Table(name = "customer_order")
public class Order extends AssignedIdEntity {


    @Column(name = "customer_id", nullable = false)
    private UUID customerId;

    @Column(name = "customer_email", nullable = false)
    private String customerEmail;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OrderStatus status;

    @Enumerated(EnumType.STRING)
    @Column(name = "cancel_reason")
    private CancelReason cancelReason;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal total;

    @JdbcTypeCode(SqlTypes.CHAR)
    @Column(nullable = false, length = 3)
    private String currency;

    /** Non-null while a compensation is running; becomes the cancel reason once it completes. */
    @Enumerated(EnumType.STRING)
    @Column(name = "compensation_reason")
    private CancelReason compensationReason;

    @Column(name = "last_event_at")
    private Instant lastEventAt;

    @Column(name = "idempotency_key", unique = true)
    private String idempotencyKey;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @Version
    private Long version;

    @OneToMany(mappedBy = "order", cascade = CascadeType.ALL, orphanRemoval = true)
    private List<OrderLine> lines = new ArrayList<>();

    /** Write-only from the aggregate's point of view: read through OrderStatusHistoryRepository. */
    @OneToMany(mappedBy = "order", cascade = CascadeType.PERSIST)
    private List<OrderStatusHistory> history = new ArrayList<>();

    protected Order() {
        // for JPA
    }

    /** Creates a new PENDING order and computes its total. */
    public static Order place(UUID customerId, String customerEmail, String currency, String idempotencyKey,
                              List<NewOrderLine> newLines) {
        if (newLines.isEmpty()) {
            throw new IllegalArgumentException("An order needs at least one line");
        }
        Order order = new Order();
        order.customerId = customerId;
        order.customerEmail = customerEmail;
        order.currency = currency;
        order.idempotencyKey = idempotencyKey;
        order.createdAt = Instant.now();
        order.updatedAt = order.createdAt;
        newLines.forEach(l -> order.lines.add(new OrderLine(order, l.productId(), l.quantity(), l.unitPrice())));
        order.total = order.lines.stream()
                .map(OrderLine::lineTotal)
                .reduce(BigDecimal.ZERO, BigDecimal::add)
                .setScale(2, RoundingMode.HALF_UP);
        order.changeStatus(OrderStatus.PENDING, null);
        return order;
    }

    public void markInventoryReserved() {
        requireStatus(EnumSet.of(OrderStatus.PENDING), "mark inventory reserved");
        changeStatus(OrderStatus.INVENTORY_RESERVED, null);
    }

    public void confirm() {
        requireStatus(EnumSet.of(OrderStatus.INVENTORY_RESERVED), "confirm");
        if (isCompensating()) {
            throw new IllegalStateException("Cannot confirm order " + getId() + " while it is being compensated");
        }
        changeStatus(OrderStatus.CONFIRMED, null);
    }

    /**
     * Payment failed after stock was reserved: the order stays INVENTORY_RESERVED until the stock is
     * released, then {@link #completeCompensation()} cancels it with this reason.
     */
    public void startCompensation(CancelReason reason) {
        requireStatus(EnumSet.of(OrderStatus.INVENTORY_RESERVED), "compensate");
        if (isCompensating()) {
            throw new IllegalStateException("Order " + getId() + " is already being compensated");
        }
        this.compensationReason = reason;
        changeStatus(OrderStatus.INVENTORY_RESERVED, "COMPENSATING_" + reason.name());
    }

    public void completeCompensation() {
        if (!isCompensating()) {
            throw new IllegalStateException("Order " + getId() + " is not being compensated");
        }
        cancel(compensationReason);
    }

    public void cancel(CancelReason reason) {
        requireStatus(EnumSet.of(OrderStatus.PENDING, OrderStatus.INVENTORY_RESERVED), "cancel");
        this.cancelReason = reason;
        changeStatus(OrderStatus.CANCELLED, reason.name());
    }

    /** Timeout: cancel now. A running compensation keeps its own reason (the real cause). */
    public void cancelAfterTimeout() {
        cancel(isCompensating() ? compensationReason : CancelReason.TIMEOUT);
    }

    /** Remembers when the saga last heard about this order. */
    public void recordSagaEvent(Instant occurredAt) {
        this.lastEventAt = occurredAt;
    }

    public boolean isCompensating() {
        return compensationReason != null && status == OrderStatus.INVENTORY_RESERVED;
    }

    public SagaStep getSagaStep() {
        return switch (status) {
            case PENDING -> SagaStep.RESERVING_INVENTORY;
            case INVENTORY_RESERVED -> isCompensating() ? SagaStep.RELEASING_INVENTORY : SagaStep.PROCESSING_PAYMENT;
            case CONFIRMED -> SagaStep.COMPLETED;
            case CANCELLED -> SagaStep.CANCELLED;
        };
    }

    private void requireStatus(Set<OrderStatus> allowed, String action) {
        if (!allowed.contains(status)) {
            throw new IllegalStateException("Cannot " + action + " order " + getId() + " in status " + status);
        }
    }

    private void changeStatus(OrderStatus newStatus, String reason) {
        OrderStatus previous = this.status;
        this.status = newStatus;
        this.updatedAt = Instant.now();
        history.add(new OrderStatusHistory(this, previous, newStatus, reason, updatedAt));
    }

    public UUID getCustomerId() {
        return customerId;
    }

    public String getCustomerEmail() {
        return customerEmail;
    }

    public OrderStatus getStatus() {
        return status;
    }

    public CancelReason getCancelReason() {
        return cancelReason;
    }

    public BigDecimal getTotal() {
        return total;
    }

    public String getCurrency() {
        return currency;
    }

    public Instant getLastEventAt() {
        return lastEventAt;
    }

    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public List<OrderLine> getLines() {
        return Collections.unmodifiableList(lines);
    }

    /** Input for {@link #place}. */
    public record NewOrderLine(UUID productId, int quantity, BigDecimal unitPrice) {
    }
}
