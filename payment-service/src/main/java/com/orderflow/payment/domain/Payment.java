package com.orderflow.payment.domain;

import com.orderflow.messaging.persistence.AssignedIdEntity;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Table;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

/** The result of charging one order: completed, declined (failed) or refunded later. */
@Entity
@Table(name = "payment")
public class Payment extends AssignedIdEntity {

    @Column(name = "order_id", nullable = false, unique = true)
    private UUID orderId;

    @Column(name = "customer_id", nullable = false)
    private UUID customerId;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal amount;

    @JdbcTypeCode(SqlTypes.CHAR)
    @Column(nullable = false, length = 3)
    private String currency;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private PaymentStatus status;

    @Column(name = "failure_reason")
    private String failureReason;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "refunded_at")
    private Instant refundedAt;

    protected Payment() {
        // for JPA
    }

    private Payment(UUID orderId, UUID customerId, BigDecimal amount, String currency, PaymentStatus status,
                    String failureReason) {
        this.orderId = orderId;
        this.customerId = customerId;
        this.amount = amount;
        this.currency = currency;
        this.status = status;
        this.failureReason = failureReason;
        this.createdAt = Instant.now();
    }

    public static Payment completed(UUID orderId, UUID customerId, BigDecimal amount, String currency) {
        return new Payment(orderId, customerId, amount, currency, PaymentStatus.COMPLETED, null);
    }

    public static Payment failed(UUID orderId, UUID customerId, BigDecimal amount, String currency, String reason) {
        return new Payment(orderId, customerId, amount, currency, PaymentStatus.FAILED, reason);
    }

    public void markRefunded() {
        if (status != PaymentStatus.COMPLETED) {
            throw new IllegalStateException("Only a completed payment can be refunded, payment " + getId() + " is " + status);
        }
        this.status = PaymentStatus.REFUNDED;
        this.refundedAt = Instant.now();
    }

    public UUID getOrderId() {
        return orderId;
    }

    public UUID getCustomerId() {
        return customerId;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public String getCurrency() {
        return currency;
    }

    public PaymentStatus getStatus() {
        return status;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getRefundedAt() {
        return refundedAt;
    }
}
