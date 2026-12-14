package com.orderflow.payment.api;

import com.orderflow.payment.domain.PaymentStatus;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record PaymentResponse(UUID id, UUID orderId, UUID customerId, BigDecimal amount, String currency,
                              PaymentStatus status, String failureReason, Instant createdAt, Instant refundedAt) {
}
