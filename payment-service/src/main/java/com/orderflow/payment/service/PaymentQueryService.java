package com.orderflow.payment.service;

import com.orderflow.messaging.web.ResourceNotFoundException;
import com.orderflow.payment.api.PaymentResponse;
import com.orderflow.payment.api.WalletResponse;
import com.orderflow.payment.domain.CustomerWalletRepository;
import com.orderflow.payment.domain.Payment;
import com.orderflow.payment.domain.PaymentRepository;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Read side of the payment REST API. */
@Service
@Transactional(readOnly = true)
public class PaymentQueryService {

    private final PaymentRepository payments;
    private final CustomerWalletRepository wallets;

    public PaymentQueryService(PaymentRepository payments, CustomerWalletRepository wallets) {
        this.payments = payments;
        this.wallets = wallets;
    }

    public PaymentResponse getByOrderId(UUID orderId) {
        Payment p = payments.findByOrderId(orderId)
                .orElseThrow(() -> new NotFoundException("No payment for order " + orderId));
        return new PaymentResponse(p.getId(), p.getOrderId(), p.getCustomerId(), p.getAmount(), p.getCurrency(),
                p.getStatus(), p.getFailureReason(), p.getCreatedAt(), p.getRefundedAt());
    }

    public WalletResponse getWallet(UUID customerId) {
        return wallets.findById(customerId)
                .map(w -> new WalletResponse(w.getCustomerId(), w.getBalance()))
                .orElseThrow(() -> new NotFoundException("No wallet for customer " + customerId));
    }

    static class NotFoundException extends ResourceNotFoundException {

        NotFoundException(String message) {
            super(message);
        }
    }
}
