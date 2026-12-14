package com.orderflow.payment.service;

import com.orderflow.events.PaymentCompleted;
import com.orderflow.events.PaymentFailed;
import com.orderflow.events.ProcessPaymentCommand;
import com.orderflow.events.RefundPaymentCommand;
import com.orderflow.events.SagaMessage;
import com.orderflow.events.Topics;
import com.orderflow.messaging.idempotency.IdempotencyGuard;
import com.orderflow.messaging.outbox.OutboxPublisher;
import com.orderflow.payment.domain.Payment;
import com.orderflow.payment.domain.PaymentRepository;
import com.orderflow.payment.domain.PaymentStatus;
import com.orderflow.payment.gateway.ChargeResult;
import com.orderflow.payment.gateway.PaymentGateway;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Handles the saga's payment commands. Each method is one transaction: dedup, charge and reply. */
@Service
public class PaymentService {

    static final String CONSUMER = "payment-service";

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository payments;
    private final PaymentGateway gateway;
    private final IdempotencyGuard idempotencyGuard;
    private final OutboxPublisher outbox;

    public PaymentService(PaymentRepository payments, PaymentGateway gateway, IdempotencyGuard idempotencyGuard,
                          OutboxPublisher outbox) {
        this.payments = payments;
        this.gateway = gateway;
        this.idempotencyGuard = idempotencyGuard;
        this.outbox = outbox;
    }

    /**
     * Charges the order once. A technical provider failure propagates (the message is retried); a
     * decline is a final answer and is replied as {@link PaymentFailed}.
     */
    @Transactional
    public void process(ProcessPaymentCommand command) {
        if (!idempotencyGuard.firstTime(command.eventId(), CONSUMER)) {
            log.info("Duplicate ProcessPaymentCommand {} for order {} skipped", command.eventId(), command.orderId());
            return;
        }
        Optional<Payment> existing = payments.findByOrderId(command.orderId());
        if (existing.isPresent()) {
            // A new command for an order that was already charged: never charge twice, repeat the answer.
            log.info("Order {} already has a {} payment, re-sending the reply",
                    command.orderId(), existing.get().getStatus());
            outbox.publish(Topics.PAYMENT_REPLIES, replyFor(existing.get()));
            return;
        }

        ChargeResult result = gateway.charge(command.customerId(), command.amount(), command.currency());
        Payment payment = result.approved()
                ? Payment.completed(command.orderId(), command.customerId(), command.amount(), command.currency())
                : Payment.failed(command.orderId(), command.customerId(), command.amount(), command.currency(),
                        result.declineReason());
        payments.save(payment);
        outbox.publish(Topics.PAYMENT_REPLIES, replyFor(payment));
        log.info("Payment for order {}: {} {}", command.orderId(), payment.getStatus(),
                payment.getFailureReason() == null ? "" : payment.getFailureReason());
    }

    /**
     * Gives the money back for an order the saga cancelled after it was charged. Idempotent: only a
     * COMPLETED payment is refunded, so a repeated command changes nothing.
     */
    @Transactional
    public void refund(RefundPaymentCommand command) {
        if (!idempotencyGuard.firstTime(command.eventId(), CONSUMER)) {
            log.info("Duplicate RefundPaymentCommand {} for order {} skipped", command.eventId(), command.orderId());
            return;
        }
        payments.findByOrderId(command.orderId())
                .filter(p -> p.getStatus() == PaymentStatus.COMPLETED)
                .ifPresentOrElse(payment -> {
                    gateway.refund(payment.getCustomerId(), payment.getAmount(), payment.getCurrency());
                    payment.markRefunded();
                    log.warn("Refunded {} {} for order {} ({})", payment.getAmount(), payment.getCurrency(),
                            command.orderId(), command.reason());
                }, () -> log.info("Nothing to refund for order {}", command.orderId()));
    }

    private static SagaMessage replyFor(Payment payment) {
        return payment.getStatus() == PaymentStatus.FAILED
                ? PaymentFailed.of(payment.getOrderId(), payment.getFailureReason(), false)
                : PaymentCompleted.of(payment.getOrderId(), payment.getId());
    }
}
