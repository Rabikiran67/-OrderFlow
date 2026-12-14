package com.orderflow.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.orderflow.events.PaymentCompleted;
import com.orderflow.events.PaymentFailed;
import com.orderflow.events.ProcessPaymentCommand;
import com.orderflow.events.RefundPaymentCommand;
import com.orderflow.events.SagaMessage;
import com.orderflow.events.Topics;
import com.orderflow.payment.domain.CustomerWallet;
import com.orderflow.payment.domain.CustomerWalletRepository;
import com.orderflow.payment.domain.PaymentRepository;
import com.orderflow.payment.domain.PaymentStatus;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;

/** Drives payment-service through Kafka exactly as the saga orchestrator would. */
@SpringBootTest
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, ReplyCollector.class})
class PaymentSagaIT {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    CustomerWalletRepository wallets;

    @Autowired
    PaymentRepository payments;

    @Autowired
    ReplyCollector replies;

    @Test
    void chargesWalletAndRepliesCompleted() {
        UUID customer = newWallet("100.00");
        UUID orderId = UUID.randomUUID();

        send(ProcessPaymentCommand.of(orderId, customer, new BigDecimal("39.98"), "EUR"));

        PaymentCompleted completed = awaitReply(orderId, PaymentCompleted.class);
        assertThat(payments.findByOrderId(orderId)).get().satisfies(p -> {
            assertThat(p.getStatus()).isEqualTo(PaymentStatus.COMPLETED);
            assertThat(p.getId()).isEqualTo(completed.paymentId());
        });
        assertBalance(customer, "60.02");
    }

    @Test
    void declinesWhenFundsAreInsufficient() {
        UUID customer = newWallet("5.00");
        UUID orderId = UUID.randomUUID();

        send(ProcessPaymentCommand.of(orderId, customer, new BigDecimal("39.98"), "EUR"));

        PaymentFailed failed = awaitReply(orderId, PaymentFailed.class);
        assertThat(failed.reason()).isEqualTo("INSUFFICIENT_FUNDS");
        assertThat(failed.retryable()).isFalse();
        assertBalance(customer, "5.00");
    }

    @Test
    void declinesAmountsAboveTheLimit() {
        UUID customer = newWallet("100000.00");
        UUID orderId = UUID.randomUUID();

        send(ProcessPaymentCommand.of(orderId, customer, new BigDecimal("5000.01"), "EUR"));

        assertThat(awaitReply(orderId, PaymentFailed.class).reason()).isEqualTo("LIMIT_EXCEEDED");
    }

    @Test
    void duplicateCommandsNeverChargeTwice() {
        UUID customer = newWallet("100.00");
        UUID orderId = UUID.randomUUID();
        ProcessPaymentCommand command = ProcessPaymentCommand.of(orderId, customer, new BigDecimal("10.00"), "EUR");

        send(command);
        send(command); // redelivery: same eventId, skipped by the idempotency guard
        send(ProcessPaymentCommand.of(orderId, customer, new BigDecimal("10.00"), "EUR")); // same order, new eventId

        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(replies.forOrder(orderId)).filteredOn(PaymentCompleted.class::isInstance).hasSize(2));
        assertBalance(customer, "90.00");
        assertThat(replies.forOrder(orderId).stream().map(r -> ((PaymentCompleted) r).paymentId()).distinct()).hasSize(1);
    }

    @Test
    void refundCreditsWalletOnceForCompletedPayment() {
        UUID customer = newWallet("100.00");
        UUID orderId = UUID.randomUUID();
        send(ProcessPaymentCommand.of(orderId, customer, new BigDecimal("30.00"), "EUR"));
        awaitReply(orderId, PaymentCompleted.class);
        assertBalance(customer, "70.00");

        send(RefundPaymentCommand.of(orderId, "ORDER_CANCELLED"));
        send(RefundPaymentCommand.of(orderId, "ORDER_CANCELLED")); // a second refund changes nothing

        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(payments.findByOrderId(orderId).orElseThrow().getStatus()).isEqualTo(PaymentStatus.REFUNDED));
        assertBalance(customer, "100.00");
    }

    private UUID newWallet(String balance) {
        UUID customerId = UUID.randomUUID();
        wallets.save(new CustomerWallet(customerId, new BigDecimal(balance)));
        return customerId;
    }

    private void send(SagaMessage message) {
        kafkaTemplate.send(Topics.PAYMENT_COMMANDS, message.orderId().toString(), message).join();
    }

    private <T extends SagaMessage> T awaitReply(UUID orderId, Class<T> type) {
        return await().atMost(TIMEOUT).until(() -> replies.forOrder(orderId).stream()
                .filter(type::isInstance).map(type::cast).findFirst(), Optional::isPresent).orElseThrow();
    }

    private void assertBalance(UUID customerId, String expected) {
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(wallets.findById(customerId).orElseThrow().getBalance()).isEqualByComparingTo(expected));
    }
}
