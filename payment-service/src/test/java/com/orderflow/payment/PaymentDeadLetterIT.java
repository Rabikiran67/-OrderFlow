package com.orderflow.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.orderflow.events.Headers;
import com.orderflow.events.PaymentCompleted;
import com.orderflow.events.ProcessPaymentCommand;
import com.orderflow.events.Topics;
import com.orderflow.messaging.deadletter.DeadLetterService;
import com.orderflow.messaging.deadletter.DeadLetterView;
import com.orderflow.payment.domain.CustomerWallet;
import com.orderflow.payment.domain.CustomerWalletRepository;
import com.orderflow.payment.domain.PaymentRepository;
import com.orderflow.payment.gateway.ChaosSettings;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;

/** Retry topics, dead letter topic, dead letter store and replay, on real Kafka. */
@SpringBootTest
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, ReplyCollector.class})
class PaymentDeadLetterIT {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    ChaosSettings chaos;

    @Autowired
    DeadLetterService deadLetters;

    @Autowired
    CustomerWalletRepository wallets;

    @Autowired
    PaymentRepository payments;

    @Autowired
    ReplyCollector replies;

    @Autowired
    MeterRegistry meterRegistry;

    @AfterEach
    void resetChaos() {
        chaos.setFailureRate(0.0);
    }

    @Test
    void providerOutageExhaustsRetriesThenDeadLetterCanBeReplayed() {
        UUID customer = UUID.randomUUID();
        wallets.save(new CustomerWallet(customer, new BigDecimal("50.00")));
        UUID orderId = UUID.randomUUID();
        chaos.setFailureRate(1.0);

        send(ProcessPaymentCommand.of(orderId, customer, new BigDecimal("20.00"), "EUR"));

        DeadLetterView deadLetter = awaitDeadLetter(orderId);
        assertThat(deadLetter.topic()).isEqualTo(Topics.PAYMENT_COMMANDS);
        assertThat(deadLetter.dltTopic()).isEqualTo(Topics.PAYMENT_COMMANDS + "-dlt");
        assertThat(deadLetter.messageType()).isEqualTo(ProcessPaymentCommand.TYPE);
        assertThat(deadLetter.exceptionMessage()).contains("Payment provider unavailable");
        assertThat(payments.findByOrderId(orderId)).isEmpty(); // every failed attempt rolled back
        assertThat(meterRegistry.get("orderflow.dlt.messages").tag("topic", Topics.PAYMENT_COMMANDS).counter().count())
                .isPositive();

        chaos.setFailureRate(0.0);
        deadLetters.replay(deadLetter.id());

        await().atMost(TIMEOUT).until(() ->
                replies.forOrder(orderId).stream().anyMatch(PaymentCompleted.class::isInstance));
        assertThat(wallets.findById(customer).orElseThrow().getBalance()).isEqualByComparingTo("30.00");
        assertThatThrownBy(() -> deadLetters.replay(deadLetter.id()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("already replayed");
    }

    @Test
    void poisonMessageGoesStraightToDeadLetterWithItsRawPayload() {
        String key = UUID.randomUUID().toString();
        ProducerRecord<String, Object> poison = new ProducerRecord<>(Topics.PAYMENT_COMMANDS, key,
                "{not json".getBytes(StandardCharsets.UTF_8));
        poison.headers().add(Headers.MESSAGE_TYPE, ProcessPaymentCommand.TYPE.getBytes(StandardCharsets.UTF_8));

        kafkaTemplate.send(poison).join();

        DeadLetterView deadLetter = awaitDeadLetter(UUID.fromString(key));
        assertThat(deadLetter.payload()).isEqualTo("{not json");
        assertThat(deadLetter.messageType()).isNull();
        assertThat(deadLetter.exceptionClass()).endsWith("DeserializationException");
        assertThat(deadLetter.replayable()).isFalse();
    }

    private void send(ProcessPaymentCommand command) {
        kafkaTemplate.send(Topics.PAYMENT_COMMANDS, command.orderId().toString(), command).join();
    }

    private DeadLetterView awaitDeadLetter(UUID orderId) {
        return await().atMost(TIMEOUT).until(() -> deadLetters.list(PageRequest.of(0, 100)).stream()
                .filter(d -> orderId.toString().equals(d.messageKey())).findFirst(), Optional::isPresent).orElseThrow();
    }
}
