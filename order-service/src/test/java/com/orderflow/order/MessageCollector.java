package com.orderflow.order;

import com.orderflow.events.SagaMessage;
import com.orderflow.events.Topics;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.awaitility.Awaitility;
import org.springframework.boot.test.context.TestComponent;
import org.springframework.kafka.annotation.KafkaListener;

/** Records every message order-service publishes (commands and events), playing the other services' role. */
@TestComponent
public class MessageCollector {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private final ConcurrentLinkedQueue<SagaMessage> messages = new ConcurrentLinkedQueue<>();

    @KafkaListener(topics = {Topics.INVENTORY_COMMANDS, Topics.PAYMENT_COMMANDS, Topics.ORDER_EVENTS},
            groupId = "test-message-collector")
    void collect(SagaMessage message) {
        messages.add(message);
    }

    public <T extends SagaMessage> List<T> all(UUID orderId, Class<T> type) {
        return messages.stream().filter(m -> m.orderId().equals(orderId))
                .filter(type::isInstance).map(type::cast).toList();
    }

    /** Waits until order-service has published a message of this type for the order. */
    public <T extends SagaMessage> T await(UUID orderId, Class<T> type) {
        return Awaitility.await().atMost(TIMEOUT)
                .until(() -> all(orderId, type).stream().findFirst(), Optional::isPresent)
                .orElseThrow();
    }
}
