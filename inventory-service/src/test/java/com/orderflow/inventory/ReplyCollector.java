package com.orderflow.inventory;

import com.orderflow.events.SagaMessage;
import com.orderflow.events.Topics;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.springframework.boot.test.context.TestComponent;
import org.springframework.kafka.annotation.KafkaListener;

/** Records every reply inventory-service publishes, so tests can assert on what the saga would receive. */
@TestComponent
public class ReplyCollector {

    private final ConcurrentLinkedQueue<SagaMessage> replies = new ConcurrentLinkedQueue<>();

    @KafkaListener(topics = Topics.INVENTORY_REPLIES, groupId = "test-reply-collector")
    void collect(SagaMessage reply) {
        replies.add(reply);
    }

    public List<SagaMessage> forOrder(UUID orderId) {
        return replies.stream().filter(r -> r.orderId().equals(orderId)).toList();
    }
}
