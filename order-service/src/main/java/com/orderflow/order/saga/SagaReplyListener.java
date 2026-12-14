package com.orderflow.order.saga;

import com.orderflow.events.InventoryRejected;
import com.orderflow.events.InventoryReleased;
import com.orderflow.events.InventoryReserved;
import com.orderflow.events.PaymentCompleted;
import com.orderflow.events.PaymentFailed;
import com.orderflow.events.Topics;
import com.orderflow.messaging.kafka.NonRetryableMessageException;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Receives the replies of inventory-service and payment-service and hands them to the orchestrator. */
@Component
@KafkaListener(topics = {Topics.INVENTORY_REPLIES, Topics.PAYMENT_REPLIES}, groupId = "order-service")
class SagaReplyListener {

    private final OrderSagaOrchestrator orchestrator;

    SagaReplyListener(OrderSagaOrchestrator orchestrator) {
        this.orchestrator = orchestrator;
    }

    @KafkaHandler
    void on(InventoryReserved reply) {
        orchestrator.onInventoryReserved(reply);
    }

    @KafkaHandler
    void on(InventoryRejected reply) {
        orchestrator.onInventoryRejected(reply);
    }

    @KafkaHandler
    void on(InventoryReleased reply) {
        orchestrator.onInventoryReleased(reply);
    }

    @KafkaHandler
    void on(PaymentCompleted reply) {
        orchestrator.onPaymentCompleted(reply);
    }

    @KafkaHandler
    void on(PaymentFailed reply) {
        orchestrator.onPaymentFailed(reply);
    }

    @KafkaHandler(isDefault = true)
    void onUnexpected(Object payload) {
        throw new NonRetryableMessageException("Unexpected saga reply: " + payload.getClass().getSimpleName());
    }
}
