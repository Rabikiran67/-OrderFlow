package com.orderflow.order.saga;

import com.orderflow.events.InventoryRejected;
import com.orderflow.events.InventoryReleased;
import com.orderflow.events.InventoryReserved;
import com.orderflow.events.PaymentCompleted;
import com.orderflow.events.PaymentFailed;
import org.springframework.stereotype.Component;

/**
 * Saga orchestrator: reacts to replies from inventory-service and payment-service and decides the
 * next step or the compensation. The Kafka listeners are wired in the next build step.
 */
@Component
public class OrderSagaOrchestrator {

    void onInventoryReserved(InventoryReserved reply) {
    }

    void onInventoryRejected(InventoryRejected reply) {
    }

    void onInventoryReleased(InventoryReleased reply) {
    }

    void onPaymentCompleted(PaymentCompleted reply) {
    }

    void onPaymentFailed(PaymentFailed reply) {
    }
}
