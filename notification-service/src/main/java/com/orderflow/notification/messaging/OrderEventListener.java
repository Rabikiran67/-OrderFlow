package com.orderflow.notification.messaging;

import com.orderflow.events.OrderCancelled;
import com.orderflow.events.OrderConfirmed;
import com.orderflow.events.Topics;
import com.orderflow.messaging.kafka.NonRetryableMessageException;
import com.orderflow.notification.service.NotificationService;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Listens to order outcomes published by the saga. */
@Component
@KafkaListener(topics = Topics.ORDER_EVENTS, groupId = "notification-service")
class OrderEventListener {

    private final NotificationService notificationService;

    OrderEventListener(NotificationService notificationService) {
        this.notificationService = notificationService;
    }

    @KafkaHandler
    void on(OrderConfirmed event) {
        notificationService.onOrderConfirmed(event);
    }

    @KafkaHandler
    void on(OrderCancelled event) {
        notificationService.onOrderCancelled(event);
    }

    @KafkaHandler(isDefault = true)
    void onUnexpected(Object payload) {
        throw new NonRetryableMessageException("Unexpected message on " + Topics.ORDER_EVENTS + ": "
                + payload.getClass().getSimpleName());
    }
}
