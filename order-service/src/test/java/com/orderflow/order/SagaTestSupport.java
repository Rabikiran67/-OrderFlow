package com.orderflow.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.orderflow.events.SagaMessage;
import com.orderflow.events.Topics;
import com.orderflow.order.api.CreateOrderRequest;
import com.orderflow.order.api.OrderLineRequest;
import com.orderflow.order.api.OrderResponse;
import com.orderflow.order.domain.OrderStatus;
import com.orderflow.order.service.OrderService;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;

/** Shared helpers: place an order, reply as inventory/payment would, wait for a status. */
abstract class SagaTestSupport {

    static final UUID CUSTOMER = UUID.fromString("11111111-1111-1111-1111-111111111111");
    static final UUID PRODUCT = UUID.fromString("22222222-2222-2222-2222-222222222222");

    @Autowired
    OrderService orderService;

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    MessageCollector collector;

    UUID placeOrder() {
        CreateOrderRequest request = new CreateOrderRequest(CUSTOMER, "me@test.com", "EUR",
                List.of(new OrderLineRequest(PRODUCT, 2, new BigDecimal("19.99"))));
        return orderService.placeOrder(request, null).order().id();
    }

    /** Sends a reply on the topic the real service would use. */
    void reply(String topic, SagaMessage message) {
        kafkaTemplate.send(topic, message.orderId().toString(), message).join();
    }

    void replyFromInventory(SagaMessage message) {
        reply(Topics.INVENTORY_REPLIES, message);
    }

    void replyFromPayment(SagaMessage message) {
        reply(Topics.PAYMENT_REPLIES, message);
    }

    OrderResponse awaitStatus(UUID orderId, OrderStatus status) {
        await().atMost(Duration.ofSeconds(20))
                .until(() -> orderService.getOrder(orderId).status() == status);
        OrderResponse order = orderService.getOrder(orderId);
        assertThat(order.status()).isEqualTo(status);
        return order;
    }
}
