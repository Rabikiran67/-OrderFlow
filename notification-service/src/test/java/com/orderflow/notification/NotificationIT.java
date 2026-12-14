package com.orderflow.notification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.orderflow.events.OrderCancelled;
import com.orderflow.events.OrderConfirmed;
import com.orderflow.events.SagaMessage;
import com.orderflow.events.Topics;
import com.orderflow.notification.api.NotificationResponse;
import com.orderflow.notification.domain.NotificationStatus;
import com.orderflow.notification.domain.NotificationType;
import com.orderflow.notification.service.NotificationQueryService;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.web.client.RestClient;

@SpringBootTest
@ActiveProfiles("test")
@Import(TestcontainersConfiguration.class)
class NotificationIT {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    NotificationQueryService notifications;

    @Value("${test.mailpit.api}")
    String mailpitApi;

    @Test
    void confirmedOrderSendsConfirmationEmail() {
        UUID orderId = UUID.randomUUID();
        String recipient = "buyer-" + orderId + "@test.com";

        send(OrderConfirmed.of(orderId, recipient, new BigDecimal("39.98")));

        NotificationResponse notification = awaitNotifications(orderId, 1).getFirst();
        assertThat(notification.type()).isEqualTo(NotificationType.ORDER_CONFIRMED);
        assertThat(notification.status()).isEqualTo(NotificationStatus.SENT);
        assertThat(notification.body()).contains("39.98");
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(mailpitSearch(recipient)).contains("\"Subject\":\"Your order is confirmed\""));
    }

    @Test
    void paymentFailedCancellationSendsDeclinedEmailOnlyOnce() {
        UUID orderId = UUID.randomUUID();
        String recipient = "buyer-" + orderId + "@test.com";
        OrderCancelled event = OrderCancelled.of(orderId, recipient, "PAYMENT_FAILED");

        send(event);
        send(event); // redelivery

        awaitNotifications(orderId, 1);
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(mailpitSearch(recipient)).contains("Payment declined, order cancelled"));
        await().pollDelay(Duration.ofSeconds(1)).until(() -> true);
        assertThat(notifications.list(orderId, PageRequest.of(0, 10)).getContent()).hasSize(1);
        assertThat(mailpitSearch(recipient)).contains("\"messages_count\":1");
    }

    @Test
    void htmlInEventDataIsEscaped() {
        UUID orderId = UUID.randomUUID();

        send(OrderCancelled.of(orderId, "x-" + orderId + "@test.com", "<script>alert(1)</script>"));

        String body = awaitNotifications(orderId, 1).getFirst().body();
        assertThat(body).doesNotContain("<script>");
    }

    private void send(SagaMessage message) {
        kafkaTemplate.send(Topics.ORDER_EVENTS, message.orderId().toString(), message).join();
    }

    private List<NotificationResponse> awaitNotifications(UUID orderId, int count) {
        return await().atMost(TIMEOUT).until(
                () -> notifications.list(orderId, PageRequest.of(0, 10)).getContent(), list -> list.size() >= count);
    }

    private String mailpitSearch(String recipient) {
        return RestClient.create(mailpitApi).get()
                .uri(uri -> uri.path("/api/v1/search").queryParam("query", "to:" + recipient).build())
                .retrieve().body(String.class);
    }
}
