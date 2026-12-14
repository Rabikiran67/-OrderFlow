package com.orderflow.messaging.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.events.Headers;
import com.orderflow.events.InventoryRejected;
import com.orderflow.events.InventoryReleased;
import com.orderflow.events.InventoryReserved;
import com.orderflow.events.MessageTypes;
import com.orderflow.events.OrderCancelled;
import com.orderflow.events.OrderConfirmed;
import com.orderflow.events.OrderLine;
import com.orderflow.events.PaymentCompleted;
import com.orderflow.events.PaymentFailed;
import com.orderflow.events.ProcessPaymentCommand;
import com.orderflow.events.RefundPaymentCommand;
import com.orderflow.events.ReleaseInventoryCommand;
import com.orderflow.events.ReserveInventoryCommand;
import com.orderflow.events.SagaMessage;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.json.JsonMapper;

class SagaMessageSerializationTest {

    private static final String TOPIC = "test.topic";
    private static final UUID ORDER_ID = UUID.randomUUID();

    private final JsonMapper jsonMapper = JsonMapper.builder().build();
    private final Serializer<Object> serializer = SagaMessageSerialization.valueSerializer(jsonMapper);
    private final Deserializer<Object> deserializer = SagaMessageSerialization.valueDeserializer(jsonMapper);

    static Stream<SagaMessage> allMessages() {
        return Stream.of(
                ReserveInventoryCommand.of(ORDER_ID, List.of(new OrderLine(UUID.randomUUID(), 2))),
                ReleaseInventoryCommand.of(ORDER_ID, "PAYMENT_FAILED"),
                InventoryReserved.of(ORDER_ID),
                InventoryRejected.of(ORDER_ID, "OUT_OF_STOCK"),
                InventoryReleased.of(ORDER_ID),
                ProcessPaymentCommand.of(ORDER_ID, UUID.randomUUID(), new BigDecimal("39.98"), "EUR"),
                PaymentCompleted.of(ORDER_ID, UUID.randomUUID()),
                PaymentFailed.of(ORDER_ID, "INSUFFICIENT_FUNDS", false),
                RefundPaymentCommand.of(ORDER_ID, "ORDER_CANCELLED"),
                OrderConfirmed.of(ORDER_ID, "me@test.com", new BigDecimal("39.98")),
                OrderCancelled.of(ORDER_ID, "me@test.com", "OUT_OF_STOCK"));
    }

    @Test
    void everyRegisteredTypeIsCoveredByTheRoundTripTest() {
        assertThat(allMessages().map(SagaMessage::type)).containsExactlyInAnyOrderElementsOf(MessageTypes.ALL.keySet());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("allMessages")
    void roundTripsThroughTheMessageTypeHeader(SagaMessage message) {
        RecordHeaders headers = new RecordHeaders();

        byte[] bytes = serializer.serialize(TOPIC, headers, message);
        Object result = deserializer.deserialize(TOPIC, headers, bytes);

        assertThat(header(headers, Headers.MESSAGE_TYPE)).isEqualTo(message.type());
        assertThat(result).isEqualTo(message);
    }

    @Test
    void deserializesPreSerializedOutboxPayloadUsingOnlyTheHeader() {
        InventoryReserved message = InventoryReserved.of(ORDER_ID);
        byte[] json = jsonMapper.writeValueAsBytes(message);
        RecordHeaders headers = new RecordHeaders();
        headers.add(Headers.MESSAGE_TYPE, InventoryReserved.TYPE.getBytes(StandardCharsets.UTF_8));

        byte[] sent = serializer.serialize(TOPIC, headers, json);

        assertThat(sent).isEqualTo(json);
        assertThat(deserializer.deserialize(TOPIC, headers, sent)).isEqualTo(message);
    }

    @Test
    void unknownTypeBecomesUnreadableMessageInsteadOfThrowing() {
        RecordHeaders headers = new RecordHeaders();
        headers.add(Headers.MESSAGE_TYPE, "java.lang.Runtime".getBytes(StandardCharsets.UTF_8));
        byte[] data = "{}".getBytes(StandardCharsets.UTF_8);

        Object result = deserializer.deserialize(TOPIC, headers, data);

        assertThat(result).isInstanceOf(UnreadableMessage.class);
        assertThat(((UnreadableMessage) result).data()).isEqualTo(data);
    }

    @Test
    void malformedJsonBecomesUnreadableMessage() {
        RecordHeaders headers = new RecordHeaders();
        headers.add(Headers.MESSAGE_TYPE, InventoryReserved.TYPE.getBytes(StandardCharsets.UTF_8));

        Object result = deserializer.deserialize(TOPIC, headers, "not json".getBytes(StandardCharsets.UTF_8));

        assertThat(result).isInstanceOf(UnreadableMessage.class);
    }

    @Test
    void unreadableMessageIsForwardedWithItsOriginalBytes() {
        byte[] data = "not json".getBytes(StandardCharsets.UTF_8);

        byte[] sent = serializer.serialize(TOPIC, new RecordHeaders(), new UnreadableMessage(data, "boom"));

        assertThat(sent).isEqualTo(data);
    }

    private static String header(RecordHeaders headers, String name) {
        return new String(headers.lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
