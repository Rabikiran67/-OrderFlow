package com.orderflow.messaging.kafka;

import com.orderflow.events.Headers;
import com.orderflow.events.MessageTypes;
import com.orderflow.events.SagaMessage;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.springframework.kafka.support.mapping.DefaultJacksonJavaTypeMapper;
import org.springframework.kafka.support.mapping.JacksonJavaTypeMapper;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import tools.jackson.databind.json.JsonMapper;

/**
 * Builds the Kafka (de)serializers shared by all services.
 *
 * <ul>
 *   <li>Values are JSON. The record type travels in the {@code message-type} header and is resolved
 *       through {@link MessageTypes}, never from a Java class name, and only inside
 *       {@code com.orderflow.events}.</li>
 *   <li>The serializer accepts {@link SagaMessage} objects (tests, retry topics), pre-serialized
 *       {@code byte[]} (the outbox relay) and {@link UnreadableMessage} (poison messages forwarded
 *       to a dead letter topic unchanged).</li>
 *   <li>The deserializer never throws: unreadable records become {@link UnreadableMessage}.</li>
 * </ul>
 */
public final class SagaMessageSerialization {

    private static final String EVENTS_PACKAGE = "com.orderflow.events";

    private SagaMessageSerialization() {
    }

    public static Serializer<Object> valueSerializer(JsonMapper jsonMapper) {
        JacksonJsonSerializer<SagaMessage> json = new JacksonJsonSerializer<>(jsonMapper);
        json.setTypeMapper(typeMapper());

        Map<Class<?>, Serializer<?>> delegates = new LinkedHashMap<>();
        delegates.put(byte[].class, new ByteArraySerializer());
        delegates.put(UnreadableMessage.class, (Serializer<UnreadableMessage>) (topic, value) -> value.data());
        delegates.put(SagaMessage.class, json);
        return new DelegatingByTypeSerializer(delegates, true);
    }

    public static Deserializer<Object> valueDeserializer(JsonMapper jsonMapper) {
        JacksonJsonDeserializer<Object> json = new JacksonJsonDeserializer<>(jsonMapper);
        json.setTypeMapper(typeMapper());
        json.setRemoveTypeHeaders(false); // keep message-type for DLT copies and debugging

        ErrorHandlingDeserializer<Object> deserializer = new ErrorHandlingDeserializer<>(json);
        deserializer.setFailedDeserializationFunction(failure ->
                new UnreadableMessage(failure.getData(), String.valueOf(failure.getException().getMessage())));
        return deserializer;
    }

    static JacksonJavaTypeMapper typeMapper() {
        DefaultJacksonJavaTypeMapper mapper = new DefaultJacksonJavaTypeMapper();
        mapper.setClassIdFieldName(Headers.MESSAGE_TYPE);
        mapper.setIdClassMapping(new LinkedHashMap<>(MessageTypes.ALL));
        mapper.setTypePrecedence(JacksonJavaTypeMapper.TypePrecedence.TYPE_ID);
        mapper.addTrustedPackages(EVENTS_PACKAGE);
        return mapper;
    }
}
