package com.orderflow.messaging.kafka;

import com.orderflow.messaging.correlation.CorrelationId;
import com.orderflow.messaging.deadletter.DeadLetterService;
import com.orderflow.messaging.deadletter.DeadLetterView;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.support.KafkaHeaders;

/**
 * The {@code @DltHandler} of every listener: stores the failed message (with the exception that killed
 * it) in the dead_letter table, logs it at ERROR and counts it in {@code orderflow.dlt.messages}.
 */
public class DeadLetterHandler {

    public static final String METHOD = "handle";

    private static final Logger log = LoggerFactory.getLogger(DeadLetterHandler.class);

    private final DeadLetterService deadLetterService;
    private final MeterRegistry meterRegistry;
    private final String serviceName;

    public DeadLetterHandler(DeadLetterService deadLetterService, MeterRegistry meterRegistry, String serviceName) {
        this.deadLetterService = deadLetterService;
        this.meterRegistry = meterRegistry;
        this.serviceName = serviceName;
    }

    public void handle(ConsumerRecord<String, Object> record) {
        // The cause is the listener's own exception; the outer one is Spring's ListenerExecutionFailedException.
        String causeClass = header(record, KafkaHeaders.EXCEPTION_CAUSE_FQCN);
        String exceptionClass = causeClass != null ? causeClass : header(record, KafkaHeaders.EXCEPTION_FQCN);
        String exceptionMessage = header(record, KafkaHeaders.EXCEPTION_MESSAGE);
        DeadLetterView saved = deadLetterService.save(record.topic(), record.key(), record.value(),
                exceptionClass, exceptionMessage, CorrelationId.current());
        Counter.builder("orderflow.dlt.messages")
                .description("Messages that ended in a dead letter topic")
                .tag("service", serviceName)
                .tag("topic", saved.topic())
                .register(meterRegistry)
                .increment();
        log.error("Message for key {} moved to {} after failing with {}: {} (dead letter {})",
                record.key(), record.topic(), exceptionClass, exceptionMessage, saved.id());
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
