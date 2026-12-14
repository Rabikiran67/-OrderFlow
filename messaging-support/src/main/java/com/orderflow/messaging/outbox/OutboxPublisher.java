package com.orderflow.messaging.outbox;

import com.orderflow.events.SagaMessage;
import com.orderflow.messaging.correlation.CorrelationId;
import com.orderflow.messaging.tracing.TraceContextCarrier;
import java.util.UUID;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

/**
 * The only way business code sends a Kafka message. It stores the message in the outbox table inside
 * the caller's transaction, so the business change and the message are committed (or rolled back)
 * together. This solves the dual-write problem; {@link OutboxRelay} does the actual sending.
 */
public class OutboxPublisher {

    private final OutboxRepository repository;
    private final JsonMapper jsonMapper;
    private final TraceContextCarrier traceContext;

    public OutboxPublisher(OutboxRepository repository, JsonMapper jsonMapper, TraceContextCarrier traceContext) {
        this.repository = repository;
        this.jsonMapper = jsonMapper;
        this.traceContext = traceContext;
    }

    /** Queues {@code message} for {@code topic}, keyed by its orderId. Fails fast outside a transaction. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void publish(String topic, SagaMessage message) {
        String payload = jsonMapper.writeValueAsString(message);
        save(new OutboxEvent(message.orderId(), topic, message.orderId().toString(),
                message.type(), payload, CorrelationId.current(), traceContext.capture()));
    }

    /** Queues an already-serialized message, used when replaying a dead letter. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void publishRaw(String topic, UUID aggregateId, String key, String messageType,
                           String payload, String correlationId) {
        save(new OutboxEvent(aggregateId, topic, key, messageType, payload, correlationId, traceContext.capture()));
    }

    private void save(OutboxEvent event) {
        repository.save(event);
    }
}
