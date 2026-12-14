package com.orderflow.messaging.deadletter;

import com.orderflow.events.SagaMessage;
import com.orderflow.messaging.kafka.UnreadableMessage;
import com.orderflow.messaging.outbox.OutboxPublisher;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

/** Stores messages that ended in a dead letter topic and replays them on request. */
public class DeadLetterService {

    /** Matches the suffixes added by retry topics: {@code -retry-0}, {@code -retry}, {@code -dlt}. */
    private static final Pattern RETRY_SUFFIX = Pattern.compile("(-retry(-\\d+)?|-dlt)$");

    private final DeadLetterRepository repository;
    private final OutboxPublisher outboxPublisher;
    private final JsonMapper jsonMapper;

    public DeadLetterService(DeadLetterRepository repository, OutboxPublisher outboxPublisher, JsonMapper jsonMapper) {
        this.repository = repository;
        this.outboxPublisher = outboxPublisher;
        this.jsonMapper = jsonMapper;
    }

    /**
     * Records a failed message.
     *
     * @param payload the deserialized {@link SagaMessage}, or an {@link UnreadableMessage}
     */
    @Transactional
    public DeadLetterView save(String dltTopic, String messageKey, Object payload, String exceptionClass,
                               String exceptionMessage, String correlationId) {
        String type = payload instanceof SagaMessage message ? message.type() : null;
        DeadLetter deadLetter = new DeadLetter(originalTopic(dltTopic), dltTopic, messageKey, type,
                payloadText(payload), exceptionClass, exceptionMessage, correlationId);
        return DeadLetterView.from(repository.save(deadLetter));
    }

    @Transactional(readOnly = true)
    public Page<DeadLetterView> list(Pageable pageable) {
        return repository.findAllByOrderByFailedAtDesc(pageable).map(DeadLetterView::from);
    }

    /**
     * Sends the original message again to its original topic, through the outbox. It keeps its eventId,
     * which is safe: the failed attempts rolled back their idempotency marker, so the consumer processes it.
     */
    @Transactional
    public DeadLetterView replay(UUID id) {
        DeadLetter deadLetter = repository.findById(id).orElseThrow(() -> new DeadLetterNotFoundException(id));
        if (!deadLetter.isReplayable()) {
            throw new IllegalStateException(deadLetter.getReplayedAt() != null
                    ? "Dead letter " + id + " was already replayed"
                    : "Dead letter " + id + " could not be deserialized and cannot be replayed");
        }
        UUID aggregateId = parseUuidOrRandom(deadLetter.getMessageKey());
        outboxPublisher.publishRaw(deadLetter.getTopic(), aggregateId, deadLetter.getMessageKey(),
                deadLetter.getMessageType(), deadLetter.getPayload(), deadLetter.getCorrelationId());
        deadLetter.markReplayed();
        return DeadLetterView.from(deadLetter);
    }

    static String originalTopic(String topic) {
        return RETRY_SUFFIX.matcher(topic).replaceFirst("");
    }

    private String payloadText(Object payload) {
        if (payload instanceof UnreadableMessage unreadable) {
            return unreadable.data() == null ? null : new String(unreadable.data(), StandardCharsets.UTF_8);
        }
        return payload == null ? null : jsonMapper.writeValueAsString(payload);
    }

    private static UUID parseUuidOrRandom(String key) {
        try {
            return key == null ? UUID.randomUUID() : UUID.fromString(key);
        } catch (IllegalArgumentException e) {
            return UUID.randomUUID();
        }
    }
}
