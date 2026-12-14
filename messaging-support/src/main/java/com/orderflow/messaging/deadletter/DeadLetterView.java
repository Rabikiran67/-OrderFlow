package com.orderflow.messaging.deadletter;

import java.time.Instant;
import java.util.UUID;

/** API representation of a {@link DeadLetter}. */
public record DeadLetterView(
        UUID id,
        String topic,
        String dltTopic,
        String messageKey,
        String messageType,
        String payload,
        String exceptionClass,
        String exceptionMessage,
        String correlationId,
        Instant failedAt,
        Instant replayedAt,
        boolean replayable) {

    static DeadLetterView from(DeadLetter d) {
        return new DeadLetterView(d.getId(), d.getTopic(), d.getDltTopic(), d.getMessageKey(), d.getMessageType(),
                d.getPayload(), d.getExceptionClass(), d.getExceptionMessage(), d.getCorrelationId(),
                d.getFailedAt(), d.getReplayedAt(), d.isReplayable());
    }
}
