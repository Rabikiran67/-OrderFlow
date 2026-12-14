package com.orderflow.messaging.deadletter;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/** A message that could not be processed, kept so an operator can inspect and replay it. */
@Entity
@Table(name = "dead_letter")
public class DeadLetter {

    @Id
    private UUID id;

    /** Topic the message was originally sent to (replays go back here). */
    @Column(nullable = false)
    private String topic;

    @Column(name = "dlt_topic", nullable = false)
    private String dltTopic;

    @Column(name = "message_key")
    private String messageKey;

    /** {@code null} when the message could not even be deserialized. */
    @Column(name = "message_type")
    private String messageType;

    @Column(columnDefinition = "text")
    private String payload;

    @Column(name = "exception_class")
    private String exceptionClass;

    @Column(name = "exception_message", columnDefinition = "text")
    private String exceptionMessage;

    @Column(name = "correlation_id")
    private String correlationId;

    @Column(name = "failed_at", nullable = false)
    private Instant failedAt;

    @Column(name = "replayed_at")
    private Instant replayedAt;

    protected DeadLetter() {
        // for JPA
    }

    DeadLetter(String topic, String dltTopic, String messageKey, String messageType, String payload,
               String exceptionClass, String exceptionMessage, String correlationId) {
        this.id = UUID.randomUUID();
        this.topic = topic;
        this.dltTopic = dltTopic;
        this.messageKey = messageKey;
        this.messageType = messageType;
        this.payload = payload;
        this.exceptionClass = exceptionClass;
        this.exceptionMessage = exceptionMessage;
        this.correlationId = correlationId;
        this.failedAt = Instant.now();
    }

    public boolean isReplayable() {
        return messageType != null && replayedAt == null;
    }

    void markReplayed() {
        this.replayedAt = Instant.now();
    }

    public UUID getId() {
        return id;
    }

    public String getTopic() {
        return topic;
    }

    public String getDltTopic() {
        return dltTopic;
    }

    public String getMessageKey() {
        return messageKey;
    }

    public String getMessageType() {
        return messageType;
    }

    public String getPayload() {
        return payload;
    }

    public String getExceptionClass() {
        return exceptionClass;
    }

    public String getExceptionMessage() {
        return exceptionMessage;
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public Instant getFailedAt() {
        return failedAt;
    }

    public Instant getReplayedAt() {
        return replayedAt;
    }
}
