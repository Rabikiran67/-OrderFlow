package com.orderflow.events;

import com.fasterxml.jackson.annotation.JsonIgnore;

import java.time.Instant;
import java.util.UUID;

/**
 * Common contract of every command, reply and event exchanged over Kafka.
 *
 * <p>{@link #type()} is a stable logical name (see {@link MessageTypes}). It travels in the
 * {@link Headers#MESSAGE_TYPE} header, so consumers never depend on the producer's class names.
 */
public interface SagaMessage {

    /** Unique id of this message, used by consumers for de-duplication. */
    UUID eventId();

    /** The order this message belongs to; also the Kafka message key. */
    UUID orderId();

    Instant occurredAt();

    @JsonIgnore
    String type();
}
