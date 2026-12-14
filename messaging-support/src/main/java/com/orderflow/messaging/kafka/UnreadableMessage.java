package com.orderflow.messaging.kafka;

/**
 * Stand-in value for a Kafka record that could not be deserialized (bad JSON, unknown or untrusted
 * message type). Listeners reject it as non-retryable, so the raw bytes travel unchanged to the
 * dead letter topic, where the dead letter handler can still store them.
 */
public record UnreadableMessage(byte[] data, String error) {
}
