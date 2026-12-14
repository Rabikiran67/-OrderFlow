package com.orderflow.messaging.kafka;

/**
 * Thrown by a listener when a message can never succeed, however often it is retried (invalid data,
 * unknown type). Retry configuration sends these straight to the dead letter topic.
 */
public class NonRetryableMessageException extends RuntimeException {

    public NonRetryableMessageException(String message) {
        super(message);
    }
}
