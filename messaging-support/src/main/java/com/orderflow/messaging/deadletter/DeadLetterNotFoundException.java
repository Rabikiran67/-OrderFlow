package com.orderflow.messaging.deadletter;

import java.util.UUID;

public class DeadLetterNotFoundException extends RuntimeException {

    public DeadLetterNotFoundException(UUID id) {
        super("Dead letter " + id + " not found");
    }
}
