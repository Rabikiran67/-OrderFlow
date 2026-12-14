package com.orderflow.messaging.deadletter;

import com.orderflow.messaging.web.ResourceNotFoundException;
import java.util.UUID;

public class DeadLetterNotFoundException extends ResourceNotFoundException {

    public DeadLetterNotFoundException(UUID id) {
        super("Dead letter " + id + " not found");
    }
}
