package com.orderflow.messaging.web;

/** Base class for "this id does not exist" errors; rendered as 404 by {@link ProblemDetailsExceptionHandler}. */
public abstract class ResourceNotFoundException extends RuntimeException {

    protected ResourceNotFoundException(String message) {
        super(message);
    }
}
