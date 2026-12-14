package com.orderflow.order.domain;

/** Where the saga of an order currently is; derived from status and compensation state. */
public enum SagaStep {
    RESERVING_INVENTORY,
    PROCESSING_PAYMENT,
    RELEASING_INVENTORY,
    COMPLETED,
    CANCELLED
}
