package com.orderflow.order.saga;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * @param timeout how long an order may stay in a non-final status before the saga gives up
 * @param timeoutBatchSize maximum orders cancelled per run of the timeout job
 */
@ConfigurationProperties("orderflow.saga")
public record SagaProperties(
        @DefaultValue("2m") Duration timeout,
        @DefaultValue("100") int timeoutBatchSize) {
}
