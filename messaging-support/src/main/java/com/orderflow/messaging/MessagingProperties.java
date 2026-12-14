package com.orderflow.messaging;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Settings of the messaging building blocks, under {@code orderflow.outbox.*}.
 *
 * @param pollInterval how often the relay looks for unpublished rows
 * @param batchSize maximum rows published per poll
 * @param sendTimeout how long to wait for Kafka to acknowledge one message
 * @param retention how long published rows are kept before the cleanup job deletes them
 */
@ConfigurationProperties("orderflow.outbox")
public record MessagingProperties(
        @DefaultValue("500ms") Duration pollInterval,
        @DefaultValue("100") int batchSize,
        @DefaultValue("10s") Duration sendTimeout,
        @DefaultValue("1d") Duration retention) {
}
