package com.orderflow.messaging.kafka;

import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Non-blocking retry settings, under {@code orderflow.retry.*}.
 *
 * @param topics topics consumed by this service that get retry and dead letter topics
 * @param attempts total delivery attempts, including the first one
 * @param initialInterval delay before the first retry
 * @param multiplier growth factor of the delay
 * @param maxInterval upper bound of the delay
 */
@ConfigurationProperties("orderflow.retry")
public record RetryProperties(
        @DefaultValue List<String> topics,
        @DefaultValue("4") int attempts,
        @DefaultValue("1s") Duration initialInterval,
        @DefaultValue("2.0") double multiplier,
        @DefaultValue("10s") Duration maxInterval) {
}
