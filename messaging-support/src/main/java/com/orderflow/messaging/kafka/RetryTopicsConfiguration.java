package com.orderflow.messaging.kafka;

import com.orderflow.messaging.deadletter.DeadLetterService;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;
import org.springframework.kafka.retrytopic.RetryTopicConfigurationBuilder;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.messaging.converter.MessageConversionException;
import org.springframework.messaging.handler.annotation.support.MethodArgumentNotValidException;

/**
 * One place for the retry policy of every saga listener (instead of repeating {@code @RetryableTopic}):
 * a failed message moves to {@code <topic>-retry-0}, {@code -retry-1}, {@code -retry-2} with growing
 * delays (1s, 2s, 4s), then to {@code <topic>-dlt}. The main topic keeps flowing meanwhile.
 *
 * <p>Errors that can never succeed skip the retries and go straight to the DLT. Everything else
 * (provider outages, optimistic locking conflicts, {@link TransientDataAccessException}, ...) is retried.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(RetryProperties.class)
@ConditionalOnExpression("!'${orderflow.retry.topics:}'.isEmpty()")
public class RetryTopicsConfiguration {

    static final List<Class<? extends Throwable>> NON_RETRYABLE = List.of(
            DeserializationException.class,
            MessageConversionException.class,
            MethodArgumentNotValidException.class,
            IllegalArgumentException.class,
            NonRetryableMessageException.class);

    @Bean
    DeadLetterHandler deadLetterHandler(DeadLetterService deadLetterService, MeterRegistry meterRegistry,
                                        @Value("${spring.application.name}") String serviceName) {
        return new DeadLetterHandler(deadLetterService, meterRegistry, serviceName);
    }

    @Bean
    RetryTopicConfiguration sagaRetryTopics(KafkaTemplate<String, Object> kafkaTemplate, RetryProperties retry,
                                            @Value("${orderflow.kafka.partitions:3}") int partitions,
                                            @Value("${orderflow.kafka.replication-factor:1}") short replicas) {
        return RetryTopicConfigurationBuilder.newInstance()
                .includeTopics(retry.topics())
                .maxAttempts(retry.attempts())
                .exponentialBackoff(retry.initialInterval().toMillis(), retry.multiplier(), retry.maxInterval().toMillis())
                .setTopicSuffixingStrategy(TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE)
                .autoCreateTopicsWith(partitions, replicas)
                .notRetryOn(NON_RETRYABLE)
                .traversingCauses()
                .dltHandlerMethod("deadLetterHandler", DeadLetterHandler.METHOD)
                .dltProcessingFailureStrategy(DltStrategy.FAIL_ON_ERROR)
                .create(kafkaTemplate);
    }
}
