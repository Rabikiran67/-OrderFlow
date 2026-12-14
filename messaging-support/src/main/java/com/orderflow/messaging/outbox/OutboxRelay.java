package com.orderflow.messaging.outbox;

import com.orderflow.events.Headers;
import com.orderflow.messaging.MessagingProperties;
import com.orderflow.messaging.tracing.TraceContextCarrier;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Publishes outbox rows to Kafka. Each poll runs in one transaction: lock a batch, send each row and
 * wait for the broker's acknowledgement, then mark it published.
 *
 * <p>Delivery is at-least-once: if the service crashes after Kafka acknowledged a row but before the
 * transaction commits, the row is sent again on the next poll. Consumers are idempotent for this reason.
 */
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository repository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final TransactionTemplate transactionTemplate;
    private final MessagingProperties properties;
    private final TraceContextCarrier traceContext;

    public OutboxRelay(OutboxRepository repository, KafkaTemplate<String, Object> kafkaTemplate,
                       TransactionTemplate transactionTemplate, MessagingProperties properties,
                       TraceContextCarrier traceContext) {
        this.repository = repository;
        this.kafkaTemplate = kafkaTemplate;
        this.transactionTemplate = transactionTemplate;
        this.properties = properties;
        this.traceContext = traceContext;
    }

    @Scheduled(fixedDelayString = "${orderflow.outbox.poll-interval:500ms}")
    public void publishPending() {
        Integer published = transactionTemplate.execute(status -> publishBatch());
        if (published != null && published > 0) {
            log.debug("Published {} outbox message(s)", published);
        }
    }

    /** Returns how many rows were published. Stops at the first failure to keep per-order ordering. */
    int publishBatch() {
        List<OutboxEvent> batch = repository.lockNextBatch(properties.batchSize());
        int published = 0;
        for (OutboxEvent event : batch) {
            try {
                send(event);
                event.markPublished();
                published++;
            } catch (Exception e) {
                // Kafka is probably unavailable; later rows (possibly for the same order) must wait.
                Throwable cause = e instanceof OutboxSendException && e.getCause() != null ? e.getCause() : e;
                event.markFailed(cause.getMessage());
                log.warn("Could not publish outbox event {} to {} (attempt {}): {}",
                        event.getId(), event.getTopic(), event.getAttempts(), cause.getMessage());
                break;
            }
        }
        return published;
    }

    /** Sends one row inside a span that continues the trace of the request that wrote it. */
    private void send(OutboxEvent event) {
        traceContext.continueTrace(event.getTraceparent(), "outbox publish " + event.getTopic(), () -> {
            try {
                return kafkaTemplate.send(toRecord(event))
                        .get(properties.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while publishing", e);
            } catch (Exception e) {
                throw new OutboxSendException(e);
            }
        });
    }

    @Scheduled(fixedDelayString = "${orderflow.outbox.cleanup-interval:1h}", initialDelayString = "1m")
    public void deleteOldPublished() {
        Instant before = Instant.now().minus(properties.retention());
        Integer deleted = transactionTemplate.execute(status -> repository.deletePublishedBefore(before));
        if (deleted != null && deleted > 0) {
            log.info("Deleted {} published outbox event(s) older than {}", deleted, properties.retention());
        }
    }

    private static final class OutboxSendException extends RuntimeException {

        OutboxSendException(Throwable cause) {
            super(cause);
        }
    }

    private static ProducerRecord<String, Object> toRecord(OutboxEvent event) {
        ProducerRecord<String, Object> record = new ProducerRecord<>(event.getTopic(), event.getMessageKey(),
                event.getPayload().getBytes(StandardCharsets.UTF_8));
        record.headers().add(Headers.MESSAGE_TYPE, event.getMessageType().getBytes(StandardCharsets.UTF_8));
        if (event.getCorrelationId() != null) {
            record.headers().add(Headers.CORRELATION_ID, event.getCorrelationId().getBytes(StandardCharsets.UTF_8));
        }
        return record;
    }
}
